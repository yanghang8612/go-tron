package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/pointread"
)

// StagingIndexReadView must include the durable base and every live overlay,
// including inflight canonical layers. The core caller owns its capture and
// writer guards through the directory delete batch. No iterator fallback is
// permitted: one exact hash seek must not materialize the durable posting set.
type StagingIndexReadView interface {
	pointread.PrefixSeeker
	pointread.PinnedKeyValueView
}

// PruneStagingStateChangePostingChunk is a schema primitive, not a deletion
// permission. The caller must authenticate a contiguous current-epoch COLD
// prefix and retain index/chain guards through its batch. Bucket zero and
// crossing frames are retained. It never consults hot changeset absence.
// Row/time/byte checks are cooperative between complete rows. Scan/delete
// budgets can exceed their limit by one validated posting frame and key.
func PruneStagingStateChangePostingChunk(ctx context.Context, db ethdb.KeyValueStore, through uint64, after []byte, limits StateChangePostingPruneLimits) (StateChangePostingPruneChunkResult, error) {
	if through < StateHistoryChunkBucketBlocks || through%StateHistoryChunkBucketBlocks != StateHistoryChunkBucketBlocks-1 {
		return StateChangePostingPruneChunkResult{NextCursor: bytes.Clone(after)}, errors.New("rawdb: staging index boundary is not a complete non-genesis bucket")
	}
	return stagingIndexGCChunk(ctx, db, nil, false, through, after, limits)
}

// PruneStagingStateChangeDirectoryChunk removes only raw directory rows with
// no posting in the caller's coherent full read view. It must run under the
// same authenticated COLD permission and writer guards as the posting phase.
// A candidate key may be at most 16 MiB. Scan bytes include a returned posting
// key/value, so a budget can be exceeded by one candidate plus one bounded
// posting result; delete bytes can exceed by one candidate. Cursor/result
// commit and error behavior otherwise matches StateChangePostingPruneChunkResult.
func PruneStagingStateChangeDirectoryChunk(ctx context.Context, db ethdb.KeyValueStore, view StagingIndexReadView, after []byte, limits StateChangePostingPruneLimits) (StateChangePostingPruneChunkResult, error) {
	if view == nil || !view.IsPinnedKeyValueView() {
		return StateChangePostingPruneChunkResult{NextCursor: bytes.Clone(after)}, errors.New("rawdb: staging directory GC requires a pinned complete prefix seeker")
	}
	return stagingIndexGCChunk(ctx, db, view, true, 0, after, limits)
}

func stagingIndexGCChunk(ctx context.Context, db ethdb.KeyValueStore, view StagingIndexReadView, directory bool, through uint64, after []byte, limits StateChangePostingPruneLimits) (result StateChangePostingPruneChunkResult, err error) {
	result.NextCursor = bytes.Clone(after)
	if ctx == nil || db == nil || limits.MaxScannedRows == 0 || limits.MaxScannedBytes == 0 || limits.MaxDeleteBytes == 0 || limits.MaxDuration <= 0 {
		return result, errors.New("rawdb: invalid staging index GC context/store/limits")
	}
	var afterIsV4 bool
	if directory {
		if len(after) != 0 && (!bytes.HasPrefix(after, stateChangeKeyDirectoryPrefix) || len(after) <= len(stateChangeKeyDirectoryPrefix) || len(after) > 16<<20) {
			return result, errors.New("rawdb: invalid staging index GC cursor")
		}
	} else if len(after) != 0 {
		var ok bool
		afterIsV4, _, _, _, ok = parseStateChangePostingKey(after)
		if !ok {
			return result, errors.New("rawdb: invalid staging index GC cursor")
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	started := time.Now()
	batch := db.NewBatch()
	defer batch.Close()
	next := bytes.Clone(after)
	var deleted, deletedBytes uint64
	var v4EpochsDropped, v4RangeDeletes uint64
	var v4DeletedStartEpoch, v4DeletedEndEpoch uint64
	var complete, bounded bool
	budgetReached := func() bool {
		return result.RowsScanned > 0 && (result.RowsScanned >= limits.MaxScannedRows || result.BytesScanned >= limits.MaxScannedBytes || deletedBytes >= limits.MaxDeleteBytes || time.Since(started) >= limits.MaxDuration)
	}
	if directory {
		prefix := stateChangeKeyDirectoryPrefix
		usedRangeDelete := false
		if limits.AllowEmptyPostingRangeDelete {
			if deleter, ok := db.(ethdb.KeyValueRangeDeleter); ok {
				_, _, hasV3, probeErr := view.SeekPrefix(stateChangePostingPrefix, nil)
				var hasV4 bool
				if probeErr == nil && !hasV3 {
					_, _, hasV4, probeErr = view.SeekPrefix(stateChangePostingV4Prefix, nil)
				}
				if probeErr != nil {
					err = probeErr
					usedRangeDelete = true
				} else if !hasV3 && !hasV4 {
					// Both v3 and v4 posting keyspaces are empty across durable
					// storage and all overlays, so every directory key is an orphan.
					probe := db.NewIterator(prefix, nil)
					hasDir := probe.Next()
					itErr := probe.Error()
					probe.Release()
					if itErr != nil {
						err = itErr
						usedRangeDelete = true
					} else if !hasDir {
						complete = true
						next = nil
						usedRangeDelete = true
					} else if ctxErr := ctx.Err(); ctxErr != nil {
						err = ctxErr
						usedRangeDelete = true
					} else {
						scanElapsed := time.Since(started)
						writeStarted := time.Now()
						delErr := deleter.DeleteRange(bytes.Clone(prefix), prefixUpperBound(prefix))
						result.WriteDuration = time.Since(writeStarted)
						if delErr == nil {
							result.ScanDuration = scanElapsed
							result.NextCursor = nil
							result.Complete = true
							result.DirectoryRangeDeletes = 1
							return result, nil
						} else if errors.Is(delErr, ethdb.ErrTooManyKeys) {
							result.WriteDuration = 0
						} else {
							err = delErr
							usedRangeDelete = true
						}
					}
				}
			}
		}
		if !usedRangeDelete {
			err = func() error {
				var start []byte
				if len(after) != 0 {
					start = after[len(prefix):]
				}
				it := db.NewIterator(prefix, start)
				defer it.Release()
				for {
					if err := ctx.Err(); err != nil {
						return err
					}
					if budgetReached() {
						bounded = true
						break
					}
					if !it.Next() {
						complete = true
						break
					}
					key, value := it.Key(), it.Value()
					if bytes.Equal(key, after) {
						continue
					}
					result.RowsScanned++
					cost := uint64(len(key)) + uint64(len(value))
					result.BytesScanned += cost
					if !bytes.HasPrefix(key, prefix) || len(key) <= len(prefix) || len(key) > 16<<20 || bytes.Compare(key, after) <= 0 {
						return errors.New("rawdb: malformed staging index GC key")
					}
					if len(value) != 0 {
						return errors.New("rawdb: malformed staging directory value")
					}
					hash := stateChangePostingHash(key[len(prefix):])
					remove := false
					if limits.LiveFilter != nil {
						remove = !limits.LiveFilter.MayContainHash(hash)
					} else {
						postingPrefix := stateChangePostingHashPrefix(hash)
						postingKey, postingValue, present, seekErr := view.SeekPrefix(postingPrefix, nil)
						if seekErr != nil {
							return seekErr
						}
						if present {
							result.BytesScanned += uint64(len(postingKey)) + uint64(len(postingValue))
							if len(postingKey) != len(postingPrefix)+8 || !bytes.HasPrefix(postingKey, postingPrefix) || len(postingValue) > maxStateChangePostingEncodedBytes {
								return errors.New("rawdb: malformed protected staging posting")
							}
							if _, _, err := stateChangePostingLastBlock(binary.BigEndian.Uint64(postingKey[len(postingPrefix):]), postingValue); err != nil {
								return err
							}
						} else {
							v4Key, v4Val, v4Present, v4Err := hasStateChangePostingV4InPrefixSeeker(view, hash)
							if v4Err != nil {
								return v4Err
							}
							if v4Present {
								result.BytesScanned += uint64(len(v4Key)) + uint64(len(v4Val))
								present = true
							}
						}
						remove = !present
					}
					if remove {
						if err := batch.Delete(key); err != nil {
							return err
						}
						deleted++
						deletedBytes += cost
					}
					next = append(next[:0], key...)
				}
				return it.Error()
			}()
		}
	} else {
		v3Done := afterIsV4
		if !afterIsV4 {
			err = func() error {
				var start []byte
				if len(after) != 0 {
					start = after[len(stateChangePostingPrefix):]
				}
				it := db.NewIterator(stateChangePostingPrefix, start)
				defer it.Release()
				for {
					if err := ctx.Err(); err != nil {
						return err
					}
					if budgetReached() {
						bounded = true
						return nil
					}
					if !it.Next() {
						v3Done = true
						return it.Error()
					}
					key, value := it.Key(), it.Value()
					if bytes.Equal(key, after) {
						continue
					}
					result.RowsScanned++
					cost := uint64(len(key)) + uint64(len(value))
					result.BytesScanned += cost
					isV4, _, hash, first, valid := parseStateChangePostingKey(key)
					if !valid || isV4 || bytes.Compare(key, after) <= 0 {
						return errors.New("rawdb: malformed staging index GC key")
					}
					if len(value) > maxStateChangePostingEncodedBytes {
						return errors.New("rawdb: oversized staging posting")
					}
					last, _, err := stateChangePostingLastBlock(first, value)
					if err != nil {
						return err
					}
					remove := first >= StateHistoryChunkBucketBlocks && last <= through
					if !remove && limits.LiveFilter != nil {
						limits.LiveFilter.AddHash(hash)
					}
					if remove {
						if err := batch.Delete(key); err != nil {
							return err
						}
						deleted++
						deletedBytes += cost
					}
					next = append(next[:0], key...)
				}
			}()
		}
		if err == nil && !bounded && v3Done {
			// Staging GC retains bucket 0 (blocks 0..1023, inside epoch 0), so
			// O(1) epoch DeleteRange starts at epoch 1 and covers [1, expiredEndEpoch).
			expiredEndEpoch := stateChangePostingExpiredEndEpoch(through)
			if !afterIsV4 && expiredEndEpoch > 1 {
				firstEpoch, endEpoch, dropped, didRange, dropErr := pruneStateChangePostingV4EpochRange(ctx, db, 1, expiredEndEpoch)
				if dropErr != nil {
					err = dropErr
				} else if didRange {
					v4EpochsDropped += dropped
					v4RangeDeletes++
					v4DeletedStartEpoch = firstEpoch
					v4DeletedEndEpoch = endEpoch
				}
			}
			if err == nil {
				err = func() error {
					var start []byte
					if afterIsV4 {
						start = after[len(stateChangePostingV4Prefix):]
					}
					it := db.NewIterator(stateChangePostingV4Prefix, start)
					defer it.Release()
					for {
						if err := ctx.Err(); err != nil {
							return err
						}
						if budgetReached() {
							bounded = true
							return nil
						}
						if !it.Next() {
							complete = true
							return it.Error()
						}
						key, value := it.Key(), it.Value()
						if bytes.Equal(key, after) {
							continue
						}
						result.RowsScanned++
						cost := uint64(len(key)) + uint64(len(value))
						result.BytesScanned += cost
						isV4, epoch, hash, first, valid := parseStateChangePostingKey(key)
						if !valid || !isV4 || bytes.Compare(key, after) <= 0 {
							return errors.New("rawdb: malformed staging index GC key")
						}
						if epoch > expiredEndEpoch {
							if limits.LiveFilter == nil {
								complete = true
								return nil
							}
							limits.LiveFilter.AddHash(hash)
							next = append(next[:0], key...)
							continue
						}
						if len(value) > maxStateChangePostingEncodedBytes {
							return errors.New("rawdb: oversized staging posting")
						}
						last, _, err := stateChangePostingLastBlock(first, value)
						if err != nil {
							return err
						}
						if StateChangePostingEpoch(last) != epoch {
							return errors.New("rawdb: malformed staging index GC key")
						}
						remove := first >= StateHistoryChunkBucketBlocks && last <= through
						if !remove && limits.LiveFilter != nil {
							limits.LiveFilter.AddHash(hash)
						}
						if remove {
							if err := batch.Delete(key); err != nil {
								return err
							}
							deleted++
							deletedBytes += cost
						}
						next = append(next[:0], key...)
					}
				}()
			}
		}
	}
	result.ScanDuration = time.Since(started)
	// Phase 0 commits its O(1) expired v4 epoch DeleteRange directly before
	// scanning/writing v4 frames; always report committed range-delete telemetry
	// even if a subsequent scan, cancellation, or batch write fails.
	result.V4EpochsDropped, result.V4RangeDeletes = v4EpochsDropped, v4RangeDeletes
	result.V4DeletedStartEpoch, result.V4DeletedEndEpoch = v4DeletedStartEpoch, v4DeletedEndEpoch
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	writeStarted := time.Now()
	if deleted != 0 {
		if err := batch.Write(); err != nil {
			result.WriteDuration = time.Since(writeStarted)
			return result, err
		}
		result.WriteDuration = time.Since(writeStarted)
	}
	result.NextCursor, result.Complete, result.StoppedByBudget = next, complete, bounded
	result.RowsDeleted, result.BytesDeleted = deleted, deletedBytes
	return result, nil
}
