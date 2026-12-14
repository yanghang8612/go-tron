package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
)

// StateChangePostingPruneLimits bounds one posting-only sweep chunk. All
// limits must be positive. Rows is a hard limit. Bytes count full encoded
// key+value sizes, not tombstone bytes or reclaimed disk space. Byte and time
// limits are checked between complete rows, so a chunk can exceed each byte
// budget by at most one validated frame and its fixed-width key. A first row
// is allowed even if MaxDuration has elapsed; context cancellation is not.
// Duration is cooperative: it cannot interrupt iterator IO or batch.Write.
type StateChangePostingPruneLimits struct {
	MaxScannedRows   uint64
	MaxScannedBytes  uint64
	MaxDeleteBytes   uint64
	MaxDuration      time.Duration
	StopKeyInclusive []byte
	// LiveFilter is an optional lock-free Bloom filter populated with every
	// retained posting key hash during a full posting sweep and consulted by
	// PruneStagingStateChangeDirectoryChunk to skip per-row SeekPrefix reads.
	LiveFilter *StateChangeLivePostingFilter
	// AllowEmptyPostingRangeDelete authorizes PruneStagingStateChangeDirectoryChunk
	// to drop the entire state-change key directory in O(1) via DeleteRange when
	// both v3 and v4 posting keyspaces are provably empty in view and no overlay
	// directory keys exist. Callers set this only under chainmu + settled commits.
	AllowEmptyPostingRangeDelete bool
}

// IsZero reports whether all limit fields are zero.
func (l StateChangePostingPruneLimits) IsZero() bool {
	return l.MaxScannedRows == 0 && l.MaxScannedBytes == 0 && l.MaxDeleteBytes == 0 && l.MaxDuration == 0 && len(l.StopKeyInclusive) == 0 && l.LiveFilter == nil && !l.AllowEmptyPostingRangeDelete
}

// IsValidStateChangePostingCursor reports whether cursor has the exact fixed
// physical key layout of either a legacy v3 or epoch-prefixed v4 state-change
// posting frame row.
func IsValidStateChangePostingCursor(cursor []byte) bool {
	_, _, _, _, ok := parseStateChangePostingKey(cursor)
	return ok
}

// StateChangePostingPruneChunkResult describes one committed chunk. NextCursor
// is an owned copy of the last fully processed posting key, exclusive on the
// next call. Complete means this chunk reached its iterator's end. Reaching a
// budget does not probe one extra row merely to establish end-of-iteration.
// RowsDeleted/BytesDeleted describe successfully submitted deletions, not
// physical reclamation. On error they are zero, NextCursor stays at the input
// cursor, and neither Complete nor StoppedByBudget is asserted; scan counters
// may still describe work attempted before the failure.
type StateChangePostingPruneChunkResult struct {
	NextCursor            []byte
	Complete              bool
	StoppedByBudget       bool
	RowsScanned           uint64
	BytesScanned          uint64
	RowsDeleted           uint64
	BytesDeleted          uint64
	V4EpochsDropped       uint64
	V4RangeDeletes        uint64
	DirectoryRangeDeletes uint64
	// Half-open epoch range [V4DeletedStartEpoch, V4DeletedEndEpoch) reclaimed
	// by DeleteRange when V4RangeDeletes > 0.
	V4DeletedStartEpoch uint64
	V4DeletedEndEpoch   uint64
	// Durations include attempted work on errors. Scan includes iterator
	// creation/release and batch construction; Write measures batch.Write only.
	// Neither is a latency bound or a count of device I/O.
	ScanDuration  time.Duration
	WriteDuration time.Duration
}

// Even noncanonical-but-decodable uvarints use at most ten bytes each: one
// count and at most 255 deltas. Reject a huge malformed value before decoding.
const maxStateChangePostingEncodedBytes = 1 + binary.MaxVarintLen64*int(StateChangePostingFrameRows)

// PruneStaleStateChangePostingChunkContext removes only complete immutable
// posting frames whose final block is <= prunedThrough across both legacy v3
// and epoch-prefixed v4 keyspaces (ordered v3 < v4). Wholly expired v4 epochs
// are dropped in O(1) via DeleteRange before scanning legacy v3 (so a long v3
// traversal cannot delay reclaiming expired v4 epochs), while remaining active
// v4 epochs skip frame decoding and only feed LiveFilter (or terminate
// immediately when LiveFilter is nil).
//
// The caller must supply one fixed, durable inclusive authoritative-hot-prune
// watermark throughout a cursor traversal, and serialize this sweep with
// incompatible restoration, rebuild and reset writes. This primitive provides
// no writer mutex.
func PruneStaleStateChangePostingChunkContext(ctx context.Context, db ethdb.KeyValueStore, prunedThrough uint64, resumeKeyExclusive []byte, limits StateChangePostingPruneLimits) (result StateChangePostingPruneChunkResult, err error) {
	result.NextCursor = bytes.Clone(resumeKeyExclusive)
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if db == nil {
		return result, errors.New("rawdb: nil database for posting prune chunk")
	}
	if limits.MaxScannedRows == 0 || limits.MaxScannedBytes == 0 || limits.MaxDeleteBytes == 0 || limits.MaxDuration <= 0 {
		return result, errors.New("rawdb: posting prune chunk limits must all be positive")
	}
	var resumeIsV4 bool
	if len(resumeKeyExclusive) != 0 {
		var ok bool
		resumeIsV4, _, _, _, ok = parseStateChangePostingKey(resumeKeyExclusive)
		if !ok {
			return result, errors.New("rawdb: invalid posting prune exclusive cursor")
		}
	}
	var (
		hasStop   bool
		stopIsV4  bool
		stopEpoch uint64
	)
	if len(limits.StopKeyInclusive) != 0 {
		var ok bool
		stopIsV4, stopEpoch, _, _, ok = parseStateChangePostingKey(limits.StopKeyInclusive)
		if !ok {
			return result, errors.New("rawdb: invalid posting prune inclusive stop key")
		}
		hasStop = true
	}
	started := time.Now()
	scanning := true
	defer func() {
		if scanning {
			result.ScanDuration = time.Since(started)
		}
	}()
	nextCursor := bytes.Clone(resumeKeyExclusive)
	var deletedRows, deletedBytes uint64
	var v4EpochsDropped, v4RangeDeletes uint64
	var v4DeletedStartEpoch, v4DeletedEndEpoch uint64
	var complete, stoppedByBudget bool
	batch := db.NewBatch()
	defer batch.Close()
	if len(resumeKeyExclusive) != 0 && hasStop && bytes.Compare(resumeKeyExclusive, limits.StopKeyInclusive) >= 0 {
		complete = true
	} else {
		expiredEndEpoch := stateChangePostingExpiredEndEpoch(prunedThrough)
		budgetReached := func() bool {
			return result.RowsScanned > 0 && (result.RowsScanned >= limits.MaxScannedRows || result.BytesScanned >= limits.MaxScannedBytes || deletedBytes >= limits.MaxDeleteBytes || time.Since(started) >= limits.MaxDuration)
		}

		// Phase 0: Drop wholly expired v4 epochs in O(1) via DeleteRange before
		// scanning legacy v3. Every v4 frame stays strictly within one epoch, so
		// rows in [0, dropEnd) are guaranteed <= prunedThrough and never feed
		// LiveFilter. Respect StopKeyInclusive: skip when stop lies in v3
		// (wrap-around leg), and cap at stopEpoch when stop lies in v4.
		if !resumeIsV4 && expiredEndEpoch > 0 && (!hasStop || stopIsV4) {
			dropEnd := expiredEndEpoch
			if hasStop && stopEpoch < dropEnd {
				dropEnd = stopEpoch
			}
			if dropEnd > 0 {
				firstEpoch, endEpoch, dropped, didRange, dropErr := pruneStateChangePostingV4EpochRange(ctx, db, 0, dropEnd)
				if dropErr != nil {
					err = dropErr
				} else if didRange {
					v4EpochsDropped += dropped
					v4RangeDeletes++
					v4DeletedStartEpoch = firstEpoch
					v4DeletedEndEpoch = endEpoch
				}
			}
		}

		// Phase 1: Legacy v3 postings (skipped automatically once cursor is in v4).
		v3Done := resumeIsV4
		if err == nil && !resumeIsV4 {
			err = func() error {
				var start []byte
				if len(resumeKeyExclusive) > 0 {
					start = resumeKeyExclusive[len(stateChangePostingPrefix):]
				}
				it := db.NewIterator(stateChangePostingPrefix, start)
				defer it.Release()
				for {
					if err := ctx.Err(); err != nil {
						return err
					}
					if budgetReached() {
						stoppedByBudget = true
						return nil
					}
					if !it.Next() {
						v3Done = true
						return it.Error()
					}
					if err := ctx.Err(); err != nil {
						return err
					}
					key := it.Key()
					// NewIterator seeks inclusively. A surviving mixed/live cursor row
					// must not be counted again, while a deleted cursor resumes at the
					// next greater row without assuming the old row still exists.
					if bytes.Equal(key, resumeKeyExclusive) {
						continue
					}
					isV4, _, hash, first, valid := parseStateChangePostingKey(key)
					if !valid || isV4 || bytes.Compare(key, resumeKeyExclusive) <= 0 {
						return fmt.Errorf("rawdb: malformed or unordered posting prune key length %d", len(key))
					}
					if hasStop && bytes.Compare(key, limits.StopKeyInclusive) > 0 {
						complete = true
						return nil
					}
					value := it.Value()
					rowBytes := uint64(len(key)) + uint64(len(value))
					result.RowsScanned++
					result.BytesScanned += rowBytes
					if len(value) > maxStateChangePostingEncodedBytes {
						return fmt.Errorf("rawdb: oversized state change posting value %d", len(value))
					}
					last, _, err := stateChangePostingLastBlock(first, value)
					if err != nil {
						return err
					}
					if last <= prunedThrough {
						if err := batch.Delete(key); err != nil {
							return err
						}
						deletedRows++
						deletedBytes += rowBytes
					} else if limits.LiveFilter != nil {
						limits.LiveFilter.AddHash(hash)
					}
					nextCursor = append(nextCursor[:0], key...)
				}
			}()
		}

		// Phase 2: Epoch-prefixed v4 postings (entered when v3 exhausted or cursor already in v4).
		if err == nil && !complete && !stoppedByBudget && v3Done {
			if hasStop && !stopIsV4 {
				// StopKeyInclusive lies in v3; reaching the end of v3 completes the range.
				complete = true
			} else {
				// Wholly expired v4 epochs [0, dropEnd) were already dropped in Phase 0
				// when entering from before v4; seek directly to expiredEndEpoch.
				err = func() error {
					var start []byte
					if resumeIsV4 {
						start = resumeKeyExclusive[len(stateChangePostingV4Prefix):]
					} else if expiredEndEpoch > 0 && (!hasStop || stopEpoch >= expiredEndEpoch) {
						if expiredEndEpoch > stateChangePostingMaxEpoch {
							complete = true
							return nil
						}
						var epochBuf [8]byte
						binary.BigEndian.PutUint64(epochBuf[:], expiredEndEpoch)
						start = epochBuf[:]
					}
					it := db.NewIterator(stateChangePostingV4Prefix, start)
					defer it.Release()
					for {
						if err := ctx.Err(); err != nil {
							return err
						}
						if budgetReached() {
							stoppedByBudget = true
							return nil
						}
						if !it.Next() {
							complete = true
							return it.Error()
						}
						if err := ctx.Err(); err != nil {
							return err
						}
						key := it.Key()
						if bytes.Equal(key, resumeKeyExclusive) {
							continue
						}
						isV4, epoch, hash, first, valid := parseStateChangePostingKey(key)
						if !valid || !isV4 || bytes.Compare(key, resumeKeyExclusive) <= 0 {
							return fmt.Errorf("rawdb: malformed or unordered v4 posting prune key length %d", len(key))
						}
						if hasStop && bytes.Compare(key, limits.StopKeyInclusive) > 0 {
							complete = true
							return nil
						}
						// Epochs strictly above expiredEndEpoch contain only blocks
						// strictly > prunedThrough: zero rows can be expired.
						if epoch > expiredEndEpoch {
							if limits.LiveFilter == nil {
								complete = true
								return nil
							}
							value := it.Value()
							rowBytes := uint64(len(key)) + uint64(len(value))
							result.RowsScanned++
							result.BytesScanned += rowBytes
							limits.LiveFilter.AddHash(hash)
							nextCursor = append(nextCursor[:0], key...)
							continue
						}
						value := it.Value()
						rowBytes := uint64(len(key)) + uint64(len(value))
						result.RowsScanned++
						result.BytesScanned += rowBytes
						if len(value) > maxStateChangePostingEncodedBytes {
							return fmt.Errorf("rawdb: oversized state change posting value %d", len(value))
						}
						last, _, err := stateChangePostingLastBlock(first, value)
						if err != nil {
							return err
						}
						if StateChangePostingEpoch(last) != epoch {
							return fmt.Errorf("rawdb: v4 posting frame block %d crosses epoch %d", last, epoch)
						}
						if last <= prunedThrough {
							if err := batch.Delete(key); err != nil {
								return err
							}
							deletedRows++
							deletedBytes += rowBytes
						} else if limits.LiveFilter != nil {
							limits.LiveFilter.AddHash(hash)
						}
						nextCursor = append(nextCursor[:0], key...)
					}
				}()
			}
		}
	}
	if err != nil {
		// Phase 0 commits its O(1) expired v4 epoch DeleteRange directly before
		// scanning v3; preserve its telemetry if a later phase or batch fails.
		result.V4EpochsDropped = v4EpochsDropped
		result.V4RangeDeletes = v4RangeDeletes
		result.V4DeletedStartEpoch = v4DeletedStartEpoch
		result.V4DeletedEndEpoch = v4DeletedEndEpoch
		return result, err
	}
	if err := ctx.Err(); err != nil {
		result.V4EpochsDropped = v4EpochsDropped
		result.V4RangeDeletes = v4RangeDeletes
		result.V4DeletedStartEpoch = v4DeletedStartEpoch
		result.V4DeletedEndEpoch = v4DeletedEndEpoch
		return result, err
	}
	result.ScanDuration = time.Since(started)
	scanning = false
	writeStarted := time.Now()
	writeErr := batch.Write()
	result.WriteDuration = time.Since(writeStarted)
	if err := writeErr; err != nil {
		result.V4EpochsDropped = v4EpochsDropped
		result.V4RangeDeletes = v4RangeDeletes
		result.V4DeletedStartEpoch = v4DeletedStartEpoch
		result.V4DeletedEndEpoch = v4DeletedEndEpoch
		return result, err
	}
	result.NextCursor = nextCursor
	result.Complete = complete
	result.StoppedByBudget = stoppedByBudget
	result.RowsDeleted = deletedRows
	result.BytesDeleted = deletedBytes
	result.V4EpochsDropped = v4EpochsDropped
	result.V4RangeDeletes = v4RangeDeletes
	result.V4DeletedStartEpoch = v4DeletedStartEpoch
	result.V4DeletedEndEpoch = v4DeletedEndEpoch
	return result, nil
}
