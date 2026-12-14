package rawdb

import (
	"bytes"
	"fmt"
)

// StateHistoryBlockRangeBounds returns the half-open changeset key range for
// inclusive block bounds. It does not include the posting or directory index.
func StateHistoryBlockRangeBounds(fromBlock, throughBlock uint64) ([]byte, []byte, error) {
	if fromBlock > throughBlock {
		return nil, nil, fmt.Errorf("state history: first block %d exceeds last block %d", fromBlock, throughBlock)
	}
	start := stateChangeSetKey(fromBlock, 0)
	if throughBlock == ^uint64(0) {
		return start, prefixUpperBound(stateChangeSetPrefix), nil
	}
	return start, stateChangeSetKey(throughBlock+1, 0), nil
}

// StateHistoryKeyspaceBounds returns the half-open key ranges occupied by the
// hot state changesets. Offline maintenance
// tools use these bounds to compact point tombstones left by the live pruner
// without rewriting unrelated latest-state or commitment keyspaces.
func StateHistoryKeyspaceBounds() (changeSetStart, changeSetLimit []byte) {
	return append([]byte(nil), stateChangeSetPrefix...), prefixUpperBound(stateChangeSetPrefix)
}

func StateHistoryPostingKeyspaceBounds() (postingStart, postingLimit, directoryStart, directoryLimit []byte) {
	return append([]byte(nil), stateChangePostingPrefix...), prefixUpperBound(stateChangePostingPrefix),
		append([]byte(nil), stateChangeKeyDirectoryPrefix...), prefixUpperBound(stateChangeKeyDirectoryPrefix)
}

// StateHistoryPostingV4KeyspaceBounds returns the half-open key range occupied
// by epoch-prefixed v4 state-change postings.
func StateHistoryPostingV4KeyspaceBounds() (postingV4Start, postingV4Limit []byte) {
	return append([]byte(nil), stateChangePostingV4Prefix...), prefixUpperBound(stateChangePostingV4Prefix)
}

// StateHistoryPostingV4EpochRangeBounds returns the half-open key range
// [epochStartKey, epochEndKey) for the v4 posting epoch range
// [startEpoch, endEpochExclusive). When endEpochExclusive exceeds
// stateChangePostingMaxEpoch, limit is capped at the v4 namespace upper bound.
func StateHistoryPostingV4EpochRangeBounds(startEpoch, endEpochExclusive uint64) ([]byte, []byte, error) {
	if startEpoch >= endEpochExclusive {
		return nil, nil, fmt.Errorf("state history: v4 posting start epoch %d must be < end epoch %d", startEpoch, endEpochExclusive)
	}
	if startEpoch > stateChangePostingMaxEpoch {
		return nil, nil, fmt.Errorf("state history: v4 posting start epoch %d exceeds max epoch %d", startEpoch, stateChangePostingMaxEpoch)
	}
	start := stateChangePostingV4EpochPrefix(startEpoch)
	var limit []byte
	if endEpochExclusive > stateChangePostingMaxEpoch {
		limit = prefixUpperBound(stateChangePostingV4Prefix)
	} else {
		limit = stateChangePostingV4EpochPrefix(endEpochExclusive)
	}
	return start, limit, nil
}

// StateHistoryPostingV4EpochCompactSlice returns one bounded schema-backed
// compaction slice covering exactly [startEpoch, endEpochExclusive).
func StateHistoryPostingV4EpochCompactSlice(startEpoch, endEpochExclusive uint64) (PhysicalSpaceRange, error) {
	start, limit, err := StateHistoryPostingV4EpochRangeBounds(startEpoch, endEpochExclusive)
	if err != nil {
		return PhysicalSpaceRange{}, err
	}
	return PhysicalSpaceRange{
		Name:  "state_change_posting_v4",
		Start: start,
		End:   limit,
	}, nil
}

// StateHistoryPostingV4EpochCompactSlices returns disjoint per-epoch compaction
// slices covering [startEpoch, endEpochExclusive) strictly within the v4
// posting keyspace so online compaction reclaims dropped epochs without
// rewriting live retained epochs.
func StateHistoryPostingV4EpochCompactSlices(startEpoch, endEpochExclusive uint64) ([]PhysicalSpaceRange, error) {
	if startEpoch >= endEpochExclusive {
		return nil, fmt.Errorf("state history: v4 posting start epoch %d must be < end epoch %d", startEpoch, endEpochExclusive)
	}
	if startEpoch > stateChangePostingMaxEpoch {
		return nil, fmt.Errorf("state history: v4 posting start epoch %d exceeds max epoch %d", startEpoch, stateChangePostingMaxEpoch)
	}
	cappedEnd := endEpochExclusive
	if cappedEnd > stateChangePostingMaxEpoch+1 {
		cappedEnd = stateChangePostingMaxEpoch + 1
	}
	count := cappedEnd - startEpoch
	const maxPerEpochSlices = 1024
	if count > maxPerEpochSlices {
		slice, err := StateHistoryPostingV4EpochCompactSlice(startEpoch, cappedEnd)
		if err != nil {
			return nil, err
		}
		return []PhysicalSpaceRange{slice}, nil
	}
	slices := make([]PhysicalSpaceRange, 0, int(count))
	for epoch := startEpoch; epoch < cappedEnd; epoch++ {
		slice, err := StateHistoryPostingV4EpochCompactSlice(epoch, epoch+1)
		if err != nil {
			return nil, err
		}
		slices = append(slices, slice)
	}
	return slices, nil
}

// IsValidStateHistoryPostingCompactRange reports whether [start, limit) is a
// non-empty half-open key range strictly contained within the v3 posting, v4
// posting, or key-directory keyspace.
func IsValidStateHistoryPostingCompactRange(start, limit []byte) bool {
	if len(start) == 0 || len(limit) == 0 || bytes.Compare(start, limit) >= 0 {
		return false
	}
	postingStart, postingLimit, dirStart, dirLimit := StateHistoryPostingKeyspaceBounds()
	v4Start, v4Limit := StateHistoryPostingV4KeyspaceBounds()
	inPosting := bytes.Compare(start, postingStart) >= 0 && bytes.Compare(limit, postingLimit) <= 0
	inPostingV4 := bytes.Compare(start, v4Start) >= 0 && bytes.Compare(limit, v4Limit) <= 0
	inDirectory := bytes.Compare(start, dirStart) >= 0 && bytes.Compare(limit, dirLimit) <= 0
	return inPosting || inPostingV4 || inDirectory
}

// StateHistoryPostingCompactSlices partitions state-change-posting-v3-*,
// state-change-posting-v4-*, and state-change-keys-v3-* into bounded disjoint
// half-open compaction slices so online idle compaction can reclaim tombstoned
// SSTs incrementally and stop promptly between slices.
//
// Legacy v3 posting keys start with a uniform 32-byte SHA-256 digest and split
// cleanly on the first digest byte into 256 equal slices. Epoch-prefixed v4
// posting keys reclaim expired epochs via DeleteRange and compact as one coarse
// range. Directory keys embed the latest schema prefix ("kv3-",
// "state-account-latest-v1-", "state-kv-generation-v2-") before the 20-byte
// AccountID, so each known sub-prefix splits into 256 slices on AccountID[0]
// while residual boundary gaps preserve 100% keyspace coverage.
func StateHistoryPostingCompactSlices() []PhysicalSpaceRange {
	slices := make([]PhysicalSpaceRange, 0, 256*4+5)
	slices = appendPrefixByteSlices(slices, "state_change_posting", stateChangePostingPrefix)
	v4Start, v4End := StateHistoryPostingV4KeyspaceBounds()
	slices = append(slices, PhysicalSpaceRange{
		Name:  "state_change_posting_v4",
		Start: v4Start,
		End:   v4End,
	})

	dirStart := bytes.Clone(stateChangeKeyDirectoryPrefix)
	dirEnd := prefixUpperBound(stateChangeKeyDirectoryPrefix)
	subPrefixes := [...]struct {
		name   string
		prefix []byte
	}{
		{"state_change_directory_kv", append(bytes.Clone(stateChangeKeyDirectoryPrefix), stateKVLatestPrefix...)},
		{"state_change_directory_account", append(bytes.Clone(stateChangeKeyDirectoryPrefix), stateAccountLatestPrefix...)},
		{"state_change_directory_generation", append(bytes.Clone(stateChangeKeyDirectoryPrefix), stateKVGenerationPrefix...)},
	}
	cursor := dirStart
	for _, sub := range subPrefixes {
		if bytes.Compare(cursor, sub.prefix) < 0 {
			slices = append(slices, PhysicalSpaceRange{
				Name:  "state_change_directory_gap",
				Start: bytes.Clone(cursor),
				End:   bytes.Clone(sub.prefix),
			})
		}
		slices = appendPrefixByteSlices(slices, sub.name, sub.prefix)
		cursor = prefixUpperBound(sub.prefix)
	}
	if bytes.Compare(cursor, dirEnd) < 0 {
		slices = append(slices, PhysicalSpaceRange{
			Name:  "state_change_directory_gap",
			Start: bytes.Clone(cursor),
			End:   bytes.Clone(dirEnd),
		})
	}
	return slices
}

func appendPrefixByteSlices(dst []PhysicalSpaceRange, name string, prefix []byte) []PhysicalSpaceRange {
	upper := prefixUpperBound(prefix)
	for b := 0; b < 256; b++ {
		var start []byte
		if b == 0 {
			start = bytes.Clone(prefix)
		} else {
			start = make([]byte, len(prefix)+1)
			copy(start, prefix)
			start[len(prefix)] = byte(b)
		}
		var end []byte
		if b < 255 {
			end = make([]byte, len(prefix)+1)
			copy(end, prefix)
			end[len(prefix)] = byte(b + 1)
		} else {
			end = bytes.Clone(upper)
		}
		dst = append(dst, PhysicalSpaceRange{
			Name:  name,
			Start: start,
			End:   end,
		})
	}
	return dst
}
