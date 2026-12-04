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

// IsValidStateHistoryPostingCompactRange reports whether [start, limit) is a
// non-empty half-open key range strictly contained within either the posting or
// key-directory keyspace.
func IsValidStateHistoryPostingCompactRange(start, limit []byte) bool {
	if len(start) == 0 || len(limit) == 0 || bytes.Compare(start, limit) >= 0 {
		return false
	}
	postingStart, postingLimit, dirStart, dirLimit := StateHistoryPostingKeyspaceBounds()
	inPosting := bytes.Compare(start, postingStart) >= 0 && bytes.Compare(limit, postingLimit) <= 0
	inDirectory := bytes.Compare(start, dirStart) >= 0 && bytes.Compare(limit, dirLimit) <= 0
	return inPosting || inDirectory
}

// StateHistoryPostingCompactSlices partitions both state-change-posting-v3-*
// and state-change-keys-v3-* into bounded disjoint half-open compaction slices
// so online idle compaction can reclaim tombstoned SSTs incrementally and stop
// promptly between slices.
//
// Posting keys start with a uniform 32-byte SHA-256 digest and split cleanly on
// the first digest byte into 256 equal slices. Directory keys embed the latest
// schema prefix ("kv3-", "state-account-latest-v1-", "state-kv-generation-v2-")
// before the 20-byte AccountID, so each known sub-prefix splits into 256 slices
// on AccountID[0] while residual boundary gaps preserve 100% keyspace coverage.
func StateHistoryPostingCompactSlices() []PhysicalSpaceRange {
	slices := make([]PhysicalSpaceRange, 0, 256*4+4)
	slices = appendPrefixByteSlices(slices, "state_change_posting", stateChangePostingPrefix)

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
