package rawdb

import (
	"errors"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
)

func directHistoryMemTableBudget(cacheMiB int) (memTableBytes uint64, stopWritesThreshold int) {
	// History workloads are write/compaction/scan dominated (observed ~2%
	// block-cache hit rate). With a >=512 MiB cache budget, 64 MiB memtables
	// halve L0 flush frequency and L0 SST churn; capping the queued memtable
	// threshold at 5 keeps worst-case memtable reservations <= 320 MiB so the
	// 512 MiB history cache always retains >=192 MiB for SST index/data blocks.
	if cacheMiB >= 512 {
		return 64 << 20, 5
	}
	return 32 << 20, 0
}

// NewDirectHistoryPebbleDB opens the history partition used by normal block
// processing. Its independent cache budget and metrics namespace keep the two
// engines observable, while its write budget supports foreground history writes.
func NewDirectHistoryPebbleDB(path string, cache, handles int, readOnly bool) (ethdb.KeyValueStore, error) {
	if path == "" || cache <= 0 || handles <= 0 {
		return nil, errors.New("rawdb: invalid direct history database options")
	}
	tune := pebbledb.DefaultOptions()
	tune.EnableL6Filter = false
	tune.MemTableSizeBytes, tune.MemTableStopWritesThreshold = directHistoryMemTableBudget(cache)
	// History keys are append-only / epoch-range-deleted with minimal random L6
	// overlap; keeping L0..L5 uncompressed (Zstd on L6 only) eliminates L4+L5
	// Zstd rewrite churn (~83% of history compaction bytes) without an L5->L6
	// random-key fanout cliff.
	tune.MinZstdLevel = 6
	tune.MaxConcurrentCompactions = 2
	if !readOnly {
		var err error
		tune, err = withDiskSpaceObservation(tune)
		if err != nil {
			return nil, err
		}
	}
	db, err := pebbledb.New(path, cache, handles, "history/", readOnly, tune)
	if err != nil {
		return nil, err
	}
	if err := CheckNoLegacyStateChangePostingV3(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}
