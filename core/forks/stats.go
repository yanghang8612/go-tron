package forks

import (
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// ForkStatsStrictReader is an optional extension. A missing bitmap is
// (nil, nil), while an unreadable bitmap must never be initialized as missing.
type ForkStatsStrictReader interface {
	ReadForkStatsStrict(version int32) ([]byte, error)
}

func statsError(store any) error {
	if s, ok := store.(interface{ Error() error }); ok {
		return s.Error()
	}
	return nil
}

func readForkStatsChecked(store ForkStatsReader, version int32) ([]byte, error) {
	var stats []byte
	var err error
	switch s := store.(type) {
	case ForkStatsStrictReader:
		stats, err = s.ReadForkStatsStrict(version)
	case *state.StateDB:
		// StateDB.ReadForkStats currently collapses a GetAccountKV error to nil.
		stats, _, err = s.GetAccountKV(common.SystemAccountAddress, kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
	default:
		stats = store.ReadForkStats(version)
	}
	if err == nil {
		err = statsError(store)
	}
	if err != nil {
		return nil, fmt.Errorf("read fork stats v%d: %w", version, err)
	}
	return stats, nil
}

func readRawForkStats(db ethdb.KeyValueReader, version int32) ([]byte, error) {
	if strict, ok := db.(ForkStatsStrictReader); ok {
		return strict.ReadForkStatsStrict(version)
	}
	key := rawdb.ForkStatsStateKey(version)
	present, err := db.Has(key)
	if err != nil || !present {
		return nil, err
	}
	return db.Get(key)
}

func (s rawDBForkStatsStore) ReadForkStatsStrict(version int32) ([]byte, error) {
	return readRawForkStats(s.db, version)
}

func (s rawDBForkStatsReader) ReadForkStatsStrict(version int32) ([]byte, error) {
	return readRawForkStats(s.db, version)
}

func (s rawDBForkStatsStore) Error() error  { return statsError(s.db) }
func (s rawDBForkStatsReader) Error() error { return statsError(s.db) }

// Stage all changes until every required read has succeeded. A late read
// failure must leave even earlier downgrade and reset candidates untouched.
type forkStatsChange struct {
	version int32
	stats   []byte
}

func (fc *ForkController) writeChanges(changes []forkStatsChange) {
	for _, c := range changes {
		fc.store.WriteForkStats(c.version, c.stats)
	}
}
