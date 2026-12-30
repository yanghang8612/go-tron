package core

import (
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/params"
)

type cachedForkStatsStore struct {
	statedb *state.StateDB
	cache   map[int32][]byte
}

func (s *cachedForkStatsStore) Error() error { return s.statedb.Error() }

func (s *cachedForkStatsStore) ReadForkStatsStrict(version int32) ([]byte, error) {
	if err := s.Error(); err != nil {
		return nil, err
	}
	if cached, ok := s.cache[version]; ok {
		return cloneForkStats(cached), nil
	}
	stats, _, err := s.statedb.ReadForkStatsStrict(version)
	if err != nil {
		return nil, err
	}
	if err := s.Error(); err != nil {
		return nil, err
	}
	s.cache[version] = cloneForkStats(stats)
	return stats, nil
}

func (s *cachedForkStatsStore) ReadForkStats(version int32) []byte {
	stats, _ := s.ReadForkStatsStrict(version)
	return stats
}

func (s *cachedForkStatsStore) ReadForkStatsBatch(versions []int32) map[int32][]byte {
	out := make(map[int32][]byte, len(versions))
	for _, version := range versions {
		stats, err := s.ReadForkStatsStrict(version)
		if err != nil {
			return nil
		}
		if stats != nil {
			out[version] = stats
		}
	}
	return out
}

func (s *cachedForkStatsStore) WriteForkStats(version int32, stats []byte) {
	if s.Error() != nil {
		return
	}
	s.statedb.WriteForkStatsFinal(version, stats)
	if s.Error() == nil {
		s.cache[version] = cloneForkStats(stats)
	}
}

func cloneForkStats(stats []byte) []byte {
	if stats == nil {
		return nil
	}
	out := make([]byte, len(stats))
	copy(out, stats)
	return out
}

func (bc *BlockChain) forkControllerForState(statedb *state.StateDB) *forks.ForkController {
	if bc.forkStatsCache == nil {
		bc.forkStatsCache = make(map[int32][]byte, len(forks.KnownVersions))
	}
	bc.stateForkStatsStore.statedb = statedb
	bc.stateForkStatsStore.cache = bc.forkStatsCache
	if bc.stateForkController == nil {
		bc.stateForkController = forks.NewForkControllerFromStore(&bc.stateForkStatsStore, bc.effectiveGenesisHash() == params.NileGenesisHash)
		bc.stateForkController.SetEnergyLimitForkBlockNum(bc.config.EnergyLimitForkBlockNum())
	}
	return bc.stateForkController
}

func (bc *BlockChain) clearForkStatsCache() {
	for version := range bc.forkStatsCache {
		delete(bc.forkStatsCache, version)
	}
}
