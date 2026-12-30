package forks

import (
	"encoding/binary"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/params"
)

// PassVersion is a stateless variant of ForkController.Pass for callers
// that hold a KV reader (e.g. actuators via ctx.DB) but not a
// *ForkController. Same activation rules: hardForkTime ceil-aligned to
// the maintenance interval AND >= ceil(rate% * length) slots voting
// VoteUpgrade for versions > Version4_0; legacy versions require every
// slot upgraded.
//
// The rawdb reader is the legacy/stateless entry point. Production actuators and
// block processing should use PassVersionFromStore with StateDB so the bitmap is
// read from the rooted SystemForkVote domain.
func PassVersion(db ethdb.KeyValueReader, version int32, latestBlockTime, maintenanceIntervalMs int64) bool {
	return PassVersionFromStore(rawDBForkStatsReader{db: db}, version, latestBlockTime, maintenanceIntervalMs)
}

type rawDBForkStatsReader struct {
	db ethdb.KeyValueReader
}

func (s rawDBForkStatsReader) ReadForkStats(version int32) []byte {
	return rawdb.ReadForkStats(s.db, version)
}

// PassVersionFromStore is the typed-store variant of PassVersion.
func PassVersionFromStore(store ForkStatsReader, version int32, latestBlockTime, maintenanceIntervalMs int64, nile ...bool) bool {
	passed, err := passVersionChecked(store, version, latestBlockTime, maintenanceIntervalMs, nile...)
	return err == nil && passed
}

func passVersionChecked(store ForkStatsReader, version int32, latestBlockTime, maintenanceIntervalMs int64, nile ...bool) (bool, error) {
	vp, ok := lookupNetworkVersion(version, len(nile) > 0 && nile[0])
	if !ok {
		return false, nil
	}
	return passVersionParam(store, vp, latestBlockTime, maintenanceIntervalMs)
}

func passVersionParam(store ForkStatsReader, vp VersionParam, latestBlockTime, maintenanceIntervalMs int64) (bool, error) {
	if vp.Value == VersionEnergyLimit {
		passed, configured, err := energyLimitPass(store, 0, false, 0, false)
		if configured || err != nil {
			return passed, err
		}
	}
	stats, err := readForkStatsChecked(store, vp.Value)
	if err != nil {
		return false, err
	}
	return passFromStats(stats, vp, latestBlockTime, maintenanceIntervalMs), nil
}

// energyLimitPass resolves the height-only version 5 gate without ever
// interpreting a block timestamp as a height. A controller's explicit
// threshold and height take priority. Stateless readers can implement
// EnergyLimitForkBlockNum and LatestBlockHeaderNumber. The legacy KV path
// reads the persisted DP height and uses Java's default threshold when
// none was supplied. Bitmap-only stores keep the legacy behavior.
func energyLimitPass(store ForkStatsReader, height int64, hasHeight bool, threshold int64, configured bool) (bool, bool, error) {
	var source any = store
	switch s := store.(type) {
	case rawDBForkStatsReader:
		source = s.db
	case rawDBForkStatsStore:
		source = s.db
	}
	if cfg, ok := source.(interface{ EnergyLimitForkBlockNum() int64 }); ok && !configured {
		threshold, configured = cfg.EnergyLimitForkBlockNum(), true
	}
	if !hasHeight {
		switch s := source.(type) {
		case interface{ LatestBlockHeaderNumber() int64 }:
			height, hasHeight = s.LatestBlockHeaderNumber(), true
		case ethdb.KeyValueReader:
			raw, found, err := rawdb.ReadDynamicPropertyStrict(s, "latest_block_header_number")
			if err != nil {
				return false, true, err
			}
			if found {
				if len(raw) != 8 {
					return false, true, fmt.Errorf("invalid latest block height length %d", len(raw))
				}
				height, hasHeight = int64(binary.BigEndian.Uint64(raw)), true
			}
		}
		if err := statsError(source); err != nil {
			return false, true, err
		}
		if hasHeight && !configured {
			threshold, configured = params.DefaultBlockNumForEnergyLimit, true
		}
	}
	return height >= threshold, configured, nil
}

// PassVersionFromStoreWithRate evaluates a wire version with a chain-specific
// quorum rate. Nile assigned different releases to wire versions 33 and 34
// before those enum values were finalised on mainnet, so their rates are also
// reversed (v33=80%, v34=70%). The stored bitmap remains keyed by the raw wire
// version; only the quorum parameter is overridden.
func PassVersionFromStoreWithRate(store ForkStatsReader, version int32, latestBlockTime, maintenanceIntervalMs int64, hardForkRate int) bool {
	vp, ok := lookupVersion(version)
	if !ok {
		return false
	}
	vp.HardForkRate = hardForkRate
	passed, err := passVersionParam(store, vp, latestBlockTime, maintenanceIntervalMs)
	return err == nil && passed
}
