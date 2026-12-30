package rawdb

import (
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

// WriteGenesisBlackholeAddress stores chain configuration outside rooted state.
func WriteGenesisBlackholeAddress(db ethdb.KeyValueWriter, addr common.Address) error {
	if !addr.ValidPrefix() {
		return fmt.Errorf("rawdb: invalid genesis blackhole prefix %x", addr[0])
	}
	return db.Put(genesisBlackholeAddrKey, addr[:])
}

func ReadGenesisBlackholeAddress(db ethdb.KeyValueReader) (common.Address, bool) {
	addr, ok, err := ReadGenesisBlackholeAddressStrict(db)
	return addr, ok && err == nil
}

func ReadGenesisBlackholeAddressStrict(db ethdb.KeyValueReader) (common.Address, bool, error) {
	raw, ok, err := readPresentValue(db, genesisBlackholeAddrKey, "genesis blackhole address")
	if err != nil || !ok {
		return common.Address{}, ok, err
	}
	if len(raw) != common.AddressLength || !common.Address(raw).ValidPrefix() {
		return common.Address{}, true, fmt.Errorf("rawdb: invalid genesis blackhole address")
	}
	return common.Address(raw), true, nil
}

// ReadGenesisBlockHashStrict reads canonical block #0's hash (genesis b-0 is
// hot-pinned across rolling ancient expiry, and ChainDB views also fall back to
// AncientReader).
func ReadGenesisBlockHashStrict(db ethdb.KeyValueReader) (common.Hash, bool, error) {
	return ReadBlockHashByNumberStrict(db, 0)
}
