package conformance

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"google.golang.org/protobuf/proto"
)

// SnapshotStorage accepts logical TVM slots. Dumps retain the exact legacy
// or optimized row key, including zero shadows, without needing preimages.
type SnapshotStorage struct {
	Address  string `json:"address"`
	Key      string `json:"key"`
	Value    string `json:"value"`
	Physical bool   `json:"physical,omitempty"`
}

type fixtureDB struct {
	ethdb.Database
	hashes map[uint64]tcommon.Hash
}

func (db *fixtureDB) BlockHashByNumberStrict(n uint64) (tcommon.Hash, bool, error) {
	if h, ok := db.hashes[n]; ok {
		return h, true, nil
	}
	return rawdb.ReadBlockHashByNumberStrict(db.Database, n)
}

func (db *fixtureDB) BlockHashByNumber(n uint64) (tcommon.Hash, bool) {
	h, ok, err := db.BlockHashByNumberStrict(n)
	return h, ok && err == nil
}

type fixtureExtras struct {
	Contracts       []SeedContract    `json:"contracts,omitempty"`
	ContractStorage []SnapshotStorage `json:"contractStorage,omitempty"`
	BlockHashes     map[uint64]string `json:"blockHashes,omitempty"`
}

func collectExtras(sdb *state.StateDB, db ethdb.KeyValueStore, addrs []tcommon.Address) (out fixtureExtras, err error) {
	if err := sdb.Error(); err != nil {
		return out, err
	}
	if f, ok := db.(*fixtureDB); ok && len(f.hashes) > 0 {
		out.BlockHashes = make(map[uint64]string, len(f.hashes))
		for n, h := range f.hashes {
			out.BlockHashes[n] = hex.EncodeToString(h[:])
		}
	}
	// SetState can still be in the logical slot overlay. Materialize a copy
	// into a throwaway layer so digesting never commits the caller's state.
	cp, err := sdb.Copy()
	if err != nil {
		return out, err
	}
	overlay := blockbuffer.New(db)
	overlay.BeginBlock(tcommon.Hash{}, 1)
	defer overlay.Discard()
	cp.SetAccountKVIndexStore(overlay)
	cp.SetStateCodeReader(overlay)
	if _, err := cp.Commit(); err != nil {
		return out, err
	}
	ordered := slices.Clone(addrs)
	slices.SortFunc(ordered, func(a, b tcommon.Address) int { return bytes.Compare(a[:], b[:]) })
	for _, a := range ordered {
		addr := hex.EncodeToString(a[:])
		if c := sdb.GetContract(a); c != nil {
			b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(c)
			if err != nil {
				return out, err
			}
			raw, err := json.Marshal(b)
			if err != nil {
				return out, err
			}
			out.Contracts = append(out.Contracts, SeedContract{Address: addr, Raw: raw})
		}
		if err := cp.IterateAccountKV(a, kvdomains.ContractStorage, nil, func(k, v []byte) (bool, error) {
			out.ContractStorage = append(out.ContractStorage, SnapshotStorage{Address: addr, Key: hex.EncodeToString(k), Value: hex.EncodeToString(v), Physical: true})
			return true, nil
		}); err != nil {
			return out, err
		}
	}
	if err := cp.Error(); err != nil {
		return out, err
	}
	return out, sdb.Error()
}
