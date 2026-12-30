package dbcompare

import (
	"bytes"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func writeStorageContract(t *testing.T, db ethdb.KeyValueWriter, meta *contractpb.SmartContract) {
	t.Helper()
	writeGtronAccount(t, db, &corepb.Account{Address: meta.ContractAddress, Type: corepb.AccountType_Contract})
	data, err := statecodec.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(db, tcommon.BytesToAddress(meta.ContractAddress), 0, kvdomains.ContractMetadata, []byte("meta"), data); err != nil {
		t.Fatal(err)
	}
}

func TestStorageRowOwnershipBothModes(t *testing.T) {
	owner, other := tcommon.BytesToAddress(address(1)), tcommon.BytesToAddress(address(2))
	for _, mode := range []string{"bucket", "full-index"} {
		for _, tc := range []struct {
			name                                                                     string
			legacy, zero, duplicate, salted, missingContract, wrongSalt, nonContract bool
		}{
			{name: "misplaced"},
			{name: "misplaced-zero-mask", zero: true, salted: true},
			{name: "misplaced-legacy", legacy: true},
			{name: "duplicate-legacy", legacy: true, duplicate: true},
			{name: "duplicate-optimized", duplicate: true, salted: true},
			{name: "missing-live-contract", missingContract: true},
			{name: "normal-account-with-contract-metadata", nonContract: true},
			{name: "stale-deployment", salted: true, wrongSalt: true},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				gtron, java, contracts := rawdb.NewMemoryDatabase(), rawdb.NewMemoryDatabase(), rawdb.NewMemoryDatabase()
				meta := &contractpb.SmartContract{ContractAddress: owner.Bytes()}
				if tc.salted {
					meta.TrxHash = bytes.Repeat([]byte{7}, 32)
				}
				writeJavaProto(t, contracts, owner.Bytes(), meta)
				if tc.wrongSalt {
					writeStorageContract(t, gtron, &contractpb.SmartContract{ContractAddress: owner.Bytes()})
				} else if !tc.missingContract {
					writeStorageContract(t, gtron, meta)
				}
				if tc.nonContract {
					writeGtronAccount(t, gtron, &corepb.Account{Address: owner.Bytes()})
				}
				misplaced := !tc.missingContract && !tc.wrongSalt && !tc.nonContract
				second := &contractpb.SmartContract{ContractAddress: other.Bytes()}
				writeJavaProto(t, contracts, other.Bytes(), second)
				writeStorageContract(t, gtron, second)
				slot := tcommon.Hash{1}
				key := state.OptimizedStorageRowKey(owner, slot, meta)
				if tc.legacy {
					legacy := state.LegacyStorageRowKey(owner, slot, meta)
					key = legacy[:]
				}
				value := make([]byte, 32)
				if !tc.zero {
					value[31] = 9
				}
				if err := java.Put(key, value); err != nil {
					t.Fatal(err)
				}
				put := func(addr tcommon.Address, generation uint64) {
					t.Helper()
					if err := rawdb.WriteStateKVLatest(gtron, addr, generation, kvdomains.ContractStorage, key, value); err != nil {
						t.Fatal(err)
					}
				}
				if tc.duplicate || !misplaced {
					put(owner, 0)
				}
				if misplaced {
					put(other, 0)
				}
				put(other, 1) // stale generations must not create duplicate diagnostics
				c := &comparer{opts: Options{StorageMode: mode, MaxDifferences: 10, TmpDir: t.TempDir()}, report: new(Report)}
				if err := c.compareStorageRows(gtron, java, contracts); err != nil {
					t.Fatal(err)
				}
				got := c.report.Stores[0]
				if got.Different != 1 || got.Equal != 0 || len(c.report.Differences) != 1 {
					t.Fatalf("result=%+v diffs=%+v", got, c.report.Differences)
				}
				diff := c.report.Differences[0]
				want := "owner mismatch"
				if tc.duplicate {
					want = "duplicate physical key"
				}
				if diff.Key != printableKey(key) || !strings.Contains(diff.Detail, want) || !strings.Contains(diff.Detail, owner.Hex()) || (misplaced && !strings.Contains(diff.Detail, other.Hex())) {
					t.Fatalf("missing physical key or owner diagnostics: %+v", diff)
				}
			})
		}
	}
}
