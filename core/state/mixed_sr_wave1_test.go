package state

import (
	"bytes"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// P1-18: Concurrent StateDB.Copy() workers sharing an attached CommitScope must
// not race on commitScopeLatestReader.state / storagePendingResolved.
func TestWave1_StateDBCopyCommitScopeNoRace(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	buf := blockbuffer.New(diskdb)
	sdb := NewDatabase(diskdb)
	st, err := New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	st.SetAccountKVIndexStore(buf)

	scope := st.NewCommitScope()
	defer scope.Discard()

	buf.BeginBlock(tcommon.Hash{1}, 1)
	contract := tcommon.Address{0x41, 0x01}
	slot := tcommon.Hash{0x07}
	val := tcommon.Hash{0x99}
	st.CreateAccount(contract, corepb.AccountType_Contract)
	st.SetState(contract, slot, val)
	if _, _, err := st.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 1}); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	// Seed a pending ContractStorage entry in scope.latestWriter by committing block 2
	// without flushing latest, then take 4 copies and read concurrently under -race.
	buf.BeginBlock(tcommon.Hash{2}, 2)
	st.SetState(contract, tcommon.Hash{0x08}, tcommon.Hash{0x88})
	if _, _, err := st.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 2}); err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		cp, err := st.Copy()
		if err != nil {
			t.Fatalf("Copy: %v", err)
		}
		wg.Add(1)
		go func(c *StateDB) {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				if got := c.GetState(contract, tcommon.Hash{0x08}); got != (tcommon.Hash{0x88}) {
					t.Errorf("concurrent GetState = %x, want %x", got, tcommon.Hash{0x88})
					return
				}
				_ = c.GetBalance(contract)
			}
		}(cp)
	}
	wg.Wait()
}

// P1-19: JavaAccountStateRoot must record accounts touched only via KV-migrated
// AccountStore domains (e.g. AccountAssetV2, AccountPermissionAux).
func TestWave1_JavaAccountStateRootTracksAccountKVDomains(t *testing.T) {
	st := newTestStateDB(t)
	addr := tcommon.Address{0x41, 0x11}
	st.CreateAccount(addr, corepb.AccountType_Normal)
	st.AddBalance(addr, 12345)

	// Start journal mark AFTER initial balance setup.
	mark := st.JournalMark()
	if err := st.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("1000001"), []byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	root, err := st.JavaAccountStateRoot(tcommon.Hash{}, mark)
	if err != nil {
		t.Fatal(err)
	}
	if root == (tcommon.Hash{}) || root == tcommon.Hash(normalizeJavaAccountRoot(tcommon.Hash{})) {
		t.Fatalf("JavaAccountStateRoot ignored AccountAssetV2 mutation: got empty root %x", root)
	}
}

// P0-C1: Direct WriteStateCode must invalidate blockbuffer baseReadCache negative misses.
func TestWave1_WriteStateCodeInvalidatesNegativeBaseReadCache(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	buf := blockbuffer.New(diskdb)
	buf.SetBaseReadCacheSize(1 << 20)
	sdb := NewDatabase(diskdb)
	st, err := New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	st.SetStateCodeReader(buf)

	code := []byte{0x60, 0x01, 0x60, 0x02, 0x01, 0x00}
	hash := tcommon.Keccak256(code)

	// Perform multiple reads before code exists to populate any negative miss cache.
	for i := 0; i < 4; i++ {
		if got := rawdb.ReadStateCodeImmutable(buf, hash); len(got) != 0 {
			t.Fatalf("expected miss before write, got %x", got)
		}
	}
	if err := st.writeStateCode(hash, code); err != nil {
		t.Fatalf("writeStateCode: %v", err)
	}
	got := rawdb.ReadStateCodeImmutable(buf, hash)
	if !bytes.Equal(got, code) {
		t.Fatalf("ReadStateCodeImmutable after WriteStateCode = %x, want %x", got, code)
	}
}
