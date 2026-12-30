package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// forbidHotHistoryPebbleDB wraps a rawdb.StateKVHistoryReader and fails the test
// immediately if any read or iterator touches Pebble direct-history keys
// (state-changeset-v2-*, state-tx-range-v1-*, state-change-posting-v4-*).
type forbidHotHistoryPebbleDB struct {
	rawdb.StateKVHistoryReader
	t *testing.T
}

func (d *forbidHotHistoryPebbleDB) checkKey(op string, key []byte) {
	for _, prefix := range [][]byte{
		[]byte("state-changeset-v2-"),
		[]byte("state-tx-range-v1-"),
		[]byte("state-change-posting-v4-"),
		[]byte("state-change-keys-v3-"),
		[]byte("state-history-index-meta-v1-"),
		[]byte("call-trace-block-v1-"),
		[]byte("call-trace-posting-v1-"),
		[]byte("call-trace-meta-v1-"),
	} {
		if bytes.HasPrefix(key, prefix) {
			d.t.Helper()
			d.t.Fatalf("forbidden Pebble hot-history %s on key %q when ArchiveJournal HotHistoryReader is active", op, string(key))
		}
	}
}

func (d *forbidHotHistoryPebbleDB) Has(key []byte) (bool, error) {
	d.checkKey("Has", key)
	return d.StateKVHistoryReader.Has(key)
}

func (d *forbidHotHistoryPebbleDB) Get(key []byte) ([]byte, error) {
	d.checkKey("Get", key)
	return d.StateKVHistoryReader.Get(key)
}

func (d *forbidHotHistoryPebbleDB) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	if len(prefix) > 0 {
		d.checkKey("NewIterator", prefix)
	}
	return d.StateKVHistoryReader.NewIterator(prefix, start)
}

// mockColdHistory simulates cold V7+V13 segments covering [1..maxBlock] with
// full chronological & keyed StateDomainChange lookups.
type mockColdHistory struct {
	txRanges map[uint64]*rawdb.StateTxRange
	changes  []*rawdb.StateDomainChange
	maxTx    uint64
}

func (m *mockColdHistory) StateTxRangeForBlockContext(_ context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	tr, ok := m.txRanges[blockNum]
	if !ok {
		return nil, false, nil
	}
	cp := *tr
	return &cp, true, nil
}

func (m *mockColdHistory) StateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	return m.StateTxRangeForBlockContext(context.Background(), blockNum)
}

func (m *mockColdHistory) CoveredStateDomainChangeTxRange(fromTxNum, toTxNum uint64) (uint64, bool, error) {
	if m.maxTx == 0 || fromTxNum > m.maxTx {
		return 0, false, nil
	}
	cov := m.maxTx
	if toTxNum < cov {
		cov = toTxNum
	}
	return cov, true, nil
}

func (m *mockColdHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	for _, ch := range m.changes {
		if ch.TxNum < fromTxNum || ch.TxNum > toTxNum {
			continue
		}
		cont, err := fn(ch)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (m *mockColdHistory) IterateStateDomainChangesByKey(
	fromTxNum, toTxNum uint64,
	flatDomain rawdb.StateFlatDomain,
	owner tcommon.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	key []byte,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	for _, ch := range m.changes {
		if ch.TxNum < fromTxNum || ch.TxNum > toTxNum {
			continue
		}
		if ch.FlatDomain != flatDomain || ch.Owner != owner || ch.Generation != generation || ch.Domain != domain || !bytes.Equal(ch.Key, key) {
			continue
		}
		cont, err := fn(ch)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (m *mockColdHistory) IterateStateDomainChangesByPrefix(
	fromTxNum, toTxNum uint64,
	owner tcommon.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	prefix []byte,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	for _, ch := range m.changes {
		if ch.TxNum < fromTxNum || ch.TxNum > toTxNum {
			continue
		}
		if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != owner || ch.Generation != generation || ch.Domain != domain || !bytes.HasPrefix(ch.Key, prefix) {
			continue
		}
		cont, err := fn(ch)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func TestPersistentHistoryReaderFourTierZeroPebbleHotReads(t *testing.T) {
	// Build a 30-block history split across ALL 4 tiers:
	// - Blocks 1..10:  Cold V7+V13 manifest (reclaimed from ArchiveJournal!)
	// - Blocks 11..20: Sealed + active ArchiveJournal extents
	// - Blocks 21..30: Unsolidified blockbuffer layers
	// - Block 30:      Latest state in chaindata (Pebble)
	// And wrap chaindata in forbidHotHistoryPebbleDB to prove ZERO Pebble
	// sc2-/str-/scp4- reads occur for any historical query!
	mem := ethrawdb.NewMemoryDatabase()
	sealLimits := archivejournal.StateSealLimits{
		MaxBlocks:           5,
		MaxTxNums:           512,
		MaxLogicalPrevBytes: 1 << 20,
		MaxRecords:          512,
		MaxFileBytes:        1 << 20,
	}
	journal, err := archivejournal.OpenMemory(archivejournal.Config{
		StateEnabled:       true,
		BulkStateLimits:    sealLimits,
		LiveTipStateLimits: sealLimits,
	})
	if err != nil {
		t.Fatalf("archivejournal.OpenMemory: %v", err)
	}
	defer func() { _ = journal.Close() }()

	buf := blockbuffer.New(mem)
	buf.SetArchiveJournal(journal)

	addr := tcommon.Address{0x41, 0x77}
	addrHash := javaStorageAddressHash(addr, nil)
	var storagePrefix [storageKeyPrefixBytes]byte
	copy(storagePrefix[:], addrHash[:storageKeyPrefixBytes])
	slotAHash := tcommon.Hash{31: 0x01}
	slotBHash := tcommon.Hash{31: 0x02}
	slotA := storageRowKeyWithLayout(slotAHash, storagePrefix, false).Bytes()
	slotB := storageRowKeyWithLayout(slotBHash, storagePrefix, false).Bytes()
	codeV1 := []byte{0x60, 0x01, 0x00}
	codeV2 := []byte{0x60, 0x02, 0x00}

	encodeCore := func(balance int64, gen uint64, codeHash tcommon.Hash) []byte {
		acc := types.NewAccountFromPB(&corepb.Account{
			Address: addr.Bytes(),
			Balance: balance,
			Type:    corepb.AccountType_Contract,
		})
		prep, err := acc.PrepareStorageCoreV4(addr)
		if err != nil {
			t.Fatalf("PrepareStorageCoreV4: %v", err)
		}
		pbBytes, err := acc.AppendPreparedStorageCoreV4(nil, prep)
		if err != nil {
			t.Fatalf("AppendPreparedStorageCoreV4: %v", err)
		}
		env := &StateAccountV3{
			Version:             StateAccountVersion,
			AccountProto:        pbBytes,
			AccountKVRoot:       EmptyKVRoot,
			AccountKVGeneration: gen,
			CodeHash:            codeHash,
		}
		raw, err := env.Encode()
		if err != nil {
			t.Fatalf("StateAccountV3.Encode: %v", err)
		}
		return raw
	}
	encodeSlot := func(v uint64) []byte {
		var b [32]byte
		binary.BigEndian.PutUint64(b[24:], v)
		return b[:]
	}

	cold := &mockColdHistory{txRanges: make(map[uint64]*rawdb.StateTxRange)}
	var (
		prevCoreExists bool
		prevCore       []byte
		prevSlotA      []byte
		prevSlotB      []byte
		prevGen        uint64
		prevGenExists  bool
		prevCodeHash   tcommon.Hash
	)

	// Track expected values at the end of each block 1..30.
	wantBalance := make([]int64, 31)
	wantSlotA := make([][]byte, 31)
	wantSlotB := make([][]byte, 31)
	wantCode := make([][]byte, 31)

	for blockNum := uint64(1); blockNum <= 30; blockNum++ {
		bh := tcommon.Hash{0xAA, byte(blockNum)}
		txNum := blockNum
		tr := &rawdb.StateTxRange{
			BlockNum:   blockNum,
			BlockHash:  bh,
			BeginTxNum: txNum,
			EndTxNum:   txNum,
		}
		var changes []*rawdb.StateDomainChange
		var seq uint64 = 1
		addChange := func(ch *rawdb.StateDomainChange) {
			ch.BlockNum = blockNum
			ch.TxNum = txNum
			ch.Seq = seq
			seq++
			changes = append(changes, ch)
		}

		// Block 15 recreates the account (bumping KV generation 0 -> 1 and changing code).
		newGen := prevGen
		newCodeHash := prevCodeHash
		if blockNum == 1 {
			newCodeHash = tcommon.Keccak256(codeV1)
			_ = rawdb.WriteStateCode(mem, newCodeHash, codeV1)
		}
		if blockNum == 15 {
			newGen = 1
			newCodeHash = tcommon.Keccak256(codeV2)
			_ = rawdb.WriteStateCode(mem, newCodeHash, codeV2)
			var prevGenBytes []byte
			if prevGenExists {
				prevGenBytes = rawdb.EncodeStateKVGenerationValue(prevGen)
			}
			addChange(&rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVGeneration,
				Owner:      addr,
				PrevExists: prevGenExists,
				Prev:       prevGenBytes,
			})
			// Record deletion of old generation=0 storage rows at block 15
			// (matching real StateDB selfdestruct + recreate semantics).
			addChange(&rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      addr,
				Generation: 0,
				Domain:     kvdomains.ContractStorage,
				Key:        slotA,
				PrevExists: true,
				Prev:       append([]byte(nil), prevSlotA...),
			})
			addChange(&rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      addr,
				Generation: 0,
				Domain:     kvdomains.ContractStorage,
				Key:        slotB,
				PrevExists: true,
				Prev:       append([]byte(nil), prevSlotB...),
			})
			prevGen = newGen
			prevGenExists = true
		}

		newBal := int64(blockNum * 1000)
		newCore := encodeCore(newBal, newGen, newCodeHash)
		addChange(&rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      addr,
			PrevExists: prevCoreExists,
			Prev:       append([]byte(nil), prevCore...),
		})
		prevCoreExists = true
		prevCore = newCore
		prevCodeHash = newCodeHash

		// Update slotA every block and slotB on even blocks.
		newSlotA := encodeSlot(blockNum * 10)
		var prevA []byte
		if blockNum != 15 {
			prevA = prevSlotA
		}
		addChange(&rawdb.StateDomainChange{
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      addr,
			Generation: newGen,
			Domain:     kvdomains.ContractStorage,
			Key:        slotA,
			PrevExists: len(prevA) > 0,
			Prev:       append([]byte(nil), prevA...),
		})
		prevSlotA = newSlotA

		if blockNum%2 == 0 || blockNum == 15 {
			newSlotB := encodeSlot(blockNum * 100)
			var prevB []byte
			if blockNum != 15 {
				prevB = prevSlotB
			}
			addChange(&rawdb.StateDomainChange{
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      addr,
				Generation: newGen,
				Domain:     kvdomains.ContractStorage,
				Key:        slotB,
				PrevExists: len(prevB) > 0,
				Prev:       append([]byte(nil), prevB...),
			})
			prevSlotB = newSlotB
		}

		wantBalance[blockNum] = newBal
		wantSlotA[blockNum] = append([]byte(nil), prevSlotA...)
		wantSlotB[blockNum] = append([]byte(nil), prevSlotB...)
		if blockNum < 15 {
			wantCode[blockNum] = codeV1
		} else {
			wantCode[blockNum] = codeV2
		}

		if blockNum <= 10 {
			cp := *tr
			cold.txRanges[blockNum] = &cp
			cold.changes = append(cold.changes, changes...)
			cold.maxTx = txNum
		}

		frame, err := archivejournal.EncodeStateBlockFrame(tr, changes)
		if err != nil {
			t.Fatalf("EncodeStateBlockFrame(%d): %v", blockNum, err)
		}
		buf.BeginBlock(bh, blockNum)
		if err := rawdb.WriteStateAccountLatest(buf, addr, newCore); err != nil {
			t.Fatalf("WriteStateAccountLatest(%d): %v", blockNum, err)
		}
		if prevGenExists {
			if err := rawdb.WriteStateKVGeneration(buf, addr, newGen); err != nil {
				t.Fatalf("WriteStateKVGeneration(%d): %v", blockNum, err)
			}
		}
		if blockNum == 15 {
			_ = rawdb.DeleteStateKVLatest(buf, addr, 0, kvdomains.ContractStorage, slotA)
			_ = rawdb.DeleteStateKVLatest(buf, addr, 0, kvdomains.ContractStorage, slotB)
		}
		if err := rawdb.WriteStateKVLatest(buf, addr, newGen, kvdomains.ContractStorage, slotA, prevSlotA); err != nil {
			t.Fatalf("WriteStateKVLatest slotA(%d): %v", blockNum, err)
		}
		if len(prevSlotB) > 0 {
			if err := rawdb.WriteStateKVLatest(buf, addr, newGen, kvdomains.ContractStorage, slotB, prevSlotB); err != nil {
				t.Fatalf("WriteStateKVLatest slotB(%d): %v", blockNum, err)
			}
		}
		if err := buf.SetActiveHistoryData(&blockbuffer.LayerHistoryData{
			BlockNum:      blockNum,
			BlockHash:     bh,
			BeginTxNum:    tr.BeginTxNum,
			EndTxNum:      tr.EndTxNum,
			StateFrame:    frame,
			StateRowCount: uint32(len(changes)),
		}); err != nil {
			t.Fatalf("SetActiveHistoryData(%d): %v", blockNum, err)
		}
		buf.CommitBlock()
	}

	// Flush blocks 1..20 into ArchiveJournal + chaindata, leaving 21..30 unsolidified in blockbuffer.
	if err := buf.FlushUpTo(20, mem); err != nil {
		t.Fatalf("FlushUpTo(20): %v", err)
	}
	// Reclaim blocks 1..10 from ArchiveJournal (now served strictly by Cold V7+V13!).
	removed, _, err := journal.ReclaimStateUpTo(10)
	if err != nil {
		t.Fatalf("ReclaimStateUpTo(10): %v", err)
	}
	if removed == 0 {
		t.Fatal("expected ReclaimStateUpTo(10) to remove sealed extents covering blocks 1..10")
	}

	// Capture a zero-gap pinned HotHistoryView over [journal 11..20 + buffer 21..30]
	// and wrap the latest-state base store in forbidHotHistoryPebbleDB.
	hv, releaseHV := buf.NewHotHistoryView(30)
	defer releaseHV()
	guardedBuf := &forbidHotHistoryPebbleDB{StateKVHistoryReader: buf, t: t}

	reader := NewPersistentHistoryReaderWithColdHistory(guardedBuf, nil, 30, cold)
	reader.SetHotHistoryReader(hv)
	if err := reader.SetHotHistoryBlockRange(1, 30); err != nil {
		t.Fatalf("SetHotHistoryBlockRange: %v", err)
	}

	state := newTestStateDB(t)
	state.SetHistoricalLatestView(reader, 30)
	tx := state.TemporalDomains(30)
	defer tx.Close()
	// An earlier bound view still unwinds from the physical head.
	older := newTestStateDB(t)
	older.SetHistoricalLatestView(reader, 20)
	olderTx := older.TemporalDomains(20)
	defer olderTx.Close()
	if raw, found, err := olderTx.GetAsOf(addr, kvdomains.ContractStorage, slotA, 14); err != nil || !found || !bytes.Equal(raw, wantSlotA[14]) {
		t.Fatalf("earlier view historical slot = %x/%v/%v, want %x", raw, found, err, wantSlotA[14])
	}

	// Verify EVERY SINGLE block across all 4 tiers (1..10 cold, 11..20 journal,
	// 21..30 unsolidified blockbuffer, 30 latest)!
	for b := uint64(1); b <= 30; b++ {
		if b < 30 {
			raw, found, err := tx.GetAsOf(addr, kvdomains.ContractStorage, slotA, b)
			if err != nil || !found || !bytes.Equal(raw, wantSlotA[b]) {
				t.Fatalf("temporal slot at %d = %x/%v/%v, want %x", b, raw, found, err, wantSlotA[b])
			}
		}
		bal, err := reader.BalanceAt(addr, b)
		if err != nil {
			t.Fatalf("BalanceAt(block=%d): %v", b, err)
		}
		if bal != wantBalance[b] {
			t.Fatalf("BalanceAt(block=%d) = %d, want %d", b, bal, wantBalance[b])
		}
		acc, err := reader.AccountAt(addr, b)
		if err != nil {
			t.Fatalf("AccountAt(block=%d): %v", b, err)
		}
		if acc == nil || acc.Balance() != wantBalance[b] {
			t.Fatalf("AccountAt(block=%d) balance = %v, want %d", b, acc, wantBalance[b])
		}
		code, err := reader.CodeAt(addr, b)
		if err != nil {
			t.Fatalf("CodeAt(block=%d): %v", b, err)
		}
		if !bytes.Equal(code, wantCode[b]) {
			t.Fatalf("CodeAt(block=%d) = %x, want %x", b, code, wantCode[b])
		}
		gotA, err := reader.StorageAt(addr, slotAHash, b)
		if err != nil {
			t.Fatalf("StorageAt(slotA, block=%d): %v", b, err)
		}
		if !bytes.Equal(gotA.Bytes(), wantSlotA[b]) {
			t.Fatalf("StorageAt(slotA, block=%d) = %x, want %x", b, gotA.Bytes(), wantSlotA[b])
		}
		gotB, err := reader.StorageAt(addr, slotBHash, b)
		if err != nil {
			t.Fatalf("StorageAt(slotB, block=%d): %v", b, err)
		}
		if len(wantSlotB[b]) == 0 {
			if gotB != (tcommon.Hash{}) {
				t.Fatalf("StorageAt(slotB, block=%d) = %x, want zero", b, gotB)
			}
		} else if !bytes.Equal(gotB.Bytes(), wantSlotB[b]) {
			t.Fatalf("StorageAt(slotB, block=%d) = %x, want %x", b, gotB.Bytes(), wantSlotB[b])
		}

		// Also verify batch + prefix reads on each tier boundary (blocks 5, 10, 14, 15, 20, 25, 30).
		if b == 5 || b == 10 || b == 14 || b == 15 || b == 20 || b == 25 || b == 30 {
			gen := uint64(0)
			if b >= 15 {
				gen = 1
			}
			batchVals, err := reader.readStateKVBatchAsOf(addr, gen, kvdomains.ContractStorage, [][]byte{slotA, slotB}, b, 30)
			if err != nil {
				t.Fatalf("readStateKVBatchAsOf(block=%d): %v", b, err)
			}
			if !bytes.Equal(batchVals[string(slotA)], wantSlotA[b]) {
				t.Fatalf("batch slotA(block=%d) = %x, want %x", b, batchVals[string(slotA)], wantSlotA[b])
			}
			if !bytes.Equal(batchVals[string(slotB)], wantSlotB[b]) {
				t.Fatalf("batch slotB(block=%d) = %x, want %x", b, batchVals[string(slotB)], wantSlotB[b])
			}
			seen := make(map[string][]byte)
			if err := reader.AccountKVPrefixAt(addr, kvdomains.ContractStorage, nil, b, func(k, v []byte) (bool, error) {
				seen[string(k)] = append([]byte(nil), v...)
				return true, nil
			}); err != nil {
				t.Fatalf("AccountKVPrefixAt(block=%d): %v", b, err)
			}
			if !bytes.Equal(seen[string(slotA)], wantSlotA[b]) || !bytes.Equal(seen[string(slotB)], wantSlotB[b]) {
				t.Fatalf("prefix scan(block=%d) = %v, want A=%x B=%x", b, fmt.Sprint(seen), wantSlotA[b], wantSlotB[b])
			}
		}
	}
}
