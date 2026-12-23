package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

type blockChangeDecodeSpyDB struct {
	ethdb.Database
	forbidBlock uint64
	iterBlocks  map[uint64]int
}

func (s *blockChangeDecodeSpyDB) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	if len(prefix) >= len(stateChangeSetPrefix)+8 && bytes.HasPrefix(prefix, stateChangeSetPrefix) {
		blockNum := binary.BigEndian.Uint64(prefix[len(stateChangeSetPrefix) : len(stateChangeSetPrefix)+8])
		if s.iterBlocks == nil {
			s.iterBlocks = make(map[uint64]int)
		}
		s.iterBlocks[blockNum]++
		if s.forbidBlock != 0 && blockNum <= s.forbidBlock {
			return &errSpyIterator{err: errors.New("unexpected decode of out-of-range historical changeset block")}
		}
	}
	return s.Database.NewIterator(prefix, start)
}

type errSpyIterator struct {
	err error
}

func (e *errSpyIterator) Next() bool     { return false }
func (e *errSpyIterator) Error() error   { return e.err }
func (e *errSpyIterator) Key() []byte    { return nil }
func (e *errSpyIterator) Value() []byte  { return nil }
func (e *errSpyIterator) Release()       {}

// TestIterateStateDomainChangesByPrefixBlockRangeDoesNotDecodeOutOfRangeBlocks
// guards against the regression where IterateStateDomainChangeBlocksByPrefix
// passed (0, ^uint64(0)) into posting verification and decoded every historical
// hot block for an account's split domains before discarding blocks < fromBlock.
func TestIterateStateDomainChangesByPrefixBlockRangeDoesNotDecodeOutOfRangeBlocks(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	owner := common.BytesToAddress([]byte{0x41, 0xaa, 0xbb})
	txNum := uint64(1)
	var endTx [21]uint64
	for b := uint64(1); b <= 20; b++ {
		startTx := txNum
		ch1 := &StateDomainChange{
			BlockNum:   b,
			TxNum:      txNum,
			Seq:        0,
			FlatDomain: StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 0,
			Domain:     kvdomains.AccountResourceAux,
			Key:        []byte("res"),
			Prev:       []byte{byte(b)},
			PrevExists: b > 1,
		}
		txNum++
		ch2 := &StateDomainChange{
			BlockNum:   b,
			TxNum:      txNum,
			Seq:        1,
			FlatDomain: StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 0,
			Domain:     kvdomains.AccountUnfrozenV2Aux,
			Key:        []byte("unf"),
			Prev:       []byte{byte(b + 100)},
			PrevExists: b > 1,
		}
		txNum++
		if err := WriteStateDomainChange(db, ch1); err != nil {
			t.Fatalf("WriteStateDomainChange(%d, 1): %v", b, err)
		}
		if err := WriteStateDomainChange(db, ch2); err != nil {
			t.Fatalf("WriteStateDomainChange(%d, 2): %v", b, err)
		}
		endTx[b] = txNum - 1
		if err := WriteStateTxRange(db, b, common.Hash{byte(b)}, startTx, endTx[b]); err != nil {
			t.Fatalf("WriteStateTxRange(%d): %v", b, err)
		}
	}

	// Query only (15, 20]: blocks 1..15 MUST NOT be decoded by posting collision check.
	spy := &blockChangeDecodeSpyDB{Database: db, forbidBlock: 15}
	var gotBlocks []uint64
	if err := IterateStateDomainChangesByPrefixBlockRange(spy, 15, 20, endTx[15], endTx[20], owner, 0, kvdomains.AccountResourceAux, nil, func(ch *StateDomainChange) (bool, error) {
		gotBlocks = append(gotBlocks, ch.BlockNum)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByPrefixBlockRange: %v", err)
	}
	if len(gotBlocks) != 5 {
		t.Fatalf("prefix block range returned %d changes (%v), want 5 (blocks 16..20)", len(gotBlocks), gotBlocks)
	}

	// Multi-domain helper must also avoid decoding blocks <= 15 and return changes for both domains.
	spy2 := &blockChangeDecodeSpyDB{Database: db, forbidBlock: 15}
	var multiCount int
	if err := IterateStateDomainChangesByDomainsBlockRange(spy2, 15, 20, endTx[15], endTx[20], owner, 0, []kvdomains.KVDomain{
		kvdomains.AccountResourceAux,
		kvdomains.AccountUnfrozenV2Aux,
	}, func(ch *StateDomainChange) (bool, error) {
		multiCount++
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByDomainsBlockRange: %v", err)
	}
	if multiCount != 10 {
		t.Fatalf("domains block range returned %d changes, want 10 (5 blocks x 2 domains)", multiCount)
	}
}

func TestReadFirstStateDomainChangesByPrefixAndDomainsStopsAtEarliestBlock(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	owner := common.BytesToAddress([]byte{0x41, 0xaa, 0xcc})
	txNum := uint64(1)
	var endTx [21]uint64
	for b := uint64(1); b <= 20; b++ {
		startTx := txNum
		rows := []*StateDomainChange{
			{
				BlockNum:   b,
				TxNum:      txNum,
				Seq:        0,
				FlatDomain: StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 0,
				Domain:     kvdomains.AccountVotesAux,
				Key:        []byte("vote/a"),
				Prev:       []byte{byte(b)},
				PrevExists: b > 1,
			},
			{
				BlockNum:   b,
				TxNum:      txNum + 1,
				Seq:        1,
				FlatDomain: StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 0,
				Domain:     kvdomains.AccountUnfrozenV2Aux,
				Key:        []byte("unf/a"),
				Prev:       []byte{byte(b + 50)},
				PrevExists: b > 1,
			},
		}
		txNum += 2
		// Add a second key that only changes starting at block 18.
		if b >= 18 {
			rows = append(rows, &StateDomainChange{
				BlockNum:   b,
				TxNum:      txNum,
				Seq:        2,
				FlatDomain: StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 0,
				Domain:     kvdomains.AccountVotesAux,
				Key:        []byte("vote/b"),
				Prev:       []byte{byte(b + 100)},
				PrevExists: b > 18,
			})
			txNum++
		}
		for _, ch := range rows {
			if err := WriteStateDomainChange(db, ch); err != nil {
				t.Fatalf("WriteStateDomainChange(%d): %v", b, err)
			}
		}
		endTx[b] = txNum - 1
		if err := WriteStateTxRange(db, b, common.Hash{byte(b)}, startTx, endTx[b]); err != nil {
			t.Fatalf("WriteStateTxRange(%d): %v", b, err)
		}
	}

	// Single-domain earliest-per-key on (10, 20]:
	// vote/a must stop at block 11, vote/b must stop at block 18.
	// Blocks 12..17 and 19..20 MUST NEVER be decoded!
	spy := &blockChangeDecodeSpyDB{Database: db, forbidBlock: 10}
	got, err := ReadFirstStateDomainChangesByPrefixBlockRangeContext(
		context.Background(), spy, 10, 20, endTx[10], endTx[20],
		owner, 0, kvdomains.AccountVotesAux, []byte("vote/"), nil,
	)
	if err != nil {
		t.Fatalf("ReadFirstStateDomainChangesByPrefixBlockRangeContext: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d keys, want 2", len(got))
	}
	if got["vote/a"].BlockNum != 11 || !bytes.Equal(got["vote/a"].Prev, []byte{11}) {
		t.Fatalf("vote/a = block %d prev %x, want block 11 prev 0b", got["vote/a"].BlockNum, got["vote/a"].Prev)
	}
	if got["vote/b"].BlockNum != 18 || got["vote/b"].PrevExists {
		t.Fatalf("vote/b = block %d prevExists=%v, want block 18 prevExists=false", got["vote/b"].BlockNum, got["vote/b"].PrevExists)
	}
	if len(spy.iterBlocks) != 2 || spy.iterBlocks[11] != 1 || spy.iterBlocks[18] != 1 {
		t.Fatalf("decoded blocks = %v, want only block 11 (1x) and block 18 (1x)", spy.iterBlocks)
	}

	// skipKey must completely suppress decoding for skipped keys.
	spySkip := &blockChangeDecodeSpyDB{Database: db, forbidBlock: 10}
	gotMulti, err := ReadFirstStateDomainChangesByDomainsBlockRangeContext(
		context.Background(), spySkip, 10, 20, endTx[10], endTx[20],
		owner, 0, []kvdomains.KVDomain{kvdomains.AccountVotesAux, kvdomains.AccountUnfrozenV2Aux},
		func(d kvdomains.KVDomain, k []byte) bool {
			return d == kvdomains.AccountVotesAux
		},
	)
	if err != nil {
		t.Fatalf("ReadFirstStateDomainChangesByDomainsBlockRangeContext: %v", err)
	}
	if len(gotMulti[kvdomains.AccountVotesAux]) != 0 {
		t.Fatalf("skipped AccountVotesAux still returned %v", gotMulti[kvdomains.AccountVotesAux])
	}
	if ch := gotMulti[kvdomains.AccountUnfrozenV2Aux]["unf/a"]; ch == nil || ch.BlockNum != 11 {
		t.Fatalf("unf/a = %+v, want block 11", ch)
	}
	if len(spySkip.iterBlocks) != 1 || spySkip.iterBlocks[11] != 1 {
		t.Fatalf("decoded blocks with skipKey = %v, want only block 11 (1x)", spySkip.iterBlocks)
	}
}

func TestReadFirstStateDomainChangesByPrefixDeduplicatesSharedBlocksAndUsesSolidPostingCache(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	owner := common.Address{0x41, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
	other := common.Address{0x41, 0x99}

	// Pack 10 keys for owner + 20 noise rows for other into block 5 (plus block 6).
	writePackedBlock := func(b uint64, startTx uint64) uint64 {
		tx := startTx
		changes := make([]*StateDomainChange, 0, 30)
		for i := 0; i < 20; i++ {
			changes = append(changes, &StateDomainChange{
				BlockNum: b, TxNum: tx, Seq: uint64(len(changes) + 1),
				FlatDomain: StateFlatDomainKVLatest, Owner: other, Generation: 0,
				Domain: kvdomains.ContractStorage, Key: []byte{byte(i)}, PrevExists: true, Prev: []byte{byte(b)},
			})
			tx++
		}
		for i := 0; i < 10; i++ {
			changes = append(changes, &StateDomainChange{
				BlockNum: b, TxNum: tx, Seq: uint64(len(changes) + 1),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 0,
				Domain: kvdomains.SystemDelegation, Key: []byte{'d', '/', byte('a' + i)}, PrevExists: true, Prev: []byte{byte(b), byte(i)},
			})
			tx++
		}
		if err := WriteStateDomainChangeBlockRows(db, changes); err != nil {
			t.Fatalf("WriteStateDomainChangeBlockRows(%d): %v", b, err)
		}
		for _, ch := range changes {
			if err := WriteStateDomainChangePostingIndex(db, ch); err != nil {
				t.Fatalf("WriteStateDomainChangePostingIndex(%d): %v", b, err)
			}
		}
		if err := WriteStateTxRange(db, b, common.Hash{byte(b)}, startTx, tx-1); err != nil {
			t.Fatalf("WriteStateTxRange(%d): %v", b, err)
		}
		return tx
	}

	nextTx := writePackedBlock(5, 100)
	endTx6 := writePackedBlock(6, nextTx) - 1

	// Add a seq>0 repair row on block 5 overriding key d/a (seq=21).
	repair := &StateDomainChange{
		BlockNum: 5, TxNum: 120, Seq: 21,
		FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 0,
		Domain: kvdomains.SystemDelegation, Key: []byte("d/a"), PrevExists: true, Prev: []byte("repaired"),
	}
	if err := WriteStateDomainChangeRow(db, repair); err != nil {
		t.Fatalf("WriteStateDomainChangeRow(repair): %v", err)
	}

	// All 10 keys share block 5: block 5 MUST be decoded ONCE (not 10x), and block 6 NEVER decoded!
	spy := &blockChangeDecodeSpyDB{Database: db}
	got, err := ReadFirstStateDomainChangesByPrefixBlockRangeContext(
		context.Background(), spy, 4, 6, 99, endTx6, owner, 0, kvdomains.SystemDelegation, []byte("d/"), nil,
	)
	if err != nil {
		t.Fatalf("ReadFirstStateDomainChangesByPrefixBlockRangeContext: %v", err)
	}
	if len(got) != 10 {
		t.Fatalf("got %d keys, want 10", len(got))
	}
	if !bytes.Equal(got["d/a"].Prev, []byte("repaired")) {
		t.Fatalf("d/a prev = %q, want repaired", got["d/a"].Prev)
	}
	if spy.iterBlocks[5] != 1 || spy.iterBlocks[6] != 0 {
		t.Fatalf("decoded blocks = %v, want block 5 decoded 1x and block 6 decoded 0x", spy.iterBlocks)
	}

	// With solidPosting hot cache: 2nd identical query MUST decode 0 blocks!
	hotCache := NewStateHistoryHotTailCache()
	spy2 := &blockChangeDecodeSpyDB{Database: db}
	pinned := &pinnedTestHistoryView{StateKVHistoryReader: spy2}
	view := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), pinned, hotCache, 6)
	got1, err := ReadFirstStateDomainChangesByPrefixBlockRangeContext(
		context.Background(), view, 4, 6, 99, endTx6, owner, 0, kvdomains.SystemDelegation, []byte("d/"), nil,
	)
	if err != nil || len(got1) != 10 {
		t.Fatalf("hotCache pass 1: len=%d err=%v", len(got1), err)
	}
	if spy2.iterBlocks[5] != 1 {
		t.Fatalf("hotCache pass 1 decoded block 5 %d times, want 1", spy2.iterBlocks[5])
	}
	spy2.iterBlocks = make(map[uint64]int)
	got2, err := ReadFirstStateDomainChangesByPrefixBlockRangeContext(
		context.Background(), view, 4, 6, 99, endTx6, owner, 0, kvdomains.SystemDelegation, []byte("d/"), nil,
	)
	if err != nil || len(got2) != 10 || !bytes.Equal(got2["d/a"].Prev, []byte("repaired")) {
		t.Fatalf("hotCache pass 2: len=%d err=%v", len(got2), err)
	}
	if len(spy2.iterBlocks) != 0 {
		t.Fatalf("hotCache pass 2 decoded blocks %v, want 0 (100%% solidPosting hit)", spy2.iterBlocks)
	}
}

type pinnedTestHistoryView struct {
	StateKVHistoryReader
}

func (*pinnedTestHistoryView) IsPinnedKeyValueView() bool { return true }
