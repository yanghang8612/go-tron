package rawdb

import (
	"bytes"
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
