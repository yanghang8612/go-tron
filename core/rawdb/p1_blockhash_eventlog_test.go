package rawdb

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestReadBlockNumberStrictResolvesFrozenBlockFromAncientWithoutHotRow(t *testing.T) {
	t.Parallel()

	anc := newFakeAncient()
	kv := NewMemoryDatabase()
	blocks := make([]*types.Block, 0, 4)
	for num := uint64(0); num < 4; num++ {
		block := types.NewBlockFromPB(newBlockProto(num, int64(1000+num)))
		raw, err := block.Marshal()
		if err != nil {
			t.Fatalf("Marshal(%d): %v", num, err)
		}
		anc.put(ancientBlocks, num, raw)
		var root common.Hash
		root[0] = byte(num + 1)
		anc.put(ancientStateRoots, num, root[:])
		if err := WriteBlock(kv, block); err != nil {
			t.Fatalf("WriteBlock(%d): %v", num, err)
		}
		if err := WriteBlockStateRoot(kv, block.Hash(), root); err != nil {
			t.Fatalf("WriteBlockStateRoot(%d): %v", num, err)
		}
		blocks = append(blocks, block)
	}

	// Atomically delete frozen [0..2] (including bh-* and bsr-*).
	hashes := []common.Hash{blocks[0].Hash(), blocks[1].Hash(), blocks[2].Hash()}
	if err := DeleteFrozenBlockRangeWithStateRoots(kv, 0, 2, hashes); err != nil {
		t.Fatalf("DeleteFrozenBlockRangeWithStateRoots: %v", err)
	}

	cdb := NewChainDB(kv, anc)
	for num := uint64(0); num <= 2; num++ {
		if has, err := kv.Has(blockHashKey(blocks[num].Hash().Bytes())); err != nil || has {
			t.Fatalf("hot bh- row for frozen block %d survived: has=%v err=%v", num, has, err)
		}
		got, ok, err := ReadBlockNumberStrict(cdb, blocks[num].Hash())
		if err != nil || !ok || got != num {
			t.Fatalf("ReadBlockNumberStrict(%d) = %d/%v/%v, want %d/true/nil", num, got, ok, err, num)
		}
		// State root lookup also resolves transparently via ReadBlockNumberStrict -> ancient.
		root, rootOK, err := ReadBlockStateRootRawStrict(cdb, blocks[num].Hash())
		if err != nil || !rootOK || len(root) != common.HashLength || root[0] != byte(num+1) {
			t.Fatalf("ReadBlockStateRootRawStrict(%d) = %x/%v/%v", num, root, rootOK, err)
		}
	}

	// Non-canonical hash with a frozen height prefix must NOT match.
	forkHash := blocks[1].Hash()
	forkHash[31] ^= 0xff
	if got, ok, err := ReadBlockNumberStrict(cdb, forkHash); err != nil || ok || got != 0 {
		t.Fatalf("fork hash resolved unexpectedly: %d/%v/%v", got, ok, err)
	}

	// Unfrozen block 3 retains its hot bh-* row.
	if has, err := kv.Has(blockHashKey(blocks[3].Hash().Bytes())); err != nil || !has {
		t.Fatalf("hot bh- row for unfrozen block 3 missing: has=%v err=%v", has, err)
	}
}

func TestDeleteFrozenBlockHashesInRangePreservesSyntheticMismatchAndRangeDeletesCanonical(t *testing.T) {
	t.Parallel()

	// 1) Pure canonical TRON hashes in [0..5] use range delete (when supported) or batch delete.
	kv := NewMemoryDatabase()
	hashes := make([]common.Hash, 6)
	for num := uint64(0); num < 6; num++ {
		block := types.NewBlockFromPB(newBlockProto(num, int64(2000+num)))
		hashes[num] = block.Hash()
		if err := WriteBlockNumber(kv, hashes[num], num); err != nil {
			t.Fatalf("WriteBlockNumber(%d): %v", num, err)
		}
	}
	deleted, _, err := DeleteFrozenBlockHashesInRange(kv, 0, 3)
	if err != nil || deleted != 4 {
		t.Fatalf("DeleteFrozenBlockHashesInRange([0..3]) = deleted=%d err=%v, want 4/nil", deleted, err)
	}
	for num := uint64(0); num <= 3; num++ {
		if has, _ := kv.Has(blockHashKey(hashes[num].Bytes())); has {
			t.Fatalf("block %d bh- row survived range delete", num)
		}
	}
	for num := uint64(4); num <= 5; num++ {
		if has, _ := kv.Has(blockHashKey(hashes[num].Bytes())); !has {
			t.Fatalf("block %d bh- row outside [0..3] was deleted", num)
		}
	}

	// 2) Synthetic hash whose prefix[0:8]==1 but stored number==99 must be preserved!
	var synth common.Hash
	binary.BigEndian.PutUint64(synth[:8], 1)
	synth[31] = 0xab
	if err := WriteBlockNumber(kv, synth, 99); err != nil {
		t.Fatal(err)
	}
	if err := WriteBlockNumber(kv, hashes[1], 1); err != nil {
		t.Fatal(err)
	}
	deleted, usedRange, err := DeleteFrozenBlockHashesInRange(kv, 0, 2)
	if err != nil || usedRange || deleted != 1 {
		t.Fatalf("mixed canonical+synthetic delete = deleted=%d usedRange=%v err=%v, want 1/false/nil", deleted, usedRange, err)
	}
	if has, _ := kv.Has(blockHashKey(hashes[1].Bytes())); has {
		t.Fatal("canonical block 1 bh- row should have been deleted")
	}
	if has, _ := kv.Has(blockHashKey(synth.Bytes())); !has {
		t.Fatal("synthetic mismatched bh- row must be preserved")
	}
}

type canonicalRecordingEventLogReader struct {
	covered       bool
	authenticated bool
	rows          []EventLog
}

func (r *canonicalRecordingEventLogReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return r.covered, nil
}

func (r *canonicalRecordingEventLogReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	for _, row := range r.rows {
		cont, err := fn(row)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (r *canonicalRecordingEventLogReader) IterateCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) (bool, error) {
	if !r.covered {
		return false, nil
	}
	return true, r.IterateEventLogs(fromBlock, toBlock, filter, fn)
}

func (r *canonicalRecordingEventLogReader) IterateAuthenticatedCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog, bool) (bool, error)) (bool, error) {
	if !r.covered {
		return false, nil
	}
	for _, row := range r.rows {
		cont, err := fn(row, r.authenticated)
		if err != nil || !cont {
			return true, err
		}
	}
	return true, nil
}

func TestChainDBIterateAuthenticatedEventLogsSkipsAncientBodyDecodeWhenSegmentAuthenticated(t *testing.T) {
	t.Parallel()

	block, txHash := testChainDBEventLogBlock(42)
	addr := testChainDBEventLogAddress(0x42)
	validRow := EventLog{
		BlockNum:  block.Number(),
		TxIndex:   0,
		LogIndex:  0,
		BlockHash: block.Hash(),
		TxHash:    txHash,
		Address:   addr,
		Log:       &corepb.TransactionInfo_Log{Address: []byte{0x42}, Data: []byte{0xbb}},
	}

	// Put corrupt bytes in ancient bodies so ANY call to ReadBlockHashByNumberStrict fails loudly.
	anc := newFakeAncient()
	anc.put(ancientBlocks, block.Number(), []byte("corrupt-ancient-body"))
	cdb := NewChainDB(NewMemoryDatabase(), anc)

	reader := &canonicalRecordingEventLogReader{
		covered:       true,
		authenticated: true,
		rows:          []EventLog{validRow},
	}
	cdb.SetEventLogReader(reader)

	// 1) Segment-authenticated reader must NOT touch ancient/v2/bodies!
	var got []EventLog
	covered, err := cdb.IterateAuthenticatedEventLogs(block.Number(), block.Number(), EventLogFilter{}, func(row EventLog) (bool, error) {
		got = append(got, row)
		return true, nil
	})
	if err != nil || !covered || len(got) != 1 {
		t.Fatalf("segmentAuthenticated=true failed: covered=%v rows=%d err=%v", covered, len(got), err)
	}

	// Structural invariants (out-of-range, non-monotonic) still enforced even when segmentAuthenticated=true.
	badOrder := []EventLog{
		{BlockNum: block.Number(), TxIndex: 0, LogIndex: 1, BlockHash: block.Hash(), TxHash: txHash, Address: addr, Log: validRow.Log},
		validRow,
	}
	reader.rows = badOrder
	if _, err := cdb.IterateAuthenticatedEventLogs(block.Number(), block.Number(), EventLogFilter{}, func(EventLog) (bool, error) {
		return true, nil
	}); err == nil || !strings.Contains(err.Error(), "is not after previous") {
		t.Fatalf("expected non-monotonic rejection even when segmentAuthenticated=true, got %v", err)
	}

	// 2) When segmentAuthenticated=false (offline/unverified reader), fail-closed per-block check runs and catches corrupt ancient body!
	reader.authenticated = false
	reader.rows = []EventLog{validRow}
	if _, err := cdb.IterateAuthenticatedEventLogs(block.Number(), block.Number(), EventLogFilter{}, func(EventLog) (bool, error) {
		return true, nil
	}); err == nil || !strings.Contains(err.Error(), "canonical hash read") {
		t.Fatalf("expected canonical hash read error when segmentAuthenticated=false, got %v", err)
	}
}
