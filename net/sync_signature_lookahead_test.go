package net

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func closedLookaheadDone() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func TestSignatureLookaheadTakeRequiresFreshBatchIdentity(t *testing.T) {
	var firstHash, secondHash tcommon.Hash
	firstHash[0] = 1
	secondHash[0] = 2
	block := new(types.Block)
	raw := []byte{1, 2, 3}
	aheadBatch := syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{{Num: 10, Hash: firstHash, Raw: raw}},
		Blocks:   []*types.Block{block},
	}

	// 1. Exact match with aliased immutable slice reuses cleanly.
	aheadAliased := &syncSignatureLookahead{
		batch:          aheadBatch,
		done:           closedLookaheadDone(),
		selected:       true,
		decode:         syncdl.BufferedBatchDecodeResult{Action: syncdl.BufferedBatchDecodeImport},
		prewarmStarted: time.Now(),
	}
	got, decode, prewarm, started, ok := aheadAliased.take(syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{{Num: 10, Hash: firstHash, Raw: raw}},
	})
	if !ok || len(got.Blocks) != 1 || got.Blocks[0] != block {
		t.Fatalf("aliased exact lookahead not reused: ok=%v blocks=%d", ok, len(got.Blocks))
	}
	if decode.Action != syncdl.BufferedBatchDecodeImport || prewarm != nil || started.IsZero() {
		t.Fatalf("matching lookahead metadata lost: decode=%v prewarm=%v started=%v", decode.Action, prewarm, started)
	}

	// 2. Exact match with independently allocated byte-identical slice reuses cleanly.
	aheadCopy := &syncSignatureLookahead{
		batch:          aheadBatch,
		done:           closedLookaheadDone(),
		selected:       true,
		decode:         syncdl.BufferedBatchDecodeResult{Action: syncdl.BufferedBatchDecodeImport},
		prewarmStarted: time.Now(),
	}
	got, _, _, _, ok = aheadCopy.take(syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{{Num: 10, Hash: firstHash, Raw: []byte{1, 2, 3}}},
	})
	if !ok || len(got.Blocks) != 1 || got.Blocks[0] != block {
		t.Fatalf("byte-identical lookahead not reused: ok=%v blocks=%d", ok, len(got.Blocks))
	}

	// 3. Mutated raw bytes with IDENTICAL Num, Hash, and len(Raw) MUST reject
	// reuse (TRON block ID only hashes raw_data and does not cover witness sig,
	// tx bodies, or unknown protobuf fields).
	aheadMutated := &syncSignatureLookahead{
		batch:          aheadBatch,
		done:           closedLookaheadDone(),
		selected:       true,
		decode:         syncdl.BufferedBatchDecodeResult{Action: syncdl.BufferedBatchDecodeImport},
		prewarmStarted: time.Now(),
	}
	mutated := syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{{Num: 10, Hash: firstHash, Raw: []byte{9, 9, 9}}},
	}
	if _, _, _, _, ok := aheadMutated.take(mutated); ok {
		t.Fatal("lookahead reused despite mutated raw bytes with same block ID and length")
	}

	// 4. Changed hash MUST reject reuse.
	mismatch := &syncSignatureLookahead{
		batch:    aheadBatch,
		done:     closedLookaheadDone(),
		selected: true,
	}
	changed := syncdl.BufferedBatch{Buffered: []syncdl.BufferedBlock{{Num: 10, Hash: secondHash, Raw: []byte{1, 2, 3}}}}
	if _, _, _, _, ok := mismatch.take(changed); ok {
		t.Fatal("lookahead reused after buffered ownership changed")
	}

	// 5. Expanded batch (longer than lookahead) MUST reject reuse.
	expanded := &syncSignatureLookahead{
		batch:    aheadBatch,
		done:     closedLookaheadDone(),
		selected: true,
	}
	longer := syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{
			{Num: 10, Hash: firstHash, Raw: raw},
			{Num: 11, Hash: secondHash, Raw: []byte{4, 5, 6}},
		},
	}
	if _, _, _, _, ok := expanded.take(longer); ok {
		t.Fatal("lookahead reused for batch longer than lookahead")
	}
}

func TestSignatureLookaheadPrefixReuseAndDecodeBoundaries(t *testing.T) {
	makeBlock := func(num uint64) *types.Block {
		return types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(num)}},
			Transactions: []*corepb.Transaction{{
				RawData:   &corepb.TransactionRaw{Timestamp: int64(num)},
				Signature: [][]byte{make([]byte, 65)},
			}},
		})
	}
	var hashes [4]tcommon.Hash
	raws := [4][]byte{{10, 1}, {11, 2}, {12, 3}, {13, 4}}
	blocks := make([]*types.Block, 4)
	buffered := make([]syncdl.BufferedBlock, 4)
	for i := range hashes {
		hashes[i][0] = byte(i + 1)
		blocks[i] = makeBlock(uint64(10 + i))
		buffered[i] = syncdl.BufferedBlock{Num: uint64(10 + i), Hash: hashes[i], Raw: raws[i]}
	}

	prevMin := core.ParallelSigVerifyMinTxs
	core.ParallelSigVerifyMinTxs = 1
	defer func() { core.ParallelSigVerifyMinTxs = prevMin }()

	bc := new(core.BlockChain)

	// 1. Clean prefix reuse: lookahead decoded 4 blocks, fresh drain takes prefix of 2.
	run := bc.StartSignaturePrewarm(blocks)
	if run == nil {
		t.Fatal("expected non-nil SignaturePrewarmRun")
	}
	ahead := &syncSignatureLookahead{
		batch:          syncdl.BufferedBatch{Buffered: buffered, Blocks: blocks},
		done:           closedLookaheadDone(),
		selected:       true,
		decode:         syncdl.BufferedBatchDecodeResult{Action: syncdl.BufferedBatchDecodeImport},
		prewarm:        run,
		prewarmStarted: time.Now(),
	}
	prefixSel := syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{
			{Num: 10, Hash: hashes[0], Raw: append([]byte(nil), raws[0]...)},
			{Num: 11, Hash: hashes[1], Raw: append([]byte(nil), raws[1]...)},
		},
	}
	got, decode, prewarm, started, ok := ahead.take(prefixSel)
	if !ok {
		t.Fatal("prefix lookahead not reused")
	}
	defer prewarm.Wait()
	if len(got.Blocks) != 2 || got.Blocks[0] != blocks[0] || got.Blocks[1] != blocks[1] {
		t.Fatalf("unexpected prefix blocks: len=%d", len(got.Blocks))
	}
	if len(got.Buffered) != 2 || decode.Action != syncdl.BufferedBatchDecodeImport || decode.Err != nil || started.IsZero() {
		t.Fatalf("unexpected prefix metadata: buffered=%d decode=%+v started=%v", len(got.Buffered), decode, started)
	}
	if prewarm != run || !prewarm.Matches(got.Blocks) {
		t.Fatal("reused prewarm handle does not match sliced prefix blocks")
	}

	// 2. Decode error OUTSIDE requested prefix (index 2 failed, fresh drain wants prefix 0..1):
	// error must NOT leak into the clean prefix!
	decodeErr := errors.New("corrupt block #12")
	run2 := bc.StartSignaturePrewarm(blocks[:2])
	aheadErrAfter := &syncSignatureLookahead{
		batch:    syncdl.BufferedBatch{Buffered: buffered, Blocks: blocks[:2]},
		done:     closedLookaheadDone(),
		selected: true,
		decode: syncdl.BufferedBatchDecodeResult{
			Action:  syncdl.BufferedBatchDecodeImport,
			Dropped: buffered[2],
			Err:     decodeErr,
		},
		prewarm:        run2,
		prewarmStarted: time.Now(),
	}
	got, decode, prewarm2, _, ok := aheadErrAfter.take(prefixSel)
	if !ok {
		t.Fatal("clean prefix before decode error not reused")
	}
	defer prewarm2.Wait()
	if len(got.Blocks) != 2 || decode.Err != nil || decode.Action != syncdl.BufferedBatchDecodeImport {
		t.Fatalf("error outside prefix leaked: blocks=%d decode=%+v", len(got.Blocks), decode)
	}

	// 3. Decode error INSIDE requested prefix (index 2 failed, fresh drain wants 0..2):
	// error and Dropped boundary MUST be preserved.
	run3 := bc.StartSignaturePrewarm(blocks[:2])
	aheadErrInside := &syncSignatureLookahead{
		batch:    syncdl.BufferedBatch{Buffered: buffered, Blocks: blocks[:2]},
		done:     closedLookaheadDone(),
		selected: true,
		decode: syncdl.BufferedBatchDecodeResult{
			Action:  syncdl.BufferedBatchDecodeImport,
			Dropped: buffered[2],
			Err:     decodeErr,
		},
		prewarm:        run3,
		prewarmStarted: time.Now(),
	}
	prefixWithErr := syncdl.BufferedBatch{Buffered: buffered[:3]}
	got, decode, prewarm3, _, ok := aheadErrInside.take(prefixWithErr)
	if !ok {
		t.Fatal("prefix containing decode error not reused")
	}
	defer prewarm3.Wait()
	if len(got.Blocks) != 2 || !errors.Is(decode.Err, decodeErr) || decode.Dropped.Num != 12 {
		t.Fatalf("decode error inside prefix not preserved: blocks=%d decode=%+v", len(got.Blocks), decode)
	}

	// 4. Mutated raw bytes inside prefix rejects reuse and cancels/joins prewarm.
	run4 := bc.StartSignaturePrewarm(blocks)
	aheadMutPrefix := &syncSignatureLookahead{
		batch:          syncdl.BufferedBatch{Buffered: buffered, Blocks: blocks},
		done:           closedLookaheadDone(),
		selected:       true,
		decode:         syncdl.BufferedBatchDecodeResult{Action: syncdl.BufferedBatchDecodeImport},
		prewarm:        run4,
		prewarmStarted: time.Now(),
	}
	badPrefix := syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{
			buffered[0],
			{Num: 11, Hash: hashes[1], Raw: []byte{11, 99}},
		},
	}
	if _, _, _, _, ok := aheadMutPrefix.take(badPrefix); ok {
		t.Fatal("mutated prefix byte was unexpectedly reused")
	}
	if run4.Matches(blocks[:2]) {
		t.Fatal("diverged prewarm run was not canceled on mismatch")
	}
}

func TestSignatureLookaheadDivergentCancellationRace(t *testing.T) {
	prevMin := core.ParallelSigVerifyMinTxs
	core.ParallelSigVerifyMinTxs = 1
	defer func() { core.ParallelSigVerifyMinTxs = prevMin }()

	bc := new(core.BlockChain)
	var wg sync.WaitGroup
	var reused, mismatched atomic.Int64
	for round := 0; round < 16; round++ {
		var h0, h1 tcommon.Hash
		h0[0], h1[0] = byte(round+1), byte(round+100)
		b0 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(round*2 + 1)}},
			Transactions: []*corepb.Transaction{{
				RawData:   &corepb.TransactionRaw{Timestamp: int64(round*2 + 1)},
				Signature: [][]byte{make([]byte, 65)},
			}},
		})
		b1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(round*2 + 2)}},
			Transactions: []*corepb.Transaction{{
				RawData:   &corepb.TransactionRaw{Timestamp: int64(round*2 + 2)},
				Signature: [][]byte{make([]byte, 65)},
			}},
		})
		raw0 := []byte{byte(round), 1, 2, 3}
		raw1 := []byte{byte(round), 4, 5, 6}
		done := make(chan struct{})
		ahead := &syncSignatureLookahead{done: done}
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			defer close(done)
			ahead.batch = syncdl.BufferedBatch{
				Buffered: []syncdl.BufferedBlock{
					{Num: uint64(r*2 + 1), Hash: h0, Raw: raw0},
					{Num: uint64(r*2 + 2), Hash: h1, Raw: raw1},
				},
				Blocks: []*types.Block{b0, b1},
			}
			ahead.decode = syncdl.BufferedBatchDecodeResult{Action: syncdl.BufferedBatchDecodeImport}
			ahead.selected = true
			ahead.prewarmStarted = time.Now()
			ahead.prewarm = bc.StartSignaturePrewarm(ahead.batch.Blocks)
		}(round)

		if round%2 == 0 {
			// Prefix reuse race while lookahead goroutine starts prewarm.
			got, _, prewarm, _, ok := ahead.take(syncdl.BufferedBatch{
				Buffered: []syncdl.BufferedBlock{{Num: uint64(round*2 + 1), Hash: h0, Raw: append([]byte(nil), raw0...)}},
			})
			if !ok || len(got.Blocks) != 1 || got.Blocks[0] != b0 {
				t.Fatalf("round %d: expected prefix reuse", round)
			}
			prewarm.Wait()
			reused.Add(1)
		} else {
			// Divergent batch with mutated payload cancels and joins in-flight prewarm.
			_, _, _, _, ok := ahead.take(syncdl.BufferedBatch{
				Buffered: []syncdl.BufferedBlock{{Num: uint64(round*2 + 1), Hash: h0, Raw: []byte{byte(round), 9, 9, 9}}},
			})
			if ok {
				t.Fatalf("round %d: diverged batch should not reuse", round)
			}
			mismatched.Add(1)
		}
	}
	wg.Wait()
	if reused.Load() != 8 || mismatched.Load() != 8 {
		t.Fatalf("unexpected counts: reused=%d mismatched=%d", reused.Load(), mismatched.Load())
	}
}

func TestSignatureLookaheadUnselectedIsNoop(t *testing.T) {
	ahead := &syncSignatureLookahead{done: closedLookaheadDone()}
	if _, _, _, _, ok := ahead.take(syncdl.BufferedBatch{}); ok {
		t.Fatal("unselected lookahead was reused")
	}
	ahead.discard()
}
