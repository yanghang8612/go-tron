package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type testEventLogTxHashResolver struct {
	mu             sync.Mutex
	hashes         map[uint64]map[uint64]common.Hash
	blockHashes    map[uint64]common.Hash
	calls          int
	wantedBlocks   map[uint64]int
	wantedPairs    map[[2]uint64]int
	omitBlock      uint64
	omitTx         uint64
	hasOmit        bool
	corruptBlock   uint64
	corruptTx      uint64
	hasCorrupt     bool
	corruptAll     bool
	checkBlockHash bool
	onResolve      func()
	failErr        error
}

func newTestEventLogTxHashResolver(rows []EventLog) *testEventLogTxHashResolver {
	r := &testEventLogTxHashResolver{
		hashes:         make(map[uint64]map[uint64]common.Hash),
		blockHashes:    make(map[uint64]common.Hash),
		wantedBlocks:   make(map[uint64]int),
		wantedPairs:    make(map[[2]uint64]int),
		checkBlockHash: true,
	}
	for _, row := range rows {
		bm := r.hashes[row.BlockNum]
		if bm == nil {
			bm = make(map[uint64]common.Hash)
			r.hashes[row.BlockNum] = bm
		}
		bm[row.TxIndex] = row.TxHash
		r.blockHashes[row.BlockNum] = row.BlockHash
	}
	return r
}

func (r *testEventLogTxHashResolver) resetStats() {
	r.mu.Lock()
	r.calls = 0
	r.wantedBlocks = make(map[uint64]int)
	r.wantedPairs = make(map[[2]uint64]int)
	r.mu.Unlock()
}

func (r *testEventLogTxHashResolver) stats() (calls int, blocks map[uint64]int, pairs map[[2]uint64]int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	blocks = make(map[uint64]int, len(r.wantedBlocks))
	for k, v := range r.wantedBlocks {
		blocks[k] = v
	}
	pairs = make(map[[2]uint64]int, len(r.wantedPairs))
	for k, v := range r.wantedPairs {
		pairs[k] = v
	}
	return r.calls, blocks, pairs
}

func (r *testEventLogTxHashResolver) ResolveBlockTxHashes(ctx context.Context, requests []EventLogBlockTxHashRequest) (map[uint64]map[uint64]common.Hash, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.calls++
	failErr := r.failErr
	hasOmit, omitBlock, omitTx := r.hasOmit, r.omitBlock, r.omitTx
	hasCorrupt, corruptBlock, corruptTx, corruptAll := r.hasCorrupt, r.corruptBlock, r.corruptTx, r.corruptAll
	checkBlockHash := r.checkBlockHash
	onResolve := r.onResolve
	out := make(map[uint64]map[uint64]common.Hash, len(requests))
	var blockHashErr error
	for _, req := range requests {
		r.wantedBlocks[req.BlockNum]++
		if checkBlockHash && req.BlockHash != (common.Hash{}) {
			if wantBH, ok := r.blockHashes[req.BlockNum]; ok && wantBH != req.BlockHash {
				blockHashErr = fmt.Errorf("mock resolver block hash mismatch at %d: got %x want %x", req.BlockNum, req.BlockHash, wantBH)
			}
		}
		src := r.hashes[req.BlockNum]
		bm := out[req.BlockNum]
		if bm == nil {
			bm = make(map[uint64]common.Hash, len(req.TxIndices))
			out[req.BlockNum] = bm
		}
		for _, txIdx := range req.TxIndices {
			r.wantedPairs[[2]uint64{req.BlockNum, txIdx}]++
			if hasOmit && req.BlockNum == omitBlock && txIdx == omitTx {
				continue
			}
			if h, ok := src[txIdx]; ok {
				if corruptAll || (hasCorrupt && req.BlockNum == corruptBlock && txIdx == corruptTx) {
					h[0] ^= 0xff
				}
				bm[txIdx] = h
			}
		}
	}
	r.mu.Unlock()
	if onResolve != nil {
		onResolve()
	}
	if blockHashErr != nil {
		return nil, blockHashErr
	}
	if failErr != nil {
		return nil, failErr
	}
	return out, nil
}

func assertEventLogsEqual(t *testing.T, got, want []EventLog) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("event log count = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].BlockNum != want[i].BlockNum ||
			got[i].TxIndex != want[i].TxIndex ||
			got[i].LogIndex != want[i].LogIndex ||
			got[i].TxHash != want[i].TxHash ||
			got[i].BlockHash != want[i].BlockHash ||
			got[i].Address != want[i].Address ||
			!proto.Equal(got[i].Log, want[i].Log) ||
			!bytes.Equal(got[i].Log.ProtoReflect().GetUnknown(), want[i].Log.ProtoReflect().GetUnknown()) {
			t.Fatalf("row %d mismatch:\ngot  %+v (data=%x unk=%x)\nwant %+v (data=%x unk=%x)",
				i,
				got[i], got[i].Log.GetData(), got[i].Log.ProtoReflect().GetUnknown(),
				want[i], want[i].Log.GetData(), want[i].Log.ProtoReflect().GetUnknown())
		}
	}
}

func TestEventLogV8RowCodecRoundTripAndFailClosed(t *testing.T) {
	// Empty rows round-trip.
	encEmpty, err := encodeEventLogV8Rows(nil)
	if err != nil || len(encEmpty) != 0 {
		t.Fatalf("encode empty = (%d, %v), want (0, nil)", len(encEmpty), err)
	}
	decEmpty, _, err := decodeEventLogV8Rows(nil, 0)
	if err != nil || len(decEmpty) != 0 {
		t.Fatalf("decode empty = (%d, %v), want (0, nil)", len(decEmpty), err)
	}
	if _, _, err := decodeEventLogV8Rows([]byte{0x00}, 0); err == nil {
		t.Fatal("expected error for empty row frame with trailing bytes")
	}

	// Diverse rows across multiple blocks, txs, payload frames, and topic counts.
	rows := []eventLogV3Row{
		{blockID: 0, txIndex: 0, logIndex: 0, txID: 99, addressID: 10, payloadFrame: 0, payloadOffset: 0, payloadLength: 33, topicIDs: []uint64{5, 100, 2}},
		{blockID: 0, txIndex: 0, logIndex: 1, txID: 99, addressID: 4, payloadFrame: 0, payloadOffset: 33, payloadLength: 0, topicIDs: nil},
		{blockID: 0, txIndex: 3, logIndex: 0, txID: 100, addressID: 500, payloadFrame: 0, payloadOffset: 33, payloadLength: 65, topicIDs: []uint64{1, 50, 10, 999, 7}},
		{blockID: 2, txIndex: 0, logIndex: 0, txID: 101, addressID: 0, payloadFrame: 1, payloadOffset: 0, payloadLength: 17, topicIDs: []uint64{1}},
	}
	raw, err := encodeEventLogV8Rows(rows)
	if err != nil {
		t.Fatalf("encodeEventLogV8Rows: %v", err)
	}
	decoded, _, err := decodeEventLogV8Rows(raw, len(rows))
	if err != nil {
		t.Fatalf("decodeEventLogV8Rows: %v", err)
	}
	if len(decoded) != len(rows) {
		t.Fatalf("decoded len = %d, want %d", len(decoded), len(rows))
	}
	for i := range rows {
		if decoded[i].txID != 0 {
			t.Fatalf("row %d decoded txID = %d, want 0", i, decoded[i].txID)
		}
		if decoded[i].blockID != rows[i].blockID ||
			decoded[i].txIndex != rows[i].txIndex ||
			decoded[i].logIndex != rows[i].logIndex ||
			decoded[i].addressID != rows[i].addressID ||
			decoded[i].payloadFrame != rows[i].payloadFrame ||
			decoded[i].payloadOffset != rows[i].payloadOffset ||
			decoded[i].payloadLength != rows[i].payloadLength ||
			len(decoded[i].topicIDs) != len(rows[i].topicIDs) {
			t.Fatalf("row %d mismatch:\ngot  %+v\nwant %+v", i, decoded[i], rows[i])
		}
		for j := range rows[i].topicIDs {
			if decoded[i].topicIDs[j] != rows[i].topicIDs[j] {
				t.Fatalf("row %d topic[%d] = %d, want %d", i, j, decoded[i].topicIDs[j], rows[i].topicIDs[j])
			}
		}
	}

	// Trailing bytes fail closed.
	if _, _, err := decodeEventLogV8Rows(append(bytes.Clone(raw), 0x00), len(rows)); err == nil {
		t.Fatal("expected trailing bytes error")
	}
	// Truncated frame fails closed.
	if _, _, err := decodeEventLogV8Rows(raw[:len(raw)-1], len(rows)); err == nil {
		t.Fatal("expected truncated row frame error")
	}
	// Non-contiguous payloadOffset fails closed on encode.
	badOffset := append([]eventLogV3Row(nil), rows...)
	badOffset[1].payloadOffset = 999
	if _, err := encodeEventLogV8Rows(badOffset); err == nil {
		t.Fatal("expected non-contiguous payloadOffset encode error")
	}
	// Regressed blockID fails closed on encode.
	badBlock := []eventLogV3Row{{blockID: 5}, {blockID: 4}}
	if _, err := encodeEventLogV8Rows(badBlock); err == nil {
		t.Fatal("expected regressed blockID encode error")
	}
}

func TestEventLogV8RoundTripSavingsFilterBeforeHydrateAndFailClosed(t *testing.T) {
	dirV7 := t.TempDir()
	dirV8 := t.TempDir()

	const totalRows = 6500
	rows, usdtAddr, transferSig, wallet0, extraPos4Hash := buildRealisticEventLogV6FixtureRows(t, totalRows)
	rows[10].Log.Data = nil
	rows[20].Log.Data = []byte("non-aligned-event-payload-17b")
	unk := protowire.AppendTag(nil, 77, protowire.BytesType)
	unk = protowire.AppendBytes(unk, []byte("extra-unk"))
	rows[30].Log.ProtoReflect().SetUnknown(unk)

	fromBlock, toBlock := rows[0].BlockNum, rows[len(rows)-1].BlockNum
	reader := eventLogRowsReader{rows: rows}

	v7Ref, _, err := buildEventLogV7PairFromReaderWorkers(reader, dirV7, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build V7 pair: %v", err)
	}
	v8Ref, v8IdxRef, err := buildEventLogV8PairFromReaderWorkers(reader, dirV8, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build V8 pair: %v", err)
	}

	ver, err := eventLogSegmentVersionFast(dirV8, v8Ref)
	if err != nil || ver != EventLogSegmentV8Version {
		t.Fatalf("eventLogSegmentVersionFast = %d/%v, want %d", ver, err, EventLogSegmentV8Version)
	}
	// Standalone verification must NOT need a txHash resolver.
	if err := CheckEventLogSegment(dirV8, v8Ref); err != nil {
		t.Fatalf("CheckEventLogSegment(V8): %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dirV8, v8IdxRef, []SegmentRef{v8Ref}); err != nil {
		t.Fatalf("verify V3 index against V8: %v", err)
	}

	p7, err := InspectEventLogV4Physical(dirV7, v7Ref)
	if err != nil {
		t.Fatal(err)
	}
	p8, err := InspectEventLogV4Physical(dirV8, v8Ref)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Event-Log V7 vs V8 (%d rows): txDict %d -> %d B, rows %d -> %d B, total %d -> %d B (%.1f%% savings)",
		totalRows, p7.TxDictionaryBytes, p8.TxDictionaryBytes,
		p7.RowDeltaBytes, p8.RowDeltaBytes,
		p7.TotalBytes, p8.TotalBytes, 100*(1-float64(p8.TotalBytes)/float64(p7.TotalBytes)))
	if p8.TxDictionaryBytes != 8 {
		t.Fatalf("V8 TxDictionaryBytes = %d, want 8", p8.TxDictionaryBytes)
	}
	if p8.TotalBytes >= p7.TotalBytes {
		t.Fatalf("expected V8 TotalBytes (%d) < V7 (%d)", p8.TotalBytes, p7.TotalBytes)
	}

	// InspectEventLogSpace works standalone on V8 without a resolver.
	if err := PublishManifest(dirV8, NewManifest(1, 1, []SegmentRef{v8Ref, v8IdxRef})); err != nil {
		t.Fatal(err)
	}
	spaceInspect, err := InspectEventLogSpace(dirV8, EventLogSpaceInspectOptions{})
	if err != nil {
		t.Fatalf("InspectEventLogSpace(V8): %v", err)
	}
	if len(spaceInspect.Segments) != 1 || spaceInspect.Segments[0].Version != EventLogSegmentV8Version || spaceInspect.Segments[0].Rows != totalRows {
		t.Fatalf("InspectEventLogSpace(V8) unexpected summary: %+v", spaceInspect.Segments)
	}
	// P2-D05: Verify V8 InspectEventLogSpace tracks distinct/repeated transactions
	// by (BlockNum, TxIndex) and does NOT misreport ZeroTxHashes.
	wantDistinctTxs := uint64(0)
	for i, row := range rows {
		if i == 0 || row.BlockNum != rows[i-1].BlockNum || row.TxIndex != rows[i-1].TxIndex {
			wantDistinctTxs++
		}
	}
	if spaceInspect.Segments[0].Duplicates.ZeroTxHashes != 0 || spaceInspect.Duplicates.ZeroTxHashes != 0 {
		t.Fatalf("V8 InspectEventLogSpace ZeroTxHashes = (%d,%d), want 0/0", spaceInspect.Segments[0].Duplicates.ZeroTxHashes, spaceInspect.Duplicates.ZeroTxHashes)
	}
	if spaceInspect.Segments[0].Duplicates.DistinctTxHashes != wantDistinctTxs || spaceInspect.Duplicates.DistinctTxHashes != wantDistinctTxs {
		t.Fatalf("V8 InspectEventLogSpace DistinctTxHashes = (%d,%d), want %d", spaceInspect.Segments[0].Duplicates.DistinctTxHashes, spaceInspect.Duplicates.DistinctTxHashes, wantDistinctTxs)
	}
	if spaceInspect.Segments[0].Duplicates.RepeatedTxHashes != uint64(totalRows)-wantDistinctTxs {
		t.Fatalf("V8 InspectEventLogSpace RepeatedTxHashes = %d, want %d", spaceInspect.Segments[0].Duplicates.RepeatedTxHashes, uint64(totalRows)-wantDistinctTxs)
	}

	seg7, err := OpenEventLogSegment(dirV7, v7Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg7.Close()
	seg8, err := OpenEventLogSegment(dirV8, v8Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg8.Close()

	// 1) Nil resolver MUST fail closed on direct IterateLogs AND Manager reads.
	if err := seg8.IterateLogs(fromBlock, toBlock, EventLogFilter{}, func(EventLog) (bool, error) { return true, nil }); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
		t.Fatalf("seg8.IterateLogs(nil resolver) = %v, want requires a txHash resolver", err)
	}
	if err := seg8.IterateLogsWithResolver(context.Background(), fromBlock, toBlock, EventLogFilter{}, nil, func(EventLog) (bool, error) { return true, nil }); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
		t.Fatalf("seg8.IterateLogsWithResolver(nil) = %v, want requires a txHash resolver", err)
	}
	mgrNoRes, err := OpenManager(dirV8)
	if err != nil {
		t.Fatal(err)
	}
	defer mgrNoRes.Close()
	if err := mgrNoRes.IterateEventLogs(fromBlock, toBlock, EventLogFilter{}, func(EventLog) (bool, error) { return true, nil }); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
		t.Fatalf("mgr.IterateEventLogs(no resolver) = %v, want requires a txHash resolver", err)
	}
	if _, err := mgrNoRes.IterateCoveredEventLogs(fromBlock, toBlock, EventLogFilter{}, func(EventLog) (bool, error) { return true, nil }); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
		t.Fatalf("mgr.IterateCoveredEventLogs(no resolver) = %v, want requires a txHash resolver", err)
	}

	// 2) Filter-before-hydrate: unmatched filters must make ZERO resolver calls,
	//    and narrow filters must ONLY request matched (blockNum, txIndex) pairs.
	resolver := newTestEventLogTxHashResolver(rows)
	unmatchedAddr := common.BytesToAddress(eventLogTestAddress(0xfe))
	unmatchedAddr[19] = 0x77
	var unmatchedCount int
	if err := seg8.IterateLogsWithResolver(context.Background(), fromBlock, toBlock, EventLogFilter{Addresses: []common.Address{unmatchedAddr}}, resolver, func(EventLog) (bool, error) {
		unmatchedCount++
		return true, nil
	}); err != nil {
		t.Fatalf("unmatched address query: %v", err)
	}
	if calls, _, _ := resolver.stats(); unmatchedCount != 0 || calls != 0 {
		t.Fatalf("unmatched filter triggered %d resolver calls (rows=%d), want 0/0", calls, unmatchedCount)
	}

	// Narrow full-scan subrange + unmatched topic on full scan (forces full scan
	// when forced via iterateLogsModeWithOptions with useLookup=false).
	unmatchedTopic := common.Hash{0xde, 0xad, 0xbe, 0xef}
	if err := seg8.iterateLogsModeWithOptions(context.Background(), fromBlock, fromBlock+5, EventLogFilter{Topics: [][]common.Hash{{unmatchedTopic}}}, resolver, false, false, func(EventLog) (bool, error) {
		unmatchedCount++
		return true, nil
	}); err != nil {
		t.Fatalf("unmatched full-scan query: %v", err)
	}
	if calls, _, _ := resolver.stats(); unmatchedCount != 0 || calls != 0 {
		t.Fatalf("unmatched full-scan triggered %d resolver calls, want 0", calls)
	}

	// Narrow filter check: verify resolver only saw matched (blockNum, txIndex).
	resolver.resetStats()
	narrowFilter := EventLogFilter{Topics: [][]common.Hash{{transferSig}, {wallet0}}}
	var narrowGot []EventLog
	if err := seg8.IterateLogsWithResolver(context.Background(), fromBlock+10, fromBlock+100, narrowFilter, resolver, func(row EventLog) (bool, error) {
		narrowGot = append(narrowGot, row)
		return true, nil
	}); err != nil {
		t.Fatalf("narrow V8 query: %v", err)
	}
	if len(narrowGot) == 0 {
		t.Fatal("expected non-empty narrow query matches")
	}
	expectedPairs := make(map[[2]uint64]struct{})
	for _, r := range narrowGot {
		expectedPairs[[2]uint64{r.BlockNum, r.TxIndex}] = struct{}{}
	}
	_, _, gotPairs := resolver.stats()
	if len(gotPairs) != len(expectedPairs) {
		t.Fatalf("resolver saw %d unique (block,tx) pairs, want exact %d matched pairs", len(gotPairs), len(expectedPairs))
	}
	for pair := range gotPairs {
		if _, ok := expectedPairs[pair]; !ok {
			t.Fatalf("resolver requested un-matched pair %v", pair)
		}
	}

	// 3) Full parity across all query shapes (direct segment + Manager + pinned).
	mgr, err := OpenManager(dirV8)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.EnableImmutableReadCache(ImmutableReadCacheConfig{EventLogMaxReaders: 8, EventLogMaxBytes: 16 << 20})
	mgr.SetEventLogTxHashResolver(resolver)

	pinnedMgr, releasePin, err := mgr.PinHistoryReadView()
	if err != nil {
		t.Fatalf("PinHistoryReadView: %v", err)
	}
	defer releasePin()

	queries := []struct {
		name   string
		from   uint64
		to     uint64
		filter EventLogFilter
	}{
		{name: "full_scan", from: fromBlock, to: toBlock},
		{name: "subrange_scan", from: fromBlock + 50, to: fromBlock + 200},
		{name: "usdt_transfer", from: fromBlock, to: toBlock, filter: EventLogFilter{Addresses: []common.Address{usdtAddr}, Topics: [][]common.Hash{{transferSig}}}},
		{name: "wallet0_pos1", from: fromBlock, to: toBlock, filter: EventLogFilter{Topics: [][]common.Hash{nil, {wallet0}}}},
		{name: "extra_pos4", from: fromBlock, to: toBlock, filter: EventLogFilter{Topics: [][]common.Hash{nil, nil, nil, nil, {extraPos4Hash}}}},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			var got7, got8Seg, got8Mgr, got8Pin []EventLog
			if err := seg7.IterateLogs(q.from, q.to, q.filter, func(row EventLog) (bool, error) {
				got7 = append(got7, row)
				return true, nil
			}); err != nil {
				t.Fatalf("V7 iterate: %v", err)
			}
			if err := seg8.IterateLogsWithResolver(context.Background(), q.from, q.to, q.filter, resolver, func(row EventLog) (bool, error) {
				got8Seg = append(got8Seg, row)
				return true, nil
			}); err != nil {
				t.Fatalf("V8 seg iterate: %v", err)
			}
			if covered, err := mgr.IterateCoveredEventLogs(q.from, q.to, q.filter, func(row EventLog) (bool, error) {
				got8Mgr = append(got8Mgr, row)
				return true, nil
			}); err != nil || !covered {
				t.Fatalf("V8 mgr IterateCoveredEventLogs: covered=%v err=%v", covered, err)
			}
			if err := pinnedMgr.IterateEventLogs(q.from, q.to, q.filter, func(row EventLog) (bool, error) {
				got8Pin = append(got8Pin, row)
				return true, nil
			}); err != nil {
				t.Fatalf("V8 pinned IterateEventLogs: %v", err)
			}
			assertEventLogsEqual(t, got8Seg, got7)
			assertEventLogsEqual(t, got8Mgr, got7)
			assertEventLogsEqual(t, got8Pin, got7)
		})
	}

	// 4) Missing resolved txHash & resolver error MUST fail closed.
	omitRes := newTestEventLogTxHashResolver(rows)
	omitRes.hasOmit, omitRes.omitBlock, omitRes.omitTx = true, rows[5].BlockNum, rows[5].TxIndex
	if err := seg8.IterateLogsWithResolver(context.Background(), fromBlock, toBlock, EventLogFilter{}, omitRes, func(EventLog) (bool, error) { return true, nil }); err == nil || !strings.Contains(err.Error(), "missing resolved txHash") {
		t.Fatalf("missing txHash err = %v, want missing resolved txHash", err)
	}
	errRes := newTestEventLogTxHashResolver(rows)
	errRes.failErr = errors.New("injected bodies read error")
	if err := seg8.IterateLogsWithResolver(context.Background(), fromBlock, toBlock, EventLogFilter{}, errRes, func(EventLog) (bool, error) { return true, nil }); err == nil || !strings.Contains(err.Error(), "injected bodies read error") {
		t.Fatalf("resolver error = %v, want injected error", err)
	}

	// 5) Concurrent -race reads on shared open EventLogSegment & Manager.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			q := queries[id%len(queries)]
			localRes := newTestEventLogTxHashResolver(rows)
			count := 0
			if err := seg8.IterateLogsWithResolver(context.Background(), q.from, q.to, q.filter, localRes, func(EventLog) (bool, error) {
				count++
				return true, nil
			}); err != nil {
				errCh <- fmt.Errorf("goroutine %d seg: %w", id, err)
				return
			}
			if count == 0 {
				errCh <- fmt.Errorf("goroutine %d got 0 rows", id)
				return
			}
			mgrCount := 0
			if err := mgr.IterateEventLogs(q.from, q.to, q.filter, func(EventLog) (bool, error) {
				mgrCount++
				return true, nil
			}); err != nil {
				errCh <- fmt.Errorf("goroutine %d mgr: %w", id, err)
				return
			}
			if mgrCount != count {
				errCh <- fmt.Errorf("goroutine %d mgrCount=%d != segCount=%d", id, mgrCount, count)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// 6) Early stop, pre-canceled context, AND mid-batch post-resolve cancellation (P2-D04).
	early := 0
	if err := seg8.IterateLogsWithResolver(context.Background(), fromBlock, toBlock, EventLogFilter{}, resolver, func(EventLog) (bool, error) {
		early++
		return false, nil
	}); err != nil || early != 1 {
		t.Fatalf("early stop = (%d, %v), want (1, nil)", early, err)
	}
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	resolver.resetStats()
	if err := seg8.IterateLogsWithResolver(cancelCtx, fromBlock, toBlock, EventLogFilter{}, resolver, func(EventLog) (bool, error) { return true, nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled err = %v, want context.Canceled", err)
	}
	if calls, _, _ := resolver.stats(); calls != 0 {
		t.Fatalf("canceled ctx made %d resolver calls, want 0", calls)
	}
	midCtx, midCancel := context.WithCancel(context.Background())
	midRes := newTestEventLogTxHashResolver(rows)
	midRes.onResolve = func() { midCancel() }
	midEmitted := 0
	if err := seg8.IterateLogsWithResolver(midCtx, fromBlock, toBlock, EventLogFilter{}, midRes, func(EventLog) (bool, error) {
		midEmitted++
		return true, nil
	}); !errors.Is(err, context.Canceled) || midEmitted != 0 {
		t.Fatalf("post-resolve cancel = (%v, emitted=%d), want (context.Canceled, 0)", err, midEmitted)
	}
	emitCtx, emitCancel := context.WithCancel(context.Background())
	emitCount := 0
	if err := seg8.IterateLogsWithResolver(emitCtx, fromBlock, toBlock, EventLogFilter{}, resolver, func(EventLog) (bool, error) {
		emitCount++
		if emitCount == 2 {
			emitCancel()
		}
		return true, nil
	}); !errors.Is(err, context.Canceled) || emitCount != 2 {
		t.Fatalf("mid-emission cancel = (%v, emitted=%d), want (context.Canceled, 2)", err, emitCount)
	}

	// 7) Empty 0-row V8 segment.
	emptyDir := t.TempDir()
	emptyRef, emptyIdxRef, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{}, emptyDir, 10, 20, 1)
	if err != nil {
		t.Fatalf("empty V8 build: %v", err)
	}
	if err := CheckEventLogSegment(emptyDir, emptyRef); err != nil {
		t.Fatalf("empty V8 CheckEventLogSegment: %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(emptyDir, emptyIdxRef, []SegmentRef{emptyRef}); err != nil {
		t.Fatalf("empty V8 index verify: %v", err)
	}
	emptySeg, err := OpenEventLogSegment(emptyDir, emptyRef)
	if err != nil {
		t.Fatal(err)
	}
	defer emptySeg.Close()
	if err := emptySeg.IterateLogs(10, 20, EventLogFilter{}, func(EventLog) (bool, error) { return true, nil }); err == nil {
		t.Fatal("expected nil-resolver error on empty V8 segment")
	}
	resolver.resetStats()
	emptyRows := 0
	if err := emptySeg.IterateLogsWithResolver(context.Background(), 10, 20, EventLogFilter{}, resolver, func(EventLog) (bool, error) {
		emptyRows++
		return true, nil
	}); err != nil || emptyRows != 0 {
		t.Fatalf("empty V8 iterate = (%d, %v), want (0, nil)", emptyRows, err)
	}
	if calls, _, _ := resolver.stats(); calls != 0 {
		t.Fatalf("empty V8 made %d resolver calls, want 0", calls)
	}
}

func TestEventLogV8CorruptionAndHeaderFailClosed(t *testing.T) {
	dir := t.TempDir()
	rows, _, _, _, _ := buildRealisticEventLogV6FixtureRows(t, 512)
	fromBlock, toBlock := rows[0].BlockNum, rows[len(rows)-1].BlockNum
	v8Ref, _, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, fromBlock, toBlock, 1)
	if err != nil {
		t.Fatalf("build V8: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, v8Ref)
	if err != nil {
		t.Fatal(err)
	}
	h := seg.v3.header
	_ = seg.Close()

	orig, err := os.ReadFile(filepath.Join(dir, v8Ref.Path))
	if err != nil {
		t.Fatal(err)
	}
	checkMutated := func(name string, mutate func([]byte) []byte) {
		t.Run(name, func(t *testing.T) {
			corrupt := mutate(bytes.Clone(orig))
			rel := "corrupt-" + name + ".seg"
			if err := os.WriteFile(filepath.Join(dir, rel), corrupt, 0o644); err != nil {
				t.Fatal(err)
			}
			bad := v8Ref
			bad.Path = rel
			bad.Size = uint64(len(corrupt))
			bad.Checksum = ""
			if err := CheckEventLogSegment(dir, bad); err == nil {
				t.Fatalf("CheckEventLogSegment(%s) unexpectedly succeeded", name)
			}
		})
	}

	checkMutated("bad_magic", func(b []byte) []byte {
		b[6] = '9'
		return b
	})
	checkMutated("non_zero_tx_count", func(b []byte) []byte {
		binary.BigEndian.PutUint64(b[h.txDictOffset:h.txDictOffset+8], 1)
		return b
	})
	checkMutated("non_8_tx_dict_len", func(b []byte) []byte {
		// Header field 8 (index 7 after magic) is txDictLength at offset 8+7*8 = 64.
		binary.BigEndian.PutUint64(b[64:72], 40)
		return b
	})
	checkMutated("row_data_crc", func(b []byte) []byte {
		b[h.rowDataOffset] ^= 0xff
		return b
	})
	checkMutated("payload_data_crc", func(b []byte) []byte {
		b[h.payloadDataOffset] ^= 0xff
		return b
	})
	checkMutated("address_lookup_crc", func(b []byte) []byte {
		b[h.addressIndexOffset+10] ^= 0xff
		return b
	})
	checkMutated("topic_lookup_crc", func(b []byte) []byte {
		b[h.topicIndexOffset+10] ^= 0xff
		return b
	})
}

func TestEventLogV8FastTranscodeFromV7V6AndLegacyV4V5(t *testing.T) {
	rows, _, _, _, _ := buildRealisticEventLogV6FixtureRows(t, 2600)
	rows[0].Log.Data = nil
	rows[17].Log.Data = []byte("non-32b-arbitrary-payload")
	unk := protowire.AppendTag(nil, 91, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 42)
	rows[42].Log.ProtoReflect().SetUnknown(unk)

	fromBlock, toBlock := rows[0].BlockNum, rows[len(rows)-1].BlockNum
	reader := eventLogRowsReader{rows: rows}
	resolver := newTestEventLogTxHashResolver(rows)
	anchor := common.Hash{0xaa, 0xbb}.Hex()

	for _, tc := range []struct {
		name    string
		version uint32
	}{
		{"V7_to_V8_fast", EventLogSegmentV7Version},
		{"V6_to_V8_fast", EventLogSegmentV6Version},
		{"V5_to_V8_fallback", EventLogSegmentV5Version},
		{"V4_to_V8_fallback", EventLogSegmentV4Version},
		{"V2_to_V8_fallback", EventLogSegmentVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var srcRef, idxRef SegmentRef
			var err error
			switch tc.version {
			case EventLogSegmentV7Version:
				srcRef, idxRef, err = buildEventLogV7PairFromReaderWorkers(reader, dir, fromBlock, toBlock, 2)
			case EventLogSegmentV6Version:
				srcRef, idxRef, err = buildEventLogV6PairFromReaderWorkers(reader, dir, fromBlock, toBlock, 2)
			case EventLogSegmentV5Version:
				srcRef, idxRef, err = buildEventLogV5PairFromReaderWorkers(reader, dir, fromBlock, toBlock, 2)
			case EventLogSegmentV4Version:
				srcRef, err = BuildEventLogV4SegmentFromReader(reader, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock)
				if err == nil {
					idxRef, err = BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{srcRef}, EventLogIndexSegmentPath(fromBlock, toBlock))
				}
			case EventLogSegmentVersion:
				srcRef, err = BuildEventLogSegmentFromReader(reader, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock)
				if err == nil {
					idxRef, err = BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{srcRef}, EventLogIndexSegmentPath(fromBlock, toBlock))
				}
			}
			if err != nil {
				t.Fatalf("build source %s: %v", tc.name, err)
			}
			srcRef.SourceBlockHash = anchor
			srcRef.AggregationSteps = 3

			v8Ref, err := transcodeEventLogSegmentToV8(context.Background(), dir, srcRef, nil)
			if err != nil {
				t.Fatalf("transcodeEventLogSegmentToV8(%s): %v", tc.name, err)
			}
			if v8Ref.SourceBlockHash != anchor || v8Ref.AggregationSteps != 3 {
				t.Fatalf("metadata not preserved: anchor=%q steps=%d", v8Ref.SourceBlockHash, v8Ref.AggregationSteps)
			}
			ver, err := eventLogSegmentVersionFast(dir, v8Ref)
			if err != nil || ver != EventLogSegmentV8Version {
				t.Fatalf("transcoded version = %d/%v, want 8", ver, err)
			}
			if err := CheckEventLogSegment(dir, v8Ref); err != nil {
				t.Fatalf("CheckEventLogSegment: %v", err)
			}
			// Original untouched .idx sidecar MUST verify against the new V8 .seg!
			if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, idxRef, []SegmentRef{v8Ref}); err != nil {
				t.Fatalf("existing .idx failed verification against transcoded V8: %v", err)
			}

			// Verify V7->V8 copied payloadData verbatim byte-for-byte!
			if tc.version == EventLogSegmentV7Version {
				srcSeg, err := OpenEventLogSegment(dir, srcRef)
				if err != nil {
					t.Fatal(err)
				}
				v8Seg, err := OpenEventLogSegment(dir, v8Ref)
				if err != nil {
					_ = srcSeg.Close()
					t.Fatal(err)
				}
				srcPayload, err1 := readEventLogPayloadAt(srcSeg.file, srcSeg.v3.header.payloadDataOffset, srcSeg.v3.header.payloadDataLength, srcSeg.size)
				v8Payload, err2 := readEventLogPayloadAt(v8Seg.file, v8Seg.v3.header.payloadDataOffset, v8Seg.v3.header.payloadDataLength, v8Seg.size)
				_ = srcSeg.Close()
				_ = v8Seg.Close()
				if err1 != nil || err2 != nil || !bytes.Equal(srcPayload, v8Payload) {
					t.Fatalf("V7->V8 payloadData not copied verbatim: err1=%v err2=%v eq=%v", err1, err2, bytes.Equal(srcPayload, v8Payload))
				}
			}

			v8Seg, err := OpenEventLogSegment(dir, v8Ref)
			if err != nil {
				t.Fatal(err)
			}
			defer v8Seg.Close()
			var got []EventLog
			if err := v8Seg.IterateLogsWithResolver(context.Background(), fromBlock, toBlock, EventLogFilter{}, resolver, func(row EventLog) (bool, error) {
				got = append(got, row)
				return true, nil
			}); err != nil {
				t.Fatalf("V8 iterate: %v", err)
			}
			assertEventLogsEqual(t, got, rows)
		})
	}

	// Empty 0-row V6 and V7 segments transcode cleanly.
	for _, ver := range []uint32{EventLogSegmentV6Version, EventLogSegmentV7Version} {
		t.Run(fmt.Sprintf("empty_V%d_to_V8", ver), func(t *testing.T) {
			dir := t.TempDir()
			srcRef, idxRef, err := buildEventLogCompactPairFromReaderWorkers(eventLogRowsReader{}, dir, 50, 60, ver, 1)
			if err != nil {
				t.Fatal(err)
			}
			v8Ref, err := transcodeEventLogSegmentToV8(context.Background(), dir, srcRef, nil)
			if err != nil {
				t.Fatalf("transcode empty V%d->V8: %v", ver, err)
			}
			if err := CheckEventLogSegment(dir, v8Ref); err != nil {
				t.Fatalf("CheckEventLogSegment(empty V8): %v", err)
			}
			if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, idxRef, []SegmentRef{v8Ref}); err != nil {
				t.Fatalf("verify empty V3 idx against V8: %v", err)
			}
		})
	}

	// Corrupted V6 and V7 sources MUST fail closed during fast transcoding:
	// (a) missing ref.Checksum, (b) mismatched ref.Checksum (whole-file SHA-256),
	// and (c) corrupted payload CRC even when ref.Checksum matches mutated bytes!
	for _, ver := range []uint32{EventLogSegmentV6Version, EventLogSegmentV7Version} {
		t.Run(fmt.Sprintf("corrupt_V%d_fails_transcode", ver), func(t *testing.T) {
			dir := t.TempDir()
			srcRef, _, err := buildEventLogCompactPairFromReaderWorkers(reader, dir, fromBlock, toBlock, ver, 1)
			if err != nil {
				t.Fatal(err)
			}
			// (a) Missing checksum MUST fail closed (P1-4).
			noSumRef := srcRef
			noSumRef.Checksum = ""
			if _, err := transcodeEventLogSegmentToV8(context.Background(), dir, noSumRef, nil); err == nil || !strings.Contains(err.Error(), "checksum") {
				t.Fatalf("missing checksum on V%d = %v, want checksum error", ver, err)
			}
			// (b) Mismatched checksum on untouched file MUST fail closed (P1-4).
			wrongSumRef := srcRef
			wrongSumRef.Checksum = "sha256:" + strings.Repeat("00", 32)
			if _, err := transcodeEventLogSegmentToV8(context.Background(), dir, wrongSumRef, nil); err == nil || !strings.Contains(err.Error(), "checksum") {
				t.Fatalf("mismatched checksum on V%d = %v, want checksum error", ver, err)
			}
			// (c) Corrupt payload bytes with matching SHA-256 MUST still fail closed on payload CRC!
			srcSeg, err := OpenEventLogSegment(dir, srcRef)
			if err != nil {
				t.Fatal(err)
			}
			pOff := srcSeg.v3.header.payloadDataOffset
			_ = srcSeg.Close()
			raw, err := os.ReadFile(filepath.Join(dir, srcRef.Path))
			if err != nil {
				t.Fatal(err)
			}
			raw[pOff] ^= 0xff
			badRel := fmt.Sprintf("log/corrupt-v%d.seg", ver)
			if err := os.WriteFile(filepath.Join(dir, badRel), raw, 0o644); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(raw)
			badRef := srcRef
			badRef.Path = badRel
			badRef.Checksum = "sha256:" + hex.EncodeToString(sum[:])
			if _, err := transcodeEventLogSegmentToV8(context.Background(), dir, badRef, nil); err == nil {
				t.Fatalf("expected corrupted V%d payload CRC to fail closed", ver)
			}
		})
	}
}

func TestEventLogV8CompactionMergeAndFailClosedDowngrade(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x33))
	topic0 := common.Hash{0xbb}
	makeRows := func(from, to uint64) []EventLog {
		var out []EventLog
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*13)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			var val [32]byte
			binary.BigEndian.PutUint64(val[24:], b*500)
			out = append(out, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic0[:]},
					Data:    val[:],
				},
			})
		}
		return out
	}

	dir := t.TempDir()
	rows1 := makeRows(1, 30)
	rows2 := makeRows(31, 60)
	allRows := append(append([]EventLog(nil), rows1...), rows2...)

	// Build two V8 segments and merge them into one V8 segment via CompactEventLogsContext
	// WITHOUT any txHash resolver (exercises allowOmittedTxHash=true on V8->V8 merge).
	r1, i1, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows1}, dir, 1, 30, 1)
	if err != nil {
		t.Fatal(err)
	}
	r1.SourceBlockHash = common.Hash{0x11}.Hex()
	r2, i2, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows2}, dir, 31, 60, 1)
	if err != nil {
		t.Fatal(err)
	}
	r2.SourceBlockHash = common.Hash{0x22}.Hex()
	if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{r1, i1, r2, i2})); err != nil {
		t.Fatal(err)
	}

	res, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
		TargetBlocks:       60,
		TargetVersion:      EventLogSegmentV8Version,
		MinV5MergeSegments: 2,
		NewestFirst:        true,
	})
	if err != nil || !res.Compacted || res.SourceSegments != 2 || res.FromBlock != 1 || res.ToBlock != 60 {
		t.Fatalf("V8->V8 compaction = %+v err=%v", res, err)
	}
	m, err := LoadManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	evRefs := eventLogRefs(m)
	if len(evRefs) != 1 {
		t.Fatalf("expected 1 merged V8 segment, got %d", len(evRefs))
	}
	if ver, err := eventLogSegmentVersionFast(dir, evRefs[0]); err != nil || ver != EventLogSegmentV8Version {
		t.Fatalf("merged version = %d/%v, want 8", ver, err)
	}

	// Reading merged V8 via Manager with resolver returns all 60 rows bit-exact.
	resolver := newTestEventLogTxHashResolver(allRows)
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Downgrade V8 -> V7 WITHOUT a resolver MUST fail closed!
	outDowngradeDir := t.TempDir()
	if _, err := BuildEventLogV7SegmentFromReader(mgr, outDowngradeDir, EventLogSegmentPath(1, 60), 1, 60); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
		t.Fatalf("V8->V7 build without resolver = %v, want requires a txHash resolver", err)
	}

	// With resolver attached, downgrade V8 -> V7 succeeds and restores real canonical txHashes!
	mgr.SetEventLogTxHashResolver(resolver)
	v7Ref, err := BuildEventLogV7SegmentFromReader(mgr, outDowngradeDir, EventLogSegmentPath(1, 60), 1, 60)
	if err != nil {
		t.Fatalf("V8->V7 build with resolver: %v", err)
	}
	v7Seg, err := OpenEventLogSegment(outDowngradeDir, v7Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer v7Seg.Close()
	var got7 []EventLog
	if err := v7Seg.IterateLogs(1, 60, EventLogFilter{}, func(row EventLog) (bool, error) {
		got7 = append(got7, row)
		return true, nil
	}); err != nil {
		t.Fatalf("read restored V7: %v", err)
	}
	assertEventLogsEqual(t, got7, allRows)

	// P1-01: Single-segment V7 -> V8 destructive compaction MUST fail closed
	// without a resolver or when a block body is missing, and succeed with a
	// complete resolver.
	v7Dir := t.TempDir()
	s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: allRows}, v7Dir, 1, 60, 1)
	if err != nil {
		t.Fatal(err)
	}
	s7.SourceBlockHash = common.Hash{0x44}.Hex()
	if err := PublishManifest(v7Dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
		t.Fatal(err)
	}
	vcache := NewChainFreezerVerificationCache(v7Dir)
	if _, err := CompactEventLogsContext(ctx, v7Dir, EventLogCompactionConfig{
		TargetBlocks:      32,
		TargetVersion:     EventLogSegmentV8Version,
		NewestFirst:       true,
		PreferLegacy:      true,
		VerificationCache: vcache,
	}); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
		t.Fatalf("destructive single V7->V8 compaction without resolver = %v, want TxHashResolver error", err)
	}
	missingRes := newTestEventLogTxHashResolver(allRows)
	missingRes.omitBlock = 30
	missingRes.omitTx = 0
	missingRes.hasOmit = true
	if _, err := CompactEventLogsContext(ctx, v7Dir, EventLogCompactionConfig{
		TargetBlocks:      32,
		TargetVersion:     EventLogSegmentV8Version,
		NewestFirst:       true,
		PreferLegacy:      true,
		VerificationCache: vcache,
		TxHashResolver:    missingRes,
	}); err == nil || !strings.Contains(err.Error(), "missing block=30") {
		t.Fatalf("destructive single V7->V8 compaction with missing body = %v, want missing block=30 error", err)
	}
	// Original V7 must remain active and intact after failed compaction.
	if mStillV7, err := LoadManifest(v7Dir); err != nil || mStillV7.Generation != 1 {
		t.Fatalf("manifest mutated after failed V7->V8 compaction: gen=%d err=%v", mStillV7.Generation, err)
	}
	resUp, err := CompactEventLogsContext(ctx, v7Dir, EventLogCompactionConfig{
		TargetBlocks:      32,
		TargetVersion:     EventLogSegmentV8Version,
		NewestFirst:       true,
		PreferLegacy:      true,
		VerificationCache: vcache,
		TxHashResolver:    resolver,
	})
	if err != nil || !resUp.Compacted || resUp.SourceSegments != 1 {
		t.Fatalf("single V7->V8 compaction with resolver = %+v err=%v", resUp, err)
	}
	mUp, err := LoadManifest(v7Dir)
	if err != nil {
		t.Fatal(err)
	}
	if ver, err := eventLogSegmentVersionFast(v7Dir, eventLogRefs(mUp)[0]); err != nil || ver != EventLogSegmentV8Version {
		t.Fatalf("upgraded version = %d/%v, want 8", ver, err)
	}

	// P1-01: Generic multi-segment V6+V7 -> V8 compaction MUST also enforce
	// full recoverability before destructive publish, and record unverified-
	// retained sources when RetainObsoleteSegments=true && TxHashResolver==nil.
	multiDir := t.TempDir()
	m6, m6i, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows1}, multiDir, 1, 30, 1)
	if err != nil {
		t.Fatal(err)
	}
	m6.SourceBlockHash = common.Hash{0x51}.Hex()
	m7, m7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows2}, multiDir, 31, 60, 1)
	if err != nil {
		t.Fatal(err)
	}
	m7.SourceBlockHash = common.Hash{0x52}.Hex()
	if err := PublishManifest(multiDir, NewManifest(1, 1, []SegmentRef{m6, m6i, m7, m7i})); err != nil {
		t.Fatal(err)
	}
	if _, err := CompactEventLogsContext(ctx, multiDir, EventLogCompactionConfig{
		TargetBlocks:       64,
		TargetVersion:      EventLogSegmentV8Version,
		MinV5MergeSegments: 2,
		PreferLegacy:       true,
	}); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
		t.Fatalf("destructive multi V6+V7->V8 compaction without resolver = %v, want TxHashResolver error", err)
	}
	missingMultiRes := newTestEventLogTxHashResolver(allRows)
	missingMultiRes.omitBlock = 45
	missingMultiRes.omitTx = 0
	missingMultiRes.hasOmit = true
	if _, err := CompactEventLogsContext(ctx, multiDir, EventLogCompactionConfig{
		TargetBlocks:       64,
		TargetVersion:      EventLogSegmentV8Version,
		MinV5MergeSegments: 2,
		PreferLegacy:       true,
		TxHashResolver:     missingMultiRes,
	}); err == nil || !strings.Contains(err.Error(), "missing block=45") {
		t.Fatalf("destructive multi V6+V7->V8 compaction with missing block 45 = %v, want missing error", err)
	}
	resMulti, err := CompactEventLogsContext(ctx, multiDir, EventLogCompactionConfig{
		TargetBlocks:       64,
		TargetVersion:      EventLogSegmentV8Version,
		MinV5MergeSegments: 2,
		PreferLegacy:       true,
		TxHashResolver:     resolver,
	})
	if err != nil || !resMulti.Compacted || resMulti.SourceSegments != 2 || resMulti.FromBlock != 1 || resMulti.ToBlock != 60 {
		t.Fatalf("multi V6+V7->V8 compaction with resolver = %+v err=%v", resMulti, err)
	}
	// RetainObsoleteSegments=true without resolver records both pre-V8 paths in marker.
	multiRetainDir := t.TempDir()
	mr6, mr6i, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows1}, multiRetainDir, 1, 30, 1)
	if err != nil {
		t.Fatal(err)
	}
	mr7, mr7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows2}, multiRetainDir, 31, 60, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishManifest(multiRetainDir, NewManifest(1, 1, []SegmentRef{mr6, mr6i, mr7, mr7i})); err != nil {
		t.Fatal(err)
	}
	resMultiRetain, err := CompactEventLogsContext(ctx, multiRetainDir, EventLogCompactionConfig{
		TargetBlocks:           64,
		TargetVersion:          EventLogSegmentV8Version,
		MinV5MergeSegments:     2,
		PreferLegacy:           true,
		RetainObsoleteSegments: true,
	})
	if err != nil || !resMultiRetain.Compacted || resMultiRetain.DeletedFiles != 0 {
		t.Fatalf("retain-obsolete multi V6+V7->V8 compaction = %+v err=%v", resMultiRetain, err)
	}
	marked, err := loadEventLogV8UnverifiedRetained(multiRetainDir)
	if err != nil {
		t.Fatalf("load unverified-retained marker: %v", err)
	}
	if _, ok1 := marked[mr6.Path]; !ok1 {
		t.Fatalf("expected %q in unverified-retained marker, got %v", mr6.Path, marked)
	}
	if _, ok2 := marked[mr7.Path]; !ok2 {
		t.Fatalf("expected %q in unverified-retained marker, got %v", mr7.Path, marked)
	}

	// P1-5: Default V6/V7 compaction MUST NEVER select V8 segments for downgrade!
	// Even with two small V8 segments plus two small V6 segments adjacent to them,
	// default V6 compaction only merges the V6 segments and leaves V8 segments untouched.
	mixedDir := t.TempDir()
	v6A, v6Ai, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(1, 10)}, mixedDir, 1, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	v6A.SourceBlockHash = common.Hash{0x01}.Hex()
	v6B, v6Bi, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(11, 20)}, mixedDir, 11, 20, 1)
	if err != nil {
		t.Fatal(err)
	}
	v6B.SourceBlockHash = common.Hash{0x02}.Hex()
	v8C, v8Ci, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(21, 30)}, mixedDir, 21, 30, 1)
	if err != nil {
		t.Fatal(err)
	}
	v8C.SourceBlockHash = common.Hash{0x03}.Hex()
	v8D, v8Di, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(31, 40)}, mixedDir, 31, 40, 1)
	if err != nil {
		t.Fatal(err)
	}
	v8D.SourceBlockHash = common.Hash{0x04}.Hex()
	if err := PublishManifest(mixedDir, NewManifest(1, 1, []SegmentRef{v6A, v6Ai, v6B, v6Bi, v8C, v8Ci, v8D, v8Di})); err != nil {
		t.Fatal(err)
	}
	for _, newest := range []bool{true, false} {
		// Default TargetVersion=6 must only merge [1,10]+[11,20] and NEVER touch V8 [21,30]/[31,40].
		rMix, err := CompactEventLogsContext(ctx, mixedDir, EventLogCompactionConfig{
			TargetBlocks:       64,
			TargetVersion:      EventLogSegmentV6Version,
			MinV5MergeSegments: 2,
			NewestFirst:        newest,
			PreferLegacy:       true,
		})
		if err != nil {
			t.Fatalf("mixed compaction (newest=%v): %v", newest, err)
		}
		if newest && (!rMix.Compacted || rMix.FromBlock != 1 || rMix.ToBlock != 20) {
			t.Fatalf("expected only V6 [1,20] compacted, got %+v", rMix)
		}
		if !newest && rMix.Compacted {
			t.Fatalf("expected V8 segments untouched by V6 compaction, got %+v", rMix)
		}
	}
	// Verify V8 segments are still V8!
	mMix, err := LoadManifest(mixedDir)
	if err != nil {
		t.Fatal(err)
	}
	v8Count := 0
	for _, ref := range eventLogRefs(mMix) {
		if ver, err := eventLogSegmentVersionFast(mixedDir, ref); err == nil && ver == EventLogSegmentV8Version {
			v8Count++
		}
	}
	if v8Count != 2 {
		t.Fatalf("expected 2 V8 segments preserved after V6 compaction, got %d", v8Count)
	}
}

func TestUpgradeEventLogsV8ContextParallelBatchesDryRunResumeAndConcurrency(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x71))
	topic0 := common.Hash{0xcc}

	const totalSegs = 22
	const segBlocks = uint64(10)
	var allRows []EventLog
	var manifestSegs []SegmentRef

	versions := []uint32{
		EventLogSegmentV7Version, EventLogSegmentV6Version, EventLogSegmentV5Version,
		EventLogSegmentV4Version, EventLogSegmentV7Version, EventLogSegmentV6Version,
	}

	for s := 0; s < totalSegs; s++ {
		from := uint64(s)*segBlocks + 1
		to := from + segBlocks - 1
		var rows []EventLog
		// Make segment 5 an empty 0-row V7 segment to test empty transcode in batch.
		if s != 5 {
			for b := from; b <= to; b++ {
				for tx := uint64(0); tx < 2; tx++ {
					var txHash, blkHash common.Hash
					binary.BigEndian.PutUint64(txHash[24:], b*100+tx+1)
					binary.BigEndian.PutUint64(blkHash[24:], b)
					var data [32]byte
					binary.BigEndian.PutUint64(data[24:], b*1000+tx)
					rows = append(rows, EventLog{
						BlockNum: b, TxIndex: tx, LogIndex: tx, TxHash: txHash, BlockHash: blkHash, Address: addr,
						Log: &corepb.TransactionInfo_Log{
							Address: eventLogV3PayloadAddress(addr),
							Topics:  [][]byte{topic0[:]},
							Data:    data[:],
						},
					})
				}
			}
		}
		allRows = append(allRows, rows...)

		ver := versions[s%len(versions)]
		if s == 5 {
			ver = EventLogSegmentV7Version
		}
		if s >= totalSegs-2 {
			ver = EventLogSegmentV8Version // 2 already-V8 segments
		}

		var evRef, idxRef SegmentRef
		var err error
		switch ver {
		case EventLogSegmentV8Version:
			evRef, idxRef, err = buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, from, to, 1)
		case EventLogSegmentV7Version:
			evRef, idxRef, err = buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, from, to, 1)
		case EventLogSegmentV6Version:
			evRef, idxRef, err = buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, from, to, 1)
		case EventLogSegmentV5Version:
			evRef, idxRef, err = buildEventLogV5PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, from, to, 1)
		case EventLogSegmentV4Version:
			evRef, err = BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: rows}, dir, EventLogSegmentPath(from, to), from, to)
			if err == nil {
				idxRef, err = BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{evRef}, EventLogIndexSegmentPath(from, to))
			}
		}
		if err != nil {
			t.Fatalf("build seg %d (v%d): %v", s, ver, err)
		}
		var anchor common.Hash
		binary.BigEndian.PutUint64(anchor[24:], to)
		evRef.SourceBlockHash = anchor.Hex()
		evRef.AggregationSteps = 2
		manifestSegs = append(manifestSegs, evRef, idxRef)
	}

	if err := PublishManifest(dir, NewManifest(1, 1, manifestSegs)); err != nil {
		t.Fatal(err)
	}

	// 1) DryRun: reports exact counts without modifying manifest.
	dry, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{DryRun: true})
	if err != nil {
		t.Fatalf("DryRun: %v", err)
	}
	if !dry.DryRun || dry.TotalSegments != totalSegs || dry.AlreadyV8 != 2 || dry.EligibleSegments != totalSegs-2 || dry.Upgraded != 0 || dry.Generation != 1 {
		t.Fatalf("unexpected DryRun result: %+v", dry)
	}

	// P2-D07: Negative MaxSegments MUST be rejected.
	if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{MaxSegments: -1, DryRun: true}); err == nil {
		t.Fatal("expected error for negative MaxSegments")
	}

	// P1-3: Destructive upgrade (!DryRun && !RetainObsolete) WITHOUT TxHashResolver MUST fail closed!
	if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{Workers: 2, RetainObsolete: false}); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
		t.Fatalf("destructive upgrade without TxHashResolver = %v, want fail-closed error", err)
	}

	// P1-3: Destructive upgrade with mismatched/unrecoverable anchor txHash MUST
	// fail closed BEFORE publishing any manifest change or unlinking any file!
	badAnchorRes := newTestEventLogTxHashResolver(allRows)
	badAnchorRes.corruptAll = true
	if badRes, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
		Workers:        2,
		RetainObsolete: false,
		TxHashResolver: badAnchorRes,
	}); err == nil || !strings.Contains(err.Error(), "mismatch") || (badRes != nil && badRes.Upgraded != 0) {
		t.Fatalf("corrupted anchor resolver = (%+v, %v), want txHash mismatch with 0 upgraded", badRes, err)
	}
	if mAfterBad, err := LoadProductionManifest(dir); err != nil || mAfterBad.Generation != 1 {
		t.Fatalf("manifest mutated after failed anchor check: gen=%d err=%v", mAfterBad.Generation, err)
	}

	goodResolver := newTestEventLogTxHashResolver(allRows)

	// 2) Partial upgrade with MaxSegments=4, RetainObsolete=true (allowed without TxHashResolver!).
	var progressCalls int
	part, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
		Workers:        4,
		MaxSegments:    4,
		RetainObsolete: true,
		Progress: func(p EventLogV8UpgradeProgress) {
			progressCalls++
		},
	})
	if err != nil {
		t.Fatalf("partial upgrade: %v", err)
	}
	if part.Upgraded != 4 || part.RemainingEligible != totalSegs-6 || part.DeletedFiles != 0 || progressCalls != 4 {
		t.Fatalf("unexpected partial result: %+v (progressCalls=%d)", part, progressCalls)
	}
	mPart, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(mPart.Retired) != 4 {
		t.Fatalf("expected 4 retained retired refs, got %d", len(mPart.Retired))
	}

	// Simulate crash mid-reconciliation after Phase-1 verified_for_removal
	// transition and unlink of 1 of the 4 retired files, leaving the other 3
	// pending files still on disk. The next destructive run must reconcile BOTH
	// the already-unlinked verified_for_removal entry AND the 3 leftover pending
	// on-disk obsolete files!
	if err := markEventLogV8RetainedVerifiedForRemoval(dir, []string{mPart.Retired[0].Path}); err != nil {
		t.Fatalf("mark verified_for_removal: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, mPart.Retired[0].Path)); err != nil {
		t.Fatalf("simulate partial unlink: %v", err)
	}

	// 3) Full upgrade of remaining 16 segments across parallel workers with RetainObsolete=false + verified TxHashResolver.
	full, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
		Workers:        4,
		RetainObsolete: false,
		TxHashResolver: goodResolver,
	})
	if err != nil {
		t.Fatalf("full upgrade: %v", err)
	}
	// 16 newly upgraded + 3 leftover on-disk retired = 19 deleted files;
	// 16 newly upgraded + 4 prior retired (1 already ENOENT + 3 just deleted) = 20 retired trimmed!
	if full.Upgraded != totalSegs-6 || full.RemainingEligible != 0 || full.DeletedFiles != (totalSegs-6)+3 || full.RetiredTrimmed != (totalSegs-6)+4 {
		t.Fatalf("unexpected full result: %+v", full)
	}
	mAfterFull, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(mAfterFull.Retired) != 0 {
		t.Fatalf("expected 0 retired entries after reconciliation, got %d", len(mAfterFull.Retired))
	}

	// 4) Idempotent re-run reports 0 eligible.
	noop, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
		Workers:        4,
		RetainObsolete: false,
		TxHashResolver: goodResolver,
	})
	if err != nil {
		t.Fatalf("idempotent rerun: %v", err)
	}
	if noop.AlreadyV8 != totalSegs || noop.EligibleSegments != 0 || noop.Upgraded != 0 {
		t.Fatalf("unexpected idempotent rerun result: %+v", noop)
	}

	// 5) Verify every active event-log segment is V8, passes CheckEventLogSegment,
	//    every companion .idx passes verifyEventLogIndexSegmentAgainstEventLogs,
	//    and reading the entire range through Manager matches allRows bit-exact!
	mFinal, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	evFinal := eventLogRefs(mFinal)
	idxFinal := eventLogIndexRefs(mFinal)
	if len(evFinal) != totalSegs || len(idxFinal) != totalSegs {
		t.Fatalf("final counts ev=%d idx=%d, want %d/%d", len(evFinal), len(idxFinal), totalSegs, totalSegs)
	}
	for i, ref := range evFinal {
		ver, err := eventLogSegmentVersionFast(dir, ref)
		if err != nil || ver != EventLogSegmentV8Version {
			t.Fatalf("seg %d version = %d/%v, want 8", i, ver, err)
		}
		if err := CheckEventLogSegment(dir, ref); err != nil {
			t.Fatalf("CheckEventLogSegment(%d): %v", i, err)
		}
		if ref.SourceBlockHash == "" || ref.AggregationSteps != 2 {
			t.Fatalf("seg %d lost anchor/steps: %+v", i, ref)
		}
	}
	for _, idxRef := range idxFinal {
		companions := eventLogRefsForIndex(evFinal, idxRef)
		if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, idxRef, companions); err != nil {
			t.Fatalf("verify index %q against V8: %v", idxRef.Path, err)
		}
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetEventLogTxHashResolver(newTestEventLogTxHashResolver(allRows))
	var gotAll []EventLog
	covered, err := mgr.IterateCoveredEventLogs(1, uint64(totalSegs)*segBlocks, EventLogFilter{}, func(row EventLog) (bool, error) {
		gotAll = append(gotAll, row)
		return true, nil
	})
	if err != nil || !covered {
		t.Fatalf("IterateCoveredEventLogs: covered=%v err=%v", covered, err)
	}
	assertEventLogsEqual(t, gotAll, allRows)

	// 6) Concurrent manifest mutation check: stale expectedGen MUST fail closed
	//    for BOTH batch publish AND retired trim (P2-D01)!
	if _, err := publishEventLogV8UpgradeBatchManifest(dir, []SegmentRef{evFinal[0]}, []SegmentRef{evFinal[0]}, mFinal.Generation-1); err == nil || !strings.Contains(err.Error(), "changed concurrently") {
		t.Fatalf("stale expectedGen publish err = %v, want changed concurrently", err)
	}
	if _, _, _, err := trimUnlinkedEventLogRetiredManifestExpectedGen(dir, mFinal.Generation-1, map[string]struct{}{evFinal[0].Path: {}}, map[string]SegmentRef{evFinal[0].Path: evFinal[0]}); err == nil || !strings.Contains(err.Error(), "changed concurrently") {
		t.Fatalf("stale expectedGen trim err = %v, want changed concurrently", err)
	}
}

type mutatingBlockHashEventReader struct {
	rows   []EventLog
	passes int
}

func (r *mutatingBlockHashEventReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return len(r.rows) > 0 && fromBlock == r.rows[0].BlockNum && toBlock == r.rows[len(r.rows)-1].BlockNum, nil
}

func (r *mutatingBlockHashEventReader) IterateEventLogs(fromBlock, toBlock uint64, _ EventLogFilter, fn func(EventLog) (bool, error)) error {
	r.passes++
	for _, row := range r.rows {
		if r.passes == 2 {
			row.BlockHash[31] ^= 0x01
		}
		cont, err := fn(row)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func TestEventLogV8TwoPassBlockHashMutationAndChainDBResolverFailClosed(t *testing.T) {
	// P2-D03: Two-pass V8 build MUST reject a source whose BlockHash mutates between passes.
	rows, _, _, _, _ := buildRealisticEventLogV6FixtureRows(t, 40)
	fromBlock, toBlock := rows[0].BlockNum, rows[len(rows)-1].BlockNum
	mutReader := &mutatingBlockHashEventReader{rows: rows}
	if _, err := BuildEventLogV8SegmentFromReader(mutReader, t.TempDir(), EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock); err == nil || !strings.Contains(err.Error(), "block dictionary changed") {
		t.Fatalf("expected pass-2 block hash change error, got %v", err)
	}

	// P1-1 + P1-2: NewChainDBEventLogTxHashResolver MUST verify BlockNum AND BlockHash.
	mem := rawdb.NewMemoryDatabase()
	chainDB := rawdb.NewChainDB(mem, nil)
	makeBlock := func(num int64) (*types.Block, common.Hash) {
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{Timestamp: 1000 + num},
		})
		pb := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: num, Timestamp: 1000 + num},
			},
			Transactions: []*corepb.Transaction{tx.Proto()},
		}
		blk := types.NewBlockFromPB(pb)
		return blk, tx.Hash()
	}
	blk1, tx1 := makeBlock(1)
	blk70, tx70 := makeBlock(70)
	if err := rawdb.WriteBlock(mem, blk1); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlock(mem, blk70); err != nil {
		t.Fatal(err)
	}
	// Deliberately store blk1's bytes under block number 2 to test header BlockNum verification!
	raw1, _, err := rawdb.ReadBlockRawStrict(chainDB, 1)
	if err != nil {
		t.Fatal(err)
	}
	blk2Key := append([]byte{'b', '-'}, binary.BigEndian.AppendUint64(nil, 2)...)
	if err := mem.Put(blk2Key, raw1); err != nil {
		t.Fatal(err)
	}

	resolver := NewChainDBEventLogTxHashResolver(chainDB)

	// Valid multi-frame request with exact BlockHashes succeeds.
	got, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: blk1.Hash(), TxIndices: []uint64{0}},
		{BlockNum: 70, BlockHash: blk70.Hash(), TxIndices: []uint64{0}},
	})
	if err != nil {
		t.Fatalf("valid ResolveBlockTxHashes: %v", err)
	}
	if got[1][0] != tx1 || got[70][0] != tx70 {
		t.Fatalf("resolved txHashes mismatch: got=%v", got)
	}

	// Wrong expected BlockHash MUST fail closed!
	wrongHash := blk1.Hash()
	wrongHash[31] ^= 0xff
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: wrongHash, TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "block hash mismatch") {
		t.Fatalf("wrong blockHash err = %v, want block hash mismatch", err)
	}

	// Wrong stored block number in header MUST fail closed!
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 2, BlockHash: blk1.Hash(), TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "block number mismatch") {
		t.Fatalf("wrong blockNum err = %v, want block number mismatch", err)
	}

	// Conflicting expected BlockHashes for the same BlockNum MUST fail closed!
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: blk1.Hash(), TxIndices: []uint64{0}},
		{BlockNum: 1, BlockHash: wrongHash, TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "conflicting expected block hashes") {
		t.Fatalf("conflicting blockHash err = %v, want conflicting expected block hashes", err)
	}
}

func TestEventLogV8Pass2AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x88))
	topic := common.Hash{0xd4}

	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+1)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*999)
			rows = append(rows, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic[:]},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("P1_02_RetryRefusesDeleteAfterSameSizeActiveV8Corruption", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		// Upgrade with RetainObsolete=true (leaves V7 on disk in manifest.Retired).
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{RetainObsolete: true}); err != nil {
			t.Fatalf("retain-obsolete upgrade: %v", err)
		}
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		v8Ref := eventLogRefs(m)[0]
		v8Path := filepath.Join(dir, v8Ref.Path)
		rawV8, err := os.ReadFile(v8Path)
		if err != nil {
			t.Fatal(err)
		}
		// Same-size mutation preserving gtevlg8\n magic (flip byte in payload/row section).
		if err := os.Chmod(v8Path, 0o644); err != nil {
			t.Fatal(err)
		}
		rawV8[len(rawV8)-1] ^= 0xff
		if err := os.WriteFile(v8Path, rawV8, 0o444); err != nil {
			t.Fatal(err)
		}

		// Destructive retry MUST fail closed and MUST NOT delete the retired V7 file!
		res := newTestEventLogTxHashResolver(rows)
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: res,
		}); err == nil {
			t.Fatal("expected retry reconciliation to fail closed on corrupted active V8 replacement")
		}
		if _, statErr := os.Stat(filepath.Join(dir, s7.Path)); statErr != nil {
			t.Fatalf("retired V7 source was deleted despite active V8 corruption: %v", statErr)
		}
		// Retired V7 must still be intact and readable.
		if err := CheckEventLogSegment(dir, s7); err != nil {
			t.Fatalf("retired V7 no longer valid: %v", err)
		}
	})

	t.Run("P1_03_RetryPropagatesRetiredSourceOpenAndStatErrors", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{RetainObsolete: true}); err != nil {
			t.Fatalf("retain-obsolete upgrade: %v", err)
		}
		// Corrupt retired V7 header so OpenEventLogSegment returns an error.
		v7Path := filepath.Join(dir, s7.Path)
		rawV7, err := os.ReadFile(v7Path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(v7Path, 0o644); err != nil {
			t.Fatal(err)
		}
		copy(rawV7[:8], []byte("CORRUPT!"))
		if err := os.WriteFile(v7Path, rawV7, 0o444); err != nil {
			t.Fatal(err)
		}

		res := newTestEventLogTxHashResolver(rows)
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: res,
		}); err == nil || !strings.Contains(err.Error(), "open retired event-log source") {
			t.Fatalf("retry with corrupt retired V7 err = %v, want open retired event-log source error", err)
		}
		if _, statErr := os.Stat(v7Path); statErr != nil {
			t.Fatalf("retired V7 source was deleted despite OpenEventLogSegment failure: %v", statErr)
		}
	})

	t.Run("P1_04_17RowSegmentMissingRow15FailsFullRecoverability", func(t *testing.T) {
		// Exact trigger: 17 rows across 17 distinct blocks [1..17]; 16 sampled
		// anchors cover indices 0..14 and 16 (blocks 1..15 and 17), skipping
		// row index 15 (block 16). Missing ONLY block 16 MUST fail closed!
		dir := t.TempDir()
		rows := makeRows(1, 17)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 17, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		missing16 := newTestEventLogTxHashResolver(rows)
		missing16.omitBlock = 16 // row index 15!
		missing16.omitTx = 0
		missing16.hasOmit = true

		// 1) UpgradeEventLogsV8Context must fail closed and preserve manifest + V7.
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: missing16,
		}); err == nil || !strings.Contains(err.Error(), "missing block=16") {
			t.Fatalf("UpgradeEventLogsV8Context with missing block 16 = %v, want missing block=16", err)
		}
		if m, err := LoadProductionManifest(dir); err != nil || m.Generation != 1 {
			t.Fatalf("manifest changed on failed 100%% recoverability check: gen=%d err=%v", m.Generation, err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, s7.Path)); statErr != nil {
			t.Fatalf("V7 source deleted after failed 100%% recoverability check: %v", statErr)
		}

		// 2) CompactEventLogsContext must also fail closed on missing block 16.
		if _, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:   64,
			TargetVersion:  EventLogSegmentV8Version,
			PreferLegacy:   true,
			TxHashResolver: missing16,
		}); err == nil || !strings.Contains(err.Error(), "missing block=16") {
			t.Fatalf("CompactEventLogsContext with missing block 16 = %v, want missing block=16", err)
		}

		// 3) Complete resolver succeeds!
		fullRes := newTestEventLogTxHashResolver(rows)
		upRes, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: fullRes,
		})
		if err != nil || upRes.Upgraded != 1 || upRes.DeletedFiles != 1 {
			t.Fatalf("UpgradeEventLogsV8Context with complete resolver = (%+v, %v)", upRes, err)
		}
	})

	t.Run("P1_05_UnverifiedRetainedMarkerBlocksAutomaticRetiredPruning", func(t *testing.T) {
		dir := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		allRows := append(append([]EventLog(nil), rowsA...), rowsB...)
		resolver := newTestEventLogTxHashResolver(allRows)

		sA, idxA, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		sB, idxB, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{sA, idxA, sB, idxB})); err != nil {
			t.Fatal(err)
		}

		// Step 1: Upgrade 1 segment WITH resolver + RetainObsolete=true -> verified
		// recoverable, so NOT added to unverified-retained marker!
		// Largest/first by tie-breaker is sA [1,10] (if sizes equal, ascending FromTxNum).
		firstPath := sA.Path
		secondPath := sB.Path
		if sB.Size > sA.Size {
			firstPath, secondPath = sB.Path, sA.Path
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			MaxSegments:    1,
			RetainObsolete: true,
			TxHashResolver: resolver,
		}); err != nil {
			t.Fatalf("verified retain-obsolete upgrade: %v", err)
		}
		if marked, err := loadEventLogV8UnverifiedRetained(dir); err != nil || len(marked) != 0 {
			t.Fatalf("verified upgrade should not create unverified marker: marked=%v err=%v", marked, err)
		}

		// Step 2: Upgrade remaining segment WITHOUT resolver + RetainObsolete=true ->
		// MUST durably write secondPath to event-log-v8-unverified-retained.json!
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: true,
			TxHashResolver: nil,
		}); err != nil {
			t.Fatalf("unverified retain-obsolete upgrade: %v", err)
		}
		marked, err := loadEventLogV8UnverifiedRetained(dir)
		if err != nil {
			t.Fatalf("load unverified marker: %v", err)
		}
		if len(marked) != 1 {
			t.Fatalf("expected 1 unverified-retained path, got %v", marked)
		}
		if _, ok := marked[secondPath]; !ok {
			t.Fatalf("expected %q in unverified-retained marker, got %v", secondPath, marked)
		}

		// Step 3: VerifyActiveEventLogsForRetiredContext MUST reject secondPath!
		mCur, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		var secondRef SegmentRef
		for _, r := range mCur.Retired {
			if r.Path == secondPath {
				secondRef = r
				break
			}
		}
		if err := VerifyActiveEventLogsForRetiredContext(ctx, dir, mCur, []SegmentRef{secondRef}, nil); err == nil || !strings.Contains(err.Error(), eventLogV8UnverifiedRetainedFile) {
			t.Fatalf("VerifyActiveEventLogsForRetiredContext on marked ref = %v, want protected error", err)
		}

		// Step 4: Routine PruneRetiredSegmentFilesContextWithVerifier (matching
		// Pruner) MUST prune firstPath (unrelated verified retired file) while
		// SKIPPING secondPath (FilesSkippedRetained == 1)!
		pruneRes, err := PruneRetiredSegmentFilesContextWithVerifier(ctx, dir, func(ctx context.Context, d string, vm *Manifest) error {
			var retiredEv []SegmentRef
			for _, r := range vm.Retired {
				if r.Kind == SegmentEventLog {
					retiredEv = append(retiredEv, r)
				}
			}
			return VerifyActiveEventLogsForRetiredContext(ctx, d, vm, retiredEv, nil)
		})
		if err != nil {
			t.Fatalf("PruneRetiredSegmentFilesContextWithVerifier: %v", err)
		}
		if pruneRes.FilesDeleted != 1 || pruneRes.FilesSkippedRetained != 1 {
			t.Fatalf("pruneRes = %+v, want FilesDeleted=1 FilesSkippedRetained=1", pruneRes)
		}
		if _, err := os.Stat(filepath.Join(dir, firstPath)); !os.IsNotExist(err) {
			t.Fatalf("verified retired file %q should have been pruned: err=%v", firstPath, err)
		}
		if _, err := os.Stat(filepath.Join(dir, secondPath)); err != nil {
			t.Fatalf("unverified-retained file %q MUST still exist on disk: %v", secondPath, err)
		}

		// Default exhaustive PruneRetiredSegmentFilesContext MUST also skip secondPath!
		pruneDefault, err := PruneRetiredSegmentFilesContext(ctx, dir)
		if err != nil {
			t.Fatalf("PruneRetiredSegmentFilesContext: %v", err)
		}
		if pruneDefault.FilesDeleted != 0 || pruneDefault.FilesSkippedRetained != 1 {
			t.Fatalf("pruneDefault = %+v, want FilesDeleted=0 FilesSkippedRetained=1", pruneDefault)
		}

		// Step 5: Corrupting event-log-v8-unverified-retained.json MUST fail closed!
		markerPath := filepath.Join(dir, eventLogV8UnverifiedRetainedFile)
		origMarker, err := os.ReadFile(markerPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(markerPath, []byte("{corrupt-json"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := PruneRetiredSegmentFilesContext(ctx, dir); err == nil {
			t.Fatal("expected PruneRetiredSegmentFilesContext to fail closed on corrupt marker")
		}
		if err := VerifyActiveEventLogsForRetiredContext(ctx, dir, mCur, []SegmentRef{secondRef}, nil); err == nil {
			t.Fatal("expected VerifyActiveEventLogsForRetiredContext to fail closed on corrupt marker")
		}
		if err := os.WriteFile(markerPath, origMarker, 0o600); err != nil {
			t.Fatal(err)
		}

		// Step 6: Destructive UpgradeEventLogsV8Context with valid resolver verifies
		// 100% recoverability of secondPath, deletes it, trims manifest.Retired,
		// and removes event-log-v8-unverified-retained.json!
		reconcileRes, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: resolver,
		})
		if err != nil {
			t.Fatalf("destructive reconcile: %v", err)
		}
		if reconcileRes.DeletedFiles != 1 || reconcileRes.RetiredTrimmed != 2 {
			t.Fatalf("reconcileRes = %+v, want DeletedFiles=1 RetiredTrimmed=2", reconcileRes)
		}
		if _, err := os.Stat(filepath.Join(dir, secondPath)); !os.IsNotExist(err) {
			t.Fatalf("reconciled file %q should be deleted: err=%v", secondPath, err)
		}
		if _, err := os.Stat(markerPath); !os.IsNotExist(err) {
			t.Fatalf("empty marker %q should be removed after reconciliation: err=%v", markerPath, err)
		}
	})

	t.Run("P2_02_ZeroExpectedBlockHashRejected", func(t *testing.T) {
		// 1) ChainDBEventLogTxHashResolver rejects zero BlockHash and zero+nonzero duplicates.
		mem := rawdb.NewMemoryDatabase()
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{Timestamp: 2001},
		})
		blk1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 2001},
			},
			Transactions: []*corepb.Transaction{tx.Proto()},
		})
		if err := rawdb.WriteBlock(mem, blk1); err != nil {
			t.Fatal(err)
		}
		chainRes := NewChainDBEventLogTxHashResolver(rawdb.NewChainDB(mem, nil))
		if _, err := chainRes.ResolveBlockTxHashes(ctx, []EventLogBlockTxHashRequest{
			{BlockNum: 1, BlockHash: common.Hash{}, TxIndices: []uint64{0}},
		}); err == nil || !strings.Contains(err.Error(), "zero expected block hash") {
			t.Fatalf("zero BlockHash err = %v, want zero expected block hash", err)
		}
		if _, err := chainRes.ResolveBlockTxHashes(ctx, []EventLogBlockTxHashRequest{
			{BlockNum: 1, BlockHash: common.Hash{}, TxIndices: []uint64{0}},
			{BlockNum: 1, BlockHash: blk1.Hash(), TxIndices: []uint64{0}},
		}); err == nil {
			t.Fatal("expected error for zero + nonzero duplicate BlockHash request")
		}
		if _, err := chainRes.ResolveBlockTxHashes(ctx, []EventLogBlockTxHashRequest{
			{BlockNum: 1, BlockHash: blk1.Hash(), TxIndices: []uint64{0}},
			{BlockNum: 1, BlockHash: common.Hash{}, TxIndices: []uint64{0}},
		}); err == nil {
			t.Fatal("expected error for nonzero + zero duplicate BlockHash request")
		}

		// 2) Codex P2-02: V8 construction AND V7->V8 fast transcode MUST reject
		//    zero BlockHash before publishing, AND CheckEventLogSegment +
		//    IterateLogsWithResolver MUST reject a synthetic raw V8 file with a
		//    zero BlockHash in its blockDict!
		zeroDir := t.TempDir()
		zeroRows := makeRows(1, 2)
		zeroRows[0].BlockHash = common.Hash{}
		if _, err := BuildEventLogV8SegmentFromReader(eventLogRowsReader{rows: zeroRows}, zeroDir, EventLogSegmentPath(1, 2), 1, 2); err == nil || !strings.Contains(err.Error(), "zero block hash") {
			t.Fatalf("V8 build with zero BlockHash err = %v, want zero block hash", err)
		}

		// V7 allows constructing zero BlockHash fixture; V7->V8 transcode and
		// recoverability verification MUST both reject it!
		v7Zero, err := BuildEventLogV7SegmentFromReader(eventLogRowsReader{rows: zeroRows}, zeroDir, EventLogSegmentPath(1, 2), 1, 2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := transcodeEventLogSegmentToV8(ctx, zeroDir, v7Zero, nil); err == nil || !strings.Contains(err.Error(), "zero block hash") {
			t.Fatalf("V7->V8 transcode with zero BlockHash err = %v, want zero block hash", err)
		}
		seg7, err := OpenEventLogSegment(zeroDir, v7Zero)
		if err != nil {
			t.Fatal(err)
		}
		defer seg7.Close()
		if err := verifyEventLogSourceTxHashRecoverability(ctx, seg7, newTestEventLogTxHashResolver(zeroRows)); err == nil || !strings.Contains(err.Error(), "zero block hash") {
			t.Fatalf("V7 recoverability with zero BlockHash err = %v, want zero block hash", err)
		}

		// Patch a valid V8 segment's blockDict entry 0 hash to all-zeros on disk
		// (updating ref.Checksum) to verify BOTH CheckEventLogSegment and
		// IterateLogsWithResolver fail closed on synthetic raw V8 zero BlockHash!
		validRows := makeRows(1, 2)
		v8Valid, err := BuildEventLogV8SegmentFromReader(eventLogRowsReader{rows: validRows}, zeroDir, EventLogSegmentPath(1, 2), 1, 2)
		if err != nil {
			t.Fatal(err)
		}
		v8Path := filepath.Join(zeroDir, v8Valid.Path)
		rawV8, err := os.ReadFile(v8Path)
		if err != nil {
			t.Fatal(err)
		}
		// blockDict starts immediately at eventLogV3HeaderSize (176): 8B count,
		// then entry 0 = [8B blockNum][32B blockHash].
		zeroStart := eventLogV3HeaderSize + 8 + 8
		for i := zeroStart; i < zeroStart+common.HashLength; i++ {
			rawV8[i] = 0
		}
		patchedRel := filepath.ToSlash(filepath.Join("log", "event-log-1-2-patched-zero.seg"))
		patchedAbs := filepath.Join(zeroDir, filepath.FromSlash(patchedRel))
		if err := os.WriteFile(patchedAbs, rawV8, 0o444); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(rawV8)
		patchedRef := v8Valid
		patchedRef.Path = patchedRel
		patchedRef.Checksum = "sha256:" + hex.EncodeToString(sum[:])

		if err := CheckEventLogSegment(zeroDir, patchedRef); err == nil || !strings.Contains(err.Error(), "zero block hash") {
			t.Fatalf("CheckEventLogSegment on zero-hash V8 err = %v, want zero block hash", err)
		}
		seg8, err := OpenEventLogSegment(zeroDir, patchedRef)
		if err != nil {
			t.Fatal(err)
		}
		defer seg8.Close()
		if err := seg8.IterateLogsWithResolver(ctx, 1, 2, EventLogFilter{}, newTestEventLogTxHashResolver(validRows), func(EventLog) (bool, error) {
			return true, nil
		}); err == nil || !strings.Contains(err.Error(), "zero block hash") {
			t.Fatalf("V8 read with zero BlockHash err = %v, want zero block hash", err)
		}
	})

	t.Run("P2_05_InPlaceSourceMutationDuringTranscodeAndMergeFailsClosed", func(t *testing.T) {
		mutateInPlaceSameSizeAndMtime := func(canonRoot, relPath string) {
			abs := filepath.Join(canonRoot, filepath.FromSlash(relPath))
			st, err := os.Stat(abs)
			if err != nil {
				return
			}
			_ = os.Chmod(abs, 0o644)
			f, err := os.OpenFile(abs, os.O_RDWR, 0)
			if err != nil {
				return
			}
			var b [1]byte
			if _, err := f.ReadAt(b[:], st.Size()-1); err == nil {
				b[0] ^= 0xff
				_, _ = f.WriteAt(b[:], st.Size()-1)
			}
			_ = f.Close()
			_ = os.Chtimes(abs, st.ModTime(), st.ModTime())
		}

		// 1) Fast-path V7 -> V8 transcode catches in-place mutation!
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		prevHook := testBeforeEventLogV8PostTranscodeVerifyHook
		mutated := false
		testBeforeEventLogV8PostTranscodeVerifyHook = func(canonRoot, relPath string) {
			if !mutated && relPath == s7.Path {
				mutated = true
				mutateInPlaceSameSizeAndMtime(canonRoot, relPath)
			}
		}
		_, transErr := transcodeEventLogSegmentToV8(ctx, dir, s7, nil)
		testBeforeEventLogV8PostTranscodeVerifyHook = prevHook
		if transErr == nil || !strings.Contains(transErr.Error(), "during consumption") {
			t.Fatalf("expected post-consume checksum/mutation failure on fast transcode, got %v", transErr)
		}

		// 2) Generic multi-segment V6+V6 -> V8 merge path catches in-place mutation!
		mergeDir := t.TempDir()
		sA, iA, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(1, 10)}, mergeDir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		sB, iB, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(11, 20)}, mergeDir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(mergeDir, NewManifest(1, 1, []SegmentRef{sA, iA, sB, iB})); err != nil {
			t.Fatal(err)
		}
		mutated = false
		testBeforeEventLogV8PostTranscodeVerifyHook = func(canonRoot, relPath string) {
			if !mutated && relPath == sB.Path {
				mutated = true
				mutateInPlaceSameSizeAndMtime(canonRoot, relPath)
			}
		}
		_, mergeErr := CompactEventLogsContext(ctx, mergeDir, EventLogCompactionConfig{
			TargetBlocks:       64,
			TargetVersion:      EventLogSegmentV8Version,
			MinV5MergeSegments: 2,
			PreferLegacy:       true,
			TxHashResolver:     newTestEventLogTxHashResolver(rows),
		})
		testBeforeEventLogV8PostTranscodeVerifyHook = prevHook
		if mergeErr == nil || !strings.Contains(mergeErr.Error(), "during consumption") {
			t.Fatalf("expected post-consume checksum/mutation failure on multi-segment V8 merge, got %v", mergeErr)
		}
	})

	t.Run("P2_06_V3SourceRejectedImmediatelyBeforeDryRunOrPublish", func(t *testing.T) {
		dir := t.TempDir()
		rows1 := makeRows(1, 10)
		rows2 := makeRows(11, 20)
		s1, i1, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows1}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s2, i2, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows2}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Craft a V3 magic event-log segment [21, 30] in manifest.json.
		v3Rel := EventLogSegmentPath(21, 30)
		v3Abs := filepath.Join(dir, filepath.FromSlash(v3Rel))
		if err := os.MkdirAll(filepath.Dir(v3Abs), 0o755); err != nil {
			t.Fatal(err)
		}
		v3Payload := make([]byte, eventLogV3HeaderSize)
		copy(v3Payload[:8], eventLogMagicV3[:])
		if err := os.WriteFile(v3Abs, v3Payload, 0o444); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(v3Payload)
		v3Ref := SegmentRef{
			Dataset:   SegmentDatasetEventLog,
			Kind:      SegmentEventLog,
			FromTxNum: 21,
			ToTxNum:   30,
			Path:      v3Rel,
			Size:      uint64(len(v3Payload)),
			Checksum:  "sha256:" + hex.EncodeToString(sum[:]),
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s1, i1, s2, i2, v3Ref})); err != nil {
			t.Fatal(err)
		}

		// DryRun MUST reject V3 immediately!
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{DryRun: true}); err == nil || !strings.Contains(err.Error(), "version 3") {
			t.Fatalf("DryRun with V3 source err = %v, want unsupported version 3 error", err)
		}

		// Real upgrade MUST reject V3 immediately BEFORE publishing any earlier batch!
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			MaxSegments:    1,
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(append(rows1, rows2...)),
		}); err == nil || !strings.Contains(err.Error(), "version 3") {
			t.Fatalf("real upgrade with V3 source err = %v, want unsupported version 3 error", err)
		}
		if m, err := LoadProductionManifest(dir); err != nil || m.Generation != 1 {
			t.Fatalf("earlier batch was published despite V3 source in manifest: gen=%d err=%v", m.Generation, err)
		}
	})
}

func TestEventLogV8Pass3AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x91))
	topic := common.Hash{0xe5}

	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+7)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*777)
			rows = append(rows, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic[:]},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("Item2_AggregatorColdV8ReplacementAndPreflight", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}

		// P1-06: Preflight and Aggregator.BuildEventLogsFromReaderWithBuildOptions
		// replacing pre-V8 with V8 MUST fail closed without a resolver!
		if err := PreflightColdEventLogRebuild(dir, 1, 20, EventLogSegmentV8Version, nil); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
			t.Fatalf("PreflightColdEventLogRebuild(V7->V8, nil) = %v, want TxHashResolver error", err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		agg := NewAggregator(dir)
		if _, err := agg.BuildEventLogsFromReaderWithBuildOptions(mgr, 1, 20, EventLogBuildOptions{
			Version: EventLogSegmentV8Version,
		}); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
			t.Fatalf("BuildEventLogsFromReaderWithBuildOptions(V7->V8, nil) = %v, want TxHashResolver error", err)
		}

		// Missing block body in resolver MUST also fail closed BEFORE publishing!
		missingRes := newTestEventLogTxHashResolver(rows)
		missingRes.omitBlock = 12
		missingRes.omitTx = 0
		missingRes.hasOmit = true
		if _, err := agg.BuildEventLogsFromReaderWithBuildOptions(mgr, 1, 20, EventLogBuildOptions{
			Version:        EventLogSegmentV8Version,
			TxHashResolver: missingRes,
		}); err == nil || !strings.Contains(err.Error(), "missing block=12") {
			t.Fatalf("BuildEventLogsFromReaderWithBuildOptions(V7->V8, missing block 12) = %v, want missing block=12", err)
		}
		if m, err := LoadProductionManifest(dir); err != nil || m.Generation != 1 {
			t.Fatalf("manifest changed after failed V8 cold rebuild: gen=%d err=%v", m.Generation, err)
		}

		// With complete resolver, V7 -> V8 cold rebuild succeeds!
		goodRes := newTestEventLogTxHashResolver(rows)
		res8, err := agg.BuildEventLogsFromReaderWithBuildOptions(mgr, 1, 20, EventLogBuildOptions{
			Version:        EventLogSegmentV8Version,
			TxHashResolver: goodRes,
		})
		if err != nil || res8.Manifest.Generation != 2 {
			t.Fatalf("BuildEventLogsFromReaderWithBuildOptions(V7->V8, complete) = (%+v, %v)", res8, err)
		}

		// P2-09: Now active segment is V8; rebuilding V8 -> V6 WITHOUT resolver
		// MUST fail closed in both PreflightColdEventLogRebuild and Aggregator!
		if err := PreflightColdEventLogRebuild(dir, 1, 20, EventLogSegmentV6Version, nil); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
			t.Fatalf("PreflightColdEventLogRebuild(V8->V6, nil) = %v, want requires a txHash resolver", err)
		}
		if _, err := agg.BuildEventLogsFromReaderWithBuildOptions(mgr, 1, 20, EventLogBuildOptions{
			Version: EventLogSegmentV6Version,
		}); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
			t.Fatalf("BuildEventLogsFromReaderWithBuildOptions(V8->V6, nil) = %v, want requires a txHash resolver", err)
		}
		// With complete resolver passed via opts.TxHashResolver (even without mutating mgr!), V8 -> V6 succeeds!
		res6, err := agg.BuildEventLogsFromReaderWithBuildOptions(mgr, 1, 20, EventLogBuildOptions{
			Version:        EventLogSegmentV6Version,
			TxHashResolver: goodRes,
		})
		if err != nil || res6.Manifest.Generation != 3 {
			t.Fatalf("BuildEventLogsFromReaderWithBuildOptions(V8->V6, complete) = (%+v, %v)", res6, err)
		}
	})

	t.Run("Item3_LockedPreUnlinkGuardCatchesConcurrentManifestOrActiveV8Change", func(t *testing.T) {
		// Subcase A: Concurrent manifest generation advance right before os.Remove
		// inside deleteObsoleteEventLogCompactionFilesWithGuard MUST abort BEFORE
		// deleting the retired V7 file!
		setupRetained := func(t *testing.T) (string, SegmentRef, SegmentRef, []EventLog) {
			t.Helper()
			dir := t.TempDir()
			rows := makeRows(1, 20)
			s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
				t.Fatal(err)
			}
			if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{RetainObsolete: true}); err != nil {
				t.Fatal(err)
			}
			m, err := LoadProductionManifest(dir)
			if err != nil {
				t.Fatal(err)
			}
			return dir, s7, eventLogRefs(m)[0], rows
		}

		// Case 3A: Manifest generation advances right before os.Remove.
		dirA, s7A, _, rowsA := setupRetained(t)
		prevHook := testAfterEvictBeforeRemoveHook
		triggered := false
		testAfterEvictBeforeRemoveHook = func(canonRoot, normRel, physPath string) {
			if triggered {
				return
			}
			triggered = true
			// Simulate concurrent manifest generation bump on disk right before unlink!
			mCur, err := loadProductionManifestReadOnly(canonRoot)
			if err != nil {
				return
			}
			mNext := cloneManifest(mCur)
			mNext.Generation = mCur.Generation + 1
			raw, _ := json.MarshalIndent(mNext, "", "  ")
			_ = os.WriteFile(filepath.Join(canonRoot, ManifestFile), raw, 0o644)
		}
		_, errA := UpgradeEventLogsV8Context(ctx, dirA, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rowsA),
		})
		testAfterEvictBeforeRemoveHook = prevHook
		if errA == nil || !strings.Contains(errA.Error(), "manifest changed concurrently before unlink") {
			t.Fatalf("Case 3A err = %v, want manifest changed concurrently before unlink", errA)
		}
		if _, statErr := os.Stat(filepath.Join(dirA, s7A.Path)); statErr != nil {
			t.Fatalf("Case 3A: retired V7 was deleted despite concurrent manifest advance: %v", statErr)
		}

		// Case 3B: Active V8 replacement file is replaced right before os.Remove.
		dirB, s7B, v8B, rowsB := setupRetained(t)
		triggered = false
		testAfterEvictBeforeRemoveHook = func(canonRoot, normRel, physPath string) {
			if triggered {
				return
			}
			triggered = true
			v8Abs := filepath.Join(canonRoot, filepath.FromSlash(v8B.Path))
			data, err := os.ReadFile(v8Abs)
			if err != nil {
				return
			}
			data[len(data)-1] ^= 0xff
			tmpAbs := v8Abs + ".replaced"
			if err := os.WriteFile(tmpAbs, data, 0o444); err == nil {
				_ = os.Rename(tmpAbs, v8Abs)
			}
		}
		_, errB := UpgradeEventLogsV8Context(ctx, dirB, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rowsB),
		})
		testAfterEvictBeforeRemoveHook = prevHook
		if errB == nil || !strings.Contains(errB.Error(), "changed identity before retired cleanup") {
			t.Fatalf("Case 3B err = %v, want active V8 changed identity before retired cleanup", errB)
		}
		if _, statErr := os.Stat(filepath.Join(dirB, s7B.Path)); statErr != nil {
			t.Fatalf("Case 3B: retired V7 was deleted despite active V8 replacement mutation: %v", statErr)
		}
	})

	t.Run("Item4_ConcurrentUnverifiedV8PublishersPreserveMarker", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		v8Ref, err := transcodeEventLogSegmentToV8(ctx, dir, s7, nil)
		if err != nil {
			t.Fatal(err)
		}

		// Race two publishers attempting unverified V8 publication for the same
		// V7 source at expectedGen=1. Exactly one MUST win, one MUST fail with
		// stale generation, AND the marker MUST still contain s7.Path!
		start := make(chan struct{})
		errs := make(chan error, 2)
		for range 2 {
			go func() {
				<-start
				_, pubErr := publishEventLogV8UpgradeBatchManifestWithOptions(dir, []SegmentRef{s7}, []SegmentRef{v8Ref}, 1, true)
				errs <- pubErr
			}()
		}
		close(start)
		err1, err2 := <-errs, <-errs
		wins := 0
		if err1 == nil {
			wins++
		}
		if err2 == nil {
			wins++
		}
		if wins != 1 {
			t.Fatalf("expected exactly 1 winner in concurrent publish race, got err1=%v err2=%v", err1, err2)
		}
		states, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil {
			t.Fatalf("load marker states: %v", err)
		}
		if states[s7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("marker lost protection for %q after concurrent race: states=%v", s7.Path, states)
		}
	})

	t.Run("Item5_TwoPhaseMarkerStateMachineAndCrashRecovery", func(t *testing.T) {
		// 5a) Missing "pending" marked file FAILS CLOSED; unmarked missing retired
		//     file covered by authenticated active V8 trims cleanly!
		dirPending := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirPending, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirPending, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dirPending, EventLogV8UpgradeOptions{RetainObsolete: true}); err != nil {
			t.Fatal(err)
		}
		// Delete pending marked source on disk without verifying recoverability.
		if err := os.Remove(filepath.Join(dirPending, s7.Path)); err != nil {
			t.Fatal(err)
		}
		goodRes := newTestEventLogTxHashResolver(rows)
		if _, err := UpgradeEventLogsV8Context(ctx, dirPending, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: goodRes,
		}); err == nil || !strings.Contains(err.Error(), "missing on disk before txHash recoverability verification") {
			t.Fatalf("5a: missing pending file err = %v, want missing on disk fail-closed error", err)
		}
		// Marker MUST still exist as pending!
		if st, err := loadEventLogV8UnverifiedRetainedStates(dirPending); err != nil || st[s7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("5a: pending marker was lost after missing-file failure: st=%v err=%v", st, err)
		}

		// 5b-1) Simulated crash between unlink and trim: file is ENOENT, still in
		//       manifest.Retired, AND marker is "verified_for_removal" -> retry
		//       trims manifest.Retired and removes marker cleanly!
		if err := markEventLogV8RetainedVerifiedForRemoval(dirPending, []string{s7.Path}); err != nil {
			t.Fatal(err)
		}
		rec1, err := UpgradeEventLogsV8Context(ctx, dirPending, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: goodRes,
		})
		if err != nil || rec1.RetiredTrimmed != 1 {
			t.Fatalf("5b-1: verified_for_removal crash-before-trim recovery = (%+v, %v)", rec1, err)
		}
		if _, statErr := os.Stat(filepath.Join(dirPending, eventLogV8UnverifiedRetainedFile)); !os.IsNotExist(statErr) {
			t.Fatalf("5b-1: marker should be removed after recovery, statErr=%v", statErr)
		}

		// 5b-2) Simulated crash between manifest trim and marker cleanup:
		//       manifest.Retired is EMPTY, while marker still holds a
		//       "verified_for_removal" entry -> retry cleans up marker cleanly!
		if _, err := addEventLogV8UnverifiedRetained(dirPending, []SegmentRef{s7}); err != nil {
			t.Fatal(err)
		}
		if err := markEventLogV8RetainedVerifiedForRemoval(dirPending, []string{s7.Path}); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dirPending, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: goodRes,
		}); err != nil {
			t.Fatalf("5b-2: orphaned verified_for_removal cleanup failed: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dirPending, eventLogV8UnverifiedRetainedFile)); !os.IsNotExist(statErr) {
			t.Fatalf("5b-2: orphaned verified_for_removal marker should be removed even when manifest.Retired is empty, statErr=%v", statErr)
		}

		// 5c) Research P2-5: When an entry remains in manifest.Retired (e.g.
		//     canTrim returns (false, false) because file is still on disk),
		//     unreferencedMarkerClearPaths MUST NOT clear it from the marker!
		mCheck := NewManifest(1, 1, nil)
		mCheck.Retired = []SegmentRef{s7}
		if cleared, err := unreferencedMarkerClearPaths(mCheck, map[string]struct{}{s7.Path: {}}, nil); err != nil || len(cleared) != 0 {
			t.Fatalf("5c: entry still in manifest.Retired must NOT be cleared from marker: got %v err=%v", cleared, err)
		}

		// 5d) Research P1-3: Stale "pending" entry for a retired segment whose
		//     block range is covered strictly by active <V8 segments is cleared
		//     during reconciliation, AND non-V8 compaction clears stale pending
		//     entries for its compacted sources!
		dirStale := t.TempDir()
		s6, i6, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirStale, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7Stale, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirStale, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		mStale := NewManifest(1, 1, []SegmentRef{s6, i6})
		mStale.Retired = []SegmentRef{s7Stale}
		if err := PublishManifest(dirStale, mStale); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dirStale, []SegmentRef{s7Stale}); err != nil {
			t.Fatal(err)
		}
		// Run reconciliation directly via UpgradeEventLogsV8Context with MaxSegments=0?
		// Since s6 is <V8, upgrade s6 with verified resolver (which also runs Step 0
		// stale cleanup, or test reconcileRetiredEventLogsAfterV8Upgrade directly!).
		mCurStale, err := LoadProductionManifest(dirStale)
		if err != nil {
			t.Fatal(err)
		}
		genStale := mCurStale.Generation
		if err := reconcileRetiredEventLogsAfterV8Upgrade(ctx, dirStale, &mCurStale, &genStale, &EventLogV8UpgradeResult{}, goodRes); err != nil {
			t.Fatalf("5d: reconcile stale pending covered by <V8: %v", err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dirStale); err != nil || len(st) != 0 {
			t.Fatalf("5d: stale pending entry covered strictly by active <V8 should be cleared, got st=%v err=%v", st, err)
		}
		// Also verify non-V8 compaction clears a stale pending entry for its source!
		if _, err := addEventLogV8UnverifiedRetained(dirStale, []SegmentRef{s6}); err != nil {
			t.Fatal(err)
		}
		if _, err := CompactEventLogsContext(ctx, dirStale, EventLogCompactionConfig{
			TargetBlocks:  64,
			TargetVersion: EventLogSegmentV7Version,
			PreferLegacy:  true,
		}); err != nil {
			t.Fatalf("5d: non-V8 compaction: %v", err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dirStale); err != nil || len(st) != 0 {
			t.Fatalf("5d: non-V8 compaction should clear stale pending entry for source, got st=%v err=%v", st, err)
		}
	})
}

type hookBeforeIterateEventLogReader struct {
	mgr    *Manager
	once   sync.Once
	onRead func()
}

func (r *hookBeforeIterateEventLogReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return r.mgr.EventLogRangeCovered(fromBlock, toBlock)
}

func (r *hookBeforeIterateEventLogReader) EventLogSourceBlockHash(fromBlock, toBlock uint64) (common.Hash, bool, error) {
	return r.mgr.EventLogSourceBlockHash(fromBlock, toBlock)
}

func (r *hookBeforeIterateEventLogReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	r.once.Do(func() {
		if r.onRead != nil {
			r.onRead()
		}
	})
	return r.mgr.IterateEventLogs(fromBlock, toBlock, filter, fn)
}

type embeddedManagerEventLogReader struct {
	*Manager
}

type rebindingManagerEventLogReader struct {
	*Manager
	customAnchor common.Hash
}

func (r *rebindingManagerEventLogReader) snapshotEventLogRebindSource() *Manager {
	return r.Manager
}

func (r *rebindingManagerEventLogReader) rebindSnapshotEventLogManager(pinned *Manager) (rawdb.EventLogReader, error) {
	return &rebindingManagerEventLogReader{
		Manager:      pinned,
		customAnchor: r.customAnchor,
	}, nil
}

func (r *rebindingManagerEventLogReader) EventLogSourceBlockHash(fromBlock, toBlock uint64) (common.Hash, bool, error) {
	if r.customAnchor != (common.Hash{}) {
		return r.customAnchor, true, nil
	}
	return r.Manager.EventLogSourceBlockHash(fromBlock, toBlock)
}

type nestedNilInnerManager struct {
	*Manager
}

type nestedNilOuterManager struct {
	*nestedNilInnerManager
}

type customIterateEmbeddedWrapper struct {
	*Manager
	iterateCalls int
}

func (w *customIterateEmbeddedWrapper) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	w.iterateCalls++
	return w.Manager.IterateEventLogs(fromBlock, toBlock, filter, fn)
}

func TestEventLogV8Pass4AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x9a))
	topic := common.Hash{0xf1}

	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+9)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*555)
			rows = append(rows, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic[:]},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	replaceWithSameSizeCorruptV8 := func(t *testing.T, dir, relPath string) {
		t.Helper()
		abs := filepath.Join(dir, filepath.FromSlash(relPath))
		raw, err := os.ReadFile(abs)
		if err != nil {
			t.Fatalf("read V8 %q: %v", relPath, err)
		}
		// Keep gtevlg8\n magic and exact byte length, corrupt payload tail, atomic rename!
		raw[len(raw)-1] ^= 0xff
		tmp := abs + ".corrupt-replace"
		if err := os.WriteFile(tmp, raw, 0o444); err != nil {
			t.Fatalf("write corrupt V8 tmp: %v", err)
		}
		if err := os.Rename(tmp, abs); err != nil {
			t.Fatalf("rename corrupt V8: %v", err)
		}
	}

	t.Run("P1_01_InitialDestructiveUpgradeAndCompactionGuardAgainstV8Corruption", func(t *testing.T) {
		// Subcase A: Initial destructive UpgradeEventLogsV8Context — corrupt
		// newly published V8 during Progress callback right before unlink!
		dirUp := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirUp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirUp, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		upRes, upErr := UpgradeEventLogsV8Context(ctx, dirUp, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
			Progress: func(p EventLogV8UpgradeProgress) {
				replaceWithSameSizeCorruptV8(t, dirUp, p.NewPath)
			},
		})
		if upErr == nil || !strings.Contains(upErr.Error(), "active V8 replacement") || !strings.Contains(upErr.Error(), "changed identity") {
			t.Fatalf("P1-01A initial upgrade with corrupted V8 = (%+v, %v), want active V8 changed identity error", upRes, upErr)
		}
		if _, statErr := os.Stat(filepath.Join(dirUp, s7.Path)); statErr != nil {
			t.Fatalf("P1-01A: V7 source deleted despite active V8 corruption: %v", statErr)
		}
		if err := CheckEventLogSegment(dirUp, s7); err != nil {
			t.Fatalf("P1-01A: preserved V7 source invalid: %v", err)
		}
		mUp, err := LoadProductionManifest(dirUp)
		if err != nil {
			t.Fatal(err)
		}
		if len(mUp.Retired) != 1 || mUp.Retired[0].Path != s7.Path {
			t.Fatalf("P1-01A: V7 source should remain in manifest.Retired, got %+v", mUp.Retired)
		}

		// Subcase B: Destructive V8 CompactEventLogsContext — corrupt newly
		// published V8 right before unlink via testBeforeEventLogCompactionCleanupHook!
		dirComp := t.TempDir()
		c7, c7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirComp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirComp, NewManifest(1, 1, []SegmentRef{c7, c7i})); err != nil {
			t.Fatal(err)
		}
		prevHook := testBeforeEventLogCompactionCleanupHook
		testBeforeEventLogCompactionCleanupHook = func(d string, published []SegmentRef, _ []SegmentRef) {
			for _, ref := range published {
				if ref.Kind == SegmentEventLog {
					replaceWithSameSizeCorruptV8(t, d, ref.Path)
				}
			}
		}
		compRes, compErr := CompactEventLogsContext(ctx, dirComp, EventLogCompactionConfig{
			TargetBlocks:   64,
			TargetVersion:  EventLogSegmentV8Version,
			PreferLegacy:   true,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
		})
		testBeforeEventLogCompactionCleanupHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "active V8 replacement") || !strings.Contains(compErr.Error(), "changed identity") {
			t.Fatalf("P1-01B destructive compaction with corrupted V8 = (%+v, %v), want active V8 changed identity error", compRes, compErr)
		}
		if _, statErr := os.Stat(filepath.Join(dirComp, c7.Path)); statErr != nil {
			t.Fatalf("P1-01B: V7 source deleted despite active V8 corruption: %v", statErr)
		}
	})

	t.Run("P1_02_ReconciliationRefusesUnlinkOfReplacedRetiredSource", func(t *testing.T) {
		setupRetained := func(t *testing.T) (string, SegmentRef, []EventLog) {
			t.Helper()
			dir := t.TempDir()
			rows := makeRows(1, 20)
			s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
				t.Fatal(err)
			}
			if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{RetainObsolete: true}); err != nil {
				t.Fatal(err)
			}
			return dir, s7, rows
		}

		// Subcase A: Atomically replace the retired V7 file during ResolveBlockTxHashes.
		dirA, s7A, rowsA := setupRetained(t)
		resA := newTestEventLogTxHashResolver(rowsA)
		var swapOnce sync.Once
		resA.onResolve = func() {
			swapOnce.Do(func() {
				abs := filepath.Join(dirA, filepath.FromSlash(s7A.Path))
				replacement := bytes.Repeat([]byte{0x42}, int(s7A.Size))
				tmp := abs + ".swapped"
				if err := os.WriteFile(tmp, replacement, 0o444); err == nil {
					_ = os.Rename(tmp, abs)
				}
			})
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dirA, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: resA,
		}); err == nil || !strings.Contains(err.Error(), "during consumption") {
			t.Fatalf("P1-02A err = %v, want during consumption error", err)
		}
		if _, statErr := os.Stat(filepath.Join(dirA, s7A.Path)); statErr != nil {
			t.Fatalf("P1-02A: replacement file was erroneously unlinked: %v", statErr)
		}

		// Subcase B: Replace the retired V7 file AFTER verification passes,
		// right before os.Remove via testAfterEvictBeforeRemoveHook!
		dirB, s7B, rowsB := setupRetained(t)
		prevHook := testAfterEvictBeforeRemoveHook
		swapped := false
		testAfterEvictBeforeRemoveHook = func(canonRoot, normRel, physPath string) {
			if swapped {
				return
			}
			swapped = true
			replacement := bytes.Repeat([]byte{0x43}, int(s7B.Size))
			tmp := physPath + ".swapped2"
			if err := os.WriteFile(tmp, replacement, 0o444); err == nil {
				_ = os.Rename(tmp, physPath)
			}
		}
		_, errB := UpgradeEventLogsV8Context(ctx, dirB, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rowsB),
		})
		testAfterEvictBeforeRemoveHook = prevHook
		if errB == nil || !strings.Contains(errB.Error(), "changed identity before unlink") {
			t.Fatalf("P1-02B err = %v, want retired source changed identity before unlink", errB)
		}
		if _, statErr := os.Stat(filepath.Join(dirB, s7B.Path)); statErr != nil {
			t.Fatalf("P1-02B: replacement file was erroneously unlinked: %v", statErr)
		}
	})

	t.Run("P1_03_ConcurrentIdenticalRebuildCannotEraseUnverifiedV8Marker", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		v8Ref, err := transcodeEventLogSegmentToV8(ctx, dir, s7, nil)
		if err != nil {
			t.Fatal(err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		// Race Publisher A (identical-content V7 rebuild reusing s7.Path) vs
		// Publisher B (unverified retained V8 upgrade of s7 adding pending marker).
		start := make(chan struct{})
		var wg sync.WaitGroup
		var errA, errB error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, errA = NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(mgr, 1, 20, EventLogBuildOptions{
				Version: EventLogSegmentV7Version,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			// Try committing against gen 1; if A won first (gen 2, same s7), retry at gen 2.
			_, errB = publishEventLogV8UpgradeBatchManifestWithOptions(dir, []SegmentRef{s7}, []SegmentRef{v8Ref}, 1, true)
			if errB != nil {
				if m, lErr := LoadProductionManifest(dir); lErr == nil {
					_, errB = publishEventLogV8UpgradeBatchManifestWithOptions(dir, []SegmentRef{s7}, []SegmentRef{v8Ref}, m.Generation, true)
				}
			}
		}()
		close(start)
		wg.Wait()

		if errB != nil {
			t.Fatalf("Publisher B failed to commit unverified V8 upgrade: errB=%v (errA=%v)", errB, errA)
		}
		// Regardless of race ordering, once B committed unverified V8 for s7,
		// s7 MUST remain protected by a "pending" marker!
		states, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil {
			t.Fatalf("load marker states: %v", err)
		}
		if states[s7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03: concurrent Publisher A erased Publisher B's pending marker! states=%v (errA=%v)", states, errA)
		}
	})

	t.Run("P2_01_ExistingPendingMarkerTransitionsToVerifiedForRemovalBeforeUnlink", func(t *testing.T) {
		// Subcase A: Ordinary destructive UpgradeEventLogsV8Context with a
		// pre-existing pending marker keeps it "pending" at publication and
		// transitions it to "verified_for_removal" inside guarded cleanup
		// immediately BEFORE os.Remove!
		dirUp := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirUp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirUp, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		// Pre-seed a stale "pending" marker for active V7 source s7.
		if _, err := addEventLogV8UnverifiedRetained(dirUp, []SegmentRef{s7}); err != nil {
			t.Fatal(err)
		}
		var observedAtProgress string
		var observedBeforeRemove string
		prevEvictHook := testAfterEvictBeforeRemoveHook
		testAfterEvictBeforeRemoveHook = func(canonRoot, normRel, _ string) {
			if normRel == s7.Path {
				if st, sErr := loadEventLogV8UnverifiedRetainedStates(canonRoot); sErr == nil {
					observedBeforeRemove = st[s7.Path]
				}
			}
		}
		_, upErr := UpgradeEventLogsV8Context(ctx, dirUp, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
			Progress: func(EventLogV8UpgradeProgress) {
				if st, sErr := loadEventLogV8UnverifiedRetainedStates(dirUp); sErr == nil {
					observedAtProgress = st[s7.Path]
				}
			},
		})
		testAfterEvictBeforeRemoveHook = prevEvictHook
		if upErr != nil {
			t.Fatalf("P2-01A upgrade: %v", upErr)
		}
		if observedAtProgress != eventLogV8RetainedStatePending {
			t.Fatalf("P2-01A: marker state before guarded cleanup = %q, want %q", observedAtProgress, eventLogV8RetainedStatePending)
		}
		if observedBeforeRemove != eventLogV8RetainedStateVerifiedForRemoval {
			t.Fatalf("P2-01A: marker state right before os.Remove = %q, want %q", observedBeforeRemove, eventLogV8RetainedStateVerifiedForRemoval)
		}
		// After successful trim, marker file is cleanly removed!
		if st, err := loadEventLogV8UnverifiedRetainedStates(dirUp); err != nil || len(st) != 0 {
			t.Fatalf("P2-01A: marker should be empty after trim, got st=%v err=%v", st, err)
		}

		// Subcase B: Destructive V8 CompactEventLogsContext with pre-existing
		// pending marker ALSO promotes inside guarded cleanup right BEFORE os.Remove!
		dirComp := t.TempDir()
		c7, c7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirComp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirComp, NewManifest(1, 1, []SegmentRef{c7, c7i})); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dirComp, []SegmentRef{c7}); err != nil {
			t.Fatal(err)
		}
		var observedBeforeCleanup string
		var observedCompBeforeRemove string
		prevHook := testBeforeEventLogCompactionCleanupHook
		testBeforeEventLogCompactionCleanupHook = func(d string, _ []SegmentRef, _ []SegmentRef) {
			if st, sErr := loadEventLogV8UnverifiedRetainedStates(d); sErr == nil {
				observedBeforeCleanup = st[c7.Path]
			}
		}
		testAfterEvictBeforeRemoveHook = func(canonRoot, normRel, _ string) {
			if normRel == c7.Path {
				if st, sErr := loadEventLogV8UnverifiedRetainedStates(canonRoot); sErr == nil {
					observedCompBeforeRemove = st[c7.Path]
				}
			}
		}
		_, compErr := CompactEventLogsContext(ctx, dirComp, EventLogCompactionConfig{
			TargetBlocks:   64,
			TargetVersion:  EventLogSegmentV8Version,
			PreferLegacy:   true,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
		})
		testBeforeEventLogCompactionCleanupHook = prevHook
		testAfterEvictBeforeRemoveHook = prevEvictHook
		if compErr != nil {
			t.Fatalf("P2-01B compaction: %v", compErr)
		}
		if observedBeforeCleanup != eventLogV8RetainedStatePending {
			t.Fatalf("P2-01B: marker state before guarded cleanup = %q, want %q", observedBeforeCleanup, eventLogV8RetainedStatePending)
		}
		if observedCompBeforeRemove != eventLogV8RetainedStateVerifiedForRemoval {
			t.Fatalf("P2-01B: marker state right before os.Remove = %q, want %q", observedCompBeforeRemove, eventLogV8RetainedStateVerifiedForRemoval)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dirComp); err != nil || len(st) != 0 {
			t.Fatalf("P2-01B: marker should be empty after trim, got st=%v err=%v", st, err)
		}
	})

	t.Run("P2_02_ConcurrentV8UpgradeBlocksResolverFreeV7ToV6Downgrade", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		// Pin the V7 read view FIRST (exact P2-02 trigger: resolver-free V7->V6
		// rebuild pins V7, reads V7 to completion while another publisher upgrades
		// [1..20] to V8 with retention, then attempts to commit V6!).
		pinnedV7, releasePinned, err := mgr.PinHistoryReadView()
		if err != nil {
			t.Fatal(err)
		}
		defer releasePinned()

		var upgradeErr error
		wrapped := &hookBeforeIterateEventLogReader{
			mgr: pinnedV7,
			onRead: func() {
				_, upgradeErr = UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
					RetainObsolete: true,
				})
			},
		}
		if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(wrapped, 1, 20, EventLogBuildOptions{
			Version: EventLogSegmentV6Version,
		}); err == nil || !strings.Contains(err.Error(), "changed concurrently before publication") {
			t.Fatalf("P2-02: resolver-free V7->V6 rebuild after concurrent V8 upgrade = %v, want changed concurrently error", err)
		}
		if upgradeErr != nil {
			t.Fatalf("concurrent V8 upgrade failed: %v", upgradeErr)
		}
		// Active segment MUST still be V8!
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if ver, err := eventLogSegmentVersionFast(dir, eventLogRefs(m)[0]); err != nil || ver != EventLogSegmentV8Version {
			t.Fatalf("P2-02: active segment version = %d/%v, want 8", ver, err)
		}
	})

	t.Run("P2_03_ExplicitOptsTxHashResolverOverridesIncompleteManagerResolver", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s8, idx8, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s8, idx8})); err != nil {
			t.Fatal(err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		// Attach an INCOMPLETE resolver to mgr (omits block 10).
		incomplete := newTestEventLogTxHashResolver(rows)
		incomplete.omitBlock = 10
		incomplete.omitTx = 0
		incomplete.hasOmit = true
		mgr.SetEventLogTxHashResolver(incomplete)

		// Supplying a COMPLETE explicit opts.TxHashResolver MUST override mgr's
		// incomplete resolver and succeed!
		complete := newTestEventLogTxHashResolver(rows)
		res, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(mgr, 1, 20, EventLogBuildOptions{
			Version:        EventLogSegmentV6Version,
			TxHashResolver: complete,
		})
		if err != nil || res.Manifest.Generation != 2 {
			t.Fatalf("P2-03: V8->V6 with explicit complete opts.TxHashResolver = (%+v, %v)", res, err)
		}
		// Caller's original mgr resolver must NOT have been mutated.
		if mgr.getEventLogTxHashResolver() != incomplete {
			t.Fatal("P2-03: BuildEventLogsFromReaderWithBuildOptions mutated caller's Manager resolver")
		}
	})

	t.Run("P2_05_ReconciliationActiveBindingChecksAreLinearON", func(t *testing.T) {
		dir := t.TempDir()
		const segCount = 32
		const segSpan = uint64(5)
		var allRows []EventLog
		var segs []SegmentRef
		for i := 0; i < segCount; i++ {
			from := uint64(i)*segSpan + 1
			to := from + segSpan - 1
			rows := makeRows(from, to)
			allRows = append(allRows, rows...)
			s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, from, to, 1)
			if err != nil {
				t.Fatal(err)
			}
			segs = append(segs, s7, idx7)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, segs)); err != nil {
			t.Fatal(err)
		}
		// Upgrade all 32 with RetainObsolete=true (32 active V8 + 32 retired V7).
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			Workers:        4,
			RetainObsolete: true,
		}); err != nil {
			t.Fatalf("retain-obsolete upgrade 32 segs: %v", err)
		}

		testEventLogCleanupGuardActiveChecks.Store(0)
		testEventLogCleanupGuardManifestReads.Store(0)

		recRes, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			Workers:        4,
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(allRows),
		})
		if err != nil {
			t.Fatalf("reconcile 32 segs: %v", err)
		}
		if recRes.DeletedFiles != segCount || recRes.RetiredTrimmed != segCount {
			t.Fatalf("reconcile 32 segs result = %+v, want DeletedFiles=%d RetiredTrimmed=%d", recRes, segCount, segCount)
		}
		activeChecks := testEventLogCleanupGuardActiveChecks.Load()
		manifestReads := testEventLogCleanupGuardManifestReads.Load()
		if activeChecks != segCount {
			t.Fatalf("P2-05: active replacement checks = %d, want O(N)=%d (not O(N^2)=%d)", activeChecks, segCount, segCount*segCount)
		}
		if manifestReads != 1 {
			t.Fatalf("P2-05: full manifest reads inside unlink lock = %d, want O(1)=1", manifestReads)
		}
	})
}

func TestEventLogV8Pass5AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x9b))
	topic := common.Hash{0xf2}
	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+13)
			binary.BigEndian.PutUint64(blkHash[24:], b+1000)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*777)
			rows = append(rows, EventLog{
				BlockNum:  b,
				BlockHash: blkHash,
				TxIndex:   0,
				TxHash:    txHash,
				LogIndex:  0,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: addr.Bytes(),
					Topics:  [][]byte{topic.Bytes()},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("P1_01a_PublishedDigestComputedDirectlyFromSerializedBytes", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		v8Ref, srcBinding, err := transcodeEventLogSegmentToV8WithProof(ctx, dir, s7, nil, newTestEventLogTxHashResolver(rows))
		if err != nil {
			t.Fatal(err)
		}

		published, digest, bindings, err := publishEventLogV8UpgradeBatchManifestWithAction(dir, []SegmentRef{s7}, []SegmentRef{v8Ref}, 1, eventLogMarkerActionNone)
		if err != nil {
			t.Fatalf("publish upgrade batch: %v", err)
		}
		rawOnDisk, err := os.ReadFile(filepath.Join(dir, ManifestFile))
		if err != nil {
			t.Fatal(err)
		}
		wantDigest := sha256.Sum256(rawOnDisk)
		if digest != wantDigest {
			t.Fatalf("P1-01a: published digest %x != on-disk manifest sha256 %x", digest, wantDigest)
		}

		// Swap manifest.json with DIFFERENT valid same-generation bytes.
		swapped := cloneManifest(published)
		swapped.PublishedUnix = published.PublishedUnix + 77
		swappedBytes, err := marshalManifestJSON(swapped)
		if err != nil {
			t.Fatal(err)
		}
		if sha256.Sum256(swappedBytes) == digest {
			t.Fatal("expected swapped same-generation manifest to have distinct digest")
		}
		if err := os.WriteFile(filepath.Join(dir, ManifestFile), swappedBytes, 0o644); err != nil {
			t.Fatal(err)
		}

		guard := &eventLogCleanupGuard{
			expectedGen:                published.Generation,
			expectedDigest:             digest,
			activeByRetired:            map[string][]verifiedActiveV8Binding{s7.Path: {bindings[v8Ref.Path]}},
			verifiedSources:            map[string]verifiedActiveV8Binding{s7.Path: srcBinding},
			requireVerifiedMainSources: true,
		}
		deleted, derr := deleteObsoleteEventLogCompactionFilesWithGuard(dir, []SegmentRef{s7}, nil, []SegmentRef{v8Ref}, syncSnapshotOutputDirHook, guard)
		if derr == nil || !strings.Contains(derr.Error(), "manifest changed concurrently") {
			t.Fatalf("P1-01a: expected same-generation digest mismatch error, got deleted=%v err=%v", deleted, derr)
		}
		if _, statErr := os.Stat(filepath.Join(dir, filepath.FromSlash(s7.Path))); statErr != nil {
			t.Fatalf("P1-01a: s7 must NOT be deleted on same-generation manifest digest mismatch: %v", statErr)
		}
	})

	t.Run("P1_01b_DestructiveV8MergeEnforcesVerifiedMainSourceBindings", func(t *testing.T) {
		// Subcase A: Merging TWO existing V8 segments (V8+V8 -> V8) captures
		// open-fd bindings for EVERY V8 input and rejects same-size replacement.
		dir := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		s8a, idx8a, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8b, idx8b, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s8a, idx8a, s8b, idx8b})); err != nil {
			t.Fatal(err)
		}

		// Swap s8a with a different regular file of identical size right before cleanup!
		s8aPath := filepath.Join(dir, filepath.FromSlash(s8a.Path))
		swappedBytes := bytes.Repeat([]byte{0x5a}, int(s8a.Size))
		prevHook := testBeforeEventLogCompactionCleanupHook
		testBeforeEventLogCompactionCleanupHook = func(_ string, _ []SegmentRef, _ []SegmentRef) {
			tmp := s8aPath + ".swap"
			_ = os.WriteFile(tmp, swappedBytes, 0o644)
			_ = os.Rename(tmp, s8aPath)
		}
		res, compErr := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:       64,
			TargetVersion:      EventLogSegmentV8Version,
			MinV5MergeSegments: 2,
		})
		testBeforeEventLogCompactionCleanupHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "changed identity") {
			t.Fatalf("P1-01b: V8+V8 merge with swapped V8 source = (%+v, %v), want changed identity error", res, compErr)
		}
		gotBytes, readErr := os.ReadFile(s8aPath)
		if readErr != nil || !bytes.Equal(gotBytes, swappedBytes) {
			t.Fatalf("P1-01b: swapped V8 source must NOT be deleted (readErr=%v len=%d)", readErr, len(gotBytes))
		}

		// Subcase B: requireVerifiedMainSources rejects missing main source binding!
		dirB := t.TempDir()
		rB := makeRows(1, 10)
		b7, bi7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rB}, dirB, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirB, NewManifest(1, 1, []SegmentRef{b7, bi7})); err != nil {
			t.Fatal(err)
		}
		b8, _, err := transcodeEventLogSegmentToV8WithProof(ctx, dirB, b7, nil, newTestEventLogTxHashResolver(rB))
		if err != nil {
			t.Fatal(err)
		}
		pubB, digB, bindB, err := publishEventLogV8UpgradeBatchManifestWithAction(dirB, []SegmentRef{b7}, []SegmentRef{b8}, 1, eventLogMarkerActionNone)
		if err != nil {
			t.Fatal(err)
		}
		guardMissing := &eventLogCleanupGuard{
			expectedGen:                pubB.Generation,
			expectedDigest:             digB,
			activeByRetired:            map[string][]verifiedActiveV8Binding{b7.Path: {bindB[b8.Path]}},
			verifiedSources:            nil,
			requireVerifiedMainSources: true,
		}
		if _, err := deleteObsoleteEventLogCompactionFilesWithGuard(dirB, []SegmentRef{b7}, nil, []SegmentRef{b8}, syncSnapshotOutputDirHook, guardMissing); err == nil || !strings.Contains(err.Error(), "missing verified source binding") {
			t.Fatalf("P1-01b: missing verified source binding = %v, want fail-closed error", err)
		}
		if _, stErr := os.Stat(filepath.Join(dirB, filepath.FromSlash(b7.Path))); stErr != nil {
			t.Fatalf("P1-01b: b7 must NOT be deleted without verified source binding: %v", stErr)
		}
	})

	t.Run("P1_03a_ReconciliationPromotesPendingMarkerOnlyInsideCleanupLock", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: true,
		}); err != nil {
			t.Fatalf("retain-obsolete upgrade: %v", err)
		}
		origManifestBytes, err := os.ReadFile(filepath.Join(dir, ManifestFile))
		if err != nil {
			t.Fatal(err)
		}

		// Right before os.Remove inside deleteObsoleteEventLogCompactionFilesWithGuard,
		// advance manifest generation so cleanup MUST abort BEFORE promoting the marker!
		prevHook := testAfterEvictBeforeRemoveHook
		testAfterEvictBeforeRemoveHook = func(canonRoot, _, _ string) {
			m, lErr := loadProductionManifestReadOnly(canonRoot)
			if lErr != nil {
				return
			}
			next := cloneManifest(m)
			next.Generation = m.Generation + 1
			if raw, mErr := marshalManifestJSON(next); mErr == nil {
				_ = os.WriteFile(filepath.Join(canonRoot, ManifestFile), raw, 0o644)
			}
		}
		_, recErr := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
		})
		testAfterEvictBeforeRemoveHook = prevHook
		if recErr == nil || !strings.Contains(recErr.Error(), "manifest changed concurrently") {
			t.Fatalf("P1-03a: expected manifest changed concurrently error, got %v", recErr)
		}
		// Retired V7 file MUST remain on disk, AND marker MUST STILL be "pending"!
		if _, stErr := os.Stat(filepath.Join(dir, filepath.FromSlash(s7.Path))); stErr != nil {
			t.Fatalf("P1-03a: retired V7 must stay on disk when cleanup aborts: %v", stErr)
		}
		states, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil {
			t.Fatal(err)
		}
		if states[s7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03a: marker was erroneously promoted to %q despite aborted cleanup (want %q)", states[s7.Path], eventLogV8RetainedStatePending)
		}

		// Restore gen-2 manifest and run clean reconciliation: now it succeeds,
		// promotes under lock, unlinks s7, trims retired, and removes marker.
		if err := os.WriteFile(filepath.Join(dir, ManifestFile), origManifestBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
		})
		if err != nil {
			t.Fatalf("P1-03a clean retry: %v", err)
		}
		if res.DeletedFiles != 1 || res.RetiredTrimmed != 1 {
			t.Fatalf("P1-03a retry result = %+v, want DeletedFiles=1 RetiredTrimmed=1", res)
		}
		if statesAfter, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || len(statesAfter) != 0 {
			t.Fatalf("P1-03a: marker should be empty after clean retry, got states=%v err=%v", statesAfter, err)
		}
	})

	t.Run("P1_03b_MarkerPreservesExactValidatedPathsWithBoundaryWhitespace", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s8, idx8, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}

		// Relocate retired V7 file to a valid relative path with BOTH leading
		// whitespace at byte 0 and trailing whitespace at the final byte.
		wsRel := " event-log/event-log-1-20 .seg "
		wsAbs := filepath.Join(dir, filepath.FromSlash(wsRel))
		if err := os.MkdirAll(filepath.Dir(wsAbs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(dir, filepath.FromSlash(s7.Path)), wsAbs); err != nil {
			t.Fatal(err)
		}
		wsRef := s7
		wsRef.Path = wsRel

		m := NewManifest(1, 20, []SegmentRef{s8, idx8})
		m.Retired = []SegmentRef{wsRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		added, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{wsRef})
		if err != nil {
			t.Fatalf("add marker for whitespace path: %v", err)
		}
		if len(added) != 1 || added[0] != wsRel {
			t.Fatalf("P1-03b: added=%q, want [%q]", added, wsRel)
		}
		states, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil {
			t.Fatalf("P1-03b: load states with whitespace path failed: %v", err)
		}
		if states[wsRel] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03b: states=%v, want %q -> pending", states, wsRel)
		}

		// Routine PruneRetiredSegmentFilesContext MUST protect the trailing-space file!
		pruneRes, err := PruneRetiredSegmentFilesContext(ctx, dir)
		if err != nil {
			t.Fatalf("P1-03b: PruneRetiredSegmentFilesContext: %v", err)
		}
		if pruneRes.FilesSkippedRetained != 1 || pruneRes.FilesDeleted != 0 {
			t.Fatalf("P1-03b: pruneRes=%+v, want FilesSkippedRetained=1 FilesDeleted=0", pruneRes)
		}
		if _, stErr := os.Stat(wsAbs); stErr != nil {
			t.Fatalf("P1-03b: whitespace-named retired file was deleted by pruner: %v", stErr)
		}

		// Verify mark + state-filtered remove preserve exact trailing-space path!
		if err := markEventLogV8RetainedVerifiedForRemoval(dir, []string{wsRel}); err != nil {
			t.Fatalf("P1-03b: mark verified: %v", err)
		}
		states, err = loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil || states[wsRel] != eventLogV8RetainedStateVerifiedForRemoval {
			t.Fatalf("P1-03b: after mark verified states=%v err=%v", states, err)
		}
		// Must NOT remove verified_for_removal when filtering for pending.
		if err := removeEventLogV8UnverifiedRetainedIfState(dir, []string{wsRel}, eventLogV8RetainedStatePending); err != nil {
			t.Fatal(err)
		}
		if states, err = loadEventLogV8UnverifiedRetainedStates(dir); err != nil || states[wsRel] != eventLogV8RetainedStateVerifiedForRemoval {
			t.Fatalf("P1-03b: state-filtered remove clobbered verified_for_removal: states=%v err=%v", states, err)
		}
		// Removing verified_for_removal clears it cleanly.
		if err := removeEventLogV8UnverifiedRetainedIfState(dir, []string{wsRel}, eventLogV8RetainedStateVerifiedForRemoval); err != nil {
			t.Fatal(err)
		}
		if states, err = loadEventLogV8UnverifiedRetainedStates(dir); err != nil || len(states) != 0 {
			t.Fatalf("P1-03b: expected empty marker after remove, got states=%v err=%v", states, err)
		}
	})

	t.Run("P2_01a_DeferredRetiredTrimClearsVerifiedMarkerPiggybackAndStandalone", func(t *testing.T) {
		// Subcase A: Piggyback deferred trim on subsequent compaction clears
		// verified_for_removal marker while leaving unrelated pending marker intact.
		dirPig := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		rowsC := makeRows(21, 30)
		allRows := append(append(append([]EventLog(nil), rowsA...), rowsB...), rowsC...)
		s7a, idx7a, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dirPig, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7b, idx7b, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dirPig, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7c, idx7c, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsC}, dirPig, 21, 30, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8c, _, err := transcodeEventLogSegmentToV8WithProof(ctx, dirPig, s7c, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		mPig := NewManifest(1, 1, []SegmentRef{s7a, idx7a, s7b, idx7b, s8c, idx7c})
		mPig.Retired = []SegmentRef{s7c}
		if err := PublishManifest(dirPig, mPig); err != nil {
			t.Fatal(err)
		}
		// Seed pending markers for BOTH s7a (active, about to be destructively
		// compacted with DeferRetiredTrim=true) and s7c (unrelated retired pending).
		if _, err := addEventLogV8UnverifiedRetained(dirPig, []SegmentRef{s7a, s7c}); err != nil {
			t.Fatal(err)
		}

		res1, err := CompactEventLogsContext(ctx, dirPig, EventLogCompactionConfig{
			TargetBlocks:     10,
			TargetVersion:    EventLogSegmentV8Version,
			PreferLegacy:     true,
			DeferRetiredTrim: true,
			TxHashResolver:   newTestEventLogTxHashResolver(allRows),
		})
		if err != nil || !res1.Compacted || len(res1.UnlinkedRefs) == 0 {
			t.Fatalf("P2-01a piggyback pass1 = (%+v, %v)", res1, err)
		}
		stAfter1, err := loadEventLogV8UnverifiedRetainedStates(dirPig)
		if err != nil {
			t.Fatal(err)
		}
		if stAfter1[s7a.Path] != eventLogV8RetainedStateVerifiedForRemoval || stAfter1[s7c.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P2-01a after deferred pass1: states=%v, want s7a=verified_for_removal s7c=pending", stAfter1)
		}

		// Pass 2 compacts s7b and piggybacks pending trim of s7a!
		res2, err := CompactEventLogsContext(ctx, dirPig, EventLogCompactionConfig{
			TargetBlocks:           10,
			TargetVersion:          EventLogSegmentV8Version,
			PreferLegacy:           true,
			DeferRetiredTrim:       false,
			PendingRetiredTrim:     res1.UnlinkedPaths,
			PendingRetiredTrimRefs: res1.UnlinkedRefs,
			TxHashResolver:         newTestEventLogTxHashResolver(allRows),
		})
		if err != nil || !res2.Compacted || res2.RetiredTrimmed < 1 {
			t.Fatalf("P2-01a piggyback pass2 = (%+v, %v)", res2, err)
		}
		stAfter2, err := loadEventLogV8UnverifiedRetainedStates(dirPig)
		if err != nil {
			t.Fatal(err)
		}
		if _, leaked := stAfter2[s7a.Path]; leaked {
			t.Fatalf("P2-01a piggyback trim leaked verified_for_removal marker for %q: states=%v", s7a.Path, stAfter2)
		}
		if stAfter2[s7c.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P2-01a piggyback trim clobbered unrelated pending marker for %q: states=%v", s7c.Path, stAfter2)
		}

		// Subcase B: Standalone deferred trim (trimUnlinkedEventLogRetiredManifestWithRefsAndRetry)
		// clears verified_for_removal marker while leaving unrelated pending marker intact.
		dirStd := t.TempDir()
		sa, idxa, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dirStd, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		sc, idxc, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsC}, dirStd, 21, 30, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8c2, _, err := transcodeEventLogSegmentToV8WithProof(ctx, dirStd, sc, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		mStd := NewManifest(1, 1, []SegmentRef{sa, idxa, s8c2, idxc})
		mStd.Retired = []SegmentRef{sc}
		if err := PublishManifest(dirStd, mStd); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dirStd, []SegmentRef{sa, sc}); err != nil {
			t.Fatal(err)
		}
		compStd, err := CompactEventLogsContext(ctx, dirStd, EventLogCompactionConfig{
			TargetBlocks:     10,
			TargetVersion:    EventLogSegmentV8Version,
			PreferLegacy:     true,
			DeferRetiredTrim: true,
			TxHashResolver:   newTestEventLogTxHashResolver(allRows),
		})
		if err != nil || !compStd.Compacted || len(compStd.unlinkedRefs) == 0 {
			t.Fatalf("P2-01a standalone defer compaction = (%+v, %v)", compStd, err)
		}
		delPaths := make(map[string]struct{}, len(compStd.unlinkedRefs))
		for p := range compStd.unlinkedRefs {
			delPaths[p] = struct{}{}
		}
		trimmed, retryable, err := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dirStd, delPaths, compStd.unlinkedRefs)
		if err != nil || trimmed < 1 || len(retryable) != 0 {
			t.Fatalf("P2-01a standalone trim = (trimmed=%d retry=%v err=%v)", trimmed, retryable, err)
		}
		stStd, err := loadEventLogV8UnverifiedRetainedStates(dirStd)
		if err != nil {
			t.Fatal(err)
		}
		if _, leaked := stStd[sa.Path]; leaked {
			t.Fatalf("P2-01a standalone trim leaked verified_for_removal marker for %q: states=%v", sa.Path, stStd)
		}
		if stStd[sc.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P2-01a standalone trim clobbered unrelated pending marker for %q: states=%v", sc.Path, stStd)
		}
	})

	t.Run("P2_01b_PostPublicationMarkerErrorPreservesCommittedFilesAndCounters", func(t *testing.T) {
		rows := makeRows(1, 20)
		complete := newTestEventLogTxHashResolver(rows)
		injected := errors.New("injected post-rename marker update error")

		// Subcase A: UpgradeEventLogsV8Context (verified retained clears stale marker post-rename)
		dirUp := t.TempDir()
		u7, u7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirUp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirUp, NewManifest(1, 1, []SegmentRef{u7, u7i})); err != nil {
			t.Fatal(err)
		}
		prevHook := testBeforePostRenameEventLogMarkerUpdateHook
		testBeforePostRenameEventLogMarkerUpdateHook = func(string) error { return injected }
		upRes, upErr := UpgradeEventLogsV8Context(ctx, dirUp, EventLogV8UpgradeOptions{
			RetainObsolete: true,
			TxHashResolver: complete,
		})
		testBeforePostRenameEventLogMarkerUpdateHook = prevHook
		if !errors.Is(upErr, injected) {
			t.Fatalf("P2-01b Upgrade: err=%v, want %v", upErr, injected)
		}
		if upRes.Upgraded != 1 || upRes.BatchesPublished != 1 || upRes.Generation != 2 || upRes.DeletedFiles != 0 {
			t.Fatalf("P2-01b Upgrade committed counters lost: %+v", upRes)
		}
		mUp, err := LoadProductionManifest(dirUp)
		if err != nil || mUp.Generation != 2 {
			t.Fatalf("P2-01b Upgrade manifest: %+v err=%v", mUp, err)
		}
		for _, seg := range eventLogRefs(mUp) {
			if err := CheckEventLogSegment(dirUp, seg); err != nil {
				t.Fatalf("P2-01b Upgrade committed active V8 file was reclaimed or broken: %v", err)
			}
		}
		if _, stErr := os.Stat(filepath.Join(dirUp, filepath.FromSlash(u7.Path))); stErr != nil {
			t.Fatalf("P2-01b Upgrade old V7 source should NOT have been unlinked on post-publish error: %v", stErr)
		}

		// Subcase B: CompactEventLogsContext (verified retained clears stale marker post-rename)
		dirComp := t.TempDir()
		c7, c7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirComp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirComp, NewManifest(1, 1, []SegmentRef{c7, c7i})); err != nil {
			t.Fatal(err)
		}
		testBeforePostRenameEventLogMarkerUpdateHook = func(string) error { return injected }
		compRes, compErr := CompactEventLogsContext(ctx, dirComp, EventLogCompactionConfig{
			TargetBlocks:           64,
			TargetVersion:          EventLogSegmentV8Version,
			PreferLegacy:           true,
			RetainObsoleteSegments: true,
			TxHashResolver:         complete,
		})
		testBeforePostRenameEventLogMarkerUpdateHook = prevHook
		if !errors.Is(compErr, injected) {
			t.Fatalf("P2-01b Compact: err=%v, want %v", compErr, injected)
		}
		if !compRes.Compacted || compRes.Generation != 2 || compRes.DeletedFiles != 0 {
			t.Fatalf("P2-01b Compact committed result lost: %+v", compRes)
		}
		mComp, err := LoadProductionManifest(dirComp)
		if err != nil || mComp.Generation != 2 {
			t.Fatalf("P2-01b Compact manifest: %+v err=%v", mComp, err)
		}
		for _, seg := range eventLogRefs(mComp) {
			if err := CheckEventLogSegment(dirComp, seg); err != nil {
				t.Fatalf("P2-01b Compact committed active V8 file was reclaimed or broken: %v", err)
			}
		}
		if _, stErr := os.Stat(filepath.Join(dirComp, filepath.FromSlash(c7.Path))); stErr != nil {
			t.Fatalf("P2-01b Compact old V7 source should NOT have been unlinked on post-publish error: %v", stErr)
		}

		// Subcase C: Aggregator.BuildEventLogsFromReaderWithBuildOptions
		dirAgg := t.TempDir()
		a7, a7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirAgg, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		a7.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dirAgg, NewManifest(1, 1, []SegmentRef{a7, a7i})); err != nil {
			t.Fatal(err)
		}
		mgrAgg, err := OpenManager(dirAgg)
		if err != nil {
			t.Fatal(err)
		}
		defer mgrAgg.Close()
		testBeforePostRenameEventLogMarkerUpdateHook = func(string) error { return injected }
		aggRes, aggErr := NewAggregator(dirAgg).BuildEventLogsFromReaderWithBuildOptions(mgrAgg, 1, 20, EventLogBuildOptions{
			Version:        EventLogSegmentV8Version,
			TxHashResolver: complete,
		})
		testBeforePostRenameEventLogMarkerUpdateHook = prevHook
		if !errors.Is(aggErr, injected) {
			t.Fatalf("P2-01b Aggregator: err=%v, want %v", aggErr, injected)
		}
		if aggRes == nil || aggRes.Manifest == nil || aggRes.Manifest.Generation != 2 {
			t.Fatalf("P2-01b Aggregator committed result lost: %+v", aggRes)
		}
		mAgg, err := LoadProductionManifest(dirAgg)
		if err != nil || mAgg.Generation != 2 {
			t.Fatalf("P2-01b Aggregator manifest: %+v err=%v", mAgg, err)
		}
		for _, seg := range eventLogRefs(mAgg) {
			if err := CheckEventLogSegment(dirAgg, seg); err != nil {
				t.Fatalf("P2-01b Aggregator committed active V8 file was reclaimed or broken: %v", err)
			}
		}
	})

	t.Run("P2_05_MergedTxRangeSetParityAndBatchStaleMarkerCleanup", func(t *testing.T) {
		// Verify mergedTxRangeSet matches brute-force coverage and overlap across
		// disjoint, adjacent, overlapping, and MaxUint64 boundary ranges.
		active := []SegmentRef{
			{FromTxNum: 10, ToTxNum: 20},
			{FromTxNum: 21, ToTxNum: 30}, // adjacent to [10,20] -> merges to [10,30]
			{FromTxNum: 25, ToTxNum: 35}, // overlaps [10,30] -> merges to [10,35]
			{FromTxNum: 50, ToTxNum: 50},
			{FromTxNum: ^uint64(0) - 5, ToTxNum: ^uint64(0)},
		}
		set, ok := newMergedTxRangeSet(active)
		if !ok || len(set.ranges) != 3 {
			t.Fatalf("P2-05: merged ranges=%+v ok=%v, want 3 merged intervals", set.ranges, ok)
		}
		queries := []SegmentRef{
			{FromTxNum: 1, ToTxNum: 9},
			{FromTxNum: 9, ToTxNum: 10},
			{FromTxNum: 10, ToTxNum: 35},
			{FromTxNum: 15, ToTxNum: 28},
			{FromTxNum: 35, ToTxNum: 36},
			{FromTxNum: 36, ToTxNum: 49},
			{FromTxNum: 50, ToTxNum: 50},
			{FromTxNum: 49, ToTxNum: 51},
			{FromTxNum: ^uint64(0) - 5, ToTxNum: ^uint64(0)},
			{FromTxNum: ^uint64(0) - 6, ToTxNum: ^uint64(0)},
		}
		wantCovers := []bool{false, false, true, true, false, false, true, false, true, false}
		wantOverlaps := []bool{false, true, true, true, true, false, true, true, true, true}
		for i, q := range queries {
			if got := set.coversRef(q); got != wantCovers[i] {
				t.Fatalf("P2-05: coversRef(%+v) = %v, want %v", q, got, wantCovers[i])
			}
			if got := set.overlapsRef(q); got != wantOverlaps[i] {
				t.Fatalf("P2-05: overlapsRef(%+v) = %v, want %v", q, got, wantOverlaps[i])
			}
		}

		// Verify Step 0 stale marker cleanup with 64 legacy-covered stale pending
		// markers + 64 V8-covered active pending markers.
		dir := t.TempDir()
		const n = 64
		var segs []SegmentRef
		var retired []SegmentRef
		var pendingToSeed []SegmentRef
		var legacyRetiredPaths []string
		var v8RetiredPaths []string
		for i := 0; i < n; i++ {
			// Legacy-covered range [2*i+1, 2*i+1]
			bLeg := uint64(2*i + 1)
			rLeg := makeRows(bLeg, bLeg)
			aLeg, aLegIdx, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rLeg}, dir, bLeg, bLeg, 1)
			if err != nil {
				t.Fatal(err)
			}
			segs = append(segs, aLeg, aLegIdx)
			retLeg := aLeg
			retLeg.Path = fmt.Sprintf("event-log/retired-legacy-%04d.seg", i)
			retired = append(retired, retLeg)
			pendingToSeed = append(pendingToSeed, retLeg)
			legacyRetiredPaths = append(legacyRetiredPaths, retLeg.Path)

			// V8-covered range [2*i+2, 2*i+2]
			bV8 := uint64(2*i + 2)
			rV8 := makeRows(bV8, bV8)
			aV8, aV8Idx, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rV8}, dir, bV8, bV8, 1)
			if err != nil {
				t.Fatal(err)
			}
			segs = append(segs, aV8, aV8Idx)
			retV8 := aV8
			retV8.Path = fmt.Sprintf("event-log/retired-v8-src-%04d.seg", i)
			retired = append(retired, retV8)
			pendingToSeed = append(pendingToSeed, retV8)
			v8RetiredPaths = append(v8RetiredPaths, retV8.Path)
		}
		m := NewManifest(1, 1, segs)
		m.Retired = retired
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dir, pendingToSeed); err != nil {
			t.Fatal(err)
		}
		canonRoot, err := resolveSnapshotRootStrict(dir)
		if err != nil {
			t.Fatal(err)
		}
		_, _, _, _, remainingStates, err := cleanupStaleEventLogV8MarkersUnderPublicationLock(dir, canonRoot, 1)
		if err != nil {
			t.Fatalf("P2-05 cleanupStaleEventLogV8MarkersUnderPublicationLock: %v", err)
		}
		for _, p := range legacyRetiredPaths {
			if _, ok := remainingStates[p]; ok {
				t.Fatalf("P2-05: stale legacy-covered pending marker %q was not cleared", p)
			}
		}
		for _, p := range v8RetiredPaths {
			if remainingStates[p] != eventLogV8RetainedStatePending {
				t.Fatalf("P2-05: V8-covered pending marker %q state = %q, want pending", p, remainingStates[p])
			}
		}
	})
}

func TestEventLogV8Pass6AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x9c))
	topic := common.Hash{0xf3}
	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+17)
			binary.BigEndian.PutUint64(blkHash[24:], b+2000)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*888)
			rows = append(rows, EventLog{
				BlockNum:  b,
				BlockHash: blkHash,
				TxIndex:   0,
				TxHash:    txHash,
				LogIndex:  0,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: addr.Bytes(),
					Topics:  [][]byte{topic.Bytes()},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("P1_01b_MergeReaderRejectsMismatchedOpenedFD", func(t *testing.T) {
		dir := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		s8a, idx8a, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8b, idx8b, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s8a, idx8a, s8b, idx8b})); err != nil {
			t.Fatal(err)
		}

		// Subcase A (multi-segment merge): Atomically replace s8a with a
		// same-size regular file (different inode) AFTER
		// verifyEventLogSourcesBeforeV8Build authenticates s8a, BEFORE merge
		// passes open s8a! This passes OpenEventLogSegment's size check and
		// proves the merge reader's own fd binding check catches it immediately!
		s8aPath := filepath.Join(dir, filepath.FromSlash(s8a.Path))
		origBytes, err := os.ReadFile(s8aPath)
		if err != nil {
			t.Fatal(err)
		}
		prevHook := testAfterVerifyV8MergeSourcesBeforeBuildHook
		testAfterVerifyV8MergeSourcesBeforeBuildHook = func(_ string, _ []SegmentRef) {
			tmp := s8aPath + ".decoy"
			_ = os.WriteFile(tmp, origBytes, 0o644)
			_ = os.Rename(tmp, s8aPath)
		}
		_, compErr := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:       64,
			TargetVersion:      EventLogSegmentV8Version,
			MinV5MergeSegments: 2,
		})
		testAfterVerifyV8MergeSourcesBeforeBuildHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "opened fd does not match verified binding") {
			t.Fatalf("P1-01b multi-segment merge reader fd check = %v, want opened fd mismatch error", compErr)
		}
		if m, mErr := LoadProductionManifest(dir); mErr != nil || m.Generation != 1 {
			t.Fatalf("P1-01b manifest mutated after fd mismatch: gen=%d err=%v", m.Generation, mErr)
		}

		// Subcase B (single-segment fast path in iterateEventLogRefsWithOptions):
		// Capture verified binding for current s8a, atomically replace with a
		// new same-size inode, and confirm single-segment iteration also fails closed!
		proofs, err := verifyEventLogSourcesBeforeV8Build(ctx, dir, []SegmentRef{s8a}, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		defer closePreV8MergeSourceProofs(proofs)
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		mgr.setVerifiedEventLogSourceBindings(map[string]verifiedActiveV8Binding{
			s8a.Path: proofs[0].checksum.binding(),
		})
		tmp := s8aPath + ".decoy2"
		if err := os.WriteFile(tmp, origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, s8aPath); err != nil {
			t.Fatal(err)
		}
		if err := mgr.iterateEventLogsAllowOmittedTxHash(1, 10, EventLogFilter{}, func(EventLog) (bool, error) {
			return true, nil
		}); err == nil || !strings.Contains(err.Error(), "opened fd does not match verified binding") {
			t.Fatalf("P1-01b single-segment merge reader fd check = %v, want opened fd mismatch error", err)
		}
	})

	t.Run("P1_03a_P2_05_SingleBatchMarkerPromotionAndPostPromotionRollback", func(t *testing.T) {
		// Subcase A: Reconciling 32 pending retired sources performs EXACTLY 1
		// atomic batch marker JSON write (O(N), not O(N^2)!) and O(N) active checks.
		dir32 := t.TempDir()
		const segCount = 32
		const segSpan = uint64(5)
		var allRows []EventLog
		var segs []SegmentRef
		for i := 0; i < segCount; i++ {
			from := uint64(i)*segSpan + 1
			to := from + segSpan - 1
			rows := makeRows(from, to)
			allRows = append(allRows, rows...)
			s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir32, from, to, 1)
			if err != nil {
				t.Fatal(err)
			}
			segs = append(segs, s7, idx7)
		}
		if err := PublishManifest(dir32, NewManifest(1, uint64(segCount)*segSpan, segs)); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dir32, EventLogV8UpgradeOptions{
			Workers:        4,
			RetainObsolete: true,
		}); err != nil {
			t.Fatalf("retain-obsolete upgrade 32 segs: %v", err)
		}

		testEventLogV8MarkerWrites.Store(0)
		testEventLogCleanupGuardActiveChecks.Store(0)
		testEventLogCleanupGuardManifestReads.Store(0)
		recRes, err := UpgradeEventLogsV8Context(ctx, dir32, EventLogV8UpgradeOptions{
			Workers:        4,
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(allRows),
		})
		if err != nil {
			t.Fatalf("reconcile 32 segs: %v", err)
		}
		if recRes.DeletedFiles != segCount || recRes.RetiredTrimmed != segCount {
			t.Fatalf("reconcile 32 segs = %+v, want DeletedFiles=%d RetiredTrimmed=%d", recRes, segCount, segCount)
		}
		if writes := testEventLogV8MarkerWrites.Load(); writes != 1 {
			t.Fatalf("P2-05: marker JSON writes during 32-file reconciliation = %d, want 1 single batch write (not O(N^2))", writes)
		}
		if activeChecks := testEventLogCleanupGuardActiveChecks.Load(); activeChecks != segCount {
			t.Fatalf("P2-05: per-file active binding checks = %d, want %d", activeChecks, segCount)
		}

		// Subcase B: Source replaced AFTER single batch promotion, BEFORE
		// os.Remove: post-promotion check aborts BEFORE unlinking AND rolls back
		// ALL un-deleted promoted markers to "pending"!
		dirRB := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		allRB := append(append([]EventLog(nil), rowsA...), rowsB...)
		s7a, idx7a, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dirRB, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7b, idx7b, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dirRB, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirRB, NewManifest(1, 20, []SegmentRef{s7a, idx7a, s7b, idx7b})); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dirRB, EventLogV8UpgradeOptions{
			RetainObsolete: true,
		}); err != nil {
			t.Fatal(err)
		}

		s7aPath := filepath.Join(dirRB, filepath.FromSlash(s7a.Path))
		swappedBytes := bytes.Repeat([]byte{0x6b}, int(s7a.Size))
		var promotedObserved []string
		prevPromHook := testAfterBatchMarkerPromoteBeforeUnlinkHook
		testAfterBatchMarkerPromoteBeforeUnlinkHook = func(_ string, promoted []string) {
			promotedObserved = append([]string(nil), promoted...)
			tmp := s7aPath + ".postpromote"
			_ = os.WriteFile(tmp, swappedBytes, 0o644)
			_ = os.Rename(tmp, s7aPath)
		}
		rbRes, rbErr := UpgradeEventLogsV8Context(ctx, dirRB, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(allRB),
		})
		testAfterBatchMarkerPromoteBeforeUnlinkHook = prevPromHook
		if rbErr == nil || !strings.Contains(rbErr.Error(), "changed identity") {
			t.Fatalf("P1-03a post-promotion source replacement = (%+v, %v), want changed identity error", rbRes, rbErr)
		}
		if len(promotedObserved) != 2 {
			t.Fatalf("P1-03a expected 2 batch-promoted paths, got %v", promotedObserved)
		}
		if rbRes.DeletedFiles != 0 {
			t.Fatalf("P1-03a expected 0 deleted files on first-file post-promotion mismatch, got %d", rbRes.DeletedFiles)
		}
		if got, rErr := os.ReadFile(s7aPath); rErr != nil || !bytes.Equal(got, swappedBytes) {
			t.Fatalf("P1-03a swapped s7a must remain on disk (err=%v len=%d)", rErr, len(got))
		}
		if _, stErr := os.Stat(filepath.Join(dirRB, filepath.FromSlash(s7b.Path))); stErr != nil {
			t.Fatalf("P1-03a s7b must remain on disk: %v", stErr)
		}
		statesRB, err := loadEventLogV8UnverifiedRetainedStates(dirRB)
		if err != nil {
			t.Fatal(err)
		}
		if statesRB[s7a.Path] != eventLogV8RetainedStatePending || statesRB[s7b.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03a rollback failed to restore both entries to pending: states=%v", statesRB)
		}
	})

	t.Run("P2_01a_PiggybackPostPublishErrorPreservesOutstandingRetryRefs", func(t *testing.T) {
		dir := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		allRows := append(append([]EventLog(nil), rowsA...), rowsB...)
		s7a, idx7a, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7b, idx7b, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7a, idx7a, s7b, idx7b})); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{s7a, s7b}); err != nil {
			t.Fatal(err)
		}

		// Pass 1: Compact s7a to V8 with DeferRetiredTrim=true -> transitions
		// s7a marker to verified_for_removal, unlinks s7a, defers trim.
		res1, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:     10,
			TargetVersion:    EventLogSegmentV8Version,
			PreferLegacy:     true,
			DeferRetiredTrim: true,
			TxHashResolver:   newTestEventLogTxHashResolver(allRows),
		})
		if err != nil || !res1.Compacted || len(res1.UnlinkedRefs) == 0 {
			t.Fatalf("pass1 = (%+v, %v)", res1, err)
		}

		// Pass 2: Piggyback trim of s7a commits in manifest, then post-rename
		// hook fails BEFORE primary marker update & BEFORE piggyback marker clear!
		injected := errors.New("injected primary marker update failure before piggyback clear")
		prevHook := testBeforePostRenameEventLogMarkerUpdateHook
		testBeforePostRenameEventLogMarkerUpdateHook = func(string) error { return injected }
		res2, err2 := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:           10,
			TargetVersion:          EventLogSegmentV8Version,
			PreferLegacy:           true,
			DeferRetiredTrim:       false,
			PendingRetiredTrim:     res1.UnlinkedPaths,
			PendingRetiredTrimRefs: res1.UnlinkedRefs,
			TxHashResolver:         newTestEventLogTxHashResolver(allRows),
		})
		testBeforePostRenameEventLogMarkerUpdateHook = prevHook
		if !errors.Is(err2, injected) {
			t.Fatalf("P2-01a pass2 err = %v, want %v", err2, injected)
		}
		if !res2.Compacted || res2.RetiredTrimmed < 1 {
			t.Fatalf("P2-01a pass2 committed result = %+v, want Compacted=true RetiredTrimmed>=1", res2)
		}
		if _, preserved := res2.retryableRetiredTrimRefs[s7a.Path]; !preserved {
			t.Fatalf("P2-01a pass2 dropped outstanding piggyback retry ref %q! retryable=%v", s7a.Path, res2.retryableRetiredTrimRefs)
		}
		// Marker for s7a is still present right after failed pass 2.
		st2, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil || st2[s7a.Path] != eventLogV8RetainedStateVerifiedForRemoval {
			t.Fatalf("P2-01a expected s7a marker still verified_for_removal before retry: st=%v err=%v", st2, err)
		}

		// Retry standalone trim with preserved retryableRetiredTrimRefs -> clears s7a marker!
		retryPaths := make(map[string]struct{}, len(res2.retryableRetiredTrimRefs))
		for p := range res2.retryableRetiredTrimRefs {
			retryPaths[p] = struct{}{}
		}
		trimmed3, retry3, err3 := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, retryPaths, res2.retryableRetiredTrimRefs)
		if err3 != nil || trimmed3 != 0 || len(retry3) != 0 {
			t.Fatalf("P2-01a standalone retry = (trimmed=%d retry=%v err=%v)", trimmed3, retry3, err3)
		}
		st3, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, stillThere := st3[s7a.Path]; stillThere {
			t.Fatalf("P2-01a retry failed to clear s7a marker: st=%v", st3)
		}
		if st3[s7b.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P2-01a retry clobbered s7b pending marker: st=%v", st3)
		}
	})

	t.Run("P2_01b_ImmediateTrimPostPublishMarkerErrorPreservesGenAndCount", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{s7}); err != nil {
			t.Fatal(err)
		}

		injected := errors.New("injected post-trim marker clear failure")
		prevHook := testBeforePostTrimEventLogMarkerClearHook
		testBeforePostTrimEventLogMarkerClearHook = func(string) error { return injected }
		res, compErr := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:     64,
			TargetVersion:    EventLogSegmentV8Version,
			PreferLegacy:     true,
			DeferRetiredTrim: false,
			TxHashResolver:   newTestEventLogTxHashResolver(rows),
		})
		testBeforePostTrimEventLogMarkerClearHook = prevHook
		if !errors.Is(compErr, injected) {
			t.Fatalf("P2-01b err = %v, want %v", compErr, injected)
		}
		mDisk, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Compacted || res.DeletedFiles < 1 || res.RetiredTrimmed < 1 || res.Generation != mDisk.Generation {
			t.Fatalf("P2-01b immediate trim result lost committed gen/count: res=%+v diskGen=%d", res, mDisk.Generation)
		}
		if _, hasRetry := res.retryableRetiredTrimRefs[s7.Path]; !hasRetry {
			t.Fatalf("P2-01b immediate trim did not preserve retry ref for marker clear: %v", res.retryableRetiredTrimRefs)
		}
		// Standalone retry clears the remaining verified_for_removal marker!
		retryPaths := map[string]struct{}{s7.Path: {}}
		if _, _, err := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, retryPaths, res.retryableRetiredTrimRefs); err != nil {
			t.Fatalf("P2-01b marker clear retry: %v", err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || len(st) != 0 {
			t.Fatalf("P2-01b marker should be empty after retry, got st=%v err=%v", st, err)
		}
	})

	t.Run("P1_03b_LiteralBackslashUnixFilenameMarkerWriteLoadPruneParity", func(t *testing.T) {
		if filepath.Separator != '/' {
			t.Skip("literal backslash in filename component is Unix-specific")
		}
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s8, idx8, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}

		bsRel := `event-log/a\b.seg`
		bsAbs := filepath.Join(dir, bsRel)
		if err := os.MkdirAll(filepath.Dir(bsAbs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(dir, filepath.FromSlash(s7.Path)), bsAbs); err != nil {
			t.Fatal(err)
		}
		bsRef := s7
		bsRef.Path = bsRel

		m := NewManifest(1, 20, []SegmentRef{s8, idx8})
		m.Retired = []SegmentRef{bsRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatalf("PublishManifest with literal backslash path: %v", err)
		}

		added, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{bsRef})
		if err != nil || len(added) != 1 || added[0] != bsRel {
			t.Fatalf("P1-03b add backslash marker = (%q, %v), want [%q]", added, err, bsRel)
		}
		states, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil || states[bsRel] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03b load backslash marker = (%v, %v), want pending", states, err)
		}
		pruneRes, err := PruneRetiredSegmentFilesContext(ctx, dir)
		if err != nil {
			t.Fatalf("P1-03b prune with backslash marker: %v", err)
		}
		if pruneRes.FilesSkippedRetained != 1 || pruneRes.FilesDeleted != 0 {
			t.Fatalf("P1-03b pruneRes = %+v, want FilesSkippedRetained=1 FilesDeleted=0", pruneRes)
		}
		if _, stErr := os.Stat(bsAbs); stErr != nil {
			t.Fatalf("P1-03b backslash retired file deleted by pruner: %v", stErr)
		}
		if err := markEventLogV8RetainedVerifiedForRemoval(dir, []string{bsRel}); err != nil {
			t.Fatal(err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || st[bsRel] != eventLogV8RetainedStateVerifiedForRemoval {
			t.Fatalf("P1-03b promote backslash marker = (%v, %v)", st, err)
		}
		if err := demoteEventLogV8RetainedToPending(dir, []string{bsRel}); err != nil {
			t.Fatal(err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || st[bsRel] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03b demote backslash marker = (%v, %v)", st, err)
		}
		if err := removeEventLogV8UnverifiedRetained(dir, []string{bsRel}); err != nil {
			t.Fatal(err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || len(st) != 0 {
			t.Fatalf("P1-03b remove backslash marker = (%v, %v)", st, err)
		}
	})
}

func TestEventLogV8Pass7AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x9d))
	topic := common.Hash{0xf4}
	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+23)
			binary.BigEndian.PutUint64(blkHash[24:], b+3000)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*999)
			rows = append(rows, EventLog{
				BlockNum:  b,
				BlockHash: blkHash,
				TxIndex:   0,
				TxHash:    txHash,
				LogIndex:  0,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: addr.Bytes(),
					Topics:  [][]byte{topic.Bytes()},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("P1_01b_EmbeddedManagerWrapperEnforcesPinnedViewAndFDBinding", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		// Nil wrapped manager must fail closed cleanly.
		if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: nil}, 1, 20,
			EventLogBuildOptions{Version: EventLogSegmentV8Version, TxHashResolver: newTestEventLogTxHashResolver(rows)},
		); err == nil || (!strings.Contains(err.Error(), "nil embedded") && !strings.Contains(err.Error(), "nil wrapped")) {
			t.Fatalf("P1-01b nil wrapped manager = %v, want nil embedded/wrapped error", err)
		}

		// Rebinding *Manager wrapper must be pinned AND FD-bound:
		// swapping s7 to a same-size different-inode copy right before build
		// reads it MUST fail closed with opened fd mismatch!
		s7Path := filepath.Join(dir, filepath.FromSlash(s7.Path))
		origBytes, err := os.ReadFile(s7Path)
		if err != nil {
			t.Fatal(err)
		}
		prevHook := testAfterVerifyV8MergeSourcesBeforeBuildHook
		testAfterVerifyV8MergeSourcesBeforeBuildHook = func(_ string, _ []SegmentRef) {
			tmp := s7Path + ".swap"
			_ = os.WriteFile(tmp, origBytes, 0o644)
			_ = os.Rename(tmp, s7Path)
		}
		_, err = NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: mgr}, 1, 20,
			EventLogBuildOptions{Version: EventLogSegmentV8Version, TxHashResolver: newTestEventLogTxHashResolver(rows)},
		)
		testAfterVerifyV8MergeSourcesBeforeBuildHook = prevHook
		if err == nil || !strings.Contains(err.Error(), "opened fd does not match verified binding") {
			t.Fatalf("P1-01b rebinding *Manager wrapper fd swap = %v, want opened fd mismatch error", err)
		}
		if m, mErr := LoadProductionManifest(dir); mErr != nil || m.Generation != 1 {
			t.Fatalf("P1-01b manifest mutated after wrapper fd mismatch: gen=%d err=%v", m.Generation, mErr)
		}

		// Without swap, rebinding *Manager wrapper succeeds and commits V8!
		res, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: mgr}, 1, 20,
			EventLogBuildOptions{Version: EventLogSegmentV8Version, TxHashResolver: newTestEventLogTxHashResolver(rows)},
		)
		if err != nil || res == nil || res.Manifest.Generation != 2 {
			t.Fatalf("P1-01b clean rebinding *Manager wrapper V8 build = (%+v, %v)", res, err)
		}
	})

	t.Run("P1_03a_PromotionPostRenameSyncFailureDemotesBackToPending", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: true,
		}); err != nil {
			t.Fatal(err)
		}

		testEventLogV8MarkerWrites.Store(0)
		injected := errors.New("injected marker post-rename dir sync failure")
		var syncCalls int
		prevSyncHook := testEventLogV8MarkerPostRenameSyncHook
		testEventLogV8MarkerPostRenameSyncHook = func(string) error {
			syncCalls++
			if syncCalls == 1 {
				return injected
			}
			return nil
		}
		res, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
		})
		testEventLogV8MarkerPostRenameSyncHook = prevSyncHook
		if !errors.Is(err, injected) {
			t.Fatalf("P1-03a promotion post-rename sync err = %v, want %v", err, injected)
		}
		if res.DeletedFiles != 0 {
			t.Fatalf("P1-03a expected 0 deleted files on promotion sync failure, got %d", res.DeletedFiles)
		}
		if _, stErr := os.Stat(filepath.Join(dir, filepath.FromSlash(s7.Path))); stErr != nil {
			t.Fatalf("P1-03a s7 must stay on disk: %v", stErr)
		}
		st, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil {
			t.Fatal(err)
		}
		if st[s7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03a failed to demote promoted marker back to pending after post-rename sync error: states=%v", st)
		}
		if writes := testEventLogV8MarkerWrites.Load(); writes != 2 {
			t.Fatalf("P1-03a expected 2 marker writes (1 promotion + 1 locked demotion rollback), got %d", writes)
		}
	})

	t.Run("P1_03a_InitialDestructiveUpgradeAndCompactionWithSwappedV8KeepsPending", func(t *testing.T) {
		rows := makeRows(1, 20)
		complete := newTestEventLogTxHashResolver(rows)

		// Subcase A: Initial destructive UpgradeEventLogsV8Context where active
		// V8 output is corrupted right after publish before guarded cleanup.
		dirUp := t.TempDir()
		u7, u7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirUp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirUp, NewManifest(1, 20, []SegmentRef{u7, u7i})); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dirUp, []SegmentRef{u7}); err != nil {
			t.Fatal(err)
		}
		upRes, upErr := UpgradeEventLogsV8Context(ctx, dirUp, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: complete,
			Progress: func(p EventLogV8UpgradeProgress) {
				v8Abs := filepath.Join(dirUp, filepath.FromSlash(p.NewPath))
				corrupt := make([]byte, p.BytesAfter)
				copy(corrupt, eventLogMagicV8[:])
				tmp := v8Abs + ".corrupt"
				_ = os.WriteFile(tmp, corrupt, 0o644)
				_ = os.Rename(tmp, v8Abs)
			},
		})
		if upErr == nil || !strings.Contains(upErr.Error(), "changed identity") {
			t.Fatalf("P1-03a initial upgrade with corrupted V8 = (%+v, %v), want changed identity error", upRes, upErr)
		}
		if upRes.DeletedFiles != 0 {
			t.Fatalf("P1-03a initial upgrade deleted files despite corrupted V8: %+v", upRes)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dirUp); err != nil || st[u7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03a initial upgrade must keep pre-existing marker at pending when V8 corrupted: st=%v err=%v", st, err)
		}

		// Subcase B: Initial destructive V8 CompactEventLogsContext where active
		// V8 output is corrupted before guarded cleanup.
		dirComp := t.TempDir()
		c7, c7i, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirComp, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirComp, NewManifest(1, 20, []SegmentRef{c7, c7i})); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dirComp, []SegmentRef{c7}); err != nil {
			t.Fatal(err)
		}
		prevHook := testBeforeEventLogCompactionCleanupHook
		testBeforeEventLogCompactionCleanupHook = func(d string, published []SegmentRef, _ []SegmentRef) {
			for _, p := range published {
				if p.Kind == SegmentEventLog {
					v8Abs := filepath.Join(d, filepath.FromSlash(p.Path))
					corrupt := make([]byte, p.Size)
					copy(corrupt, eventLogMagicV8[:])
					tmp := v8Abs + ".corrupt"
					_ = os.WriteFile(tmp, corrupt, 0o644)
					_ = os.Rename(tmp, v8Abs)
				}
			}
		}
		compRes, compErr := CompactEventLogsContext(ctx, dirComp, EventLogCompactionConfig{
			TargetBlocks:   64,
			TargetVersion:  EventLogSegmentV8Version,
			PreferLegacy:   true,
			TxHashResolver: complete,
		})
		testBeforeEventLogCompactionCleanupHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "changed identity") {
			t.Fatalf("P1-03a initial compaction with corrupted V8 = (%+v, %v), want changed identity error", compRes, compErr)
		}
		if compRes.DeletedFiles != 0 {
			t.Fatalf("P1-03a initial compaction deleted files despite corrupted V8: %+v", compRes)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dirComp); err != nil || st[c7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-03a initial compaction must keep pre-existing marker at pending when V8 corrupted: st=%v err=%v", st, err)
		}
	})

	t.Run("P2_05_OversizedActiveBindingFanOutDeferredWithoutPromotionOrUnlink", func(t *testing.T) {
		dir := t.TempDir()
		const fanOut = maxEventLogGuardActiveBindingsPerRetired + 4 // 20 > 16
		allRows := makeRows(1, uint64(fanOut+1))
		var activeSegs []SegmentRef
		for b := uint64(1); b <= uint64(fanOut+1); b++ {
			s8, idx8, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: allRows[b-1 : b]}, dir, b, b, 1)
			if err != nil {
				t.Fatal(err)
			}
			activeSegs = append(activeSegs, s8, idx8)
		}
		// Build 1 wide retired V7 covering [1..fanOut] (fan-out=20 > 16) and
		// 1 normal retired V7 covering [fanOut+1..fanOut+1] (fan-out=1 <= 16).
		wideV7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: allRows[:fanOut]}, dir, 1, uint64(fanOut), 1)
		if err != nil {
			t.Fatal(err)
		}
		normV7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: allRows[fanOut : fanOut+1]}, dir, uint64(fanOut+1), uint64(fanOut+1), 1)
		if err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, uint64(fanOut+1), activeSegs)
		m.Retired = []SegmentRef{wideV7, normV7}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{wideV7, normV7}); err != nil {
			t.Fatal(err)
		}

		testEventLogCleanupGuardActiveChecks.Store(0)
		res, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
			RetainObsolete: false,
			TxHashResolver: newTestEventLogTxHashResolver(allRows),
		})
		if err != nil {
			t.Fatalf("P2-05 fan-out reconciliation: %v", err)
		}
		if res.DeletedFiles != 1 || res.RetiredTrimmed != 1 {
			t.Fatalf("P2-05 expected only normal fan-out candidate unlinked/trimmed, got %+v", res)
		}
		if checks := testEventLogCleanupGuardActiveChecks.Load(); checks != 1 {
			t.Fatalf("P2-05 locked active binding checks = %d, want 1 (oversized fan-out=%d must be skipped)", checks, fanOut)
		}
		// Normal candidate deleted & removed from marker; wide candidate deferred cleanly!
		if _, stErr := os.Stat(filepath.Join(dir, filepath.FromSlash(normV7.Path))); !os.IsNotExist(stErr) {
			t.Fatalf("P2-05 normal candidate should have been deleted, statErr=%v", stErr)
		}
		if _, stErr := os.Stat(filepath.Join(dir, filepath.FromSlash(wideV7.Path))); stErr != nil {
			t.Fatalf("P2-05 oversized fan-out candidate should remain on disk: %v", stErr)
		}
		st, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, exists := st[normV7.Path]; exists {
			t.Fatalf("P2-05 normal candidate marker should be cleared: st=%v", st)
		}
		if st[wideV7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P2-05 oversized fan-out candidate marker must stay pending: st=%v", st)
		}
	})

	t.Run("P2_01a_PiggybackPostRenameSyncErrorPreservesSuppliedRetryRefs", func(t *testing.T) {
		dir := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		allRows := append(append([]EventLog(nil), rowsA...), rowsB...)
		s7a, idx7a, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7b, idx7b, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7a, idx7a, s7b, idx7b})); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{s7a}); err != nil {
			t.Fatal(err)
		}

		res1, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:     10,
			TargetVersion:    EventLogSegmentV8Version,
			PreferLegacy:     true,
			DeferRetiredTrim: true,
			TxHashResolver:   newTestEventLogTxHashResolver(allRows),
		})
		if err != nil || !res1.Compacted || len(res1.UnlinkedRefs) == 0 {
			t.Fatalf("pass1 = (%+v, %v)", res1, err)
		}

		injected := errors.New("injected manifest post-rename dir sync failure")
		prevSyncHook := testWriteManifestPostRenameSyncHook
		testWriteManifestPostRenameSyncHook = func(string) error { return injected }
		res2, err2 := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:           10,
			TargetVersion:          EventLogSegmentV8Version,
			PreferLegacy:           true,
			DeferRetiredTrim:       false,
			PendingRetiredTrim:     res1.UnlinkedPaths,
			PendingRetiredTrimRefs: res1.UnlinkedRefs,
			TxHashResolver:         newTestEventLogTxHashResolver(allRows),
		})
		testWriteManifestPostRenameSyncHook = prevSyncHook
		if !errors.Is(err2, injected) || !isManifestPostRenameSyncError(err2) {
			t.Fatalf("P2-01a post-rename sync err = %v, want classified post-rename %v", err2, injected)
		}
		if res2.Compacted {
			t.Fatalf("P2-01a uncertain post-rename sync must keep Compacted=false: %+v", res2)
		}
		if _, ok := res2.retryableRetiredTrimRefs[s7a.Path]; !ok || len(res2.RetryableRetiredTrimRefs) == 0 {
			t.Fatalf("P2-01a post-rename sync dropped supplied pending-trim retry refs: %+v", res2)
		}
		// Subsequent standalone trim using preserved retry refs clears s7a's marker!
		retryPaths := map[string]struct{}{s7a.Path: {}}
		if _, _, err := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, retryPaths, res2.retryableRetiredTrimRefs); err != nil {
			t.Fatalf("P2-01a retry trim after post-rename sync: %v", err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || len(st) != 0 {
			t.Fatalf("P2-01a marker should be empty after retry, got st=%v err=%v", st, err)
		}
	})

	t.Run("P1_03b_NonCanonicalPathAliasesRejectedBeforeNormalization", func(t *testing.T) {
		dir := t.TempDir()
		canonRel := "event-log/a.seg"
		canonRef := SegmentRef{Kind: SegmentEventLog, Dataset: SegmentDatasetEventLog, FromTxNum: 1, ToTxNum: 1, Path: canonRel}
		if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{canonRef}); err != nil {
			t.Fatal(err)
		}
		aliases := []string{
			"event-log/./a.seg",
			"event-log//a.seg",
			"./event-log/a.seg",
			"",
		}
		for _, alias := range aliases {
			aliasRef := canonRef
			aliasRef.Path = alias
			if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{aliasRef}); err == nil {
				t.Fatalf("P1-03b addEventLogV8UnverifiedRetained accepted non-canonical alias %q", alias)
			}
			if err := markEventLogV8RetainedVerifiedForRemoval(dir, []string{alias}); err == nil {
				t.Fatalf("P1-03b markEventLogV8RetainedVerifiedForRemoval accepted non-canonical alias %q", alias)
			}
			if err := demoteEventLogV8RetainedToPending(dir, []string{alias}); err == nil {
				t.Fatalf("P1-03b demoteEventLogV8RetainedToPending accepted non-canonical alias %q", alias)
			}
			if err := removeEventLogV8UnverifiedRetained(dir, []string{alias}); err == nil {
				t.Fatalf("P1-03b removeEventLogV8UnverifiedRetained accepted non-canonical alias %q", alias)
			}
			if err := removeEventLogV8UnverifiedRetainedIfState(dir, []string{alias}, eventLogV8RetainedStatePending); err == nil {
				t.Fatalf("P1-03b removeEventLogV8UnverifiedRetainedIfState accepted non-canonical alias %q", alias)
			}
			if _, err := unreferencedMarkerClearPaths(NewManifest(1, 1, nil), map[string]struct{}{alias: {}}, nil); err == nil {
				t.Fatalf("P1-03b unreferencedMarkerClearPaths accepted non-canonical alias %q", alias)
			}
		}
		// Canonical marker entry MUST remain untouched at pending!
		st, err := loadEventLogV8UnverifiedRetainedStates(dir)
		if err != nil || st[canonRel] != eventLogV8RetainedStatePending || len(st) != 1 {
			t.Fatalf("P1-03b canonical marker entry altered by alias attempts: st=%v err=%v", st, err)
		}
	})
}

func TestEventLogV8Pass8AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x9e))
	topic := common.Hash{0xf5}
	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+29)
			binary.BigEndian.PutUint64(blkHash[24:], b+4000)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*1111)
			rows = append(rows, EventLog{
				BlockNum:  b,
				BlockHash: blkHash,
				TxIndex:   0,
				TxHash:    txHash,
				LogIndex:  0,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: addr.Bytes(),
					Topics:  [][]byte{topic.Bytes()},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("P1_01_NonV8CompactionGuardBlocksConcurrentGenAdvanceAndPendingMarker", func(t *testing.T) {
		// Subcase A: Destructive non-V8 V6->V7 compaction pauses before cleanup;
		// a concurrent publisher advances manifest to gen 3 and puts s6 under a
		// pending unverified-retained V8 marker. Resuming V6->V7 MUST fail closed!
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s6, idx6, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s6, idx6})); err != nil {
			t.Fatal(err)
		}
		prevHook := testBeforeEventLogCompactionCleanupHook
		testBeforeEventLogCompactionCleanupHook = func(d string, _ []SegmentRef, _ []SegmentRef) {
			m, lErr := LoadProductionManifest(d)
			if lErr != nil {
				return
			}
			// Simulate concurrent publisher upgrading s6 to retained V8 (gen+1 + pending marker).
			s8, _, _, tErr := transcodeEventLogSegmentToV8PairWithProofAndScope(ctx, d, s6, nil, nil)
			if tErr != nil {
				return
			}
			next := cloneManifest(m)
			next.Generation = m.Generation + 1
			next.Segments = []SegmentRef{s8, idx6}
			next.Retired = []SegmentRef{s6}
			_, _ = addEventLogV8UnverifiedRetained(d, []SegmentRef{s6})
			_ = PublishManifest(d, next)
		}
		res, compErr := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:  64,
			TargetVersion: EventLogSegmentV7Version,
			PreferLegacy:  true,
		})
		testBeforeEventLogCompactionCleanupHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "manifest changed concurrently") {
			t.Fatalf("P1-01A stale V6->V7 cleanup after concurrent gen advance = (%+v, %v), want manifest changed concurrently error", res, compErr)
		}
		if res.DeletedFiles != 0 {
			t.Fatalf("P1-01A deleted files despite concurrent manifest advance: %+v", res)
		}
		if _, stErr := os.Stat(filepath.Join(dir, filepath.FromSlash(s6.Path))); stErr != nil {
			t.Fatalf("P1-01A s6 must remain on disk: %v", stErr)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || st[s6.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-01A s6 pending marker must stay intact: st=%v err=%v", st, err)
		}

		// Subcase B: Defense-in-depth — even with matching manifest generation
		// (or nil guard), deleteObsoleteEventLogCompactionFilesWithGuard refuses
		// to unlink a file protected by a pending marker!
		dirB := t.TempDir()
		b6, bi6, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirB, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		b7, bi7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirB, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		mB := NewManifest(1, 20, []SegmentRef{b7, bi7})
		mB.Retired = []SegmentRef{b6, bi6}
		if err := PublishManifest(dirB, mB); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dirB, []SegmentRef{b6}); err != nil {
			t.Fatal(err)
		}
		deleted, derr := deleteObsoleteEventLogCompactionFilesWithGuard(dirB, []SegmentRef{b6}, nil, []SegmentRef{b7, bi7}, syncSnapshotOutputDirHook, nil)
		if derr == nil || !strings.Contains(derr.Error(), "protected by pending") {
			t.Fatalf("P1-01B unpromoted pending file cleanup = (deleted=%v err=%v), want protected by pending error", deleted, derr)
		}
		if _, stErr := os.Stat(filepath.Join(dirB, filepath.FromSlash(b6.Path))); stErr != nil {
			t.Fatalf("P1-01B pending-marked b6 must remain on disk: %v", stErr)
		}
	})

	t.Run("P1_02_AuthenticatedProofVersionCatchesFakeV8ProbeThenV7Restore", func(t *testing.T) {
		rows := makeRows(1, 20)

		// Subcase A: Destructive V8 CompactEventLogsContext without resolver —
		// file presents fake V8 magic during initial probe, then is restored to
		// its real checksum-valid V7 bytes before open-fd verification!
		dirA := t.TempDir()
		s7a, idx7a, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirA, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7a2, idx7a2, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(21, 40)}, dirA, 21, 40, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dirA, NewManifest(1, 40, []SegmentRef{s7a, idx7a, s7a2, idx7a2})); err != nil {
			t.Fatal(err)
		}
		// Temporarily swap both V7 files to fake V8 magic stubs so initial
		// selection & probe see V8, then restore real V7 bytes right after probe!
		p1 := filepath.Join(dirA, filepath.FromSlash(s7a.Path))
		p2 := filepath.Join(dirA, filepath.FromSlash(s7a2.Path))
		orig1, err := os.ReadFile(p1)
		if err != nil {
			t.Fatal(err)
		}
		orig2, err := os.ReadFile(p2)
		if err != nil {
			t.Fatal(err)
		}
		fake1 := append([]byte(nil), orig1...)
		copy(fake1[:8], eventLogMagicV8[:])
		fake2 := append([]byte(nil), orig2...)
		copy(fake2[:8], eventLogMagicV8[:])
		if err := os.WriteFile(p1, fake1, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p2, fake2, 0o644); err != nil {
			t.Fatal(err)
		}
		prevProbeHook := testAfterEventLogCompactionProbeHook
		testAfterEventLogCompactionProbeHook = func(_ string, _ []SegmentRef) {
			_ = os.WriteFile(p1, orig1, 0o644)
			_ = os.WriteFile(p2, orig2, 0o644)
		}
		_, errA := CompactEventLogsContext(ctx, dirA, EventLogCompactionConfig{
			TargetBlocks:           64,
			TargetVersion:          EventLogSegmentV8Version,
			MinV5MergeSegments:     2,
			RetainObsoleteSegments: false,
			TxHashResolver:         nil,
		})
		testAfterEventLogCompactionProbeHook = prevProbeHook
		if errA == nil || !errors.Is(errA, errEventLogV8DestructiveRequiresResolver) {
			t.Fatalf("P1-02A destructive compaction after fake-V8 probe = %v, want %v", errA, errEventLogV8DestructiveRequiresResolver)
		}
		if m, mErr := LoadProductionManifest(dirA); mErr != nil || m.Generation != 1 {
			t.Fatalf("P1-02A manifest mutated: gen=%d err=%v", m.Generation, mErr)
		}

		// Subcase B: Retained V8 CompactEventLogsContext without resolver —
		// fake V8 probe then V7 restore MUST fail closed (never commit without
		// pending marker!).
		if err := os.WriteFile(p1, fake1, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p2, fake2, 0o644); err != nil {
			t.Fatal(err)
		}
		testAfterEventLogCompactionProbeHook = func(_ string, _ []SegmentRef) {
			_ = os.WriteFile(p1, orig1, 0o644)
			_ = os.WriteFile(p2, orig2, 0o644)
		}
		_, errB := CompactEventLogsContext(ctx, dirA, EventLogCompactionConfig{
			TargetBlocks:           64,
			TargetVersion:          EventLogSegmentV8Version,
			MinV5MergeSegments:     2,
			RetainObsoleteSegments: true,
			TxHashResolver:         nil,
		})
		testAfterEventLogCompactionProbeHook = prevProbeHook
		if errB == nil || !strings.Contains(errB.Error(), "version changed from probed 8 to authenticated 7") {
			t.Fatalf("P1-02B retained compaction after fake-V8 probe = %v, want probed-vs-authenticated version mismatch", errB)
		}
		if m, mErr := LoadProductionManifest(dirA); mErr != nil || m.Generation != 1 {
			t.Fatalf("P1-02B manifest mutated: gen=%d err=%v", m.Generation, mErr)
		}

		// Subcase C: Aggregator.BuildEventLogsFromReaderWithBuildOptions V8
		// without resolver after fake-V8 probe then V7 restore -> fails closed!
		dirC := t.TempDir()
		s7c, idx7c, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirC, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7c.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dirC, NewManifest(1, 20, []SegmentRef{s7c, idx7c})); err != nil {
			t.Fatal(err)
		}
		pc := filepath.Join(dirC, filepath.FromSlash(s7c.Path))
		origC, err := os.ReadFile(pc)
		if err != nil {
			t.Fatal(err)
		}
		fakeC := append([]byte(nil), origC...)
		copy(fakeC[:8], eventLogMagicV8[:])
		if err := os.WriteFile(pc, fakeC, 0o644); err != nil {
			t.Fatal(err)
		}
		mgrC, err := OpenManager(dirC)
		if err != nil {
			t.Fatal(err)
		}
		defer mgrC.Close()
		prevAggHook := testAfterCollectDisplacedEventLogSourcesHook
		testAfterCollectDisplacedEventLogSourcesHook = func(_ string, _ []SegmentRef) {
			_ = os.WriteFile(pc, origC, 0o644)
		}
		_, errC := NewAggregator(dirC).BuildEventLogsFromReaderWithBuildOptions(mgrC, 1, 20, EventLogBuildOptions{
			Version: EventLogSegmentV8Version,
		})
		testAfterCollectDisplacedEventLogSourcesHook = prevAggHook
		if errC == nil || !errors.Is(errC, errEventLogV8DestructiveRequiresResolver) {
			t.Fatalf("P1-02C aggregator V8 rebuild after fake-V8 probe = %v, want %v", errC, errEventLogV8DestructiveRequiresResolver)
		}
		if m, mErr := LoadProductionManifest(dirC); mErr != nil || m.Generation != 1 {
			t.Fatalf("P1-02C manifest mutated: gen=%d err=%v", m.Generation, mErr)
		}
	})

	t.Run("P2_01_EmbeddedWrapperRequiresRebinderAndPreservesOverridesWithFDBinding", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		complete := newTestEventLogTxHashResolver(rows)

		// Plain embedded *Manager wrapper overriding IterateEventLogs is NOT
		// silently bypassed by promoted iterateEventLogsAllowOmittedTxHash!
		customWrap := &customIterateEmbeddedWrapper{Manager: mgr}
		if err := iterateEventLogBuildSource(customWrap, 1, 20, true, func(EventLog) (bool, error) {
			return true, nil
		}); err != nil {
			t.Fatalf("P2-01 customIterateEmbeddedWrapper iterate: %v", err)
		}
		if customWrap.iterateCalls != 1 {
			t.Fatalf("P2-01 custom IterateEventLogs override was bypassed! calls=%d, want 1", customWrap.iterateCalls)
		}

		// Opt-in rebinder wrapper MUST enforce FD binding AND preserve its
		// custom EventLogSourceBlockHash override!
		customAnchor := common.BytesToHash([]byte("p8-custom-anchor-hash"))
		s7Path := filepath.Join(dir, filepath.FromSlash(s7.Path))
		origBytes, err := os.ReadFile(s7Path)
		if err != nil {
			t.Fatal(err)
		}
		prevHook := testAfterVerifyV8MergeSourcesBeforeBuildHook
		testAfterVerifyV8MergeSourcesBeforeBuildHook = func(_ string, _ []SegmentRef) {
			tmp := s7Path + ".swap"
			_ = os.WriteFile(tmp, origBytes, 0o644)
			_ = os.Rename(tmp, s7Path)
		}
		_, swapErr := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: mgr, customAnchor: customAnchor}, 1, 20,
			EventLogBuildOptions{Version: EventLogSegmentV8Version, TxHashResolver: complete},
		)
		testAfterVerifyV8MergeSourcesBeforeBuildHook = prevHook
		if swapErr == nil || !strings.Contains(swapErr.Error(), "opened fd does not match verified binding") {
			t.Fatalf("P2-01 rebinder fd swap = %v, want opened fd mismatch error", swapErr)
		}

		res, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: mgr, customAnchor: customAnchor}, 1, 20,
			EventLogBuildOptions{Version: EventLogSegmentV8Version, TxHashResolver: complete},
		)
		if err != nil || res == nil || res.Manifest.Generation != 2 {
			t.Fatalf("P2-01 rebinder clean V8 build = (%+v, %v)", res, err)
		}
		evRefs := eventLogRefs(res.Manifest)
		if len(evRefs) != 1 || evRefs[0].SourceBlockHash != customAnchor.Hex() {
			t.Fatalf("P2-01 rebinder custom EventLogSourceBlockHash override was lost! got %+v, want %s", evRefs, customAnchor.Hex())
		}
	})

	t.Run("P2_02_TypedNilManagerWrapperReturnsErrorWithoutPanic", func(t *testing.T) {
		dir := t.TempDir()
		var nilEmbedded *embeddedManagerEventLogReader
		var nilRebinder *rebindingManagerEventLogReader
		var nilMgr *Manager

		for name, r := range map[string]rawdb.EventLogReader{
			"nilEmbedded": nilEmbedded,
			"nilRebinder": nilRebinder,
			"nilMgr":      nilMgr,
		} {
			if _, _, _, err := unwrapSnapshotEventLogManager(r); err == nil || !strings.Contains(err.Error(), "nil event-log rewrite reader") {
				t.Fatalf("P2-02 unwrap(%s) = %v, want nil reader error", name, err)
			}
			if _, _, err := pinEventLogRewriteReader(r); err == nil || !strings.Contains(err.Error(), "nil event-log rewrite reader") {
				t.Fatalf("P2-02 pin(%s) = %v, want nil reader error", name, err)
			}
			if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(r, 1, 10, EventLogBuildOptions{Version: EventLogSegmentV8Version}); err == nil || !strings.Contains(err.Error(), "nil event-log rewrite reader") {
				t.Fatalf("P2-02 BuildEventLogsFromReader(%s) = %v, want nil reader error", name, err)
			}
		}
	})

	t.Run("P2_03_InvalidPendingRetiredTrimRefsRejectedBeforeBuildOrPublish", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}

		badRef := SegmentRef{
			Kind:      SegmentEventLog,
			Dataset:   SegmentDatasetEventLog,
			FromTxNum: 1,
			ToTxNum:   20,
			Path:      "log/./a.seg",
		}
		res1, err1 := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:           64,
			TargetVersion:          EventLogSegmentV8Version,
			PreferLegacy:           true,
			PendingRetiredTrimRefs: []SegmentRef{badRef},
			TxHashResolver:         newTestEventLogTxHashResolver(rows),
		})
		if err1 == nil || !strings.Contains(err1.Error(), "non-canonical path") {
			t.Fatalf("P2-03 invalid PendingRetiredTrimRefs = (%+v, %v), want non-canonical path error", res1, err1)
		}
		if res1.Compacted || len(res1.RetryableRetiredTrimRefs) != 0 || len(res1.retryableRetiredTrimRefs) != 0 {
			t.Fatalf("P2-03 invalid PendingRetiredTrimRefs must not compact or return invalid retry refs: %+v", res1)
		}
		if m, mErr := LoadProductionManifest(dir); mErr != nil || m.Generation != 1 {
			t.Fatalf("P2-03 manifest mutated on invalid PendingRetiredTrimRefs: gen=%d err=%v", m.Generation, mErr)
		}

		res2, err2 := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:       64,
			TargetVersion:      EventLogSegmentV7Version,
			PreferLegacy:       true,
			PendingRetiredTrim: []string{"log/./a.seg"},
		})
		if err2 == nil || !strings.Contains(err2.Error(), "non-canonical path") {
			t.Fatalf("P2-03 invalid PendingRetiredTrim = (%+v, %v), want non-canonical path error", res2, err2)
		}
		if m, mErr := LoadProductionManifest(dir); mErr != nil || m.Generation != 1 {
			t.Fatalf("P2-03 manifest mutated on invalid PendingRetiredTrim: gen=%d err=%v", m.Generation, mErr)
		}

		if _, _, err3 := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, map[string]struct{}{"log/./a.seg": {}}, map[string]SegmentRef{"log/./a.seg": badRef}); err3 == nil || !strings.Contains(err3.Error(), "non-canonical path") {
			t.Fatalf("P2-03 standalone trim invalid path = %v, want non-canonical path error", err3)
		}
	})
}

func TestEventLogV8Pass9AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x9f))
	topic := common.Hash{0xf6}
	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+31)
			binary.BigEndian.PutUint64(blkHash[24:], b+5000)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*1234)
			rows = append(rows, EventLog{
				BlockNum:  b,
				BlockHash: blkHash,
				TxIndex:   0,
				TxHash:    txHash,
				LogIndex:  0,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: addr.Bytes(),
					Topics:  [][]byte{topic.Bytes()},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("P1_01_PhysicalAliasPendingMarkerBlocksUnlink", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s6, idx6, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Create a hardlink physical alias at "cold/alias-1-20.seg" pointing to
		// the exact same inode as s6.Path!
		aliasRel := "cold/alias-1-20.seg"
		aliasAbs := filepath.Join(dir, filepath.FromSlash(aliasRel))
		if err := os.MkdirAll(filepath.Dir(aliasAbs), 0o755); err != nil {
			t.Fatal(err)
		}
		s6Abs := filepath.Join(dir, filepath.FromSlash(s6.Path))
		if err := os.Link(s6Abs, aliasAbs); err != nil {
			t.Fatal(err)
		}
		aliasRef := s6
		aliasRef.Path = aliasRel

		m := NewManifest(1, 20, []SegmentRef{s7, idx7})
		m.Retired = []SegmentRef{s6, idx6}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		// Mark ONLY the alias path "cold/alias-1-20.seg" as "pending" in the marker!
		if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{aliasRef}); err != nil {
			t.Fatal(err)
		}
		deleted, derr := deleteObsoleteEventLogCompactionFilesWithGuard(dir, []SegmentRef{s6}, nil, []SegmentRef{s7, idx7}, syncSnapshotOutputDirHook, nil)
		if derr == nil || !strings.Contains(derr.Error(), "protected by pending") {
			t.Fatalf("P1-01 physical alias cleanup = (deleted=%v err=%v), want protected by pending error", deleted, derr)
		}
		if _, stErr := os.Stat(s6Abs); stErr != nil {
			t.Fatalf("P1-01 physically aliased pending file was deleted: %v", stErr)
		}
	})

	t.Run("P1_02_NonV8CompactionGuardsActiveReplacementCorruption", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s6, idx6, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s6, idx6})); err != nil {
			t.Fatal(err)
		}

		prevHook := testBeforeEventLogCompactionCleanupHook
		testBeforeEventLogCompactionCleanupHook = func(d string, published []SegmentRef, _ []SegmentRef) {
			for _, ref := range published {
				if ref.Kind == SegmentEventLog {
					abs := filepath.Join(d, filepath.FromSlash(ref.Path))
					corrupt := make([]byte, ref.Size)
					copy(corrupt, eventLogMagicV7[:])
					tmp := abs + ".corrupt"
					_ = os.WriteFile(tmp, corrupt, 0o644)
					_ = os.Rename(tmp, abs)
				}
			}
		}
		res, compErr := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:  64,
			TargetVersion: EventLogSegmentV7Version,
			PreferLegacy:  true,
		})
		testBeforeEventLogCompactionCleanupHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "active event-log replacement") || !strings.Contains(compErr.Error(), "changed identity") {
			t.Fatalf("P1-02 V6->V7 compaction with corrupted V7 replacement = (%+v, %v), want active event-log replacement changed identity error", res, compErr)
		}
		if res.DeletedFiles != 0 {
			t.Fatalf("P1-02 deleted V6 source despite corrupted V7 replacement: %+v", res)
		}
		if _, stErr := os.Stat(filepath.Join(dir, filepath.FromSlash(s6.Path))); stErr != nil {
			t.Fatalf("P1-02 V6 source must stay on disk: %v", stErr)
		}
	})

	t.Run("P1_03_AuthenticateFDDirectlyBeforeHeaderParse", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Valid segment opens and parses from the exact same authenticated fd.
		seg, proof, err := openAuthenticatedEventLogSegment(ctx, dir, s7)
		if err != nil {
			t.Fatalf("P1-03 valid openAuthenticatedEventLogSegment: %v", err)
		}
		if seg.file != proof.file || seg.header.version != EventLogSegmentV7Version || proof.version != EventLogSegmentV7Version {
			proof.close()
			t.Fatalf("P1-03 mismatch: sameFile=%v hdrVer=%d proofVer=%d", seg.file == proof.file, seg.header.version, proof.version)
		}
		proof.close()

		// Corrupt the magic header bytes while keeping exact file size:
		// openAuthenticatedEventLogSegment MUST reject on SHA-256 checksum
		// BEFORE ever attempting to parse the corrupted header!
		abs := filepath.Join(dir, filepath.FromSlash(s7.Path))
		raw, err := os.ReadFile(abs)
		if err != nil {
			t.Fatal(err)
		}
		copy(raw[:8], []byte("BADMAGIC"))
		if err := os.WriteFile(abs, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := openAuthenticatedEventLogSegment(ctx, dir, s7); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("P1-03 corrupted header must fail on SHA-256 checksum BEFORE header parse, got %v", err)
		}
	})

	t.Run("P1_04_Step0AuthenticatesCoveringLegacyBeforeClearingPendingMarker", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		a7, a7Idx, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		ret7 := a7
		ret7.Path = "event-log/retired-1-20.seg"
		m := NewManifest(1, 20, []SegmentRef{a7, a7Idx})
		m.Retired = []SegmentRef{ret7}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dir, []SegmentRef{ret7}); err != nil {
			t.Fatal(err)
		}
		canonRoot, err := resolveSnapshotRootStrict(dir)
		if err != nil {
			t.Fatal(err)
		}
		a7Abs := filepath.Join(dir, filepath.FromSlash(a7.Path))
		origA7, err := os.ReadFile(a7Abs)
		if err != nil {
			t.Fatal(err)
		}

		// Subcase A: Corrupt a7 payload while keeping V7 magic bytes -> Phase 2
		// checksum check MUST fail closed and keep ret7's pending marker!
		corruptA7 := append([]byte(nil), origA7...)
		corruptA7[len(corruptA7)-1] ^= 0xff
		if err := os.WriteFile(a7Abs, corruptA7, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, _, _, _, err := cleanupStaleEventLogV8MarkersWithAuth(ctx, dir, canonRoot, 1); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("P1-04A corrupted covering <V8 file = %v, want checksum error", err)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || st[ret7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-04A pending marker was cleared despite corrupted covering <V8: st=%v err=%v", st, err)
		}

		// Subcase B: Restore valid a7, then swap a7 to a same-size different-
		// inode file BETWEEN Phase 2 and Phase 3 -> Phase 3 binding check MUST
		// fail closed and keep ret7's pending marker!
		if err := os.WriteFile(a7Abs, origA7, 0o644); err != nil {
			t.Fatal(err)
		}
		prevStep0Hook := testBeforeStep0LegacyMarkerClearHook
		testBeforeStep0LegacyMarkerClearHook = func(string) {
			tmp := a7Abs + ".swap"
			_ = os.WriteFile(tmp, origA7, 0o644)
			_ = os.Rename(tmp, a7Abs)
		}
		_, _, _, _, _, errB := cleanupStaleEventLogV8MarkersWithAuth(ctx, dir, canonRoot, 1)
		testBeforeStep0LegacyMarkerClearHook = prevStep0Hook
		if errB == nil || !strings.Contains(errB.Error(), "changed identity before clearing pending markers") {
			t.Fatalf("P1-04B swapped covering <V8 file between Phase 2 and Phase 3 = %v, want changed identity error", errB)
		}
		if st, err := loadEventLogV8UnverifiedRetainedStates(dir); err != nil || st[ret7.Path] != eventLogV8RetainedStatePending {
			t.Fatalf("P1-04B pending marker was cleared despite covering <V8 swap: st=%v err=%v", st, err)
		}

		// Subcase C: Clean run authenticates a7 and clears stale pending marker!
		_, _, _, _, remaining, errC := cleanupStaleEventLogV8MarkersWithAuth(ctx, dir, canonRoot, 1)
		if errC != nil || len(remaining) != 0 {
			t.Fatalf("P1-04C clean Step 0 auth = (remaining=%v err=%v), want empty/nil", remaining, errC)
		}
	})

	t.Run("P1_05_BackgroundEventLogAndCompanionRepairVerifyDisplacedPreV8", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Manifest has V7 main segment [1..20] WITHOUT its companion .idx
		// (the exact companion-repair scenario in cold_builder.go).
		m := NewManifest(1, 20, []SegmentRef{s7})
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		// Missing resolver fails closed with errEventLogV8DestructiveRequiresResolver.
		if _, _, _, err := prepareDisplacedEventLogVerification(ctx, dir, m, 1, 20, EventLogSegmentV8Version, nil); !errors.Is(err, errEventLogV8DestructiveRequiresResolver) {
			t.Fatalf("P1-05 nil resolver = %v, want %v", err, errEventLogV8DestructiveRequiresResolver)
		}

		// Incomplete resolver (missing block 10 body) fails closed!
		incomplete := newTestEventLogTxHashResolver(rows)
		incomplete.omitBlock = 10
		incomplete.omitTx = 0
		incomplete.hasOmit = true
		if _, _, _, err := prepareDisplacedEventLogVerification(ctx, dir, m, 1, 20, EventLogSegmentV8Version, incomplete); err == nil || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("P1-05 incomplete resolver = %v, want missing block/tx error", err)
		}

		// Complete resolver succeeds and returns authenticated displaced pre-V8 proof!
		complete := newTestEventLogTxHashResolver(rows)
		all, preV8, proofs, err := prepareDisplacedEventLogVerification(ctx, dir, m, 1, 20, EventLogSegmentV8Version, complete)
		if err != nil {
			t.Fatalf("P1-05 complete resolver: %v", err)
		}
		defer closePreV8MergeSourceProofs(proofs)
		if len(all) != 1 || len(preV8) != 1 || preV8[0].Path != s7.Path || len(proofs) != 1 {
			t.Fatalf("P1-05 unexpected displaced result: all=%d preV8=%d proofs=%d", len(all), len(preV8), len(proofs))
		}
		if err := verifyPreV8MergeSourcesAfterBuild(ctx, proofs); err != nil {
			t.Fatalf("P1-05 post-build verify: %v", err)
		}
	})

	t.Run("P2_01_P2_02_NestedNilEmbeddingNoPanicAndNoSilentOverrideBypass", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s7.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s7, idx7})); err != nil {
			t.Fatal(err)
		}

		// (a) Nested nil embedding (&nestedNilOuterManager{} with nil *nestedNilInnerManager)
		// MUST return a clean error without panicking!
		nestedNil := &nestedNilOuterManager{}
		if _, _, _, err := unwrapSnapshotEventLogManager(nestedNil); err == nil || !strings.Contains(err.Error(), "nil embedded") {
			t.Fatalf("P2-02 unwrap nested nil = %v, want nil embedded error", err)
		}
		if _, _, err := pinEventLogRewriteReader(nestedNil); err == nil || !strings.Contains(err.Error(), "nil embedded") {
			t.Fatalf("P2-02 pin nested nil = %v, want nil embedded error", err)
		}
		if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(nestedNil, 1, 20, EventLogBuildOptions{
			Version:        EventLogSegmentV8Version,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
		}); err == nil || !strings.Contains(err.Error(), "nil embedded") {
			t.Fatalf("P2-02 BuildEventLogsFromReader nested nil = %v, want nil embedded error", err)
		}

		// (b) Embedded *Manager wrapper overriding IterateEventLogs is NOT
		// silently bypassed by promoted iterateEventLogsAllowOmittedTxHash!
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		wrap := &customIterateEmbeddedWrapper{Manager: mgr}
		if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(wrap, 1, 20, EventLogBuildOptions{
			Version:        EventLogSegmentV8Version,
			TxHashResolver: newTestEventLogTxHashResolver(rows),
		}); err != nil {
			t.Fatalf("P2-01 customIterateEmbeddedWrapper V8 build: %v", err)
		}
		if wrap.iterateCalls == 0 {
			t.Fatal("P2-01 custom IterateEventLogs override was silently bypassed during V8 build")
		}
	})

	t.Run("P2_03_P2_04_ResolverFreeDowngradeAuthAndPendingMarkerBlocksTrim", func(t *testing.T) {
		// P2-03: V8 segment temporarily presenting V7 magic during initial probe
		// then restored to real V8 before authentication MUST fail closed on
		// resolver-free V6 downgrade!
		dirDown := t.TempDir()
		rows := makeRows(1, 20)
		s8, idx8, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dirDown, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dirDown, NewManifest(1, 20, []SegmentRef{s8, idx8})); err != nil {
			t.Fatal(err)
		}
		s8Abs := filepath.Join(dirDown, filepath.FromSlash(s8.Path))
		origS8, err := os.ReadFile(s8Abs)
		if err != nil {
			t.Fatal(err)
		}
		fakeV7 := append([]byte(nil), origS8...)
		copy(fakeV7[:8], eventLogMagicV7[:])
		if err := os.WriteFile(s8Abs, fakeV7, 0o644); err != nil {
			t.Fatal(err)
		}
		mgrDown, err := OpenManager(dirDown)
		if err != nil {
			t.Fatal(err)
		}
		defer mgrDown.Close()
		prevAggHook := testAfterCollectDisplacedEventLogSourcesHook
		testAfterCollectDisplacedEventLogSourcesHook = func(_ string, _ []SegmentRef) {
			_ = os.WriteFile(s8Abs, origS8, 0o644)
		}
		_, downErr := NewAggregator(dirDown).BuildEventLogsFromReaderWithBuildOptions(mgrDown, 1, 20, EventLogBuildOptions{
			Version: EventLogSegmentV6Version,
		})
		testAfterCollectDisplacedEventLogSourcesHook = prevAggHook
		if downErr == nil || (!errors.Is(downErr, errEventLogV8RequiresResolver) && !strings.Contains(downErr.Error(), "version changed from probed 7 to authenticated 8")) {
			t.Fatalf("P2-03 resolver-free downgrade after fake-V7 probe = %v, want auth version/resolver error", downErr)
		}
		if m, mErr := LoadProductionManifest(dirDown); mErr != nil || m.Generation != 1 {
			t.Fatalf("P2-03 manifest mutated after failed resolver-free downgrade: gen=%d err=%v", m.Generation, mErr)
		}

		// P2-04: Both piggyback trim AND standalone deferred trim MUST refuse
		// to drop a manifest.Retired ref currently marked "pending" (even when
		// the file is absent on disk!).
		dirTrim := t.TempDir()
		rowsA := makeRows(1, 10)
		rowsB := makeRows(11, 20)
		s7a, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dirTrim, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8a, idx8a, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rowsA}, dirTrim, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s6b, idx6b, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rowsB}, dirTrim, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		// Remove s7a from disk while keeping s7a in manifest.Retired AND marked "pending"!
		if err := os.Remove(filepath.Join(dirTrim, filepath.FromSlash(s7a.Path))); err != nil {
			t.Fatal(err)
		}
		mTrim := NewManifest(1, 20, []SegmentRef{s8a, idx8a, s6b, idx6b})
		mTrim.Retired = []SegmentRef{s7a}
		if err := PublishManifest(dirTrim, mTrim); err != nil {
			t.Fatal(err)
		}
		if _, err := addEventLogV8UnverifiedRetained(dirTrim, []SegmentRef{s7a}); err != nil {
			t.Fatal(err)
		}

		// Standalone deferred trim MUST refuse to drop pending-marked s7a!
		trimmedStd, _, errStd := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dirTrim, map[string]struct{}{s7a.Path: {}}, map[string]SegmentRef{s7a.Path: s7a})
		if errStd != nil || trimmedStd != 0 {
			t.Fatalf("P2-04 standalone trim of pending ref = (trimmed=%d err=%v), want 0/nil", trimmedStd, errStd)
		}

		// Piggyback trim during compaction of s6b MUST ALSO refuse to drop s7a!
		compRes, compErr := CompactEventLogsContext(ctx, dirTrim, EventLogCompactionConfig{
			TargetBlocks:           10,
			TargetVersion:          EventLogSegmentV7Version,
			PreferLegacy:           true,
			DeferRetiredTrim:       true,
			PendingRetiredTrim:     []string{s7a.Path},
			PendingRetiredTrimRefs: []SegmentRef{s7a},
		})
		if compErr != nil || !compRes.Compacted {
			t.Fatalf("P2-04 piggyback compaction = (%+v, %v)", compRes, compErr)
		}
		if compRes.RetiredTrimmed != 0 {
			t.Fatalf("P2-04 piggyback trim dropped pending-marked retired ref! RetiredTrimmed=%d", compRes.RetiredTrimmed)
		}
		mAfter, err := LoadProductionManifest(dirTrim)
		if err != nil {
			t.Fatal(err)
		}
		foundRetired := false
		for _, r := range mAfter.Retired {
			if r.Path == s7a.Path {
				foundRetired = true
				break
			}
		}
		if !foundRetired {
			t.Fatalf("P2-04 pending-marked ref %q was dropped from manifest.Retired!", s7a.Path)
		}
	})
}

func TestEventLogV8Pass10AuditRegressions(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0xa0))
	topic := common.Hash{0xf7}
	makeRows := func(from, to uint64) []EventLog {
		rows := make([]EventLog, 0, int(to-from+1))
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+37)
			binary.BigEndian.PutUint64(blkHash[24:], b+6000)
			var data [32]byte
			binary.BigEndian.PutUint64(data[24:], b*1357)
			rows = append(rows, EventLog{
				BlockNum:  b,
				BlockHash: blkHash,
				TxIndex:   0,
				TxHash:    txHash,
				LogIndex:  0,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: addr.Bytes(),
					Topics:  [][]byte{topic.Bytes()},
					Data:    data[:],
				},
			})
		}
		return rows
	}

	t.Run("P2_01_VerifyEventLogSourcesBeforeV8BuildClosesSourceFDsImmediately", func(t *testing.T) {
		dir := t.TempDir()
		const segCount = 64
		var allRows []EventLog
		sources := make([]SegmentRef, 0, segCount)
		for i := 0; i < segCount; i++ {
			b := uint64(i + 1)
			rows := makeRows(b, b)
			allRows = append(allRows, rows...)
			s7, _, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, b, b, 1)
			if err != nil {
				t.Fatal(err)
			}
			sources = append(sources, s7)
		}
		proofs, err := verifyEventLogSourcesBeforeV8Build(ctx, dir, sources, newTestEventLogTxHashResolver(allRows), true)
		if err != nil {
			t.Fatalf("P2-01 verifyEventLogSourcesBeforeV8Build 64 segs: %v", err)
		}
		defer closePreV8MergeSourceProofs(proofs)
		if len(proofs) != segCount {
			t.Fatalf("P2-01 got %d proofs, want %d", len(proofs), segCount)
		}
		for i, p := range proofs {
			if p.checksum.file != nil {
				t.Fatalf("P2-01 proof[%d] (%q) leaked open file descriptor across build", i, p.checksum.ref.Path)
			}
			if p.checksum.version != EventLogSegmentV7Version || p.checksum.physPath == "" || p.checksum.openStat == nil {
				t.Fatalf("P2-01 proof[%d] missing retained binding metadata: %+v", i, p.checksum)
			}
		}
		// Post-build verification reopens one file at a time and succeeds on intact files.
		if err := verifyPreV8MergeSourcesAfterBuild(ctx, proofs); err != nil {
			t.Fatalf("P2-01 verifyPreV8MergeSourcesAfterBuild intact 64 segs: %v", err)
		}
		// Replacing one source with a same-size different-inode copy between
		// pre-build and post-build MUST fail closed!
		targetAbs := filepath.Join(dir, filepath.FromSlash(sources[31].Path))
		origBytes, err := os.ReadFile(targetAbs)
		if err != nil {
			t.Fatal(err)
		}
		tmp := targetAbs + ".swap"
		if err := os.WriteFile(tmp, origBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, targetAbs); err != nil {
			t.Fatal(err)
		}
		if err := verifyPreV8MergeSourcesAfterBuild(ctx, proofs); err == nil || !strings.Contains(err.Error(), "replaced or mutated during consumption") {
			t.Fatalf("P2-01 verifyPreV8MergeSourcesAfterBuild after swap = %v, want replaced/mutated error", err)
		}
	})

	t.Run("P2_02_RetentionProtectionUsesO1SnapshotFileIdentitySet", func(t *testing.T) {
		dir := t.TempDir()
		canonRoot, err := resolveSnapshotRootStrict(dir)
		if err != nil {
			t.Fatal(err)
		}
		const n = 64
		states := make(map[string]string, n)
		for i := 0; i < n; i++ {
			rel := fmt.Sprintf("event-log/seg-%04d.seg", i)
			abs := filepath.Join(canonRoot, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(abs, []byte(fmt.Sprintf("payload-%04d", i)), 0o644); err != nil {
				t.Fatal(err)
			}
			states[rel] = eventLogV8RetainedStatePending
		}
		// Create a hardlink alias to seg-0042.seg AND an unrelated file.
		targetAbs := filepath.Join(canonRoot, "event-log", "seg-0042.seg")
		aliasAbs := filepath.Join(canonRoot, "cold", "alias-0042.seg")
		if err := os.MkdirAll(filepath.Dir(aliasAbs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(targetAbs, aliasAbs); err != nil {
			t.Fatal(err)
		}
		unrelatedAbs := filepath.Join(canonRoot, "cold", "unrelated.seg")
		if err := os.WriteFile(unrelatedAbs, []byte("other"), 0o644); err != nil {
			t.Fatal(err)
		}
		aliasInfo, err := os.Lstat(aliasAbs)
		if err != nil {
			t.Fatal(err)
		}
		unrelatedInfo, err := os.Lstat(unrelatedAbs)
		if err != nil {
			t.Fatal(err)
		}

		prot, err := buildEventLogV8UnverifiedRetainedProtection(canonRoot, states)
		if err != nil {
			t.Fatalf("P2-02 buildEventLogV8UnverifiedRetainedProtection: %v", err)
		}
		beforeCmp := protectedManifestAliasComparisons.Load()
		if !prot.protects("cold/alias-0042.seg", aliasAbs, aliasInfo) {
			t.Fatal("P2-02 expected hardlinked physical alias to be protected via snapshotFileIdentitySet")
		}
		afterHitCmp := protectedManifestAliasComparisons.Load()
		if prot.protects("cold/unrelated.seg", unrelatedAbs, unrelatedInfo) {
			t.Fatal("P2-02 unrelated file should not be protected")
		}
		afterMissCmp := protectedManifestAliasComparisons.Load()
		if _, hasID := snapshotFileID(aliasInfo); hasID {
			if deltaHit := afterHitCmp - beforeCmp; deltaHit != 1 {
				t.Fatalf("P2-02 expected O(1)=1 os.SameFile comparison on hit across %d files, got %d", n, deltaHit)
			}
			if deltaMiss := afterMissCmp - afterHitCmp; deltaMiss != 0 {
				t.Fatalf("P2-02 expected O(1)=0 os.SameFile comparisons on miss across %d files, got %d", n, deltaMiss)
			}
		}
	})
}

func TestUpgradeEventLogsV8PopulatesVerificationCachePersistentHits(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x91))
	topic0 := common.Hash{0xe1}

	const segCount = 4
	const segBlocks = uint64(8)
	var allRows []EventLog
	var manifestSegs []SegmentRef
	var oldPairs [][2]SegmentRef

	for s := 0; s < segCount; s++ {
		from := uint64(s)*segBlocks + 1
		to := from + segBlocks - 1
		var rows []EventLog
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*100+1)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			rows = append(rows, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic0[:]},
					Data:    []byte{byte(b)},
				},
			})
		}
		allRows = append(allRows, rows...)
		var evRef, idxRef SegmentRef
		var err error
		if s%2 == 0 {
			evRef, idxRef, err = buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, from, to, 1)
		} else {
			evRef, idxRef, err = buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, from, to, 1)
		}
		if err != nil {
			t.Fatalf("build seg %d: %v", s, err)
		}
		oldPairs = append(oldPairs, [2]SegmentRef{evRef, idxRef})
		manifestSegs = append(manifestSegs, evRef, idxRef)
	}
	if err := PublishManifest(dir, NewManifest(1, 1, manifestSegs)); err != nil {
		t.Fatal(err)
	}

	// Seed an old V7 verification proof for pair 0 so we also verify stale V7
	// records are pruned and replaced cleanly (no duplicate/zombie entries).
	seedCache := NewChainFreezerVerificationCache(dir)
	if err := seedCache.recordTrustedEventLogs(dir, oldPairs[0][1], []SegmentRef{oldPairs[0][0]}); err != nil {
		t.Fatalf("seed old V7 proof: %v", err)
	}
	if err := seedCache.Flush(); err != nil {
		t.Fatal(err)
	}

	// 1) DryRun MUST NOT mutate VerificationCache or .chain-freezer-verification-v1.json!
	dryCache := NewChainFreezerVerificationCache(dir)
	if _, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
		DryRun:            true,
		VerificationCache: dryCache,
	}); err != nil {
		t.Fatalf("dry-run V8 upgrade: %v", err)
	}
	if stats := dryCache.Stats(); stats.EventEntries != 1 || stats.EventTrustedRecorded != 0 {
		t.Fatalf("dry-run mutated verification cache: %+v", stats)
	}

	// 2) Real destructive upgrade with VerificationCache records every verified
	//    (indexRef, [v8Ref]) pair and flushes cleanly before returning.
	upgradeCache := NewChainFreezerVerificationCache(dir)
	res, err := UpgradeEventLogsV8Context(ctx, dir, EventLogV8UpgradeOptions{
		Workers:           2,
		RetainObsolete:    false,
		TxHashResolver:    newTestEventLogTxHashResolver(allRows),
		VerificationCache: upgradeCache,
	})
	if err != nil {
		t.Fatalf("UpgradeEventLogsV8Context: %v", err)
	}
	if res.Upgraded != segCount {
		t.Fatalf("upgraded = %d, want %d", res.Upgraded, segCount)
	}
	if stats := upgradeCache.Stats(); stats.EventEntries != segCount || stats.EventTrustedRecorded != segCount {
		t.Fatalf("upgradeCache stats = %+v, want EventEntries=%d EventTrustedRecorded=%d", stats, segCount, segCount)
	}

	// 3) Freshly reloaded cache after restart MUST get persistent hits (full == 0, persistent_hits == segCount)!
	reloaded := NewChainFreezerVerificationCache(dir)
	if err := reloaded.LoadError(); err != nil {
		t.Fatalf("reload verification cache: %v", err)
	}
	if stats := reloaded.Stats(); stats.EventEntries != segCount {
		t.Fatalf("reloaded EventEntries = %d, want %d (stale V7 must be pruned)", stats.EventEntries, segCount)
	}
	mFinal, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	evFinal := eventLogRefs(mFinal)
	idxFinal := eventLogIndexRefs(mFinal)
	if len(evFinal) != segCount || len(idxFinal) != segCount {
		t.Fatalf("final manifest counts ev=%d idx=%d, want %d", len(evFinal), len(idxFinal), segCount)
	}
	for i, idxRef := range idxFinal {
		companions := eventLogRefsForIndex(evFinal, idxRef)
		_, route, err := reloaded.verifyEventLogIndexForView(dir, idxRef, companions, false)
		if err != nil {
			t.Fatalf("reloaded verifyEventLogIndexForView(%d): %v", i, err)
		}
		if route != chainFreezerVerificationPersistent {
			t.Fatalf("reloaded segment %d route = %v, want persistent hit", i, route)
		}
	}
	if stats := reloaded.Stats(); stats.EventFullVerified != 0 || stats.EventPersistentHits != segCount {
		t.Fatalf("reloaded stats = %+v, want EventFullVerified=0 EventPersistentHits=%d", stats, segCount)
	}

	// 4) Fail-closed: corrupt .idx on disk MUST NOT be recorded as trusted!
	badDir := t.TempDir()
	ev7, idx7, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{rows: allRows[:segBlocks]}, badDir, 1, segBlocks, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishManifest(badDir, NewManifest(1, 1, []SegmentRef{ev7, idx7})); err != nil {
		t.Fatal(err)
	}
	idxPath := filepath.Join(badDir, idx7.Path)
	rawIdx, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(idxPath, 0o644); err != nil {
		t.Fatal(err)
	}
	rawIdx[len(rawIdx)-1] ^= 0xff
	if err := os.WriteFile(idxPath, rawIdx, 0o444); err != nil {
		t.Fatal(err)
	}
	badCache := NewChainFreezerVerificationCache(badDir)
	if _, err := UpgradeEventLogsV8Context(ctx, badDir, EventLogV8UpgradeOptions{
		Workers:           1,
		RetainObsolete:    true,
		VerificationCache: badCache,
	}); err != nil {
		t.Fatalf("upgrade with corrupt optional idx: %v", err)
	}
	if stats := badCache.Stats(); stats.EventEntries != 0 || stats.EventTrustedRecorded != 0 {
		t.Fatalf("corrupt .idx was recorded as trusted: stats=%+v", stats)
	}
}

func TestChainDBEventLogTxHashResolverBlockTimestampCache(t *testing.T) {
	mem := rawdb.NewMemoryDatabase()
	chainDB := rawdb.NewChainDB(mem, nil)

	type blkInfo struct {
		num    uint64
		hash   common.Hash
		tsMs   int64
		txHash common.Hash
	}
	makeBlock := func(num int64, tsMs int64) blkInfo {
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{Timestamp: tsMs + 1},
		})
		pb := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: num, Timestamp: tsMs},
			},
			Transactions: []*corepb.Transaction{tx.Proto()},
		}
		blk := types.NewBlockFromPB(pb)
		if err := rawdb.WriteBlock(mem, blk); err != nil {
			t.Fatalf("WriteBlock(%d): %v", num, err)
		}
		return blkInfo{num: uint64(num), hash: blk.Hash(), tsMs: tsMs, txHash: tx.Hash()}
	}

	b0 := makeBlock(1, 0)                  // zero timestamp edge case
	b1 := makeBlock(5, 1735000001234)      // same frame as b0
	b2 := makeBlock(70, 1735000070567)     // frame 1
	b3 := makeBlock(140, 1735000140890)    // frame 2
	bUnresolved := makeBlock(200, 1735000200000)

	// Deliberately write b1's bytes under block number 2 to test mismatch fail-closed.
	raw1, _, err := rawdb.ReadBlockRawStrict(chainDB, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(append([]byte{'b', '-'}, binary.BigEndian.AppendUint64(nil, 2)...), raw1); err != nil {
		t.Fatal(err)
	}

	resolver := NewChainDBEventLogTxHashResolver(chainDB)

	// Misses before resolution and fail-closed on zero hash.
	if ts, ok := resolver.LookupBlockTimestampMs(b1.num, b1.hash); ok || ts != 0 {
		t.Fatalf("expected cache miss before resolve, got (%d, %t)", ts, ok)
	}
	if ts, ok := resolver.LookupBlockTimestampMs(b1.num, common.Hash{}); ok || ts != 0 {
		t.Fatalf("expected fail-closed miss on zero hash, got (%d, %t)", ts, ok)
	}

	// Failed resolves (wrong blockHash or blockNum mismatch) MUST NOT populate timestamp cache.
	wrongHash := bUnresolved.hash
	wrongHash[31] ^= 0xff
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: bUnresolved.num, BlockHash: wrongHash, TxIndices: []uint64{0}},
	}); err == nil {
		t.Fatal("expected error for wrong blockHash")
	}
	if _, ok := resolver.LookupBlockTimestampMs(bUnresolved.num, bUnresolved.hash); ok {
		t.Fatal("failed wrong-hash resolve populated timestamp cache")
	}
	if _, ok := resolver.LookupBlockTimestampMs(bUnresolved.num, wrongHash); ok {
		t.Fatal("failed wrong-hash resolve populated wrong hash in timestamp cache")
	}
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 2, BlockHash: b1.hash, TxIndices: []uint64{0}},
	}); err == nil {
		t.Fatal("expected error for blockNum mismatch")
	}
	if _, ok := resolver.LookupBlockTimestampMs(2, b1.hash); ok {
		t.Fatal("failed blockNum-mismatch resolve populated timestamp cache")
	}

	// Single-frame resolution caches exact timestamps (including timestamp 0).
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: b0.num, BlockHash: b0.hash, TxIndices: []uint64{0}},
		{BlockNum: b1.num, BlockHash: b1.hash, TxIndices: []uint64{0}},
	}); err != nil {
		t.Fatalf("single-frame ResolveBlockTxHashes: %v", err)
	}
	if ts, ok := resolver.LookupBlockTimestampMs(b0.num, b0.hash); !ok || ts != 0 {
		t.Fatalf("b0 timestamp = (%d, %t), want (0, true)", ts, ok)
	}
	if ts, ok := resolver.LookupBlockTimestampMs(b1.num, b1.hash); !ok || ts != b1.tsMs {
		t.Fatalf("b1 timestamp = (%d, %t), want (%d, true)", ts, ok, b1.tsMs)
	}
	// Strict (blockNum, blockHash) binding: wrong hash or wrong blockNum MUST miss!
	altHash := b1.hash
	altHash[31] ^= 0x01
	if _, ok := resolver.LookupBlockTimestampMs(b1.num, altHash); ok {
		t.Fatal("LookupBlockTimestampMs hit on mismatched blockHash")
	}
	if _, ok := resolver.LookupBlockTimestampMs(b1.num+1, b1.hash); ok {
		t.Fatal("LookupBlockTimestampMs hit on mismatched blockNum")
	}

	// Multi-frame parallel resolution caches every verified block's timestamp.
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: b1.num, BlockHash: b1.hash, TxIndices: []uint64{0}},
		{BlockNum: b2.num, BlockHash: b2.hash, TxIndices: []uint64{0}},
		{BlockNum: b3.num, BlockHash: b3.hash, TxIndices: []uint64{0}},
	}); err != nil {
		t.Fatalf("multi-frame ResolveBlockTxHashes: %v", err)
	}
	for _, b := range []blkInfo{b1, b2, b3} {
		if ts, ok := resolver.LookupBlockTimestampMs(b.num, b.hash); !ok || ts != b.tsMs {
			t.Fatalf("block %d timestamp = (%d, %t), want (%d, true)", b.num, ts, ok, b.tsMs)
		}
	}

	// Manager.LookupEventLogBlockTimestampMs delegates cleanly.
	mgr := &Manager{}
	mgr.SetEventLogTxHashResolver(resolver)
	if ts, ok := mgr.LookupEventLogBlockTimestampMs(b2.num, b2.hash); !ok || ts != b2.tsMs {
		t.Fatalf("Manager.LookupEventLogBlockTimestampMs = (%d, %t), want (%d, true)", ts, ok, b2.tsMs)
	}
	if _, ok := mgr.LookupEventLogBlockTimestampMs(b2.num, common.Hash{}); ok {
		t.Fatal("Manager.LookupEventLogBlockTimestampMs hit on zero hash")
	}

	// Concurrent reads + writes under -race.
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
					{BlockNum: b1.num, BlockHash: b1.hash, TxIndices: []uint64{0}},
					{BlockNum: b2.num, BlockHash: b2.hash, TxIndices: []uint64{0}},
					{BlockNum: b3.num, BlockHash: b3.hash, TxIndices: []uint64{0}},
				}); err != nil {
					t.Errorf("concurrent resolve: %v", err)
					return
				}
				if ts, ok := resolver.LookupBlockTimestampMs(b3.num, b3.hash); !ok || ts != b3.tsMs {
					t.Errorf("concurrent lookup b3 = (%d, %t), want (%d, true)", ts, ok, b3.tsMs)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	// Bounded FIFO eviction at eventLogBlockTimestampCacheMaxEntries (4096).
	bounded := NewChainDBEventLogTxHashResolver(chainDB)
	totalInsert := eventLogBlockTimestampCacheMaxEntries + 100
	for i := 0; i < totalInsert; i++ {
		var h common.Hash
		binary.BigEndian.PutUint64(h[24:], uint64(i+1))
		bounded.cacheBlockTimestamp(uint64(i+1), h, int64(1000+i))
	}
	bounded.tsMu.RLock()
	cacheLen := len(bounded.tsCache)
	ringLen := len(bounded.tsRing)
	bounded.tsMu.RUnlock()
	if cacheLen != eventLogBlockTimestampCacheMaxEntries || ringLen != eventLogBlockTimestampCacheMaxEntries {
		t.Fatalf("bounded cache sizes = (map=%d, ring=%d), want %d", cacheLen, ringLen, eventLogBlockTimestampCacheMaxEntries)
	}
	// Oldest 100 entries evicted; newest entry retained with exact timestamp.
	var oldestHash common.Hash
	binary.BigEndian.PutUint64(oldestHash[24:], 1)
	if _, ok := bounded.LookupBlockTimestampMs(1, oldestHash); ok {
		t.Fatal("oldest entry was not evicted past cache bound")
	}
	var newestHash common.Hash
	binary.BigEndian.PutUint64(newestHash[24:], uint64(totalInsert))
	if ts, ok := bounded.LookupBlockTimestampMs(uint64(totalInsert), newestHash); !ok || ts != int64(1000+totalInsert-1) {
		t.Fatalf("newest entry = (%d, %t), want (%d, true)", ts, ok, 1000+totalInsert-1)
	}
}
