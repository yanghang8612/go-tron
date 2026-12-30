package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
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

func buildRealisticEventLogV6FixtureRows(t *testing.T, totalRows int) ([]EventLog, common.Address, common.Hash, common.Hash, common.Hash) {
	t.Helper()
	var usdtAddr common.Address
	usdtAddr[0] = 0x41
	usdtAddr[20] = 0x01

	var transferSig common.Hash
	copy(transferSig[:], []byte("Transfer(address,address,uint256"))

	var approvalSig common.Hash
	copy(approvalSig[:], []byte("Approval(address,address,uint256"))

	var extraPos4Hash common.Hash
	copy(extraPos4Hash[:], []byte("ExtraPosition4TopicHashValue0001"))

	wallets := make([]common.Hash, 400)
	for i := range wallets {
		wallets[i][12] = 0xaa
		binary.BigEndian.PutUint32(wallets[i][28:32], uint32(i+1))
	}

	rows := make([]EventLog, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		blockNum := uint64(1 + i/20)
		txIdx := uint64((i % 20) / 2)
		logIdx := uint64(i % 2)

		var blockHash, txHash common.Hash
		binary.BigEndian.PutUint64(blockHash[:8], blockNum)
		blockHash[31] = byte(blockNum)
		binary.BigEndian.PutUint64(txHash[:8], blockNum)
		binary.BigEndian.PutUint64(txHash[8:16], txIdx)
		txHash[31] = 0x55

		addr := usdtAddr
		if i%5 == 0 {
			addr = common.Address{}
			addr[0] = 0x41
			binary.BigEndian.PutUint32(addr[17:21], uint32(10+(i%120)))
		}
		if i == totalRows-1 {
			addr = common.Address{}
			addr[0] = 0x41
			addr[20] = 0xfe
		}

		var topics [][]byte
		switch {
		case i == 7:
			topics = [][]byte{
				append([]byte(nil), transferSig[:]...),
				append([]byte(nil), wallets[0][:]...),
				append([]byte(nil), wallets[1][:]...),
				append([]byte(nil), approvalSig[:]...),
				append([]byte(nil), extraPos4Hash[:]...),
			}
		case i == totalRows-1:
			var uniq common.Hash
			uniq[0] = 0x99
			uniq[31] = 0x77
			topics = [][]byte{append([]byte(nil), uniq[:]...)}
		default:
			t0 := transferSig
			if i%7 == 0 {
				t0 = approvalSig
			}
			fromWallet := wallets[(i*3)%len(wallets)]
			toWallet := wallets[(i*5+1)%len(wallets)]
			topics = [][]byte{
				append([]byte(nil), t0[:]...),
				append([]byte(nil), fromWallet[:]...),
				append([]byte(nil), toWallet[:]...),
			}
		}

		var data [32]byte
		binary.BigEndian.PutUint64(data[24:32], uint64(1000+i))
		rawAddr := append([]byte(nil), addr[:]...)
		rows = append(rows, EventLog{
			BlockNum:  blockNum,
			TxIndex:   txIdx,
			LogIndex:  logIdx,
			BlockHash: blockHash,
			TxHash:    txHash,
			Address:   addr,
			Log: &corepb.TransactionInfo_Log{
				Address: rawAddr,
				Topics:  topics,
				Data:    data[:],
			},
		})
	}
	return rows, usdtAddr, transferSig, wallets[0], extraPos4Hash
}

func TestLegacyEventLogAndIndexFailClosed(t *testing.T) {
	dir := t.TempDir()
	// Pre-V8 event-log segment magics gtevlg1..7 must all fail closed with archive tag guidance.
	for ver := byte('1'); ver <= '7'; ver++ {
		name := fmt.Sprintf("log/legacy-v%c.seg", ver)
		full := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 256)
		copy(buf[:8], []byte{'g', 't', 'e', 'v', 'l', 'g', ver, '\n'})
		if err := os.WriteFile(full, buf, 0o644); err != nil {
			t.Fatal(err)
		}
		ref := SegmentRef{Kind: SegmentEventLog, Dataset: SegmentDatasetEventLog, FromTxNum: 1, ToTxNum: 10, Path: name, Size: uint64(len(buf))}
		if _, err := OpenEventLogSegment(dir, ref); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
			t.Fatalf("OpenEventLogSegment(v%c) = %v, want fail-closed error mentioning archive/pre-v1-legacy-cleanup", ver, err)
		}
		if err := CheckEventLogSegment(dir, ref); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
			t.Fatalf("CheckEventLogSegment(v%c) = %v, want fail-closed error mentioning archive/pre-v1-legacy-cleanup", ver, err)
		}
	}

	// Legacy Index V2 (gtevlx2\n) must fail closed mentioning archive/pre-v1-legacy-cleanup.
	idxName := "log/legacy-v2.idx"
	idxFull := filepath.Join(dir, idxName)
	idxBuf := make([]byte, 128)
	copy(idxBuf[:8], eventLogIndexMagic[:])
	if err := os.WriteFile(idxFull, idxBuf, 0o644); err != nil {
		t.Fatal(err)
	}
	idxRef := SegmentRef{Kind: SegmentEventLogIndex, Dataset: SegmentDatasetEventLog, FromTxNum: 1, ToTxNum: 10, Path: idxName, Size: uint64(len(idxBuf))}
	if _, err := OpenEventLogIndexSegment(dir, idxRef); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("OpenEventLogIndexSegment(gtevlx2) = %v, want fail-closed error mentioning archive/pre-v1-legacy-cleanup", err)
	}
	if err := CheckEventLogIndexSegment(dir, idxRef); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("CheckEventLogIndexSegment(gtevlx2) = %v, want fail-closed error mentioning archive/pre-v1-legacy-cleanup", err)
	}

	// Legacy Lookup V3 (gtevli3\n) must fail closed mentioning archive/pre-v1-legacy-cleanup.
	lookupBuf := make([]byte, 64)
	copy(lookupBuf[:8], eventLogV3LookupV2Magic[:])
	if _, err := readEventLogV3LookupRows(bytes.NewReader(lookupBuf), 0, uint64(len(lookupBuf)), uint64(len(lookupBuf)), eventLogAddressLookupKeySize, make([]byte, eventLogAddressLookupKeySize), 10); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("readEventLogV3LookupRows(gtevli3) = %v, want fail-closed error mentioning archive/pre-v1-legacy-cleanup", err)
	}
}

func TestEventLogV8RowCodecRoundTripAndFailClosed(t *testing.T) {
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

	if _, _, err := decodeEventLogV8Rows(append(bytes.Clone(raw), 0x00), len(rows)); err == nil {
		t.Fatal("expected trailing bytes error")
	}
	if _, _, err := decodeEventLogV8Rows(raw[:len(raw)-1], len(rows)); err == nil {
		t.Fatal("expected truncated row frame error")
	}
	badOffset := append([]eventLogV3Row(nil), rows...)
	badOffset[1].payloadOffset = 999
	if _, err := encodeEventLogV8Rows(badOffset); err == nil {
		t.Fatal("expected non-contiguous payloadOffset encode error")
	}
	badBlock := []eventLogV3Row{{blockID: 5}, {blockID: 4}}
	if _, err := encodeEventLogV8Rows(badBlock); err == nil {
		t.Fatal("expected regressed blockID encode error")
	}
}

func TestEventLogV8RoundTripSavingsFilterBeforeHydrateAndFailClosed(t *testing.T) {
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

	v8Ref, v8IdxRef, err := buildEventLogV8PairFromReaderWorkers(reader, dirV8, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build V8 pair: %v", err)
	}

	ver, err := eventLogSegmentVersionFast(dirV8, v8Ref)
	if err != nil || ver != EventLogSegmentV8Version {
		t.Fatalf("eventLogSegmentVersionFast = %d/%v, want %d", ver, err, EventLogSegmentV8Version)
	}
	if err := CheckEventLogSegment(dirV8, v8Ref); err != nil {
		t.Fatalf("CheckEventLogSegment(V8): %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dirV8, v8IdxRef, []SegmentRef{v8Ref}); err != nil {
		t.Fatalf("verify V3 index against V8: %v", err)
	}
	if err := PublishManifest(dirV8, NewManifest(1, 1, []SegmentRef{v8Ref, v8IdxRef})); err != nil {
		t.Fatal(err)
	}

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
			var want, got8Seg, got8Mgr, got8Pin []EventLog
			for _, row := range rows {
				if row.BlockNum < q.from || row.BlockNum > q.to {
					continue
				}
				if eventLogAddressMatches(q.filter, row.Address) && eventLogTopicsMatch(q.filter.Topics, row.Log.GetTopics()) {
					want = append(want, row)
				}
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
			assertEventLogsEqual(t, got8Seg, want)
			assertEventLogsEqual(t, got8Mgr, want)
			assertEventLogsEqual(t, got8Pin, want)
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

	// 6) Early stop, pre-canceled context, AND mid-batch post-resolve cancellation.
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

func TestCheckEventLogV8SequentialLargeFramesAndCancel(t *testing.T) {
	// 34 frames (> eventLogV3RowCacheSlots=32) exercises the sequential
	// frame-by-frame scratch verifier path in checkEventLogV3SegmentContext.
	const totalRows = 33*eventLogV8RowFrameRows + 17
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x71))
	payloadAddr := eventLogV3PayloadAddress(addr)
	dataTemplate := bytes.Repeat([]byte{0x2a}, 24)
	rows := make([]EventLog, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		var topic0, topic1, txHash common.Hash
		binary.BigEndian.PutUint64(topic0[24:], uint64(i%64))
		binary.BigEndian.PutUint64(topic1[24:], uint64(i%19))
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		topics := [][]byte{topic0[:]}
		if i%3 == 0 {
			topics = append(topics, topic1[:])
		}
		rows = append(rows, EventLog{
			BlockNum:  uint64(i/4 + 1),
			TxIndex:   uint64(i % 4),
			LogIndex:  uint64(i % 4),
			TxHash:    txHash,
			BlockHash: common.Hash{0x44},
			Address:   addr,
			Log: &corepb.TransactionInfo_Log{
				Address: payloadAddr,
				Topics:  topics,
				Data:    dataTemplate,
			},
		})
	}
	fromBlock, toBlock := rows[0].BlockNum, rows[len(rows)-1].BlockNum
	ref, _, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build large V8: %v", err)
	}
	if err := CheckEventLogSegment(dir, ref); err != nil {
		t.Fatalf("CheckEventLogSegment large V8: %v", err)
	}

	// Verify mid-frame cancellation on both pass 1 and pass 2.
	for _, cancelPass := range []int{1, 2} {
		ctx, cancel := context.WithCancel(context.Background())
		prevHook := testOnEventLogV3CheckRowHook
		var lastSeen uint64
		testOnEventLogV3CheckRowHook = func(pass int, row uint64) {
			if pass == cancelPass {
				lastSeen = row
				if row == eventLogV8RowFrameRows+5 {
					cancel()
				}
			}
		}
		err := CheckEventLogSegmentContext(ctx, dir, ref)
		testOnEventLogV3CheckRowHook = prevHook
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("pass %d cancel err = %v, want context.Canceled", cancelPass, err)
		}
		if lastSeen >= eventLogV8RowFrameRows+512 {
			t.Fatalf("pass %d cancel scanned too far: row=%d", cancelPass, lastSeen)
		}
	}

	// Verify row frame corruption in frame 33 (past cache size 32) is caught.
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatal(err)
	}
	lastFrameIdx := seg.v3.rowFrameCount - 1
	frame, err := readEventLogV3FrameAt(seg.file, seg.v3.header.rowDirOffset, lastFrameIdx, seg.v3.rowFrameCount)
	_ = seg.Close()
	if err != nil {
		t.Fatal(err)
	}
	orig, err := os.ReadFile(filepath.Join(dir, ref.Path))
	if err != nil {
		t.Fatal(err)
	}
	corrupt := bytes.Clone(orig)
	corrupt[frame.dataOff] ^= 0xff
	corruptRel := "corrupt-large-frame.seg"
	if err := os.WriteFile(filepath.Join(dir, corruptRel), corrupt, 0o644); err != nil {
		t.Fatal(err)
	}
	bad := ref
	bad.Path = corruptRel
	bad.Checksum = ""
	if err := CheckEventLogSegment(dir, bad); err == nil {
		t.Fatal("expected CheckEventLogSegment to reject corrupted frame 33")
	}
}

func TestEventLogV8CompactionMerge(t *testing.T) {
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

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetEventLogTxHashResolver(newTestEventLogTxHashResolver(allRows))
	var got []EventLog
	if err := mgr.IterateEventLogs(1, 60, EventLogFilter{}, func(row EventLog) (bool, error) {
		got = append(got, row)
		return true, nil
	}); err != nil {
		t.Fatalf("read merged V8: %v", err)
	}
	assertEventLogsEqual(t, got, allRows)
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
	rows, _, _, _, _ := buildRealisticEventLogV6FixtureRows(t, 40)
	fromBlock, toBlock := rows[0].BlockNum, rows[len(rows)-1].BlockNum
	mutReader := &mutatingBlockHashEventReader{rows: rows}
	if _, err := BuildEventLogV8SegmentFromReader(mutReader, t.TempDir(), EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock); err == nil || !strings.Contains(err.Error(), "block dictionary changed") {
		t.Fatalf("expected pass-2 block hash change error, got %v", err)
	}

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
	raw1, _, err := rawdb.ReadBlockRawStrict(chainDB, 1)
	if err != nil {
		t.Fatal(err)
	}
	blk2Key := append([]byte{'b', '-'}, binary.BigEndian.AppendUint64(nil, 2)...)
	if err := mem.Put(blk2Key, raw1); err != nil {
		t.Fatal(err)
	}

	resolver := NewChainDBEventLogTxHashResolver(chainDB)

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

	wrongHash := blk1.Hash()
	wrongHash[31] ^= 0xff
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: wrongHash, TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "block hash mismatch") {
		t.Fatalf("wrong blockHash err = %v, want block hash mismatch", err)
	}

	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 2, BlockHash: blk1.Hash(), TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "block number mismatch") {
		t.Fatalf("wrong blockNum err = %v, want block number mismatch", err)
	}

	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: blk1.Hash(), TxIndices: []uint64{0}},
		{BlockNum: 1, BlockHash: wrongHash, TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "conflicting expected block hashes") {
		t.Fatalf("conflicting blockHash err = %v, want conflicting expected block hashes", err)
	}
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

func TestEventLogV8SecurityAndCompactionAuditRegressions(t *testing.T) {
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

	t.Run("ZeroExpectedBlockHashRejected", func(t *testing.T) {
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

		zeroDir := t.TempDir()
		zeroRows := makeRows(1, 2)
		zeroRows[0].BlockHash = common.Hash{}
		if _, err := BuildEventLogV8SegmentFromReader(eventLogRowsReader{rows: zeroRows}, zeroDir, EventLogSegmentPath(1, 2), 1, 2); err == nil || !strings.Contains(err.Error(), "zero block hash") {
			t.Fatalf("V8 build with zero BlockHash err = %v, want zero block hash", err)
		}

		validRows := makeRows(1, 2)
		v8Valid, err := BuildEventLogV8SegmentFromReader(eventLogRowsReader{rows: validRows}, zeroDir, EventLogSegmentPath(1, 2), 1, 2)
		if err != nil {
			t.Fatal(err)
		}
		rawV8, err := os.ReadFile(filepath.Join(zeroDir, v8Valid.Path))
		if err != nil {
			t.Fatal(err)
		}
		zeroStart := eventLogV3HeaderSize + 8 + 8
		for i := zeroStart; i < zeroStart+common.HashLength; i++ {
			rawV8[i] = 0
		}
		patchedRel := filepath.ToSlash(filepath.Join("log", "event-log-1-2-patched-zero.seg"))
		if err := os.WriteFile(filepath.Join(zeroDir, filepath.FromSlash(patchedRel)), rawV8, 0o444); err != nil {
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

	t.Run("DestructiveV8MergeEnforcesVerifiedMainSourceBindings", func(t *testing.T) {
		dir := t.TempDir()
		s8a, idx8a, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(1, 10)}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8b, idx8b, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(11, 20)}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{s8a, idx8a, s8b, idx8b})); err != nil {
			t.Fatal(err)
		}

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
			MinV5MergeSegments: 2,
		})
		testBeforeEventLogCompactionCleanupHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "changed identity") {
			t.Fatalf("V8+V8 merge with swapped V8 source = (%+v, %v), want changed identity error", res, compErr)
		}
		gotBytes, readErr := os.ReadFile(s8aPath)
		if readErr != nil || !bytes.Equal(gotBytes, swappedBytes) {
			t.Fatalf("swapped V8 source must NOT be deleted (readErr=%v len=%d)", readErr, len(gotBytes))
		}
	})

	t.Run("MergeReaderRejectsMismatchedOpenedFD", func(t *testing.T) {
		dir := t.TempDir()
		s8a, idx8a, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(1, 10)}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8b, idx8b, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(11, 20)}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s8a, idx8a, s8b, idx8b})); err != nil {
			t.Fatal(err)
		}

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
			MinV5MergeSegments: 2,
		})
		testAfterVerifyV8MergeSourcesBeforeBuildHook = prevHook
		if compErr == nil || !strings.Contains(compErr.Error(), "opened fd does not match verified binding") {
			t.Fatalf("multi-segment merge reader fd check = %v, want opened fd mismatch error", compErr)
		}
		if m, mErr := LoadProductionManifest(dir); mErr != nil || m.Generation != 1 {
			t.Fatalf("manifest mutated after fd mismatch: gen=%d err=%v", m.Generation, mErr)
		}

		proofs, err := verifyEventLogSourcesBeforeV8Build(ctx, dir, []SegmentRef{s8a})
		if err != nil {
			t.Fatal(err)
		}
		defer closeEventLogMergeSourceProofs(proofs)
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
			t.Fatalf("single-segment merge reader fd check = %v, want opened fd mismatch error", err)
		}
	})

	t.Run("EmbeddedManagerWrapperAndRebinderFDBinding", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 20)
		s8, idx8, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8.SourceBlockHash = rows[len(rows)-1].BlockHash.Hex()
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s8, idx8})); err != nil {
			t.Fatal(err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		complete := newTestEventLogTxHashResolver(rows)
		mgr.SetEventLogTxHashResolver(complete)

		if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: nil}, 1, 20,
			EventLogBuildOptions{TxHashResolver: complete},
		); err == nil || (!strings.Contains(err.Error(), "nil embedded") && !strings.Contains(err.Error(), "nil wrapped")) {
			t.Fatalf("nil wrapped manager = %v, want nil embedded/wrapped error", err)
		}

		// Plain embedded *Manager wrapper overriding IterateEventLogs is NOT bypassed.
		customWrap := &customIterateEmbeddedWrapper{Manager: mgr}
		if err := iterateEventLogBuildSource(customWrap, 1, 20, true, func(EventLog) (bool, error) {
			return true, nil
		}); err != nil {
			t.Fatalf("customIterateEmbeddedWrapper iterate: %v", err)
		}
		if customWrap.iterateCalls != 1 {
			t.Fatalf("custom IterateEventLogs override was bypassed! calls=%d, want 1", customWrap.iterateCalls)
		}

		// Opt-in rebinder wrapper preserves custom EventLogSourceBlockHash override and enforces FD binding.
		customAnchor := common.BytesToHash([]byte("p8-custom-anchor-hash"))
		s8Path := filepath.Join(dir, filepath.FromSlash(s8.Path))
		origBytes, err := os.ReadFile(s8Path)
		if err != nil {
			t.Fatal(err)
		}
		prevHook := testAfterVerifyV8MergeSourcesBeforeBuildHook
		testAfterVerifyV8MergeSourcesBeforeBuildHook = func(_ string, _ []SegmentRef) {
			tmp := s8Path + ".swap"
			_ = os.WriteFile(tmp, origBytes, 0o644)
			_ = os.Rename(tmp, s8Path)
		}
		_, swapErr := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: mgr, customAnchor: customAnchor}, 1, 20,
			EventLogBuildOptions{TxHashResolver: complete},
		)
		testAfterVerifyV8MergeSourcesBeforeBuildHook = prevHook
		if swapErr == nil || !strings.Contains(swapErr.Error(), "opened fd does not match verified binding") {
			t.Fatalf("rebinder fd swap = %v, want opened fd mismatch error", swapErr)
		}

		res, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(
			&rebindingManagerEventLogReader{Manager: mgr, customAnchor: customAnchor}, 1, 20,
			EventLogBuildOptions{TxHashResolver: complete},
		)
		if err != nil || res == nil || res.Manifest.Generation != 2 {
			t.Fatalf("rebinder clean V8 build = (%+v, %v)", res, err)
		}
		evRefs := eventLogRefs(res.Manifest)
		if len(evRefs) != 1 || evRefs[0].SourceBlockHash != customAnchor.Hex() {
			t.Fatalf("rebinder custom EventLogSourceBlockHash override lost! got %+v, want %s", evRefs, customAnchor.Hex())
		}
	})

	t.Run("TypedNilAndNestedNilManagerWrapperFailClosed", func(t *testing.T) {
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
				t.Fatalf("unwrap(%s) = %v, want nil reader error", name, err)
			}
			if _, _, err := pinEventLogRewriteReader(r); err == nil || !strings.Contains(err.Error(), "nil event-log rewrite reader") {
				t.Fatalf("pin(%s) = %v, want nil reader error", name, err)
			}
			if _, err := NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(r, 1, 10, EventLogBuildOptions{}); err == nil || !strings.Contains(err.Error(), "nil event-log rewrite reader") {
				t.Fatalf("BuildEventLogsFromReader(%s) = %v, want nil reader error", name, err)
			}
		}

		nestedNil := &nestedNilOuterManager{}
		if _, _, _, err := unwrapSnapshotEventLogManager(nestedNil); err == nil || !strings.Contains(err.Error(), "nil embedded") {
			t.Fatalf("unwrap nested nil = %v, want nil embedded error", err)
		}
		if _, _, err := pinEventLogRewriteReader(nestedNil); err == nil || !strings.Contains(err.Error(), "nil embedded") {
			t.Fatalf("pin nested nil = %v, want nil embedded error", err)
		}
	})

	t.Run("InvalidPendingRetiredTrimRefsRejectedBeforeBuildOrPublish", func(t *testing.T) {
		dir := t.TempDir()
		s8a, idx8a, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(1, 10)}, dir, 1, 10, 1)
		if err != nil {
			t.Fatal(err)
		}
		s8b, idx8b, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(11, 20)}, dir, 11, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{s8a, idx8a, s8b, idx8b})); err != nil {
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
			MinV5MergeSegments:     2,
			PendingRetiredTrimRefs: []SegmentRef{badRef},
		})
		if err1 == nil || !strings.Contains(err1.Error(), "non-canonical") {
			t.Fatalf("invalid PendingRetiredTrimRefs = (%+v, %v), want non-canonical path error", res1, err1)
		}
		if res1.Compacted || len(res1.RetryableRetiredTrimRefs) != 0 {
			t.Fatalf("invalid PendingRetiredTrimRefs must not compact or return invalid retry refs: %+v", res1)
		}
		if m, mErr := LoadProductionManifest(dir); mErr != nil || m.Generation != 1 {
			t.Fatalf("manifest mutated on invalid PendingRetiredTrimRefs: gen=%d err=%v", m.Generation, mErr)
		}

		if _, _, err3 := trimUnlinkedEventLogRetiredManifestWithRefsAndRetry(dir, map[string]struct{}{"log/./a.seg": {}}, map[string]SegmentRef{"log/./a.seg": badRef}); err3 == nil || !strings.Contains(err3.Error(), "non-canonical") {
			t.Fatalf("standalone trim invalid path = %v, want non-canonical path error", err3)
		}
	})

	t.Run("AuthenticateFDDirectlyBeforeHeaderParse", func(t *testing.T) {
		dir := t.TempDir()
		s8, _, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(1, 20)}, dir, 1, 20, 1)
		if err != nil {
			t.Fatal(err)
		}
		seg, proof, err := openAuthenticatedEventLogSegment(ctx, dir, s8)
		if err != nil {
			t.Fatalf("valid openAuthenticatedEventLogSegment: %v", err)
		}
		if seg.file != proof.file || seg.header.version != EventLogSegmentV8Version || proof.version != EventLogSegmentV8Version {
			proof.close()
			t.Fatalf("mismatch: sameFile=%v hdrVer=%d proofVer=%d", seg.file == proof.file, seg.header.version, proof.version)
		}
		proof.close()

		abs := filepath.Join(dir, filepath.FromSlash(s8.Path))
		raw, err := os.ReadFile(abs)
		if err != nil {
			t.Fatal(err)
		}
		copy(raw[:8], []byte("BADMAGIC"))
		if err := os.WriteFile(abs, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := openAuthenticatedEventLogSegment(ctx, dir, s8); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupted header must fail on SHA-256 checksum BEFORE header parse, got %v", err)
		}
	})

	t.Run("VerifyEventLogSourcesBeforeV8BuildClosesSourceFDsImmediately", func(t *testing.T) {
		dir := t.TempDir()
		const segCount = 64
		sources := make([]SegmentRef, 0, segCount)
		for i := 0; i < segCount; i++ {
			b := uint64(i + 1)
			s8, _, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: makeRows(b, b)}, dir, b, b, 1)
			if err != nil {
				t.Fatal(err)
			}
			sources = append(sources, s8)
		}
		proofs, err := verifyEventLogSourcesBeforeV8Build(ctx, dir, sources)
		if err != nil {
			t.Fatalf("verifyEventLogSourcesBeforeV8Build 64 segs: %v", err)
		}
		defer closeEventLogMergeSourceProofs(proofs)
		if len(proofs) != segCount {
			t.Fatalf("got %d proofs, want %d", len(proofs), segCount)
		}
		for i, p := range proofs {
			if p.checksum.file != nil {
				t.Fatalf("proof[%d] (%q) leaked open file descriptor across build", i, p.checksum.ref.Path)
			}
			if p.checksum.version != EventLogSegmentV8Version || p.checksum.physPath == "" || p.checksum.openStat == nil {
				t.Fatalf("proof[%d] missing retained binding metadata: %+v", i, p.checksum)
			}
		}
		if err := verifyEventLogMergeSourcesAfterBuild(ctx, proofs); err != nil {
			t.Fatalf("verifyEventLogMergeSourcesAfterBuild intact 64 segs: %v", err)
		}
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
		if err := verifyEventLogMergeSourcesAfterBuild(ctx, proofs); err == nil || !strings.Contains(err.Error(), "replaced or mutated during consumption") {
			t.Fatalf("verifyEventLogMergeSourcesAfterBuild after swap = %v, want replaced/mutated error", err)
		}
	})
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

	b0 := makeBlock(1, 0)               // zero timestamp edge case
	b1 := makeBlock(5, 1735000001234)   // same frame as b0
	b2 := makeBlock(70, 1735000070567)  // frame 1
	b3 := makeBlock(140, 1735000140890) // frame 2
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

func TestEventLogV8DirectAppendAndScratchReuseParity(t *testing.T) {
	unkLog := &corepb.TransactionInfo_Log{Data: []byte{0xde, 0xad, 0xbe, 0xef}}
	unk := protowire.AppendTag(nil, 77, protowire.BytesType)
	unk = protowire.AppendBytes(unk, []byte("extra-unk"))
	unkLog.ProtoReflect().SetUnknown(unk)

	jumboData := bytes.Repeat([]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}, (1<<20)/8)
	// Add pseudo-random tail so compressed size also stays sizable and exercises cap bound.
	rng := rand.New(rand.NewSource(777))
	jumboRandom := make([]byte, 700<<10)
	rng.Read(jumboRandom)

	logs := []*corepb.TransactionInfo_Log{
		nil,
		{},
		{Data: []byte("hello-tron-v8")},
		unkLog,
		{Data: bytes.Repeat([]byte{0x00, 0x01}, 40<<10)},
		{Data: jumboData},
		{Data: jumboRandom},
		{Data: []byte("post-jumbo-row")},
	}

	dir := t.TempDir()
	refFile, err := os.CreateTemp(dir, "ref-*")
	if err != nil {
		t.Fatal(err)
	}
	defer refFile.Close()
	optFile, err := os.CreateTemp(dir, "opt-*")
	if err != nil {
		t.Fatal(err)
	}
	defer optFile.Close()

	wRef := newEventLogV3PayloadWriterWithOptions(refFile, 1, 64<<10, true)
	defer wRef.close()
	wOpt := newEventLogV3PayloadWriterWithOptions(optFile, 1, 64<<10, true)
	defer wOpt.close()

	for i, l := range logs {
		raw, err := encodeEventLogV8Payload(l)
		if err != nil {
			t.Fatalf("encodeEventLogV8Payload[%d]: %v", i, err)
		}
		rf, ro, err := wRef.add(uint64(i), raw)
		if err != nil {
			t.Fatalf("wRef.add[%d]: %v", i, err)
		}
		of, oo, ol, err := wOpt.addEventLogV8(uint64(i), l)
		if err != nil {
			t.Fatalf("wOpt.addEventLogV8[%d]: %v", i, err)
		}
		if rf != of || ro != oo || uint64(len(raw)) != ol {
			t.Fatalf("row %d placement mismatch: got (frame=%d off=%d len=%d), want (frame=%d off=%d len=%d)", i, of, oo, ol, rf, ro, len(raw))
		}
	}
	if err := wRef.flush(uint64(len(logs)) - uint64(wRef.rows)); err != nil {
		t.Fatalf("wRef.flush: %v", err)
	}
	if err := wRef.drain(); err != nil {
		t.Fatalf("wRef.drain: %v", err)
	}
	if err := wOpt.flush(uint64(len(logs)) - uint64(wOpt.rows)); err != nil {
		t.Fatalf("wOpt.flush: %v", err)
	}
	if err := wOpt.drain(); err != nil {
		t.Fatalf("wOpt.drain: %v", err)
	}
	if len(wRef.frames) != len(wOpt.frames) {
		t.Fatalf("frame count mismatch: got %d want %d", len(wOpt.frames), len(wRef.frames))
	}
	for i := range wRef.frames {
		if wRef.frames[i] != wOpt.frames[i] {
			t.Fatalf("frame %d metadata mismatch: got %+v want %+v", i, wOpt.frames[i], wRef.frames[i])
		}
	}
	refBytes, err := os.ReadFile(refFile.Name())
	if err != nil {
		t.Fatal(err)
	}
	optBytes, err := os.ReadFile(optFile.Name())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(refBytes, optBytes) {
		t.Fatalf("serialized payload bytes differ: got %d bytes want %d bytes", len(optBytes), len(refBytes))
	}
	// Verify compScratch was dropped after the 700 KiB incompressible jumbo frame
	// and reallocated cleanly for the small trailing frame.
	maxRetained := max(wOpt.target, eventLogV8PayloadTarget) * 4
	if cap(wOpt.compScratch) > maxRetained {
		t.Fatalf("compScratch retained oversized cap %d > %d", cap(wOpt.compScratch), maxRetained)
	}
}

func TestValidateEventLogV8PayloadParity(t *testing.T) {
	unkLog := &corepb.TransactionInfo_Log{Data: []byte{0xde, 0xad}}
	unk := protowire.AppendTag(nil, 88, protowire.BytesType)
	unk = protowire.AppendBytes(unk, []byte("unk"))
	unkLog.ProtoReflect().SetUnknown(unk)
	pbValid, err := encodeEventLogV8Payload(unkLog)
	if err != nil {
		t.Fatalf("encode unkLog: %v", err)
	}
	pbBadAddrRaw, err := proto.Marshal(&corepb.TransactionInfo_Log{Address: []byte{0x01}})
	if err != nil {
		t.Fatal(err)
	}
	pbBadAddr := append([]byte{eventLogV8PayloadTagProtobuf}, pbBadAddrRaw...)
	pbBadTopicRaw, err := proto.Marshal(&corepb.TransactionInfo_Log{Topics: [][]byte{make([]byte, 32)}})
	if err != nil {
		t.Fatal(err)
	}
	pbBadTopic := append([]byte{eventLogV8PayloadTagProtobuf}, pbBadTopicRaw...)

	cases := []struct {
		name    string
		raw     []byte
		wantErr bool
	}{
		{name: "empty", raw: nil, wantErr: false},
		{name: "raw_valid", raw: []byte{eventLogV8PayloadTagRawData, 0x01, 0x02}, wantErr: false},
		{name: "raw_empty_noncanonical", raw: []byte{eventLogV8PayloadTagRawData}, wantErr: true},
		{name: "proto_valid_unknown", raw: pbValid, wantErr: false},
		{name: "proto_corrupt", raw: []byte{eventLogV8PayloadTagProtobuf, 0xff, 0xff}, wantErr: true},
		{name: "proto_with_address", raw: pbBadAddr, wantErr: true},
		{name: "proto_with_topics", raw: pbBadTopic, wantErr: true},
		{name: "unknown_tag", raw: []byte{0x99, 0x01}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var dst corepb.TransactionInfo_Log
			decErr := decodeEventLogV8Payload(tc.raw, &dst)
			valErr := validateEventLogV8Payload(tc.raw)
			if (decErr != nil) != tc.wantErr {
				t.Fatalf("decodeEventLogV8Payload err = %v, wantErr=%v", decErr, tc.wantErr)
			}
			if (valErr != nil) != tc.wantErr {
				t.Fatalf("validateEventLogV8Payload err = %v, wantErr=%v", valErr, tc.wantErr)
			}
		})
	}

	rawSample := append([]byte{eventLogV8PayloadTagRawData}, bytes.Repeat([]byte{0xab}, 64)...)
	allocs := testing.AllocsPerRun(100, func() {
		if err := validateEventLogV8Payload(rawSample); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("validateEventLogV8Payload raw allocs = %v, want 0", allocs)
	}
}

func TestEventLogV8EmitBatchCallerOwnershipAndMultiBatchParity(t *testing.T) {
	dir := t.TempDir()
	// 5,000 rows (> 2 batches of 2048) with 4,500+ unique topic hashes so topic
	// dictionary blocks exceed parallelTopicPrefetchMinMisses (16 blocks = 4096 keys)
	// and exercise parallel workers>1 prefetch under -race.
	const totalRows = eventLogV8MaterializeBatchSize*2 + 904 // 5000 rows -> 3 batches

	addrA := common.Address{0x41, 0x01, 0x02}
	addrZeroPrefix := common.Address{0x00, 0x09, 0x08} // leading zero -> 19-byte payload address
	topicBase := func(id uint32) common.Hash {
		var h common.Hash
		binary.BigEndian.PutUint32(h[28:32], id)
		h[0] = 0x77
		return h
	}
	sharedTopic0 := topicBase(0xdead0001)

	rows := make([]EventLog, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		blk := uint64(1 + i/4)
		txIdx := uint64(i % 4)
		addr := addrA
		if i%2 == 0 {
			addr = addrZeroPrefix // 2,500 matching lookup rows -> multi-batch lookup!
		}
		var bh, th common.Hash
		binary.BigEndian.PutUint64(bh[24:32], blk)
		bh[0] = 0xb1
		binary.BigEndian.PutUint64(th[24:32], uint64(i+1))
		th[0] = 0x11

		var topics [][]byte
		switch {
		case i%17 == 1:
			// Empty topics on select odd rows (and i==0 still has topics).
			topics = nil
		case i%2 == 0:
			t0 := sharedTopic0
			t1 := topicBase(uint32(10_000 + i)) // unique per row -> 2,500 unique hashes
			t2 := topicBase(uint32(20_000 + i)) // another 2,500 unique hashes (> 4,096 total)
			topics = [][]byte{append([]byte(nil), t0[:]...), append([]byte(nil), t1[:]...), append([]byte(nil), t2[:]...)}
		default:
			t0 := topicBase(uint32(30_000 + i))
			topics = [][]byte{append([]byte(nil), t0[:]...)}
		}
		var data []byte
		switch {
		case i%11 == 0:
			data = nil
		case i%500 == 0:
			data = bytes.Repeat([]byte{byte(i)}, 5000) // > 4096 standalone path
		default:
			data = []byte{byte(i), byte(i >> 8), 0xaa, 0x55}
		}
		logMsg := &corepb.TransactionInfo_Log{
			Address: eventLogV3PayloadAddress(addr),
			Topics:  topics,
			Data:    data,
		}
		// Put unknown-field protobuf rows on EVEN indices so post-mutation verification checks them!
		if i == 12 || i == eventLogV8MaterializeBatchSize+12 {
			unk := protowire.AppendTag(nil, 91, protowire.BytesType)
			unk = protowire.AppendBytes(unk, []byte("unk-batch-row"))
			logMsg.ProtoReflect().SetUnknown(unk)
		}
		rows = append(rows, EventLog{
			BlockNum:  blk,
			TxIndex:   txIdx,
			LogIndex:  0,
			TxHash:    th,
			BlockHash: bh,
			Address:   addr,
			Log:       logMsg,
		})
	}

	reader := eventLogRowsReader{rows: rows}
	maxBlock := rows[len(rows)-1].BlockNum
	ref, err := BuildEventLogV8SegmentFromReader(reader, dir, "", 1, maxBlock)
	if err != nil {
		t.Fatalf("BuildEventLogV8SegmentFromReader: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	defer seg.Close()
	if seg.v3.topicCount < 4096 {
		t.Fatalf("expected >= 4096 distinct topics to trigger parallel prefetch, got %d", seg.v3.topicCount)
	}
	resolver := newTestEventLogTxHashResolver(rows)

	// 1. Cold-cache full scan across all 3 batches (exercises parallel workers>1 topic prefetch):
	// retain all emitted rows, then mutate & append on odd rows and verify even rows untouched.
	got := make([]EventLog, 0, totalRows)
	if err := seg.iterateEventLogV8FullScan(context.Background(), 1, maxBlock, EventLogFilter{}, resolver, false, func(ev EventLog) (bool, error) {
		got = append(got, ev)
		return true, nil
	}); err != nil {
		t.Fatalf("iterateEventLogV8FullScan (cold): %v", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("full scan count = %d, want %d", len(got), len(rows))
	}
	for i := 1; i < len(got); i += 2 {
		if len(got[i].Log.Data) > 0 {
			got[i].Log.Data[0] ^= 0xff
		}
		got[i].Log.Data = append(got[i].Log.Data, 0x99)
		if len(got[i].Log.Address) > 0 {
			got[i].Log.Address[0] ^= 0xff
		}
		got[i].Log.Address = append(got[i].Log.Address, 0x88)
		for ti := range got[i].Log.Topics {
			got[i].Log.Topics[ti][0] ^= 0xff
			got[i].Log.Topics[ti] = append(got[i].Log.Topics[ti], 0x77)
		}
		got[i].Log.Topics = append(got[i].Log.Topics, []byte{0x66})
	}
	for i := 0; i < len(got); i += 2 {
		want := rows[i]
		g := got[i]
		if g.BlockNum != want.BlockNum || g.TxIndex != want.TxIndex || g.LogIndex != want.LogIndex || g.TxHash != want.TxHash || g.BlockHash != want.BlockHash || g.Address != want.Address {
			t.Fatalf("row %d header mismatch: got %+v want %+v", i, g, want)
		}
		if !proto.Equal(g.Log, want.Log) {
			t.Fatalf("row %d protobuf corrupted or mismatched", i)
		}
		if !bytes.Equal(g.Log.ProtoReflect().GetUnknown(), want.Log.ProtoReflect().GetUnknown()) {
			t.Fatalf("row %d unknown fields mismatch", i)
		}
	}

	// 2. Warm-cache internal streaming compaction path (allowOmittedTxHash=true, 64-row sub-chunks).
	gotOmitted := 0
	if err := seg.iterateEventLogV8FullScan(context.Background(), 1, maxBlock, EventLogFilter{}, nil, true, func(ev EventLog) (bool, error) {
		want := rows[gotOmitted]
		if ev.TxHash != (common.Hash{}) || ev.BlockNum != want.BlockNum || ev.Address != want.Address || !proto.Equal(ev.Log, want.Log) {
			t.Fatalf("omitted-txHash row %d mismatch", gotOmitted)
		}
		gotOmitted++
		return true, nil
	}); err != nil {
		t.Fatalf("iterateEventLogV8FullScan (allowOmittedTxHash): %v", err)
	}
	if gotOmitted != len(rows) {
		t.Fatalf("omitted-txHash count = %d, want %d", gotOmitted, len(rows))
	}

	// 3. Multi-batch lookup path (2,500 matching rows -> 2 batches) on fresh cold segment and warm cache.
	filter := EventLogFilter{
		Addresses: []common.Address{addrZeroPrefix},
		Topics:    [][]common.Hash{{sharedTopic0}},
	}
	var wantFiltered []EventLog
	for _, r := range rows {
		if eventLogAddressMatches(filter, r.Address) && eventLogTopicsMatch(filter.Topics, r.Log.GetTopics()) {
			wantFiltered = append(wantFiltered, r)
		}
	}
	if len(wantFiltered) <= eventLogV8MaterializeBatchSize {
		t.Fatalf("expected multi-batch lookup (> %d rows), got %d", eventLogV8MaterializeBatchSize, len(wantFiltered))
	}
	segLookup, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("reopen for cold lookup: %v", err)
	}
	defer segLookup.Close()
	for pass := 0; pass < 2; pass++ {
		var gotFiltered []EventLog
		used, err := segLookup.iterateEventLogV8ByLookup(context.Background(), 1, maxBlock, filter, resolver, false, func(ev EventLog) (bool, error) {
			gotFiltered = append(gotFiltered, ev)
			return true, nil
		})
		if err != nil || !used {
			t.Fatalf("pass %d iterateEventLogV8ByLookup: used=%v err=%v", pass, used, err)
		}
		if len(gotFiltered) != len(wantFiltered) {
			t.Fatalf("pass %d lookup count = %d, want %d", pass, len(gotFiltered), len(wantFiltered))
		}
		for i := range wantFiltered {
			if !proto.Equal(gotFiltered[i].Log, wantFiltered[i].Log) || gotFiltered[i].TxHash != wantFiltered[i].TxHash {
				t.Fatalf("pass %d lookup row %d mismatch", pass, i)
			}
		}
	}
}

func TestEventLogV8FullScanOmittedTxHashExactFitArenaAndRowScratch(t *testing.T) {
	dir := t.TempDir()
	const totalRows = 10000 // spans multiple 4,096-row frames and 150+ 64-row sub-chunks
	addr := common.BytesToAddress([]byte{0x41, 0xaa, 0xbb, 0xcc, 0xdd})
	topic0 := common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
	rows := make([]EventLog, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		data := make([]byte, 32)
		data[31] = byte(i)
		data[30] = byte(i >> 8)
		if i%37 == 0 {
			data = nil // empty payload edge case
		} else if i%503 == 0 {
			// > maxArenaPayload (4096B) direct-alloc edge case
			data = bytes.Repeat([]byte{byte(i)}, 5000)
		}
		var t1 common.Hash
		t1[31] = byte(i % 19)
		blkNum := uint64(1 + i/5)
		logMsg := &corepb.TransactionInfo_Log{
			Address: addr[1:],
			Topics:  [][]byte{topic0[:], t1[:]},
			Data:    data,
		}
		if i%509 == 0 {
			// Fallback protobuf payload (unknown field forces eventLogV8PayloadTagProtobuf)
			unknown := protowire.AppendTag(nil, 9, protowire.VarintType)
			unknown = protowire.AppendVarint(unknown, uint64(i+1))
			logMsg.ProtoReflect().SetUnknown(unknown)
		}
		rows = append(rows, EventLog{
			BlockNum:  blkNum,
			TxIndex:   uint64(i % 5),
			LogIndex:  0,
			BlockHash: common.Hash{0: 0x01, 30: byte(blkNum >> 8), 31: byte(blkNum)},
			Address:   addr,
			Log:       logMsg,
		})
	}
	maxBlock := rows[len(rows)-1].BlockNum
	ref, err := BuildEventLogV8SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "", 1, maxBlock)
	if err != nil {
		t.Fatalf("BuildEventLogV8SegmentFromReader: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	defer seg.Close()

	// Verify exact parity AND verify streaming compaction does not over-allocate
	// 64 KiB per 64-row sub-chunk (old path allocated ~64 KiB * 40 = 2.5+ MiB
	// just in decodeEventLogV8PayloadWithArena for 80 KiB of actual log data).
	var got []EventLog
	if err := seg.iterateEventLogV8FullScan(context.Background(), 1, maxBlock, EventLogFilter{}, nil, true, func(ev EventLog) (bool, error) {
		got = append(got, ev)
		return true, nil
	}); err != nil {
		t.Fatalf("iterateEventLogV8FullScan: %v", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("got %d rows, want %d", len(got), len(rows))
	}
	// Mutate even rows (Data, Address, and Topics) to confirm zero aliasing
	// between emitted EventLog slices across all sub-chunks and frames.
	for i := 0; i < len(got); i += 2 {
		if len(got[i].Log.Data) > 0 {
			got[i].Log.Data[0] ^= 0xff
		}
		got[i].Log.Data = append(got[i].Log.Data, 0x99)
		if len(got[i].Log.Address) > 0 {
			got[i].Log.Address[0] ^= 0xff
		}
		got[i].Log.Address = append(got[i].Log.Address, 0x88)
		for ti := range got[i].Log.Topics {
			got[i].Log.Topics[ti][0] ^= 0xff
			got[i].Log.Topics[ti] = append(got[i].Log.Topics[ti], 0x77)
		}
		got[i].Log.Topics = append(got[i].Log.Topics, []byte{0x66})
	}
	for i := 1; i < len(got); i += 2 {
		if !proto.Equal(got[i].Log, rows[i].Log) {
			t.Fatalf("odd row %d mutated by adjacent even row", i)
		}
		if !bytes.Equal(got[i].Log.ProtoReflect().GetUnknown(), rows[i].Log.ProtoReflect().GetUnknown()) {
			t.Fatalf("odd row %d unknown fields mutated", i)
		}
	}

	// Verify mid-frame start/end range spanning across frame boundary [block 800..1250]
	// and early callback termination (false, nil).
	var midGot []EventLog
	if err := seg.iterateEventLogV8FullScan(context.Background(), 800, 1250, EventLogFilter{}, nil, true, func(ev EventLog) (bool, error) {
		midGot = append(midGot, ev)
		return true, nil
	}); err != nil {
		t.Fatalf("mid-frame full scan: %v", err)
	}
	wantMid := 0
	for _, r := range rows {
		if r.BlockNum >= 800 && r.BlockNum <= 1250 {
			if !proto.Equal(midGot[wantMid].Log, r.Log) || midGot[wantMid].BlockNum != r.BlockNum {
				t.Fatalf("mid-frame row %d mismatch", wantMid)
			}
			wantMid++
		}
	}
	if len(midGot) != wantMid {
		t.Fatalf("mid-frame count = %d, want %d", len(midGot), wantMid)
	}
	earlyCount := 0
	if err := seg.iterateEventLogV8FullScan(context.Background(), 800, 1250, EventLogFilter{}, nil, true, func(ev EventLog) (bool, error) {
		earlyCount++
		return earlyCount < 17, nil
	}); err != nil || earlyCount != 17 {
		t.Fatalf("early stop = (count=%d, err=%v), want (17, nil)", earlyCount, err)
	}

	// Measure total bytes allocated for one full omitted-txHash scan across
	// multiple row frames on warm payload cache. With exact-fit subDataBytes +
	// reusable row-frame scratch, total allocated bytes per row must stay well
	// under 550 B/row (vs >1,400 B/row with 64 KiB/sub-chunk over-allocation).
	var ms0, ms1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms0)
	count := 0
	if err := seg.iterateEventLogV8FullScan(context.Background(), 1, maxBlock, EventLogFilter{}, nil, true, func(ev EventLog) (bool, error) {
		count++
		return true, nil
	}); err != nil {
		t.Fatalf("alloc pass: %v", err)
	}
	if count != len(rows) {
		t.Fatalf("alloc pass count=%d want=%d", count, len(rows))
	}
	runtime.ReadMemStats(&ms1)
	bytesPerRow := float64(ms1.TotalAlloc-ms0.TotalAlloc) / float64(len(rows))
	t.Logf("omitted-txHash full scan allocated %.1f B/row across %d rows", bytesPerRow, len(rows))
	if bytesPerRow > 550 {
		t.Fatalf("omitted-txHash full scan allocated %.1f B/row, want <= 550 B/row", bytesPerRow)
	}
}
