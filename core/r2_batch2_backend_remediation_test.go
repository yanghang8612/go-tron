package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/version"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func batch2Check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func batch2UnknownTx(t *testing.T) *types.Transaction {
	pb := testTransferTransactionForBackend(t, testInsertAddr(1), testInsertAddr(2)).Proto()
	pb.RawData.ProtoReflect().SetUnknown([]byte{0xf8, 1, 1, 0xf0, 1, 2})
	tx := types.NewTransactionFromPB(pb)
	if tx.Hash() == types.CanonicalJavaTransactionHash(tx) {
		t.Fatal("fixture needs a distinct wire hash")
	}
	return tx
}

func TestR2Batch2CanonicalIDs(t *testing.T) {
	bc, closeChain := newTestBlockchain(t)
	defer closeChain()
	pool := txpool.New()
	b := NewTronBackend(bc, pool)
	tx := batch2UnknownTx(t)
	batch2Check(t, pool.Add(tx))
	id, wire := types.CanonicalJavaTransactionHash(tx), tx.Hash()
	ids, err := b.GetPendingTransactionIDs()
	batch2Check(t, err)
	if len(ids) != 1 || ids[0] != id.Hex() {
		t.Fatal(ids)
	}
	got, err := b.GetTransactionFromPending(ids[0])
	batch2Check(t, err)
	if types.NewTransactionFromPB(got).Hash() != id {
		t.Fatal("pending response not normalized")
	}
	for _, bad := range []string{wire.Hex(), ids[0][:63], ids[0] + "00", "0x" + ids[0], "z" + ids[0][1:]} {
		if _, err := b.GetTransactionFromPending(bad); err == nil {
			t.Fatal("accepted invalid id", bad)
		}
	}
	blk := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1}}, Transactions: []*corepb.Transaction{tx.Proto()}})
	batch2Check(t, rawdb.WriteBlock(bc.db, blk))
	batch2Check(t, rawdb.WriteTransactionIndices(bc.db, blk.Transactions(), 1))
	if _, found, err := b.GetTransactionBlockNumByID(id); err != nil || found {
		t.Fatalf("future tx %v/%v", found, err)
	}
	bc.currentBlock.Store(blk)
	if _, found, err := b.GetTransactionBlockNumByID(wire); err != nil || found {
		t.Fatalf("wire alias %v/%v", found, err)
	}
	if n, found, err := b.GetTransactionBlockNumByID(id); err != nil || !found || n != 1 {
		t.Fatalf("canonical %d/%v/%v", n, found, err)
	}
	trace := &contractpb.BlockBalanceTrace{BlockIdentifier: blockBalanceIdentifier(blk), TransactionBalanceTrace: []*contractpb.TransactionBalanceTrace{{TransactionIdentifier: wire.Bytes()}}}
	batch2Check(t, rawdb.WriteBlockBalanceTrace(bc.db, 1, trace))
	result, err := b.GetBlockBalanceTrace(blockBalanceIdentifier(blk))
	batch2Check(t, err)
	if !bytes.Equal(result.TransactionBalanceTrace[0].TransactionIdentifier, id[:]) {
		t.Fatal(result)
	}
	batch2Check(t, rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageChainBlockExpiry, 2, tcommon.Hash{2}))
	if _, ok, err := b.GetTransactionBlockNumByID(id); err != nil || ok {
		t.Fatalf("expired alias %v/%v", ok, err)
	}
}

func TestR2Batch2StableLookups(t *testing.T) {
	bc, closeChain := newTestBlockchain(t)
	defer closeChain()
	b := NewTronBackend(bc, nil)
	head := bc.CurrentBlock()
	blk, info := testBackendLogBlock(1, nil)
	hash := blk.Transactions()[0].Hash()
	batch2Check(t, rawdb.WriteBlock(bc.db, blk))
	batch2Check(t, rawdb.WriteTransactionInfosByBlock(bc.db, 1, []*corepb.TransactionInfo{info}))
	bc.beginHeadStateTransition()
	bc.forkSwitching.Store(true)
	bc.currentBlock.Store(blk)
	done := make(chan bool, 1)
	go func() {
		_, err := b.GetBlockByNumber(1)
		done <- isNotFoundError(err) && b.CurrentBlock() == head && b.BlockNumber() == 0
	}()
	select {
	case <-done:
		bc.forkSwitching.Store(false)
		bc.endHeadStateTransition()
		t.Fatal("read provisional head")
	case <-time.After(10 * time.Millisecond):
	}
	bc.currentBlock.Store(head)
	bc.forkSwitching.Store(false)
	bc.endHeadStateTransition()
	if !<-done {
		t.Fatal("did not observe restored branch")
	}
	bc.currentBlock.Store(blk)
	for _, lookup := range []func() bool{
		func() bool { tx, err := b.GetTransactionByID(hash); return err == nil && tx != nil },
		func() bool { info, err := b.GetTransactionInfoByID(hash); return err == nil && info != nil },
		func() bool { n, ok, err := b.GetTransactionBlockNumByID(hash); return err == nil && ok && n == 1 },
		func() bool {
			info, tx, _, _, _, err := b.GetTransactionReceiptData(hash)
			return err == nil && info != nil && tx != nil
		},
	} {
		bc.setUnfrozenTxIndex(NewUnfrozenTxIndex(0))
		calls := 0
		b.beforePendingTxLookupHook = func() {
			calls++
			if calls == 1 {
				bc.setUnfrozenTxIndex(NewUnfrozenTxIndex(0))
			}
			if calls == 2 {
				bc.loadUnfrozenTxIndex().AddBlock(1, blk.Transactions())
			}
		}
		if !lookup() || calls < 2 {
			t.Fatalf("full lookup was not repeated, attempts=%d", calls)
		}
	}
	batch2Check(t, rawdb.DeleteTransactionInfosByBlock(bc.db, 1))
	calls := 0
	b.beforePendingTxLookupHook = func() {
		calls++
		if calls == 2 {
			batch2Check(t, rawdb.WriteTransactionInfosByBlock(bc.db, 1, []*corepb.TransactionInfo{info}))
		}
	}
	if got, err := b.GetTransactionInfoByID(hash); err != nil || got == nil || calls != 2 {
		t.Fatalf("transient missing receipt: %v, %v, attempts=%d", got, err, calls)
	}
	b.beforePendingTxLookupHook = nil
	batch2Check(t, rawdb.DeleteBlockBody(bc.db, 1))
	for _, legacy := range []bool{false, true} {
		if legacy {
			bc.setUnfrozenTxIndex(nil)
			bc.pendingTxIndex.AddBlock(1, blk.Transactions())
		}
		if _, err := b.GetTransactionByID(hash); !errors.Is(err, errIndexedBlockMissing) {
			t.Fatalf("missing block (legacy=%v): %v", legacy, err)
		}
		if _, _, _, _, _, err := b.GetTransactionReceiptData(hash); !errors.Is(err, errIndexedBlockMissing) {
			t.Fatalf("missing receipt body: %v", err)
		}
	}
}

func TestR2Batch2ReceiptBranchChange(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	defer db.Close()
	kv := &auditInterceptKV{Database: db}
	blk, info := testBackendLogBlock(1, nil)
	batch2Check(t, rawdb.WriteBlock(db, blk))
	batch2Check(t, rawdb.WriteTransactionInfosByBlock(db, 1, []*corepb.TransactionInfo{info}))
	bc := &BlockChain{db: kv, chaindb: rawdb.NewChainDB(kv, rawdb.NoopAncient{})}
	bc.currentBlock.Store(blk)
	bc.setUnfrozenTxIndex(NewUnfrozenTxIndex(0))
	bc.loadUnfrozenTxIndex().AddBlock(1, blk.Transactions())
	other := makeSignedBlockForAuditTest(t, 1, 6000, tcommon.Hash{}, testProcessorAddr(2))
	data, err := other.Marshal()
	batch2Check(t, err)
	reads := 0
	kv.onGetValue = func(_ []byte, family rawdb.PhysicalKeyFamily) ([]byte, bool, error) {
		if family == rawdb.PhysicalKeyFamilyBlockBody {
			reads++
			if reads == 2 {
				return data, true, nil
			}
		}
		return nil, false, nil
	}
	attempts := 0
	b := &TronBackend{chain: bc, beforePendingTxLookupHook: func() { attempts++ }}
	if got, err := b.GetTransactionInfoByID(blk.Transactions()[0].Hash()); err != nil || got == nil || attempts != 2 {
		t.Fatalf("receipt branch change: %v, %v, attempts=%d", got, err, attempts)
	}
}

func TestR2Batch2BalanceFloors(t *testing.T) {
	for _, history := range []bool{false, true} {
		cfg := cloneMainnetChainConfig()
		cfg.HistoryEnabled = history
		b, owner := newContractAuditChain(t, cfg, nil, nil)
		genesis := b.CurrentBlock()
		trace, err := b.GetBlockBalanceTrace(blockBalanceIdentifier(genesis))
		batch2Check(t, err)
		if len(trace.GetTransactionBalanceTrace()) != 1 || trace.TransactionBalanceTrace[0].Operation[0].Amount != 100_000_000_000 {
			t.Fatal(trace)
		}
		blk := makeSignedBlockForAuditTest(t, 1, 3000, genesis.Hash(), testProcessorAddr(2))
		batch2Check(t, b.chain.InsertBlock(blk))
		req := &contractpb.AccountBalanceRequest{BlockIdentifier: blockBalanceIdentifier(blk), AccountIdentifier: &contractpb.AccountIdentifier{Address: owner.Bytes()}}
		resp, err := b.GetAccountBalanceTrace(req)
		batch2Check(t, err)
		if resp.Balance != 100_000_000_000 || !proto.Equal(resp.BlockIdentifier, blockBalanceIdentifier(genesis)) {
			t.Fatal(resp)
		}
		blk2 := makeSignedBlockForAuditTest(t, 2, 6000, blk.Hash(), testProcessorAddr(2))
		batch2Check(t, b.chain.InsertBlock(blk2))
		req.BlockIdentifier = blockBalanceIdentifier(blk2)
		batch2Check(t, rawdb.WriteAccountTrace(b.chain.db, owner.Bytes(), 0, 1))
		batch2Check(t, rawdb.WriteStageProgressWithHash(b.chain.db, rawdb.StageChainBlockExpiry, 2, blk2.Hash()))
		resp, err = b.GetAccountBalanceTrace(req)
		if history {
			batch2Check(t, err)
			if resp.Balance != 100_000_000_000 || resp.BlockIdentifier.Number != 2 {
				t.Fatal(resp)
			}
		} else if !errors.Is(err, ErrBlockHistoryPruned) {
			t.Fatalf("untrusted genesis floor %v %v", resp, err)
		}
		cold := newBalanceTraceBackfillColdTraceReader()
		cold.putAccountTrace(owner.Bytes(), 1, 73)
		b.chain.ChainDB().SetBalanceTraceReader(cold)
		batch2Check(t, rawdb.DeleteBlockBody(b.chain.db, 1))
		resp, err = b.GetAccountBalanceTrace(req)
		batch2Check(t, err)
		if resp.Balance != 73 || !proto.Equal(resp.BlockIdentifier, blockBalanceIdentifier(blk)) {
			t.Fatalf("ring-only identifier: %v", resp)
		}
		cold.putBlockTrace(1, &contractpb.BlockBalanceTrace{BlockIdentifier: blockBalanceIdentifier(blk)})
		batch2Check(t, rawdb.DeleteBlockNumberHash(b.chain.db, 1))
		resp, err = b.GetAccountBalanceTrace(req)
		batch2Check(t, err)
		if resp.Balance != 73 || !proto.Equal(resp.BlockIdentifier, blockBalanceIdentifier(blk)) {
			t.Fatal(resp)
		}
	}
}

type batch2ColdCalls struct {
	rawdb.CallTraceColdReader
	start, end uint64
}

func (c batch2ColdCalls) CallTraceColdCoverage() (uint64, uint64, bool, error) {
	return c.start, c.end, true, nil
}
func (c batch2ColdCalls) FindColdContractCreation(context.Context, tcommon.AccountID) (rawdb.CallTraceHit, bool, error) {
	return rawdb.CallTraceHit{BlockNum: c.start}, true, nil
}

func TestR2Batch2CallTraceBounds(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	cfg := cloneMainnetChainConfig()
	j, err := archivejournal.OpenMemory(archivejournal.Config{StateEnabled: true})
	batch2Check(t, err)
	defer j.Close()
	bc := &BlockChain{db: db, chaindb: rawdb.NewChainDB(db, rawdb.NoopAncient{}), buffer: blockbuffer.New(db), config: cfg, archiveJournal: j}
	bc.buffer.SetArchiveJournal(j)
	head, _ := testBackendLogBlock(8, nil)
	bc.currentBlock.Store(head)
	b := &TronBackend{chain: bc}
	batch2Check(t, rawdb.WriteCallTraceHotCoverage(db, rawdb.CallTraceHotCoverageMeta{FromBlock: 1}))
	batch2Check(t, rawdb.WriteStageProgress(db, rawdb.StageCallTraceIndex, 2))
	if snap, _, _, release := b.pinCallTraceJournalSnapshot(); snap != nil {
		release()
		t.Fatal("state-only journal masked Pebble")
	}
	if _, err := b.validateCallTraceQueryRange(1, 2); err != nil {
		t.Fatal(err)
	}
	var gap *CallTraceCoverageIncompleteError
	if _, err := b.validateCallTraceQueryRange(1, 8); !errors.As(err, &gap) || gap.ErrorCode() != -32012 {
		t.Fatalf("uncaptured tail %v", err)
	}
	bc.chaindb.SetCallTraceColdReader(batch2ColdCalls{start: 5, end: 8})
	if _, err := b.validateCallTraceQueryRange(1, 8); !errors.Is(err, ErrCallTraceCoverageGap) {
		t.Fatalf("reverse gap %v", err)
	}
	if _, err := b.validateCallTraceQueryRange(5, 8); err != nil {
		t.Fatal(err)
	}
	cfg.CallTracesEnabled = true
	batch2Check(t, rawdb.WriteStageProgress(db, rawdb.StageCallTraceIndex, 0))
	addr := tcommon.AccountID{1}
	batch2Check(t, rawdb.WriteCallTraceBlock(db, &rawdb.CallTraceBlockRecord{BlockNum: 1, TxCount: 1, Entries: []rawdb.CallTraceBlockEntry{{Addr: addr, Role: rawdb.CallTraceRoleCreate}}}))
	hit, found, available, err := b.FindContractCreation(context.Background(), addr)
	if err != nil || !found || !available || hit.BlockNum != 1 {
		t.Fatalf("hot prefix %v/%v/%v/%v", hit, found, available, err)
	}
}

func TestR2Batch2JournalAndStages(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	cfg := cloneMainnetChainConfig()
	cfg.CallTracesEnabled = true
	j, err := archivejournal.OpenMemory(archivejournal.Config{StateEnabled: true, CallTracesEnabled: true})
	batch2Check(t, err)
	defer j.Close()
	bc := &BlockChain{db: db, chaindb: rawdb.NewChainDB(db, rawdb.NoopAncient{}), buffer: blockbuffer.New(db), config: cfg, archiveJournal: j}
	bc.buffer.SetArchiveJournal(j)
	b := &TronBackend{chain: bc}
	head, _ := testBackendLogBlock(3, nil)
	bc.currentBlock.Store(head)
	for _, n := range []uint64{1, 3} {
		hash := tcommon.Hash{byte(n)}
		sf, err := archivejournal.EncodeStateBlockFrame(&rawdb.StateTxRange{BlockNum: n, BlockHash: hash, BeginTxNum: 2 * n, EndTxNum: 2*n + 1}, nil)
		batch2Check(t, err)
		rec := &rawdb.CallTraceBlockRecord{BlockNum: n}
		cf, err := archivejournal.EncodeCallTraceBlockFrame(rec, hash, 2*n)
		batch2Check(t, err)
		if n == 1 {
			batch2Check(t, j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: n, StateFrame: sf, CallTraceFrame: cf}}))
			batch2Check(t, j.Sync())
			batch2Check(t, j.PublishAppended())
		} else {
			bc.buffer.BeginBlock(hash, n)
			batch2Check(t, bc.buffer.SetActiveHistoryData(&blockbuffer.LayerHistoryData{BlockNum: n, BlockHash: hash, StateFrame: sf, CallTraceFrame: cf, CallTraceRec: rec}))
			bc.buffer.CommitBlock()
		}
		for _, stage := range []rawdb.StageID{rawdb.StageSnapshotEventLogBuild, rawdb.StageSnapshotChainLookupPrune, rawdb.StageSnapshotSectionBloomPrune, rawdb.StageSnapshotBalanceTracePrune} {
			batch2Check(t, rawdb.WriteStageProgressWithHash(db, stage, n, hash))
			got, details := b.stageStatusCanonicalHash(stage, rawdb.StageProgress{BlockNum: n})
			if got != hash || len(details) != 0 {
				t.Fatalf("%s block %d %x %v", stage, n, got, details)
			}
		}
	}
	if _, err := b.validateCallTraceQueryRange(1, 3); !errors.Is(err, ErrCallTraceCoverageGap) {
		t.Fatalf("journal gap %v", err)
	}
	status, err := b.StageStatus()
	batch2Check(t, err)
	count := 0
	for _, row := range status.Stages {
		if row.Present {
			count++
			if row.Verified != "canonical" {
				t.Fatal(row)
			}
		}
	}
	if count != 4 {
		t.Fatal(count)
	}
	batch2Check(t, rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, 3, tcommon.Hash{3}))
	v, _, _ := b.stageStatusVerification(rawdb.StageSnapshotEventLogBuild, rawdb.StageProgress{BlockNum: 2, HasBlockHash: true, BlockHash: tcommon.Hash{2}}, db)
	if v != "canonical" {
		t.Fatal(v)
	}
}

func TestR2Batch2CommittedHeadAndGuards(t *testing.T) {
	bc, closeChain := newTestBlockchain(t)
	defer closeChain()
	b := NewTronBackend(bc, nil)
	if b.PendingTransactionCount() != 0 || b.BroadcastTransaction(nil) == nil {
		t.Fatal("nil pool")
	}
	if _, err := b.GetTransactionFromPending(strings.Repeat("0", 64)); err == nil {
		t.Fatal("nil pool lookup")
	}
	_, err := b.GetTransactionListFromPending()
	batch2Check(t, err)
	_, err = b.GetPendingTransactionIDs()
	batch2Check(t, err)
	id := tcommon.Hash{0xff}
	batch2Check(t, rawdb.WriteTransactionInfo(bc.db, id[:], &corepb.TransactionInfo{Id: id[:], BlockNumber: -1}))
	if _, err := b.GetTransactionInfo(id); err == nil {
		t.Fatal("negative receipt accepted")
	}
	b.recentLogBloom.record(1, id, true, nil)
	b.solidifiedHeaders.put(0, 0, bc.CurrentBlock())
	if bc.resetArchive == nil {
		t.Fatal("rewind invalidator not installed")
	}
	bc.resetArchive()
	if _, ok := b.solidifiedHeaders.get(0, 0); ok || b.recentLogBloom.hasBlock(1) {
		t.Fatal("stale archive caches")
	}
	rawdb.WriteTotalTransactionCount(bc.db, 17)
	bc.buffer.BeginBlock(id, 1)
	rawdb.WriteTotalTransactionCount(bc.buffer, 99)
	n, err := b.TotalTransaction()
	bc.buffer.DiscardActive()
	if err != nil || n != 17 {
		t.Fatalf("inflight count %d/%v", n, err)
	}
	failure := errors.New("commit stopped")
	bc.commitErr.Store(&failure)
	if _, err := b.TotalTransaction(); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if _, err := b.BuildContractTransaction(corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{}, 0); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	bc.commitErr.Store(nil)
	head := bc.CurrentBlock()
	bc.currentBlock.Store(nil)
	defer bc.currentBlock.Store(head)
	if b.BlockNumber() != 0 || b.GetNodeInfo().CurrentBlock != 0 || b.ValidateTransaction(testTransferTransactionForBackend(t, testInsertAddr(1), testInsertAddr(2))) == nil {
		t.Fatal("missing head")
	}
}

func TestR2Batch2ExpiryDuringScan(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	defer db.Close()
	kv := &auditInterceptKV{Database: db}
	blk, info := testBackendLogBlock(1, &corepb.TransactionInfo_Log{Address: []byte{1}})
	batch2Check(t, rawdb.WriteBlock(db, blk))
	batch2Check(t, rawdb.WriteTransactionInfosByBlock(db, 1, []*corepb.TransactionInfo{info}))
	bc := &BlockChain{db: kv, chaindb: rawdb.NewChainDB(kv, rawdb.NoopAncient{})}
	bc.currentBlock.Store(blk)
	b := &TronBackend{chain: bc}
	var advanced atomic.Bool
	kv.onGet = func(_ []byte, family rawdb.PhysicalKeyFamily) error {
		if family == rawdb.PhysicalKeyFamilyBlockBody && advanced.CompareAndSwap(false, true) {
			return rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, 2, tcommon.Hash{2})
		}
		return nil
	}
	one := uint64(1)
	logs, err := b.GetLogsContext(context.Background(), jsonrpc.LogFilter{FromBlock: &one, ToBlock: &one})
	if !advanced.Load() || !errors.Is(err, ErrBlockHistoryPruned) || logs != nil {
		t.Fatalf("truncated scan %v/%v", logs, err)
	}
	batch2Check(t, rawdb.DeleteBlockBody(db, 1))
	if _, err := b.scanHotLogsAtBlockContext(context.Background(), 1, 0, nil, jsonrpc.LogFilter{}); !errors.Is(err, ErrBlockHistoryPruned) {
		t.Fatal(err)
	}
}

func TestR2Batch2Broadcast(t *testing.T) {
	key, err := crypto.GenerateKey()
	batch2Check(t, err)
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	to := testInsertAddr(2)
	db := &auditInterceptKV{Database: ethrawdb.NewMemoryDatabase()}
	defer db.Close()
	cfg := cloneMainnetChainConfig()
	_, hash, err := SetupGenesisBlock(db, &params.Genesis{Config: cfg, Accounts: []params.GenesisAccount{{Address: owner, Balance: 1_000_000_000}}, DynamicProperties: map[string]int64{"allow_proto_filter_num": 1}})
	batch2Check(t, err)
	sdb := state.NewDatabase(db)
	seed, err := state.New(rawdb.ReadGenesisStateRoot(db), sdb)
	batch2Check(t, err)
	voteKey := rawdb.ForkStatsStateKey(27)
	batch2Check(t, seed.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemForkVote, voteKey, []byte{1}))
	root, err := commitGenesisFixture(t, db, seed)
	batch2Check(t, err)
	rawdb.WriteGenesisStateRoot(db, root)
	rawdb.WriteBlockStateRoot(db, hash, root)
	bc, err := NewBlockChain(db, sdb, cfg)
	batch2Check(t, err)
	defer bc.Close()
	b := NewTronBackend(bc, txpool.New())
	head := bc.CurrentBlock()
	batch2Check(t, rawdb.WriteTaposRef(db, 0, head.Hash()))
	makeTx := func(amount int64) *types.Transaction {
		return makeSignedTransferTxForCompat(t, key, to, amount, head, 60_000, nil)
	}
	invalid := makeTx(-1)
	// Admission must distinguish unavailable fork votes or TAPOS storage
	// from a disabled fork or a bad reference supplied by the client.
	diskErr := errors.New("admission read failed")
	refKey := rawdb.TaposRefStorageKeyFromReference(invalid.Proto().RawData.RefBlockBytes)
	for _, failVote := range []bool{true, false} {
		bc.buffer.InvalidateBaseReadCache()
		db.mu.Lock()
		db.onGet = func(key []byte, family rawdb.PhysicalKeyFamily) error {
			if (failVote && family == rawdb.PhysicalKeyFamilyKVLatest && bytes.Contains(key, voteKey)) || (!failVote && bytes.Equal(key, refKey)) {
				return diskErr
			}
			return nil
		}
		db.mu.Unlock()
		var infra *tronapi.ContractInfraError
		if err := b.BroadcastTransaction(invalid); !errors.As(err, &infra) || !errors.Is(err, diskErr) {
			t.Fatalf("admission read (vote=%v): %v", failVote, err)
		}
	}
	db.mu.Lock()
	db.onGet = nil
	db.mu.Unlock()
	mutate := func(fn func(*corepb.Transaction)) *types.Transaction {
		pb := proto.Clone(invalid.Proto()).(*corepb.Transaction)
		fn(pb)
		return types.NewTransactionFromPB(pb)
	}
	for _, tc := range []struct {
		want error
		tx   *types.Transaction
	}{
		{ErrTxTooLarge, mutate(func(pb *corepb.Transaction) { pb.RawData.Data = make([]byte, transactionMaxByteSize) })},
		{ErrTaposInvalid, mutate(func(pb *corepb.Transaction) { pb.RawData.RefBlockBytes = nil })},
		{ErrTxExpired, mutate(func(pb *corepb.Transaction) {
			pb.RawData.RefBlockBytes = nil
			pb.RawData.Expiration = head.Timestamp() + 1
		})},
		{ErrTxExpired, mutate(func(pb *corepb.Transaction) { pb.RawData.Expiration = 0 })},
		{ErrTxExpired, mutate(func(pb *corepb.Transaction) { pb.RawData.Expiration = 0; pb.Signature = [][]byte{{1}} })},
		{ErrNoSignature, mutate(func(pb *corepb.Transaction) { pb.Signature = nil })},
		{ErrInvalidTxSignatureLength, mutate(func(pb *corepb.Transaction) { pb.Signature = [][]byte{{1}} })},
	} {
		if err := b.BroadcastTransaction(tc.tx); !errors.Is(err, tc.want) {
			t.Fatalf("got %v, want %v", err, tc.want)
		}
	}
	unknown := mutate(func(pb *corepb.Transaction) { pb.ProtoReflect().SetUnknown([]byte{0xf8, 1, 1}) })
	for _, validate := range []func(*types.Transaction) error{b.ValidateTransaction, b.BroadcastTransaction} {
		if err := validate(unknown); err == nil || !strings.Contains(err.Error(), "unknown protobuf") {
			t.Fatalf("filter: %v", err)
		}
	}
	withUnknownParameter := mutate(func(pb *corepb.Transaction) {
		param := pb.RawData.Contract[0].Parameter
		param.Value = append(param.Value, 0xf8, 1, 1)
	})
	if err := b.ValidateTransaction(withUnknownParameter); err == nil || !strings.Contains(err.Error(), "unknown protobuf") {
		t.Fatalf("unknown field inside Any: %v", err)
	}
	var ve *tronapi.ContractValidateError
	if err := b.BroadcastTransaction(invalid); !errors.As(err, &ve) || !strings.HasPrefix(err.Error(), "Contract validate error : ") {
		t.Fatalf("actuator validation: %v", err)
	}
	// Both spends are individually valid against the same committed balance.
	valid := makeTx(600_000_000)
	batch2Check(t, b.BroadcastTransaction(valid))
	batch2Check(t, b.BroadcastTransaction(makeTx(610_000_000)))
	if err := b.BroadcastTransaction(valid); !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatal(err)
	}
	full := &TronBackend{chain: bc, pool: txpool.New(txpool.WithMaxSize(1))}
	batch2Check(t, full.pool.Add(invalid))
	if err := full.BroadcastTransaction(invalid); !errors.Is(err, txpool.ErrPoolFull) {
		t.Fatalf("pool precedence: %v", err)
	}
}

func TestR2Batch2BuildersAndCalls(t *testing.T) {
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	target := testProcessorAddr(0xcc)
	zero := tcommon.Address{0x41}
	b, owner := newContractAuditChain(t, cfg, nil, func(owner tcommon.Address, s *state.StateDB, dp *state.DynamicProperties) {
		s.CreateAccount(target, corepb.AccountType_Contract)
		s.SetContract(target, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: target[:]})
		s.SetCode(target, []byte{byte(vm.PUSH1), 1, byte(vm.POP), byte(vm.STOP)})
		s.CreateAccount(zero, corepb.AccountType_Normal)
		s.AddBalance(zero, 10_000_000)
		batch2Check(t, s.WriteActiveWitnesses([]tcommon.Address{testProcessorAddr(2), testProcessorAddr(3)}))
		batch2Check(t, s.WriteAccountNameIndex([]byte("Blackhole"), target))
	})
	if b.chain.BlackholeAddress() == target {
		t.Fatal("mutable name selected as genesis sink")
	}
	genesis := b.CurrentBlock()
	blk := makeSignedBlockForAuditTest(t, 1, 3000, genesis.Hash(), testProcessorAddr(2))
	batch2Check(t, b.chain.InsertBlock(blk))
	solid, err := b.SolidifiedBlockNumStrict()
	batch2Check(t, err)
	if solid != 0 {
		t.Fatalf("fixture solid=%d", solid)
	}
	checkRef := func(tx *corepb.Transaction, ref *types.Block) {
		t.Helper()
		if tx == nil || binary.BigEndian.Uint16(tx.RawData.RefBlockBytes) != uint16(ref.Number()) || !bytes.Equal(tx.RawData.RefBlockHash, ref.Hash().Bytes()[8:16]) || tx.RawData.Expiration != 60_000+blk.Timestamp() {
			t.Fatalf("TAPOS %v", tx)
		}
	}
	live, err := b.TriggerConstantContract(owner, target, nil, 0)
	batch2Check(t, err)
	checkRef(live.Transaction, genesis)
	historical, err := b.TriggerConstantContractAt(owner, target, nil, 0, 1)
	batch2Check(t, err)
	checkRef(historical.Transaction, blk)
	tx, _, err := b.BuildTriggerContractTransaction(owner, target, nil, 0, 0)
	batch2Check(t, err)
	checkRef(tx, genesis)
	csc := &contractpb.CreateSmartContract{OwnerAddress: owner[:], NewContract: &contractpb.SmartContract{Name: "test", Bytecode: []byte{1}, ConsumeUserResourcePercent: 12, OriginEnergyLimit: 23, CodeHash: []byte{1}, TrxHash: []byte{2}, Version: 1, ContractAddress: target[:], Abi: &contractpb.SmartContract_ABI{}}}
	tx, err = b.BuildDeployContractTransactionFromProto(csc, 123)
	batch2Check(t, err)
	checkRef(tx, genesis)
	out := new(contractpb.CreateSmartContract)
	batch2Check(t, tx.RawData.Contract[0].Parameter.UnmarshalTo(out))
	if !proto.Equal(csc, out) {
		t.Fatalf("deploy metadata %v", out)
	}
	tx, err = b.BuildDeployContractTransactionWithOptions(owner, tronapi.DeployContractOptions{Name: "no abi"})
	batch2Check(t, err)
	batch2Check(t, tx.RawData.Contract[0].Parameter.UnmarshalTo(out))
	if out.NewContract.Abi != nil {
		t.Fatal("materialized absent ABI")
	}
	wrong := &anypb.Any{TypeUrl: "custom/url", Value: []byte{1}}
	tx, err = b.BuildContractTransaction(corepb.Transaction_Contract_TriggerSmartContract, wrong, 0)
	batch2Check(t, err)
	if !proto.Equal(wrong, tx.RawData.Contract[0].Parameter) {
		t.Fatal("trigger Any changed")
	}
	var ve *tronapi.ContractValidateError
	if _, err := b.BuildContractTransaction(corepb.Transaction_Contract_CreateSmartContract, wrong, 0); err == nil || errors.As(err, &ve) {
		t.Fatalf("wrong Create type URL: %v", err)
	}
	csc.NewContract.ConsumeUserResourcePercent = 101
	if _, err := b.BuildDeployContractTransactionFromProto(csc, 0); !errors.As(err, &ve) || !strings.HasPrefix(err.Error(), "Contract validate error : ") {
		t.Fatal(err)
	}
	opts := tronapi.ContractCallOptions{CallValue: 1}
	defaulted, err := b.TriggerConstantContractWithOptions(tcommon.Address{}, target, nil, opts)
	batch2Check(t, err)
	trigger := new(contractpb.TriggerSmartContract)
	batch2Check(t, defaulted.Transaction.RawData.Contract[0].Parameter.UnmarshalTo(trigger))
	if !bytes.Equal(trigger.OwnerAddress, zero[:]) {
		t.Fatalf("default sender %x", trigger.OwnerAddress)
	}
	for _, from := range []*tcommon.Address{nil, {}} {
		_, err := b.Call(from, &target, nil, 1)
		batch2Check(t, err)
		_, err = b.CallAt(from, &target, nil, 1, 1)
		batch2Check(t, err)
		gas, err := b.EstimateGas(from, &target, nil, 1)
		batch2Check(t, err)
		histGas, err := b.EstimateGasAt(from, &target, nil, 1, 1)
		batch2Check(t, err)
		if gas == 0 || gas != uint64(live.EnergyUsed) || gas != histGas {
			t.Fatalf("gas %d/%d vs %d", gas, histGas, live.EnergyUsed)
		}
	}
}

func TestR2Batch2MarketAndLists(t *testing.T) {
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	sell, buy := []byte("_"), []byte("123")
	id := bytes.Repeat([]byte{7}, 32)
	b, _ := newContractAuditChain(t, cfg, map[string]int64{"latest_exchange_num": 3}, func(owner tcommon.Address, s *state.StateDB, dp *state.DynamicProperties) {
		for i, created := range []int64{7, 10, 10} {
			n := int64(i + 1)
			batch2Check(t, s.WriteProposal(n, &rawdb.Proposal{ID: n, CreateTime: created, Proposer: owner}))
			batch2Check(t, s.WriteExchangeV2(&corepb.Exchange{ExchangeId: n, CreateTime: created}))
		}
		batch2Check(t, s.WriteProposalIndex([]int64{1, 2, 3}))
		batch2Check(t, s.WriteMarketOrder(id, &corepb.MarketOrder{OrderId: id, Prev: []byte{1}, Next: []byte{2}}))
		prices := &corepb.MarketPriceList{SellTokenId: sell, BuyTokenId: buy, Prices: []*corepb.MarketPrice{
			{SellTokenQuantity: 4, BuyTokenQuantity: 6}, {SellTokenQuantity: 2, BuyTokenQuantity: 3},
			{SellTokenQuantity: math.MaxInt64, BuyTokenQuantity: math.MaxInt64 - 1}, {SellTokenQuantity: 6, BuyTokenQuantity: 4},
		}}
		batch2Check(t, s.WriteMarketPriceList(sell, buy, prices))
	})
	for _, read := range []func([]byte) (*corepb.MarketOrder, error){b.GetMarketOrderByID, func(id []byte) (*corepb.MarketOrder, error) { return b.GetMarketOrderByIDAt(id, 0) }} {
		order, err := read(id)
		batch2Check(t, err)
		if !bytes.Equal(order.Prev, []byte{1}) || !bytes.Equal(order.Next, []byte{2}) {
			t.Fatal(order)
		}
		if _, err := read([]byte("missing")); err == nil || err.Error() != "order not found in store" {
			t.Fatal(err)
		}
	}
	props, err := b.ListProposals()
	batch2Check(t, err)
	ex, err := b.ListExchanges()
	batch2Check(t, err)
	if len(props) != 3 || len(ex) != 3 || props[0].ProposalID != 3 || ex[0].ExchangeId != 3 || props[2].ProposalID != 1 || ex[2].ExchangeId != 1 {
		t.Fatalf("order: %v %v", props, ex)
	}
	for _, bad := range []string{"", "01", "abc", "-1"} {
		if _, err := b.GetMarketPriceByPair([]byte(bad), buy); err == nil || !strings.Contains(err.Error(), "sellTokenId") {
			t.Fatal(err)
		}
		if _, err := b.GetMarketOrderListByPair(sell, []byte(bad)); err == nil || !strings.Contains(err.Error(), "buyTokenId") {
			t.Fatal(err)
		}
	}
	prices, err := b.GetMarketPriceByPair(sell, buy)
	batch2Check(t, err)
	if len(prices.Prices) != 3 || prices.Prices[0].SellTokenQuantity != 3 || prices.Prices[0].BuyTokenQuantity != 2 || prices.Prices[2].SellTokenQuantity != 2 {
		t.Fatal(prices)
	}
	many := &corepb.MarketPriceList{}
	for n := int64(1100); n > 0; n-- {
		many.Prices = append(many.Prices, &corepb.MarketPrice{SellTokenQuantity: 1, BuyTokenQuantity: n})
	}
	capped := marketPricesForAPI(many, sell, buy)
	if len(capped.Prices) != 1000 || capped.Prices[999].BuyTokenQuantity != 1000 {
		t.Fatal("price cap before sort")
	}
	if len(limitMarketPairs(&corepb.MarketOrderPairList{OrderPair: make([]*corepb.MarketOrderPair, 1100)}).OrderPair) != 1001 {
		t.Fatal("pair cap")
	}
}

func TestR2Batch2NodeInfo(t *testing.T) {
	cfg := *params.NileChainConfig
	b, _ := newContractAuditChain(t, &cfg, nil, nil)
	b.SetNodeInfoProvider(func() *corepb.NodeInfo {
		_ = b.CurrentBlock() // provider can consult the chain without nested locks
		return &corepb.NodeInfo{ConfigNodeInfo: &corepb.NodeInfo_ConfigNodeInfo{DiscoverEnable: true, BackupPriority: 7, MaxConnectCount: 50, SupportConstant: true}, PeerInfoList: []*corepb.NodeInfo_PeerInfo{{Host: "test", IsActive: true, InFlow: 100}, {Host: "test2", InFlow: 50}}}
	})
	compact := b.GetNodeInfo()
	full := b.GetNodeInfoProto()
	if compact.ProtocolVersion != version.NetworkProtocolVersion(true) || compact.ConfigNodeInfo.CodeVersion != compact.ProtocolVersion || full.ConfigNodeInfo.CodeVersion != compact.ProtocolVersion {
		t.Fatal(compact, full)
	}
	if full.ConfigNodeInfo.DbVersion != 2 || full.ConfigNodeInfo.P2PVersion != "201910292" || full.ConfigNodeInfo.BackupPriority != 7 || full.ConfigNodeInfo.AllowCreationOfContracts != 1 || full.ConfigNodeInfo.ListenPort == 0 {
		t.Fatal(full)
	}
	if !strings.HasPrefix(full.Block, "Num:0,ID:") || full.SolidityBlock != full.Block || full.MachineInfo.CpuCount == 0 || full.CurrentConnectCount != 2 || full.ActiveConnectCount != 1 || full.PassiveConnectCount != 1 || full.TotalFlow != 150 {
		t.Fatal(full)
	}
}

func TestR2Batch2ResourceAndRevertLimits(t *testing.T) {
	dp := state.NewDynamicProperties()
	dp.SetAllowCancelAllUnfreezeV2(true)
	dp.SetUnfreezeDelayDays(0)
	acc := types.NewAccount(testInsertAddr(1), corepb.AccountType_Normal)
	if accountNeedsUsageRecovery(acc, dp) {
		t.Fatal("inactive window")
	}
	if _, _, _, update := recoverAccountStakedUsageWithWindow(0, 10, false, 0, 1, dp); update {
		t.Fatal("inactive window changed")
	}
	dp.SetUnfreezeDelayDays(1)
	if _, _, _, update := recoverAccountStakedUsageWithWindow(0, 10, false, 0, 1, dp); !update {
		t.Fatal("active window omitted")
	}
	data := make([]byte, 4+4096)
	copy(data, revertErrorSelector[:])
	data[35] = 32
	data[67] = 1
	data[68] = 'x'
	if tryDecodeRevertReason(data) != ": x" || tryDecodeRevertReason(append(data, 0)) != "" {
		t.Fatal("4096-byte ABI payload boundary")
	}
}

func TestR2Batch2Blackhole(t *testing.T) {
	parent, child := testProcessorAddr(0xca), testProcessorAddr(0xcb)
	sink := params.BlackholeAddress
	// Before Cancun a contract self-destructing to itself credits the
	// genesis sink. Read the credit in the same simulated transaction.
	code := bytes.Repeat([]byte{byte(vm.PUSH1), 0}, 5)
	code = append(code, byte(vm.PUSH20))
	code = append(code, child[1:]...)
	code = append(code, byte(vm.GAS), byte(vm.CALL), byte(vm.POP), byte(vm.PUSH20))
	code = append(code, sink[1:]...)
	code = append(code, byte(vm.BALANCE), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN))
	b, owner := newContractAuditChain(t, params.MainnetChainConfig, map[string]int64{"allow_tvm_cancun": 0}, func(owner tcommon.Address, s *state.StateDB, dp *state.DynamicProperties) {
		for _, addr := range []tcommon.Address{parent, child} {
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetContract(addr, &contractpb.SmartContract{OriginAddress: owner[:], ContractAddress: addr[:]})
		}
		s.SetCode(parent, code)
		s.SetCode(child, []byte{byte(vm.ADDRESS), byte(vm.SELFDESTRUCT)})
		s.AddBalance(child, 1234)
		s.CreateAccount(sink, corepb.AccountType_Normal)
		batch2Check(t, s.WriteAccountNameIndex([]byte("Blackhole"), parent))
	})
	out, err := b.Call(&owner, &parent, nil, 0)
	batch2Check(t, err)
	if len(out) != 32 || binary.BigEndian.Uint64(out[24:]) != 1234 {
		t.Fatalf("genesis sink balance after simulated self-destruct = %x", out)
	}
}

func TestR2Batch2CrossTrackExtensionInterfaces(t *testing.T) {
	b, _ := newContractAuditChain(t, params.MainnetChainConfig, nil, nil)
	if b.GenesisTimestamp() != b.chain.GenesisTimestamp() {
		t.Fatalf("GenesisTimestamp = %d, want %d", b.GenesisTimestamp(), b.chain.GenesisTimestamp())
	}
	blk1 := makeSignedBlockForAuditTest(t, 1, 3000, b.chain.CurrentBlock().Hash(), testProcessorAddr(2))
	batch2Check(t, b.chain.InsertBlock(blk1))
	missingHash := tcommon.Hash{0xaa}
	if tx, err := b.GetSolidifiedTransactionByID(missingHash, 1); err != nil || tx != nil {
		t.Fatalf("GetSolidifiedTransactionByID miss = (%v, %v)", tx, err)
	}
	if info, err := b.GetSolidifiedTransactionInfoByID(missingHash, 1); err != nil || info != nil {
		t.Fatalf("GetSolidifiedTransactionInfoByID miss = (%v, %v)", info, err)
	}
	if err := b.CheckBroadcastPreconditions(types.NewTransactionFromPB(&corepb.Transaction{})); err == nil {
		t.Fatal("CheckBroadcastPreconditions expected error on empty transaction")
	}
}
