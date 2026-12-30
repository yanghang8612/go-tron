package net

import (
	"crypto/ecdsa"
	"errors"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// Use real branch admission, execution, rollback, and the deferred block hooks.
// The replacement stays below the first maintenance boundary. No replacement
// SRL hook can accidentally hide stale state from the discarded branch.
func TestPbftInsertBlockForkFence(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	const before int64 = 18_000
	const after int64 = 48_000
	genesis := &params.Genesis{Config: params.MainnetChainConfig, DynamicProperties: map[string]int64{
		"allow_pbft": 1, "next_maintenance_time": before, "maintenance_time_interval": 6000,
	}}
	keys := make(map[common.Address]*ecdsa.PrivateKey)
	for i := range 10 {
		key, err := crypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		addr := crypto.PubkeyToAddress(&key.PublicKey)
		keys[addr] = key
		genesis.Witnesses = append(genesis.Witnesses, params.GenesisWitness{Address: addr, VoteCount: int64(1000 - i), URL: "http://sr"})
		genesis.Accounts = append(genesis.Accounts, params.GenesisAccount{Address: addr, Balance: 100_000_000_000})
	}
	if _, _, err := core.SetupGenesisBlock(db, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := core.NewBlockChain(db, state.NewDatabase(db), params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bc.Close() })
	bc.SetEngine(dpos.New(bc))
	bc.SetAsyncCommit(true)
	// Only intercept the PBFT batch. Chain metadata batches must run freely.
	faults := &faultInjectDB{Database: db}
	h := NewPbftHandler(bc, faults, nil, nil)
	ds := NewPbftDataSyncHandler(bc, db)
	t.Cleanup(func() { _ = ds.Stop(); _ = h.Stop() })
	h.SetAgreeNodeCount(1)
	ds.SetAgreeNodeCount(1)
	bc.AddBlockHook(ds.ProcessOnBlock)
	bc.AddPBFTMaintenanceHook(h.OnMaintenanceWithEpoch)
	bc.AddPBFTBlockHook(h.OnBlockAppliedWithEpoch)
	active := bc.ActiveWitnesses()
	signer := keys[active[0]]
	makeBlock := func(parent *types.Block, ts int64, txs ...*corepb.Transaction) *types.Block {
		t.Helper()
		w := active[dpos.WitnessIndex(dpos.AbsoluteSlot(ts, 0), len(active))]
		root, err := types.TransactionMerkleRoot(txs)
		if err != nil {
			t.Fatal(err)
		}
		b := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number: int64(parent.Number() + 1), Timestamp: ts, ParentHash: parent.Hash().Bytes(), WitnessAddress: w.Bytes(),
			Version: params.BlockVersion, TxTrieRoot: root.Bytes(),
		}}, Transactions: txs})
		if err := core.SignBlock(b, keys[w]); err != nil {
			t.Fatal(err)
		}
		return b
	}
	insert := func(b *types.Block) {
		t.Helper()
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("insert #%d: %v", b.Number(), err)
		}
		bc.WaitForCommitSettled()
	}
	vote := func(view, epoch int64, dt corepb.PBFTMessage_DataType, data []byte) {
		t.Helper()
		for _, phase := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
			if err := h.HandlePbftMsg(nil, makePbftPayloadWithDataEpoch(t, signer, view, epoch, phase, dt, data)); err != nil {
				t.Fatal(err)
			}
		}
	}
	lca := makeBlock(bc.CurrentBlock(), 3000)
	insert(lca)
	vote(1, before, corepb.PBFTMessage_BLOCK, lca.Hash().Bytes())
	old := makeBlock(lca, 45000)
	insert(old)
	s, ok := readPbftSnapshot(bc, db)
	if !ok || s.before != before || s.next != after {
		t.Fatalf("skipped maintenance: before=%d next=%d", s.before, s.next)
	}
	vote(2, before, corepb.PBFTMessage_BLOCK, old.Hash().Bytes())
	vote(after, after, corepb.PBFTMessage_SRL, pbftSRLBytes(bc.ActiveWitnesses()))
	proof, srl := rawdb.ReadBlockSignData(db, 2), rawdb.ReadSrSignData(db, after)
	if proof == nil || srl == nil || rawdb.ReadLatestPbftBlockNum(db) != 2 {
		t.Fatal("missing live proofs before fork")
	}

	// A duplicate transaction fails on the second replacement block, after
	// the original proofs have been removed and one replacement has run.
	param, err := anypb.New(&contractpb.TransferContract{OwnerAddress: active[0].Bytes(), ToAddress: active[1].Bytes(), Amount: 1_000_000})
	if err != nil {
		t.Fatal(err)
	}
	ref := lca.Hash()
	tx := &corepb.Transaction{RawData: &corepb.TransactionRaw{RefBlockBytes: []byte{0, 1}, RefBlockHash: ref[8:16], Expiration: 120_000,
		Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: param}}}}
	digest := types.NewTransactionFromPB(tx).Hash()
	sig, err := crypto.Sign(digest[:], signer)
	if err != nil {
		t.Fatal(err)
	}
	tx.Signature = [][]byte{sig}
	side := makeBlock(lca, 6000, tx)
	insert(side)
	if err := bc.InsertBlock(makeBlock(side, 9000, tx)); !errors.Is(err, core.ErrDuplicateTransaction) {
		t.Fatalf("failed replacement: %v", err)
	}
	if bc.CurrentBlock().Hash() != old.Hash() || h.shared.generation.Load() != 0 || !proto.Equal(rawdb.ReadBlockSignData(db, 2), proof) ||
		!proto.Equal(rawdb.ReadSrSignData(db, after), srl) || rawdb.ReadLatestPbftBlockNum(db) != 2 {
		t.Fatal("failed switch did not restore proof bytes, cursor and canonical branch")
	}

	// Reopen the live round, hold the writer after canonical validation, and
	// verify the switch is actually waiting on the same fence.
	h.OnBlockAppliedWithEpoch(old, before, true)
	h.OnBlockAppliedWithEpoch(old, before, false)
	h.OnMaintenanceWithEpoch(old, active, after, true)
	h.OnMaintenanceWithEpoch(old, active, after, false)
	for _, mt := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
		if err := h.HandlePbftMsg(nil, makePbftPayloadWithDataEpoch(t, signer, 4, after, mt, corepb.PBFTMessage_BLOCK, old.Hash().Bytes())); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.HandlePbftMsg(nil, makePbftPayloadWithDataEpoch(t, signer, 2, before, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, old.Hash().Bytes())); err != nil {
		t.Fatal(err)
	}
	commit := makePbftPayloadWithDataEpoch(t, signer, 2, before, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, old.Hash().Bytes())
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	hold := func() { close(entered); <-release }
	faults.onBatchWrite.Store(&hold)
	writeDone := make(chan error, 1)
	go func() { writeDone <- h.HandlePbftMsg(nil, commit) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("writer never reached durable batch")
	}
	tip := makeBlock(side, 12000)
	switchDone := make(chan error, 1)
	go func() { switchDone <- bc.InsertBlock(tip) }()
	if !waitUntil(3*time.Second, func() bool {
		if !h.shared.fence.TryRLock() {
			return true
		}
		h.shared.fence.RUnlock()
		return false
	}) {
		t.Fatal("switch did not wait on in-flight canonical writer")
	}
	close(release)
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if err := <-switchDone; err != nil {
		t.Fatal(err)
	}
	if bc.CurrentBlock().Hash() != tip.Hash() || bc.NextMaintenanceTime() != before || rawdb.ReadBlockSignData(db, 2) != nil ||
		rawdb.ReadSrSignData(db, after) != nil || rawdb.ReadLatestPbftBlockNum(db) != 1 || rawdb.ReadBlockSignData(db, 1) == nil {
		t.Fatal("successful switch left obsolete proof or incorrect finality cursor")
	}
	h.smMu.Lock()
	defer h.smMu.Unlock()
	if h.slotGen[pbftNo(after, corepb.PBFTMessage_SRL)] != 0 || h.lastSRLPrePrepare != nil || h.pareMsgCache.len()+h.commitMsgCache.len() != 0 {
		t.Fatal("lost maintenance survived without replacement hook")
	}
}
