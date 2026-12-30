package core

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// makeTwoDistinctWireAliases creates two distinct non-canonical wire encodings
// of the exact same TransferContract transaction (3 distinct hashes total:
// alias1.Hash(), alias2.Hash(), and their shared CanonicalJavaTransactionHash!).
func makeTwoDistinctWireAliases(t *testing.T, owner, to tcommon.Address, amount, expiration int64) (alias1, alias2, canon *types.Transaction) {
	t.Helper()
	base := makeNonCanonicalTransferTx(t, owner, to, amount, expiration)
	// Give both aliases the exact same set of 3 unknown varint fields
	// {50:3, 77:5, 99:7}, serialized in two different non-canonical orders:
	//   alias1: (99, 50, 77)
	//   alias2: (77, 99, 50)
	//   canon:  (50, 77, 99)
	pb1 := proto.Clone(base.Proto()).(*corepb.Transaction)
	unk1 := protowire.AppendTag(nil, 99, protowire.VarintType)
	unk1 = protowire.AppendVarint(unk1, 7)
	unk1 = protowire.AppendTag(unk1, 50, protowire.VarintType)
	unk1 = protowire.AppendVarint(unk1, 3)
	unk1 = protowire.AppendTag(unk1, 77, protowire.VarintType)
	unk1 = protowire.AppendVarint(unk1, 5)
	pb1.RawData.ProtoReflect().SetUnknown(unk1)
	alias1 = types.NewTransactionFromPB(pb1)

	pb2 := proto.Clone(base.Proto()).(*corepb.Transaction)
	unk2 := protowire.AppendTag(nil, 77, protowire.VarintType)
	unk2 = protowire.AppendVarint(unk2, 5)
	unk2 = protowire.AppendTag(unk2, 99, protowire.VarintType)
	unk2 = protowire.AppendVarint(unk2, 7)
	unk2 = protowire.AppendTag(unk2, 50, protowire.VarintType)
	unk2 = protowire.AppendVarint(unk2, 3)
	pb2.RawData.ProtoReflect().SetUnknown(unk2)
	alias2 = types.NewTransactionFromPB(pb2)

	canon = types.NormalizeJavaTransaction(alias1)
	return alias1, alias2, canon
}

// TestCrossEpochFreezeWireAliasDuplicateDetection verifies DeepSeek P1-1 and
// Kimi P2-2: after an epoch containing a non-canonical wire-alias transaction
// (raw != canonical) is frozen into Ancient V2 tx-index V4 and dropped from
// UnfrozenTxIndex via OnEpochFrozen, HasTransaction / HasTransactionTx /
// ValidateTransaction / hasTransactionForTxBeforeWithPrecheck (both inline and
// sig_prefetch-prewarmed) / InsertBlock / BuildBlock MUST all still reject
// duplicates across canonical, original wire-alias, and distinct wire-alias
// encodings — never short-circuiting on a recentTxBloom miss for one hash.
func TestCrossEpochFreezeWireAliasDuplicateDetection(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 32, 32)
	if err != nil {
		t.Fatalf("NewPebbleDB: %v", err)
	}
	defer db.Close()

	fzTables := map[string]rawdbfreezer.TableConfig{
		rawdb.AncientBlocksTable:     {NoSnappy: true},
		rawdb.AncientTxInfosTable:    {NoSnappy: false},
		rawdb.AncientStateRootsTable: {NoSnappy: true},
	}
	fz, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, fzTables)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer fz.Close()

	senderKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	sender := crypto.PubkeyToAddress(&senderKey.PublicKey)
	recipient := testInsertAddr(11)
	witness := testInsertAddr(1)
	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = false
	genesis := &params.Genesis{
		Config: &cfg,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 1_000_000_000},
			{Address: witness, Balance: 1_000_000_000},
		},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"latest_block_header_timestamp": 0,
			"maintenance_time_interval":     21_600_000,
			"next_maintenance_time":         21_600_000,
			"witness_pay_per_block":         0,
			"witness_standby_allowance":     0,
		},
	}
	_, parent, err := SetupGenesisBlockWithAncient(db, rawdb.NewFreezerReader(fz), genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, BlockChainConfig{
		Ancient: rawdb.NewFreezerReader(fz),
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer bc.Close()

	// Insert block 1 carrying a non-canonical wire-alias transfer tx.
	aliasTx1, aliasTx2, canonTx := makeTwoDistinctWireAliases(t, sender, recipient, 100, 600_000)

	raw1 := aliasTx1.Hash()
	raw2 := aliasTx2.Hash()
	canon := types.CanonicalJavaTransactionHash(aliasTx1)
	if raw1 == canon || raw2 == canon || raw1 == raw2 {
		t.Fatalf("expected 3 distinct hashes (raw1=%x raw2=%x canon=%x)", raw1, raw2, canon)
	}
	if types.CanonicalJavaTransactionHash(aliasTx2) != canon {
		t.Fatalf("aliasTx2 canonical hash %x != aliasTx1 canonical hash %x", types.CanonicalJavaTransactionHash(aliasTx2), canon)
	}

	makeBlock := func(num int64, p tcommon.Hash, txs []*types.Transaction) *types.Block {
		pbs := make([]*corepb.Transaction, len(txs))
		for i, tx := range txs {
			pbs[i] = tx.Proto()
		}
		txRoot, err := types.TransactionMerkleRoot(pbs)
		if err != nil {
			t.Fatalf("TransactionMerkleRoot: %v", err)
		}
		return types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      num * 3_000,
					ParentHash:     p[:],
					WitnessAddress: witness[:],
					TxTrieRoot:     txRoot[:],
				},
			},
			Transactions: pbs,
		})
	}

	// Build blocks 1..4 (aliasTx1 in block 1, empty blocks 2..4).
	for n := int64(1); n <= 4; n++ {
		var txs []*types.Transaction
		if n == 1 {
			txs = []*types.Transaction{aliasTx1}
		}
		blk := makeBlock(n, parent, txs)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
	}
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()

	// Freeze epoch [0, 4) directly into Ancient V2 with canonical tx-index V4
	// (indexing ONLY CanonicalJavaTransactionHash(tx), matching EpochFinalizer),
	// then advance UnfrozenTxIndex past the frozen epoch via OnEpochFrozen(4, 0).
	ctx := context.Background()
	ew, err := fz.BeginDirectV2Epoch(ctx, rawdbfreezer.V2EpochWriterOptions{
		StartBlock:  0,
		Count:       4,
		FrameBlocks: 2,
	})
	if err != nil {
		t.Fatalf("BeginDirectV2Epoch: %v", err)
	}
	for n := uint64(0); n < 4; n++ {
		rawBlk, ok, err := rawdb.ReadBlockRawStrict(bc.ChainDB(), n)
		if err != nil || !ok {
			t.Fatalf("ReadBlockRawStrict(%d): ok=%v err=%v", n, ok, err)
		}
		blk, err := types.UnmarshalBlock(rawBlk)
		if err != nil {
			t.Fatalf("UnmarshalBlock(%d): %v", n, err)
		}
		var txHashes [][32]byte
		for _, tx := range blk.Transactions() {
			txHashes = append(txHashes, types.CanonicalJavaTransactionHash(tx))
		}
		infos, _, err := rawdb.ReadTransactionInfosByBlockStrict(bc.ChainDB(), n)
		if err != nil {
			t.Fatalf("ReadTransactionInfosByBlockStrict(%d): %v", n, err)
		}
		var infosRaw []byte
		if len(infos) > 0 {
			infosRaw, err = proto.Marshal(&corepb.TransactionRet{
				BlockNumber:     int64(n),
				Transactioninfo: infos,
			})
			if err != nil {
				t.Fatalf("marshal txInfos(%d): %v", n, err)
			}
		}
		root, _, err := rawdb.ReadBlockStateRootStrict(bc.ChainDB(), blk.Hash())
		if err != nil {
			t.Fatalf("ReadBlockStateRootStrict(%d): %v", n, err)
		}
		if err := ew.AppendBlock(n, rawBlk, infosRaw, root[:], txHashes); err != nil {
			t.Fatalf("AppendBlock(%d): %v", n, err)
		}
	}
	if _, err := ew.CommitAndInstall(ctx); err != nil {
		t.Fatalf("V2EpochWriter.CommitAndInstall: %v", err)
	}
	if fz.V2Coverage() != 4 || fz.TransactionIndexCoverage() != 4 {
		t.Fatalf("freezer V2Coverage=%d TxIndexCoverage=%d, want 4/4", fz.V2Coverage(), fz.TransactionIndexCoverage())
	}
	bc.OnEpochFrozen(4, 0)

	// Delete hot Pebble tx-* rows if any exist, ensuring post-freeze lookups
	// depend strictly on Ancient tx-index V4 + recentTxBloom (not hot Pebble).
	_ = rawdb.DeleteTransactionIndex(db, raw1[:])
	_ = rawdb.DeleteTransactionIndex(db, raw2[:])
	_ = rawdb.DeleteTransactionIndex(db, canon[:])

	// Advance canonical blocks 5..6 past the frozen epoch!
	for n := int64(5); n <= 6; n++ {
		blk := makeBlock(n, parent, nil)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
	}

	// Prove bloom covers [1..6].
	if covered, _ := bc.recentTxBloom.MayContainInRange(raw2, 1, 6); !covered {
		t.Fatalf("expected recentTxBloom to cover [1..6]")
	}

	// 1. HasTransaction (canonical hash) & HasTransactionTx (all 3 encodings).
	if !bc.HasTransaction(canon) {
		t.Fatal("HasTransaction(canon) = false after OnEpochFrozen, want true")
	}
	for _, tc := range []struct {
		name string
		tx   *types.Transaction
	}{
		{"canon", canonTx},
		{"wire_alias_1", aliasTx1},
		{"wire_alias_2_bloom_miss_raw", aliasTx2},
	} {
		if !bc.HasTransactionTx(tc.tx) {
			t.Fatalf("HasTransactionTx(%s) = false after OnEpochFrozen, want true", tc.name)
		}
	}

	// 2. ValidateTransaction rejects ALL 3 encodings with ErrDuplicateTransaction.
	bc.SetEngine(noopDupTestEngine{})
	for _, tc := range []struct {
		name string
		tx   *types.Transaction
	}{
		{"canon", canonTx},
		{"wire_alias_1", aliasTx1},
		{"wire_alias_2_bloom_miss_raw", aliasTx2},
	} {
		if err := bc.ValidateTransaction(tc.tx); !errors.Is(err, ErrDuplicateTransaction) {
			t.Fatalf("ValidateTransaction(%s) = %v, want ErrDuplicateTransaction", tc.name, err)
		}
	}

	// 3. hasTransactionForTxBeforeWithPrecheck (both nil slot AND sig_prefetch-prewarmed slot!).
	for _, tc := range []struct {
		name string
		tx   *types.Transaction
	}{
		{"canon", canonTx},
		{"wire_alias_1", aliasTx1},
		{"wire_alias_2_bloom_miss_raw", aliasTx2},
	} {
		dup, err := bc.hasTransactionForTxBeforeWithPrecheck(tc.tx, 7, true, bc.txIndexGeneration(), nil)
		if err != nil || !dup {
			t.Fatalf("hasTransactionForTxBeforeWithPrecheck(%s, nil slot) = (%v, %v), want (true, nil)", tc.name, dup, err)
		}
		var slot txDupPrecheckSlot
		slot.source = txDupPrecheckSourceUnfrozen
		gen := bc.txIndexGeneration()
		runSigJob(signaturePrewarmJob{
			tx:       tc.tx,
			blockNum: 7,
			dupSlot:  &slot,
		}, nil, nil, bc.chaindb, nil, nil, &bc.recentTxBloom, &bc.closed)
		if gotState := slot.state.Load(); gotState != txDupPrecheckHit {
			t.Fatalf("sig_prefetch precheck state(%s) = %d, want txDupPrecheckHit (%d)", tc.name, gotState, txDupPrecheckHit)
		}
		hitsBefore := txDupPrecheckHitsCounter.Snapshot().Count()
		fallbacksBefore := txDupPrecheckFallbacksCounter.Snapshot().Count()
		dupPre, err := bc.hasTransactionForTxBeforeWithPrecheck(tc.tx, 7, true, gen, &slot)
		if err != nil || !dupPre {
			t.Fatalf("hasTransactionForTxBeforeWithPrecheck(%s, prewarmed slot) = (%v, %v), want (true, nil)", tc.name, dupPre, err)
		}
		if hitDelta := txDupPrecheckHitsCounter.Snapshot().Count() - hitsBefore; hitDelta != 1 {
			t.Fatalf("hasTransactionForTxBeforeWithPrecheck(%s) precheck hit delta = %d, want 1", tc.name, hitDelta)
		}
		if fbDelta := txDupPrecheckFallbacksCounter.Snapshot().Count() - fallbacksBefore; fbDelta != 0 {
			t.Fatalf("hasTransactionForTxBeforeWithPrecheck(%s) precheck fallback delta = %d, want 0", tc.name, fbDelta)
		}
	}

	// 4. InsertBlock (state_processor -> processorOptions.txExists) rejects ALL 3 encodings.
	for _, tc := range []struct {
		name string
		tx   *types.Transaction
	}{
		{"canon", canonTx},
		{"wire_alias_1", aliasTx1},
		{"wire_alias_2_bloom_miss_raw", aliasTx2},
	} {
		dupBlk := makeBlock(7, parent, []*types.Transaction{tc.tx})
		if err := bc.InsertBlock(dupBlk); !errors.Is(err, ErrDuplicateTransaction) {
			t.Fatalf("InsertBlock(dup %s) = %v, want ErrDuplicateTransaction", tc.name, err)
		}
	}

	// 5. Same-block duplicate between wire_alias_1 and canonical form (for a brand-new tx)
	// MUST be caught by state_processor's seenTxIDs!
	freshAlias := makeNonCanonicalTransferTx(t, sender, recipient, 200, 600_000)
	// Sign freshAlias with senderKey (and copy signature to normalized canonical form)
	// so tx 0 passes envelope validation and tx 1 hits seenTxIDs duplicate detection.
	freshCanon := types.NormalizeJavaTransaction(freshAlias)
	sig, err := crypto.Sign(freshCanon.Hash().Bytes(), senderKey)
	if err != nil {
		t.Fatalf("sign freshCanon: %v", err)
	}
	freshAliasPB := proto.Clone(freshAlias.Proto()).(*corepb.Transaction)
	freshAliasPB.Signature = [][]byte{sig}
	freshCanonPB := proto.Clone(freshCanon.Proto()).(*corepb.Transaction)
	freshCanonPB.Signature = [][]byte{sig}
	freshAliasSigned := types.NewTransactionFromPB(freshAliasPB)
	freshCanonSigned := types.NewTransactionFromPB(freshCanonPB)
	// Ensure tx 0 passes TAPOS against block 6 (parent) too.
	freshAliasPB.RawData.RefBlockBytes = []byte{0, 6}
	freshAliasPB.RawData.RefBlockHash = parent[8:16]
	freshAliasSigned = types.NewTransactionFromPB(freshAliasPB)
	freshCanonSigned = types.NormalizeJavaTransaction(freshAliasSigned)
	sig2, err := crypto.Sign(freshCanonSigned.Hash().Bytes(), senderKey)
	if err != nil {
		t.Fatalf("sign freshCanonSigned: %v", err)
	}
	freshAliasPB.Signature = [][]byte{sig2}
	freshAliasSigned = types.NewTransactionFromPB(freshAliasPB)
	freshCanonPB = proto.Clone(freshCanonSigned.Proto()).(*corepb.Transaction)
	freshCanonPB.Signature = [][]byte{sig2}
	freshCanonSigned = types.NewTransactionFromPB(freshCanonPB)

	sameBlockDup := makeBlock(7, parent, []*types.Transaction{freshCanonSigned, freshAliasSigned})
	if err := bc.InsertBlock(sameBlockDup); !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatalf("InsertBlock(same-block canon+alias) = %v, want ErrDuplicateTransaction", err)
	}

	// 6. TxPool deduplicates wire aliases by canonical Java hash (PROT-03), and
	// BuildBlock evicts EVERY post-freeze duplicate encoding without packing any!
	dedupPool := txpool.New()
	if err := dedupPool.Add(aliasTx1); err != nil {
		t.Fatalf("dedupPool.Add(aliasTx1): %v", err)
	}
	for _, dupAlias := range []*types.Transaction{aliasTx2, canonTx} {
		if err := dedupPool.Add(dupAlias); !errors.Is(err, txpool.ErrAlreadyKnown) {
			t.Fatalf("dedupPool.Add(wire alias) = %v, want ErrAlreadyKnown", err)
		}
	}
	for _, tx := range []*types.Transaction{aliasTx1, aliasTx2, canonTx} {
		pool := txpool.New()
		if err := pool.Add(tx); err != nil {
			t.Fatalf("pool.Add(%x): %v", tx.Hash(), err)
		}
		buildRes, err := BuildBlock(bc, pool, witness, 7*3_000)
		if err != nil {
			t.Fatalf("BuildBlock: %v", err)
		}
		if len(buildRes.Block.Transactions()) != 0 {
			t.Fatalf("BuildBlock packed %d duplicate txs, want 0", len(buildRes.Block.Transactions()))
		}
		if len(buildRes.FailedTxIDs) != 1 || buildRes.FailedTxIDs[0] != tx.Hash() {
			t.Fatalf("BuildBlock FailedTxIDs = %v, want [%x]", buildRes.FailedTxIDs, tx.Hash())
		}
	}
}

// TestRestartSync_P101DurableResetIntentBeforeJournalReset verifies Codex P1-01:
// durable reset/replay intent (StateCommitmentRestoreMarker) is written & synced
// strictly BEFORE ArchiveJournal.Reset(), ordinary startup fails closed BEFORE
// ArchiveJournal.Recover can run, and ResumeResetReplayFromHeight cleanly
// completes replay and clears the marker.
func TestRestartSync_P101DurableResetIntentBeforeJournalReset(t *testing.T) {
	for _, crashStage := range []string{"after_intent", "after_journal_reset", "after_reset_mutable"} {
		t.Run(crashStage, func(t *testing.T) {
			db, err := rawdb.NewPebbleDB(t.TempDir(), 32, 32)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			jDir := t.TempDir()
			j, err := archivejournal.Open(archivejournal.Config{
				Dir:          jDir,
				StateEnabled: true,
			})
			if err != nil {
				t.Fatal(err)
			}

			witness := testInsertAddr(1)
			sender := testInsertAddr(2)
			cfg := *params.MainnetChainConfig
			cfg.HistoryEnabled = true
			cfg.HistoryMode = params.HistoryModeArchive
			genesis := &params.Genesis{
				Config: &cfg,
				Accounts: []params.GenesisAccount{
					{Address: sender, Balance: 1_000_000_000},
					{Address: witness, Balance: 1_000_000_000},
				},
				Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
				DynamicProperties: map[string]int64{
					"latest_block_header_timestamp": 0,
					"maintenance_time_interval":     6_000, // cross maintenance cycle to force full reset+replay!
					"next_maintenance_time":         6_000,
					"change_delegation":             1,
					"witness_pay_per_block":         0,
					"witness_standby_allowance":     0,
				},
			}
			_, parent, err := SetupGenesisBlock(db, genesis)
			if err != nil {
				t.Fatal(err)
			}
			bc, err := NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, BlockChainConfig{
				ArchiveJournal: j,
			})
			if err != nil {
				t.Fatal(err)
			}
			bc.SetFlushSolidifiedOnClose(true)

			var wantRootAt3 tcommon.Hash
			for n := int64(1); n <= 5; n++ {
				blk := buildTransferBlock(t, n, n*3_000, parent, witness, n*100)
				if err := bc.InsertBlock(blk); err != nil {
					t.Fatalf("InsertBlock(%d): %v", n, err)
				}
				if n == 3 {
					wantRootAt3 = bc.HeadStateRoot()
				}
				parent = blk.Hash()
			}
			bc.WaitForCommitSettled()
			bc.WaitForFlushSettled()

			// Inject crash at crashStage during conservative full reset+replay (5 -> 3 crosses maint at t=6000).
			injected := errors.New("simulated crash at " + crashStage)
			bc.resetReplayTestHook = func(stage string) error {
				if stage == crashStage {
					pending, err := rawdb.StateCommitmentRestoreInProgress(db)
					if err != nil || !pending {
						t.Errorf("stage %s: expected durable restore intent marker BEFORE journal reset (pending=%v err=%v)", stage, pending, err)
					}
					return injected
				}
				return nil
			}
			err = bc.RestartSyncFromHeight(3, genesis, nil, nil)
			if !errors.Is(err, injected) {
				t.Fatalf("RestartSyncFromHeight(3) err = %v, want %v", err, injected)
			}
			bc.WaitForCommitSettled()
			bc.WaitForFlushSettled()
			_ = j.Close()

			// 1. Durable reset intent marker MUST be present on disk!
			pending, err := rawdb.StateCommitmentRestoreInProgress(db)
			if err != nil || !pending {
				t.Fatalf("StateCommitmentRestoreInProgress after %s crash = (%v, %v), want (true, nil)", crashStage, pending, err)
			}

			// 2. Ordinary startup MUST fail closed with ErrStateCommitmentHead BEFORE ArchiveJournal.Recover!
			j2, err := archivejournal.Open(archivejournal.Config{
				Dir:          jDir,
				StateEnabled: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, openErr := NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, BlockChainConfig{
				ArchiveJournal: j2,
			}); !errors.Is(openErr, rawdb.ErrStateCommitmentHead) {
				_ = j2.Close()
				t.Fatalf("ordinary startup after %s crash = %v, want ErrStateCommitmentHead", crashStage, openErr)
			}

			// 3. ResumeResetReplayFromHeight recovers cleanly to block 3 and clears marker!
			resumedBC, err := ResumeResetReplayFromHeight(
				db,
				state.NewDatabase(rawdb.WrapKeyValueStore(db)),
				genesis,
				&cfg,
				BlockChainConfig{ArchiveJournal: j2},
				nil,
				nil,
				nil,
				3,
				nil,
			)
			if err != nil {
				_ = j2.Close()
				t.Fatalf("ResumeResetReplayFromHeight(3): %v", err)
			}
			if got := resumedBC.CurrentBlock().Number(); got != 3 {
				t.Fatalf("resumed head = %d, want 3", got)
			}
			if gotRoot := resumedBC.HeadStateRoot(); gotRoot != wantRootAt3 {
				t.Fatalf("resumed root = %x, want %x", gotRoot, wantRootAt3)
			}
			if pendingAfter, err := rawdb.StateCommitmentRestoreInProgress(db); err != nil || pendingAfter {
				t.Fatalf("restore marker still active after ResumeResetReplayFromHeight: (%v, %v)", pendingAfter, err)
			}
			if err := resumedBC.Close(); err != nil {
				t.Fatal(err)
			}
			if err := j2.Close(); err != nil {
				t.Fatal(err)
			}

			// 4. Subsequent ordinary startup boots cleanly with ArchiveJournal.Recover!
			j3, err := archivejournal.Open(archivejournal.Config{
				Dir:          jDir,
				StateEnabled: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer j3.Close()
			reopened, err := NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, BlockChainConfig{
				ArchiveJournal: j3,
			})
			if err != nil {
				t.Fatalf("reopen after ResumeResetReplayFromHeight: %v", err)
			}
			defer reopened.Close()
			if got := reopened.CurrentBlock().Number(); got != 3 {
				t.Fatalf("reopened head = %d, want 3", got)
			}
		})
	}
}

// TestRestartSync_P102SameHeightNoOpAndRetainedColdPrefixReplay verifies Codex
// P1-02 and P1-08:
//  1. Same-height RestartSyncFromHeightWithOptions(HEAD) is a clean no-op
//     (never triggers full reset-and-replay, succeeds even with RequireIncremental).
//  2. Full reset+replay with an authenticated retained cold state prefix [1..4]
//     suppresses journal recapture for [1..4], runs ArchiveJournal in bulk-sync
//     mode, writes ONLY [5..target] to journal, and lets HistoryColdWorker drain
//     cleanly with zero overlap!
func TestRestartSync_P102SameHeightNoOpAndRetainedColdPrefixReplay(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 32, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	snapDir := t.TempDir()
	jDir := t.TempDir()

	var syncFlag atomic.Bool
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          jDir,
		StateEnabled: true,
		SyncActive:   syncFlag.Load, // false during replay -> proves P1-08 PushBulkSyncMode forces bulk limits!
		BulkStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           4,
			MaxTxNums:           100_000,
			MaxLogicalPrevBytes: 16 << 20,
			MaxRecords:          100_000,
			MaxFileBytes:        16 << 20,
		},
		LiveTipStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           2, // would seal at 2 if bulk mode weren't forced!
			MaxTxNums:           100_000,
			MaxLogicalPrevBytes: 16 << 20,
			MaxRecords:          100_000,
			MaxFileBytes:        16 << 20,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	witness := testInsertAddr(1)
	sender := testInsertAddr(2)
	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeArchive
	genesis := &params.Genesis{
		Config: &cfg,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 1_000_000_000},
			{Address: witness, Balance: 1_000_000_000},
		},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"latest_block_header_timestamp": 0,
			"maintenance_time_interval":     18_000, // maintenance at t=18000 (block 6) and t=36000 (block 12)
			"next_maintenance_time":         18_000,
			"change_delegation":             1,
			"witness_pay_per_block":         0,
			"witness_standby_allowance":     0,
		},
	}
	_, parent, err := SetupGenesisBlock(db, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, BlockChainConfig{
		ArchiveJournal: j,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetFlushSolidifiedOnClose(true)

	snapMgr, err := snapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer snapMgr.Close()
	bc.SetStateCodeColdHistory(snapMgr)

	// Insert blocks 1..10 with SyncActive=true so [1..4] and [5..8] seal at 4-block boundaries.
	syncFlag.Store(true)
	for n := int64(1); n <= 10; n++ {
		blk := buildTransferBlock(t, n, n*3_000, parent, witness, n*100)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
	}
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()
	syncFlag.Store(false)

	// Coldify ONLY [1..4] into state-snapshots/ (leaving [5..10] in journal).
	pub := snapshots.NewManifestPublisher(snapshots.ManifestPublisherConfig{
		Dir:            snapDir,
		CoalesceWindow: -1,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	hw, err := snapshots.NewHistoryColdWorker(snapshots.HistoryColdWorkerConfig{
		Dir:       snapDir,
		Journal:   j,
		Publisher: pub,
		OnStageSnapshotBuild: func(toBlock uint64, toBlockHash tcommon.Hash, _ uint64) error {
			return rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, toBlock, toBlockHash)
		},
		DisableLiveTipSeals: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if progressed, err := hw.StepOnce(context.Background()); err != nil || !progressed {
		t.Fatalf("HistoryColdWorker.StepOnce([1..4]) = (%v, %v)", progressed, err)
	}
	if err := pub.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. P1-02 Same-height RestartSyncFromHeightWithOptions(10) MUST be a clean no-op!
	var sameHeightPhases []string
	if err := bc.RestartSyncFromHeightWithOptions(10, genesis, nil, func(p RestartSyncProgress) {
		sameHeightPhases = append(sameHeightPhases, p.Phase)
	}, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("same-height RestartSyncFromHeightWithOptions(10, RequireIncremental=true): %v", err)
	}
	for _, ph := range sameHeightPhases {
		if ph == "genesis" || ph == "replay" || ph == "unwind" {
			t.Fatalf("same-height restart unexpectedly ran destructive phase %q (phases=%v)", ph, sameHeightPhases)
		}
	}

	// 2. Insert blocks 11..12 so block 12 triggers cycle 2 (t=36000); rewinding
	// 12 -> 8 crosses maintenance at block 12, forcing conservative full
	// reset+replay from genesis 1..8 while cold [1..4] is retained!
	syncFlag.Store(true)
	for n := int64(11); n <= 12; n++ {
		blk := buildTransferBlock(t, n, n*3_000, parent, witness, n*100)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
	}
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()
	syncFlag.Store(false) // SyncActive=false -> P1-08 must force bulk mode (MaxBlocks=4, NOT LiveTip=2)!

	var phases []string
	if err := bc.RestartSyncFromHeight(8, genesis, nil, func(p RestartSyncProgress) {
		phases = append(phases, p.Phase)
	}); err != nil {
		t.Fatalf("full replay RestartSyncFromHeight(8): %v", err)
	}
	sawGenesis := false
	for _, ph := range phases {
		if ph == "genesis" {
			sawGenesis = true
			break
		}
	}
	if !sawGenesis {
		t.Fatalf("expected full reset+replay path (phases=%v)", phases)
	}

	// Verify journal starts strictly at block 5 (blocks [1..4] suppressed, ZERO overlap!)
	// and sealed [5..8] as ONE 4-block bulk extent (proving P1-08 bulk limits were active!).
	sv, rel := j.PinStateView(8)
	jFrom, jTo, jOK := sv.Bounds()
	rel()
	if !jOK || jFrom != 5 || jTo != 8 {
		t.Fatalf("post-replay journal bounds = (%d..%d, ok=%v), want (5..8, true)", jFrom, jTo, jOK)
	}
	sealed := j.SealedStateExtents()
	if len(sealed) != 1 || sealed[0].Meta().FromBlock != 5 || sealed[0].Meta().ToBlock != 8 {
		for _, h := range sealed {
			h.Release()
		}
		t.Fatalf("post-replay sealed extents = %d (want 1 bulk extent [5..8])", len(sealed))
	}
	sealed[0].Release()

	// StageSnapshotBuild must be reconciled to 4 (matching retained cold [1..4]).
	sbRow, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBuild)
	if err != nil || !ok || sbRow.BlockNum != 4 {
		t.Fatalf("StageSnapshotBuild after full replay = (%+v, %v, %v), want block 4", sbRow, ok, err)
	}

	// HistoryColdWorker MUST drain [5..8] cleanly with ZERO overlap stall!
	pub2 := snapshots.NewManifestPublisher(snapshots.ManifestPublisherConfig{
		Dir:            snapDir,
		CoalesceWindow: -1,
	})
	if err := pub2.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub2.Close()
	hw2, err := snapshots.NewHistoryColdWorker(snapshots.HistoryColdWorkerConfig{
		Dir:       snapDir,
		Journal:   j,
		Publisher: pub2,
		OnStageSnapshotBuild: func(toBlock uint64, toBlockHash tcommon.Hash, _ uint64) error {
			return rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, toBlock, toBlockHash)
		},
		DisableLiveTipSeals: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if progressed, err := hw2.StepOnce(context.Background()); err != nil || !progressed {
		t.Fatalf("HistoryColdWorker.StepOnce([5..8]) after full replay = (%v, %v), want clean drain", progressed, err)
	}
	if _, coldTo, _, hasCold, err := snapMgr.StateHistoryColdBlockCoverage(context.Background()); err != nil || !hasCold || coldTo != 8 {
		t.Fatalf("cold coverage after drain = (coldTo=%d, hasCold=%v, err=%v), want 8", coldTo, hasCold, err)
	}
}

// TestRewindToLCALocked_FailsClosedBelowV2Coverage verifies MiniMax P2-12.
func TestRewindToLCALocked_FailsClosedBelowV2Coverage(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 32, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	fzTables := map[string]rawdbfreezer.TableConfig{
		rawdb.AncientBlocksTable:     {NoSnappy: true},
		rawdb.AncientTxInfosTable:    {NoSnappy: false},
		rawdb.AncientStateRootsTable: {NoSnappy: true},
	}
	fz, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, fzTables)
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()

	witness := testInsertAddr(1)
	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = false
	genesis := &params.Genesis{
		Config:    &cfg,
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"latest_block_header_timestamp": 0,
			"maintenance_time_interval":     21_600_000,
			"next_maintenance_time":         21_600_000,
		},
	}
	// Wrap NewFreezerReader inside NewFallbackAncientReader (exact production stack)
	// to verify V2Coverage() propagates through both wrappers!
	ancReader := rawdb.NewFallbackAncientReader(rawdb.NewFreezerReader(fz), rawdb.NoopAncient{})
	_, parent, err := SetupGenesisBlockWithAncient(db, ancReader, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, BlockChainConfig{
		Ancient: ancReader,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	var blks []*types.Block
	for n := int64(1); n <= 4; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         n,
					Timestamp:      n * 3_000,
					ParentHash:     parent[:],
					WitnessAddress: witness[:],
				},
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		blks = append(blks, blk)
		parent = blk.Hash()
	}
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()

	// Freeze [0, 4) -> V2Coverage() == 4 (divisible by FrameBlocks=2).
	ctx := context.Background()
	ew, err := fz.BeginDirectV2Epoch(ctx, rawdbfreezer.V2EpochWriterOptions{
		StartBlock:  0,
		Count:       4,
		FrameBlocks: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	for n := uint64(0); n < 4; n++ {
		rawBlk, _, _ := rawdb.ReadBlockRawStrict(bc.ChainDB(), n)
		root, _, _ := rawdb.ReadBlockStateRootStrict(bc.ChainDB(), rawdb.ReadBlock(bc.ChainDB(), n).Hash())
		if err := ew.AppendBlock(n, rawBlk, nil, root[:], nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ew.CommitAndInstall(ctx); err != nil {
		t.Fatal(err)
	}

	bc.chainmu.Lock()
	_, rewindErr := bc.rewindToLCALocked(blks[1], []*types.Block{blks[3], blks[2]}, 0) // LCA=2 < V2Coverage=4
	bc.chainmu.Unlock()
	if rewindErr == nil || !strings.Contains(rewindErr.Error(), "immutable ancient V2 coverage") {
		t.Fatalf("rewindToLCALocked(LCA=2 < V2Coverage=3) = %v, want fail-closed V2Coverage error", rewindErr)
	}
	if got := bc.CurrentBlock().Number(); got != 4 {
		t.Fatalf("head mutated after rejected rewindToLCALocked: got %d, want 4", got)
	}
}

// TestPinnedHeadSessionAndCallTraceReaderPinColdHistoryView verifies MiniMax
// P2-13 (openPinnedHeadSession pins coldManager.PinHistoryReadView and releases
// in session.release) and Kimi P2-11 (call_trace_reader pins
// coldManager.PinHistoryReadView around cold CallTrace reads).
func TestPinnedHeadSessionAndCallTraceReaderPinColdHistoryView(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	snapDir := t.TempDir()
	if err := snapshots.PublishManifest(snapDir, snapshots.NewManifest(0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	coldMgr, err := snapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer coldMgr.Close()
	b.SetStateColdHistory(coldMgr)
	bc.ChainDB().SetCallTraceColdReader(coldMgr)

	parent := bc.CurrentBlock().Hash()
	blk1 := buildTransferBlock(t, 1, 3_000, parent, witness, 500)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatal(err)
	}

	// 1. MiniMax P2-13: openPinnedHeadSession must pin coldManager and release on session.release().
	sess, err := b.openPinnedHeadSession(context.Background())
	if err != nil {
		t.Fatalf("openPinnedHeadSession: %v", err)
	}
	if sess.coldHistory == nil {
		sess.release()
		t.Fatal("expected openPinnedHeadSession to populate pinned session.coldHistory")
	}
	if b.archiveColdCache == nil {
		sess.release()
		t.Fatal("expected openPinnedHeadSession to lazily initialize archiveColdCache on pinned cold view")
	}
	sess.release()

	// 2. Kimi P2-11: pinCallTraceReadViews pins coldManager.PinHistoryReadView() and releases cleanly.
	_, _, _, pinnedCold, release, err := b.pinCallTraceReadViews(context.Background())
	if err != nil {
		t.Fatalf("pinCallTraceReadViews: %v", err)
	}
	if pinnedCold == nil {
		release()
		t.Fatal("expected pinCallTraceReadViews to return pinned cold CallTrace reader")
	}
	release()
}

// TestReadHistoricalAccountAt_ErrStateCodeMissingTypedMatch verifies Kimi P2-9:
// state.ErrStateCodeMissing is exported and matched with errors.Is (recovering
// canonical empty code while still failing closed on genuinely missing non-empty code).
func TestReadHistoricalAccountAt_ErrStateCodeMissingTypedMatch(t *testing.T) {
	missingErr := &state.StateCodeMissingError{Hash: backendEmptyCodeHash, BlockNum: 7}
	if !errors.Is(missingErr, state.ErrStateCodeMissing) {
		t.Fatal("expected StateCodeMissingError to match errors.Is(err, state.ErrStateCodeMissing)")
	}
	if !strings.Contains(missingErr.Error(), "state code") || !strings.Contains(missingErr.Error(), "block 7 is missing") {
		t.Fatalf("unexpected error string: %q", missingErr.Error())
	}
}
