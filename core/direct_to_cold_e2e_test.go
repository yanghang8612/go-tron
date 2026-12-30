package core

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// ---------------------------------------------------------------------------
// Shared Greenfield Direct-to-Cold Test Harness & Adapters
// ---------------------------------------------------------------------------

type greenfieldSnapshotChainSource struct {
	chain *BlockChain
}

func (a *greenfieldSnapshotChainSource) DB() snapshots.AggregatorDB {
	return a.chain.DB()
}

func (a *greenfieldSnapshotChainSource) LatestSolidifiedBlockNum() int64 {
	return a.chain.DynProps().LatestSolidifiedBlockNum()
}

func (a *greenfieldSnapshotChainSource) CanonicalBlockHash(blockNum uint64) (tcommon.Hash, bool) {
	h, ok, err := a.CanonicalBlockHashStrict(blockNum)
	if err != nil {
		return tcommon.Hash{}, false
	}
	return h, ok
}

func (a *greenfieldSnapshotChainSource) CanonicalBlockHashStrict(blockNum uint64) (tcommon.Hash, bool, error) {
	if a == nil || a.chain == nil {
		return tcommon.Hash{}, false, nil
	}
	return rawdb.ReadBlockHashByNumberStrict(a.chain.ChainDB(), blockNum)
}

type greenfieldChainEpochSource struct {
	chain         *BlockChain
	segmentBlocks uint64

	mu             sync.Mutex
	blockByteSizes map[uint64]uint64
}

func newGreenfieldChainEpochSource(chain *BlockChain, segmentBlocks uint64) *greenfieldChainEpochSource {
	return &greenfieldChainEpochSource{
		chain:          chain,
		segmentBlocks:  segmentBlocks,
		blockByteSizes: make(map[uint64]uint64),
	}
}

func (s *greenfieldChainEpochSource) recordBlockBytes(blockNum, approxBytes uint64) {
	s.mu.Lock()
	s.blockByteSizes[blockNum] = approxBytes
	s.mu.Unlock()
}

func (s *greenfieldChainEpochSource) LatestSolidifiedBlockNum() int64 {
	return s.chain.DynProps().LatestSolidifiedBlockNum()
}

func (s *greenfieldChainEpochSource) DB() ethdb.KeyValueStore {
	return s.chain.DB()
}

func (s *greenfieldChainEpochSource) ReadBlockRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadBlockRawStrict(s.chain.DB(), number)
}

func (s *greenfieldChainEpochSource) ReadTransactionInfosRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadTransactionInfosRawStrict(s.chain.DB(), number)
}

func (s *greenfieldChainEpochSource) ReadBlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(s.chain.ChainDB(), number)
}

func (s *greenfieldChainEpochSource) ReadBlockStateRootRaw(hash tcommon.Hash) ([]byte, error) {
	data, _, err := rawdb.ReadBlockStateRootRawStrict(s.chain.ChainDB(), hash)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (s *greenfieldChainEpochSource) ReceiptLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return s.chain.ChainDB().EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock)
}

func (s *greenfieldChainEpochSource) DirectV2RawReadsOwned() bool {
	if s == nil || s.chain == nil {
		return false
	}
	owned, ok := s.chain.DB().(pointread.OwnedKeyValueReader)
	return ok && owned.GetReturnsOwnedBytes()
}

func (s *greenfieldChainEpochSource) OnEpochFrozen(epochEnd uint64) {
	var reclaimed uint64
	start := uint64(0)
	if epochEnd > s.segmentBlocks {
		start = epochEnd - s.segmentBlocks
	}
	s.mu.Lock()
	for n := start; n < epochEnd; n++ {
		if sz, ok := s.blockByteSizes[n]; ok {
			reclaimed += sz
			delete(s.blockByteSizes, n)
		}
	}
	s.mu.Unlock()
	s.chain.OnEpochFrozen(epochEnd, reclaimed)
}

func (s *greenfieldChainEpochSource) UnfrozenChainBytes() uint64 {
	return s.chain.UnfrozenChainBytes()
}

var _ chainfreezer.ChainEpochSource = (*greenfieldChainEpochSource)(nil)

// ---------------------------------------------------------------------------
// Forbidden Keyspace, Directory, and Waiting Helpers
// ---------------------------------------------------------------------------

// assertGreenfieldZeroForbiddenPebbleKeys verifies that ZERO legacy state
// history, call-trace, hot tx-index, or legacy stage progress rows exist
// anywhere in chaindata/ Pebble, except the exact block-zero aliases
// pinned before rolling expiry removes the genesis epoch.
func assertGreenfieldZeroForbiddenPebbleKeys(t testing.TB, db ethdb.Iteratee, pinnedGenesis ...*types.Block) {
	t.Helper()
	pinned := make(map[tcommon.Hash]bool)
	for _, genesis := range pinnedGenesis {
		if genesis == nil || genesis.Number() != 0 {
			t.Fatal("missing pinned genesis")
		}
		for _, tx := range genesis.Transactions() {
			hashes, n := rawdb.TransactionIndexHashes(tx)
			for _, hash := range hashes[:n] {
				pinned[hash] = true
			}
		}
	}
	if len(pinnedGenesis) > 0 && len(pinned) == 0 {
		t.Fatal("expected genesis transaction pins")
	}
	forbiddenPrefixes := [][]byte{
		[]byte("state-changeset-v2-"),
		[]byte("state-tx-range-v1-"),
		[]byte("state-change-posting-v4-"),
		[]byte("state-change-keys-v3-"),
		[]byte("state-history-chunk-"),
		[]byte("state-history-index-meta-v1-"),
		[]byte("call-trace-block-v1-"),
		[]byte("call-trace-posting-v1-"),
		[]byte("call-trace-meta-v1-"),
		[]byte("tx-"),
	}
	it := db.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		k := it.Key()
		for _, p := range forbiddenPrefixes {
			if bytes.HasPrefix(k, p) {
				if string(p) == "tx-" && len(k) == len(p)+tcommon.HashLength && len(it.Value()) == 8 && binary.BigEndian.Uint64(it.Value()) == 0 {
					hash := tcommon.BytesToHash(k[len(p):])
					if pinned[hash] {
						delete(pinned, hash)
						continue
					}
				}
				t.Fatalf("unexpected forbidden legacy key prefix %q in chaindata Pebble: %q", string(p), string(k))
			}
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterate chaindata Pebble keys: %v", err)
	}
	if len(pinned) != 0 {
		t.Fatalf("missing pinned genesis transaction indexes: %v", pinned)
	}
	if kv, ok := db.(ethdb.KeyValueReader); ok {
		for _, stage := range []rawdb.StageID{
			rawdb.StageTxLookup,
			rawdb.StageStateHistoryIndex,
			rawdb.StageCallTraceIndex,
		} {
			if _, present, err := rawdb.ReadStageProgressRow(kv, stage); err != nil {
				t.Fatalf("ReadStageProgressRow(%s): %v", stage, err)
			} else if present {
				t.Fatalf("unexpected legacy stage %s written to chaindata Pebble", stage)
			}
		}
	}
}

func assertGreenfieldHotRangePrunedAndGenesisPreserved(t *testing.T, db ethdb.KeyValueStore, lo, hi uint64, blockHashes map[uint64]tcommon.Hash) {
	t.Helper()
	hotChainDB := rawdb.NewChainDB(db, rawdb.NoopAncient{})
	// Genesis #0 MUST remain hot in chaindata/.
	if raw, ok, err := rawdb.ReadBlockRawStrict(db, 0); err != nil || !ok || len(raw) == 0 {
		t.Fatalf("genesis block #0 missing from hot chaindata: ok=%v len=%d err=%v", ok, len(raw), err)
	}
	if genHash, ok := blockHashes[0]; ok {
		if num, okNum, err := rawdb.ReadBlockNumberStrict(hotChainDB, genHash); err != nil || !okNum || num != 0 {
			t.Fatalf("genesis bh- missing from hot chaindata: num=%d ok=%v err=%v", num, okNum, err)
		}
		if sr, okSR, err := rawdb.ReadGenesisStateRootStrict(db); err != nil || !okSR || sr == (tcommon.Hash{}) {
			t.Fatalf("genesis-state-root missing from hot chaindata: root=%x ok=%v err=%v", sr, okSR, err)
		}
	}
	// [lo, hi] MUST be O(1) range-deleted from b-, tib-, bh-, bsr-.
	for n := lo; n <= hi; n++ {
		if raw, ok, err := rawdb.ReadBlockRawStrict(db, n); err != nil || ok || len(raw) != 0 {
			t.Fatalf("hot b-%d still present after O(1) DeleteRange: ok=%v len=%d err=%v", n, ok, len(raw), err)
		}
		if raw, ok, err := rawdb.ReadTransactionInfosRawStrict(db, n); err != nil || ok || len(raw) != 0 {
			t.Fatalf("hot tib-%d still present after O(1) DeleteRange: ok=%v len=%d err=%v", n, ok, len(raw), err)
		}
		if h, exists := blockHashes[n]; exists {
			if _, okNum, err := rawdb.ReadBlockNumberStrict(hotChainDB, h); err != nil || okNum {
				t.Fatalf("hot bh-(%d) still present after O(1) DeleteRange: ok=%v err=%v", n, okNum, err)
			}
			if _, okSR, err := rawdb.ReadBlockStateRootRawStrict(db, h); err != nil || okSR {
				t.Fatalf("hot bsr-(%d) still present after O(1) DeleteRange: ok=%v err=%v", n, okSR, err)
			}
		}
	}
}

func waitGreenfieldCondition(t testing.TB, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func greenfieldDirFilesWithSuffix(t testing.TB, dir, suffix string) []string {
	t.Helper()
	var out []string
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return nil
	}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), suffix) {
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
	sort.Strings(out)
	return out
}

func greenfieldDirBytes(dir string) uint64 {
	var total uint64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil && info.Size() > 0 {
			total += uint64(info.Size())
		}
		return nil
	})
	return total
}

func isGreenfieldHistoryRoutingKind(kind snapshots.SegmentKind) bool {
	switch kind {
	case snapshots.SegmentSystemHistoryRouting,
		snapshots.SegmentSmallSystemHistoryRouting,
		snapshots.SegmentMetadataHistoryRouting,
		snapshots.SegmentAccountHistoryRouting,
		snapshots.SegmentStorageHistoryRouting,
		snapshots.SegmentAuxiliaryKVHistoryRouting:
		return true
	default:
		return false
	}
}

// ---------------------------------------------------------------------------
// Real Signed Transactions, Signed Blocks & EventLog + CallTrace TVM Contracts
// ---------------------------------------------------------------------------

var (
	greenfieldCallerTopic0 = tcommon.Keccak256([]byte("GreenfieldCallerEvent(uint256)"))
	greenfieldCalleeTopic0 = tcommon.Keccak256([]byte("GreenfieldCalleeEvent(uint256)"))
)

func wrapGreenfieldDeployInitcode(runtime []byte) []byte {
	n := len(runtime)
	initcode := make([]byte, 0, 14+n)
	initcode = append(initcode,
		0x61, byte(n>>8), byte(n), // PUSH2 len
		0x60, 0x0e, // PUSH1 14 (offset of runtime)
		0x60, 0x00, // PUSH1 0  (destOffset)
		0x39,                      // CODECOPY
		0x61, byte(n>>8), byte(n), // PUSH2 len
		0x60, 0x00, // PUSH1 0
		0xf3, // RETURN
	)
	return append(initcode, runtime...)
}

// buildGreenfieldCalleeBytecode stores calldata[0:32] into slot 0 and emits
// LOG2(topic0=calleeTopic0, topic1=calldata[0:32], data=calldata[0:32]).
func buildGreenfieldCalleeBytecode() []byte {
	code := []byte{
		0x60, 0x00, // PUSH1 0
		0x35,       // CALLDATALOAD -> [v]
		0x80,       // DUP1         -> [v, v]
		0x60, 0x00, // PUSH1 0
		0x55,       // SSTORE(0, v) -> [v]
		0x80,       // DUP1         -> [v, v]
		0x60, 0x00, // PUSH1 0
		0x52, // MSTORE(0, v) -> [v]
		0x7f, // PUSH32 calleeTopic0
	}
	code = append(code, greenfieldCalleeTopic0.Bytes()...)
	code = append(code,
		0x60, 0x20, // PUSH1 32 (size)
		0x60, 0x00, // PUSH1 0  (offset)
		0xa2, // LOG2
		0x00, // STOP
	)
	return code
}

// buildGreenfieldCallerBytecode mutates slot 0, emits LOG2(callerTopic0, v, v),
// invokes calleeAddr via internal CALL (passing 32-byte v), and invokes
// precompile 0x06 (bn128Add) via STATICCALL with 128 zero bytes.
func buildGreenfieldCallerBytecode(calleeAddr tcommon.Address) []byte {
	calleeID := calleeAddr.AccountID()
	code := []byte{
		0x60, 0x00, // PUSH1 0
		0x35,       // CALLDATALOAD -> [v]
		0x80,       // DUP1
		0x60, 0x00, // PUSH1 0
		0x55,       // SSTORE(0, v)
		0x80,       // DUP1
		0x60, 0x00, // PUSH1 0
		0x52, // MSTORE(0, v) -> [v]
		0x7f, // PUSH32 callerTopic0
	}
	code = append(code, greenfieldCallerTopic0.Bytes()...)
	code = append(code,
		0x60, 0x20, // PUSH1 32
		0x60, 0x00, // PUSH1 0
		0xa2, // LOG2
		// CALL(gas=GAS, addr=calleeID, value=0, argsOff=0, argsLen=32, retOff=0, retLen=0)
		0x60, 0x00, // PUSH1 0 (retLen)
		0x60, 0x00, // PUSH1 0 (retOff)
		0x60, 0x20, // PUSH1 32 (argsLen)
		0x60, 0x00, // PUSH1 0 (argsOff)
		0x60, 0x00, // PUSH1 0 (value)
		0x73, // PUSH20 calleeID
	)
	code = append(code, calleeID[:]...)
	code = append(code,
		0x5a, // GAS
		0xf1, // CALL
		0x50, // POP
		// STATICCALL(gas=0xffff, addr=0x06, argsOff=32, argsLen=128, retOff=32, retLen=64)
		0x60, 0x40, // PUSH1 64
		0x60, 0x20, // PUSH1 32
		0x60, 0x80, // PUSH1 128
		0x60, 0x20, // PUSH1 32 (zeroed memory above [0:32])
		0x60, 0x06, // PUSH1 6 (bn128Add)
		0x61, 0xff, 0xff, // PUSH2 0xffff
		0xfa, // STATICCALL
		0x50, // POP
		0x00, // STOP
	)
	return code
}

func makeGreenfieldSignedTx(
	t testing.TB,
	signer *ecdsa.PrivateKey,
	refBlock *types.Block,
	ct corepb.Transaction_Contract_ContractType,
	param *anypb.Any,
	timestampMs, expirationMs, feeLimit int64,
) *corepb.Transaction {
	t.Helper()
	refNum := refBlock.Number()
	refHash := refBlock.Hash()
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{byte(refNum >> 8), byte(refNum)},
			RefBlockHash:  append([]byte(nil), refHash[8:16]...),
			Timestamp:     timestampMs,
			Expiration:    expirationMs,
			FeeLimit:      feeLimit,
			Contract: []*corepb.Transaction_Contract{{
				Type:      ct,
				Parameter: param,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	}
	tx := types.NewTransactionFromPB(pb)
	sig, err := crypto.Sign(tx.Hash().Bytes(), signer)
	if err != nil {
		t.Fatalf("crypto.Sign tx: %v", err)
	}
	pb.Signature = [][]byte{sig}
	return pb
}

func makeGreenfieldSignedBlock(
	t testing.TB,
	bc *BlockChain,
	engine *dpos.DPoS,
	witnessKeys map[tcommon.Address]*ecdsa.PrivateKey,
	num uint64,
	txs []*corepb.Transaction,
) *types.Block {
	t.Helper()
	parent := bc.CurrentBlock()
	ts := int64(num) * params.BlockProducedInterval
	skipSlots := int64(params.MaintenanceSkipSlots)
	if dp := bc.DynProps(); dp != nil {
		skipSlots = dp.MaintenanceSkipSlots()
	}
	slot := dpos.SlotForTime(ts, parent.Timestamp(), bc.GenesisTimestamp(), false, skipSlots)
	witnessAddr, err := engine.GetScheduledWitness(slot)
	if err != nil {
		t.Fatalf("GetScheduledWitness(block %d ts=%d): %v", num, ts, err)
	}
	wKey, ok := witnessKeys[witnessAddr]
	if !ok {
		t.Fatalf("no private key for scheduled witness %s at block %d", witnessAddr.Hex(), num)
	}
	txRoot, err := types.TransactionMerkleRoot(txs)
	if err != nil {
		t.Fatalf("TransactionMerkleRoot(block %d): %v", num, err)
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         int64(num),
				Timestamp:      ts,
				ParentHash:     parent.Hash().Bytes(),
				WitnessAddress: witnessAddr.Bytes(),
				TxTrieRoot:     txRoot.Bytes(),
			},
		},
		Transactions: txs,
	})
	if err := SignBlock(blk, wKey); err != nil {
		t.Fatalf("SignBlock(%d): %v", num, err)
	}
	return blk
}

// ---------------------------------------------------------------------------
// Full Greenfield Direct-to-Cold Stack Builder
// ---------------------------------------------------------------------------

type greenfieldStackOpts struct {
	rootDir            string
	witnessCount       int
	stateMaxBlocks     uint64
	callTraceEpoch     uint64
	callTraceTipChunk  uint64
	v2SegmentBlocks    uint64
	v2FrameBlocks      uint32
	v2MarginBlocks     uint64
	callTracesEnabled  bool
	buildEventLogs     bool
	externalizeLogs    bool
	historyMode        string
	historyWindowBlks  uint64
	blockExpiryWindow  uint64
	bpConfig           maintenance.BackpressureConfig
	disableMaintWorker bool
	disableLiveMicro   bool
	syncMinStep1Leaves int
	coldStateCovered   uint64
	coldCTCovered      uint64
	reopen             bool
	existingGenesis    *params.Genesis
	existingWitnessKey map[tcommon.Address]*ecdsa.PrivateKey
	existingSenderKey  *ecdsa.PrivateKey
	existingRecipient  tcommon.Address
}

type greenfieldStack struct {
	rootDir      string
	chaindataDir string
	ancientDir   string
	journalDir   string
	snapshotDir  string

	syncActive atomic.Bool

	kv          *pebbledb.Database
	fz          *rawdbfreezer.Freezer
	journal     *archivejournal.Journal
	publisher   *snapshots.ManifestPublisher
	verCache    *snapshots.ChainFreezerVerificationCache
	snapMgr     *snapshots.Manager
	bp          *maintenance.BackpressureController
	sched       *maintenance.ResourceScheduler
	histWorker  *snapshots.HistoryColdWorker
	ctWorker    *snapshots.CallTraceColdWorker
	eventPub    *chainfreezer.ManifestEventLogPublisher
	epochSource *greenfieldChainEpochSource
	epochRunner *chainfreezer.EpochRunner
	maintWorker *snapshots.ColdMaintenanceWorker

	genesis     *params.Genesis
	cfg         *params.ChainConfig
	sdb         *state.Database
	bc          *BlockChain
	engine      *dpos.DPoS
	backend     *TronBackend
	witnessKeys map[tcommon.Address]*ecdsa.PrivateKey
	senderKey   *ecdsa.PrivateKey
	senderAddr  tcommon.Address
	recipient   tcommon.Address

	lastFlushed atomic.Uint64
	closed      bool
}

func openGreenfieldStack(t testing.TB, opts greenfieldStackOpts) *greenfieldStack {
	t.Helper()
	if opts.rootDir == "" {
		opts.rootDir = t.TempDir()
	}
	if opts.witnessCount <= 0 {
		opts.witnessCount = 4
	}
	if opts.stateMaxBlocks == 0 {
		opts.stateMaxBlocks = 16
	}
	if opts.callTraceEpoch == 0 {
		opts.callTraceEpoch = 64
	}
	if opts.callTraceTipChunk == 0 {
		opts.callTraceTipChunk = 16
	}
	if opts.v2SegmentBlocks == 0 {
		opts.v2SegmentBlocks = 64
	}
	if opts.v2FrameBlocks == 0 {
		opts.v2FrameBlocks = 16
	}
	if opts.historyMode == "" {
		opts.historyMode = params.HistoryModeArchive
	}

	st := &greenfieldStack{
		rootDir:      opts.rootDir,
		chaindataDir: filepath.Join(opts.rootDir, "chaindata"),
		ancientDir:   filepath.Join(opts.rootDir, "ancient"),
		journalDir:   filepath.Join(opts.rootDir, "archive-journal"),
		snapshotDir:  filepath.Join(opts.rootDir, "state-snapshots"),
	}
	st.syncActive.Store(true)

	var err error
	st.kv, err = pebbledb.New(st.chaindataDir, 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}

	st.fz, err = rawdbfreezer.NewFreezer(st.ancientDir, "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		_ = st.kv.Close()
		t.Fatalf("NewFreezer: %v", err)
	}

	sealLimits := archivejournal.StateSealLimits{
		MaxBlocks:           opts.stateMaxBlocks,
		MaxTxNums:           100_000,
		MaxLogicalPrevBytes: 16 << 20,
		MaxRecords:          100_000,
		MaxFileBytes:        16 << 20,
	}
	st.journal, err = archivejournal.Open(archivejournal.Config{
		Dir:                     st.journalDir,
		StateEnabled:            true,
		CallTracesEnabled:       opts.callTracesEnabled,
		BulkStateLimits:         sealLimits,
		LiveTipStateLimits:      sealLimits,
		CallTraceEpochBlocks:    opts.callTraceEpoch,
		CallTraceTipChunkBlocks: opts.callTraceTipChunk,
		SyncActive:              st.syncActive.Load,
	})
	if err != nil {
		_ = st.fz.Close()
		_ = st.kv.Close()
		t.Fatalf("archivejournal.Open: %v", err)
	}

	if !opts.reopen {
		st.witnessKeys = make(map[tcommon.Address]*ecdsa.PrivateKey, opts.witnessCount)
		var (
			accounts  []params.GenesisAccount
			witnesses []params.GenesisWitness
		)
		for i := 0; i < opts.witnessCount; i++ {
			k, kerr := crypto.GenerateKey()
			if kerr != nil {
				t.Fatalf("GenerateKey witness %d: %v", i, kerr)
			}
			addr := crypto.PubkeyToAddress(&k.PublicKey)
			st.witnessKeys[addr] = k
			accounts = append(accounts, params.GenesisAccount{Address: addr, Balance: 99_000_000_000_000_000})
			witnesses = append(witnesses, params.GenesisWitness{
				Address:   addr,
				VoteCount: int64(10_000 - i),
				URL:       fmt.Sprintf("http://greenfield-sr-%d", i+1),
			})
		}
		st.senderKey, err = crypto.GenerateKey()
		if err != nil {
			t.Fatalf("GenerateKey sender: %v", err)
		}
		st.senderAddr = crypto.PubkeyToAddress(&st.senderKey.PublicKey)
		st.recipient = testInsertAddr(0x77)
		accounts = append(accounts,
			params.GenesisAccount{Address: st.senderAddr, Balance: 99_000_000_000_000_000},
			params.GenesisAccount{Address: st.recipient, Balance: 5_000_000},
		)

		st.cfg = cloneMainnetChainConfig()
		st.cfg.HistoryEnabled = true
		st.cfg.HistoryMode = opts.historyMode
		st.cfg.CallTracesEnabled = opts.callTracesEnabled

		st.genesis = &params.Genesis{
			Config:    st.cfg,
			Timestamp: 0,
			Accounts:  accounts,
			Witnesses: witnesses,
			DynamicProperties: map[string]int64{
				"next_maintenance_time":       1<<62 - 1,
				"allow_creation_of_contracts": 1,
				"allow_tvm_constantinople":    1,
				"allow_tvm_solidity059":       1,
				"allow_tvm_istanbul":          1,
				"energy_fee":                  100,
			},
		}
		if _, _, err := SetupGenesisBlock(st.kv, st.genesis); err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
	} else {
		st.genesis = opts.existingGenesis
		st.cfg = opts.existingGenesis.Config
		st.witnessKeys = opts.existingWitnessKey
		st.senderKey = opts.existingSenderKey
		st.senderAddr = crypto.PubkeyToAddress(&st.senderKey.PublicKey)
		st.recipient = opts.existingRecipient
	}

	st.sdb = state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(st.kv), state.DatabaseConfig{})
	st.bc, err = NewBlockChainWithConfig(st.kv, st.sdb, st.cfg, BlockChainConfig{
		Ancient:              rawdb.NewFreezerReader(st.fz),
		ArchiveJournal:       st.journal,
		ColdStateCovered:     opts.coldStateCovered,
		ColdCallTraceCovered: opts.coldCTCovered,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	st.bc.SetAsyncCommit(true)
	st.bc.SetFlushSolidifiedOnClose(false)

	st.engine = dpos.New(st.bc)
	st.bc.SetEngine(st.engine)

	if err := os.MkdirAll(st.snapshotDir, 0o755); err != nil {
		t.Fatalf("MkdirAll snapshotDir: %v", err)
	}
	st.verCache = snapshots.NewChainFreezerVerificationCache(st.snapshotDir)
	st.snapMgr, err = snapshots.OpenManagerWithChainVerificationCache(st.snapshotDir, st.verCache)
	if err != nil {
		t.Fatalf("OpenManagerWithChainVerificationCache: %v", err)
	}
	st.bc.SetStateCodeColdHistory(st.snapMgr)
	st.snapMgr.SetEventLogCanonicalSource(&greenfieldSnapshotChainSource{chain: st.bc})
	st.snapMgr.SetEventLogTxHashResolver(snapshots.NewChainDBEventLogTxHashResolver(st.bc.ChainDB()))
	st.bc.ChainDB().SetEventLogReader(st.snapMgr)
	st.bc.ChainDB().SetCallTraceColdReader(st.snapMgr)

	st.backend = NewTronBackend(st.bc, nil)
	st.backend.SetStateColdHistory(st.snapMgr)

	st.publisher = snapshots.NewManifestPublisher(snapshots.ManifestPublisherConfig{
		Dir:            st.snapshotDir,
		SyncActive:     st.syncActive.Load,
		CoalesceWindow: 10 * time.Millisecond,
	})

	st.epochSource = newGreenfieldChainEpochSource(st.bc, opts.v2SegmentBlocks)

	bpCfg := opts.bpConfig
	if bpCfg.PollInterval <= 0 {
		bpCfg.PollInterval = 20 * time.Millisecond
	}
	bpCfg.Probes = maintenance.BackpressureProbes{
		StateJournalBacklog: st.journal.StateJournalBacklog,
		CallTraceJournalBacklog: func() (uint64, uint64) {
			if !opts.callTracesEnabled {
				return 0, 0
			}
			return st.journal.CallTraceJournalBacklog()
		},
		ChainEpochBacklog: func() (uint64, uint64) {
			if st.epochRunner == nil {
				return 0, 0
			}
			return st.epochRunner.ChainEpochBacklog()
		},
		ChainDataPressure: st.kv.MaintenancePressure,
	}
	st.bp, err = maintenance.NewBackpressureController(bpCfg)
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	st.sched = maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:     3 << 30,
		SyncMaxCPUWorkers:  8,
		IdleMaxCPUWorkers:  12,
		SyncActive:         st.syncActive.Load,
		HasTier0Backlog:    st.bp.HasTier0Backlog,
		BackpressureActive: st.bp.HoldingFast,
		PollInterval:       10 * time.Millisecond,
	})
	st.bp.OnRelease(func() {
		st.sched.NotifyBudgetChanged()
	})

	if opts.buildEventLogs || opts.externalizeLogs {
		st.eventPub, err = chainfreezer.NewManifestEventLogPublisher(chainfreezer.ManifestEventLogPublisherConfig{
			Dir:               st.snapshotDir,
			Publisher:         st.publisher,
			Manager:           st.snapMgr,
			VerificationCache: st.verCache,
			DB:                st.kv,
			CanonicalHash: func(n uint64) (tcommon.Hash, bool, error) {
				return rawdb.ReadBlockHashByNumberStrict(st.bc.ChainDB(), n)
			},
			Priority: snapshots.PublishCoalesce,
		})
		if err != nil {
			t.Fatalf("NewManifestEventLogPublisher: %v", err)
		}
	}

	st.epochRunner = chainfreezer.NewEpochRunner(st.epochSource, st.fz, chainfreezer.EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   50 * time.Millisecond,
		TxCompactInterval:          50 * time.Millisecond,
		MarginBlocks:               opts.v2MarginBlocks,
		SegmentBlocks:              opts.v2SegmentBlocks,
		FrameBlocks:                opts.v2FrameBlocks,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             opts.buildEventLogs,
		ExternalizeV2ReceiptLogs:   opts.externalizeLogs,
		BlockExpiryWindow:          opts.blockExpiryWindow,
		Scheduler:                  st.sched,
		Backpressure:               st.bp,
		EventLogPublisher:          st.eventPub,
		SyncActive:                 st.syncActive.Load,
		EpochMemoryBytes:           256 << 20,
		EpochCPUWorkers:            2,
		EpochMinCPUWorkers:         1,
		TxCompactMemoryBytes:       64 << 20,
		TxCompactCPUWorkers:        1,
		TxCompactMinCPUWorkers:     1,
		IdleTxCompactRunThreshold:  2,
		MetricsNamespace:           "test/greenfield_e2e/epoch/",
	})

	st.histWorker, err = snapshots.NewHistoryColdWorker(snapshots.HistoryColdWorkerConfig{
		Dir:                 st.snapshotDir,
		Journal:             st.journal,
		Scheduler:           st.sched,
		Publisher:           st.publisher,
		Backpressure:        st.bp,
		SyncActive:          st.syncActive.Load,
		HistoryWindowBlocks: opts.historyWindowBlks,
		CurrentSolidifiedBlock: func() uint64 {
			if s := st.bc.DynProps().LatestSolidifiedBlockNum(); s > 0 {
				return uint64(s)
			}
			return 0
		},
		OnStageSnapshotBuild: func(toBlock uint64, toBlockHash tcommon.Hash, _ uint64) error {
			return rawdb.WriteStageProgressWithHash(st.kv, rawdb.StageSnapshotBuild, toBlock, toBlockHash)
		},
		DisableLiveTipSeals: opts.disableLiveMicro,
		PollInterval:        25 * time.Millisecond,
		ExpiryInterval:      25 * time.Millisecond,
		MemoryBytes:         256 << 20,
		CPUWorkers:          2,
		MinCPUWorkers:       1,
	})
	if err != nil {
		t.Fatalf("NewHistoryColdWorker: %v", err)
	}

	if opts.callTracesEnabled {
		st.ctWorker, err = snapshots.NewCallTraceColdWorker(snapshots.CallTraceColdWorkerConfig{
			Dir:          st.snapshotDir,
			Journal:      st.journal,
			Scheduler:    st.sched,
			Publisher:    st.publisher,
			Backpressure: st.bp,
			SyncActive:   st.syncActive.Load,
			OnStageCallTraceBuild: func(toBlock uint64, toBlockHash tcommon.Hash) error {
				return rawdb.WriteStageProgressWithHash(st.kv, rawdb.StageSnapshotCallTraceBuild, toBlock, toBlockHash)
			},
			PollInterval:  25 * time.Millisecond,
			MemoryBytes:   256 << 20,
			CPUWorkers:    2,
			MinCPUWorkers: 1,
		})
		if err != nil {
			t.Fatalf("NewCallTraceColdWorker: %v", err)
		}
	}

	if !opts.disableMaintWorker {
		syncLeaves := opts.syncMinStep1Leaves
		if syncLeaves <= 0 {
			syncLeaves = snapshots.DefaultMaintSyncMinStep1Leaves
		}
		st.maintWorker, err = snapshots.NewColdMaintenanceWorker(snapshots.ColdMaintenanceWorkerConfig{
			Dir:                      st.snapshotDir,
			Scheduler:                st.sched,
			Publisher:                st.publisher,
			SyncActive:               st.syncActive.Load,
			SyncMinStep1Leaves:       syncLeaves,
			SyncHistoryMemBytes:      256 << 20,
			SyncHistoryCPUWorkers:    2,
			IdleHistoryMemBytes:      512 << 20,
			IdleHistoryCPUWorkers:    2,
			CallTraceMergeMemBytes:   128 << 20,
			CallTraceMergeCPUWorkers: 2,
			RoutingMemBytes:          256 << 20,
			RoutingCPUWorkers:        2,
			PollInterval:             25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewColdMaintenanceWorker: %v", err)
		}
	}

	// Wire OnSolidifiedFlushed -> EpochRunner, HistoryColdWorker,
	// CallTraceColdWorker, and UnfrozenTxIndex.SealUpTo.
	st.bc.AddOnSolidifiedFlushed(func(flushedUpTo uint64) {
		st.lastFlushed.Store(flushedUpTo)
		if idx := st.bc.UnfrozenTxIndex(); idx != nil {
			idx.SealUpTo(flushedUpTo)
		}
		if st.epochRunner != nil {
			st.epochRunner.NotifyStageFinish(flushedUpTo)
			st.epochRunner.NotifySolidified(flushedUpTo)
		}
		if st.histWorker != nil {
			st.histWorker.NotifyWork()
		}
		if st.ctWorker != nil {
			st.ctWorker.NotifyWork()
		}
	})

	return st
}

func (st *greenfieldStack) startWorkers(t testing.TB) {
	t.Helper()
	if err := st.publisher.Start(); err != nil {
		t.Fatalf("publisher.Start: %v", err)
	}
	if err := st.histWorker.Start(); err != nil {
		t.Fatalf("histWorker.Start: %v", err)
	}
	if st.ctWorker != nil {
		if err := st.ctWorker.Start(); err != nil {
			t.Fatalf("ctWorker.Start: %v", err)
		}
	}
	if err := st.epochRunner.Start(); err != nil {
		t.Fatalf("epochRunner.Start: %v", err)
	}
	if st.maintWorker != nil {
		if err := st.maintWorker.Start(); err != nil {
			t.Fatalf("maintWorker.Start: %v", err)
		}
	}
}

func (st *greenfieldStack) stopWorkers() {
	if st.maintWorker != nil {
		_ = st.maintWorker.Stop()
	}
	if st.epochRunner != nil {
		_ = st.epochRunner.Stop()
	}
	if st.ctWorker != nil {
		_ = st.ctWorker.Stop()
	}
	if st.histWorker != nil {
		_ = st.histWorker.Stop()
	}
	if st.publisher != nil {
		_ = st.publisher.Close()
	}
	if st.sched != nil {
		_ = st.sched.Close()
	}
}

func (st *greenfieldStack) closeAll() {
	if st == nil || st.closed {
		return
	}
	st.closed = true
	st.stopWorkers()
	if st.eventPub != nil {
		_ = st.eventPub.Close()
	}
	if st.bc != nil {
		_ = st.bc.Close()
	}
	if st.snapMgr != nil {
		_ = st.snapMgr.Close()
	}
	if st.journal != nil {
		_ = st.journal.Close()
	}
	if st.fz != nil {
		_ = st.fz.Close()
	}
	if st.kv != nil {
		_ = st.kv.Close()
	}
}

func (st *greenfieldStack) insertSignedBlock(t testing.TB, num uint64, txs []*corepb.Transaction) *types.Block {
	t.Helper()
	blk := makeGreenfieldSignedBlock(t, st.bc, st.engine, st.witnessKeys, num, txs)
	rawBytes, _ := blk.Marshal()
	st.epochSource.recordBlockBytes(num, uint64(len(rawBytes))+uint64(len(txs))*128+96)
	if err := st.bc.InsertBlock(blk); err != nil {
		t.Fatalf("InsertBlock(%d): %v", num, err)
	}
	return blk
}

// ---------------------------------------------------------------------------
// Oracle Tracking for Full Live RPC Parity Across All 4 Storage Tiers
// ---------------------------------------------------------------------------

type greenfieldBlockOracle struct {
	blockHashes       map[uint64]tcommon.Hash
	wantBal           []int64
	wantBalAfterTx0   map[uint64]int64 // multi-tx blocks: balance right after tx[0] (before tx[2])
	wantCallerSlot0   []uint64
	wantCalleeSlot0   []uint64
	wantTxHashes      map[uint64][]tcommon.Hash
	wantMultiTxBlocks []uint64
	wantLogCountByBlk map[uint64]int
	wantCallerLogBlks map[uint64]uint64 // block -> emitted uint64 value
	wantCalleeLogBlks map[uint64]uint64
	calleeContract    tcommon.Address
	callerContract    tcommon.Address
	calleeDeployBlock uint64
	callerDeployBlock uint64
	recipCTCount      int
	callerCTCount     int
	calleeCTCount     int
	precompileCTCount int
	curBal            int64
	curCallerSlot0    uint64
	curCalleeSlot0    uint64
}

func newGreenfieldOracle(totalBlocks uint64, initBal int64, genHash tcommon.Hash) *greenfieldBlockOracle {
	o := &greenfieldBlockOracle{
		blockHashes:       map[uint64]tcommon.Hash{0: genHash},
		wantBal:           make([]int64, totalBlocks+1),
		wantBalAfterTx0:   make(map[uint64]int64),
		wantCallerSlot0:   make([]uint64, totalBlocks+1),
		wantCalleeSlot0:   make([]uint64, totalBlocks+1),
		wantTxHashes:      make(map[uint64][]tcommon.Hash),
		wantLogCountByBlk: make(map[uint64]int),
		wantCallerLogBlks: make(map[uint64]uint64),
		wantCalleeLogBlks: make(map[uint64]uint64),
		curBal:            initBal,
	}
	o.wantBal[0] = initBal
	return o
}

func (o *greenfieldBlockOracle) buildAndInsertBlock(t testing.TB, st *greenfieldStack, num uint64) *types.Block {
	t.Helper()
	parent := st.bc.CurrentBlock()
	ts := int64(num) * params.BlockProducedInterval
	exp := ts + 3_600_000

	var txs []*corepb.Transaction

	switch {
	case num == 1:
		// Block 1: deploy calleeContract + initial transfer.
		createAny, err := anypb.New(&contractpb.CreateSmartContract{
			OwnerAddress: st.senderAddr.Bytes(),
			NewContract: &contractpb.SmartContract{
				OriginAddress: st.senderAddr.Bytes(),
				Bytecode:      wrapGreenfieldDeployInitcode(buildGreenfieldCalleeBytecode()),
			},
		})
		if err != nil {
			t.Fatalf("anypb callee create: %v", err)
		}
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: st.senderAddr.Bytes(),
			ToAddress:    st.recipient.Bytes(),
			Amount:       1000,
		})
		txs = append(txs,
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_CreateSmartContract, createAny, ts, exp, 50_000_000),
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_TransferContract, trAny, ts+1, exp, 0),
		)
		o.curBal += 1000
		o.recipCTCount++
		o.calleeCTCount++ // creation hit

	case num == 2:
		// Block 2: deploy callerContract referencing calleeContract + transfer.
		createAny, err := anypb.New(&contractpb.CreateSmartContract{
			OwnerAddress: st.senderAddr.Bytes(),
			NewContract: &contractpb.SmartContract{
				OriginAddress: st.senderAddr.Bytes(),
				Bytecode:      wrapGreenfieldDeployInitcode(buildGreenfieldCallerBytecode(o.calleeContract)),
			},
		})
		if err != nil {
			t.Fatalf("anypb caller create: %v", err)
		}
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: st.senderAddr.Bytes(),
			ToAddress:    st.recipient.Bytes(),
			Amount:       2000,
		})
		txs = append(txs,
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_CreateSmartContract, createAny, ts, exp, 50_000_000),
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_TransferContract, trAny, ts+1, exp, 0),
		)
		o.curBal += 2000
		o.recipCTCount++
		o.callerCTCount++ // creation hit

	case num%17 == 0:
		// Empty block (0 txs): verifies gap-free framing across all streams!

	case num%4 == 0:
		// Multi-tx block: Transfer #1 -> TriggerSmartContract(caller) -> Transfer #2.
		// Allows exact intra-block AsOf(txNum) verification across all 4 tiers!
		amt1 := int64(num * 10)
		amt2 := int64(num*10 + 7)
		tr1Any, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: st.senderAddr.Bytes(),
			ToAddress:    st.recipient.Bytes(),
			Amount:       amt1,
		})
		val := num * 100
		var calldata [32]byte
		binary.BigEndian.PutUint64(calldata[24:], val)
		trigAny, _ := anypb.New(&contractpb.TriggerSmartContract{
			OwnerAddress:    st.senderAddr.Bytes(),
			ContractAddress: o.callerContract.Bytes(),
			Data:            calldata[:],
		})
		tr2Any, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: st.senderAddr.Bytes(),
			ToAddress:    st.recipient.Bytes(),
			Amount:       amt2,
		})
		txs = append(txs,
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_TransferContract, tr1Any, ts, exp, 0),
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_TriggerSmartContract, trigAny, ts+1, exp, 50_000_000),
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_TransferContract, tr2Any, ts+2, exp, 0),
		)
		o.wantBalAfterTx0[num] = o.curBal + amt1
		o.curBal += amt1 + amt2
		o.curCallerSlot0 = val
		o.curCalleeSlot0 = val
		o.wantMultiTxBlocks = append(o.wantMultiTxBlocks, num)
		o.wantLogCountByBlk[num] = 2
		o.wantCallerLogBlks[num] = val
		o.wantCalleeLogBlks[num] = val
		o.recipCTCount += 2
		o.callerCTCount++
		o.calleeCTCount++
		o.precompileCTCount++

	default:
		amt := int64(num * 5)
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: st.senderAddr.Bytes(),
			ToAddress:    st.recipient.Bytes(),
			Amount:       amt,
		})
		txs = append(txs,
			makeGreenfieldSignedTx(t, st.senderKey, parent, corepb.Transaction_Contract_TransferContract, trAny, ts, exp, 0),
		)
		o.curBal += amt
		o.recipCTCount++
	}

	blk := st.insertSignedBlock(t, num, txs)
	o.blockHashes[num] = blk.Hash()
	o.wantBal[num] = o.curBal
	o.wantCallerSlot0[num] = o.curCallerSlot0
	o.wantCalleeSlot0[num] = o.curCalleeSlot0
	for _, tx := range blk.Transactions() {
		o.wantTxHashes[num] = append(o.wantTxHashes[num], types.CanonicalJavaTransactionHash(tx))
	}

	if num == 1 {
		st.bc.WaitForCommitSettled()
		infos, err := st.backend.GetTransactionInfoByBlockNum(1)
		if err != nil || len(infos) < 1 || len(infos[0].ContractAddress) != tcommon.AddressLength {
			t.Fatalf("block 1 callee deploy receipt missing: infos=%+v err=%v", infos, err)
		}
		o.calleeContract = tcommon.BytesToAddress(infos[0].ContractAddress)
		o.calleeDeployBlock = 1
	} else if num == 2 {
		st.bc.WaitForCommitSettled()
		infos, err := st.backend.GetTransactionInfoByBlockNum(2)
		if err != nil || len(infos) < 1 || len(infos[0].ContractAddress) != tcommon.AddressLength {
			t.Fatalf("block 2 caller deploy receipt missing: infos=%+v err=%v", infos, err)
		}
		o.callerContract = tcommon.BytesToAddress(infos[0].ContractAddress)
		o.callerDeployBlock = 2
	}
	return blk
}

// verifyFullRPCParity asserts exact live RPC parity across ALL heights [0..head]:
//   - GetBalanceAt + GetStorageAtBlock (caller & callee) at EVERY height [0..head]
//   - Intra-block AsOf(txNum) balance verification on sampleBlocks across all tiers
//   - GetTransactionByID + GetTransactionInfoByID (including externalized logs) at EVERY height
//   - CallTraceReader: IterateAddressCallTraces (asc + desc + cursor) & FindContractCreation
//   - EventLog queries (GetLogs): full range, cold-only, straddling cold+hot, hot-only, topic-filtered
func verifyFullRPCParity(
	t *testing.T,
	st *greenfieldStack,
	o *greenfieldBlockOracle,
	head uint64,
	asOfSampleBlocks []uint64,
	coldEventBoundary uint64,
	phase string,
) {
	t.Helper()
	ctx := context.Background()

	// 1. Historical balance & storage slot 0 parity at EVERY SINGLE HEIGHT [0..head].
	for h := uint64(0); h <= head; h++ {
		bal, err := st.backend.GetBalanceAt(st.recipient, h)
		if err != nil {
			t.Fatalf("[%s] GetBalanceAt(recipient, %d): %v", phase, h, err)
		}
		if bal != o.wantBal[h] {
			t.Fatalf("[%s] GetBalanceAt(recipient, %d) = %d, want %d", phase, h, bal, o.wantBal[h])
		}
		if h >= o.callerDeployBlock {
			gotCaller, err := st.backend.GetStorageAtBlock(o.callerContract, tcommon.Hash{}, h)
			if err != nil {
				t.Fatalf("[%s] GetStorageAtBlock(caller, 0, %d): %v", phase, h, err)
			}
			var wantBytes [32]byte
			binary.BigEndian.PutUint64(wantBytes[24:], o.wantCallerSlot0[h])
			if gotCaller != tcommon.BytesToHash(wantBytes[:]) {
				t.Fatalf("[%s] caller slot0 at height %d = %x, want %x", phase, h, gotCaller, wantBytes)
			}
		}
		if h >= o.calleeDeployBlock {
			gotCallee, err := st.backend.GetStorageAtBlock(o.calleeContract, tcommon.Hash{}, h)
			if err != nil {
				t.Fatalf("[%s] GetStorageAtBlock(callee, 0, %d): %v", phase, h, err)
			}
			var wantBytes [32]byte
			binary.BigEndian.PutUint64(wantBytes[24:], o.wantCalleeSlot0[h])
			if gotCallee != tcommon.BytesToHash(wantBytes[:]) {
				t.Fatalf("[%s] callee slot0 at height %d = %x, want %x", phase, h, gotCallee, wantBytes)
			}
		}
	}

	// 2. Intra-block AsOf(txNum) historical state reads across all 4 storage tiers!
	//    For each sampled multi-tx block h (tx0=transfer1, tx1=contract trigger, tx2=transfer2):
	//    - State at BeginTxNum (after tx0, before tx1/tx2) MUST have balance == wantBalAfterTx0[h]
	//      and caller slot0 == wantCallerSlot0[h-1]!
	//    - State at BeginTxNum+1 (after tx1, before tx2) MUST have balance == wantBalAfterTx0[h]
	//      and caller slot0 == wantCallerSlot0[h]!
	//    - TraceTransaction(tx1) via AsOf(txNum) jump MUST succeed cleanly!
	for _, h := range asOfSampleBlocks {
		wantMidBal, ok := o.wantBalAfterTx0[h]
		if !ok {
			t.Fatalf("[%s] sample block %d is not a multi-tx block", phase, h)
		}
		// Intra-block AsOf(txNum) inside block h requires opening the archive session
		// at parent block h-1 (mirroring TraceTransactionContext) so hot history range
		// includes block h's own changes [h..head]!
		session, err := st.backend.archiveStateAt(h-1, ctx)
		if err != nil {
			t.Fatalf("[%s] archiveStateAt(%d): %v", phase, h-1, err)
		}
		tr, found, err := session.reader.StateTxRangeForBlock(h)
		if err != nil || !found || tr == nil || tr.BeginTxNum == 0 {
			session.Close()
			t.Fatalf("[%s] StateTxRangeForBlock(%d) = (%+v, found=%v, err=%v)", phase, h, tr, found, err)
		}
		// AsOf(BeginTxNum): immediately after tx0 (Transfer #1), before tx1 & tx2!
		sdAfterTx0, err := st.backend.archiveExecutionStateAtTxNumInSession(session.headRoot, h, session.reader, h, tr.BeginTxNum, session)
		if err != nil {
			session.Close()
			t.Fatalf("[%s] archiveExecutionStateAtTxNum(%d, tx0=%d): %v", phase, h, tr.BeginTxNum, err)
		}
		gotMidBal := sdAfterTx0.GetBalance(st.recipient)
		if gotMidBal != wantMidBal {
			session.Close()
			t.Fatalf("[%s] AsOf(blk=%d txNum=%d after tx0) balance = %d, want %d (prev=%d end=%d)",
				phase, h, tr.BeginTxNum, gotMidBal, wantMidBal, o.wantBal[h-1], o.wantBal[h])
		}
		gotPreSlot := sdAfterTx0.GetState(o.callerContract, tcommon.Hash{})
		var wantPreSlot [32]byte
		binary.BigEndian.PutUint64(wantPreSlot[24:], o.wantCallerSlot0[h-1])
		if gotPreSlot != tcommon.BytesToHash(wantPreSlot[:]) {
			session.Close()
			t.Fatalf("[%s] AsOf(blk=%d txNum=%d after tx0) caller slot0 = %x, want %x",
				phase, h, tr.BeginTxNum, gotPreSlot, wantPreSlot)
		}
		// AsOf(BeginTxNum+1): immediately after tx1 (contract trigger), before tx2!
		sdAfterTx1, err := st.backend.archiveExecutionStateAtTxNumInSession(session.headRoot, h, session.reader, h, tr.BeginTxNum+1, session)
		if err != nil {
			session.Close()
			t.Fatalf("[%s] archiveExecutionStateAtTxNum(%d, tx1=%d): %v", phase, h, tr.BeginTxNum+1, err)
		}
		gotPostTrigSlot := sdAfterTx1.GetState(o.callerContract, tcommon.Hash{})
		var wantPostTrigSlot [32]byte
		binary.BigEndian.PutUint64(wantPostTrigSlot[24:], o.wantCallerSlot0[h])
		if gotPostTrigSlot != tcommon.BytesToHash(wantPostTrigSlot[:]) {
			session.Close()
			t.Fatalf("[%s] AsOf(blk=%d txNum=%d after tx1) caller slot0 = %x, want %x",
				phase, h, tr.BeginTxNum+1, gotPostTrigSlot, wantPostTrigSlot)
		}
		if gotBalAfterTx1 := sdAfterTx1.GetBalance(st.recipient); gotBalAfterTx1 != wantMidBal {
			session.Close()
			t.Fatalf("[%s] AsOf(blk=%d txNum=%d after tx1) balance = %d, want %d",
				phase, h, tr.BeginTxNum+1, gotBalAfterTx1, wantMidBal)
		}
		session.Close()

		// Also exercise end-to-end TraceTransaction (which invokes tryTraceTransactionAsOfTxNum).
		txHashes := o.wantTxHashes[h]
		if len(txHashes) >= 2 {
			hitsBefore := traceTxAsOfJumpHitsCounter.Snapshot().Count()
			if _, err := st.backend.TraceTransactionContext(ctx, txHashes[1], nil); err != nil {
				t.Fatalf("[%s] TraceTransaction(blk=%d tx1=%s): %v", phase, h, txHashes[1].Hex(), err)
			}
			if gotHits := traceTxAsOfJumpHitsCounter.Snapshot().Count(); gotHits <= hitsBefore {
				t.Fatalf("[%s] TraceTransaction(blk=%d tx1=%s) did not hit AsOf(txNum) jump (before=%d after=%d)",
					phase, h, txHashes[1].Hex(), hitsBefore, gotHits)
			}
		}
	}

	// 3. Transaction lookup & receipt (including externalized EventLog hydration) at EVERY height [1..head].
	for h := uint64(1); h <= head; h++ {
		hashes := o.wantTxHashes[h]
		for idx, txHash := range hashes {
			tx, err := st.backend.GetTransactionByID(txHash)
			if err != nil || tx == nil {
				t.Fatalf("[%s] GetTransactionByID(blk=%d idx=%d %s): tx=%v err=%v", phase, h, idx, txHash.Hex(), tx, err)
			}
			info, err := st.backend.GetTransactionInfoByID(txHash)
			if err != nil || info == nil || uint64(info.BlockNumber) != h {
				t.Fatalf("[%s] GetTransactionInfoByID(blk=%d idx=%d %s): info=%+v err=%v", phase, h, idx, txHash.Hex(), info, err)
			}
			if _, hasTriggerLogs := o.wantCallerLogBlks[h]; hasTriggerLogs && idx == 1 {
				if len(info.Log) != 2 {
					t.Fatalf("[%s] GetTransactionInfoByID(blk=%d trigger tx) log count = %d, want 2 (externalized logs must rehydrate)",
						phase, h, len(info.Log))
				}
			}
		}
	}

	// 4. CallTraceReader parity: IterateAddressCallTraces (asc + desc + cursor) & FindContractCreation.
	ctCov, err := st.backend.CallTraceCoverage()
	if err != nil {
		t.Fatalf("[%s] CallTraceCoverage: %v", phase, err)
	}
	if !ctCov.Enabled || !ctCov.HasData || ctCov.FromBlock != 1 || ctCov.ToBlock != head {
		t.Fatalf("[%s] CallTraceCoverage = %+v, want Enabled=true HasData=true [1,%d]", phase, ctCov, head)
	}
	var recipAsc []rawdb.CallTraceHit
	if err := st.backend.IterateAddressCallTraces(ctx, st.recipient.AccountID(), 1, head, 0, false, 0, false, func(hit rawdb.CallTraceHit) (bool, error) {
		recipAsc = append(recipAsc, hit)
		return true, nil
	}); err != nil {
		t.Fatalf("[%s] IterateAddressCallTraces(recipient asc): %v", phase, err)
	}
	if len(recipAsc) != o.recipCTCount {
		t.Fatalf("[%s] recipient CallTrace asc count = %d, want %d", phase, len(recipAsc), o.recipCTCount)
	}
	var recipDesc []rawdb.CallTraceHit
	if err := st.backend.IterateAddressCallTraces(ctx, st.recipient.AccountID(), 1, head, 0, true, recipAsc[len(recipAsc)-1].TxNum, true, func(hit rawdb.CallTraceHit) (bool, error) {
		recipDesc = append(recipDesc, hit)
		return true, nil
	}); err != nil {
		t.Fatalf("[%s] IterateAddressCallTraces(recipient desc): %v", phase, err)
	}
	if len(recipDesc) != len(recipAsc)-1 {
		t.Fatalf("[%s] recipient CallTrace desc cursor count = %d, want %d", phase, len(recipDesc), len(recipAsc)-1)
	}

	var calleeHits []rawdb.CallTraceHit
	if err := st.backend.IterateAddressCallTraces(ctx, o.calleeContract.AccountID(), 1, head, 0, false, 0, false, func(hit rawdb.CallTraceHit) (bool, error) {
		calleeHits = append(calleeHits, hit)
		return true, nil
	}); err != nil {
		t.Fatalf("[%s] IterateAddressCallTraces(callee): %v", phase, err)
	}
	if len(calleeHits) != o.calleeCTCount {
		t.Fatalf("[%s] callee internal-call CallTrace count = %d, want %d", phase, len(calleeHits), o.calleeCTCount)
	}

	var precompileAddr tcommon.Address
	precompileAddr[0] = 0x41
	precompileAddr[20] = 0x06
	var precompileHits []rawdb.CallTraceHit
	if err := st.backend.IterateAddressCallTraces(ctx, precompileAddr.AccountID(), 1, head, rawdb.CallTraceRolePrecompile, false, 0, false, func(hit rawdb.CallTraceHit) (bool, error) {
		precompileHits = append(precompileHits, hit)
		return true, nil
	}); err != nil {
		t.Fatalf("[%s] IterateAddressCallTraces(precompile 0x06): %v", phase, err)
	}
	if len(precompileHits) != o.precompileCTCount {
		t.Fatalf("[%s] precompile 0x06 CallTrace count = %d, want %d", phase, len(precompileHits), o.precompileCTCount)
	}

	cHit, cFound, cAvail, err := st.backend.FindContractCreation(ctx, o.calleeContract.AccountID())
	if err != nil || !cFound || !cAvail || cHit.BlockNum != o.calleeDeployBlock {
		t.Fatalf("[%s] FindContractCreation(callee) = (%+v, found=%v, avail=%v, err=%v), want blk %d",
			phase, cHit, cFound, cAvail, err, o.calleeDeployBlock)
	}
	cHit2, cFound2, cAvail2, err := st.backend.FindContractCreation(ctx, o.callerContract.AccountID())
	if err != nil || !cFound2 || !cAvail2 || cHit2.BlockNum != o.callerDeployBlock {
		t.Fatalf("[%s] FindContractCreation(caller) = (%+v, found=%v, avail=%v, err=%v), want blk %d",
			phase, cHit2, cFound2, cAvail2, err, o.callerDeployBlock)
	}

	// 5. EventLog queries (GetLogs): full [0..head], cold-only, straddling cold+hot, hot-only, topic-filtered!
	countExpectedLogs := func(lo, hi uint64, addrFilter *tcommon.Address) int {
		total := 0
		for b := lo; b <= hi; b++ {
			if _, ok := o.wantCallerLogBlks[b]; !ok {
				continue
			}
			if addrFilter == nil {
				total += 2
			} else if *addrFilter == o.callerContract || *addrFilter == o.calleeContract {
				total++
			}
		}
		return total
	}
	checkGetLogs := func(label string, lo, hi uint64, addrs []tcommon.Address, topics [][]tcommon.Hash, wantCount int) []*jsonrpc.RPCLog {
		from := lo
		to := hi
		logs, err := st.backend.GetLogsContext(ctx, jsonrpc.LogFilter{
			FromBlock: &from,
			ToBlock:   &to,
			Addresses: addrs,
			Topics:    topics,
		})
		if err != nil {
			t.Fatalf("[%s] GetLogs(%s [%d,%d]): %v", phase, label, lo, hi, err)
		}
		if len(logs) != wantCount {
			t.Fatalf("[%s] GetLogs(%s [%d,%d]) count = %d, want %d", phase, label, lo, hi, len(logs), wantCount)
		}
		return logs
	}
	checkGetLogs("full-range", 0, head, nil, nil, countExpectedLogs(0, head, nil))
	if coldEventBoundary > 1 {
		checkGetLogs("cold-only", 1, coldEventBoundary, nil, nil, countExpectedLogs(1, coldEventBoundary, nil))
		straddleLo := uint64(1)
		if coldEventBoundary > 20 {
			straddleLo = coldEventBoundary - 20
		}
		checkGetLogs("straddle-cold-hot", straddleLo, head, nil, nil, countExpectedLogs(straddleLo, head, nil))
		if coldEventBoundary < head {
			checkGetLogs("hot-only", coldEventBoundary+1, head, nil, nil, countExpectedLogs(coldEventBoundary+1, head, nil))
		}
	}
	// Topic-filtered query across full range (callerContract + callerTopic0).
	callerLogs := checkGetLogs(
		"caller-topic0",
		0, head,
		[]tcommon.Address{o.callerContract},
		[][]tcommon.Hash{{greenfieldCallerTopic0}},
		countExpectedLogs(0, head, &o.callerContract),
	)
	wantCallerTopic0Hex := "0x" + strings.TrimPrefix(greenfieldCallerTopic0.Hex(), "0x")
	for _, rl := range callerLogs {
		if len(rl.Topics) != 2 || rl.Topics[0] != wantCallerTopic0Hex {
			t.Fatalf("[%s] unexpected caller RPCLog topics: %+v (want topic0=%s)", phase, rl.Topics, wantCallerTopic0Hex)
		}
	}
	// Exact topic1 point query for a cold block and a hot block.
	for _, blkNum := range asOfSampleBlocks {
		val, ok := o.wantCalleeLogBlks[blkNum]
		if !ok {
			continue
		}
		var topic1 [32]byte
		binary.BigEndian.PutUint64(topic1[24:], val)
		got := checkGetLogs(
			fmt.Sprintf("callee-topic1-blk-%d", blkNum),
			0, head,
			[]tcommon.Address{o.calleeContract},
			[][]tcommon.Hash{{greenfieldCalleeTopic0}, {tcommon.BytesToHash(topic1[:])}},
			1,
		)
		wantBlkHex := fmt.Sprintf("0x%x", blkNum)
		if got[0].BlockNumber != wantBlkHex {
			t.Fatalf("[%s] topic1 query blk=%d returned block %s, want %s", phase, blkNum, got[0].BlockNumber, wantBlkHex)
		}
	}
}

// ---------------------------------------------------------------------------
// Test 1: Full Multi-Epoch Greenfield Archive + CallTraces Pipeline
// ---------------------------------------------------------------------------

func TestGreenfieldDirectToCold_FullMultiEpochArchiveAndCallTracesPipeline(t *testing.T) {
	const (
		stateMaxBlocks uint64 = 16
		epochBlocks    uint64 = 64
		frameBlocks    uint32 = 16
		phaseABlocks   uint64 = 196
		totalBlocks    uint64 = 220
	)

	st := openGreenfieldStack(t, greenfieldStackOpts{
		witnessCount:      4,
		stateMaxBlocks:    stateMaxBlocks,
		callTraceEpoch:    epochBlocks,
		callTraceTipChunk: 16,
		v2SegmentBlocks:   epochBlocks,
		v2FrameBlocks:     frameBlocks,
		v2MarginBlocks:    0,
		callTracesEnabled: true,
		buildEventLogs:    true,
		externalizeLogs:   true,
		historyMode:       params.HistoryModeArchive,
		disableLiveMicro:  true, // keep active tail unsealed until we choose to inspect 4 tiers
		bpConfig: maintenance.BackpressureConfig{
			Enabled:               true,
			StateJournalHighSteps: 16,
			StateJournalLowSteps:  8,
			CallTraceHighEpochs:   4,
			CallTraceLowEpochs:    2,
			ChainEpochHighEpochs:  4,
			ChainEpochLowEpochs:   2,
		},
	})
	defer st.closeAll()
	st.startWorkers(t)

	oracle := newGreenfieldOracle(totalBlocks, 5_000_000, st.bc.genesisBlock.Hash())

	// Concurrent -race live RPC readers active throughout block insertion + coldification!
	stopReaders := make(chan struct{})
	readerErrCh := make(chan error, 8)
	var readerWG sync.WaitGroup
	for i := 0; i < 2; i++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			ctx := context.Background()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				ah := st.bc.archiveHead.Load()
				if ah == nil || ah.Number() < 8 {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				h := ah.Number()
				if _, err := st.backend.GetBalanceAt(st.recipient, 1); err != nil {
					select {
					case readerErrCh <- fmt.Errorf("concurrent GetBalanceAt(1) at head %d: %w", h, err):
					default:
					}
					return
				}
				if _, err := st.backend.GetBalanceAt(st.recipient, h); err != nil {
					select {
					case readerErrCh <- fmt.Errorf("concurrent GetBalanceAt(%d): %w", h, err):
					default:
					}
					return
				}
				if err := st.backend.IterateAddressCallTraces(ctx, st.recipient.AccountID(), 1, h, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
					return true, nil
				}); err != nil {
					select {
					case readerErrCh <- fmt.Errorf("concurrent IterateAddressCallTraces [1,%d]: %w", h, err):
					default:
					}
					return
				}
			}
		}()
	}

	// Phase A1: Insert blocks 1..196 while SyncActive == true.
	for num := uint64(1); num <= phaseABlocks; num++ {
		oracle.buildAndInsertBlock(t, st, num)
	}
	st.bc.WaitForCommitSettled()
	st.bc.WaitForFlushSettled()

	// Wait for 3 complete epochs [0, 192) to freeze (EventLog V8+V3 + Ancient V2 +
	// ALWAYS-fused tx-index V4 EVEN WHILE SyncActive == true!), plus cold V7+V13
	// through block 192 (12 sealed 16-block extents) and 3 CallTrace .cti epochs [1..191].
	waitGreenfieldCondition(t, 30*time.Second, "3 epochs frozen + V7/V13 + .cti drained during SyncActive=true", func() bool {
		if st.fz.V2Coverage() != epochBlocks*3 || st.fz.TransactionIndexCoverage() != epochBlocks*3 {
			return false
		}
		if st.bc.UnfrozenTxIndex().FrozenCoverage() != epochBlocks*3 {
			return false
		}
		if st.histWorker.Stats().LastPublishedBlock < epochBlocks*3 {
			return false
		}
		if st.ctWorker.Stats().LastPublishedBlock < epochBlocks*3-1 {
			return false
		}
		_, sjSteps := st.journal.StateJournalBacklog()
		_, ctEpochs := st.journal.CallTraceJournalBacklog()
		return sjSteps == 0 && ctEpochs == 0
	})

	// Pause HistoryColdWorker briefly before inserting blocks 197..220 so that
	// sealed state extent [193..208] remains in SEALED .sjrn while [209..215] is
	// in ACTIVE unsealed .sjrn and [216..220] is in UNSOLIDIFIED blockbuffer!
	// This guarantees ALL 4 STORAGE TIERS are simultaneously populated and live-queried!
	if err := st.histWorker.Stop(); err != nil {
		t.Fatalf("pause histWorker: %v", err)
	}
	for num := phaseABlocks + 1; num <= totalBlocks; num++ {
		oracle.buildAndInsertBlock(t, st, num)
	}
	st.bc.WaitForCommitSettled()
	st.bc.WaitForFlushSettled()

	// Explicitly leave blocks [216..220] unsolidified in blockbuffer by only
	// verifying flushed <= 218 (with 4 witnesses, solidified == 218, so flush
	// naturally stops at <= 218 leaving 219..220 unsolidified!).
	// Verify all 4 tiers are genuinely populated simultaneously:
	//   Tier 1 (Cold):        [1..192] in V7+V13, [0..191] in Ancient V2 + tx-index V4, [1..191] in .cti + EventLog V8+V3
	//   Tier 2 (Sealed .sjrn): [193..208] (1 sealed extent)
	//   Tier 3 (Active .sjrn): [209..flushed] (unsealed active extent)
	//   Tier 4 (BlockBuffer):  (flushed..220] (unsolidified tail)
	sjBytes, sjSteps := st.journal.StateJournalBacklog()
	if sjSteps < 1 || sjBytes == 0 {
		t.Fatalf("expected >= 1 sealed .sjrn extent for 4-tier parity check, got bytes=%d steps=%d", sjBytes, sjSteps)
	}
	sv, relSV := st.journal.PinStateView(totalBlocks)
	sjFrom, sjTo, sjOK := sv.Bounds()
	relSV()
	if !sjOK || sjFrom != 193 || sjTo < 212 || sjTo >= totalBlocks {
		t.Fatalf("expected ArchiveJournal active+sealed bounds [193, [212..%d)), got [%d,%d] ok=%v", totalBlocks, sjFrom, sjTo, sjOK)
	}
	if _, ok := st.bc.buffer.LayerHistoryByBlock(totalBlocks); !ok {
		t.Fatalf("expected head block %d to remain in unsolidified blockbuffer layer", totalBlocks)
	}

	// Verify ExternalizeV2ReceiptLogs actually stripped Log payloads from raw
	// Ancient V2 tx_infos on frozen block 8 (while GetTransactionInfoByID below
	// proves live rehydration from EventLog V8!).
	rawAncientRet, err := st.fz.Ancient(rawdb.AncientTxInfosTable, 8)
	if err != nil || len(rawAncientRet) == 0 {
		t.Fatalf("Ancient(tx_infos, 8) failed: len=%d err=%v", len(rawAncientRet), err)
	}
	retPayload, externalLogs, expectedLogCount, err := rawdb.DecodeStoredTransactionRetPayload(rawAncientRet)
	if err != nil || !externalLogs || expectedLogCount != 2 {
		t.Fatalf("DecodeStoredTransactionRetPayload(8) = (ext=%v count=%d err=%v), want (true, 2, nil)",
			externalLogs, expectedLogCount, err)
	}
	var strippedRet corepb.TransactionRet
	if err := proto.Unmarshal(retPayload, &strippedRet); err != nil {
		t.Fatalf("Unmarshal Ancient tx_infos(8) payload: %v", err)
	}
	if len(strippedRet.Transactioninfo) < 2 || len(strippedRet.Transactioninfo[1].Log) != 0 {
		t.Fatalf("expected ExternalizeV2ReceiptLogs to strip logs in raw Ancient V2 tx_infos(8), got %d logs",
			len(strippedRet.Transactioninfo[1].Log))
	}

	// Stop background concurrent readers cleanly and check for zero errors.
	close(stopReaders)
	readerWG.Wait()
	select {
	case err := <-readerErrCh:
		t.Fatalf("concurrent -race reader failed: %v", err)
	default:
	}

	// Verify ZERO routing shards were built while SyncActive == true!
	mDuringSync, err := snapshots.LoadProductionManifestReadOnly(st.snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifestReadOnly during sync: %v", err)
	}
	for _, ref := range mDuringSync.Segments {
		if isGreenfieldHistoryRoutingKind(ref.Kind) || ref.Kind == snapshots.SegmentCallTraceRouting {
			t.Fatalf("unexpected routing shard %q built while SyncActive == true", ref.Kind)
		}
	}

	// Verify O(1) hot range deletion of [1..191] while preserving genesis #0 hot!
	assertGreenfieldHotRangePrunedAndGenesisPreserved(t, st.kv, 1, epochBlocks*3-1, oracle.blockHashes)

	// Verify full live RPC parity across ALL 4 storage tiers SIMULTANEOUSLY!
	// Sample multi-tx blocks in every tier:
	//   - blk 8, 132: Cold V7+V13 + Ancient V2 + .cti + EventLog V8
	//   - blk 196, 200: Sealed .sjrn journal + hot unfrozen chaindata
	//   - blk 212: Active unsealed .sjrn journal + hot unfrozen chaindata
	//   - blk 220: Unsolidified blockbuffer
	asOfSamples := []uint64{8, 132, 196, 200, 212, 220}
	verifyFullRPCParity(t, st, oracle, totalBlocks, asOfSamples, epochBlocks*3-1, "4-tier-live-sync")

	// Phase B: Resume HistoryColdWorker so sealed .sjrn drains & os.Removes
	// reclaimed extents, then flip SyncActive = false so ColdMaintenanceWorker
	// merges V7+V13 leaves, merges .cti epochs, and builds CompactRouting V2/V3 + .ctr!
	if err := st.histWorker.Start(); err != nil {
		t.Fatalf("restart histWorker: %v", err)
	}
	st.histWorker.NotifyWork()
	waitGreenfieldCondition(t, 20*time.Second, "StateJournalBacklog drains to 0, 0", func() bool {
		b, steps := st.journal.StateJournalBacklog()
		return b == 0 && steps == 0 && st.histWorker.Stats().LastPublishedBlock >= 208
	})

	// Verify physically reclaimed .sjrn & .cjrn extents were unlinked by os.Remove:
	// only 1 active unsealed .sjrn (209..flushed) and 1 active unsealed .cjrn (epoch 3: 192..flushed) remain!
	sjFiles := greenfieldDirFilesWithSuffix(t, filepath.Join(st.journalDir, "state"), ".sjrn")
	if len(sjFiles) != 1 {
		t.Fatalf("expected exactly 1 active unsealed .sjrn file after full drain (reclaimed extents os.Removed), got %d: %v", len(sjFiles), sjFiles)
	}
	cjFiles := greenfieldDirFilesWithSuffix(t, filepath.Join(st.journalDir, "calltrace"), ".cjrn")
	if len(cjFiles) != 1 {
		t.Fatalf("expected exactly 1 active unsealed .cjrn file after epoch 0..2 drain (reclaimed extents os.Removed), got %d: %v", len(cjFiles), cjFiles)
	}

	// Flip SyncActive -> false and wake ColdMaintenanceWorker!
	st.syncActive.Store(false)
	st.sched.UpdateSyncActive(false)
	st.maintWorker.NotifyWork()

	waitGreenfieldCondition(t, 30*time.Second, "ColdMaintenanceWorker merges V7/V13 + .cti and builds CompactRouting V2/V3 (Account+Storage) + .ctr", func() bool {
		mst := st.maintWorker.Stats()
		m, merr := snapshots.LoadProductionManifestReadOnly(st.snapshotDir)
		if merr != nil || m == nil {
			return false
		}
		var hasAcctRouting, hasStorageRouting bool
		for _, ref := range m.Segments {
			switch ref.Kind {
			case snapshots.SegmentAccountHistoryRouting:
				hasAcctRouting = true
			case snapshots.SegmentStorageHistoryRouting:
				hasStorageRouting = true
			}
		}
		return mst.HistoryMerges >= 1 &&
			mst.CallTraceMerges >= 1 &&
			mst.HistoryRoutingBuilds >= 2 &&
			mst.CallTraceRoutingBuilds >= 1 &&
			hasAcctRouting &&
			hasStorageRouting &&
			snapshots.ManifestCallTraceRoutingUpToDate(st.snapshotDir, m) &&
			len(m.Retired) == 0
	})

	// Verify durable greenfield stage watermarks in chaindata/ Pebble.
	for _, wantStage := range []struct {
		id       rawdb.StageID
		minBlock uint64
	}{
		{rawdb.StageSnapshotBuild, 208},
		{rawdb.StageSnapshotCallTraceBuild, epochBlocks*3 - 1},
		{rawdb.StageSnapshotEventLogBuild, epochBlocks*3 - 1},
		{rawdb.StageChainFreezer, epochBlocks*3 - 1},
	} {
		row, present, serr := rawdb.ReadStageProgressRow(st.kv, wantStage.id)
		if serr != nil || !present || row.BlockNum < wantStage.minBlock {
			t.Fatalf("stage %s = (%+v, present=%v, err=%v), want >= %d", wantStage.id, row, present, serr, wantStage.minBlock)
		}
	}

	// Verify final EpochRunner stats: 3 fused EventLog + Ancient V2 + tx-index V4 epochs, 0 errors!
	epStats := st.epochRunner.Snapshot()
	if epStats.EpochsFrozen != 3 || epStats.EventLogEpochsBuilt != 3 || epStats.O1HotPrunes < 3 || epStats.EpochErrors != 0 {
		t.Fatalf("unexpected EpochRunner stats: %+v", epStats)
	}

	// Re-verify FULL live RPC parity across ALL heights [0..220] AFTER compaction
	// and CompactRouting V2/V3 + .ctr publication!
	verifyFullRPCParity(t, st, oracle, totalBlocks, asOfSamples, epochBlocks*3-1, "post-compaction-and-routing")

	// Final hard invariant: ZERO legacy history / calltrace / hot tx-index rows
	// EVER written to chaindata/ Pebble, and ZERO history/ Pebble directory!
	assertGreenfieldZeroForbiddenPebbleKeys(t, st.kv)
	if _, err := os.Stat(filepath.Join(st.rootDir, "history")); !os.IsNotExist(err) {
		t.Fatalf("unexpected history/ Pebble directory exists: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test 2: Closed-Loop Backpressure Deadlock-Freedom
// ---------------------------------------------------------------------------

func TestGreenfieldDirectToCold_ClosedLoopBackpressureDeadlockFreedom(t *testing.T) {
	const (
		stateMaxBlocks uint64 = 8
		epochBlocks    uint64 = 32
		frameBlocks    uint32 = 16
		burstBlocks    uint64 = 36 // enough to latch BOTH StateJournalHighSteps=2 AND ChainEpochHighEpochs=1!
		totalBlocks    uint64 = 140
	)

	st := openGreenfieldStack(t, greenfieldStackOpts{
		witnessCount:      4,
		stateMaxBlocks:    stateMaxBlocks,
		callTraceEpoch:    epochBlocks,
		callTraceTipChunk: 8,
		v2SegmentBlocks:   epochBlocks,
		v2FrameBlocks:     frameBlocks,
		v2MarginBlocks:    0,
		callTracesEnabled: true,
		buildEventLogs:    true,
		externalizeLogs:   true,
		historyMode:       params.HistoryModeArchive,
		bpConfig: maintenance.BackpressureConfig{
			Enabled:               true,
			StateJournalHighSteps: 2,
			StateJournalLowSteps:  1,
			ChainEpochHighEpochs:  1,
			ChainEpochLowEpochs:   0,
			CallTraceHighEpochs:   2,
			CallTraceLowEpochs:    1,
			PollInterval:          20 * time.Millisecond,
		},
	})
	defer st.closeAll()

	var releaseCount atomic.Int64
	st.bp.OnRelease(func() {
		releaseCount.Add(1)
	})

	oracle := newGreenfieldOracle(totalBlocks, 5_000_000, st.bc.genesisBlock.Hash())

	// Step 1: Insert an initial burst BEFORE starting Tier-0 workers so both
	// StateJournal (>= 2 sealed 8-block extents) and ChainEpoch (>= 1 complete
	// 32-block epoch) overflow the tiny backpressure thresholds deterministically!
	for num := uint64(1); num <= burstBlocks; num++ {
		oracle.buildAndInsertBlock(t, st, num)
	}
	st.bc.WaitForCommitSettled()
	st.bc.WaitForFlushSettled()

	snap := st.bp.Evaluate()
	if !snap.Holding {
		t.Fatalf("expected backpressure Holding=true after burst of %d blocks, got %+v", burstBlocks, snap)
	}
	if snap.Reasons&maintenance.BackpressureStateJournal == 0 || snap.Reasons&maintenance.BackpressureChainEpoch == 0 {
		t.Fatalf("expected BOTH StateJournal and ChainEpoch backpressure latched, got reasons=%s snap=%+v", snap.Reasons, snap)
	}
	if st.bp.AdmissionReady() {
		t.Fatal("AdmissionReady() returned true while backpressure latched")
	}

	// Verify Tier-1 LaneColdCompaction is strictly denied while HoldingFast()==true!
	if _, ok := st.sched.TryAcquire(maintenance.ResourceRequest{
		Lane:        maintenance.LaneColdCompaction,
		MemoryBytes: 64 << 20,
		CPUWorkers:  1,
	}); ok {
		t.Fatal("Tier-1 TryAcquire succeeded while BackpressureActive == true")
	}

	// Verify WaitUntilReady honors context cancellation cleanly while held (clean Stop semantics).
	cancelCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	err := st.bp.WaitUntilReady(cancelCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitUntilReady with short timeout while held = %v, want DeadlineExceeded", err)
	}

	// Step 2: Launch simulated producer loop blocked in WaitUntilReady BEFORE
	// starting Tier-0 workers, proving:
	//   - producer pauses cleanly while Holding == true
	//   - Tier-0 workers run at 100% speed unimpeded by backpressure
	//   - NotifyProgress() wakes the blocked producer cleanly with zero deadlock
	//   - disk stays bounded throughout the remaining stream!
	ctx, stopTest := context.WithTimeout(context.Background(), 45*time.Second)
	defer stopTest()

	var (
		pauseCount   atomic.Int64
		peakJournalB atomic.Uint64
		producerDone = make(chan error, 1)
		enteredWait  = make(chan struct{})
	)
	go func() {
		defer close(producerDone)
		for num := burstBlocks + 1; num <= totalBlocks; num++ {
			if !st.bp.AdmissionReady() {
				if pauseCount.Add(1) == 1 {
					close(enteredWait)
				}
				if werr := st.bp.WaitUntilReady(ctx); werr != nil {
					producerDone <- fmt.Errorf("WaitUntilReady before block %d: %w", num, werr)
					return
				}
			}
			oracle.buildAndInsertBlock(t, st, num)
			if jb := greenfieldDirBytes(st.journalDir); jb > peakJournalB.Load() {
				peakJournalB.Store(jb)
			}
		}
		producerDone <- nil
	}()

	select {
	case <-enteredWait:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not enter WaitUntilReady pause while backpressure held")
	}

	// Now start all workers! Tier-0 MUST drain at 100% duty and wake the paused producer!
	st.startWorkers(t)

	select {
	case perr := <-producerDone:
		if perr != nil {
			t.Fatalf("producer loop failed: %v", perr)
		}
	case <-ctx.Done():
		t.Fatalf("DEADLOCK: producer did not finish within timeout! bp=%+v hist=%+v ct=%+v epoch=%+v",
			st.bp.Snapshot(), st.histWorker.Stats(), st.ctWorker.Stats(), st.epochRunner.Snapshot())
	}

	st.bc.WaitForCommitSettled()
	st.bc.WaitForFlushSettled()

	// Wait for all sealed units to finish draining cleanly.
	waitGreenfieldCondition(t, 25*time.Second, "all sealed backlogs drained to zero", func() bool {
		_, sjSteps := st.journal.StateJournalBacklog()
		_, ctEpochs := st.journal.CallTraceJournalBacklog()
		readyEp, _ := st.epochRunner.ChainEpochBacklog()
		return sjSteps == 0 && ctEpochs == 0 && readyEp == 0 && !st.bp.HoldingFast()
	})

	finalSnap := st.bp.Evaluate()
	if finalSnap.Holding {
		t.Fatalf("expected Holding=false after full drain, got %+v", finalSnap)
	}
	if finalSnap.HoldTransitions < 1 || pauseCount.Load() < 1 || releaseCount.Load() < 1 {
		t.Fatalf("expected backpressure engage+pause+release: transitions=%d pauses=%d releases=%d",
			finalSnap.HoldTransitions, pauseCount.Load(), releaseCount.Load())
	}
	// Verify all 3 Tier-0 lanes executed unimpeded through the scheduler.
	schedStats := st.sched.Stats()
	for _, lane := range []maintenance.LaneID{
		maintenance.LaneStateHistory,
		maintenance.LaneCallTraces,
		maintenance.LaneChainEpoch,
	} {
		if schedStats.Lanes[lane].Acquisitions < 1 {
			t.Fatalf("expected Tier-0 lane %s to acquire >= 1 lease during backpressure drain, got %+v", lane, schedStats.Lanes[lane])
		}
	}
	if st.bc.CurrentBlock().Number() != totalBlocks {
		t.Fatalf("final head = %d, want %d", st.bc.CurrentBlock().Number(), totalBlocks)
	}
	// Verify bounded disk: journal shrinks down to active unsealed extents only.
	finalJournalB := greenfieldDirBytes(st.journalDir)
	if peakJournalB.Load() == 0 || finalJournalB > peakJournalB.Load()+1<<20 {
		t.Fatalf("unexpected journal byte growth: peak=%d final=%d", peakJournalB.Load(), finalJournalB)
	}
	assertGreenfieldZeroForbiddenPebbleKeys(t, st.kv)
}

// ---------------------------------------------------------------------------
// Test 3: Crash & Rewind Recovery E2E
// ---------------------------------------------------------------------------

func TestGreenfieldDirectToCold_CrashAndRewindRecovery(t *testing.T) {
	const (
		stateMaxBlocks uint64 = 16
		epochBlocks    uint64 = 64
		frameBlocks    uint32 = 16
		preCrashBlocks uint64 = 110
		postCrashHead  uint64 = 115
		rewindTarget   uint64 = 75
	)

	rootDir := t.TempDir()
	st := openGreenfieldStack(t, greenfieldStackOpts{
		rootDir:            rootDir,
		witnessCount:       4,
		stateMaxBlocks:     stateMaxBlocks,
		callTraceEpoch:     epochBlocks,
		callTraceTipChunk:  16,
		v2SegmentBlocks:    epochBlocks,
		v2FrameBlocks:      frameBlocks,
		v2MarginBlocks:     0,
		callTracesEnabled:  true,
		buildEventLogs:     true,
		externalizeLogs:    true,
		historyMode:        params.HistoryModeArchive,
		disableMaintWorker: true,
		disableLiveMicro:   true,
	})
	st.startWorkers(t)

	oracle := newGreenfieldOracle(postCrashHead+5, 5_000_000, st.bc.genesisBlock.Hash())
	wantRoots := make([]tcommon.Hash, postCrashHead+6)
	wantRoots[0] = st.bc.HeadStateRoot()

	// Insert blocks 1..68 so Epoch 0 [0,64) freezes completely (V2 + tx-index V4 +
	// EventLog V8 + .cti [1..63]) and cold V7+V13 covers [1..48] (3 sealed 16-block extents).
	for num := uint64(1); num <= 68; num++ {
		oracle.buildAndInsertBlock(t, st, num)
		st.bc.WaitForCommitSettled()
		wantRoots[num] = st.bc.HeadStateRoot()
	}
	st.bc.WaitForFlushSettled()

	waitGreenfieldCondition(t, 25*time.Second, "epoch 0 frozen + V7 [1..48] + .cti [1..63]", func() bool {
		return st.fz.V2Coverage() == epochBlocks &&
			st.fz.TransactionIndexCoverage() == epochBlocks &&
			st.ctWorker.Stats().LastPublishedBlock >= epochBlocks-1 &&
			st.histWorker.Stats().LastPublishedBlock >= 48
	})

	// Stop cold workers BEFORE inserting blocks 69..110 so we deterministically
	// land mid-epoch with:
	//   - Cold V7 covering [1..coldStateCov] (48 or 64)
	//   - Cold .cti + Ancient V2 covering [0..63]
	//   - Multiple SEALED uncoldified .sjrn extents (e.g. [65..80], [81..96])
	//   - Active UNSEALED .sjrn extent ([97..110]) and active .cjrn epoch 1 ([64..110])
	//   - Unfrozen hot chaindata/b-* for [64..110]
	st.stopWorkers()
	coldStateCovered := st.histWorker.Stats().LastPublishedBlock
	coldCTCovered := st.ctWorker.Stats().LastPublishedBlock

	for num := uint64(69); num <= preCrashBlocks; num++ {
		oracle.buildAndInsertBlock(t, st, num)
		st.bc.WaitForCommitSettled()
		wantRoots[num] = st.bc.HeadStateRoot()
	}
	// Flush all 110 blocks cleanly to Pebble + ArchiveJournal so durable head == 110.
	if err := st.bc.buffer.FlushUpTo(preCrashBlocks, st.bc.db); err != nil {
		t.Fatalf("FlushUpTo(%d): %v", preCrashBlocks, err)
	}
	st.bc.WaitForFlushSettled()

	// Verify we genuinely have BOTH sealed AND unsealed state journal extents before crash!
	if _, sjSteps := st.journal.StateJournalBacklog(); sjSteps < 2 {
		t.Fatalf("expected >= 2 sealed uncoldified .sjrn extents mid-epoch before crash, got %d", sjSteps)
	}

	// Capture reusable genesis/keys before closing for simulated crash.
	genesis := st.genesis
	wKeys := st.witnessKeys
	sKey := st.senderKey
	recip := st.recipient

	// Close BlockChain cleanly, then inject uncommitted ghost block 111 into
	// ArchiveJournal + Sync (simulating power loss strictly after Journal.Sync
	// and before chaindata/ Pebble batch commit!).
	svBefore, relSVBefore := st.journal.PinStateView(preCrashBlocks)
	lastTR, okTR, errTR := svBefore.ReadStateTxRange(preCrashBlocks)
	relSVBefore()
	if errTR != nil || !okTR || lastTR == nil {
		t.Fatalf("ReadStateTxRange(%d) before crash inject: ok=%v err=%v", preCrashBlocks, okTR, errTR)
	}
	ghostTR := &rawdb.StateTxRange{
		BlockNum:   preCrashBlocks + 1,
		BlockHash:  tcommon.Hash{0xCA, 0xFE},
		BeginTxNum: lastTR.EndTxNum + 1,
		EndTxNum:   lastTR.EndTxNum + 1,
	}
	ghostStateFrame, err := archivejournal.EncodeStateBlockFrame(ghostTR, nil)
	if err != nil {
		t.Fatalf("EncodeStateBlockFrame(ghost): %v", err)
	}
	ghostCTFrame, err := archivejournal.EncodeNormalizedCallTraceBlockFrame(&rawdb.CallTraceBlockRecord{
		BlockNum: preCrashBlocks + 1,
	}, ghostTR.BlockHash, ghostTR.BeginTxNum)
	if err != nil {
		t.Fatalf("EncodeNormalizedCallTraceBlockFrame(ghost): %v", err)
	}
	if err := st.journal.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{
		BlockNum:       preCrashBlocks + 1,
		StateFrame:     ghostStateFrame,
		CallTraceFrame: ghostCTFrame,
	}}); err != nil {
		t.Fatalf("AppendBlockFrames(ghost): %v", err)
	}
	if err := st.journal.Sync(); err != nil {
		t.Fatalf("journal.Sync(ghost): %v", err)
	}

	// Close everything (simulating abrupt node exit), then append torn partial
	// half-frame bytes directly to the active .sjrn and .cjrn extents to prove
	// ArchiveJournal.Recover O(1)-ftruncates BOTH uncommitted synced frames AND
	// mid-write torn bytes!
	st.closeAll()
	for _, sub := range []struct {
		dir    string
		suffix string
	}{
		{filepath.Join(rootDir, "archive-journal", "state"), ".sjrn"},
		{filepath.Join(rootDir, "archive-journal", "calltrace"), ".cjrn"},
	} {
		files := greenfieldDirFilesWithSuffix(t, sub.dir, sub.suffix)
		if len(files) == 0 {
			t.Fatalf("expected active %s file in %s before torn-tail inject", sub.suffix, sub.dir)
		}
		activePath := files[len(files)-1]
		f, err := os.OpenFile(activePath, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("open active extent %s for torn-tail inject: %v", activePath, err)
		}
		if _, err := f.Write([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04, 0x05}); err != nil {
			_ = f.Close()
			t.Fatalf("append torn bytes to %s: %v", activePath, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close torn extent %s: %v", activePath, err)
		}
	}

	// Reopen the ENTIRE stack against the exact same rootDir!
	// NewBlockChainWithConfig executes ArchiveJournal.Recover(110, coldStateCovered, coldCTCovered)
	// (which MUST truncate uncommitted ghost block 111) AND hydrates UnfrozenTxIndex
	// from unfrozen chaindata/b-* [64..110]!
	st2 := openGreenfieldStack(t, greenfieldStackOpts{
		rootDir:            rootDir,
		reopen:             true,
		existingGenesis:    genesis,
		existingWitnessKey: wKeys,
		existingSenderKey:  sKey,
		existingRecipient:  recip,
		stateMaxBlocks:     stateMaxBlocks,
		callTraceEpoch:     epochBlocks,
		callTraceTipChunk:  16,
		v2SegmentBlocks:    epochBlocks,
		v2FrameBlocks:      frameBlocks,
		v2MarginBlocks:     0,
		callTracesEnabled:  true,
		buildEventLogs:     true,
		externalizeLogs:    true,
		historyMode:        params.HistoryModeArchive,
		disableMaintWorker: true,
		disableLiveMicro:   true,
		coldStateCovered:   coldStateCovered,
		coldCTCovered:      coldCTCovered,
	})
	defer st2.closeAll()

	if st2.bc.CurrentBlock().Number() != preCrashBlocks {
		t.Fatalf("reopened head = %d, want %d", st2.bc.CurrentBlock().Number(), preCrashBlocks)
	}
	if st2.bc.UnfrozenTxIndex().FrozenCoverage() != epochBlocks {
		t.Fatalf("reopened UnfrozenTxIndex.FrozenCoverage = %d, want %d", st2.bc.UnfrozenTxIndex().FrozenCoverage(), epochBlocks)
	}

	// Verify ZERO lost history across ALL heights [0..110] after crash recovery!
	verifyFullRPCParity(t, st2, oracle, preCrashBlocks, []uint64{8, 36, 72, 100}, epochBlocks-1, "post-crash-recovery")

	// Verify exact duplicate-tx rejection for BOTH:
	//   (a) a frozen transaction in Epoch 0 (via Ancient V2 tx-index V4)
	//   (b) an unfrozen transaction in [64..110] (via hydrated UnfrozenTxIndex)
	for _, dupBlkNum := range []uint64{8, 72} {
		dupHash := oracle.wantTxHashes[dupBlkNum][0]
		dupTx, err := st2.backend.GetTransactionByID(dupHash)
		if err != nil || dupTx == nil {
			t.Fatalf("GetTransactionByID(blk %d %s) for dup check: %v", dupBlkNum, dupHash.Hex(), err)
		}
		if err := st2.bc.ValidateTransaction(types.NewTransactionFromPB(dupTx)); !errors.Is(err, ErrDuplicateTransaction) {
			t.Fatalf("ValidateTransaction(dup from blk %d) = %v, want ErrDuplicateTransaction", dupBlkNum, err)
		}
		dupBlock := makeGreenfieldSignedBlock(t, st2.bc, st2.engine, st2.witnessKeys, preCrashBlocks+1, []*corepb.Transaction{dupTx})
		if err := st2.bc.InsertBlock(dupBlock); !errors.Is(err, ErrDuplicateTransaction) {
			t.Fatalf("InsertBlock(dup from blk %d) = %v, want ErrDuplicateTransaction", dupBlkNum, err)
		}
	}

	// Continue inserting blocks 111..115 after recovery to verify seamless journal continuity!
	for num := preCrashBlocks + 1; num <= postCrashHead; num++ {
		oracle.buildAndInsertBlock(t, st2, num)
		st2.bc.WaitForCommitSettled()
		wantRoots[num] = st2.bc.HeadStateRoot()
	}
	if err := st2.bc.buffer.FlushUpTo(postCrashHead, st2.bc.db); err != nil {
		t.Fatalf("FlushUpTo(%d): %v", postCrashHead, err)
	}
	st2.bc.WaitForFlushSettled()

	// Test incremental RestartSyncFromHeight (115 -> 75) crossing sealed .sjrn
	// boundaries while Ancient V2 [0,64) and cold V7 [1..coldStateCovered] stay intact!
	if err := st2.bc.RestartSyncFromHeightWithOptions(rewindTarget, genesis, st2.fz, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("RestartSyncFromHeightWithOptions(%d, RequireIncremental: true): %v", rewindTarget, err)
	}
	if st2.bc.CurrentBlock().Number() != rewindTarget {
		t.Fatalf("head after incremental unwind = %d, want %d", st2.bc.CurrentBlock().Number(), rewindTarget)
	}
	if st2.bc.HeadStateRoot() != wantRoots[rewindTarget] {
		t.Fatalf("HeadStateRoot after rewind(%d) = %x, want %x", rewindTarget, st2.bc.HeadStateRoot(), wantRoots[rewindTarget])
	}

	// Verify MuHash3072 full-state commitment matches exact rewound root!
	muRes, err := domains.VerifyMuHashCommitment(st2.bc.DB())
	if err != nil {
		t.Fatalf("VerifyMuHashCommitment after rewind(%d): %v", rewindTarget, err)
	}
	if muRes.ComputedRoot != wantRoots[rewindTarget] || muRes.StoredHeadRoot != wantRoots[rewindTarget] || muRes.StoredLatestRoot != wantRoots[rewindTarget] {
		t.Fatalf("MuHash mismatch after rewind(%d): computed=%x head=%x latest=%x want=%x",
			rewindTarget, muRes.ComputedRoot, muRes.StoredHeadRoot, muRes.StoredLatestRoot, wantRoots[rewindTarget])
	}

	// Verify ArchiveJournal truncated cleanly to rewindTarget (75).
	svRew, relRew := st2.journal.PinStateView(200)
	_, svTo, svOK := svRew.Bounds()
	relRew()
	if !svOK || svTo != rewindTarget {
		t.Fatalf("StateView end after rewind(%d) = %d (ok=%v), want %d", rewindTarget, svTo, svOK, rewindTarget)
	}
	ctvRew, relCTRew := st2.journal.PinCallTraceView(200)
	_, ctTo, ctOK := ctvRew.Bounds()
	relCTRew()
	if !ctOK || ctTo != rewindTarget {
		t.Fatalf("CallTraceView end after rewind(%d) = %d (ok=%v), want %d", rewindTarget, ctTo, ctOK, rewindTarget)
	}

	// Verify UnfrozenTxIndex kept [64..75] and dropped [76..115].
	if !st2.bc.HasTransaction(oracle.wantTxHashes[64][0]) || !st2.bc.HasTransaction(oracle.wantTxHashes[75][0]) {
		t.Fatal("UnfrozenTxIndex lost canonical txs in [64..75] after rewind")
	}
	if st2.bc.HasTransaction(oracle.wantTxHashes[76][0]) || st2.bc.HasTransaction(oracle.wantTxHashes[115][0]) {
		t.Fatal("UnfrozenTxIndex retained orphaned txs > 75 after rewind")
	}

	// Verify historical balances [0..75] remain exact after incremental unwind!
	for h := uint64(0); h <= rewindTarget; h++ {
		bal, err := st2.backend.GetBalanceAt(st2.recipient, h)
		if err != nil || bal != oracle.wantBal[h] {
			t.Fatalf("post-rewind GetBalanceAt(%d) = (%d, %v), want %d", h, bal, err, oracle.wantBal[h])
		}
	}

	// Re-insert blocks 76..80 after incremental rewind and verify journal
	// continuity, MuHash commitment, AND cold worker resumption draining [65..80]!
	oracle.curBal = oracle.wantBal[rewindTarget]
	oracle.curCallerSlot0 = oracle.wantCallerSlot0[rewindTarget]
	oracle.curCalleeSlot0 = oracle.wantCalleeSlot0[rewindTarget]
	for num := rewindTarget + 1; num <= 80; num++ {
		oracle.buildAndInsertBlock(t, st2, num)
		st2.bc.WaitForCommitSettled()
	}
	if err := st2.bc.buffer.FlushUpTo(80, st2.bc.db); err != nil {
		t.Fatalf("post-rewind FlushUpTo(80): %v", err)
	}
	st2.bc.WaitForFlushSettled()
	if muPost, err := domains.VerifyMuHashCommitment(st2.bc.DB()); err != nil || muPost.ComputedRoot != st2.bc.HeadStateRoot() {
		t.Fatalf("VerifyMuHashCommitment after post-rewind re-insert to 80: res=%+v err=%v", muPost, err)
	}
	st2.startWorkers(t)
	st2.histWorker.NotifyWork()
	waitGreenfieldCondition(t, 20*time.Second, "post-rewind HistoryColdWorker drains [49..80] cleanly", func() bool {
		_, steps := st2.journal.StateJournalBacklog()
		return steps == 0 && st2.histWorker.Stats().LastPublishedBlock >= 80
	})
	if bal, err := st2.backend.GetBalanceAt(st2.recipient, 80); err != nil || bal != oracle.wantBal[80] {
		t.Fatalf("post-rewind-and-drain GetBalanceAt(80) = (%d, %v), want %d", bal, err, oracle.wantBal[80])
	}
	assertGreenfieldZeroForbiddenPebbleKeys(t, st2.kv)
}

// ---------------------------------------------------------------------------
// Test 4: Rolling Non-Archive Mode (full / minimal) E2E
// ---------------------------------------------------------------------------

func TestGreenfieldDirectToCold_RollingNonArchiveMode(t *testing.T) {
	const (
		stateMaxBlocks    uint64 = 16
		epochBlocks       uint64 = 64
		frameBlocks       uint32 = 16
		historyWindowBlks uint64 = 64
		blockExpiryWindow uint64 = 64
		phase1Blocks      uint64 = 100
		totalBlocks       uint64 = 264 // > 4 epochs so BOTH rolling V7 expiry + fast-drop + O(1) hot chain expiry trigger!
	)

	st := openGreenfieldStack(t, greenfieldStackOpts{
		witnessCount:      4,
		stateMaxBlocks:    stateMaxBlocks,
		v2SegmentBlocks:   epochBlocks,
		v2FrameBlocks:     frameBlocks,
		v2MarginBlocks:    0,
		callTracesEnabled: false,
		buildEventLogs:    false,
		externalizeLogs:   false,
		historyMode:       params.HistoryModeFull,
		historyWindowBlks: historyWindowBlks,
		blockExpiryWindow: blockExpiryWindow,
		disableLiveMicro:  true,
	})
	defer st.closeAll()
	st.startWorkers(t)

	oracle := newGreenfieldOracle(totalBlocks, 5_000_000, st.bc.genesisBlock.Hash())

	// Phase 1: Insert blocks 1..100 so HistoryColdWorker builds V7+V13 segments
	// for [1..96] and EpochRunner freezes [0, 64) into Ancient V2.
	for num := uint64(1); num <= phase1Blocks; num++ {
		oracle.buildAndInsertBlock(t, st, num)
	}
	st.bc.WaitForCommitSettled()
	st.bc.WaitForFlushSettled()

	waitGreenfieldCondition(t, 25*time.Second, "phase 1 V7+V13 built and epoch 0 frozen", func() bool {
		return st.histWorker.Stats().ExtentsBuilt >= 4 && st.fz.V2Coverage() >= epochBlocks
	})

	// Phase 2: Pause HistoryColdWorker while advancing from 101..264 so that:
	//   - Early built V7+V13 segments [1..96] age past solid - 64 (~198) -> ROLLING V7+V13 EXPIRY!
	//   - Sealed extents [97..176] age past solid - 64 BEFORE being built -> O(1) FAST-DROP!
	//   - Retained Ancient V2 [0, 64) + unfrozen hot epochs [64, 128), [128, 192) -> O(1) HOT + V2 EXPIRY!
	if err := st.histWorker.Stop(); err != nil {
		t.Fatalf("pause histWorker: %v", err)
	}
	for num := phase1Blocks + 1; num <= totalBlocks; num++ {
		oracle.buildAndInsertBlock(t, st, num)
	}
	st.bc.WaitForCommitSettled()
	st.bc.WaitForFlushSettled()

	// Resume HistoryColdWorker and switch SyncActive=false so ColdMaintenanceWorker
	// also unlinks retired expired V7+V13 files!
	if err := st.histWorker.Start(); err != nil {
		t.Fatalf("resume histWorker: %v", err)
	}
	st.histWorker.NotifyWork()
	st.syncActive.Store(false)
	st.sched.UpdateSyncActive(false)
	st.maintWorker.NotifyWork()

	waitGreenfieldCondition(t, 30*time.Second, "rolling V7 expiry + fast-drop + O(1) block expiry + retired unlink", func() bool {
		hst := st.histWorker.Stats()
		est := st.epochRunner.Snapshot()
		mst := st.maintWorker.Stats()
		_, sjSteps := st.journal.StateJournalBacklog()
		return sjSteps == 0 &&
			hst.ExtentsFastDropped >= 1 &&
			hst.ExpiredSegments >= 1 &&
			est.BlockExpiryTail >= epochBlocks*2 &&
			est.BlockExpiryBlocksExpired >= epochBlocks*2 &&
			mst.RetiredFilesDeleted >= 1
	})

	hst := st.histWorker.Stats()
	est := st.epochRunner.Snapshot()
	mst := st.maintWorker.Stats()
	t.Logf("rolling non-archive stats: hist=%+v epoch=%+v maint=%+v", hst, est, mst)

	if est.BlockExpiryErrors != 0 || est.EpochErrors != 0 {
		t.Fatalf("unexpected epoch/expiry errors: %+v", est)
	}
	// Verify manifest VisibleTxStart advanced monotonically past expired history.
	m, err := snapshots.LoadProductionManifestReadOnly(st.snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifestReadOnly: %v", err)
	}
	if m.VisibleTxStart <= 1 {
		t.Fatalf("expected manifest VisibleTxStart > 1 after rolling expiry, got %d", m.VisibleTxStart)
	}
	// Verify genesis #0 preserved hot in chaindata/ and expired [1..V2Coverage-1] pruned!
	assertGreenfieldHotRangePrunedAndGenesisPreserved(t, st.kv, 1, st.fz.V2Coverage()-1, oracle.blockHashes)

	// Verify expired historical blocks fail closed (no stale/corrupt values for
	// expired block 5 below BlockExpiryTail & VisibleTxStart).
	if _, err := st.backend.GetBalanceAt(st.recipient, 5); err == nil {
		t.Fatal("expected GetBalanceAt(5) to fail closed after rolling history expiry")
	}
	if _, err := st.backend.GetTransactionByID(oracle.wantTxHashes[5][0]); err == nil {
		t.Fatal("expected GetTransactionByID(blk 5) to fail closed after O(1) block expiry")
	}

	// Verify recent live window (within HistoryWindowBlocks & BlockExpiryWindow) stays readable!
	for h := totalBlocks - 16; h <= totalBlocks; h++ {
		bal, err := st.backend.GetBalanceAt(st.recipient, h)
		if err != nil || bal != oracle.wantBal[h] {
			t.Fatalf("recent window GetBalanceAt(%d) = (%d, %v), want %d", h, bal, err, oracle.wantBal[h])
		}
		if len(oracle.wantTxHashes[h]) > 0 {
			if _, err := st.backend.GetTransactionByID(oracle.wantTxHashes[h][0]); err != nil {
				t.Fatalf("recent window GetTransactionByID(%d): %v", h, err)
			}
		}
	}

	// Verify ZERO history/ Pebble directory and ZERO forbidden keys in chaindata/ Pebble!
	assertGreenfieldZeroForbiddenPebbleKeys(t, st.kv, st.bc.genesisBlock)
	if _, err := os.Stat(filepath.Join(st.rootDir, "history")); !os.IsNotExist(err) {
		t.Fatalf("unexpected history/ Pebble directory in rolling non-archive mode: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test 5: Macro Benchmark — Full Greenfield Direct-to-Cold Pipeline
// ---------------------------------------------------------------------------

func BenchmarkGreenfieldDirectToColdPipeline(b *testing.B) {
	const (
		stateMaxBlocks uint64 = 16
		epochBlocks    uint64 = 64
		frameBlocks    uint32 = 16
		blocksPerIter  uint64 = 132 // 2 full epochs [0, 128) + 4 tail blocks
	)

	var (
		totalElapsed       time.Duration
		totalBlocks        uint64
		totalChaindataByte uint64
		totalJournalByte   uint64
		totalSnapByte      uint64
		totalAncientByte   uint64
	)

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		st := openGreenfieldStack(b, greenfieldStackOpts{
			witnessCount:       4,
			stateMaxBlocks:     stateMaxBlocks,
			callTraceEpoch:     epochBlocks,
			callTraceTipChunk:  16,
			v2SegmentBlocks:    epochBlocks,
			v2FrameBlocks:      frameBlocks,
			v2MarginBlocks:     0,
			callTracesEnabled:  true,
			buildEventLogs:     true,
			externalizeLogs:    true,
			historyMode:        params.HistoryModeArchive,
			disableMaintWorker: true,
			disableLiveMicro:   true,
		})
		st.startWorkers(b)
		oracle := newGreenfieldOracle(blocksPerIter, 5_000_000, st.bc.genesisBlock.Hash())
		var peakJournal uint64

		b.StartTimer()
		iterStart := time.Now()
		for num := uint64(1); num <= blocksPerIter; num++ {
			oracle.buildAndInsertBlock(b, st, num)
			if num%stateMaxBlocks == 0 {
				if jb := greenfieldDirBytes(st.journalDir); jb > peakJournal {
					peakJournal = jb
				}
			}
		}
		st.bc.WaitForCommitSettled()
		st.bc.WaitForFlushSettled()

		waitGreenfieldCondition(b, 30*time.Second, "benchmark pipeline drain", func() bool {
			return st.fz.V2Coverage() == epochBlocks*2 &&
				st.fz.TransactionIndexCoverage() == epochBlocks*2 &&
				st.histWorker.Stats().LastPublishedBlock >= epochBlocks*2 &&
				st.ctWorker.Stats().LastPublishedBlock >= epochBlocks*2-1
		})
		iterElapsed := time.Since(iterStart)
		b.StopTimer()

		if err := st.kv.SyncKeyValue(); err != nil {
			b.Fatalf("SyncKeyValue: %v", err)
		}
		chainBytes := greenfieldDirBytes(st.chaindataDir)
		reclaimedJournal := st.histWorker.Stats().ReclaimedBytes + st.ctWorker.Stats().ReclaimedBytes + greenfieldDirBytes(st.journalDir)
		if reclaimedJournal < peakJournal {
			reclaimedJournal = peakJournal
		}
		snapBytes := greenfieldDirBytes(st.snapshotDir)
		ancientBytes := greenfieldDirBytes(st.ancientDir)

		assertGreenfieldZeroForbiddenPebbleKeys(b, st.kv)
		st.closeAll()

		totalElapsed += iterElapsed
		totalBlocks += blocksPerIter
		totalChaindataByte += chainBytes
		totalJournalByte += reclaimedJournal
		totalSnapByte += snapBytes
		totalAncientByte += ancientBytes
	}

	if totalBlocks > 0 && totalElapsed > 0 {
		b.ReportMetric(float64(totalBlocks)/totalElapsed.Seconds(), "blocks/s")
		b.ReportMetric(float64(totalChaindataByte)/float64(totalBlocks), "chaindata_B/blk")
		b.ReportMetric(float64(totalJournalByte)/float64(totalBlocks), "journal_B/blk")
		b.ReportMetric(float64(totalSnapByte)/float64(totalBlocks), "cold_snap_B/blk")
		b.ReportMetric(float64(totalAncientByte)/float64(totalBlocks), "ancient_B/blk")
	}
}
