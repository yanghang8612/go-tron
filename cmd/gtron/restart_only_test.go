package main

import (
	"crypto/sha256"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestGtronRestartOnlyRequiresTarget(t *testing.T) {
	for _, name := range []string{"sync.restart-only", "sync.restart-require-incremental"} {
		if err := gtron(storedReplayTestContext(t, "--"+name)); err == nil || !strings.Contains(err.Error(), "requires --sync.restart-from") {
			t.Fatalf("--%s without target: %v", name, err)
		}
	}
}

func TestGtronRestartOnlyClosesBeforeListeners(t *testing.T) {
	fixture := seedStoredReplayTestDatadir(t, false)
	if err := gtron(storedReplayTestContext(t, append(fixture.args(filepath.Join(t.TempDir(), "replay.jsonl"), "2"), "--history.enabled=true")...)); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer storedReplayTestClose(t, listener)
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	args := []string{"--datadir", fixture.dir, "--genesis", fixture.genesisPath,
		"--history.enabled=true", "--sync.restart-from", "1", "--sync.restart-only", "--sync.restart-require-incremental",
		"--freezer.disable", "--db.cache", "32", "--db.memtable", "8", "--state.trie.cache", "0"}
	for _, name := range []string{"p2p.port", "http.port", "jsonrpc.port", "grpc.port", "pprof.port"} {
		args = append(args, "--"+name, port)
	}
	if err := gtron(storedReplayTestContext(t, args...)); err != nil {
		t.Fatalf("offline rewind: %v", err)
	}
	assertStoredReplayNoNodeKey(t, fixture.dir)
	db, err := openPebbleDB(makeDBFlagSet(t, nil), chainDataDir(fixture.dir))
	if err != nil {
		t.Fatalf("reopen after offline rewind: %v", err)
	}
	defer storedReplayTestClose(t, db)
	if got := rawdb.ReadHeadBlockHash(db); got != fixture.blocks[0].Hash() {
		t.Fatalf("durable head = %s, want %s", got.Hex(), fixture.blocks[0].Hash().Hex())
	}
}

func TestGtronRestartFromRejectsBadWitnessSignature(t *testing.T) {
	fixture := seedStoredReplayTestDatadir(t, false)
	// First advance the datadir cleanly to block 2 without history so
	// --sync.restart-from takes the reset+replay path.
	if err := gtron(storedReplayTestContext(t, append(fixture.args(filepath.Join(t.TempDir(), "replay.jsonl"), "2"), "--history.enabled=false")...)); err != nil {
		t.Fatalf("seed head at block 2: %v", err)
	}
	// Strip WitnessSignature from stored block 1. Block hashes commit only to
	// BlockHeader.RawData, so hash chaining stays intact while DPoS signature
	// verification during reset+replay must reject block 1.
	db, err := openPebbleDB(makeDBFlagSet(t, nil), chainDataDir(fixture.dir))
	if err != nil {
		t.Fatalf("open fixture db: %v", err)
	}
	corruptedPB := proto.Clone(fixture.blocks[0].Proto()).(*corepb.Block)
	corruptedPB.BlockHeader.WitnessSignature = nil
	corruptedBlock1 := types.NewBlockFromPB(corruptedPB)
	if corruptedBlock1.Hash() != fixture.blocks[0].Hash() {
		storedReplayTestClose(t, db)
		t.Fatalf("corrupted block 1 hash changed: got %s want %s", corruptedBlock1.Hash().Hex(), fixture.blocks[0].Hash().Hex())
	}
	if err := rawdb.WriteBlock(db, corruptedBlock1); err != nil {
		storedReplayTestClose(t, db)
		t.Fatalf("write corrupted block 1: %v", err)
	}
	storedReplayTestClose(t, db)

	args := []string{
		"--datadir", fixture.dir,
		"--genesis", fixture.genesisPath,
		"--history.enabled=false",
		"--sync.restart-from", "1",
		"--sync.restart-only",
		"--freezer.disable",
		"--db.cache", "32",
		"--db.memtable", "8",
		"--state.trie.cache", "0",
	}
	err = gtron(storedReplayTestContext(t, args...))
	if err == nil || !strings.Contains(err.Error(), dpos.ErrInvalidSignature.Error()) {
		t.Fatalf("restart-from bad witness signature error = %v, want %q", err, dpos.ErrInvalidSignature.Error())
	}
	assertStoredReplayNoNodeKey(t, fixture.dir)
}

func appendEmptySignedStoredReplayBlock(t *testing.T, fixture *storedReplayTestFixture, blockNum int64) *types.Block {
	t.Helper()
	keyBytes := make([]byte, 32)
	keyBytes[31] = 1
	key, err := crypto.BytesToPrivateKey(keyBytes)
	if err != nil {
		t.Fatal(err)
	}
	witness := crypto.PubkeyToAddress(&key.PublicKey)
	receiver := dbRebuildTraceAddressT(0xe0)
	parent := fixture.genesisHash
	if len(fixture.blocks) > 0 {
		parent = fixture.blocks[len(fixture.blocks)-1].Hash()
	}
	block := dbBackfillTransferBlock(t, blockNum, blockNum*3000, parent, witness, receiver, 5_000_000)
	pb := block.Proto()
	pb.Transactions = nil
	root, err := types.TransactionMerkleRoot(pb.Transactions)
	if err != nil {
		t.Fatal(err)
	}
	pb.BlockHeader.RawData.TxTrieRoot = root.Bytes()
	pb.BlockHeader.RawData.WitnessAddress = witness.Bytes()
	pb.BlockHeader.RawData.Version = params.BlockVersion
	header, err := proto.Marshal(pb.BlockHeader.RawData)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(header)
	pb.BlockHeader.WitnessSignature, err = crypto.Sign(digest[:], key)
	if err != nil {
		t.Fatal(err)
	}
	signed := types.NewBlockFromPB(pb)
	db, err := openPebbleDB(makeDBFlagSet(t, nil), chainDataDir(fixture.dir))
	if err != nil {
		t.Fatalf("open fixture db for block %d: %v", blockNum, err)
	}
	if err := rawdb.WriteBlock(db, signed); err != nil {
		storedReplayTestClose(t, db)
		t.Fatalf("write block %d: %v", blockNum, err)
	}
	storedReplayTestClose(t, db)
	fixture.blocks = append(fixture.blocks, signed)
	return signed
}

func TestGtronRestartFromMidReplayFailureDrainsAsyncWorkers(t *testing.T) {
	fixture := seedStoredReplayTestDatadir(t, false)
	appendEmptySignedStoredReplayBlock(t, &fixture, 3)
	if err := gtron(storedReplayTestContext(t, append(fixture.args(filepath.Join(t.TempDir(), "replay.jsonl"), "3"), "--history.enabled=false")...)); err != nil {
		t.Fatalf("seed head at block 3: %v", err)
	}
	// Keep block 1 completely valid and corrupt block 2's WitnessSignature so
	// reset+replay to block 2 (< head 3) successfully executes block 1
	// (potentially scheduling async commit/flush work) and then fails
	// mid-replay on block 2 before closing stores.
	db, err := openPebbleDB(makeDBFlagSet(t, nil), chainDataDir(fixture.dir))
	if err != nil {
		t.Fatalf("open fixture db: %v", err)
	}
	corruptedPB := proto.Clone(fixture.blocks[1].Proto()).(*corepb.Block)
	corruptedPB.BlockHeader.WitnessSignature = nil
	corruptedBlock2 := types.NewBlockFromPB(corruptedPB)
	if corruptedBlock2.Hash() != fixture.blocks[1].Hash() {
		storedReplayTestClose(t, db)
		t.Fatalf("corrupted block 2 hash changed: got %s want %s", corruptedBlock2.Hash().Hex(), fixture.blocks[1].Hash().Hex())
	}
	if err := rawdb.WriteBlock(db, corruptedBlock2); err != nil {
		storedReplayTestClose(t, db)
		t.Fatalf("write corrupted block 2: %v", err)
	}
	storedReplayTestClose(t, db)

	args := []string{
		"--datadir", fixture.dir,
		"--genesis", fixture.genesisPath,
		"--history.enabled=false",
		"--sync.async-commit",
		"--sync.restart-from", "2",
		"--sync.restart-only",
		"--freezer.disable",
		"--db.cache", "32",
		"--db.memtable", "8",
		"--state.trie.cache", "0",
	}
	err = gtron(storedReplayTestContext(t, args...))
	if err == nil || !strings.Contains(err.Error(), dpos.ErrInvalidSignature.Error()) {
		t.Fatalf("mid-replay restart-from error = %v, want %q", err, dpos.ErrInvalidSignature.Error())
	}
	assertStoredReplayNoNodeKey(t, fixture.dir)

	// Store must be cleanly closed and reopenable after draining in-flight workers.
	reopened, err := openPebbleDB(makeDBFlagSet(t, nil), chainDataDir(fixture.dir))
	if err != nil {
		t.Fatalf("reopen db after mid-replay failure: %v", err)
	}
	storedReplayTestClose(t, reopened)
}

func TestGtronRestartFromSameHeightIsNoOp(t *testing.T) {
	fixture := seedStoredReplayTestDatadir(t, false)
	if err := gtron(storedReplayTestContext(t, append(fixture.args(filepath.Join(t.TempDir(), "replay.jsonl"), "2"), "--history.enabled=false")...)); err != nil {
		t.Fatalf("seed head at block 2: %v", err)
	}
	args := []string{
		"--datadir", fixture.dir,
		"--genesis", fixture.genesisPath,
		"--history.enabled=false",
		"--sync.restart-from", "2",
		"--sync.restart-only",
		"--sync.restart-require-incremental",
		"--freezer.disable",
		"--db.cache", "32",
		"--db.memtable", "8",
		"--state.trie.cache", "0",
	}
	if err := gtron(storedReplayTestContext(t, args...)); err != nil {
		t.Fatalf("same-height restart-from must be a clean no-op: %v", err)
	}
	db, err := openPebbleDB(makeDBFlagSet(t, nil), chainDataDir(fixture.dir))
	if err != nil {
		t.Fatalf("reopen after same-height restart-from: %v", err)
	}
	defer storedReplayTestClose(t, db)
	if got := rawdb.ReadHeadBlockHash(db); got != fixture.blocks[1].Hash() {
		t.Fatalf("durable head = %s, want %s", got.Hex(), fixture.blocks[1].Hash().Hex())
	}
}

func TestDrainAndCloseRestartFailureOrder(t *testing.T) {
	var order []string
	drainAndCloseRestartFailure(
		func() { order = append(order, "commit") },
		func() { order = append(order, "flush") },
		func() { order = append(order, "closeStores") },
	)
	want := []string{"commit", "flush", "closeStores"}
	if !slices.Equal(order, want) {
		t.Fatalf("restart failure drain order = %v, want %v", order, want)
	}
}
