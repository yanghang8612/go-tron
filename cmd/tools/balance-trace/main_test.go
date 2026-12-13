package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

type balanceTraceReaderStub struct {
	owner      []byte
	block      int64
	balance    int64
	trace      *contractpb.BlockBalanceTrace
	blockErr   error
	accountErr error
}

func (r *balanceTraceReaderStub) BlockBalanceTrace(blockNum int64) (*contractpb.BlockBalanceTrace, bool, error) {
	if r.blockErr != nil {
		return nil, false, r.blockErr
	}
	if r.trace == nil || blockNum != r.block {
		return nil, false, nil
	}
	return r.trace, true, nil
}

func (r *balanceTraceReaderStub) AccountTraceAtOrBefore(owner []byte, blockNum int64) (int64, int64, bool, error) {
	if r.accountErr != nil {
		return 0, 0, false, r.accountErr
	}
	if blockNum < r.block || !bytes.Equal(owner, r.owner) {
		return 0, 0, false, nil
	}
	return r.block, r.balance, true, nil
}

func TestTxPrefixReadsColdBalanceTraceFromChainDB(t *testing.T) {
	chainDB := rawdb.NewMemoryChainDB()
	target := testAddress(0x11)
	tx := testTransferTx(t, target, testAddress(0x22))
	txHash := tx.Hash()
	reader := &balanceTraceReaderStub{
		owner:   append([]byte(nil), target.Bytes()...),
		block:   7,
		balance: 1234,
		trace: &contractpb.BlockBalanceTrace{
			BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{Number: 7},
			TransactionBalanceTrace: []*contractpb.TransactionBalanceTrace{{
				TransactionIdentifier: txHash[:],
				Operation: []*contractpb.TransactionBalanceTrace_Operation{{
					OperationIdentifier: 1,
					Address:             target.Bytes(),
					Amount:              -55,
				}},
			}},
		},
	}
	chainDB.SetBalanceTraceReader(reader)

	got, err := txPrefix(7, 0, tx, target, chainDB)
	if err != nil {
		t.Fatalf("txPrefix: %v", err)
	}
	if !strings.Contains(got, "accountTraceBalance=1234") {
		t.Fatalf("txPrefix = %q, want cold account trace balance", got)
	}
	if !strings.Contains(got, "balanceTraceOps=1:-55") {
		t.Fatalf("txPrefix = %q, want cold block balance trace ops", got)
	}
}

func TestTxPrefixReportsColdAccountTraceError(t *testing.T) {
	chainDB := rawdb.NewMemoryChainDB()
	target := testAddress(0x33)
	tx := testTransferTx(t, target, testAddress(0x44))
	chainDB.SetBalanceTraceReader(&balanceTraceReaderStub{
		owner:      append([]byte(nil), target.Bytes()...),
		block:      7,
		accountErr: errors.New("cold account trace corrupt"),
	})

	_, err := txPrefix(7, 0, tx, target, chainDB)
	if err == nil || !strings.Contains(err.Error(), "account trace block 7") || !strings.Contains(err.Error(), "cold account trace corrupt") {
		t.Fatalf("txPrefix account trace error = %v, want cold account trace corruption", err)
	}
}

func TestTxPrefixReportsColdBlockBalanceTraceError(t *testing.T) {
	chainDB := rawdb.NewMemoryChainDB()
	target := testAddress(0x55)
	tx := testTransferTx(t, target, testAddress(0x66))
	chainDB.SetBalanceTraceReader(&balanceTraceReaderStub{
		owner:    append([]byte(nil), target.Bytes()...),
		block:    7,
		balance:  1234,
		blockErr: errors.New("cold block trace corrupt"),
	})

	_, err := txPrefix(7, 0, tx, target, chainDB)
	if err == nil || !strings.Contains(err.Error(), "block balance trace block 7") || !strings.Contains(err.Error(), "cold block trace corrupt") {
		t.Fatalf("txPrefix block trace error = %v, want cold block trace corruption", err)
	}
}

func TestReadBalanceTraceBlockReportsCorruptColdBlock(t *testing.T) {
	chainDB := rawdb.NewChainDB(rawdb.NewMemoryDatabase(), corruptBalanceTraceAncient{})

	got, err := readBalanceTraceBlock(chainDB, 7)
	if err == nil || !strings.Contains(err.Error(), "decode") {
		t.Fatalf("readBalanceTraceBlock = %+v/%v, want cold block decode error", got, err)
	}
}

func TestReadBalanceTraceBlockNumberReportsColdIndexError(t *testing.T) {
	chainDB := rawdb.NewMemoryChainDB()
	chainDB.SetChainIndexReader(balanceTraceErrChainIndex{err: errors.New("cold chain index corrupt")})

	_, _, err := readBalanceTraceBlockNumber(chainDB, tcommon.BytesToHash(bytes.Repeat([]byte{0x77}, tcommon.HashLength)))
	if err == nil || !strings.Contains(err.Error(), "cold chain index corrupt") {
		t.Fatalf("readBalanceTraceBlockNumber error = %v, want cold chain-index corruption", err)
	}
}

func TestReadBalanceTraceBlockStateRootReportsCorruptColdRoot(t *testing.T) {
	chainDB := rawdb.NewChainDB(rawdb.NewMemoryDatabase(), corruptBalanceTraceStateRootAncient{})
	chainDB.SetChainIndexReader(balanceTraceStaticChainIndex{blockNum: 7})

	_, _, err := readBalanceTraceBlockStateRoot(chainDB, tcommon.BytesToHash(bytes.Repeat([]byte{0x88}, tcommon.HashLength)))
	if err == nil || !strings.Contains(err.Error(), "block state root") {
		t.Fatalf("readBalanceTraceBlockStateRoot error = %v, want corrupt cold state-root error", err)
	}
}

func TestOpenBalanceTraceDBIsReadOnlyAndLeavesFilesUntouched(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "gtron", "chaindata")
	wdb, err := rawdb.NewPebbleDB(dbPath, 16, 64)
	if err != nil {
		t.Fatalf("create pebble db: %v", err)
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    1,
				Timestamp: 3000,
			},
		},
	})
	if err := rawdb.WriteBlock(wdb, blk); err != nil {
		t.Fatalf("write block: %v", err)
	}
	rawdb.WriteHeadBlockHash(wdb, blk.Hash())
	if err := wdb.Close(); err != nil {
		t.Fatalf("close writable pebble db: %v", err)
	}

	// Backdate all files in dbPath so any accidental write, LOCK touch, or WAL
	// recovery creates a detectable mtime or file-inventory diff.
	backdated := time.Now().Add(-10 * time.Second).Truncate(time.Second)
	type fileMeta struct {
		size    int64
		modTime time.Time
		isDir   bool
	}
	snapshotDir := func(dir string) map[string]fileMeta {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("readdir %s: %v", dir, err)
		}
		out := make(map[string]fileMeta, len(entries))
		for _, e := range entries {
			info, err := e.Info()
			if err != nil {
				t.Fatalf("stat %s: %v", e.Name(), err)
			}
			out[e.Name()] = fileMeta{
				size:    info.Size(),
				modTime: info.ModTime(),
				isDir:   info.IsDir(),
			}
		}
		return out
	}
	entries, err := os.ReadDir(dbPath)
	if err != nil {
		t.Fatalf("readdir for backdate: %v", err)
	}
	for _, e := range entries {
		if err := os.Chtimes(filepath.Join(dbPath, e.Name()), backdated, backdated); err != nil {
			t.Fatalf("chtimes %s: %v", e.Name(), err)
		}
	}
	before := snapshotDir(dbPath)

	rdb, err := openBalanceTraceDB(dbPath)
	if err != nil {
		t.Fatalf("openBalanceTraceDB: %v", err)
	}
	gotHash, hasHead, err := rawdb.ReadHeadBlockHashStrict(rdb)
	if err != nil || !hasHead || gotHash != blk.Hash() {
		_ = rdb.Close()
		t.Fatalf("ReadHeadBlockHashStrict = %s, %t, %v; want %s", gotHash.Hex(), hasHead, err, blk.Hash().Hex())
	}
	if err := rdb.Put([]byte("ro-probe"), []byte("nope")); err == nil {
		_ = rdb.Close()
		t.Fatal("expected Put on read-only balance-trace DB to fail")
	}
	if err := rdb.Close(); err != nil {
		t.Fatalf("close read-only pebble db: %v", err)
	}

	after := snapshotDir(dbPath)
	if len(after) != len(before) {
		t.Fatalf("pebble file count changed after read-only open: before=%v after=%v", before, after)
	}
	for name, want := range before {
		got, ok := after[name]
		if !ok {
			t.Fatalf("pebble file %q disappeared after read-only open", name)
		}
		if name == "LOCK" {
			// Pebble acquires an OS flock on the 0-byte LOCK file even in read-only mode.
			if got.size != want.size || got.isDir != want.isDir {
				t.Fatalf("pebble LOCK metadata changed: before=%+v after=%+v", want, got)
			}
			continue
		}
		if got.size != want.size || !got.modTime.Equal(want.modTime) || got.isDir != want.isDir {
			t.Fatalf("pebble file %q modified by read-only open: before=%+v after=%+v", name, want, got)
		}
	}
}

type balanceTraceErrChainIndex struct {
	err error
}

func (r balanceTraceErrChainIndex) BlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, r.err
}

func (r balanceTraceErrChainIndex) TransactionBlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, r.err
}

type balanceTraceStaticChainIndex struct {
	blockNum uint64
}

func (r balanceTraceStaticChainIndex) BlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return r.blockNum, true, nil
}

func (r balanceTraceStaticChainIndex) TransactionBlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return r.blockNum, true, nil
}

type corruptBalanceTraceAncient struct{}

func (corruptBalanceTraceAncient) Ancient(kind string, _ uint64) ([]byte, error) {
	if kind != rawdb.AncientBlocksTable {
		return nil, rawdb.ErrNotInAncient
	}
	return []byte{0xff}, nil
}

func (corruptBalanceTraceAncient) AncientRange(string, uint64, uint64, uint64) ([][]byte, error) {
	return nil, rawdb.ErrNotInAncient
}

func (corruptBalanceTraceAncient) AncientCount(string) (uint64, error) {
	return 0, nil
}

func (corruptBalanceTraceAncient) HasAncient(kind string, _ uint64) (bool, error) {
	return kind == rawdb.AncientBlocksTable, nil
}

type corruptBalanceTraceStateRootAncient struct{}

func (corruptBalanceTraceStateRootAncient) Ancient(kind string, _ uint64) ([]byte, error) {
	if kind != rawdb.AncientStateRootsTable {
		return nil, rawdb.ErrNotInAncient
	}
	return []byte{0x01}, nil
}

func (corruptBalanceTraceStateRootAncient) AncientRange(string, uint64, uint64, uint64) ([][]byte, error) {
	return nil, rawdb.ErrNotInAncient
}

func (corruptBalanceTraceStateRootAncient) AncientCount(string) (uint64, error) {
	return 0, nil
}

func (corruptBalanceTraceStateRootAncient) HasAncient(kind string, _ uint64) (bool, error) {
	return kind == rawdb.AncientStateRootsTable, nil
}

func testAddress(fill byte) tcommon.Address {
	raw := make([]byte, tcommon.AddressLength)
	raw[0] = tcommon.AddressPrefixMainnet
	for i := 1; i < len(raw); i++ {
		raw[i] = fill
	}
	return tcommon.BytesToAddress(raw)
}

func testTransferTx(t *testing.T, owner, to tcommon.Address) *types.Transaction {
	t.Helper()
	param, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       100,
	})
	if err != nil {
		t.Fatalf("pack transfer: %v", err)
	}
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
			Timestamp:  1,
			Expiration: 2,
		},
	})
}
