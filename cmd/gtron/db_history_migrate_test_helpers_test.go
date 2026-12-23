package main

import (
	"crypto/sha256"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func historyInspectionFileHashes(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	out := make(map[string][32]byte)
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		contents, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		out[rel] = sha256.Sum256(contents)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func historyMigrationSourceFixture(t *testing.T) string {
	t.Helper()
	source := t.TempDir()
	db, err := rawdb.NewPebbleDB(chainDataDir(source), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	rawdb.SetStateHistoryCrossBlockDedup(true)
	defer rawdb.SetStateHistoryCrossBlockDedup(false)
	previous := make([]byte, 256<<10)
	_, _ = rand.New(rand.NewSource(20260915)).Read(previous)
	var parent common.Hash
	for n := uint64(1); n <= 4; n++ {
		block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(n), Timestamp: int64(n * 3000), ParentHash: parent.Bytes()}}})
		parent = block.Hash()
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatal(err)
		}
		begin, end := n, n
		if n == 2 {
			end = 3
		} else if n > 2 {
			begin, end = n+1, n+1
		}
		if err := rawdb.WriteStateTxRange(db, n, block.Hash(), begin, end); err != nil {
			t.Fatal(err)
		}
		if n == 2 || n == 4 {
			buffer := blockbuffer.New(db)
			buffer.BeginBlock(block.Hash(), n)
			row := &rawdb.StateDomainChange{BlockNum: n, TxNum: begin, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.Address{0x41, 1}, Domain: kvdomains.SystemDelegation, Key: []byte("large"), PrevExists: true, Prev: previous}
			rows := []*rawdb.StateDomainChange{row}
			if n == 2 {
				second := *row
				second.TxNum, second.Seq, second.Key = end, 2, []byte("second")
				rows = append(rows, &second)
			}
			if err := rawdb.WriteStateDomainChangeBlockRows(buffer, rows); err != nil {
				t.Fatal(err)
			}
			buffer.CommitBlock()
			if err := buffer.Flush(db); err != nil {
				t.Fatal(err)
			}
			buffer.Discard()
		}
		if n == 1 {
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, n, block.Hash()); err != nil {
				t.Fatal(err)
			}
		}
		if n == 4 {
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, n, block.Hash()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return source
}
