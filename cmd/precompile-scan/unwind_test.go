package main

import (
	"encoding/binary"
	"path/filepath"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

func TestUnwindSparseCutWithJournalTail(t *testing.T) {
	for _, tier := range []string{"journal", "cold", "missing", "empty", "empty-journal"} {
		t.Run(tier, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "gtron")
			hot := rawdb.NewMemoryDatabase()
			owner := tcommon.Address{0x41, 1}
			change := func(n uint64) *rawdb.StateDomainChange {
				return &rawdb.StateDomainChange{BlockNum: n, BlockHash: tcommon.Hash{byte(n)}, TxNum: 2*n - 1,
					FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: owner, PrevExists: true, Prev: binary.BigEndian.AppendUint64(nil, n-1)}
			}
			// The cut's metadata survived in chaindata, but none of its changes did.
			cutEnd := uint64(4)
			if tier == "empty" {
				cutEnd = 3
			}
			if err := rawdb.WriteStateTxRange(hot, 2, change(2).BlockHash, 3, cutEnd); err != nil {
				t.Fatal(err)
			}
			var cold *snapshots.Manager
			if tier == "cold" {
				src := rawdb.NewMemoryDatabase()
				if err := rawdb.WriteStateTxRange(src, 2, change(2).BlockHash, 3, 4); err != nil {
					t.Fatal(err)
				}
				if err := rawdb.WriteStateDomainChange(src, change(2)); err != nil {
					t.Fatal(err)
				}
				snapDir := filepath.Join(dir, "state-snapshots")
				refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(src, snapDir, 3, 4, "history/state-domain-change-cut.seg")
				if err != nil {
					t.Fatal(err)
				}
				if err := snapshots.PublishManifest(snapDir, snapshots.NewManifest(3, 4, refs)); err != nil {
					t.Fatal(err)
				}
				cold, err = snapshots.OpenManager(snapDir)
				if err != nil {
					t.Fatal(err)
				}
				defer cold.Close()
			}
			jDir := filepath.Join(dir, "journal")
			j, err := archivejournal.Open(archivejournal.Config{Dir: jDir, StateEnabled: true})
			if err != nil {
				t.Fatal(err)
			}
			first := uint64(3)
			if tier == "journal" || tier == "empty-journal" {
				first = 2
			}
			for n := first; n <= 4; n++ {
				tr := &rawdb.StateTxRange{BlockNum: n, BlockHash: change(n).BlockHash, BeginTxNum: 2*n - 1, EndTxNum: 2 * n}
				rows := []*rawdb.StateDomainChange{change(n)}
				if tier == "empty-journal" && n == 2 {
					rows = nil
				}
				frame, err := archivejournal.EncodeStateBlockFrame(tr, rows)
				if err != nil {
					t.Fatal(err)
				}
				if err := j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: n, StateFrame: frame}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := j.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := j.PublishAppended(); err != nil {
				t.Fatal(err)
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			idx, err := archivejournal.OpenReadOnlyStateJournalIndex(jDir)
			if err != nil {
				t.Fatal(err)
			}
			for _, mode := range []string{"single", "range", "range-inside-journal"} {
				t.Run(mode, func(t *testing.T) {
					u := newBlockUnwinder(hot, cold, 4)
					u.journal = idx
					overlay := rawdb.NewMemoryDatabase()
					if err := rawdb.WriteStateKVGeneration(overlay, owner, 4); err != nil {
						t.Fatal(err)
					}
					var err error
					want := uint64(1)
					switch mode {
					case "single":
						for n := uint64(4); n >= 2; n-- {
							if _, err = u.UnwindBlock(overlay, n); err != nil {
								break
							}
						}
					case "range":
						err = u.UnwindRange(t.Context(), overlay, 4, 1, nil)
					case "range-inside-journal":
						want = 3
						err = u.UnwindRange(t.Context(), overlay, 4, 3, nil)
					}
					if mode != "range-inside-journal" {
						if tier == "missing" || tier == "empty-journal" {
							if err == nil || !strings.Contains(err.Error(), "block 2") {
								t.Fatalf("expected uncovered cut error, got %v", err)
							}
							return
						}
						if tier == "empty" {
							want = 2
						}
					}
					if err != nil {
						t.Fatal(err)
					}
					if got, ok, err := rawdb.ReadStateKVGeneration(overlay, owner); err != nil || !ok || got != want {
						t.Fatalf("generation=%d present=%t err=%v want %d", got, ok, err, want)
					}
				})
			}
		})
	}
}
