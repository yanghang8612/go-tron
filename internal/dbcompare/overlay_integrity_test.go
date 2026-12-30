package dbcompare

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func overlayTestConfig(t *testing.T) AsOfOverlayConfig {
	t.Helper()
	base := rawdb.NewMemoryDatabase()
	t.Cleanup(func() { _ = base.Close() })
	var parent tcommon.Hash
	for n := uint64(0); n <= 3; n++ {
		block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number: int64(n), Timestamp: int64(n) * 3000, ParentHash: parent.Bytes(),
		}}})
		if err := rawdb.WriteBlock(base, block); err != nil {
			t.Fatal(err)
		}
		parent = block.Hash()
		if err := rawdb.WriteStateTxRange(base, n, parent, n, n); err != nil {
			t.Fatal(err)
		}
	}
	rawdb.WriteHeadBlockHash(base, parent)
	if err := rawdb.InitializeStateCommitment(base); err != nil {
		t.Fatal(err)
	}
	overlay, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = overlay.Close() })
	return AsOfOverlayConfig{BaseChainData: base, ChainDB: rawdb.NewChainDB(base, rawdb.NoopAncient{}), OverlayDB: overlay, TargetHeight: 1}
}

type overlayReadFault struct {
	ethdb.KeyValueStore
	key []byte
}

func (db overlayReadFault) Get(key []byte) ([]byte, error) {
	if bytes.Equal(key, db.key) {
		return nil, io.ErrUnexpectedEOF
	}
	return db.KeyValueStore.Get(key)
}

func (db overlayReadFault) IsKeyNotFound(err error) bool {
	return db.KeyValueStore.(interface{ IsKeyNotFound(error) bool }).IsKeyNotFound(err)
}

type overlayIteratorFault struct{ ethdb.KeyValueStore }
type failedOverlayIterator struct{ ethdb.Iterator }

func (db overlayIteratorFault) NewIterator(prefix, start []byte) ethdb.Iterator {
	return failedOverlayIterator{db.KeyValueStore.NewIterator(prefix, start)}
}

func (failedOverlayIterator) Error() error { return io.ErrUnexpectedEOF }

func TestAsOfOverlayUninitializedBase(t *testing.T) {
	cfg := overlayTestConfig(t)
	if err := cfg.BaseChainData.Delete(rawdb.StateCommitmentHeadKey()); err != nil {
		t.Fatal(err)
	}
	if _, err := BuildAsOfOverlay(t.Context(), cfg); !errors.Is(err, rawdb.ErrStateCommitmentHead) {
		t.Fatalf("uninitialized state error: %v", err)
	}
	if ok, err := cfg.OverlayDB.Has(overlayMetaKey); err != nil || ok {
		t.Fatalf("uninitialized base changed overlay: %t, %v", ok, err)
	}
}

func TestAsOfOverlayEmptyCheckFailure(t *testing.T) {
	cfg := overlayTestConfig(t)
	cfg.OverlayDB = overlayIteratorFault{cfg.OverlayDB}
	if _, err := BuildAsOfOverlay(t.Context(), cfg); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("empty check failure: %v", err)
	}
	if present, err := cfg.OverlayDB.Has(overlayMetaKey); err != nil || present {
		t.Fatalf("wrote sentinel despite failed iterator: %t, %v", present, err)
	}
}

func TestAsOfOverlayRefusesUnownedPebble(t *testing.T) {
	for _, tc := range []struct{ name, meta string }{
		{"unmarked", ""}, {"malformed", "{"}, {"null", "null"}, {"no-version", "{}"}, {"future-version", `{"version":5}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := overlayTestConfig(t)
			before := map[string]string{"unrelated": "keep", "\x00data": "keep this too"}
			if tc.meta != "" {
				before[string(overlayMetaKey)] = tc.meta
			}
			for k, v := range before {
				if err := cfg.OverlayDB.Put([]byte(k), []byte(v)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := BuildAsOfOverlay(t.Context(), cfg); err == nil || (tc.meta == "" && !strings.Contains(err.Error(), "refusing")) {
				t.Fatalf("expected refusal, got %v", err)
			}
			if err := clearOverlayDB(cfg.OverlayDB); err == nil {
				t.Fatal("clearOverlayDB accepted an unowned database")
			}
			it := cfg.OverlayDB.NewIterator(nil, nil)
			defer it.Release()
			for it.Next() {
				v, ok := before[string(it.Key())]
				if !ok || v != string(it.Value()) {
					t.Fatalf("modified %x=%x", it.Key(), it.Value())
				}
				delete(before, string(it.Key()))
			}
			if it.Error() != nil || len(before) != 0 {
				t.Fatalf("lost keys %v, err=%v", before, it.Error())
			}
		})
	}
}

func TestAsOfOverlayReadErrors(t *testing.T) {
	cfg := overlayTestConfig(t)
	data := []byte("existing")
	for _, key := range [][]byte{overlayMetaKey, data} {
		if err := cfg.OverlayDB.Put(key, []byte("preserved")); err != nil {
			t.Fatal(err)
		}
	}
	cfg.OverlayDB = overlayReadFault{cfg.OverlayDB, overlayMetaKey}
	if _, err := BuildAsOfOverlay(t.Context(), cfg); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("metadata failure = %v", err)
	}
	if got, err := cfg.OverlayDB.Get(data); err != nil || string(got) != "preserved" {
		t.Fatalf("data after failure = %q, %v", got, err)
	}
	// Both materialization lookups use this presence-aware read after a Bloom hit.
	fault := overlayReadFault{cfg.OverlayDB, data}
	if _, _, _, err := readOverlayOrder(fault, data); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("preimage lookup failure = %v", err)
	}
	if _, err := NewOverlayKV(fault, cfg.BaseChainData).Get(data); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("overlay read failure = %v", err)
	}
	if _, found, err := readOptionalKey(fault, []byte("absent")); found || err != nil {
		t.Fatalf("absent key found=%t, err=%v", found, err)
	}
}

func TestAsOfOverlayStopsOnRevertedReadError(t *testing.T) {
	cfg := overlayTestConfig(t)
	cfg.OverlayDB = overlayReadFault{cfg.OverlayDB, rawdb.StateCommitmentHeadKey()}
	if _, err := BuildAsOfOverlay(t.Context(), cfg); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("reverted read failure: %v", err)
	}
	if meta, ok, err := ReadAsOfOverlayMeta(cfg.OverlayDB); err != nil || !ok || meta.Complete {
		t.Fatalf("bad failure sentinel: %+v, %v", meta, err)
	}
}

func TestAsOfOverlayRebuildV3AndMaskWitnessSchedule(t *testing.T) {
	cfg := overlayTestConfig(t)
	headList := []tcommon.Address{tcommon.BytesToAddress(address(1))}
	if err := rawdb.WritePreviousShuffledWitnesses(cfg.BaseChainData, headList); err != nil {
		t.Fatal(err)
	}
	meta, err := BuildAsOfOverlay(t.Context(), cfg)
	if err != nil || meta.Version != 4 || !meta.Complete {
		t.Fatalf("empty overlay build: %+v err=%v", meta, err)
	}
	meta.Version = 3
	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.OverlayDB.Put(overlayMetaKey, raw); err != nil {
		t.Fatal(err)
	}
	stale := []byte("stale-v3")
	if err := cfg.OverlayDB.Put(stale, []byte("bad")); err != nil {
		t.Fatal(err)
	}
	meta, err = BuildAsOfOverlay(t.Context(), cfg)
	if err != nil || meta.Version != 4 || !meta.Complete {
		t.Fatalf("rebuild: %+v err=%v", meta, err)
	}
	if ok, err := cfg.OverlayDB.Has(stale); err != nil || ok {
		t.Fatalf("v3 row still present=%t, err=%v", ok, err)
	}
	view := NewOverlayKV(cfg.OverlayDB, cfg.BaseChainData)
	if len(rawdb.ReadPreviousShuffledWitnesses(view)) != 0 || len(rawdb.ReadPreviousShuffledWitnesses(cfg.BaseChainData)) != 1 {
		t.Fatal("stale head schedule leaked or was mutated")
	}
	java := rawdb.NewMemoryDatabase()
	if err := java.Put([]byte("previous_shuffled_witnesses"), address(2)); err != nil {
		t.Fatal(err)
	}
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(view)))
	if err != nil {
		t.Fatal(err)
	}
	c := &comparer{opts: Options{AsOfMeta: meta, MaxDifferences: 10}, report: new(Report)}
	if err := c.compareWitnessSchedule(view, sdb, java); err != nil {
		t.Fatal(err)
	}
	if r := c.report.Stores[0]; r.Skipped != 1 || r.Mismatches() != 0 || r.Equal != 0 {
		t.Fatalf("rewound schedule: %+v", r)
	}
	if err := c.compareWitnessSchedule(cfg.BaseChainData, sdb, java); err != nil {
		t.Fatal(err)
	}
	if r := c.report.Stores[1]; r.Different != 1 {
		t.Fatalf("live schedule: %+v", r)
	}
}

func TestAsOfOverlaySparseCut(t *testing.T) {
	for _, tier := range []string{"journal", "cold", "window-cold", "missing", "empty-journal", "empty-cold"} {
		t.Run(tier, func(t *testing.T) {
			cfg := overlayTestConfig(t)
			owner := tcommon.BytesToAddress(address(4))
			base := cfg.BaseChainData
			cut := rawdb.ReadBlock(cfg.ChainDB, 2).Hash()
			if err := rawdb.WriteStateTxRange(base, 2, cut, 2, 3); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateTxRange(base, 3, rawdb.ReadHeadBlockHash(base), 4, 4); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateKVGeneration(base, owner, 9); err != nil {
				t.Fatal(err)
			}
			row := &rawdb.StateDomainChange{BlockNum: 2, BlockHash: cut, TxNum: 2, FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: owner, PrevExists: true, Prev: binary.BigEndian.AppendUint64(nil, 7)}
			switch tier {
			case "journal", "empty-journal":
				cfg.JournalDir = t.TempDir()
				j, err := archivejournal.Open(archivejournal.Config{Dir: cfg.JournalDir, StateEnabled: true})
				if err != nil {
					t.Fatal(err)
				}
				tr := &rawdb.StateTxRange{BlockNum: 2, BlockHash: cut, BeginTxNum: 2, EndTxNum: 3}
				rows := []*rawdb.StateDomainChange{row}
				if tier == "empty-journal" {
					rows = nil
				}
				frame, err := archivejournal.EncodeStateBlockFrame(tr, rows)
				if err != nil {
					t.Fatal(err)
				}
				if err := j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: 2, StateFrame: frame}}); err != nil {
					t.Fatal(err)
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
			case "cold", "window-cold", "empty-cold":
				if tier == "window-cold" {
					// Block 1 is hot and empty. The cold segment starts at 2,
					// outside the contiguous prefix starting at the target.
					cfg.TargetHeight = 0
				}
				src := rawdb.NewMemoryDatabase()
				if err := rawdb.WriteStateTxRange(src, 2, cut, 2, 3); err != nil {
					t.Fatal(err)
				}
				if tier != "empty-cold" {
					if err := rawdb.WriteStateDomainChange(src, row); err != nil {
						t.Fatal(err)
					}
				}
				dir := t.TempDir()
				refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(src, dir, 2, 3, "history/state-domain-change-cut.seg")
				if err != nil {
					t.Fatal(err)
				}
				if err := snapshots.PublishManifest(dir, snapshots.NewManifest(2, 3, refs)); err != nil {
					t.Fatal(err)
				}
				cfg.SnapshotManager, err = snapshots.OpenManager(dir)
				if err != nil {
					t.Fatal(err)
				}
				defer cfg.SnapshotManager.Close()
			}
			meta, err := BuildAsOfOverlay(t.Context(), cfg)
			if tier == "missing" || tier == "empty-journal" || tier == "empty-cold" {
				if err == nil || !strings.Contains(err.Error(), "block 2") {
					t.Fatalf("expected cut gap, got %+v, %v", meta, err)
				}
				if m, ok, err := ReadAsOfOverlayMeta(cfg.OverlayDB); err != nil || !ok || m.Complete {
					t.Fatalf("failed build sentinel: %+v, %v", m, err)
				}
				if err := rawdb.WriteStateDomainChange(base, row); err != nil {
					t.Fatal(err)
				}
				meta, err = BuildAsOfOverlay(t.Context(), cfg)
			}
			if err != nil || !meta.Complete {
				t.Fatalf("overlay: %+v, %v", meta, err)
			}
			if got, ok, err := rawdb.ReadStateKVGeneration(NewOverlayKV(cfg.OverlayDB, base), owner); err != nil || !ok || got != 7 {
				t.Fatalf("unwound generation=%d present=%t err=%v", got, ok, err)
			}
		})
	}
}

func TestComparePropertiesInt32Bounds(t *testing.T) {
	for _, v := range []int64{math.MinInt32 - 1, math.MinInt32, -1, math.MaxInt32, math.MaxInt32 + 1, 1<<32 + 7} {
		gtron, java := rawdb.NewMemoryDatabase(), rawdb.NewMemoryDatabase()
		sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		dp := state.NewDynamicProperties()
		dp.Set("energy_fee", v)
		if err := java.Put([]byte("ENERGY_FEE"), binary.BigEndian.AppendUint32(nil, uint32(v))); err != nil {
			t.Fatal(err)
		}
		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareProperties(gtron, sdb, dp, java); err != nil {
			t.Fatal(err)
		}
		r := c.report.Stores[0]
		if v < math.MinInt32 || v > math.MaxInt32 {
			if r.Different != 1 || r.Equal != 0 || !strings.Contains(c.report.Differences[0].Detail, "outside int32") {
				t.Fatalf("v=%d: %+v", v, r)
			}
		} else if r.Equal != 1 || r.Mismatches() != 0 {
			t.Fatalf("v=%d: %+v", v, r)
		}
	}
}
