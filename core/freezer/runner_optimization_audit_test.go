package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// auditAncientBodyStore changes only the body presented to the maintenance
// reader. This lets malformed historical bytes reach the exact production
// iterator without first passing through a canonicalizing test builder.
type auditAncientBodyStore struct {
	FreezerStore
	body []byte
}

// auditTransactionIndexMaintenanceStore exposes a large immutable coverage
// while serving one canonical empty body for every block. It keeps the test
// focused on scheduler admission and durable quantum boundaries instead of
// spending time constructing thousands of unrelated V2 fixtures.
type auditTransactionIndexMaintenanceStore struct {
	FreezerStore
	body       []byte
	bodyFor    func(uint64) []byte
	coverage   uint64
	v2Coverage uint64
	dir        string
	published  atomic.Bool
	merge      bool
	mergeCalls atomic.Uint64
	mergeBlock bool
	mergeStart chan struct{}
	mergeOnce  atomic.Bool
}

func (s *auditTransactionIndexMaintenanceStore) Ancient(kind string, number uint64) ([]byte, error) {
	if kind == rawdbAncientBlocks && number < s.v2Coverage {
		if s.bodyFor != nil {
			return s.bodyFor(number), nil
		}
		return s.body, nil
	}
	return s.FreezerStore.Ancient(kind, number)
}

func (s *auditTransactionIndexMaintenanceStore) AncientDatadir() (string, error) {
	return s.dir, nil
}

func (s *auditTransactionIndexMaintenanceStore) TransactionIndexCoverage() uint64 {
	return s.coverage
}

func (s *auditTransactionIndexMaintenanceStore) PublishTransactionIndexRun(result rawdbfreezer.TransactionIndexBuildResult) error {
	s.coverage = result.EndBlock
	s.published.Store(true)
	return nil
}

func (s *auditTransactionIndexMaintenanceStore) CompactTransactionIndexTail() (bool, error) {
	s.mergeCalls.Add(1)
	return s.merge, nil
}

func (s *auditTransactionIndexMaintenanceStore) CompactTransactionIndexTailContext(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.mergeBlock {
		s.mergeCalls.Add(1)
		if s.mergeOnce.CompareAndSwap(false, true) {
			close(s.mergeStart)
		}
		<-ctx.Done()
		return false, ctx.Err()
	}
	return s.CompactTransactionIndexTail()
}

func (s *auditTransactionIndexMaintenanceStore) V2Coverage() uint64 {
	return s.v2Coverage
}

func (s *auditTransactionIndexMaintenanceStore) MigrateV2(rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error) {
	return rawdbfreezer.V2MigrationResult{}, nil
}

func (s *auditAncientBodyStore) Ancient(kind string, number uint64) ([]byte, error) {
	if kind == rawdbAncientBlocks {
		return s.body, nil
	}
	return s.FreezerStore.Ancient(kind, number)
}

func auditBytesField(number protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, number, protowire.BytesType), value)
}

func auditVarintField(number protowire.Number, value uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(nil, number, protowire.VarintType), value)
}

func TestTransactionIndexOptimizationMatchesAuthoritativeBlockDecode(t *testing.T) {
	canonicalRaw := append(auditVarintField(8, 1), auditVarintField(14, 2)...)
	canonicalTx := auditBytesField(1, canonicalRaw)
	canonicalBlock := auditBytesField(1, canonicalTx)
	prePQHeader := auditBytesField(2, auditBytesField(1, auditVarintField(10, 36)))
	postPQHeader := auditBytesField(2, auditBytesField(1, auditVarintField(10, 37)))
	legacyTx := append(append([]byte(nil), canonicalTx...), auditBytesField(6, []byte{0xff})...)
	cases := map[string][]byte{
		"canonical": canonicalBlock,
		"raw_fields_out_of_order": auditBytesField(1, auditBytesField(1,
			append(auditVarintField(14, 2), auditVarintField(8, 1)...))),
		"duplicate_raw_data_merge": auditBytesField(1, append(
			auditBytesField(1, auditVarintField(8, 1)), auditBytesField(1, auditVarintField(14, 2))...)),
		"duplicate_raw_scalar_last_wins": auditBytesField(1, auditBytesField(1,
			append(auditVarintField(14, 2), auditVarintField(14, 3)...))),
		"non_minimal_raw_varint": auditBytesField(1, auditBytesField(1, []byte{0x70, 0x82, 0x00})),
		"non_minimal_raw_tag":    auditBytesField(1, auditBytesField(1, []byte{0xf0, 0x00, 0x02})),
		"explicit_default_scalar": auditBytesField(1, auditBytesField(1,
			append(auditVarintField(8, 0), auditVarintField(14, 2)...))),
		"unknown_raw_field": auditBytesField(1, auditBytesField(1,
			append(auditVarintField(63, 3), canonicalRaw...))),
		"known_field_wrong_wire_type": auditBytesField(1, auditBytesField(1,
			append(auditBytesField(14, []byte{2}), canonicalRaw...))),
		"missing_raw_data_zero_hash":   auditBytesField(1, nil),
		"present_empty_raw_data_hash":  auditBytesField(1, auditBytesField(1, nil)),
		"legacy_pre_pq":                append(append([]byte(nil), prePQHeader...), auditBytesField(1, legacyTx)...),
		"post_pq_malformed_nested":     append(append([]byte(nil), postPQHeader...), auditBytesField(1, legacyTx)...),
		"malformed_transaction_suffix": auditBytesField(1, append(append([]byte(nil), canonicalTx...), 0xff)),
		"malformed_raw_suffix": auditBytesField(1, auditBytesField(1,
			append(append([]byte(nil), canonicalRaw...), 0xff))),
		"malformed_result_after_raw": auditBytesField(1, append(
			append([]byte(nil), canonicalTx...), auditBytesField(5, []byte{0xff})...)),
		"malformed_header_after_transaction": append(append([]byte(nil), canonicalBlock...), auditBytesField(2, []byte{0xff})...),
		"malformed_second_transaction":       append(append([]byte(nil), canonicalBlock...), auditBytesField(1, []byte{0xff})...),
		"malformed_block_suffix":             append(append([]byte(nil), canonicalBlock...), 0xff),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			store := &auditAncientBodyStore{FreezerStore: wrapFreezer(newFreezer(t)), body: body}
			r := New(newFakeChain(), store, Config{Enabled: true})
			want, decodeErr := coretypes.UnmarshalBlockBorrowed(body)
			var entries []rawdbfreezer.TransactionIndexEntry
			rows, err := r.iterateTransactionIndexEntriesContext(context.Background(), 7, 8, func(entry rawdbfreezer.TransactionIndexEntry) error {
				entries = append(entries, entry)
				return nil
			})
			if decodeErr != nil {
				if err == nil || rows != 0 || len(entries) != 0 {
					t.Fatalf("malformed full block yielded rows=%d entries=%d err=%v; authoritative error=%v", rows, len(entries), err, decodeErr)
				}
				return
			}
			transactions := want.Transactions()
			if err != nil || rows != uint64(len(transactions)) || len(entries) != len(transactions) {
				t.Fatalf("rows=%d entries=%d err=%v, want %d", rows, len(entries), err, len(transactions))
			}
			for ordinal, tx := range transactions {
				location, err := rawdb.EncodeTransactionLocation(7, ordinal)
				if err != nil {
					t.Fatal(err)
				}
				if entries[ordinal].Hash != tx.Hash() || entries[ordinal].Location != location {
					t.Fatalf("entry %d = %+v, want hash=%x location=%d", ordinal, entries[ordinal], tx.Hash(), location)
				}
			}
		})
	}
}

func TestTransactionIndexOptimizationPropagatesYieldFailure(t *testing.T) {
	body := append(auditBytesField(1, auditBytesField(1, auditVarintField(14, 1))),
		auditBytesField(1, auditBytesField(1, auditVarintField(14, 2)))...)
	store := &auditAncientBodyStore{FreezerStore: wrapFreezer(newFreezer(t)), body: body}
	r := New(newFakeChain(), store, Config{Enabled: true})
	injected := errors.New("audit collector failure")
	calls := 0
	rows, err := r.iterateTransactionIndexEntriesContext(context.Background(), 0, 1, func(rawdbfreezer.TransactionIndexEntry) error {
		calls++
		return injected
	})
	if !errors.Is(err, injected) || rows != 0 || calls != 1 {
		t.Fatalf("yield failure rows=%d calls=%d err=%v", rows, calls, err)
	}
}

// auditPruneBatchDB forces one deletion per batch, exercising resumability
// without creating hundreds of thousands of fixture transactions just to fill
// the production 16 MiB batch budget.
type auditPruneBatchDB struct {
	ethdb.KeyValueStore
	writes  int
	failAt  int
	failErr error
	before  func(int)
	after   func(int)
	sync    func() error
}

type auditPruneBatch struct {
	ethdb.Batch
	db *auditPruneBatchDB
}

type auditSyncDelayDB struct {
	ethdb.KeyValueStore
	delay time.Duration
}

func (db *auditSyncDelayDB) SyncKeyValue() error {
	time.Sleep(db.delay)
	return nil
}

func (db *auditPruneBatchDB) NewBatchWithSize(size int) ethdb.Batch {
	return &auditPruneBatch{Batch: db.KeyValueStore.NewBatchWithSize(size), db: db}
}

func (b *auditPruneBatch) ValueSize() int {
	if b.Batch.ValueSize() > 0 {
		return txIndexDeleteBatchBytes
	}
	return 0
}

func (b *auditPruneBatch) Write() error {
	b.db.writes++
	if b.db.before != nil {
		b.db.before(b.db.writes)
	}
	if b.db.writes == b.db.failAt {
		return b.db.failErr
	}
	if err := b.Batch.Write(); err != nil {
		return err
	}
	if b.db.after != nil {
		b.db.after(b.db.writes)
	}
	return nil
}

func (db *auditPruneBatchDB) SyncKeyValue() error {
	if db.sync != nil {
		return db.sync()
	}
	if syncer, ok := db.KeyValueStore.(interface{ SyncKeyValue() error }); ok {
		return syncer.SyncKeyValue()
	}
	return nil
}

func auditTransactionBlockBytes(number uint64) []byte {
	block := coretypes.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number: int64(number),
		}},
		Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{
			Timestamp: int64(number + 1),
		}}},
	})
	body, err := block.Marshal()
	if err != nil {
		panic(err)
	}
	return body
}

func newAuditPublishedTransactionIndex(t *testing.T) (*Runner, *fakeChain, *rawdbfreezer.Freezer, []common.Hash) {
	t.Helper()
	chain := newFakeChain()
	t.Cleanup(func() { _ = chain.db.Close() })
	store := newFreezer(t)
	hashes := make([]common.Hash, 4)
	for number := uint64(0); number < 4; number++ {
		block := coretypes.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(number), Timestamp: int64(number) * 3000}},
			Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{Timestamp: int64(number + 1)}}},
		})
		body, err := block.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		hashes[number] = block.Transactions()[0].Hash()
		ret, err := proto.Marshal(&corepb.TransactionRet{Transactioninfo: []*corepb.TransactionInfo{{Id: hashes[number][:]}}})
		if err != nil {
			t.Fatal(err)
		}
		chain.blockRaw[number], chain.txInfosRaw[number] = body, ret
		chain.stateRootRaw[number] = stateRootBytes(number)
		chain.blockHashByNo[number] = block.Hash()
		if err := rawdb.WriteBlock(chain.db, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionLocation(chain.db, hashes[number][:], number, 0); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteBlockStateRoot(chain.db, block.Hash(), common.BytesToHash(stateRootBytes(number))); err != nil {
			t.Fatal(err)
		}
		if err := writeTxInfosKV(chain.db, number, ret); err != nil {
			t.Fatal(err)
		}
	}
	chain.setSolidified(3)
	r := New(chain, wrapFreezer(store), Config{
		Enabled: true, V2Enabled: true, DirectV2: true,
		V2FrameBlocks: 2, V2SegmentBlocks: 4, TransactionIndexPrefixBits: 8,
	})
	if frozen, err := r.OnePass(); err != nil || frozen != 4 {
		t.Fatalf("freeze fixture = %d/%v", frozen, err)
	}
	r.cfg.TransactionIndexEnabled = true
	if changed, err := r.ensureTransactionIndexCoverageContext(context.Background(), 4); err != nil || !changed {
		t.Fatalf("publish fixture index = %t/%v", changed, err)
	}
	return r, chain, store, hashes
}

func TestTransactionIndexPruneOptimizationResumesAfterPartialBatchFailure(t *testing.T) {
	for _, mode := range []string{"batch_write_error", "context_canceled"} {
		t.Run(mode, func(t *testing.T) {
			r, chain, store, hashes := newAuditPublishedTransactionIndex(t)
			injected := errors.New("audit prune batch write failure")
			db := &auditPruneBatchDB{KeyValueStore: chain.db, failErr: injected}
			chain.db = db
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			wantErr := injected
			if mode == "batch_write_error" {
				db.failAt = 2
			} else {
				wantErr = context.Canceled
				db.after = func(int) { cancel() }
			}
			if changed, err := r.pruneTransactionIndexDebtContext(ctx, 4); changed || !errors.Is(err, wantErr) {
				t.Fatalf("interrupted prune = %t/%v, want false/%v", changed, err, wantErr)
			}
			if progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil || (ok && progress != 0) {
				t.Fatalf("interrupted prune advanced cursor = %d/%t/%v", progress, ok, err)
			}
			// At least one real delete reached the KV store. Both that cold-only
			// lookup and the remaining hot lookups must work before retry.
			hotDB := rawdb.NewChainDB(db, nil)
			if got := rawdb.ReadTransactionIndex(hotDB, hashes[0][:]); got != nil {
				t.Fatalf("first hot row was not deleted before interruption: %v", got)
			}
			assertQueries := func(phase string) {
				t.Helper()
				chainDB := rawdb.NewChainDB(db, rawdb.NewFreezerReader(store))
				for number, hash := range hashes {
					got, ok, err := rawdb.ReadTransactionIndexStrict(chainDB, hash[:])
					if err != nil || !ok || got != uint64(number) {
						t.Fatalf("%s query %d = %d/%t/%v", phase, number, got, ok, err)
					}
				}
			}
			assertQueries("interrupted")
			db.failAt, db.after = 0, nil
			if changed, err := r.pruneTransactionIndexDebtContext(context.Background(), 4); err != nil || !changed {
				t.Fatalf("retry prune = %t/%v", changed, err)
			}
			if progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != 4 {
				t.Fatalf("completed prune cursor = %d/%t/%v", progress, ok, err)
			}
			for number, hash := range hashes {
				if got := rawdb.ReadTransactionIndex(hotDB, hash[:]); got != nil {
					t.Fatalf("retry left hot row %d: %v", number, got)
				}
			}
			assertQueries("resumed")
		})
	}
}

func TestTransactionIndexPruneOptimizationHonorsEligibleCoverage(t *testing.T) {
	r, chain, store, hashes := newAuditPublishedTransactionIndex(t)
	if changed, err := r.pruneTransactionIndexDebtContext(context.Background(), 2); err != nil || !changed {
		t.Fatalf("bounded prune = %t/%v", changed, err)
	}
	if progress, ok, err := rawdb.ReadStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != 2 {
		t.Fatalf("bounded cursor = %d/%t/%v, want 2", progress, ok, err)
	}
	hotDB := rawdb.NewChainDB(chain.db, nil)
	chainDB := rawdb.NewChainDB(chain.db, rawdb.NewFreezerReader(store))
	for number, hash := range hashes {
		got := rawdb.ReadTransactionIndex(hotDB, hash[:])
		if (number < 2 && got != nil) || (number >= 2 && (got == nil || *got != uint64(number))) {
			t.Fatalf("hot row %d = %v after pruning only [0,2)", number, got)
		}
		resolved, ok, err := rawdb.ReadTransactionIndexStrict(chainDB, hash[:])
		if err != nil || !ok || resolved != uint64(number) {
			t.Fatalf("bounded query %d = %d/%t/%v", number, resolved, ok, err)
		}
	}
	if changed, err := r.pruneTransactionIndexDebtContext(context.Background(), 1); err == nil || changed {
		t.Fatalf("regressed eligible coverage accepted: %t/%v", changed, err)
	}
	if changed, err := r.pruneTransactionIndexDebtContext(context.Background(), 4); err != nil || !changed {
		t.Fatalf("remaining range prune = %t/%v", changed, err)
	}
}

func TestTransactionIndexPruneDurationIncludesDurableStageSync(t *testing.T) {
	r, chain, _, _ := newAuditPublishedTransactionIndex(t)
	const syncDelay = 20 * time.Millisecond
	chain.db = &auditSyncDelayDB{KeyValueStore: chain.db, delay: syncDelay}
	if changed, err := r.pruneTransactionIndexDebtContext(context.Background(), 4); err != nil || !changed {
		t.Fatalf("prune changed=%v err=%v", changed, err)
	}
	if elapsed := r.Snapshot().TransactionIndexPruneDuration; elapsed < syncDelay {
		t.Fatalf("prune duration=%s, want at least durable sync delay %s", elapsed, syncDelay)
	}
}

func TestTransactionIndexActiveMaintenanceBuildsAndPrunesUnderOneLease(t *testing.T) {
	chain := newFakeChain()
	store := &auditTransactionIndexMaintenanceStore{
		FreezerStore: wrapFreezer(newFreezer(t)),
		bodyFor:      auditTransactionBlockBytes,
		v2Coverage:   4,
		dir:          t.TempDir(),
	}
	db := &auditPruneBatchDB{KeyValueStore: chain.db}
	chain.db = db
	db.before = func(write int) {
		if !store.published.Load() || store.coverage != 4 {
			t.Fatalf("delete batch %d ran before immutable publication: published=%t coverage=%d", write, store.published.Load(), store.coverage)
		}
	}
	db.sync = func() error {
		progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune)
		if err != nil || !ok || progress != 4 {
			t.Fatalf("durability sync preceded prune stage: progress=%d ok=%t err=%v", progress, ok, err)
		}
		return nil
	}
	var syncing atomic.Bool
	syncing.Store(true)
	namespace := "test/tx-index-active-build-prune/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	r := New(chain, store, Config{
		Enabled:                    true,
		V2Enabled:                  true,
		V2SegmentBlocks:            4,
		TransactionIndexEnabled:    true,
		TransactionIndexPrefixBits: 8,
		SyncActive:                 syncing.Load,
		MetricsNamespace:           namespace,
	})
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || !changed {
		t.Fatalf("active build+prune changed=%t err=%v", changed, err)
	}
	progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune)
	if err != nil || !ok || progress != 4 {
		t.Fatalf("active build+prune progress=%d ok=%t err=%v", progress, ok, err)
	}
	stats := r.Snapshot()
	if stats.TransactionIndexCoverage != 4 || stats.TransactionIndexPruned != 4 || stats.TransactionIndexDebtBlocks != 0 ||
		stats.TransactionIndexRowsArchived != 4 || stats.TransactionIndexRowsPruned != 4 || stats.TransactionIndexBlocksPruned != 4 ||
		stats.TransactionIndexMaintenanceAdmitted != 1 {
		t.Fatalf("active build+prune stats=%+v", stats)
	}
}

func TestTransactionIndexBuildPruneFailureResumesFromPublishedCoverage(t *testing.T) {
	chain := newFakeChain()
	store := &auditTransactionIndexMaintenanceStore{
		FreezerStore: wrapFreezer(newFreezer(t)),
		bodyFor:      auditTransactionBlockBytes,
		v2Coverage:   4,
		dir:          t.TempDir(),
	}
	injected := errors.New("injected hot-index delete failure")
	db := &auditPruneBatchDB{KeyValueStore: chain.db, failAt: 1, failErr: injected}
	chain.db = db
	db.before = func(int) {
		if !store.published.Load() {
			t.Fatal("hot-index delete ran before immutable publication")
		}
	}
	var syncing atomic.Bool
	syncing.Store(true)
	config := Config{
		Enabled:                    true,
		V2Enabled:                  true,
		V2SegmentBlocks:            4,
		TransactionIndexEnabled:    true,
		TransactionIndexPrefixBits: 8,
		SyncActive:                 syncing.Load,
		MetricsNamespace:           "test/tx-index-build-prune-failure/",
	}
	unregisterRunnerMetricNamespace(config.MetricsNamespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(config.MetricsNamespace) })
	r := New(chain, store, config)
	if changed, err := r.MaintainTransactionIndexOnce(); !changed || !errors.Is(err, injected) {
		t.Fatalf("failed build+prune changed=%t err=%v", changed, err)
	}
	if store.coverage != 4 {
		t.Fatalf("immutable coverage=%d after prune failure, want 4", store.coverage)
	}
	if progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil || (ok && progress != 0) {
		t.Fatalf("failed prune advanced stage=%d ok=%t err=%v", progress, ok, err)
	}
	if stats := r.Snapshot(); stats.TransactionIndexErrors != 1 || stats.TransactionIndexDebtBlocks != 4 {
		t.Fatalf("failed build+prune stats=%+v", stats)
	}

	// Restarting observes the published coverage and performs only the
	// idempotent prune; it must not try to republish the immutable run.
	db.failAt = 0
	db.before = nil
	store.published.Store(false)
	r = New(chain, store, config)
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || !changed {
		t.Fatalf("resumed prune changed=%t err=%v", changed, err)
	}
	if store.published.Load() {
		t.Fatal("resume unexpectedly republished immutable transaction index")
	}
	if progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != 4 {
		t.Fatalf("resumed prune stage=%d ok=%t err=%v", progress, ok, err)
	}
}

func TestTransactionIndexBuildPruneCancellationLeavesRetryableDebt(t *testing.T) {
	chain := newFakeChain()
	store := &auditTransactionIndexMaintenanceStore{
		FreezerStore: wrapFreezer(newFreezer(t)),
		bodyFor:      auditTransactionBlockBytes,
		v2Coverage:   4,
		dir:          t.TempDir(),
	}
	db := &auditPruneBatchDB{KeyValueStore: chain.db}
	chain.db = db
	ctx, cancel := context.WithCancel(context.Background())
	db.after = func(int) { cancel() }
	r := New(chain, store, Config{
		Enabled:                    true,
		V2Enabled:                  true,
		V2SegmentBlocks:            4,
		TransactionIndexEnabled:    true,
		TransactionIndexPrefixBits: 8,
	})
	if changed, err := r.maintainTransactionIndexOnceContext(ctx); !changed || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled build+prune changed=%t err=%v", changed, err)
	}
	if store.coverage != 4 {
		t.Fatalf("immutable coverage=%d after cancellation, want 4", store.coverage)
	}
	if progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil || (ok && progress != 0) {
		t.Fatalf("canceled prune advanced stage=%d ok=%t err=%v", progress, ok, err)
	}
	db.after = nil
	if changed, err := r.maintainTransactionIndexOnceContext(context.Background()); err != nil || !changed {
		t.Fatalf("retry canceled prune changed=%t err=%v", changed, err)
	}
	if progress, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != 4 {
		t.Fatalf("retry canceled prune stage=%d ok=%t err=%v", progress, ok, err)
	}
}

func TestCompactV2ScheduledSkipsDirectLayoutWithoutPollutingMetrics(t *testing.T) {
	fz := wrapFreezer(newFreezer(t))
	namespace := "test/direct-v2-scheduled-skip/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	r := New(nil, fz, Config{
		Enabled:                    true,
		V2Enabled:                  true,
		DirectV2:                   true,
		V2FrameBlocks:              2,
		V2SegmentBlocks:            4,
		SyncActive:                 func() bool { return true },
		CatchupMaintenanceInterval: time.Hour,
		MetricsNamespace:           namespace,
	})
	r.v2LastBatchSegments.Store(1)
	r.v2LastBatchDuration.Store(int64(time.Second))
	r.updateMetrics()
	if compacted, err := r.compactV2Scheduled(); err != nil || compacted != 0 {
		t.Fatalf("scheduled direct V2 compaction=%d err=%v", compacted, err)
	}
	stats := r.Snapshot()
	if stats.V2CatchupDeferred != 0 || stats.V2ResourceDeferred != 0 || stats.V2LastBatchSegments != 1 || stats.V2LastBatchDuration != time.Second {
		t.Fatalf("scheduled direct V2 stats=%+v", stats)
	}
	if got := runnerGaugeValue(t, namespace+"v2/batch/segments"); got != 1 {
		t.Fatalf("scheduled direct V2 batch segments metric=%d, want 1", got)
	}
	if got := runnerGaugeValue(t, namespace+"v2/batch/duration"); got != int64(time.Second) {
		t.Fatalf("scheduled direct V2 batch duration metric=%d, want %d", got, time.Second)
	}

	// DirectV2 is also the publication kill switch. Once the data layout is
	// immutable-only, disabling future direct publication must not send the
	// legacy promoter through an otherwise useless active-sync admission.
	r.cfg.DirectV2 = false
	if compacted, err := r.compactV2Scheduled(); err != nil || compacted != 0 {
		t.Fatalf("scheduled direct V2 compaction with kill switch=%d err=%v", compacted, err)
	}
	if admittedAt := r.lastV2CatchupMaintenance.Load(); admittedAt != 0 {
		t.Fatalf("direct-layout kill switch consumed legacy catch-up admission at %d", admittedAt)
	}
}

func TestCompactV2NoopPreservesLastSuccessfulBatchMetrics(t *testing.T) {
	fz := wrapFreezer(newFreezer(t))
	namespace := "test/legacy-v2-noop-metrics/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	r := New(nil, fz, Config{Enabled: true, V2Enabled: true, V2FrameBlocks: 2, V2SegmentBlocks: 4, MetricsNamespace: namespace})
	r.v2LastBatchSegments.Store(3)
	r.v2LastBatchDuration.Store(int64(2 * time.Second))
	r.updateMetrics()
	if compacted, err := r.compactV2OnceContext(context.Background()); err != nil || compacted != 0 {
		t.Fatalf("legacy V2 no-op=%d err=%v", compacted, err)
	}
	stats := r.Snapshot()
	if stats.V2LastBatchSegments != 3 || stats.V2LastBatchDuration != 2*time.Second {
		t.Fatalf("legacy V2 no-op reset successful batch stats=%+v", stats)
	}
	if got := runnerGaugeValue(t, namespace+"v2/batch/segments"); got != 3 {
		t.Fatalf("legacy V2 no-op batch segments metric=%d, want 3", got)
	}
	if got := runnerGaugeValue(t, namespace+"v2/batch/duration"); got != int64(2*time.Second) {
		t.Fatalf("legacy V2 no-op batch duration metric=%d, want %d", got, 2*time.Second)
	}
}

func TestTransactionIndexBusyMaintenanceUsesCrashSafeQuantum(t *testing.T) {
	chain := newFakeChain()
	store := &auditTransactionIndexMaintenanceStore{
		FreezerStore: wrapFreezer(newFreezer(t)),
		body:         blockBytes(0),
		coverage:     2 * transactionIndexMaintenanceBlocks,
		v2Coverage:   2 * transactionIndexMaintenanceBlocks,
		dir:          t.TempDir(),
	}
	var syncing atomic.Bool
	syncing.Store(true)
	namespace := "test/tx-index-busy-quantum/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	config := Config{
		Enabled:                    true,
		V2Enabled:                  true,
		TransactionIndexEnabled:    true,
		SyncActive:                 syncing.Load,
		CatchupMaintenanceInterval: time.Hour,
		MetricsNamespace:           namespace,
	}
	r := New(chain, store, config)
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || !changed {
		t.Fatalf("busy maintenance changed=%v err=%v", changed, err)
	}
	if progress, ok, err := rawdb.ReadStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != transactionIndexMaintenanceBlocks {
		t.Fatalf("first quantum progress=%d ok=%v err=%v, want %d", progress, ok, err, transactionIndexMaintenanceBlocks)
	}
	stats := r.Snapshot()
	if stats.TransactionIndexBlocksPruned != transactionIndexMaintenanceBlocks || stats.TransactionIndexDebtBlocks != transactionIndexMaintenanceBlocks || stats.TransactionIndexMaintenanceAdmitted != 1 || stats.TransactionIndexPruneDuration <= 0 {
		t.Fatalf("first quantum stats=%+v", stats)
	}
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || changed {
		t.Fatalf("busy duty-cycle retry changed=%v err=%v, want deferred", changed, err)
	}
	stats = r.Snapshot()
	if stats.TransactionIndexCatchupDeferred != 1 || stats.TransactionIndexMaintenanceDeferred != 1 {
		t.Fatalf("busy duty-cycle stats=%+v", stats)
	}

	// A new runner must resume from the durable quantum boundary, not repeat
	// the full original range or skip the remaining debt.
	syncing.Store(false)
	r = New(chain, store, config)
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || !changed {
		t.Fatalf("restart maintenance changed=%v err=%v", changed, err)
	}
	if progress, ok, err := rawdb.ReadStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != 2*transactionIndexMaintenanceBlocks {
		t.Fatalf("restart progress=%d ok=%v err=%v, want %d", progress, ok, err, 2*transactionIndexMaintenanceBlocks)
	}
}

func TestTransactionIndexMaintenanceQuantumPreservesBalancedRuns(t *testing.T) {
	for _, segment := range []uint64{4_096, 65_536, 10_000, 12_289, 10_007, 1_000_003} {
		r := &Runner{cfg: Config{V2SegmentBlocks: segment}}
		needed := uint64(1) + (segment-1)/transactionIndexMaintenanceBlocks
		chunks := uint64(1)
		for chunks < needed {
			chunks <<= 1
		}
		start := uint64(0)
		minSize, maxSize := ^uint64(0), uint64(0)
		for count := uint64(0); start < segment; count++ {
			if count >= chunks {
				t.Fatalf("segment %d produced more than %d chunks", segment, chunks)
			}
			end := r.transactionIndexMaintenanceEnd(start, segment)
			if end <= start || end > segment || end-start > transactionIndexMaintenanceBlocks {
				t.Fatalf("segment %d invalid chunk [%d,%d)", segment, start, end)
			}
			size := end - start
			minSize = min(minSize, size)
			maxSize = max(maxSize, size)
			start = end
			if start == segment && count+1 != chunks {
				t.Fatalf("segment %d chunks=%d, want %d", segment, count+1, chunks)
			}
		}
		if maxSize-minSize > 1 {
			t.Fatalf("segment %d chunk spread=%d..%d, want <=1", segment, minSize, maxSize)
		}
	}
}

func TestTransactionIndexActiveMaintenanceSkipsUnboundedTailMerge(t *testing.T) {
	chain := newFakeChain()
	if err := rawdb.WriteStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune, transactionIndexMaintenanceBlocks); err != nil {
		t.Fatal(err)
	}
	store := &auditTransactionIndexMaintenanceStore{
		FreezerStore: wrapFreezer(newFreezer(t)),
		body:         blockBytes(0),
		coverage:     transactionIndexMaintenanceBlocks,
		v2Coverage:   transactionIndexMaintenanceBlocks,
		dir:          t.TempDir(),
		merge:        true,
	}
	var syncing atomic.Bool
	syncing.Store(true)
	namespace := "test/tx-index-active-no-merge/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	r := New(chain, store, Config{
		Enabled:                 true,
		V2Enabled:               true,
		TransactionIndexEnabled: true,
		SyncActive:              syncing.Load,
		MetricsNamespace:        namespace,
	})
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || changed {
		t.Fatalf("active maintenance changed=%v err=%v, want bounded no-op", changed, err)
	}
	if calls := store.mergeCalls.Load(); calls != 0 {
		t.Fatalf("active maintenance entered tail merge %d times", calls)
	}
	syncing.Store(false)
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || !changed {
		t.Fatalf("idle maintenance changed=%v err=%v, want merge", changed, err)
	}
	if calls := store.mergeCalls.Load(); calls != 1 {
		t.Fatalf("idle maintenance tail merge calls=%d, want 1", calls)
	}
}

func TestTransactionIndexIdleTailMergeCancelsWhenSyncStarts(t *testing.T) {
	chain := newFakeChain()
	if err := rawdb.WriteStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune, transactionIndexMaintenanceBlocks); err != nil {
		t.Fatal(err)
	}
	store := &auditTransactionIndexMaintenanceStore{
		FreezerStore: wrapFreezer(newFreezer(t)),
		coverage:     transactionIndexMaintenanceBlocks,
		v2Coverage:   transactionIndexMaintenanceBlocks,
		dir:          t.TempDir(),
		mergeBlock:   true,
		mergeStart:   make(chan struct{}),
	}
	var syncing atomic.Bool
	namespace := "test/tx-index-merge-sync-transition/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	r := New(chain, store, Config{
		Enabled:                 true,
		V2Enabled:               true,
		TransactionIndexEnabled: true,
		SyncActive:              syncing.Load,
		MetricsNamespace:        namespace,
	})
	done := make(chan struct {
		changed bool
		err     error
	}, 1)
	go func() {
		changed, err := r.MaintainTransactionIndexOnce()
		done <- struct {
			changed bool
			err     error
		}{changed: changed, err: err}
	}()
	select {
	case <-store.mergeStart:
	case <-time.After(2 * time.Second):
		t.Fatal("idle merge did not start")
	}
	syncing.Store(true)
	select {
	case result := <-done:
		if result.err != nil || result.changed {
			t.Fatalf("sync-canceled merge changed=%v err=%v", result.changed, result.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sync transition did not cancel merge")
	}
	if calls := store.mergeCalls.Load(); calls != 1 {
		t.Fatalf("context merge calls=%d, want 1", calls)
	}
	stats := r.Snapshot()
	if stats.TransactionIndexSyncDeferred != 1 || stats.TransactionIndexMaintenanceDeferred != 0 || stats.TransactionIndexErrors != 0 {
		t.Fatalf("sync-canceled merge stats=%+v", stats)
	}
}

type idleBatchTxIndexStore struct {
	*auditTransactionIndexMaintenanceStore
	remainingMerges atomic.Int64
	onMerge         func(step int64) (rawdbfreezer.TransactionIndexCompactStats, error)
}

func (s *idleBatchTxIndexStore) CompactTransactionIndexTailWithStatsContext(ctx context.Context) (rawdbfreezer.TransactionIndexCompactStats, error) {
	if err := ctx.Err(); err != nil {
		return rawdbfreezer.TransactionIndexCompactStats{}, err
	}
	step := s.mergeCalls.Add(1)
	if s.onMerge != nil {
		return s.onMerge(int64(step))
	}
	rem := s.remainingMerges.Add(-1)
	if rem < 0 {
		return rawdbfreezer.TransactionIndexCompactStats{}, nil
	}
	return rawdbfreezer.TransactionIndexCompactStats{
		Merged:        true,
		StartBlock:    uint64(step-1) * 16384,
		EndBlock:      uint64(step) * 16384,
		Rows:          1000,
		FileBytes:     4096,
		RemainingRuns: int(rem) + 1,
	}, nil
}

func (s *idleBatchTxIndexStore) CompactTransactionIndexBoundedWithStatsContext(ctx context.Context, _ uint64) (rawdbfreezer.TransactionIndexCompactStats, error) {
	return rawdbfreezer.TransactionIndexCompactStats{}, ctx.Err()
}

func TestTransactionIndexScheduledIdleBatchMergesWithinBounds(t *testing.T) {
	chain := newFakeChain()
	if err := rawdb.WriteStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune, transactionIndexMaintenanceBlocks); err != nil {
		t.Fatal(err)
	}
	gate := maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
	store := &idleBatchTxIndexStore{
		auditTransactionIndexMaintenanceStore: &auditTransactionIndexMaintenanceStore{
			FreezerStore: wrapFreezer(newFreezer(t)),
			coverage:     transactionIndexMaintenanceBlocks,
			v2Coverage:   transactionIndexMaintenanceBlocks,
			dir:          t.TempDir(),
		},
	}
	store.remainingMerges.Store(6)
	namespace := "test/tx-index-idle-batch-bounds/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	r := New(chain, store, Config{
		Enabled:                               true,
		V2Enabled:                             true,
		TransactionIndexEnabled:               true,
		TransactionIndexIdleCompactMaxMerges:  4,
		TransactionIndexIdleCompactTimeBudget: 5 * time.Second,
		HeavyWorkGate:                         gate,
		MetricsNamespace:                      namespace,
	})

	// MaintainTransactionIndexOnce must retain its single-step contract.
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || !changed {
		t.Fatalf("MaintainTransactionIndexOnce changed=%v err=%v, want (true, nil)", changed, err)
	}
	if calls := store.mergeCalls.Load(); calls != 1 {
		t.Fatalf("MaintainTransactionIndexOnce merge calls=%d, want 1", calls)
	}

	// Scheduled idle pass merges up to MaxMerges under one heavy-work acquisition.
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
	if changed, err := r.maintainTransactionIndexScheduled(); err != nil || !changed {
		t.Fatalf("maintainTransactionIndexScheduled changed=%v err=%v, want (true, nil)", changed, err)
	}
	if calls := store.mergeCalls.Load(); calls != 5 {
		t.Fatalf("total merge calls after scheduled batch=%d, want 5 (1 once + 4 batch)", calls)
	}
	if acq := r.cfg.HeavyWorkGate.Observation().Acquisitions; acq != 1 {
		t.Fatalf("scheduled batch heavy-work acquisitions=%d, want 1", acq)
	}
}

func TestTransactionIndexScheduledIdleBatchYieldsOnHistoryContention(t *testing.T) {
	chain := newFakeChain()
	if err := rawdb.WriteStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune, transactionIndexMaintenanceBlocks); err != nil {
		t.Fatal(err)
	}
	gate := maintenance.NewHeavyWorkGate()
	store := &idleBatchTxIndexStore{
		auditTransactionIndexMaintenanceStore: &auditTransactionIndexMaintenanceStore{
			FreezerStore: wrapFreezer(newFreezer(t)),
			coverage:     transactionIndexMaintenanceBlocks,
			v2Coverage:   transactionIndexMaintenanceBlocks,
			dir:          t.TempDir(),
		},
	}
	store.onMerge = func(step int64) (rawdbfreezer.TransactionIndexCompactStats, error) {
		if step == 2 {
			gate.NotifyHistoryContention()
		}
		return rawdbfreezer.TransactionIndexCompactStats{
			Merged:        true,
			StartBlock:    uint64(step-1) * 16384,
			EndBlock:      uint64(step) * 16384,
			Rows:          1000,
			FileBytes:     4096,
			RemainingRuns: 10 - int(step),
		}, nil
	}
	namespace := "test/tx-index-idle-batch-contention/"
	unregisterRunnerMetricNamespace(namespace)
	t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
	r := New(chain, store, Config{
		Enabled:                               true,
		V2Enabled:                             true,
		TransactionIndexEnabled:               true,
		TransactionIndexIdleCompactMaxMerges:  8,
		TransactionIndexIdleCompactTimeBudget: 5 * time.Second,
		HeavyWorkGate:                         gate,
		MetricsNamespace:                      namespace,
	})

	if changed, err := r.maintainTransactionIndexScheduled(); err != nil || !changed {
		t.Fatalf("scheduled batch under history contention changed=%v err=%v", changed, err)
	}
	if calls := store.mergeCalls.Load(); calls != 2 {
		t.Fatalf("merge calls under history contention=%d, want 2", calls)
	}
}

func TestTransactionIndexScheduledIdleBatchStopsOnBudgetAndSync(t *testing.T) {
	t.Run("time_budget", func(t *testing.T) {
		chain := newFakeChain()
		if err := rawdb.WriteStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune, transactionIndexMaintenanceBlocks); err != nil {
			t.Fatal(err)
		}
		store := &idleBatchTxIndexStore{
			auditTransactionIndexMaintenanceStore: &auditTransactionIndexMaintenanceStore{
				FreezerStore: wrapFreezer(newFreezer(t)),
				coverage:     transactionIndexMaintenanceBlocks,
				v2Coverage:   transactionIndexMaintenanceBlocks,
				dir:          t.TempDir(),
			},
			onMerge: func(step int64) (rawdbfreezer.TransactionIndexCompactStats, error) {
				time.Sleep(15 * time.Millisecond)
				return rawdbfreezer.TransactionIndexCompactStats{
					Merged:        true,
					StartBlock:    uint64(step-1) * 16384,
					EndBlock:      uint64(step) * 16384,
					Rows:          1000,
					FileBytes:     4096,
					RemainingRuns: 10 - int(step),
				}, nil
			},
		}
		namespace := "test/tx-index-idle-batch-budget/"
		unregisterRunnerMetricNamespace(namespace)
		t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
		r := New(chain, store, Config{
			Enabled:                               true,
			V2Enabled:                             true,
			TransactionIndexEnabled:               true,
			TransactionIndexIdleCompactMaxMerges:  10,
			TransactionIndexIdleCompactTimeBudget: 25 * time.Millisecond,
			MetricsNamespace:                      namespace,
		})
		if changed, err := r.maintainTransactionIndexScheduled(); err != nil || !changed {
			t.Fatalf("budgeted batch changed=%v err=%v", changed, err)
		}
		if calls := store.mergeCalls.Load(); calls < 1 || calls >= 10 {
			t.Fatalf("budgeted batch merge calls=%d, want bounded stop before max=10", calls)
		}
	})

	t.Run("sync_active", func(t *testing.T) {
		chain := newFakeChain()
		if err := rawdb.WriteStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune, transactionIndexMaintenanceBlocks); err != nil {
			t.Fatal(err)
		}
		var syncing atomic.Bool
		store := &idleBatchTxIndexStore{
			auditTransactionIndexMaintenanceStore: &auditTransactionIndexMaintenanceStore{
				FreezerStore: wrapFreezer(newFreezer(t)),
				coverage:     transactionIndexMaintenanceBlocks,
				v2Coverage:   transactionIndexMaintenanceBlocks,
				dir:          t.TempDir(),
			},
			onMerge: func(step int64) (rawdbfreezer.TransactionIndexCompactStats, error) {
				if step == 2 {
					syncing.Store(true)
				}
				return rawdbfreezer.TransactionIndexCompactStats{
					Merged:        true,
					StartBlock:    uint64(step-1) * 16384,
					EndBlock:      uint64(step) * 16384,
					Rows:          1000,
					FileBytes:     4096,
					RemainingRuns: 10 - int(step),
				}, nil
			},
		}
		namespace := "test/tx-index-idle-batch-sync/"
		unregisterRunnerMetricNamespace(namespace)
		t.Cleanup(func() { unregisterRunnerMetricNamespace(namespace) })
		r := New(chain, store, Config{
			Enabled:                               true,
			V2Enabled:                             true,
			TransactionIndexEnabled:               true,
			TransactionIndexIdleCompactMaxMerges:  10,
			TransactionIndexIdleCompactTimeBudget: 5 * time.Second,
			SyncActive:                            syncing.Load,
			MetricsNamespace:                      namespace,
		})
		if changed, err := r.maintainTransactionIndexScheduled(); err != nil || !changed {
			t.Fatalf("sync-interrupted batch changed=%v err=%v", changed, err)
		}
		if calls := store.mergeCalls.Load(); calls != 2 {
			t.Fatalf("sync-interrupted batch merge calls=%d, want 2", calls)
		}
		if stats := r.Snapshot(); stats.TransactionIndexErrors != 0 {
			t.Fatalf("unexpected errors after sync yield: %+v", stats)
		}
	})
}

func TestIdleTxIndexHeavyMaintenanceUsesShortCooldownWhenHealthyAndDefaultWhenPressured(t *testing.T) {
	healthyPressure := func(now time.Time) maintenance.StoragePressure {
		return maintenance.StoragePressure{
			Available:                   true,
			SampledAt:                   now,
			DeviceAvailable:             true,
			DeviceSampledAt:             now,
			DeviceAwait:                 time.Millisecond,
			L0Sublevels:                 2,
			L0CompactionThreshold:       8,
			L0StopWritesThreshold:       64,
			MemTableStopWritesThreshold: 8,
		}
	}

	t.Run("healthy-idle-caps-cooldown-at-recovery", func(t *testing.T) {
		gate := maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
		r := New(newFakeChain(), wrapFreezer(newFreezer(t)), Config{
			Enabled:                   true,
			V2Enabled:                 true,
			TransactionIndexEnabled:   true,
			HeavyWorkGate:             gate,
			SyncActive:                func() bool { return false },
			TransactionIndexLoadProbe: func() maintenance.StoragePressure { return healthyPressure(time.Now()) },
		})
		lease, ok := r.beginHeavyMaintenance(heavyMaintenanceTxIndex, &r.lastTxIndexCatchupMaintenance, &r.lastTxIndexMaintenanceError)
		if !ok || lease == nil {
			t.Fatal("expected healthy idle tx-index lease")
		}
		time.Sleep(15 * time.Millisecond)
		lease.Close()
		if rem := gate.CooldownRemaining(); rem <= 0 || rem > transactionIndexRecovery {
			t.Fatalf("healthy idle tx-index gate cooldown = %s, want (0, %s]", rem, transactionIndexRecovery)
		}
	})

	t.Run("pressured-idle-keeps-default-cooldown", func(t *testing.T) {
		gate := maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
		r := New(newFakeChain(), wrapFreezer(newFreezer(t)), Config{
			Enabled:                 true,
			V2Enabled:               true,
			TransactionIndexEnabled: true,
			HeavyWorkGate:           gate,
			SyncActive:              func() bool { return false },
			TransactionIndexLoadProbe: func() maintenance.StoragePressure {
				p := healthyPressure(time.Now())
				p.DeviceAwait = 5 * time.Millisecond
				return p
			},
		})
		lease, ok := r.beginHeavyMaintenance(heavyMaintenanceTxIndex, &r.lastTxIndexCatchupMaintenance, &r.lastTxIndexMaintenanceError)
		if !ok || lease == nil {
			t.Fatal("expected pressured idle tx-index lease")
		}
		time.Sleep(15 * time.Millisecond)
		lease.Close()
		if rem := gate.CooldownRemaining(); rem <= transactionIndexRecovery {
			t.Fatalf("pressured idle tx-index gate cooldown = %s, want default ~15s", rem)
		}
	})

	t.Run("error-keeps-default-cooldown", func(t *testing.T) {
		gate := maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
		r := New(newFakeChain(), wrapFreezer(newFreezer(t)), Config{
			Enabled:                   true,
			V2Enabled:                 true,
			TransactionIndexEnabled:   true,
			HeavyWorkGate:             gate,
			SyncActive:                func() bool { return false },
			TransactionIndexLoadProbe: func() maintenance.StoragePressure { return healthyPressure(time.Now()) },
		})
		lease, ok := r.beginHeavyMaintenance(heavyMaintenanceTxIndex, &r.lastTxIndexCatchupMaintenance, &r.lastTxIndexMaintenanceError)
		if !ok || lease == nil {
			t.Fatal("expected error-path idle tx-index lease")
		}
		r.lastTxIndexMaintenanceError.Store(time.Now().UnixNano())
		time.Sleep(15 * time.Millisecond)
		lease.Close()
		if rem := gate.CooldownRemaining(); rem <= transactionIndexRecovery {
			t.Fatalf("error-path idle tx-index gate cooldown = %s, want default ~15s", rem)
		}
	})
}

type auditDivergedOrSyncFailStore struct {
	FreezerStore
	countOverride map[string]uint64
	failSync      error
	syncCalls     atomic.Int32
}

func (s *auditDivergedOrSyncFailStore) AncientCount(kind string) (uint64, error) {
	if s.countOverride != nil {
		if v, ok := s.countOverride[kind]; ok {
			return v, nil
		}
	}
	return s.FreezerStore.AncientCount(kind)
}

func (s *auditDivergedOrSyncFailStore) Sync() error {
	s.syncCalls.Add(1)
	if s.failSync != nil {
		return s.failSync
	}
	return s.FreezerStore.Sync()
}

func (s *auditDivergedOrSyncFailStore) AncientDatadir() (string, error) {
	if dp, ok := s.FreezerStore.(interface{ AncientDatadir() (string, error) }); ok {
		return dp.AncientDatadir()
	}
	return "", nil
}

func TestRunnerOnePassRefusesDivergedTableCountsAndSyncsBeforeCrashLeftoverDelete(t *testing.T) {
	seedHotChain := func(t *testing.T, count uint64) *fakeChain {
		t.Helper()
		chain := newFakeChain()
		t.Cleanup(func() { _ = chain.db.Close() })
		for n := uint64(0); n < count; n++ {
			blk := coretypes.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
					Number:    int64(n),
					Timestamp: int64(n) * 3000,
				}},
			})
			body, err := blk.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			ret, err := proto.Marshal(&corepb.TransactionRet{})
			if err != nil {
				t.Fatal(err)
			}
			chain.blockRaw[n] = body
			chain.txInfosRaw[n] = ret
			chain.stateRootRaw[n] = stateRootBytes(n)
			chain.blockHashByNo[n] = blk.Hash()
			if err := rawdb.WriteBlock(chain.db, blk); err != nil {
				t.Fatal(err)
			}
			if err := writeTxInfosKV(chain.db, n, ret); err != nil {
				t.Fatal(err)
			}
		}
		chain.setSolidified(int64(count - 1))
		return chain
	}

	t.Run("divergedTableCountsRefused", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			counts map[string]uint64
		}{
			{
				name: "tx_infos_diverged",
				counts: map[string]uint64{
					rawdbAncientBlocks:     4,
					rawdbAncientTxInfos:    3,
					rawdbAncientStateRoots: 4,
				},
			},
			{
				name: "state_roots_diverged",
				counts: map[string]uint64{
					rawdbAncientBlocks:     4,
					rawdbAncientTxInfos:    4,
					rawdbAncientStateRoots: 3,
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				chain := seedHotChain(t, 5)
				fz := newFreezer(t)
				store := &auditDivergedOrSyncFailStore{
					FreezerStore:  wrapFreezer(fz),
					countOverride: tc.counts,
				}
				r := New(chain, store, Config{Enabled: true})
				if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "diverged ancient table counts") {
					t.Fatalf("OnePass() with %s err=%v, want diverged ancient table counts", tc.name, err)
				}
				// StageChainFreezer must NOT advance on failure.
				if stage, ok, err := rawdb.ReadStageProgress(chain.DB(), rawdb.StageChainFreezer); err != nil || ok {
					t.Fatalf("StageChainFreezer advanced despite %s failure: stage=%d ok=%v err=%v", tc.name, stage, ok, err)
				}
				// Hot blocks must remain completely untouched.
				for n := uint64(0); n < 5; n++ {
					hasBlock, hasTxInfo, err := rawdb.HasHotFrozenBlockRows(chain.DB(), n)
					if err != nil || !hasBlock || !hasTxInfo {
						t.Fatalf("hot rows for block %d deleted despite %s: block=%v txInfo=%v err=%v", n, tc.name, hasBlock, hasTxInfo, err)
					}
				}
			})
		}
	})

	t.Run("crashLeftoverSyncsBeforeDeletingHotRows", func(t *testing.T) {
		chain := seedHotChain(t, 4)
		fz := newFreezer(t)
		// Write blocks [0,4) into ancient WITHOUT calling Sync() or deleting hot
		// rows, simulating a prior pass whose Phase-2 Sync() failed.
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 4; n++ {
				if err := op.AppendRaw(rawdbAncientBlocks, n, chain.blockRaw[n]); err != nil {
					return err
				}
				if err := op.AppendRaw(rawdbAncientTxInfos, n, chain.txInfosRaw[n]); err != nil {
					return err
				}
				if err := op.AppendRaw(rawdbAncientStateRoots, n, chain.stateRootRaw[n]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("seed unsynced ancient rows: %v", err)
		}

		syncFail := errors.New("injected leftover reconciliation sync failure")
		store := &auditDivergedOrSyncFailStore{
			FreezerStore: wrapFreezer(fz),
			failSync:     syncFail,
		}
		r := New(chain, store, Config{Enabled: true})

		// While Sync() fails, OnePass() MUST NOT delete hot rows [0,3] or advance StageChainFreezer.
		if _, err := r.OnePass(); !errors.Is(err, syncFail) {
			t.Fatalf("OnePass() with failing leftover Sync err=%v, want %v", err, syncFail)
		}
		if store.syncCalls.Load() != 1 {
			t.Fatalf("syncCalls=%d, want 1", store.syncCalls.Load())
		}
		if stage, ok, err := rawdb.ReadStageProgress(chain.DB(), rawdb.StageChainFreezer); err != nil || ok {
			t.Fatalf("StageChainFreezer advanced despite failing leftover Sync(): stage=%d ok=%v err=%v", stage, ok, err)
		}
		for n := uint64(0); n < 4; n++ {
			hasBlock, hasTxInfo, err := rawdb.HasHotFrozenBlockRows(chain.DB(), n)
			if err != nil || !hasBlock || !hasTxInfo {
				t.Fatalf("hot rows for block %d deleted despite failing leftover Sync(): block=%v txInfo=%v err=%v", n, hasBlock, hasTxInfo, err)
			}
		}

		// Clear Sync() failure: OnePass() syncs ancient first, then sweeps hot
		// rows [0,3] and advances StageChainFreezer to 3.
		store.failSync = nil
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass() after Sync cleared: %v", err)
		}
		if store.syncCalls.Load() < 2 {
			t.Fatalf("syncCalls=%d after clean sweep, want >= 2", store.syncCalls.Load())
		}
		for n := uint64(0); n < 4; n++ {
			hasBlock, hasTxInfo, err := rawdb.HasHotFrozenBlockRows(chain.DB(), n)
			if err != nil || hasBlock || hasTxInfo {
				t.Fatalf("hot rows for block %d remained after clean leftover sweep: block=%v txInfo=%v err=%v", n, hasBlock, hasTxInfo, err)
			}
		}
		if stage, ok, err := rawdb.ReadStageProgress(chain.DB(), rawdb.StageChainFreezer); err != nil || !ok || stage != 3 {
			t.Fatalf("StageChainFreezer=%d/%t/%v, want 3/true/nil", stage, ok, err)
		}
	})
}

func TestRunnerRetriesFailedPostTailAdvanceV2ExpiryCleanupAndTxIndexTail(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod read-only directory test requires non-root euid")
	}
	chain := newFakeChain()
	t.Cleanup(func() { _ = chain.db.Close() })
	fz := newFreezer(t)

	// Seed 10 canonical blocks: freeze [0,4) into direct V2 with tx-index
	// deferred (coverage=0), then expire [0,4) while making tx-index dir
	// read-only so V2Tail advances to 4 and expireTransactionIndexTail fails.
	for n := uint64(0); n < 10; n++ {
		blk := coretypes.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(n), Timestamp: int64(n) * 3000}},
			Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{Timestamp: int64(n + 1)}}},
		})
		body, err := blk.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		txHash := blk.Transactions()[0].Hash()
		ret, err := proto.Marshal(&corepb.TransactionRet{Transactioninfo: []*corepb.TransactionInfo{{Id: txHash[:]}}})
		if err != nil {
			t.Fatal(err)
		}
		chain.blockRaw[n] = body
		chain.txInfosRaw[n] = ret
		chain.stateRootRaw[n] = stateRootBytes(n)
		chain.blockHashByNo[n] = blk.Hash()
		if err := rawdb.WriteBlock(chain.db, blk); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionLocation(chain.db, txHash[:], n, 0); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteBlockStateRoot(chain.db, blk.Hash(), common.BytesToHash(stateRootBytes(n))); err != nil {
			t.Fatal(err)
		}
		if err := writeTxInfosKV(chain.db, n, ret); err != nil {
			t.Fatal(err)
		}
	}
	chain.setSolidified(9)
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageTxLookup, 9, chain.blockHashByNo[9]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageStateHistoryIndex, 9, chain.blockHashByNo[9]); err != nil {
		t.Fatal(err)
	}

	// Directly publish V2 segment [0,4) with tx-index coverage left at 0.
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
		SegmentBlocks: 4,
		FrameBlocks:   2,
		Online:        true,
		SourceHead:    4,
		Source: func(kind string, number uint64) ([]byte, error) {
			switch kind {
			case rawdbAncientBlocks:
				return chain.blockRaw[number], nil
			case rawdbAncientTxInfos:
				return chain.txInfosRaw[number], nil
			default:
				return chain.stateRootRaw[number], nil
			}
		},
	}); err != nil {
		t.Fatalf("seed direct V2 [0,4): %v", err)
	}
	if err := rawdb.DeleteFrozenBlockRange(chain.db, 1, 3); err != nil {
		t.Fatal(err)
	}

	ancientDir, err := fz.AncientDatadir()
	if err != nil {
		t.Fatal(err)
	}
	txIndexDir := filepath.Join(ancientDir, "tx-index")
	if err := os.MkdirAll(txIndexDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(txIndexDir, 0555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(txIndexDir, 0755) })

	syncActive := true
	r := New(chain, fz, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             16,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         4,
		V2FrameBlocks:           2,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       4, // solid=9 -> expireTarget=5 -> alignedTarget=4
		Interval:                time.Hour,
		SyncActive:              func() bool { return syncActive },
	})

	// Pass 1: ExpireV2Tail(4) advances V2Tail to 4, then fails creating
	// tx-index/manifest.json in read-only tx-index/.
	if _, err := r.OnePass(); err == nil {
		t.Fatal("expected Pass 1 OnePass() to fail when tx-index dir is read-only")
	}
	if fz.V2Tail() != 4 || fz.TransactionIndexTail() != 0 || fz.TransactionIndexCoverage() != 0 {
		t.Fatalf("post-Pass-1 state: v2Tail=%d txTail=%d txCov=%d, want 4/0/0",
			fz.V2Tail(), fz.TransactionIndexTail(), fz.TransactionIndexCoverage())
	}

	// Pass 2 (sync now inactive, alignedTarget == currentTail == 4, fault still
	// active): MUST retry reconciliation instead of returning early or advancing
	// StageFreezerTxIndexPrune ahead of TransactionIndexCoverage.
	syncActive = false
	if _, err := r.OnePass(); err == nil {
		t.Fatal("expected Pass 2 OnePass() to keep failing while tx-index tail reconciliation fails")
	}
	if p, ok, err := rawdb.ReadStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune); err != nil || (ok && p > fz.TransactionIndexCoverage()) {
		t.Fatalf("StageFreezerTxIndexPrune=%d/%v exceeded txIndexCoverage=%d err=%v", p, ok, fz.TransactionIndexCoverage(), err)
	}

	// Restore tx-index dir permissions: Pass 3 MUST reconcile tx-index tail to 4
	// even though alignedTarget == currentTail == 4, leaving no stall!
	if err := os.Chmod(txIndexDir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("Pass 3 OnePass() after fault cleared: %v", err)
	}
	if fz.V2Tail() != 4 || fz.TransactionIndexTail() != 4 || fz.TransactionIndexCoverage() < 4 {
		t.Fatalf("post-Pass-3 state: v2Tail=%d txTail=%d txCov=%d, want 4/4/>=4",
			fz.V2Tail(), fz.TransactionIndexTail(), fz.TransactionIndexCoverage())
	}
	if p, ok, err := rawdb.ReadStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || p < 4 {
		t.Fatalf("post-Pass-3 StageFreezerTxIndexPrune=%d/%v/%v, want >=4/true/nil", p, ok, err)
	}
}

type retainedOrderingExpiryStore struct {
	*rawdbfreezer.Freezer
	log               *expiryOrderLog
	expireV2Calls     atomic.Int32
	truncateTailCalls atomic.Int32
	forcePending      atomic.Bool
}

func (s *retainedOrderingExpiryStore) ExpireV2Tail(targetTail uint64) (uint64, uint64, int, error) {
	s.expireV2Calls.Add(1)
	if s.log != nil {
		s.log.record("expire-v2-tail")
	}
	return s.Freezer.ExpireV2Tail(targetTail)
}

func (s *retainedOrderingExpiryStore) TruncateTail(items uint64) (uint64, error) {
	s.truncateTailCalls.Add(1)
	if s.log != nil {
		s.log.record("truncate-tail")
	}
	return s.Freezer.TruncateTail(items)
}

func (s *retainedOrderingExpiryStore) HasPendingV2ExpiryCleanup() bool {
	return s.forcePending.Load() || s.Freezer.HasPendingV2ExpiryCleanup()
}

func TestDirectBlockExpiryStageAheadCrashRecoversWithTransactionIndexEnabled(t *testing.T) {
	t.Run("recoversStageAheadWithTxIndexEnabled", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })

		const segBlocks = uint64(8)
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 16; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 3)
			hashes[n] = h
			txHashes[n] = ths
		}
		// Simulate crash right after StageChainBlockExpiry was durably persisted
		// to segBlocks before AdvanceExpiredV2Range ran, with tx-index enabled
		// and SyncActive=false (the exact Round-14 P1-4 stall scenario).
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, segBlocks, hashes[segBlocks]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(16)

		r := New(fc, fz, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             16,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         segBlocks,
			V2FrameBlocks:           4,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       6,
			Interval:                time.Hour,
			SyncActive:              func() bool { return false },
		})

		// Pass 1 must reconcile stage-ahead direct expiry [0,8) BEFORE
		// serviceDirectTransactionIndexDebt rejects prune=8 > coverage=0.
		expired, err := r.OnePass()
		if err != nil {
			t.Fatalf("stage-ahead crash recovery OnePass #1 failed: %v", err)
		}
		if expired != segBlocks {
			t.Fatalf("OnePass #1 expired=%d, want %d", expired, segBlocks)
		}
		if fz.V2Tail() != segBlocks || fz.V2Coverage() != segBlocks || fz.TransactionIndexTail() != segBlocks || fz.TransactionIndexCoverage() != segBlocks {
			t.Fatalf("post-Pass-1 bounds: v2Tail=%d v2Cov=%d txTail=%d txCov=%d, want all %d",
				fz.V2Tail(), fz.V2Coverage(), fz.TransactionIndexTail(), fz.TransactionIndexCoverage(), segBlocks)
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < segBlocks; n++ {
			for _, th := range txHashes[n] {
				if _, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || ok {
					t.Fatalf("block %d tx %x survived stage-ahead direct expiry: ok=%v err=%v", n, th, ok, err)
				}
			}
		}
		if _, ok, err := rawdb.ReadHotGenesisBlockHash(fc.db); err != nil || !ok {
			t.Fatalf("genesis #0 not pinned hot after stage-ahead expiry: ok=%v err=%v", ok, err)
		}

		// Pass 2 must continue normally (freezing [8,16) with fused tx-index).
		frozen, err := r.OnePass()
		if err != nil {
			t.Fatalf("post-recovery OnePass #2 failed: %v", err)
		}
		if frozen != segBlocks || fz.V2Coverage() != 16 || fz.TransactionIndexCoverage() != 16 {
			t.Fatalf("post-Pass-2 state: frozen=%d v2Cov=%d txCov=%d, want 8/16/16",
				frozen, fz.V2Coverage(), fz.TransactionIndexCoverage())
		}
	})

	t.Run("rejectsCorruptStageAheadHashFailClosed", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })

		const segBlocks = uint64(8)
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 16; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		badHash := hashes[segBlocks]
		badHash[31] ^= 0xff
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, segBlocks, badHash); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(16)

		r := New(fc, fz, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             16,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         segBlocks,
			V2FrameBlocks:           4,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       6,
			Interval:                time.Hour,
			SyncActive:              func() bool { return false },
		})
		_, err := r.OnePass()
		wantStage := strings.ToLower(string(rawdb.StageChainBlockExpiry))
		if err == nil || !strings.Contains(err.Error(), wantStage) || !strings.Contains(err.Error(), "does not match canonical hash") {
			t.Fatalf("OnePass() err=%v, want canonical hash mismatch on %s", err, wantStage)
		}
		if fz.V2Tail() != 0 || fz.V2Coverage() != 0 || fz.TransactionIndexCoverage() != 0 {
			t.Fatalf("corrupt stage-ahead marker mutated store: v2Tail=%d v2Cov=%d txCov=%d",
				fz.V2Tail(), fz.V2Coverage(), fz.TransactionIndexCoverage())
		}
		// Derived hot rows must remain completely intact when StageChainBlockExpiry fails verification.
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < segBlocks; n++ {
			for _, th := range txHashes[n] {
				if num, ok, readErr := rawdb.ReadTransactionIndexStrict(hot, th[:]); readErr != nil || !ok || num != n {
					t.Fatalf("corrupt stage marker deleted hot tx-* for block %d: num=%d ok=%v err=%v", n, num, ok, readErr)
				}
			}
			if num, ok, readErr := rawdb.ReadBlockNumberStrict(hot, hashes[n]); readErr != nil || !ok || num != n {
				t.Fatalf("corrupt stage marker deleted hot bh-* for block %d: num=%d ok=%v err=%v", n, num, ok, readErr)
			}
			if _, ok, readErr := rawdb.ReadBlockStateRootStrict(hot, hashes[n]); readErr != nil || !ok {
				t.Fatalf("corrupt stage marker deleted hot bsr-* for block %d: ok=%v err=%v", n, ok, readErr)
			}
		}
	})

	t.Run("rejectsCorruptStageMarkerBeforeRetainedExpiry", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })

		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n < 10; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		// Publish retained V2 segment [0,4) which would otherwise be independently
		// eligible for retained expiry at solid=9, window=4 -> alignedTarget=4.
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
			SegmentBlocks: 4,
			FrameBlocks:   2,
			Online:        true,
			SourceHead:    4,
			Source: func(kind string, number uint64) ([]byte, error) {
				switch kind {
				case rawdbAncientBlocks:
					return fc.blockRaw[number], nil
				case rawdbAncientTxInfos:
					return fc.txInfosRaw[number], nil
				default:
					return fc.stateRootRaw[number], nil
				}
			},
		}); err != nil {
			t.Fatalf("seed retained V2 [0,4): %v", err)
		}
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 3); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(9)
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 9, hashes[9]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 9, hashes[9]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 9, hashes[9]); err != nil {
			t.Fatal(err)
		}
		badHash := hashes[8]
		badHash[0] ^= 0xff
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 8, badHash); err != nil {
			t.Fatal(err)
		}

		r := New(fc, fz, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             16,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         4,
			V2FrameBlocks:           2,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       4,
			Interval:                time.Hour,
			SyncActive:              func() bool { return false },
		})
		_, err := r.OnePass()
		wantStage := strings.ToLower(string(rawdb.StageChainBlockExpiry))
		if err == nil || !strings.Contains(err.Error(), wantStage) || !strings.Contains(err.Error(), "does not match canonical hash") {
			t.Fatalf("retained expiry OnePass() err=%v, want canonical hash mismatch on %s", err, wantStage)
		}
		if fz.V2Tail() != 0 {
			t.Fatalf("corrupt higher StageChainBlockExpiry allowed retained expiry to mutate V2Tail=%d, want 0", fz.V2Tail())
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < 4; n++ {
			for _, th := range txHashes[n] {
				if num, ok, readErr := rawdb.ReadTransactionIndexStrict(hot, th[:]); readErr != nil || !ok || num != n {
					t.Fatalf("corrupt stage marker deleted retained hot tx-* for block %d: num=%d ok=%v err=%v", n, num, ok, readErr)
				}
			}
		}
	})

	t.Run("rejectsMisalignedStageAheadGeometryAndDirectV2Head", func(t *testing.T) {
		// 1. StageChainBlockExpiry=8 with changed V2SegmentBlocks=16 must fail closed
		// without advancing V2Tail or falling back into the V1 batch branch.
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 24; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 8, hashes[8]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 24, hashes[24]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 24, hashes[24]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 24, hashes[24]); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(24)

		r := New(fc, fz, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             4,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         16,
			V2FrameBlocks:           4,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       8,
			Interval:                time.Hour,
			SyncActive:              func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "not aligned") {
			t.Fatalf("misaligned stage-ahead OnePass() err=%v, want alignment error", err)
		}
		if fz.V2Tail() != 0 || fz.V2Coverage() != 0 {
			t.Fatalf("misaligned stage-ahead mutated V2 bounds: tail=%d cov=%d, want 0/0", fz.V2Tail(), fz.V2Coverage())
		}

		// 2. Existing misaligned direct V2 head (8) with V2SegmentBlocks=16 and
		// BatchBlocks=4 must fail closed instead of falling into V1 batch append.
		fz2 := newFreezer(t)
		if err := fz2.AdvanceExpiredV2Range(0, 8); err != nil {
			t.Fatalf("AdvanceExpiredV2Range(0,8): %v", err)
		}
		fc2 := newFakeChain()
		t.Cleanup(func() { _ = fc2.db.Close() })
		hashes2 := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 24; n++ {
			h, _ := plantMultiTxBlock(t, fc2, n, 1)
			hashes2[n] = h
		}
		if err := rawdb.WriteStageProgressWithHash(fc2.db, rawdb.StageChainBlockExpiry, 8, hashes2[8]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc2.db, rawdb.StageFinish, 24, hashes2[24]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc2.db, rawdb.StageTxLookup, 24, hashes2[24]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc2.db, rawdb.StageStateHistoryIndex, 24, hashes2[24]); err != nil {
			t.Fatal(err)
		}
		fc2.setSolidified(24)

		r2 := New(fc2, fz2, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             4,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         16,
			V2FrameBlocks:           4,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       20, // solid=24 -> expireTarget=4 <= 8 so OnePass reaches directV2 freeze path
			Interval:                time.Hour,
			SyncActive:              func() bool { return false },
		})
		if _, err := r2.OnePass(); err == nil || !strings.Contains(err.Error(), "not aligned") {
			t.Fatalf("misaligned directV2 head OnePass() err=%v, want alignment error", err)
		}
		if head, err := fz2.Ancients(); err != nil || head != 8 {
			t.Fatalf("misaligned directV2 head mutated Ancients()=%d err=%v, want 8/nil", head, err)
		}
		stats, statsErr := fz2.Stats()
		if statsErr != nil {
			t.Fatalf("Stats(): %v", statsErr)
		}
		for _, tbl := range stats.Tables {
			if tbl.Head != 0 {
				t.Fatalf("misaligned directV2 head fell back to V1 append: table %s V1 head=%d, want 0", tbl.Name, tbl.Head)
			}
		}
	})

	t.Run("stageAheadRecoveryPermutations", func(t *testing.T) {
		runPerm := func(t *testing.T, syncActive, txIdxEnabled bool, txLookup, stateHist uint64, wantErrSubstr string) {
			t.Helper()
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })

			const segBlocks = uint64(8)
			hashes := make(map[uint64]common.Hash)
			txHashes := make(map[uint64][][32]byte)
			for n := uint64(0); n <= 16; n++ {
				h, ths := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
				txHashes[n] = ths
			}
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, segBlocks, hashes[segBlocks]); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, txLookup, hashes[txLookup]); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, stateHist, hashes[stateHist]); err != nil {
				t.Fatal(err)
			}
			fc.setSolidified(16)

			r := New(fc, fz, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             16,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         segBlocks,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: txIdxEnabled,
				BlockExpiryWindow:       6,
				Interval:                time.Hour,
				SyncActive:              func() bool { return syncActive },
			})
			_, err := r.OnePass()
			if wantErrSubstr != "" {
				if err == nil || !strings.Contains(err.Error(), wantErrSubstr) || !strings.Contains(err.Error(), "exceeds verified") {
					t.Fatalf("lagging stage OnePass() err=%v, want substring %q and 'exceeds verified'", err, wantErrSubstr)
				}
				if fz.V2Tail() != 0 || fz.V2Coverage() != 0 {
					t.Fatalf("lagging stage mutated store: tail=%d cov=%d, want 0/0", fz.V2Tail(), fz.V2Coverage())
				}
				hot := rawdb.NewChainDB(fc.db, nil)
				for n := uint64(1); n < segBlocks; n++ {
					for _, th := range txHashes[n] {
						if num, ok, readErr := rawdb.ReadTransactionIndexStrict(hot, th[:]); readErr != nil || !ok || num != n {
							t.Fatalf("lagging stage deleted hot tx-* for block %d: num=%d ok=%v err=%v", n, num, ok, readErr)
						}
					}
					if num, ok, readErr := rawdb.ReadBlockNumberStrict(hot, hashes[n]); readErr != nil || !ok || num != n {
						t.Fatalf("lagging stage deleted hot bh-* for block %d: num=%d ok=%v err=%v", n, num, ok, readErr)
					}
					if _, ok, readErr := rawdb.ReadBlockStateRootStrict(hot, hashes[n]); readErr != nil || !ok {
						t.Fatalf("lagging stage deleted hot bsr-* for block %d: ok=%v err=%v", n, ok, readErr)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("OnePass #1: %v", err)
			}
			if fz.V2Tail() != segBlocks || fz.V2Coverage() != segBlocks {
				t.Fatalf("post-Pass-1 bounds: tail=%d cov=%d, want %d/%d", fz.V2Tail(), fz.V2Coverage(), segBlocks, segBlocks)
			}
			if _, err := r.OnePass(); err != nil {
				t.Fatalf("OnePass #2: %v", err)
			}
			if fz.V2Coverage() != 16 {
				t.Fatalf("post-Pass-2 V2Coverage=%d, want 16", fz.V2Coverage())
			}
		}

		t.Run("syncActiveTrue", func(t *testing.T) { runPerm(t, true, true, 16, 16, "") })
		t.Run("txIndexDisabled", func(t *testing.T) { runPerm(t, false, false, 16, 16, "") })
		t.Run("laggingTxLookupFailsClosed", func(t *testing.T) { runPerm(t, false, true, 4, 16, string(rawdb.StageTxLookup)) })
		t.Run("laggingStateHistoryFailsClosed", func(t *testing.T) { runPerm(t, false, true, 16, 4, string(rawdb.StageStateHistoryIndex)) })
	})
}

func TestDirectExpiryPreflightAlignmentBlocksIrreversibleRetainedExpiry(t *testing.T) {
	// Exact P2-3 counterexample: retained direct-V2 segment [0,16) with V2Tail=0,
	// hash-valid StageChainBlockExpiry=24 (from an earlier 8-block geometry),
	// configured V2SegmentBlocks=16, solid=32, window=16. Alignment check MUST
	// run BEFORE expireRetainedAncient deletes derived hot rows or expires [0,16)!
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	hashes := make(map[uint64]common.Hash)
	txHashes := make(map[uint64][][32]byte)
	for n := uint64(0); n <= 32; n++ {
		h, ths := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
		txHashes[n] = ths
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:                  []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
		SegmentBlocks:           16,
		FrameBlocks:             4,
		Online:                  true,
		SourceHead:              16,
		TransactionIndexEntries: rawdb.AncientTransactionIndexEntries,
		Source: func(kind string, number uint64) ([]byte, error) {
			switch kind {
			case rawdbAncientBlocks:
				return fc.blockRaw[number], nil
			case rawdbAncientTxInfos:
				return fc.txInfosRaw[number], nil
			default:
				return fc.stateRootRaw[number], nil
			}
		},
	}); err != nil {
		t.Fatalf("seed direct V2 [0,16): %v", err)
	}
	if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 15); err != nil {
		t.Fatal(err)
	}
	fc.setSolidified(32)
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 24, hashes[24]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 32, hashes[32]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 32, hashes[32]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 32, hashes[32]); err != nil {
		t.Fatal(err)
	}

	r := New(fc, fz, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             16,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         16,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       16,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "not aligned") {
		t.Fatalf("OnePass() err=%v, want alignment error before retained expiry", err)
	}
	if fz.V2Tail() != 0 || fz.V2Coverage() != 16 {
		t.Fatalf("misaligned stage-ahead marker mutated retained V2 [0,16): tail=%d cov=%d, want 0/16",
			fz.V2Tail(), fz.V2Coverage())
	}
	hot := rawdb.NewChainDB(fc.db, nil)
	for n := uint64(1); n < 16; n++ {
		for _, th := range txHashes[n] {
			if num, ok, readErr := rawdb.ReadTransactionIndexStrict(hot, th[:]); readErr != nil || !ok || num != n {
				t.Fatalf("misaligned preflight deleted hot tx-* for block %d: num=%d ok=%v err=%v", n, num, ok, readErr)
			}
		}
		if num, ok, readErr := rawdb.ReadBlockNumberStrict(hot, hashes[n]); readErr != nil || !ok || num != n {
			t.Fatalf("misaligned preflight deleted hot bh-* for block %d: num=%d ok=%v err=%v", n, num, ok, readErr)
		}
		if _, ok, readErr := rawdb.ReadBlockStateRootStrict(hot, hashes[n]); readErr != nil || !ok {
			t.Fatalf("misaligned preflight deleted hot bsr-* for block %d: ok=%v err=%v", n, ok, readErr)
		}
	}
}

func TestStaleExpiryStageMarkerBelowAuthoritativeFreezerTailRepairsCleanly(t *testing.T) {
	// Durable freezerTail=8 while stale StageChainBlockExpiry=4 points to a
	// legitimately expired & deleted block #4. OnePass MUST reach the tail-repair
	// branch and advance StageChainBlockExpiry to 8 bound to hashes[8].
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	if err := fz.AdvanceExpiredV2Range(0, 8); err != nil {
		t.Fatalf("AdvanceExpiredV2Range(0,8): %v", err)
	}
	// Persist stale StageChainBlockExpiry=4 and delete block #4's hot header/body
	// and canonical hash mapping so ReadBlockHashByNumberStrict(4) returns absent.
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 4, hashes[4]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 7); err != nil {
		t.Fatal(err)
	}
	fc.mu.Lock()
	delete(fc.blockHashByNo, 4)
	fc.mu.Unlock()
	if _, ok, err := fc.ReadBlockHashByNumberStrict(4); err != nil || ok {
		t.Fatalf("expected deleted block #4 canonical hash unavailable: ok=%v err=%v", ok, err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 16, hashes[16]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 16, hashes[16]); err != nil {
		t.Fatal(err)
	}
	fc.setSolidified(16)

	r := New(fc, fz, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             16,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       12, // solid=16 -> expireTarget=4 <= 8 (no further expiry)
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("OnePass() stalled on stale marker below authoritative freezerTail=8: %v", err)
	}
	row, ok, err := rawdb.ReadStageProgressRow(fc.db, rawdb.StageChainBlockExpiry)
	if err != nil || !ok || row.BlockNum != 8 || !row.HasBlockHash || row.BlockHash != hashes[8] {
		t.Fatalf("repaired StageChainBlockExpiry = %+v ok=%v err=%v, want block=8 hash=%x", row, ok, err, hashes[8])
	}
}

func TestRetainedExpiryDeletesLegacyTxInfoWhenTxIndexPruneAlreadyAdvanced(t *testing.T) {
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	orderLog := &expiryOrderLog{}
	syncFail := errors.New("injected legacy ti-* SyncKeyValue failure")
	ordDB := &orderingExpiryDB{
		KeyValueStore: fc.db,
		log:           orderLog,
		failSyncAfter: 1,
		syncErr:       syncFail,
	}
	fc.db = ordDB
	store := &retainedOrderingExpiryStore{Freezer: fz, log: orderLog}

	hashes := make(map[uint64]common.Hash)
	txHashes := make(map[uint64][][32]byte)
	for n := uint64(0); n < 10; n++ {
		h, ths := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
		txHashes[n] = ths
	}
	// Plant legacy per-tx ti-* rows for blocks 1..3, remove tx-* rows, and
	// advance StageFreezerTxIndexPrune to 4 so needTx == false while ti-* still exists.
	for n := uint64(1); n < 4; n++ {
		for _, th := range txHashes[n] {
			if err := rawdb.WriteTransactionInfo(fc.db, th[:], &corepb.TransactionInfo{
				Id:          th[:],
				BlockNumber: int64(n),
			}); err != nil {
				t.Fatalf("WriteTransactionInfo(%d): %v", n, err)
			}
			if err := rawdb.DeleteTransactionIndex(fc.db, th[:]); err != nil {
				t.Fatalf("DeleteTransactionIndex(%d): %v", n, err)
			}
		}
	}
	if hasLegacy, err := rawdb.HasAnyTransactionInfo(fc.db); err != nil || !hasLegacy {
		t.Fatalf("expected legacy ti-* rows present: has=%v err=%v", hasLegacy, err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFreezerTxIndexPrune, 4, hashes[4]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezerStateRootPrune, 3, hashes[3]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezerBlockHashPrune, 3, hashes[3]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 9, hashes[9]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 9, hashes[9]); err != nil {
		t.Fatal(err)
	}
	fc.setSolidified(9)

	// Publish retained V2 [0,4) + fused tx-index so txIndexCoverage == 4.
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:                  []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
		SegmentBlocks:           4,
		FrameBlocks:             2,
		Online:                  true,
		SourceHead:              4,
		TransactionIndexEntries: rawdb.AncientTransactionIndexEntries,
		Source: func(kind string, number uint64) ([]byte, error) {
			switch kind {
			case rawdbAncientBlocks:
				return fc.blockRaw[number], nil
			case rawdbAncientTxInfos:
				return fc.txInfosRaw[number], nil
			default:
				return fc.stateRootRaw[number], nil
			}
		},
	}); err != nil {
		t.Fatalf("seed retained V2 [0,4): %v", err)
	}
	if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 3); err != nil {
		t.Fatal(err)
	}

	ordDB.derivedSeen.Store(false)
	ordDB.postDelSyncs.Store(0)
	orderLog.mu.Lock()
	orderLog.events = nil
	orderLog.mu.Unlock()

	r := New(fc, store, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             16,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         4,
		V2FrameBlocks:           2,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       4, // solid=9 -> expireTarget=5 -> alignedTarget=4
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})

	// Pass 1: legacy ti-* deletion runs even though StageFreezerTxIndexPrune=4
	// (needTx=false), and SyncKeyValue failure MUST block ExpireV2Tail(4)!
	if _, err := r.OnePass(); !errors.Is(err, syncFail) {
		t.Fatalf("Pass 1 OnePass() err=%v, want %v", err, syncFail)
	}
	if store.expireV2Calls.Load() != 0 || fz.V2Tail() != 0 {
		t.Fatalf("ExpireV2Tail ran despite legacy ti-* SyncKeyValue failure: calls=%d v2Tail=%d",
			store.expireV2Calls.Load(), fz.V2Tail())
	}

	// Re-plant one legacy ti-* row and clear SyncKeyValue failure: Pass 2 must
	// delete all legacy ti-* rows and sync strictly BEFORE ExpireV2Tail(4).
	if err := rawdb.WriteTransactionInfo(fc.db, txHashes[1][0][:], &corepb.TransactionInfo{
		Id:          txHashes[1][0][:],
		BlockNumber: 1,
	}); err != nil {
		t.Fatal(err)
	}
	ordDB.failSyncAfter = 0
	ordDB.derivedSeen.Store(false)
	ordDB.postDelSyncs.Store(0)
	orderLog.mu.Lock()
	orderLog.events = nil
	orderLog.mu.Unlock()

	if _, err := r.OnePass(); err != nil {
		t.Fatalf("Pass 2 OnePass(): %v", err)
	}
	if fz.V2Tail() != 4 {
		t.Fatalf("post-Pass-2 V2Tail=%d, want 4", fz.V2Tail())
	}
	hot := rawdb.NewChainDB(fc.db, nil)
	for n := uint64(1); n < 4; n++ {
		for _, th := range txHashes[n] {
			if _, ok, err := rawdb.ReadTransactionInfoStrict(hot, th[:]); err != nil || ok {
				t.Fatalf("legacy ti-* row survived retained expiry for block %d tx %x: ok=%v err=%v", n, th, ok, err)
			}
		}
	}
	events := orderLog.snapshot()
	expireIdx, lastDel, syncAfterDel := -1, -1, -1
	for i, ev := range events {
		if ev == "expire-v2-tail" {
			expireIdx = i
			break
		}
	}
	if expireIdx >= 0 {
		for i := 0; i < expireIdx; i++ {
			if events[i] == "derived-delete" {
				lastDel = i
			}
		}
		for i := lastDel + 1; i < expireIdx; i++ {
			if events[i] == "sync" {
				syncAfterDel = i
				break
			}
		}
	}
	if expireIdx < 0 || lastDel < 0 || syncAfterDel <= lastDel {
		t.Fatalf("invalid legacy ti-* expiry ordering (need derived-delete < sync < expire-v2-tail): %v", events)
	}
}

func TestRetainedExpirySyncsDerivedHotDeletionsBeforeAncientTailAdvance(t *testing.T) {
	t.Run("retainedV2SyncsDerivedDeletionsBeforeExpireV2Tail", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })

		orderLog := &expiryOrderLog{}
		syncFail := errors.New("injected retained V2 derived-delete SyncKeyValue failure")
		ordDB := &orderingExpiryDB{
			KeyValueStore: fc.db,
			log:           orderLog,
			failSyncAfter: 1,
			syncErr:       syncFail,
		}
		fc.db = ordDB
		store := &retainedOrderingExpiryStore{Freezer: fz, log: orderLog}

		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n < 10; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		fc.setSolidified(9)
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 9, hashes[9]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 9, hashes[9]); err != nil {
			t.Fatal(err)
		}

		// Publish retained V2 segment [0,4) without pruning hot tx-* rows yet.
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
			SegmentBlocks: 4,
			FrameBlocks:   2,
			Online:        true,
			SourceHead:    4,
			Source: func(kind string, number uint64) ([]byte, error) {
				switch kind {
				case rawdbAncientBlocks:
					return fc.blockRaw[number], nil
				case rawdbAncientTxInfos:
					return fc.txInfosRaw[number], nil
				default:
					return fc.stateRootRaw[number], nil
				}
			},
		}); err != nil {
			t.Fatalf("seed V2 [0,4): %v", err)
		}
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 3); err != nil {
			t.Fatal(err)
		}
		// Reset ordering trackers after setup so only expiry events are measured.
		ordDB.derivedSeen.Store(false)
		ordDB.postDelSyncs.Store(0)
		orderLog.mu.Lock()
		orderLog.events = nil
		orderLog.mu.Unlock()

		r := New(fc, store, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             16,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         4,
			V2FrameBlocks:           2,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       4, // solid=9 -> expireTarget=5 -> alignedTarget=4
			Interval:                time.Hour,
			SyncActive:              func() bool { return true },
		})

		// Pass 1: SyncKeyValue after cleanupHotRowsBeforeAncientExpiry fails ->
		// MUST abort BEFORE calling ExpireV2Tail(4)!
		if _, err := r.OnePass(); !errors.Is(err, syncFail) {
			t.Fatalf("Pass 1 OnePass() err=%v, want %v", err, syncFail)
		}
		if store.expireV2Calls.Load() != 0 || fz.V2Tail() != 0 {
			t.Fatalf("ExpireV2Tail ran despite SyncKeyValue failure: calls=%d v2Tail=%d",
				store.expireV2Calls.Load(), fz.V2Tail())
		}

		// Clear SyncKeyValue failure and restore one hot tx-* row so cleanup
		// performs a derived delete again on Pass 2; verify strict event ordering.
		if err := rawdb.WriteTransactionLocation(fc.db, txHashes[1][0][:], 1, 0); err != nil {
			t.Fatal(err)
		}
		ordDB.failSyncAfter = 0
		ordDB.derivedSeen.Store(false)
		ordDB.postDelSyncs.Store(0)
		orderLog.mu.Lock()
		orderLog.events = nil
		orderLog.mu.Unlock()

		if _, err := r.OnePass(); err != nil {
			t.Fatalf("Pass 2 OnePass() after sync fault cleared: %v", err)
		}
		if fz.V2Tail() != 4 || store.expireV2Calls.Load() != 1 {
			t.Fatalf("post-Pass-2 state: v2Tail=%d calls=%d, want 4/1", fz.V2Tail(), store.expireV2Calls.Load())
		}
		events := orderLog.snapshot()
		expireIdx := -1
		for i, ev := range events {
			if ev == "expire-v2-tail" {
				expireIdx = i
				break
			}
		}
		lastDelBeforeExpire, syncAfterLastDel := -1, -1
		if expireIdx >= 0 {
			for i := 0; i < expireIdx; i++ {
				if events[i] == "derived-delete" {
					lastDelBeforeExpire = i
				}
			}
			for i := lastDelBeforeExpire + 1; i < expireIdx; i++ {
				if events[i] == "sync" {
					syncAfterLastDel = i
					break
				}
			}
		}
		if expireIdx < 0 || lastDelBeforeExpire < 0 || syncAfterLastDel <= lastDelBeforeExpire {
			t.Fatalf("invalid retained V2 expiry ordering (need derived-delete < sync < expire-v2-tail): %v", events)
		}
	})

	t.Run("retainedV1SyncsDerivedDeletionsBeforeTruncateTail", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })

		orderLog := &expiryOrderLog{}
		syncFail := errors.New("injected retained V1 derived-delete SyncKeyValue failure")
		ordDB := &orderingExpiryDB{
			KeyValueStore: fc.db,
			log:           orderLog,
			failSyncAfter: 1,
			syncErr:       syncFail,
		}
		fc.db = ordDB
		store := &retainedOrderingExpiryStore{Freezer: fz, log: orderLog}

		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n < 10; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw(rawdbAncientBlocks, n, fc.blockRaw[n]); err != nil {
					return err
				}
				if err := op.AppendRaw(rawdbAncientTxInfos, n, fc.txInfosRaw[n]); err != nil {
					return err
				}
				if err := op.AppendRaw(rawdbAncientStateRoots, n, fc.stateRootRaw[n]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("seed V1 [0,8): %v", err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 7); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(9)
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 9, hashes[9]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 9, hashes[9]); err != nil {
			t.Fatal(err)
		}

		ordDB.derivedSeen.Store(false)
		ordDB.postDelSyncs.Store(0)
		orderLog.mu.Lock()
		orderLog.events = nil
		orderLog.mu.Unlock()

		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         false,
			BlockExpiryWindow: 4, // solid=9 -> expireTarget=5
			Interval:          time.Hour,
		})

		// Pass 1: SyncKeyValue after cleanupHotRowsBeforeAncientExpiry fails ->
		// MUST abort BEFORE calling TruncateTail(5)!
		if _, err := r.OnePass(); !errors.Is(err, syncFail) {
			t.Fatalf("Pass 1 V1 OnePass() err=%v, want %v", err, syncFail)
		}
		if store.truncateTailCalls.Load() != 0 {
			t.Fatalf("TruncateTail ran despite SyncKeyValue failure: calls=%d", store.truncateTailCalls.Load())
		}
		if tail, err := fz.Tail(); err != nil || tail != 0 {
			t.Fatalf("V1 tail=%d err=%v after SyncKeyValue failure, want 0/nil", tail, err)
		}

		// Clear fault, ensure derived tx-* row exists, verify strict ordering.
		if err := rawdb.WriteTransactionLocation(fc.db, txHashes[1][0][:], 1, 0); err != nil {
			t.Fatal(err)
		}
		ordDB.failSyncAfter = 0
		ordDB.derivedSeen.Store(false)
		ordDB.postDelSyncs.Store(0)
		orderLog.mu.Lock()
		orderLog.events = nil
		orderLog.mu.Unlock()

		if _, err := r.OnePass(); err != nil {
			t.Fatalf("Pass 2 V1 OnePass() after sync fault cleared: %v", err)
		}
		if tail, err := fz.Tail(); err != nil || tail != 5 {
			t.Fatalf("post-Pass-2 V1 tail=%d err=%v, want 5/nil", tail, err)
		}
		events := orderLog.snapshot()
		truncIdx := -1
		for i, ev := range events {
			if ev == "truncate-tail" {
				truncIdx = i
				break
			}
		}
		lastDelBeforeTrunc, syncAfterLastDel := -1, -1
		if truncIdx >= 0 {
			for i := 0; i < truncIdx; i++ {
				if events[i] == "derived-delete" {
					lastDelBeforeTrunc = i
				}
			}
			for i := lastDelBeforeTrunc + 1; i < truncIdx; i++ {
				if events[i] == "sync" {
					syncAfterLastDel = i
					break
				}
			}
		}
		if truncIdx < 0 || lastDelBeforeTrunc < 0 || syncAfterLastDel <= lastDelBeforeTrunc {
			t.Fatalf("invalid retained V1 expiry ordering (need derived-delete < sync < truncate-tail): %v", events)
		}
	})
}

func TestStraddlingTxIndexRunDoesNotRepeatExpireV2TailScansAndPendingCleanupRetries(t *testing.T) {
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n < 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
	}
	// Publish two direct V2 segments [0,4) and [4,8) with fused tx-index runs,
	// then compact them into a single straddling run [0,8).
	directSrc := func(kind string, number uint64) ([]byte, error) {
		switch kind {
		case rawdbAncientBlocks:
			return fc.blockRaw[number], nil
		case rawdbAncientTxInfos:
			return fc.txInfosRaw[number], nil
		default:
			return fc.stateRootRaw[number], nil
		}
	}
	for _, end := range []uint64{4, 8} {
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:                  []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
			SegmentBlocks:           4,
			FrameBlocks:             2,
			Online:                  true,
			SourceHead:              end,
			Source:                  directSrc,
			TransactionIndexEntries: rawdb.AncientTransactionIndexEntries,
		}); err != nil {
			t.Fatalf("seed direct V2 -> %d: %v", end, err)
		}
	}
	if merged, err := fz.CompactTransactionIndexTail(); err != nil || !merged {
		t.Fatalf("CompactTransactionIndexTail = %v err=%v, want true/nil", merged, err)
	}
	if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 7); err != nil {
		t.Fatal(err)
	}
	fc.setSolidified(10)
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 10, hashes[10]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 10, hashes[10]); err != nil {
		t.Fatal(err)
	}

	store := &retainedOrderingExpiryStore{Freezer: fz}
	cfg := Config{
		Enabled:                 true,
		MarginBlocks:            2,
		BatchBlocks:             16,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         4,
		V2FrameBlocks:           2,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       5, // solid=10 -> expireTarget=5 -> alignedTarget=4
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	}
	r := New(fc, store, cfg)

	// Pass 1 expires V2 [0,4); compacted tx-index run [0,8) legitimately
	// straddles V2Tail=4 so txTail stays 0 while txCov=8.
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("Pass 1 OnePass: %v", err)
	}
	if fz.V2Tail() != 4 || fz.TransactionIndexTail() != 0 || fz.TransactionIndexCoverage() != 8 {
		t.Fatalf("post-Pass-1 state: v2Tail=%d txTail=%d txCov=%d, want 4/0/8",
			fz.V2Tail(), fz.TransactionIndexTail(), fz.TransactionIndexCoverage())
	}
	if calls := store.expireV2Calls.Load(); calls != 1 {
		t.Fatalf("Pass 1 ExpireV2Tail calls=%d, want 1", calls)
	}

	// Repeated clean passes with unchanged straddling state (4, 0, 8) MUST NOT
	// re-enter ExpireV2Tail or rescan v2/manifests/.
	for i := 2; i <= 5; i++ {
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("clean Pass %d OnePass: %v", i, err)
		}
	}
	if calls := store.expireV2Calls.Load(); calls != 1 {
		t.Fatalf("straddling run triggered repeated ExpireV2Tail scans: calls=%d, want 1", calls)
	}

	// A pending post-unlink cleanup obligation (HasPendingV2ExpiryCleanup=true)
	// MUST still trigger reconciliation even when the straddling state was
	// previously memoized as clean.
	store.forcePending.Store(true)
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("pending-cleanup OnePass: %v", err)
	}
	if calls := store.expireV2Calls.Load(); calls < 2 {
		t.Fatalf("HasPendingV2ExpiryCleanup did not trigger reconciliation: calls=%d, want >=2", calls)
	}
	store.forcePending.Store(false)
	callsAfterPending := store.expireV2Calls.Load()
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("post-pending OnePass: %v", err)
	}
	if calls := store.expireV2Calls.Load(); calls != callsAfterPending+1 {
		// One clean pass re-establishes memoization after forcePending cleared;
		// subsequent clean passes must stay silent.
		t.Fatalf("re-memoization pass calls=%d, want %d", calls, callsAfterPending+1)
	}
	callsStable := store.expireV2Calls.Load()
	for i := 0; i < 3; i++ {
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("post-rememoize clean pass %d: %v", i, err)
		}
	}
	if calls := store.expireV2Calls.Load(); calls != callsStable {
		t.Fatalf("repeated ExpireV2Tail scans after re-memoization: calls=%d, want %d", calls, callsStable)
	}

	// Fresh Runner on the already-straddling store reconciles once and then stops.
	r2 := New(fc, store, cfg)
	beforeR2 := store.expireV2Calls.Load()
	for i := 0; i < 4; i++ {
		if _, err := r2.OnePass(); err != nil {
			t.Fatalf("fresh runner Pass %d: %v", i, err)
		}
	}
	if got := store.expireV2Calls.Load() - beforeR2; got != 1 {
		t.Fatalf("fresh runner ExpireV2Tail calls across 4 straddling passes = %d, want 1", got)
	}

	// Advancing solidified so V2Tail reaches 8 expires [4,8) and drops the
	// straddling [0,8) tx-index run cleanly.
	fc.setSolidified(14)
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageTxLookup, 14, hashes[14]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageStateHistoryIndex, 14, hashes[14]); err != nil {
		t.Fatal(err)
	}
	if _, err := r2.OnePass(); err != nil {
		t.Fatalf("advance to 8 OnePass: %v", err)
	}
	if fz.V2Tail() != 8 || fz.TransactionIndexTail() != 8 {
		t.Fatalf("post-advance state: v2Tail=%d txTail=%d, want 8/8", fz.V2Tail(), fz.TransactionIndexTail())
	}
}

// opaqueAdapterFreezerStore mimics cmd/gtron/freezer_adapter.go's *freezerStore:
// it implements FreezerStore + V2DirectAppender + BlockExpiryStore + AncientDatadir
// WITHOUT forwarding CanAdvanceExpiredV2Range / CanExpireV2Tail / HasUnresolvedV2Publication,
// verifying that Runner's non-mutating on-disk fallback also protects production adapters.
type opaqueAdapterFreezerStore struct {
	rawdb.AncientReader
	f            *rawdbfreezer.Freezer
	onEvent      func(string)
	datadirHook  func() (string, error)
	datadirCalls atomic.Int32
}

func (s *opaqueAdapterFreezerStore) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *opaqueAdapterFreezerStore) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *opaqueAdapterFreezerStore) Sync() error                     { return s.f.Sync() }
func (s *opaqueAdapterFreezerStore) V2Coverage() uint64              { return s.f.V2Coverage() }
func (s *opaqueAdapterFreezerStore) V2Tail() uint64                  { return s.f.V2Tail() }
func (s *opaqueAdapterFreezerStore) ExpirableV2Tail(t uint64) uint64 { return s.f.ExpirableV2Tail(t) }
func (s *opaqueAdapterFreezerStore) Tail() (uint64, error)           { return s.f.Tail() }
func (s *opaqueAdapterFreezerStore) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	if s.onEvent != nil {
		s.onEvent("ExpireV2Tail")
	}
	return s.f.ExpireV2Tail(t)
}
func (s *opaqueAdapterFreezerStore) AdvanceExpiredV2Range(from, to uint64) error {
	if s.onEvent != nil {
		s.onEvent("AdvanceExpiredV2Range")
	}
	return s.f.AdvanceExpiredV2Range(from, to)
}
func (s *opaqueAdapterFreezerStore) TruncateTail(items uint64) (uint64, error) {
	return s.f.TruncateTail(items)
}
func (s *opaqueAdapterFreezerStore) PruneTailFiles() (uint64, error) { return s.f.PruneTailFiles() }
func (s *opaqueAdapterFreezerStore) CanAppendV2Direct(start uint64) bool {
	return s.f.CanAppendV2Direct(start)
}
func (s *opaqueAdapterFreezerStore) V1Tail() uint64 { return s.f.V1Tail() }
func (s *opaqueAdapterFreezerStore) MigrateV2(opts rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error) {
	if s.onEvent != nil {
		s.onEvent("MigrateV2")
	}
	return s.f.MigrateV2(opts)
}
func (s *opaqueAdapterFreezerStore) AncientDatadir() (string, error) {
	s.datadirCalls.Add(1)
	if s.datadirHook != nil {
		return s.datadirHook()
	}
	return s.f.AncientDatadir()
}
func (s *opaqueAdapterFreezerStore) TransactionIndexCoverage() uint64 {
	return s.f.TransactionIndexCoverage()
}
func (s *opaqueAdapterFreezerStore) TransactionIndexTail() uint64 {
	return s.f.TransactionIndexTail()
}
func (s *opaqueAdapterFreezerStore) PublishTransactionIndexRun(r rawdbfreezer.TransactionIndexBuildResult) error {
	return s.f.PublishTransactionIndexRun(r)
}
func (s *opaqueAdapterFreezerStore) CompactTransactionIndexTail() (bool, error) {
	return s.f.CompactTransactionIndexTail()
}

type recordingDirectFreezerStore struct {
	*rawdbfreezer.Freezer
	onEvent func(string)
}

func (s *recordingDirectFreezerStore) MigrateV2(opts rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error) {
	if s.onEvent != nil {
		s.onEvent("MigrateV2")
	}
	return s.Freezer.MigrateV2(opts)
}
func (s *recordingDirectFreezerStore) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	if s.onEvent != nil {
		s.onEvent("ExpireV2Tail")
	}
	return s.Freezer.ExpireV2Tail(t)
}
func (s *recordingDirectFreezerStore) AdvanceExpiredV2Range(from, to uint64) error {
	if s.onEvent != nil {
		s.onEvent("AdvanceExpiredV2Range")
	}
	return s.Freezer.AdvanceExpiredV2Range(from, to)
}

func TestRound18_RunnerExpiryFencedDuringUnresolvedDirectV2Publication(t *testing.T) {
	// Exact P2-2 counterexample:
	//   1. Direct V2 [0,16) manifest is published on disk, but installation fails
	//      in BeforeTransactionIndexPublish (live V2Coverage=0, Ancients=0).
	//   2. Before the next OnePass(), solidified advances so [0,16) becomes
	//      eligible for direct hot expiry (expireTarget >= 16).
	//   3. With incompatible V2SegmentBlocks=8 (so recovery fails), OnePass()
	//      MUST fail closed WITHOUT advancing StageChainBlockExpiry or deleting
	//      ANY persisted hot rows (b-*, tib-*, ti-*, tx-*, bh-*, bsr-*)!
	//   4. With matching V2SegmentBlocks=16, OnePass() resolves the pending
	//      [0,16) direct publication FIRST (MigrateV2 strictly before ExpireV2Tail,
	//      zero direct-hot-expiry count), and post-freeze retained expiry cleanly
	//      expires [0,16) while preserving boundary block 16 and genesis #0 in KV!
	for _, adapterMode := range []string{"directFreezer", "opaqueAdapter"} {
		t.Run(adapterMode, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })

			hashes := make(map[uint64]common.Hash)
			txHashes := make(map[uint64][][32]byte)
			for n := uint64(0); n <= 32; n++ {
				h, ths := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
				txHashes[n] = ths
			}
			// Publish direct [0,16) manifest on disk and fail before tx-index install.
			injectedFail := errors.New("injected direct [0,16) tx-index prerequisite failure")
			if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   4,
				Online:        true,
				SourceHead:    16,
				Source: func(kind string, num uint64) ([]byte, error) {
					switch kind {
					case "bodies":
						b, ok, err := fc.ReadBlockRawStrict(num)
						if err != nil || !ok {
							return nil, fmt.Errorf("missing hot body %d: ok=%v err=%v", num, ok, err)
						}
						return b, nil
					case "tx_infos":
						b, ok, err := fc.ReadTransactionInfosRawStrict(num)
						if err != nil || !ok {
							return nil, fmt.Errorf("missing hot tx_infos %d: ok=%v err=%v", num, ok, err)
						}
						return b, nil
					default:
						return fc.ReadBlockStateRootRaw(hashes[num])
					}
				},
				TransactionIndexEntries: func(num uint64, body []byte) ([]rawdbfreezer.TransactionIndexEntry, error) {
					out := make([]rawdbfreezer.TransactionIndexEntry, 0, len(txHashes[num]))
					for idx, th := range txHashes[num] {
						loc, err := rawdb.EncodeTransactionLocation(num, idx)
						if err != nil {
							return nil, err
						}
						out = append(out, rawdbfreezer.TransactionIndexEntry{
							Hash:     th,
							Location: loc,
						})
					}
					return out, nil
				},
				BeforeTransactionIndexPublish: func() error { return injectedFail },
			}); !errors.Is(err, injectedFail) {
				t.Fatalf("seed unresolved direct [0,16) err=%v, want %v", err, injectedFail)
			}
			if fz.V2Coverage() != 0 || !fz.HasUnresolvedV2Publication() {
				t.Fatalf("precondition: cov=%d unresolved=%v, want 0/true", fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}

			// Advance chain & stages so expireTarget = 32 - 12 = 20 >= 16!
			fc.setSolidified(32)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
					t.Fatal(err)
				}
			}

			var (
				eventsMu sync.Mutex
				events   []string
			)
			recordEvent := func(ev string) {
				eventsMu.Lock()
				events = append(events, ev)
				eventsMu.Unlock()
			}
			var store FreezerStore
			if adapterMode == "opaqueAdapter" {
				store = &opaqueAdapterFreezerStore{
					AncientReader: rawdb.NewFreezerReader(fz),
					f:             fz,
					onEvent:       recordEvent,
				}
			} else {
				store = &recordingDirectFreezerStore{
					Freezer: fz,
					onEvent: recordEvent,
				}
			}

			// Phase 1: mismatched V2SegmentBlocks=8 cannot recover [0,16).
			// OnePass() MUST fail closed with ZERO mutations to StageChainBlockExpiry
			// or ANY persisted hot KV rows in [1,16)!
			rMismatch := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             16,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       12, // solid=32 -> expireTarget=20 >= 16
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			if _, err := rMismatch.OnePass(); err == nil {
				t.Fatal("expected OnePass with mismatched V2SegmentBlocks=8 over pending [0,16) to fail")
			}
			for _, ev := range events {
				if ev == "AdvanceExpiredV2Range" || ev == "ExpireV2Tail" {
					t.Fatalf("mismatched OnePass invoked %s before resolving pending manifest (events=%v)", ev, events)
				}
			}
			if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
				t.Fatalf("unresolved direct manifest mutated StageChainBlockExpiry: tail=%d has=%v err=%v, want 0/false/nil", tail, hasStage, err)
			}
			hot := rawdb.NewChainDB(fc.db, nil)
			for n := uint64(1); n < 16; n++ {
				hasBody, hasTxInfos, err := rawdb.HasHotFrozenBlockRows(fc.db, n)
				if err != nil || !hasBody || !hasTxInfos {
					t.Fatalf("persisted hot b-*/tib-* for block %d deleted before resolving pending V2 manifest: body=%v txInfos=%v err=%v", n, hasBody, hasTxInfos, err)
				}
				if num, ok, err := rawdb.ReadBlockNumberStrict(hot, hashes[n]); err != nil || !ok || num != n {
					t.Fatalf("hot bh-* %d deleted before resolving pending V2 manifest: num=%d ok=%v err=%v", n, num, ok, err)
				}
				if _, ok, err := rawdb.ReadBlockStateRootStrict(hot, hashes[n]); err != nil || !ok {
					t.Fatalf("hot bsr-* %d deleted before resolving pending V2 manifest: ok=%v err=%v", n, ok, err)
				}
				for _, th := range txHashes[n] {
					if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
						t.Fatalf("hot tx-* for block %d deleted before resolving pending V2 manifest: num=%d ok=%v err=%v", n, num, ok, err)
					}
					if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
						t.Fatalf("legacy hot ti-* for block %d deleted before resolving pending V2 manifest: has=%v err=%v", n, hasTI, err)
					}
				}
			}

			// Phase 2: matching V2SegmentBlocks=16 resolves pending [0,16) via MigrateV2
			// strictly BEFORE ExpireV2Tail (zero AdvanceExpiredV2Range / direct hot expiry).
			events = nil
			rMatch := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             16,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         16,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       12,
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			if _, err := rMatch.OnePass(); err != nil {
				t.Fatalf("Pass 1 (recover pending [0,16) then expire retained [0,16)): %v", err)
			}
			migrateIdx, expireIdx := -1, -1
			for i, ev := range events {
				if ev == "AdvanceExpiredV2Range" {
					t.Fatalf("matching recovery must not use AdvanceExpiredV2Range (events=%v)", events)
				}
				if ev == "MigrateV2" && migrateIdx < 0 {
					migrateIdx = i
				}
				if ev == "ExpireV2Tail" && expireIdx < 0 {
					expireIdx = i
				}
			}
			if migrateIdx < 0 || expireIdx < 0 || migrateIdx >= expireIdx {
				t.Fatalf("expected MigrateV2 strictly before ExpireV2Tail, got events=%v", events)
			}
			if got := rMatch.blockExpiryDirectHotExpired.Load(); got != 0 {
				t.Fatalf("expected zero direct-hot-expiry count during manifest recovery, got %d", got)
			}
			head, headErr := fz.Ancients()
			if headErr != nil || head != 16 {
				t.Fatalf("post-recovery Ancients()=%d err=%v, want 16/nil", head, headErr)
			}
			if fz.V2Coverage() != 16 || fz.V2Tail() != 16 || fz.HasUnresolvedV2Publication() {
				t.Fatalf("post-recovery state: cov=%d tail=%d unresolved=%v, want 16/16/false",
					fz.V2Coverage(), fz.V2Tail(), fz.HasUnresolvedV2Publication())
			}
			if fz.TransactionIndexCoverage() != 16 || fz.TransactionIndexTail() != 16 {
				t.Fatalf("post-recovery tx-index state: cov=%d tail=%d, want 16/16",
					fz.TransactionIndexCoverage(), fz.TransactionIndexTail())
			}
			if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || !hasStage || tail != 16 {
				t.Fatalf("post-recovery StageChainBlockExpiry tail=%d has=%v err=%v, want 16/true/nil", tail, hasStage, err)
			}
			// Persisted hot KV rows for [1,16) must now be deleted, while genesis #0 and
			// boundary block #16 remain persisted in hot KV.
			for n := uint64(1); n < 16; n++ {
				hasBody, hasTxInfos, err := rawdb.HasHotFrozenBlockRows(fc.db, n)
				if err != nil || hasBody || hasTxInfos {
					t.Fatalf("expired block %d still has persisted hot rows: body=%v txInfos=%v err=%v", n, hasBody, hasTxInfos, err)
				}
			}
			if hasBody, _, err := rawdb.HasHotFrozenBlockRows(fc.db, 0); err != nil || !hasBody {
				t.Fatalf("genesis #0 missing from persisted hot KV after expiry: body=%v err=%v", hasBody, err)
			}
			if hasBody, hasTxInfos, err := rawdb.HasHotFrozenBlockRows(fc.db, 16); err != nil || !hasBody || !hasTxInfos {
				t.Fatalf("boundary block 16 missing from persisted hot KV after recovery+expiry: body=%v txInfos=%v err=%v", hasBody, hasTxInfos, err)
			}
		})
	}
}

func TestRound19_RunnerNonzeroTailPostRenameRetryDirectAndRetained(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0300 post-rename syncDir(v2) EACCES fault requires non-root")
	}
	// Exact P2-1 counterexample for BOTH direct expiry ([0,8) -> failed post-rename [8,16))
	// and retained V2 expiry ([0,24) with V2Tail=8 -> failed post-rename ExpireV2Tail(16)),
	// across BOTH directFreezer and opaqueAdapter.
	for _, adapterMode := range []string{"directFreezer", "opaqueAdapter"} {
		t.Run("directSecondSegment_"+adapterMode, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })

			hashes := make(map[uint64]common.Hash)
			for n := uint64(0); n <= 32; n++ {
				h, _ := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
			}
			fc.setSolidified(32)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
					t.Fatal(err)
				}
			}
			var store FreezerStore = fz
			if adapterMode == "opaqueAdapter" {
				store = &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
			}
			r := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             8,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       12, // solid=32 -> expireTarget=20 >= 16
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			// Pass 1: cleanly directly expire [0,8) so live V2Tail=8 (nonzero!).
			if expired, err := r.OnePass(); err != nil || expired != 8 {
				t.Fatalf("Pass 1 direct expiry [0,8) expired=%d err=%v, want 8/nil", expired, err)
			}
			if fz.V2Tail() != 8 || fz.V2Coverage() != 8 {
				t.Fatalf("after Pass 1 tail=%d cov=%d, want 8/8", fz.V2Tail(), fz.V2Coverage())
			}

			// Pass 2: chmod v2/ to 0300 so AdvanceExpiredV2Range(8,16) renames
			// v2/tail.json={16,16} onto disk and then fails syncDir(v2) with EACCES!
			ancientDir, err := fz.AncientDatadir()
			if err != nil {
				t.Fatal(err)
			}
			v2Dir := filepath.Join(ancientDir, "v2")
			t.Cleanup(func() { _ = os.Chmod(v2Dir, 0755) })
			if err := os.Chmod(v2Dir, 0300); err != nil {
				t.Fatalf("chmod v2 0300: %v", err)
			}
			if _, err := r.OnePass(); err == nil {
				t.Fatal("expected Pass 2 AdvanceExpiredV2Range(8,16) to fail post-rename syncDir(v2)")
			}
			if err := os.Chmod(v2Dir, 0755); err != nil {
				t.Fatalf("restore v2 0755: %v", err)
			}
			// Independently confirm v2/tail.json was actually renamed onto disk
			// with tail=16, head=16 before syncDir(v2) failed!
			if diskTail, diskCov, err := rawdbfreezer.DurableV2StateOnDisk(ancientDir); err != nil || diskTail != 16 || diskCov != 16 {
				t.Fatalf("expected renamed tail.json={16,16} on disk after chmod 0300 fault, got tail=%d cov=%d err=%v", diskTail, diskCov, err)
			}
			// Verify precondition: live tail/cov stayed at 8, unresolved publication is
			// armed, and StageChainBlockExpiry advanced to 16.
			if fz.V2Tail() != 8 || fz.V2Coverage() != 8 || !fz.HasUnresolvedV2Publication() {
				t.Fatalf("post-fault state: tail=%d cov=%d unresolved=%v, want 8/8/true",
					fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}
			if !r.v2ExpiryReconcilePending.Load() {
				t.Fatal("expected runner v2ExpiryReconcilePending=true after failed AdvanceExpiredV2Range(8,16)")
			}
			if tail, ok, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || !ok || tail != 16 {
				t.Fatalf("StageChainBlockExpiry=%d ok=%v err=%v, want 16/true/nil", tail, ok, err)
			}

			// Pass 3: fault cleared -> MUST NOT stall in reconcilePendingV2Expiry(8);
			// must defer old-tail reconciliation and complete exact retry [8,16)!
			if expired, err := r.OnePass(); err != nil || expired != 8 {
				t.Fatalf("Pass 3 retry [8,16) stalled or failed: expired=%d err=%v, want 8/nil", expired, err)
			}
			head, headErr := fz.Ancients()
			if headErr != nil || head != 16 || fz.V2Tail() != 16 || fz.V2Coverage() != 16 || fz.HasUnresolvedV2Publication() {
				t.Fatalf("post-retry state head=%d err=%v tail=%d cov=%d unresolved=%v, want 16/nil/16/16/false",
					head, headErr, fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}
			if fz.TransactionIndexTail() != 16 || fz.TransactionIndexCoverage() != 16 {
				t.Fatalf("post-retry tx-index tail=%d cov=%d, want 16/16", fz.TransactionIndexTail(), fz.TransactionIndexCoverage())
			}
			for n := uint64(8); n < 16; n++ {
				if hasBody, hasTxInfos, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || hasBody || hasTxInfos {
					t.Fatalf("hot rows for block %d not cleaned after retry: body=%v txInfos=%v err=%v", n, hasBody, hasTxInfos, err)
				}
			}
			if hasBody, hasTxInfos, err := rawdb.HasHotFrozenBlockRows(fc.db, 16); err != nil || !hasBody || !hasTxInfos {
				t.Fatalf("boundary block 16 missing after retry: body=%v txInfos=%v err=%v", hasBody, hasTxInfos, err)
			}
			// Subsequent pass must succeed cleanly without errors.
			if _, err := r.OnePass(); err != nil {
				t.Fatalf("follow-up Pass 4 failed: %v", err)
			}
		})

		t.Run("retainedSecondSegment_"+adapterMode, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })

			hashes := make(map[uint64]common.Hash)
			for n := uint64(0); n <= 32; n++ {
				h, _ := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
			}
			// Freeze 3 retained direct V2 segments: [0,8), [8,16), [16,24).
			fc.setSolidified(32)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
					t.Fatal(err)
				}
			}
			var store FreezerStore = fz
			if adapterMode == "opaqueAdapter" {
				store = &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
			}
			rFreeze := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             8,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       0, // freeze first without expiring
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			for seg := 0; seg < 3; seg++ {
				if _, err := rFreeze.OnePass(); err != nil {
					t.Fatalf("freeze segment %d: %v", seg, err)
				}
			}
			if fz.V2Coverage() != 24 || fz.V2Tail() != 0 {
				t.Fatalf("seeded retained V2 cov=%d tail=%d, want 24/0", fz.V2Coverage(), fz.V2Tail())
			}

			// Pass 1: expire retained [0,8) cleanly (solid=32, window=24 -> target=8).
			r := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             8,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       24, // solid=32 -> target=8
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			if _, err := r.OnePass(); err != nil {
				t.Fatalf("Pass 1 retained expiry [0,8): %v", err)
			}
			if fz.V2Tail() != 8 || fz.V2Coverage() != 32 {
				t.Fatalf("after Pass 1 tail=%d cov=%d, want 8/32", fz.V2Tail(), fz.V2Coverage())
			}

			// Pass 2: narrow window so target=16, and chmod v2/ to 0300 so ExpireV2Tail(16)
			// renames tail.json={16,32} and then fails syncDir(v2) with EACCES!
			r.cfg.BlockExpiryWindow = 16 // solid=32 -> target=16
			ancientDir, err := fz.AncientDatadir()
			if err != nil {
				t.Fatal(err)
			}
			v2Dir := filepath.Join(ancientDir, "v2")
			t.Cleanup(func() { _ = os.Chmod(v2Dir, 0755) })
			if err := os.Chmod(v2Dir, 0300); err != nil {
				t.Fatalf("chmod v2 0300: %v", err)
			}
			if _, err := r.OnePass(); err == nil {
				t.Fatal("expected Pass 2 retained ExpireV2Tail(16) to fail post-rename syncDir(v2)")
			}
			if err := os.Chmod(v2Dir, 0755); err != nil {
				t.Fatalf("restore v2 0755: %v", err)
			}
			// Independently confirm v2/tail.json was actually renamed onto disk
			// with tail=16, head=32 before syncDir(v2) failed!
			if diskTail, diskCov, err := rawdbfreezer.DurableV2StateOnDisk(ancientDir); err != nil || diskTail != 16 || diskCov != 32 {
				t.Fatalf("expected renamed tail.json={16,32} on disk after chmod 0300 fault, got tail=%d cov=%d err=%v", diskTail, diskCov, err)
			}
			if fz.V2Tail() != 8 || fz.V2Coverage() != 32 || !fz.HasUnresolvedV2Publication() {
				t.Fatalf("post-fault retained state: tail=%d cov=%d unresolved=%v, want 8/32/true",
					fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}
			if !r.v2ExpiryReconcilePending.Load() {
				t.Fatal("expected runner v2ExpiryReconcilePending=true after failed retained ExpireV2Tail(16)")
			}

			// Pass 3: fault cleared -> MUST NOT stall in reconcilePendingV2Expiry(8);
			// must complete retained ExpireV2Tail(16) cleanly!
			if _, err := r.OnePass(); err != nil {
				t.Fatalf("Pass 3 retained retry to 16 stalled or failed: %v", err)
			}
			if fz.V2Tail() != 16 || fz.V2Coverage() != 32 || fz.HasUnresolvedV2Publication() {
				t.Fatalf("post-retry retained state: tail=%d cov=%d unresolved=%v, want 16/32/false",
					fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}
			if fz.TransactionIndexTail() != 16 {
				t.Fatalf("post-retry retained tx-index tail=%d, want 16", fz.TransactionIndexTail())
			}
			if _, err := r.OnePass(); err != nil {
				t.Fatalf("follow-up retained Pass 4 failed: %v", err)
			}
		})
	}
}

func TestRound19_RunnerRetainedV1ExpiryFencedDuringUnresolvedV2Publication(t *testing.T) {
	// Exact P2-2a counterexample: legacy V1 [0,32) with an unresolved non-direct
	// V2 [0,16) manifest on disk (installed V2Coverage=0). OnePass() enters the
	// legacy V1 expiry branch and MUST fail closed BEFORE advancing
	// StageChainBlockExpiry or deleting ANY hot rows!
	for _, adapterMode := range []string{"directFreezer", "opaqueAdapter"} {
		t.Run(adapterMode, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })

			hashes := make(map[uint64]common.Hash)
			txHashes := make(map[uint64][][32]byte)
			for n := uint64(0); n <= 32; n++ {
				h, ths := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
				txHashes[n] = ths
			}
			// Populate V1 ancient [0,32).
			if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
				for n := uint64(0); n < 32; n++ {
					rawBody, ok, err := fc.ReadBlockRawStrict(n)
					if err != nil || !ok {
						return fmt.Errorf("missing body %d", n)
					}
					rawTx, ok, err := fc.ReadTransactionInfosRawStrict(n)
					if err != nil || !ok {
						return fmt.Errorf("missing tx_infos %d", n)
					}
					rawRoot, err := fc.ReadBlockStateRootRaw(hashes[n])
					if err != nil {
						return err
					}
					if err := op.AppendRaw("bodies", n, rawBody); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, rawTx); err != nil {
						return err
					}
					if err := op.AppendRaw("state_roots", n, rawRoot); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("seed V1 [0,32): %v", err)
			}
			if err := fz.Sync(); err != nil {
				t.Fatalf("Sync V1: %v", err)
			}
			// Fail first non-direct MigrateV2 after publishing [0,16) manifest on disk.
			injectedFail := errors.New("injected non-direct [0,16) tx-index prerequisite failure")
			if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   4,
				MaxSegments:   1,
				Online:        true,
				TransactionIndexEntries: func(num uint64, body []byte) ([]rawdbfreezer.TransactionIndexEntry, error) {
					out := make([]rawdbfreezer.TransactionIndexEntry, 0, len(txHashes[num]))
					for idx, th := range txHashes[num] {
						loc, err := rawdb.EncodeTransactionLocation(num, idx)
						if err != nil {
							return nil, err
						}
						out = append(out, rawdbfreezer.TransactionIndexEntry{Hash: th, Location: loc})
					}
					return out, nil
				},
				BeforeTransactionIndexPublish: func() error { return injectedFail },
			}); !errors.Is(err, injectedFail) {
				t.Fatalf("seed unresolved non-direct [0,16) err=%v, want %v", err, injectedFail)
			}
			if fz.V2Coverage() != 0 || !fz.HasUnresolvedV2Publication() {
				t.Fatalf("precondition: cov=%d unresolved=%v, want 0/true", fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}

			fc.setSolidified(32)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
					t.Fatal(err)
				}
			}
			var store FreezerStore = fz
			if adapterMode == "opaqueAdapter" {
				store = &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
			}
			r := New(fc, store, Config{
				Enabled:           true,
				MarginBlocks:      1,
				BatchBlocks:       16,
				V2Enabled:         true,
				DirectV2:          false,
				V2SegmentBlocks:   16,
				V2FrameBlocks:     4,
				BlockExpiryWindow: 12, // solid=32 -> target=20 > 0
				Interval:          time.Hour,
				SyncActive:        func() bool { return false },
			})
			if _, err := r.OnePass(); !errors.Is(err, rawdbfreezer.ErrUnresolvedV2Publication) {
				t.Fatalf("V1 expiry over unresolved V2 manifest err=%v, want ErrUnresolvedV2Publication", err)
			}
			if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
				t.Fatalf("V1 expiry mutated StageChainBlockExpiry: tail=%d has=%v err=%v, want 0/false/nil", tail, hasStage, err)
			}
			if tail, err := fz.Tail(); err != nil || tail != 0 {
				t.Fatalf("V1 Tail()=%d err=%v, want 0/nil", tail, err)
			}
			hot := rawdb.NewChainDB(fc.db, nil)
			for n := uint64(1); n < 20; n++ {
				if raw, err := fz.Ancient("bodies", n); err != nil || len(raw) == 0 {
					t.Fatalf("V1 ancient body %d expired despite unresolved V2 manifest: len=%d err=%v", n, len(raw), err)
				}
				if num, ok, err := rawdb.ReadBlockNumberStrict(hot, hashes[n]); err != nil || !ok || num != n {
					t.Fatalf("hot bh-* %d deleted by fenced V1 expiry", n)
				}
				if _, ok, err := rawdb.ReadBlockStateRootStrict(hot, hashes[n]); err != nil || !ok {
					t.Fatalf("hot bsr-* %d deleted by fenced V1 expiry", n)
				}
				for _, th := range txHashes[n] {
					if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
						t.Fatalf("hot tx-* for block %d deleted by fenced V1 expiry", n)
					}
					if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
						t.Fatalf("legacy ti-* for block %d deleted by fenced V1 expiry: has=%v err=%v", n, hasTI, err)
					}
				}
			}
		})
	}
}

func TestRound19_RunnerOpaqueAdapterAncientDatadirErrorsFailClosed(t *testing.T) {
	// Exact P2-2c counterexample: opaque adapter whose AncientDatadir() returns
	// an error or an empty string MUST fail closed on BOTH direct hot expiry and
	// retained V2 tail expiry BEFORE advancing StageChainBlockExpiry or deleting
	// ANY hot rows! Also verifies clean opaque direct expiry avoids double disk checks.
	errBrokenDir := errors.New("injected AncientDatadir lookup failure")
	for _, tc := range []struct {
		name string
		hook func() (string, error)
		want error
	}{
		{"datadirError", func() (string, error) { return "", errBrokenDir }, errBrokenDir},
		{"emptyDatadir", func() (string, error) { return "", nil }, nil},
	} {
		t.Run("directHotExpiry_"+tc.name, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })
			hashes := make(map[uint64]common.Hash)
			txHashes := make(map[uint64][][32]byte)
			for n := uint64(0); n <= 20; n++ {
				h, ths := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
				txHashes[n] = ths
			}
			fc.setSolidified(20)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
					t.Fatal(err)
				}
			}
			store := &opaqueAdapterFreezerStore{
				AncientReader: rawdb.NewFreezerReader(fz),
				f:             fz,
				datadirHook:   tc.hook,
			}
			r := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             8,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       8, // solid=20 -> target=12 >= 8
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			_, err := r.OnePass()
			if err == nil {
				t.Fatalf("expected direct hot expiry to fail closed on %s", tc.name)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
			if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
				t.Fatalf("StageChainBlockExpiry mutated on %s: tail=%d has=%v err=%v", tc.name, tail, hasStage, err)
			}
			hot := rawdb.NewChainDB(fc.db, nil)
			for n := uint64(1); n < 8; n++ {
				hasBody, hasTxInfos, err := rawdb.HasHotFrozenBlockRows(fc.db, n)
				if err != nil || !hasBody || !hasTxInfos {
					t.Fatalf("hot rows deleted on %s for block %d", tc.name, n)
				}
				for _, th := range txHashes[n] {
					if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
						t.Fatalf("hot tx-* deleted on %s for block %d", tc.name, n)
					}
				}
			}
		})

		t.Run("retainedV2Expiry_"+tc.name, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })
			hashes := make(map[uint64]common.Hash)
			for n := uint64(0); n <= 20; n++ {
				h, _ := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
			}
			fc.setSolidified(20)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
					t.Fatal(err)
				}
			}
			// Freeze [0,8) cleanly first.
			rFreeze := New(fc, fz, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             8,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       0,
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			if _, err := rFreeze.OnePass(); err != nil {
				t.Fatalf("freeze [0,8): %v", err)
			}
			store := &opaqueAdapterFreezerStore{
				AncientReader: rawdb.NewFreezerReader(fz),
				f:             fz,
				datadirHook:   tc.hook,
			}
			r := New(fc, store, Config{
				Enabled:           true,
				MarginBlocks:      1,
				BatchBlocks:       8,
				V2Enabled:         true,
				DirectV2:          true,
				V2SegmentBlocks:   8,
				V2FrameBlocks:     4,
				BlockExpiryWindow: 8, // solid=20 -> target=12 >= 8
				Interval:          time.Hour,
				SyncActive:        func() bool { return false },
			})
			_, err := r.OnePass()
			if err == nil {
				t.Fatalf("expected retained V2 expiry to fail closed on %s", tc.name)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
			if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
				t.Fatalf("StageChainBlockExpiry mutated on retained %s: tail=%d has=%v err=%v", tc.name, tail, hasStage, err)
			}
			if fz.V2Tail() != 0 {
				t.Fatalf("V2Tail mutated on retained %s: got %d", tc.name, fz.V2Tail())
			}
		})
	}

	t.Run("opaqueDirectExpiryAvoidsDoubleDiskScan", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 20; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}
		store := &opaqueAdapterFreezerStore{
			AncientReader: rawdb.NewFreezerReader(fz),
			f:             fz,
		}
		r := New(fc, store, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             8,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         8,
			V2FrameBlocks:           4,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       8,
			Interval:                time.Hour,
			SyncActive:              func() bool { return false },
		})
		if expired, err := r.OnePass(); err != nil || expired != 8 {
			t.Fatalf("OnePass opaque direct expiry expired=%d err=%v, want 8/nil", expired, err)
		}
		// One AncientDatadir lookup for checkCanAdvanceExpiredV2Range in runner.go +
		// one lookup for expiry tx-hash spoolDir (NOT a second redundant manifest scan
		// inside expireDirectHotSegment).
		if got := store.datadirCalls.Load(); got > 2 {
			t.Fatalf("opaque direct expiry invoked AncientDatadir %d times, want <= 2 (no double disk scan)", got)
		}
	})
}

// boolAndDirAdapterFreezerStore exposes HasUnresolvedV2Publication() + AncientDatadir()
// WITHOUT CanAdvanceExpiredV2Range / CanExpireV2Tail / CanTruncateTail (R19-P2-2a).
type boolAndDirAdapterFreezerStore struct {
	*opaqueAdapterFreezerStore
}

func (s *boolAndDirAdapterFreezerStore) HasUnresolvedV2Publication() bool {
	return s.f.HasUnresolvedV2Publication()
}

// blindAdapterFreezerStore omits ALL publication-safety inspection capabilities:
// no CanAdvanceExpiredV2Range, no CanExpireV2Tail, no CanTruncateTail, no
// AncientDatadir, and no HasUnresolvedV2Publication (R19-P2-2b).
type blindAdapterFreezerStore struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *blindAdapterFreezerStore) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *blindAdapterFreezerStore) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *blindAdapterFreezerStore) Sync() error                     { return s.f.Sync() }
func (s *blindAdapterFreezerStore) V2Coverage() uint64              { return s.f.V2Coverage() }
func (s *blindAdapterFreezerStore) V2Tail() uint64                  { return s.f.V2Tail() }
func (s *blindAdapterFreezerStore) ExpirableV2Tail(t uint64) uint64 { return s.f.ExpirableV2Tail(t) }
func (s *blindAdapterFreezerStore) Tail() (uint64, error)           { return s.f.Tail() }
func (s *blindAdapterFreezerStore) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	return s.f.ExpireV2Tail(t)
}
func (s *blindAdapterFreezerStore) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}
func (s *blindAdapterFreezerStore) TruncateTail(items uint64) (uint64, error) {
	return s.f.TruncateTail(items)
}
func (s *blindAdapterFreezerStore) PruneTailFiles() (uint64, error) { return s.f.PruneTailFiles() }
func (s *blindAdapterFreezerStore) CanAppendV2Direct(start uint64) bool {
	return s.f.CanAppendV2Direct(start)
}
func (s *blindAdapterFreezerStore) V1Tail() uint64 { return s.f.V1Tail() }
func (s *blindAdapterFreezerStore) MigrateV2(opts rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error) {
	return s.f.MigrateV2(opts)
}

func TestRound20_RunnerMixedRetainedDirectRecovery(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0300 post-rename syncDir(v2) EACCES fault requires non-root")
	}
	// Exact R19-P2-1 counterexample:
	//   - Retained direct V2 segments [0,8) and [8,16) (installedTail=0, installedCov=16).
	//   - Verified StageChainBlockExpiry = 24, solid = 32, BlockExpiryWindow = 16.
	//   - Retained ExpireV2Tail(16) fails post-rename syncDir(v2) -> disk tail.json={16,16},
	//     live V2Tail=0, V2Coverage=16, HasUnresolvedV2Publication()=true.
	//   - Next OnePass() MUST NOT stall at preflightDirectExpiryState(16, 24);
	//     it must complete retained [0,16) expiry AND stage-ahead direct [16,24) expiry!
	for _, adapterMode := range []string{"directFreezer", "opaqueAdapter"} {
		t.Run(adapterMode, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })

			hashes := make(map[uint64]common.Hash)
			for n := uint64(0); n <= 32; n++ {
				h, _ := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
			}
			fc.setSolidified(32)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
					t.Fatal(err)
				}
			}
			var store FreezerStore = fz
			if adapterMode == "opaqueAdapter" {
				store = &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
			}
			// Freeze retained [0,8) and [8,16) cleanly.
			rFreeze := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             8,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       0,
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			for seg := 0; seg < 2; seg++ {
				if _, err := rFreeze.OnePass(); err != nil {
					t.Fatalf("freeze segment %d: %v", seg, err)
				}
			}
			if fz.V2Coverage() != 16 || fz.V2Tail() != 0 {
				t.Fatalf("seeded cov=%d tail=%d, want 16/0", fz.V2Coverage(), fz.V2Tail())
			}
			// Plant verified stage-ahead StageChainBlockExpiry = 24.
			if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 24, hashes[24]); err != nil {
				t.Fatal(err)
			}

			r := New(fc, store, Config{
				Enabled:                 true,
				MarginBlocks:            1,
				BatchBlocks:             8,
				V2Enabled:               true,
				DirectV2:                true,
				V2SegmentBlocks:         8,
				V2FrameBlocks:           4,
				TransactionIndexEnabled: true,
				BlockExpiryWindow:       16, // solid=32 -> target=16
				Interval:                time.Hour,
				SyncActive:              func() bool { return false },
			})
			ancientDir, err := fz.AncientDatadir()
			if err != nil {
				t.Fatal(err)
			}
			v2Dir := filepath.Join(ancientDir, "v2")
			t.Cleanup(func() { _ = os.Chmod(v2Dir, 0755) })
			if err := os.Chmod(v2Dir, 0300); err != nil {
				t.Fatalf("chmod v2 0300: %v", err)
			}
			if _, err := r.OnePass(); err == nil {
				t.Fatal("expected Pass 1 retained ExpireV2Tail(16) to fail post-rename syncDir(v2)")
			}
			if err := os.Chmod(v2Dir, 0755); err != nil {
				t.Fatalf("restore v2 0755: %v", err)
			}
			if diskTail, diskCov, err := rawdbfreezer.DurableV2StateOnDisk(ancientDir); err != nil || diskTail != 16 || diskCov != 16 {
				t.Fatalf("expected renamed tail.json={16,16} on disk, got tail=%d cov=%d err=%v", diskTail, diskCov, err)
			}
			if fz.V2Tail() != 0 || fz.V2Coverage() != 16 || !fz.HasUnresolvedV2Publication() {
				t.Fatalf("post-fault state tail=%d cov=%d unresolved=%v, want 0/16/true",
					fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}

			// Recovery pass MUST pass preflightDirectExpiryState(16, 24), finish retained
			// [0,16) expiry, and complete stage-ahead direct [16,24) expiry!
			if expired, err := r.OnePass(); err != nil || expired != 8 {
				t.Fatalf("recovery OnePass expired=%d err=%v, want 8/nil", expired, err)
			}
			head, headErr := fz.Ancients()
			if headErr != nil || head != 24 || fz.V2Tail() != 24 || fz.V2Coverage() != 24 || fz.HasUnresolvedV2Publication() {
				t.Fatalf("post-recovery head=%d err=%v tail=%d cov=%d unresolved=%v, want 24/nil/24/24/false",
					head, headErr, fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
			}
		})
	}
}

func TestRound20_RunnerAdapterCapabilityMatrixAndV1NonPrunablePreflight(t *testing.T) {
	// R19-P2-2a: adapter exposing HasUnresolvedV2Publication() + AncientDatadir()
	// without CanAdvanceExpiredV2Range/CanExpireV2Tail MUST inspect disk before
	// consulting boolean HasUnresolvedV2Publication so exact retries succeed!
	t.Run("boolAndDatadirAdapterAllowsExactRetry", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0300 post-rename syncDir(v2) EACCES fault requires non-root")
		}
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 32; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
		}
		fc.setSolidified(32)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
				t.Fatal(err)
			}
		}
		store := &boolAndDirAdapterFreezerStore{
			opaqueAdapterFreezerStore: &opaqueAdapterFreezerStore{
				AncientReader: rawdb.NewFreezerReader(fz),
				f:             fz,
			},
		}
		r := New(fc, store, Config{
			Enabled:                 true,
			MarginBlocks:            1,
			BatchBlocks:             8,
			V2Enabled:               true,
			DirectV2:                true,
			V2SegmentBlocks:         8,
			V2FrameBlocks:           4,
			TransactionIndexEnabled: true,
			BlockExpiryWindow:       12,
			Interval:                time.Hour,
			SyncActive:              func() bool { return false },
		})
		if expired, err := r.OnePass(); err != nil || expired != 8 {
			t.Fatalf("Pass 1 [0,8) expired=%d err=%v, want 8/nil", expired, err)
		}
		ancientDir, err := fz.AncientDatadir()
		if err != nil {
			t.Fatal(err)
		}
		v2Dir := filepath.Join(ancientDir, "v2")
		t.Cleanup(func() { _ = os.Chmod(v2Dir, 0755) })
		if err := os.Chmod(v2Dir, 0300); err != nil {
			t.Fatal(err)
		}
		if _, err := r.OnePass(); err == nil {
			t.Fatal("expected Pass 2 [8,16) post-rename failure")
		}
		if err := os.Chmod(v2Dir, 0755); err != nil {
			t.Fatal(err)
		}
		if !store.HasUnresolvedV2Publication() {
			t.Fatal("precondition: expected HasUnresolvedV2Publication() == true")
		}
		// Exact retry MUST succeed via AncientDatadir() disk inspection instead of
		// being permanently blocked by boolean HasUnresolvedV2Publication()!
		if expired, err := r.OnePass(); err != nil || expired != 8 {
			t.Fatalf("Pass 3 exact retry on bool+datadir adapter stalled/failed: expired=%d err=%v, want 8/nil", expired, err)
		}
		if fz.V2Tail() != 16 || fz.V2Coverage() != 16 || fz.HasUnresolvedV2Publication() {
			t.Fatalf("post-retry tail=%d cov=%d unresolved=%v, want 16/16/false", fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
		}
	})

	// R19-P2-2b: blind adapter omitting ALL inspection capabilities MUST fail closed
	// BEFORE advancing StageChainBlockExpiry or deleting ANY hot rows!
	t.Run("blindAdapterFailsClosedDirectAndRetained", func(t *testing.T) {
		for _, mode := range []string{"direct", "retainedV2"} {
			t.Run(mode, func(t *testing.T) {
				fz := newFreezer(t)
				fc := newFakeChain()
				t.Cleanup(func() { _ = fc.db.Close() })
				hashes := make(map[uint64]common.Hash)
				txHashes := make(map[uint64][][32]byte)
				for n := uint64(0); n <= 20; n++ {
					h, ths := plantMultiTxBlock(t, fc, n, 2)
					hashes[n] = h
					txHashes[n] = ths
				}
				fc.setSolidified(20)
				for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
					if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "retainedV2" {
					rFreeze := New(fc, fz, Config{
						Enabled:                 true,
						MarginBlocks:            1,
						BatchBlocks:             8,
						V2Enabled:               true,
						DirectV2:                true,
						V2SegmentBlocks:         8,
						V2FrameBlocks:           4,
						TransactionIndexEnabled: false,
						BlockExpiryWindow:       0,
						Interval:                time.Hour,
						SyncActive:              func() bool { return false },
					})
					if _, err := rFreeze.OnePass(); err != nil {
						t.Fatalf("freeze [0,8): %v", err)
					}
				}
				store := &blindAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
				r := New(fc, store, Config{
					Enabled:           true,
					MarginBlocks:      1,
					BatchBlocks:       8,
					V2Enabled:         true,
					DirectV2:          true,
					V2SegmentBlocks:   8,
					V2FrameBlocks:     4,
					BlockExpiryWindow: 8,
					Interval:          time.Hour,
					SyncActive:        func() bool { return false },
				})
				if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "lacks publication-safety inspection capability") {
					t.Fatalf("blind adapter (%s) err=%v, want lacks publication-safety inspection capability", mode, err)
				}
				if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
					t.Fatalf("blind adapter (%s) mutated StageChainBlockExpiry: tail=%d has=%v err=%v", mode, tail, hasStage, err)
				}
				hot := rawdb.NewChainDB(fc.db, nil)
				for n := uint64(1); n < 8; n++ {
					if mode == "direct" {
						if hasBody, hasTxInfos, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasBody || !hasTxInfos {
							t.Fatalf("blind adapter (%s) deleted b-*/tib-* %d", mode, n)
						}
						if num, ok, err := rawdb.ReadBlockNumberStrict(hot, hashes[n]); err != nil || !ok || num != n {
							t.Fatalf("blind adapter (%s) deleted bh-* %d", mode, n)
						}
					}
					for _, th := range txHashes[n] {
						if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
							t.Fatalf("blind adapter (%s) deleted tx-* for block %d", mode, n)
						}
						if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
							t.Fatalf("blind adapter (%s) deleted legacy ti-* for block %d", mode, n)
						}
					}
				}
				if fz.V2Tail() != 0 {
					t.Fatalf("blind adapter (%s) advanced V2Tail to %d", mode, fz.V2Tail())
				}
			})
		}
	})

	// R19-P2-2c: legacy V1 store with a non-prunable table MUST fail preflight BEFORE
	// advancing StageChainBlockExpiry or deleting ANY derived hot rows!
	t.Run("legacyV1NonPrunableTableFailsPreflightBeforeHotCleanup", func(t *testing.T) {
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 2049, map[string]rawdbfreezer.TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"tx_infos":    {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: false},
		})
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		t.Cleanup(func() { _ = fz.Close() })

		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 20; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}
		r := New(fc, fz, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         false,
			BlockExpiryWindow: 8, // solid=20 -> target=12
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "not prunable") {
			t.Fatalf("legacy V1 non-prunable OnePass err=%v, want not prunable", err)
		}
		if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
			t.Fatalf("non-prunable V1 preflight mutated StageChainBlockExpiry: tail=%d has=%v err=%v", tail, hasStage, err)
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < 12; n++ {
			if num, ok, err := rawdb.ReadBlockNumberStrict(hot, hashes[n]); err != nil || !ok || num != n {
				t.Fatalf("non-prunable V1 preflight deleted bh-* %d", n)
			}
			if _, ok, err := rawdb.ReadBlockStateRootStrict(hot, hashes[n]); err != nil || !ok {
				t.Fatalf("non-prunable V1 preflight deleted bsr-* %d", n)
			}
			for _, th := range txHashes[n] {
				if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
					t.Fatalf("non-prunable V1 preflight deleted tx-* %d", n)
				}
				if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
					t.Fatalf("non-prunable V1 preflight deleted legacy ti-* %d", n)
				}
			}
		}
	})
}

func TestRound20_RunnerStageAheadOpaqueSingleDiskScan(t *testing.T) {
	// Codex §5: stage-ahead direct recovery on an opaque adapter MUST reuse
	// preflightDirectExpiryState's validated eligibility instead of invoking
	// CheckDirectV2ExpiryOnDisk twice.
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 24; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
	}
	fc.setSolidified(24)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 24, hashes[24]); err != nil {
			t.Fatal(err)
		}
	}
	store := &opaqueAdapterFreezerStore{
		AncientReader: rawdb.NewFreezerReader(fz),
		f:             fz,
	}
	r := New(fc, store, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             8,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       8,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	// Pass 1 expires [0,8) cleanly.
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 1 [0,8) expired=%d err=%v, want 8/nil", expired, err)
	}
	// Plant verified stage-ahead StageChainBlockExpiry = 16.
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 16, hashes[16]); err != nil {
		t.Fatal(err)
	}
	store.datadirCalls.Store(0)
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 2 stage-ahead [8,16) expired=%d err=%v, want 8/nil", expired, err)
	}
	// Expect at most 2 AncientDatadir calls: 1 for preflightDirectExpiryState's
	// CheckDirectV2ExpiryOnDisk + 1 for expiry tx-hash spoolDir (NOT a redundant
	// second manifest scan inside reconcileStageAheadDirectExpiry!).
	if got := store.datadirCalls.Load(); got > 2 {
		t.Fatalf("stage-ahead opaque recovery invoked AncientDatadir %d times, want <= 2 (no double manifest scan)", got)
	}
	if fz.V2Tail() != 16 || fz.V2Coverage() != 16 {
		t.Fatalf("post-stage-ahead tail=%d cov=%d, want 16/16", fz.V2Tail(), fz.V2Coverage())
	}
}

// v2CoverageOnlyExpiryAdapter exposes BlockExpiryStore + V2Coverage() + AncientDatadir()
// WITHOUT MigrateV2() (so it does NOT satisfy V2Compactor) to verify R20-P2-2.
type v2CoverageOnlyExpiryAdapter struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *v2CoverageOnlyExpiryAdapter) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *v2CoverageOnlyExpiryAdapter) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *v2CoverageOnlyExpiryAdapter) Sync() error                     { return s.f.Sync() }
func (s *v2CoverageOnlyExpiryAdapter) V2Coverage() uint64              { return s.f.V2Coverage() }
func (s *v2CoverageOnlyExpiryAdapter) V2Tail() uint64                  { return s.f.V2Tail() }
func (s *v2CoverageOnlyExpiryAdapter) ExpirableV2Tail(t uint64) uint64 { return s.f.ExpirableV2Tail(t) }
func (s *v2CoverageOnlyExpiryAdapter) Tail() (uint64, error)           { return s.f.Tail() }
func (s *v2CoverageOnlyExpiryAdapter) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	return s.f.ExpireV2Tail(t)
}
func (s *v2CoverageOnlyExpiryAdapter) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}
func (s *v2CoverageOnlyExpiryAdapter) TruncateTail(items uint64) (uint64, error) {
	return s.f.TruncateTail(items)
}
func (s *v2CoverageOnlyExpiryAdapter) PruneTailFiles() (uint64, error) { return s.f.PruneTailFiles() }
func (s *v2CoverageOnlyExpiryAdapter) AncientDatadir() (string, error) { return s.f.AncientDatadir() }

func TestRound21_CrashLeftoverSweepPreservesGenesisWhenExpiryDisabledAfterTailAdvance(t *testing.T) {
	// Exact R20-P1-5 counterexample:
	//   1. Advance direct V2 expired range [0, 8) (durable ancient tail = 8, head = 8),
	//      simulating interruption BEFORE hot body deletion of [1, 7].
	//   2. Restart Runner with BlockExpiryWindow = 0 (expiry disabled!).
	//   3. OnePass() triggers crash-leftover sweep; it MUST sweep hot [1, 7]
	//      while PRESERVING genesis block #0 (the only surviving copy!).
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	fc.setSolidified(16)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate AdvanceExpiredV2Range(0, 8) succeeding before crash prior to hot delete.
	if err := fz.AdvanceExpiredV2Range(0, 8); err != nil {
		t.Fatalf("AdvanceExpiredV2Range(0, 8): %v", err)
	}
	if fz.V2Tail() != 8 || fz.V2Coverage() != 8 {
		t.Fatalf("precondition tail=%d cov=%d, want 8/8", fz.V2Tail(), fz.V2Coverage())
	}

	// Restart with BlockExpiryWindow=0 (expiry disabled).
	r := New(fc, &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}, Config{
		Enabled:           true,
		MarginBlocks:      1,
		BatchBlocks:       8,
		V2Enabled:         true,
		DirectV2:          true,
		V2SegmentBlocks:   8,
		V2FrameBlocks:     4,
		BlockExpiryWindow: 0,
		Interval:          time.Hour,
		SyncActive:        func() bool { return false },
	})
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("OnePass with expiry disabled after tail advance: %v", err)
	}

	// Blocks 1..7 should have been swept from hot DB.
	for n := uint64(1); n < 8; n++ {
		hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n)
		if err != nil {
			t.Fatal(err)
		}
		if hasB || hasTI {
			t.Fatalf("crash-leftover block %d still present in hot DB (hasB=%v hasTI=%v)", n, hasB, hasTI)
		}
	}
	// Genesis #0 MUST survive in hot DB and remain readable through ChainDB!
	hasGenB, hasGenTI, err := rawdb.HasHotFrozenBlockRows(fc.db, 0)
	if err != nil || !hasGenB || !hasGenTI {
		t.Fatalf("genesis #0 hot rows deleted by crash-leftover sweep when expiry disabled! hasB=%v hasTI=%v err=%v", hasGenB, hasGenTI, err)
	}
	chainDB := rawdb.NewChainDB(fc.db, rawdb.NewFreezerReader(fz))
	if rawGen, ok, err := rawdb.ReadBlockRawStrict(chainDB, 0); err != nil || !ok || len(rawGen) == 0 {
		t.Fatalf("genesis #0 unreadable via ChainDB after restart: ok=%v len=%d err=%v", ok, len(rawGen), err)
	}
}

func TestRound21_OpaqueAdapterV1NonPrunableFailClosedAndV2CoverageOnlyRouting(t *testing.T) {
	// R20-P2-2A: Non-prunable V1 table behind opaqueAdapterFreezerStore (omitting
	// CanTruncateTail and Stats) MUST fail closed BEFORE advancing StageChainBlockExpiry
	// or deleting ANY derived hot rows!
	t.Run("opaqueAdapterNonPrunableV1FailsClosedBeforeHotCleanup", func(t *testing.T) {
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 2049, map[string]rawdbfreezer.TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"tx_infos":    {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: false},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = fz.Close() })

		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 20; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}

		store := &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         false,
			BlockExpiryWindow: 8, // solid=20 -> target=12
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "is not prunable") {
			t.Fatalf("opaqueAdapter non-prunable V1 OnePass err=%v, want table is not prunable", err)
		}
		if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
			t.Fatalf("opaqueAdapter non-prunable V1 mutated StageChainBlockExpiry: tail=%d has=%v err=%v", tail, hasStage, err)
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < 12; n++ {
			if num, ok, err := rawdb.ReadBlockNumberStrict(hot, hashes[n]); err != nil || !ok || num != n {
				t.Fatalf("opaqueAdapter non-prunable V1 deleted bh-* %d", n)
			}
			if _, ok, err := rawdb.ReadBlockStateRootStrict(hot, hashes[n]); err != nil || !ok {
				t.Fatalf("opaqueAdapter non-prunable V1 deleted bsr-* %d", n)
			}
			for _, th := range txHashes[n] {
				if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
					t.Fatalf("opaqueAdapter non-prunable V1 deleted tx-* %d", n)
				}
				if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
					t.Fatalf("opaqueAdapter non-prunable V1 deleted ti-* %d", n)
				}
			}
		}
	})

	// §5.1 positive statistics-only eligibility control: prunable V1 store exposed
	// via BlockExpiryStore + Stats() ONLY (omitting CanTruncateTail, CanExpireV2Tail,
	// AncientDatadir, HasUnresolvedV2Publication) MUST succeed cleanly!
	t.Run("statsOnlyPrunableV1PositiveControl", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 20; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}
		store := &statsOnlyExpiryAdapter{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         false,
			BlockExpiryWindow: 8, // solid=20 -> target=12
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("statsOnlyPrunableV1 positive control OnePass failed: %v", err)
		}
		if gotTail := fz.V1Tail(); gotTail != 12 {
			t.Fatalf("statsOnlyPrunableV1 V1Tail=%d, want 12", gotTail)
		}
	})

	// R20-P2-2B: Adapter exposing V2Coverage() + BlockExpiryStore WITHOUT MigrateV2()
	// (NOT implementing V2Compactor) MUST route through V2 expiry and advance V2Tail,
	// rather than falling into the legacy V1-only branch!
	t.Run("v2CoverageOnlyAdapterWithoutMigrateV2RoutesToV2Expiry", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 20; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		// Seed V1 [0, 12), migrate [0, 8) to V2 with KeepV1=false -> V2Coverage=8, V2Tail=0, V1Tail=8.
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 12; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        false,
		}); err != nil {
			t.Fatal(err)
		}
		if fz.V2Coverage() != 8 || fz.V2Tail() != 0 || fz.V1Tail() != 8 {
			t.Fatalf("precondition cov=%d v2Tail=%d v1Tail=%d, want 8/0/8", fz.V2Coverage(), fz.V2Tail(), fz.V1Tail())
		}

		fc.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
		}
		store := &v2CoverageOnlyExpiryAdapter{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
		if _, isCompactor := any(store).(V2Compactor); isCompactor {
			t.Fatal("precondition: v2CoverageOnlyExpiryAdapter must not implement V2Compactor")
		}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         true,
			DirectV2:          false,
			BlockExpiryWindow: 8, // solid=16 -> target=8
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass on v2CoverageOnlyExpiryAdapter: %v", err)
		}
		if fz.V2Tail() != 8 {
			t.Fatalf("v2CoverageOnlyExpiryAdapter left V2Tail=%d (routed to V1-only!), want 8", fz.V2Tail())
		}
	})
}

func TestRound21_BoolAndDirAdapterFailsClosedOnSameBoundsManifestRewriteConflict(t *testing.T) {
	// Exact R20-P2-3 counterexample:
	//   1. Publish uncompacted V2 [0, 8) with genuine bodies & matching tx_infos.
	//   2. Trigger changed-payload RewriteV2TransactionInfos allowing manifest rename
	//      and failing syncDir(v2/manifests) via chmod 0300 inside BeforePublish.
	//   3. Restore chmod 0755 on v2/manifests.
	//   4. Expose live freezer via boolAndDirAdapterFreezerStore (AncientDatadir +
	//      HasUnresolvedV2Publication, NO CanExpireV2Tail).
	//   5. OnePass() retained expiry target 8 MUST fail closed with ErrUnresolvedV2Publication
	//      BEFORE advancing StageChainBlockExpiry or deleting ANY hot derived rows!
	if os.Geteuid() == 0 {
		t.Skip("chmod 0300 post-rename syncDir(v2/manifests) EACCES fault requires non-root")
	}
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	txHashes := make(map[uint64][][32]byte)
	for n := uint64(0); n <= 20; n++ {
		h, ths := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
		txHashes[n] = ths
	}
	fc.setSolidified(20)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
			t.Fatal(err)
		}
	}
	// Publish an UNCOMPACTED V2 segment [0, 8) using genuine block bodies,
	// matching tx_infos, and state_roots (TxInfoIDsCompacted=false).
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    8,
		Source: func(kind string, num uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				b, ok, err := fc.ReadBlockRawStrict(num)
				if err != nil || !ok {
					return nil, fmt.Errorf("missing body %d: ok=%v err=%v", num, ok, err)
				}
				return b, nil
			case "tx_infos":
				ti, ok, err := fc.ReadTransactionInfosRawStrict(num)
				if err != nil || !ok {
					return nil, fmt.Errorf("missing tx_infos %d: ok=%v err=%v", num, ok, err)
				}
				return ti, nil
			default:
				return fc.ReadBlockStateRootRaw(hashes[num])
			}
		},
	}); err != nil {
		t.Fatalf("seed uncompacted direct [0,8): %v", err)
	}
	if fz.V2Coverage() != 8 || fz.V2Tail() != 0 {
		t.Fatalf("precondition cov=%d tail=%d, want 8/0", fz.V2Coverage(), fz.V2Tail())
	}

	ancientDir, err := fz.AncientDatadir()
	if err != nil {
		t.Fatal(err)
	}
	manifestsDir := filepath.Join(ancientDir, "v2", "manifests")
	t.Cleanup(func() { _ = os.Chmod(manifestsDir, 0755) })
	if _, err := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
		Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
			return append([]byte("r21-"), txInfo...), 0, nil
		},
		BeforePublish: func() error {
			return os.Chmod(manifestsDir, 0300)
		},
	}); err == nil {
		t.Fatal("expected RewriteV2TransactionInfos post-rename manifests sync failure")
	}
	if err := os.Chmod(manifestsDir, 0755); err != nil {
		t.Fatal(err)
	}
	manifestBytes, err := os.ReadFile(filepath.Join(manifestsDir, fmt.Sprintf("%020d-%020d.json", 0, 8)))
	if err != nil || !strings.Contains(string(manifestBytes), "-txidless.gtv2") {
		t.Fatalf("precondition: expected post-rename rewritten manifest on disk, got err=%v content=%q", err, string(manifestBytes))
	}
	if !fz.HasUnresolvedV2Publication() {
		t.Fatal("precondition: expected HasUnresolvedV2Publication() == true after failed rewrite")
	}

	store := &boolAndDirAdapterFreezerStore{
		opaqueAdapterFreezerStore: &opaqueAdapterFreezerStore{
			AncientReader: rawdb.NewFreezerReader(fz),
			f:             fz,
		},
	}
	r := New(fc, store, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             8,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: false,
		BlockExpiryWindow:       12, // solid=20 -> target=8
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if _, err := r.OnePass(); !errors.Is(err, rawdbfreezer.ErrUnresolvedV2Publication) {
		t.Fatalf("boolAndDirAdapter OnePass over same-bounds rewrite conflict err=%v, want ErrUnresolvedV2Publication", err)
	}
	if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
		t.Fatalf("boolAndDirAdapter mutated StageChainBlockExpiry: tail=%d has=%v err=%v", tail, hasStage, err)
	}
	if fz.V2Tail() != 0 {
		t.Fatalf("boolAndDirAdapter advanced V2Tail to %d", fz.V2Tail())
	}
	hot := rawdb.NewChainDB(fc.db, nil)
	for n := uint64(1); n < 8; n++ {
		for _, th := range txHashes[n] {
			if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
				t.Fatalf("boolAndDirAdapter deleted tx-* for block %d", n)
			}
			if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
				t.Fatalf("boolAndDirAdapter deleted ti-* for block %d", n)
			}
		}
	}
}

func TestRound21_MixedRetainedDirectRecoveryUnderWidenedWindowAndDisabledPromotion(t *testing.T) {
	// Exact R20-P2-4 counterexamples:
	// Retained V2 [0, 16) with failed retained ExpireV2Tail(16) leaving disk {16,16}
	// and verified StageChainBlockExpiry=24 MUST recover to 24 even when:
	//   (a) BlockExpiryWindow is widened to 24 (ordinary target 8) AND MarginBlocks=12
	//       (freezeTo=20, insufficient for a new 8-block segment at 16), OR
	//   (b) BlockExpiryWindow is widened to 24 AND V2PromotionAllowed returns false.
	if os.Geteuid() == 0 {
		t.Skip("chmod 0300 post-rename syncDir(v2) EACCES fault requires non-root")
	}
	for _, variant := range []string{"widenedWindowAndMargin", "promotionGateFalse"} {
		for _, adapterMode := range []string{"directFreezer", "opaqueAdapter"} {
			t.Run(variant+"/"+adapterMode, func(t *testing.T) {
				fz := newFreezer(t)
				fc := newFakeChain()
				t.Cleanup(func() { _ = fc.db.Close() })
				hashes := make(map[uint64]common.Hash)
				for n := uint64(0); n <= 32; n++ {
					h, _ := plantMultiTxBlock(t, fc, n, 2)
					hashes[n] = h
				}
				fc.setSolidified(32)
				for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
					if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
						t.Fatal(err)
					}
				}
				var store FreezerStore = fz
				if adapterMode == "opaqueAdapter" {
					store = &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
				}
				rSeed := New(fc, store, Config{
					Enabled:           true,
					MarginBlocks:      1,
					BatchBlocks:       8,
					V2Enabled:         true,
					DirectV2:          true,
					V2SegmentBlocks:   8,
					V2FrameBlocks:     4,
					BlockExpiryWindow: 0,
					Interval:          time.Hour,
					SyncActive:        func() bool { return false },
				})
				for i := 0; i < 2; i++ {
					if _, err := rSeed.OnePass(); err != nil {
						t.Fatalf("seed retained segment %d: %v", i, err)
					}
				}
				ancientDir, err := fz.AncientDatadir()
				if err != nil {
					t.Fatal(err)
				}
				v2Dir := filepath.Join(ancientDir, "v2")
				t.Cleanup(func() { _ = os.Chmod(v2Dir, 0755) })
				if err := os.Chmod(v2Dir, 0300); err != nil {
					t.Fatal(err)
				}
				rFail := New(fc, store, Config{
					Enabled:           true,
					MarginBlocks:      1,
					BatchBlocks:       8,
					V2Enabled:         true,
					DirectV2:          true,
					V2SegmentBlocks:   8,
					V2FrameBlocks:     4,
					BlockExpiryWindow: 16, // target=16 -> triggers ExpireV2Tail(16)
					Interval:          time.Hour,
					SyncActive:        func() bool { return false },
				})
				if _, err := rFail.OnePass(); err == nil {
					t.Fatal("expected retained ExpireV2Tail(16) post-rename failure")
				}
				if err := os.Chmod(v2Dir, 0755); err != nil {
					t.Fatal(err)
				}
				// §5.3 tightening: verify exact persisted & in-memory preconditions
				// before planting StageChainBlockExpiry=24.
				if fz.V2Coverage() != 16 || fz.V2Tail() != 0 || !fz.HasUnresolvedV2Publication() {
					t.Fatalf("precondition (%s/%s) cov=%d tail=%d unresolved=%v, want 16/0/true",
						variant, adapterMode, fz.V2Coverage(), fz.V2Tail(), fz.HasUnresolvedV2Publication())
				}
				if diskTail, diskCov, dErr := rawdbfreezer.DurableV2StateOnDisk(ancientDir); dErr != nil || diskTail != 16 || diskCov != 16 {
					t.Fatalf("precondition (%s/%s) disk tail=%d cov=%d err=%v, want 16/16/nil",
						variant, adapterMode, diskTail, diskCov, dErr)
				}
				// Plant verified StageChainBlockExpiry=24 (stage-ahead direct [16, 24)).
				if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 24, hashes[24]); err != nil {
					t.Fatal(err)
				}

				recCfg := Config{
					Enabled:           true,
					MarginBlocks:      1,
					BatchBlocks:       8,
					V2Enabled:         true,
					DirectV2:          true,
					V2SegmentBlocks:   8,
					V2FrameBlocks:     4,
					BlockExpiryWindow: 24, // solid=32 -> ordinary target=8 (< disk tail 16!)
					Interval:          time.Hour,
					SyncActive:        func() bool { return false },
				}
				if variant == "widenedWindowAndMargin" {
					recCfg.MarginBlocks = 12 // freezeTo=20 -> 20+1-16=5 < 8
				} else {
					recCfg.V2PromotionAllowed = func() bool { return false }
				}
				rRecover := New(fc, store, recCfg)
				if _, err := rRecover.OnePass(); err != nil {
					t.Fatalf("mixed retained+direct recovery stalled under %s/%s: %v", variant, adapterMode, err)
				}
				if fz.V2Tail() != 24 || fz.V2Coverage() != 24 || fz.HasUnresolvedV2Publication() {
					t.Fatalf("post-recovery (%s/%s) tail=%d cov=%d unresolved=%v, want 24/24/false",
						variant, adapterMode, fz.V2Tail(), fz.V2Coverage(), fz.HasUnresolvedV2Publication())
				}
			})
		}
	}
}

func TestRound21_PendingStageAheadRetryDoesNotRepeatOldTailManifestScan(t *testing.T) {
	// Codex §6.1 regression:
	// In the nonzero-tail pending stage-ahead retry fixture (installed tail=8, cov=8,
	// disk tail=16, head=16, StageChainBlockExpiry=16, reconcilePending=true) behind
	// opaqueAdapterFreezerStore, OnePass() MUST reuse the deferred old-tail reconciliation
	// result instead of repeating the old-tail manifest scan inside expireRetainedAncient!
	if os.Geteuid() == 0 {
		t.Skip("chmod 0300 post-rename syncDir(v2) EACCES fault requires non-root")
	}
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 32; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
	}
	fc.setSolidified(32)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
			t.Fatal(err)
		}
	}
	store := &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
	r := New(fc, store, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             8,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       12,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 1 [0,8) expired=%d err=%v, want 8/nil", expired, err)
	}
	ancientDir, err := fz.AncientDatadir()
	if err != nil {
		t.Fatal(err)
	}
	v2Dir := filepath.Join(ancientDir, "v2")
	t.Cleanup(func() { _ = os.Chmod(v2Dir, 0755) })
	if err := os.Chmod(v2Dir, 0300); err != nil {
		t.Fatal(err)
	}
	if _, err := r.OnePass(); err == nil {
		t.Fatal("expected Pass 2 [8,16) post-rename failure")
	}
	if err := os.Chmod(v2Dir, 0755); err != nil {
		t.Fatal(err)
	}
	if fz.V2Tail() != 8 || fz.V2Coverage() != 8 || !r.v2ExpiryReconcilePending.Load() {
		t.Fatalf("precondition tail=%d cov=%d reconcilePending=%v, want 8/8/true",
			fz.V2Tail(), fz.V2Coverage(), r.v2ExpiryReconcilePending.Load())
	}
	if diskTail, diskCov, dErr := rawdbfreezer.DurableV2StateOnDisk(ancientDir); dErr != nil || diskTail != 16 || diskCov != 16 {
		t.Fatalf("precondition disk tail=%d cov=%d err=%v, want 16/16/nil", diskTail, diskCov, dErr)
	}
	if stRow, ok, sErr := rawdb.ReadStageProgressRow(fc.db, rawdb.StageChainBlockExpiry); sErr != nil || !ok || stRow.BlockNum != 16 || !stRow.HasBlockHash || stRow.BlockHash != hashes[16] {
		t.Fatalf("precondition StageChainBlockExpiry row=%+v ok=%v err=%v, want 16/%s", stRow, ok, sErr, hashes[16].Hex())
	}

	store.datadirCalls.Store(0)
	beforeScans := rawdbfreezer.DurableV2CoverageScanCount()
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 3 pending stage-ahead retry expired=%d err=%v, want 8/nil", expired, err)
	}
	gotDirCalls := store.datadirCalls.Load()
	gotScans := rawdbfreezer.DurableV2CoverageScanCount() - beforeScans
	// Exact bounds without duplicate old-tail scan (§6.1 tightening):
	// - AncientDatadir calls == 3: preflight direct check + initial pending reconcile + spoolDir.
	// - Manifest scans == 3: preflight CheckDirectV2ExpiryOnDiskState + initial CheckRetainedV2ExpiryOnDisk + raw mutator maxV2ManifestCoverageOnDisk.
	if gotDirCalls != 3 {
		t.Fatalf("pending stage-ahead retry called AncientDatadir %d times, want exact 3", gotDirCalls)
	}
	if gotScans != 3 {
		t.Fatalf("pending stage-ahead retry ran %d manifest scans, want exact 3", gotScans)
	}
	if fz.V2Tail() != 16 || fz.V2Coverage() != 16 {
		t.Fatalf("post-retry tail=%d cov=%d, want 16/16", fz.V2Tail(), fz.V2Coverage())
	}
}

// statsOnlyExpiryAdapter exposes BlockExpiryStore + Stats() ONLY (omitting
// CanTruncateTail, CanExpireV2Tail, AncientDatadir, HasUnresolvedV2Publication).
type statsOnlyExpiryAdapter struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *statsOnlyExpiryAdapter) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *statsOnlyExpiryAdapter) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *statsOnlyExpiryAdapter) Sync() error                     { return s.f.Sync() }
func (s *statsOnlyExpiryAdapter) V2Tail() uint64                  { return s.f.V2Tail() }
func (s *statsOnlyExpiryAdapter) ExpirableV2Tail(t uint64) uint64 { return s.f.ExpirableV2Tail(t) }
func (s *statsOnlyExpiryAdapter) Tail() (uint64, error)           { return s.f.Tail() }
func (s *statsOnlyExpiryAdapter) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	return s.f.ExpireV2Tail(t)
}
func (s *statsOnlyExpiryAdapter) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}
func (s *statsOnlyExpiryAdapter) TruncateTail(items uint64) (uint64, error) {
	return s.f.TruncateTail(items)
}
func (s *statsOnlyExpiryAdapter) PruneTailFiles() (uint64, error) { return s.f.PruneTailFiles() }
func (s *statsOnlyExpiryAdapter) Stats() (rawdbfreezer.Stats, error) {
	return s.f.Stats()
}

// statsAndDirExpiryAdapter exposes BlockExpiryStore + Stats() + AncientDatadir()
// without CanExpireV2Tail/CanAdvanceExpiredV2Range/CanTruncateTail.
type statsAndDirExpiryAdapter struct {
	*statsOnlyExpiryAdapter
}

func (s *statsAndDirExpiryAdapter) AncientDatadir() (string, error) { return s.f.AncientDatadir() }

// unknownCoverageExpiryAdapter exposes BlockExpiryStore + CanTruncateTail ONLY,
// intentionally omitting V2Coverage() and Stats() (R21-P2-1).
type unknownCoverageExpiryAdapter struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *unknownCoverageExpiryAdapter) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *unknownCoverageExpiryAdapter) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *unknownCoverageExpiryAdapter) Sync() error    { return s.f.Sync() }
func (s *unknownCoverageExpiryAdapter) V2Tail() uint64 { return s.f.V2Tail() }
func (s *unknownCoverageExpiryAdapter) ExpirableV2Tail(t uint64) uint64 {
	return s.f.ExpirableV2Tail(t)
}
func (s *unknownCoverageExpiryAdapter) Tail() (uint64, error) { return s.f.Tail() }
func (s *unknownCoverageExpiryAdapter) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	return s.f.ExpireV2Tail(t)
}
func (s *unknownCoverageExpiryAdapter) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}
func (s *unknownCoverageExpiryAdapter) TruncateTail(items uint64) (uint64, error) {
	return s.f.TruncateTail(items)
}
func (s *unknownCoverageExpiryAdapter) PruneTailFiles() (uint64, error) { return s.f.PruneTailFiles() }
func (s *unknownCoverageExpiryAdapter) CanTruncateTail(items uint64) error {
	return s.f.CanTruncateTail(items)
}

type statsErrorExpiryAdapter struct {
	*unknownCoverageExpiryAdapter
	err error
}

func (s *statsErrorExpiryAdapter) Stats() (rawdbfreezer.Stats, error) {
	return rawdbfreezer.Stats{}, s.err
}

func TestRound22_MandatoryInterfaceOnlyAdapterPreservesGenesisAfterExpiry(t *testing.T) {
	// Exact R21-P1-5 counterexample:
	//   - Direct expiry [0,8) leaves hot rows 0..7 in place.
	//   - Restart Runner with BlockExpiryWindow=0 using ONLY mandatory
	//     {rawdb.AncientReader, rawdb.AncientWriter} (no Tail(), no V2Tail()).
	//   - OnePass() MUST sweep [1,7] while PRESERVING genesis #0!
	for _, tc := range []struct {
		name         string
		marginBlocks uint64
		expectErr    bool
	}{
		{name: "sweepCompletesCleanly", marginBlocks: 9, expectErr: false},
		{name: "sweepBeforeDirectV2AppendGuard", marginBlocks: 1, expectErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fz := newFreezer(t)
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })
			hashes := make(map[uint64]common.Hash)
			for n := uint64(0); n <= 16; n++ {
				h, _ := plantMultiTxBlock(t, fc, n, 1)
				hashes[n] = h
			}
			fc.setSolidified(16)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
					t.Fatal(err)
				}
			}
			if err := fz.AdvanceExpiredV2Range(0, 8); err != nil {
				t.Fatalf("AdvanceExpiredV2Range(0, 8): %v", err)
			}
			mandatoryOnly := struct {
				rawdb.AncientReader
				rawdb.AncientWriter
			}{
				AncientReader: rawdb.NewFreezerReader(fz),
				AncientWriter: fz,
			}
			if _, hasTail := any(mandatoryOnly).(rawdb.AncientTailReader); hasTail {
				t.Fatal("precondition: mandatoryOnly must not implement AncientTailReader")
			}
			if _, hasV2Tail := any(mandatoryOnly).(interface{ V2Tail() uint64 }); hasV2Tail {
				t.Fatal("precondition: mandatoryOnly must not implement V2Tail()")
			}
			r := New(fc, mandatoryOnly, Config{
				Enabled:           true,
				MarginBlocks:      tc.marginBlocks,
				BatchBlocks:       8,
				V2Enabled:         false,
				BlockExpiryWindow: 0,
				Interval:          time.Hour,
				SyncActive:        func() bool { return false },
			})
			_, err := r.OnePass()
			if tc.expectErr {
				if err == nil || !strings.Contains(err.Error(), "direct V2 mode") {
					t.Fatalf("expected direct-V2 V1-append error after sweep, got: %v", err)
				}
			} else if err != nil {
				t.Fatalf("OnePass on mandatory-only adapter: %v", err)
			}
			for n := uint64(1); n < 8; n++ {
				hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n)
				if err != nil || hasB || hasTI {
					t.Fatalf("crash-leftover block %d survived sweep: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
				}
			}
			hasGenB, hasGenTI, err := rawdb.HasHotFrozenBlockRows(fc.db, 0)
			if err != nil || !hasGenB || !hasGenTI {
				t.Fatalf("genesis #0 deleted via mandatory-only adapter! hasB=%v hasTI=%v err=%v", hasGenB, hasGenTI, err)
			}
			chainDB := rawdb.NewChainDB(fc.db, rawdb.NewFreezerReader(fz))
			if rawGen, ok, err := rawdb.ReadBlockRawStrict(chainDB, 0); err != nil || !ok || len(rawGen) == 0 {
				t.Fatalf("genesis #0 unreadable via ChainDB: ok=%v len=%d err=%v", ok, len(rawGen), err)
			}
		})
	}

	// §5.3 tightening: partial retained tail ([0,8) expired, [8,16) retained) behind
	// mandatory-only adapter MUST find exact floor 8, sweep hot leftovers [1,15],
	// preserve hot genesis #0, and keep retained V2 [8,15] readable!
	t.Run("partialRetainedTailPreservesGenesisAndSweepsToFloor", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 24; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		fc.setSolidified(24)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 24, hashes[24]); err != nil {
				t.Fatal(err)
			}
		}
		if err := fz.AdvanceExpiredV2Range(0, 8); err != nil {
			t.Fatal(err)
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    16,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		mandatoryOnly := struct {
			rawdb.AncientReader
			rawdb.AncientWriter
		}{
			AncientReader: rawdb.NewFreezerReader(fz),
			AncientWriter: fz,
		}
		r := New(fc, mandatoryOnly, Config{
			Enabled:           true,
			MarginBlocks:      9,
			BatchBlocks:       8,
			V2Enabled:         false,
			BlockExpiryWindow: 0,
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if floor, err := r.resolveBlockExpiryFloor(); err != nil || floor != 8 {
			t.Fatalf("resolveBlockExpiryFloor()=%d err=%v, want exact inferred floor 8/nil", floor, err)
		}
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass on partial-retained mandatory-only adapter: %v", err)
		}
		for n := uint64(1); n < 8; n++ {
			hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n)
			if err != nil || hasB || hasTI {
				t.Fatalf("expired crash-leftover block %d survived sweep: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
		// R25-P1-3: retained blocks [8,16) cannot be verified uncached through
		// the mandatory-only adapter, so their hot copies MUST be preserved!
		for n := uint64(8); n < 16; n++ {
			hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n)
			if err != nil || !hasB || !hasTI {
				t.Fatalf("unverified retained block %d deleted on mandatory-only adapter: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
		hasGenB, hasGenTI, err := rawdb.HasHotFrozenBlockRows(fc.db, 0)
		if err != nil || !hasGenB || !hasGenTI {
			t.Fatalf("genesis #0 deleted on partial retained tail! hasB=%v hasTI=%v err=%v", hasGenB, hasGenTI, err)
		}
		chainDB := rawdb.NewChainDB(fc.db, rawdb.NewFreezerReader(fz))
		for n := uint64(8); n < 16; n++ {
			if rawB, ok, err := rawdb.ReadBlockRawStrict(chainDB, n); err != nil || !ok || len(rawB) == 0 {
				t.Fatalf("retained V2 block %d unreadable: ok=%v len=%d err=%v", n, ok, len(rawB), err)
			}
		}
	})
}

func TestRound22_DirectoryOnlyAndReadOnlyAdaptersFailClosedBeforeHotCleanup(t *testing.T) {
	// Exact R21-P1-6 counterexamples:
	//   (a) Directory-only opaqueAdapterFreezerStore (no HasUnresolvedV2Publication,
	//       no Stats, no CanExpireV2Tail) MUST fail closed on same-bounds rewrite
	//       conflict BEFORE advancing StageChainBlockExpiry or deleting tx-*/ti-*!
	//   (b) Read-only Freezer behind BOTH stats+dir adapter AND directory-only
	//       opaqueAdapterFreezerStore MUST fail closed BEFORE mutating stage or hot rows!
	t.Run("directoryOnlySameBoundsRewriteConflict", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0300 post-rename syncDir(v2/manifests) EACCES fault requires non-root")
		}
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 20; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		ancientDir, err := fz.AncientDatadir()
		if err != nil {
			t.Fatal(err)
		}
		manifestsDir := filepath.Join(ancientDir, "v2", "manifests")
		t.Cleanup(func() { _ = os.Chmod(manifestsDir, 0755) })
		if _, err := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("r22-"), txInfo...), 0, nil
			},
			BeforePublish: func() error {
				return os.Chmod(manifestsDir, 0300)
			},
		}); err == nil {
			t.Fatal("expected RewriteV2TransactionInfos post-rename manifests sync failure")
		}
		if err := os.Chmod(manifestsDir, 0755); err != nil {
			t.Fatal(err)
		}

		// Use opaqueAdapterFreezerStore DIRECTLY (directory-only, NO bool/Stats/CanExpireV2Tail).
		store := &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       8,
			V2Enabled:         true,
			DirectV2:          false,
			V2SegmentBlocks:   8,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 12, // solid=20 -> target=8
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); !errors.Is(err, rawdbfreezer.ErrUnresolvedV2Publication) {
			t.Fatalf("directory-only opaqueAdapter over rewrite conflict err=%v, want ErrUnresolvedV2Publication", err)
		}
		if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
			t.Fatalf("directory-only opaqueAdapter mutated StageChainBlockExpiry: tail=%d has=%v err=%v", tail, hasStage, err)
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < 8; n++ {
			for _, th := range txHashes[n] {
				if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
					t.Fatalf("directory-only opaqueAdapter deleted tx-* for block %d", n)
				}
				if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
					t.Fatalf("directory-only opaqueAdapter deleted ti-* for block %d", n)
				}
			}
		}
	})

	t.Run("readOnlyFreezerFailsClosedBehindStatsAndDirAdapters", func(t *testing.T) {
		for _, mode := range []string{"statsAndDir", "dirOnly"} {
			t.Run(mode, func(t *testing.T) {
				dir := t.TempDir()
				tables := map[string]rawdbfreezer.TableConfig{
					"bodies":      {NoSnappy: false, Prunable: true},
					"tx_infos":    {NoSnappy: false, Prunable: true},
					"state_roots": {NoSnappy: true, Prunable: true},
				}
				rw, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, tables)
				if err != nil {
					t.Fatal(err)
				}
				fc := newFakeChain()
				t.Cleanup(func() { _ = fc.db.Close() })
				hashes := make(map[uint64]common.Hash)
				txHashes := make(map[uint64][][32]byte)
				for n := uint64(0); n <= 20; n++ {
					h, ths := plantMultiTxBlock(t, fc, n, 2)
					hashes[n] = h
					txHashes[n] = ths
				}
				fc.setSolidified(20)
				for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
					if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
						_ = rw.Close()
						t.Fatal(err)
					}
				}
				if _, err := rw.MigrateV2(rawdbfreezer.V2MigrationOptions{
					Tables:        []string{"bodies", "tx_infos", "state_roots"},
					SegmentBlocks: 8,
					FrameBlocks:   4,
					Online:        true,
					SourceHead:    8,
					Source: func(kind string, num uint64) ([]byte, error) {
						switch kind {
						case "bodies":
							b, _, err := fc.ReadBlockRawStrict(num)
							return b, err
						case "tx_infos":
							ti, _, err := fc.ReadTransactionInfosRawStrict(num)
							return ti, err
						default:
							return fc.ReadBlockStateRootRaw(hashes[num])
						}
					},
				}); err != nil {
					_ = rw.Close()
					t.Fatal(err)
				}
				if err := rw.Close(); err != nil {
					t.Fatal(err)
				}
				ro, err := rawdbfreezer.NewFreezer(dir, "", true, 1024*1024, tables)
				if err != nil {
					t.Fatal(err)
				}
				defer ro.Close()

				var store FreezerStore
				if mode == "statsAndDir" {
					store = &statsAndDirExpiryAdapter{
						statsOnlyExpiryAdapter: &statsOnlyExpiryAdapter{
							AncientReader: rawdb.NewFreezerReader(ro),
							f:             ro,
						},
					}
				} else {
					store = &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(ro), f: ro}
				}
				r := New(fc, store, Config{
					Enabled:           true,
					MarginBlocks:      1,
					BatchBlocks:       8,
					V2Enabled:         true,
					DirectV2:          false,
					V2SegmentBlocks:   8,
					V2FrameBlocks:     4,
					BlockExpiryWindow: 12, // solid=20 -> target=8
					Interval:          time.Hour,
					SyncActive:        func() bool { return false },
				})
				if _, err := r.OnePass(); err == nil {
					t.Fatalf("read-only freezer (%s) OnePass unexpectedly succeeded", mode)
				}
				if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
					t.Fatalf("read-only freezer (%s) mutated StageChainBlockExpiry: tail=%d has=%v err=%v", mode, tail, hasStage, err)
				}
				hot := rawdb.NewChainDB(fc.db, nil)
				for n := uint64(1); n < 8; n++ {
					for _, th := range txHashes[n] {
						if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
							t.Fatalf("read-only freezer (%s) deleted tx-* for block %d", mode, n)
						}
						if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
							t.Fatalf("read-only freezer (%s) deleted ti-* for block %d", mode, n)
						}
					}
				}
			})
		}
	})
}

func TestRound22_UnknownOrFailedV2CoverageFailsClosedWithoutUnderflow(t *testing.T) {
	// Exact R21-P2-1 counterexamples:
	//   - Head 12, V2 coverage 8, V2 tail 0, V1 tail 8, solidified 16, window 12 -> target 4.
	//   - Adapter exposing BlockExpiryStore + CanTruncateTail ONLY (omitting V2Coverage/Stats),
	//     and another whose Stats() returns an error, MUST BOTH fail closed BEFORE mutating
	//     StageChainBlockExpiry, deleting hot rows, or underflowing uint64(4)-uint64(8)!
	seedMixed := func(t *testing.T) (*rawdbfreezer.Freezer, *fakeChain, map[uint64]common.Hash, map[uint64][][32]byte) {
		t.Helper()
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 16; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 12; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        false,
		}); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
		}
		return fz, fc, hashes, txHashes
	}

	injectedStatsErr := errors.New("injected Stats() failure")
	for _, tc := range []struct {
		name        string
		withStatErr bool
	}{
		{name: "unknownCoverageAdapter", withStatErr: false},
		{name: "statsErrorAdapter", withStatErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fz, fc, hashes, txHashes := seedMixed(t)
			base := &unknownCoverageExpiryAdapter{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
			var store FreezerStore = base
			if tc.withStatErr {
				store = &statsErrorExpiryAdapter{unknownCoverageExpiryAdapter: base, err: injectedStatsErr}
			}
			r := New(fc, store, Config{
				Enabled:           true,
				MarginBlocks:      1,
				BatchBlocks:       16,
				V2Enabled:         false,
				BlockExpiryWindow: 12, // solid=16 -> target=4 (< V1Tail 8!)
				Interval:          time.Hour,
				SyncActive:        func() bool { return false },
			})
			_, err := r.OnePass()
			if err == nil {
				t.Fatalf("%s: OnePass unexpectedly succeeded", tc.name)
			}
			if tc.withStatErr && !errors.Is(err, injectedStatsErr) {
				t.Fatalf("%s: err=%v, want wrapped %v", tc.name, err, injectedStatsErr)
			}
			if snap := r.Snapshot(); snap.BlockExpiryBlocksExpired != 0 {
				t.Fatalf("%s: BlockExpiryBlocksExpired=%d (uint64 underflow!), want 0", tc.name, snap.BlockExpiryBlocksExpired)
			}
			if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
				t.Fatalf("%s: mutated StageChainBlockExpiry: tail=%d has=%v err=%v", tc.name, tail, hasStage, err)
			}
			hot := rawdb.NewChainDB(fc.db, nil)
			for n := uint64(1); n < 4; n++ {
				if num, ok, err := rawdb.ReadBlockNumberStrict(hot, hashes[n]); err != nil || !ok || num != n {
					t.Fatalf("%s: deleted bh-* %d", tc.name, n)
				}
				for _, th := range txHashes[n] {
					if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
						t.Fatalf("%s: deleted tx-* %d", tc.name, n)
					}
				}
			}
		})
	}

	// §5.3 tightening: directly exercise the V1 returned oldTail > targetTail
	// subtraction guard in expireV1Prefix so BlockExpiryBlocksExpired never underflows!
	t.Run("v1ReturnedOldTailExceedingTargetDoesNotUnderflow", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 20; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}
		store := &inflatedOldTailV1Store{
			statsOnlyExpiryAdapter: &statsOnlyExpiryAdapter{
				AncientReader: rawdb.NewFreezerReader(fz),
				f:             fz,
			},
			inflatedOldTail: 15, // strictly greater than targetTail=12!
		}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         false,
			BlockExpiryWindow: 8, // solid=20 -> target=12
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass with inflatedOldTail V1 store: %v", err)
		}
		if !store.truncateCalled || store.truncateTarget != 12 {
			t.Fatalf("expected TruncateTail(12) to be reached and succeed, got called=%v target=%d", store.truncateCalled, store.truncateTarget)
		}
		if snap := r.Snapshot(); snap.BlockExpiryBlocksExpired != 0 {
			t.Fatalf("BlockExpiryBlocksExpired=%d (uint64 underflow from oldTail=15 > targetTail=12!), want 0", snap.BlockExpiryBlocksExpired)
		}
	})
}

type inflatedOldTailV1Store struct {
	*statsOnlyExpiryAdapter
	inflatedOldTail uint64
	truncateCalled  bool
	truncateTarget  uint64
}

func (s *inflatedOldTailV1Store) TruncateTail(items uint64) (uint64, error) {
	if _, err := s.f.TruncateTail(items); err != nil {
		return 0, err
	}
	s.truncateCalled = true
	s.truncateTarget = items
	return s.inflatedOldTail, nil
}

func TestRound22_PreRenameDirectExpiryFailureRetriesCleanlyOnBoolAndDirAdapter(t *testing.T) {
	// Exact R21-P2-2 counterexample:
	//   1. Complete direct expiry [0,8) via boolAndDirAdapterFreezerStore.
	//   2. chmod 0500 v2/ (readable dir, temp file creation denied -> pre-rename failure).
	//   3. Attempt [8,16) -> fails BEFORE rename; disk stays {8,8}.
	//   4. Restore chmod 0755 v2/ -> retry on boolAndDirAdapterFreezerStore MUST succeed!
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 pre-rename EACCES fault requires non-root")
	}
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 32; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
	}
	fc.setSolidified(32)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
			t.Fatal(err)
		}
	}
	store := &boolAndDirAdapterFreezerStore{
		opaqueAdapterFreezerStore: &opaqueAdapterFreezerStore{
			AncientReader: rawdb.NewFreezerReader(fz),
			f:             fz,
		},
	}
	r := New(fc, store, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             8,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       12,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 1 [0,8) expired=%d err=%v, want 8/nil", expired, err)
	}

	ancientDir, err := fz.AncientDatadir()
	if err != nil {
		t.Fatal(err)
	}
	v2Dir := filepath.Join(ancientDir, "v2")
	t.Cleanup(func() { _ = os.Chmod(v2Dir, 0755) })
	if err := os.Chmod(v2Dir, 0500); err != nil {
		t.Fatal(err)
	}
	if _, err := r.OnePass(); err == nil || (!errors.Is(err, os.ErrPermission) && !strings.Contains(err.Error(), "permission denied")) {
		t.Fatalf("expected Pass 2 [8,16) permission-denied pre-rename failure under chmod 0500 v2/, got: %v", err)
	}
	if err := os.Chmod(v2Dir, 0755); err != nil {
		t.Fatal(err)
	}
	if fz.V2Tail() != 8 || fz.V2Coverage() != 8 {
		t.Fatalf("post-failure installed tail=%d cov=%d, want 8/8", fz.V2Tail(), fz.V2Coverage())
	}
	if diskTail, diskCov, dErr := rawdbfreezer.DurableV2StateOnDisk(ancientDir); dErr != nil || diskTail != 8 || diskCov != 8 {
		t.Fatalf("post-failure disk tail=%d cov=%d err=%v, want 8/8/nil", diskTail, diskCov, dErr)
	}
	if fz.HasUnresolvedV2Publication() {
		t.Fatal("pre-rename direct expiry failure left HasUnresolvedV2Publication()=true")
	}
	// §5.3 tightening: prove failure reached AdvanceExpiredV2Range publication
	// (NOT preflight) by verifying StageChainBlockExpiry == 16 is already visible!
	if stRow, ok, sErr := rawdb.ReadStageProgressRow(fc.db, rawdb.StageChainBlockExpiry); sErr != nil || !ok || stRow.BlockNum != 16 || !stRow.HasBlockHash || stRow.BlockHash != hashes[16] {
		t.Fatalf("post-pre-rename-failure StageChainBlockExpiry=%+v ok=%v err=%v, want 16/%s", stRow, ok, sErr, hashes[16].Hex())
	}

	// Retry MUST succeed cleanly instead of permanently deadlocking!
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 3 retry after pre-rename failure expired=%d err=%v, want 8/nil", expired, err)
	}
	if fz.V2Tail() != 16 || fz.V2Coverage() != 16 {
		t.Fatalf("post-retry tail=%d cov=%d, want 16/16", fz.V2Tail(), fz.V2Coverage())
	}
	if stRow, ok, sErr := rawdb.ReadStageProgressRow(fc.db, rawdb.StageChainBlockExpiry); sErr != nil || !ok || stRow.BlockNum != 16 || !stRow.HasBlockHash || stRow.BlockHash != hashes[16] {
		t.Fatalf("post-retry StageChainBlockExpiry=%+v ok=%v err=%v, want 16/%s", stRow, ok, sErr, hashes[16].Hex())
	}
}

func isDerivedHotExpiryKey(key []byte) bool {
	s := string(key)
	for _, prefix := range []string{
		"tx-", "ti-", "bh-", "bsr-", "at-", "btrace-", "psd-", "tbi-", "mti-", "sb-",
	} {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

type syncBarrierTrackingKV struct {
	ethdb.KeyValueStore
	mu                             sync.Mutex
	seq                            uint64
	failNextSync                   bool
	syncErr                        error
	failNextBatchWrite             bool
	batchWriteErr                  error
	firstSyncSuccessSeq            uint64
	firstAttemptedDerivedDeleteSeq uint64
	firstCommittedDerivedDeleteSeq uint64
	committedDerivedDeleteCount    uint64
}

func (db *syncBarrierTrackingKV) resetTracking() {
	db.mu.Lock()
	db.firstSyncSuccessSeq = 0
	db.firstAttemptedDerivedDeleteSeq = 0
	db.firstCommittedDerivedDeleteSeq = 0
	db.committedDerivedDeleteCount = 0
	db.mu.Unlock()
}

func (db *syncBarrierTrackingKV) noteAttemptedDerivedDeleteKey(key []byte) {
	if !isDerivedHotExpiryKey(key) {
		return
	}
	db.mu.Lock()
	db.seq++
	if db.firstAttemptedDerivedDeleteSeq == 0 {
		db.firstAttemptedDerivedDeleteSeq = db.seq
	}
	db.mu.Unlock()
}

func (db *syncBarrierTrackingKV) noteCommittedDerivedDeleteKey(key []byte) {
	if !isDerivedHotExpiryKey(key) {
		return
	}
	db.mu.Lock()
	db.seq++
	if db.firstCommittedDerivedDeleteSeq == 0 {
		db.firstCommittedDerivedDeleteSeq = db.seq
	}
	db.committedDerivedDeleteCount++
	db.mu.Unlock()
}

func (db *syncBarrierTrackingKV) Delete(key []byte) error {
	db.noteAttemptedDerivedDeleteKey(key)
	if err := db.KeyValueStore.Delete(key); err != nil {
		return err
	}
	db.noteCommittedDerivedDeleteKey(key)
	return nil
}

func (db *syncBarrierTrackingKV) DeleteRange(start, end []byte) error {
	db.noteAttemptedDerivedDeleteKey(start)
	if err := db.KeyValueStore.DeleteRange(start, end); err != nil {
		return err
	}
	db.noteCommittedDerivedDeleteKey(start)
	return nil
}

func (db *syncBarrierTrackingKV) NewBatch() ethdb.Batch {
	return &syncBarrierTrackingBatch{Batch: db.KeyValueStore.NewBatch(), db: db}
}

func (db *syncBarrierTrackingKV) NewBatchWithSize(size int) ethdb.Batch {
	return &syncBarrierTrackingBatch{Batch: db.KeyValueStore.NewBatchWithSize(size), db: db}
}

func (db *syncBarrierTrackingKV) SyncKeyValue() error {
	db.mu.Lock()
	if db.failNextSync {
		db.failNextSync = false
		err := db.syncErr
		db.mu.Unlock()
		return err
	}
	db.mu.Unlock()
	if err := db.KeyValueStore.SyncKeyValue(); err != nil {
		return err
	}
	db.mu.Lock()
	db.seq++
	if db.firstSyncSuccessSeq == 0 {
		db.firstSyncSuccessSeq = db.seq
	}
	db.mu.Unlock()
	return nil
}

type syncBarrierTrackingBatch struct {
	ethdb.Batch
	db         *syncBarrierTrackingKV
	hasDelKeys [][]byte
}

func (b *syncBarrierTrackingBatch) Delete(key []byte) error {
	if err := b.Batch.Delete(key); err != nil {
		return err
	}
	b.hasDelKeys = append(b.hasDelKeys, append([]byte(nil), key...))
	return nil
}

func (b *syncBarrierTrackingBatch) DeleteRange(start, end []byte) error {
	if err := b.Batch.DeleteRange(start, end); err != nil {
		return err
	}
	b.hasDelKeys = append(b.hasDelKeys, append([]byte(nil), start...))
	return nil
}

func (b *syncBarrierTrackingBatch) Reset() {
	b.hasDelKeys = b.hasDelKeys[:0]
	b.Batch.Reset()
}

func (b *syncBarrierTrackingBatch) Write() error {
	for _, k := range b.hasDelKeys {
		b.db.noteAttemptedDerivedDeleteKey(k)
	}
	b.db.mu.Lock()
	if b.db.failNextBatchWrite {
		b.db.failNextBatchWrite = false
		err := b.db.batchWriteErr
		b.db.mu.Unlock()
		return err
	}
	b.db.mu.Unlock()
	if err := b.Batch.Write(); err != nil {
		return err
	}
	for _, k := range b.hasDelKeys {
		b.db.noteCommittedDerivedDeleteKey(k)
	}
	return nil
}

func TestRound22_AdvanceExpiryStageRetryEnforcesDurabilityBarrierBeforeHotDelete(t *testing.T) {
	// Exact R21-P2-3 counterexample + §5.4 instrumentation tightening:
	//   1. Complete direct expiry [0,8) cleanly.
	//   2. During [8,16), allow StageChainBlockExpiry=16 write to succeed in memory,
	//      but fail its first SyncKeyValue().
	//   3. Retry [8,16) on the live DB & Runner: advanceExpiryStageOnly MUST re-sync
	//      the already-visible stage 16 STRICTLY BEFORE any attempted OR committed
	//      derived hot deletion (`tx-`, `ti-`, `bh-`, `bsr-`, ...)!
	if isDerivedHotExpiryKey([]byte("stage-progress-v1-chain-block-expiry")) {
		t.Fatal("self-check: stage-progress-v1-* must not be classified as derived hot expiry key")
	}
	if !isDerivedHotExpiryKey([]byte("tx-abcd")) || !isDerivedHotExpiryKey([]byte("ti-abcd")) ||
		!isDerivedHotExpiryKey([]byte("bh-abcd")) || !isDerivedHotExpiryKey([]byte("bsr-abcd")) {
		t.Fatal("self-check: tx-/ti-/bh-/bsr- must be classified as derived hot expiry keys")
	}
	fz := newFreezer(t)
	fc := newFakeChain()
	rawMemDB := fc.db
	trackedDB := &syncBarrierTrackingKV{
		KeyValueStore: rawMemDB,
		syncErr:       errors.New("injected first stage-16 SyncKeyValue failure"),
	}
	fc.db = trackedDB
	t.Cleanup(func() { _ = rawMemDB.Close() })

	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 32; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
	}
	fc.setSolidified(32)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
			t.Fatal(err)
		}
	}
	r := New(fc, fz, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             8,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		BlockExpiryWindow:       12,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 1 [0,8) expired=%d err=%v, want 8/nil", expired, err)
	}

	// Arm failure of the first SyncKeyValue() during [8,16) (inside advanceExpiryStageOnly).
	trackedDB.resetTracking()
	trackedDB.mu.Lock()
	trackedDB.failNextSync = true
	trackedDB.mu.Unlock()
	if _, err := r.OnePass(); !errors.Is(err, trackedDB.syncErr) {
		t.Fatalf("Pass 2 [8,16) err=%v, want %v", err, trackedDB.syncErr)
	}
	// Stage 16 MUST be visible in memory, and ZERO attempted or committed derived hot deletes may have occurred.
	if stRow, ok, err := rawdb.ReadStageProgressRow(fc.db, rawdb.StageChainBlockExpiry); err != nil || !ok || stRow.BlockNum != 16 || stRow.BlockHash != hashes[16] {
		t.Fatalf("precondition stage-16 row=%+v ok=%v err=%v, want 16/%s", stRow, ok, err, hashes[16].Hex())
	}
	if trackedDB.firstAttemptedDerivedDeleteSeq != 0 || trackedDB.firstCommittedDerivedDeleteSeq != 0 {
		t.Fatalf("derived hot delete occurred despite failed stage SyncKeyValue (attempted=%d committed=%d)",
			trackedDB.firstAttemptedDerivedDeleteSeq, trackedDB.firstCommittedDerivedDeleteSeq)
	}

	// §5.4 negative control: inject Batch.Write() failure in an underlying KV
	// wrapper BENEATH syncBarrierTrackingKV so b.Batch.Write() actually returns
	// the error and proves committedSeq==0 / committedCount==0 while attemptedSeq>0!
	underlyingFailDB := &underlyingBatchFailKV{
		KeyValueStore: rawMemDB,
		writeErr:      errors.New("injected underlying batch write failure"),
	}
	negTrackedDB := &syncBarrierTrackingKV{
		KeyValueStore: underlyingFailDB,
	}
	negBatch := negTrackedDB.NewBatch()
	if err := negBatch.Delete([]byte("tx-neg-control")); err != nil {
		t.Fatal(err)
	}
	if err := negBatch.Write(); !errors.Is(err, underlyingFailDB.writeErr) {
		t.Fatalf("negative-control underlying Batch.Write err=%v, want %v", err, underlyingFailDB.writeErr)
	}
	if !underlyingFailDB.writeCalled.Load() {
		t.Fatal("negative-control did not reach underlying Batch.Write()")
	}
	if negTrackedDB.firstAttemptedDerivedDeleteSeq == 0 || negTrackedDB.firstCommittedDerivedDeleteSeq != 0 || negTrackedDB.committedDerivedDeleteCount != 0 {
		t.Fatalf("failed underlying Batch.Write misclassified commit: attempted=%d committed=%d count=%d",
			negTrackedDB.firstAttemptedDerivedDeleteSeq, negTrackedDB.firstCommittedDerivedDeleteSeq, negTrackedDB.committedDerivedDeleteCount)
	}

	// Retry on the SAME live Runner and DB: SyncKeyValue() MUST succeed strictly
	// BEFORE both the first attempted and first committed derived hot deletion,
	// with strict ordering syncSeq < attemptedDelSeq < committedDelSeq!
	trackedDB.resetTracking()
	if expired, err := r.OnePass(); err != nil || expired != 8 {
		t.Fatalf("Pass 3 [8,16) retry expired=%d err=%v, want 8/nil", expired, err)
	}
	trackedDB.mu.Lock()
	syncSeq := trackedDB.firstSyncSuccessSeq
	attemptedDelSeq := trackedDB.firstAttemptedDerivedDeleteSeq
	committedDelSeq := trackedDB.firstCommittedDerivedDeleteSeq
	committedCount := trackedDB.committedDerivedDeleteCount
	trackedDB.mu.Unlock()
	if syncSeq == 0 || attemptedDelSeq == 0 || committedDelSeq == 0 || committedCount == 0 {
		t.Fatalf("expected stage SyncKeyValue and committed derived deletes on retry: sync=%d attempted=%d committed=%d count=%d",
			syncSeq, attemptedDelSeq, committedDelSeq, committedCount)
	}
	if !(syncSeq < attemptedDelSeq && attemptedDelSeq < committedDelSeq) {
		t.Fatalf("stage-16 durability barrier ordering violated on retry: sync=%d attemptedDel=%d committedDel=%d!",
			syncSeq, attemptedDelSeq, committedDelSeq)
	}
	if fz.V2Tail() != 16 || fz.V2Coverage() != 16 {
		t.Fatalf("post-retry tail=%d cov=%d, want 16/16", fz.V2Tail(), fz.V2Coverage())
	}
}

// boolOnlyReadOnlyExpiryAdapter implements BlockExpiryStore + V2Coverage() +
// HasUnresolvedV2Publication() ONLY (omitting Stats, AncientDatadir,
// CanExpireV2Tail, CanAdvanceExpiredV2Range, CanTruncateTail) for R22-P1-3.
type boolOnlyReadOnlyExpiryAdapter struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *boolOnlyReadOnlyExpiryAdapter) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *boolOnlyReadOnlyExpiryAdapter) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *boolOnlyReadOnlyExpiryAdapter) Sync() error        { return s.f.Sync() }
func (s *boolOnlyReadOnlyExpiryAdapter) V2Tail() uint64     { return s.f.V2Tail() }
func (s *boolOnlyReadOnlyExpiryAdapter) V2Coverage() uint64 { return s.f.V2Coverage() }
func (s *boolOnlyReadOnlyExpiryAdapter) ExpirableV2Tail(t uint64) uint64 {
	return s.f.ExpirableV2Tail(t)
}
func (s *boolOnlyReadOnlyExpiryAdapter) Tail() (uint64, error) { return s.f.Tail() }
func (s *boolOnlyReadOnlyExpiryAdapter) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	return s.f.ExpireV2Tail(t)
}
func (s *boolOnlyReadOnlyExpiryAdapter) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}
func (s *boolOnlyReadOnlyExpiryAdapter) TruncateTail(items uint64) (uint64, error) {
	return s.f.TruncateTail(items)
}
func (s *boolOnlyReadOnlyExpiryAdapter) PruneTailFiles() (uint64, error) { return s.f.PruneTailFiles() }
func (s *boolOnlyReadOnlyExpiryAdapter) HasUnresolvedV2Publication() bool {
	return s.f.HasUnresolvedV2Publication()
}

// boolOnlyDirectV2ReadOnlyAdapter adds V2DirectAppender (advertising direct
// eligibility) while still omitting Stats/AncientDatadir/CanAdvanceExpiredV2Range
// so OnePass routes directly into checkCanAdvanceExpiredV2Range (R22-P1-3).
type boolOnlyDirectV2ReadOnlyAdapter struct {
	*boolOnlyReadOnlyExpiryAdapter
}

func (s *boolOnlyDirectV2ReadOnlyAdapter) CanAppendV2Direct(start uint64) bool { return start == 0 }
func (s *boolOnlyDirectV2ReadOnlyAdapter) V1Tail() uint64                      { return s.f.V1Tail() }
func (s *boolOnlyDirectV2ReadOnlyAdapter) MigrateV2(opts rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error) {
	return s.f.MigrateV2(opts)
}

func TestRound23_BooleanOnlyReadOnlyAdapterFailsClosedBeforeHotCleanup(t *testing.T) {
	// Exact R22-P1-3 counterexample:
	//   - Read-only Freezer wrapped in an adapter exposing BlockExpiryStore +
	//     V2Coverage() + HasUnresolvedV2Publication() ONLY (NO Stats, NO AncientDatadir,
	//     NO CanExpireV2Tail/CanAdvanceExpiredV2Range).
	//   - Both retained V2 expiry (DirectV2: false) and direct V2 expiry (DirectV2: true)
	//     MUST fail closed BEFORE mutating StageChainBlockExpiry or deleting tx-*/ti-*!
	for _, directV2 := range []bool{false, true} {
		name := "retainedV2"
		if directV2 {
			name = "directV2"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			tables := map[string]rawdbfreezer.TableConfig{
				"bodies":      {NoSnappy: false, Prunable: true},
				"tx_infos":    {NoSnappy: false, Prunable: true},
				"state_roots": {NoSnappy: true, Prunable: true},
			}
			rw, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, tables)
			if err != nil {
				t.Fatal(err)
			}
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })
			hashes := make(map[uint64]common.Hash)
			txHashes := make(map[uint64][][32]byte)
			for n := uint64(0); n <= 20; n++ {
				h, ths := plantMultiTxBlock(t, fc, n, 2)
				hashes[n] = h
				txHashes[n] = ths
			}
			fc.setSolidified(20)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
					_ = rw.Close()
					t.Fatal(err)
				}
			}
			if !directV2 {
				if _, err := rw.MigrateV2(rawdbfreezer.V2MigrationOptions{
					Tables:        []string{"bodies", "tx_infos", "state_roots"},
					SegmentBlocks: 8,
					FrameBlocks:   4,
					Online:        true,
					SourceHead:    8,
					Source: func(kind string, num uint64) ([]byte, error) {
						switch kind {
						case "bodies":
							b, _, err := fc.ReadBlockRawStrict(num)
							return b, err
						case "tx_infos":
							ti, _, err := fc.ReadTransactionInfosRawStrict(num)
							return ti, err
						default:
							return fc.ReadBlockStateRootRaw(hashes[num])
						}
					},
				}); err != nil {
					_ = rw.Close()
					t.Fatal(err)
				}
			}
			if err := rw.Close(); err != nil {
				t.Fatal(err)
			}
			ro, err := rawdbfreezer.NewFreezer(dir, "", true, 1024*1024, tables)
			if err != nil {
				t.Fatal(err)
			}
			defer ro.Close()

			baseStore := &boolOnlyReadOnlyExpiryAdapter{
				AncientReader: rawdb.NewFreezerReader(ro),
				f:             ro,
			}
			var store FreezerStore = baseStore
			if directV2 {
				store = &boolOnlyDirectV2ReadOnlyAdapter{boolOnlyReadOnlyExpiryAdapter: baseStore}
			}
			r := New(fc, store, Config{
				Enabled:           true,
				MarginBlocks:      1,
				BatchBlocks:       8,
				V2Enabled:         true,
				DirectV2:          directV2,
				V2SegmentBlocks:   8,
				V2FrameBlocks:     4,
				BlockExpiryWindow: 12, // solid=20 -> target=8
				Interval:          time.Hour,
				SyncActive:        func() bool { return false },
			})
			if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "lacks writable-state inspection capability") {
				t.Fatalf("bool-only read-only (%s) err=%v, want lacks writable-state inspection capability", name, err)
			}
			if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
				t.Fatalf("bool-only read-only (%s) mutated StageChainBlockExpiry: tail=%d has=%v err=%v", name, tail, hasStage, err)
			}
			hot := rawdb.NewChainDB(fc.db, nil)
			for n := uint64(1); n < 8; n++ {
				for _, th := range txHashes[n] {
					if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
						t.Fatalf("bool-only read-only (%s) deleted tx-* for block %d", name, n)
					}
					if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
						t.Fatalf("bool-only read-only (%s) deleted ti-* for block %d", name, n)
					}
				}
			}
		})
	}
}

func TestRound23_RewriteIdentityFalseNegativeAndCrashRestartRecovery(t *testing.T) {
	// Exact R22-P1-4 counterexamples (both directions of the old filename heuristic):
	//   (a) False negative: fail changed-payload rewrite post-rename, DELETE the
	//       superseded legacy .gtv2 file while live FD remains open, wrap in
	//       directory-only opaqueAdapterFreezerStore -> MUST STILL fail closed with
	//       ErrUnresolvedV2Publication BEFORE mutating stage or deleting tx-*/ti-*!
	//   (b) False positive / crash restart: after rewrite (with legacy .gtv2 still
	//       on disk), fresh writable NewFreezer cleans superseded legacy .gtv2, AND
	//       even if a stray legacy file exists on disk while live & disk manifests
	//       agree on -txidless.gtv2, opaqueAdapterFreezerStore retained expiry SUCCEEDS!
	t.Run("falseNegativeAfterLegacyFileUnlinkedStillFailsClosed", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0300 post-rename syncDir(v2/manifests) EACCES fault requires non-root")
		}
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 20; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		ancientDir, err := fz.AncientDatadir()
		if err != nil {
			t.Fatal(err)
		}
		manifestsDir := filepath.Join(ancientDir, "v2", "manifests")
		t.Cleanup(func() { _ = os.Chmod(manifestsDir, 0755) })
		if _, err := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("r23-fn-"), txInfo...), 0, nil
			},
			BeforePublish: func() error {
				return os.Chmod(manifestsDir, 0300)
			},
		}); err == nil {
			t.Fatal("expected RewriteV2TransactionInfos post-rename failure")
		}
		if err := os.Chmod(manifestsDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Simulate already-frozen [0,8): hot b-*/tib-* for 1..7 were already swept
		// while derived tx-*/ti-* remain for block expiry so OnePass reaches
		// expireRetainedAncient -> CheckRetainedV2ExpiryOnDisk!
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 7); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezer, 7, hashes[7]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezerStateRootPrune, 7, hashes[7]); err != nil {
			t.Fatal(err)
		}
		// Delete the superseded legacy tx_infos .gtv2 file while live fz still holds it open!
		legacyTxSeg := filepath.Join(ancientDir, "v2", "tx_infos", fmt.Sprintf("%020d-%020d.gtv2", 0, 8))
		if err := os.Remove(legacyTxSeg); err != nil {
			t.Fatalf("remove legacy tx_infos segment: %v", err)
		}

		store := &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       8,
			V2Enabled:         true,
			DirectV2:          false,
			V2SegmentBlocks:   8,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 12, // solid=20 -> target=8
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); !errors.Is(err, rawdbfreezer.ErrUnresolvedV2Publication) {
			t.Fatalf("opaqueAdapter after unlinking superseded legacy tx_infos err=%v, want ErrUnresolvedV2Publication", err)
		}
		if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
			t.Fatalf("mutated StageChainBlockExpiry: tail=%d has=%v err=%v", tail, hasStage, err)
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < 8; n++ {
			for _, th := range txHashes[n] {
				if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
					t.Fatalf("deleted tx-* for block %d", n)
				}
				if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
					t.Fatalf("deleted ti-* for block %d", n)
				}
			}
		}
	})

	t.Run("crashRestartStartupCleanupAndStrayLegacyFileNoFalsePositive", func(t *testing.T) {
		dir := t.TempDir()
		tables := map[string]rawdbfreezer.TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"tx_infos":    {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
		}
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, tables)
		if err != nil {
			t.Fatal(err)
		}
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 20; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				_ = fz.Close()
				t.Fatal(err)
			}
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			_ = fz.Close()
			t.Fatal(err)
		}
		if _, err := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("r23-fp-"), txInfo...), 0, nil
			},
		}); err != nil {
			_ = fz.Close()
			t.Fatal(err)
		}
		if err := fz.Close(); err != nil {
			t.Fatal(err)
		}
		// Plant a crash-leftover legacy tx_infos .gtv2 alongside the committed -txidless.gtv2.
		legacyTxSeg := filepath.Join(dir, "v2", "tx_infos", fmt.Sprintf("%020d-%020d.gtv2", 0, 8))
		if err := os.WriteFile(legacyTxSeg, []byte("superseded-legacy-txinfo"), 0644); err != nil {
			t.Fatal(err)
		}
		fz2, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, tables)
		if err != nil {
			t.Fatalf("reopen writable after rewrite crash leftover: %v", err)
		}
		defer fz2.Close()
		// Writable startup MUST automatically clean up the superseded legacy tx_infos file!
		if _, stErr := os.Stat(legacyTxSeg); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("writable startup failed to clean superseded legacy tx_infos file: err=%v", stErr)
		}
		// Re-plant a stray legacy file while fz2 is cleanly open on -txidless.gtv2 to
		// prove CheckRetainedV2ExpiryOnDisk uses exact live-vs-disk identity (never a
		// legacy-filename heuristic false positive)!
		if err := os.WriteFile(legacyTxSeg, []byte("stray-legacy-txinfo"), 0644); err != nil {
			t.Fatal(err)
		}
		store := &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz2), f: fz2}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       8,
			V2Enabled:         true,
			DirectV2:          false,
			V2SegmentBlocks:   8,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 12, // solid=20 -> target=8
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("opaqueAdapter retained expiry after rewrite restart err=%v, want nil", err)
		}
		if fz2.V2Tail() != 8 {
			t.Fatalf("fz2.V2Tail()=%d, want 8", fz2.V2Tail())
		}
		if snap := r.Snapshot(); snap.BlockExpiryBlocksExpired != 8 {
			t.Fatalf("BlockExpiryBlocksExpired=%d, want 8", snap.BlockExpiryBlocksExpired)
		}
		if tail, ok, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || !ok || tail != 8 {
			t.Fatalf("StageChainBlockExpiry tail=%d ok=%v err=%v, want 8/true/nil", tail, ok, err)
		}
	})
}

func TestRound23_CrashLeftoverSweepPreservesHotGenesisOverCorruptAncientGenesis(t *testing.T) {
	// Exact R22-P1-7 counterexample:
	//   - Retained direct-V2 [0,8) segment with hot rows 0..7 left as crash leftovers
	//     and NO V1 fallback.
	//   - Flip 1 byte in block 0's compressed body payload frame (preserving valid
	//     header/table/dict structure so HasAncient("bodies", 0) == true and Sync() succeeds).
	//   - With BlockExpiryWindow=0, OnePass() MUST fail closed BEFORE deleting hot
	//     genesis #0, leaving hot genesis #0 intact and readable!
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	fc.setSolidified(16)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    8,
		Source: func(kind string, num uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				b, _, err := fc.ReadBlockRawStrict(num)
				return b, err
			case "tx_infos":
				ti, _, err := fc.ReadTransactionInfosRawStrict(num)
				return ti, err
			default:
				return fc.ReadBlockStateRootRaw(hashes[num])
			}
		},
	}); err != nil {
		t.Fatal(err)
	}
	ancientDir, err := fz.AncientDatadir()
	if err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(ancientDir, "v2", "bodies", fmt.Sprintf("%020d-%020d.gtv2", 0, 8))
	segRaw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	dataOffset := binary.BigEndian.Uint64(segRaw[40:48])
	if int(dataOffset+2) >= len(segRaw) {
		t.Fatalf("unexpected dataOffset %d for len %d", dataOffset, len(segRaw))
	}
	fh, err := os.OpenFile(segPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := fh.ReadAt(b[:], int64(dataOffset+2)); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := fh.WriteAt(b[:], int64(dataOffset+2)); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	// Precondition: HasAncient("bodies", 0) still reports true while Ancient("bodies", 0) fails CRC!
	if has, err := fz.HasAncient("bodies", 0); err != nil || !has {
		t.Fatalf("precondition HasAncient(bodies, 0) = (%v, %v), want (true, nil)", has, err)
	}
	if _, err := fz.Ancient("bodies", 0); err == nil {
		t.Fatal("precondition Ancient(bodies, 0) unexpectedly succeeded after frame corruption")
	}

	r := New(fc, fz, Config{
		Enabled:           true,
		MarginBlocks:      9,
		BatchBlocks:       8,
		V2Enabled:         false,
		BlockExpiryWindow: 0,
		Interval:          time.Hour,
		SyncActive:        func() bool { return false },
	})
	if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "verify persistent ancient rows") || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("OnePass over corrupt ancient genesis err=%v, want persistent verification checksum mismatch", err)
	}
	hasGenB, hasGenTI, err := rawdb.HasHotFrozenBlockRows(fc.db, 0)
	if err != nil || !hasGenB || !hasGenTI {
		t.Fatalf("hot genesis #0 deleted over corrupt ancient genesis! hasB=%v hasTI=%v err=%v", hasGenB, hasGenTI, err)
	}
	hotOnly := rawdb.NewChainDB(fc.db, nil)
	if rawGen, ok, err := rawdb.ReadBlockRawStrict(hotOnly, 0); err != nil || !ok || len(rawGen) == 0 {
		t.Fatalf("hot genesis #0 unreadable after failed sweep: ok=%v len=%d err=%v", ok, len(rawGen), err)
	}

	// R23-P1-3 variants:
	//   (a) Warm-cache genesis corruption: Ancient("bodies", 0) succeeds from V2
	//       frame cache after on-disk corruption, yet OnePass() MUST still fail
	//       closed via uncached VerifyPersistentRange and preserve hot genesis!
	//   (b) Frame-1 corruption in two-frame [0,8) segment: genesis (frame 0) is
	//       valid, frame 1 (blocks 4..7) is corrupt -> MUST preserve hot rows 0..7!
	//   (c) Corrupt tx_infos frame -> MUST preserve hot rows 0..7!
	//   (d) Corrupt state_roots frame -> pruneFrozenStateRoots MUST preserve hot bsr-*!
	setupCorruptSweep := func(t *testing.T) (*rawdbfreezer.Freezer, *fakeChain, map[uint64]common.Hash, string) {
		t.Helper()
		fz2 := newFreezer(t)
		fc2 := newFakeChain()
		t.Cleanup(func() { _ = fc2.db.Close() })
		hs := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc2, n, 1)
			hs[n] = h
		}
		fc2.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc2.db, stage, 16, hs[16]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz2.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4, // frame 0 = [0..3], frame 1 = [4..7]
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc2.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc2.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc2.ReadBlockStateRootRaw(hs[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		dir, err := fz2.AncientDatadir()
		if err != nil {
			t.Fatal(err)
		}
		return fz2, fc2, hs, dir
	}
	flipV2FrameByte := func(t *testing.T, segPath string, frameIdx int) {
		t.Helper()
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatal(err)
		}
		// Header is 64B, each frame entry is 48B: compressedStart=[16:24], compressedLen=[24:32].
		off := 64 + frameIdx*48
		cStart := binary.BigEndian.Uint64(raw[off+16 : off+24])
		cLen := binary.BigEndian.Uint64(raw[off+24 : off+32])
		flipPos := int64(cStart + cLen/2)
		fh, err := os.OpenFile(segPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		var one [1]byte
		if _, err := fh.ReadAt(one[:], flipPos); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		one[0] ^= 0xff
		if _, err := fh.WriteAt(one[:], flipPos); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("warmCacheGenesisBodyCorruptionStillFailsClosed", func(t *testing.T) {
		fz2, fc2, _, dir := setupCorruptSweep(t)
		// Warm the V2 decoded frame cache for genesis #0 BEFORE corrupting disk!
		if cachedGen, err := fz2.Ancient("bodies", 0); err != nil || len(cachedGen) == 0 {
			t.Fatalf("warm cache read bodies[0] len=%d err=%v", len(cachedGen), err)
		}
		flipV2FrameByte(t, filepath.Join(dir, "v2", "bodies", fmt.Sprintf("%020d-%020d.gtv2", 0, 8)), 0)
		// Precondition: cached Ancient("bodies", 0) STILL succeeds from memory!
		if cachedGen, err := fz2.Ancient("bodies", 0); err != nil || len(cachedGen) == 0 {
			t.Fatalf("precondition: expected warm-cache Ancient(bodies, 0) to succeed, got len=%d err=%v", len(cachedGen), err)
		}
		r2 := New(fc2, fz2, Config{
			Enabled:           true,
			MarginBlocks:      9,
			BatchBlocks:       8,
			V2Enabled:         false,
			BlockExpiryWindow: 0,
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r2.OnePass(); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("OnePass with warm-cache corrupt genesis err=%v, want checksum mismatch", err)
		}
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc2.db, 0); err != nil || !hasB || !hasTI {
			t.Fatalf("warm-cache sweep deleted hot genesis #0: hasB=%v hasTI=%v err=%v", hasB, hasTI, err)
		}
	})

	t.Run("frameOneCorruptionInTwoFrameSegmentPreservesHotRows", func(t *testing.T) {
		fz2, fc2, _, dir := setupCorruptSweep(t)
		// Leave frame 0 (genesis #0..#3) intact; corrupt frame 1 (#4..#7)!
		flipV2FrameByte(t, filepath.Join(dir, "v2", "bodies", fmt.Sprintf("%020d-%020d.gtv2", 0, 8)), 1)
		r2 := New(fc2, fz2, Config{
			Enabled:           true,
			MarginBlocks:      9,
			BatchBlocks:       8,
			V2Enabled:         false,
			BlockExpiryWindow: 0,
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r2.OnePass(); err == nil || !strings.Contains(err.Error(), "frame 1") {
			t.Fatalf("OnePass with corrupt frame 1 err=%v, want frame 1 checksum failure", err)
		}
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc2.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite corrupt frame 1: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
	})

	t.Run("corruptTxInfosFramePreservesHotRows", func(t *testing.T) {
		fz2, fc2, _, dir := setupCorruptSweep(t)
		flipV2FrameByte(t, filepath.Join(dir, "v2", "tx_infos", fmt.Sprintf("%020d-%020d.gtv2", 0, 8)), 0)
		r2 := New(fc2, fz2, Config{
			Enabled:           true,
			MarginBlocks:      9,
			BatchBlocks:       8,
			V2Enabled:         false,
			BlockExpiryWindow: 0,
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r2.OnePass(); err == nil || !strings.Contains(err.Error(), "tx_infos") || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("OnePass with corrupt tx_infos err=%v, want tx_infos checksum mismatch", err)
		}
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc2.db, 0); err != nil || !hasB || !hasTI {
			t.Fatalf("hot genesis deleted despite corrupt tx_infos: hasB=%v hasTI=%v err=%v", hasB, hasTI, err)
		}
	})

	t.Run("corruptStateRootsFrameBlocksHotStateRootPrune", func(t *testing.T) {
		fz2, fc2, hs, dir := setupCorruptSweep(t)
		// Clear b-*/tib-* crash leftovers so OnePass reaches pruneFrozenStateRoots!
		if err := rawdb.DeleteFrozenBlockRange(fc2.db, 0, 7); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc2.db, rawdb.StageChainFreezer, 7, hs[7]); err != nil {
			t.Fatal(err)
		}
		flipV2FrameByte(t, filepath.Join(dir, "v2", "state_roots", fmt.Sprintf("%020d-%020d.gtv2", 0, 8)), 0)
		r2 := New(fc2, fz2, Config{
			Enabled:           true,
			MarginBlocks:      9,
			BatchBlocks:       8,
			V2Enabled:         false,
			BlockExpiryWindow: 0,
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r2.OnePass(); err == nil || !strings.Contains(err.Error(), "state_roots") || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("OnePass with corrupt state_roots err=%v, want state_roots checksum mismatch", err)
		}
		hotOnly2 := rawdb.NewChainDB(fc2.db, nil)
		for n := uint64(0); n < 8; n++ {
			if _, ok, err := rawdb.ReadBlockStateRootStrict(hotOnly2, hs[n]); err != nil || !ok {
				t.Fatalf("hot state root %d deleted despite corrupt ancient state_roots: ok=%v err=%v", n, ok, err)
			}
		}
	})

	t.Run("opaqueAdapterWithoutUncachedVerificationPreservesHotGenesis", func(t *testing.T) {
		fz2, fc2, _, _ := setupCorruptSweep(t)
		// Wrap behind a mandatory FreezerStore-only adapter (no VerifyPersistentRange,
		// AncientDatadir, or Stats): crash-leftover sweep cannot establish uncached
		// persistent readability, so it MUST preserve hot genesis unconditionally
		// while sweeping [1,7].
		type mandatoryOnly struct {
			FreezerStore
		}
		r2 := New(fc2, &mandatoryOnly{FreezerStore: fz2}, Config{
			Enabled:           true,
			MarginBlocks:      9,
			BatchBlocks:       8,
			V2Enabled:         false,
			BlockExpiryWindow: 0,
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r2.OnePass(); err != nil {
			t.Fatalf("OnePass on mandatory-only adapter: %v", err)
		}
		// R25-P1-3: without uncached persistent verification, ALL retained hot
		// rows [0,8) MUST be preserved (never deleted via cached reads!).
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc2.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("unverified retained hot row %d deleted on opaque adapter: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
	})
}

type failingProbeMandatoryStore struct {
	rawdb.AncientReader
	rawdb.AncientWriter
	failNum uint64
	failErr error
}

func (s *failingProbeMandatoryStore) HasAncient(kind string, number uint64) (bool, error) {
	if kind == rawdbAncientBlocks && number == s.failNum {
		return false, s.failErr
	}
	return s.AncientReader.HasAncient(kind, number)
}

func TestRound23_TailOpaqueBinarySearchPropagatesMidpointProbeError(t *testing.T) {
	// Exact R22-P2-5 counterexample:
	//   - Expired [0,8) store behind mandatory-only adapter (no Tail(), no V2Tail()).
	//   - HasAncient("bodies", 4) (binary search midpoint!) fails with errMidProbe.
	//   - OnePass() MUST propagate errMidProbe instead of consuming incomplete
	//     floor 1 and failing later with "ancient state root 1 is missing"!
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	fc.setSolidified(16)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
	}
	if err := fz.AdvanceExpiredV2Range(0, 8); err != nil {
		t.Fatal(err)
	}
	errMidProbe := errors.New("injected midpoint HasAncient probe I/O error")
	store := &failingProbeMandatoryStore{
		AncientReader: rawdb.NewFreezerReader(fz),
		AncientWriter: fz,
		failNum:       4,
		failErr:       errMidProbe,
	}
	if _, hasTail := any(store).(rawdb.AncientTailReader); hasTail {
		t.Fatal("precondition: store must not implement AncientTailReader")
	}
	r := New(fc, store, Config{
		Enabled:           true,
		MarginBlocks:      9,
		BatchBlocks:       8,
		V2Enabled:         false,
		BlockExpiryWindow: 0,
		Interval:          time.Hour,
		SyncActive:        func() bool { return false },
	})
	_, err := r.OnePass()
	if !errors.Is(err, errMidProbe) {
		t.Fatalf("OnePass with midpoint HasAncient failure err=%v, want wrapped %v", err, errMidProbe)
	}

	// §6 tightening: failed HasAncient probe at block 0 MUST preserve floor 0 and
	// label the error as "probe ancient block 0" (NOT block 1!).
	t.Run("probeFailureAtZeroPreservesFloorZeroAndLabelsBlockZero", func(t *testing.T) {
		errZero := errors.New("injected block-0 HasAncient I/O error")
		zeroStore := &failingProbeMandatoryStore{
			AncientReader: rawdb.NewFreezerReader(fz),
			AncientWriter: fz,
			failNum:       0,
			failErr:       errZero,
		}
		rZero := New(fc, zeroStore, Config{
			Enabled:           true,
			MarginBlocks:      9,
			BatchBlocks:       8,
			V2Enabled:         false,
			BlockExpiryWindow: 0,
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		floor, err := rZero.resolveBlockExpiryFloor()
		if !errors.Is(err, errZero) {
			t.Fatalf("resolveBlockExpiryFloor() err=%v, want wrapped %v", err, errZero)
		}
		if floor != 0 {
			t.Fatalf("resolveBlockExpiryFloor() floor=%d on block-0 probe error, want 0", floor)
		}
		if !strings.Contains(err.Error(), "probe ancient block 0") {
			t.Fatalf("resolveBlockExpiryFloor() err=%q, want 'probe ancient block 0'", err.Error())
		}
	})
}

type hookOnFirstDerivedDeleteKV struct {
	ethdb.KeyValueStore
	once   sync.Once
	onHook func()
}

func (db *hookOnFirstDerivedDeleteKV) trigger(key []byte) {
	if db.onHook != nil && isDerivedHotExpiryKey(key) {
		db.once.Do(db.onHook)
	}
}

func (db *hookOnFirstDerivedDeleteKV) Delete(key []byte) error {
	db.trigger(key)
	return db.KeyValueStore.Delete(key)
}

func (db *hookOnFirstDerivedDeleteKV) NewBatch() ethdb.Batch {
	return &hookOnFirstDerivedDeleteBatch{Batch: db.KeyValueStore.NewBatch(), db: db}
}

func (db *hookOnFirstDerivedDeleteKV) NewBatchWithSize(size int) ethdb.Batch {
	return &hookOnFirstDerivedDeleteBatch{Batch: db.KeyValueStore.NewBatchWithSize(size), db: db}
}

type hookOnFirstDerivedDeleteBatch struct {
	ethdb.Batch
	db         *hookOnFirstDerivedDeleteKV
	hasDerived bool
}

func (b *hookOnFirstDerivedDeleteBatch) Delete(key []byte) error {
	if isDerivedHotExpiryKey(key) {
		b.hasDerived = true
	}
	return b.Batch.Delete(key)
}

func (b *hookOnFirstDerivedDeleteBatch) DeleteRange(start, end []byte) error {
	if isDerivedHotExpiryKey(start) {
		b.hasDerived = true
	}
	return b.Batch.DeleteRange(start, end)
}

func (b *hookOnFirstDerivedDeleteBatch) Reset() {
	b.hasDerived = false
	b.Batch.Reset()
}

func (b *hookOnFirstDerivedDeleteBatch) Write() error {
	if b.hasDerived && b.db.onHook != nil {
		b.db.once.Do(b.db.onHook)
	}
	return b.Batch.Write()
}

func TestRound24_ConcurrentSameBoundsRewriteAndExpirySerializedByLease(t *testing.T) {
	// Exact R23-P2-3 counterexamples:
	//   (a) Rewrite attempted mid-expiry (between directory-only eligibility scan
	//       and raw ExpireV2Tail, injected on first derived hot delete!) MUST fail
	//       closed immediately with ErrUnresolvedV2Publication while the active
	//       expiry transaction completes cleanly!
	//   (b) Directory-only expiry attempted while a same-bounds rewrite is in flight
	//       (injected inside RewriteV2TransactionInfos.BeforePublish!) MUST fail
	//       closed immediately with ErrUnresolvedV2Publication BEFORE mutating
	//       StageChainBlockExpiry or deleting any derived hot rows!
	setupRetained := func(t *testing.T) (*rawdbfreezer.Freezer, *fakeChain, map[uint64]common.Hash, map[uint64][][32]byte) {
		t.Helper()
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 20; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 2)
			hashes[n] = h
			txHashes[n] = ths
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 1, 7); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezer, 7, hashes[7]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezerStateRootPrune, 7, hashes[7]); err != nil {
			t.Fatal(err)
		}
		return fz, fc, hashes, txHashes
	}

	t.Run("rewriteDuringActiveExpiryFailsClosedWithoutDisruptingExpiry", func(t *testing.T) {
		fz, fc, _, _ := setupRetained(t)
		var (
			rewriteHookFired bool
			rewriteErr       error
		)
		fc.db = &hookOnFirstDerivedDeleteKV{
			KeyValueStore: fc.db,
			onHook: func() {
				rewriteHookFired = true
				_, rewriteErr = fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
					Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
						return append([]byte("concurrent-rw-"), txInfo...), 0, nil
					},
				})
			},
		}
		store := &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       8,
			V2Enabled:         true,
			DirectV2:          false,
			V2SegmentBlocks:   8,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 12, // solid=20 -> target=8
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("active expiry OnePass failed: %v", err)
		}
		if !rewriteHookFired {
			t.Fatal("precondition: derived-delete hook did not fire")
		}
		if !errors.Is(rewriteErr, rawdbfreezer.ErrUnresolvedV2Publication) {
			t.Fatalf("concurrent RewriteV2TransactionInfos during expiry err=%v, want ErrUnresolvedV2Publication", rewriteErr)
		}
		if fz.V2Tail() != 8 {
			t.Fatalf("fz.V2Tail()=%d, want 8", fz.V2Tail())
		}
	})

	t.Run("expiryDuringInFlightRewriteFailsClosedBeforeStageOrHotDelete", func(t *testing.T) {
		fz, fc, _, txHashes := setupRetained(t)
		store := &opaqueAdapterFreezerStore{AncientReader: rawdb.NewFreezerReader(fz), f: fz}
		r := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       8,
			V2Enabled:         true,
			DirectV2:          false,
			V2SegmentBlocks:   8,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 12, // solid=20 -> target=8
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		var (
			expiryHookFired bool
			expiryErr       error
		)
		if _, err := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("inflight-rw-"), txInfo...), 0, nil
			},
			BeforePublish: func() error {
				expiryHookFired = true
				_, expiryErr = r.OnePass()
				return nil
			},
		}); err != nil {
			t.Fatalf("RewriteV2TransactionInfos failed: %v", err)
		}
		if !expiryHookFired {
			t.Fatal("precondition: BeforePublish hook did not fire")
		}
		if !errors.Is(expiryErr, rawdbfreezer.ErrUnresolvedV2Publication) {
			t.Fatalf("concurrent OnePass expiry during in-flight rewrite err=%v, want ErrUnresolvedV2Publication", expiryErr)
		}
		if tail, hasStage, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || hasStage || tail != 0 {
			t.Fatalf("rejected concurrent expiry mutated StageChainBlockExpiry: tail=%d has=%v err=%v", tail, hasStage, err)
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < 8; n++ {
			for _, th := range txHashes[n] {
				if num, ok, err := rawdb.ReadTransactionIndexStrict(hot, th[:]); err != nil || !ok || num != n {
					t.Fatalf("rejected concurrent expiry deleted tx-* for block %d", n)
				}
				if hasTI, err := rawdb.HasHotTransactionInfo(fc.db, th[:]); err != nil || !hasTI {
					t.Fatalf("rejected concurrent expiry deleted ti-* for block %d", n)
				}
			}
		}
	})
}

func TestRound24_DirectV2RunnerRejectsExcessiveSegmentDimensionsBeforeHashAlloc(t *testing.T) {
	// Exact R23-P2-6 + R24-P2-8(1)&(2) counterexamples:
	//   (a) V2SegmentBlocks=(1<<24)+1, V2FrameBlocks=1 -> rejected BEFORE hash alloc (0 allocs!).
	//   (b) V2SegmentBlocks=(1<<24)+1, V2FrameBlocks=64 (non-divisible + >512 MiB) -> rejected BEFORE hash alloc (0 allocs!).
	//   (c) Stage-ahead direct expiry (block_expiry.go:926) with V2SegmentBlocks=(1<<20)+64, V2FrameBlocks=64
	//       -> rejected BEFORE hash alloc (0 allocs!).
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	cases := []struct {
		name        string
		segBlocks   uint64
		frameBlocks uint32
		wantSubstr  string
	}{
		{name: "excessiveFrameCount", segBlocks: (1 << 24) + 1, frameBlocks: 1, wantSubstr: "frame count"},
		{name: "nonDivisibleHugeDirectSegment", segBlocks: (1 << 24) + 1, frameBlocks: 64, wantSubstr: "divisible"},
		{name: "divisibleOverDirectMemoryCap", segBlocks: (1 << 20) + 64, frameBlocks: 64, wantSubstr: "exceeds maximum"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := New(fc, fz, Config{
				Enabled:         true,
				MarginBlocks:    1,
				BatchBlocks:     8,
				V2Enabled:       true,
				DirectV2:        true,
				V2SegmentBlocks: tc.segBlocks,
				V2FrameBlocks:   tc.frameBlocks,
				Interval:        time.Hour,
				SyncActive:      func() bool { return false },
			})
			beforeAllocs := directV2HashSliceAllocCount.Load()
			if _, err := r.appendDirectV2SegmentWithWorkers(context.Background(), fz, 0, tc.segBlocks, false, false, 1); err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("appendDirectV2SegmentWithWorkers(%d, %d) err=%v, want %q", tc.segBlocks, tc.frameBlocks, err, tc.wantSubstr)
			}
			if got := directV2HashSliceAllocCount.Load() - beforeAllocs; got != 0 {
				t.Fatalf("appendDirectV2SegmentWithWorkers allocated hash slice (%d times) before rejecting!", got)
			}
			// Stage-ahead direct expiry path (block_expiry.go:926) must ALSO reject BEFORE hash alloc!
			beforeAllocs = directV2HashSliceAllocCount.Load()
			if _, err := r.expireDirectHotSegmentChecked(0, tc.segBlocks, true); err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("expireDirectHotSegmentChecked(0, %d) err=%v, want %q", tc.segBlocks, err, tc.wantSubstr)
			}
			if got := directV2HashSliceAllocCount.Load() - beforeAllocs; got != 0 {
				t.Fatalf("expireDirectHotSegmentChecked allocated hash slice (%d times) before rejecting!", got)
			}
		})
	}
}

func TestRound24_DirectRecoveryCorruptTxInfosPreservesHotRows(t *testing.T) {
	// End-to-end R23-P1-4 runner counterexample:
	//   - Direct V2 [0,8) interrupted at BeforeTransactionIndexPublish.
	//   - Corrupt v2/tx_infos/[0,8) compressed frame while metadata remains valid.
	//   - Retry runner OnePass() with TransactionIndexEnabled=false -> MUST fail
	//     with checksum mismatch BEFORE deleting hot b-*/tib-* rows!
	fz := newFreezer(t)
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 2)
		hashes[n] = h
	}
	fc.setSolidified(16)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
	}
	failErr := errors.New("injected direct publish interruption")
	interrupter := &interruptingDirectV2Freezer{
		freezerWriter: &freezerWriter{AncientReader: rawdb.NewFreezerReader(fz), f: fz},
		err:           failErr,
	}
	r1 := New(fc, interrupter, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             8,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: true,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if _, err := r1.OnePass(); !errors.Is(err, failErr) {
		t.Fatalf("Pass 1 err=%v, want %v", err, failErr)
	}
	ancientDir, err := fz.AncientDatadir()
	if err != nil {
		t.Fatal(err)
	}
	txSegPath := filepath.Join(ancientDir, "v2", "tx_infos", fmt.Sprintf("%020d-%020d.gtv2", 0, 8))
	raw, err := os.ReadFile(txSegPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(txSegPath, raw, 0644); err != nil {
		t.Fatal(err)
	}
	r2 := New(fc, &freezerWriter{AncientReader: rawdb.NewFreezerReader(fz), f: fz}, Config{
		Enabled:                 true,
		MarginBlocks:            1,
		BatchBlocks:             8,
		V2Enabled:               true,
		DirectV2:                true,
		V2SegmentBlocks:         8,
		V2FrameBlocks:           4,
		TransactionIndexEnabled: false,
		Interval:                time.Hour,
		SyncActive:              func() bool { return false },
	})
	if _, err := r2.OnePass(); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("Pass 2 direct recovery over corrupt tx_infos err=%v, want checksum mismatch", err)
	}
	for n := uint64(0); n < 8; n++ {
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
			t.Fatalf("hot row %d deleted despite corrupt recovered tx_infos: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
		}
	}
}

func flipV2FrameByteAt(t *testing.T, segPath string, frameIdx int) {
	t.Helper()
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	entryOff := 64 + frameIdx*48
	compStart := binary.BigEndian.Uint64(raw[entryOff+16 : entryOff+24])
	compLen := binary.BigEndian.Uint64(raw[entryOff+24 : entryOff+32])
	raw[compStart+compLen-1] ^= 0xff
	if err := os.WriteFile(segPath, raw, 0644); err != nil {
		t.Fatal(err)
	}
}

type underlyingBatchFailKV struct {
	ethdb.KeyValueStore
	writeErr    error
	writeCalled atomic.Bool
}

func (db *underlyingBatchFailKV) NewBatch() ethdb.Batch {
	return &underlyingFailingBatch{Batch: db.KeyValueStore.NewBatch(), parent: db}
}

func (db *underlyingBatchFailKV) NewBatchWithSize(size int) ethdb.Batch {
	return &underlyingFailingBatch{Batch: db.KeyValueStore.NewBatchWithSize(size), parent: db}
}

type underlyingFailingBatch struct {
	ethdb.Batch
	parent *underlyingBatchFailKV
}

func (b *underlyingFailingBatch) Write() error {
	b.parent.writeCalled.Store(true)
	return b.parent.writeErr
}

type missingRowMandatoryAdapter struct {
	FreezerStore
	missingBlock uint64
}

func (a *missingRowMandatoryAdapter) Ancient(kind string, number uint64) ([]byte, error) {
	if kind == rawdbAncientBlocks && number == a.missingBlock {
		return nil, rawdbfreezer.ErrOutOfBounds
	}
	return a.FreezerStore.Ancient(kind, number)
}

type dirOnlyReadOnlyAdapter struct {
	FreezerStore
	dir string
}

func (a *dirOnlyReadOnlyAdapter) AncientDatadir() (string, error) {
	return a.dir, nil
}

func TestRound25_PersistentVerificationEndToEndGaps(t *testing.T) {
	// End-to-end runner regressions for R24-P1-1, R24-P1-2(A/B/C), R24-P1-3,
	// R24-P2-6 (trailing leftover skip), and R24-P2-9 (bounded state_roots verify).
	seedDirectV2 := func(t *testing.T, segBlocks uint64, frameBlocks uint32) (*rawdbfreezer.Freezer, *fakeChain, map[uint64]common.Hash, string) {
		t.Helper()
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = fz.Close() })
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= segBlocks+8; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		fc.setSolidified(int64(segBlocks + 8))
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, segBlocks+8, hashes[segBlocks+8]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: segBlocks,
			FrameBlocks:   frameBlocks,
			Online:        true,
			SourceHead:    segBlocks,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		return fz, fc, hashes, dir
	}

	t.Run("R24_P1_1_deletedManifestBlocksCrashLeftoverSweep", func(t *testing.T) {
		fz, fc, _, dir := seedDirectV2(t, 8, 4)
		// Remove [0,8) manifest while segment files remain intact.
		manifestPath := filepath.Join(dir, "v2", "manifests", fmt.Sprintf("%020d-%020d.json", 0, 8))
		if err := os.Remove(manifestPath); err != nil {
			t.Fatal(err)
		}
		r := New(fc, fz, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("OnePass with deleted [0,8) manifest err=%v, want os.ErrNotExist", err)
		}
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite deleted V2 manifest: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
	})

	t.Run("R24_P1_2A_readOnlyV1DirAdapterDoesNotBypassV1Verification", func(t *testing.T) {
		dir := t.TempDir()
		fzW, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		fc.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fzW.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = fzW.Close()
			t.Fatal(err)
		}
		if err := fzW.Sync(); err != nil {
			_ = fzW.Close()
			t.Fatal(err)
		}
		if err := fzW.Close(); err != nil {
			t.Fatal(err)
		}
		// Corrupt V1 bodies.0000.cdat with invalid Snappy framing bytes on disk, then
		// open READ-ONLY behind a directory-only adapter (no live writable *Freezer!).
		cdatPath := filepath.Join(dir, "bodies.0000.cdat")
		rawCdat, err := os.ReadFile(cdatPath)
		if err != nil {
			t.Fatal(err)
		}
		for i := range rawCdat {
			rawCdat[i] = 0xff
		}
		if err := os.WriteFile(cdatPath, rawCdat, 0644); err != nil {
			t.Fatal(err)
		}
		fzRO, err := rawdbfreezer.NewFreezer(dir, "", true, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		defer fzRO.Close()
		adapter := &dirOnlyReadOnlyAdapter{
			FreezerStore: struct {
				rawdb.AncientReader
				rawdb.AncientWriter
			}{
				AncientReader: rawdb.NewFreezerReader(fzRO),
				AncientWriter: fzRO,
			},
			dir: dir,
		}
		r := New(fc, adapter, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil {
			t.Fatal("OnePass succeeded over corrupt V1 body behind read-only directory adapter!")
		}
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite corrupt read-only V1 body: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
	})

	t.Run("R24_P1_2B_mandatoryOnlyAdapterFailsClosedOnMissingRetainedRow", func(t *testing.T) {
		fz, fc, _, _ := seedDirectV2(t, 8, 4)
		mandatoryOnly := struct {
			rawdb.AncientReader
			rawdb.AncientWriter
		}{
			AncientReader: rawdb.NewFreezerReader(fz),
			AncientWriter: fz,
		}
		adapter := &missingRowMandatoryAdapter{
			FreezerStore: mandatoryOnly,
			missingBlock: 5,
		}
		r := New(fc, adapter, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); !errors.Is(err, rawdbfreezer.ErrOutOfBounds) {
			t.Fatalf("OnePass on mandatory-only adapter missing retained block 5 err=%v, want ErrOutOfBounds", err)
		}
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite missing retained block 5: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
	})

	t.Run("R24_P1_2C_mandatoryOnlyAdapterPreservesHotGenesisStateRoot", func(t *testing.T) {
		fz, fc, hashes, _ := seedDirectV2(t, 8, 4)
		// Warm genesis state_roots in V2 cache, clear hot b-*/tib-* so OnePass reaches pruneFrozenStateRoots.
		if _, err := fz.Ancient("state_roots", 0); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 7); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezer, 7, hashes[7]); err != nil {
			t.Fatal(err)
		}
		mandatoryOnly := struct {
			rawdb.AncientReader
			rawdb.AncientWriter
		}{
			AncientReader: rawdb.NewFreezerReader(fz),
			AncientWriter: fz,
		}
		r := New(fc, mandatoryOnly, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass on mandatory-only adapter: %v", err)
		}
		hotOnly := rawdb.NewChainDB(fc.db, nil)
		// R25-P1-3: without uncached persistent verification, ALL retained hot
		// bsr-* rows [0,8) MUST be preserved (never deleted via cached reads!).
		for n := uint64(0); n < 8; n++ {
			if _, ok, err := rawdb.ReadBlockStateRootStrict(hotOnly, hashes[n]); err != nil || !ok {
				t.Fatalf("unverified hot bsr-* %d deleted on mandatory-only adapter: ok=%v err=%v", n, ok, err)
			}
		}
	})

	t.Run("R24_P1_3_unlinkedV1IndexAndMalformedStateRootsBlockPrune", func(t *testing.T) {
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		defer fz.Close()
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		fc.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		// Unlink bodies.cidx while open FD remains readable and syncable!
		if err := os.Remove(filepath.Join(dir, "bodies.cidx")); err != nil {
			t.Fatal(err)
		}
		r := New(fc, fz, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("OnePass with unlinked bodies.cidx err=%v, want os.ErrNotExist", err)
		}
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite unlinked bodies.cidx: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
	})

	t.Run("R24_P2_6_trailingCrashLeftoverSkipsAlreadySweptPrefix", func(t *testing.T) {
		fz, fc, hashes, dir := seedDirectV2(t, 16, 4) // 4 frames: [0..3], [4..7], [8..11], [12..15]
		// Already-swept [0..11] in hot Pebble; only trailing [12..15] survived crash!
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 11); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezer, 11, hashes[11]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezerStateRootPrune, 15, hashes[15]); err != nil {
			t.Fatal(err)
		}
		// Corrupt frame 0 ([0..3]) in bodies: if sweep tried to re-verify already-swept
		// [0..11], it would fail on frame 0; narrowing via FirstHotFrozenBlockInRange
		// checks ONLY trailing [12..15] (frame 3)!
		flipV2FrameByteAt(t, filepath.Join(dir, "v2", "bodies", fmt.Sprintf("%020d-%020d.gtv2", 0, 16)), 0)
		r := New(fc, fz, Config{
			Enabled:      true,
			MarginBlocks: 17,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass with trailing crash leftover [12..15] re-verified already-swept frame 0: %v", err)
		}
		for n := uint64(12); n < 16; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || hasB || hasTI {
				t.Fatalf("trailing leftover %d not swept: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
			}
		}
	})

	t.Run("R24_P2_9_smallBatchStateRootPruneVerifiesOnlyIntersectingFrame", func(t *testing.T) {
		fz, fc, hashes, dir := seedDirectV2(t, 16, 4) // 4 frames in state_roots
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 15); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezer, 15, hashes[15]); err != nil {
			t.Fatal(err)
		}
		// Corrupt frame 3 ([12..15]) of state_roots. Pruning BatchBlocks=1 at block 0
		// must verify ONLY frame 0 (NOT frame 3!) and succeed for block 0, while
		// pruning block 12 MUST fail closed on frame 3!
		flipV2FrameByteAt(t, filepath.Join(dir, "v2", "state_roots", fmt.Sprintf("%020d-%020d.gtv2", 0, 16)), 3)
		r := New(fc, fz, Config{
			Enabled:      true,
			MarginBlocks: 17,
			BatchBlocks:  1,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass BatchBlocks=1 at block 0 touched unrelated frame 3: %v", err)
		}
		hotOnly := rawdb.NewChainDB(fc.db, nil)
		if _, ok, err := rawdb.ReadBlockStateRootStrict(hotOnly, hashes[0]); err != nil || ok {
			t.Fatalf("block 0 state root not pruned: ok=%v err=%v", ok, err)
		}
		// Advance cursor to 11 so next BatchBlocks=1 batch targets block 12 (corrupt frame 3).
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezerStateRootPrune, 11, hashes[11]); err != nil {
			t.Fatal(err)
		}
		if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("OnePass BatchBlocks=1 at corrupt block 12 err=%v, want checksum mismatch", err)
		}
		if _, ok, err := rawdb.ReadBlockStateRootStrict(hotOnly, hashes[12]); err != nil || !ok {
			t.Fatalf("corrupt block 12 hot state root was deleted! ok=%v err=%v", ok, err)
		}
	})
}

type checkerWithStatsOnlyAdapter struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (a *checkerWithStatsOnlyAdapter) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return a.f.ModifyAncients(fn)
}
func (a *checkerWithStatsOnlyAdapter) TruncateHead(items uint64) (uint64, error) {
	return a.f.TruncateHead(items)
}
func (a *checkerWithStatsOnlyAdapter) Sync() error           { return a.f.Sync() }
func (a *checkerWithStatsOnlyAdapter) Tail() (uint64, error) { return a.f.Tail() }
func (a *checkerWithStatsOnlyAdapter) V2Tail() uint64        { return a.f.V2Tail() }
func (a *checkerWithStatsOnlyAdapter) V2Coverage() uint64    { return a.f.V2Coverage() }
func (a *checkerWithStatsOnlyAdapter) ExpirableV2Tail(targetTail uint64) uint64 {
	return a.f.ExpirableV2Tail(targetTail)
}
func (a *checkerWithStatsOnlyAdapter) ExpireV2Tail(targetTail uint64) (uint64, uint64, int, error) {
	return a.f.ExpireV2Tail(targetTail)
}
func (a *checkerWithStatsOnlyAdapter) AdvanceExpiredV2Range(from, to uint64) error {
	return a.f.AdvanceExpiredV2Range(from, to)
}
func (a *checkerWithStatsOnlyAdapter) TruncateTail(items uint64) (uint64, error) {
	return a.f.TruncateTail(items)
}
func (a *checkerWithStatsOnlyAdapter) PruneTailFiles() (uint64, error) {
	return a.f.PruneTailFiles()
}
func (a *checkerWithStatsOnlyAdapter) CanExpireV2Tail(targetTail uint64) error {
	return a.f.CanExpireV2Tail(targetTail)
}
func (a *checkerWithStatsOnlyAdapter) Stats() (rawdbfreezer.Stats, error) {
	return a.f.Stats()
}

type checkerNoFenceAdapter struct {
	*checkerWithStatsOnlyAdapter
	dirErr       error
	emptyDatadir bool
}

func (a *checkerNoFenceAdapter) Stats() (rawdbfreezer.Stats, error) {
	st, err := a.f.Stats()
	if err != nil {
		return st, err
	}
	if a.emptyDatadir {
		st.Datadir = ""
	}
	return st, nil
}

type checkerDirErrAdapter struct {
	*checkerWithStatsOnlyAdapter
	dirErr error
}

func (a *checkerDirErrAdapter) AncientDatadir() (string, error) {
	return "", a.dirErr
}

type panickingExpiryAdapter struct {
	*checkerWithStatsOnlyAdapter
	panicMsg string
}

func (a *panickingExpiryAdapter) CanExpireV2Tail(targetTail uint64) error {
	panic(a.panicMsg)
}

func TestRound25_PublicationFenceCompletenessPanicAndRaceStress(t *testing.T) {
	// Exact R24-P2-4 regressions:
	//   (A) Checker+Stats adapter (no AcquireV2ExpiryLease, no AncientDatadir)
	//       acquires REAL lease via Stats.Datadir; empty datadir fails closed;
	//       AncientDatadir error is propagated (not suppressed).
	//   (B) V1 TruncateTail expiry holds publication fence across hot deletion so
	//       concurrent online MigrateV2([0,8), KeepV1=true) is rejected!
	//   (C) Recovered panic after lease acquisition releases lease immediately so
	//       subsequent rewrites/migrations are NOT permanently blocked!
	//   (D) Multi-goroutine -race stress test across AcquireV2ExpiryLease +
	//       RewriteV2TransactionInfos + MigrateV2!
	t.Run("checkerWithStatsAcquiresRealLeaseAndEmptyOrErrFailsClosed", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		baseAdapter := &checkerWithStatsOnlyAdapter{
			AncientReader: rawdb.NewFreezerReader(fz),
			f:             fz,
		}
		// (1) Checker+Stats acquires REAL lease via Stats.Datadir, blocking rewrite!
		r := New(fc, baseAdapter, Config{Enabled: true, BlockExpiryWindow: 4})
		release, err := r.checkCanExpireV2TailWithLease(8)
		if err != nil {
			t.Fatalf("checkCanExpireV2TailWithLease on checker+Stats: %v", err)
		}
		if _, rwErr := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); !errors.Is(rwErr, rawdbfreezer.ErrUnresolvedV2Publication) {
			release()
			t.Fatalf("rewrite during checker+Stats lease err=%v, want ErrUnresolvedV2Publication", rwErr)
		}
		release()

		// (2) Empty Stats.Datadir (no lease path) MUST fail closed (no no-op lease!).
		rEmpty := New(fc, &checkerNoFenceAdapter{checkerWithStatsOnlyAdapter: baseAdapter, emptyDatadir: true}, Config{Enabled: true, BlockExpiryWindow: 4})
		if rel, err := rEmpty.checkCanExpireV2TailWithLease(8); err == nil {
			rel()
			t.Fatal("checker with empty Stats.Datadir unexpectedly received a no-op lease!")
		}

		// (3) AncientDatadir() returning error MUST be propagated!
		wantDirErr := errors.New("injected datadir resolution error")
		rDirErr := New(fc, &checkerDirErrAdapter{checkerWithStatsOnlyAdapter: baseAdapter, dirErr: wantDirErr}, Config{Enabled: true, BlockExpiryWindow: 4})
		if rel, err := rDirErr.checkCanExpireV2TailWithLease(8); !errors.Is(err, wantDirErr) {
			if rel != nil {
				rel()
			}
			t.Fatalf("checker with AncientDatadir error returned err=%v, want %v", err, wantDirErr)
		}
	})

	t.Run("v1TailExpiryHoldsPublicationFenceAgainstConcurrentOnlineMigrateV2", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		rawMem := fc.db
		t.Cleanup(func() { _ = rawMem.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 20; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteFrozenBlockRange(rawMem, 0, 15); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(20)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex, rawdb.StageChainFreezer, rawdb.StageChainFreezerStateRootPrune} {
			target := uint64(20)
			if stage == rawdb.StageChainFreezer || stage == rawdb.StageChainFreezerStateRootPrune {
				target = 15
			}
			if err := rawdb.WriteStageProgressWithHash(rawMem, stage, target, hashes[target]); err != nil {
				t.Fatal(err)
			}
		}
		var migrateErr error
		var migrateAttempted atomic.Bool
		fc.db = &hookOnFirstDerivedDeleteKV{
			KeyValueStore: rawMem,
			onHook: func() {
				if migrateAttempted.CompareAndSwap(false, true) {
					_, migrateErr = fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
						Tables:        []string{"bodies", "tx_infos", "state_roots"},
						SegmentBlocks: 8,
						FrameBlocks:   4,
						MaxSegments:   1,
						Online:        true,
						KeepV1:        true,
					})
				}
			},
		}
		r := New(fc, fz, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         false,
			BlockExpiryWindow: 8, // solid=20 -> V1 TruncateTail(12)
			Interval:          time.Hour,
			SyncActive:        func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("V1 OnePass() failed despite fence: %v", err)
		}
		if !migrateAttempted.Load() {
			t.Fatal("expected concurrent MigrateV2 hook to run during V1 derived hot deletion")
		}
		if !errors.Is(migrateErr, rawdbfreezer.ErrUnresolvedV2Publication) {
			t.Fatalf("concurrent MigrateV2 during V1 tail expiry err=%v, want ErrUnresolvedV2Publication", migrateErr)
		}
		if tail, err := fz.Tail(); err != nil || tail != 12 {
			t.Fatalf("V1 Tail()=%d err=%v, want 12/nil", tail, err)
		}
	})

	t.Run("recoveredPanicReleasesLeaseWithoutPermanentLeak", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		adapter := &panickingExpiryAdapter{
			checkerWithStatsOnlyAdapter: &checkerWithStatsOnlyAdapter{
				AncientReader: rawdb.NewFreezerReader(fz),
				f:             fz,
			},
			panicMsg: "simulated adapter panic after lease acquire",
		}
		r := New(fc, adapter, Config{Enabled: true, BlockExpiryWindow: 4})
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _ = r.checkCanExpireV2TailWithLease(8)
		}()
		if recovered != adapter.panicMsg {
			t.Fatalf("recovered=%v, want %q", recovered, adapter.panicMsg)
		}
		// Lease MUST have been released by deferred cleanup so rewrite succeeds cleanly!
		if _, err := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err != nil {
			t.Fatalf("RewriteV2TransactionInfos permanently blocked after recovered panic (leaked lease!): %v", err)
		}
	})

	t.Run("multiGoroutinePublicationFenceRaceStress", func(t *testing.T) {
		fz := newFreezer(t)
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 32; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 32; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, sr); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var leaseHits, migrateOK, migrateBlocked atomic.Int32

		// Deterministic barrier overlap (§5/§6 tightening): guarantee at least
		// one blocked publication while an expiry lease is held, followed by a
		// successful publication once released.
		leaseHeld := make(chan struct{})
		releaseLease := make(chan struct{})
		leaseDone := make(chan struct{})
		go func() {
			defer close(leaseDone)
			rel, lErr := fz.AcquireV2ExpiryLease()
			if lErr != nil {
				return
			}
			leaseHits.Add(1)
			close(leaseHeld)
			<-releaseLease
			rel()
		}()
		<-leaseHeld
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); !errors.Is(err, rawdbfreezer.ErrUnresolvedV2Publication) {
			close(releaseLease)
			<-leaseDone
			t.Fatalf("MigrateV2 while lease held err=%v, want ErrUnresolvedV2Publication", err)
		}
		migrateBlocked.Add(1)
		close(releaseLease)
		<-leaseDone
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("MigrateV2 after deterministic lease release: %v", err)
		}
		migrateOK.Add(1)

		// Concurrent multi-goroutine lease vs migration stress.
		stop := make(chan struct{})
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					rel, err := fz.AcquireV2ExpiryLease()
					if err == nil {
						leaseHits.Add(1)
						runtime.Gosched()
						rel()
					}
				}
			}()
		}
		for seg := 0; seg < 2; seg++ {
			for tries := 0; tries < 50; tries++ {
				_, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
					Tables:        []string{"bodies", "tx_infos", "state_roots"},
					SegmentBlocks: 8,
					FrameBlocks:   4,
					MaxSegments:   1,
					Online:        true,
					KeepV1:        true,
				})
				if err == nil {
					migrateOK.Add(1)
					break
				}
				if errors.Is(err, rawdbfreezer.ErrUnresolvedV2Publication) {
					migrateBlocked.Add(1)
					runtime.Gosched()
					continue
				}
				close(stop)
				wg.Wait()
				t.Fatalf("unexpected MigrateV2 error under concurrent lease stress: %v", err)
			}
		}
		close(stop)
		wg.Wait()
		if leaseHits.Load() < 2 {
			t.Fatalf("expected concurrent expiry lease acquisitions >= 2, got %d", leaseHits.Load())
		}
		if migrateBlocked.Load() == 0 {
			t.Fatal("expected at least one blocked MigrateV2 under expiry lease")
		}
		if migrateOK.Load() == 0 {
			t.Fatal("expected at least one successful MigrateV2")
		}
		// After draining all lease goroutines, finish migrating remaining
		// segments AND execute a real RewriteV2TransactionInfos (§5/§6 tightening).
		rel, err := fz.AcquireV2ExpiryLease()
		if err != nil {
			t.Fatalf("post-stress AcquireV2ExpiryLease: %v", err)
		}
		rel()
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("post-stress final MigrateV2: %v", err)
		}
		if cov := fz.V2Coverage(); cov != 32 {
			t.Fatalf("post-stress V2Coverage=%d, want 32", cov)
		}
		rwRes, err := fz.RewriteV2TransactionInfos(rawdbfreezer.V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("stress-rw-"), txInfo...), 0, nil
			},
		})
		if err != nil {
			t.Fatalf("post-stress RewriteV2TransactionInfos: %v", err)
		}
		if rwRes.RewrittenSegments != 4 {
			t.Fatalf("post-stress RewrittenSegments=%d, want 4", rwRes.RewrittenSegments)
		}
	})
}

// prodMethodSetFreezerAdapter mirrors the exact method set exposed by
// cmd/gtron/freezer_adapter.go (NO CanTruncateTail, NO Stats, NO
// VerifyPersistentRange, NO AcquireV2ExpiryLease, NO HasUnresolvedV2Publication)
// so R25-P2-4 verifies production V1-only expiry compatibility directly.
type prodMethodSetFreezerAdapter struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *prodMethodSetFreezerAdapter) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *prodMethodSetFreezerAdapter) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *prodMethodSetFreezerAdapter) Sync() error        { return s.f.Sync() }
func (s *prodMethodSetFreezerAdapter) V2Coverage() uint64 { return s.f.V2Coverage() }
func (s *prodMethodSetFreezerAdapter) V2Tail() uint64     { return s.f.V2Tail() }
func (s *prodMethodSetFreezerAdapter) ExpirableV2Tail(t uint64) uint64 {
	return s.f.ExpirableV2Tail(t)
}
func (s *prodMethodSetFreezerAdapter) Tail() (uint64, error) { return s.f.Tail() }
func (s *prodMethodSetFreezerAdapter) ExpireV2Tail(t uint64) (uint64, uint64, int, error) {
	return s.f.ExpireV2Tail(t)
}
func (s *prodMethodSetFreezerAdapter) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}
func (s *prodMethodSetFreezerAdapter) TruncateTail(items uint64) (uint64, error) {
	return s.f.TruncateTail(items)
}
func (s *prodMethodSetFreezerAdapter) PruneTailFiles() (uint64, error) {
	return s.f.PruneTailFiles()
}
func (s *prodMethodSetFreezerAdapter) CanAppendV2Direct(start uint64) bool {
	return s.f.CanAppendV2Direct(start)
}
func (s *prodMethodSetFreezerAdapter) V1Tail() uint64 { return s.f.V1Tail() }
func (s *prodMethodSetFreezerAdapter) MigrateV2(opts rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error) {
	return s.f.MigrateV2(opts)
}
func (s *prodMethodSetFreezerAdapter) AncientDatadir() (string, error) {
	return s.f.AncientDatadir()
}

func TestRound26_R25_P1_1_V1ShortenedSiblingIndexBlocksSweepAndPreservesHotAcrossRestart(t *testing.T) {
	// Exact R25-P1-1 counterexample:
	//   1. Create and sync 8 V1 rows in bodies/tx_infos/state_roots, keeping hot duplicates.
	//   2. Truncate open state_roots.ridx in place to 30 bytes (sentinel + 4 entries).
	//   3. OnePass() MUST fail closed (neither persisting shortened flushOffset nor deleting hot rows).
	//   4. Reopen freezer writable (common head repairs to 4): hot copies [4,8) survive intact!
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	fc.setSolidified(16)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		for n := uint64(0); n < 8; n++ {
			b, _, _ := fc.ReadBlockRawStrict(n)
			ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
			sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
			if err := op.AppendRaw("bodies", n, b); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, ti); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, sr); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	if err := fz.Sync(); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	// Truncate open state_roots.ridx in place to 30 bytes (sentinel + 4 entries).
	if err := os.Truncate(filepath.Join(dir, "state_roots.ridx"), 30); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	r := New(fc, fz, Config{
		Enabled:      true,
		MarginBlocks: 9,
		BatchBlocks:  8,
		Interval:     time.Hour,
		SyncActive:   func() bool { return false },
	})
	if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "state_roots") {
		_ = fz.Close()
		t.Fatalf("OnePass with truncated state_roots.ridx err=%v, want state_roots truncation failure", err)
	}
	// Every hot row [0,8) MUST survive.
	for n := uint64(0); n < 8; n++ {
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
			_ = fz.Close()
			t.Fatalf("hot row %d deleted despite truncated state_roots.ridx: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
		}
	}
	// Close (expected to fail sync on truncated state_roots.ridx) and reopen writable.
	_ = fz.Close()
	reopened, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatalf("writable reopen after truncated state_roots.ridx: %v", err)
	}
	defer reopened.Close()
	if gotHead, err := reopened.Ancients(); err != nil || gotHead != 4 {
		t.Fatalf("reopened common head=%d err=%v, want 4/nil", gotHead, err)
	}
	// Because hot [4,8) were preserved, combined ChainDB reads [0,8) cleanly with ZERO data loss!
	chainDB := rawdb.NewChainDB(fc.db, rawdb.NewFreezerReader(reopened))
	for n := uint64(0); n < 8; n++ {
		if rawB, ok, err := rawdb.ReadBlockRawStrict(chainDB, n); err != nil || !ok || len(rawB) == 0 {
			t.Fatalf("block %d lost after writable restart repair! ok=%v len=%d err=%v", n, ok, len(rawB), err)
		}
	}
}

func TestRound26_R25_P1_2_V2PrecedingManifestAndUnselectedSiblingFailClosed(t *testing.T) {
	seedTwoSegV2 := func(t *testing.T) (*rawdbfreezer.Freezer, *fakeChain, map[uint64]common.Hash, string) {
		t.Helper()
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = fz.Close() })
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		for n := uint64(0); n <= 24; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
		}
		fc.setSolidified(24)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 24, hashes[24]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   2,
			Online:        true,
			SourceHead:    16,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					return fc.ReadBlockStateRootRaw(hashes[num])
				}
			},
		}); err != nil {
			t.Fatal(err)
		}
		return fz, fc, hashes, dir
	}

	t.Run("deletedPrecedingManifestBlocksLaterSweep", func(t *testing.T) {
		fz, fc, _, dir := seedTwoSegV2(t)
		// Clear hot rows for [0,8) so FirstHotFrozenBlockInRange narrows sweep to [8,16).
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 7); err != nil {
			t.Fatal(err)
		}
		// Remove preceding [0,8) manifest while freezer stays open.
		m0 := filepath.Join(dir, "v2", "manifests", "00000000000000000000-00000000000000000008.json")
		if err := os.Remove(m0); err != nil {
			t.Fatal(err)
		}
		r := New(fc, fz, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("OnePass with deleted preceding [0,8) manifest err=%v, want os.ErrNotExist", err)
		}
		for n := uint64(8); n < 16; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite missing preceding [0,8) manifest!", n)
			}
		}
	})

	t.Run("deletedUnselectedStateRootsSegmentBlocksBodySweep", func(t *testing.T) {
		fz, fc, _, dir := seedTwoSegV2(t)
		srSeg := filepath.Join(dir, "v2", "state_roots", "00000000000000000000-00000000000000000008.gtv2")
		if err := os.Remove(srSeg); err != nil {
			t.Fatal(err)
		}
		r := New(fc, fz, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("OnePass with deleted unselected state_roots segment err=%v, want os.ErrNotExist", err)
		}
		for n := uint64(0); n < 8; n++ {
			if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
				t.Fatalf("hot row %d deleted despite missing unselected state_roots segment!", n)
			}
		}
	})
}

func TestRound26_R25_P1_3_WarmCacheLaterFrameCorruptionAllThreeTablesPreservesHot(t *testing.T) {
	// Exact R25-P1-3 counterexample across ALL THREE tables (bodies, tx_infos, state_roots):
	// Warm frame 1 (containing block 5) in V2 cache, corrupt its on-disk payload,
	// run OnePass() behind mandatory-only adapter -> hot duplicates MUST be preserved!
	for _, table := range []string{"bodies", "tx_infos", "state_roots"} {
		table := table
		t.Run(table, func(t *testing.T) {
			dir := t.TempDir()
			fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
			if err != nil {
				t.Fatal(err)
			}
			defer fz.Close()
			fc := newFakeChain()
			t.Cleanup(func() { _ = fc.db.Close() })
			hashes := make(map[uint64]common.Hash)
			for n := uint64(0); n <= 16; n++ {
				h, _ := plantMultiTxBlock(t, fc, n, 1)
				hashes[n] = h
			}
			fc.setSolidified(16)
			for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
				if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 8,
				FrameBlocks:   4, // frame 0: [0..3], frame 1: [4..7]
				Online:        true,
				SourceHead:    8,
				Source: func(kind string, num uint64) ([]byte, error) {
					switch kind {
					case "bodies":
						b, _, err := fc.ReadBlockRawStrict(num)
						return b, err
					case "tx_infos":
						ti, _, err := fc.ReadTransactionInfosRawStrict(num)
						return ti, err
					default:
						return fc.ReadBlockStateRootRaw(hashes[num])
					}
				},
			}); err != nil {
				t.Fatal(err)
			}
			// Warm BOTH frames in V2 cache for every table.
			for _, k := range []string{"bodies", "tx_infos", "state_roots"} {
				if _, err := fz.Ancient(k, 0); err != nil {
					t.Fatal(err)
				}
				if _, err := fz.Ancient(k, 5); err != nil {
					t.Fatal(err)
				}
			}
			// Corrupt the trailing bytes (frame 1 payload) of the target table on disk.
			segPath := filepath.Join(dir, "v2", table, "00000000000000000000-00000000000000000008.gtv2")
			raw, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatal(err)
			}
			raw[len(raw)-1] ^= 0xff
			fHandle, err := os.OpenFile(segPath, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fHandle.WriteAt(raw[len(raw)-1:], int64(len(raw)-1)); err != nil {
				_ = fHandle.Close()
				t.Fatal(err)
			}
			_ = fHandle.Close()

			if table == "state_roots" {
				// Advance ChainFreezer stage & clear hot b-*/tib-* so OnePass enters pruneFrozenStateRoots.
				if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 7); err != nil {
					t.Fatal(err)
				}
				if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezer, 7, hashes[7]); err != nil {
					t.Fatal(err)
				}
			}

			mandatoryOnly := struct {
				rawdb.AncientReader
				rawdb.AncientWriter
			}{
				AncientReader: rawdb.NewFreezerReader(fz),
				AncientWriter: fz,
			}
			r := New(fc, mandatoryOnly, Config{
				Enabled:      true,
				MarginBlocks: 9,
				BatchBlocks:  8,
				Interval:     time.Hour,
				SyncActive:   func() bool { return false },
			})
			if _, err := r.OnePass(); err != nil {
				t.Fatalf("OnePass on mandatory-only warm-cache %s fixture: %v", table, err)
			}
			if table == "state_roots" {
				for n := uint64(0); n < 8; n++ {
					if _, ok, err := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[n]); err != nil || !ok {
						t.Fatalf("hot bsr-* %d deleted despite warm-cache corrupt state_roots frame 1! ok=%v err=%v", n, ok, err)
					}
				}
			} else {
				for n := uint64(0); n < 8; n++ {
					if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
						t.Fatalf("hot row %d deleted despite warm-cache corrupt %s frame 1! hasB=%v hasTI=%v err=%v", n, table, hasB, hasTI, err)
					}
				}
			}
		})
	}
}

func TestRound26_R25_P1_4_CorruptExpiryStageMarkerFailsClosedBeforeExemption(t *testing.T) {
	// Exact R25-P1-4 counterexample:
	// Mandatory-only adapter missing block 5 + corrupt hash-mismatched
	// StageChainBlockExpiry at 6 with BlockExpiryWindow == 0 -> MUST fail closed
	// and preserve ALL hot rows [0,8) (never exempting missing block 5!).
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	fc.setSolidified(16)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    8,
		Source: func(kind string, num uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				b, _, err := fc.ReadBlockRawStrict(num)
				return b, err
			case "tx_infos":
				ti, _, err := fc.ReadTransactionInfosRawStrict(num)
				return ti, err
			default:
				return fc.ReadBlockStateRootRaw(hashes[num])
			}
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Plant corrupt StageChainBlockExpiry at 6 carrying wrong canonical hash!
	badHash := hashes[6]
	badHash[31] ^= 0xff
	if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, 6, badHash); err != nil {
		t.Fatal(err)
	}
	mandatoryOnly := struct {
		rawdb.AncientReader
		rawdb.AncientWriter
	}{
		AncientReader: rawdb.NewFreezerReader(fz),
		AncientWriter: fz,
	}
	adapter := &missingRowMandatoryAdapter{
		FreezerStore: mandatoryOnly,
		missingBlock: 5,
	}
	r := New(fc, adapter, Config{
		Enabled:           true,
		MarginBlocks:      9,
		BatchBlocks:       8,
		BlockExpiryWindow: 0, // expiry disabled!
		Interval:          time.Hour,
		SyncActive:        func() bool { return false },
	})
	if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "does not match canonical hash") {
		t.Fatalf("OnePass with corrupt StageChainBlockExpiry err=%v, want canonical hash mismatch", err)
	}
	for n := uint64(0); n < 8; n++ {
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
			t.Fatalf("hot row %d deleted despite corrupt StageChainBlockExpiry: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
		}
	}
}

func TestRound26_R25_P1_8_StateRootSameLengthCorruptionAndDirectRecoveryPlaceholder(t *testing.T) {
	t.Run("sameLength32ByteV1CorruptionBlocksPrune", func(t *testing.T) {
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		defer fz.Close()
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		wantRoots := make(map[uint64][]byte)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
			sr, _ := fc.ReadBlockStateRootRaw(h)
			wantRoots[n] = append([]byte(nil), sr...)
		}
		fc.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				b, _, _ := fc.ReadBlockRawStrict(n)
				ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
				if err := op.AppendRaw("bodies", n, b); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, ti); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, wantRoots[n]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := fz.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 7); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainFreezer, 7, hashes[7]); err != nil {
			t.Fatal(err)
		}
		// Flip 1 byte in raw V1 state_roots.0000.rdat at block 3 (length stays 32!).
		srPath := filepath.Join(dir, "state_roots.0000.rdat")
		fHandle, err := os.OpenFile(srPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		var b1 [1]byte
		if _, err := fHandle.ReadAt(b1[:], 3*32+15); err != nil {
			_ = fHandle.Close()
			t.Fatal(err)
		}
		b1[0] ^= 0xff
		if _, err := fHandle.WriteAt(b1[:], 3*32+15); err != nil {
			_ = fHandle.Close()
			t.Fatal(err)
		}
		_ = fHandle.Close()

		r := New(fc, fz, Config{
			Enabled:      true,
			MarginBlocks: 9,
			BatchBlocks:  8,
			Interval:     time.Hour,
			SyncActive:   func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "value mismatch vs hot copy") {
			t.Fatalf("OnePass with 1-byte corrupted 32B V1 state root err=%v, want value mismatch vs hot copy", err)
		}
		// Valid hot bsr-* for block 3 MUST be preserved!
		gotHot, ok, err := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[3])
		if err != nil || !ok || !bytes.Equal(gotHot, wantRoots[3]) {
			t.Fatalf("valid hot state root 3 lost or altered: ok=%v err=%v", ok, err)
		}
	})

	t.Run("directRecoveryEmptyPlaceholderPreservesHotStateRoot", func(t *testing.T) {
		// Pre-publish a direct V2 segment [0,8) where block 3 has an empty 0-byte
		// state_roots placeholder (simulating a pre-installed manifest whose live
		// installation failed before Phase 3), while Pebble now holds a valid 32-byte
		// hot bsr-* for block 3! Same-process direct recovery MUST preserve hot bsr-*[3]
		// while deleting exact-matching 32B bsr-* for blocks 0..2, 4..7!
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		defer fz.Close()
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		wantRoots := make(map[uint64][]byte)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
			sr, _ := fc.ReadBlockStateRootRaw(h)
			wantRoots[n] = append([]byte(nil), sr...)
		}
		fc.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
		}
		// Publish segment [0,8) with block 3 state_roots = nil (0-byte placeholder),
		// failing BeforeTransactionIndexPublish so manifest is published on disk
		// while live head remains 0 (triggering same-process direct recovery in OnePass!).
		injected := errors.New("pre-install hook failure")
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					if num == 3 {
						return nil, nil // empty 0-byte placeholder!
					}
					return wantRoots[num], nil
				}
			},
			TransactionIndexEntries: rawdb.AncientTransactionIndexEntries,
			BeforeTransactionIndexPublish: func() error {
				return injected
			},
		}); !errors.Is(err, injected) {
			t.Fatalf("pre-publish err=%v, want %v", err, injected)
		}
		if head, _ := fz.Ancients(); head != 0 {
			t.Fatalf("precondition: live head=%d, want 0", head)
		}

		r := New(fc, fz, Config{
			Enabled:         true,
			MarginBlocks:    9,
			BatchBlocks:     8,
			V2Enabled:       true,
			DirectV2:        true,
			V2SegmentBlocks: 8,
			V2FrameBlocks:   4,
			Interval:        time.Hour,
			SyncActive:      func() bool { return false },
		})
		if _, err := r.OnePass(); err != nil {
			t.Fatalf("OnePass direct recovery with placeholder state_root[3]: %v", err)
		}
		// Block 3's valid hot bsr-* MUST be preserved!
		gotHot3, ok3, err3 := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[3])
		if err3 != nil || !ok3 || !bytes.Equal(gotHot3, wantRoots[3]) {
			t.Fatalf("direct recovery deleted valid hot bsr-*[3] over empty placeholder! ok=%v err=%v", ok3, err3)
		}
		// Blocks with verified matching 32B ancient roots MUST have their hot bsr-* deleted.
		for _, n := range []uint64{0, 1, 2, 4, 5, 6, 7} {
			if _, ok, err := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[n]); err != nil || ok {
				t.Fatalf("matched hot bsr-*[%d] not deleted after direct recovery: ok=%v err=%v", n, ok, err)
			}
		}
	})

	t.Run("directRecoveryMismatched32ByteStateRootFailsClosed", func(t *testing.T) {
		dir := t.TempDir()
		fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		defer fz.Close()
		fc := newFakeChain()
		t.Cleanup(func() { _ = fc.db.Close() })
		hashes := make(map[uint64]common.Hash)
		wantRoots := make(map[uint64][]byte)
		for n := uint64(0); n <= 16; n++ {
			h, _ := plantMultiTxBlock(t, fc, n, 1)
			hashes[n] = h
			sr, _ := fc.ReadBlockStateRootRaw(h)
			wantRoots[n] = append([]byte(nil), sr...)
		}
		fc.setSolidified(16)
		for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
			if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 16, hashes[16]); err != nil {
				t.Fatal(err)
			}
		}
		injected := errors.New("pre-install hook failure")
		if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, num uint64) ([]byte, error) {
				switch kind {
				case "bodies":
					b, _, err := fc.ReadBlockRawStrict(num)
					return b, err
				case "tx_infos":
					ti, _, err := fc.ReadTransactionInfosRawStrict(num)
					return ti, err
				default:
					if num == 3 {
						wrong := append([]byte(nil), wantRoots[3]...)
						wrong[0] ^= 0xff
						return wrong, nil
					}
					return wantRoots[num], nil
				}
			},
			TransactionIndexEntries: rawdb.AncientTransactionIndexEntries,
			BeforeTransactionIndexPublish: func() error {
				return injected
			},
		}); !errors.Is(err, injected) {
			t.Fatalf("pre-publish err=%v, want %v", err, injected)
		}
		r := New(fc, fz, Config{
			Enabled:         true,
			MarginBlocks:    9,
			BatchBlocks:     8,
			V2Enabled:       true,
			DirectV2:        true,
			V2SegmentBlocks: 8,
			V2FrameBlocks:   4,
			Interval:        time.Hour,
			SyncActive:      func() bool { return false },
		})
		if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "mismatch vs hot copy") {
			t.Fatalf("OnePass direct recovery with mismatched 32B state_root[3] err=%v, want mismatch vs hot copy", err)
		}
		gotHot3, ok3, err3 := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[3])
		if err3 != nil || !ok3 || !bytes.Equal(gotHot3, wantRoots[3]) {
			t.Fatalf("valid hot bsr-*[3] lost despite mismatched recovered root: ok=%v err=%v", ok3, err3)
		}
	})
}

func TestRound26_R25_P2_4_ProductionAdapterMethodSetPassesV1OnlyExpiry(t *testing.T) {
	// Exact R25-P2-4 regression:
	// Wrapper exposing ONLY the production cmd/gtron/freezer_adapter.go method set
	// (no CanTruncateTail, no Stats) over a writable prunable V1-only store MUST
	// pass V1 expiry preflight and expire cleanly!
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 2048, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 20; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		for n := uint64(0); n < 16; n++ {
			b, _, _ := fc.ReadBlockRawStrict(n)
			ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
			sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
			if err := op.AppendRaw("bodies", n, b); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, ti); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, sr); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := fz.Sync(); err != nil {
		t.Fatal(err)
	}
	fc.setSolidified(20)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 20, hashes[20]); err != nil {
			t.Fatal(err)
		}
	}

	prodStore := &prodMethodSetFreezerAdapter{
		AncientReader: rawdb.NewFreezerReader(fz),
		f:             fz,
	}
	r := New(fc, prodStore, Config{
		Enabled:           true,
		MarginBlocks:      1,
		BatchBlocks:       16,
		V2Enabled:         false,
		BlockExpiryWindow: 8, // solid=20 -> target=12
		Interval:          time.Hour,
		SyncActive:        func() bool { return false },
	})
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("OnePass on production-adapter V1-only store failed: %v", err)
	}
	tail, err := fz.Tail()
	if err != nil || tail != 12 {
		t.Fatalf("V1 tail after expiry = (%d, %v), want (12, nil)", tail, err)
	}
	if stTail, ok, err := rawdb.ReadChainBlockExpiryTail(fc.db); err != nil || !ok || stTail != 12 {
		t.Fatalf("StageChainBlockExpiry = (%d, %v, %v), want (12, true, nil)", stTail, ok, err)
	}
}

func TestRound26_R25_P2_6_ChunkedRetainedExpiryHashCleanupBoundedSliceCap(t *testing.T) {
	// Exact R25-P2-6 retained-expiry hash allocation bound:
	// Expiring > expiryCleanupHashChunkBlocks (4096) blocks MUST flush in bounded
	// chunks (cap <= 4096, flushes >= 2) and delete every bsr-* and bh-* in [1, total).
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 8*1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	const total uint64 = expiryCleanupHashChunkBlocks + 128 // 4224 blocks
	hashes := make([]common.Hash, total)
	if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		batch := fc.db.NewBatch()
		defer batch.Close()
		var sr [32]byte
		for n := uint64(0); n < total; n++ {
			rawBlock, h := makeTestBlockWithHash(t, n)
			hashes[n] = h
			fc.blockHashByNo[n] = h
			binary.BigEndian.PutUint64(sr[:8], n+1)
			rawdb.WriteBlockNumber(batch, h, n)
			rawdb.WriteBlockStateRoot(batch, h, common.BytesToHash(sr[:]))
			if batch.ValueSize() >= 1<<20 {
				if err := batch.Write(); err != nil {
					return err
				}
				batch.Reset()
			}
			if err := op.AppendRaw("bodies", n, rawBlock); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, nil); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
				return err
			}
		}
		return batch.Write()
	}); err != nil {
		t.Fatal(err)
	}
	if err := fz.Sync(); err != nil {
		t.Fatal(err)
	}
	r := New(fc, fz, Config{
		Enabled:      true,
		MarginBlocks: 1,
		BatchBlocks:  64,
		Interval:     time.Hour,
		SyncActive:   func() bool { return false },
	})
	expiryCleanupMaxHashSliceCap.Store(0)
	beforeFlushes := expiryCleanupHashChunkFlushCount.Load()
	if err := r.cleanupHotRowsBeforeAncientExpiry(0, total); err != nil {
		t.Fatalf("cleanupHotRowsBeforeAncientExpiry(0, %d): %v", total, err)
	}
	flushes := expiryCleanupHashChunkFlushCount.Load() - beforeFlushes
	maxCap := expiryCleanupMaxHashSliceCap.Load()
	if maxCap == 0 || maxCap > expiryCleanupHashChunkBlocks {
		t.Fatalf("expiryCleanupMaxHashSliceCap=%d, want (0, %d]", maxCap, expiryCleanupHashChunkBlocks)
	}
	if flushes < 2 {
		t.Fatalf("expiryCleanupHashChunkFlushCount delta=%d, want >= 2 bounded chunks", flushes)
	}
	// Genesis #0 preserved; [1, total) bsr-* and bh-* removed.
	if _, ok, err := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[0]); err != nil || !ok {
		t.Fatalf("genesis hot bsr-* deleted: ok=%v err=%v", ok, err)
	}
	hotOnly := rawdb.NewChainDB(fc.db, nil)
	for _, probe := range []uint64{1, 100, expiryCleanupHashChunkBlocks - 1, expiryCleanupHashChunkBlocks, total - 1} {
		if _, ok, err := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[probe]); err != nil || ok {
			t.Fatalf("expired bsr-*[%d] survived chunked cleanup: ok=%v err=%v", probe, ok, err)
		}
		if _, ok, err := rawdb.ReadBlockNumberStrict(hotOnly, hashes[probe]); err != nil || ok {
			t.Fatalf("expired bh-*[%d] survived chunked cleanup: ok=%v err=%v", probe, ok, err)
		}
	}
}

func makeTestBlockWithHash(t *testing.T, num uint64) ([]byte, common.Hash) {
	t.Helper()
	pb := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(num),
				Timestamp: int64(1_700_000_000_000 + num*3000),
			},
		},
	}
	raw, err := proto.Marshal(pb)
	if err != nil {
		t.Fatal(err)
	}
	blk, err := coretypes.UnmarshalBlock(raw)
	if err != nil {
		t.Fatal(err)
	}
	return raw, blk.Hash()
}

func TestRound27_R26_P1_1_4104RowShortPrefixCorruptionPreservesHotAcrossRestart(t *testing.T) {
	// Exact R26-P1-1 end-to-end reproduction:
	//   1. Create and sync 4,104 V1 rows in all three tables (maxTableSize=1MiB).
	//   2. Retain hot b-*/tib-* duplicates ONLY in [4096, 4104).
	//   3. Corrupt entry 4,095 (byte offset 24,570) in state_roots.ridx to (file=0, offset=32).
	//   4. OnePass() MUST fail closed and preserve ALL hot [4096, 4104).
	//   5. Reopen writable (common head repairs to 4,094): preserved hot [4096, 4104)
	//      remain readable via combined ChainDB with zero data loss!
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })

	const total = uint64(4104)
	hashes := make([]common.Hash, total+16)
	batch := fc.db.NewBatch()
	defer batch.Close()
	if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		var sr common.Hash
		for n := uint64(0); n < total; n++ {
			rawBlock, h := makeTestBlockWithHash(t, n)
			hashes[n] = h
			fc.blockHashByNo[n] = h
			binary.BigEndian.PutUint64(sr[:8], n+1)
			if n >= 4096 {
				blk, err := coretypes.UnmarshalBlock(rawBlock)
				if err != nil {
					return err
				}
				if err := rawdb.WriteBlock(batch, blk); err != nil {
					return err
				}
				if err := rawdb.WriteTransactionInfosByBlock(batch, n, nil); err != nil {
					return err
				}
				if err := rawdb.WriteBlockStateRoot(batch, h, sr); err != nil {
					return err
				}
			}
			if err := op.AppendRaw("bodies", n, rawBlock); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, nil); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
				return err
			}
		}
		return batch.Write()
	}); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	if err := fz.Sync(); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	// Plant hot tip blocks [4104, 4116] so solidified=4116 with MarginBlocks=12 caps freezeTo=4104.
	for n := total; n <= total+12; n++ {
		rawBlock, h := makeTestBlockWithHash(t, n)
		hashes[n] = h
		fc.blockHashByNo[n] = h
		blk, err := coretypes.UnmarshalBlock(rawBlock)
		if err != nil {
			_ = fz.Close()
			t.Fatal(err)
		}
		if err := rawdb.WriteBlock(fc.db, blk); err != nil {
			_ = fz.Close()
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(fc.db, n, nil); err != nil {
			_ = fz.Close()
			t.Fatal(err)
		}
	}
	fc.setSolidified(int64(total + 12))
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, total+12, hashes[total+12]); err != nil {
			_ = fz.Close()
			t.Fatal(err)
		}
	}

	// Corrupt entry 4,095 (byte offset 24,570) in state_roots.ridx to (file=0, offset=32).
	idxPath := filepath.Join(dir, "state_roots.ridx")
	idxFile, err := os.OpenFile(idxPath, os.O_RDWR, 0644)
	if err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	var badEntry [6]byte
	binary.BigEndian.PutUint16(badEntry[0:2], 0)
	binary.BigEndian.PutUint32(badEntry[2:6], 32)
	if _, err := idxFile.WriteAt(badEntry[:], 4095*6); err != nil {
		_ = idxFile.Close()
		_ = fz.Close()
		t.Fatal(err)
	}
	if err := idxFile.Close(); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}

	r := New(fc, fz, Config{
		Enabled:      true,
		MarginBlocks: 12,
		BatchBlocks:  64,
		Interval:     time.Hour,
		SyncActive:   func() bool { return false },
	})
	if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "decreasing index offset") {
		_ = fz.Close()
		t.Fatalf("OnePass with corrupt state_roots.ridx entry 4095 err=%v, want decreasing index offset", err)
	}
	for n := uint64(4096); n < total; n++ {
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
			_ = fz.Close()
			t.Fatalf("hot row %d deleted despite corrupt state_roots prefix: hasB=%v hasTI=%v err=%v", n, hasB, hasTI, err)
		}
	}

	_ = fz.Close()
	reopened, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatalf("writable reopen after entry 4095 corruption: %v", err)
	}
	defer reopened.Close()
	if gotHead, err := reopened.Ancients(); err != nil || gotHead != 4094 {
		t.Fatalf("reopened common head = %d (err=%v), want 4094", gotHead, err)
	}
	chainDB := rawdb.NewChainDB(fc.db, rawdb.NewFreezerReader(reopened))
	for n := uint64(4096); n < total; n++ {
		if rawB, ok, err := rawdb.ReadBlockRawStrict(chainDB, n); err != nil || !ok || len(rawB) == 0 {
			t.Fatalf("block %d lost after writable restart repair! ok=%v len=%d err=%v", n, ok, len(rawB), err)
		}
	}
}

func TestRound27_R26_P2_4_PrecedingSegmentHeaderCorruptionBlocksLaterSweep(t *testing.T) {
	// Exact R26-P2-4 end-to-end extension of FT:7828-7854:
	//   1. Publish [0,8) and [8,16); delete hot [0,8) so hot duplicates exist only in [8,16).
	//   2. Corrupt preceding bodies [0,8) header checksum in place (preserving inode & size)
	//      while bumping mtime.
	//   3. OnePass() MUST fail closed and preserve ALL hot rows in [8,16)!
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 24; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	fc.setSolidified(24)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 24, hashes[24]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		MaxSegments:   2,
		Online:        true,
		SourceHead:    16,
		Source: func(kind string, num uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				b, _, err := fc.ReadBlockRawStrict(num)
				return b, err
			case "tx_infos":
				ti, _, err := fc.ReadTransactionInfosRawStrict(num)
				return ti, err
			default:
				return fc.ReadBlockStateRootRaw(hashes[num])
			}
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 7); err != nil {
		t.Fatal(err)
	}

	// Corrupt header checksum in preceding bodies [0,8) in place while bumping mtime.
	bodies0 := filepath.Join(dir, "v2", "bodies", "00000000000000000000-00000000000000000008.gtv2")
	stBefore, err := os.Stat(bodies0)
	if err != nil {
		t.Fatal(err)
	}
	fh, err := os.OpenFile(bodies0, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := fh.ReadAt(b[:], 56); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := fh.WriteAt(b[:], 56); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	bumped := stBefore.ModTime().Add(2 * time.Second)
	if err := os.Chtimes(bodies0, bumped, bumped); err != nil {
		t.Fatal(err)
	}

	r := New(fc, fz, Config{
		Enabled:      true,
		MarginBlocks: 9,
		BatchBlocks:  8,
		Interval:     time.Hour,
		SyncActive:   func() bool { return false },
	})
	if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "header checksum mismatch") {
		t.Fatalf("OnePass with corrupted preceding bodies[0,8) header err=%v, want header checksum mismatch", err)
	}
	for n := uint64(8); n < 16; n++ {
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
			t.Fatalf("hot row %d deleted despite corrupted preceding bodies[0,8) header!", n)
		}
	}
}

func TestRound27_R26_P2_5_PreservedPlaceholderStateRootCleanedDuringRollingExpiry(t *testing.T) {
	// Exact R26-P2-5 end-to-end extension of FT:8163-8252:
	//   1. Recover [0,8) with 0-byte ancient state-root placeholder at block 3 and
	//      a valid hot bsr-*[3] (preserved while matched roots in [1..7] are pruned).
	//   2. Freeze [8,16) and [16,24) normally, advancing StageChainFreezerStateRootPrune
	//      past block 7 with canonical hash binding intact.
	//   3. Construct a fresh Runner (simulating restart — zero in-memory hint) and
	//      run rolling expiry expiring [0,8).
	//   4. Confirm preserved hot bsr-*[3] IS deleted (ReadHotBlockStateRootRaw &
	//      ReadBlockStateRoot both return absent) while genesis bsr-*[0] stays pinned!
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	wantRoots := make(map[uint64][]byte)
	for n := uint64(0); n <= 32; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
		sr, _ := fc.ReadBlockStateRootRaw(h)
		wantRoots[n] = append([]byte(nil), sr...)
	}
	fc.setSolidified(32)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
			t.Fatal(err)
		}
	}

	// Pre-publish [0,8) with empty placeholder at block 3, failing pre-install so
	// OnePass exercises direct recovery.
	injected := errors.New("pre-install hook failure")
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    8,
		Source: func(kind string, num uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				b, _, err := fc.ReadBlockRawStrict(num)
				return b, err
			case "tx_infos":
				ti, _, err := fc.ReadTransactionInfosRawStrict(num)
				return ti, err
			default:
				if num == 3 {
					return nil, nil
				}
				return wantRoots[num], nil
			}
		},
		TransactionIndexEntries: rawdb.AncientTransactionIndexEntries,
		BeforeTransactionIndexPublish: func() error {
			return injected
		},
	}); !errors.Is(err, injected) {
		t.Fatalf("pre-publish err=%v, want %v", err, injected)
	}

	cfg := Config{
		Enabled:           true,
		MarginBlocks:      8,
		BatchBlocks:       8,
		V2Enabled:         true,
		DirectV2:          true,
		V2SegmentBlocks:   8,
		V2FrameBlocks:     4,
		BlockExpiryWindow: 100, // enabled (genesis pinned), no expiry yet during freeze passes
		Interval:          time.Hour,
		SyncActive:        func() bool { return false },
	}
	r := New(fc, fz, cfg)
	// Pass 1: recovers [0,8) preserving hot bsr-*[3] and genesis bsr-*[0].
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("OnePass recover [0,8): %v", err)
	}
	if gotHot3, ok3, err3 := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[3]); err3 != nil || !ok3 || !bytes.Equal(gotHot3, wantRoots[3]) {
		t.Fatalf("precondition: expected hot bsr-*[3] preserved after recovery, ok=%v err=%v", ok3, err3)
	}
	// Pass 2 & 3: freeze [8,16) and [16,24), advancing StageChainFreezerStateRootPrune to 23.
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("OnePass freeze [8,16): %v", err)
	}
	if _, err := r.OnePass(); err != nil {
		t.Fatalf("OnePass freeze [16,24): %v", err)
	}
	if srStage, _, err := rawdb.ReadStageProgress(fc.db, rawdb.StageChainFreezerStateRootPrune); err != nil || srStage < 15 {
		t.Fatalf("precondition: StageChainFreezerStateRootPrune = %d (err=%v), want >= 15", srStage, err)
	}

	// Simulate fresh restarted Runner (no in-memory preserved hint) with retention
	// forcing rolling expiry of [0,8): solidified=32, window=16 -> cutoff=16 -> expires [0,8) & [8,16).
	cfgExpiry := cfg
	cfgExpiry.BlockExpiryWindow = 16
	r2 := New(fc, fz, cfgExpiry)
	if _, err := r2.OnePass(); err != nil {
		t.Fatalf("OnePass rolling expiry: %v", err)
	}
	if fz.V2Tail() < 8 {
		t.Fatalf("expected V2Tail >= 8 after rolling expiry, got %d", fz.V2Tail())
	}
	if _, ok3, err3 := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[3]); err3 != nil || ok3 {
		t.Fatalf("preserved placeholder hot bsr-*[3] survived rolling expiry! ok=%v err=%v", ok3, err3)
	}
	chainDB := rawdb.NewChainDB(fc.db, rawdb.NewFreezerReader(fz))
	if gotRoot := rawdb.ReadBlockStateRoot(chainDB, hashes[3]); gotRoot != (common.Hash{}) {
		t.Fatalf("ReadBlockStateRoot(expired block 3) returned orphaned root %x, want empty", gotRoot)
	}
	// Genesis #0 hot state root must remain pinned.
	if got0, ok0, err0 := rawdb.ReadHotBlockStateRootRaw(fc.db, hashes[0]); err0 != nil || !ok0 || !bytes.Equal(got0, wantRoots[0]) {
		t.Fatalf("genesis bsr-*[0] lost during rolling expiry: ok=%v err=%v", ok0, err0)
	}
}

func TestRound28_R27_P1_1_LaggingTxIndexTamperedEmptyManifestPreservesHotTxLookups(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink when running as root")
	}
	// End-to-end R27-P1-1 regression:
	//   - V2 [0,32) with tx-index built ONLY for [0,16), hot tx-* retained for [16,32)
	//   - Interrupted ExpireTransactionIndexTail(16) writes pending marker 16
	//   - Close and tamper empty manifest to TailBlock=32
	//   - Writable NewFreezer MUST fail closed so runner cannot see coverage=32 and
	//     prune hot tx-* lookups for [16,32)!
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	txHashes := make(map[uint64][][32]byte)
	for n := uint64(0); n <= 32; n++ {
		h, txs := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
		txHashes[n] = txs
	}
	fc.setSolidified(32)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 32, hashes[32]); err != nil {
			_ = fz.Close()
			t.Fatal(err)
		}
	}
	source := func(kind string, num uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			b, _, err := fc.ReadBlockRawStrict(num)
			return b, err
		case "tx_infos":
			ti, _, err := fc.ReadTransactionInfosRawStrict(num)
			return ti, err
		default:
			return fc.ReadBlockStateRootRaw(hashes[num])
		}
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		MaxSegments:             1,
		Online:                  true,
		SourceHead:              16,
		Source:                  source,
		TransactionIndexEntries: rawdb.AncientTransactionIndexEntries,
	}); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		SourceHead:    32,
		Source:        source,
	}); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}

	runsDir := filepath.Join(dir, "tx-index", "runs")
	defer os.Chmod(runsDir, 0755)
	if err := os.Chmod(runsDir, 0500); err != nil {
		_ = fz.Close()
		t.Fatal(err)
	}
	if _, err := fz.ExpireTransactionIndexTail(16); err == nil {
		_ = fz.Close()
		t.Fatal("expected cleanup error on read-only runs dir")
	}
	if err := fz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(runsDir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := rawdbfreezer.ExpireTransactionIndexTail(dir, 32); err != nil {
		t.Fatal(err)
	}

	reopened, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err == nil || !strings.Contains(err.Error(), "exceeds authorized tail 16") {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("writable reopen with tampered empty manifest 32 > pending 16 err=%v, want exceeds authorized tail 16", err)
	}
	// Hot tx-* lookups for [16,32) MUST remain intact.
	hotOnly := rawdb.NewChainDB(fc.db, nil)
	for n := uint64(16); n < 32; n++ {
		for _, txHash := range txHashes[n] {
			gotNum, ok, err := rawdb.ReadTransactionIndexStrict(hotOnly, txHash[:])
			if err != nil || !ok || gotNum != n {
				t.Fatalf("hot tx-* lookup for block %d lost: num=%d ok=%v err=%v", n, gotNum, ok, err)
			}
		}
	}
}

func TestRound28_R27_P2_3_MixedV2PrefixHeaderCorruptionBlocksV1SuffixSweep(t *testing.T) {
	// Exact R27-P2-3 end-to-end reproduction:
	//   1. Sync 16 V1 rows, then run non-direct online MigrateV2 with SegmentBlocks=8,
	//      MaxSegments=1 -> V2 [0,8) + mutable V1 [8,16).
	//   2. Delete hot [0,8) retaining hot b-*/tib-* ONLY in [8,16).
	//   3. Corrupt preceding V2 bodies [0,8) header checksum in place (preserving
	//      inode & size) while bumping mtime.
	//   4. OnePass() MUST fail closed ("header checksum mismatch") and preserve ALL
	//      hot V1 duplicates in [8,16)!
	dir := t.TempDir()
	fz, err := rawdbfreezer.NewFreezer(dir, "", false, 1024*1024, FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()
	fc := newFakeChain()
	t.Cleanup(func() { _ = fc.db.Close() })
	hashes := make(map[uint64]common.Hash)
	for n := uint64(0); n <= 24; n++ {
		h, _ := plantMultiTxBlock(t, fc, n, 1)
		hashes[n] = h
	}
	fc.setSolidified(24)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageTxLookup, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(fc.db, stage, 24, hashes[24]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		for n := uint64(0); n < 16; n++ {
			b, _, _ := fc.ReadBlockRawStrict(n)
			ti, _, _ := fc.ReadTransactionInfosRawStrict(n)
			sr, _ := fc.ReadBlockStateRootRaw(hashes[n])
			if err := op.AppendRaw("bodies", n, b); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, ti); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, sr); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := fz.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		MaxSegments:   1,
		Online:        true,
	}); err != nil {
		t.Fatal(err)
	}
	if fz.V2Coverage() != 8 {
		t.Fatalf("precondition: V2Coverage=%d, want 8", fz.V2Coverage())
	}
	if err := rawdb.DeleteFrozenBlockRange(fc.db, 0, 7); err != nil {
		t.Fatal(err)
	}

	bodies0 := filepath.Join(dir, "v2", "bodies", "00000000000000000000-00000000000000000008.gtv2")
	stBefore, err := os.Stat(bodies0)
	if err != nil {
		t.Fatal(err)
	}
	fh, err := os.OpenFile(bodies0, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := fh.ReadAt(b[:], 56); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := fh.WriteAt(b[:], 56); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	bumped := stBefore.ModTime().Add(2 * time.Second)
	if err := os.Chtimes(bodies0, bumped, bumped); err != nil {
		t.Fatal(err)
	}

	r := New(fc, fz, Config{
		Enabled:      true,
		MarginBlocks: 9,
		BatchBlocks:  8,
		Interval:     time.Hour,
		SyncActive:   func() bool { return false },
	})
	if _, err := r.OnePass(); err == nil || !strings.Contains(err.Error(), "header checksum mismatch") {
		t.Fatalf("OnePass with mixed V2 [0,8) corrupt header + V1 [8,16) suffix err=%v, want header checksum mismatch", err)
	}
	for n := uint64(8); n < 16; n++ {
		if hasB, hasTI, err := rawdb.HasHotFrozenBlockRows(fc.db, n); err != nil || !hasB || !hasTI {
			t.Fatalf("hot V1 suffix row %d deleted despite corrupted preceding V2 bodies[0,8) header!", n)
		}
	}
}
