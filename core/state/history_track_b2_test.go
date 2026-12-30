package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type trackB2ColdStub struct {
	mu           sync.Mutex
	rows         []*rawdb.StateDomainChange
	coverFrom    uint64
	coverTo      uint64
	hasCoverage  bool
	keyBatchCall int
	mixedCall    int
	maxBatchKeys int
	onKeyBatch   func(call int, keys [][]byte) error
	onMixed      func(call int, queries []snapshots.StateHistoryQuery) error
}

func (c *trackB2ColdStub) IterateStateDomainChanges(uint64, uint64, func(*rawdb.StateDomainChange) (bool, error)) error {
	return errors.New("unexpected unbatched cold scan")
}

func (c *trackB2ColdStub) CoveredStateDomainChangeTxRange(fromTxNum, toTxNum uint64) (uint64, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasCoverage || fromTxNum < c.coverFrom || c.coverTo < fromTxNum {
		return 0, false, nil
	}
	return min(c.coverTo, toTxNum), true, nil
}

func (c *trackB2ColdStub) resolveLocked(from, to uint64, queries []snapshots.StateHistoryQuery) []*rawdb.StateDomainChange {
	out := make([]*rawdb.StateDomainChange, len(queries))
	for i, q := range queries {
		for _, row := range c.rows {
			if row.TxNum < from || row.TxNum > to || row.FlatDomain != q.FlatDomain || row.Owner != q.Owner {
				continue
			}
			if q.FlatDomain == rawdb.StateFlatDomainKVLatest &&
				(q.Generation != row.Generation || q.Domain != row.Domain || string(q.Key) != string(row.Key)) {
				continue
			}
			if out[i] == nil || stateDomainChangeLess(row, out[i]) {
				out[i] = cloneHistoryDomainChange(row)
			}
		}
	}
	return out
}

func (c *trackB2ColdStub) FirstStateDomainChangesByKeysContext(ctx context.Context, from, to uint64, flat rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte) (map[string]*rawdb.StateDomainChange, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	c.keyBatchCall++
	call := c.keyBatchCall
	if len(keys) > c.maxBatchKeys {
		c.maxBatchKeys = len(keys)
	}
	cb := c.onKeyBatch
	c.mu.Unlock()
	if cb != nil {
		if err := cb(call, keys); err != nil {
			return nil, err
		}
	}
	queries := make([]snapshots.StateHistoryQuery, len(keys))
	for i, k := range keys {
		queries[i] = snapshots.StateHistoryQuery{
			FlatDomain: flat,
			Owner:      owner,
			Generation: generation,
			Domain:     domain,
			Key:        k,
		}
	}
	c.mu.Lock()
	resolved := c.resolveLocked(from, to, queries)
	c.mu.Unlock()
	out := make(map[string]*rawdb.StateDomainChange, len(keys))
	for i, row := range resolved {
		if row != nil {
			out[string(keys[i])] = row
		}
	}
	return out, nil
}

func (c *trackB2ColdStub) FirstStateDomainChangesContext(ctx context.Context, from, to uint64, queries []snapshots.StateHistoryQuery) ([]*rawdb.StateDomainChange, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	c.mixedCall++
	call := c.mixedCall
	if len(queries) > c.maxBatchKeys {
		c.maxBatchKeys = len(queries)
	}
	cb := c.onMixed
	c.mu.Unlock()
	if cb != nil {
		if err := cb(call, queries); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	resolved := c.resolveLocked(from, to, queries)
	c.mu.Unlock()
	return resolved, nil
}

type trackB2PinnedCountingDB struct {
	readerDB
	mu        sync.Mutex
	iterators int
}

func (*trackB2PinnedCountingDB) IsPinnedKeyValueView() bool { return true }
func (d *trackB2PinnedCountingDB) NewIterator(prefix, start []byte) ethdb.Iterator {
	d.mu.Lock()
	d.iterators++
	d.mu.Unlock()
	return d.readerDB.NewIterator(prefix, start)
}
func (d *trackB2PinnedCountingDB) iteratorCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.iterators
}

func newTrackB2Fixture(t *testing.T, cold *trackB2ColdStub, headBlock uint64) (*PersistentHistoryReader, ethdb.KeyValueStore, *trackB2PinnedCountingDB) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	t.Cleanup(func() { db.Close() })
	for b := uint64(1); b <= headBlock; b++ {
		if err := rawdb.WriteStateTxRange(db, b, tcommon.Hash{byte(b)}, b, b); err != nil {
			t.Fatalf("WriteStateTxRange(%d): %v", b, err)
		}
	}
	counted := &trackB2PinnedCountingDB{readerDB: db}
	r := NewPersistentHistoryReaderWithColdHistory(counted, nil, headBlock, cold)
	if err := r.SetHotHistoryBlockRange(1, headBlock); err != nil {
		t.Fatalf("SetHotHistoryBlockRange: %v", err)
	}
	return r, db, counted
}

func writeLatestSystemKV(t *testing.T, db ethdb.KeyValueWriter, domain kvdomains.KVDomain, key, val []byte) {
	t.Helper()
	if err := rawdb.WriteStateKVLatest(db, tcommon.SystemAccountAddress, 0, domain, key, val); err != nil {
		t.Fatalf("WriteStateKVLatest(%d, %x): %v", domain, key, err)
	}
}

func makeTrackB2Addr(n int) tcommon.Address {
	var a tcommon.Address
	a[0] = 0x41
	binary.BigEndian.PutUint32(a[17:], uint32(n))
	return a
}

func TestHistoryAccountKVBatchAt_ColdFirstParityAndCancel(t *testing.T) {
	cold := &trackB2ColdStub{
		hasCoverage: true,
		coverFrom:   2,
		coverTo:     3,
		rows: []*rawdb.StateDomainChange{
			// Modified at block 2: block-1 value was "old-mod".
			{
				BlockNum: 2, TxNum: 2, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      tcommon.SystemAccountAddress,
				Domain:     kvdomains.SystemDynamicProperty,
				Key:        []byte("k_mod"),
				PrevExists: true,
				Prev:       []byte("old-mod"),
			},
			// Created at block 2: did not exist at block 1.
			{
				BlockNum: 2, TxNum: 2, Seq: 2,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      tcommon.SystemAccountAddress,
				Domain:     kvdomains.SystemDynamicProperty,
				Key:        []byte("k_created"),
				PrevExists: false,
			},
			// Deleted at block 3: existed at block 1 with empty value [].
			{
				BlockNum: 3, TxNum: 3, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      tcommon.SystemAccountAddress,
				Domain:     kvdomains.SystemDynamicProperty,
				Key:        []byte("k_empty"),
				PrevExists: true,
				Prev:       []byte{},
			},
		},
	}
	r, db, counted := newTrackB2Fixture(t, cold, 3)
	writeLatestSystemKV(t, db, kvdomains.SystemDynamicProperty, []byte("k_mod"), []byte("new-mod"))
	writeLatestSystemKV(t, db, kvdomains.SystemDynamicProperty, []byte("k_created"), []byte("later"))
	writeLatestSystemKV(t, db, kvdomains.SystemDynamicProperty, []byte("k_unchanged"), []byte("steady"))

	keys := [][]byte{
		[]byte("k_mod"),
		[]byte("k_mod"), // duplicate input key
		[]byte("k_created"),
		[]byte("k_empty"),
		[]byte("k_unchanged"),
		[]byte("k_absent"),
	}
	got, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, keys, 1)
	if err != nil {
		t.Fatalf("AccountKVBatchAt(block 1): %v", err)
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("cold keyBatchCall = %d, want 1", cold.keyBatchCall)
	}
	// Full cold coverage through headTxNum=3 must skip hot history iteration.
	if iters := counted.iteratorCount(); iters != 0 {
		t.Fatalf("hot iterator count = %d, want 0 when cold covers through head", iters)
	}

	// Verify 100% parity against individual AccountKVAt calls (and memo hits!).
	for _, k := range keys {
		wantVal, wantOK, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, k, 1)
		if err != nil {
			t.Fatalf("AccountKVAt(%q): %v", string(k), err)
		}
		gotVal, gotOK := got[string(k)]
		if gotOK != wantOK || !bytes.Equal(gotVal, wantVal) {
			t.Fatalf("key %q: batch=(%x, %v), single=(%x, %v)", string(k), gotVal, gotOK, wantVal, wantOK)
		}
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("follow-up AccountKVAt should hit firstMemo: cold calls = %d, want 1", cold.keyBatchCall)
	}

	// Head shortcut (>= headNum).
	headGot, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, keys, 3)
	if err != nil {
		t.Fatalf("AccountKVBatchAt(head): %v", err)
	}
	if string(headGot["k_mod"]) != "new-mod" || string(headGot["k_created"]) != "later" || string(headGot["k_unchanged"]) != "steady" {
		t.Fatalf("unexpected head batch values: %+v", headGot)
	}
	if _, ok := headGot["k_empty"]; ok {
		t.Fatalf("deleted key k_empty should be absent at head")
	}

	// Canceled context fails cleanly without poisoning cache.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	r.SetContext(cancelCtx)
	if _, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, [][]byte{[]byte("k_mod")}, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled AccountKVBatchAt err = %v, want context.Canceled", err)
	}
}

func TestAssetHistoryBatched_ParityChunkingAndCancel(t *testing.T) {
	const (
		firstID = int64(1_000_001)
		total   = 600 // crosses 512-key chunk boundary into 2 chunks
		lastID  = firstID + total - 1
	)
	cold := &trackB2ColdStub{hasCoverage: true, coverFrom: 2, coverTo: 3}
	r, db, _ := newTrackB2Fixture(t, cold, 3)
	owner := makeTrackB2Addr(1)

	for i := int64(0); i < total; i++ {
		id := firstID + i
		name := fmt.Sprintf("TOK_%04d", i)
		if i == 10 || i == 20 {
			name = "DUP_EARLY"
		}
		if i == 30 {
			name = strconv.FormatInt(firstID+30, 10)
		}
		asset := &contractpb.AssetIssueContract{
			Id:                strconv.FormatInt(id, 10),
			OwnerAddress:      owner[:],
			Name:              []byte(name),
			TotalSupply:       1_000_000 + i,
			FreeAssetNetLimit: 100 + i,
		}
		rawMeta, err := encodeAssetIssue(asset)
		if err != nil {
			t.Fatalf("encodeAssetIssue(%d): %v", id, err)
		}
		rawBW := encodeAssetBandwidth(50+i, 10)
		// Store modified values at head (block 3), with block 1 values in cold Prev.
		writeLatestSystemKV(t, db, kvdomains.SystemAsset, assetIDKey(assetV2Tag, id), rawMeta)
		writeLatestSystemKV(t, db, kvdomains.SystemAsset, assetIDKey(assetV2BandwidthTag, id), encodeAssetBandwidth(999, 20))
		cold.rows = append(cold.rows, &rawdb.StateDomainChange{
			BlockNum: 2, TxNum: 2, Seq: uint64(i + 1),
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      tcommon.SystemAccountAddress,
			Domain:     kvdomains.SystemAsset,
			Key:        assetIDKey(assetV2BandwidthTag, id),
			PrevExists: true,
			Prev:       rawBW,
		})
	}

	// 1. Full ListAssetsV2At across 600 assets -> 2 meta chunks + 2 bw chunks = 4 cold calls (not 1200!).
	assets, err := r.ListAssetsV2At(firstID, lastID, 1)
	if err != nil {
		t.Fatalf("ListAssetsV2At: %v", err)
	}
	if len(assets) != int(total) {
		t.Fatalf("ListAssetsV2At count = %d, want %d", len(assets), total)
	}
	if cold.keyBatchCall != 4 {
		t.Fatalf("ListAssetsV2At cold batch calls = %d, want 4 (2 meta + 2 bw)", cold.keyBatchCall)
	}
	for i, a := range assets {
		if a.PublicFreeAssetNetUsage != 50+int64(i) || a.FreeAssetNetLimit != 100+int64(i) {
			t.Fatalf("asset[%d] = (usage=%d, limit=%d), want (%d, %d)", i, a.PublicFreeAssetNetUsage, a.FreeAssetNetLimit, 50+i, 100+i)
		}
	}

	// 2. Fresh reader: FindAssetIssueV2ByNameAt on duplicate in chunk 0 MUST stop before chunk 1!
	cold.keyBatchCall = 0
	rDup := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rDup.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	dup, err := rDup.FindAssetIssueV2ByNameAt(firstID, lastID, []byte("DUP_EARLY"), 1)
	if !errors.Is(err, ErrNonUniqueAsset) || dup != nil {
		t.Fatalf("FindAssetIssueV2ByNameAt(DUP_EARLY) = (%+v, %v), want (nil, ErrNonUniqueAsset)", dup, err)
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("duplicate early-stop cold calls = %d, want 1 (stopped on chunk 0)", cold.keyBatchCall)
	}

	// 3. Unique name match: 2 meta chunks + 1 single bandwidth lookup (NOT 600!).
	cold.keyBatchCall = 0
	rUnique := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rUnique.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	found, err := rUnique.FindAssetIssueV2ByNameAt(firstID, lastID, []byte("TOK_0550"), 1)
	if err != nil || found == nil {
		t.Fatalf("FindAssetIssueV2ByNameAt(TOK_0550) = (%+v, %v), want match", found, err)
	}
	if found.PublicFreeAssetNetUsage != 50+550 {
		t.Fatalf("TOK_0550 usage = %d, want 600", found.PublicFreeAssetNetUsage)
	}
	if cold.keyBatchCall != 3 {
		t.Fatalf("unique FindAssetIssueV2ByNameAt cold calls = %d, want 3 (2 meta chunks + 1 bw)", cold.keyBatchCall)
	}

	// 4. AssetFreeNetLimitsAt batches multiple keys in 1 cold call and handles non-numeric V2 keys.
	cold.keyBatchCall = 0
	rLimits := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rLimits.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	limits, err := rLimits.AssetFreeNetLimitsAt([]string{
		strconv.FormatInt(firstID, 10),
		strconv.FormatInt(firstID+550, 10),
		"not-a-number",
		"9999999",
	}, true, 1)
	if err != nil {
		t.Fatalf("AssetFreeNetLimitsAt: %v", err)
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("AssetFreeNetLimitsAt cold calls = %d, want 1", cold.keyBatchCall)
	}
	if limits[strconv.FormatInt(firstID, 10)] != 100 || limits[strconv.FormatInt(firstID+550, 10)] != 650 || limits["not-a-number"] != 0 || limits["9999999"] != 0 {
		t.Fatalf("unexpected limits = %+v", limits)
	}

	// 5. Mid-chunk context cancellation aborts cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	cold.onKeyBatch = func(call int, _ [][]byte) error {
		if call == 1 {
			cancel()
		}
		return nil
	}
	cold.keyBatchCall = 0
	rCancel := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rCancel.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	rCancel.SetContext(ctx)
	if _, err := rCancel.ListAssetsV2At(firstID, lastID, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-chunk cancel ListAssetsV2At err = %v, want context.Canceled", err)
	}
}

func TestWitnessHistoryBatched_PrefetchAndPendingVoteDeltas(t *testing.T) {
	const (
		numWitnesses = 600 // crosses 512 chunk boundary
		numVoters    = 300 // crosses 128-entry votes index page boundary (3 pages)
	)
	cold := &trackB2ColdStub{hasCoverage: true, coverFrom: 2, coverTo: 3}
	r, db, _ := newTrackB2Fixture(t, cold, 3)

	witnessAddrs := make([]tcommon.Address, numWitnesses)
	for i := 0; i < numWitnesses; i++ {
		addr := makeTrackB2Addr(1000 + i)
		witnessAddrs[i] = addr
		if err := rawdb.WriteStateAccountLatest(db, addr, mustContractHistoryAccountEnvelope(t, 0)); err != nil {
			t.Fatal(err)
		}
		pbHead, err := statecodec.Marshal(&corepb.Witness{Address: addr[:], VoteCount: int64(9000 + i), Url: "head"})
		if err != nil {
			t.Fatal(err)
		}
		pbOld, err := statecodec.Marshal(&corepb.Witness{Address: addr[:], VoteCount: int64(100 + i), Url: fmt.Sprintf("w-%d", i)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(db, addr, 0, kvdomains.WitnessCapsule, rawdb.WitnessCapsuleStateKey(addr), pbHead); err != nil {
			t.Fatal(err)
		}
		cold.rows = append(cold.rows, &rawdb.StateDomainChange{
			BlockNum: 2, TxNum: 2, Seq: uint64(i + 1),
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      addr,
			Domain:     kvdomains.WitnessCapsule,
			Key:        rawdb.WitnessCapsuleStateKey(addr),
			PrevExists: true,
			Prev:       pbOld,
		})
	}
	writeLatestSystemKV(t, db, kvdomains.SystemWitnessSchedule, witnessScheduleIndexKey, encodeAddressList(witnessAddrs))
	writeLatestSystemKV(t, db, kvdomains.SystemWitnessSchedule, witnessScheduleActiveKey, encodeAddressList(witnessAddrs[:27]))

	// Schedule prefetch + reads -> 1 mixed cold batch call total.
	if err := r.PrefetchWitnessScheduleAt(1); err != nil {
		t.Fatalf("PrefetchWitnessScheduleAt: %v", err)
	}
	gotIdx, err := r.WitnessIndexAt(1)
	if err != nil || len(gotIdx) != numWitnesses {
		t.Fatalf("WitnessIndexAt = (%d, %v), want %d", len(gotIdx), err, numWitnesses)
	}
	gotActive, err := r.ActiveWitnessesAt(1)
	if err != nil || len(gotActive) != 27 {
		t.Fatalf("ActiveWitnessesAt = (%d, %v), want 27", len(gotActive), err)
	}
	if cold.mixedCall != 1 || cold.keyBatchCall != 0 {
		t.Fatalf("schedule prefetch calls mixed=%d keyBatch=%d, want 1/0", cold.mixedCall, cold.keyBatchCall)
	}

	// Prefetch 600 witnesses -> 2 mixed cold batches (512 + 88), 0 follow-up cold calls!
	if err := r.PrefetchWitnessesAt(witnessAddrs, 1); err != nil {
		t.Fatalf("PrefetchWitnessesAt: %v", err)
	}
	if cold.mixedCall != 3 {
		t.Fatalf("after PrefetchWitnessesAt mixedCall = %d, want 3", cold.mixedCall)
	}
	for i, addr := range witnessAddrs {
		w, err := r.WitnessAt(addr, 1)
		if err != nil || w == nil {
			t.Fatalf("WitnessAt(%d): w=%v err=%v", i, w, err)
		}
		if w.VoteCount() != int64(100+i) || w.URL() != fmt.Sprintf("w-%d", i) {
			t.Fatalf("WitnessAt(%d) = (%d, %q), want (%d, %q)", i, w.VoteCount(), w.URL(), 100+i, fmt.Sprintf("w-%d", i))
		}
	}
	if cold.keyBatchCall != 0 {
		t.Fatalf("WitnessAt should hit prefetched memo: keyBatchCall = %d, want 0", cold.keyBatchCall)
	}

	// Seed 300 pending voters across 3 index pages and verify batched VotesIndexAt + PendingVoteDeltasAt.
	voters := make([]tcommon.Address, numVoters)
	for i := 0; i < numVoters; i++ {
		voter := makeTrackB2Addr(5000 + i)
		voters[i] = voter
		targetW := witnessAddrs[i%10]
		rawVotes, err := statecodec.Marshal(&corepb.Votes{
			Address:  voter[:],
			OldVotes: []*corepb.Vote{{VoteAddress: targetW[:], VoteCount: 2}},
			NewVotes: []*corepb.Vote{{VoteAddress: targetW[:], VoteCount: 7}},
		})
		if err != nil {
			t.Fatal(err)
		}
		writeLatestSystemKV(t, db, kvdomains.WitnessVoteState, votesStoreKey(voter), rawVotes)
	}
	for offset := 0; offset < len(voters); offset += votesIndexPageEntries {
		page := uint64(offset / votesIndexPageEntries)
		entries := voters[offset:min(len(voters), offset+votesIndexPageEntries)]
		writeLatestSystemKV(t, db, kvdomains.WitnessVoteState, rawdb.VotesIndexPageStateKey(page), encodeAddressList(entries))
	}
	writeLatestSystemKV(t, db, kvdomains.WitnessVoteState, votesStoreIndexKey, binary.BigEndian.AppendUint64(nil, uint64(len(voters))))

	cold.keyBatchCall = 0
	deltas, hasRecords, err := r.PendingVoteDeltasAt(1)
	if err != nil || !hasRecords {
		t.Fatalf("PendingVoteDeltasAt = (%v, %v, %v), want hasRecords=true", deltas, hasRecords, err)
	}
	// 1 count lookup + 1 batched page lookup (3 pages) + 1 batched voter lookup (300 voters) = 3 total!
	if cold.keyBatchCall != 3 {
		t.Fatalf("PendingVoteDeltasAt cold keyBatchCall = %d, want 3 (count + pages batch + voters batch)", cold.keyBatchCall)
	}
	for i := 0; i < 10; i++ {
		// 30 voters per witness * (7 - 2) = +150.
		if got := deltas[witnessAddrs[i]]; got != 150 {
			t.Fatalf("delta[witness %d] = %d, want 150", i, got)
		}
	}
}

func TestExchangeAndProposalHistoryBatched_ParityEarlyStopAndCancel(t *testing.T) {
	const total = 600 // crosses 512 chunk boundary
	cold := &trackB2ColdStub{hasCoverage: true, coverFrom: 2, coverTo: 3}
	r, db, _ := newTrackB2Fixture(t, cold, 3)

	creator := makeTrackB2Addr(9)
	proposalIDs := make([]int64, 0, total)
	for id := int64(1); id <= total; id++ {
		if id%50 == 0 {
			// Leave deterministic gaps to verify missing-ID skipping during early stop.
			continue
		}
		exRaw, err := encodeExchange(&corepb.Exchange{
			ExchangeId:         id,
			CreatorAddress:     creator[:],
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1000 + id,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 2000 + id,
		})
		if err != nil {
			t.Fatal(err)
		}
		writeLatestSystemKV(t, db, kvdomains.SystemExchange, exchangeKVKey(exchangeKVDiscriminatorV2, id), exRaw)

		proposalIDs = append(proposalIDs, id)
		pRaw, err := json.Marshal(&rawdb.Proposal{
			ID:             id,
			Proposer:       creator,
			ExpirationTime: 1000 + id,
			CreateTime:     500 + id,
		})
		if err != nil {
			t.Fatal(err)
		}
		writeLatestSystemKV(t, db, kvdomains.SystemProposal, proposalStoreKey(id), pRaw)
	}

	// Exchanges: full list -> 2 batches (512 + 88); early-stop UpTo(10) -> 1 batch!
	allEx, err := r.ListExchangesV2At(total, 1)
	if err != nil {
		t.Fatalf("ListExchangesV2At: %v", err)
	}
	wantCount := int(total - total/50)
	if len(allEx) != wantCount {
		t.Fatalf("ListExchangesV2At len = %d, want %d", len(allEx), wantCount)
	}
	if cold.keyBatchCall != 2 {
		t.Fatalf("ListExchangesV2At cold calls = %d, want 2", cold.keyBatchCall)
	}

	cold.keyBatchCall = 0
	rExEarly := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rExEarly.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	top10Ex, err := rExEarly.ListExchangesV2UpToAt(total, 10, 1)
	if err != nil || len(top10Ex) != 10 {
		t.Fatalf("ListExchangesV2UpToAt(10) = (%d, %v), want 10", len(top10Ex), err)
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("early-stop ListExchangesV2UpToAt cold calls = %d, want 1", cold.keyBatchCall)
	}
	for i := 0; i < 10; i++ {
		if top10Ex[i].ExchangeId != allEx[i].ExchangeId {
			t.Fatalf("exchange[%d] id = %d, want %d", i, top10Ex[i].ExchangeId, allEx[i].ExchangeId)
		}
	}

	// Proposals: full list -> 2 batches; early-stop UpTo(10) -> 1 batch!
	cold.keyBatchCall = 0
	rProp := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rProp.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	allProp, _, err := rProp.ProposalsBatchAt(proposalIDs, 0, 1)
	if err != nil || len(allProp) != len(proposalIDs) {
		t.Fatalf("ProposalsBatchAt = (%d, %v), want %d", len(allProp), err, len(proposalIDs))
	}
	if cold.keyBatchCall != 2 {
		t.Fatalf("ProposalsBatchAt full cold calls = %d, want 2", cold.keyBatchCall)
	}

	cold.keyBatchCall = 0
	rPropEarly := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rPropEarly.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	top10Prop, _, err := rPropEarly.ProposalsBatchAt(proposalIDs, 10, 1)
	if err != nil || len(top10Prop) != 10 {
		t.Fatalf("ProposalsBatchAt(10) = (%d, %v), want 10", len(top10Prop), err)
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("early-stop ProposalsBatchAt cold calls = %d, want 1", cold.keyBatchCall)
	}

	// Corrupt proposal JSON fails closed with exact failing ID.
	writeLatestSystemKV(t, db, kvdomains.SystemProposal, proposalStoreKey(7), []byte("{corrupt"))
	rCorrupt := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := rCorrupt.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	_, badID, err := rCorrupt.ProposalsBatchAt([]int64{1, 7, 9}, 0, 1)
	if err == nil || badID != 7 {
		t.Fatalf("corrupt proposal = (badID=%d, err=%v), want badID=7 and error", badID, err)
	}

	// Context cancellation on proposals & exchanges.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	rPropEarly.SetContext(canceled)
	if _, _, err := rPropEarly.ProposalsBatchAt(proposalIDs, 0, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ProposalsBatchAt err = %v, want context.Canceled", err)
	}
	rExEarly.SetContext(canceled)
	if _, err := rExEarly.ListExchangesV2At(total, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ListExchangesV2At err = %v, want context.Canceled", err)
	}
}

func TestAccountAtDomains_DoesNotPoisonFullAccountCache(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	t.Cleanup(func() { db.Close() })
	sdb := NewDatabase(db)

	addr := makeTrackB2Addr(77)
	wAddr := makeTrackB2Addr(78)

	// Block 1: seed an account with ALL split aux domains populated (permissions,
	// votes, unfrozenV2, frozenSupply, resource, frozenBandwidth, tronPower, frozenV2, assetV2).
	s1, err := New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	s1.SetDomainChangeSetWriter(db, 1, tcommon.Hash{0x01})
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 123_456)
	s1.FreezeV1Bandwidth(addr, 2_000_000, 100_000)
	s1.FreezeV1TronPower(addr, 3_000_000, 100_000)
	s1.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 4_000_000)
	s1.AddFreezeV2(addr, corepb.ResourceCode_ENERGY, 5_000_000)
	s1.AddUnfreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 777_000, 200_000)
	s1.AddFrozenSupply(addr, []*corepb.Account_Frozen{{FrozenBalance: 888, ExpireTime: 999}})
	s1.SetEnergyUsage(addr, 420)
	s1.SetVotes(addr, []*corepb.Vote{{VoteAddress: wAddr[:], VoteCount: 250}})
	s1.SetTRC10Balance(addr, 1_000_001, 900)
	s1.SetFreeAssetNetUsageV2(addr, "1000001", 33)
	s1.SetLatestAssetOperationTimeV2(addr, "1000001", 11)
	s1.SetPermissions(
		addr,
		&corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: addr[:], Weight: 1}},
		},
		nil,
		[]*corepb.Permission{{
			Type:           corepb.Permission_Active,
			Id:             2,
			PermissionName: "active",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: addr[:], Weight: 1}},
		}},
	)
	root1, _, err := s1.CommitWithStatsOptions(CommitOptions{
		BlockNumber: 1,
		BlockHash:   tcommon.Hash{0x01},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateTxRange(db, 1, tcommon.Hash{0x01}, 1, 1); err != nil {
		t.Fatal(err)
	}

	// Block 2: mutate the account so block 1 reconstruction goes through history!
	s2, err := New(root1, sdb)
	if err != nil {
		t.Fatal(err)
	}
	s2.SetDomainChangeSetWriter(db, 2, tcommon.Hash{0x02})
	s2.AddBalance(addr, 50_000)
	s2.SetVotes(addr, nil)
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{
		BlockNumber: 2,
		BlockHash:   tcommon.Hash{0x02},
		ParentHash:  tcommon.Hash{0x01},
	}); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateTxRange(db, 2, tcommon.Hash{0x02}, 2, 2); err != nil {
		t.Fatal(err)
	}

	// Same reader: call narrow AccountAtDomains FIRST, then full AccountAt SECOND!
	reader := NewPersistentHistoryReader(db, nil, 2)
	if err := reader.SetHotHistoryBlockRange(1, 2); err != nil {
		t.Fatal(err)
	}
	partial, err := reader.AccountAtDomains(addr, 1,
		kvdomains.AccountFrozenV2Aux,
		kvdomains.AccountFrozenBandwidthAux,
		kvdomains.AccountAssetV2,
	)
	if err != nil || partial == nil {
		t.Fatalf("AccountAtDomains(partial, 1) = (%v, %v)", partial, err)
	}
	if _, poisoned := reader.cache[reqCacheKey{kind: cacheKindAccount, addr: addr, blockNum: 1}]; poisoned {
		t.Fatal("AccountAtDomains poisoned cacheKindAccount with a partial account")
	}

	fullSameReader, err := reader.AccountAt(addr, 1)
	if err != nil || fullSameReader == nil {
		t.Fatalf("AccountAt(same reader, 1) = (%v, %v)", fullSameReader, err)
	}

	freshReader := NewPersistentHistoryReader(db, nil, 2)
	if err := freshReader.SetHotHistoryBlockRange(1, 2); err != nil {
		t.Fatal(err)
	}
	fullFreshReader, err := freshReader.AccountAt(addr, 1)
	if err != nil || fullFreshReader == nil {
		t.Fatalf("AccountAt(fresh reader, 1) = (%v, %v)", fullFreshReader, err)
	}

	if !proto.Equal(fullSameReader.Proto(), fullFreshReader.Proto()) {
		t.Fatalf("full AccountAt after AccountAtDomains mismatch:\ngot:  %+v\nwant: %+v", fullSameReader.Proto(), fullFreshReader.Proto())
	}
	pb := fullSameReader.Proto()
	if pb.GetOwnerPermission() == nil || len(pb.GetActivePermission()) != 1 {
		t.Fatalf("permissions missing after AccountAtDomains: owner=%v active=%v", pb.GetOwnerPermission(), pb.GetActivePermission())
	}
	if len(pb.GetUnfrozenV2()) != 1 || pb.GetUnfrozenV2()[0].GetUnfreezeAmount() != 777_000 {
		t.Fatalf("UnfrozenV2 missing after AccountAtDomains: %+v", pb.GetUnfrozenV2())
	}
	if len(pb.GetVotes()) != 1 || pb.GetVotes()[0].GetVoteCount() != 250 {
		t.Fatalf("Votes missing after AccountAtDomains: %+v", pb.GetVotes())
	}
	if len(pb.GetFrozenSupply()) != 1 || pb.GetFrozenSupply()[0].GetFrozenBalance() != 888 {
		t.Fatalf("FrozenSupply missing after AccountAtDomains: %+v", pb.GetFrozenSupply())
	}
	if pb.GetTronPower() == nil || pb.GetTronPower().GetFrozenBalance() != 3_000_000 {
		t.Fatalf("TronPower missing after AccountAtDomains: %+v", pb.GetTronPower())
	}
	if pb.GetAccountResource() == nil || pb.GetAccountResource().GetEnergyUsage() != 420 {
		t.Fatalf("AccountResource missing after AccountAtDomains: %+v", pb.GetAccountResource())
	}

	// Superset cache hit after full AccountAt: mutating returned AccountAtDomains
	// copy must never mutate the cached full account.
	supersetHit, err := reader.AccountAtDomains(addr, 1, kvdomains.AccountFrozenV2Aux)
	if err != nil || supersetHit == nil {
		t.Fatalf("AccountAtDomains(after full, 1) = (%v, %v)", supersetHit, err)
	}
	supersetHit.Proto().OwnerPermission = nil
	fullAfterMut, err := reader.AccountAt(addr, 1)
	if err != nil || fullAfterMut == nil || fullAfterMut.Proto().GetOwnerPermission() == nil {
		t.Fatalf("mutating AccountAtDomains copy corrupted cached full AccountAt: %+v", fullAfterMut)
	}
}

func TestWitnessVotesIndexAt_CorruptHugeCountFailsClosedNoPanic(t *testing.T) {
	cold := &trackB2ColdStub{hasCoverage: true, coverFrom: 2, coverTo: 3}
	r, db, _ := newTrackB2Fixture(t, cold, 3)

	// Write a corrupt count (1<<56, valid below math.MaxInt/21) with zero backing pages.
	hugeCount := uint64(1) << 56
	writeLatestSystemKV(t, db, kvdomains.WitnessVoteState, votesStoreIndexKey, binary.BigEndian.AppendUint64(nil, hugeCount))

	voters, err := r.VotesIndexAt(1)
	if err == nil {
		t.Fatalf("VotesIndexAt(corrupt huge count) = (%d voters, nil), want missing-page error", len(voters))
	}
	if !strings.Contains(err.Error(), "missing page 0") {
		t.Fatalf("VotesIndexAt(corrupt huge count) err = %v, want 'missing page 0'", err)
	}
	// 1 call for count + 1 bounded initial page batch (<= 64 pages), failing fast on page 0.
	if cold.keyBatchCall > 2 || cold.maxBatchKeys > 64 {
		t.Fatalf("corrupt huge count over-queried cold history: calls=%d maxBatchKeys=%d", cold.keyBatchCall, cold.maxBatchKeys)
	}
}

func TestAssetFindByName_JavaCanonicalIDAndNonUniqueParity(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash{}, NewDatabase(db))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	owner := tcommon.BytesToAddress([]byte{0x41, 0xaa})

	assets := []struct {
		id   int64
		name string
	}{
		{1000001, "ALPHA"},
		{1000002, "DUP"},
		{1000003, "DUP"},
		{1000004, "1000001"},  // name collides with asset ID 1000001!
		{1000005, "1000005"},  // name matches its own canonical ID!
		{1000006, "01000001"}, // non-canonical numeric string as literal name!
	}
	for _, a := range assets {
		if err := sdb.WriteAssetIssue(a.id, &contractpb.AssetIssueContract{
			Id:           strconv.FormatInt(a.id, 10),
			OwnerAddress: owner[:],
			Name:         []byte(a.name),
			TotalSupply:  1000,
		}); err != nil {
			t.Fatalf("WriteAssetIssue(%d): %v", a.id, err)
		}
	}

	const firstID, lastID = int64(1000001), int64(1000006)
	check := func(label string, fn func([]byte) (*contractpb.AssetIssueContract, error)) {
		t.Helper()
		// Duplicate name -> ErrNonUniqueAsset.
		if got, err := fn([]byte("DUP")); !errors.Is(err, ErrNonUniqueAsset) || got != nil {
			t.Fatalf("%s(DUP) = (%+v, %v), want (nil, ErrNonUniqueAsset)", label, got, err)
		}
		// Canonical ID matching asset 1000002 (not named "1000002") -> hits 1000002.
		if got, err := fn([]byte("1000002")); err != nil || got == nil || got.Id != "1000002" {
			t.Fatalf("%s(1000002) = (%+v, %v), want id=1000002", label, got, err)
		}
		// Non-canonical ID strings must NOT match asset 1000002.
		for _, bad := range []string{"01000002", "+1000002", " 1000002", "1000002 ", "0", "-1000002", ""} {
			if got, err := fn([]byte(bad)); err != nil || got != nil {
				t.Fatalf("%s(%q) = (%+v, %v), want (nil, nil)", label, bad, got, err)
			}
		}
		// Name matches 1000004 AND canonical ID matches 1000001 (distinct assets) -> ErrNonUniqueAsset.
		if got, err := fn([]byte("1000001")); !errors.Is(err, ErrNonUniqueAsset) || got != nil {
			t.Fatalf("%s(1000001) = (%+v, %v), want (nil, ErrNonUniqueAsset)", label, got, err)
		}
		// Name matches 1000005 AND canonical ID matches the SAME asset 1000005 -> returns 1000005.
		if got, err := fn([]byte("1000005")); err != nil || got == nil || got.Id != "1000005" {
			t.Fatalf("%s(1000005) = (%+v, %v), want id=1000005", label, got, err)
		}
		// Literal name "01000001" matches 1000006 without colliding with ID 1000001.
		if got, err := fn([]byte("01000001")); err != nil || got == nil || got.Id != "1000006" {
			t.Fatalf("%s(01000001) = (%+v, %v), want id=1000006", label, got, err)
		}
	}

	// Live head check.
	check("FindAssetIssueV2ByNameStrict", func(name []byte) (*contractpb.AssetIssueContract, error) {
		return sdb.FindAssetIssueV2ByNameStrict(firstID, lastID, name)
	})

	// Historical archive check.
	if _, _, err := sdb.CommitWithStatsOptions(CommitOptions{
		BlockNumber: 1,
		BlockHash:   tcommon.Hash{0x01},
	}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := rawdb.WriteStateTxRange(db, 1, tcommon.Hash{0x01}, 1, 1); err != nil {
		t.Fatalf("WriteStateTxRange: %v", err)
	}
	reader := NewPersistentHistoryReader(db, nil, 1)
	if err := reader.SetHotHistoryBlockRange(1, 1); err != nil {
		t.Fatal(err)
	}
	check("FindAssetIssueV2ByNameAt", func(name []byte) (*contractpb.AssetIssueContract, error) {
		return reader.FindAssetIssueV2ByNameAt(firstID, lastID, name, 1)
	})
}

func TestExchangeRangeAt_SparseIDs(t *testing.T) {
	cold := &trackB2ColdStub{hasCoverage: true, coverFrom: 2, coverTo: 3}
	r, db, _ := newTrackB2Fixture(t, cold, 3)

	creator := tcommon.BytesToAddress([]byte{0x41, 0xbb})
	for _, id := range []int64{1, 3} {
		raw, err := encodeExchange(&corepb.Exchange{
			ExchangeId:         id,
			CreatorAddress:     creator[:],
			FirstTokenId:       []byte("1000001"),
			FirstTokenBalance:  id * 100,
			SecondTokenId:      []byte("_"),
			SecondTokenBalance: id * 1000,
		})
		if err != nil {
			t.Fatalf("encodeExchange(%d): %v", id, err)
		}
		writeLatestSystemKV(t, db, kvdomains.SystemExchange, exchangeKVKey(exchangeKVDiscriminatorV2, id), raw)
	}

	// Range [2, 2] over sparse {1, 3} -> empty.
	cold.keyBatchCall = 0
	got, err := r.ListExchangesV2RangeAt(2, 2, 1)
	if err != nil || len(got) != 0 {
		t.Fatalf("ListExchangesV2RangeAt(2, 2) = (%+v, %v), want empty", got, err)
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("range [2,2] cold batch calls = %d, want 1", cold.keyBatchCall)
	}

	// Range [2, 3] -> [ID 3] only.
	r2 := NewPersistentHistoryReaderWithColdHistory(r.db, nil, 3, cold)
	if err := r2.SetHotHistoryBlockRange(1, 3); err != nil {
		t.Fatal(err)
	}
	cold.keyBatchCall = 0
	got, err = r2.ListExchangesV2RangeAt(2, 3, 1)
	if err != nil || len(got) != 1 || got[0].ExchangeId != 3 {
		t.Fatalf("ListExchangesV2RangeAt(2, 3) = (%+v, %v), want [3]", got, err)
	}
	if cold.keyBatchCall != 1 {
		t.Fatalf("range [2,3] cold batch calls = %d, want 1", cold.keyBatchCall)
	}

	// Range [1, 2] -> [ID 1] only.
	got, err = r2.ListExchangesV2RangeAt(1, 2, 1)
	if err != nil || len(got) != 1 || got[0].ExchangeId != 1 {
		t.Fatalf("ListExchangesV2RangeAt(1, 2) = (%+v, %v), want [1]", got, err)
	}
}
