package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type gatedHistoryMemoCold struct {
	mu           sync.Mutex
	rows         []*rawdb.StateDomainChange
	pointCalls   atomic.Int64
	mixedCalls   atomic.Int64
	mixedQueries atomic.Int64
	blockFirst   chan struct{}
	firstEntered chan struct{}
	firstOnce    sync.Once
}

func (c *gatedHistoryMemoCold) match(start, end uint64, q snapshots.StateHistoryQuery) *rawdb.StateDomainChange {
	var best *rawdb.StateDomainChange
	for _, row := range c.rows {
		if row.TxNum < start || row.TxNum > end || row.FlatDomain != q.FlatDomain || row.Owner != q.Owner {
			continue
		}
		if q.FlatDomain == rawdb.StateFlatDomainKVLatest && (row.Generation != q.Generation || row.Domain != q.Domain || !bytes.Equal(row.Key, q.Key)) {
			continue
		}
		if best == nil || stateDomainChangeLess(row, best) {
			best = row
		}
	}
	return cloneHistoryDomainChange(best)
}

func (c *gatedHistoryMemoCold) FirstStateDomainChangesByKeysContext(ctx context.Context, start, end uint64, flat rawdb.StateFlatDomain, owner common.Address, gen uint64, domain kvdomains.KVDomain, keys [][]byte) (map[string]*rawdb.StateDomainChange, error) {
	c.pointCalls.Add(1)
	if c.blockFirst != nil {
		var isFirst bool
		c.firstOnce.Do(func() {
			isFirst = true
			if c.firstEntered != nil {
				close(c.firstEntered)
			}
		})
		if isFirst {
			select {
			case <-c.blockFirst:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make(map[string]*rawdb.StateDomainChange, len(keys))
	for _, key := range keys {
		if row := c.match(start, end, snapshots.StateHistoryQuery{FlatDomain: flat, Owner: owner, Generation: gen, Domain: domain, Key: key}); row != nil {
			out[string(key)] = row
		}
	}
	return out, nil
}

func (c *gatedHistoryMemoCold) FirstStateDomainChangesContext(ctx context.Context, start, end uint64, queries []snapshots.StateHistoryQuery) ([]*rawdb.StateDomainChange, error) {
	c.mixedCalls.Add(1)
	c.mixedQueries.Add(int64(len(queries)))
	if c.blockFirst != nil {
		var isFirst bool
		c.firstOnce.Do(func() {
			isFirst = true
			if c.firstEntered != nil {
				close(c.firstEntered)
			}
		})
		if isFirst {
			select {
			case <-c.blockFirst:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]*rawdb.StateDomainChange, len(queries))
	for i, q := range queries {
		out[i] = c.match(start, end, q)
	}
	return out, nil
}

func (c *gatedHistoryMemoCold) FirstStateDomainChanges(start, end uint64, queries []snapshots.StateHistoryQuery) ([]*rawdb.StateDomainChange, error) {
	return c.FirstStateDomainChangesContext(context.Background(), start, end, queries)
}

func (c *gatedHistoryMemoCold) LatestStateDomainChange(uint64, rawdb.StateFlatDomain, common.Address, uint64, kvdomains.KVDomain, []byte) (*rawdb.StateDomainChange, error) {
	return nil, nil
}

func (c *gatedHistoryMemoCold) IterateStateDomainChanges(uint64, uint64, func(*rawdb.StateDomainChange) (bool, error)) error {
	return nil
}

func TestSharedHistoryFirstMemoSingleflightDeduplicatesConcurrentReads(t *testing.T) {
	owner := testAddr(0x81)
	cold := &gatedHistoryMemoCold{
		rows: []*rawdb.StateDomainChange{
			{BlockNum: 2, TxNum: 2, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, PrevExists: true, Prev: []byte("shared-val")},
		},
		blockFirst:   make(chan struct{}),
		firstEntered: make(chan struct{}),
	}
	shared := NewSharedHistoryFirstMemo()

	const workers = 8
	results := make([][]byte, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			r := newHistoryMemoReader(t, nil, true)
			r.coldHistory = cold
			r.SetSharedFirstMemo(shared)
			ch, err := r.firstStateDomainChangeByKey(1, 3, rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
			if err != nil {
				errs[i] = err
				return
			}
			if ch == nil {
				errs[i] = errors.New("nil change")
				return
			}
			results[i] = append([]byte(nil), ch.Prev...)
			// Mutate returned slice to confirm clone isolation across workers.
			ch.Prev[0] = byte('A' + i)
		}()
	}

	<-cold.firstEntered
	time.Sleep(15 * time.Millisecond)
	close(cold.blockFirst)
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d err: %v", i, errs[i])
		}
		if string(results[i]) != "shared-val" {
			t.Fatalf("worker %d got %q, want shared-val", i, results[i])
		}
	}
	if got := cold.pointCalls.Load(); got != 1 {
		t.Fatalf("cold point calls = %d, want 1 (singleflight dedup)", got)
	}
}

func TestSharedHistoryFirstMemoLeaderCancellationDoesNotPoisonWaiter(t *testing.T) {
	owner := testAddr(0x82)
	cold := &gatedHistoryMemoCold{
		rows: []*rawdb.StateDomainChange{
			{BlockNum: 2, TxNum: 2, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, PrevExists: true, Prev: []byte("healthy-val")},
		},
		blockFirst:   make(chan struct{}),
		firstEntered: make(chan struct{}),
	}
	shared := NewSharedHistoryFirstMemo()

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderReader := newHistoryMemoReader(t, nil, true)
	leaderReader.coldHistory = cold
	leaderReader.SetSharedFirstMemo(shared)
	leaderReader.SetContext(leaderCtx)

	followerReader := newHistoryMemoReader(t, nil, true)
	followerReader.coldHistory = cold
	followerReader.SetSharedFirstMemo(shared)
	followerReader.SetContext(context.Background())

	leaderDone := make(chan error, 1)
	go func() {
		_, err := leaderReader.firstStateDomainChangeByKey(1, 3, rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
		leaderDone <- err
	}()

	<-cold.firstEntered
	followerDone := make(chan struct {
		val string
		err error
	}, 1)
	go func() {
		ch, err := followerReader.firstStateDomainChangeByKey(1, 3, rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
		val := ""
		if ch != nil {
			val = string(ch.Prev)
		}
		followerDone <- struct {
			val string
			err error
		}{val: val, err: err}
	}()

	time.Sleep(15 * time.Millisecond)
	cancelLeader()

	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader err = %v, want context.Canceled", err)
	}
	res := <-followerDone
	if res.err != nil || res.val != "healthy-val" {
		t.Fatalf("follower = (%q, %v), want (healthy-val, nil)", res.val, res.err)
	}
}

func TestSharedHistoryFirstMemoConcurrentPrefetchNoDeadlock(t *testing.T) {
	a, b, c := testAddr(0x83), testAddr(0x84), testAddr(0x85)
	cold := &gatedHistoryMemoCold{
		rows: []*rawdb.StateDomainChange{
			{BlockNum: 2, TxNum: 2, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a, PrevExists: true, Prev: []byte("A")},
			{BlockNum: 2, TxNum: 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: b, PrevExists: true, Prev: []byte("B")},
			{BlockNum: 2, TxNum: 2, Seq: 3, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: c, PrevExists: true, Prev: []byte("C")},
		},
	}
	shared := NewSharedHistoryFirstMemo()
	qa := snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a}
	qb := snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: b}
	qc := snapshots.StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: c}

	plans := [][]snapshots.StateHistoryQuery{
		{qa, qb},
		{qb, qa},
		{qa, qb, qc},
		{qc, qb, qa},
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(plans)*4)
	for round := 0; round < 4; round++ {
		for _, plan := range plans {
			plan := plan
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := newHistoryMemoReader(t, nil, true)
				r.coldHistory = cold
				r.SetSharedFirstMemo(shared)
				if err := r.prefetchFirst(1, 3, plan); err != nil {
					errs <- err
					return
				}
				for _, q := range plan {
					ch, ok := r.memoFirst(1, 3, q)
					if !ok || ch == nil {
						errs <- errors.New("missing prefetched key in reader memo")
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := cold.mixedQueries.Load(); got != 3 {
		t.Fatalf("total cold mixed queries across 16 overlapping prefetches = %d, want 3", got)
	}
}

func TestPrefetchExecutionWithOptionsSubContractsAndSkipSystemDP(t *testing.T) {
	caller := testAddr(0x86)
	proxy := testAddr(0x87)
	impl := testAddr(0x88)
	underlying := testAddr(0x89)
	encodeEnv := func(gen uint64) []byte {
		return encodeStateAccountV2Fields(StateAccountVersion, []byte{1}, EmptyKVRoot, gen, common.Hash{})
	}
	cold := &historyMemoCold{
		rows: []*rawdb.StateDomainChange{
			{BlockNum: 2, TxNum: 2, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: proxy, PrevExists: true, Prev: encodeEnv(2)},
			{BlockNum: 2, TxNum: 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: impl, PrevExists: true, Prev: encodeEnv(3)},
			{BlockNum: 2, TxNum: 2, Seq: 3, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: underlying, PrevExists: true, Prev: encodeEnv(4)},
			{BlockNum: 2, TxNum: 2, Seq: 4, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: proxy, Generation: 2, Domain: kvdomains.ContractMetadata, Key: contractMetaKVKey, PrevExists: true, Prev: []byte("proxy-meta")},
			{BlockNum: 2, TxNum: 2, Seq: 5, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: impl, Generation: 3, Domain: kvdomains.ContractMetadata, Key: contractMetaKVKey, PrevExists: true, Prev: []byte("impl-meta")},
			{BlockNum: 2, TxNum: 2, Seq: 6, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: underlying, Generation: 4, Domain: kvdomains.ContractMetadata, Key: contractMetaKVKey, PrevExists: true, Prev: []byte("usdt-meta")},
		},
	}
	r := newHistoryMemoReader(t, cold, true)
	err := r.PrefetchExecutionWithOptionsAt(1, caller, proxy, []int32{27, 35}, ExecutionPrefetchOptions{
		SubContracts: []common.Address{impl, underlying, proxy, impl, common.SystemAccountAddress},
		SkipSystemDP: true,
	})
	if err != nil {
		t.Fatalf("PrefetchExecutionWithOptionsAt: %v", err)
	}
	if cold.mixed != 2 {
		t.Fatalf("expected 2 mixed passes (Stage 1 accounts + Stage 2 metadata), got %d", cold.mixed)
	}
	// Stage 1 must include proxy, impl, underlying, caller — and omit SystemAccountAddress.
	stage1 := make(map[common.Address]bool)
	for _, q := range cold.plans[0] {
		stage1[q.Owner] = true
	}
	if stage1[common.SystemAccountAddress] {
		t.Fatal("Stage 1 unexpectedly prefetched SystemAccountAddress when SkipSystemDP=true")
	}
	for _, want := range []common.Address{proxy, impl, underlying, caller} {
		if !stage1[want] {
			t.Fatalf("Stage 1 missing expected owner %x", want)
		}
	}
	// Stage 2 must include ContractMetadata for proxy + impl + underlying, and zero System DP/ForkVote keys.
	stage2Meta := make(map[common.Address]bool)
	for _, q := range cold.plans[1] {
		if q.Domain == kvdomains.SystemDynamicProperty || q.Domain == kvdomains.SystemForkVote {
			t.Fatalf("Stage 2 unexpectedly prefetched system key domain=%v when SkipSystemDP=true", q.Domain)
		}
		if q.Domain == kvdomains.ContractMetadata {
			stage2Meta[q.Owner] = true
		}
	}
	for _, want := range []common.Address{proxy, impl, underlying} {
		if !stage2Meta[want] {
			t.Fatalf("Stage 2 missing ContractMetadata for %x", want)
		}
	}
}

func TestPrefetchBlockTraceAtSkipsUnnecessaryPermissionsAndFastPathRuntimeState(t *testing.T) {
	witness := testAddr(0x91)
	sender := testAddr(0x92)
	recipient := testAddr(0x93)
	contractAddr := testAddr(0x94)
	permUpdater := testAddr(0x95)

	encodeEnv := func(gen uint64) []byte {
		return encodeStateAccountV2Fields(StateAccountVersion, []byte{1}, EmptyKVRoot, gen, common.Hash{})
	}
	cold := &historyMemoCold{
		rows: []*rawdb.StateDomainChange{
			{BlockNum: 2, TxNum: 2, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.SystemAccountAddress, PrevExists: true, Prev: encodeEnv(1)},
			{BlockNum: 2, TxNum: 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: witness, PrevExists: true, Prev: encodeEnv(1)},
			{BlockNum: 2, TxNum: 2, Seq: 3, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: sender, PrevExists: true, Prev: encodeEnv(1)},
			{BlockNum: 2, TxNum: 2, Seq: 4, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: contractAddr, PrevExists: true, Prev: encodeEnv(2)},
			{BlockNum: 2, TxNum: 2, Seq: 5, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: permUpdater, PrevExists: true, Prev: encodeEnv(1)},
		},
	}
	r := newHistoryMemoReader(t, cold, true)
	// Head state has no ContractRuntimeState row for contractAddr -> fast path proves absence.
	r.latest = &recordingHotStateLatestReader{
		account: map[common.Address][]byte{
			common.SystemAccountAddress: encodeEnv(1),
			contractAddr:                encodeEnv(2),
		},
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 2, WitnessAddress: witness[:]},
		},
		Transactions: []*corepb.Transaction{
			makePrefetchTestTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: sender[:], ToAddress: recipient[:], Amount: 10,
			}),
			makePrefetchTestTx(t, corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{
				OwnerAddress: sender[:], ContractAddress: contractAddr[:],
			}),
			makePrefetchTestTx(t, corepb.Transaction_Contract_AccountPermissionUpdateContract, &contractpb.AccountPermissionUpdateContract{
				OwnerAddress: permUpdater[:],
			}),
		},
	})
	if err := r.PrefetchBlockTraceAt(1, blk, 0, []int32{27}); err != nil {
		t.Fatalf("PrefetchBlockTraceAt: %v", err)
	}
	if cold.mixed != 2 {
		t.Fatalf("expected 2 mixed passes, got %d", cold.mixed)
	}
	for _, q := range cold.plans[1] {
		if q.Domain == kvdomains.ContractRuntimeState && q.Owner == contractAddr {
			t.Fatal("Stage 2 unexpectedly prefetched ContractRuntimeState despite head absence fast path")
		}
		if q.Domain == kvdomains.AccountPermissionAux && (q.Owner == sender || q.Owner == witness) {
			t.Fatalf("Stage 2 unexpectedly prefetched AccountPermissionAux for non-permission-update owner %x", q.Owner)
		}
	}
}

func TestDynamicPropertiesAttachTVMLazyLoader(t *testing.T) {
	f := newHistoryFixture(t)
	var feeBuf, burnBuf [8]byte
	binary.BigEndian.PutUint64(feeBuf[:], 420)
	binary.BigEndian.PutUint64(burnBuf[:], 777_888)
	f.applyBlock(common.Hash{1}, func(s *StateDB) {
		s.CreateAccount(common.SystemAccountAddress, 0)
		_ = s.SetAccountKV(common.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("energy_fee"), feeBuf[:])
		_ = s.SetAccountKV(common.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("burn_trx_amount"), burnBuf[:])
	})
	dp, err := LoadTVMExecutionDynamicPropertiesStrict(f.disk, f.state)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate serving a cloned DP from solidifiedTVMContextCache and re-attaching lazyLoader.
	cloned := dp.Copy()
	if cloned.lazyLoader != nil {
		t.Fatal("Copy() must clear lazyLoader so cached DP retains no StateDB reference")
	}
	cloned.AttachTVMLazyLoader(f.state)
	if got := cloned.EnergyFee(); got != 420 {
		t.Fatalf("EnergyFee = %d, want 420", got)
	}
	if got, ok := cloned.Get("burn_trx_amount"); !ok || got != 777_888 {
		t.Fatalf("lazy Get(burn_trx_amount) = (%d, %v), want (777888, true)", got, ok)
	}
	if err := cloned.LazyError(); err != nil {
		t.Fatalf("unexpected LazyError: %v", err)
	}
}

func TestStateDBLoadedContractAddresses(t *testing.T) {
	f := newHistoryFixture(t)
	eoa := testAddr(0xa1)
	entry := testAddr(0xa2)
	sub1 := testAddr(0xa3)
	sub2 := testAddr(0xa4)
	f.applyBlock(common.Hash{1}, func(s *StateDB) {
		s.CreateAccount(eoa, corepb.AccountType_Normal)
		s.AddBalance(eoa, 100)
		s.CreateAccount(entry, corepb.AccountType_Contract)
		s.SetCode(entry, []byte{0x60, 0x00})
		s.CreateAccount(sub1, corepb.AccountType_Contract)
		s.SetCode(sub1, []byte{0x60, 0x01})
		s.CreateAccount(sub2, corepb.AccountType_Contract)
		s.SetCode(sub2, []byte{0x60, 0x02})
	})
	s, err := f.state.Copy()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.GetBalance(eoa)
	_, _ = s.GetCodeAndHashReadOnly(entry)
	_, _ = s.GetCodeAndHashReadOnly(sub2)
	_, _ = s.GetCodeAndHashReadOnly(sub1)

	got := s.LoadedContractAddresses(eoa, entry)
	if len(got) != 2 || got[0] != sub1 || got[1] != sub2 {
		t.Fatalf("LoadedContractAddresses = %x, want [%x, %x]", got, sub1, sub2)
	}
}
