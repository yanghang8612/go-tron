package net

import (
	"crypto/sha256"
	"encoding/binary"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
)

// The live handler, sync handler and producer are constructed independently.
// Share one fence per chain, including for a standalone historical importer.
// The chain owns the callbacks. Neither side of the lookup keeps it alive.
var pbftChains sync.Map // weak.Pointer[core.BlockChain] -> weak.Pointer[pbftChain]

type pbftChain struct {
	once         sync.Once
	fence        sync.RWMutex // fork (exclusive) -> persistence or outbound admission (shared)
	proofs       sync.Mutex   // serializes live and historical read/check/write
	generation   atomic.Uint64
	mu           sync.Mutex
	rewinds      []func(uint64, []int64)
	boundaries   []pbftBoundary
	observedNext int64
}

type pbftBoundary struct {
	height uint64
	before int64
}

func pbftChainFor(chain *core.BlockChain) *pbftChain {
	if chain == nil {
		return new(pbftChain)
	}
	key := weak.Make(chain)
	var c *pbftChain
	if p, ok := pbftChains.Load(key); ok {
		c = p.(weak.Pointer[pbftChain]).Value()
	}
	if c == nil {
		c = new(pbftChain)
		if p, loaded := pbftChains.LoadOrStore(key, weak.Make(c)); loaded {
			c = p.(weak.Pointer[pbftChain]).Value()
		}
	}
	c.once.Do(func() {
		chain.SetPbftForkFence(func() func() { c.fence.Lock(); return c.fence.Unlock }, c.onRewind)
		c.observedNext = chain.BufferedDPInt64("next_maintenance_time")
		chain.AddPBFTBlockHook(func(b *types.Block, epoch int64, _ bool) {
			c.observeBlock(b, epoch, chain.BufferedDPInt64("next_maintenance_time"))
		})
		runtime.AddCleanup(chain, func(k weak.Pointer[core.BlockChain]) { pbftChains.Delete(k) }, key)
	})
	return c
}

func (c *pbftChain) register(fn func(uint64, []int64)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rewinds = append(c.rewinds, fn)
}

// MaintenanceManager initializes only currentWitness on startup. Record the
// actual crossed boundary from the BLOCK hook, never next - interval. Block
// one advances the grid without rotating witnesses. Keep enough history to
// roll back a maintenance even when the new branch contains none.
func (c *pbftChain) observeBlock(b *types.Block, epoch, next int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.observedNext = next
	if b == nil || b.Number() <= 1 || epoch <= 0 || b.Timestamp() < epoch {
		return
	}
	if n := len(c.boundaries); n > 0 && c.boundaries[n-1].height >= b.Number() {
		return
	}
	c.boundaries = append(c.boundaries, pbftBoundary{b.Number(), epoch})
	if len(c.boundaries) > pbftCompletedMaxSize {
		c.boundaries = c.boundaries[1:]
	}
}

func (c *pbftChain) boundary(head *types.Block, next int64) pbftBoundary {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Head publication precedes the hook. During that interval, the
	// previous snapshot's next time is the precise outgoing epoch.
	if head != nil && head.Number() > 1 && c.observedNext > 0 && next > c.observedNext && head.Timestamp() >= c.observedNext {
		return pbftBoundary{head.Number(), c.observedNext}
	}
	if n := len(c.boundaries); n != 0 {
		return c.boundaries[n-1]
	}
	return pbftBoundary{}
}

// Called with the exclusive fence already held, only after switchFork has
// accepted the replacement. Never acquire the fence or wait on HeadStateSeq.
func (c *pbftChain) onRewind(lca uint64, removed []int64) {
	c.generation.Add(1)
	c.mu.Lock()
	for n := len(c.boundaries); n > 0 && c.boundaries[n-1].height > lca; n-- {
		c.boundaries = c.boundaries[:n-1]
	}
	callbacks := slices.Clone(c.rewinds)
	c.mu.Unlock()
	for _, fn := range callbacks {
		fn(lca, removed)
	}
}

type pbftSnapshot struct {
	head                            *types.Block
	current, previous               []tcommon.Address
	before, next, interval, solid   int64
	enabled, filter                 bool
	seq, generation, boundaryHeight uint64
}

// Readers never wait for a fork inside its deferred hooks. A transiently
// unavailable snapshot is not evidence of activation or a protocol error.
func readPbftSnapshot(chain *core.BlockChain, db ethdb.KeyValueReader) (pbftSnapshot, bool) {
	var s pbftSnapshot
	if chain == nil {
		return s, false
	}
	c := pbftChainFor(chain)
	for range 4 {
		seq := chain.HeadStateSeq()
		if seq&1 != 0 {
			runtime.Gosched()
			continue
		}
		s = pbftSnapshot{
			seq: seq, generation: c.generation.Load(),
			head:     chain.CurrentBlock(),
			current:  chain.ActiveWitnesses(),
			previous: chain.PreviousActiveWitnesses(),
			next:     chain.BufferedDPInt64("next_maintenance_time"),
			interval: chain.BufferedDPInt64("maintenance_time_interval"),
			solid:    chain.BufferedDPInt64("latest_solidified_block_num"),
			enabled:  chain.BufferedDPInt64("allow_pbft") >= 1,
			filter:   isProtoFilterEnabled(chain),
		}
		boundary := c.boundary(s.head, s.next)
		s.before, s.boundaryHeight = boundary.before, boundary.height
		if db != nil && len(s.current) == 0 {
			s.current = rawdb.ReadShuffledWitnesses(db)
		}
		if db != nil && s.before > 0 && len(s.previous) == 0 {
			s.previous = rawdb.ReadPreviousShuffledWitnesses(db)
		}
		if chain.HeadStateSeq() == seq && s.head != nil {
			return s, true
		}
	}
	return pbftSnapshot{}, false
}

// Bind even negative dedup entries to the schedule that rejected them.
// A recovery finishing just after a rotation or rewind cannot suppress
// fresh validation on the replacement schedule.
func (s pbftSnapshot) rawKey(payload []byte) [32]byte {
	var prefix [16]byte
	binary.BigEndian.PutUint64(prefix[:8], s.generation)
	binary.BigEndian.PutUint64(prefix[8:], uint64(s.next))
	h := sha256.New()
	h.Write(prefix[:])
	h.Write(payload)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// blockEpoch reports an exact epoch only where the observed boundary
// establishes it. Startup intentionally has no inferred previous epoch.
func (s pbftSnapshot) blockEpoch(n uint64) (int64, bool) {
	if s.head == nil || n > s.head.Number() {
		return 0, false
	}
	if s.before > 0 {
		if n == s.boundaryHeight {
			return s.before, true
		}
		if n > s.boundaryHeight {
			return s.next, true
		}
	}
	if n == s.head.Number() {
		return s.next, true
	}
	return 0, false
}

func (s pbftSnapshot) witnesses(epoch int64) []tcommon.Address {
	if epoch > 0 && epoch <= s.before {
		return s.previous
	}
	return s.current
}

func (s pbftSnapshot) active(sticky *atomic.Bool) bool {
	if sticky != nil && sticky.Load() {
		return true
	}
	if s.head == nil || !s.enabled {
		return false
	}
	if sticky != nil && s.solid >= 0 && uint64(s.solid) >= s.head.Number() {
		sticky.Store(true)
	}
	return true
}

type pbftLifecycle struct {
	dispatchMu sync.Mutex
	stopped    atomic.Bool
	started    bool
	quit       chan struct{}
	wg         sync.WaitGroup
}

func (l *pbftLifecycle) start(loop func()) error {
	l.dispatchMu.Lock()
	defer l.dispatchMu.Unlock()
	if l.started || l.stopped.Load() {
		return nil
	}
	l.started = true
	if loop != nil {
		l.wg.Add(1)
		go func() { defer l.wg.Done(); loop() }()
	}
	return nil
}

func (l *pbftLifecycle) enter() bool {
	l.dispatchMu.Lock()
	defer l.dispatchMu.Unlock()
	if l.stopped.Load() {
		return false
	}
	l.wg.Add(1)
	return true
}

func (l *pbftLifecycle) Stop() error {
	l.dispatchMu.Lock()
	if !l.stopped.Swap(true) && l.quit != nil {
		close(l.quit)
	}
	l.dispatchMu.Unlock()
	l.wg.Wait()
	return nil
}

const pbftRetryLimit = 5

func (l *pbftLifecycle) after(delay time.Duration, fn func()) {
	if !l.enter() {
		return
	}
	go func() {
		defer l.wg.Done()
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-l.quit:
		case <-timer.C:
			if !l.stopped.Load() {
				fn()
			}
		}
	}()
}
