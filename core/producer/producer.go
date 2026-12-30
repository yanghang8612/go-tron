package producer

import (
	"crypto/ecdsa"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	"github.com/tronprotocol/go-tron/params"
)

var log = gtronlog.NewModule("core/producer")

// Miner holds the signing credentials for a single Super Representative account
// produced by a Producer instance (mirroring java-tron Param.Miner).
type Miner struct {
	WitnessAddr tcommon.Address
	SignerAddr  tcommon.Address
	Key         *ecdsa.PrivateKey
	PQ          *core.PQSigner // exclusive with Key
}

// Producer drives block production on a DPoS schedule for one or more SR miners.
type Producer struct {
	chain  *core.BlockChain
	pool   *txpool.TxPool
	engine *dpos.DPoS

	minersMu           sync.RWMutex
	miners             map[tcommon.Address]Miner
	primaryWitnessAddr tcommon.Address

	// Consensus production safety gates matching java-tron DposTask +
	// StateManager: sync-caught-up gate, active-sync callback, backup
	// Master/Slave coordination, and duplicate witness self-pause state.
	needSyncCheck           atomic.Bool
	isSyncingFn             func() bool
	backup                  *BackupManager
	nowMsFn                 func() int64
	minParticipationRate    int
	minParticipationRateSet bool
	produceTimeoutPercent   int

	stateMu         sync.Mutex
	lastSelfBlockID types.BlockID
	dupBlockCount   int64
	dupBlockTimeMs  int64

	lastProducedSlot int64
	loggedWitnessErr bool

	// Warning aggregation state is owned by the producer loop goroutine. It
	// changes logging only; every 500ms production retry still runs unchanged.
	lowParticipationActive          bool
	lowParticipationSince           time.Time
	lowParticipationLastSlot        int64
	lowParticipationSkippedSlots    uint64
	lowParticipationRetrySuppressed uint64
	lowParticipationLastSummary     time.Time
	productionFailureActive         bool
	productionFailureSince          time.Time
	productionFailureLastSlot       int64
	productionFailureSlots          uint64
	productionFailureSuppressed     uint64
	productionFailureLastSummary    time.Time

	quit     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	// BlockCallback is called after a new block is produced and inserted.
	// Used by the P2P layer to broadcast the block to peers.
	BlockCallback func(block *types.Block)
}

const producerWarningSummaryInterval = 10 * time.Minute

func New(chain *core.BlockChain, pool *txpool.TxPool, engine *dpos.DPoS, witnessKey *ecdsa.PrivateKey) *Producer {
	signerAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	return newProducer(chain, pool, engine, Miner{WitnessAddr: signerAddr, SignerAddr: signerAddr, Key: witnessKey})
}

// NewWithPQ creates a PQ-only producer. A zero witness uses the signer's address.
func NewWithPQ(chain *core.BlockChain, pool *txpool.TxPool, engine *dpos.DPoS, witness tcommon.Address, signer core.PQSigner) (*Producer, error) {
	miner, err := pqMiner(witness, signer)
	if err != nil {
		return nil, err
	}
	return newProducer(chain, pool, engine, miner), nil
}

func pqMiner(witness tcommon.Address, signer core.PQSigner) (Miner, error) {
	if signer.Sign == nil {
		return Miner{}, fmt.Errorf("missing PQ signing callback")
	}
	addr, err := pq.Address(signer.Scheme, signer.PublicKey)
	if err != nil {
		return Miner{}, err
	}
	if witness == (tcommon.Address{}) {
		witness = addr
	}
	signer.PublicKey = append([]byte(nil), signer.PublicKey...)
	return Miner{WitnessAddr: witness, SignerAddr: addr, PQ: &signer}, nil
}

func newProducer(chain *core.BlockChain, pool *txpool.TxPool, engine *dpos.DPoS, miner Miner) *Producer {
	return &Producer{
		chain:                   chain,
		pool:                    pool,
		engine:                  engine,
		miners:                  map[tcommon.Address]Miner{miner.WitnessAddr: miner},
		primaryWitnessAddr:      miner.WitnessAddr,
		minParticipationRate:    params.MinParticipationRate,
		minParticipationRateSet: true,
		produceTimeoutPercent:   params.BlockProduceTimeoutPercent,
		quit:                    make(chan struct{}),
	}
}

// SetWitnessAddress overrides the primary SR account address stamped into
// produced block headers, allowing a delegated witness_permission key to sign
// blocks on behalf of addr (matching java-tron Param.Miner).
// Must be called before Start.
func (p *Producer) SetWitnessAddress(addr tcommon.Address) {
	if p == nil || addr == (tcommon.Address{}) {
		return
	}
	p.minersMu.Lock()
	defer p.minersMu.Unlock()
	if m, ok := p.miners[p.primaryWitnessAddr]; ok {
		delete(p.miners, p.primaryWitnessAddr)
		m.WitnessAddr = addr
		p.miners[addr] = m
	}
	p.primaryWitnessAddr = addr
}

// AddMiner registers an additional SR miner (witnessAddr + signing key) on this
// Producer so a single process can produce blocks for multiple SRs (matching
// java-tron Param.miners). If witnessAddr is zero, it defaults to the address
// derived from key.
func (p *Producer) AddMiner(witnessAddr tcommon.Address, key *ecdsa.PrivateKey) {
	if p == nil || key == nil {
		return
	}
	signerAddr := crypto.PubkeyToAddress(&key.PublicKey)
	if witnessAddr == (tcommon.Address{}) {
		witnessAddr = signerAddr
	}
	p.registerMiner(Miner{WitnessAddr: witnessAddr, SignerAddr: signerAddr, Key: key})
}

// AddPQMiner registers a PQ-only witness. A disabled scheme skips the slot.
func (p *Producer) AddPQMiner(witness tcommon.Address, signer core.PQSigner) error {
	miner, err := pqMiner(witness, signer)
	if err != nil {
		return err
	}
	p.registerMiner(miner)
	return nil
}

func (p *Producer) registerMiner(miner Miner) {
	p.minersMu.Lock()
	defer p.minersMu.Unlock()
	if p.miners == nil {
		p.miners = make(map[tcommon.Address]Miner)
	}
	p.miners[miner.WitnessAddr] = miner
}

// Miners returns a snapshot of all SR miners configured on this Producer.
func (p *Producer) Miners() []Miner {
	if p == nil {
		return nil
	}
	p.minersMu.RLock()
	defer p.minersMu.RUnlock()
	out := make([]Miner, 0, len(p.miners))
	for _, m := range p.miners {
		if m.PQ != nil {
			signer := *m.PQ
			signer.PublicKey = append([]byte(nil), signer.PublicKey...)
			m.PQ = &signer
		}
		out = append(out, m)
	}
	return out
}

func (p *Producer) lookupMiner(witnessAddr tcommon.Address) (Miner, bool) {
	if p == nil {
		return Miner{}, false
	}
	p.minersMu.RLock()
	defer p.minersMu.RUnlock()
	m, ok := p.miners[witnessAddr]
	return m, ok
}

// SetBackupManager installs an optional Master/Slave backup coordinator
// (matching java-tron BackupManager + BlockHandleImpl.getState). Must be called
// before Start.
func (p *Producer) SetBackupManager(bm *BackupManager) {
	if p == nil {
		return
	}
	p.backup = bm
}

// SetNeedSyncCheck enables or disables the java-tron DposTask sync-caught-up
// gate (do not produce until SlotTime(1) >= now).
func (p *Producer) SetNeedSyncCheck(enabled bool) {
	if p == nil {
		return
	}
	p.needSyncCheck.Store(enabled)
}

// SetMinParticipationRate configures the minimum rolling 128-slot fill rate
// percentage (0..100) required to produce blocks (java-tron
// node.minParticipationRate). Must be called before Start.
func (p *Producer) SetMinParticipationRate(pct int) {
	if p == nil {
		return
	}
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}
	p.minParticipationRate = pct
	p.minParticipationRateSet = true
}

func (p *Producer) minParticipationRatePct() int {
	if p != nil && p.minParticipationRateSet {
		return p.minParticipationRate
	}
	return params.MinParticipationRate
}

// SetProduceTimeoutPercent configures the percentage (30..100) of the 1500ms
// half-slot window allowed for transaction packing (java-tron
// NodeConfig.java:422-428 clamps node.blockProducedTimeOut to [30, 100],
// default 50 = 750ms). Must be called before Start.
func (p *Producer) SetProduceTimeoutPercent(pct int) {
	if p == nil {
		return
	}
	if pct < 30 {
		pct = 30
	} else if pct > 100 {
		pct = 100
	}
	p.produceTimeoutPercent = pct
}

func (p *Producer) produceTimeoutPct() int {
	if p != nil && p.produceTimeoutPercent > 0 {
		return p.produceTimeoutPercent
	}
	return params.BlockProduceTimeoutPercent
}

// SetSyncingFunc installs an optional predicate reporting whether the P2P sync
// service is currently catching up. Must be called before Start.
func (p *Producer) SetSyncingFunc(fn func() bool) {
	if p == nil {
		return
	}
	p.isSyncingFn = fn
}

func (p *Producer) nowMs() int64 {
	if p != nil && p.nowMsFn != nil {
		return p.nowMsFn()
	}
	return time.Now().UnixMilli()
}

// ObserveBlock feeds every accepted block into the duplicate-witness detector,
// mirroring java-tron StateManager.receiveBlock. If another node produces a
// recent block claiming any of p's configured SR addresses, this producer
// pauses for one full SR cycle (27 * 3s = 81s) to prevent double-signing.
func (p *Producer) ObserveBlock(block *types.Block) {
	if p == nil || block == nil {
		return
	}
	id := block.ID()
	p.stateMu.Lock()
	if id == p.lastSelfBlockID {
		p.stateMu.Unlock()
		return
	}
	p.stateMu.Unlock()

	if p.needSyncCheck.Load() {
		return
	}
	now := p.nowMs()
	if now-block.Timestamp() > int64(params.BlockProducedInterval) {
		return
	}
	witnessAddr := block.WitnessAddress()
	if _, ok := p.lookupMiner(witnessAddr); !ok {
		return
	}
	// Mirror java-tron StateManager.receiveBlock (lines 87-90): when this node
	// is not backup MASTER, mark dupBlockCount = 1 and return.
	if p.backup != nil && !p.backup.IsMaster() {
		p.stateMu.Lock()
		p.dupBlockCount = 1
		p.stateMu.Unlock()
		return
	}

	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	if id == p.lastSelfBlockID {
		return
	}
	// Deterministic tie-breaker matching java-tron StateManager.receiveBlock
	// (lines 92-95): when two instances race, the higher BlockID stays active
	// while the lower pauses so at least one node keeps producing.
	if p.lastSelfBlockID != (types.BlockID{}) && p.lastSelfBlockID.Hash.Hex() > id.Hash.Hex() {
		return
	}
	p.dupBlockCount = 1
	p.dupBlockTimeMs = now
	log.Warn("Duplicate witness block observed; pausing production",
		"witness", witnessAddr,
		"number", block.Number(),
		"hash", block.Hash())
}

// isDupWitness reports whether production is currently paused due to a
// recently observed duplicate witness block (java-tron StateManager.isDupWitness).
func (p *Producer) isDupWitness(now int64) bool {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	if p.dupBlockCount == 0 {
		return false
	}
	blockCycle := int64(params.BlockProducedInterval) * int64(params.MaxActiveWitnessNum)
	if now-p.dupBlockTimeMs > p.dupBlockCount*blockCycle {
		p.dupBlockCount = 0
		return false
	}
	return true
}

func (p *Producer) Start() error {
	p.wg.Add(1)
	go p.loop()
	p.minersMu.RLock()
	primary := p.primaryWitnessAddr
	minerCount := len(p.miners)
	p.minersMu.RUnlock()
	log.Info("Block producer started",
		"witness", fmt.Sprintf("%x", primary[:6]),
		"miners", minerCount)
	return nil
}

func (p *Producer) Stop() error {
	p.stopOnce.Do(func() {
		close(p.quit)
		p.wg.Wait()
		log.Info("Block producer stopped")
	})
	return nil
}

// nextSlotWakeDelay computes the exact duration until the next wake.
// While needSyncCheck is active, polls every 1s (matching java-tron
// DposTask.java:53-63) so a caught-up SR clears the gate between slot
// boundaries instead of missing a full 3s turn. Once caught up, wakes at the
// exact 3-second DPoS slot boundary relative to genesis.
func (p *Producer) nextSlotWakeDelay() time.Duration {
	if p.needSyncCheck.Load() {
		return time.Second
	}
	now := p.nowMs()
	genesisTime := p.chain.GenesisTimestamp()
	interval := int64(params.BlockProducedInterval)
	offset := (now - genesisTime) % interval
	if offset < 0 {
		offset += interval
	}
	remain := interval - offset
	if remain <= 0 {
		remain = interval
	}
	return time.Duration(remain) * time.Millisecond
}

func (p *Producer) loop() {
	defer p.wg.Done()
	timer := time.NewTimer(p.nextSlotWakeDelay())
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			p.tryProduceBlock()
			timer.Reset(p.nextSlotWakeDelay())
		case <-p.quit:
			return
		}
	}
}

func (p *Producer) tryProduceBlock() {
	p.tryProduceBlockWithSeq(p.chain.HeadStateSeq)
}

func (p *Producer) tryProduceBlockWithSeq(headStateSeq func() uint64) {
	now := p.nowMs()
	genesisTime := p.chain.GenesisTimestamp()
	interval := int64(params.BlockProducedInterval)

	// Sync-caught-up gate (java-tron DposTask.java:54-56): stay idle while
	// syncing or until the chain head catches up to the current wall clock.
	if p.isSyncingFn != nil && p.isSyncingFn() {
		return
	}
	// Settle any in-flight async commit before reading head / dynProps /
	// activeWitnesses so the pre-check never observes a stale StateFlag=1 or
	// pre-maintenance witness schedule and falsely skips a valid slot.
	p.chain.WaitForCommitSettled()

	var (
		head      *types.Block
		dp        *state.DynamicProperties
		headSlot  int64
		scheduled tcommon.Address
		schedErr  error
	)
	// Align to slot boundary relative to genesis with +50ms early-wake
	// tolerance matching java-tron DposTask.java:103 (dposSlot.getSlot(now + 50)).
	slotTimestamp := ((now+50-genesisTime)/interval)*interval + genesisTime

	// Check duplicate production
	currentSlot := dpos.AbsoluteSlot(slotTimestamp, genesisTime)
	if currentSlot <= p.lastProducedSlot {
		return
	}

	// Read (head, dynProps, activeWitnesses/schedule) as a seqlock-consistent
	// snapshot so a concurrent block publication (especially at a maintenance
	// boundary) cannot tear head vs StateFlag vs activeWitnesses.
	consistent := false
	for attempt := 0; attempt < 8; attempt++ {
		seq1 := headStateSeq()
		if seq1&1 != 0 {
			runtime.Gosched()
			continue
		}
		head = p.chain.CurrentBlock()
		if head == nil {
			return
		}
		dp = p.chain.DynProps()
		headSlot = productionSlotForTimestamp(p.chain, slotTimestamp)
		if headSlot > 0 {
			scheduled, schedErr = p.engine.GetScheduledWitness(headSlot)
		}
		seq2 := headStateSeq()
		if seq1 == seq2 {
			consistent = true
			break
		}
		runtime.Gosched()
	}
	if !consistent || head == nil {
		return
	}
	if p.needSyncCheck.Load() {
		wasMaintenance := dp != nil && dp.StateFlag() == 1
		skipSlots := dp.MaintenanceSkipSlots()
		firstSlotTime := dpos.SlotTime(1, head.Timestamp(), genesisTime, wasMaintenance, skipSlots)
		if firstSlotTime < now {
			return
		}
		p.needSyncCheck.Store(false)
	}

	// CLOCK_ERROR gate (java-tron StateManager.java:40-42).
	if now < head.Timestamp() {
		return
	}

	// BACKUP_IS_NOT_MASTER gate (java-tron StateManager.java:44-47).
	if p.backup != nil && !p.backup.IsMaster() {
		return
	}

	// DUP_WITNESS gate (java-tron StateManager.java:49-51).
	if p.isDupWitness(now) {
		return
	}

	// Check if this is our slot
	if headSlot <= 0 {
		return
	}

	if schedErr != nil {
		if !p.loggedWitnessErr {
			log.Warn("Cannot get scheduled witness", "slot", currentSlot, "headSlot", headSlot, "err", schedErr)
			p.loggedWitnessErr = true
		}
		return
	}
	if p.loggedWitnessErr {
		log.Info("Scheduled witness lookup recovered", "slot", currentSlot, "headSlot", headSlot)
		p.loggedWitnessErr = false
	}
	miner, ok := p.lookupMiner(scheduled)
	if !ok {
		return
	}

	// LOW_PARTICIPATION gate: skip the slot when the rolling
	// BLOCK_FILLED_SLOTS rate has dropped below the threshold. Mirrors
	// java-tron consensus/dpos/StateManager.java:54-59 invoked from
	// DposTask.produceBlock (DposTask.java:89-92).
	if skip, rate := shouldSkipLowParticipationWithThreshold(p.chain, p.minParticipationRatePct()); skip {
		p.reportLowParticipation(currentSlot, rate, time.Now())
		return
	} else {
		p.reportLowParticipationRecovery(currentSlot, rate, time.Now())
	}

	// Match java-tron DposTask.produceBlock (lines 115-116): cap transaction
	// packing at produceTimeoutPct% of the half-slot window (750ms default).
	deadlineMs := slotTimestamp + (interval/2)*int64(p.produceTimeoutPct())/100
	produceStart := time.Now()
	if err := p.produceBlockForMiner(miner, slotTimestamp, deadlineMs); err != nil {
		p.reportProduceFailure(currentSlot, slotTimestamp, time.Since(produceStart), err, time.Now())
		return
	}
	p.reportProduceRecovery(currentSlot, time.Now())
}

func (p *Producer) reportLowParticipation(slot, rate int64, now time.Time) {
	if p == nil {
		return
	}
	if slot == p.lowParticipationLastSlot {
		p.lowParticipationRetrySuppressed++
		return
	}
	p.lowParticipationLastSlot = slot
	p.lowParticipationSkippedSlots++
	if !p.lowParticipationActive {
		p.lowParticipationActive = true
		p.lowParticipationSince = now
		p.lowParticipationLastSummary = now
		p.lowParticipationSkippedSlots = 0
		log.Warn("Block production paused by low participation",
			"slot", slot,
			"ratePct", rate,
			"thresholdPct", p.minParticipationRatePct())
		return
	}
	if now.Sub(p.lowParticipationLastSummary) < producerWarningSummaryInterval {
		return
	}
	log.Warn("Low participation continues",
		"slot", slot,
		"ratePct", rate,
		"thresholdPct", p.minParticipationRatePct(),
		"skippedSlotsSinceLastReport", p.lowParticipationSkippedSlots,
		"retryAttemptsSuppressed", p.lowParticipationRetrySuppressed,
		"stateDuration", now.Sub(p.lowParticipationSince).Round(time.Second))
	p.lowParticipationSkippedSlots = 0
	p.lowParticipationRetrySuppressed = 0
	p.lowParticipationLastSummary = now
}

func (p *Producer) reportLowParticipationRecovery(slot, rate int64, now time.Time) {
	if p == nil || !p.lowParticipationActive {
		return
	}
	log.Info("Block production resumed after low participation",
		"slot", slot,
		"ratePct", rate,
		"thresholdPct", p.minParticipationRatePct(),
		"stateDuration", now.Sub(p.lowParticipationSince).Round(time.Second),
		"skippedSlotsSinceLastReport", p.lowParticipationSkippedSlots,
		"retryAttemptsSuppressed", p.lowParticipationRetrySuppressed)
	p.lowParticipationActive = false
	p.lowParticipationLastSlot = 0
	p.lowParticipationSkippedSlots = 0
	p.lowParticipationRetrySuppressed = 0
}

func (p *Producer) reportProduceFailure(slot, slotTimestampMs int64, elapsed time.Duration, err error, now time.Time) {
	if p == nil {
		return
	}
	if slot == p.productionFailureLastSlot {
		p.productionFailureSuppressed++
		return
	}
	p.productionFailureLastSlot = slot
	p.productionFailureSlots++
	if !p.productionFailureActive {
		p.productionFailureActive = true
		p.productionFailureSince = now
		p.productionFailureLastSummary = now
		p.productionFailureSlots = 0
		log.Warn("Block production failing",
			"slot", slot,
			"slotTimestampMs", slotTimestampMs,
			"elapsed", gtronlog.Duration(elapsed),
			"err", err)
		return
	}
	if now.Sub(p.productionFailureLastSummary) < producerWarningSummaryInterval {
		return
	}
	log.Warn("Block production failures continue",
		"slot", slot,
		"slotTimestampMs", slotTimestampMs,
		"failedSlotsSinceLastReport", p.productionFailureSlots,
		"retryAttemptsSuppressed", p.productionFailureSuppressed,
		"stateDuration", now.Sub(p.productionFailureSince).Round(time.Second),
		"sampleErr", err)
	p.productionFailureSlots = 0
	p.productionFailureSuppressed = 0
	p.productionFailureLastSummary = now
}

func (p *Producer) reportProduceRecovery(slot int64, now time.Time) {
	if p == nil || !p.productionFailureActive {
		return
	}
	log.Info("Block production recovered",
		"slot", slot,
		"stateDuration", now.Sub(p.productionFailureSince).Round(time.Second),
		"failedSlotsSinceLastReport", p.productionFailureSlots,
		"retryAttemptsSuppressed", p.productionFailureSuppressed)
	p.productionFailureActive = false
	p.productionFailureSlots = 0
	p.productionFailureSuppressed = 0
}

func productionSlotForTimestamp(chain *core.BlockChain, timestamp int64) int64 {
	head := chain.CurrentBlock()
	dp := chain.DynProps()
	wasMaintenance := dp != nil && dp.StateFlag() == 1
	return dpos.SlotForTime(timestamp, head.Timestamp(), chain.GenesisTimestamp(),
		wasMaintenance, dp.MaintenanceSkipSlots())
}

// shouldSkipLowParticipation reports whether the network's recent block-fill
// rate is below params.MinParticipationRate. Returns the observed rate so the
// caller can log it. Comparison is strict less-than to match java-tron
// StateManager.java:56 (`participation < minParticipationRate`).
func shouldSkipLowParticipation(chain *core.BlockChain) (bool, int64) {
	return shouldSkipLowParticipationWithThreshold(chain, params.MinParticipationRate)
}

func shouldSkipLowParticipationWithThreshold(chain *core.BlockChain, thresholdPct int) (bool, int64) {
	rate := chain.DynProps().CalculateFilledSlotsCount()
	return rate < int64(thresholdPct), rate
}

func (p *Producer) produceBlock(witnessAddr tcommon.Address, timestamp int64) error {
	return p.produceBlockWithDeadline(witnessAddr, timestamp, 0)
}

func (p *Producer) produceBlockWithDeadline(witnessAddr tcommon.Address, timestamp int64, deadlineMs int64) error {
	miner, ok := p.lookupMiner(witnessAddr)
	if !ok {
		p.minersMu.RLock()
		miner = p.miners[p.primaryWitnessAddr]
		p.minersMu.RUnlock()
		miner.WitnessAddr = witnessAddr
	}
	return p.produceBlockForMiner(miner, timestamp, deadlineMs)
}

func (p *Producer) produceBlockForMiner(miner Miner, timestamp int64, deadlineMs int64) error {
	produceStart := time.Now()
	var prevSelfID types.BlockID
	var recordedSelf bool
	var broadcasted bool
	opts := core.BuildBlockOptions{
		DeadlineMs: deadlineMs,
		SignerAddr: miner.SignerAddr,
		NowFunc:    p.nowMsFn,
		OnSigned: func(block *types.Block) {
			// Broadcast right after signing and BEFORE insertBlockLocked fires
			// PBFT hooks (mirroring java-tron BlockHandleImpl.java:51-53) so a
			// maintenance block reaches java-tron peers ahead of any PREPARE
			// signed by newly rotated SRs.
			if p.BlockCallback != nil {
				broadcasted = true
				p.BlockCallback(block)
			}
		},
		PreBuildCheck: func() error {
			// Re-verify production authority, duplicate-witness pause, and
			// slot/schedule under chainmu so a concurrent MASTER->SLAVER
			// failover or competing block arrival cannot slip a stale-authority
			// block onto the chain (java-tron DposTask.java:89-118).
			if p.backup != nil && !p.backup.IsMaster() {
				return fmt.Errorf("backup demoted from MASTER")
			}
			now := p.nowMs()
			if p.isSyncingFn != nil && p.isSyncingFn() {
				return fmt.Errorf("node is syncing")
			}
			if p.isDupWitness(now) {
				return fmt.Errorf("paused by duplicate witness detection")
			}
			if head := p.chain.CurrentBlock(); head != nil && now < head.Timestamp() {
				return fmt.Errorf("clock behind chain head")
			}
			if skip, rate := shouldSkipLowParticipationWithThreshold(p.chain, p.minParticipationRatePct()); skip {
				return fmt.Errorf("low participation (%d%% < %d%%)", rate, p.minParticipationRatePct())
			}
			if p.engine != nil {
				headSlot := productionSlotForTimestamp(p.chain, timestamp)
				if headSlot <= 0 {
					return fmt.Errorf("slot %d superseded by newer head", headSlot)
				}
				scheduled, err := p.engine.GetScheduledWitness(headSlot)
				if err != nil {
					return err
				}
				if scheduled != miner.WitnessAddr {
					return fmt.Errorf("scheduled witness changed to %s", scheduled.Hex())
				}
			}
			return nil
		},
	}
	if miner.PQ != nil {
		opts.PQScheme = miner.PQ.Scheme
	}
	result, err := p.chain.ProduceBlock(p.pool, miner.WitnessAddr, timestamp, opts, func(block *types.Block) error {
		if p.backup != nil && !p.backup.IsMaster() {
			return fmt.Errorf("backup demoted from MASTER before sign")
		}
		if miner.PQ != nil {
			if err := core.SignBlockWithPQ(block, *miner.PQ); err != nil {
				return err
			}
		} else if err := core.SignBlock(block, miner.Key); err != nil {
			return err
		}
		// Signing consumes this slot even if OnSigned broadcasts a block
		// that local insertion later rejects. Latch before either callback.
		p.lastProducedSlot = dpos.AbsoluteSlot(timestamp, p.chain.GenesisTimestamp())
		// Record self-produced block ID before InsertBlock so ObserveBlock
		// wired via AddBlockReceivedHook recognizes this block as self-generated.
		p.stateMu.Lock()
		prevSelfID = p.lastSelfBlockID
		p.lastSelfBlockID = block.ID()
		recordedSelf = true
		p.stateMu.Unlock()
		return nil
	})
	if err != nil {
		if recordedSelf && !broadcasted {
			p.stateMu.Lock()
			p.lastSelfBlockID = prevSelfID
			p.stateMu.Unlock()
		}
		return err
	}
	block := result.Block

	// Included and failed transactions were already evicted inside ProduceBlock
	// while chainmu was held (preventing a concurrent reorg race).
	if len(result.FailedTxIDs) > 0 {
		log.Debug("Evicted invalid transactions from pool",
			"count", len(result.FailedTxIDs))
	}
	// Prune cross-block permission-updated owner entries once no pending txs
	// for those owners remain in the pool (java-tron Manager.ownerAddressSet
	// parity).
	p.chain.PrunePermissionUpdatedOwners(p.pool)

	log.Info("Block produced",
		"number", block.Number(),
		"hash", block.Hash(),
		"txs", len(block.Transactions()),
		"witness", miner.WitnessAddr,
		"slot", dpos.AbsoluteSlot(timestamp, p.chain.GenesisTimestamp()),
		"slotTimestampMs", timestamp,
		"elapsed", gtronlog.Duration(time.Since(produceStart)))

	if !broadcasted && p.BlockCallback != nil {
		p.BlockCallback(block)
	}
	return nil
}
