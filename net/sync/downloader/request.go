package downloader

import (
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

// FetchRequestState is the in-flight bookkeeping derived from one outbound
// FETCH_INV_DATA batch. It does not own peer timers or network sends.
type FetchRequestState struct {
	Inflight        int
	Pending         map[tcommon.Hash]uint64
	PendingIDs      map[tcommon.Hash]types.BlockID
	RequestedHashes []tcommon.Hash
}

// NewFetchRequestState builds the peer-local pending maps and requested-hash
// marks for an outbound block batch.
func NewFetchRequestState(batch []types.BlockID) FetchRequestState {
	var state FetchRequestState
	if len(batch) == 0 {
		return state
	}
	state.Pending = make(map[tcommon.Hash]uint64, len(batch))
	state.PendingIDs = make(map[tcommon.Hash]types.BlockID, len(batch))
	state.RequestedHashes = make([]tcommon.Hash, 0, len(batch))
	for _, bid := range batch {
		if _, dup := state.Pending[bid.Hash]; dup {
			continue
		}
		state.Inflight++
		state.Pending[bid.Hash] = bid.Num
		state.PendingIDs[bid.Hash] = bid
		state.RequestedHashes = append(state.RequestedHashes, bid.Hash)
	}
	return state
}

// NewFetchRequestStateOwned builds the peer-local pending maps for an outbound
// block batch without materializing the unused RequestedHashes slice.
func NewFetchRequestStateOwned(batch []types.BlockID) FetchRequestState {
	var state FetchRequestState
	if len(batch) == 0 {
		return state
	}
	state.Pending = make(map[tcommon.Hash]uint64, len(batch))
	state.PendingIDs = make(map[tcommon.Hash]types.BlockID, len(batch))
	for _, bid := range batch {
		if _, dup := state.Pending[bid.Hash]; dup {
			continue
		}
		state.Inflight++
		state.Pending[bid.Hash] = bid.Num
		state.PendingIDs[bid.Hash] = bid
	}
	return state
}

// FetchReceiptState is the peer-local in-flight state updated when a requested
// block body arrives.
type FetchReceiptState struct {
	Inflight   int
	Pending    map[tcommon.Hash]uint64
	PendingIDs map[tcommon.Hash]types.BlockID
}

// FetchReceiptResult describes the effect of acknowledging one received block.
type FetchReceiptResult struct {
	Accepted  bool
	Inflight  int
	BatchDone bool
}

// FetchReceiptRunInput is the side-effect-free state for settling one received
// block body against the peer's in-flight fetch request.
type FetchReceiptRunInput struct {
	Receipt FetchReceiptResult
}

// FetchReceiptSessionLockedRunInput is the peer-local fetch state plus the
// received block identity for one lock-held receipt session.
type FetchReceiptSessionLockedRunInput struct {
	State FetchReceiptState
	Hash  tcommon.Hash
	Num   uint64
}

// FetchReceiptSettlement is the downloader-owned state-machine decision after
// acknowledging one received FETCH_INV_DATA block.
type FetchReceiptSettlement struct {
	Accepted            bool
	Inflight            int
	BatchDone           bool
	DeleteRequestedHash bool
	AdvanceFetchSeq     bool
	StopFetchTimer      bool
	RearmFetchTimer     bool
	FillFetchSlots      bool
	DrainBuffered       bool
	LockedPreBuffer     []FetchReceiptSettlementStep
	LockedPostBuffer    []FetchReceiptSettlementStep
	AfterUnlock         []FetchReceiptSettlementStep
}

// FetchReceiptSettlementStepAction names one ordered local action after a
// requested block body has been acknowledged.
type FetchReceiptSettlementStepAction uint8

const (
	FetchReceiptDeleteRequestedHash FetchReceiptSettlementStepAction = iota
	FetchReceiptAdvanceFetchSeq
	FetchReceiptUpdateInflight
	FetchReceiptStopFetchTimer
	FetchReceiptRearmFetchTimer
	FetchReceiptFillFetchSlots
	FetchReceiptMirrorLegacy
	FetchReceiptDrainBuffered
)

// FetchReceiptSettlementStep is one downloader-owned fetch-receipt settlement
// action. Inflight is populated for FetchReceiptUpdateInflight.
type FetchReceiptSettlementStep struct {
	Action   FetchReceiptSettlementStepAction
	Inflight int
}

// FetchReceiptSettlementPlanApplier performs the runtime operations named by a
// fetch-receipt settlement plan. SyncService owns peer timers, request maps,
// fetch-slot output, and local drains; downloader owns the ordering.
type FetchReceiptSettlementPlanApplier interface {
	DeleteRequestedHash()
	AdvanceFetchSeq()
	UpdateInflight(inflight int)
	StopFetchTimer()
	RearmFetchTimer()
	FillFetchSlots() int
	MirrorLegacyLocked()
	DrainBuffered()
}

// FetchReceiptSettlementApplyResult records the receipt-settlement steps
// applied in one lock phase and any follow-up fetch slots produced there.
type FetchReceiptSettlementApplyResult struct {
	AppliedSteps     []FetchReceiptSettlementStepAction
	UnknownSteps     []FetchReceiptSettlementStepAction
	OutboundRequests int
	FilledFetchSlots bool
}

// FetchReceiptDispatchInput is the post-drain state needed before sending
// follow-up outbound fetch requests after a received block body.
type FetchReceiptDispatchInput struct {
	OutboundRequests int
	Progress         SessionProgress
}

// FetchReceiptRunAfterDrainInput is the state available after receipt
// settlement has filled any fetch slots and local staged bodies have drained.
type FetchReceiptRunAfterDrainInput struct {
	OutboundRequests int
	Progress         SessionProgress
}

// FetchReceiptDispatchPlan describes whether follow-up fetch requests should
// be sent after the local drain has had a chance to settle the session.
type FetchReceiptDispatchPlan struct {
	SendOutboundRequests bool
	Steps                []FetchReceiptDispatchStep
}

// FetchReceiptRunPlan groups the downloader-owned settlement and post-drain
// dispatch decisions for one accepted fetched block body.
type FetchReceiptRunPlan struct {
	Settlement FetchReceiptSettlement
	Buffer     FetchedBlockBufferPlan
	Dispatch   FetchReceiptDispatchPlan
}

// FetchReceiptRunApplyResult groups the applied phases for one accepted
// fetched block body.
type FetchReceiptRunApplyResult struct {
	Plan             FetchReceiptRunPlan
	LockedPreBuffer  FetchReceiptSettlementApplyResult
	Buffer           FetchedBlockBufferApplyResult
	LockedPostBuffer FetchReceiptSettlementApplyResult
	AfterUnlock      FetchReceiptSettlementApplyResult
	Dispatch         FetchReceiptDispatchApplyResult
}

// FetchReceiptSessionLockedRunPlanApplier performs the lock-held runtime
// pieces for one accepted fetched block: peer/request settlement, buffer
// planning/staging, and post-buffer fetch-slot refill.
type FetchReceiptSessionLockedRunPlanApplier interface {
	FetchReceiptSettlementPlanApplier
	FetchedBlockBufferPlanApplier
	PlanFetchedBlockBuffer(plan FetchReceiptRunPlan) FetchedBlockBufferPlan
}

// FetchReceiptSessionAfterUnlockPlanApplier performs post-lock local drain and
// supplies fresh post-drain session progress for dispatch planning.
type FetchReceiptSessionAfterUnlockPlanApplier interface {
	FetchReceiptSettlementPlanApplier
	FetchReceiptRunProgress() SessionProgress
}

// FetchReceiptSessionLockedRunApplyResult records the lock-held half of one
// fetched block receipt session. OutboundRequests is the post-buffer refill
// count used later, after local drain, to plan network dispatch.
type FetchReceiptSessionLockedRunApplyResult struct {
	Plan             FetchReceiptRunPlan
	LockedPreBuffer  FetchReceiptSettlementApplyResult
	Buffer           FetchedBlockBufferApplyResult
	LockedPostBuffer FetchReceiptSettlementApplyResult
	OutboundRequests int
}

// FetchReceiptSessionAfterUnlockApplyResult records the post-lock half of one
// fetched block receipt session: local drain first, then dispatch planning and
// network send after the caller supplies post-drain session progress.
type FetchReceiptSessionAfterUnlockApplyResult struct {
	Plan        FetchReceiptRunPlan
	AfterUnlock FetchReceiptSettlementApplyResult
	Dispatch    FetchReceiptDispatchApplyResult
}

// FetchReceiptDispatchStepAction names one post-drain dispatch operation after
// a fetch receipt has settled.
type FetchReceiptDispatchStepAction uint8

const (
	FetchReceiptDispatchSendOutbound FetchReceiptDispatchStepAction = iota
)

// FetchReceiptDispatchStep is one downloader-owned post-drain dispatch step.
type FetchReceiptDispatchStep struct {
	Action FetchReceiptDispatchStepAction
}

// FetchReceiptDispatchApplyResult records post-drain dispatch steps applied
// after accepting a fetched block body.
type FetchReceiptDispatchApplyResult struct {
	AppliedSteps []FetchReceiptDispatchStepAction
	UnknownSteps []FetchReceiptDispatchStepAction
}

// FetchReceiptDispatchPlanApplier performs post-drain dispatch operations
// named by a fetch receipt dispatch plan.
type FetchReceiptDispatchPlanApplier interface {
	SendOutboundRequests()
}

// FetchedBlockBufferAction names the local buffer/stage decision for one
// received block body after its fetch receipt was accepted.
type FetchedBlockBufferAction uint8

const (
	FetchedBlockBufferIgnore FetchedBlockBufferAction = iota
	FetchedBlockBufferStage
	FetchedBlockBufferConflict
)

// FetchedBlockBufferFacts are the side-effect-free facts needed to decide
// whether a received block body should be staged and inserted into the local
// contiguous drain buffer.
type FetchedBlockBufferFacts struct {
	ID                   types.BlockID
	CurrentHead          uint64
	ExistingBuffered     bool
	ExistingBufferedHash tcommon.Hash
	HashBuffered         bool
	ReservedPath         bool
}

// FetchedBlockBufferFactReader supplies service-owned sync-buffer state to the
// downloader-owned fetched-block buffer planner.
type FetchedBlockBufferFactReader interface {
	CurrentFetchedBlockHead() (uint64, bool)
	ExistingFetchedBlock(number uint64) (BufferedBlock, bool)
	HasFetchedBlockHash(hash tcommon.Hash) bool
	ReserveFetchedBlockPath(id types.BlockID) bool
}

// FetchedBlockBufferPlan is the downloader-owned local buffer/stage decision.
type FetchedBlockBufferPlan struct {
	Action FetchedBlockBufferAction
	ID     types.BlockID
	Kept   tcommon.Hash
}

// FetchedBlockBufferApplyResult records local buffer/stage actions applied for
// one accepted fetched block body.
type FetchedBlockBufferApplyResult struct {
	AppliedActions     []FetchedBlockBufferAction
	UnknownActions     []FetchedBlockBufferAction
	StageAcceptance    StagedBodyAcceptance
	HasStageAcceptance bool
	StageFailed        bool
}

// FetchedBlockBufferPlanApplier performs the side effects named by a fetched
// block buffer plan. SyncService owns logs, staged-body writes, and in-memory
// buffer maps; downloader owns the action dispatch.
type FetchedBlockBufferPlanApplier interface {
	DropConflictingFetchedBlock(plan FetchedBlockBufferPlan)
	StageFetchedBlock(plan FetchedBlockBufferPlan) StagedBodyAcceptance
}

// AcknowledgeFetchReceipt removes a matching received block from the in-flight
// request state and decrements the outstanding count without underflowing.
func AcknowledgeFetchReceipt(state FetchReceiptState, hash tcommon.Hash, num uint64) FetchReceiptResult {
	result := FetchReceiptResult{Inflight: state.Inflight, BatchDone: state.Inflight == 0}
	expectedNum, ok := state.Pending[hash]
	if !ok || expectedNum != num {
		return result
	}
	delete(state.Pending, hash)
	delete(state.PendingIDs, hash)
	if state.Inflight > 0 {
		state.Inflight--
	}
	return FetchReceiptResult{
		Accepted:  true,
		Inflight:  state.Inflight,
		BatchDone: state.Inflight == 0,
	}
}

// PlanFetchReceiptRun derives the settlement half of a fetched-block receipt
// run. The dispatch half is planned after the caller applies settlement and
// drains local staged bodies, because only then are follow-up outbound requests
// known.
func PlanFetchReceiptRun(in FetchReceiptRunInput) FetchReceiptRunPlan {
	return FetchReceiptRunPlan{
		Settlement: PlanFetchReceiptSettlement(in.Receipt),
	}
}

// PlanFetchReceiptRunBuffer attaches the local buffer/stage decision to an
// accepted fetch-receipt run.
func PlanFetchReceiptRunBuffer(plan FetchReceiptRunPlan, buffer FetchedBlockBufferPlan) FetchReceiptRunPlan {
	if !plan.Settlement.Accepted {
		return plan
	}
	plan.Buffer = buffer
	return plan
}

// PlanFetchReceiptSettlement maps an accepted fetch receipt to the service
// actions required to keep timers, global requested marks, and follow-up fetch
// scheduling consistent.
func PlanFetchReceiptSettlement(receipt FetchReceiptResult) FetchReceiptSettlement {
	if !receipt.Accepted {
		return FetchReceiptSettlement{}
	}
	return FetchReceiptSettlement{
		Accepted:            true,
		Inflight:            receipt.Inflight,
		BatchDone:           receipt.BatchDone,
		DeleteRequestedHash: true,
		AdvanceFetchSeq:     true,
		StopFetchTimer:      true,
		RearmFetchTimer:     !receipt.BatchDone,
		FillFetchSlots:      receipt.BatchDone,
		DrainBuffered:       true,
	}.withSteps()
}

func (s FetchReceiptSettlement) withSteps() FetchReceiptSettlement {
	if !s.Accepted {
		return s
	}
	if s.DeleteRequestedHash {
		s.LockedPreBuffer = append(s.LockedPreBuffer, FetchReceiptSettlementStep{Action: FetchReceiptDeleteRequestedHash})
	}
	if s.AdvanceFetchSeq {
		s.LockedPreBuffer = append(s.LockedPreBuffer, FetchReceiptSettlementStep{Action: FetchReceiptAdvanceFetchSeq})
	}
	s.LockedPreBuffer = append(s.LockedPreBuffer, FetchReceiptSettlementStep{
		Action:   FetchReceiptUpdateInflight,
		Inflight: s.Inflight,
	})
	if s.StopFetchTimer {
		s.LockedPreBuffer = append(s.LockedPreBuffer, FetchReceiptSettlementStep{Action: FetchReceiptStopFetchTimer})
	}
	if s.RearmFetchTimer {
		s.LockedPreBuffer = append(s.LockedPreBuffer, FetchReceiptSettlementStep{Action: FetchReceiptRearmFetchTimer})
	}
	if s.FillFetchSlots {
		s.LockedPostBuffer = append(s.LockedPostBuffer, FetchReceiptSettlementStep{Action: FetchReceiptFillFetchSlots})
	}
	s.LockedPostBuffer = append(s.LockedPostBuffer, FetchReceiptSettlementStep{Action: FetchReceiptMirrorLegacy})
	if s.DrainBuffered {
		s.AfterUnlock = []FetchReceiptSettlementStep{{Action: FetchReceiptDrainBuffered}}
	}
	return s
}

// ApplyFetchReceiptRunLockedPreBufferPlan executes the lock-held pre-buffer
// settlement phase for a fetched-block receipt run.
func ApplyFetchReceiptRunLockedPreBufferPlan(plan FetchReceiptRunPlan, applier FetchReceiptSettlementPlanApplier) FetchReceiptRunApplyResult {
	return FetchReceiptRunApplyResult{
		Plan:            plan,
		LockedPreBuffer: ApplyFetchReceiptSettlementLockedPreBufferPlan(plan.Settlement, applier),
	}
}

// ApplyFetchReceiptRun creates and applies the lock-held pre-buffer settlement
// for a fetched-block receipt run from the acknowledged receipt result. The
// returned plan is reused by the caller for buffer, post-buffer, drain, and
// dispatch phases.
func ApplyFetchReceiptRun(in FetchReceiptRunInput, applier FetchReceiptSettlementPlanApplier) FetchReceiptRunApplyResult {
	return ApplyFetchReceiptRunLockedPreBufferPlan(PlanFetchReceiptRun(in), applier)
}

// ApplyFetchReceiptSessionLockedRun applies all lock-held phases for one
// fetched block receipt session. The buffer plan is requested only after the
// pre-buffer settlement has accepted the receipt.
func ApplyFetchReceiptSessionLockedRun(in FetchReceiptRunInput, applier FetchReceiptSessionLockedRunPlanApplier) FetchReceiptSessionLockedRunApplyResult {
	plan := PlanFetchReceiptRun(in)
	result := FetchReceiptSessionLockedRunApplyResult{Plan: plan}
	result.LockedPreBuffer = ApplyFetchReceiptRunLockedPreBufferPlan(plan, applier).LockedPreBuffer
	if !plan.Settlement.Accepted || applier == nil {
		return result
	}
	plan = PlanFetchReceiptRunBuffer(plan, applier.PlanFetchedBlockBuffer(plan))
	result.Plan = plan
	result.Buffer = ApplyFetchReceiptRunLockedBufferPlan(plan, applier).Buffer
	if result.Buffer.StageFailed {
		plan = PlanFetchReceiptRunAfterBuffer(plan, result.Buffer)
		result.Plan = plan
		return result
	}
	post := ApplyFetchReceiptRunLockedPostBufferPlan(plan, applier)
	result.LockedPostBuffer = post.LockedPostBuffer
	result.OutboundRequests = post.LockedPostBuffer.OutboundRequests
	return result
}

// ApplyFetchReceiptSessionLockedRunFromState acknowledges the received block
// against the peer-local in-flight request state, then runs the lock-held
// receipt session. Unknown or number-mismatched bodies produce no settlement,
// buffer, or fetch-refill side effects.
func ApplyFetchReceiptSessionLockedRunFromState(in FetchReceiptSessionLockedRunInput, applier FetchReceiptSessionLockedRunPlanApplier) FetchReceiptSessionLockedRunApplyResult {
	receipt := AcknowledgeFetchReceipt(in.State, in.Hash, in.Num)
	return ApplyFetchReceiptSessionLockedRun(FetchReceiptRunInput{Receipt: receipt}, applier)
}

// ApplyFetchReceiptRunLockedBufferPlan executes the lock-held local
// buffer/stage phase for a fetched-block receipt run.
func ApplyFetchReceiptRunLockedBufferPlan(plan FetchReceiptRunPlan, applier FetchedBlockBufferPlanApplier) FetchReceiptRunApplyResult {
	return FetchReceiptRunApplyResult{
		Plan:   plan,
		Buffer: ApplyFetchedBlockBufferPlan(plan.Buffer, applier),
	}
}

// ApplyFetchReceiptRunLockedPostBufferPlan executes the lock-held post-buffer
// settlement phase for a fetched-block receipt run.
func ApplyFetchReceiptRunLockedPostBufferPlan(plan FetchReceiptRunPlan, applier FetchReceiptSettlementPlanApplier) FetchReceiptRunApplyResult {
	return FetchReceiptRunApplyResult{
		Plan:             plan,
		LockedPostBuffer: ApplyFetchReceiptSettlementLockedPostBufferPlan(plan.Settlement, applier),
	}
}

// ApplyFetchReceiptRunAfterUnlockPlan executes the post-lock local-drain phase
// for a fetched-block receipt run.
func ApplyFetchReceiptRunAfterUnlockPlan(plan FetchReceiptRunPlan, applier FetchReceiptSettlementPlanApplier) FetchReceiptRunApplyResult {
	return FetchReceiptRunApplyResult{
		Plan:        plan,
		AfterUnlock: ApplyFetchReceiptSettlementAfterUnlockPlan(plan.Settlement, applier),
	}
}

// ApplyFetchReceiptRunDispatchPlan executes the final post-drain dispatch
// phase for a fetched-block receipt run.
func ApplyFetchReceiptRunDispatchPlan(plan FetchReceiptRunPlan, applier FetchReceiptDispatchPlanApplier) FetchReceiptRunApplyResult {
	return FetchReceiptRunApplyResult{
		Plan:     plan,
		Dispatch: ApplyFetchReceiptDispatchPlan(plan.Dispatch, applier),
	}
}

// ApplyFetchReceiptSessionAfterUnlockPlan applies the post-lock local drain,
// reads fresh post-drain progress, derives dispatch, then applies that dispatch
// plan.
func ApplyFetchReceiptSessionAfterUnlockPlan(plan FetchReceiptRunPlan, outboundRequests int, settlementApplier FetchReceiptSessionAfterUnlockPlanApplier, dispatchApplier FetchReceiptDispatchPlanApplier) FetchReceiptSessionAfterUnlockApplyResult {
	result := FetchReceiptSessionAfterUnlockApplyResult{}
	result.AfterUnlock = ApplyFetchReceiptRunAfterUnlockPlan(plan, settlementApplier).AfterUnlock
	var progress SessionProgress
	if settlementApplier != nil {
		progress = settlementApplier.FetchReceiptRunProgress()
	}
	plan = PlanFetchReceiptRunAfterDrain(plan, FetchReceiptRunAfterDrainInput{
		OutboundRequests: outboundRequests,
		Progress:         progress,
	})
	result.Plan = plan
	result.Dispatch = ApplyFetchReceiptRunDispatchPlan(plan, dispatchApplier).Dispatch
	return result
}

// ApplyFetchReceiptSettlementLockedPreBufferPlan executes the lock-held
// peer/request/timer update steps that must run before staging the received
// block body.
func ApplyFetchReceiptSettlementLockedPreBufferPlan(settlement FetchReceiptSettlement, applier FetchReceiptSettlementPlanApplier) FetchReceiptSettlementApplyResult {
	if applier == nil {
		return FetchReceiptSettlementApplyResult{}
	}
	if len(settlement.LockedPreBuffer) == 0 {
		settlement = settlement.withSteps()
	}
	return applyFetchReceiptSettlementSteps(settlement.LockedPreBuffer, applier)
}

// ApplyFetchReceiptSettlementLockedPostBufferPlan executes the lock-held fetch
// scheduling and mirror steps that run after the received block body has been
// staged or ignored.
func ApplyFetchReceiptSettlementLockedPostBufferPlan(settlement FetchReceiptSettlement, applier FetchReceiptSettlementPlanApplier) FetchReceiptSettlementApplyResult {
	if applier == nil {
		return FetchReceiptSettlementApplyResult{}
	}
	if len(settlement.LockedPostBuffer) == 0 {
		settlement = settlement.withSteps()
	}
	return applyFetchReceiptSettlementSteps(settlement.LockedPostBuffer, applier)
}

// ApplyFetchReceiptSettlementAfterUnlockPlan executes post-lock local drain
// actions for an accepted fetch receipt.
func ApplyFetchReceiptSettlementAfterUnlockPlan(settlement FetchReceiptSettlement, applier FetchReceiptSettlementPlanApplier) FetchReceiptSettlementApplyResult {
	if applier == nil {
		return FetchReceiptSettlementApplyResult{}
	}
	if len(settlement.AfterUnlock) == 0 {
		settlement = settlement.withSteps()
	}
	return applyFetchReceiptSettlementSteps(settlement.AfterUnlock, applier)
}

func applyFetchReceiptSettlementSteps(steps []FetchReceiptSettlementStep, applier FetchReceiptSettlementPlanApplier) FetchReceiptSettlementApplyResult {
	var result FetchReceiptSettlementApplyResult
	for _, step := range steps {
		switch step.Action {
		case FetchReceiptDeleteRequestedHash:
			applier.DeleteRequestedHash()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchReceiptAdvanceFetchSeq:
			applier.AdvanceFetchSeq()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchReceiptUpdateInflight:
			applier.UpdateInflight(step.Inflight)
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchReceiptStopFetchTimer:
			applier.StopFetchTimer()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchReceiptRearmFetchTimer:
			applier.RearmFetchTimer()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchReceiptFillFetchSlots:
			result.OutboundRequests = applier.FillFetchSlots()
			result.FilledFetchSlots = true
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchReceiptMirrorLegacy:
			applier.MirrorLegacyLocked()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchReceiptDrainBuffered:
			applier.DrainBuffered()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		default:
			result.UnknownSteps = append(result.UnknownSteps, step.Action)
		}
	}
	return result
}

// PlanFetchReceiptDispatch decides whether follow-up outbound fetch requests
// should be sent after receipt settlement and any local drain.
func PlanFetchReceiptDispatch(in FetchReceiptDispatchInput) FetchReceiptDispatchPlan {
	return FetchReceiptDispatchPlan{
		SendOutboundRequests: in.OutboundRequests > 0 && in.Progress.Syncing && !in.Progress.Paused,
	}.withSteps()
}

// PlanFetchReceiptRunAfterDrain completes a fetched-block receipt run with the
// post-drain dispatch decision.
func PlanFetchReceiptRunAfterDrain(plan FetchReceiptRunPlan, in FetchReceiptRunAfterDrainInput) FetchReceiptRunPlan {
	if !plan.Settlement.Accepted {
		return plan
	}
	plan.Dispatch = PlanFetchReceiptDispatch(FetchReceiptDispatchInput{
		OutboundRequests: in.OutboundRequests,
		Progress:         in.Progress,
	})
	return plan
}

// PlanFetchReceiptRunAfterBuffer stops receipt settlement after a staged-body
// write/ready failure. The receipt was already acknowledged, but downstream
// refill and drain must not run against a body that was not durably staged.
func PlanFetchReceiptRunAfterBuffer(plan FetchReceiptRunPlan, buffer FetchedBlockBufferApplyResult) FetchReceiptRunPlan {
	if !plan.Settlement.Accepted || !buffer.StageFailed {
		return plan
	}
	plan.Settlement.FillFetchSlots = false
	plan.Settlement.DrainBuffered = false
	plan.Settlement.LockedPostBuffer = nil
	plan.Settlement.AfterUnlock = nil
	plan.Dispatch = FetchReceiptDispatchPlan{}
	return plan
}

func (p FetchReceiptDispatchPlan) withSteps() FetchReceiptDispatchPlan {
	if p.SendOutboundRequests {
		p.Steps = []FetchReceiptDispatchStep{{Action: FetchReceiptDispatchSendOutbound}}
	}
	return p
}

// ApplyFetchReceiptDispatchPlan executes downloader-owned post-drain dispatch
// operations after a fetch receipt.
func ApplyFetchReceiptDispatchPlan(plan FetchReceiptDispatchPlan, applier FetchReceiptDispatchPlanApplier) FetchReceiptDispatchApplyResult {
	var result FetchReceiptDispatchApplyResult
	if applier == nil {
		return result
	}
	if len(plan.Steps) == 0 {
		plan = plan.withSteps()
	}
	for _, step := range plan.Steps {
		switch step.Action {
		case FetchReceiptDispatchSendOutbound:
			applier.SendOutboundRequests()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		default:
			result.UnknownSteps = append(result.UnknownSteps, step.Action)
		}
	}
	return result
}

// PlanFetchedBlockBuffer decides whether an accepted sync block body should be
// persisted in the staged-body table and local drain buffer.
func PlanFetchedBlockBuffer(f FetchedBlockBufferFacts) FetchedBlockBufferPlan {
	plan := FetchedBlockBufferPlan{ID: f.ID}
	if f.ID.Num <= f.CurrentHead {
		return plan
	}
	if f.ExistingBuffered {
		if f.ExistingBufferedHash != f.ID.Hash {
			plan.Action = FetchedBlockBufferConflict
			plan.Kept = f.ExistingBufferedHash
		}
		return plan
	}
	if f.HashBuffered || !f.ReservedPath {
		return plan
	}
	plan.Action = FetchedBlockBufferStage
	return plan
}

// PlanFetchedBlockBufferFromReader gathers the minimal service-owned facts
// needed for the fetched-block buffer decision. The reader owns mutable path
// reservation side effects; downloader owns when reservation is attempted.
func PlanFetchedBlockBufferFromReader(id types.BlockID, reader FetchedBlockBufferFactReader) FetchedBlockBufferPlan {
	if reader == nil {
		return FetchedBlockBufferPlan{ID: id}
	}
	head, ok := reader.CurrentFetchedBlockHead()
	if !ok {
		return FetchedBlockBufferPlan{ID: id}
	}
	facts := FetchedBlockBufferFacts{
		ID:          id,
		CurrentHead: head,
	}
	if id.Num <= head {
		return PlanFetchedBlockBuffer(facts)
	}
	if existing, ok := reader.ExistingFetchedBlock(id.Num); ok {
		facts.ExistingBuffered = true
		facts.ExistingBufferedHash = existing.Hash
		return PlanFetchedBlockBuffer(facts)
	}
	facts.HashBuffered = reader.HasFetchedBlockHash(id.Hash)
	if !facts.HashBuffered {
		facts.ReservedPath = reader.ReserveFetchedBlockPath(id)
	}
	return PlanFetchedBlockBuffer(facts)
}

// ApplyFetchedBlockBufferPlan executes the downloader-owned local
// buffer/stage action for one accepted fetched block body.
func ApplyFetchedBlockBufferPlan(plan FetchedBlockBufferPlan, applier FetchedBlockBufferPlanApplier) FetchedBlockBufferApplyResult {
	var result FetchedBlockBufferApplyResult
	if applier == nil {
		return result
	}
	switch plan.Action {
	case FetchedBlockBufferConflict:
		applier.DropConflictingFetchedBlock(plan)
		result.AppliedActions = append(result.AppliedActions, plan.Action)
	case FetchedBlockBufferStage:
		result.StageAcceptance = applier.StageFetchedBlock(plan)
		result.HasStageAcceptance = true
		result.StageFailed = result.StageAcceptance.Failed()
		result.AppliedActions = append(result.AppliedActions, plan.Action)
	case FetchedBlockBufferIgnore:
	default:
		result.UnknownActions = append(result.UnknownActions, plan.Action)
	}
	return result
}
