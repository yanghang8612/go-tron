package downloader

import (
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

// FetchSlotEligibilityInput is the side-effect-free peer state needed to decide
// whether a peer can receive more block fetch work.
type FetchSlotEligibilityInput struct {
	PeerPresent    bool
	Done           bool
	ChainRequested bool
	Inflight       int
}

// FetchSlotEligibilityPlan is the downloader-owned refill eligibility decision
// for one peer.
type FetchSlotEligibilityPlan struct {
	Eligible bool
}

// FetchSlotRefillInput is the side-effect-free peer state needed to decide
// whether the peer-local refill run should execute.
type FetchSlotRefillInput struct {
	Eligibility FetchSlotEligibilityInput
}

// FetchSlotInput is the side-effect-free peer state needed to decide the next
// fetch-slot operation for one eligible peer.
type FetchSlotInput struct {
	Batch        []types.BlockID
	FetchWait    time.Duration
	Done         bool
	InventoryTip uint64
	CurrentHead  uint64
	Now          time.Time
	MinInterval  time.Duration
}

// FetchSlotPlan is the downloader-owned scheduler decision for one peer fetch
// slot. SyncService owns timers, pending-map assignment, and network sends.
type FetchSlotPlan struct {
	Action      PeerFetchAction
	Batch       []types.BlockID
	Wait        time.Duration
	Request     FetchRequestState
	NextFetchAt time.Time
	Steps       []FetchSlotStep
}

// FetchSlotRefillPlan is the downloader-owned scheduler for one eligible peer's
// refill pass. Runtime supplies retry assignment, candidate classification, and
// peer timers; downloader owns the step ordering.
type FetchSlotRefillPlan struct {
	Eligible bool
	Steps    []FetchSlotRefillStep
}

// FetchSlotStepAction names one peer-local fetch-slot operation.
type FetchSlotStepAction uint8

const (
	FetchSlotWaitLocalHead FetchSlotStepAction = iota
	FetchSlotRequestInventory
	FetchSlotDelay
	FetchSlotSend
)

// FetchSlotRefillStepAction names one peer-local operation in a refill pass.
type FetchSlotRefillStepAction uint8

const (
	FetchSlotRefillAssignRetry FetchSlotRefillStepAction = iota
	FetchSlotRefillNextBatch
	FetchSlotRefillApplySlot
)

// FetchSlotStep is one downloader-owned operation for an eligible peer fetch
// slot.
type FetchSlotStep struct {
	Action FetchSlotStepAction
}

// FetchSlotRefillStep is one downloader-owned operation for an eligible peer
// refill pass.
type FetchSlotRefillStep struct {
	Action FetchSlotRefillStepAction
}

// FetchSlotPlanApplier performs the runtime operations named by a fetch-slot
// plan. SyncService owns timers, peer state, requested marks, and network
// dispatch accumulation; downloader owns the action ordering.
type FetchSlotPlanApplier interface {
	WaitLocalHead(plan FetchSlotPlan)
	RequestInventory(plan FetchSlotPlan)
	DelayFetch(plan FetchSlotPlan)
	SendFetch(plan FetchSlotPlan)
}

// FetchSlotRefillPlanApplier performs the runtime operations needed by a
// peer-local refill pass.
type FetchSlotRefillPlanApplier interface {
	FetchSlotPlanApplier
	AssignRetry()
	NextFetchBatch() []types.BlockID
	FetchSlotInput(batch []types.BlockID) FetchSlotInput
}

// FetchSlotApplyResult records the peer-local actions applied for one fetch
// slot refill and the network dispatch intent produced by those actions.
type FetchSlotApplyResult struct {
	AppliedSteps     []FetchSlotStepAction
	UnknownSteps     []FetchSlotStepAction
	RequestInventory bool
	SendFetch        bool
}

// FetchSlotRefillApplyResult records one peer-local refill run.
type FetchSlotRefillApplyResult struct {
	Plan             FetchSlotRefillPlan
	AppliedSteps     []FetchSlotRefillStepAction
	UnknownSteps     []FetchSlotRefillStepAction
	Batch            []types.BlockID
	SlotPlan         FetchSlotPlan
	SlotApply        FetchSlotApplyResult
	RequestInventory bool
	SendFetch        bool
}

// PlanFetchSlotEligibility decides whether one peer can be considered for fetch
// slot refill.
func PlanFetchSlotEligibility(in FetchSlotEligibilityInput) FetchSlotEligibilityPlan {
	return FetchSlotEligibilityPlan{
		Eligible: in.PeerPresent && !in.Done && !in.ChainRequested && in.Inflight == 0,
	}
}

// PlanFetchSlotRefill derives the ordered peer-local refill schedule. Ineligible
// peers intentionally produce no steps so callers can keep peer iteration simple.
func PlanFetchSlotRefill(in FetchSlotRefillInput) FetchSlotRefillPlan {
	eligibility := PlanFetchSlotEligibility(in.Eligibility)
	if !eligibility.Eligible {
		return FetchSlotRefillPlan{}
	}
	return FetchSlotRefillPlan{Eligible: true}.withSteps()
}

// PlanFetchSlot combines the peer-local fetch action and outbound request
// bookkeeping for one peer that is otherwise eligible to fetch.
func PlanFetchSlot(in FetchSlotInput) FetchSlotPlan {
	in.Batch = uniqueFetchIDs(append([]types.BlockID(nil), in.Batch...))
	action := PlanReadyPeerFetch(ReadyPeerFetchInput{
		BatchLen:     len(in.Batch),
		FetchWait:    in.FetchWait,
		Done:         in.Done,
		InventoryTip: in.InventoryTip,
		CurrentHead:  in.CurrentHead,
	})
	plan := FetchSlotPlan{
		Action: action.Action,
		Batch:  in.Batch,
		Wait:   action.Wait,
	}
	if action.Action != PeerFetchSend {
		return plan.withSteps()
	}
	plan.Request = NewFetchRequestState(in.Batch)
	if in.MinInterval > 0 {
		plan.NextFetchAt = in.Now.Add(in.MinInterval)
	}
	return plan.withSteps()
}

// PlanFetchSlotOwned is the ownership-transferring production form of
// PlanFetchSlot. Callers transfer ownership of in.Batch instead of cloning it
// and omit the unused RequestedHashes and diagnostic Steps slices.
func uniqueFetchIDs(batch []types.BlockID) []types.BlockID {
	if len(batch) > 1 {
		seen := make(map[tcommon.Hash]struct{}, len(batch))
		dedup := batch[:0]
		for _, bid := range batch {
			if _, dup := seen[bid.Hash]; dup {
				continue
			}
			seen[bid.Hash] = struct{}{}
			dedup = append(dedup, bid)
		}
		batch = dedup
	}
	return batch
}

func PlanFetchSlotOwned(in FetchSlotInput) FetchSlotPlan {
	batch := uniqueFetchIDs(in.Batch)
	action := PlanReadyPeerFetch(ReadyPeerFetchInput{
		BatchLen:     len(batch),
		FetchWait:    in.FetchWait,
		Done:         in.Done,
		InventoryTip: in.InventoryTip,
		CurrentHead:  in.CurrentHead,
	})
	plan := FetchSlotPlan{
		Action: action.Action,
		Batch:  batch,
		Wait:   action.Wait,
	}
	if action.Action != PeerFetchSend {
		return plan
	}
	plan.Request = NewFetchRequestStateOwned(batch)
	if in.MinInterval > 0 {
		plan.NextFetchAt = in.Now.Add(in.MinInterval)
	}
	return plan
}

func (p FetchSlotRefillPlan) withSteps() FetchSlotRefillPlan {
	if !p.Eligible {
		return p
	}
	p.Steps = []FetchSlotRefillStep{
		{Action: FetchSlotRefillAssignRetry},
		{Action: FetchSlotRefillNextBatch},
		{Action: FetchSlotRefillApplySlot},
	}
	return p
}

func (p FetchSlotPlan) withSteps() FetchSlotPlan {
	switch p.Action {
	case PeerFetchWaitLocalHead:
		p.Steps = []FetchSlotStep{{Action: FetchSlotWaitLocalHead}}
	case PeerFetchRequestInventory:
		p.Steps = []FetchSlotStep{{Action: FetchSlotRequestInventory}}
	case PeerFetchDelay:
		p.Steps = []FetchSlotStep{{Action: FetchSlotDelay}}
	case PeerFetchSend:
		p.Steps = []FetchSlotStep{{Action: FetchSlotSend}}
	}
	return p
}

// ApplyFetchSlotRefillPlan executes the downloader-owned peer-local refill
// schedule.
func ApplyFetchSlotRefillPlan(plan FetchSlotRefillPlan, applier FetchSlotRefillPlanApplier) FetchSlotRefillApplyResult {
	result := FetchSlotRefillApplyResult{Plan: plan}
	if applier == nil {
		return result
	}
	if len(plan.Steps) == 0 {
		plan = plan.withSteps()
		result.Plan = plan
	}
	for _, step := range plan.Steps {
		switch step.Action {
		case FetchSlotRefillAssignRetry:
			applier.AssignRetry()
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchSlotRefillNextBatch:
			result.Batch = append([]types.BlockID(nil), applier.NextFetchBatch()...)
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchSlotRefillApplySlot:
			result.SlotPlan = PlanFetchSlot(applier.FetchSlotInput(result.Batch))
			result.SlotApply = ApplyFetchSlotPlan(result.SlotPlan, applier)
			result.RequestInventory = result.SlotApply.RequestInventory
			result.SendFetch = result.SlotApply.SendFetch
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		default:
			result.UnknownSteps = append(result.UnknownSteps, step.Action)
		}
	}
	return result
}

// ApplyFetchSlotRefill creates and applies the downloader-owned peer-local
// refill plan from side-effect-free eligibility facts.
func ApplyFetchSlotRefill(in FetchSlotRefillInput, applier FetchSlotRefillPlanApplier) FetchSlotRefillApplyResult {
	return ApplyFetchSlotRefillPlan(PlanFetchSlotRefill(in), applier)
}

// ApplyFetchSlotRefillOwned executes the peer-local refill path without copying
// the drained batch slice or allocating diagnostic step slices.
func ApplyFetchSlotRefillOwned(in FetchSlotRefillInput, applier FetchSlotRefillPlanApplier) FetchSlotRefillApplyResult {
	eligibility := PlanFetchSlotEligibility(in.Eligibility)
	if !eligibility.Eligible || applier == nil {
		return FetchSlotRefillApplyResult{}
	}
	applier.AssignRetry()
	batch := applier.NextFetchBatch()
	slotPlan := PlanFetchSlotOwned(applier.FetchSlotInput(batch))
	result := FetchSlotRefillApplyResult{
		Plan:     FetchSlotRefillPlan{Eligible: true},
		Batch:    batch,
		SlotPlan: slotPlan,
	}
	switch slotPlan.Action {
	case PeerFetchWaitLocalHead:
		applier.WaitLocalHead(slotPlan)
	case PeerFetchRequestInventory:
		applier.RequestInventory(slotPlan)
		result.RequestInventory = true
	case PeerFetchDelay:
		applier.DelayFetch(slotPlan)
	case PeerFetchSend:
		applier.SendFetch(slotPlan)
		result.SendFetch = true
	}
	return result
}

// ApplyFetchSlotPlan executes the downloader-owned peer fetch-slot schedule.
func ApplyFetchSlotPlan(plan FetchSlotPlan, applier FetchSlotPlanApplier) FetchSlotApplyResult {
	var result FetchSlotApplyResult
	if applier == nil {
		return result
	}
	if len(plan.Steps) == 0 {
		plan = plan.withSteps()
	}
	for _, step := range plan.Steps {
		switch step.Action {
		case FetchSlotWaitLocalHead:
			applier.WaitLocalHead(plan)
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchSlotRequestInventory:
			applier.RequestInventory(plan)
			result.RequestInventory = true
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchSlotDelay:
			applier.DelayFetch(plan)
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		case FetchSlotSend:
			applier.SendFetch(plan)
			result.SendFetch = true
			result.AppliedSteps = append(result.AppliedSteps, step.Action)
		default:
			result.UnknownSteps = append(result.UnknownSteps, step.Action)
		}
	}
	return result
}
