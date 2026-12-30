package downloader

import (
	"errors"
	"reflect"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
)

func TestNewFetchRequestStateEmpty(t *testing.T) {
	state := NewFetchRequestState(nil)
	if state.Inflight != 0 {
		t.Fatalf("inflight = %d, want 0", state.Inflight)
	}
	if state.Pending != nil || state.PendingIDs != nil || state.RequestedHashes != nil {
		t.Fatalf("empty state has maps/lists: %+v", state)
	}
}

func TestNewFetchRequestStateBuildsPendingMaps(t *testing.T) {
	batch := []types.BlockID{queueID(1), queueID(2)}
	state := NewFetchRequestState(batch)

	if state.Inflight != 2 {
		t.Fatalf("inflight = %d, want 2", state.Inflight)
	}
	if got, want := state.Pending[batch[0].Hash], uint64(1); got != want {
		t.Fatalf("pending first = %d, want %d", got, want)
	}
	if got, want := state.Pending[batch[1].Hash], uint64(2); got != want {
		t.Fatalf("pending second = %d, want %d", got, want)
	}
	if !reflect.DeepEqual(state.PendingIDs[batch[0].Hash], batch[0]) {
		t.Fatalf("pending id first = %+v, want %+v", state.PendingIDs[batch[0].Hash], batch[0])
	}
	if !reflect.DeepEqual(state.RequestedHashes, []tcommon.Hash{batch[0].Hash, batch[1].Hash}) {
		t.Fatalf("requested hashes = %x, want batch order", state.RequestedHashes)
	}
}

func TestNewFetchRequestStateDeduplicatesHashes(t *testing.T) {
	first := types.BlockID{Hash: tcommon.Hash{0xaa}, Num: 1}
	batch := []types.BlockID{first, {Hash: first.Hash, Num: 2}, queueID(3)}
	plan := PlanFetchSlot(FetchSlotInput{Batch: batch})
	for _, state := range []FetchRequestState{NewFetchRequestState(batch), NewFetchRequestStateOwned(batch), plan.Request} {
		if state.Inflight != 2 || len(state.Pending) != 2 || state.PendingIDs[first.Hash] != first {
			t.Fatal(state)
		}
	}
	got, rest := DrainNextFetchBatchPrefix(batch, 2, func(types.BlockID) FetchCandidateFacts { return FetchCandidateFacts{ReservedPath: true} })
	if len(rest) != 0 || len(got) != 2 || !reflect.DeepEqual(plan.Batch, got) || len(plan.Request.RequestedHashes) != 2 {
		t.Fatalf("plan=%v batch=%v rest=%v", plan, got, rest)
	}
}

func TestAcknowledgeFetchReceiptRejectsUnknownHash(t *testing.T) {
	request := NewFetchRequestState([]types.BlockID{queueID(1)})
	got := AcknowledgeFetchReceipt(FetchReceiptState{
		Inflight:   request.Inflight,
		Pending:    request.Pending,
		PendingIDs: request.PendingIDs,
	}, queueID(2).Hash, 2)

	if got.Accepted {
		t.Fatal("unknown hash was accepted")
	}
	if got.Inflight != 1 || got.BatchDone {
		t.Fatalf("result = %+v, want inflight 1 and batch not done", got)
	}
	if _, ok := request.Pending[queueID(1).Hash]; !ok {
		t.Fatal("pending entry was deleted for unknown hash")
	}
}

func TestAcknowledgeFetchReceiptRejectsWrongNumber(t *testing.T) {
	request := NewFetchRequestState([]types.BlockID{queueID(1)})
	got := AcknowledgeFetchReceipt(FetchReceiptState{
		Inflight:   request.Inflight,
		Pending:    request.Pending,
		PendingIDs: request.PendingIDs,
	}, queueID(1).Hash, 2)

	if got.Accepted {
		t.Fatal("wrong block number was accepted")
	}
	if got.Inflight != 1 || got.BatchDone {
		t.Fatalf("result = %+v, want inflight 1 and batch not done", got)
	}
	if _, ok := request.PendingIDs[queueID(1).Hash]; !ok {
		t.Fatal("pending id was deleted for wrong number")
	}
}

func TestAcknowledgeFetchReceiptDeletesPendingAndDecrementsInflight(t *testing.T) {
	batch := []types.BlockID{queueID(1), queueID(2)}
	request := NewFetchRequestState(batch)
	got := AcknowledgeFetchReceipt(FetchReceiptState{
		Inflight:   request.Inflight,
		Pending:    request.Pending,
		PendingIDs: request.PendingIDs,
	}, batch[0].Hash, batch[0].Num)

	if !got.Accepted {
		t.Fatal("matching receipt was rejected")
	}
	if got.Inflight != 1 || got.BatchDone {
		t.Fatalf("result = %+v, want inflight 1 and batch not done", got)
	}
	if _, ok := request.Pending[batch[0].Hash]; ok {
		t.Fatal("acked pending entry was not deleted")
	}
	if _, ok := request.PendingIDs[batch[0].Hash]; ok {
		t.Fatal("acked pending id was not deleted")
	}
	if got, want := request.Pending[batch[1].Hash], batch[1].Num; got != want {
		t.Fatalf("remaining pending = %d, want %d", got, want)
	}
}

func TestAcknowledgeFetchReceiptDoesNotUnderflowInflight(t *testing.T) {
	bid := queueID(1)
	pending := map[tcommon.Hash]uint64{bid.Hash: bid.Num}
	pendingIDs := map[tcommon.Hash]types.BlockID{bid.Hash: bid}

	got := AcknowledgeFetchReceipt(FetchReceiptState{
		Pending:    pending,
		PendingIDs: pendingIDs,
	}, bid.Hash, bid.Num)

	if !got.Accepted || got.Inflight != 0 || !got.BatchDone {
		t.Fatalf("result = %+v, want accepted done with inflight 0", got)
	}
	if len(pending) != 0 || len(pendingIDs) != 0 {
		t.Fatalf("pending maps were not cleared: %d/%d", len(pending), len(pendingIDs))
	}
}

func TestPlanFetchReceiptSettlement(t *testing.T) {
	rejected := PlanFetchReceiptSettlement(FetchReceiptResult{Inflight: 2})
	if rejected.Accepted || rejected.DeleteRequestedHash || rejected.DrainBuffered {
		t.Fatalf("rejected settlement = %+v, want no side effects", rejected)
	}

	partial := PlanFetchReceiptSettlement(FetchReceiptResult{Accepted: true, Inflight: 1})
	if !partial.Accepted || partial.Inflight != 1 || partial.BatchDone || !partial.DeleteRequestedHash || !partial.AdvanceFetchSeq || !partial.StopFetchTimer || !partial.RearmFetchTimer || partial.FillFetchSlots || !partial.DrainBuffered {
		t.Fatalf("partial settlement = %+v, want rearm without fill", partial)
	}
	if got, want := fetchReceiptStepActions(partial.LockedPreBuffer), []FetchReceiptSettlementStepAction{
		FetchReceiptDeleteRequestedHash,
		FetchReceiptAdvanceFetchSeq,
		FetchReceiptUpdateInflight,
		FetchReceiptStopFetchTimer,
		FetchReceiptRearmFetchTimer,
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("partial pre-buffer steps = %+v, want %+v", got, want)
	}
	if got, want := fetchReceiptStepActions(partial.LockedPostBuffer), []FetchReceiptSettlementStepAction{FetchReceiptMirrorLegacy}; !reflect.DeepEqual(got, want) {
		t.Fatalf("partial post-buffer steps = %+v, want %+v", got, want)
	}
	if got, want := fetchReceiptStepActions(partial.AfterUnlock), []FetchReceiptSettlementStepAction{FetchReceiptDrainBuffered}; !reflect.DeepEqual(got, want) {
		t.Fatalf("partial after-unlock steps = %+v, want %+v", got, want)
	}

	done := PlanFetchReceiptSettlement(FetchReceiptResult{Accepted: true, BatchDone: true})
	if !done.Accepted || done.Inflight != 0 || !done.BatchDone || !done.DeleteRequestedHash || !done.AdvanceFetchSeq || !done.StopFetchTimer || done.RearmFetchTimer || !done.FillFetchSlots || !done.DrainBuffered {
		t.Fatalf("done settlement = %+v, want fill without rearm", done)
	}
	if got, want := fetchReceiptStepActions(done.LockedPreBuffer), []FetchReceiptSettlementStepAction{
		FetchReceiptDeleteRequestedHash,
		FetchReceiptAdvanceFetchSeq,
		FetchReceiptUpdateInflight,
		FetchReceiptStopFetchTimer,
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("done pre-buffer steps = %+v, want %+v", got, want)
	}
	if got, want := fetchReceiptStepActions(done.LockedPostBuffer), []FetchReceiptSettlementStepAction{FetchReceiptFillFetchSlots, FetchReceiptMirrorLegacy}; !reflect.DeepEqual(got, want) {
		t.Fatalf("done post-buffer steps = %+v, want %+v", got, want)
	}
	if got, want := fetchReceiptStepActions(done.AfterUnlock), []FetchReceiptSettlementStepAction{FetchReceiptDrainBuffered}; !reflect.DeepEqual(got, want) {
		t.Fatalf("done after-unlock steps = %+v, want %+v", got, want)
	}
	if len(done.LockedPreBuffer) < 3 || done.LockedPreBuffer[2].Inflight != 0 || len(partial.LockedPreBuffer) < 3 || partial.LockedPreBuffer[2].Inflight != 1 {
		t.Fatalf("update-inflight steps = done %+v partial %+v, want 0/1", done.LockedPreBuffer, partial.LockedPreBuffer)
	}
}

func TestPlanFetchReceiptRun(t *testing.T) {
	rejected := PlanFetchReceiptRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Inflight: 2},
	})
	if !reflect.DeepEqual(rejected, FetchReceiptRunPlan{}) {
		t.Fatalf("rejected run = %+v, want no settlement or dispatch", rejected)
	}
	rejected = PlanFetchReceiptRunAfterDrain(rejected, FetchReceiptRunAfterDrainInput{
		OutboundRequests: 2,
		Progress:         SessionProgress{Syncing: true},
	})
	if !reflect.DeepEqual(rejected, FetchReceiptRunPlan{}) {
		t.Fatalf("rejected after-drain run = %+v, want no dispatch", rejected)
	}

	active := PlanFetchReceiptRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Accepted: true, BatchDone: true},
	})
	if !active.Settlement.Accepted || !active.Settlement.FillFetchSlots || active.Settlement.RearmFetchTimer || !active.Settlement.DrainBuffered {
		t.Fatalf("active settlement = %+v, want batch-done settlement", active.Settlement)
	}
	active = PlanFetchReceiptRunAfterDrain(active, FetchReceiptRunAfterDrainInput{
		OutboundRequests: 2,
		Progress:         SessionProgress{Syncing: true},
	})
	wantDispatch := FetchReceiptDispatchPlan{
		SendOutboundRequests: true,
		Steps:                []FetchReceiptDispatchStep{{Action: FetchReceiptDispatchSendOutbound}},
	}
	if !reflect.DeepEqual(active.Dispatch, wantDispatch) {
		t.Fatalf("active dispatch = %+v, want %+v", active.Dispatch, wantDispatch)
	}
	buffer := FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(12)}
	active = PlanFetchReceiptRunBuffer(active, buffer)
	if active.Buffer != buffer {
		t.Fatalf("active buffer = %+v, want %+v", active.Buffer, buffer)
	}

	paused := PlanFetchReceiptRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Accepted: true, Inflight: 1},
	})
	if !paused.Settlement.RearmFetchTimer || paused.Settlement.FillFetchSlots {
		t.Fatalf("paused settlement = %+v, want partial-batch settlement", paused.Settlement)
	}
	paused = PlanFetchReceiptRunAfterDrain(paused, FetchReceiptRunAfterDrainInput{
		OutboundRequests: 2,
		Progress:         SessionProgress{Syncing: true, Paused: true},
	})
	if !reflect.DeepEqual(paused.Dispatch, FetchReceiptDispatchPlan{}) {
		t.Fatalf("paused dispatch = %+v, want no action", paused.Dispatch)
	}

	if got := PlanFetchReceiptRunBuffer(FetchReceiptRunPlan{}, buffer); got.Buffer != (FetchedBlockBufferPlan{}) {
		t.Fatalf("rejected buffer run = %+v, want no buffer", got)
	}
}

func TestApplyFetchReceiptRunPlan(t *testing.T) {
	settlementApplier := new(recordingFetchReceiptSettlementApplier)
	bufferApplier := new(recordingFetchedBlockBufferApplier)
	dispatchApplier := new(recordingFetchReceiptDispatchApplier)
	buffer := FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)}
	plan := FetchReceiptRunPlan{
		Settlement: FetchReceiptSettlement{
			LockedPreBuffer: []FetchReceiptSettlementStep{
				{Action: FetchReceiptDeleteRequestedHash},
				{Action: FetchReceiptUpdateInflight, Inflight: 3},
				{Action: FetchReceiptSettlementStepAction(255)},
			},
			LockedPostBuffer: []FetchReceiptSettlementStep{
				{Action: FetchReceiptFillFetchSlots},
				{Action: FetchReceiptMirrorLegacy},
			},
			AfterUnlock: []FetchReceiptSettlementStep{
				{Action: FetchReceiptDrainBuffered},
			},
		},
		Buffer: buffer,
		Dispatch: FetchReceiptDispatchPlan{Steps: []FetchReceiptDispatchStep{
			{Action: FetchReceiptDispatchSendOutbound},
			{Action: FetchReceiptDispatchStepAction(254)},
		}},
	}

	pre := ApplyFetchReceiptRunLockedPreBufferPlan(plan, settlementApplier)
	bufferResult := ApplyFetchReceiptRunLockedBufferPlan(plan, bufferApplier)
	post := ApplyFetchReceiptRunLockedPostBufferPlan(plan, settlementApplier)
	after := ApplyFetchReceiptRunAfterUnlockPlan(plan, settlementApplier)
	dispatch := ApplyFetchReceiptRunDispatchPlan(plan, dispatchApplier)

	wantSettlement := []FetchReceiptSettlementStepAction{
		FetchReceiptDeleteRequestedHash,
		FetchReceiptUpdateInflight,
		FetchReceiptFillFetchSlots,
		FetchReceiptMirrorLegacy,
		FetchReceiptDrainBuffered,
	}
	if !reflect.DeepEqual(settlementApplier.calls, wantSettlement) || settlementApplier.inflight != 3 {
		t.Fatalf("run settlement calls/inflight = %+v/%d, want %+v/3", settlementApplier.calls, settlementApplier.inflight, wantSettlement)
	}
	if !reflect.DeepEqual(bufferApplier.staged, []FetchedBlockBufferPlan{buffer}) {
		t.Fatalf("run buffer staged = %+v, want %+v", bufferApplier.staged, []FetchedBlockBufferPlan{buffer})
	}
	if dispatchApplier.sent != 1 {
		t.Fatalf("run dispatch sends = %d, want 1", dispatchApplier.sent)
	}
	if !reflect.DeepEqual(pre.LockedPreBuffer.AppliedSteps, []FetchReceiptSettlementStepAction{FetchReceiptDeleteRequestedHash, FetchReceiptUpdateInflight}) ||
		!reflect.DeepEqual(pre.LockedPreBuffer.UnknownSteps, []FetchReceiptSettlementStepAction{FetchReceiptSettlementStepAction(255)}) ||
		len(pre.Buffer.AppliedActions) != 0 ||
		len(pre.LockedPostBuffer.AppliedSteps) != 0 ||
		len(pre.AfterUnlock.AppliedSteps) != 0 ||
		len(pre.Dispatch.AppliedSteps) != 0 ||
		!reflect.DeepEqual(pre.Plan, plan) {
		t.Fatalf("run pre-buffer result = %+v, want pre-buffer only", pre)
	}
	if !reflect.DeepEqual(bufferResult.Buffer.AppliedActions, []FetchedBlockBufferAction{FetchedBlockBufferStage}) ||
		len(bufferResult.LockedPreBuffer.AppliedSteps) != 0 ||
		len(bufferResult.LockedPostBuffer.AppliedSteps) != 0 ||
		len(bufferResult.AfterUnlock.AppliedSteps) != 0 ||
		len(bufferResult.Dispatch.AppliedSteps) != 0 ||
		!reflect.DeepEqual(bufferResult.Plan, plan) {
		t.Fatalf("run buffer result = %+v, want buffer stage only", bufferResult)
	}
	if !reflect.DeepEqual(post.LockedPostBuffer.AppliedSteps, []FetchReceiptSettlementStepAction{FetchReceiptFillFetchSlots, FetchReceiptMirrorLegacy}) ||
		post.LockedPostBuffer.OutboundRequests != 2 ||
		!post.LockedPostBuffer.FilledFetchSlots ||
		!reflect.DeepEqual(post.Plan, plan) {
		t.Fatalf("run post-buffer result = %+v, want fill+mirror with two outbound requests", post)
	}
	if !reflect.DeepEqual(after.AfterUnlock.AppliedSteps, []FetchReceiptSettlementStepAction{FetchReceiptDrainBuffered}) ||
		!reflect.DeepEqual(after.Plan, plan) {
		t.Fatalf("run after-unlock result = %+v, want drain", after)
	}
	if !reflect.DeepEqual(dispatch.Dispatch.AppliedSteps, []FetchReceiptDispatchStepAction{FetchReceiptDispatchSendOutbound}) ||
		!reflect.DeepEqual(dispatch.Dispatch.UnknownSteps, []FetchReceiptDispatchStepAction{FetchReceiptDispatchStepAction(254)}) ||
		!reflect.DeepEqual(dispatch.Plan, plan) {
		t.Fatalf("run dispatch result = %+v, want send and unknown [254]", dispatch)
	}

	if nilPre := ApplyFetchReceiptRunLockedPreBufferPlan(plan, nil); len(nilPre.LockedPreBuffer.AppliedSteps) != 0 || len(nilPre.LockedPreBuffer.UnknownSteps) != 0 {
		t.Fatalf("nil pre-buffer run result = %+v, want empty", nilPre)
	}
	if nilBuffer := ApplyFetchReceiptRunLockedBufferPlan(plan, nil); len(nilBuffer.Buffer.AppliedActions) != 0 || len(nilBuffer.Buffer.UnknownActions) != 0 {
		t.Fatalf("nil buffer run result = %+v, want empty", nilBuffer)
	}
	if nilPost := ApplyFetchReceiptRunLockedPostBufferPlan(plan, nil); len(nilPost.LockedPostBuffer.AppliedSteps) != 0 || len(nilPost.LockedPostBuffer.UnknownSteps) != 0 {
		t.Fatalf("nil post-buffer run result = %+v, want empty", nilPost)
	}
	if nilAfter := ApplyFetchReceiptRunAfterUnlockPlan(plan, nil); len(nilAfter.AfterUnlock.AppliedSteps) != 0 || len(nilAfter.AfterUnlock.UnknownSteps) != 0 {
		t.Fatalf("nil after-unlock run result = %+v, want empty", nilAfter)
	}
	if nilDispatch := ApplyFetchReceiptRunDispatchPlan(plan, nil); len(nilDispatch.Dispatch.AppliedSteps) != 0 || len(nilDispatch.Dispatch.UnknownSteps) != 0 {
		t.Fatalf("nil dispatch run result = %+v, want empty", nilDispatch)
	}
}

func TestApplyFetchReceiptRunBuildsPlanForRemainingPhases(t *testing.T) {
	settlementApplier := new(recordingFetchReceiptSettlementApplier)
	receipt := FetchReceiptResult{Accepted: true, Inflight: 3, BatchDone: false}

	result := ApplyFetchReceiptRun(FetchReceiptRunInput{Receipt: receipt}, settlementApplier)

	wantPre := []FetchReceiptSettlementStepAction{
		FetchReceiptDeleteRequestedHash,
		FetchReceiptAdvanceFetchSeq,
		FetchReceiptUpdateInflight,
		FetchReceiptStopFetchTimer,
		FetchReceiptRearmFetchTimer,
	}
	if !reflect.DeepEqual(settlementApplier.calls, wantPre) || settlementApplier.inflight != 3 {
		t.Fatalf("pre-buffer calls/inflight = %+v/%d, want %+v/3", settlementApplier.calls, settlementApplier.inflight, wantPre)
	}
	if !reflect.DeepEqual(result.LockedPreBuffer.AppliedSteps, wantPre) ||
		len(result.LockedPreBuffer.UnknownSteps) != 0 ||
		len(result.Buffer.AppliedActions) != 0 ||
		len(result.LockedPostBuffer.AppliedSteps) != 0 ||
		len(result.AfterUnlock.AppliedSteps) != 0 ||
		len(result.Dispatch.AppliedSteps) != 0 {
		t.Fatalf("input receipt run result = %+v, want pre-buffer only", result)
	}
	wantPlan := FetchReceiptRunPlan{Settlement: PlanFetchReceiptSettlement(receipt)}
	if !reflect.DeepEqual(result.Plan, wantPlan) {
		t.Fatalf("input receipt run plan = %+v, want %+v", result.Plan, wantPlan)
	}

	buffer := FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)}
	remaining := PlanFetchReceiptRunBuffer(result.Plan, buffer)
	bufferApplier := new(recordingFetchedBlockBufferApplier)
	bufferResult := ApplyFetchReceiptRunLockedBufferPlan(remaining, bufferApplier)
	if !reflect.DeepEqual(bufferResult.Buffer.AppliedActions, []FetchedBlockBufferAction{FetchedBlockBufferStage}) ||
		!reflect.DeepEqual(bufferApplier.staged, []FetchedBlockBufferPlan{buffer}) ||
		!reflect.DeepEqual(bufferResult.Plan, remaining) {
		t.Fatalf("remaining buffer result = %+v staged=%+v, want staged plan", bufferResult, bufferApplier.staged)
	}
}

func TestApplyFetchReceiptSessionLockedRunOrdersSettlementBufferAndRefill(t *testing.T) {
	buffer := FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)}
	applier := &recordingFetchReceiptSessionRunApplier{buffer: buffer}

	result := ApplyFetchReceiptSessionLockedRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Accepted: true, BatchDone: true},
	}, applier)

	wantEvents := []string{"delete", "advance", "inflight", "stop", "plan-buffer", "stage", "fill", "mirror"}
	if !reflect.DeepEqual(applier.events, wantEvents) {
		t.Fatalf("session locked events = %+v, want %+v", applier.events, wantEvents)
	}
	if result.Plan.Buffer != buffer || !result.Plan.Settlement.Accepted || !result.Plan.Settlement.FillFetchSlots {
		t.Fatalf("session locked plan = %+v, want accepted buffered batch-done plan", result.Plan)
	}
	if !reflect.DeepEqual(result.LockedPreBuffer.AppliedSteps, []FetchReceiptSettlementStepAction{
		FetchReceiptDeleteRequestedHash,
		FetchReceiptAdvanceFetchSeq,
		FetchReceiptUpdateInflight,
		FetchReceiptStopFetchTimer,
	}) {
		t.Fatalf("session pre-buffer steps = %+v, want delete/advance/update/stop", result.LockedPreBuffer.AppliedSteps)
	}
	if !reflect.DeepEqual(result.Buffer.AppliedActions, []FetchedBlockBufferAction{FetchedBlockBufferStage}) ||
		!reflect.DeepEqual(applier.staged, []FetchedBlockBufferPlan{buffer}) {
		t.Fatalf("session buffer result = %+v staged=%+v, want staged buffer", result.Buffer, applier.staged)
	}
	if !reflect.DeepEqual(result.LockedPostBuffer.AppliedSteps, []FetchReceiptSettlementStepAction{
		FetchReceiptFillFetchSlots,
		FetchReceiptMirrorLegacy,
	}) || result.OutboundRequests != 2 {
		t.Fatalf("session post-buffer = %+v outbound=%d, want fill+mirror with two outbound requests",
			result.LockedPostBuffer, result.OutboundRequests)
	}
}

func TestApplyFetchReceiptSessionLockedRunStopsAfterStageFailure(t *testing.T) {
	stageErr := errors.New("persist staged body")
	buffer := FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)}
	applier := &recordingFetchReceiptSessionRunApplier{
		buffer: buffer,
		stageAcceptance: StagedBodyAcceptance{
			Write: rawdb.SyncStagedBlockWriteResult{ProgressWriteError: stageErr},
		},
	}

	result := ApplyFetchReceiptSessionLockedRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Accepted: true, BatchDone: true},
	}, applier)

	wantEvents := []string{"delete", "advance", "inflight", "stop", "plan-buffer", "stage"}
	if !reflect.DeepEqual(applier.events, wantEvents) {
		t.Fatalf("stage-failed session events = %+v, want %+v", applier.events, wantEvents)
	}
	if !result.Buffer.StageFailed ||
		!result.Buffer.HasStageAcceptance ||
		!errors.Is(result.Buffer.StageAcceptance.FailureError(), stageErr) {
		t.Fatalf("buffer result = %+v, want staged-body failure %v", result.Buffer, stageErr)
	}
	if len(result.LockedPostBuffer.AppliedSteps) != 0 || result.OutboundRequests != 0 {
		t.Fatalf("post-buffer result = %+v outbound=%d, want skipped after stage failure", result.LockedPostBuffer, result.OutboundRequests)
	}
	if result.Plan.Settlement.FillFetchSlots ||
		result.Plan.Settlement.DrainBuffered ||
		len(result.Plan.Settlement.LockedPostBuffer) != 0 ||
		len(result.Plan.Settlement.AfterUnlock) != 0 {
		t.Fatalf("stage-failed plan settlement = %+v, want no refill or drain", result.Plan.Settlement)
	}
}

func TestApplyFetchReceiptSessionLockedRunFromStateAcknowledgesBeforePlanning(t *testing.T) {
	batch := []types.BlockID{queueID(20), queueID(21)}
	request := NewFetchRequestState(batch)
	buffer := FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: batch[0]}
	applier := &recordingFetchReceiptSessionRunApplier{buffer: buffer}

	result := ApplyFetchReceiptSessionLockedRunFromState(FetchReceiptSessionLockedRunInput{
		State: FetchReceiptState{
			Inflight:   request.Inflight,
			Pending:    request.Pending,
			PendingIDs: request.PendingIDs,
		},
		Hash: batch[0].Hash,
		Num:  batch[0].Num,
	}, applier)

	if !result.Plan.Settlement.Accepted || result.Plan.Settlement.Inflight != 1 || result.Plan.Settlement.BatchDone {
		t.Fatalf("settlement = %+v, want accepted with one in-flight remaining", result.Plan.Settlement)
	}
	if _, ok := request.Pending[batch[0].Hash]; ok {
		t.Fatal("acked pending entry remained after session run")
	}
	if got, want := request.Pending[batch[1].Hash], batch[1].Num; got != want {
		t.Fatalf("remaining pending = %d, want %d", got, want)
	}
	wantEvents := []string{"delete", "advance", "inflight", "stop", "rearm", "plan-buffer", "stage", "mirror"}
	if !reflect.DeepEqual(applier.events, wantEvents) {
		t.Fatalf("events = %+v, want %+v", applier.events, wantEvents)
	}
}

func TestApplyFetchReceiptSessionLockedRunFromStateRejectsUnknownHash(t *testing.T) {
	request := NewFetchRequestState([]types.BlockID{queueID(20)})
	applier := &recordingFetchReceiptSessionRunApplier{buffer: FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)}}

	result := ApplyFetchReceiptSessionLockedRunFromState(FetchReceiptSessionLockedRunInput{
		State: FetchReceiptState{
			Inflight:   request.Inflight,
			Pending:    request.Pending,
			PendingIDs: request.PendingIDs,
		},
		Hash: queueID(99).Hash,
		Num:  99,
	}, applier)

	if !reflect.DeepEqual(result.Plan, FetchReceiptRunPlan{}) || len(result.LockedPreBuffer.AppliedSteps) != 0 || len(result.Buffer.AppliedActions) != 0 || len(applier.events) != 0 {
		t.Fatalf("rejected result/events = %+v/%+v, want no side effects", result, applier.events)
	}
	if _, ok := request.Pending[queueID(20).Hash]; !ok {
		t.Fatal("pending entry was deleted for rejected receipt")
	}
}

func TestApplyFetchReceiptSessionAfterUnlockDrainsBeforeDispatch(t *testing.T) {
	buffer := FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)}
	applier := &recordingFetchReceiptSessionRunApplier{
		buffer:   buffer,
		progress: SessionProgress{Syncing: true},
	}
	locked := ApplyFetchReceiptSessionLockedRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Accepted: true, BatchDone: true},
	}, applier)
	dispatch := new(recordingFetchReceiptDispatchApplier)

	result := ApplyFetchReceiptSessionAfterUnlockPlan(locked.Plan, locked.OutboundRequests, applier, dispatch)

	wantTail := []string{"drain", "progress"}
	if gotTail := applier.events[len(applier.events)-2:]; !reflect.DeepEqual(gotTail, wantTail) {
		t.Fatalf("session after-unlock tail events = %+v, want %+v", gotTail, wantTail)
	}
	if !reflect.DeepEqual(result.AfterUnlock.AppliedSteps, []FetchReceiptSettlementStepAction{FetchReceiptDrainBuffered}) {
		t.Fatalf("session after-unlock steps = %+v, want drain", result.AfterUnlock.AppliedSteps)
	}
	if dispatch.sent != 1 ||
		!result.Plan.Dispatch.SendOutboundRequests ||
		!reflect.DeepEqual(result.Dispatch.AppliedSteps, []FetchReceiptDispatchStepAction{FetchReceiptDispatchSendOutbound}) {
		t.Fatalf("session dispatch result = %+v sent=%d plan=%+v, want post-drain send",
			result.Dispatch, dispatch.sent, result.Plan.Dispatch)
	}
}

func TestApplyFetchReceiptSessionAfterUnlockSkipsDispatchWhenDrainPaused(t *testing.T) {
	applier := &recordingFetchReceiptSessionRunApplier{
		buffer:   FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)},
		progress: SessionProgress{Syncing: false, Paused: true},
	}
	locked := ApplyFetchReceiptSessionLockedRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Accepted: true, BatchDone: true},
	}, applier)
	dispatch := new(recordingFetchReceiptDispatchApplier)

	result := ApplyFetchReceiptSessionAfterUnlockPlan(locked.Plan, locked.OutboundRequests, applier, dispatch)

	wantTail := []string{"drain", "progress"}
	if gotTail := applier.events[len(applier.events)-2:]; !reflect.DeepEqual(gotTail, wantTail) {
		t.Fatalf("paused after-unlock tail events = %+v, want %+v", gotTail, wantTail)
	}
	if dispatch.sent != 0 ||
		result.Plan.Dispatch.SendOutboundRequests ||
		len(result.Dispatch.AppliedSteps) != 0 {
		t.Fatalf("paused dispatch result = %+v sent=%d plan=%+v, want no send after paused drain",
			result.Dispatch, dispatch.sent, result.Plan.Dispatch)
	}
}

func TestApplyFetchReceiptSessionLockedRunSkipsBufferForRejectedReceipt(t *testing.T) {
	applier := &recordingFetchReceiptSessionRunApplier{
		buffer: FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: queueID(20)},
	}

	result := ApplyFetchReceiptSessionLockedRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Inflight: 2},
	}, applier)

	if !reflect.DeepEqual(result.Plan, FetchReceiptRunPlan{}) ||
		len(applier.events) != 0 ||
		len(result.Buffer.AppliedActions) != 0 ||
		len(result.LockedPostBuffer.AppliedSteps) != 0 ||
		result.OutboundRequests != 0 {
		t.Fatalf("rejected session result = %+v events=%+v, want no side effects", result, applier.events)
	}

	nilResult := ApplyFetchReceiptSessionLockedRun(FetchReceiptRunInput{
		Receipt: FetchReceiptResult{Accepted: true, BatchDone: true},
	}, nil)
	if !nilResult.Plan.Settlement.Accepted ||
		len(nilResult.LockedPreBuffer.AppliedSteps) != 0 ||
		len(nilResult.Buffer.AppliedActions) != 0 ||
		len(nilResult.LockedPostBuffer.AppliedSteps) != 0 {
		t.Fatalf("nil applier session result = %+v, want plan without side effects", nilResult)
	}
}

func TestApplyFetchReceiptSettlementPlan(t *testing.T) {
	applier := new(recordingFetchReceiptSettlementApplier)
	plan := FetchReceiptSettlement{
		LockedPreBuffer: []FetchReceiptSettlementStep{
			{Action: FetchReceiptDeleteRequestedHash},
			{Action: FetchReceiptUpdateInflight, Inflight: 3},
			{Action: FetchReceiptSettlementStepAction(255)},
		},
		LockedPostBuffer: []FetchReceiptSettlementStep{
			{Action: FetchReceiptFillFetchSlots},
			{Action: FetchReceiptMirrorLegacy},
		},
		AfterUnlock: []FetchReceiptSettlementStep{
			{Action: FetchReceiptDrainBuffered},
		},
	}
	preResult := ApplyFetchReceiptSettlementLockedPreBufferPlan(plan, applier)
	postResult := ApplyFetchReceiptSettlementLockedPostBufferPlan(plan, applier)
	afterResult := ApplyFetchReceiptSettlementAfterUnlockPlan(plan, applier)

	want := []FetchReceiptSettlementStepAction{
		FetchReceiptDeleteRequestedHash,
		FetchReceiptUpdateInflight,
		FetchReceiptFillFetchSlots,
		FetchReceiptMirrorLegacy,
		FetchReceiptDrainBuffered,
	}
	if !reflect.DeepEqual(applier.calls, want) || applier.inflight != 3 {
		t.Fatalf("settlement calls/inflight = %+v/%d, want %+v/3", applier.calls, applier.inflight, want)
	}
	if !reflect.DeepEqual(preResult.AppliedSteps, []FetchReceiptSettlementStepAction{FetchReceiptDeleteRequestedHash, FetchReceiptUpdateInflight}) ||
		!reflect.DeepEqual(preResult.UnknownSteps, []FetchReceiptSettlementStepAction{FetchReceiptSettlementStepAction(255)}) {
		t.Fatalf("pre-buffer apply result = %+v, want delete+inflight and unknown step", preResult)
	}
	if !reflect.DeepEqual(postResult.AppliedSteps, []FetchReceiptSettlementStepAction{FetchReceiptFillFetchSlots, FetchReceiptMirrorLegacy}) ||
		postResult.OutboundRequests != 2 || !postResult.FilledFetchSlots || len(postResult.UnknownSteps) != 0 {
		t.Fatalf("post-buffer apply result = %+v, want fill+mirror with two outbound requests", postResult)
	}
	if !reflect.DeepEqual(afterResult.AppliedSteps, []FetchReceiptSettlementStepAction{FetchReceiptDrainBuffered}) || len(afterResult.UnknownSteps) != 0 {
		t.Fatalf("after-unlock apply result = %+v, want drain", afterResult)
	}

	applier.calls = nil
	preResult = ApplyFetchReceiptSettlementLockedPreBufferPlan(FetchReceiptSettlement{
		Accepted:            true,
		Inflight:            4,
		DeleteRequestedHash: true,
		AdvanceFetchSeq:     true,
		StopFetchTimer:      true,
		RearmFetchTimer:     true,
	}, applier)
	want = []FetchReceiptSettlementStepAction{
		FetchReceiptDeleteRequestedHash,
		FetchReceiptAdvanceFetchSeq,
		FetchReceiptUpdateInflight,
		FetchReceiptStopFetchTimer,
		FetchReceiptRearmFetchTimer,
	}
	if !reflect.DeepEqual(applier.calls, want) || applier.inflight != 4 {
		t.Fatalf("fallback pre-buffer calls/inflight = %+v/%d, want %+v/4", applier.calls, applier.inflight, want)
	}
	if !reflect.DeepEqual(preResult.AppliedSteps, want) || len(preResult.UnknownSteps) != 0 {
		t.Fatalf("fallback pre-buffer result = %+v, want generated pre-buffer steps", preResult)
	}
	if nilResult := ApplyFetchReceiptSettlementLockedPreBufferPlan(FetchReceiptSettlement{Accepted: true}, nil); len(nilResult.AppliedSteps) != 0 || len(nilResult.UnknownSteps) != 0 || nilResult.FilledFetchSlots {
		t.Fatalf("nil pre-buffer result = %+v, want empty", nilResult)
	}
	if nilResult := ApplyFetchReceiptSettlementLockedPostBufferPlan(FetchReceiptSettlement{Accepted: true}, nil); len(nilResult.AppliedSteps) != 0 || len(nilResult.UnknownSteps) != 0 || nilResult.FilledFetchSlots {
		t.Fatalf("nil post-buffer result = %+v, want empty", nilResult)
	}
	if nilResult := ApplyFetchReceiptSettlementAfterUnlockPlan(FetchReceiptSettlement{Accepted: true}, nil); len(nilResult.AppliedSteps) != 0 || len(nilResult.UnknownSteps) != 0 || nilResult.FilledFetchSlots {
		t.Fatalf("nil after-unlock result = %+v, want empty", nilResult)
	}
}

func TestPlanFetchReceiptDispatch(t *testing.T) {
	tests := map[string]struct {
		input FetchReceiptDispatchInput
		want  FetchReceiptDispatchPlan
	}{
		"active outbound": {
			input: FetchReceiptDispatchInput{OutboundRequests: 1, Progress: SessionProgress{Syncing: true}},
			want: FetchReceiptDispatchPlan{
				SendOutboundRequests: true,
				Steps:                []FetchReceiptDispatchStep{{Action: FetchReceiptDispatchSendOutbound}},
			},
		},
		"no outbound": {
			input: FetchReceiptDispatchInput{Progress: SessionProgress{Syncing: true}},
			want:  FetchReceiptDispatchPlan{},
		},
		"not syncing": {
			input: FetchReceiptDispatchInput{OutboundRequests: 1},
			want:  FetchReceiptDispatchPlan{},
		},
		"paused": {
			input: FetchReceiptDispatchInput{OutboundRequests: 1, Progress: SessionProgress{Syncing: true, Paused: true}},
			want:  FetchReceiptDispatchPlan{},
		},
	}
	for name, test := range tests {
		if got := PlanFetchReceiptDispatch(test.input); !reflect.DeepEqual(got, test.want) {
			t.Fatalf("%s dispatch = %+v, want %+v", name, got, test.want)
		}
	}
}

func TestApplyFetchReceiptDispatchPlan(t *testing.T) {
	applier := new(recordingFetchReceiptDispatchApplier)
	result := ApplyFetchReceiptDispatchPlan(FetchReceiptDispatchPlan{Steps: []FetchReceiptDispatchStep{
		{Action: FetchReceiptDispatchSendOutbound},
		{Action: FetchReceiptDispatchStepAction(255)},
	}}, applier)
	if applier.sent != 1 {
		t.Fatalf("dispatch sends = %d, want 1", applier.sent)
	}
	if !reflect.DeepEqual(result.AppliedSteps, []FetchReceiptDispatchStepAction{FetchReceiptDispatchSendOutbound}) ||
		!reflect.DeepEqual(result.UnknownSteps, []FetchReceiptDispatchStepAction{FetchReceiptDispatchStepAction(255)}) {
		t.Fatalf("dispatch apply result = %+v, want send applied and unknown [255]", result)
	}

	applier.sent = 0
	result = ApplyFetchReceiptDispatchPlan(FetchReceiptDispatchPlan{SendOutboundRequests: true}, applier)
	if applier.sent != 1 {
		t.Fatalf("fallback dispatch sends = %d, want 1", applier.sent)
	}
	if !reflect.DeepEqual(result.AppliedSteps, []FetchReceiptDispatchStepAction{FetchReceiptDispatchSendOutbound}) ||
		len(result.UnknownSteps) != 0 {
		t.Fatalf("fallback dispatch apply result = %+v, want send applied", result)
	}
	if nilResult := ApplyFetchReceiptDispatchPlan(FetchReceiptDispatchPlan{SendOutboundRequests: true}, nil); len(nilResult.AppliedSteps) != 0 || len(nilResult.UnknownSteps) != 0 {
		t.Fatalf("nil dispatch apply result = %+v, want empty", nilResult)
	}
}

func TestPlanFetchedBlockBuffer(t *testing.T) {
	bid := queueID(10)
	tests := []struct {
		name  string
		facts FetchedBlockBufferFacts
		want  FetchedBlockBufferPlan
	}{
		{
			name:  "at current head ignored",
			facts: FetchedBlockBufferFacts{ID: bid, CurrentHead: bid.Num},
			want:  FetchedBlockBufferPlan{ID: bid},
		},
		{
			name: "existing same height fork conflicts",
			facts: FetchedBlockBufferFacts{
				ID:                   bid,
				CurrentHead:          bid.Num - 1,
				ExistingBuffered:     true,
				ExistingBufferedHash: tcommon.Hash{0xee},
			},
			want: FetchedBlockBufferPlan{Action: FetchedBlockBufferConflict, ID: bid, Kept: tcommon.Hash{0xee}},
		},
		{
			name: "existing same block ignored",
			facts: FetchedBlockBufferFacts{
				ID:                   bid,
				CurrentHead:          bid.Num - 1,
				ExistingBuffered:     true,
				ExistingBufferedHash: bid.Hash,
			},
			want: FetchedBlockBufferPlan{ID: bid},
		},
		{
			name:  "duplicate hash ignored",
			facts: FetchedBlockBufferFacts{ID: bid, CurrentHead: bid.Num - 1, HashBuffered: true, ReservedPath: true},
			want:  FetchedBlockBufferPlan{ID: bid},
		},
		{
			name:  "path reservation failure ignored",
			facts: FetchedBlockBufferFacts{ID: bid, CurrentHead: bid.Num - 1},
			want:  FetchedBlockBufferPlan{ID: bid},
		},
		{
			name:  "fresh future block staged",
			facts: FetchedBlockBufferFacts{ID: bid, CurrentHead: bid.Num - 1, ReservedPath: true},
			want:  FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: bid},
		},
	}
	for _, tt := range tests {
		if got := PlanFetchedBlockBuffer(tt.facts); got != tt.want {
			t.Fatalf("%s: plan = %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

func TestPlanFetchedBlockBufferFromReader(t *testing.T) {
	bid := queueID(10)
	if got := PlanFetchedBlockBufferFromReader(bid, nil); got != (FetchedBlockBufferPlan{ID: bid}) {
		t.Fatalf("nil reader plan = %+v, want ignore with id", got)
	}

	staleReader := &recordingFetchedBlockBufferFactReader{head: bid.Num, hasHead: true}
	if got := PlanFetchedBlockBufferFromReader(bid, staleReader); got != (FetchedBlockBufferPlan{ID: bid}) || len(staleReader.reserved) != 0 {
		t.Fatalf("stale reader plan/reserved = %+v/%+v, want ignore without reserve", got, staleReader.reserved)
	}

	conflictReader := &recordingFetchedBlockBufferFactReader{
		head:    bid.Num - 1,
		hasHead: true,
		buffered: map[uint64]BufferedBlock{
			bid.Num: {Hash: tcommon.Hash{0xee}, Num: bid.Num},
		},
	}
	if got := PlanFetchedBlockBufferFromReader(bid, conflictReader); got != (FetchedBlockBufferPlan{Action: FetchedBlockBufferConflict, ID: bid, Kept: tcommon.Hash{0xee}}) || len(conflictReader.reserved) != 0 {
		t.Fatalf("conflict reader plan/reserved = %+v/%+v, want conflict without reserve", got, conflictReader.reserved)
	}

	duplicateHashReader := &recordingFetchedBlockBufferFactReader{
		head:     bid.Num - 1,
		hasHead:  true,
		hashSeen: map[tcommon.Hash]bool{bid.Hash: true},
	}
	if got := PlanFetchedBlockBufferFromReader(bid, duplicateHashReader); got != (FetchedBlockBufferPlan{ID: bid}) || len(duplicateHashReader.reserved) != 0 {
		t.Fatalf("duplicate-hash reader plan/reserved = %+v/%+v, want ignore without reserve", got, duplicateHashReader.reserved)
	}

	stageReader := &recordingFetchedBlockBufferFactReader{
		head:          bid.Num - 1,
		hasHead:       true,
		reserveResult: true,
	}
	if got := PlanFetchedBlockBufferFromReader(bid, stageReader); got != (FetchedBlockBufferPlan{Action: FetchedBlockBufferStage, ID: bid}) || !reflect.DeepEqual(stageReader.reserved, []types.BlockID{bid}) {
		t.Fatalf("stage reader plan/reserved = %+v/%+v, want stage with reserve", got, stageReader.reserved)
	}
}

func TestApplyFetchedBlockBufferPlan(t *testing.T) {
	applier := new(recordingFetchedBlockBufferApplier)
	conflict := FetchedBlockBufferPlan{
		Action: FetchedBlockBufferConflict,
		ID:     queueID(10),
		Kept:   tcommon.Hash{0xee},
	}
	stage := FetchedBlockBufferPlan{
		Action: FetchedBlockBufferStage,
		ID:     queueID(11),
	}
	unknown := FetchedBlockBufferPlan{
		Action: FetchedBlockBufferAction(255),
		ID:     queueID(12),
	}

	ignoredResult := ApplyFetchedBlockBufferPlan(FetchedBlockBufferPlan{ID: queueID(9)}, applier)
	conflictResult := ApplyFetchedBlockBufferPlan(conflict, applier)
	stageResult := ApplyFetchedBlockBufferPlan(stage, applier)
	unknownResult := ApplyFetchedBlockBufferPlan(unknown, applier)

	if !reflect.DeepEqual(applier.conflicts, []FetchedBlockBufferPlan{conflict}) {
		t.Fatalf("conflicts = %+v, want %+v", applier.conflicts, []FetchedBlockBufferPlan{conflict})
	}
	if !reflect.DeepEqual(applier.staged, []FetchedBlockBufferPlan{stage}) {
		t.Fatalf("staged = %+v, want %+v", applier.staged, []FetchedBlockBufferPlan{stage})
	}
	if len(ignoredResult.AppliedActions) != 0 || len(ignoredResult.UnknownActions) != 0 {
		t.Fatalf("ignored buffer result = %+v, want empty", ignoredResult)
	}
	if !reflect.DeepEqual(conflictResult.AppliedActions, []FetchedBlockBufferAction{FetchedBlockBufferConflict}) ||
		len(conflictResult.UnknownActions) != 0 {
		t.Fatalf("conflict buffer result = %+v, want conflict applied", conflictResult)
	}
	if !reflect.DeepEqual(stageResult.AppliedActions, []FetchedBlockBufferAction{FetchedBlockBufferStage}) ||
		len(stageResult.UnknownActions) != 0 {
		t.Fatalf("stage buffer result = %+v, want stage applied", stageResult)
	}
	if len(unknownResult.AppliedActions) != 0 ||
		!reflect.DeepEqual(unknownResult.UnknownActions, []FetchedBlockBufferAction{FetchedBlockBufferAction(255)}) {
		t.Fatalf("unknown buffer result = %+v, want unknown [255]", unknownResult)
	}
	if nilResult := ApplyFetchedBlockBufferPlan(stage, nil); len(nilResult.AppliedActions) != 0 || len(nilResult.UnknownActions) != 0 {
		t.Fatalf("nil buffer result = %+v, want empty", nilResult)
	}
}

func fetchReceiptStepActions(steps []FetchReceiptSettlementStep) []FetchReceiptSettlementStepAction {
	actions := make([]FetchReceiptSettlementStepAction, 0, len(steps))
	for _, step := range steps {
		actions = append(actions, step.Action)
	}
	return actions
}

type recordingFetchReceiptSettlementApplier struct {
	calls    []FetchReceiptSettlementStepAction
	inflight int
}

func (a *recordingFetchReceiptSettlementApplier) DeleteRequestedHash() {
	a.calls = append(a.calls, FetchReceiptDeleteRequestedHash)
}

func (a *recordingFetchReceiptSettlementApplier) AdvanceFetchSeq() {
	a.calls = append(a.calls, FetchReceiptAdvanceFetchSeq)
}

func (a *recordingFetchReceiptSettlementApplier) UpdateInflight(inflight int) {
	a.calls = append(a.calls, FetchReceiptUpdateInflight)
	a.inflight = inflight
}

func (a *recordingFetchReceiptSettlementApplier) StopFetchTimer() {
	a.calls = append(a.calls, FetchReceiptStopFetchTimer)
}

func (a *recordingFetchReceiptSettlementApplier) RearmFetchTimer() {
	a.calls = append(a.calls, FetchReceiptRearmFetchTimer)
}

func (a *recordingFetchReceiptSettlementApplier) FillFetchSlots() int {
	a.calls = append(a.calls, FetchReceiptFillFetchSlots)
	return 2
}

func (a *recordingFetchReceiptSettlementApplier) MirrorLegacyLocked() {
	a.calls = append(a.calls, FetchReceiptMirrorLegacy)
}

func (a *recordingFetchReceiptSettlementApplier) DrainBuffered() {
	a.calls = append(a.calls, FetchReceiptDrainBuffered)
}

type recordingFetchReceiptDispatchApplier struct {
	sent int
}

func (a *recordingFetchReceiptDispatchApplier) SendOutboundRequests() {
	a.sent++
}

type recordingFetchReceiptSessionRunApplier struct {
	buffer          FetchedBlockBufferPlan
	stageAcceptance StagedBodyAcceptance
	progress        SessionProgress
	events          []string
	inflight        int
	staged          []FetchedBlockBufferPlan
}

func (a *recordingFetchReceiptSessionRunApplier) DeleteRequestedHash() {
	a.events = append(a.events, "delete")
}

func (a *recordingFetchReceiptSessionRunApplier) AdvanceFetchSeq() {
	a.events = append(a.events, "advance")
}

func (a *recordingFetchReceiptSessionRunApplier) UpdateInflight(inflight int) {
	a.events = append(a.events, "inflight")
	a.inflight = inflight
}

func (a *recordingFetchReceiptSessionRunApplier) StopFetchTimer() {
	a.events = append(a.events, "stop")
}

func (a *recordingFetchReceiptSessionRunApplier) RearmFetchTimer() {
	a.events = append(a.events, "rearm")
}

func (a *recordingFetchReceiptSessionRunApplier) FillFetchSlots() int {
	a.events = append(a.events, "fill")
	return 2
}

func (a *recordingFetchReceiptSessionRunApplier) MirrorLegacyLocked() {
	a.events = append(a.events, "mirror")
}

func (a *recordingFetchReceiptSessionRunApplier) DrainBuffered() {
	a.events = append(a.events, "drain")
}

func (a *recordingFetchReceiptSessionRunApplier) FetchReceiptRunProgress() SessionProgress {
	a.events = append(a.events, "progress")
	return a.progress
}

func (a *recordingFetchReceiptSessionRunApplier) PlanFetchedBlockBuffer(FetchReceiptRunPlan) FetchedBlockBufferPlan {
	a.events = append(a.events, "plan-buffer")
	return a.buffer
}

func (a *recordingFetchReceiptSessionRunApplier) DropConflictingFetchedBlock(plan FetchedBlockBufferPlan) {
	a.events = append(a.events, "conflict")
}

func (a *recordingFetchReceiptSessionRunApplier) StageFetchedBlock(plan FetchedBlockBufferPlan) StagedBodyAcceptance {
	a.events = append(a.events, "stage")
	a.staged = append(a.staged, plan)
	return a.stageAcceptance
}

type recordingFetchedBlockBufferApplier struct {
	conflicts []FetchedBlockBufferPlan
	staged    []FetchedBlockBufferPlan
}

func (a *recordingFetchedBlockBufferApplier) DropConflictingFetchedBlock(plan FetchedBlockBufferPlan) {
	a.conflicts = append(a.conflicts, plan)
}

func (a *recordingFetchedBlockBufferApplier) StageFetchedBlock(plan FetchedBlockBufferPlan) StagedBodyAcceptance {
	a.staged = append(a.staged, plan)
	return StagedBodyAcceptance{}
}

type recordingFetchedBlockBufferFactReader struct {
	head          uint64
	hasHead       bool
	buffered      map[uint64]BufferedBlock
	hashSeen      map[tcommon.Hash]bool
	reserveResult bool
	reserved      []types.BlockID
}

func (r *recordingFetchedBlockBufferFactReader) CurrentFetchedBlockHead() (uint64, bool) {
	return r.head, r.hasHead
}

func (r *recordingFetchedBlockBufferFactReader) ExistingFetchedBlock(number uint64) (BufferedBlock, bool) {
	if r.buffered == nil {
		return BufferedBlock{}, false
	}
	block, ok := r.buffered[number]
	return block, ok
}

func (r *recordingFetchedBlockBufferFactReader) HasFetchedBlockHash(hash tcommon.Hash) bool {
	return r.hashSeen[hash]
}

func (r *recordingFetchedBlockBufferFactReader) ReserveFetchedBlockPath(id types.BlockID) bool {
	r.reserved = append(r.reserved, id)
	return r.reserveResult
}
