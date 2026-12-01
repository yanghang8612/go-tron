package downloader

import (
	"reflect"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
)

func TestPlanChainInventoryFiltersCandidatesAndAdvancesTarget(t *testing.T) {
	id10 := queueID(10)
	id11 := queueID(11)
	id12 := queueID(12)
	got := PlanChainInventory(ChainInventoryInput{
		CurrentTarget:  5,
		ExistingQueued: 1,
		RemainNum:      3,
		InventoryLimit: 2,
		Candidates: []InventoryCandidate{
			{ID: id10, Facts: InventoryCandidateFacts{KnownOrRequested: true, ReservedPath: true}},
			{ID: id11, Facts: InventoryCandidateFacts{ReservedPath: true}},
			{ID: id12, Facts: InventoryCandidateFacts{PeerRequested: true, ReservedPath: true}},
		},
	})

	if !reflect.DeepEqual(got.Accepted, []types.BlockID{id11}) {
		t.Fatalf("accepted = %+v, want only id11", got.Accepted)
	}
	if got.QueuedAfter != 2 || got.RemainNum != 3 || got.Done {
		t.Fatalf("queued/remain/done = %d/%d/%v, want 2/3/false", got.QueuedAfter, got.RemainNum, got.Done)
	}
	if !got.HasTarget || got.Target.Target != 15 || got.Target.Observed != 15 || got.Target.Window.Min != 8 || got.Target.Window.Max != 12 {
		t.Fatalf("target = %+v has=%v, want observed target 15 window 8-12", got.Target, got.HasTarget)
	}
	if !got.HasStageTarget || got.StageTarget != 12 {
		t.Fatalf("stage target = %d has=%v, want explicit inventory tip 12", got.StageTarget, got.HasStageTarget)
	}
	if len(got.Steps) != 2 ||
		got.Steps[0].Action != ChainInventoryAppendAccepted ||
		!reflect.DeepEqual(got.Steps[0].Accepted, []types.BlockID{id11}) ||
		got.Steps[1].Action != ChainInventoryUpdateProgress ||
		got.Steps[1].RemainNum != 3 ||
		!got.Steps[1].HasTarget ||
		got.Steps[1].Target.Target != 15 ||
		!got.Steps[1].HasStageTarget ||
		got.Steps[1].StageTarget != 12 {
		t.Fatalf("steps = %+v, want append id11 then target progress", got.Steps)
	}
}

func TestPlanChainInventoryDoneRequiresNoQueuedWork(t *testing.T) {
	id10 := queueID(10)
	done := PlanChainInventory(ChainInventoryInput{
		Candidates: []InventoryCandidate{
			{ID: id10, Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		},
	})
	if !done.Done || done.QueuedAfter != 0 {
		t.Fatalf("done plan = %+v, want done with empty queue", done)
	}
	if len(done.Steps) != 3 || done.Steps[2].Action != ChainInventoryMarkDone {
		t.Fatalf("done steps = %+v, want mark done", done.Steps)
	}

	notDone := PlanChainInventory(ChainInventoryInput{
		ExistingQueued: 1,
		Candidates: []InventoryCandidate{
			{ID: id10, Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		},
	})
	if notDone.Done || notDone.QueuedAfter != 1 {
		t.Fatalf("queued plan = %+v, want not done with existing queue", notDone)
	}
	if len(notDone.Steps) != 2 {
		t.Fatalf("queued steps = %+v, want no mark-done step", notDone.Steps)
	}
}

func TestPlanChainInventoryEmptyResponseMarksDoneWithoutTarget(t *testing.T) {
	got := PlanChainInventory(ChainInventoryInput{CurrentTarget: 7})
	if !got.Done || got.HasTarget || got.HasStageTarget || got.QueuedAfter != 0 || got.Target.Target != 0 {
		t.Fatalf("empty inventory plan = %+v, want done without target update", got)
	}
}

func TestPlanChainInventoryKeepsStaleTarget(t *testing.T) {
	id25 := queueID(25)
	got := PlanChainInventory(ChainInventoryInput{
		CurrentTarget:  50,
		RemainNum:      7,
		InventoryLimit: 5,
		Candidates: []InventoryCandidate{
			{ID: id25, Facts: InventoryCandidateFacts{ReservedPath: true}},
		},
	})
	if got.Target.Target != 50 || got.Target.Observed != 32 || got.Target.Advanced {
		t.Fatalf("stale target = %+v, want keep current target 50 observed 32", got.Target)
	}
	if !got.HasStageTarget || got.StageTarget != 25 {
		t.Fatalf("stage target = %d has=%v, want explicit inventory tip 25", got.StageTarget, got.HasStageTarget)
	}
}

func TestPlanChainInventoryBoundsPeerRemainToPlausibleTarget(t *testing.T) {
	id12 := queueID(12)
	got := PlanChainInventory(ChainInventoryInput{
		MaxTarget: 20,
		RemainNum: 1<<63 - 1,
		Candidates: []InventoryCandidate{{
			ID: id12, Facts: InventoryCandidateFacts{ReservedPath: true},
		}},
	})
	if got.Target.Target != 20 || got.Target.Observed != 20 || got.RemainNum != 8 {
		t.Fatalf("bounded inventory = %+v, want target 20 and remain 8", got)
	}

	got = PlanChainInventory(ChainInventoryInput{
		RemainNum: -1,
		Candidates: []InventoryCandidate{{
			ID: id12, Facts: InventoryCandidateFacts{KnownOrRequested: true},
		}},
	})
	if got.RemainNum != 0 || !got.Done {
		t.Fatalf("negative remain inventory = %+v, want normalized zero and done", got)
	}
}

func TestPlanChainInventoryMarksNonAdvancingStaleResponseDone(t *testing.T) {
	// 1) Lagging peer returns multiple known historical blocks <= RequestHead
	// with positive RemainNum: must mark done, drop RemainNum, and avoid
	// inflating TargetHead or StageSyncInventory.
	got := PlanChainInventory(ChainInventoryInput{
		CurrentTarget:  100,
		RequestHead:    100,
		RemainNum:      119245,
		InventoryLimit: 2000,
		Candidates: []InventoryCandidate{
			{ID: queueID(10), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
			{ID: queueID(50), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		},
	})
	if !got.Done || got.RemainNum != 0 || got.HasTarget || got.HasStageTarget {
		t.Fatalf("lagging non-advancing inventory = %+v, want Done=true RemainNum=0 HasTarget=false HasStageTarget=false", got)
	}
	if len(got.Steps) != 3 || got.Steps[2].Action != ChainInventoryMarkDone {
		t.Fatalf("lagging non-advancing steps = %+v, want mark-done step", got.Steps)
	}

	// 2) Slightly-behind peer returns multiple known blocks <= RequestHead with RemainNum=0.
	got = PlanChainInventory(ChainInventoryInput{
		CurrentTarget:  100,
		RequestHead:    100,
		RemainNum:      0,
		InventoryLimit: 2000,
		Candidates: []InventoryCandidate{
			{ID: queueID(97), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
			{ID: queueID(98), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
			{ID: queueID(99), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		},
	})
	if !got.Done || got.RemainNum != 0 || got.HasTarget || got.HasStageTarget {
		t.Fatalf("slightly-behind inventory = %+v, want Done=true RemainNum=0 without target advance", got)
	}

	// 3) Fork peer returning accepted blocks <= RequestHead is NOT marked done.
	id99 := queueID(99)
	got = PlanChainInventory(ChainInventoryInput{
		CurrentTarget:  100,
		RequestHead:    100,
		RemainNum:      1,
		InventoryLimit: 2000,
		Candidates: []InventoryCandidate{
			{ID: queueID(98), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
			{ID: id99, Facts: InventoryCandidateFacts{ReservedPath: true}},
		},
	})
	if got.Done || !reflect.DeepEqual(got.Accepted, []types.BlockID{id99}) {
		t.Fatalf("fork inventory = %+v, want Done=false and accepted block 99", got)
	}

	// 4) Fast-sync / dedup peer returning blocks beyond RequestHead with zero accepted stays active.
	got = PlanChainInventory(ChainInventoryInput{
		CurrentTarget:  100,
		RequestHead:    100,
		RemainNum:      50,
		InventoryLimit: 2000,
		Candidates: []InventoryCandidate{
			{ID: queueID(101), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
			{ID: queueID(102), Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		},
	})
	if got.Done || !got.HasTarget || got.Target.Target != 152 || got.RemainNum != 50 {
		t.Fatalf("beyond-head deduplicated inventory = %+v, want Done=false target=152 remain=50", got)
	}

	// 5) Empty candidates (e.g. filtered above stopHeight) with positive RemainNum -> Done and RemainNum=0.
	got = PlanChainInventory(ChainInventoryInput{
		CurrentTarget: 100,
		RequestHead:   100,
		RemainNum:     77,
	})
	if !got.Done || got.RemainNum != 0 {
		t.Fatalf("empty candidates with remain = %+v, want Done=true RemainNum=0", got)
	}
}

func TestBuildInventoryCandidatesGathersFactsInDownloaderOrder(t *testing.T) {
	ids := []types.BlockID{
		queueID(1),
		queueID(2),
		queueID(3),
		queueID(4),
		queueID(5),
		queueID(6),
		queueID(7),
	}
	reader := &recordingInventoryCandidateFactReader{
		canonical: map[uint64]bool{1: true},
		khaos:     map[uint64]bool{2: true},
		buffered:  map[uint64]bool{3: true},
		requested: map[uint64]bool{4: true},
		peer:      map[uint64]bool{5: true},
		reserve:   map[uint64]bool{6: true},
	}

	got := BuildInventoryCandidates(ids, reader)
	want := []InventoryCandidate{
		{ID: ids[0], Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		{ID: ids[1], Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		{ID: ids[2], Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		{ID: ids[3], Facts: InventoryCandidateFacts{KnownOrRequested: true}},
		{ID: ids[4], Facts: InventoryCandidateFacts{PeerRequested: true}},
		{ID: ids[5], Facts: InventoryCandidateFacts{ReservedPath: true}},
		{ID: ids[6], Facts: InventoryCandidateFacts{}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("candidates = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(reader.peerChecks, []uint64{5, 6, 7}) {
		t.Fatalf("peer checks = %+v, want only non-known candidates 5,6,7", reader.peerChecks)
	}
	if !reflect.DeepEqual(reader.reserveChecks, []uint64{6, 7}) {
		t.Fatalf("reserve checks = %+v, want only non-known non-peer candidates 6,7", reader.reserveChecks)
	}
	if got := BuildInventoryCandidates([]types.BlockID{queueID(8)}, nil); !reflect.DeepEqual(got, []InventoryCandidate{{ID: queueID(8)}}) {
		t.Fatalf("nil reader candidates = %+v, want candidate without facts", got)
	}
}

func TestPlanChainInventoryResponseBuildsBoundedWindow(t *testing.T) {
	got := PlanChainInventoryResponse(ChainInventoryResponseInput{
		CommonBlock:    3,
		HeadBlock:      7,
		InventoryLimit: 3,
		ReadBlockID: chainInventoryResponseReader(map[uint64]types.BlockID{
			3: queueID(3),
			4: queueID(4),
			5: queueID(5),
			6: queueID(6),
			7: queueID(7),
		}),
	})

	if !reflect.DeepEqual(got.IDs, []types.BlockID{queueID(3), queueID(4), queueID(5), queueID(6)}) {
		t.Fatalf("ids = %+v, want 3,4,5,6", got.IDs)
	}
	if got.RemainNum != 1 || got.FromBlock != 3 || got.NextBlock != 7 || got.MissingBlock || got.MissingAt != 0 {
		t.Fatalf("plan = %+v, want remain 1, from 3, next 7, no missing", got)
	}
}

func TestPlanChainInventoryResponseStopsAtHead(t *testing.T) {
	got := PlanChainInventoryResponse(ChainInventoryResponseInput{
		CommonBlock:    3,
		HeadBlock:      5,
		InventoryLimit: 10,
		ReadBlockID: chainInventoryResponseReader(map[uint64]types.BlockID{
			3: queueID(3),
			4: queueID(4),
			5: queueID(5),
		}),
	})

	if !reflect.DeepEqual(got.IDs, []types.BlockID{queueID(3), queueID(4), queueID(5)}) {
		t.Fatalf("ids = %+v, want 3,4,5", got.IDs)
	}
	if got.RemainNum != 0 || got.FromBlock != 3 || got.NextBlock != 6 || got.MissingBlock {
		t.Fatalf("plan = %+v, want exhausted head with no remain", got)
	}
}

func TestPlanChainInventoryResponseStopsAtMissingBlock(t *testing.T) {
	got := PlanChainInventoryResponse(ChainInventoryResponseInput{
		CommonBlock:    3,
		HeadBlock:      7,
		InventoryLimit: 10,
		ReadBlockID: chainInventoryResponseReader(map[uint64]types.BlockID{
			3: queueID(3),
			4: queueID(4),
			6: queueID(6),
		}),
	})

	if !reflect.DeepEqual(got.IDs, []types.BlockID{queueID(3), queueID(4)}) {
		t.Fatalf("ids = %+v, want blocks 3,4", got.IDs)
	}
	if got.RemainNum != 3 || !got.MissingBlock || got.MissingAt != 5 || got.NextBlock != 5 {
		t.Fatalf("plan = %+v, want missing block 5 with remain 3", got)
	}
}

func TestPlanChainInventoryResponseCaughtUpAndLimits(t *testing.T) {
	atHead := PlanChainInventoryResponse(ChainInventoryResponseInput{
		CommonBlock:    7,
		HeadBlock:      7,
		InventoryLimit: 10,
		ReadBlockID: chainInventoryResponseReader(map[uint64]types.BlockID{
			7: queueID(7),
		}),
	})
	if !reflect.DeepEqual(atHead.IDs, []types.BlockID{queueID(7)}) || atHead.RemainNum != 0 || atHead.FromBlock != 7 || atHead.NextBlock != 8 || atHead.MissingBlock {
		t.Fatalf("at-head plan = %+v, want single anchor id 7 with remain 0", atHead)
	}

	limited := PlanChainInventoryResponse(ChainInventoryResponseInput{
		CommonBlock:    3,
		HeadBlock:      7,
		InventoryLimit: 0,
		ReadBlockID: chainInventoryResponseReader(map[uint64]types.BlockID{
			3: queueID(3),
			4: queueID(4),
		}),
	})
	if !reflect.DeepEqual(limited.IDs, []types.BlockID{queueID(3)}) || limited.RemainNum != 4 || limited.FromBlock != 3 || limited.NextBlock != 4 || limited.MissingBlock {
		t.Fatalf("limit-zero plan = %+v, want single anchor 3 and 4 remaining", limited)
	}

	missingReader := PlanChainInventoryResponse(ChainInventoryResponseInput{
		CommonBlock:    3,
		HeadBlock:      7,
		InventoryLimit: 10,
	})
	if len(missingReader.IDs) != 0 || missingReader.RemainNum != 4 || !missingReader.MissingBlock || missingReader.MissingAt != 3 || missingReader.NextBlock != 3 {
		t.Fatalf("missing-reader plan = %+v, want missing block 3 with all blocks remaining", missingReader)
	}
}

func TestApplyChainInventoryPlan(t *testing.T) {
	id11 := queueID(11)
	applier := new(recordingChainInventoryApplier)
	plan := ChainInventoryPlan{Steps: []ChainInventoryStep{
		{Action: ChainInventoryAppendAccepted, Accepted: []types.BlockID{id11}},
		{Action: ChainInventoryStepAction(255)},
		{
			Action:         ChainInventoryUpdateProgress,
			RemainNum:      3,
			Target:         InventoryTargetUpdate{Target: 15},
			HasTarget:      true,
			StageTarget:    15,
			HasStageTarget: true,
		},
		{Action: ChainInventoryMarkDone},
	}}
	result := ApplyChainInventoryPlan(plan, applier)

	if !reflect.DeepEqual(result.Plan, plan) {
		t.Fatalf("result plan = %+v, want original plan %+v", result.Plan, plan)
	}
	wantCalls := []ChainInventoryStepAction{
		ChainInventoryAppendAccepted,
		ChainInventoryUpdateProgress,
		ChainInventoryMarkDone,
	}
	if !reflect.DeepEqual(result.AppliedSteps, wantCalls) ||
		!reflect.DeepEqual(result.UnknownSteps, []ChainInventoryStepAction{ChainInventoryStepAction(255)}) ||
		result.StageTarget != 15 || !result.HasStageTarget || !result.Done {
		t.Fatalf("apply result = %+v, want applied calls, unknown step, stage target 15, done", result)
	}
	if !reflect.DeepEqual(applier.calls, wantCalls) {
		t.Fatalf("calls = %+v, want %+v", applier.calls, wantCalls)
	}
	if !reflect.DeepEqual(applier.accepted, []types.BlockID{id11}) || applier.remainNum != 3 || applier.target.Target != 15 || !applier.hasTarget || applier.stageTarget != 15 || !applier.hasStageTarget || !applier.done {
		t.Fatalf("applied state = accepted:%+v remain:%d target:%+v has:%v stage:%d/%v done:%v, want full inventory state",
			applier.accepted, applier.remainNum, applier.target, applier.hasTarget, applier.stageTarget, applier.hasStageTarget, applier.done)
	}

	applier = new(recordingChainInventoryApplier)
	fallbackPlan := ChainInventoryPlan{
		Accepted:       []types.BlockID{id11},
		RemainNum:      4,
		Target:         InventoryTargetUpdate{Target: 16},
		HasTarget:      true,
		StageTarget:    16,
		HasStageTarget: true,
		Done:           true,
	}
	result = ApplyChainInventoryPlan(fallbackPlan, applier)
	if !reflect.DeepEqual(result.Plan, fallbackPlan.withSteps()) {
		t.Fatalf("fallback result plan = %+v, want generated step plan", result.Plan)
	}
	if !reflect.DeepEqual(result.AppliedSteps, wantCalls) || len(result.UnknownSteps) != 0 || result.StageTarget != 16 || !result.HasStageTarget || !result.Done {
		t.Fatalf("fallback apply result = %+v, want generated applied calls and stage target 16", result)
	}
	if !reflect.DeepEqual(applier.calls, wantCalls) || !reflect.DeepEqual(applier.accepted, []types.BlockID{id11}) || applier.remainNum != 4 || applier.target.Target != 16 || applier.stageTarget != 16 || !applier.done {
		t.Fatalf("fallback applied state = calls:%+v accepted:%+v remain:%d target:%+v stage:%d done:%v, want generated steps",
			applier.calls, applier.accepted, applier.remainNum, applier.target, applier.stageTarget, applier.done)
	}
	if nilResult := ApplyChainInventoryPlan(plan, nil); !reflect.DeepEqual(nilResult.Plan, plan) || len(nilResult.AppliedSteps) != 0 || len(nilResult.UnknownSteps) != 0 || nilResult.HasStageTarget || nilResult.Done {
		t.Fatalf("nil apply result = %+v, want original plan without applied state", nilResult)
	}
}

func TestApplyChainInventoryBuildsAndAppliesPlan(t *testing.T) {
	id10 := queueID(10)
	id11 := queueID(11)
	input := ChainInventoryInput{
		CurrentTarget:  5,
		ExistingQueued: 1,
		RemainNum:      3,
		InventoryLimit: 2,
		Candidates: []InventoryCandidate{
			{ID: id10, Facts: InventoryCandidateFacts{KnownOrRequested: true, ReservedPath: true}},
			{ID: id11, Facts: InventoryCandidateFacts{ReservedPath: true}},
		},
	}
	wantPlan := PlanChainInventory(input)
	applier := new(recordingChainInventoryApplier)
	result := ApplyChainInventory(input, applier)

	if !reflect.DeepEqual(result.Plan, wantPlan) {
		t.Fatalf("result plan = %+v, want %+v", result.Plan, wantPlan)
	}
	wantCalls := []ChainInventoryStepAction{
		ChainInventoryAppendAccepted,
		ChainInventoryUpdateProgress,
	}
	if !reflect.DeepEqual(result.AppliedSteps, wantCalls) || len(result.UnknownSteps) != 0 || result.Done {
		t.Fatalf("apply result = %+v, want append/update only", result)
	}
	if !reflect.DeepEqual(applier.calls, wantCalls) ||
		!reflect.DeepEqual(applier.accepted, []types.BlockID{id11}) ||
		applier.remainNum != wantPlan.RemainNum ||
		!reflect.DeepEqual(applier.target, wantPlan.Target) ||
		applier.hasTarget != wantPlan.HasTarget ||
		applier.stageTarget != wantPlan.StageTarget ||
		applier.hasStageTarget != wantPlan.HasStageTarget ||
		applier.done {
		t.Fatalf("applied state = calls:%+v accepted:%+v remain:%d target:%+v has:%v stage:%d/%v done:%v, want plan state %+v",
			applier.calls, applier.accepted, applier.remainNum, applier.target, applier.hasTarget, applier.stageTarget, applier.hasStageTarget, applier.done, wantPlan)
	}

	doneApplier := new(recordingChainInventoryApplier)
	doneResult := ApplyChainInventory(ChainInventoryInput{}, doneApplier)
	if !doneResult.Done || !reflect.DeepEqual(doneApplier.calls, []ChainInventoryStepAction{
		ChainInventoryAppendAccepted,
		ChainInventoryUpdateProgress,
		ChainInventoryMarkDone,
	}) || !doneApplier.done {
		t.Fatalf("done apply result = %+v calls:%+v done:%v, want generated mark-done path", doneResult, doneApplier.calls, doneApplier.done)
	}
}

func TestApplyChainInventoryRunBuildsPostLockPlanFromAppliedResult(t *testing.T) {
	id11 := queueID(11)
	input := ChainInventoryInput{
		CurrentTarget:  5,
		ExistingQueued: 1,
		RemainNum:      3,
		InventoryLimit: 2,
		Candidates: []InventoryCandidate{
			{ID: id11, Facts: InventoryCandidateFacts{ReservedPath: true}},
		},
	}
	applier := new(recordingChainInventoryApplier)
	got := ApplyChainInventoryRun(input, applier)
	wantInventoryPlan := PlanChainInventory(input)
	wantPostLock := PlanChainInventoryPostLock(got.Inventory)

	if !reflect.DeepEqual(got.Plan.Inventory, wantInventoryPlan) {
		t.Fatalf("inventory run plan = %+v, want %+v", got.Plan.Inventory, wantInventoryPlan)
	}
	if !reflect.DeepEqual(got.PostLock, wantPostLock) || !reflect.DeepEqual(got.Plan.PostLock, wantPostLock) {
		t.Fatalf("post-lock plan = %+v/%+v, want %+v", got.PostLock, got.Plan.PostLock, wantPostLock)
	}
	if !reflect.DeepEqual(applier.calls, []ChainInventoryStepAction{ChainInventoryAppendAccepted, ChainInventoryUpdateProgress}) {
		t.Fatalf("applier calls = %+v, want append/update", applier.calls)
	}
	if len(got.PostLock.Steps) != 1 ||
		got.PostLock.Steps[0].Action != ChainInventoryWriteStageProgress ||
		got.PostLock.Steps[0].Stage != rawdb.StageSyncInventory ||
		got.PostLock.Steps[0].StageTarget != wantInventoryPlan.StageTarget {
		t.Fatalf("post-lock steps = %+v, want inventory stage target %d", got.PostLock.Steps, wantInventoryPlan.StageTarget)
	}

	nilResult := ApplyChainInventoryRun(input, nil)
	if len(nilResult.Inventory.AppliedSteps) != 0 || len(nilResult.PostLock.Steps) != 0 {
		t.Fatalf("nil run result = %+v, want no applied steps and no post-lock plan", nilResult)
	}
}

func TestApplyChainInventoryRunPlanUsesProvidedPlan(t *testing.T) {
	id11 := queueID(11)
	plan := ChainInventoryRunPlan{Inventory: ChainInventoryPlan{Steps: []ChainInventoryStep{
		{Action: ChainInventoryAppendAccepted, Accepted: []types.BlockID{id11}},
		{Action: ChainInventoryUpdateProgress, RemainNum: 4, StageTarget: 99, HasStageTarget: true},
	}}}
	applier := new(recordingChainInventoryApplier)
	got := ApplyChainInventoryRunPlan(plan, applier)

	if !reflect.DeepEqual(got.Plan.Inventory, plan.Inventory) {
		t.Fatalf("run plan inventory = %+v, want provided %+v", got.Plan.Inventory, plan.Inventory)
	}
	if !reflect.DeepEqual(got.Inventory.AppliedSteps, []ChainInventoryStepAction{ChainInventoryAppendAccepted, ChainInventoryUpdateProgress}) ||
		got.Inventory.StageTarget != 99 || !got.Inventory.HasStageTarget {
		t.Fatalf("inventory apply = %+v, want provided stage target applied", got.Inventory)
	}
	if len(got.PostLock.Steps) != 1 || got.PostLock.Steps[0].StageTarget != 99 {
		t.Fatalf("post-lock = %+v, want provided stage target 99", got.PostLock)
	}
}

func TestApplyChainInventorySessionRunAppliesInventoryThenPostInventory(t *testing.T) {
	id11 := queueID(11)
	input := ChainInventorySessionRunInput{Inventory: ChainInventoryInput{
		CurrentTarget:  5,
		ExistingQueued: 1,
		RemainNum:      3,
		InventoryLimit: 2,
		Candidates: []InventoryCandidate{
			{ID: id11, Facts: InventoryCandidateFacts{ReservedPath: true}},
		},
	}}
	applier := &recordingChainInventorySessionRunApplier{
		outbound: 2,
		progress: SessionProgress{
			Syncing:     true,
			CurrentHead: 5,
			TargetHead:  9,
		},
	}

	got := ApplyChainInventorySessionRun(input, applier)
	wantInventoryPlan := PlanChainInventory(input.Inventory)
	if !reflect.DeepEqual(got.Plan.Inventory.Inventory, wantInventoryPlan) {
		t.Fatalf("session inventory plan = %+v, want %+v", got.Plan.Inventory.Inventory, wantInventoryPlan)
	}
	if got.OutboundRequests != 2 || applier.refills != 1 || applier.progressReads != 1 {
		t.Fatalf("session refill/progress = out:%d refills:%d reads:%d, want 2/1/1",
			got.OutboundRequests, applier.refills, applier.progressReads)
	}
	if !reflect.DeepEqual(applier.inventory.calls, []ChainInventoryStepAction{ChainInventoryAppendAccepted, ChainInventoryUpdateProgress}) {
		t.Fatalf("inventory calls = %+v, want append/update", applier.inventory.calls)
	}
	if !reflect.DeepEqual(applier.postInventory.calls, []PostInventorySettlementStepAction{PostInventoryMirror}) {
		t.Fatalf("post-inventory calls = %+v, want mirror", applier.postInventory.calls)
	}
	if !reflect.DeepEqual(applier.events, []string{"append", "update", "applied", "refill", "progress", "mirror"}) {
		t.Fatalf("events = %+v, want inventory applied before refill/progress/mirror", applier.events)
	}
	if len(got.Inventory.PostLock.Steps) != 1 ||
		got.Inventory.PostLock.Steps[0].Action != ChainInventoryWriteStageProgress ||
		got.Inventory.PostLock.Steps[0].StageTarget != wantInventoryPlan.StageTarget {
		t.Fatalf("inventory post-lock = %+v, want stage target %d", got.Inventory.PostLock, wantInventoryPlan.StageTarget)
	}
	if !got.PostInventory.Plan.Dispatch.SendOutboundRequests ||
		len(got.PostInventory.LockedSettlement.AppliedSteps) != 1 ||
		got.PostInventory.LockedSettlement.AppliedSteps[0] != PostInventoryMirror {
		t.Fatalf("post-inventory result = %+v, want locked mirror and dispatch plan", got.PostInventory)
	}

	nilResult := ApplyChainInventorySessionRun(input, nil)
	if len(nilResult.Inventory.Inventory.AppliedSteps) != 0 ||
		len(nilResult.Inventory.PostLock.Steps) != 0 ||
		nilResult.OutboundRequests != 0 ||
		len(nilResult.PostInventory.LockedSettlement.AppliedSteps) != 0 {
		t.Fatalf("nil session result = %+v, want no side effects", nilResult)
	}
}

func TestApplyChainInventorySessionRunPlanUsesProvidedInventoryPlan(t *testing.T) {
	id11 := queueID(11)
	plan := ChainInventorySessionRunPlan{Inventory: ChainInventoryRunPlan{Inventory: ChainInventoryPlan{Steps: []ChainInventoryStep{
		{Action: ChainInventoryAppendAccepted, Accepted: []types.BlockID{id11}},
		{Action: ChainInventoryUpdateProgress, StageTarget: 88, HasStageTarget: true},
	}}}}
	applier := &recordingChainInventorySessionRunApplier{
		progress: SessionProgress{Syncing: true, CurrentHead: 3, TargetHead: 7},
	}
	got := ApplyChainInventorySessionRunPlan(plan, applier)

	if !reflect.DeepEqual(got.Plan.Inventory.Inventory, plan.Inventory.Inventory) {
		t.Fatalf("provided inventory plan = %+v, want %+v", got.Plan.Inventory.Inventory, plan.Inventory.Inventory)
	}
	if len(got.Inventory.PostLock.Steps) != 1 || got.Inventory.PostLock.Steps[0].StageTarget != 88 {
		t.Fatalf("post-lock = %+v, want provided stage target 88", got.Inventory.PostLock)
	}
	if applier.refills != 1 || applier.progressReads != 1 {
		t.Fatalf("refills/progress reads = %d/%d, want 1/1", applier.refills, applier.progressReads)
	}
}

func TestPlanChainInventoryPostLock(t *testing.T) {
	empty := PlanChainInventoryPostLock(ChainInventoryApplyResult{})
	if len(empty.Steps) != 0 {
		t.Fatalf("empty post-lock plan = %+v, want no steps", empty)
	}

	got := PlanChainInventoryPostLock(ChainInventoryApplyResult{
		HasStageTarget: true,
		StageTarget:    55,
	})
	want := ChainInventoryPostLockPlan{Steps: []ChainInventoryPostLockStep{{
		Action:      ChainInventoryWriteStageProgress,
		Stage:       rawdb.StageSyncInventory,
		StageTarget: 55,
	}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("post-lock plan = %+v, want %+v", got, want)
	}
}

func TestApplyChainInventoryPostLockPlan(t *testing.T) {
	applier := new(recordingChainInventoryPostLockApplier)
	plan := ChainInventoryPostLockPlan{Steps: []ChainInventoryPostLockStep{
		{Action: ChainInventoryPostLockStepAction(255)},
		{Action: ChainInventoryWriteStageProgress, Stage: rawdb.StageSyncInventory, StageTarget: 75},
	}}
	got := ApplyChainInventoryPostLockPlan(plan, applier)

	if !reflect.DeepEqual(got.AppliedSteps, []ChainInventoryPostLockStepAction{ChainInventoryWriteStageProgress}) ||
		!reflect.DeepEqual(got.UnknownSteps, []ChainInventoryPostLockStepAction{ChainInventoryPostLockStepAction(255)}) ||
		!got.WroteStageProgress || got.Stage != rawdb.StageSyncInventory || got.StageTarget != 75 {
		t.Fatalf("post-lock apply result = %+v, want stage progress write and unknown step", got)
	}
	if !reflect.DeepEqual(applier.calls, []ChainInventoryPostLockStepAction{ChainInventoryWriteStageProgress}) ||
		applier.stage != rawdb.StageSyncInventory || applier.target != 75 {
		t.Fatalf("post-lock applier = calls:%+v stage:%s target:%d, want inventory stage 75",
			applier.calls, applier.stage, applier.target)
	}

	nilResult := ApplyChainInventoryPostLockPlan(plan, nil)
	if len(nilResult.AppliedSteps) != 0 || len(nilResult.UnknownSteps) != 0 || nilResult.WroteStageProgress {
		t.Fatalf("nil post-lock apply result = %+v, want empty", nilResult)
	}
}

type recordingChainInventoryApplier struct {
	calls          []ChainInventoryStepAction
	accepted       []types.BlockID
	remainNum      int64
	target         InventoryTargetUpdate
	hasTarget      bool
	stageTarget    uint64
	hasStageTarget bool
	done           bool
}

func (a *recordingChainInventoryApplier) AppendAcceptedInventory(ids []types.BlockID) {
	a.calls = append(a.calls, ChainInventoryAppendAccepted)
	a.accepted = append(a.accepted, ids...)
}

func (a *recordingChainInventoryApplier) UpdateInventoryProgress(remainNum int64, target InventoryTargetUpdate, hasTarget bool, stageTarget uint64, hasStageTarget bool) {
	a.calls = append(a.calls, ChainInventoryUpdateProgress)
	a.remainNum = remainNum
	a.target = target
	a.hasTarget = hasTarget
	a.stageTarget = stageTarget
	a.hasStageTarget = hasStageTarget
}

func (a *recordingChainInventoryApplier) MarkInventoryDone() {
	a.calls = append(a.calls, ChainInventoryMarkDone)
	a.done = true
}

type recordingChainInventoryPostLockApplier struct {
	calls  []ChainInventoryPostLockStepAction
	stage  rawdb.StageID
	target uint64
}

func (a *recordingChainInventoryPostLockApplier) WriteInventoryStageProgress(stage rawdb.StageID, target uint64) {
	a.calls = append(a.calls, ChainInventoryWriteStageProgress)
	a.stage = stage
	a.target = target
}

type recordingChainInventorySessionRunApplier struct {
	inventory     recordingChainInventoryApplier
	postInventory recordingPostInventorySettlementApplier
	outbound      int
	progress      SessionProgress
	refills       int
	progressReads int
	events        []string
}

func (a *recordingChainInventorySessionRunApplier) AppendAcceptedInventory(ids []types.BlockID) {
	a.events = append(a.events, "append")
	a.inventory.AppendAcceptedInventory(ids)
}

func (a *recordingChainInventorySessionRunApplier) UpdateInventoryProgress(remainNum int64, target InventoryTargetUpdate, hasTarget bool, stageTarget uint64, hasStageTarget bool) {
	a.events = append(a.events, "update")
	a.inventory.UpdateInventoryProgress(remainNum, target, hasTarget, stageTarget, hasStageTarget)
}

func (a *recordingChainInventorySessionRunApplier) MarkInventoryDone() {
	a.events = append(a.events, "done")
	a.inventory.MarkInventoryDone()
}

func (a *recordingChainInventorySessionRunApplier) ResetSyncUnderLock() {
	a.events = append(a.events, "reset")
	a.postInventory.ResetSyncUnderLock()
}

func (a *recordingChainInventorySessionRunApplier) MirrorLegacyUnderLock() {
	a.events = append(a.events, "mirror")
	a.postInventory.MirrorLegacyUnderLock()
}

func (a *recordingChainInventorySessionRunApplier) TryFindSyncPeer() {
	a.events = append(a.events, "tryFind")
	a.postInventory.TryFindSyncPeer()
}

func (a *recordingChainInventorySessionRunApplier) FinishSync() {
	a.events = append(a.events, "finish")
	a.postInventory.FinishSync()
}

func (a *recordingChainInventorySessionRunApplier) ChainInventoryApplied() {
	a.events = append(a.events, "applied")
}

func (a *recordingChainInventorySessionRunApplier) RefillFetchSlotsAfterInventory() int {
	a.events = append(a.events, "refill")
	a.refills++
	return a.outbound
}

func (a *recordingChainInventorySessionRunApplier) PostInventoryRunProgress() SessionProgress {
	a.events = append(a.events, "progress")
	a.progressReads++
	return a.progress
}

type recordingInventoryCandidateFactReader struct {
	canonical     map[uint64]bool
	khaos         map[uint64]bool
	buffered      map[uint64]bool
	requested     map[uint64]bool
	peer          map[uint64]bool
	reserve       map[uint64]bool
	peerChecks    []uint64
	reserveChecks []uint64
}

func (r *recordingInventoryCandidateFactReader) HasCanonicalInventoryBlock(id types.BlockID) bool {
	return r.canonical[id.Num]
}

func (r *recordingInventoryCandidateFactReader) HasKhaosInventoryBlock(id types.BlockID) bool {
	return r.khaos[id.Num]
}

func (r *recordingInventoryCandidateFactReader) HasBufferedInventoryBlock(id types.BlockID) bool {
	return r.buffered[id.Num]
}

func (r *recordingInventoryCandidateFactReader) HasRequestedInventoryBlock(id types.BlockID) bool {
	return r.requested[id.Num]
}

func (r *recordingInventoryCandidateFactReader) PeerRequestedInventoryBlock(id types.BlockID) bool {
	r.peerChecks = append(r.peerChecks, id.Num)
	return r.peer[id.Num]
}

func (r *recordingInventoryCandidateFactReader) ReserveInventoryBlockPath(id types.BlockID) bool {
	r.reserveChecks = append(r.reserveChecks, id.Num)
	return r.reserve[id.Num]
}

func chainInventoryResponseReader(ids map[uint64]types.BlockID) func(uint64) (types.BlockID, bool) {
	return func(number uint64) (types.BlockID, bool) {
		id, ok := ids[number]
		return id, ok
	}
}
