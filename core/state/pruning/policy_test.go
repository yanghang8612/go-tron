package pruning

import "testing"

func TestPolicyValidate(t *testing.T) {
	if err := ArchivePolicy().Validate(); err != nil {
		t.Fatalf("archive validate: %v", err)
	}
	if err := ArchiveColdPolicy(100, 20).Validate(); err != nil {
		t.Fatalf("archive cold validate: %v", err)
	}
	if err := FullPolicy(100, 20).Validate(); err != nil {
		t.Fatalf("full validate: %v", err)
	}
	if err := BlocksPolicy(100, 20).Validate(); err != nil {
		t.Fatalf("blocks validate: %v", err)
	}
	if err := MinimalPolicy(100, 20).Validate(); err != nil {
		t.Fatalf("minimal validate: %v", err)
	}
	if err := FullPolicy(0, 20).Validate(); err == nil {
		t.Fatal("zero history window accepted")
	}
	if err := FullPolicy(10, 20).Validate(); err == nil {
		t.Fatal("history window below reorg window accepted")
	}
	if err := ArchiveColdPolicy(10, 20).Validate(); err == nil {
		t.Fatal("archive hot history window below reorg window accepted")
	}
	if err := (Policy{Mode: Mode("bad")}).Validate(); err == nil {
		t.Fatal("unknown mode accepted")
	}
}

func TestPolicyHistoryAndReorgRetention(t *testing.T) {
	archive := ArchivePolicy()
	for _, block := range []uint64{0, 1, 99} {
		if !archive.RetainHistory(block, 100) || !archive.RetainReorgData(block, 100) {
			t.Fatalf("archive did not retain block %d", block)
		}
	}
	archiveCold := ArchiveColdPolicy(10, 3)
	if !archiveCold.RetainHistory(0, 100) || !archiveCold.RetainHotHistory(91, 100) || archiveCold.RetainHotHistory(90, 100) {
		t.Fatal("archive logical/hot history retention boundary wrong")
	}
	if !archiveCold.RetainReorgData(98, 100) || archiveCold.RetainReorgData(97, 100) {
		t.Fatal("archive cold reorg retention boundary wrong")
	}

	full := FullPolicy(10, 3)
	if !full.RetainHistory(91, 100) || full.RetainHistory(90, 100) {
		t.Fatal("full history retention boundary wrong")
	}
	if !full.RetainReorgData(98, 100) || full.RetainReorgData(97, 100) {
		t.Fatal("full reorg retention boundary wrong")
	}
	for _, policy := range []Policy{BlocksPolicy(10, 3), MinimalPolicy(10, 3)} {
		if !policy.RetainHistory(91, 100) || policy.RetainHistory(90, 100) {
			t.Fatalf("%s history retention boundary wrong", policy.Mode)
		}
		if !policy.RetainReorgData(98, 100) || policy.RetainReorgData(97, 100) {
			t.Fatalf("%s reorg retention boundary wrong", policy.Mode)
		}
	}
}

func TestPolicySnapshotRetention(t *testing.T) {
	if !ArchivePolicy().RetainSnapshot(1, 10, 20) {
		t.Fatal("archive should retain snapshots regardless of visible range")
	}
	if FullPolicy(10, 3).RetainSnapshot(15, 10, 20) {
		t.Fatal("full mode should not depend on immutable snapshots")
	}
	if BlocksPolicy(10, 3).RetainSnapshot(15, 10, 20) {
		t.Fatal("blocks mode should not depend on immutable state snapshots")
	}
	if MinimalPolicy(10, 3).RetainSnapshot(15, 10, 20) {
		t.Fatal("minimal mode should not depend on immutable state snapshots")
	}
	archiveCold := ArchiveColdPolicy(10, 3)
	if !archiveCold.RetainSnapshot(15, 10, 20) {
		t.Fatal("archive cold mode should retain visible snapshots")
	}
	if archiveCold.RetainSnapshot(9, 10, 20) || archiveCold.RetainSnapshot(21, 10, 20) {
		t.Fatal("archive cold mode retained invisible snapshot")
	}
}
