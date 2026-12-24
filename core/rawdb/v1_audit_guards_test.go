package rawdb

import (
	"strings"
	"testing"
)

func TestV1AuditF04_RejectsLegacyV3PostingsOnDirectHistoryOpen(t *testing.T) {
	dir := t.TempDir()
	db, err := NewDirectHistoryPebbleDB(dir, 16, 64, false)
	if err != nil {
		t.Fatalf("initial open failed: %v", err)
	}
	// 32-byte raw hash with colliding prefix must NOT be misclassified.
	var rawTrieKey [32]byte
	copy(rawTrieKey[:], legacyStateChangePostingV3Prefix)
	if err := db.Put(rawTrieKey[:], []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = NewDirectHistoryPebbleDB(dir, 16, 64, false)
	if err != nil {
		t.Fatalf("reopen with 32-byte hash failed: %v", err)
	}

	// Genuine 64-byte legacy v3 posting row must fail closed on reopen.
	v3Key := make([]byte, len(legacyStateChangePostingV3Prefix)+32+8)
	copy(v3Key, legacyStateChangePostingV3Prefix)
	if err := db.Put(v3Key, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := NewDirectHistoryPebbleDB(dir, 16, 64, false)
	if err == nil {
		_ = reopened.Close()
		t.Fatal("expected NewDirectHistoryPebbleDB to reject legacy state-change-posting-v3 rows")
	}
	if !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("expected archive guidance in error, got: %v", err)
	}
}

func TestV1AuditF20_CheckEmptyStateCommitmentSourcesRejectsLegacyLatestV2(t *testing.T) {
	db := NewMemoryDatabase()
	defer db.Close()

	// 32-byte raw hash starting with legacy prefix is exempted.
	var trieHash [32]byte
	copy(trieHash[:], legacyStateKVLatestPrefix)
	if err := db.Put(trieHash[:], []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := CheckEmptyStateCommitmentSources(db); err != nil {
		t.Fatalf("32-byte raw trie hash should be exempted: %v", err)
	}

	// Non-32-byte residual legacy state-kv-latest-v2- row must be rejected.
	legacyRow := append(append([]byte(nil), legacyStateKVLatestPrefix...), []byte("account-kv-key-longer-than-32")...)
	if err := db.Put(legacyRow, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := CheckEmptyStateCommitmentSources(db); err != ErrStateCommitmentHead {
		t.Fatalf("CheckEmptyStateCommitmentSources = %v, want %v", err, ErrStateCommitmentHead)
	}
}
