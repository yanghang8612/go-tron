package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestDirectHistoryOfflineRejectsPartialMove(t *testing.T) {
	dir := t.TempDir()
	hot, err := rawdb.NewPebbleDB(filepath.Join(dir, "chaindata"), 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	history, err := rawdb.NewDirectHistoryPebbleDB(filepath.Join(dir, "history"), 16, 32, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.EnsureDirectHistoryPair(hot, history, true); err != nil {
		t.Fatal(err)
	}
	hot.Close()
	history.Close()
	_, err = openPebbleDB(makeDBFlagSet(t, nil), filepath.Join(dir, "chaindata"))
	if err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("partial move opened: %v", err)
	}
}

func TestDirectHistoryOfflineRequiresTargetCompletion(t *testing.T) {
	dir := t.TempDir()
	hot, err := rawdb.NewPebbleDB(filepath.Join(dir, "chaindata"), 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	history, err := rawdb.NewDirectHistoryPebbleDB(filepath.Join(dir, "history"), 16, 32, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.EnsureDirectHistoryPair(hot, history, true); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.MarkDirectHistoryLayout(hot); err != nil {
		t.Fatal(err)
	}
	hot.Close()
	history.Close()
	_, err = openPebbleDB(makeDBFlagSet(t, nil), filepath.Join(dir, "chaindata"))
	if err == nil || !strings.Contains(err.Error(), "completed layout") {
		t.Fatalf("partial target opened: %v", err)
	}
}
