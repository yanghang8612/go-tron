package core

import (
	"bytes"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestForkControllerForStateReusesControllerAndRebindsStore(t *testing.T) {
	bc := new(BlockChain)
	firstState := new(state.StateDB)
	first := bc.forkControllerForState(firstState)
	if first == nil || bc.stateForkStatsStore.statedb != firstState {
		t.Fatal("first controller did not bind the supplied state")
	}

	secondState := new(state.StateDB)
	second := bc.forkControllerForState(secondState)
	if second != first {
		t.Fatal("fork controller was allocated again")
	}
	if bc.stateForkStatsStore.statedb != secondState {
		t.Fatal("reused controller did not rebind the state store")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if bc.forkControllerForState(secondState) != first {
			panic("controller changed")
		}
	}); allocs != 0 {
		t.Fatalf("warm controller lookup allocated %.2f objects, want 0", allocs)
	}
}

// Inject an I/O failure only for the selected persisted bitmap. Other
// account and version reads can still succeed during the same update.
type forkVoteReadFault struct {
	ethdb.Database
	version int32
	err     error
}

func (db *forkVoteReadFault) Get(key []byte) ([]byte, error) {
	_, _, domain, logical, ok := rawdb.DecodeStateKVLatestKey(key)
	if ok && domain == kvdomains.SystemForkVote && bytes.Equal(logical, rawdb.ForkStatsStateKey(db.version)) && db.err != nil {
		return nil, db.err
	}
	return db.Database.Get(key)
}

func TestForkControllerForStateFailedReadPreservesVotes(t *testing.T) {
	s, db := newTestStateWithDB(t)
	s.GetOrCreateAccount(tcommon.SystemAccountAddress)
	want := []byte{0, 1, 0, 1}
	s.WriteForkStats(27, want)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	fault := &forkVoteReadFault{Database: db, version: 27, err: errors.New("fork vote I/O")}
	s, err = state.New(root, state.NewDatabase(fault))
	if err != nil {
		t.Fatal(err)
	}
	bc := new(BlockChain)
	fc := bc.forkControllerForState(s)
	if got, advanced := fc.UpdateJavaAtBlock(27, 0, 4, 26, 1, 1800000000000, 21600000); advanced || got != 26 || !errors.Is(fc.LastError(), fault.err) {
		t.Fatalf("failed update: got %d advanced %v error %v", got, advanced, fc.LastError())
	}
	if _, ok := bc.forkStatsCache[27]; ok {
		t.Fatal("failed read cached as a missing bitmap")
	}
	fault.err = nil
	if got := s.ReadForkStats(27); !bytes.Equal(got, want) {
		t.Fatalf("vote bitmap overwritten: %v", got)
	}
	clean, err := state.New(root, state.NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	bc.forkControllerForState(clean)
	if got, err := bc.stateForkStatsStore.ReadForkStatsStrict(27); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("rebound read: %v, %v", got, err)
	}
}
