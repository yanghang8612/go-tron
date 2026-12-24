package state

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestAccountVotesCacheLifecycle(t *testing.T) {
	s := newTestStateDB(t)
	owner, witness := testAddr(0x31), testAddr(0x32)
	s.CreateAccount(owner, corepb.AccountType_Normal)
	s.SetVotes(owner, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: 10}})
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s, err = New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.GetVotes(owner); len(got) != 1 || got[0].VoteCount != 10 {
		t.Fatalf("cold votes = %v", got)
	}
	if got := s.GetVotes(owner); len(got) != 1 || got[0].VoteCount != 10 {
		t.Fatalf("warm votes = %v", got)
	}
	cp, err := s.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if got := cp.GetVotes(owner); len(got) != 1 || got[0].VoteCount != 10 {
		t.Fatalf("copied votes = %v", got)
	}
	mark := s.Snapshot()
	s.SetVotes(owner, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: 20}, {VoteAddress: testAddr(0x33).Bytes(), VoteCount: 30}})
	if got := s.GetVotes(owner); len(got) != 2 || got[0].VoteCount != 20 {
		t.Fatalf("dirty votes = %v", got)
	}
	s.RevertToSnapshot(mark)
	if got := s.GetVotes(owner); len(got) != 1 || got[0].VoteCount != 10 {
		t.Fatalf("reverted votes = %v", got)
	}
	if err := s.ResetAccountKV(owner); err != nil {
		t.Fatal(err)
	}
	s.SetVotes(owner, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: 40}})
	if got := s.GetVotes(owner); len(got) != 1 || got[0].VoteCount != 40 {
		t.Fatalf("new-generation votes = %v", got)
	}
}

func BenchmarkAccountVotesCachedWithoutRecorder(b *testing.B) {
	db := NewDatabaseWithConfig(ethrawdb.NewMemoryDatabase(), DatabaseConfig{})
	b.Cleanup(func() {
		if err := db.Close(); err != nil {
			b.Error(err)
		}
	})
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		b.Fatal(err)
	}
	owner := testAddr(0x31)
	s.CreateAccount(owner, corepb.AccountType_Normal)
	s.SetVotes(owner, []*corepb.Vote{{VoteAddress: testAddr(0x32).Bytes(), VoteCount: 10}})
	_ = s.GetVotes(owner)
	b.Run("before", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			materializedVotesBenchmarkSink = getCachedVotesBeforeAccessReplay(s, owner)
		}
	})
	b.Run("after", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			materializedVotesBenchmarkSink = s.GetVotes(owner)
		}
	})
}

func getCachedVotesBeforeAccessReplay(s *StateDB, owner tcommon.Address) []*corepb.Vote {
	obj := s.getStateObject(owner)
	if obj == nil {
		return nil
	}
	if err := materializeCachedVotesBeforeAccessReplay(s, obj); err != nil {
		return nil
	}
	return obj.account.Votes()
}

// Preserve the call boundary of the original, non-inlineable materializer.
// The unloaded fallback is unused by this cached-read benchmark.
//
//go:noinline
func materializeCachedVotesBeforeAccessReplay(s *StateDB, obj *stateObject) error {
	if obj == nil || obj.account == nil || obj.accountVotesLoaded {
		return nil
	}
	return s.materializeAccountVotes(obj)
}
