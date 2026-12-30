package state

import (
	"encoding/binary"
	"fmt"
	"math"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// This file roots java-tron's VotesStore into the reserved system account's
// WitnessVoteState KV so the pending-vote ledger rewinds with the full state
// root. The store is self-evicting: actuators (Vote / Unfreeze) and the TVM
// opVote write a per-voter delta record across an epoch, and the maintenance
// drain (core.applyPendingVotes) reads every record at the cycle boundary,
// folds the old/new deltas into the witness vote counts, then clears the whole
// store. The following logical rows live in the domain:
//
//   - votesStoreKey(voter): one versioned native statecodec corepb.Votes-shaped
//     record per voter.
//   - count, bounded ordered pages, and membership rows for this epoch.
//
// All index rows use the same journal/history/MuHash lifecycle as vote records.
const votesIndexPageEntries = 128

var (
	votesStoreIndexKey    = rawdb.VotesIndexMetaStateKey()
	votesIndexMemberValue = []byte{1}
)

// votesStoreKeyInto formats a voter address's logical key within
// WitnessVoteState ("v" || 21-byte address) into dst.
func votesStoreKeyInto(dst []byte, addr tcommon.Address) []byte {
	dst = dst[:1+tcommon.AddressLength]
	dst[0] = 'v'
	copy(dst[1:], addr[:])
	return dst
}

// votesStoreKey maps a voter address to its logical key within the
// WitnessVoteState domain: a fixed "v" tag followed by the 21-byte address.
func votesStoreKey(addr tcommon.Address) []byte {
	k := make([]byte, 1+tcommon.AddressLength)
	return votesStoreKeyInto(k, addr)
}

// ReadVotes resolves a voter's pending vote record from the rooted system-KV
// (nil if absent or on a decode/KV error, matching the prior rawdb reader's
// defensive behavior).
func (s *StateDB) ReadVotes(addr tcommon.Address) *corepb.Votes {
	votes, _, err := s.ReadVotesStrict(addr)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read votes %s", addr.Hex()), err)
		return nil
	}
	return votes
}

// ReadVotesStrict resolves a voter's pending vote record and distinguishes
// missing rows from unreadable or malformed rooted data.
func (s *StateDB) ReadVotesStrict(addr tcommon.Address) (*corepb.Votes, bool, error) {
	raw, ok, err := s.SystemKVGet(kvdomains.WitnessVoteState, votesStoreKeyInto(s.votesKeyScratch[:], addr))
	if err != nil || !ok {
		return nil, ok, err
	}
	if len(raw) == 0 {
		return nil, true, fmt.Errorf("decode votes: empty value")
	}
	votes, err := statecodec.UnmarshalVotes(raw)
	if err != nil {
		return nil, true, fmt.Errorf("decode votes: %w", err)
	}
	return votes, true, nil
}

// WriteVotes stages a voter's pending vote record into the system-KV and adds
// the voter to the index, mirroring the flat rawdb.WriteVotes coupling so the
// actuator / TVM callers (which never append the index explicitly) keep working
// unchanged. A nil record deletes the voter (without touching the index, as the
// flat accessor did). The error is non-nil only for a marshal failure or an
// unregistered domain (a programmer error), since WitnessVoteState is
// registered at init.
func (s *StateDB) WriteVotes(addr tcommon.Address, votes *corepb.Votes) (failure error) {
	defer s.latchStoreError("WriteVotes", &failure)
	if votes == nil {
		return s.DeleteVotes(addr)
	}
	if len(votes.Address) == 0 {
		votes = proto.Clone(votes).(*corepb.Votes)
		votes.Address = addr.Bytes()
	}
	data, err := statecodec.MarshalVotes(votes)
	if err != nil {
		return err
	}
	snap := s.Snapshot()
	defer func() {
		if failure != nil {
			s.RevertToSnapshot(snap)
			return
		}
		s.balanceTraceSnapshots[snap] = balanceTraceSnapshot{}
		s.snapshots = s.snapshots[:snap]
		s.balanceTraceSnapshots = s.balanceTraceSnapshots[:snap]
	}()
	if err := s.AppendVotesIndex(addr); err != nil {
		return err
	}
	if err := s.SystemKVPut(kvdomains.WitnessVoteState, votesStoreKeyInto(s.votesKeyScratch[:], addr), data); err != nil {
		return err
	}
	return nil
}

// DeleteVotes removes a voter's pending vote record from the system-KV. The
// index is left untouched (the drain clears it wholesale via WriteVotesIndex).
func (s *StateDB) DeleteVotes(addr tcommon.Address) error {
	return s.SystemKVDelete(kvdomains.WitnessVoteState, votesStoreKeyInto(s.votesKeyScratch[:], addr))
}

// ReadVotesIndex returns the rooted voter index (nil if unset). KV error
// swallowed to nil — drop-in for the prior rawdb reader's consumers.
func (s *StateDB) ReadVotesIndex() []tcommon.Address {
	voters, _, err := s.ReadVotesIndexStrict()
	if err != nil {
		s.recordStateError("read votes index", err)
		return nil
	}
	return voters
}

// votesIndexCount returns the exact count; present zero remains distinct from missing.
func (s *StateDB) votesIndexCount() (uint64, bool, error) {
	raw, ok, err := s.SystemKVGet(kvdomains.WitnessVoteState, votesStoreIndexKey)
	if err != nil || !ok {
		return 0, ok, err
	}
	n, err := decodeVotesIndexCount(raw)
	return n, true, err
}
func decodeVotesIndexCount(raw []byte) (uint64, error) {
	if len(raw) != 8 {
		return 0, fmt.Errorf("votes index: invalid count length %d", len(raw))
	}
	n := binary.BigEndian.Uint64(raw)
	if n > uint64(math.MaxInt/tcommon.AddressLength) {
		return 0, fmt.Errorf("votes index: count overflow")
	}
	return n, nil
}
func decodeVotesIndexPage(raw []byte, ok bool, page, expected uint64) ([]tcommon.Address, error) {
	if !ok {
		return nil, fmt.Errorf("votes index: missing page %d", page)
	}
	if expected == 0 || expected > votesIndexPageEntries || uint64(len(raw)) != 4+expected*tcommon.AddressLength {
		return nil, fmt.Errorf("votes index: page %d length", page)
	}
	entries, err := decodeAddressListStrict("votes index page", raw)
	if err != nil || uint64(len(entries)) != expected {
		return nil, fmt.Errorf("votes index: page %d count (%v)", page, err)
	}
	return entries, nil
}
func (s *StateDB) votesIndexPage(page, expected uint64) ([]tcommon.Address, error) {
	raw, ok, err := s.SystemKVGet(kvdomains.WitnessVoteState, rawdb.AppendVotesIndexPageStateKey(s.votesKeyScratch[:0], page))
	if err != nil {
		return nil, err
	}
	return decodeVotesIndexPage(raw, ok, page, expected)
}

// readVotesIndexRows shares validation/order between current and historical APIs.
func readVotesIndexRows(get func([]byte) ([]byte, bool, error)) ([]tcommon.Address, bool, error) {
	raw, ok, err := get(votesStoreIndexKey)
	if err != nil || !ok {
		return nil, ok, err
	}
	n, err := decodeVotesIndexCount(raw)
	if err != nil {
		return nil, true, err
	}
	var all []tcommon.Address
	for page, offset := uint64(0), uint64(0); offset < n; page, offset = page+1, offset+votesIndexPageEntries {
		raw, ok, err := get(rawdb.VotesIndexPageStateKey(page))
		if err != nil {
			return nil, true, err
		}
		entries, err := decodeVotesIndexPage(raw, ok, page, min(n-offset, votesIndexPageEntries))
		if err != nil {
			return nil, true, err
		}
		all = append(all, entries...)
	}
	return uniqueVoters(all), true, nil
}

// ReadVotesIndexStrict distinguishes absent metadata, present empty and corruption.
func (s *StateDB) ReadVotesIndexStrict() ([]tcommon.Address, bool, error) {
	return readVotesIndexRows(func(key []byte) ([]byte, bool, error) { return s.SystemKVGet(kvdomains.WitnessVoteState, key) })
}

func uniqueVoters(voters []tcommon.Address) []tcommon.Address {
	if len(voters) < 2 {
		return voters
	}
	seen := make(map[tcommon.Address]struct{}, len(voters))
	out := make([]tcommon.Address, 0, len(voters))
	for _, a := range voters {
		if _, ok := seen[a]; !ok {
			seen[a] = struct{}{}
			out = append(out, a)
		}
	}
	return out
}

// WriteVotesIndex preserves first occurrence order. Empty is present,
// with no pages or memberships. Replacement uses normal journaled row deletes.
func (s *StateDB) WriteVotesIndex(voters []tcommon.Address) (failure error) {
	defer s.latchStoreError("WriteVotesIndex", &failure)
	voters = uniqueVoters(voters)
	for _, prefix := range [][]byte{rawdb.VotesIndexPageStatePrefix(), rawdb.VotesIndexMemberStatePrefix()} {
		if err := s.DeleteAccountKVPrefix(tcommon.SystemAccountAddress, kvdomains.WitnessVoteState, prefix); err != nil {
			return err
		}
	}
	for offset := 0; offset < len(voters); offset += votesIndexPageEntries {
		entries := voters[offset:min(len(voters), offset+votesIndexPageEntries)]
		if err := s.SystemKVPut(kvdomains.WitnessVoteState, rawdb.VotesIndexPageStateKey(uint64(offset/votesIndexPageEntries)), encodeAddressList(entries)); err != nil {
			return err
		}
	}
	for _, addr := range voters {
		if err := s.SystemKVPut(kvdomains.WitnessVoteState, rawdb.VotesIndexMemberStateKey(addr), []byte{1}); err != nil {
			return err
		}
	}
	return s.SystemKVPut(kvdomains.WitnessVoteState, votesStoreIndexKey, binary.BigEndian.AppendUint64(nil, uint64(len(voters))))
}

// AppendVotesIndex performs bounded point reads and only rewrites the tail page.
func (s *StateDB) AppendVotesIndex(addr tcommon.Address) (failure error) {
	defer s.latchStoreError("AppendVotesIndex", &failure)
	member, exists, err := s.SystemKVGet(kvdomains.WitnessVoteState, rawdb.AppendVotesIndexMemberStateKey(s.votesKeyScratch[:0], addr))
	if err != nil {
		return err
	}
	if exists {
		if len(member) != 1 || member[0] != 1 {
			return fmt.Errorf("votes index: malformed membership")
		}
		return nil
	}
	n, _, err := s.votesIndexCount()
	if err != nil {
		return err
	}
	if n >= uint64(math.MaxInt/tcommon.AddressLength) {
		return fmt.Errorf("votes index: count overflow")
	}
	var entries []tcommon.Address
	if n%votesIndexPageEntries != 0 {
		entries, err = s.votesIndexPage(n/votesIndexPageEntries, n%votesIndexPageEntries)
		if err != nil {
			return err
		}
	}
	entries = append(entries, addr)
	if err = s.SystemKVPut(kvdomains.WitnessVoteState, rawdb.AppendVotesIndexPageStateKey(s.votesKeyScratch[:0], n/votesIndexPageEntries), encodeAddressList(entries)); err != nil {
		return err
	}
	if err = s.SystemKVPut(kvdomains.WitnessVoteState, rawdb.AppendVotesIndexMemberStateKey(s.votesKeyScratch[:0], addr), votesIndexMemberValue); err != nil {
		return err
	}
	binary.BigEndian.PutUint64(s.votesCountScratch[:], n+1)
	return s.SystemKVPut(kvdomains.WitnessVoteState, votesStoreIndexKey, s.votesCountScratch[:])
}
