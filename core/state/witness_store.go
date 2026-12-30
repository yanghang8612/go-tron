package state

import (
	"encoding/binary"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func (s *StateDB) witnessCapsuleStateKey(addr tcommon.Address) []byte {
	if key := s.witnessCapsuleKeys[addr]; key != nil {
		return key[:]
	}
	if s.witnessCapsuleKeys == nil {
		s.witnessCapsuleKeys = make(map[tcommon.Address]*[rawdb.WitnessCapsuleStateKeyLength]byte)
	}
	key := new([rawdb.WitnessCapsuleStateKeyLength]byte)
	rawdb.WitnessCapsuleStateKeyInto(key, addr)
	s.witnessCapsuleKeys[addr] = key
	return key[:]
}

func (s *StateDB) readWitnessCapsule(addr tcommon.Address) (*types.Witness, error) {
	raw, ok, err := s.getAccountKVForDecoding(addr, kvdomains.WitnessCapsule, s.witnessCapsuleStateKey(addr))
	if err != nil || !ok {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty witness capsule")
	}
	pb := new(corepb.Witness)
	if err := statecodec.Unmarshal(raw, pb); err != nil {
		return nil, err
	}
	return types.NewWitnessFromPB(pb), nil
}

// SetWitnessCapsule stages a full witness capsule in the witness-owned
// WitnessCapsule domain. It is the native typed replacement for writing the
// legacy w- compatibility key.
func (s *StateDB) SetWitnessCapsule(w *types.Witness) error {
	if w == nil {
		return nil
	}
	addr := w.Address()
	data, err := statecodec.Marshal(w.Proto())
	if err != nil {
		return s.recordStateError("encode witness", err)
	}
	existing := s.getWitnessRef(addr)
	if err := s.Error(); err != nil {
		return err
	}
	if err := s.SetAccountKV(addr, kvdomains.WitnessCapsule, s.witnessCapsuleStateKey(addr), data); err != nil {
		return s.recordStateError("write witness", err)
	}
	// A byte-identical write may still replace unflushed in-memory edits.
	if existing == nil {
		s.journalWitness(addr)
	}
	if existing == nil || existing.VoteCount() != w.VoteCount() {
		s.standbyWitnessVersion++
	}
	s.witnesses[addr] = w.Copy()
	return nil
}

func (s *StateDB) evictWitnessForMutation(addr tcommon.Address) {
	if s.witnesses[addr] != nil {
		s.journalWitness(addr)
		delete(s.witnesses, addr)
		delete(s.dirtyWitnesses, addr)
	}
}

// ReadWitnessLatestBlock returns the latest produced block for a witness.
//
// The witness capsule is authoritative. Older latest-domain databases may
// contain a dedicated rooted cursor; it is used only as a fallback because new
// writes no longer keep that duplicate row current.
func (s *StateDB) ReadWitnessLatestBlock(addr tcommon.Address) int64 {
	if w := s.GetWitness(addr); w != nil {
		return w.LatestBlockNum()
	}
	raw, ok, err := s.getAccountKVForDecoding(addr, kvdomains.WitnessCapsule, rawdb.WitnessLatestBlockStateKey(addr))
	if err != nil {
		s.recordStateError("read witness latest block", err)
		return 0
	}
	if !ok {
		return 0
	}
	if len(raw) != 8 {
		s.recordStateError(fmt.Sprintf("decode witness latest block %s", addr.Hex()), fmt.Errorf("length %d, want 8", len(raw)))
		return 0
	}
	return int64(binary.BigEndian.Uint64(raw))
}

// WriteWitnessLatestBlock stages the native rooted latest-produced-block cursor.
func (s *StateDB) WriteWitnessLatestBlock(addr tcommon.Address, num int64) error {
	if w := s.GetWitness(addr); w != nil {
		w.SetLatestBlockNum(num)
		return s.SetWitnessCapsule(w)
	}
	if err := s.Error(); err != nil {
		return err
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(num))
	return s.SetAccountKV(addr, kvdomains.WitnessCapsule, rawdb.WitnessLatestBlockStateKey(addr), buf[:])
}

// ReadWitnessBrokerage returns the current brokerage rate set by
// UpdateBrokerage. Missing rows default to java-tron's DEFAULT_BROKERAGE (20).
func (s *StateDB) ReadWitnessBrokerage(addr tcommon.Address) int64 {
	raw, ok, err := s.getAccountKVForDecoding(addr, kvdomains.WitnessCapsule, rawdb.WitnessBrokerageStateKey(addr))
	if err != nil || !ok {
		return int64(rawdb.DefaultBrokerage)
	}
	if len(raw) != 8 {
		s.recordStateError(fmt.Sprintf("decode witness brokerage %s", addr.Hex()), fmt.Errorf("length %d, want 8", len(raw)))
		return int64(rawdb.DefaultBrokerage)
	}
	return int64(binary.BigEndian.Uint64(raw))
}

// WriteWitnessBrokerage stages the current brokerage rate for a witness.
func (s *StateDB) WriteWitnessBrokerage(addr tcommon.Address, brokerage int64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(brokerage))
	return s.SetAccountKV(addr, kvdomains.WitnessCapsule, rawdb.WitnessBrokerageStateKey(addr), buf[:])
}
