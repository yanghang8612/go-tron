package state

import (
	"bytes"
	"encoding/binary"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// Phase 3c roots the global witness schedule into the reserved system account's
// SystemWitnessSchedule KV so it rewinds with the full state root. Two keys live
// in the domain:
//
//   - witnessScheduleActiveKey: the active (current-maintenance) witness list,
//     java-tron's WitnessScheduleStore.active_witnesses.
//   - witnessScheduleIndexKey:  the enumeration of every registered witness,
//     iterated at maintenance/reward time and grown by WitnessCreateActuator.
//
// Per-witness capsules (vote counts, is_jobs, URL) are rooted separately under
// the witness-owned WitnessCapsule domain by witness_store.go. The shuffled
// witness schedule is reserved for this domain too.
//
// The value encoding reuses the existing on-disk wire format verbatim —
// 4-byte big-endian count followed by N×21-byte addresses — so no new encoding
// lineage is introduced.
var (
	witnessScheduleActiveKey = []byte("ActiveWitnesses")
	witnessScheduleIndexKey  = []byte("WitnessIndex")
)

// encodeAddressList packs addresses as 4-byte BE count || N×AddressLength bytes.
func encodeAddressList(addrs []tcommon.Address) []byte {
	buf := make([]byte, 4+len(addrs)*tcommon.AddressLength)
	binary.BigEndian.PutUint32(buf[:4], uint32(len(addrs)))
	for i, a := range addrs {
		copy(buf[4+i*tcommon.AddressLength:], a.Bytes())
	}
	return buf
}

// decodeAddressList reverses encodeAddressList. Malformed/short data → nil,
// matching the prior rawdb reader's defensive behavior.
func decodeAddressList(data []byte) []tcommon.Address {
	if len(data) < 4 {
		return nil
	}
	count := int(binary.BigEndian.Uint32(data[:4]))
	if count == 0 || len(data) < 4+count*tcommon.AddressLength {
		return nil
	}
	out := make([]tcommon.Address, count)
	for i := 0; i < count; i++ {
		out[i] = tcommon.BytesToAddress(data[4+i*tcommon.AddressLength : 4+(i+1)*tcommon.AddressLength])
	}
	return out
}

func decodeAddressListStrict(label string, data []byte) ([]tcommon.Address, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("%s: length %d shorter than 4-byte count", label, len(data))
	}
	count := uint64(binary.BigEndian.Uint32(data[:4]))
	expected := uint64(4) + count*uint64(tcommon.AddressLength)
	if uint64(len(data)) != expected {
		return nil, fmt.Errorf("%s: length %d, want %d for %d addresses", label, len(data), expected, count)
	}
	if count == 0 {
		return nil, nil
	}
	out := make([]tcommon.Address, int(count))
	for i := range out {
		out[i] = tcommon.BytesToAddress(data[4+i*tcommon.AddressLength : 4+(i+1)*tcommon.AddressLength])
	}
	return out, nil
}

func appendAddressListEncoded(data []byte, addr tcommon.Address) (encoded []byte, found bool) {
	count := 0
	valid := false
	if len(data) >= 4 {
		declared := uint64(binary.BigEndian.Uint32(data[:4]))
		required := uint64(4) + declared*uint64(tcommon.AddressLength)
		if declared != 0 && required <= uint64(len(data)) {
			count = int(declared)
			valid = true
			needle := addr.Bytes()
			for offset := 4; offset < int(required); offset += tcommon.AddressLength {
				if bytes.Equal(data[offset:offset+tcommon.AddressLength], needle) {
					return nil, true
				}
			}
		}
	}
	encoded = make([]byte, 4+(count+1)*tcommon.AddressLength)
	binary.BigEndian.PutUint32(encoded[:4], uint32(count+1))
	if valid {
		copy(encoded[4:], data[4:4+count*tcommon.AddressLength])
	}
	copy(encoded[4+count*tcommon.AddressLength:], addr.Bytes())
	return encoded, false
}

func (s *StateDB) readAddressListStrict(key []byte, label string) (result []tcommon.Address, present bool, failure error) {
	defer s.latchStoreError("readAddressListStrict", &failure)
	raw, ok, err := s.SystemKVGet(kvdomains.SystemWitnessSchedule, key)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	addrs, err := decodeAddressListStrict(label, raw)
	if err != nil {
		return nil, true, err
	}
	return addrs, true, nil
}

// ReadActiveWitnesses returns the rooted active witness list (nil if unset). A
// KV error is swallowed to nil, matching the prior rawdb reader and 3b's Load.
func (s *StateDB) ReadActiveWitnesses() []tcommon.Address {
	v, _, err := s.ReadActiveWitnessesStrict()
	if err != nil {
		s.recordStateError("read active witness list", err)
		return nil
	}
	return v
}

// ReadActiveWitnessesStrict returns the rooted active witness list and
// distinguishes absent rows from unreadable or malformed rooted data.
func (s *StateDB) ReadActiveWitnessesStrict() ([]tcommon.Address, bool, error) {
	return s.readAddressListStrict(witnessScheduleActiveKey, "active witness list")
}

// WriteActiveWitnesses stages the active witness list into the system-KV. The
// error is non-nil only for an unregistered domain (a programmer error), since
// SystemWitnessSchedule is registered at init.
func (s *StateDB) WriteActiveWitnesses(addrs []tcommon.Address) (failure error) {
	defer s.latchStoreError("WriteActiveWitnesses", &failure)
	return s.SystemKVPut(kvdomains.SystemWitnessSchedule, witnessScheduleActiveKey, encodeAddressList(addrs))
}

// ReadWitnessIndex returns the rooted witness index (nil if unset). KV error
// swallowed to nil — drop-in for the prior rawdb reader's consumers.
func (s *StateDB) ReadWitnessIndex() []tcommon.Address {
	v, _, err := s.ReadWitnessIndexStrict()
	if err != nil {
		s.recordStateError("read witness index", err)
		return nil
	}
	return v
}

// ReadWitnessIndexStrict returns the rooted witness index and distinguishes
// absent rows from unreadable or malformed rooted data.
func (s *StateDB) ReadWitnessIndexStrict() ([]tcommon.Address, bool, error) {
	return s.readAddressListStrict(witnessScheduleIndexKey, "witness index")
}

// WriteWitnessIndex stages the full witness index into the system-KV.
func (s *StateDB) WriteWitnessIndex(addrs []tcommon.Address) (failure error) {
	defer s.latchStoreError("WriteWitnessIndex", &failure)
	return s.SystemKVPut(kvdomains.SystemWitnessSchedule, witnessScheduleIndexKey, encodeAddressList(addrs))
}

// AppendWitnessIndex adds addr to the witness index if absent. The read error is
// propagated (not swallowed) so a transient trie failure aborts the append
// instead of overwriting the index with a truncated list.
func (s *StateDB) AppendWitnessIndex(addr tcommon.Address) (failure error) {
	defer s.latchStoreError("AppendWitnessIndex", &failure)
	existing, _, err := s.ReadWitnessIndexStrict()
	if err != nil {
		return err
	}
	for _, a := range existing {
		if a == addr {
			return nil
		}
	}
	return s.WriteWitnessIndex(append(existing, addr))
}
