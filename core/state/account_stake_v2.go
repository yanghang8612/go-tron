package state

import (
	"encoding/binary"
	"fmt"
	"math"
	"sort"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const accountFrozenV2ValueLength = 12

const accountFrozenV2PointCacheMask uint8 = 0b111

type accountFrozenV2Row struct {
	resource corepb.ResourceCode
	ordinal  uint32
	amount   int64
}

type accountUnfrozenV2Row struct {
	key   []byte
	seq   uint64
	entry *corepb.Account_UnFreezeV2
}

var (
	accountFrozenV2BandwidthKey = []byte{0, 0, 0, byte(corepb.ResourceCode_BANDWIDTH)}
	accountFrozenV2EnergyKey    = []byte{0, 0, 0, byte(corepb.ResourceCode_ENERGY)}
	accountFrozenV2TronPowerKey = []byte{0, 0, 0, byte(corepb.ResourceCode_TRON_POWER)}
)

func accountFrozenV2Key(resource corepb.ResourceCode) []byte {
	switch resource {
	case corepb.ResourceCode_BANDWIDTH:
		return accountFrozenV2BandwidthKey
	case corepb.ResourceCode_ENERGY:
		return accountFrozenV2EnergyKey
	case corepb.ResourceCode_TRON_POWER:
		return accountFrozenV2TronPowerKey
	default:
		var key [4]byte
		binary.BigEndian.PutUint32(key[:], uint32(resource))
		return key[:]
	}
}

func encodeAccountFrozenV2Value(ordinal uint32, amount int64) []byte {
	var value [accountFrozenV2ValueLength]byte
	binary.BigEndian.PutUint32(value[:4], ordinal)
	binary.BigEndian.PutUint64(value[4:], uint64(amount))
	return value[:]
}

func decodeAccountFrozenV2Row(key, value []byte) (accountFrozenV2Row, error) {
	if len(key) != 4 {
		return accountFrozenV2Row{}, fmt.Errorf("account frozen-v2 key length %d, want 4", len(key))
	}
	if len(value) != accountFrozenV2ValueLength {
		return accountFrozenV2Row{}, fmt.Errorf("account frozen-v2 value length %d, want %d", len(value), accountFrozenV2ValueLength)
	}
	return accountFrozenV2Row{
		resource: corepb.ResourceCode(int32(binary.BigEndian.Uint32(key))),
		ordinal:  binary.BigEndian.Uint32(value[:4]),
		amount:   int64(binary.BigEndian.Uint64(value[4:])),
	}, nil
}

func accountUnfrozenV2Key(seq uint64) []byte {
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], seq)
	return key[:]
}

func decodeAccountUnfrozenV2Row(key, value []byte) (accountUnfrozenV2Row, error) {
	if len(key) != 8 {
		return accountUnfrozenV2Row{}, fmt.Errorf("account unfrozen-v2 key length %d, want 8", len(key))
	}
	entry, err := decodeAccountUnfrozenV2(value)
	if err != nil {
		return accountUnfrozenV2Row{}, fmt.Errorf("decode account unfrozen-v2 %x: %w", key, err)
	}
	return accountUnfrozenV2Row{
		key:   append([]byte(nil), key...),
		seq:   binary.BigEndian.Uint64(key),
		entry: entry,
	}, nil
}

func clearAccountStakeV2Proto(pb *corepb.Account) {
	if pb == nil {
		return
	}
	pb.FrozenV2 = nil
	pb.UnfrozenV2 = nil
}

func accountFrozenV2PointSlot(resource corepb.ResourceCode) (int, uint8, bool) {
	if resource < corepb.ResourceCode_BANDWIDTH || resource > corepb.ResourceCode_TRON_POWER {
		return 0, 0, false
	}
	slot := int(resource)
	return slot, uint8(1) << slot, true
}

func clearAccountFrozenV2PointCache(obj *stateObject) {
	if obj == nil {
		return
	}
	obj.accountFrozenV2PointLoaded = 0
	obj.accountFrozenV2PointExists = 0
	obj.accountFrozenV2PointAmounts = [3]int64{}
}

func cacheAccountFrozenV2Point(obj *stateObject, resource corepb.ResourceCode, amount int64, exists bool) {
	slot, bit, ok := accountFrozenV2PointSlot(resource)
	if obj == nil || !ok {
		return
	}
	obj.accountFrozenV2PointLoaded |= bit
	if exists {
		obj.accountFrozenV2PointExists |= bit
		obj.accountFrozenV2PointAmounts[slot] = amount
		return
	}
	obj.accountFrozenV2PointExists &^= bit
	obj.accountFrozenV2PointAmounts[slot] = 0
}

func cachedAccountFrozenV2Point(obj *stateObject, resource corepb.ResourceCode) (amount int64, exists, loaded bool) {
	slot, bit, ok := accountFrozenV2PointSlot(resource)
	if obj == nil || !ok || obj.accountFrozenV2PointLoaded&bit == 0 {
		return 0, false, false
	}
	return obj.accountFrozenV2PointAmounts[slot], obj.accountFrozenV2PointExists&bit != 0, true
}

func (s *StateDB) accountFrozenV2Rows(obj *stateObject) (_ []accountFrozenV2Row, err error) {
	if obj == nil || obj.account == nil {
		return nil, nil
	}
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("read account frozen-v2 %s", obj.address.Hex()), err)
		}
	}()
	rows := make([]accountFrozenV2Row, 0, 3)
	if err := s.IterateAccountKV(obj.address, kvdomains.AccountFrozenV2Aux, nil, func(key, value []byte) (bool, error) {
		row, err := decodeAccountFrozenV2Row(key, value)
		if err != nil {
			return false, err
		}
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		return nil, err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ordinal < rows[j].ordinal })
	return rows, nil
}

func (s *StateDB) accountUnfrozenV2Rows(obj *stateObject) (_ []accountUnfrozenV2Row, err error) {
	if obj == nil || obj.account == nil {
		return nil, nil
	}
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("read account unfrozen-v2 %s", obj.address.Hex()), err)
		}
	}()
	rows := make([]accountUnfrozenV2Row, 0, 32)
	if err := s.IterateAccountKV(obj.address, kvdomains.AccountUnfrozenV2Aux, nil, func(key, value []byte) (bool, error) {
		row, err := decodeAccountUnfrozenV2Row(key, value)
		if err != nil {
			return false, err
		}
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		return nil, err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].seq < rows[j].seq })
	return rows, nil
}

func (s *StateDB) materializeAccountStakeV2(obj *stateObject) (err error) {
	if obj == nil || obj.account == nil || (obj.accountStakeV2Loaded && s.transactionVersionedReader == nil) {
		return nil
	}
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("materialize account stake-v2 %s", obj.address.Hex()), err)
		}
	}()
	frozen, err := s.accountFrozenV2Rows(obj)
	if err != nil {
		clearAccountStakeV2Proto(obj.account.Proto())
		return err
	}
	unfrozen, err := s.accountUnfrozenV2Rows(obj)
	if err != nil {
		clearAccountStakeV2Proto(obj.account.Proto())
		return err
	}
	pb := obj.account.Proto()
	clearAccountStakeV2Proto(pb)
	for _, row := range frozen {
		pb.FrozenV2 = append(pb.FrozenV2, &corepb.Account_FreezeV2{Type: row.resource, Amount: row.amount})
	}
	for _, row := range unfrozen {
		pb.UnfrozenV2 = append(pb.UnfrozenV2, row.entry)
	}
	clearAccountFrozenV2PointCache(obj)
	if s.transactionVersionedReader == nil {
		obj.accountFrozenV2PointLoaded = accountFrozenV2PointCacheMask
		for _, row := range frozen {
			cacheAccountFrozenV2Point(obj, row.resource, row.amount, true)
		}
		obj.accountStakeV2Loaded = true
	}
	return nil
}

func (s *StateDB) invalidateAccountStakeV2(obj *stateObject) {
	if obj == nil || obj.account == nil {
		return
	}
	clearAccountStakeV2Proto(obj.account.Proto())
	obj.accountStakeV2Loaded = false
	clearAccountFrozenV2PointCache(obj)
}

func (s *StateDB) accountFrozenV2Amount(obj *stateObject, resource corepb.ResourceCode) (_ int64, _ bool, err error) {
	if obj == nil || obj.account == nil {
		return 0, false, nil
	}
	defer func() {
		if err != nil {
			err = s.recordStateError(fmt.Sprintf("read account frozen-v2 %s resource=%s", obj.address.Hex(), resource), err)
		}
	}()
	key := accountFrozenV2Key(resource)
	// Point caches survive transaction boundaries. Record the physical row
	// before consulting them so a cache hit cannot hide a predecessor write.
	s.recordAccountKVRead(obj.address, kvdomains.AccountFrozenV2Aux, key)
	if s.transactionVersionedReader == nil {
		if amount, exists, loaded := cachedAccountFrozenV2Point(obj, resource); loaded {
			return amount, exists, nil
		}
	}
	value, exists, err := s.getAccountKVForDecodingFromObjectRecorded(obj, obj.address, kvdomains.AccountFrozenV2Aux, key)
	if err != nil || !exists {
		if err == nil && s.transactionVersionedReader == nil {
			cacheAccountFrozenV2Point(obj, resource, 0, false)
		}
		return 0, exists, err
	}
	row, err := decodeAccountFrozenV2Row(key, value)
	if err != nil {
		return 0, false, err
	}
	if s.transactionVersionedReader == nil {
		cacheAccountFrozenV2Point(obj, resource, row.amount, true)
	}
	return row.amount, true, nil
}

func (s *StateDB) setAccountFrozenV2Amount(obj *stateObject, resource corepb.ResourceCode, amount int64) error {
	if obj == nil || obj.account == nil {
		return nil
	}
	key := accountFrozenV2Key(resource)
	value, exists, err := s.getAccountKVForDecodingFromObject(obj, obj.address, kvdomains.AccountFrozenV2Aux, key)
	if err != nil {
		return err
	}
	var (
		ordinal   uint32
		prevBuf   [accountFrozenV2ValueLength]byte
		prevSlice []byte
	)
	if exists {
		row, err := decodeAccountFrozenV2Row(key, value)
		if err != nil {
			return err
		}
		ordinal = row.ordinal
		copy(prevBuf[:], value)
		prevSlice = prevBuf[:]
	} else {
		rows, err := s.accountFrozenV2Rows(obj)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			last := rows[len(rows)-1].ordinal
			if last == math.MaxUint32 {
				return fmt.Errorf("account frozen-v2 ordinal overflow")
			}
			ordinal = last + 1
		}
	}
	nextBuf := s.accountRowMarshalScratch[:accountFrozenV2ValueLength]
	binary.BigEndian.PutUint32(nextBuf[:4], ordinal)
	binary.BigEndian.PutUint64(nextBuf[4:], uint64(amount))
	if err := s.setAccountKVForObjectWithPrev(obj, kvdomains.AccountFrozenV2Aux, key, nextBuf, true, prevSlice, exists, s.transactionVersionedReader == nil); err != nil {
		return err
	}
	s.invalidateAccountStakeV2(obj)
	if s.transactionVersionedReader == nil {
		cacheAccountFrozenV2Point(obj, resource, amount, true)
	}
	return nil
}

func (s *StateDB) mutateAccountFrozenV2(obj *stateObject, resource corepb.ResourceCode, delta int64, reduce bool) (err error) {
	if obj == nil || obj.account == nil {
		return nil
	}
	key := accountFrozenV2Key(resource)
	if reduce && s.transactionVersionedReader == nil {
		if _, exists, loaded := cachedAccountFrozenV2Point(obj, resource); loaded && !exists {
			s.recordAccountKVRead(obj.address, kvdomains.AccountFrozenV2Aux, key)
			return nil
		}
	}
	value, exists, err := s.getAccountKVForDecodingFromObject(obj, obj.address, kvdomains.AccountFrozenV2Aux, key)
	if err != nil {
		return s.recordStateError(fmt.Sprintf("read account frozen-v2 %s resource=%s", obj.address.Hex(), resource), err)
	}
	if reduce && !exists {
		if s.transactionVersionedReader == nil {
			cacheAccountFrozenV2Point(obj, resource, 0, false)
		}
		return nil
	}
	var (
		ordinal   uint32
		amount    int64
		prevBuf   [accountFrozenV2ValueLength]byte
		prevSlice []byte
	)
	if exists {
		row, decErr := decodeAccountFrozenV2Row(key, value)
		if decErr != nil {
			return s.recordStateError(fmt.Sprintf("read account frozen-v2 %s resource=%s", obj.address.Hex(), resource), decErr)
		}
		ordinal = row.ordinal
		amount = row.amount
		copy(prevBuf[:], value)
		prevSlice = prevBuf[:]
	} else {
		rows, rowErr := s.accountFrozenV2Rows(obj)
		if rowErr != nil {
			return rowErr
		}
		if len(rows) > 0 {
			last := rows[len(rows)-1].ordinal
			if last == math.MaxUint32 {
				return fmt.Errorf("account frozen-v2 ordinal overflow")
			}
			ordinal = last + 1
		}
	}
	if reduce {
		amount -= delta
		if amount < 0 {
			amount = 0
		}
	} else {
		amount += delta
	}
	nextBuf := s.accountRowMarshalScratch[:accountFrozenV2ValueLength]
	binary.BigEndian.PutUint32(nextBuf[:4], ordinal)
	binary.BigEndian.PutUint64(nextBuf[4:], uint64(amount))
	if err := s.setAccountKVForObjectWithPrev(obj, kvdomains.AccountFrozenV2Aux, key, nextBuf, true, prevSlice, exists, s.transactionVersionedReader == nil); err != nil {
		return err
	}
	s.invalidateAccountStakeV2(obj)
	if s.transactionVersionedReader == nil {
		cacheAccountFrozenV2Point(obj, resource, amount, true)
	}
	return nil
}

func (s *StateDB) addAccountFrozenV2(obj *stateObject, resource corepb.ResourceCode, delta int64) error {
	return s.mutateAccountFrozenV2(obj, resource, delta, false)
}

func (s *StateDB) reduceAccountFrozenV2(obj *stateObject, resource corepb.ResourceCode, delta int64) error {
	return s.mutateAccountFrozenV2(obj, resource, delta, true)
}

func (s *StateDB) clearAccountFrozenV2(obj *stateObject) error {
	if obj == nil || obj.account == nil {
		return nil
	}
	if err := s.DeleteAccountKVPrefix(obj.address, kvdomains.AccountFrozenV2Aux, nil); err != nil {
		return err
	}
	s.invalidateAccountStakeV2(obj)
	return nil
}

func (s *StateDB) addAccountUnfrozenV2(obj *stateObject, resource corepb.ResourceCode, amount, expireTime int64) error {
	if obj == nil || obj.account == nil {
		return nil
	}
	rows, err := s.accountUnfrozenV2Rows(obj)
	if err != nil {
		return err
	}
	var seq uint64
	if len(rows) > 0 {
		last := rows[len(rows)-1].seq
		if last == math.MaxUint64 {
			return fmt.Errorf("account unfrozen-v2 sequence overflow")
		}
		seq = last + 1
	}
	entry := &corepb.Account_UnFreezeV2{Type: resource, UnfreezeAmount: amount, UnfreezeExpireTime: expireTime}
	value, err := appendAccountUnfrozenV2(s.accountRowMarshalScratch[:0], entry)
	if err != nil {
		return err
	}
	if err := s.SetAccountKV(obj.address, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(seq), value); err != nil {
		return err
	}
	s.invalidateAccountStakeV2(obj)
	return nil
}

func (s *StateDB) clearAccountUnfrozenV2(obj *stateObject) error {
	if obj == nil || obj.account == nil {
		return nil
	}
	if err := s.DeleteAccountKVPrefix(obj.address, kvdomains.AccountUnfrozenV2Aux, nil); err != nil {
		return err
	}
	s.invalidateAccountStakeV2(obj)
	return nil
}

// GetUnfrozenV2 returns the account's pending V2 unfreeze entries without
// materializing unrelated split account domains.
func (s *StateDB) GetUnfrozenV2(addr tcommon.Address) []*corepb.Account_UnFreezeV2 {
	obj := s.getStateObjectForField(addr, TransactionAccountFieldExistence)
	if obj == nil || obj.deleted || obj.account == nil {
		return nil
	}
	if obj.accountStakeV2Loaded {
		if s.transactionAccess != nil {
			s.recordAccountKVPrefixRead(addr)
		}
		return obj.account.UnfrozenV2()
	}
	rows, err := s.accountUnfrozenV2Rows(obj)
	if err != nil || len(rows) == 0 {
		return nil
	}
	out := make([]*corepb.Account_UnFreezeV2, len(rows))
	for i, row := range rows {
		out[i] = row.entry
	}
	return out
}

// OldTronPowerIsInvalid reports whether the account's legacy old_tron_power
// snapshot has been marked invalid (-1) without loading split KV domains.
func (s *StateDB) OldTronPowerIsInvalid(addr tcommon.Address) bool {
	obj := s.getStateObject(addr)
	if obj == nil || obj.deleted || obj.account == nil {
		return false
	}
	return obj.account.OldTronPowerIsInvalid()
}
