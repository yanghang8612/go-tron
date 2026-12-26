package types

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/tronprotocol/go-tron/common"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
)

var accountStorageV4Magic = [...]byte{0x47, 0x54, 0x52, 0x43} // "GTRC"

const (
	accountStorageV4CodecVersion byte   = 1
	accountStorageV4KnownMask    uint32 = 1<<29 - 1
	accountStorageOwnerAddress   uint32 = 1 << 28
)

// IsAccountStorageCoreV4 distinguishes the internal account storage codec from
// java-tron's protobuf wire encoding. 0x47 has protobuf wire type 7, which is
// invalid, so a valid protobuf Account cannot share this prefix.
func IsAccountStorageCoreV4(data []byte) bool {
	return len(data) >= len(accountStorageV4Magic) && bytes.Equal(data[:len(accountStorageV4Magic)], accountStorageV4Magic[:])
}

func accountStorageV4Signed(value int64) uint64 {
	return uint64(value<<1) ^ uint64(value>>63)
}

func accountStorageV4Unsigned(value uint64) int64 {
	return int64(value>>1) ^ -int64(value&1)
}

func accountStorageV4VarintSize(value uint64) int {
	size := 1
	for value >= 0x80 {
		value >>= 7
		size++
	}
	return size
}

func accountStorageV4BytesSize(value []byte) int {
	return accountStorageV4VarintSize(uint64(len(value))) + len(value)
}

func accountStorageV4PresenceAndUnknown(pb *corepb.Account, owner ...common.Address) (uint32, []byte) {
	var fields uint32
	if len(pb.AccountName) != 0 {
		fields |= 1 << 0
	}
	if pb.Type != 0 {
		fields |= 1 << 1
	}
	if len(pb.Address) != 0 {
		fields |= 1 << 2
	}
	if pb.Balance != 0 {
		fields |= 1 << 3
	}
	if pb.NetUsage != 0 {
		fields |= 1 << 4
	}
	if pb.AcquiredDelegatedFrozenBalanceForBandwidth != 0 {
		fields |= 1 << 5
	}
	if pb.DelegatedFrozenBalanceForBandwidth != 0 {
		fields |= 1 << 6
	}
	if pb.OldTronPower != 0 {
		fields |= 1 << 7
	}
	if pb.AssetOptimized {
		fields |= 1 << 8
	}
	if pb.CreateTime != 0 {
		fields |= 1 << 9
	}
	if pb.LatestOprationTime != 0 {
		fields |= 1 << 10
	}
	if pb.Allowance != 0 {
		fields |= 1 << 11
	}
	if pb.LatestWithdrawTime != 0 {
		fields |= 1 << 12
	}
	if len(pb.Code) != 0 {
		fields |= 1 << 13
	}
	if pb.IsWitness {
		fields |= 1 << 14
	}
	if pb.IsCommittee {
		fields |= 1 << 15
	}
	if len(pb.AssetIssuedName) != 0 {
		fields |= 1 << 16
	}
	if len(pb.AssetIssued_ID) != 0 {
		fields |= 1 << 17
	}
	if pb.FreeNetUsage != 0 {
		fields |= 1 << 18
	}
	if pb.LatestConsumeTime != 0 {
		fields |= 1 << 19
	}
	if pb.LatestConsumeFreeTime != 0 {
		fields |= 1 << 20
	}
	if len(pb.AccountId) != 0 {
		fields |= 1 << 21
	}
	if pb.NetWindowSize != 0 {
		fields |= 1 << 22
	}
	if pb.NetWindowOptimized {
		fields |= 1 << 23
	}
	if len(pb.CodeHash) != 0 {
		fields |= 1 << 24
	}
	if pb.DelegatedFrozenV2BalanceForBandwidth != 0 {
		fields |= 1 << 25
	}
	if pb.AcquiredDelegatedFrozenV2BalanceForBandwidth != 0 {
		fields |= 1 << 26
	}
	unknown := pb.ProtoReflect().GetUnknown()
	if len(unknown) != 0 {
		fields |= 1 << 27
	}
	if len(owner) == 1 && owner[0][0] == common.AddressPrefixMainnet && bytes.Equal(pb.Address, owner[0][:]) {
		fields = fields&^(1<<2) | accountStorageOwnerAddress
	}
	return fields, unknown
}

func accountStorageV4SizeWithFields(pb *corepb.Account, fields uint32, unknown []byte) int {
	size := len(accountStorageV4Magic) + 1 + 4
	if fields&(1<<0) != 0 {
		size += accountStorageV4BytesSize(pb.AccountName)
	}
	if fields&(1<<1) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(int64(pb.Type)))
	}
	if fields&(1<<2) != 0 {
		size += accountStorageV4BytesSize(pb.Address)
	}
	if fields&(1<<3) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.Balance))
	}
	if fields&(1<<4) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.NetUsage))
	}
	if fields&(1<<5) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.AcquiredDelegatedFrozenBalanceForBandwidth))
	}
	if fields&(1<<6) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.DelegatedFrozenBalanceForBandwidth))
	}
	if fields&(1<<7) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.OldTronPower))
	}
	if fields&(1<<9) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.CreateTime))
	}
	if fields&(1<<10) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.LatestOprationTime))
	}
	if fields&(1<<11) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.Allowance))
	}
	if fields&(1<<12) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.LatestWithdrawTime))
	}
	if fields&(1<<13) != 0 {
		size += accountStorageV4BytesSize(pb.Code)
	}
	if fields&(1<<16) != 0 {
		size += accountStorageV4BytesSize(pb.AssetIssuedName)
	}
	if fields&(1<<17) != 0 {
		size += accountStorageV4BytesSize(pb.AssetIssued_ID)
	}
	if fields&(1<<18) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.FreeNetUsage))
	}
	if fields&(1<<19) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.LatestConsumeTime))
	}
	if fields&(1<<20) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.LatestConsumeFreeTime))
	}
	if fields&(1<<21) != 0 {
		size += accountStorageV4BytesSize(pb.AccountId)
	}
	if fields&(1<<22) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.NetWindowSize))
	}
	if fields&(1<<24) != 0 {
		size += accountStorageV4BytesSize(pb.CodeHash)
	}
	if fields&(1<<25) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.DelegatedFrozenV2BalanceForBandwidth))
	}
	if fields&(1<<26) != 0 {
		size += accountStorageV4VarintSize(accountStorageV4Signed(pb.AcquiredDelegatedFrozenV2BalanceForBandwidth))
	}
	if fields&(1<<27) != 0 {
		size += accountStorageV4BytesSize(unknown)
	}
	return size
}

// StorageCoreV4Size returns the exact size of MarshalStorageCoreV4. A presence
// bitmap keeps sparse accounts compact while signed varints avoid the ten-byte
// penalty protobuf applies to negative int64 values.
func (a *Account) StorageCoreV4Size(owner ...common.Address) (int, error) {
	if a == nil || a.pb == nil {
		return 0, nil
	}
	if !accountDirectMapLayoutOK {
		return 0, errors.New("account protobuf schema changed; update storage-v4 codec")
	}
	pb := a.pb
	fields, unknown := accountStorageV4PresenceAndUnknown(pb, owner...)
	return accountStorageV4SizeWithFields(pb, fields, unknown), nil
}

func appendAccountStorageV4Bytes(dst, value []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendAccountStorageV4Int64(dst []byte, value int64) []byte {
	return binary.AppendUvarint(dst, accountStorageV4Signed(value))
}

func appendAccountStorageV4WithFields(dst []byte, pb *corepb.Account, fields uint32, unknown []byte) []byte {
	dst = append(dst, accountStorageV4Magic[:]...)
	version := accountStorageV4CodecVersion
	if fields&accountStorageOwnerAddress != 0 {
		version = 2
	}
	dst = append(dst, version)
	var bitmap [4]byte
	binary.BigEndian.PutUint32(bitmap[:], fields)
	dst = append(dst, bitmap[:]...)
	if fields&(1<<0) != 0 {
		dst = appendAccountStorageV4Bytes(dst, pb.AccountName)
	}
	if fields&(1<<1) != 0 {
		dst = appendAccountStorageV4Int64(dst, int64(pb.Type))
	}
	if fields&(1<<2) != 0 {
		dst = appendAccountStorageV4Bytes(dst, pb.Address)
	}
	if fields&(1<<3) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.Balance)
	}
	if fields&(1<<4) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.NetUsage)
	}
	if fields&(1<<5) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.AcquiredDelegatedFrozenBalanceForBandwidth)
	}
	if fields&(1<<6) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.DelegatedFrozenBalanceForBandwidth)
	}
	if fields&(1<<7) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.OldTronPower)
	}
	if fields&(1<<9) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.CreateTime)
	}
	if fields&(1<<10) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.LatestOprationTime)
	}
	if fields&(1<<11) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.Allowance)
	}
	if fields&(1<<12) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.LatestWithdrawTime)
	}
	if fields&(1<<13) != 0 {
		dst = appendAccountStorageV4Bytes(dst, pb.Code)
	}
	if fields&(1<<16) != 0 {
		dst = appendAccountStorageV4Bytes(dst, pb.AssetIssuedName)
	}
	if fields&(1<<17) != 0 {
		dst = appendAccountStorageV4Bytes(dst, pb.AssetIssued_ID)
	}
	if fields&(1<<18) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.FreeNetUsage)
	}
	if fields&(1<<19) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.LatestConsumeTime)
	}
	if fields&(1<<20) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.LatestConsumeFreeTime)
	}
	if fields&(1<<21) != 0 {
		dst = appendAccountStorageV4Bytes(dst, pb.AccountId)
	}
	if fields&(1<<22) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.NetWindowSize)
	}
	if fields&(1<<24) != 0 {
		dst = appendAccountStorageV4Bytes(dst, pb.CodeHash)
	}
	if fields&(1<<25) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.DelegatedFrozenV2BalanceForBandwidth)
	}
	if fields&(1<<26) != 0 {
		dst = appendAccountStorageV4Int64(dst, pb.AcquiredDelegatedFrozenV2BalanceForBandwidth)
	}
	if fields&(1<<27) != 0 {
		dst = appendAccountStorageV4Bytes(dst, unknown)
	}
	return dst
}

// AccountStorageV4Prepared holds the precomputed presence bitmap, unknown
// protobuf trailer, and exact encoded byte length for AppendPreparedStorageCoreV4.
// It is valid only while the source Account is not mutated between prepare and
// append.
type AccountStorageV4Prepared struct {
	fields  uint32
	unknown []byte
	size    int
}

// Size returns the exact encoded byte length of AppendPreparedStorageCoreV4.
func (p AccountStorageV4Prepared) Size() int { return p.size }

// PrepareStorageCoreV4 computes the field presence bitmap, unknown fields, and
// exact encoded size in one pass so callers can pre-size an arena and append
// without re-scanning the protobuf Account fields.
func (a *Account) PrepareStorageCoreV4(owner ...common.Address) (AccountStorageV4Prepared, error) {
	if a == nil || a.pb == nil {
		return AccountStorageV4Prepared{}, nil
	}
	if !accountDirectMapLayoutOK {
		return AccountStorageV4Prepared{}, errors.New("account protobuf schema changed; update storage-v4 codec")
	}
	pb := a.pb
	fields, unknown := accountStorageV4PresenceAndUnknown(pb, owner...)
	return AccountStorageV4Prepared{
		fields:  fields,
		unknown: unknown,
		size:    accountStorageV4SizeWithFields(pb, fields, unknown),
	}, nil
}

// AppendPreparedStorageCoreV4 appends the deterministic non-protobuf account
// storage core using metadata computed by PrepareStorageCoreV4.
func (a *Account) AppendPreparedStorageCoreV4(dst []byte, prepared AccountStorageV4Prepared) ([]byte, error) {
	if a == nil || a.pb == nil {
		return dst, nil
	}
	if prepared.size == 0 {
		return dst, errors.New("account storage-v4 prepared metadata is uninitialized")
	}
	if !accountDirectMapLayoutOK {
		return dst, errors.New("account protobuf schema changed; update storage-v4 codec")
	}
	return appendAccountStorageV4WithFields(dst, a.pb, prepared.fields, prepared.unknown), nil
}

// AppendStorageCoreV4 appends the deterministic non-protobuf account storage
// core. The field bitmap is the schema; present values follow in bit order.
// Unknown protobuf fields are retained as an opaque final field so a
// load/write cycle never discards data introduced by a newer java-tron schema.
func (a *Account) AppendStorageCoreV4(dst []byte, owner ...common.Address) ([]byte, error) {
	if a == nil || a.pb == nil {
		return dst, nil
	}
	if !accountDirectMapLayoutOK {
		return dst, errors.New("account protobuf schema changed; update storage-v4 codec")
	}
	pb := a.pb
	fields, unknown := accountStorageV4PresenceAndUnknown(pb, owner...)
	return appendAccountStorageV4WithFields(dst, pb, fields, unknown), nil
}

func (a *Account) MarshalStorageCoreV4(owner ...common.Address) ([]byte, error) {
	if a == nil || a.pb == nil {
		return nil, nil
	}
	if !accountDirectMapLayoutOK {
		return nil, errors.New("account protobuf schema changed; update storage-v4 codec")
	}
	pb := a.pb
	fields, unknown := accountStorageV4PresenceAndUnknown(pb, owner...)
	size := accountStorageV4SizeWithFields(pb, fields, unknown)
	return appendAccountStorageV4WithFields(make([]byte, 0, size), pb, fields, unknown), nil
}

type accountStorageV4Decoder struct {
	data []byte
	off  int
}

func (d *accountStorageV4Decoder) take(size int) ([]byte, error) {
	if size < 0 || d.off > len(d.data)-size {
		return nil, errors.New("truncated account storage-v4 value")
	}
	value := d.data[d.off : d.off+size]
	d.off += size
	return value, nil
}
func (d *accountStorageV4Decoder) uvarint() (uint64, error) {
	value, size := binary.Uvarint(d.data[d.off:])
	if size == 0 {
		return 0, errors.New("truncated account storage-v4 varint")
	}
	if size < 0 {
		return 0, errors.New("overflowing account storage-v4 varint")
	}
	if size != accountStorageV4VarintSize(value) {
		return 0, errors.New("non-canonical account storage-v4 varint")
	}
	d.off += size
	return value, nil
}
func (d *accountStorageV4Decoder) bytes() ([]byte, error) {
	size, err := d.uvarint()
	if err != nil {
		return nil, err
	}
	if size > uint64(len(d.data)-d.off) {
		return nil, errors.New("truncated account storage-v4 byte field")
	}
	value, _ := d.take(int(size))
	return append([]byte(nil), value...), nil
}
func (d *accountStorageV4Decoder) i64() (int64, error) {
	value, err := d.uvarint()
	if err != nil {
		return 0, err
	}
	return accountStorageV4Unsigned(value), nil
}

func (d *accountStorageV4Decoder) readBytesField(fields uint32, bit uint, target *[]byte) error {
	if fields&(1<<bit) == 0 {
		return nil
	}
	value, err := d.bytes()
	if err != nil {
		return err
	}
	if len(value) == 0 {
		return fmt.Errorf("account storage-v4 field bit %d is present with empty bytes", bit)
	}
	*target = value
	return nil
}

func (d *accountStorageV4Decoder) readIntField(fields uint32, bit uint, target *int64) error {
	if fields&(1<<bit) == 0 {
		return nil
	}
	value, err := d.i64()
	if err != nil {
		return err
	}
	if value == 0 {
		return fmt.Errorf("account storage-v4 field bit %d is present with zero value", bit)
	}
	*target = value
	return nil
}

// UnmarshalAccountStorageCoreV4 decodes only the internal v4 storage core.
// Complete java-tron protobuf accounts continue to use UnmarshalAccount.
func UnmarshalAccountStorageCoreV4(data []byte, owner ...common.Address) (*Account, error) {
	if !IsAccountStorageCoreV4(data) {
		return nil, errors.New("account storage-v4 magic not found")
	}
	if len(data) < 9 {
		return nil, errors.New("truncated account storage-v4 header")
	}
	if data[4] != accountStorageV4CodecVersion && data[4] != 2 {
		return nil, fmt.Errorf("unsupported account storage codec version %d", data[4])
	}
	fields := binary.BigEndian.Uint32(data[5:9])
	if fields&^accountStorageV4KnownMask != 0 {
		return nil, fmt.Errorf("account storage-v4 has unknown bitmap bits %08x", fields&^accountStorageV4KnownMask)
	}
	if err := validateAccountStorageOwnerFlag(data[4], fields); err != nil {
		return nil, err
	}
	if fields&accountStorageOwnerAddress != 0 && len(owner) != 1 {
		return nil, errors.New("owner-elided account core requires row owner")
	}
	d := accountStorageV4Decoder{data: data, off: 9}
	decoded := new(decodedAccount)
	pb := &decoded.pb
	decoded.account.pb = pb
	if err := d.readBytesField(fields, 0, &pb.AccountName); err != nil {
		return nil, err
	}
	if fields&(1<<1) != 0 {
		value, err := d.i64()
		if err != nil {
			return nil, err
		}
		if value == 0 {
			return nil, errors.New("account storage-v4 account type is present with zero value")
		}
		if int64(int32(value)) != value {
			return nil, errors.New("account storage-v4 account type exceeds int32 range")
		}
		pb.Type = corepb.AccountType(value)
	}
	if err := d.readBytesField(fields, 2, &pb.Address); err != nil {
		return nil, err
	}
	if fields&accountStorageOwnerAddress != 0 {
		copy(decoded.byteArena[:common.AddressLength], owner[0][:])
		pb.Address = decoded.byteArena[:common.AddressLength:common.AddressLength]
	}
	if err := d.readIntField(fields, 3, &pb.Balance); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 4, &pb.NetUsage); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 5, &pb.AcquiredDelegatedFrozenBalanceForBandwidth); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 6, &pb.DelegatedFrozenBalanceForBandwidth); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 7, &pb.OldTronPower); err != nil {
		return nil, err
	}
	pb.AssetOptimized = fields&(1<<8) != 0
	if err := d.readIntField(fields, 9, &pb.CreateTime); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 10, &pb.LatestOprationTime); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 11, &pb.Allowance); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 12, &pb.LatestWithdrawTime); err != nil {
		return nil, err
	}
	if err := d.readBytesField(fields, 13, &pb.Code); err != nil {
		return nil, err
	}
	pb.IsWitness = fields&(1<<14) != 0
	pb.IsCommittee = fields&(1<<15) != 0
	if err := d.readBytesField(fields, 16, &pb.AssetIssuedName); err != nil {
		return nil, err
	}
	if err := d.readBytesField(fields, 17, &pb.AssetIssued_ID); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 18, &pb.FreeNetUsage); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 19, &pb.LatestConsumeTime); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 20, &pb.LatestConsumeFreeTime); err != nil {
		return nil, err
	}
	if err := d.readBytesField(fields, 21, &pb.AccountId); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 22, &pb.NetWindowSize); err != nil {
		return nil, err
	}
	pb.NetWindowOptimized = fields&(1<<23) != 0
	if err := d.readBytesField(fields, 24, &pb.CodeHash); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 25, &pb.DelegatedFrozenV2BalanceForBandwidth); err != nil {
		return nil, err
	}
	if err := d.readIntField(fields, 26, &pb.AcquiredDelegatedFrozenV2BalanceForBandwidth); err != nil {
		return nil, err
	}
	var unknown []byte
	if err := d.readBytesField(fields, 27, &unknown); err != nil {
		return nil, err
	}
	if d.off != len(data) {
		return nil, fmt.Errorf("account storage-v4 has %d trailing bytes", len(data)-d.off)
	}
	if len(unknown) != 0 {
		if err := validateProtoUnknownWire(unknown); err != nil {
			return nil, fmt.Errorf("account storage-v4 invalid unknown protobuf fields: %w", err)
		}
		pb.ProtoReflect().SetUnknown(unknown)
	}
	return &decoded.account, nil
}

func validateProtoUnknownWire(raw []byte) error {
	for len(raw) > 0 {
		num, _, n := protowire.ConsumeField(raw)
		if n < 0 {
			return protowire.ParseError(n)
		}
		if !num.IsValid() {
			return errors.New("invalid field number")
		}
		raw = raw[n:]
	}
	return nil
}

func validateAccountStorageOwnerFlag(version byte, fields uint32) error {
	elided := fields&accountStorageOwnerAddress != 0
	if (version == 2) != elided || elided && fields&(1<<2) != 0 {
		return errors.New("invalid owner-elided account core flags")
	}
	return nil
}
