package rawdb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/tronprotocol/go-tron/common"
)

// CallTraceRole is a compact 1-byte bitmask describing how a 20-byte AccountID
// participated in a transaction inside the unified CallTraces inverted index.
type CallTraceRole uint8

const (
	// CallTraceRoleFrom marks a transaction sender, native owner, internal VM
	// frame caller, or SELFDESTRUCT contract address.
	CallTraceRoleFrom CallTraceRole = 1 << 0
	// CallTraceRoleTo marks a transaction target, native recipient, internal VM
	// call target, contract creation target, or SELFDESTRUCT beneficiary.
	CallTraceRoleTo CallTraceRole = 1 << 1
	// CallTraceRoleInternal marks participation via a nested TVM frame,
	// SELFDESTRUCT, TRON native VM opcode (FREEZE/UNFREEZE/VOTE/DELEGATE), or
	// DEX matched resting maker.
	CallTraceRoleInternal CallTraceRole = 1 << 2
	// CallTraceRoleCreate marks a contract address whose creation committed
	// (neither the CREATE/CREATE2/CreateSmartContract frame nor any ancestor
	// reverted, and the top-level transaction succeeded). Enables O(1)
	// ots_getContractCreator lookups.
	CallTraceRoleCreate CallTraceRole = 1 << 3
	// CallTraceRolePrecompile marks a canonical precompile address invoked via
	// TVM runPrecompile.
	CallTraceRolePrecompile CallTraceRole = 1 << 4
	// CallTraceRolePrecompileOk marks that at least one invocation of this
	// precompile in the transaction succeeded.
	CallTraceRolePrecompileOk CallTraceRole = 1 << 5
	// CallTraceRolePrecompileFail marks that at least one invocation of this
	// precompile in the transaction failed (err != nil or !success).
	CallTraceRolePrecompileFail CallTraceRole = 1 << 6
	// CallTraceRolePrecompileCommit marks that at least one invocation of this
	// precompile in the transaction was not reverted by any ancestor frame and
	// committed with the top-level transaction.
	CallTraceRolePrecompileCommit CallTraceRole = 1 << 7
)

// CallTraceBlockEntry is one deduplicated (address, txIndex, roleMask) record
// captured for a single block. Within a block, entries are stored sorted by
// (Addr, TxIndex).
type CallTraceBlockEntry struct {
	Addr    common.AccountID
	TxIndex uint32
	Role    CallTraceRole
}

// CallTraceBlockRecord is the per-block packed payload persisted under
// call-trace-block-v1-<blockNum>. Storing one sequential key per block keeps
// blockbuffer/fork-rollback O(1) and bounds foreground write amplification.
type CallTraceBlockRecord struct {
	BlockNum               uint64
	TxCount                uint32
	PrecompilePresenceMask uint64
	Entries                []CallTraceBlockEntry
}

// CallTraceHit is one indexed transaction hit yielded by CallTraceIndexReader.
type CallTraceHit struct {
	BlockNum uint64
	TxIndex  uint32
	TxNum    uint64
	Role     CallTraceRole
}

// CallTraceCoverage reports the exact contiguous indexed block range available
// to fail-closed RPC queries.
type CallTraceCoverage struct {
	Enabled   bool
	HasData   bool
	FromBlock uint64
	ToBlock   uint64
}

// CallTraceIndexReader is the read-only interface for querying cold + hot
// unified CallTraces (including precompile calls and contract creations).
type CallTraceIndexReader interface {
	CallTraceCoverage() (CallTraceCoverage, error)
	IterateAddressCallTraces(
		ctx context.Context,
		addr common.AccountID,
		fromBlock, toBlock uint64,
		roleFilter CallTraceRole,
		desc bool,
		cursorTxNum uint64,
		useCursor bool,
		fn func(CallTraceHit) (bool, error),
	) error
	FindContractCreation(ctx context.Context, addr common.AccountID) (CallTraceHit, bool, error)
}

// CallTraceColdReader is implemented by snapshots.Manager to expose immutable
// cold .cti / .ctr segments to ChainDB and pinned archive read views.
type CallTraceColdReader interface {
	CallTraceColdCoverage() (fromBlock, toBlock uint64, hasCold bool, err error)
	IterateColdCallTraces(
		ctx context.Context,
		addr common.AccountID,
		fromBlock, toBlock uint64,
		roleFilter CallTraceRole,
		desc bool,
		cursorTxNum uint64,
		useCursor bool,
		fn func(CallTraceHit) (bool, error),
	) error
	FindColdContractCreation(ctx context.Context, addr common.AccountID) (CallTraceHit, bool, error)
}

const (
	callTraceBlockFormatVersion    = uint8(1)
	callTraceBlockFlagCompressed   = uint8(1 << 0)
	callTraceBlockCompressMinSize  = 256
	callTraceBlockMaxDecodedSize   = 64 << 20
	callTraceZstdWindowSize        = 256 << 10
	callTraceZstdMinEncoderWorkers = 2
	callTraceZstdMaxEncoderWorkers = 4
)

func callTraceZstdEncoderConcurrency(procs int) int {
	if procs <= 0 {
		return callTraceZstdMinEncoderWorkers
	}
	c := (procs + 1) / 2
	if c < callTraceZstdMinEncoderWorkers {
		return callTraceZstdMinEncoderWorkers
	}
	if c > callTraceZstdMaxEncoderWorkers {
		return callTraceZstdMaxEncoderWorkers
	}
	return c
}

var (
	callTraceZstdOnce sync.Once
	callTraceZstdEnc  *zstd.Encoder
	callTraceZstdDec  *zstd.Decoder
	callTraceZstdErr  error
)

func callTraceZstdCodecs() (*zstd.Encoder, *zstd.Decoder, error) {
	callTraceZstdOnce.Do(func() {
		callTraceZstdEnc, callTraceZstdErr = zstd.NewWriter(
			nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithWindowSize(callTraceZstdWindowSize),
			zstd.WithLowerEncoderMem(true),
			zstd.WithEncoderConcurrency(callTraceZstdEncoderConcurrency(runtime.GOMAXPROCS(0))),
		)
		if callTraceZstdErr != nil {
			return
		}
		callTraceZstdDec, callTraceZstdErr = zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(0),
			zstd.WithDecodeAllCapLimit(true),
			zstd.WithDecoderMaxMemory(callTraceBlockMaxDecodedSize),
		)
	})
	return callTraceZstdEnc, callTraceZstdDec, callTraceZstdErr
}

// NormalizeCallTraceBlockEntries sorts and deduplicates entries in-place by
// (Addr, TxIndex), OR-merging duplicate roles.
func NormalizeCallTraceBlockEntries(entries []CallTraceBlockEntry) []CallTraceBlockEntry {
	if len(entries) <= 1 {
		return entries
	}
	slices.SortFunc(entries, func(a, b CallTraceBlockEntry) int {
		if c := bytes.Compare(a.Addr[:], b.Addr[:]); c != 0 {
			return c
		}
		return cmp.Compare(a.TxIndex, b.TxIndex)
	})
	out := entries[:1]
	for i := 1; i < len(entries); i++ {
		last := &out[len(out)-1]
		if last.Addr == entries[i].Addr && last.TxIndex == entries[i].TxIndex {
			last.Role |= entries[i].Role
			continue
		}
		out = append(out, entries[i])
	}
	return out
}

// EncodeCallTraceBlock encodes a per-block call-trace record into a compact
// deterministic byte slice:
//
//	header: version(1B) || flags(1B) || txCount(uvarint) || precompileMask(8B BE)
//	body (optionally Zstd-compressed):
//	  uniqueAddrCount(uvarint)
//	  for each unique addr (strictly ascending 20B):
//	    addr(20B) || count(uvarint) || delta-uvarint(txIndex[0..count-1]) || role[0..count-1](count bytes)
func EncodeCallTraceBlock(rec *CallTraceBlockRecord) ([]byte, error) {
	return encodeCallTraceBlock(rec, false)
}

// EncodeNormalizedCallTraceBlock encodes a record whose Entries have already
// been normalized via NormalizeCallTraceBlockEntries, skipping the redundant
// sortedness scan while producing byte-identical output.
func EncodeNormalizedCallTraceBlock(rec *CallTraceBlockRecord) ([]byte, error) {
	return encodeCallTraceBlock(rec, true)
}

func encodeCallTraceBlock(rec *CallTraceBlockRecord, normalized bool) ([]byte, error) {
	if rec == nil {
		return nil, errors.New("rawdb: nil call-trace block record")
	}
	entries := rec.Entries
	if !normalized {
		// Ensure sorted & deduplicated without mutating caller slice unexpectedly.
		needSort := false
		for i := 1; i < len(entries); i++ {
			c := bytes.Compare(entries[i-1].Addr[:], entries[i].Addr[:])
			if c > 0 || (c == 0 && entries[i-1].TxIndex >= entries[i].TxIndex) {
				needSort = true
				break
			}
		}
		if needSort {
			entries = append([]CallTraceBlockEntry(nil), entries...)
			entries = NormalizeCallTraceBlockEntries(entries)
		}
	}

	// Count unique addresses first.
	uniqueAddrs := 0
	for i := 0; i < len(entries); {
		uniqueAddrs++
		j := i + 1
		for j < len(entries) && entries[j].Addr == entries[i].Addr {
			j++
		}
		i = j
	}

	raw := make([]byte, 0, 16+uniqueAddrs*24+len(entries)*3)
	raw = binary.AppendUvarint(raw, uint64(uniqueAddrs))
	for i := 0; i < len(entries); {
		j := i + 1
		for j < len(entries) && entries[j].Addr == entries[i].Addr {
			j++
		}
		raw = append(raw, entries[i].Addr[:]...)
		count := uint64(j - i)
		raw = binary.AppendUvarint(raw, count)
		var prevTx uint64
		for k := i; k < j; k++ {
			cur := uint64(entries[k].TxIndex)
			if k == i {
				raw = binary.AppendUvarint(raw, cur)
			} else {
				raw = binary.AppendUvarint(raw, cur-prevTx)
			}
			prevTx = cur
		}
		for k := i; k < j; k++ {
			raw = append(raw, byte(entries[k].Role))
		}
		i = j
	}

	flags := uint8(0)
	payload := raw
	if len(raw) >= callTraceBlockCompressMinSize && len(raw) <= callTraceBlockMaxDecodedSize {
		enc, _, err := callTraceZstdCodecs()
		if err != nil {
			return nil, err
		}
		comp := enc.EncodeAll(raw, make([]byte, 0, len(raw)/2))
		if len(comp) < len(raw) {
			flags |= callTraceBlockFlagCompressed
			payload = comp
		}
	}

	out := make([]byte, 0, 20+len(payload))
	out = append(out, callTraceBlockFormatVersion, flags)
	out = binary.AppendUvarint(out, uint64(rec.TxCount))
	var maskBuf [8]byte
	binary.BigEndian.PutUint64(maskBuf[:], rec.PrecompilePresenceMask)
	out = append(out, maskBuf[:]...)
	if flags&callTraceBlockFlagCompressed != 0 {
		out = binary.AppendUvarint(out, uint64(len(raw)))
	}
	out = append(out, payload...)
	return out, nil
}

const (
	callTraceDecodeBufPoolMaxCap = 1 << 20 // 1 MiB cap for pooled Zstd decode buffers
	callTraceTxIdxScratchMaxCap  = 65536   // 256 KiB cap for reusable txIndex scratch
)

var callTraceDecodeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 16<<10)
		return &b
	},
}

func putCallTraceDecodeBuf(bufPtr *[]byte, b []byte) {
	if bufPtr == nil || cap(b) > callTraceDecodeBufPoolMaxCap {
		return
	}
	*bufPtr = b[:0]
	callTraceDecodeBufPool.Put(bufPtr)
}

// CallTraceDecodeScratch holds reusable scratch buffers for zero-alloc
// CallTrace block validation and streaming visits. Not safe for concurrent use.
type CallTraceDecodeScratch struct {
	decodeBuf []byte
	txIdxBuf  []uint32
}

// Reset releases retained scratch backing arrays.
func (s *CallTraceDecodeScratch) Reset() {
	if s == nil {
		return
	}
	s.decodeBuf = nil
	s.txIdxBuf = nil
}

func (s *CallTraceDecodeScratch) trimOversized() {
	if s == nil {
		return
	}
	if cap(s.decodeBuf) > callTraceDecodeBufPoolMaxCap {
		s.decodeBuf = nil
	}
	if cap(s.txIdxBuf) > callTraceTxIdxScratchMaxCap {
		s.txIdxBuf = nil
	}
}

func parseCallTraceBlockHeader(blockNum uint64, data []byte) (flags uint8, txCount uint32, mask uint64, body []byte, err error) {
	if len(data) < 11 {
		return 0, 0, 0, nil, fmt.Errorf("rawdb: call-trace block %d truncated header (%d bytes)", blockNum, len(data))
	}
	if data[0] != callTraceBlockFormatVersion {
		return 0, 0, 0, nil, fmt.Errorf("rawdb: unsupported call-trace block format version %d", data[0])
	}
	flags = data[1]
	if flags&^callTraceBlockFlagCompressed != 0 {
		return 0, 0, 0, nil, fmt.Errorf("rawdb: unknown call-trace block flags 0x%x", flags)
	}
	txCountU64, n := binary.Uvarint(data[2:])
	if n <= 0 || txCountU64 > math.MaxUint32 {
		return 0, 0, 0, nil, fmt.Errorf("rawdb: invalid call-trace block %d txCount", blockNum)
	}
	off := 2 + n
	if len(data)-off < 8 {
		return 0, 0, 0, nil, fmt.Errorf("rawdb: call-trace block %d truncated precompile mask", blockNum)
	}
	mask = binary.BigEndian.Uint64(data[off : off+8])
	off += 8
	return flags, uint32(txCountU64), mask, data[off:], nil
}

func decompressCallTraceBlockBody(blockNum uint64, flags uint8, body []byte, scratch *CallTraceDecodeScratch) (decoded []byte, poolBuf *[]byte, err error) {
	if flags&callTraceBlockFlagCompressed == 0 {
		return body, nil, nil
	}
	rawLenU64, rn := binary.Uvarint(body)
	if rn <= 0 || rawLenU64 > callTraceBlockMaxDecodedSize {
		return nil, nil, fmt.Errorf("rawdb: invalid call-trace block %d compressed rawLen", blockNum)
	}
	body = body[rn:]
	_, dec, err := callTraceZstdCodecs()
	if err != nil {
		return nil, nil, err
	}
	rawLen := int(rawLenU64)
	if scratch != nil {
		// The returned slice keeps the body alive through validation. Drop
		// oversized scratch even if DecodeAll or the length check fails.
		defer scratch.trimOversized()
		if cap(scratch.decodeBuf) < rawLen {
			scratch.decodeBuf = make([]byte, 0, rawLen)
		}
		out, decErr := dec.DecodeAll(body, scratch.decodeBuf[:0:rawLen])
		if decErr != nil {
			return nil, nil, fmt.Errorf("rawdb: decompress call-trace block %d: %w", blockNum, decErr)
		}
		if cap(out) > cap(scratch.decodeBuf) {
			scratch.decodeBuf = out
		}
		if uint64(len(out)) != rawLenU64 {
			return nil, nil, fmt.Errorf("rawdb: call-trace block %d decoded size %d != %d", blockNum, len(out), rawLenU64)
		}
		return out, nil, nil
	}

	bufPtr := callTraceDecodeBufPool.Get().(*[]byte)
	dst := *bufPtr
	if cap(dst) < rawLen {
		dst = make([]byte, 0, rawLen)
	}
	out, decErr := dec.DecodeAll(body, dst[:0:rawLen])
	if decErr != nil {
		putCallTraceDecodeBuf(bufPtr, dst)
		return nil, nil, fmt.Errorf("rawdb: decompress call-trace block %d: %w", blockNum, decErr)
	}
	if uint64(len(out)) != rawLenU64 {
		putCallTraceDecodeBuf(bufPtr, out)
		return nil, nil, fmt.Errorf("rawdb: call-trace block %d decoded size %d != %d", blockNum, len(out), rawLenU64)
	}
	return out, bufPtr, nil
}

// validateCallTraceBlockBody verifies the complete decompressed body layout
// (address ordering, posting counts, overflow-safe txIndex deltas & bounds,
// role byte availability with no role-value whitelist, and zero trailing bytes)
// with zero heap allocations.
func validateCallTraceBlockBody(blockNum uint64, txCount uint32, body []byte) error {
	txCountU64 := uint64(txCount)
	uniqueAddrs, n := binary.Uvarint(body)
	if n <= 0 || uniqueAddrs > uint64(len(body)/20+1) {
		return fmt.Errorf("rawdb: invalid call-trace block %d uniqueAddrCount", blockNum)
	}
	pos := n
	var prevAddr common.AccountID
	for a := uint64(0); a < uniqueAddrs; a++ {
		if len(body)-pos < common.AccountIDLength {
			return fmt.Errorf("rawdb: call-trace block %d truncated address %d", blockNum, a)
		}
		var addr common.AccountID
		copy(addr[:], body[pos:pos+common.AccountIDLength])
		pos += common.AccountIDLength
		if a > 0 && bytes.Compare(prevAddr[:], addr[:]) >= 0 {
			return fmt.Errorf("rawdb: call-trace block %d addresses out of order", blockNum)
		}
		prevAddr = addr

		count, cn := binary.Uvarint(body[pos:])
		if cn <= 0 || count == 0 || count > uint64(len(body)-pos) {
			return fmt.Errorf("rawdb: call-trace block %d invalid posting count", blockNum)
		}
		pos += cn

		var prevTx uint64
		for k := uint64(0); k < count; k++ {
			delta, dn := binary.Uvarint(body[pos:])
			if dn <= 0 {
				return fmt.Errorf("rawdb: call-trace block %d truncated txIndex", blockNum)
			}
			pos += dn
			var cur uint64
			if k == 0 {
				cur = delta
			} else {
				if delta == 0 || delta > math.MaxUint32 || prevTx > math.MaxUint32-delta {
					return fmt.Errorf("rawdb: call-trace block %d invalid txIndex delta", blockNum)
				}
				cur = prevTx + delta
			}
			if cur > math.MaxUint32 || (txCountU64 > 0 && cur >= txCountU64) || (txCountU64 == 0 && cur > 0) {
				return fmt.Errorf("rawdb: call-trace block %d txIndex %d out of bounds (txCount=%d)", blockNum, cur, txCountU64)
			}
			prevTx = cur
		}
		if len(body)-pos < int(count) {
			return fmt.Errorf("rawdb: call-trace block %d truncated role bytes", blockNum)
		}
		pos += int(count)
	}
	if pos != len(body) {
		return fmt.Errorf("rawdb: call-trace block %d has %d trailing bytes", blockNum, len(body)-pos)
	}
	return nil
}

// VisitCallTraceBlock validates and optionally streams every (addr, txIndex, role)
// entry from a persisted call-trace-block-v1 payload using reusable scratch.
//
// Validation order guarantees zero callback side effects on malformed blocks:
//  1. Header fields (txCount, precompileMask) are parsed and checked via checkMeta (if non-nil).
//  2. The full decompressed body is structurally validated end-to-end (including trailing bytes).
//  3. Only after complete validation succeeds are onValidated (if non-nil) and onEntry (if non-nil) invoked.
func VisitCallTraceBlock(
	blockNum uint64,
	data []byte,
	scratch *CallTraceDecodeScratch,
	checkMeta func(txCount uint32, precompileMask uint64) error,
	onValidated func(txCount uint32, precompileMask uint64) error,
	onEntry func(addr common.AccountID, txIndex uint32, role CallTraceRole) error,
) (uint32, uint64, error) {
	flags, txCount, mask, rawBody, err := parseCallTraceBlockHeader(blockNum, data)
	if err != nil {
		return 0, 0, err
	}
	if checkMeta != nil {
		if err := checkMeta(txCount, mask); err != nil {
			return 0, 0, err
		}
	}
	body, poolBuf, err := decompressCallTraceBlockBody(blockNum, flags, rawBody, scratch)
	if err != nil {
		return 0, 0, err
	}
	if poolBuf != nil {
		defer putCallTraceDecodeBuf(poolBuf, body)
	}

	if err := validateCallTraceBlockBody(blockNum, txCount, body); err != nil {
		return 0, 0, err
	}
	if onValidated != nil {
		if err := onValidated(txCount, mask); err != nil {
			return 0, 0, err
		}
	}
	if onEntry == nil {
		return txCount, mask, nil
	}

	uniqueAddrs, n := binary.Uvarint(body)
	pos := n
	var txIdxBuf []uint32
	if scratch != nil {
		scratch.trimOversized()
		txIdxBuf = scratch.txIdxBuf
	}
	defer func() {
		if scratch != nil {
			if cap(txIdxBuf) > callTraceTxIdxScratchMaxCap {
				scratch.txIdxBuf = nil
			} else {
				scratch.txIdxBuf = txIdxBuf[:0]
			}
		}
	}()

	for a := uint64(0); a < uniqueAddrs; a++ {
		var addr common.AccountID
		copy(addr[:], body[pos:pos+common.AccountIDLength])
		pos += common.AccountIDLength

		count, cn := binary.Uvarint(body[pos:])
		pos += cn

		c := int(count)
		if cap(txIdxBuf) < c {
			txIdxBuf = make([]uint32, c)
		} else {
			txIdxBuf = txIdxBuf[:c]
		}
		var prevTx uint64
		for k := 0; k < c; k++ {
			delta, dn := binary.Uvarint(body[pos:])
			pos += dn
			if k == 0 {
				prevTx = delta
			} else {
				prevTx += delta
			}
			txIdxBuf[k] = uint32(prevTx)
		}
		roles := body[pos : pos+c]
		pos += c
		for k := 0; k < c; k++ {
			if err := onEntry(addr, txIdxBuf[k], CallTraceRole(roles[k])); err != nil {
				return 0, 0, err
			}
		}
	}
	return txCount, mask, nil
}

// DecodeCallTraceBlock decodes a persisted call-trace-block-v1 value.
func DecodeCallTraceBlock(blockNum uint64, data []byte) (*CallTraceBlockRecord, error) {
	flags, txCount, mask, rawBody, err := parseCallTraceBlockHeader(blockNum, data)
	if err != nil {
		return nil, err
	}
	body, poolBuf, err := decompressCallTraceBlockBody(blockNum, flags, rawBody, nil)
	if err != nil {
		return nil, err
	}
	if poolBuf != nil {
		defer putCallTraceDecodeBuf(poolBuf, body)
	}

	txCountU64 := uint64(txCount)
	uniqueAddrs, n := binary.Uvarint(body)
	if n <= 0 || uniqueAddrs > uint64(len(body)/20+1) {
		return nil, fmt.Errorf("rawdb: invalid call-trace block %d uniqueAddrCount", blockNum)
	}
	pos := n
	entries := make([]CallTraceBlockEntry, 0, int(uniqueAddrs))
	var prevAddr common.AccountID
	for a := uint64(0); a < uniqueAddrs; a++ {
		if len(body)-pos < common.AccountIDLength {
			return nil, fmt.Errorf("rawdb: call-trace block %d truncated address %d", blockNum, a)
		}
		var addr common.AccountID
		copy(addr[:], body[pos:pos+common.AccountIDLength])
		pos += common.AccountIDLength
		if a > 0 && bytes.Compare(prevAddr[:], addr[:]) >= 0 {
			return nil, fmt.Errorf("rawdb: call-trace block %d addresses out of order", blockNum)
		}
		prevAddr = addr

		count, cn := binary.Uvarint(body[pos:])
		if cn <= 0 || count == 0 || count > uint64(len(body)-pos) {
			return nil, fmt.Errorf("rawdb: call-trace block %d invalid posting count", blockNum)
		}
		pos += cn

		startIdx := len(entries)
		var prevTx uint64
		for k := uint64(0); k < count; k++ {
			delta, dn := binary.Uvarint(body[pos:])
			if dn <= 0 {
				return nil, fmt.Errorf("rawdb: call-trace block %d truncated txIndex", blockNum)
			}
			pos += dn
			var cur uint64
			if k == 0 {
				cur = delta
			} else {
				if delta == 0 || delta > math.MaxUint32 || prevTx > math.MaxUint32-delta {
					return nil, fmt.Errorf("rawdb: call-trace block %d invalid txIndex delta", blockNum)
				}
				cur = prevTx + delta
			}
			if cur > math.MaxUint32 || (txCountU64 > 0 && cur >= txCountU64) || (txCountU64 == 0 && cur > 0) {
				return nil, fmt.Errorf("rawdb: call-trace block %d txIndex %d out of bounds (txCount=%d)", blockNum, cur, txCountU64)
			}
			entries = append(entries, CallTraceBlockEntry{
				Addr:    addr,
				TxIndex: uint32(cur),
			})
			prevTx = cur
		}
		if len(body)-pos < int(count) {
			return nil, fmt.Errorf("rawdb: call-trace block %d truncated role bytes", blockNum)
		}
		for k := uint64(0); k < count; k++ {
			entries[startIdx+int(k)].Role = CallTraceRole(body[pos+int(k)])
		}
		pos += int(count)
	}
	if pos != len(body) {
		return nil, fmt.Errorf("rawdb: call-trace block %d has %d trailing bytes", blockNum, len(body)-pos)
	}
	return &CallTraceBlockRecord{
		BlockNum:               blockNum,
		TxCount:                txCount,
		PrecompilePresenceMask: mask,
		Entries:                entries,
	}, nil
}
