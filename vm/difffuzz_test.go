package vm

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// fuzzByteStream deterministically consumes entropy from a fuzz []byte seed.
type fuzzByteStream struct {
	data []byte
	pos  int
}

func newFuzzByteStream(seed []byte) *fuzzByteStream {
	if len(seed) == 0 {
		seed = []byte{0}
	}
	return &fuzzByteStream{data: seed}
}

func (s *fuzzByteStream) nextByte() byte {
	b := s.data[s.pos%len(s.data)]
	// Mix with step counter after wrapping so short seeds still diversify.
	mix := byte(s.pos / len(s.data))
	s.pos++
	return b ^ (mix * 0x9e)
}

func (s *fuzzByteStream) nextBool() bool {
	return (s.nextByte() & 1) != 0
}

func (s *fuzzByteStream) nextInt(n int) int {
	if n <= 1 {
		return 0
	}
	return int(s.nextByte()) % n
}

func (s *fuzzByteStream) nextUint16() uint16 {
	hi := uint16(s.nextByte())
	lo := uint16(s.nextByte())
	return (hi << 8) | lo
}

const (
	fuzzCallerHex = "41c000000000000000000000000000000000000000"
	fuzzParentHex = "41c100000000000000000000000000000000000000"
	fuzzChildHex  = "41c200000000000000000000000000000000000000"
	fuzzLeafHex   = "41c300000000000000000000000000000000000000"
	fuzzAuxHex    = "41c400000000000000000000000000000000000000"
	fuzzEmptyHex  = "41c500000000000000000000000000000000000000"
	fuzzDirty1Hex = "410000000000000000000000000000000000000001"
	fuzzDirty4Hex = "410000000000000000000000000000000000000004"
)

// appendPushBytes emits PUSH1..PUSH32 (or PUSH1 0 for empty).
func appendPushBytes(code []byte, raw []byte) []byte {
	if len(raw) == 0 {
		return append(code, byte(PUSH1), 0x00)
	}
	if len(raw) > 32 {
		raw = raw[len(raw)-32:]
	}
	op := byte(PUSH1) + byte(len(raw)-1)
	code = append(code, op)
	return append(code, raw...)
}

func appendPushUint64(code []byte, v uint64) []byte {
	if v == 0 {
		return append(code, byte(PUSH1), 0x00)
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	i := 0
	for i < 7 && buf[i] == 0 {
		i++
	}
	return appendPushBytes(code, buf[i:])
}

// appendTargetAddressPush pushes an address onto the TVM stack using one of 3
// consensus-critical encodings:
//   - mode 0: canonical 20-byte ABI word (high 96 bits zero; hits precompiles!)
//   - mode 1: 21-byte TRON word with 0x41 in byte 11 (dirty high 96 bits -> misses precompiles!)
//   - mode 2: full 32-byte word with non-zero garbage in bytes 0..10 (dirty upper limb -> misses precompiles!)
func appendTargetAddressPush(code []byte, tronAddrHex string, mode int, garbage byte) []byte {
	raw, _ := hex.DecodeString(tronAddrHex)
	switch mode % 3 {
	case 0:
		return appendPushBytes(code, raw[1:21]) // PUSH20
	case 1:
		return appendPushBytes(code, raw[:21]) // PUSH21 0x41...
	default:
		var word [32]byte
		if garbage == 0 {
			garbage = 0x80
		}
		word[3] = garbage
		copy(word[11:], raw[:21])
		return appendPushBytes(code, word[:]) // PUSH32 dirty upper limb
	}
}

// buildStructuredContractCode generates stack-balanced, loop-free TVM bytecode
// exercising storage (Proposal 99/102 & V0 colliding slots), precompile vs
// dirty-upper-limb CALLs, nested CALL/STATICCALL/DELEGATECALL/CALLCODE,
// CREATE/CREATE2 (with 0xEF prefix RETURN/REVERT), EXTCODEHASH, MSIZE 32B
// rounding, and 3 MB OUT_OF_MEMORY precedence.
func buildStructuredContractCode(
	bs *fuzzByteStream,
	peers []string,
	slots []tcommon.Hash,
	allowCalls bool,
	allowCancun bool,
	allowShanghai bool,
	allowOsaka bool,
	maxOps int,
) []byte {
	var code []byte
	// Seed 4 bytes in memory[0..4) so precompiles and child calls have non-trivial input.
	code = append(code, byte(PUSH4), bs.nextByte(), bs.nextByte(), bs.nextByte(), bs.nextByte(), byte(PUSH1), 0x00, byte(MSTORE))

	nOps := 2 + bs.nextInt(maxOps)
	for step := 0; step < nOps; step++ {
		choice := bs.nextInt(14)
		if !allowCalls && choice >= 6 && choice <= 10 {
			choice %= 6
		}
		switch choice {
		case 0:
			// SLOAD from candidate slot pool (includes legacy & V0 colliding slots), store in scratch mem.
			slot := slots[bs.nextInt(len(slots))]
			code = appendPushBytes(code, slot[:])
			code = append(code, byte(SLOAD), byte(PUSH1), 0x20, byte(MSTORE))
		case 1:
			// SSTORE to candidate slot pool: 35% zero (testing legacy delete / Proposal-102 zero shadowing), 65% non-zero.
			slot := slots[bs.nextInt(len(slots))]
			var val tcommon.Hash
			if bs.nextInt(20) >= 7 {
				val[30] = bs.nextByte()
				val[31] = bs.nextByte() | 1
			}
			code = appendPushBytes(code, val[:])
			code = appendPushBytes(code, slot[:])
			code = append(code, byte(SSTORE))
		case 2:
			// MSTORE8 at unaligned offset + MSIZE check (verifies 32-byte word rounding across all loops).
			off := uint64(bs.nextInt(193))
			code = appendPushUint64(code, uint64(bs.nextByte()|1))
			code = appendPushUint64(code, off)
			code = append(code, byte(MSTORE8), byte(MSIZE), byte(PUSH1), 0x40, byte(MSTORE))
		case 3:
			// EXTCODEHASH on empty-code contract, non-empty peer, or precompile/EOA address.
			target := peers[bs.nextInt(len(peers))]
			mode := bs.nextInt(3)
			code = appendTargetAddressPush(code, target, mode, bs.nextByte())
			code = append(code, byte(EXTCODEHASH), byte(PUSH1), 0x60, byte(MSTORE))
		case 4:
			// Cancun TSTORE/TLOAD/MCOPY or Shanghai PUSH0 or Osaka CLZ arithmetic mix.
			switch {
			case allowCancun && bs.nextBool():
				tKey := uint64(bs.nextInt(4))
				code = appendPushUint64(code, uint64(bs.nextUint16())+1)
				code = appendPushUint64(code, tKey)
				code = append(code, byte(TSTORE))
				code = appendPushUint64(code, tKey)
				code = append(code, byte(TLOAD), byte(PUSH1), 0x20, byte(MSTORE))
				code = append(code, byte(PUSH1), 0x13, byte(PUSH1), 0x20, byte(PUSH1), 0x80, byte(MCOPY))
			case allowOsaka && bs.nextBool():
				// Osaka CLZ (0x1e) + MSIZE
				code = appendPushUint64(code, uint64(bs.nextUint16()))
				code = append(code, byte(CLZ), byte(MSIZE), byte(ADD), byte(POP))
			case allowShanghai:
				code = append(code, byte(PUSH0), byte(POP))
			default:
				code = append(code, byte(CALLVALUE), byte(GAS), byte(ADD), byte(POP))
			}
		case 5:
			// LOG0 / LOG1 event emission (verifies log rollback on failed subframes).
			logSz := uint64(bs.nextInt(33))
			if bs.nextBool() {
				code = appendPushUint64(code, logSz)
				code = append(code, byte(PUSH1), 0x00, byte(LOG0))
			} else {
				code = appendPushUint64(code, uint64(bs.nextUint16()))
				code = appendPushUint64(code, logSz)
				code = append(code, byte(PUSH1), 0x00, byte(LOG1))
			}
		case 6, 7:
			// CALL / CALLCODE / DELEGATECALL / STATICCALL to peer contract OR precompile
			// using canonical PUSH20 vs PUSH21 0x41.. vs PUSH32 dirty upper limb!
			callOps := []OpCode{CALL, STATICCALL, DELEGATECALL, CALLCODE}
			op := callOps[bs.nextInt(len(callOps))]
			var targetHex string
			if bs.nextInt(3) == 0 {
				// Precompile target pool: 0x01 (ecRecover), 0x02 (sha256), 0x03 (ripemd160), 0x04 (identity), 0x0100 (p256)
				preTargets := []string{
					fuzzDirty1Hex,
					"410000000000000000000000000000000000000002",
					"410000000000000000000000000000000000000003",
					fuzzDirty4Hex,
					"410000000000000000000000000000000000000100",
				}
				targetHex = preTargets[bs.nextInt(len(preTargets))]
			} else {
				targetHex = peers[bs.nextInt(len(peers))]
			}
			addrMode := bs.nextInt(3)
			retSz := uint64(bs.nextInt(37)) // includes non-32B sizes like 4, 17, 33
			retOff := uint64(0x80 + bs.nextInt(32))
			inSz := uint64(bs.nextInt(36))
			gasFwd := uint64(5_000 + int(bs.nextUint16()))
			val := uint64(bs.nextInt(4)) // 0..3 SUN (tests endowment >=/< balance!)

			code = appendPushUint64(code, retSz)
			code = appendPushUint64(code, retOff)
			code = appendPushUint64(code, inSz)
			code = append(code, byte(PUSH1), 0x00) // inOff
			if op == CALL || op == CALLCODE {
				code = appendPushUint64(code, val)
			}
			code = appendTargetAddressPush(code, targetHex, addrMode, bs.nextByte())
			code = appendPushUint64(code, gasFwd)
			code = append(code, byte(op))
			// Persist call success flag + RETURNDATASIZE xor MSIZE in memory[0x20].
			code = append(code, byte(RETURNDATASIZE), byte(MSIZE), byte(ADD), byte(ADD), byte(PUSH1), 0x20, byte(MSTORE))
		case 8, 9:
			// Internal CREATE / CREATE2 with optional 0xEF prefix and RETURN vs REVERT constructor!
			isC2 := bs.nextBool()
			prefixes := []byte{0x00, 0x60, 0xee, 0xef}
			pfx := prefixes[bs.nextInt(len(prefixes))]
			endOp := byte(RETURN)
			if bs.nextBool() {
				endOp = byte(REVERT)
			}
			// 10-byte initcode stored at mem[0xc0..0xca):
			// PUSH1 pfx; PUSH1 0; MSTORE8; PUSH1 2; PUSH1 0; RETURN/REVERT
			var initWord [32]byte
			initLen := uint64(10)
			copy(initWord[:], []byte{0x60, pfx, 0x60, 0x00, 0x53, 0x60, 0x02, 0x60, 0x00, endOp})
			if bs.nextInt(6) == 0 {
				// Empty initcode corner case!
				initLen = 0
			}
			code = appendPushBytes(code, initWord[:])
			code = append(code, byte(PUSH1), 0xc0, byte(MSTORE))
			if isC2 {
				code = appendPushUint64(code, uint64(bs.nextInt(4))) // salt 0..3 (triggers collisions!)
			}
			code = appendPushUint64(code, initLen)
			code = append(code, byte(PUSH1), 0xc0)               // offset
			code = appendPushUint64(code, uint64(bs.nextInt(3))) // endowment 0..2
			if isC2 {
				code = append(code, byte(CREATE2))
			} else {
				code = append(code, byte(CREATE))
			}
			// Observe result & RETURNDATASIZE (tests pre-Osaka CREATE2 prior return-data preservation!).
			code = append(code, byte(RETURNDATASIZE), byte(XOR), byte(PUSH1), 0x40, byte(MSTORE))
		case 10:
			// Bounded 3 MB OUT_OF_MEMORY precedence probe (~1 in 8 chance when picked):
			// request 3 MB + 1 (0x300001) memory region on CALL/CREATE/MLOAD!
			if bs.nextInt(8) == 0 {
				switch bs.nextInt(3) {
				case 0:
					// MLOAD at 3 MB + 1 -> OutOfMemoryException
					code = append(code, byte(PUSH3), 0x30, 0x00, 0x01, byte(MLOAD), byte(POP))
				case 1:
					// CALL with inSize = 3 MB + 1 -> OutOfMemoryException before base gas check
					code = append(code,
						byte(PUSH1), 0x00, byte(PUSH1), 0x00,
						byte(PUSH3), 0x30, 0x00, 0x01, byte(PUSH1), 0x00,
						byte(PUSH1), 0x00, byte(PUSH1), 0x04, byte(PUSH1), 0x00,
						byte(CALL), byte(POP),
					)
				default:
					// CREATE with size = 3 MB + 1 -> OutOfMemoryException before 32000 base charge
					code = append(code,
						byte(PUSH3), 0x30, 0x00, 0x01, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
						byte(CREATE), byte(POP),
					)
				}
			}
		default:
			// Arithmetic / bitwise / context opcodes
			code = appendPushUint64(code, uint64(bs.nextUint16())+1)
			code = appendPushUint64(code, uint64(bs.nextByte())+1)
			arith := []OpCode{ADD, SUB, MUL, DIV, MOD, XOR, SHL, SHR}
			code = append(code, byte(arith[bs.nextInt(len(arith))]), byte(POP))
		}
	}

	// Terminal exit: RETURN 96 bytes [mem 0x20..0x80), STOP, REVERT, or INVALID.
	switch bs.nextInt(10) {
	case 0, 1:
		code = append(code, byte(PUSH1), 0x40, byte(PUSH1), 0x20, byte(REVERT))
	case 2:
		if bs.nextInt(3) == 0 {
			code = append(code, 0xfe) // INVALID
		} else {
			code = append(code, byte(STOP))
		}
	default:
		// Fold MSIZE into return payload so any MSIZE drift surfaces directly in HReturn.
		code = append(code, byte(MSIZE), byte(PUSH1), 0x00, byte(MSTORE))
		code = append(code, byte(PUSH1), 0x80, byte(PUSH1), 0x00, byte(RETURN))
	}
	return code
}

// buildMaxDepth64SelfRecursionCode builds a contract that recursively CALLs
// itself until TVM's maxCallDepth (64) refuses the 65th spawn and pushes 0,
// recording the observed maximum recursion depth into slot 0 and returning it.
func buildMaxDepth64SelfRecursionCode(selfAddr tcommon.Address, useStatic bool) []byte {
	// Read depth counter from CALLDATASIZE: each recursive hop forwards inSize = CALLDATASIZE + 1.
	// When CALL pushes 0 (at depth 64), return CALLDATASIZE (must equal 63 hops = 64 active frames!).
	op := byte(CALL)
	var code []byte
	code = append(code,
		byte(PUSH1), 0x20, // retSize = 32
		byte(PUSH1), 0x00, // retOff = 0
		byte(CALLDATASIZE), byte(PUSH1), 0x01, byte(ADD), // inSize = cds + 1
		byte(PUSH1), 0x00, // inOff = 0
	)
	if !useStatic {
		code = append(code, byte(PUSH1), 0x00) // value = 0
	} else {
		op = byte(STATICCALL)
	}
	code = append(code, byte(PUSH20))
	code = append(code, selfAddr[1:]...)
	code = append(code,
		byte(GAS), // forward all available gas
		op,        // pushes 1 if child ran, 0 when Depth == 64 refused child!
		byte(PUSH1), 0x24, byte(JUMPI),
		// Child refused at maxCallDepth=64 -> MSTORE(0, CALLDATASIZE) and RETURN(0, 32)
		byte(CALLDATASIZE), byte(PUSH1), 0x00, byte(MSTORE),
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
		byte(JUMPDEST), // pc = 0x24 (for STATICCALL adjust offset dynamically below!)
		byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
	)
	// Fix JUMPI target to the exact JUMPDEST index.
	for i := range code {
		if code[i] == byte(JUMPDEST) {
			for j := range code {
				if code[j] == byte(JUMPI) {
					code[j-1] = byte(i)
					break
				}
			}
			break
		}
	}
	return code
}

func buildFuzzedTVMScenario(t *testing.T, seed []byte) (*javaDaemonRequest, []tcommon.Hash) {
	t.Helper()
	bs := newFuzzByteStream(seed)

	// Storage mode selection:
	//   0: Pre-102 V0 legacy storage (exercises V0 physical collisions + java.util.HashMap commit order!)
	//   1: Pre-102 V1 legacy storage with optional StorageAliasCheck
	//   2: Proposal 99=0, 102=1 (mainnet/Nile live mode: SLOAD non-migration, SSTORE(k,0) legacy shadowing, EXTCODEHASH empty-code non-caching!)
	//   3: Proposal 99=1, 102=0 (eager read migration)
	storageMode := bs.nextInt(4)
	var (
		defaultVer        int32
		prop99, prop102   bool
		storageAliasCheck bool
	)
	switch storageMode {
	case 0:
		defaultVer = 0
		prop99, prop102 = false, false
		storageAliasCheck = bs.nextInt(4) == 0 // 75% allow V0 collision commit-order testing
	case 1:
		defaultVer = 1
		prop99, prop102 = false, false
		storageAliasCheck = bs.nextBool()
	case 2:
		defaultVer = int32(bs.nextInt(2))
		prop99, prop102 = false, true
		storageAliasCheck = bs.nextBool()
	default:
		defaultVer = 1
		prop99, prop102 = true, false
		storageAliasCheck = bs.nextBool()
	}

	dynamicEnergy := bs.nextBool()
	london := bs.nextBool()
	compatibility := bs.nextBool()
	solidity059 := bs.nextBool()
	istanbul := bs.nextBool()
	shanghai := bs.nextBool()
	cancun := bs.nextBool()
	osaka := bs.nextBool()
	selfdestructRestrict := bs.nextBool()
	higherLimitCPU := bs.nextBool()
	energyAdjustment := bs.nextBool()
	prop104 := bs.nextInt(4) == 0
	transferRoot := bs.nextInt(4) != 0

	slotA, slotB := findCollidingV0SlotsWithInvertedJavaBucketOrder()
	slotC := tcommon.Hash{0: 0x33, 31: 0xaa} // 3rd colliding V0 slot sharing low 16 bytes!
	slot0 := tcommon.Hash{31: 0x00}
	slot1 := tcommon.Hash{31: 0x01}
	slots := []tcommon.Hash{slot0, slot1, slotA, slotB, slotC}

	peers := []string{fuzzChildHex, fuzzLeafHex, fuzzAuxHex, fuzzEmptyHex}
	var parentCode, childCode, leafCode, auxCode []byte

	// 1-in-16 seeds specifically run deep maxCallDepth=64 self-recursion!
	if bs.nextInt(16) == 0 {
		parentAddr := mustDecodeTronAddrHex(t, fuzzParentHex)
		parentCode = buildMaxDepth64SelfRecursionCode(parentAddr, bs.nextBool())
		childCode = []byte{byte(STOP)}
		leafCode = []byte{byte(STOP)}
		auxCode = []byte{byte(STOP)}
	} else {
		parentCode = buildStructuredContractCode(bs, peers, slots, true, cancun, shanghai, osaka, 8)
		childCode = buildStructuredContractCode(bs, []string{fuzzLeafHex, fuzzAuxHex, fuzzEmptyHex}, slots, true, cancun, shanghai, osaka, 5)
		leafCode = buildStructuredContractCode(bs, []string{fuzzAuxHex, fuzzEmptyHex}, slots, false, cancun, shanghai, osaka, 4)
		auxCode = buildStructuredContractCode(bs, []string{fuzzEmptyHex}, slots, false, cancun, shanghai, osaka, 3)
	}

	energy := uint64(40_000 + int(bs.nextUint16())*5)
	if len(parentCode) < 64 && bs.nextInt(8) == 0 {
		// Low-energy regime to trigger OOE vs OOM ordering!
		energy = uint64(50 + bs.nextInt(500))
	}
	msgVal := int64(bs.nextInt(4))
	callerBal := int64(bs.nextInt(20))
	if transferRoot && callerBal < msgVal {
		callerBal = msgVal + int64(bs.nextInt(10))
	}

	factors := []int64{0, 1500, 5000, 10000, 23456, 34000}
	states := map[string][]int64{
		fuzzParentHex: {int64(1 + bs.nextInt(2)), int64(bs.nextInt(50)), factors[bs.nextInt(len(factors))]},
		fuzzChildHex:  {int64(1 + bs.nextInt(2)), int64(bs.nextInt(50)), factors[bs.nextInt(len(factors))]},
		fuzzLeafHex:   {1, 17, factors[bs.nextInt(len(factors))]},
		fuzzAuxHex:    {2, 0, factors[bs.nextInt(len(factors))]},
	}

	// Pre-seed legacy 32B storage rows on parent and child to test Proposal 102
	// non-migration on SLOAD, SSTORE(k, 0) zero shadowing, and V0 HashMap overwrites!
	phys := make(map[string]string)
	for _, hexAddr := range []string{fuzzParentHex, fuzzChildHex} {
		addr := mustDecodeTronAddrHex(t, hexAddr)
		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: defaultVer}
		for _, sl := range []tcommon.Hash{slot1, slotA} {
			if bs.nextBool() {
				legKey := state.LegacyStorageRowKey(addr, sl, meta)
				val := tcommon.Hash{30: bs.nextByte(), 31: bs.nextByte() | 1}
				phys[hex.EncodeToString(legKey[:])] = hex.EncodeToString(val[:])
			}
		}
	}

	slotHexes := make([]string, 0, len(slots))
	for _, sl := range slots {
		slotHexes = append(slotHexes, hex.EncodeToString(sl[:]))
	}

	watches := []string{
		fuzzCallerHex,
		fuzzParentHex,
		fuzzChildHex,
		fuzzLeafHex,
		fuzzAuxHex,
		fuzzEmptyHex,
		fuzzDirty1Hex,
		fuzzDirty4Hex,
	}

	req := &javaDaemonRequest{
		ID:                   "difffuzz",
		Caller:               fuzzCallerHex,
		Target:               fuzzParentHex,
		MessageValue:         msgVal,
		Energy:               energy,
		TransferRootValue:    transferRoot,
		Constantinople:       constantinopleOrDefault(bs),
		MultiSign:            true,
		Solidity059:          solidity059,
		Istanbul:             istanbul,
		London:               london,
		Compatibility:        compatibility,
		DynamicEnergy:        dynamicEnergy,
		EnergyAdjustment:     energyAdjustment,
		Shanghai:             shanghai,
		Cancun:               cancun,
		SelfdestructRestrict: selfdestructRestrict,
		Osaka:                osaka,
		HigherLimitCPU:       higherLimitCPU,
		Proposal99:           prop99,
		Proposal102:          prop102,
		Proposal104:          prop104,
		StorageAliasCheck:    storageAliasCheck,
		CurrentCycle:         2,
		Timestamp:            1_600_000_000_000,
		BlockNumber:          100,
		DefaultVersion:       defaultVer,
		NormalAccounts:       []string{fuzzCallerHex},
		Balances: map[string]int64{
			fuzzCallerHex: callerBal,
			fuzzParentHex: int64(bs.nextInt(15)),
			fuzzChildHex:  int64(bs.nextInt(10)),
			fuzzLeafHex:   int64(bs.nextInt(5)),
			fuzzAuxHex:    0,
			fuzzEmptyHex:  0, // Contract with empty code -> tests Proposal 102 EXTCODEHASH non-caching!
		},
		ContractVersions: map[string]int32{
			fuzzParentHex: defaultVer,
			fuzzChildHex:  defaultVer,
			fuzzLeafHex:   defaultVer,
			fuzzAuxHex:    defaultVer,
			fuzzEmptyHex:  defaultVer,
		},
		Code: map[string]string{
			fuzzParentHex: hex.EncodeToString(parentCode),
			fuzzChildHex:  hex.EncodeToString(childCode),
			fuzzLeafHex:   hex.EncodeToString(leafCode),
			fuzzAuxHex:    hex.EncodeToString(auxCode),
			// fuzzEmptyHex intentionally omitted from Code (empty bytecode) while having SmartContract metadata!
		},
		States:          states,
		PhysicalStorage: phys,
		WatchAddresses:  watches,
		WatchSlots: map[string][]string{
			fuzzParentHex: slotHexes,
			fuzzChildHex:  slotHexes,
			fuzzLeafHex:   slotHexes,
			fuzzAuxHex:    slotHexes,
		},
		DumpPhysical: true,
	}
	return req, slots
}

func constantinopleOrDefault(bs *fuzzByteStream) bool {
	// Keep Constantinople active 85% of the time so CREATE2/EXTCODEHASH/SHL/SHR
	// run regularly while still fuzzing pre-Constantinople invalid-opcode & transfer guards 15%.
	return bs.nextInt(20) >= 3
}

// verifyRevertedSubframeZeroStateLeakage wraps the fuzzed target inside a
// parent -> wrapper -> target call chain where wrapper unconditionally REVERTs
// after calling target, and parent catches the 0 and exits STOP. Asserts that:
//  1. All pre-seeded account balances, logical/physical storage, and ContractState
//     (cycle, usage, factor) of parent/child/leaf/aux/empty are 100% unchanged!
//  2. Zero logs survive when wrapper reverts!
//  3. Any internal transactions emitted inside wrapper are marked Rejected=true!
func verifyRevertedSubframeZeroStateLeakage(t *testing.T, baseReq *javaDaemonRequest) {
	t.Helper()
	const (
		routerHex  = "41d000000000000000000000000000000000000000"
		wrapperHex = "41d100000000000000000000000000000000000000"
	)
	parentAddr := mustDecodeTronAddrHex(t, fuzzParentHex)
	wrapperAddr := mustDecodeTronAddrHex(t, wrapperHex)

	// Wrapper: CALL(gas=baseReq.Energy, addr=parent, val=0, 0,0,0,0); POP; REVERT(0,0)
	var wrapperCode []byte
	wrapperCode = append(wrapperCode,
		byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(PUSH20),
	)
	wrapperCode = append(wrapperCode, parentAddr[1:]...)
	wrapperCode = appendPushUint64(wrapperCode, baseReq.Energy)
	wrapperCode = append(wrapperCode, byte(CALL), byte(POP), byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT))

	// Router: CALL(gas=baseReq.Energy+50000, addr=wrapper, val=0, 0,0,0,0); POP; STOP
	var routerCode []byte
	routerCode = append(routerCode,
		byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
		byte(PUSH1), 0x00,
		byte(PUSH20),
	)
	routerCode = append(routerCode, wrapperAddr[1:]...)
	routerCode = appendPushUint64(routerCode, baseReq.Energy+50_000)
	routerCode = append(routerCode, byte(CALL), byte(POP), byte(STOP))

	wrapReq := *baseReq
	wrapReq.Target = routerHex
	wrapReq.MessageValue = 0
	wrapReq.Energy = baseReq.Energy + 150_000
	wrapReq.TransferRootValue = true

	wrapReq.Balances = make(map[string]int64, len(baseReq.Balances)+2)
	for k, v := range baseReq.Balances {
		wrapReq.Balances[k] = v
	}
	wrapReq.Balances[routerHex] = 0
	wrapReq.Balances[wrapperHex] = 0

	wrapReq.ContractVersions = make(map[string]int32, len(baseReq.ContractVersions)+2)
	for k, v := range baseReq.ContractVersions {
		wrapReq.ContractVersions[k] = v
	}
	wrapReq.ContractVersions[routerHex] = baseReq.DefaultVersion
	wrapReq.ContractVersions[wrapperHex] = baseReq.DefaultVersion

	wrapReq.Code = make(map[string]string, len(baseReq.Code)+2)
	for k, v := range baseReq.Code {
		wrapReq.Code[k] = v
	}
	wrapReq.Code[routerHex] = hex.EncodeToString(routerCode)
	wrapReq.Code[wrapperHex] = hex.EncodeToString(wrapperCode)

	resp, execErr := executeGoDaemonRequest(t, &wrapReq, false)
	// Fatal VM errors (e.g., Proposal 102 OutOfTimeException storageAliasTimeout)
	// intentionally escape all frames and abort the router transaction too.
	if execErr != nil {
		if !errors.Is(execErr, ErrAlreadyTimeOut) && !errors.Is(execErr, ErrJVMStackOverflow) {
			t.Fatalf("unexpected router failure wrapping reverted child: %v", execErr)
		}
		return
	}
	if len(resp.Logs) != 0 {
		t.Fatalf("reverted wrapper leaked %d logs into parent: %+v", len(resp.Logs), resp.Logs)
	}
	for i, itx := range resp.Internal {
		if !itx.Rejected {
			t.Fatalf("internal tx[%d] under reverted wrapper not marked Rejected: %+v", i, itx)
		}
	}
	if resp.Nonce < 2 {
		t.Fatalf("expected Nonce >= 2 preserved across reverted wrapper, got %d", resp.Nonce)
	}
	// Every original account's balance, ContractState, and physical storage MUST match pre-state!
	for addrHex, origBal := range baseReq.Balances {
		if got := resp.Balances[addrHex]; got != origBal {
			t.Fatalf("reverted wrapper leaked balance mutation on %s: got=%d want=%d", addrHex, got, origBal)
		}
	}
	for addrHex, origState := range baseReq.States {
		gotState := resp.States[addrHex]
		if len(gotState) != 3 || gotState[0] != origState[0] || gotState[1] != origState[1] || gotState[2] != origState[2] {
			t.Fatalf("reverted wrapper leaked ContractState on %s: got=%v want=%v", addrHex, gotState, origState)
		}
	}
	if len(resp.PhysicalStorage) != len(baseReq.PhysicalStorage) {
		t.Fatalf("reverted wrapper leaked physical storage row count: got=%v want=%v", resp.PhysicalStorage, baseReq.PhysicalStorage)
	}
	for k, v := range baseReq.PhysicalStorage {
		if resp.PhysicalStorage[k] != v {
			t.Fatalf("reverted wrapper mutated physical storage[%s]: got=%s want=%s", k, resp.PhysicalStorage[k], v)
		}
	}
}

func FuzzTVMFrameAndStorageParity(f *testing.F) {
	// Deterministic seed corpus spanning all 6 required parity domains:
	//   - PUSH21 0x41.. vs PUSH20 precompile words,
	//   - Nested CALL/STATICCALL/DELEGATECALL/CALLCODE/CREATE/CREATE2 + London 0xEF + maxCallDepth=64,
	//   - Proposal 99=0, 102=1 storage migration & EXTCODEHASH empty-code non-caching,
	//   - Colliding V0 slots verifying java.util.HashMap commit order,
	//   - TIP-1327 dynamic energy per-op floor + failed child ContractState rollback,
	//   - MSIZE 32B rounding & 3 MB OUT_OF_MEMORY precedence.
	for i := 0; i < 32; i++ {
		seed := make([]byte, 24)
		for j := range seed {
			seed[j] = byte((i*37 + j*13 + 7) & 0xff)
		}
		seed[0] = byte(i)
		f.Add(seed)
	}
	f.Add([]byte{0xba, 0xac, 0xb9, 0xc6})

	f.Fuzz(func(t *testing.T, seed []byte) {
		liveJVM := acquireJavaOracleDaemon(t)
		req, _ := buildFuzzedTVMScenario(t, seed)

		// 1. Differential across Go interpreter loops: untraced (runBaseEnergy /
		//    runDynamicEnergy) vs traced (Tracer + Hooks).
		plainResp, plainErr := executeGoDaemonRequest(t, req, false)
		tracedResp, tracedErr := executeGoDaemonRequest(t, req, true)
		if (plainErr == nil) != (tracedErr == nil) {
			t.Fatalf("untraced vs traced error presence mismatch: plain=%v traced=%v", plainErr, tracedErr)
		}
		if diff := diffDaemonResponses(plainResp, tracedResp); diff != "" {
			t.Fatalf("untraced vs traced TVM parity mismatch: %s", diff)
		}

		// 2. MSIZE 32B word rounding invariant when root succeeded with 128B return frame.
		if plainErr == nil && len(plainResp.Return) == 256 {
			retBytes, _ := hex.DecodeString(plainResp.Return)
			observedMSize := binary.BigEndian.Uint64(retBytes[24:32])
			if observedMSize%32 != 0 {
				t.Fatalf("MSIZE not rounded to 32-byte word multiple: %d", observedMSize)
			}
		}

		// 3. Proposal 102 EXTCODEHASH empty-code non-caching invariant:
		//    fuzzEmptyHex has SmartContract metadata and empty bytecode; under
		//    Proposal102=true its persisted CodeHash must NEVER be populated!
		if req.Proposal102 {
			if ch := plainResp.CodeHashes[fuzzEmptyHex]; ch != "" {
				t.Fatalf("Proposal 102 cached empty-code EXTCODEHASH on %s: %s", fuzzEmptyHex, ch)
			}
		}

		// 4. Metamorphic reverted-subframe rollback & penalty/nonce conservation check
		//    (run on every 2nd seed to keep per-iteration fuzz throughput high).
		if len(seed) == 0 || (seed[0]&1) == 0 {
			verifyRevertedSubframeZeroStateLeakage(t, req)
		}

		// 5. Live persistent JVM differential check whenever JAVA_TRON_CLASSPATH
		//    or JAVA_TRON_JAR is set!
		if liveJVM != nil {
			javaResp, err := liveJVM.Execute(req)
			if err != nil {
				t.Fatalf("live JavaFrameOracle --stdio-daemon error: %v", err)
			}
			if diff := diffDaemonResponses(plainResp, javaResp); diff != "" {
				t.Fatalf("go-tron TVM vs live java-tron VM mismatch (seed=%x, exc=%q, rev=%v, intLen=%d): %s", seed, plainResp.Exception, plainResp.Reverted, len(plainResp.Internal), diff)
			}
		}
	})
}

// TestDiffFuzz_Proposal102AndTopLevelVsInternalEFCreate explicitly exercises
// deterministic boundary invariants complementing FuzzTVMFrameAndStorageParity:
//   - Proposal 99=0, 102=1: SLOAD non-migration, SSTORE(k, 0) legacy zero-shadowing,
//     EXTCODEHASH empty-code non-caching vs [STOP] caching;
//   - London 0xEF REVERT: internal CREATE/CREATE2 converts REVERT(0xEF..) to
//     InvalidCode (0 energy refund, empty return data) pre-Proposal-104, whereas
//     top-level CreateAt preserves ordinary REVERT with revert payload & refund!
func TestDiffFuzz_Proposal102AndTopLevelVsInternalEFCreate(t *testing.T) {
	t.Run("proposal_102_sload_non_migration_and_sstore_zero_shadowing", func(t *testing.T) {
		parentAddr := mustDecodeTronAddrHex(t, fuzzParentHex)
		meta := &contractpb.SmartContract{ContractAddress: parentAddr.Bytes(), Version: 1}
		slotRead := tcommon.Hash{31: 0x11}
		slotZeroWrite := tcommon.Hash{31: 0x22}
		legReadKey := state.LegacyStorageRowKey(parentAddr, slotRead, meta)
		legZeroKey := state.LegacyStorageRowKey(parentAddr, slotZeroWrite, meta)
		optReadKey := state.OptimizedStorageRowKey(parentAddr, slotRead, meta)
		optZeroKey := state.OptimizedStorageRowKey(parentAddr, slotZeroWrite, meta)

		// SLOAD(slotRead); POP; SSTORE(slotZeroWrite, 0); EXTCODEHASH(fuzzEmptyHex); POP; STOP
		emptyAddr := mustDecodeTronAddrHex(t, fuzzEmptyHex)
		var code []byte
		code = appendPushBytes(code, slotRead[:])
		code = append(code, byte(SLOAD), byte(POP))
		code = append(code, byte(PUSH1), 0x00)
		code = appendPushBytes(code, slotZeroWrite[:])
		code = append(code, byte(SSTORE))
		code = append(code, byte(PUSH20))
		code = append(code, emptyAddr[1:]...)
		code = append(code, byte(EXTCODEHASH), byte(POP), byte(STOP))

		req := &javaDaemonRequest{
			ID:                "prop102_shadow_and_extcodehash",
			Caller:            fuzzCallerHex,
			Target:            fuzzParentHex,
			Energy:            200_000,
			TransferRootValue: true,
			Constantinople:    true,
			MultiSign:         true,
			Proposal99:        false,
			Proposal102:       true,
			StorageAliasCheck: true,
			DefaultVersion:    1,
			NormalAccounts:    []string{fuzzCallerHex},
			Balances: map[string]int64{
				fuzzCallerHex: 0,
				fuzzParentHex: 0,
				fuzzEmptyHex:  0,
			},
			ContractVersions: map[string]int32{
				fuzzParentHex: 1,
				fuzzEmptyHex:  1,
			},
			Code: map[string]string{
				fuzzParentHex: hex.EncodeToString(code),
			},
			PhysicalStorage: map[string]string{
				hex.EncodeToString(legReadKey[:]): hex.EncodeToString(tcommon.Hash{31: 0x55}.Bytes()),
				hex.EncodeToString(legZeroKey[:]): hex.EncodeToString(tcommon.Hash{31: 0x66}.Bytes()),
			},
			WatchAddresses: []string{fuzzParentHex, fuzzEmptyHex},
			WatchSlots: map[string][]string{
				fuzzParentHex: {hex.EncodeToString(slotRead[:]), hex.EncodeToString(slotZeroWrite[:])},
			},
			DumpPhysical: true,
		}

		goResp, err := executeGoDaemonRequest(t, req, false)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		// 1) slotRead was only SLOADed: 32B legacy row MUST remain, 48B optimized row MUST NOT exist!
		if goResp.PhysicalStorage[hex.EncodeToString(legReadKey[:])] == "" {
			t.Fatal("Proposal 102 SLOAD wrongly deleted 32B legacy row")
		}
		if _, migrated := goResp.PhysicalStorage[hex.EncodeToString(optReadKey)]; migrated {
			t.Fatal("Proposal 102 SLOAD wrongly created 48B optimized row")
		}
		// 2) slotZeroWrite had SSTORE(k, 0): 32B legacy row deleted, 48B zero row written, logical read == 0!
		if _, stillLegacy := goResp.PhysicalStorage[hex.EncodeToString(legZeroKey[:])]; stillLegacy {
			t.Fatal("Proposal 102 SSTORE(k,0) failed to delete 32B legacy row")
		}
		if goResp.PhysicalStorage[hex.EncodeToString(optZeroKey)] != hex.EncodeToString(make([]byte, 32)) {
			t.Fatalf("Proposal 102 SSTORE(k,0) missing 48B zero shadow row: %v", goResp.PhysicalStorage)
		}
		if goResp.LogicalStorage[fuzzParentHex][hex.EncodeToString(slotZeroWrite[:])] != hex.EncodeToString(make([]byte, 32)) {
			t.Fatal("Proposal 102 SSTORE(k,0) failed to shadow legacy non-zero value")
		}
		// 3) Empty-code contract EXTCODEHASH must NOT cache CodeHash!
		if goResp.CodeHashes[fuzzEmptyHex] != "" {
			t.Fatalf("Proposal 102 cached empty-code hash: %s", goResp.CodeHashes[fuzzEmptyHex])
		}

		if liveJVM := acquireJavaOracleDaemon(t); liveJVM != nil {
			javaResp, err := liveJVM.Execute(req)
			if err != nil {
				t.Fatalf("live JVM err: %v", err)
			}
			if diff := diffDaemonResponses(goResp, javaResp); diff != "" {
				t.Fatalf("Proposal 102 Go vs Java mismatch: %s", diff)
			}
		}
	})

	t.Run("london_ef_revert_internal_invalidcode_vs_toplevel_revert", func(t *testing.T) {
		// Constructor: MSTORE8(0, 0xEF); REVERT(0, 1) -> returns [0xEF] via REVERT.
		initEFRevert := []byte{0x60, 0xef, 0x60, 0x00, 0x53, 0x60, 0x01, 0x60, 0x00, 0xfd}
		cfg := TVMConfig{Constantinople: true, London: true, MultiSign: true, Compatibility: true}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0xe1}
		topAddr := tcommon.Address{0x41, 0xe2}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)

		// Top-level CreateAt MUST preserve ErrExecutionReverted, return [0xef], and refund unused energy!
		retTop, _, leftTop, errTop := tvm.CreateAt(caller, topAddr, initEFRevert, 100_000, 0)
		if !errors.Is(errTop, ErrExecutionReverted) || !bytes.Equal(retTop, []byte{0xef}) || leftTop == 0 {
			t.Fatalf("top-level CreateAt REVERT(0xEF) = (ret=%x, left=%d, err=%v), want ([ef], >0, ErrExecutionReverted)", retTop, leftTop, errTop)
		}

		// Internal Create MUST convert REVERT(0xEF) into ErrInvalidCode, burn all forwarded energy (left=0), and hide ret!
		tvm.Depth = 1
		retInt, _, leftInt, errInt := tvm.Create(caller, initEFRevert, 100_000, 0)
		if !errors.Is(errInt, ErrInvalidCode) || len(retInt) != 0 || leftInt != 0 {
			t.Fatalf("internal Create REVERT(0xEF) = (ret=%x, left=%d, err=%v), want ([], 0, ErrInvalidCode)", retInt, leftInt, errInt)
		}
	})
}

// TestDiffFuzz_SeedBAACB9C6_NestedOutOfTimeNonceRollback is the regression test
// for fuzz seed baacb9c6: when a nested child frame increments Program.nonce
// twice and then throws an escaping OutOfTimeException (Proposal 102
// storageAliasTimeout), java-tron (Program.java:992, 1229) unwinds past
// `this.nonce = program.nonce;` leaving rootProgram.getNonce() == 1 (not 3).
func TestDiffFuzz_SeedBAACB9C6_NestedOutOfTimeNonceRollback(t *testing.T) {
	seed := []byte{0xba, 0xac, 0xb9, 0xc6}
	req, _ := buildFuzzedTVMScenario(t, seed)

	plainResp, plainErr := executeGoDaemonRequest(t, req, false)
	tracedResp, tracedErr := executeGoDaemonRequest(t, req, true)
	if (plainErr == nil) != (tracedErr == nil) {
		t.Fatalf("untraced vs traced error mismatch: plain=%v traced=%v", plainErr, tracedErr)
	}
	if diff := diffDaemonResponses(plainResp, tracedResp); diff != "" {
		t.Fatalf("untraced vs traced mismatch on seed baacb9c6: %s", diff)
	}
	if plainResp.Exception != "OutOfTimeException" {
		t.Fatalf("seed baacb9c6 exception = %q, want OutOfTimeException", plainResp.Exception)
	}
	if plainResp.Nonce != 1 {
		t.Fatalf("seed baacb9c6 root nonce = %d, want 1 (nested child OutOfTimeException must restore parent nonce)", plainResp.Nonce)
	}
	if len(plainResp.Internal) != 1 {
		t.Fatalf("seed baacb9c6 internal tx count = %d, want 1", len(plainResp.Internal))
	}

	if liveJVM := acquireJavaOracleDaemon(t); liveJVM != nil {
		javaResp, err := liveJVM.Execute(req)
		if err != nil {
			t.Fatalf("live JavaFrameOracle --stdio-daemon error: %v", err)
		}
		if diff := diffDaemonResponses(plainResp, javaResp); diff != "" {
			t.Fatalf("seed baacb9c6 Go vs live java-tron mismatch: %s", diff)
		}
	}
}
