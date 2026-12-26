package vm

import (
	"math"
	"math/bits"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// --- Arithmetic ---

func opAdd(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	y.Add(&x, y)
	return nil, nil
}

func opMul(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	y.Mul(&x, y)
	return nil, nil
}

func opSub(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	y.Sub(&x, y)
	return nil, nil
}

func opDiv(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if y.IsZero() {
		y.Clear()
	} else {
		y.Div(&x, y)
	}
	return nil, nil
}

func opSdiv(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if y.IsZero() {
		y.Clear()
	} else {
		y.SDiv(&x, y)
	}
	return nil, nil
}

func opMod(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if y.IsZero() {
		y.Clear()
	} else {
		y.Mod(&x, y)
	}
	return nil, nil
}

func opSmod(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if y.IsZero() {
		y.Clear()
	} else {
		y.SMod(&x, y)
	}
	return nil, nil
}

func opAddmod(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y, z := stack.pop(), stack.pop(), stack.peek()
	if z.IsZero() {
		z.Clear()
	} else {
		z.AddMod(&x, &y, z)
	}
	return nil, nil
}

func opMulmod(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y, z := stack.pop(), stack.pop(), stack.peek()
	if z.IsZero() {
		z.Clear()
	} else {
		z.MulMod(&x, &y, z)
	}
	return nil, nil
}

func opExp(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	base, exponent := stack.pop(), stack.peek()
	byteLen := uint64(exponent.ByteLen())
	cost := EnergyExp + EnergyExpByte*byteLen
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(EXP); err != nil {
		return nil, err
	}
	exponent.Exp(&base, exponent)
	return nil, nil
}

func opSignExtend(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	back, num := stack.pop(), stack.peek()
	num.ExtendSign(num, &back)
	return nil, nil
}

// --- Comparison ---

func opLt(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if x.Lt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return nil, nil
}

func opGt(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if x.Gt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return nil, nil
}

func opSlt(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if x.Slt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return nil, nil
}

func opSgt(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if x.Sgt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return nil, nil
}

func opEq(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	if x.Eq(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return nil, nil
}

func opIszero(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x := stack.peek()
	if x.IsZero() {
		x.SetOne()
	} else {
		x.Clear()
	}
	return nil, nil
}

// --- Bitwise ---

func opAnd(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	y.And(&x, y)
	return nil, nil
}

func opOr(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	y.Or(&x, y)
	return nil, nil
}

func opXor(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x, y := stack.pop(), stack.peek()
	y.Xor(&x, y)
	return nil, nil
}

func opNot(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x := stack.peek()
	x.Not(x)
	return nil, nil
}

func opByte(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	th, val := stack.pop(), stack.peek()
	if th.LtUint64(32) {
		b := val.Bytes32()
		val.Clear()
		val.SetUint64(uint64(b[th.Uint64()]))
	} else {
		val.Clear()
	}
	return nil, nil
}

func opSHL(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	shift, value := stack.pop(), stack.peek()
	if shift.LtUint64(256) {
		value.Lsh(value, uint(shift.Uint64()))
	} else {
		value.Clear()
	}
	return nil, nil
}

func opSHR(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	shift, value := stack.pop(), stack.peek()
	if shift.LtUint64(256) {
		value.Rsh(value, uint(shift.Uint64()))
	} else {
		value.Clear()
	}
	return nil, nil
}

func opSAR(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	shift, value := stack.pop(), stack.peek()
	if shift.GtUint64(255) {
		if value.Sign() >= 0 {
			value.Clear()
		} else {
			value.SetAllOne()
		}
	} else {
		value.SRsh(value, uint(shift.Uint64()))
	}
	return nil, nil
}

func opClz(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	word := stack.pop()
	data := word.Bytes32()
	count := 0
	for _, b := range data {
		if b == 0 {
			count += 8
			continue
		}
		count += bits.LeadingZeros8(b)
		break
	}
	stack.push(uint256.NewInt(uint64(count)))
	return nil, nil
}

// --- SHA3 ---

func opSHA3(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	offset, size := stack.pop(), stack.peek()
	off, sz, memCost, err := checkedMemoryExpansionCostWords(memory, &offset, size, SHA3)
	if err != nil {
		return nil, err
	}
	words := toWordSize(sz)
	hi, wordCost := bits.Mul64(EnergySHA3Word, words)
	if hi != 0 {
		return nil, ErrOutOfEnergy
	}
	baseCost, carry1 := bits.Add64(EnergySHA3, wordCost, 0)
	totalCost, carry2 := bits.Add64(baseCost, memCost, 0)
	if carry1 != 0 || carry2 != 0 {
		return nil, ErrOutOfEnergy
	}
	// Charge memory expansion + SHA3 base + word cost in a single useEnergy call
	// BEFORE resizing memory (matching opLog/opExtCodeCopy and java-tron VM.play)
	// so OOE error fields, single-floor dynamic energy penalty, and rawEnergyUsage
	// match java-tron bit-for-bit.
	if !interpreter.useEnergy(contract, totalCost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(SHA3); err != nil {
		return nil, err
	}
	resizeMemory(memory, off, sz)
	// SHA3 is read-only: hash the expanded memory directly instead of copying
	// the whole range into a temporary allocation first.
	var hash tcommon.Hash
	if interpreter.tvm != nil {
		hash = interpreter.tvm.keccakState().sum(memory.getPtr(int64(off), int64(sz)))
	} else {
		hash = keccak256(memory.getPtr(int64(off), int64(sz)))
	}
	size.SetBytes(hash[:])
	return nil, nil
}

// --- Environment ---

func opAddress(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := addressToUint256WithMode(contract.Address, interpreter.tvmConfig.MultiSign)
	stack.push(&v)
	return nil, nil
}

func opBalance(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	addr := stack.peek()
	address := uint256ToAddress(addr)
	balance := interpreter.tvm.StateDB.GetBalance(address)
	addr.SetUint64(uint64(balance))
	return nil, nil
}

func opOrigin(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := addressToUint256WithMode(interpreter.tvm.Origin, interpreter.tvmConfig.MultiSign)
	stack.push(&v)
	return nil, nil
}

func opCaller(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := addressToUint256(contract.Caller)
	stack.push(&v)
	return nil, nil
}

func opCallValue(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := uint256.NewInt(uint64(contract.Value))
	stack.push(v)
	return nil, nil
}

func opCallDataLoad(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	x := stack.peek()
	var data [32]byte
	input := contract.Input
	// java ProgramInvokeImpl.getDataValue reads the index through the FULL 256-bit
	// value() and returns a zero word when it exceeds MAX_MSG_DATA (Integer.MAX_VALUE)
	// or the truncated index is past the calldata. A raw .Uint64() truncation would
	// read real bytes for a word like 2^64+k; require the full word to fit and be
	// in range (len(input) is always far below 2^31, so this matches java exactly).
	if x.IsUint64() {
		if offset := x.Uint64(); offset < uint64(len(input)) {
			copy(data[:], input[offset:])
		}
	}
	x.SetBytes(data[:])
	return nil, nil
}

func opCallDataSize(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := uint256.NewInt(uint64(len(contract.Input)))
	stack.push(v)
	return nil, nil
}

func opCallDataCopy(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	memOffset, dataOffset, length := stack.pop(), stack.pop(), stack.pop()
	off, size, memCost, err := checkedMemoryExpansionCostWords(memory, &memOffset, &length, CALLDATACOPY)
	if err != nil {
		return nil, err
	}
	words := toWordSize(size)
	// java-tron `EnergyCost.getCallDataCopyCost` charges only memDelta + copy
	// energy — there is no per-op base tier. Mirror that exactly.
	cost := EnergyCopy*words + memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(CALLDATACOPY); err != nil {
		return nil, err
	}
	resizeMemory(memory, off, size)
	memory.setPadded(off, size, contract.Input, javaCopySourceOffset(&dataOffset))
	return nil, nil
}

func opCodeSize(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := uint256.NewInt(uint64(len(contract.Code)))
	stack.push(v)
	return nil, nil
}

func opCodeCopy(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	memOffset, codeOffset, length := stack.pop(), stack.pop(), stack.pop()
	off, size, memCost, err := checkedMemoryExpansionCostWords(memory, &memOffset, &length, CODECOPY)
	if err != nil {
		return nil, err
	}
	words := toWordSize(size)
	// java-tron `EnergyCost.getCodeCopyCost` charges only memDelta + copy
	// energy — no per-op base tier. Mirror that exactly.
	cost := EnergyCopy*words + memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(CODECOPY); err != nil {
		return nil, err
	}
	resizeMemory(memory, off, size)
	memory.setPadded(off, size, contract.Code, javaCopySourceOffset(&codeOffset))
	return nil, nil
}

func opExtCodeSize(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	addr := stack.peek()
	address := uint256ToAddress(addr)
	size := interpreter.tvm.StateDB.GetCodeSize(address)
	addr.SetUint64(uint64(size))
	return nil, nil
}

func opExtCodeCopy(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	a, memOffset, codeOffset, length := stack.pop(), stack.pop(), stack.pop(), stack.pop()
	address := uint256ToAddress(&a)
	off, size, memCost, err := checkedMemoryExpansionCostWords(memory, &memOffset, &length, EXTCODECOPY)
	if err != nil {
		return nil, err
	}
	words := toWordSize(size)
	cost := EnergyExtCodeCopy + EnergyCopy*words + memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(EXTCODECOPY); err != nil {
		return nil, err
	}
	resizeMemory(memory, off, size)
	code, _ := interpreter.tvm.StateDB.GetCodeAndHashReadOnly(address)
	memory.setPadded(off, size, code, javaCopySourceOffset(&codeOffset))
	return nil, nil
}

func opReturnDataSize(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := uint256.NewInt(uint64(len(interpreter.returnData)))
	stack.push(v)
	return nil, nil
}

func opReturnDataCopy(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	memOffset, dataOffset, length := stack.pop(), stack.pop(), stack.pop()
	off, size, memCost, err := checkedMemoryExpansionCostWords(memory, &memOffset, &length, RETURNDATACOPY)
	if err != nil {
		return nil, err
	}
	// java-tron VM.play charges EnergyCost.getReturnDataCopyCost (memDelta +
	// copy energy) BEFORE OperationActions.RETURNDATACOPY checks returnData
	// bounds. Charging first ensures insufficient energy with an out-of-bounds
	// slice reports OUT_OF_ENERGY rather than UNKNOWN.
	words := toWordSize(size)
	cost := EnergyCopy*words + memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(RETURNDATACOPY); err != nil {
		return nil, err
	}
	if !dataOffset.IsUint64() {
		return nil, ErrReturnDataOutOfBounds
	}
	dataStart := dataOffset.Uint64()
	returnDataSize := uint64(len(interpreter.returnData))
	if dataStart > returnDataSize || size > returnDataSize-dataStart {
		return nil, ErrReturnDataOutOfBounds
	}
	end := dataStart + size
	resizeMemory(memory, off, size)
	memory.set(off, size, interpreter.returnData[dataStart:end])
	return nil, nil
}

func opExtCodeHash(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	addr := stack.peek()
	address := uint256ToAddress(addr)
	if !interpreter.tvm.StateDB.Exist(address) {
		addr.Clear()
	} else {
		hash, err := interpreter.tvm.extCodeHashChecked(address)
		if err != nil {
			return nil, err
		}
		addr.SetBytes(hash.Bytes())
	}
	return nil, nil
}

func opGasPrice(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	price := uint64(0)
	if interpreter.tvmConfig.Compatibility && interpreter.tvm.DynProps != nil && contract.Version == 1 {
		price = uint64(interpreter.tvm.DynProps.EnergyFee())
	}
	stack.push(uint256.NewInt(price))
	return nil, nil
}

// --- Block Information ---

const (
	blockHashHistoryWindow = uint64(256)
	javaMaxInt             = uint64(1<<31 - 1)
)

type blockHashByNumberReader interface {
	BlockHashByNumber(number uint64) (tcommon.Hash, bool)
}

// BlockHashByNumberStrict resolves a historical block hash through the same
// strict reader / ancient fallback precedence used by TVM BLOCKHASH.
func BlockHashByNumberStrict(db KVReadWriter, number uint64) (tcommon.Hash, bool, error) {
	return tvmBlockHashByNumber(db, number)
}

func tvmBlockHashByNumber(db KVReadWriter, number uint64) (tcommon.Hash, bool, error) {
	if db == nil {
		return tcommon.Hash{}, false, nil
	}
	if reader, ok := db.(rawdb.BlockHashReaderStrict); ok {
		return reader.BlockHashByNumberStrict(number)
	}
	if hash, found, err := rawdb.ReadBlockHashByNumberStrict(db, number); err != nil || found {
		return hash, found, err
	}
	if reader, ok := db.(blockHashByNumberReader); ok {
		hash, found := reader.BlockHashByNumber(number)
		return hash, found, nil
	}
	return tcommon.Hash{}, false, nil
}

func opBlockHash(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	num := stack.peek()
	index := javaMaxInt
	if num.IsUint64() && !num.GtUint64(javaMaxInt) {
		index = num.Uint64()
	}

	current := interpreter.tvm.BlockNumber
	lower := uint64(0)
	if current > blockHashHistoryWindow {
		lower = current - blockHashHistoryWindow
	}
	if interpreter.tvm.DB == nil && (interpreter.tvmConfig.TraceBlockOverrides == nil || len(interpreter.tvmConfig.TraceBlockOverrides.BlockHashes) == 0) {
		num.Clear()
		return nil, nil
	}
	if index >= current || index < lower {
		num.Clear()
		return nil, nil
	}
	if ov := interpreter.tvmConfig.TraceBlockOverrides; ov != nil && len(ov.BlockHashes) > 0 {
		if hash, ok := ov.BlockHashes[index]; ok {
			num.SetBytes(hash.Bytes())
			return nil, nil
		}
	}
	if interpreter.tvm.DB == nil {
		num.Clear()
		return nil, nil
	}
	// The 256-block lookback window reaches past the freezer line. Production
	// paths hand the VM a store implementing BlockHashByNumber whose lookup
	// falls through to ancient; bare test stores still resolve via the hot
	// canonical block-hash helper.
	hash, found, err := tvmBlockHashByNumber(interpreter.tvm.DB, index)
	if err != nil {
		return nil, err
	}
	if found {
		num.SetBytes(hash.Bytes())
		return nil, nil
	}
	num.Clear()
	return nil, nil
}

func opCoinbase(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	var v uint256.Int
	v.SetBytes(interpreter.tvm.Coinbase[:])
	stack.push(&v)
	return nil, nil
}

func opTimestamp(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := uint256.NewInt(uint64(interpreter.tvm.Timestamp / 1000))
	stack.push(v)
	return nil, nil
}

func opNumber(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	v := uint256.NewInt(interpreter.tvm.BlockNumber)
	stack.push(v)
	return nil, nil
}

func opDifficulty(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	if ov := interpreter.tvmConfig.TraceBlockOverrides; ov != nil && ov.Difficulty != nil {
		var v uint256.Int
		v.SetBytes(ov.Difficulty.Bytes())
		stack.push(&v)
		return nil, nil
	}
	stack.push(uint256.NewInt(0))
	return nil, nil
}

func opGasLimit(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	if ov := interpreter.tvmConfig.TraceBlockOverrides; ov != nil && ov.GasLimit != nil {
		stack.push(uint256.NewInt(*ov.GasLimit))
		return nil, nil
	}
	// java-tron OperationActions.gasLimitAction pushes DataWord.ZERO(): TRON has
	// no block gas limit, so GASLIMIT is always 0. Pushing the energy limit (a
	// non-zero value) diverged any contract that mixes GASLIMIT into derived
	// randomness (Nile 23,269,068: a GASLIMIT-seeded RNG flipped a branch, so
	// gtron SUCCEEDED where java REVERTed).
	stack.push(uint256.NewInt(0))
	return nil, nil
}

func opChainID(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	// Mirrors java Program.getChainId (actuator/.../vm/program/Program.java):
	//   chainId = getBlockByNum(0).getBlockId().getBytes();   // full 32 bytes
	//   if (allowTvmCompatibleEvm() || allowOptimizedReturnValueOfChainId())
	//       chainId = Arrays.copyOfRange(chainId, len-4, len); // low 4 bytes
	// So the value is ALWAYS derived from the genesis block hash, never from a
	// numeric chain id. Post-fork (either gate on) it is the LOW 4 bytes of the
	// genesis hash (mainnet 0x2b6653dc, Nile 0xcd8690dc); pre-fork it is the
	// full 32-byte genesis hash.
	//
	// Resolve the genesis hash through the same audited helper as BLOCKHASH:
	// production stores fall through to ancient, while bare memdb tests can use
	// hot canonical block rows.
	postFork := interpreter.tvmConfig.Compatibility || interpreter.tvmConfig.OptimizedReturnValueOfChainId
	if interpreter.tvm.DB != nil {
		var genesisHash []byte
		if hash, found, err := tvmBlockHashByNumber(interpreter.tvm.DB, 0); err != nil {
			return nil, err
		} else if found {
			genesisHash = hash.Bytes()
		}
		if genesisHash == nil && interpreter.tvm.GenesisHash != (tcommon.Hash{}) {
			genesisHash = interpreter.tvm.GenesisHash.Bytes()
		}
		if genesisHash != nil {
			if postFork && len(genesisHash) >= 4 {
				genesisHash = genesisHash[len(genesisHash)-4:]
			}
			var v uint256.Int
			v.SetBytes(genesisHash)
			stack.push(&v)
			return nil, nil
		}
	}
	// Last resort when the genesis block cannot be resolved at all (no DB):
	// fall back to the numeric chain id so the opcode still yields a value.
	v := uint256.NewInt(uint64(interpreter.tvm.ChainID))
	stack.push(v)
	return nil, nil
}

func opSelfBalance(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	balance := interpreter.tvm.StateDB.GetBalance(contract.Address)
	stack.push(uint256.NewInt(uint64(balance)))
	return nil, nil
}

func opBaseFee(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	// java-tron OperationActions.baseFeeAction pushes the chain energy fee
	// (getEnergyFee(), sun per energy) unconditionally — not 0. Pushing 0
	// diverged any London-era contract that reads block.basefee. (Sibling
	// GASPRICE reads the same energy fee, but only for version-1 contracts.)
	// Read the energy fee from the wired dp (tvm.DynProps), not the empty
	// production StateDB dp — same dp-source class as the dynamic-energy /
	// getChainParameter fixes (StateDB.DynamicProperties() is genesis-default in
	// production, so EnergyFee() would be 0).
	var fee int64
	if dp := stakingDynamicProperties(interpreter.tvm); dp != nil {
		fee = dp.EnergyFee()
	}
	stack.push(uint256.NewInt(uint64(fee)))
	return nil, nil
}

func opBlobHash(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.pop()
	stack.push(uint256.NewInt(0))
	return nil, nil
}

func opBlobBaseFee(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.push(uint256.NewInt(0))
	return nil, nil
}

// --- Stack/Memory/Storage/Control ---

func opPop(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.pop()
	return nil, nil
}

func opMload(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	offset := stack.peek()
	off, memCost, err := checkedMemoryExpansionCostFixed(memory, offset, 32, MLOAD)
	if err != nil {
		return nil, err
	}
	// java-tron `EnergyCost.getMloadCost` charges only memDelta by default.
	// When proposal #65 (`allow_higher_limit_for_max_cpu_time_of_one_tx`) is
	// active, `OperationRegistry.adjustMemOperations` rebases MLOAD to
	// `SPECIAL_TIER (1) + memDelta` (see EnergyCost.java:170-172).
	var cost uint64
	if interpreter.tvmConfig.HigherLimitForMaxCpuTimeOfOneTx {
		cost = EnergySpecial
	}
	cost += memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(MLOAD); err != nil {
		return nil, err
	}
	memory.resize(off + 32)
	var v uint256.Int
	v.SetBytes(memory.getPtr(int64(off), 32))
	offset.Set(&v)
	return nil, nil
}

func opMstore(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	offset, val := stack.pop(), stack.pop()
	off, memCost, err := checkedMemoryExpansionCostFixed(memory, &offset, 32, MSTORE)
	if err != nil {
		return nil, err
	}
	// See opMload for the proposal-#65 base-tier note.
	var cost uint64
	if interpreter.tvmConfig.HigherLimitForMaxCpuTimeOfOneTx {
		cost = EnergySpecial
	}
	cost += memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(MSTORE); err != nil {
		return nil, err
	}
	memory.resize(off + 32)
	memory.set32(off, &val)
	return nil, nil
}

func opMstore8(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	offset, val := stack.pop(), stack.pop()
	off, memCost, err := checkedMemoryExpansionCostFixed(memory, &offset, 1, MSTORE8)
	if err != nil {
		return nil, err
	}
	// See opMload for the proposal-#65 base-tier note.
	var cost uint64
	if interpreter.tvmConfig.HigherLimitForMaxCpuTimeOfOneTx {
		cost = EnergySpecial
	}
	cost += memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(MSTORE8); err != nil {
		return nil, err
	}
	memory.resize(off + 1)
	memory.store[off] = byte(val.Uint64())
	return nil, nil
}

func opMCopy(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	dst, src, length := stack.pop(), stack.pop(), stack.pop()
	if length.IsZero() {
		if !interpreter.useEnergy(contract, EnergyVeryLow) {
			return nil, ErrOutOfEnergy
		}
		return nil, interpreter.checkPostCostDeadline(MCOPY)
	}
	if !dst.IsUint64() || !src.IsUint64() || !length.IsUint64() {
		return nil, newOutOfMemoryError(MCOPY)
	}
	size := length.Uint64()
	dstOff := dst.Uint64()
	srcOff := src.Uint64()
	maxOff := dstOff
	if srcOff > maxOff {
		maxOff = srcOff
	}
	memCost, err := checkedMemoryExpansionCost(memory, maxOff, size, MCOPY)
	if err != nil {
		return nil, err
	}

	cost := EnergyVeryLow + EnergyCopy*toWordSize(size)
	cost += memCost
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(MCOPY); err != nil {
		return nil, err
	}
	end := maxOff + size
	memory.resize(end)
	copy(memory.store[dstOff:dstOff+size], memory.store[srcOff:srcOff+size])
	return nil, nil
}

func opSload(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	key := stack.peek()
	var k tcommon.Hash
	b := key.Bytes32()
	copy(k[:], b[:])
	val, _, err := interpreter.tvm.readStorage(contract.Address, k)
	if err != nil {
		return nil, err
	}
	key.SetBytes(val.Bytes())
	return nil, nil
}

func opSstore(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	key, val := stack.pop(), stack.pop()
	var k, v tcommon.Hash
	kb := key.Bytes32()
	vb := val.Bytes32()
	copy(k[:], kb[:])
	copy(v[:], vb[:])

	_, exists, err := interpreter.tvm.readStorage(contract.Address, k)
	if err != nil {
		return nil, err
	}
	var cost uint64
	if !exists && v != (tcommon.Hash{}) {
		cost = EnergySstoreSet
	} else {
		cost = EnergySstoreReset
	}
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(SSTORE); err != nil {
		return nil, err
	}
	if interpreter.readOnly {
		return nil, ErrWriteProtection
	}

	return nil, interpreter.tvm.writeStorage(contract.Address, k, v)
}

func invalidJumpPCForError(pos *uint256.Int) int64 {
	// Mirror java-tron Program.verifyJumpDest (Program.java:1663-1669):
	// targets wider than 4 bytes report -1; 32-bit targets report signed int32.
	if pos.BitLen() > 32 {
		return -1
	}
	return int64(int32(pos.Uint64()))
}

func opJump(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	pos := stack.pop()
	// Match java-tron Program.verifyJumpDest: nextPC.bytesOccupied() > 4 or
	// negative 32-bit int always throws BAD_JUMP_DESTINATION instead of
	// truncating 256-bit targets to uint64.
	if !pos.IsUint64() || pos.Uint64() > math.MaxInt32 {
		return nil, newInvalidJumpError(invalidJumpPCForError(&pos))
	}
	dest := pos.Uint64()
	if !contract.IsValidJumpdest(dest) {
		return nil, newInvalidJumpError(int64(int32(dest)))
	}
	*pc = dest - 1
	return nil, nil
}

func opJumpi(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	pos, cond := stack.pop(), stack.pop()
	if !cond.IsZero() {
		if !pos.IsUint64() || pos.Uint64() > math.MaxInt32 {
			return nil, newInvalidJumpError(invalidJumpPCForError(&pos))
		}
		dest := pos.Uint64()
		if !contract.IsValidJumpdest(dest) {
			return nil, newInvalidJumpError(int64(int32(dest)))
		}
		*pc = dest - 1
	}
	return nil, nil
}

func opPc(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.push(uint256.NewInt(*pc))
	return nil, nil
}

func opMsize(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.push(uint256.NewInt(uint64(memory.len())))
	return nil, nil
}

func opGas(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.push(uint256.NewInt(contract.Energy))
	return nil, nil
}

func opJumpdest(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	return nil, nil
}

func opPush0(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.push(uint256.NewInt(0))
	return nil, nil
}

// --- Logging ---

func makeLog(topicCount int) executionFunc {
	return func(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
		offset, size := stack.pop(), stack.pop()

		// java EnergyCost.getLogCost computes BigInteger dataCost = size * 8 and
		// invokes dataCost.longValueExact() inside the energyLimitLeft < dataCost
		// OutOfEnergyException constructor argument, throwing ArithmeticException
		// (-> UNKNOWN + spendAllEnergy) whenever size * 8 > Long.MAX_VALUE.
		if !size.IsUint64() || size.Uint64() > uint64(math.MaxInt64)/EnergyLogData {
			return nil, errBigIntOutOfLongRange
		}
		// Compare before multiplying so a uint64-sized operand cannot wrap and
		// no temporary uint256 value is needed on every emitted log.
		if size.Uint64() > contract.Energy/EnergyLogData {
			return nil, ErrOutOfEnergy
		}

		opCode := LOG0 + OpCode(topicCount)
		off, sz, memCost, err := checkedMemoryExpansionCostWords(memory, &offset, &size, opCode)
		if err != nil {
			return nil, err
		}

		cost := EnergyLog + EnergyLogTopic*uint64(topicCount) + EnergyLogData*sz
		cost += memCost
		if !interpreter.useEnergy(contract, cost) {
			return nil, ErrOutOfEnergy
		}
		if err := interpreter.checkPostCostDeadline(opCode); err != nil {
			return nil, err
		}
		if interpreter.readOnly {
			return nil, ErrWriteProtection
		}
		resizeMemory(memory, off, sz)

		// Topics and data leave execution memory with the receipt, so they must
		// be copied. Keep all immutable bytes in one arena rather than allocating
		// every 32-byte topic and the data range independently. Capacity-limit
		// each view so appending to one field cannot overwrite its neighbor.
		topicBytes := topicCount * 32
		payloadSize := topicBytes + int(sz)
		var payload []byte
		if arena := interpreter.tvm.executionLogArena; arena != nil {
			payload = arena.acquire(payloadSize)
		} else {
			payload = make([]byte, payloadSize)
		}
		var topics []byte
		if topicBytes > 0 {
			topics = payload[:topicBytes:topicBytes]
		}
		for i := 0; i < topicCount; i++ {
			t := stack.pop()
			b := t.Bytes32()
			start := i * 32
			copy(topics[start:start+32], b[:])
		}

		var data []byte
		if sz > 0 {
			data = payload[topicBytes : topicBytes+int(sz) : topicBytes+int(sz)]
			copy(data, memory.getPtr(int64(off), int64(sz)))
		}

		interpreter.tvm.appendExecutionLog(Log{
			Address:       contract.Address,
			Data:          data,
			compactTopics: topics,
		})
		if tracer := interpreter.tvmConfig.Tracer; tracer != nil {
			if lt, ok := tracer.(LogTracer); ok {
				var topicHashes []tcommon.Hash
				if topicCount > 0 {
					topicHashes = make([]tcommon.Hash, topicCount)
					for i := 0; i < topicCount; i++ {
						copy(topicHashes[i][:], topics[i*32:(i+1)*32])
					}
				}
				lt.CaptureLog(contract.Address, topicHashes, data)
			}
		}

		return nil, nil
	}
}

// --- System ---

func opStop(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	return nil, interpreter.checkPostCostDeadline(STOP)
}

func opReturn(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	offset, size := stack.pop(), stack.pop()
	off, sz, memCost, err := checkedMemoryExpansionCostWords(memory, &offset, &size, RETURN)
	if err != nil {
		return nil, err
	}
	if memCost > 0 {
		if !interpreter.useEnergy(contract, memCost) {
			return nil, ErrOutOfEnergy
		}
	}
	if err := interpreter.checkPostCostDeadline(RETURN); err != nil {
		return nil, err
	}
	resizeMemory(memory, off, sz)
	return interpreter.copyFrameReturn(contract, memory, int64(off), int64(sz)), nil
}

func opRevert(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	offset, size := stack.pop(), stack.pop()
	off, sz, memCost, err := checkedMemoryExpansionCostWords(memory, &offset, &size, REVERT)
	if err != nil {
		return nil, err
	}
	if memCost > 0 {
		if !interpreter.useEnergy(contract, memCost) {
			return nil, ErrOutOfEnergy
		}
	}
	if err := interpreter.checkPostCostDeadline(REVERT); err != nil {
		return nil, err
	}
	resizeMemory(memory, off, sz)
	return interpreter.copyFrameReturn(contract, memory, int64(off), int64(sz)), nil
}

func opSelfDestruct(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	beneficiary := stack.pop()
	address := uint256ToAddress(&beneficiary)

	var cost uint64
	if interpreter.tvmConfig.SelfdestructRestrict {
		cost = EnergySelfDestruct
	}
	if (interpreter.tvmConfig.EnergyAdjustment || interpreter.tvmConfig.SelfdestructRestrict) && !interpreter.tvm.StateDB.Exist(address) {
		cost += EnergyCallNewAcct
	}
	if !interpreter.useEnergy(contract, cost) {
		return nil, ErrOutOfEnergy
	}
	if err := interpreter.checkPostCostDeadline(SELFDESTRUCT); err != nil {
		return nil, err
	}
	if interpreter.readOnly {
		return nil, ErrWriteProtection
	}

	oldSuicide := !interpreter.tvmConfig.SelfdestructRestrict || interpreter.tvm.isNewContract(contract.Address)
	sameOldSuicideAddress := sameSelfDestructAddress(contract.Address, address, interpreter.tvmConfig.EnergyAdjustment)

	// java-tron OperationActions.suicideAction/suicideAction2 revert the SELFDESTRUCT
	// (program.canSuicide()/canSuicide2()) when the contract still holds frozen
	// resources: delegated V1 (both paths), the owner's own unexpired V1 frozen (new
	// restriction path only — gated solely on SelfdestructRestrict, even for same-tx
	// newly created contracts), or any delegated-V2 / unexpired pending-V2-unfreeze.
	if !interpreter.tvm.canSelfDestruct(contract.Address, !interpreter.tvmConfig.SelfdestructRestrict) {
		return nil, ErrExecutionReverted
	}

	if interpreter.tvmConfig.StakeV2TimeGuard && interpreter.tvmConfig.SelfdestructRestrict &&
		interpreter.tvm.StateDB.HasTVMSelfDestructMark(address) {
		return nil, errSelfDestructedBeneficiaryTimeout
	}

	addSuicideInternal := func(value int64) *corepb.InternalTransaction {
		interpreter.tvm.Nonce++
		if interpreter.tvm.cfg.SkipInternalTransactions {
			return nil
		}
		var tokenInfo map[string]int64
		if account := interpreter.tvm.StateDB.GetAccount(contract.Address); account != nil {
			if assets := account.Proto().GetAssetV2(); len(assets) > 0 {
				tokenInfo = make(map[string]int64, len(assets))
				for tokenID, amount := range assets {
					// java passes the complete getAssetMapV2() to the suicide
					// InternalTransaction, including explicit zero balances left by
					// earlier transferAllToken calls. Those entries are observable in
					// TransactionInfo even though they move no value.
					tokenInfo[tokenID] = amount
				}
			}
		}
		return interpreter.tvm.addInternalTransactionWithTokenInfo(contract.Address, address, value, nil, "suicide", tokenInfo)
	}

	var balance int64
	var suicideIT *corepb.InternalTransaction
	if oldSuicide {
		// Program.suicide settles reward before reading the balance and before
		// constructing/hash-caching the internal transaction. Its recorded value
		// and identity therefore both include the allowance.
		if interpreter.tvmConfig.Vote {
			if err := tvmWithdrawRewardAndCancelVote(interpreter.tvm, contract.Address); err != nil {
				return nil, err
			}
		}
		balance = interpreter.tvm.StateDB.GetBalance(contract.Address)
		suicideIT = addSuicideInternal(balance)
	} else {
		// Program.suicide2 deliberately constructs and hashes the record from the
		// PRE-reward balance, then returns immediately for owner==obtainer. For a
		// distinct beneficiary it settles reward afterward and setValue changes
		// only the protobuf value, not the already-cached identity hash.
		balance = interpreter.tvm.StateDB.GetBalance(contract.Address)
		suicideIT = addSuicideInternal(balance)
		if address == contract.Address {
			if interpreter.tvmConfig.StakeV2TimeGuard {
				interpreter.tvm.StateDB.MarkTVMSelfDestruct(contract.Address)
			}
			if hook := interpreter.tvmConfig.CallTraceHook; hook != nil {
				hook(CallTraceEvent{
					Kind:  CallTraceSelfDestruct,
					Op:    SELFDESTRUCT,
					Depth: interpreter.tvm.Depth,
					From:  contract.Address,
					To:    address,
				})
			}
			return nil, nil
		}
		if interpreter.tvmConfig.Vote {
			if err := tvmWithdrawRewardAndCancelVote(interpreter.tvm, contract.Address); err != nil {
				return nil, err
			}
			balance = interpreter.tvm.StateDB.GetBalance(contract.Address)
			setInternalTransactionValue(suicideIT, balance)
		}
	}
	if oldSuicide && sameOldSuicideAddress {
		blackhole := interpreter.tvm.blackholeAddress()
		// Program.suicide invokes RepositoryImpl.addBalance unconditionally on
		// this branch. Besides the ordinary positive-balance zeroing, that keeps
		// zero-account creation and signed/overflow failure behaviour identical
		// for imported or malformed state.
		if err := interpreter.tvm.addBalanceLikeJava(contract.Address, -balance); err != nil {
			return nil, err
		}
		// RepositoryImpl.addBalance unconditionally marks owner dirty even when
		// balance == 0, triggering AccountStore.put -> accountTrie refresh.
		interpreter.tvm.StateDB.MarkJavaAccountStorePut(contract.Address)
		if interpreter.tvmConfig.TransferTrc10 {
			if err := interpreter.tvm.addBalanceLikeJava(blackhole, balance); err != nil {
				return nil, err
			}
			interpreter.tvm.StateDB.MarkJavaAccountStorePut(blackhole)
		}
		if interpreter.tvmConfig.TransferTrc10 {
			interpreter.tvm.StateDB.TransferAllTRC10Balance(contract.Address, blackhole)
		}
	} else if address != contract.Address {
		// java-tron Program.suicide (Program.java:483) and suicide2 (555)
		// call createAccountIfNotExist before MUtil.transfer even when balance is
		// zero. Under Solidity059 that account creation is therefore observable;
		// it also ensures a following transferAllToken has a target account.
		interpreter.tvm.maybeCreateNormalAccountForValueTransfer(address)
		if balance != 0 {
			// MUtil.transfer validates the beneficiary even though StateDB's
			// AddBalance would implicitly create it. Before Solidity059 a missing
			// beneficiary therefore fails SELFDESTRUCT. Constantinople changed
			// only the exception class/energy treatment, not the validation rule.
			var transferFailure string
			switch {
			case !interpreter.tvm.StateDB.AccountExists(address):
				transferFailure = "Validate InternalTransfer error, no ToAccount. And not allowed to create an account in a smartContract."
			case balance < 0:
				transferFailure = "Amount must be greater than or equals 0."
			case interpreter.tvm.StateDB.GetBalance(address) > math.MaxInt64-balance:
				transferFailure = "long overflow"
			}
			if transferFailure != "" {
				return nil, newSelfDestructTransferError(interpreter.tvmConfig.Constantinople, transferFailure)
			}
			if err := interpreter.tvm.addBalanceLikeJava(address, balance); err != nil {
				return nil, err
			}
			if err := interpreter.tvm.addBalanceLikeJava(contract.Address, -balance); err != nil {
				return nil, err
			}
		}
		if interpreter.tvmConfig.TransferTrc10 {
			// With a zero balance MUtil.transfer returns before validation. In the
			// pre-Solidity059 era transferAllToken then dereferenced a missing
			// beneficiary and VM.play normalised the NPE to UNKNOWN.
			if !interpreter.tvm.StateDB.AccountExists(address) {
				return nil, errSelfDestructMissingTokenBeneficiary
			}
			interpreter.tvm.StateDB.TransferAllTRC10Balance(contract.Address, address)
		}
	}
	if interpreter.tvmConfig.Freeze {
		// java-tron Program.suicide (Program.java:497-504) / suicide2 (570-572):
		// when allow_tvm_freeze is active, release the destroyed contract's V1
		// frozen bandwidth/energy weight and credit the frozen balance to the
		// inheritor. suicide2 returns before this when owner == obtainer, so the
		// new-suicide path only runs for distinct addresses; old suicide routes a
		// self-obtainer to the blackhole. The owner == obtainer test uses java's
		// full-address isEqual (line 499), independent of the energy-adjustment
		// compare used for the balance transfer above.
		if oldSuicide {
			inheritor := address
			if address == contract.Address {
				inheritor = interpreter.tvm.blackholeAddress()
			}
			if err := interpreter.tvm.transferDelegatedResourceToInheritor(contract.Address, inheritor); err != nil {
				return nil, err
			}
		} else if address != contract.Address {
			if err := interpreter.tvm.transferDelegatedResourceToInheritor(contract.Address, address); err != nil {
				return nil, err
			}
		}
	}
	if interpreter.tvmConfig.StakingV2 {
		// java-tron Program.suicide (Program.java:505-514) / suicide2 (574-581):
		// when allow_tvm_freeze_v2 (Stake 2.0) is active, move the destroyed
		// contract's FrozenV2 balances + usage to the inheritor and bump the
		// suicide internal-tx value by any withdrawn expired-unfreeze balance. The
		// inheritor selection matches the V1 block above (blackhole for a
		// self-obtainer on old suicide; the obtainer otherwise). suicide2 returns
		// before this when owner == obtainer, so the distinct-address guard holds.
		var expireUnfrozenBalance int64
		if oldSuicide {
			inheritor := address
			if address == contract.Address {
				inheritor = interpreter.tvm.blackholeAddress()
			}
			expireUnfrozenBalance = interpreter.tvm.transferFrozenV2BalanceToInheritor(contract.Address, inheritor)
		} else if address != contract.Address {
			expireUnfrozenBalance = interpreter.tvm.transferFrozenV2BalanceToInheritor(contract.Address, address)
		}
		if expireUnfrozenBalance > 0 && suicideIT != nil && len(suicideIT.CallValueInfo) > 0 {
			suicideIT.CallValueInfo[0].CallValue += expireUnfrozenBalance
		}
	}
	if interpreter.tvmConfig.StakeV2TimeGuard {
		interpreter.tvm.StateDB.MarkTVMSelfDestruct(contract.Address)
	}
	if oldSuicide {
		interpreter.tvm.StateDB.SelfDestruct(contract.Address)
	}
	if hook := interpreter.tvmConfig.CallTraceHook; hook != nil {
		beneficiary := address
		if oldSuicide && sameOldSuicideAddress {
			beneficiary = interpreter.tvm.blackholeAddress()
		}
		hook(CallTraceEvent{
			Kind:  CallTraceSelfDestruct,
			Op:    SELFDESTRUCT,
			Depth: interpreter.tvm.Depth,
			From:  contract.Address,
			To:    beneficiary,
		})
	}
	return nil, nil
}

// --- Helpers ---

func sameSelfDestructAddress(owner, beneficiary tcommon.Address, energyAdjustment bool) bool {
	if energyAdjustment {
		return owner == beneficiary
	}
	for i := 0; i < 20; i++ {
		if owner[i] != beneficiary[i] {
			return false
		}
	}
	return true
}

func uint256ToAddress(v *uint256.Int) tcommon.Address {
	b := v.Bytes32()
	var addr tcommon.Address
	copy(addr[1:], b[32-20:])
	addr[0] = 0x41
	return addr
}

// isCanonicalPrecompileWord mirrors java-tron PrecompiledContracts.getContractForAddress(DataWord),
// which compares the full 32-byte stack word against 20-byte zero-extended precompile constants.
// Any word with non-zero bits in the high 96 bits (bytes 0..11, including a 0x41 TRON prefix)
// misses getContractForAddress and executes as an ordinary account call.
func isCanonicalPrecompileWord(v *uint256.Int) bool {
	return v[3] == 0 && (v[2]>>32) == 0
}

func uint256ToInt64Exact(v *uint256.Int) (int64, bool) {
	const maxInt64 = uint64(1<<63 - 1)
	if v.CmpUint64(maxInt64) > 0 {
		return 0, false
	}
	return int64(v.Uint64()), true
}

func uint256ToJavaLongExact(v *uint256.Int) (int64, bool) {
	b := v.Bytes32()
	if b[0]&0x80 == 0 {
		return uint256ToInt64Exact(v)
	}
	for i := 0; i < 24; i++ {
		if b[i] != 0xff {
			return 0, false
		}
	}
	if b[24] < 0x80 {
		return 0, false
	}
	return int64(v.Uint64()), true
}

func addressToUint256(addr tcommon.Address) uint256.Int {
	var v uint256.Int
	v.SetBytes(addr[1:])
	return v
}

func addressToUint256WithPrefix(addr tcommon.Address) uint256.Int {
	var v uint256.Int
	v.SetBytes(addr[:])
	return v
}

func addressToUint256WithMode(addr tcommon.Address, multiSign bool) uint256.Int {
	if multiSign {
		return addressToUint256(addr)
	}
	return addressToUint256WithPrefix(addr)
}

// javaCopySourceOffset mirrors how java decodes the SOURCE offset of the
// CALLDATACOPY/CODECOPY/EXTCODECOPY family (getDataCopy / codeCopyAction /
// extCodeCopyAction read it via DataWord.intValueSafe()): a word occupying more
// than 4 bytes (or whose low-32 is negative) saturates to Integer.MAX_VALUE, which
// is always >= the source length, so getDataSlice yields zeros — not the low-64
// source bytes a raw .Uint64() would have copied.
func javaCopySourceOffset(v *uint256.Int) uint64 {
	return uint64(wordToIntValueSafe(v))
}
