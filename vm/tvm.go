package vm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/delegation"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// maxCallDepth mirrors java-tron Program.MAX_DEPTH = 64: the TVM caps the
// message-call/create stack at 64 nested frames, NOT the EVM's 1024. With no
// 63/64 energy reservation in TRON a deep self-recursion only terminates via
// this limit, so the geth value let recursion run ~10× deeper than java and
// flipped results (Nile block 11,359,658: java REVERT vs gtron OUT_OF_ENERGY).
// tvm.Depth is 1-based while a frame executes (runContract increments before
// Run); java's getCallDeep() is 0-based. java refuses a spawn when
// `getCallDeep() == MAX_DEPTH`, which maps to `tvm.Depth > maxCallDepth`.
const maxCallDepth = 64
const maxLegacyBypassCallDepth = 512

func (tvm *TVM) atMaxCallDepth() bool {
	if tvm.cfg.Osaka || tvm.cfg.CpuTimeGuard || tvm.cfg.Compatibility {
		return tvm.Depth > maxCallDepth
	}
	return tvm.Depth == maxCallDepth+1 || tvm.Depth > maxLegacyBypassCallDepth
}

// KVReadWriter is the narrow ethdb capability the TVM still needs for
// immutable chain data lookups such as BLOCKHASH. Mutable contract runtime
// state is stored through StateDB contract domains.
type KVReadWriter interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
}

// TVM is the top-level TVM execution context.
type TVM struct {
	StateDB              *state.StateDB
	DB                   KVReadWriter
	DynProps             *state.DynamicProperties
	Origin               tcommon.Address // tx.origin
	BlockNumber          uint64
	Timestamp            int64
	HeadSlot             int64
	HasHeadSlot          bool
	Coinbase             tcommon.Address // block producer
	ChainID              int64
	Depth                int    // call depth
	Nonce                uint64 // java-tron Program nonce for internal transactions
	RootTxID             tcommon.Hash
	GenesisHash          tcommon.Hash
	TrustTransactionRet  bool
	ExpectedContractRet  corepb.Transaction_ResultContractResult
	BlackholeAddress     tcommon.Address
	Logs                 []Log // accumulated log events from this execution
	InternalTransactions []*corepb.InternalTransaction
	// EnergyPenaltyTotal is the sum of dynamic-energy surcharge units actually
	// accepted by Contract.UseEnergy across every frame in this transaction.
	// Failed charges are excluded, matching java-tron ProgramResult.
	EnergyPenaltyTotal uint64

	storage             *state.TVMStorage
	legacyStorage       *legacyStorageState
	legacyStoragePool   *legacyStorageState
	cfg                 TVMConfig
	interpreter         *Interpreter
	newContracts        map[tcommon.Address]bool
	newContractLog      []tcommon.Address
	internalTxHashStack []tcommon.Hash
	internalTxArena     *InternalTransactionArena
	executionLogArena   *ExecutionLogArena
	nestedReturns       *nestedReturnBuffers
	keccak              *vmKeccak
	// rawEnergyUsage is process-local execution telemetry. Dynamic-energy
	// interpreter frames add their pre-factor opcode usage on return; energy
	// spent outside the interpreter (precompiles and code deposit) is added at
	// its charge site. It never participates in consensus or receipt building.
	rawEnergyUsage uint64
	// contractStateSeq is incremented on every frame entry and ContractState
	// mutation so leaf frames can safely reuse the ContractState loaded by
	// updateContractEnergyFactor without a redundant StateDB read/unmarshal.
	contractStateSeq uint64
	pooled           bool
}

// tvmPool keeps the per-contract control plane (TVM + Interpreter) separate
// from execution results. Logs and internal transactions are transferred to
// actuator.Result and are therefore never reused; the two control structs and
// their private call-stack scratch can be reset once execution returns.
var tvmPool = sync.Pool{
	New: func() any {
		return &TVM{
			interpreter:   new(Interpreter),
			nestedReturns: new(nestedReturnBuffers),
			keccak:        newVMKeccak(),
		}
	},
}

func (tvm *TVM) keccakState() *vmKeccak {
	if tvm == nil {
		return newVMKeccak()
	}
	if tvm.keccak == nil {
		tvm.keccak = newVMKeccak()
	}
	return tvm.keccak
}

func (tvm *TVM) LogSnapshot() int {
	return len(tvm.Logs)
}

func (tvm *TVM) RevertLogs(snapshot int) {
	tvm.Logs = tvm.Logs[:snapshot]
}

func (tvm *TVM) InternalTransactionSnapshot() int {
	return len(tvm.InternalTransactions)
}

// RawEnergyUsage returns the VM energy observed before the dynamic-energy
// multiplier. It is populated when DynamicEnergy is enabled; callers should
// use billed energy as the pre-activation value.
func (tvm *TVM) RawEnergyUsage() uint64 {
	if tvm == nil {
		return 0
	}
	return tvm.rawEnergyUsage
}

func (tvm *TVM) addRawEnergyUsage(usage uint64) {
	if tvm != nil && tvm.cfg.DynamicEnergy {
		tvm.rawEnergyUsage += usage
	}
}

func (tvm *TVM) rejectInternalTransactionsFrom(snapshot int) {
	for i := snapshot; i < len(tvm.InternalTransactions); i++ {
		tvm.InternalTransactions[i].Rejected = true
	}
}

func (tvm *TVM) runContract(contract *Contract) ([]byte, error) {
	tvm.contractStateSeq++
	if !tvm.cfg.SkipInternalTransactions {
		if contract.InternalTxHash.IsEmpty() {
			contract.InternalTxHash = tvm.RootTxID
		}
		tvm.internalTxHashStack = append(tvm.internalTxHashStack, contract.InternalTxHash)
	}
	tvm.Depth++
	ret, err := tvm.interpreter.Run(contract)
	tvm.Depth--
	if !tvm.cfg.SkipInternalTransactions {
		tvm.internalTxHashStack = tvm.internalTxHashStack[:len(tvm.internalTxHashStack)-1]
	}
	return ret, err
}

func (tvm *TVM) acquireCallFrame(caller, addr tcommon.Address, value int64, energy uint64) *Contract {
	if tvm.cfg.Tracer != nil {
		return NewContract(caller, addr, value, energy)
	}
	return acquireExecutionContract(caller, addr, value, energy)
}

func (tvm *TVM) releaseCallFrame(contract *Contract) {
	if tvm.cfg.Tracer == nil {
		releaseExecutionContract(contract)
	}
}

func (tvm *TVM) contractVersion(addr tcommon.Address) int32 {
	if meta, ok := tvm.StateDB.ContractRuntime(addr); ok {
		return meta.Version
	}
	return 0
}

func (tvm *TVM) defaultCreateVersion(caller tcommon.Address) int32 {
	if meta, ok := tvm.StateDB.ContractRuntime(caller); ok {
		return meta.Version
	}
	if tvm.cfg.Compatibility {
		return 1
	}
	return 0
}

func (tvm *TVM) adjustedCallEnergy(contract *Contract, requested, available uint64) uint64 {
	if tvm.cfg.Compatibility && contract.Version == 1 {
		available -= available / 64
	}
	if requested > available {
		return available
	}
	return requested
}

func (tvm *TVM) adjustedCreateEnergy(contract *Contract) uint64 {
	available := contract.Energy
	if tvm.cfg.Compatibility && contract.Version == 1 {
		available -= available / 64
	}
	return available
}

func (tvm *TVM) currentInternalTxHash() tcommon.Hash {
	if n := len(tvm.internalTxHashStack); n > 0 {
		return tvm.internalTxHashStack[n-1]
	}
	return tvm.RootTxID
}

func (tvm *TVM) currentInternalTxHashBytes() []byte {
	if n := len(tvm.internalTxHashStack); n > 0 {
		return tvm.internalTxHashStack[n-1][:]
	}
	return tvm.RootTxID[:]
}

func (tvm *TVM) addInternalTransaction(caller, transferTo tcommon.Address, value int64, data []byte, note string, tokenID, tokenValue int64) *corepb.InternalTransaction {
	if tvm.cfg.SkipInternalTransactions {
		return nil
	}
	var tokenInfo map[string]int64
	if tokenID != 0 {
		tokenInfo = map[string]int64{strconv.FormatInt(tokenID, 10): tokenValue}
	}
	h := tvm.keccakState()
	h.transferBuf = transferTo
	return tvm.addInternalTransactionBytes(caller, h.transferBuf[:], value, data, note, tokenInfo)
}

// addInternalTransactionWithoutReceiver constructs the featured VOTEWITNESS
// record. java-tron passes a null transferAddress for that opcode; its
// InternalTransaction constructor canonicalizes null to an empty byte array.
// A zero-valued 21-byte TRON address is observably different in both the wire
// message and the internal-transaction identity hash.
func (tvm *TVM) addInternalTransactionWithoutReceiver(caller tcommon.Address, value int64, data []byte, note string) *corepb.InternalTransaction {
	if tvm.cfg.SkipInternalTransactions {
		return nil
	}
	return tvm.addInternalTransactionBytes(caller, nil, value, data, note, nil)
}

// internalTransactionRecord keeps the protobuf message, its mandatory value,
// and the one-element pointer backing array in one allocation. A pointer to tx
// is an interior pointer into the record, so retaining the returned protobuf
// keeps the complete record alive.
type internalTransactionRecord struct {
	tx         corepb.InternalTransaction
	baseValue  corepb.InternalTransaction_CallValueInfo
	callValues [1]*corepb.InternalTransaction_CallValueInfo
}

type internalTransactionArenaEntry struct {
	record   *internalTransactionRecord
	identity []byte
}

// InternalTransactionArena owns the result objects of one TVM transaction
// until its TransactionInfo has been serialized. Canonical block replay binds
// one arena to each pooled transaction-info slot, whose async-commit lifetime
// already extends through metadata persistence. Entries grow only to that
// slot's observed high-water mark and are then reused without preallocating for
// executions that emit no internal transactions.
type InternalTransactionArena struct {
	entries      []internalTransactionArenaEntry
	transactions []*corepb.InternalTransaction
	used         int
}

const maxRetainedInternalTransactionArenaEntries = 1024

// Reset starts a new transaction after the previous TransactionInfo has left
// the async commit pipeline. Clearing protobuf shells releases variable token
// fields while each entry retains only its small identity byte buffer.
func (a *InternalTransactionArena) Reset() {
	if a == nil {
		return
	}
	for i := 0; i < a.used; i++ {
		*a.entries[i].record = internalTransactionRecord{}
	}
	a.used = 0
	clear(a.transactions)
	if len(a.entries) > maxRetainedInternalTransactionArenaEntries {
		// A single pathological execution may emit far more internal calls than
		// ordinary contracts. It is valid for that execution, but should not pin
		// all record and identity buffers in a long-lived transaction-info slot.
		clear(a.entries)
		a.entries = nil
		a.transactions = nil
		return
	}
	if cap(a.transactions) > maxRetainedInternalTransactionArenaEntries {
		a.transactions = nil
	} else {
		a.transactions = a.transactions[:0]
	}
}

func (a *InternalTransactionArena) acquire(identitySize int) (*internalTransactionRecord, []byte) {
	index := a.used
	a.used++
	if index == len(a.entries) {
		a.entries = append(a.entries, internalTransactionArenaEntry{
			record:   new(internalTransactionRecord),
			identity: make([]byte, identitySize),
		})
	}
	entry := &a.entries[index]
	if cap(entry.identity) < identitySize {
		entry.identity = make([]byte, identitySize)
	} else {
		entry.identity = entry.identity[:identitySize]
	}
	return entry.record, entry.identity
}

// SetInternalTransactionArena installs slot-owned result storage. The caller
// must Reset the arena only after its previous metadata serialization is done.
func (tvm *TVM) SetInternalTransactionArena(arena *InternalTransactionArena) {
	tvm.internalTxArena = arena
	if arena != nil {
		tvm.InternalTransactions = arena.transactions[:0]
	}
}

func (tvm *TVM) addInternalTransactionWithTokenInfo(caller, transferTo tcommon.Address, value int64, data []byte, note string, tokenInfo map[string]int64) *corepb.InternalTransaction {
	if tvm.cfg.SkipInternalTransactions {
		return nil
	}
	return tvm.addInternalTransactionBytes(caller, transferTo[:], value, data, note, tokenInfo)
}

// InternalTransaction copies tokenInfo into a new HashMap<String, Long>.
// Token IDs are decimal strings. Use a stable insertion order for entries in
// the same bin, since Go's asset map does not retain insertion order.
func javaTokenIDOrder(ids []string) []string {
	sort.Strings(ids)
	m := newJavaHashMap(func(id string) int32 {
		var h int32
		for i := 0; i < len(id); i++ {
			h = 31*h + int32(id[i])
		}
		return h
	}, strings.Compare, nil)
	// HashMap.putMapEntries pre-sizes the table before the first put.
	target := int(float32(len(ids))/0.75) + 1
	m.cap = 1 << bits.Len(uint(target-1))
	m.threshold = m.cap * 3 / 4
	m.tab = make([]*jhmNode[string], m.cap)
	for _, id := range ids {
		m.put(id)
	}
	return m.iterationOrder()
}

func (tvm *TVM) addInternalTransactionBytes(caller tcommon.Address, transferTo []byte, value int64, data []byte, note string, tokenInfo map[string]int64) *corepb.InternalTransaction {
	if tvm.cfg.SkipInternalTransactions {
		return nil
	}
	// java-tron's identity is keccak(parent || receive || data || value ||
	// nonce). Absorb the fields directly: the former concatenation allocated
	// one data-sized buffer, then append(nonce) allocated and copied it again.
	hash := tvm.keccakState().internalTransactionHash(tvm.currentInternalTxHashBytes(), transferTo, note != "create", data, value, tvm.Nonce)

	// The protobuf owns these bytes, but the four immutable fields can share a
	// single backing allocation. Full-slice expressions cap each field at its
	// own length so a future append cannot overwrite the adjacent field.
	const callerAddressBytes = tcommon.AddressLength
	identitySize := tcommon.HashLength + callerAddressBytes + len(transferTo) + len(note)
	var (
		record        *internalTransactionRecord
		identityBytes []byte
	)
	if tvm.internalTxArena != nil {
		record, identityBytes = tvm.internalTxArena.acquire(identitySize)
	} else {
		record = new(internalTransactionRecord)
		identityBytes = make([]byte, identitySize)
	}
	off := 0
	copy(identityBytes[off:], hash[:])
	hashBytes := identityBytes[off : off+tcommon.HashLength : off+tcommon.HashLength]
	off += tcommon.HashLength
	copy(identityBytes[off:], caller[:])
	callerBytes := identityBytes[off : off+callerAddressBytes : off+callerAddressBytes]
	off += callerAddressBytes
	copy(identityBytes[off:], transferTo)
	transferBytes := identityBytes[off : off+len(transferTo) : off+len(transferTo)]
	off += len(transferTo)
	copy(identityBytes[off:], note)
	noteBytes := identityBytes[off : off+len(note) : off+len(note)]

	record.baseValue.CallValue = value
	record.callValues[0] = &record.baseValue
	it := &record.tx
	it.Hash = hashBytes
	it.CallerAddress = callerBytes
	it.TransferToAddress = transferBytes
	it.CallValueInfo = record.callValues[:]
	it.Note = noteBytes
	if len(tokenInfo) > 0 {
		callValues := make([]*corepb.InternalTransaction_CallValueInfo, 1, 1+len(tokenInfo))
		callValues[0] = it.CallValueInfo[0]
		it.CallValueInfo = callValues
		tokenIDs := make([]string, 0, len(tokenInfo))
		for tokenID := range tokenInfo {
			tokenIDs = append(tokenIDs, tokenID)
		}
		if len(tokenIDs) > 1 {
			tokenIDs = javaTokenIDOrder(tokenIDs)
		}
		for _, tokenID := range tokenIDs {
			it.CallValueInfo = append(it.CallValueInfo, &corepb.InternalTransaction_CallValueInfo{
				TokenId:   tokenID,
				CallValue: tokenInfo[tokenID],
			})
		}
	}
	if tvm.InternalTransactions == nil {
		// Most calls emit only a handful of internal transactions. Lazy reserve
		// avoids penalizing VM executions that emit none while removing the
		// 1→2→4→8 pointer-slice growth sequence from executions that do.
		tvm.InternalTransactions = make([]*corepb.InternalTransaction, 0, 8)
	}
	tvm.InternalTransactions = append(tvm.InternalTransactions, it)
	if tvm.internalTxArena != nil {
		tvm.internalTxArena.transactions = tvm.InternalTransactions
	}
	return it
}

func (tvm *TVM) ResourceTime() int64 {
	if tvm != nil && tvm.HasHeadSlot {
		return tvm.HeadSlot
	}
	if tvm == nil {
		return 0
	}
	return tvm.Timestamp
}

// NewTVM creates a new TVM instance.
//
// dp may be nil for legacy/test paths that do not exercise the
// allow_tvm_solidity059 auto-create branch; production callers in
// actuator/vm_actuator.go and core/tron_backend.go must pass a real
// *DynamicProperties so the CALL/CALLTOKEN/SUICIDE → createNormalAccount
// parity (slice 2c) fires.
func NewTVM(stateDB *state.StateDB, dp *state.DynamicProperties, origin tcommon.Address, blockNum uint64, timestamp int64, coinbase tcommon.Address, chainID int64, cfg TVMConfig) *TVM {
	// Tracers are an observability path and may retain execution objects beyond
	// the call. Keep their historical one-shot ownership; production sync has no
	// tracer and can safely borrow the control structs.
	if cfg.Tracer != nil {
		tvm := &TVM{
			StateDB:     stateDB,
			DynProps:    dp,
			Origin:      origin,
			BlockNumber: blockNum,
			Timestamp:   timestamp,
			Coinbase:    coinbase,
			ChainID:     chainID,
			cfg:         cfg,
		}
		tvm.interpreter = NewInterpreter(tvm, cfg)
		return tvm
	}

	tvm := tvmPool.Get().(*TVM)
	interpreter := tvm.interpreter
	internalTxHashStack := tvm.internalTxHashStack[:0]
	nestedReturns := tvm.nestedReturns
	legacyStoragePool := tvm.legacyStoragePool
	keccak := tvm.keccak
	*tvm = TVM{
		StateDB:             stateDB,
		DynProps:            dp,
		Origin:              origin,
		BlockNumber:         blockNum,
		Timestamp:           timestamp,
		Coinbase:            coinbase,
		ChainID:             chainID,
		cfg:                 cfg,
		interpreter:         interpreter,
		internalTxHashStack: internalTxHashStack,
		nestedReturns:       nestedReturns,
		legacyStoragePool:   legacyStoragePool,
		keccak:              keccak,
		pooled:              true,
	}
	resetInterpreter(interpreter, tvm, cfg)
	return tvm
}

// ReleaseTVM returns a production TVM's control structs after its Logs and
// InternalTransactions have been transferred to the caller. The result slices
// keep their own backing storage alive; clearing these references does not
// mutate result data. Traced and otherwise non-pooled instances are untouched.
func ReleaseTVM(tvm *TVM) {
	if tvm == nil || !tvm.pooled {
		return
	}
	interpreter := tvm.interpreter
	internalTxHashStack := tvm.internalTxHashStack[:0]
	nestedReturns := tvm.nestedReturns
	legacyStoragePool := tvm.legacyStoragePool
	keccak := tvm.keccak
	if legacyStoragePool != nil && (legacyStoragePool.depth != 0 ||
		len(legacyStoragePool.active) != 0 ||
		len(legacyStoragePool.caches) != 0 ||
		len(legacyStoragePool.journal) != 0 ||
		len(legacyStoragePool.touchedStack) != 0 ||
		legacyStoragePool.lastCache != nil) {
		legacyStoragePool.resetAll()
	}
	*interpreter = Interpreter{}
	*tvm = TVM{
		interpreter:         interpreter,
		internalTxHashStack: internalTxHashStack,
		nestedReturns:       nestedReturns,
		legacyStoragePool:   legacyStoragePool,
		keccak:              keccak,
	}
	tvmPool.Put(tvm)
}

// SetDB sets the rawdb store used for access to per-contract state
// (ContractState for dynamic energy factor tracking, etc.).
func (tvm *TVM) SetDB(db KVReadWriter) {
	tvm.DB = db
}

// SetRootTransactionID sets the top-level transaction id used by java-tron
// for CREATE address derivation: keccak(rootTxID || int64 nonce), last 20
// bytes with the TRON prefix.
func (tvm *TVM) SetRootTransactionID(id tcommon.Hash) {
	tvm.RootTxID = id
}

// SetBlackholeAddress sets the genesis Blackhole account address for this
// chain. java-tron reads it from genesis, so custom networks cannot rely on a
// global constant.
func (tvm *TVM) SetBlackholeAddress(addr tcommon.Address) {
	tvm.BlackholeAddress = addr
}

func (tvm *TVM) blackholeAddress() tcommon.Address {
	if tvm != nil && !tvm.BlackholeAddress.IsEmpty() {
		return tvm.BlackholeAddress
	}
	if tvm != nil && tvm.GenesisHash != (tcommon.Hash{}) {
		return params.BlackholeAddressForGenesisHash(tvm.GenesisHash)
	}
	return params.BlackholeAddress
}

// maybeCreateNormalAccountForValueTransfer mirrors java-tron
// `Program.createAccountIfNotExist` (Program.java:1874-1882) which is invoked
// from `Program.callToAddress` (1083) and `Program.suicide`/`suicide2`
// (483, 555) before the value transfer. The path is gated on
// `VMConfig.allowTvmSolidity059()`; the underlying
// `RepositoryImpl.createNormalAccount` (RepositoryImpl.java:1103-1114)
// stamps `Account.create_time = latestBlockHeaderTimestamp` and, when
// `AllowMultiSign` is set, installs default Owner/Active permissions.
//
// No-op if Solidity059 is off, the account already exists, or DP is nil
// (test paths that don't exercise this fork).
func (tvm *TVM) maybeCreateNormalAccountForValueTransfer(addr tcommon.Address) {
	if !tvm.cfg.Solidity059 {
		return
	}
	if tvm.DynProps == nil {
		return
	}
	if tvm.StateDB.AccountExists(addr) {
		return
	}
	tvm.StateDB.CreateAccountWithTime(addr, corepb.AccountType_Normal, tvm.DynProps.LatestBlockHeaderTimestamp())
	if tvm.DynProps.AllowMultiSign() {
		tvm.StateDB.ApplyDefaultAccountPermissions(addr, tvm.DynProps)
	}
}

// addBalanceLikeJava mirrors RepositoryImpl.addBalance for TVM paths that can
// reach the repository method without a preceding contract validator. The
// repository creates a missing plain account even for a zero delta, rejects a
// debit larger than the current balance, and uses Math.addExact for the final
// signed addition. Most ordinary transfer paths validate these conditions
// first; SELFDESTRUCT's same-beneficiary and frozen-inheritance legs do not.
func (tvm *TVM) addBalanceLikeJava(addr tcommon.Address, value int64) error {
	if !tvm.StateDB.AccountExists(addr) {
		tvm.StateDB.CreateAccount(addr, corepb.AccountType_Normal)
	}
	balance := tvm.StateDB.GetBalance(addr)
	if value == 0 {
		return nil
	}
	// Deliberately use int64 negation here. Java's `-value` has the same
	// two's-complement wrap for Long.MIN_VALUE before this comparison.
	if value < 0 && balance < -value {
		return fmt.Errorf("%x insufficient balance", addr.Bytes())
	}
	if (value > 0 && balance > math.MaxInt64-value) ||
		(value < 0 && balance < math.MinInt64-value) {
		return errors.New("long overflow")
	}
	tvm.StateDB.AddBalance(addr, value)
	return nil
}

// validateAndPrepareTRXEndowment mirrors java-tron Program.callToAddress's
// value-transfer validation. Before allow_tvm_solidity059, a missing ordinary
// recipient is a validation failure rather than an implicitly-created empty
// account. Before allow_tvm_constantinople that failure is an uncaught
// BytecodeExecutionException (UNKNOWN + spend-all); after Constantinople it is
// a TransferException (TRANSFER_FAILED + message-energy refund). Solidity059
// explicitly creates the recipient before validation and therefore succeeds.
//
// The caller checks its own balance first, matching Program.callToAddress's
// early soft-failure path. Any account creation here is protected by the CALL
// snapshot and is reverted by the caller on a later error.
func (tvm *TVM) validateAndPrepareTRXEndowment(caller, addr tcommon.Address, value int64, isPrecompile bool) error {
	if caller == addr {
		// Program.callToAddress catches the self-transfer validation failure as
		// a BytecodeExecutionException before ALLOW_TVM_CONSTANTINOPLE. Only
		// after that proposal does java-tron promote it to TransferException.
		if !tvm.cfg.Constantinople {
			return validationError{reason: "Cannot transfer TRX to yourself."}
		}
		return ErrTransferFailed
	}

	if isPrecompile {
		return tvm.validatePrecompileEndowment(addr, value)
	}

	tvm.maybeCreateNormalAccountForValueTransfer(addr)
	if !tvm.StateDB.AccountExists(addr) {
		if !tvm.cfg.Constantinople {
			return validationError{reason: "Validate InternalTransfer error, no ToAccount. And not allowed to create an account in a smartContract."}
		}
		return transferValidationError{
			reason: "Validate InternalTransfer error, no ToAccount. And not allowed to create an account in a smartContract.",
		}
	}
	if tvm.StateDB.GetBalance(addr) > math.MaxInt64-value {
		if !tvm.cfg.Constantinople {
			return validationError{reason: "long overflow"}
		}
		return transferValidationError{reason: "long overflow"}
	}
	return nil
}

// validatePrecompileEndowment mirrors the transfer leg of java-tron
// Program.callToPrecompiledAddress for a TRX endowment: MUtil.transfer ->
// VMUtils.validateForSmartContract requires the TARGET account to already
// exist ("Validate InternalTransfer error, no ToAccount...") and the credit
// not to overflow long. Precompile addresses normally have no account and
// are never auto-created on this path, so a value-bearing CALL into one
// throws BytecodeExecutionException("transfer failure") in java — which is
// not a TransferException, so VM.play spends ALL energy and the receipt
// records UNKNOWN (Nile block 18,112,819, contract "Test".test(address(2))).
// Returns nil for non-precompile targets; java's ordinary-address path is
// handled separately by validateAndPrepareTRXEndowment, including the
// Solidity059 account-creation gate.
func (tvm *TVM) validatePrecompileEndowment(addr tcommon.Address, value int64) error {
	if !tvm.StateDB.AccountExists(addr) {
		return ErrPrecompileTransferFailure
	}
	if tvm.StateDB.GetBalance(addr) > math.MaxInt64-value {
		return ErrPrecompileTransferFailure
	}
	return nil
}

// transferDelegatedResourceToInheritor mirrors java-tron
// Program.transferDelegatedResourceToInheritor (Program.java:588-618), invoked
// from suicide()/suicide2() when allow_tvm_freeze is active. It releases the
// destroyed contract's V1 frozen bandwidth (the first frozen slot only, per
// java's getFrozenList().get(0) guarded by getFrozenCount() != 0) and its V1
// frozen energy from the global total_net_weight/total_energy_weight, credits
// their summed balance to the inheritor, and — only under
// allow_tvm_selfdestruct_restriction — zeroes the owner's frozen slots in place
// (clearOwnerFreeze). The caller decides the inheritor: the blackhole address
// when owner == obtainer, otherwise the obtainer.
//
// Omitting this release is what drifted go-tron's total_energy_weight above
// java-tron's and over-billed contract-origin energy at Nile block 19,716,962.
func (tvm *TVM) transferDelegatedResourceToInheritor(owner, inheritor tcommon.Address) error {
	ownerAccount := tvm.StateDB.GetAccount(owner)
	if ownerAccount == nil {
		return nil
	}

	var frozenBalanceForBandwidth int64
	if frozen := ownerAccount.FrozenBandwidthList(); len(frozen) != 0 {
		frozenBalanceForBandwidth = frozen[0].FrozenBalance
	}
	frozenBalanceForEnergy := ownerAccount.FrozenEnergyAmount()

	// Journaled so a reverting frame rolls the release back, matching java's
	// discardable Repository (see StateDB.AddResourceWeightJournaled).
	tvm.StateDB.AddResourceWeightJournaled(tvm.DynProps, corepb.ResourceCode_BANDWIDTH, -frozenBalanceForBandwidth/tvmTRXPrecision)
	tvm.StateDB.AddResourceWeightJournaled(tvm.DynProps, corepb.ResourceCode_ENERGY, -frozenBalanceForEnergy/tvmTRXPrecision)
	if optimizeVotePowerState(tvm) && (frozenBalanceForBandwidth > 0 || frozenBalanceForEnergy > 0) {
		tvm.StateDB.InvalidateOldTronPower(owner)
	}
	// RepositoryImpl.addBalance creates a missing account before its value==0
	// early return, so this call is observable even for a zero frozen sum on a
	// pre-Solidity059 path. It also applies signed imported/malformed values and
	// can fail on an insufficient debit; do not reduce this to a positive-only
	// credit.
	if err := tvm.addBalanceLikeJava(inheritor, frozenBalanceForBandwidth+frozenBalanceForEnergy); err != nil {
		return err
	}
	// Program.transferDelegatedResourceToInheritor (Program.java:688-693)
	// unconditionally calls repo.addBalance(inheritorAddr, inheritedBalance)
	// (putting inheritor even when 0) and under SelfdestructRestrict calls
	// repo.updateAccount(ownerAddr, ownerCapsule).
	tvm.StateDB.MarkJavaAccountStorePut(inheritor)

	if tvm.cfg.SelfdestructRestrict {
		tvm.StateDB.ClearV1Freeze(owner)
		tvm.StateDB.MarkJavaAccountStorePut(owner)
	}
	return nil
}

// transferFrozenV2BalanceToInheritor mirrors java-tron
// Program.transferFrozenV2BalanceToInheritor (Program.java:620-681), invoked
// from suicide()/suicide2() when allow_tvm_freeze_v2 (Stake 2.0) is active. It
// moves the destroyed contract's self-frozen V2 balances (BANDWIDTH/ENERGY/
// TRON_POWER) to the inheritor, folds the owner's recovered resource usage into
// the inheritor's recovery window (unDelegateIncrease), withdraws any expired
// pending V2 unfreeze to the inheritor's liquid balance, and clears the owner's
// V2 freeze/usage/window/unfreeze state (clearOwnerFreezeV2). Unlike the V1
// release the global total_net_weight/total_energy_weight is left untouched: the
// frozen weight follows the balance to the inheritor. Returns the expired
// unfreeze balance, which the caller adds to the suicide internal-tx value.
func (tvm *TVM) transferFrozenV2BalanceToInheritor(owner, inheritor tcommon.Address) int64 {
	ownerAccount := tvm.StateDB.GetAccount(owner)
	if ownerAccount == nil {
		return 0
	}
	// java reads inheritorCapsule = repo.getAccount(inheritor) after the obtainer
	// was materialised by createAccountIfNotExist in the balance-transfer step
	// (always active alongside allow_tvm_freeze_v2). Ensure it exists so the
	// frozen-V2 move and the usage fold are not silently dropped: AddFreezeV2 and
	// the fold no-op on a missing account, unlike AddBalance which GetOrCreates.
	tvm.maybeCreateNormalAccountForValueTransfer(inheritor)

	hasFrozenV2 := ownerAccount.GetFrozenV2Amount(corepb.ResourceCode_BANDWIDTH) > 0 ||
		ownerAccount.GetFrozenV2Amount(corepb.ResourceCode_ENERGY) > 0 ||
		ownerAccount.GetFrozenV2Amount(corepb.ResourceCode_TRON_POWER) > 0

	var (
		hasWeightsBefore bool
		weightsBefore    [3]int64
	)
	if tvm.cfg.TvmResourceOptimization && hasFrozenV2 {
		weightsBefore = tvm.frozenV2WeightsPair(owner, inheritor)
		hasWeightsBefore = true
	}

	if optimizeVotePowerState(tvm) && hasFrozenV2 {
		tvm.StateDB.InitializeOldTronPowerIfNeeded(inheritor)
		tvm.StateDB.InvalidateOldTronPower(owner)
	}

	// 1. Move the owner's self-frozen V2 balances to the inheritor (java
	//    getFrozenV2List().forEach addFrozenBalanceForXxxV2).
	for _, resource := range []corepb.ResourceCode{
		corepb.ResourceCode_BANDWIDTH,
		corepb.ResourceCode_ENERGY,
		corepb.ResourceCode_TRON_POWER,
	} {
		if amount := ownerAccount.GetFrozenV2Amount(resource); amount > 0 {
			tvm.StateDB.AddFreezeV2(inheritor, resource, amount)
		}
	}

	// 2. Fold the owner's recovered usage windows into the inheritor
	//    (updateUsageForDelegated/updateUsage + unDelegateIncrease).
	now := tvm.ResourceTime()
	delegation.MergeUsageToInheritor(tvm.StateDB, tvm.DynProps, owner, inheritor, corepb.ResourceCode_BANDWIDTH, now)
	delegation.MergeUsageToInheritor(tvm.StateDB, tvm.DynProps, owner, inheritor, corepb.ResourceCode_ENERGY, now)

	// 3. Withdraw the owner's expired pending V2 unfreezes to the inheritor.
	var expireUnfrozenBalance int64
	nowTimestamp := tvm.DynProps.LatestBlockHeaderTimestamp()
	for _, u := range ownerAccount.UnfrozenV2() {
		if u.UnfreezeAmount > 0 && u.UnfreezeExpireTime <= nowTimestamp {
			expireUnfrozenBalance += u.UnfreezeAmount
		}
	}
	if expireUnfrozenBalance > 0 {
		tvm.StateDB.AddBalance(inheritor, expireUnfrozenBalance)
		tvm.Nonce++
		tvm.addInternalTransaction(owner, inheritor, expireUnfrozenBalance, nil, "withdrawExpireUnfreezeWhileSuiciding", 0, 0)
	}

	// 4. clearOwnerFreezeV2: zero the owner's V2 freeze/usage/window/unfreeze.
	tvm.StateDB.ClearV2Freeze(owner)
	// Program.transferFrozenV2BalanceToInheritor (Program.java:778-779)
	// unconditionally invokes repo.updateAccount(owner) and
	// repo.updateAccount(inheritor), refreshing both leaves in accountTrie.
	tvm.StateDB.MarkJavaAccountStorePut(owner)
	tvm.StateDB.MarkJavaAccountStorePut(inheritor)
	if hasWeightsBefore {
		weightsAfter := tvm.frozenV2WeightsPair(owner, inheritor)
		if d := weightsAfter[0] - weightsBefore[0]; d != 0 {
			tvmAddResourceWeight(tvm, corepb.ResourceCode_BANDWIDTH, d)
		}
		if d := weightsAfter[1] - weightsBefore[1]; d != 0 {
			tvmAddResourceWeight(tvm, corepb.ResourceCode_ENERGY, d)
		}
		if d := weightsAfter[2] - weightsBefore[2]; d != 0 {
			tvmAddResourceWeight(tvm, corepb.ResourceCode_TRON_POWER, d)
		}
	}
	return expireUnfrozenBalance
}

func (tvm *TVM) frozenV2WeightsPair(source, beneficiary tcommon.Address) [3]int64 {
	weights := [3]int64{
		tvmFrozenV2WithDelegatedWeight(tvm.StateDB, source, corepb.ResourceCode_BANDWIDTH),
		tvmFrozenV2WithDelegatedWeight(tvm.StateDB, source, corepb.ResourceCode_ENERGY),
		tvmFrozenV2WithDelegatedWeight(tvm.StateDB, source, corepb.ResourceCode_TRON_POWER),
	}
	if source != beneficiary {
		bWeights := [3]int64{
			tvmFrozenV2WithDelegatedWeight(tvm.StateDB, beneficiary, corepb.ResourceCode_BANDWIDTH),
			tvmFrozenV2WithDelegatedWeight(tvm.StateDB, beneficiary, corepb.ResourceCode_ENERGY),
			tvmFrozenV2WithDelegatedWeight(tvm.StateDB, beneficiary, corepb.ResourceCode_TRON_POWER),
		}
		for i := range weights {
			if (bWeights[i] > 0 && weights[i] > math.MaxInt64-bWeights[i]) ||
				(bWeights[i] < 0 && weights[i] < math.MinInt64-bWeights[i]) {
				panic(&tcommon.ArithmeticOverflowError{Operation: "frozenV2Weights"})
			}
			weights[i] += bWeights[i]
		}
	}
	return weights
}

// canSelfDestruct mirrors java-tron OperationActions.suicideAction/suicideAction2's
// canSuicide()/canSuicide2() guard (Program.java): a contract still holding frozen
// resources cannot self-destruct — the SELFDESTRUCT reverts. oldSuicide selects
// canSuicide() (only the delegated-V1 check) vs canSuicide2() (also rejects the
// owner's OWN unexpired V1 frozen bandwidth/energy). Both additionally run the V2
// check (allow_tvm_freeze_v2): reject any delegated-V2 balance or unexpired pending
// V2 unfreeze. Returns true (allowed) when the relevant forks are inactive. Without
// this guard go-tron destroys a contract java would revert, and reaches the
// inheritor-transfer with non-zero delegated balance java never sees.
func (tvm *TVM) canSelfDestruct(owner tcommon.Address, oldSuicide bool) bool {
	acct := tvm.StateDB.GetAccount(owner)
	if acct == nil {
		return true
	}
	var now int64
	if tvm.DynProps != nil {
		now = tvm.DynProps.LatestBlockHeaderTimestamp()
	}
	if tvm.cfg.Freeze {
		if !oldSuicide {
			// canSuicide2 (freezeV1Check): reject the owner's own unexpired V1 frozen.
			for _, f := range acct.FrozenBandwidthList() {
				if f.GetExpireTime() > now {
					return false
				}
			}
			if acct.FrozenEnergyAmount() > 0 && acct.FrozenEnergyExpireTime() > now {
				return false
			}
		}
		// canSuicide and canSuicide2: reject delegated V1.
		if acct.DelegatedFrozenBandwidth() != 0 || acct.DelegatedFrozenEnergy() != 0 {
			return false
		}
	}
	if tvm.cfg.StakingV2 {
		// freezeV2Check (allow_tvm_freeze_v2): reject delegated V2 + unexpired V2 unfreeze.
		if acct.DelegatedFrozenV2BalanceForBandwidth() != 0 || acct.DelegatedFrozenV2BalanceForEnergy() != 0 {
			return false
		}
		for _, u := range acct.UnfrozenV2() {
			if u.GetUnfreezeExpireTime() > now {
				return false
			}
		}
	}
	return true
}

// Create deploys a new contract.
func (tvm *TVM) Create(caller tcommon.Address, code []byte, energy uint64, value int64) ([]byte, tcommon.Address, uint64, error) {
	if tvm.atMaxCallDepth() {
		return nil, tcommon.Address{}, energy, ErrDepthExceeded
	}
	// Match java-tron Program.createContractImpl: check senderBalance < endowment
	// BEFORE increaseNonce() so an unfunded CREATE does not shift subsequent addresses.
	if value > 0 && tvm.StateDB.GetBalance(caller) < value {
		return nil, tcommon.Address{}, energy, ErrInsufficientBalance
	}

	contractAddr := tvm.createAddress(tvm.Nonce)

	return tvm.create(caller, contractAddr, code, energy, value, 0, 0, true, false, nil, tvm.defaultCreateVersion(caller))
}

func (tvm *TVM) createWithVersion(caller tcommon.Address, code []byte, energy uint64, value int64, version int32) ([]byte, tcommon.Address, uint64, error) {
	if tvm.atMaxCallDepth() {
		return nil, tcommon.Address{}, energy, ErrDepthExceeded
	}
	if value > 0 && tvm.StateDB.GetBalance(caller) < value {
		return nil, tcommon.Address{}, energy, ErrInsufficientBalance
	}

	contractAddr := tvm.createAddress(tvm.Nonce)

	return tvm.create(caller, contractAddr, code, energy, value, 0, 0, true, false, nil, version)
}

// CreateAt deploys a top-level contract at a caller-supplied address. TRON
// external CreateSmartContract transactions derive the address from the
// transaction raw-data hash and owner address in the actuator, while VM CREATE
// opcodes continue to use Create's nonce-based derivation.
func (tvm *TVM) CreateAt(caller, contractAddr tcommon.Address, code []byte, energy uint64, value int64) ([]byte, tcommon.Address, uint64, error) {
	if tvm.Depth > maxCallDepth {
		return nil, tcommon.Address{}, energy, ErrDepthExceeded
	}
	return tvm.create(caller, contractAddr, code, energy, value, 0, 0, false, false, nil, 0)
}

// CreateAtWithToken deploys a top-level contract with TRC-10 message context.
// External CreateSmartContract transactions in java-tron transfer call_value
// and call_token_value to the new contract before constructor execution, and
// ProgramInvoke exposes tokenId/tokenValue through CALLTOKENID/CALLTOKENVALUE.
func (tvm *TVM) CreateAtWithToken(caller, contractAddr tcommon.Address, code []byte, energy uint64, value int64, tokenID int64, tokenValue int64) ([]byte, tcommon.Address, uint64, error) {
	if tvm.Depth > maxCallDepth {
		return nil, tcommon.Address{}, energy, ErrDepthExceeded
	}
	return tvm.create(caller, contractAddr, code, energy, value, tokenID, tokenValue, false, false, nil, 0)
}

// CreateAtWithTokenAndContract deploys a top-level contract after preloading
// the SmartContract metadata that java-tron exposes during constructor
// execution.
func (tvm *TVM) CreateAtWithTokenAndContract(caller, contractAddr tcommon.Address, code []byte, energy uint64, value int64, tokenID int64, tokenValue int64, contractMeta *contractpb.SmartContract) ([]byte, tcommon.Address, uint64, error) {
	if tvm.Depth > maxCallDepth {
		return nil, tcommon.Address{}, energy, ErrDepthExceeded
	}
	return tvm.create(caller, contractAddr, code, energy, value, tokenID, tokenValue, false, false, contractMeta, 0)
}

// Create2 deploys a new contract with a deterministic address.
func (tvm *TVM) Create2(caller tcommon.Address, code []byte, energy uint64, value int64, salt [32]byte) ([]byte, tcommon.Address, uint64, error) {
	if (tvm.cfg.Compatibility || tvm.cfg.Osaka) && tvm.Depth > maxCallDepth {
		return nil, tcommon.Address{}, energy, ErrDepthExceeded
	}
	if value > 0 && tvm.StateDB.GetBalance(caller) < value {
		return nil, tcommon.Address{}, energy, ErrInsufficientBalance
	}

	contractAddr := create2Address(caller, code, salt)

	return tvm.create(caller, contractAddr, code, energy, value, 0, 0, true, true, nil, tvm.defaultCreateVersion(caller))
}

func (tvm *TVM) create2WithVersion(caller, addressSeed tcommon.Address, code []byte, energy uint64, value int64, salt [32]byte, version int32) ([]byte, tcommon.Address, uint64, error) {
	if (tvm.cfg.Compatibility || tvm.cfg.Osaka) && tvm.Depth > maxCallDepth {
		return nil, tcommon.Address{}, energy, ErrDepthExceeded
	}
	if value > 0 && tvm.StateDB.GetBalance(caller) < value {
		return nil, tcommon.Address{}, energy, ErrInsufficientBalance
	}

	contractAddr := create2Address(addressSeed, code, salt)

	return tvm.create(caller, contractAddr, code, energy, value, 0, 0, true, true, nil, version)
}

func create2Address(seed tcommon.Address, code []byte, salt [32]byte) tcommon.Address {
	codeHash := keccak256(code)
	hash := keccak256Parts(seed[:], salt[:], codeHash[:])

	var contractAddr tcommon.Address
	contractAddr[0] = 0x41
	copy(contractAddr[1:], hash[12:32])
	return contractAddr
}

func (tvm *TVM) createAddress(nonce uint64) tcommon.Address {
	var nonceBytes [8]byte
	binary.BigEndian.PutUint64(nonceBytes[:], nonce)
	hash := keccak256Parts(tvm.RootTxID[:], nonceBytes[:])

	var addr tcommon.Address
	addr[0] = 0x41
	copy(addr[1:], hash[12:])
	return addr
}

func createValidationError(caller, addr tcommon.Address) error {
	if caller == addr {
		return validationError{reason: "Cannot transfer TRX to yourself."}
	}
	return validationError{reason: "long overflow"}
}

func (tvm *TVM) create(caller tcommon.Address, contractAddr tcommon.Address, code []byte, energy uint64, value int64, tokenID int64, tokenValue int64, internal bool, isCreate2 bool, contractMeta *contractpb.SmartContract, contractVersion int32) (data []byte, newAddr tcommon.Address, leftover uint64, outErr error) {
	if tracer := tvm.cfg.Tracer; tracer != nil {
		createOp := CREATE
		if isCreate2 {
			createOp = CREATE2
		}
		tvm.captureFrameStart(tracer, createOp, caller, contractAddr, true, code, energy, value)
		defer func() { tvm.captureFrameEnd(tracer, data, energy-leftover, outErr) }()
	}
	if hook := tvm.cfg.CallTraceHook; hook != nil {
		createOp := CREATE
		if isCreate2 {
			createOp = CREATE2
		}
		depth := tvm.Depth
		hook(CallTraceEvent{
			Kind:     CallTraceFrameEnter,
			Op:       createOp,
			Depth:    depth,
			From:     caller,
			To:       contractAddr,
			IsCreate: true,
		})
		defer func() {
			hook(CallTraceEvent{
				Kind:     CallTraceFrameExit,
				Op:       createOp,
				Depth:    depth,
				From:     caller,
				To:       contractAddr,
				IsCreate: true,
				Failed:   outErr != nil,
			})
		}()
	}
	var legacyCompleted bool
	snap := tvm.StateDB.Snapshot()
	defer tvm.revertNewContractsOnError(len(tvm.newContractLog), &outErr)
	if !tvm.cfg.OptimizeStorage {
		legacyMark := tvm.pushLegacyStorageFrame()
		defer func() {
			tvm.finishLegacyStorageFrame(legacyMark, snap, &outErr, legacyCompleted)
		}()
	}
	logSnap := tvm.LogSnapshot()
	internalTxSnap := tvm.InternalTransactionSnapshot()

	if value > 0 && tvm.StateDB.GetBalance(caller) < value {
		tvm.RevertLogs(logSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		return nil, tcommon.Address{}, energy, ErrInsufficientBalance
	}
	if tokenValue > 0 && tokenID > 0 && tvm.StateDB.GetTRC10Balance(caller, tokenID) < tokenValue {
		tvm.RevertLogs(logSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		return nil, tcommon.Address{}, energy, ErrInsufficientBalance
	}
	var contractAlreadyExists bool
	if internal {
		// Mirror java-tron Program.createContractImpl (Program.java:894-900, 1961-1963):
		// pre-Constantinople collides on ANY existing account (existingAccount != null);
		// post-Constantinople checks contract metadata (deposit.getContract != null).
		contractAlreadyExists = tvm.StateDB.AccountExists(contractAddr)
		if tvm.cfg.Constantinople {
			contractAlreadyExists = contractAlreadyExists && tvm.StateDB.GetContract(contractAddr) != nil
		}
		// Program.createContractImpl runs VMUtils.validateForSmartContract on endowment > 0
		// BEFORE checking contractAlreadyExists (Program.java:935-945), throwing an uncaught
		// BytecodeExecutionException on self-transfer or int64 recipient balance overflow.
		if value > 0 {
			priorTargetBal := int64(0)
			if tvm.cfg.Constantinople {
				priorTargetBal = tvm.StateDB.GetBalance(contractAddr)
			}
			if caller == contractAddr || priorTargetBal > math.MaxInt64-value {
				tvm.RevertLogs(logSnap)
				tvm.StateDB.RevertToSnapshot(snap)
				return nil, tcommon.Address{}, 0, createValidationError(caller, contractAddr)
			}
		}
	} else {
		contractAlreadyExists = tvm.StateDB.AccountExists(contractAddr) && tvm.StateDB.IsContract(contractAddr)
		if value > 0 && (caller == contractAddr || tvm.StateDB.GetBalance(contractAddr) > math.MaxInt64-value) {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			if !tvm.cfg.Constantinople {
				return nil, tcommon.Address{}, 0, createValidationError(caller, contractAddr)
			}
			return nil, tcommon.Address{}, energy, ErrTransferFailed
		}
	}
	// Java increments immediately before recording the internal transaction.
	// A collision records a rejected transaction, a validation failure does not.
	if internal {
		tvm.Nonce++
	}
	if contractAlreadyExists {
		if internal {
			tvm.addInternalTransaction(caller, contractAddr, value, code, "create", 0, 0)
			tvm.rejectInternalTransactionsFrom(internalTxSnap)
		}
		tvm.RevertLogs(logSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		return nil, tcommon.Address{}, 0, ErrContractAlreadyExists
	}

	if internal {
		tvm.createInternalContractAccount(caller, contractAddr, isCreate2, contractVersion)
	} else {
		tvm.createExternalContractAccount(caller, contractAddr, contractMeta)
		if !tvm.cfg.Constantinople {
			tvm.StateDB.SetCode(contractAddr, legacyCreateContractCode(code))
		}
	}
	tvm.markNewContract(contractAddr)

	if value > 0 {
		if err := tvm.StateDB.SubBalance(caller, value); err != nil {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, tcommon.Address{}, energy, ErrInsufficientBalance
		}
		tvm.StateDB.AddBalance(contractAddr, value)
	}
	if tokenValue > 0 && tokenID > 0 {
		if err := tvm.StateDB.SubTRC10Balance(caller, tokenID, tokenValue); err != nil {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, tcommon.Address{}, energy, ErrInsufficientBalance
		}
		tvm.StateDB.AddTRC10Balance(contractAddr, tokenID, tokenValue)
	}

	var internalTx *corepb.InternalTransaction
	if internal {
		internalTx = tvm.addInternalTransaction(caller, contractAddr, value, code, "create", 0, 0)
	}

	contract := tvm.acquireCallFrame(caller, contractAddr, value, energy)
	defer tvm.releaseCallFrame(contract)
	contract.Version = tvm.contractVersion(contractAddr)
	if internalTx != nil {
		contract.InternalTxHash = tcommon.BytesToHash(internalTx.Hash)
	} else {
		contract.InternalTxHash = tvm.RootTxID
	}
	contract.TokenID.SetUint64(uint64(tokenID))
	contract.TokenValue = tokenValue
	contract.SetCode(contractAddr, code)

	penaltySnap := tvm.EnergyPenaltyTotal
	nonceSnap := tvm.Nonce
	var (
		ret []byte
		err error
	)
	// Match java-tron Program.java:1049-1064: only invoke VM.play and the
	// post-call CPU deadline check when initcode is non-empty.
	if !internal || len(code) > 0 {
		ret, err = tvm.runContract(contract)
		if internal && (errors.Is(err, ErrValidateForSmartContract) || errors.Is(err, ErrLegacyCreateEmptyCode)) {
			// VM.play inside this child constructor caught the exception and set
			// createResult.exception; normalize it so only this constructor aborts
			// and any enclosing parent CREATE/CREATE2 pushes 0 and continues.
			err = errExecutionFailed
		}
		if internal && tvm.cfg.TvmResourceOptimization && !tvm.cfg.Deadline.IsZero() && !isFatalVMError(err) && !errors.Is(err, ErrTraceTimeout) && time.Now().After(tvm.cfg.Deadline) {
			opName := "create"
			if isCreate2 {
				opName = "create2"
			}
			err = cpuTimeoutError("CPU timeout for '" + opName + "' operation executing")
		}
	}
	// java-tron before ALLOW_MULTI_SIGN stored even an empty constructor return
	// through DepositImpl.saveCode. Value(byte[], type) left Value.type nil for
	// empty input, and the subsequent commitCodeCache dereference raised a
	// message-less NullPointerException. VM.play normalized that to
	// "Unknown Exception". ALLOW_MULTI_SIGN initialized the empty Value's type
	// and removed the crash. Reproduce the legacy wrapper failure here; this is
	// an internal CREATE/CREATE2 quirk, not a top-level contract-deploy rule.
	if err == nil && internal && len(ret) == 0 && !tvm.cfg.MultiSign {
		err = ErrLegacyCreateEmptyCode
	}
	// Program.createContractImpl checks hReturn's EF prefix before handling a
	// constructor REVERT until Proposal 104 (ALLOW_TVM_RESOURCE_OPTIMIZATION /
	// #7105), which preserves constructor REVERT data starting with 0xEF while
	// retaining London rejection for normal code returns.
	if internal && err == ErrExecutionReverted && tvm.cfg.London && len(ret) != 0 && ret[0] == 0xEF && !tvm.cfg.TvmResourceOptimization {
		err = ErrInvalidCode
	}

	invalidDeploymentHashes := !internal && tvm.cfg.Constantinople && tvm.cfg.ValidateDeploymentHashes &&
		(len(contractMeta.GetCodeHash()) > 0 || len(contractMeta.GetTrxHash()) > 0)

	if err != nil {
		// Mirror VMActuator.java:207-231, 279-286: on non-REVERT, non-fatal top-level
		// constructor exceptions, HReturn is empty (saveCodeEnergy == 0 <= energyLeft),
		// so Java still enters checkContractHashFields and overrides the exception with
		// OutOfTimeException (burning 100% energy and burning EnergyFee).
		// TX_LAST_OP precedes deployment validation, including when a
		// pre-104 revert retains its original result classification.
		var prt *PostRevertTimeoutError
		if invalidDeploymentHashes && err != ErrExecutionReverted && !errors.As(err, &prt) && !isFatalVMError(err) &&
			!errors.Is(err, ErrTraceTimeout) && !errors.Is(err, ErrUnreproducibleJavaHashMapOrder) {
			err = deploymentHashTimeout
		}
		tvm.unwindFrameFailure(err, logSnap, internalTxSnap, internalTx != nil, penaltySnap, nonceSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		// java Program.createContractImpl refunds the constructor's remaining
		// energy only after handling its result. A REVERT continues to that
		// refundEnergyAfterVM call, but an INTERNAL CREATE/CREATE2 constructor
		// exception returns immediately after pushing zero in the parent. The
		// opcode must therefore consume all forwarded energy for transfer
		// failures even though CALL itself refunded message energy inside the
		// failed constructor frame.
		//
		// A top-level CreateSmartContract has no parent CREATE opcode. RuntimeImpl
		// surfaces its TransferException directly and bills only energy actually
		// executed. Mainnet block 12,897,681 tx 740da79d... used 79,537 of a
		// 500,000-energy limit; consuming the full limit overcharged 4,204,630
		// sun while retaining the same TRANSFER_FAILED result.
		if err == ErrExecutionReverted || (!internal && isTransferFailure(err)) {
			return ret, tcommon.Address{}, contract.Energy, err
		}
		var ptot *postTerminalOutOfTimeError
		if errors.As(err, &prt) || errors.As(err, &ptot) {
			return ret, tcommon.Address{}, 0, err
		}
		return nil, tcommon.Address{}, 0, err
	}

	depositCost := uint64(len(ret)) * EnergyCodeDeposit
	// A child deposit shortfall overrides the EF error. At entry Java keeps
	// that error unless a payable deposit reaches hash validation.
	if len(ret) != 0 && tvm.cfg.London && ret[0] == 0xEF &&
		(!internal || contract.Energy >= depositCost) &&
		(!invalidDeploymentHashes || contract.Energy < depositCost) {
		tvm.rejectInternalTransactionsFrom(internalTxSnap)
		tvm.RevertLogs(logSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		return ret, tcommon.Address{}, 0, ErrInvalidCode
	}

	preDepositLeft := contract.Energy
	if !contract.UseEnergy(depositCost) {
		tvm.rejectInternalTransactionsFrom(internalTxSnap)
		tvm.RevertLogs(logSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		if !internal {
			if tvm.cfg.IsConstantCall {
				leftover = preDepositLeft
			}
			return ret, tcommon.Address{}, leftover, codeDepositOutOfEnergyError{
				needEnergy: depositCost,
				leftEnergy: preDepositLeft,
			}
		}
		return nil, tcommon.Address{}, 0, ErrOutOfEnergy
	}
	tvm.addRawEnergyUsage(depositCost)

	if invalidDeploymentHashes {
		tvm.rejectInternalTransactionsFrom(internalTxSnap)
		if tvm.cfg.Osaka {
			tvm.RevertLogs(logSnap)
		}
		tvm.StateDB.RevertToSnapshot(snap)
		return ret, tcommon.Address{}, 0, deploymentHashTimeout
	}

	if internal || tvm.cfg.Constantinople {
		tvm.StateDB.SetCode(contractAddr, ret)
		if tvm.cfg.Constantinople {
			meta := tvm.StateDB.GetContract(contractAddr)
			if meta != nil {
				tvm.cacheContractCodeHash(contractAddr, meta, tvm.StateDB.GetCodeHash(contractAddr))
			}
		}
	}
	legacyCompleted = true
	return ret, contractAddr, contract.Energy, nil
}

func legacyCreateContractCode(ops []byte) []byte {
	for i := 0; i < len(ops); i++ {
		op := OpCode(ops[i])
		if op == RETURN && i+1 < len(ops) && OpCode(ops[i+1]) == STOP {
			code := make([]byte, len(ops)-i-2)
			copy(code, ops[i+2:])
			return code
		}
		if op >= PUSH1 && op <= PUSH32 {
			i += int(op-PUSH1) + 1
		}
	}
	return make([]byte, 32)
}

func (tvm *TVM) createInternalContractAccount(origin, contractAddr tcommon.Address, isCreate2 bool, contractVersion int32) {
	existed := tvm.StateDB.AccountExists(contractAddr)
	tvm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	if existed {
		// AccountCapsule.clearDelegatedResource builds AccountResource even
		// for a normal account that had no incoming energy delegation.
		tvm.StateDB.SetEnergyUsage(contractAddr, tvm.StateDB.GetEnergyUsage(contractAddr))
		tvm.StateDB.ClearAcquiredDelegatedResource(contractAddr)
	} else {
		tvm.StateDB.SetAccountName(contractAddr, "CreatedByContract")
	}

	meta := &contractpb.SmartContract{
		OriginAddress:              origin.Bytes(),
		ContractAddress:            contractAddr.Bytes(),
		ConsumeUserResourcePercent: 100,
	}
	if tvm.cfg.Compatibility {
		meta.Version = contractVersion
	}
	if isCreate2 {
		meta.TrxHash = tvm.RootTxID.Bytes()
	}
	tvm.StateDB.SetContract(contractAddr, meta)
}

func (tvm *TVM) createExternalContractAccount(origin, contractAddr tcommon.Address, contractMeta *contractpb.SmartContract) {
	tvm.StateDB.CreateAccount(contractAddr, corepb.AccountType_Contract)
	if contractMeta == nil {
		contractMeta = &contractpb.SmartContract{
			OriginAddress:              origin.Bytes(),
			ContractAddress:            contractAddr.Bytes(),
			ConsumeUserResourcePercent: 100,
		}
		if tvm.cfg.Compatibility {
			contractMeta.Version = 1
		}
	}
	if contractMeta.ContractAddress == nil {
		contractMeta.ContractAddress = contractAddr.Bytes()
	}
	tvm.StateDB.SetAccountName(contractAddr, contractMeta.GetName())
	tvm.StateDB.SetContract(contractAddr, contractMeta)
}

// Marks follow the child repository. A successful descendant remains visible
// only until an enclosing frame rolls back, including a legacy commit failure.
func (tvm *TVM) revertNewContractsOnError(mark int, outErr *error) {
	if *outErr == nil {
		return
	}
	for _, addr := range tvm.newContractLog[mark:] {
		delete(tvm.newContracts, addr)
	}
	tvm.newContractLog = tvm.newContractLog[:mark]
}

func (tvm *TVM) markNewContract(addr tcommon.Address) bool {
	if tvm.newContracts[addr] {
		return true
	}
	if tvm.newContracts == nil {
		tvm.newContracts = make(map[tcommon.Address]bool)
	}
	tvm.newContracts[addr] = true
	tvm.newContractLog = append(tvm.newContractLog, addr)
	return false
}

func (tvm *TVM) isNewContract(addr tcommon.Address) bool {
	return tvm.newContracts[addr]
}

// readCodeForCall loads contract bytecode and its hash for message-call frame
// setup. On untraced production paths it returns the zero-copy read-only cached
// slice; when a Tracer is attached it clones the bytes so third-party tracers
// inspecting ScopeContext.Contract.Code cannot mutate shared stateCodeCache.
func (tvm *TVM) readCodeForCall(addr tcommon.Address) ([]byte, tcommon.Hash) {
	code, codeHash := tvm.StateDB.GetCodeAndHashReadOnly(addr)
	if tvm.cfg.Tracer != nil && len(code) > 0 {
		code = bytes.Clone(code)
	}
	return code, codeHash
}

// Call executes a contract call.
func (tvm *TVM) Call(caller, addr tcommon.Address, input []byte, energy uint64, value int64) (data []byte, leftover uint64, outErr error) {
	return tvm.call(caller, addr, input, energy, value, true)
}

func (tvm *TVM) call(caller, addr tcommon.Address, input []byte, energy uint64, value int64, allowPrecompile bool) (data []byte, leftover uint64, outErr error) {
	// Before MultiSign, CALLTOKEN with token ID zero takes the TRX path.
	// Preserve the initiating opcode on all observability hooks.
	op := CALL
	if in := tvm.interpreter; in != nil && in.running && in.currentOp == CALLTOKEN {
		op = CALLTOKEN
	}
	if tracer := tvm.cfg.Tracer; tracer != nil {
		tvm.captureFrameStart(tracer, op, caller, addr, false, input, energy, value)
		if tt, ok := tracer.(TokenCallTracer); ok && op == CALLTOKEN {
			tt.CaptureCallToken(0, value)
		}
		defer func() { tvm.captureFrameEnd(tracer, data, energy-leftover, outErr) }()
	}
	var callTracePrecompile bool
	if hook := tvm.cfg.CallTraceHook; hook != nil {
		depth := tvm.Depth
		hook(CallTraceEvent{
			Kind:  CallTraceFrameEnter,
			Op:    op,
			Depth: depth,
			From:  caller,
			To:    addr,
		})
		defer func() {
			hook(CallTraceEvent{
				Kind:         CallTraceFrameExit,
				Op:           op,
				Depth:        depth,
				From:         caller,
				To:           addr,
				IsPrecompile: callTracePrecompile,
				Failed:       outErr != nil,
			})
		}()
	}
	if tvm.atMaxCallDepth() {
		return nil, energy, ErrDepthExceeded
	}

	var legacyCompleted bool
	snap := tvm.StateDB.Snapshot()
	defer tvm.revertNewContractsOnError(len(tvm.newContractLog), &outErr)
	if !tvm.cfg.OptimizeStorage {
		legacyMark := tvm.pushLegacyStorageFrame()
		defer func() {
			tvm.finishLegacyStorageFrame(legacyMark, snap, &outErr, legacyCompleted)
		}()
	}
	logSnap := tvm.LogSnapshot()
	internalTxSnap := tvm.InternalTransactionSnapshot()

	p := tvm.resolveFramePrecompile(addr, allowPrecompile)
	callTracePrecompile = p != nil
	if value > 0 {
		if tvm.StateDB.GetBalance(caller) < value {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, energy, ErrInsufficientBalance
		}
		if err := tvm.validateAndPrepareTRXEndowment(caller, addr, value, p != nil); err != nil {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			if errors.Is(err, ErrValidateForSmartContract) || errors.Is(err, ErrPrecompileTransferFailure) {
				return nil, 0, err
			}
			return nil, energy, err
		}
		if err := tvm.StateDB.SubBalance(caller, value); err != nil {
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, energy, ErrInsufficientBalance
		}
		tvm.StateDB.AddBalance(addr, value)
	}

	// Check for precompiled contract
	if p != nil {
		ret, energyUsed, success, err := runPrecompile(tvm, op, p, caller, addr, input, energy)
		if err != nil {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, 0, err
		}
		if !success {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return ret, 0, errPrecompileFailure
		}
		remaining := energy - energyUsed
		legacyCompleted = true
		return ret, remaining, nil
	}

	if tvm.Depth > 0 {
		tvm.Nonce++
	}
	var internalTx *corepb.InternalTransaction
	if tvm.Depth > 0 {
		internalTx = tvm.addInternalTransaction(caller, addr, value, input, "call", 0, 0)
	}
	code, codeHash := tvm.readCodeForCall(addr)
	if len(code) == 0 {
		legacyCompleted = true
		return nil, energy, nil
	}

	contract := tvm.acquireCallFrame(caller, addr, value, energy)
	defer tvm.releaseCallFrame(contract)
	contract.Version = tvm.contractVersion(addr)
	if internalTx != nil {
		contract.InternalTxHash = tcommon.BytesToHash(internalTx.Hash)
	} else {
		contract.InternalTxHash = tvm.RootTxID
	}
	contract.CodeHash = codeHash // reuse state's keccak(code) to key the jumpdest cache
	contract.SetCode(addr, code)
	contract.SetInput(input)
	contract.reuseReturnBuffer = tvm.Depth > 0

	penaltySnap := tvm.EnergyPenaltyTotal
	nonceSnap := tvm.Nonce
	ret, err := tvm.runContract(contract)
	if tvm.Depth > 0 && tvm.cfg.TvmResourceOptimization && !tvm.cfg.Deadline.IsZero() && !isFatalVMError(err) && !errors.Is(err, ErrTraceTimeout) && time.Now().After(tvm.cfg.Deadline) {
		err = cpuTimeoutError("CPU timeout for 'CALL' operation executing")
	}

	tvm.interpreter.returnData = ret

	if err != nil {
		tvm.unwindFrameFailure(err, logSnap, internalTxSnap, internalTx != nil, penaltySnap, nonceSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		if err == ErrExecutionReverted {
			return ret, contract.Energy, err
		}
		// A transfer failure aborts only the frame that raised it. java-tron
		// surfaces TRANSFER_FAILED solely when that frame is the entry frame
		// (RuntimeImpl maps the entry result's TransferException); for a nested
		// frame VM.play stores the exception in the child result and the caller's
		// CALL opcode pushes 0 (Program.java:1157-1168) and continues, billed the
		// full forwarded energy with no refund. Only surface it at Depth 0;
		// otherwise hand back a childCallFailure so the caller's opCall pushes 0.
		// (Nile 23,077,310 tx a5580051… expected REVERT, not TRANSFER_FAILED.)
		if isTransferFailure(err) && tvm.Depth == 0 {
			return ret, contract.Energy, err
		}
		if tvm.Depth == 0 {
			var prt *PostRevertTimeoutError
			var ptot *postTerminalOutOfTimeError
			if errors.As(err, &prt) || errors.As(err, &ptot) {
				return ret, 0, err
			}
			return nil, 0, err
		}
		return nil, 0, childCallFailure(err)
	}
	legacyCompleted = true
	return ret, contract.Energy, nil
}

// CallToken executes a contract call with a TRC-10 token transfer.
func (tvm *TVM) CallToken(caller, addr tcommon.Address, input []byte, energy uint64, value int64, tokenID int64, tokenValue int64) (data []byte, leftover uint64, outErr error) {
	return tvm.callToken(caller, addr, input, energy, value, uint256.Int{uint64(tokenID)}, tokenValue, true)
}

func (tvm *TVM) callToken(caller, addr tcommon.Address, input []byte, energy uint64, value int64, tokenWord uint256.Int, tokenValue int64, allowPrecompile bool) (data []byte, leftover uint64, outErr error) {
	tokenID := int64(tokenWord.Uint64())
	if tracer := tvm.cfg.Tracer; tracer != nil {
		tvm.captureFrameStart(tracer, CALLTOKEN, caller, addr, false, input, energy, value)
		if tt, ok := tracer.(TokenCallTracer); ok {
			tt.CaptureCallToken(tokenID, tokenValue)
		}
		defer func() { tvm.captureFrameEnd(tracer, data, energy-leftover, outErr) }()
	}
	var callTracePrecompile bool
	if hook := tvm.cfg.CallTraceHook; hook != nil {
		depth := tvm.Depth
		hook(CallTraceEvent{
			Kind:  CallTraceFrameEnter,
			Op:    CALLTOKEN,
			Depth: depth,
			From:  caller,
			To:    addr,
		})
		defer func() {
			hook(CallTraceEvent{
				Kind:         CallTraceFrameExit,
				Op:           CALLTOKEN,
				Depth:        depth,
				From:         caller,
				To:           addr,
				IsPrecompile: callTracePrecompile,
				Failed:       outErr != nil,
			})
		}()
	}
	if tvm.atMaxCallDepth() {
		return nil, energy, ErrDepthExceeded
	}

	var legacyCompleted bool
	snap := tvm.StateDB.Snapshot()
	defer tvm.revertNewContractsOnError(len(tvm.newContractLog), &outErr)
	if !tvm.cfg.OptimizeStorage {
		legacyMark := tvm.pushLegacyStorageFrame()
		defer func() {
			tvm.finishLegacyStorageFrame(legacyMark, snap, &outErr, legacyCompleted)
		}()
	}
	logSnap := tvm.LogSnapshot()
	internalTxSnap := tvm.InternalTransactionSnapshot()

	p := tvm.resolveFramePrecompile(addr, allowPrecompile)
	isPrecompile := p != nil
	callTracePrecompile = isPrecompile
	if value > 0 {
		if tvm.StateDB.GetBalance(caller) < value {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, energy, ErrInsufficientBalance
		}
		if err := tvm.validateAndPrepareTRXEndowment(caller, addr, value, isPrecompile); err != nil {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			if errors.Is(err, ErrValidateForSmartContract) || errors.Is(err, ErrPrecompileTransferFailure) {
				return nil, 0, err
			}
			return nil, energy, err
		}
		if err := tvm.StateDB.SubBalance(caller, value); err != nil {
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, energy, ErrInsufficientBalance
		}
		tvm.StateDB.AddBalance(addr, value)
	}
	if tokenValue > 0 {
		if !isPrecompile {
			tvm.maybeCreateNormalAccountForValueTransfer(addr)
		}
		if tvm.StateDB.GetTRC10Balance(caller, tokenID) < tokenValue {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, energy, ErrInsufficientBalance
		}
		// Program checks the sender balance before VMUtils validates the
		// transfer. Only ordinary post-Constantinople calls refund on rejection.
		var reason string
		switch {
		case caller == addr:
			reason = "Cannot transfer asset to yourself."
		case tokenID <= 0:
			reason = "not valid token id"
		case !tvm.StateDB.HasAssetIssue(tokenID):
			reason = "No asset !"
		case !tvm.StateDB.AccountExists(addr):
			reason = "Validate InternalTransfer error, no ToAccount. And not allowed to create account in smart contract."
		case tvm.StateDB.GetTRC10Balance(addr, tokenID) > math.MaxInt64-tokenValue:
			reason = "long overflow"
		}
		if reason != "" {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			if err := tvm.StateDB.Error(); err != nil {
				return nil, 0, WrapFatalStorageError(err)
			}
			if isPrecompile || !tvm.cfg.Constantinople {
				return nil, 0, validationError{reason: reason, precompile: isPrecompile}
			}
			return nil, energy, tokenTransferValidationError{reason: reason}
		}
		if err := tvm.StateDB.SubTRC10Balance(caller, tokenID, tokenValue); err != nil {
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, energy, ErrInsufficientBalance
		}
		tvm.StateDB.AddTRC10Balance(addr, tokenID, tokenValue)
	}

	// Check for precompiled contract
	if p != nil {
		ret, energyUsed, success, err := runPrecompile(tvm, CALLTOKEN, p, caller, addr, input, energy)
		if err != nil {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, 0, err
		}
		if !success {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return ret, 0, errPrecompileFailure
		}
		remaining := energy - energyUsed
		legacyCompleted = true
		return ret, remaining, nil
	}

	if tvm.Depth > 0 {
		tvm.Nonce++
	}
	var internalTx *corepb.InternalTransaction
	if tvm.Depth > 0 {
		callValue := value
		internalTokenID := int64(0)
		internalTokenValue := int64(0)
		if tokenID != 0 {
			callValue = 0
			internalTokenID = tokenID
			internalTokenValue = tokenValue
		}
		internalTx = tvm.addInternalTransaction(caller, addr, callValue, input, "call", internalTokenID, internalTokenValue)
	}
	code, codeHash := tvm.readCodeForCall(addr)
	if len(code) == 0 {
		legacyCompleted = true
		return nil, energy, nil
	}

	contract := tvm.acquireCallFrame(caller, addr, value, energy)
	defer tvm.releaseCallFrame(contract)
	contract.Version = tvm.contractVersion(addr)
	if internalTx != nil {
		contract.InternalTxHash = tcommon.BytesToHash(internalTx.Hash)
	} else {
		contract.InternalTxHash = tvm.RootTxID
	}
	contract.CodeHash = codeHash // reuse state's keccak(code) to key the jumpdest cache
	contract.SetCode(addr, code)
	contract.SetInput(input)
	contract.TokenID = tokenWord
	contract.TokenValue = tokenValue
	contract.reuseReturnBuffer = tvm.Depth > 0

	penaltySnap := tvm.EnergyPenaltyTotal
	nonceSnap := tvm.Nonce
	ret, err := tvm.runContract(contract)
	if tvm.Depth > 0 && tvm.cfg.TvmResourceOptimization && !tvm.cfg.Deadline.IsZero() && !isFatalVMError(err) && !errors.Is(err, ErrTraceTimeout) && time.Now().After(tvm.cfg.Deadline) {
		err = cpuTimeoutError("CPU timeout for 'CALLTOKEN' operation executing")
	}

	tvm.interpreter.returnData = ret

	if err != nil {
		tvm.unwindFrameFailure(err, logSnap, internalTxSnap, internalTx != nil, penaltySnap, nonceSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		// Transfer failures (e.g. "Cannot transfer TRX/TRC10 to yourself")
		// must keep the remaining energy, exactly like ErrExecutionReverted and
		// the Call path above. java-tron refunds the message energy on a
		// transfer failure (Program.callToAddress → refundEnergy) and only
		// bills the energy actually executed; billing the full limit here
		// drained the caller and broke cross-impl sync (stress harness ~blk 90).
		if err == ErrExecutionReverted {
			return ret, contract.Energy, err
		}
		// A transfer failure aborts only the frame that raised it. java-tron
		// surfaces TRANSFER_FAILED solely when that frame is the entry frame
		// (RuntimeImpl maps the entry result's TransferException); for a nested
		// frame VM.play stores the exception in the child result and the caller's
		// CALL opcode pushes 0 (Program.java:1157-1168) and continues, billed the
		// full forwarded energy with no refund. Only surface it at Depth 0;
		// otherwise hand back a childCallFailure so the caller's opCall pushes 0.
		// (Nile 23,077,310 tx a5580051… expected REVERT, not TRANSFER_FAILED.)
		if isTransferFailure(err) && tvm.Depth == 0 {
			return ret, contract.Energy, err
		}
		if tvm.Depth == 0 {
			var prt *PostRevertTimeoutError
			var ptot *postTerminalOutOfTimeError
			if errors.As(err, &prt) || errors.As(err, &ptot) {
				return ret, 0, err
			}
			return nil, 0, err
		}
		return nil, 0, childCallFailure(err)
	}
	legacyCompleted = true
	return ret, contract.Energy, nil
}

// StaticCall executes a call without state modifications.
func (tvm *TVM) StaticCall(caller, addr tcommon.Address, input []byte, energy uint64) (data []byte, leftover uint64, outErr error) {
	return tvm.staticCall(caller, addr, input, energy, true)
}

func (tvm *TVM) staticCall(caller, addr tcommon.Address, input []byte, energy uint64, allowPrecompile bool) (data []byte, leftover uint64, outErr error) {
	if tracer := tvm.cfg.Tracer; tracer != nil {
		tvm.captureFrameStart(tracer, STATICCALL, caller, addr, false, input, energy, 0)
		defer func() { tvm.captureFrameEnd(tracer, data, energy-leftover, outErr) }()
	}
	var callTracePrecompile bool
	if hook := tvm.cfg.CallTraceHook; hook != nil {
		depth := tvm.Depth
		hook(CallTraceEvent{
			Kind:  CallTraceFrameEnter,
			Op:    STATICCALL,
			Depth: depth,
			From:  caller,
			To:    addr,
		})
		defer func() {
			hook(CallTraceEvent{
				Kind:         CallTraceFrameExit,
				Op:           STATICCALL,
				Depth:        depth,
				From:         caller,
				To:           addr,
				IsPrecompile: callTracePrecompile,
				Failed:       outErr != nil,
			})
		}()
	}
	if tvm.atMaxCallDepth() {
		return nil, energy, ErrDepthExceeded
	}
	// readOnly blocks mutating opcodes, but interpreter bookkeeping still
	// updates ContractState for dynamic energy. Like Java's child Repository,
	// discard those writes (including successful descendants) on frame failure.
	var legacyCompleted bool
	snap := tvm.StateDB.Snapshot()
	defer tvm.revertNewContractsOnError(len(tvm.newContractLog), &outErr)
	if !tvm.cfg.OptimizeStorage {
		legacyMark := tvm.pushLegacyStorageFrame()
		defer func() {
			tvm.finishLegacyStorageFrame(legacyMark, snap, &outErr, legacyCompleted)
		}()
	}
	logSnap := tvm.LogSnapshot()
	defer func() {
		if outErr != nil {
			if tvm.Depth > 0 || tvm.cfg.Osaka || !errors.Is(outErr, ErrPrecompileJVMOOM) {
				tvm.RevertLogs(logSnap)
			}
			tvm.StateDB.RevertToSnapshot(snap)
		}
	}()

	p := tvm.resolveFramePrecompile(addr, allowPrecompile)
	if p != nil {
		callTracePrecompile = true
		ret, energyUsed, success, err := runPrecompile(tvm, STATICCALL, p, caller, addr, input, energy)
		if err != nil {
			return nil, 0, err
		}
		if !success {
			return ret, 0, errPrecompileFailure
		}
		remaining := energy - energyUsed
		legacyCompleted = true
		return ret, remaining, nil
	}

	if tvm.Depth > 0 {
		tvm.Nonce++
	}
	internalTxSnap := tvm.InternalTransactionSnapshot()
	var internalTx *corepb.InternalTransaction
	if tvm.Depth > 0 {
		internalTx = tvm.addInternalTransaction(caller, addr, 0, input, "call", 0, 0)
	}
	code, codeHash := tvm.readCodeForCall(addr)
	if len(code) == 0 {
		legacyCompleted = true
		return nil, energy, nil
	}

	contract := tvm.acquireCallFrame(caller, addr, 0, energy)
	defer tvm.releaseCallFrame(contract)
	contract.Version = tvm.contractVersion(addr)
	if internalTx != nil {
		contract.InternalTxHash = tcommon.BytesToHash(internalTx.Hash)
	} else {
		contract.InternalTxHash = tvm.RootTxID
	}
	contract.CodeHash = codeHash // reuse state's keccak(code) to key the jumpdest cache
	contract.SetCode(addr, code)
	contract.SetInput(input)
	contract.reuseReturnBuffer = tvm.Depth > 0

	prevReadOnly := tvm.interpreter.readOnly
	tvm.interpreter.readOnly = true

	penaltySnap := tvm.EnergyPenaltyTotal
	nonceSnap := tvm.Nonce
	ret, err := tvm.runContract(contract)
	if tvm.Depth > 0 && tvm.cfg.TvmResourceOptimization && !tvm.cfg.Deadline.IsZero() && !isFatalVMError(err) && !errors.Is(err, ErrTraceTimeout) && time.Now().After(tvm.cfg.Deadline) {
		err = cpuTimeoutError("CPU timeout for 'STATICCALL' operation executing")
	}

	tvm.interpreter.readOnly = prevReadOnly
	tvm.interpreter.returnData = ret

	// Unlike Call/CallToken/DelegateCall, StaticCall deliberately omits the
	// isTransferFailure(err) branch: a static frame is readOnly, so opCall /
	// opCallToken reject any value or token transfer with ErrWriteProtection
	// before reaching the caller == addr check that yields ErrTransferFailed /
	// ErrTokenTransferFailed. The transfer-failure path is unreachable here, so
	// there is no message energy to refund.
	if err != nil && err != ErrExecutionReverted {
		tvm.unwindFrameFailure(err, logSnap, internalTxSnap, internalTx != nil, penaltySnap, nonceSnap)
		if tvm.Depth == 0 {
			var prt *PostRevertTimeoutError
			var ptot *postTerminalOutOfTimeError
			if errors.As(err, &prt) || errors.As(err, &ptot) {
				return ret, 0, err
			}
			return nil, 0, err
		}
		return nil, 0, childCallFailure(err)
	}
	if err == ErrExecutionReverted {
		tvm.rejectInternalTransactionsFrom(internalTxSnap)
	}
	if err == nil {
		legacyCompleted = true
	}
	return ret, contract.Energy, err
}

// DelegateCall executes code at addr while preserving the supplied message
// caller and storage/address context. java-tron keeps these separate:
// DELEGATECALL uses the parent caller plus the current contract context,
// while CALLCODE uses the current contract for both.
func (tvm *TVM) DelegateCall(caller, context, addr tcommon.Address, input []byte, energy uint64, value int64, internalValue int64) (data []byte, leftover uint64, outErr error) {
	return tvm.delegateCall(DELEGATECALL, caller, context, addr, input, energy, value, internalValue, true)
}

// CallCode executes code at addr in caller's storage/address context (CALLCODE
// opcode semantics), forwarding CALLCODE as the observed precompile opcode.
func (tvm *TVM) CallCode(caller, context, addr tcommon.Address, input []byte, energy uint64, value int64, internalValue int64) (data []byte, leftover uint64, outErr error) {
	return tvm.delegateCall(CALLCODE, caller, context, addr, input, energy, value, internalValue, true)
}

func (tvm *TVM) delegateCall(op OpCode, caller, context, addr tcommon.Address, input []byte, energy uint64, value int64, internalValue int64, allowPrecompile bool) (data []byte, leftover uint64, outErr error) {
	if tracer := tvm.cfg.Tracer; tracer != nil {
		tvm.captureFrameStart(tracer, op, context, addr, false, input, energy, internalValue)
		defer func() { tvm.captureFrameEnd(tracer, data, energy-leftover, outErr) }()
	}
	var callTracePrecompile bool
	if hook := tvm.cfg.CallTraceHook; hook != nil {
		depth := tvm.Depth
		hook(CallTraceEvent{
			Kind:  CallTraceFrameEnter,
			Op:    op,
			Depth: depth,
			From:  context,
			To:    addr,
		})
		defer func() {
			hook(CallTraceEvent{
				Kind:         CallTraceFrameExit,
				Op:           op,
				Depth:        depth,
				From:         context,
				To:           addr,
				IsPrecompile: callTracePrecompile,
				Failed:       outErr != nil,
			})
		}()
	}
	if tvm.atMaxCallDepth() {
		return nil, energy, ErrDepthExceeded
	}
	p := tvm.resolveFramePrecompile(addr, allowPrecompile)
	callTracePrecompile = p != nil
	// internalValue is the message endowment: CALLCODE supplies its value,
	// DELEGATECALL supplies zero. Java checks this against the context balance
	// before executing ordinary code or a precompile. The inherited call value
	// is independent and may exceed the balance during a DELEGATECALL.
	if tvm.StateDB.GetBalance(context) < internalValue {
		return nil, energy, ErrInsufficientBalance
	}

	// Delegated code shares its caller's address/storage context, but not its
	// rollback boundary. java-tron's callToAddress uses a child Repository for
	// DELEGATECALL and CALLCODE and commits it only on success. In particular,
	// a caller may catch the failure and finish SUCCESS after the delegate has
	// already made successful nested calls and emitted logs.
	var legacyCompleted bool
	snap := tvm.StateDB.Snapshot()
	defer tvm.revertNewContractsOnError(len(tvm.newContractLog), &outErr)
	if !tvm.cfg.OptimizeStorage {
		legacyMark := tvm.pushLegacyStorageFrame()
		defer func() {
			tvm.finishLegacyStorageFrame(legacyMark, snap, &outErr, legacyCompleted)
		}()
	}
	logSnap := tvm.LogSnapshot()

	if p != nil {
		ret, energyUsed, success, err := runPrecompile(tvm, op, p, caller, addr, input, energy)
		if err != nil {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return nil, 0, err
		}
		if !success {
			tvm.RevertLogs(logSnap)
			tvm.StateDB.RevertToSnapshot(snap)
			return ret, 0, errPrecompileFailure
		}
		remaining := energy - energyUsed
		legacyCompleted = true
		return ret, remaining, nil
	}

	if tvm.Depth > 0 {
		tvm.Nonce++
	}
	internalTxSnap := tvm.InternalTransactionSnapshot()
	var internalTx *corepb.InternalTransaction
	if tvm.Depth > 0 {
		internalTx = tvm.addInternalTransaction(context, context, internalValue, input, "call", 0, 0)
	}
	code, codeHash := tvm.readCodeForCall(addr)
	if len(code) == 0 {
		legacyCompleted = true
		return nil, energy, nil
	}

	contract := tvm.acquireCallFrame(caller, context, value, energy)
	defer tvm.releaseCallFrame(contract)
	contract.Version = tvm.contractVersion(addr)
	if internalTx != nil {
		contract.InternalTxHash = tcommon.BytesToHash(internalTx.Hash)
	} else {
		contract.InternalTxHash = tvm.RootTxID
	}
	contract.CodeHash = codeHash // reuse state's keccak(code) to key the jumpdest cache
	contract.SetCode(addr, code)
	contract.SetInput(input)
	contract.reuseReturnBuffer = tvm.Depth > 0

	penaltySnap := tvm.EnergyPenaltyTotal
	nonceSnap := tvm.Nonce
	ret, err := tvm.runContract(contract)
	if tvm.Depth > 0 && tvm.cfg.TvmResourceOptimization && !tvm.cfg.Deadline.IsZero() && !isFatalVMError(err) && !errors.Is(err, ErrTraceTimeout) && time.Now().After(tvm.cfg.Deadline) {
		err = cpuTimeoutError("CPU timeout for '" + opNameForError(op) + "' operation executing")
	}

	tvm.interpreter.returnData = ret

	if err != nil {
		tvm.unwindFrameFailure(err, logSnap, internalTxSnap, internalTx != nil, penaltySnap, nonceSnap)
		tvm.StateDB.RevertToSnapshot(snap)
		// A transfer failure here means the delegated code (running in the
		// parent, non-readOnly context) issued a CALL/CALLTOKEN that moved
		// TRX/TRC10 to the context address itself (caller == addr). Mirror
		// Call/CallToken/create: keep the remaining energy, exactly like
		// ErrExecutionReverted. java-tron refunds the message energy on a
		// transfer failure (Program.callToAddress → refundEnergy) and bills
		// only the energy actually executed; billing the full limit here would
		// drain the caller and break cross-impl consensus.
		if err == ErrExecutionReverted {
			return ret, contract.Energy, err
		}
		// A transfer failure aborts only the frame that raised it. java-tron
		// surfaces TRANSFER_FAILED solely when that frame is the entry frame
		// (RuntimeImpl maps the entry result's TransferException); for a nested
		// frame VM.play stores the exception in the child result and the caller's
		// CALL opcode pushes 0 (Program.java:1157-1168) and continues, billed the
		// full forwarded energy with no refund. Only surface it at Depth 0;
		// otherwise hand back a childCallFailure so the caller's opCall pushes 0.
		// (Nile 23,077,310 tx a5580051… expected REVERT, not TRANSFER_FAILED.)
		if isTransferFailure(err) && tvm.Depth == 0 {
			return ret, contract.Energy, err
		}
		if tvm.Depth == 0 {
			var prt *PostRevertTimeoutError
			var ptot *postTerminalOutOfTimeError
			if errors.As(err, &prt) || errors.As(err, &ptot) {
				return ret, 0, err
			}
			return nil, 0, err
		}
		return nil, 0, childCallFailure(err)
	}
	legacyCompleted = true
	return ret, contract.Energy, err
}

// unwindFrameFailure handles internal-transaction, dynamic-energy penalty,
// Program.nonce, and log rollback when a frame aborts with err.
//
// Java accumulates internal transactions, logs, dynamic-energy penalties, and
// child Program.nonce increments per child Program/ProgramResult and copies
// `this.nonce = program.nonce` + `result.merge(childResult)` into the parent
// only after VM.play returns normally (Program.java:992, 1218-1229,
// ProgramResult.java:239-245). An escaping Throwable (ErrJVMStackOverflow /
// ErrPrecompileJVMOOM / ErrAlreadyTimeOut) unwinds past the normal return:
// nested frames restore parent Nonce and EnergyPenaltyTotal, discard child
// internal transactions (preserving this frame's own internal transaction), and
// discard child logs. On the entry frame (Depth == 0), VMActuator.java:287-301,
// 322-326 clears entry-frame logs on an escaping Throwable only when Osaka is
// active (pre-Osaka retains entry-frame logs while still reverting StateDB).
func (tvm *TVM) unwindFrameFailure(err error, logSnap, internalTxSnap int, hadOwnInternalTx bool, penaltySnap, nonceSnap uint64) {
	tvm.rejectInternalTransactionsFrom(internalTxSnap)
	var postRevert *PostRevertTimeoutError
	switch {
	case tvm.Depth == 0 && errors.As(err, &postRevert):
		if tvm.cfg.Osaka {
			tvm.RevertLogs(logSnap)
		}
	case err == ErrJVMStackOverflow:
		if tvm.Depth > 0 {
			tvm.EnergyPenaltyTotal = penaltySnap
			tvm.Nonce = nonceSnap
			if hadOwnInternalTx && len(tvm.InternalTransactions) > internalTxSnap+1 {
				tvm.InternalTransactions = tvm.InternalTransactions[:internalTxSnap+1]
			}
			tvm.RevertLogs(logSnap)
		} else if tvm.cfg.Osaka {
			tvm.RevertLogs(logSnap)
		}
	case errors.Is(err, ErrAlreadyTimeOut):
		// Mirror java-tron Program.java:992, 1049-1064, 1229, 1275-1315: an escaping
		// OutOfTimeException skips `this.nonce = program.nonce` and parent
		// result.merge(childResult), restoring parent Nonce, discarding unmerged
		// child penalties, child internal transactions (preserving this frame's own
		// internal transaction), and child logs. At Depth == 0,
		// VMActuator.clearExceptionResult clears logs only when Osaka is active.
		if tvm.Depth > 0 {
			tvm.EnergyPenaltyTotal = penaltySnap
			tvm.Nonce = nonceSnap
			keep := internalTxSnap
			if hadOwnInternalTx {
				keep++
			}
			if len(tvm.InternalTransactions) > keep {
				tvm.InternalTransactions = tvm.InternalTransactions[:keep]
			}
			tvm.RevertLogs(logSnap)
		} else if tvm.cfg.Osaka {
			tvm.RevertLogs(logSnap)
		}
	case errors.Is(err, ErrPrecompileJVMOOM):
		if tvm.Depth > 0 {
			tvm.EnergyPenaltyTotal = penaltySnap
			tvm.Nonce = nonceSnap
			keep := internalTxSnap
			if hadOwnInternalTx {
				keep++
			}
			if len(tvm.InternalTransactions) > keep {
				tvm.InternalTransactions = tvm.InternalTransactions[:keep]
			}
			tvm.RevertLogs(logSnap)
		} else if tvm.cfg.Osaka {
			tvm.RevertLogs(logSnap)
		}
	default:
		tvm.RevertLogs(logSnap)
	}
}
