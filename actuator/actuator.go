package actuator

import (
	"errors"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
)

// BufferedKVStore retains the public Context and TVM store contract. Actuators
// only read chain metadata through DB. All state changes go through StateDB.
type BufferedKVStore interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
}

// The TVM still requires a writer-shaped interface. Do not expose the
// underlying writer to VM execution, and preserve cold block-hash lookups.
type vmChainReader struct{ BufferedKVStore }

func (vmChainReader) Put([]byte, []byte) error { return errors.New("read-only VM chain store") }
func (vmChainReader) Delete([]byte) error      { return errors.New("read-only VM chain store") }
func (r vmChainReader) BlockHashByNumberStrict(n uint64) (common.Hash, bool, error) {
	return vm.BlockHashByNumberStrict(r.BufferedKVStore, n)
}

type Context struct {
	State    *state.StateDB
	DynProps *state.DynamicProperties
	Tx       *types.Transaction
	// BlockTime is the timestamp of the block currently being applied
	// (matches the EVM's TIMESTAMP opcode, java-tron `block.getTimeStamp()`).
	BlockTime int64
	// PrevBlockTime is the chain head's timestamp at the moment this tx
	// starts executing — i.e. the timestamp of the block *before* the one
	// being applied. java-tron actuators read this via
	// `chainBaseManager.getDynamicPropertiesStore().getLatestBlockHeaderTimestamp()`
	// because `Manager.applyBlock` calls `processTransaction` *before*
	// `updateDynamicProperties(block)`, so the DP value is still the prev
	// block's timestamp during tx Execute. Consensus-affecting reads
	// (freeze expiry, withdraw cooldown, proposal create_time, etc.) must
	// use this field; only the VM's TIMESTAMP opcode reads `BlockTime`.
	PrevBlockTime int64
	// HeadSlot is the chain head slot at the moment this tx starts executing,
	// i.e. java-tron's ResourceProcessor/EnergyProcessor `now`. Resource
	// sliding-window fields (latest_consume_time*, public_net_time, TRC10
	// asset net times) are denominated in slots, while operation/expiry times
	// stay in milliseconds via PrevBlockTime.
	HeadSlot    int64
	HasHeadSlot bool
	BlockNumber uint64
	// Coinbase is the block producer's witness address, surfaced to the VM's
	// COINBASE opcode. java-tron derives it from the block header's
	// witnessAddress (ProgramInvokeFactory). Zero outside block processing.
	Coinbase common.Address
	// GenesisHash identifies the chain for narrow historical exceptions.
	// Production block processing can derive it from DB when this is zero;
	// tests may set it explicitly when they do not materialize genesis.
	GenesisHash common.Hash
	// EnergyLimitForkBlockNum mirrors java-tron's `enery.limit.block.num`.
	// HasEnergyLimitForkBlockNum distinguishes an explicit 0 (active at
	// genesis) from the zero value of older tests.
	EnergyLimitForkBlockNum    int64
	HasEnergyLimitForkBlockNum bool
	DB                         BufferedKVStore  // read-only chain metadata, buffer-aware on InsertBlock
	ActiveWitnesses            []common.Address // active witness set for governance checks
	// TrustTransactionRet is true only when replaying a signed block. Pending
	// transactions carry unsigned Ret data, so producers and txpool validation
	// must ignore it.
	TrustTransactionRet bool
	// ForkPassCache memoizes already-activated SR fork versions across blocks
	// and, on the block-apply path, pending versions within the current block.
	// This skips identical fork-stats reads from every transaction while a fresh
	// block scope still observes quorum transitions at the next boundary.
	// Node-local and reset on reorg; nil contexts fall through to the uncached
	// store tally.
	ForkPassCache *forks.VersionPassCache
	// ResultSink is an optional block-local scratch result. The canonical block
	// replay path consumes an actuator result completely before executing the
	// next transaction, so simple actuators can fill this object instead of
	// allocating one result per transaction. Callers that return Result to
	// their own caller leave this nil and retain the existing ownership model.
	// Execute implementations must never retain the sink after returning.
	ResultSink *Result
	// InternalTransactionArena is optional block-local VM result storage. The
	// canonical replay path binds it to the transaction-info slot that remains
	// owned by async commit until metadata serialization completes. Public and
	// standalone actuator callers leave it nil and retain one-shot ownership.
	InternalTransactionArena *vm.InternalTransactionArena
	// ExecutionLogArena is optional slot-owned storage for immutable VM event
	// topic/data payloads. It has the same async metadata lifetime as
	// InternalTransactionArena and is nil for standalone actuator calls.
	ExecutionLogArena *vm.ExecutionLogArena
	// Tracer, when non-nil, is installed into the TVM config for this tx so the
	// debug_traceTransaction replay captures the opcode/call stream. Nil on every
	// production path (block-apply, producer, pool) — zero overhead.
	Tracer vm.Tracer
	// SkipInternalTransactions elides VM InternalTransaction allocation and
	// identity hashing when node-local persistence, tracing, and shadow audits
	// are all disabled.
	SkipInternalTransactions bool
	// TraceDeadline, when non-zero alongside Tracer, aborts traced VM execution
	// once the RPC trace timeout expires. Ignored on all non-traced paths.
	TraceDeadline time.Time
	// PrecompileHook, when non-nil, is forwarded to TVMConfig.PrecompileHook for
	// precompile scanning and CallTraces indexing without enabling per-opcode tracing.
	PrecompileHook func(vm.PrecompileCallEvent)
	// CallTraceHook, when non-nil, is forwarded to TVMConfig.CallTraceHook to
	// capture internal call/create/selfdestruct/native-op addresses on the fast
	// untraced interpreter loop.
	CallTraceHook func(vm.CallTraceEvent)
	// MarketMakerHook, when non-nil, is invoked by MarketSellAssetActuator for
	// each matched resting maker address so CallTraces can index maker counterparties.
	MarketMakerHook func(common.Address)
	// BlockTVMConfig and BlockTVMConfigReady optionally memoize the block-invariant
	// TVMConfig fields (fork gates and governance DP flags) across all VM
	// transactions in a single block on the canonical non-shadowed replay path.
	// Standalone callers and shadowed/OCC blocks leave them nil.
	BlockTVMConfig      *vm.TVMConfig
	BlockTVMConfigReady *bool

	IsTransactionCreate bool

	// Only decoded addresses are reusable. Runtime metadata and code can
	// change across a rollback that restores the very same journal length.
	validatedTriggerOK    bool
	validatedTriggerTx    *types.Transaction
	validatedTriggerState *state.StateDB
	validatedTriggerAddr  common.Address
	validatedTriggerOwner common.Address

	// Per-transaction single-use validated handoff for TransferActuator, keeping
	// TransferActuator zero-sized (0 heap allocs in CreateActuator). Reuses only
	// immutable tx-derived fields (ownerAddr, toAddr, amount) when tx matches;
	// Execute always re-checks live mutable state (existence, fee, balances).
	transferPlan transferPlan

	// A standalone caller can validate the same transaction more than once
	// against changing state. Bind any proof row it staged to those inputs.
	shieldedProof *shieldedProofBinding
}

// Delegation rows are loaded and checked in the same call that uses them.
// A journal length alone cannot identify a state revision across a rollback.
type delegationPlan struct {
	ownerAddr, receiverAddr common.Address
	unlockedLoaded          bool
	unlocked                *rawdb.DelegatedResource
	unlockedPrev            []byte
	unlockedPrevExists      bool
	unlockedPrevLoaded      bool
	lockedLoaded            bool
	locked                  *rawdb.DelegatedResource
	lockedPrev              []byte
	lockedPrevExists        bool
	lockedPrevLoaded        bool
}

type transferPlan struct {
	valid     bool
	tx        *types.Transaction
	ownerAddr common.Address
	toAddr    common.Address
	amount    int64
}

// PassVersion reports whether SR software-fork `version` has activated as of
// this transaction's context (ceil-aligned HardForkTime + vote-rate quorum,
// java-tron ForkController.pass). It routes through ForkPassCache when the
// block-execution path supplied one — answering an already-activated version
// across blocks and a pending version within the current block without
// re-reading and re-tallying its fork-stats bitmap once per tx. A nil cache
// falls through to the plain uncached store tally, so the result is
// byte-identical either way. Returns false when State or DynProps is absent,
// matching the defensive guards the call sites carried before.
func (ctx *Context) PassVersion(version int32) bool {
	if ctx == nil || ctx.State == nil || ctx.DynProps == nil {
		return false
	}
	if version == forks.VersionEnergyLimit {
		return energyLimitHardForkActive(ctx)
	}
	// Callers use mainnet numbering for the 4.8.0.1 and 4.8.1 releases.
	// Nile assigned them the opposite wire values and quorum rates.
	if ctx.isNile() {
		switch version {
		case 33:
			version = 34
		case 34:
			version = 33
		}
	}
	return ctx.passVersion(version)
}

// PassVersion4822 checks the 4.8.2.2 release fork for this transaction's chain.
func (ctx *Context) PassVersion4822() bool {
	return ctx.PassVersion(forks.Version4822(ctx.isNile()))
}

func (ctx *Context) passVersion(version int32) bool {
	return ctx.ForkPassCache.Pass(ctx.State, version, ctx.PrevBlockTime, ctx.DynProps.MaintenanceTimeInterval(), ctx.isNile())
}

func (ctx *Context) isNile() bool {
	return ctx.EffectiveGenesisHash() == params.NileGenesisHash
}

// HeadBlockTimestamp is the timestamp Java exposes before applying the block.
func (ctx *Context) HeadBlockTimestamp() int64 {
	if ctx == nil {
		return 0
	}
	if ctx.PrevBlockTime != 0 || ctx.DynProps == nil {
		return ctx.PrevBlockTime
	}
	return ctx.DynProps.LatestBlockHeaderTimestamp()
}

func (ctx *Context) ResourceTime() int64 {
	if ctx != nil && ctx.HasHeadSlot {
		return ctx.HeadSlot
	}
	if ctx == nil {
		return 0
	}
	return ctx.PrevBlockTime
}

// EffectiveGenesisHash returns the chain identity used by narrow historical
// compatibility exceptions. Normal block processing passes GenesisHash
// explicitly; the DB fallback is retained for tests and legacy callers.
func (ctx *Context) EffectiveGenesisHash() common.Hash {
	if ctx == nil {
		return common.Hash{}
	}
	if ctx.GenesisHash != (common.Hash{}) {
		return ctx.GenesisHash
	}
	if ctx.DB == nil {
		return common.Hash{}
	}
	// Buffered stores can still resolve genesis after epoch zero is frozen.
	if reader, ok := ctx.DB.(rawdb.BlockHashReader); ok {
		if hash, found := reader.BlockHashByNumber(0); found && hash != (common.Hash{}) {
			return hash
		}
	} else if reader, ok := ctx.DB.(rawdb.BlockHashReaderStrict); ok {
		if hash, found, err := reader.BlockHashByNumberStrict(0); err == nil && found && hash != (common.Hash{}) {
			return hash
		}
	}
	return rawdb.ReadBlockHashByNumber(ctx.DB, 0)
}

// Result captures the outcome of an actuator's Execute() call. The energy
// fields mirror java-tron's `Protocol.ResourceReceipt` semantics so that
// `core/state_processor.buildTransactionInfo` can map them onto proto
// fields without further translation:
//
//   - EnergyUsageTotal: total VM energy consumed by the call (proto field 4).
//     Set by VMActuator.executeCreate/executeTrigger.
//   - EnergyUsed:       fraction of EnergyUsageTotal that was paid from the
//     caller's frozen-energy stake (proto field 1). 0 if
//     the entire bill was paid from balance. Set by
//     PayEnergyBill.
//   - OriginEnergyUsage: fraction paid from the contract origin's frozen
//     energy under the consume_user_resource_percent split
//     (proto field 3). Set by PayEnergyBill when java-tron's origin/caller
//     split applies.
//   - EnergyFee:        balance-paid portion of the energy bill in SUN
//     (proto field 2). Set by PayEnergyBill.
//   - EnergyPenaltyTotal: dynamic-energy surcharge units actually consumed by
//     successful VM charges (proto field 8). Set by VMActuator from the shared
//     TVM transaction accumulator; it is informational and already included in
//     EnergyUsageTotal.
//   - Fee:              total transaction fee in SUN. Sum of EnergyFee plus
//     any actuator-specific fees (asset issue, exchange
//     create, etc.). Bandwidth NetFee is *not* included
//     here — it's added in buildTransactionInfo.
type Result struct {
	Fee                int64
	EnergyUsageTotal   int64
	EnergyPenaltyTotal int64
	EnergyUsed         int64
	EnergyFee          int64
	OriginEnergyUsage  int64
	// VMExecutionDuration and VMRawEnergyUsage are process-local telemetry.
	// They are populated only by VMActuator and are never copied into the
	// consensus receipt. VMRawEnergyUsage is the interpreter/precompile energy
	// before the dynamic-energy multiplier; before that feature activates it is
	// identical to EnergyUsageTotal.
	VMExecutionDuration time.Duration
	VMRawEnergyUsage    int64
	// CallerEnergyLeft and OriginEnergyLeft carry VM-start resource values into
	// PayEnergyBill. They are execution-only and are never persisted in
	// TransactionInfo.ResourceReceipt.
	CallerEnergyLeft    int64
	OriginEnergyLeft    int64
	HasCallerEnergyLeft bool
	HasOriginEnergyLeft bool

	// energyPreCharges records the pre-VM energy pre-charge applied to the
	// caller (and, under the consume_user_resource_percent split, the origin),
	// mirroring java-tron VMActuator.getAccountEnergyLimitWithFixRatio /
	// getTotalEnergyLimitWithFixRatio. The pre-charge raises the account's
	// energy_usage toward its limit in the VM-visible state BEFORE execution so a
	// contract reading its own caller/origin energy usage mid-VM (the staking-
	// query precompiles) observes the same charged value java does. It is undone
	// after the VM (restoreEnergyPreCharges) — java resetAccountUsage on success,
	// discard on revert — leaving the post-VM energy settle (PayEnergyBill) byte-
	// identical. Non-consensus carrier; never serialised.
	energyPreCharges       []energyPreCharge
	energyPreChargeSnap    int
	hasEnergyPreChargeSnap bool

	NetUsage                      int64
	NetFee                        int64
	NetFeeForBandwidth            bool
	AssetIssueID                  string
	WithdrawAmount                int64
	UnfreezeAmount                int64
	WithdrawExpireAmount          int64
	CancelUnfreezeV2Amount        map[string]int64
	ExchangeReceivedAmount        int64
	ExchangeInjectAnotherAmount   int64
	ExchangeWithdrawAnotherAmount int64
	ShieldedTransactionFee        int64
	ExchangeID                    int64
	OrderID                       []byte
	OrderDetails                  []*corepb.MarketOrderDetail
	ContractResult                []byte
	ContractResultPresent         bool
	ContractAddress               []byte
	contractAddress               [common.AddressLength]byte
	Logs                          []vm.Log
	InternalTransactions          []*corepb.InternalTransaction
	ContractRet                   int32
	ResMessage                    []byte
}

func (r *Result) setContractAddress(addr common.Address) {
	r.contractAddress = addr
	r.ContractAddress = r.contractAddress[:]
}

// newResult returns the caller-provided block-local result after clearing all
// scalar and reference fields. The nil-sink path preserves the public
// Execute/ApplyTransaction contract: the returned result is independently
// owned and remains valid after the next transaction executes.
func (ctx *Context) newResult() *Result {
	if ctx != nil && ctx.ResultSink != nil {
		*ctx.ResultSink = Result{}
		return ctx.ResultSink
	}
	return new(Result)
}

type Actuator interface {
	Validate(ctx *Context) error
	Execute(ctx *Context) (*Result, error)
}

// decodedContract returns the transaction-owned, read-only contract message.
// Validation, bandwidth charging, actuator execution and energy settlement can
// all inspect the first contract, so reusing one message avoids unmarshalling
// the same Any again in both Validate and Execute. Actuators that mutate their
// input must keep a private decode or clone instead.
func decodedContract[T proto.Message](ctx *Context, typeName string) (T, error) {
	var zero T
	if ctx.Tx.Contract() == nil {
		return zero, errors.New("no contract in transaction")
	}
	msg, err := ctx.Tx.DecodedContract()
	if err != nil {
		return zero, errors.New("failed to unmarshal " + typeName)
	}
	contract, ok := msg.(T)
	if !ok {
		return zero, errors.New("failed to unmarshal " + typeName)
	}
	return contract, nil
}

func CreateActuator(tx *types.Transaction) (Actuator, error) {
	ct := tx.ContractType()
	switch ct {
	case corepb.Transaction_Contract_AssetIssueContract:
		return &AssetIssueActuator{}, nil
	case corepb.Transaction_Contract_TransferContract:
		return &TransferActuator{}, nil
	case corepb.Transaction_Contract_TransferAssetContract:
		return &TransferAssetActuator{}, nil
	case corepb.Transaction_Contract_AccountCreateContract:
		return &CreateAccountActuator{}, nil
	case corepb.Transaction_Contract_WitnessCreateContract:
		return &WitnessCreateActuator{}, nil
	case corepb.Transaction_Contract_FreezeBalanceContract:
		return &FreezeBalanceActuator{}, nil
	case corepb.Transaction_Contract_UnfreezeBalanceContract:
		return &UnfreezeBalanceActuator{}, nil
	case corepb.Transaction_Contract_FreezeBalanceV2Contract:
		return &FreezeBalanceV2Actuator{}, nil
	case corepb.Transaction_Contract_UnfreezeBalanceV2Contract:
		return &UnfreezeBalanceV2Actuator{}, nil
	case corepb.Transaction_Contract_VoteWitnessContract:
		return &VoteWitnessActuator{}, nil
	case corepb.Transaction_Contract_WithdrawBalanceContract:
		return &WithdrawBalanceActuator{}, nil
	case corepb.Transaction_Contract_WithdrawExpireUnfreezeContract:
		return &WithdrawExpireUnfreezeActuator{}, nil
	case corepb.Transaction_Contract_CreateSmartContract:
		return &VMActuator{}, nil
	case corepb.Transaction_Contract_TriggerSmartContract:
		return &VMActuator{}, nil
	case corepb.Transaction_Contract_WitnessUpdateContract:
		return &WitnessUpdateActuator{}, nil
	case corepb.Transaction_Contract_UpdateSettingContract:
		return &UpdateSettingActuator{}, nil
	case corepb.Transaction_Contract_AccountUpdateContract:
		return &AccountUpdateActuator{}, nil
	case corepb.Transaction_Contract_SetAccountIdContract:
		return &SetAccountIdActuator{}, nil
	case corepb.Transaction_Contract_AccountPermissionUpdateContract:
		return &AccountPermissionUpdateActuator{}, nil
	case corepb.Transaction_Contract_UpdateEnergyLimitContract:
		return &UpdateEnergyLimitActuator{}, nil
	case corepb.Transaction_Contract_UpdateBrokerageContract:
		return &UpdateBrokerageActuator{}, nil
	case corepb.Transaction_Contract_ClearABIContract:
		return &ClearABIActuator{}, nil
	case corepb.Transaction_Contract_ProposalCreateContract:
		return &ProposalCreateActuator{}, nil
	case corepb.Transaction_Contract_ProposalApproveContract:
		return &ProposalApproveActuator{}, nil
	case corepb.Transaction_Contract_ProposalDeleteContract:
		return &ProposalDeleteActuator{}, nil
	case corepb.Transaction_Contract_DelegateResourceContract:
		return &DelegateResourceActuator{}, nil
	case corepb.Transaction_Contract_UnDelegateResourceContract:
		return &UnDelegateResourceActuator{}, nil
	case corepb.Transaction_Contract_CancelAllUnfreezeV2Contract:
		return &CancelAllUnfreezeV2Actuator{}, nil
	case corepb.Transaction_Contract_ParticipateAssetIssueContract:
		return &ParticipateAssetIssueActuator{}, nil
	case corepb.Transaction_Contract_UpdateAssetContract:
		return &UpdateAssetActuator{}, nil
	case corepb.Transaction_Contract_UnfreezeAssetContract:
		return &UnfreezeAssetActuator{}, nil
	case corepb.Transaction_Contract_MarketSellAssetContract:
		return &MarketSellAssetActuator{}, nil
	case corepb.Transaction_Contract_MarketCancelOrderContract:
		return &MarketCancelOrderActuator{}, nil
	case corepb.Transaction_Contract_ExchangeCreateContract:
		return &ExchangeCreateActuator{}, nil
	case corepb.Transaction_Contract_ExchangeInjectContract:
		return &ExchangeInjectActuator{}, nil
	case corepb.Transaction_Contract_ExchangeWithdrawContract:
		return &ExchangeWithdrawActuator{}, nil
	case corepb.Transaction_Contract_ExchangeTransactionContract:
		return &ExchangeTransactionActuator{}, nil
	case corepb.Transaction_Contract_ShieldedTransferContract:
		return &ShieldedTransferActuator{}, nil
	default:
		return nil, errors.New("unsupported contract type")
	}
}
