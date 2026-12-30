package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/tronprotocol/go-tron/actuator"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/calltrace"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
)

// ErrExchangeRejected is returned by ApplyTransaction when an
// ExchangeTransactionContract reaches the block-apply path after the
// VERSION_4_8_0_1 (block version 33) fork has activated. Mirrors java-tron
// Manager.rejectExchangeTransaction (PR #6507, master commit 45e3bf88ca).
// Same error string as core/txpool.ErrExchangeRejected so log-grep
// consumers see one wire-format value across both paths.
var ErrExchangeRejected = errors.New("ExchangeTransactionContract is rejected")

var errTransactionStorage = errors.New("chain storage access failed")

// ApplyTransaction executes a single transaction against the given state.
// Returns the full actuator Result including fee, energy, net, and contract details.
//
// Validation flags:
//   - validate         → run actuator.Validate before Execute (state preconditions)
//   - validateEnvelope → verify standalone signatures, permissions and TAPOS.
//     Received blocks verify every envelope against the untouched parent
//     before tx 0. TAPOS and duplicate checks remain per transaction.
//
// Both flags are independent so tests can keep validate=true / envelope=false
// for unsigned-tx fixtures without sacrificing actuator coverage.
//
// The db parameter accepts either an `ethdb.KeyValueStore` (BuildBlock path)
// or `core/blockbuffer.Buffer` (applyBlock path) — slice 3 of the fork-rewind
// fix widened the type so actuator-side rawdb-direct writes are rewindable.
func ApplyTransaction(statedb *state.StateDB, dynProps *state.DynamicProperties, tx *types.Transaction, prevBlockTime, blockTime int64, blockNum uint64, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, validate, validateEnvelope bool) (*actuator.Result, error) {
	return applyTransaction(statedb, dynProps, tx, prevBlockTime, true, HeadSlot(prevBlockTime, 0), blockTime, blockNum, db, activeWitnesses, params.DefaultBlockNumForEnergyLimit, tcommon.Hash{}, tcommon.Address{}, validate, validateEnvelope, false, nil, nil)
}

// ApplyTransactionWithResourceSlot executes a transaction with java-tron's
// resource-window time (`head slot`) separated from millisecond timestamps.
func ApplyTransactionWithResourceSlot(statedb *state.StateDB, dynProps *state.DynamicProperties, tx *types.Transaction, prevBlockTime, headSlot, blockTime int64, blockNum uint64, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, validate, validateEnvelope bool) (*actuator.Result, error) {
	return applyTransaction(statedb, dynProps, tx, prevBlockTime, true, headSlot, blockTime, blockNum, db, activeWitnesses, params.DefaultBlockNumForEnergyLimit, tcommon.Hash{}, tcommon.Address{}, validate, validateEnvelope, false, nil, nil)
}

func ApplyTransactionWithResourceSlotAndEnergyFork(statedb *state.StateDB, dynProps *state.DynamicProperties, tx *types.Transaction, prevBlockTime, headSlot, blockTime int64, blockNum uint64, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, energyLimitForkBlockNum int64, validate, validateEnvelope bool) (*actuator.Result, error) {
	return applyTransaction(statedb, dynProps, tx, prevBlockTime, true, headSlot, blockTime, blockNum, db, activeWitnesses, energyLimitForkBlockNum, tcommon.Hash{}, tcommon.Address{}, validate, validateEnvelope, false, nil, nil)
}

// applyTransactionScratch owns the per-block actuator objects whose contents
// are consumed synchronously before processBlock advances to the next tx.
type applyTransactionScratch struct {
	context              actuator.Context
	result               actuator.Result
	stickyDB             stickyErrBufferedKV
	precompileHook       func(vm.PrecompileCallEvent)
	callTraceHook        func(vm.CallTraceEvent)
	marketMakerHook      func(tcommon.Address)
	traceDeadline        time.Time
	enableBlockTemplates bool
	skipInternalTx       bool
	tvmConfig            vm.TVMConfig
	tvmConfigReady       bool
	buildingBlock        bool // in-block size rules, without trusting a pending Ret
}

type stickyErrBufferedKV struct {
	actuator.BufferedKVStore
	firstErr error
}

func (s *stickyErrBufferedKV) record(err error) {
	if err == nil || s.firstErr != nil {
		return
	}
	s.firstErr = err
}

func (s *stickyErrBufferedKV) IsKeyNotFound(err error) bool {
	if classifier, ok := s.BufferedKVStore.(keyNotFoundClassifier); ok {
		return classifier.IsKeyNotFound(err)
	}
	return false
}

func (s *stickyErrBufferedKV) recordReadErr(key []byte, err error) {
	if err == nil {
		return
	}
	if s.IsKeyNotFound(err) {
		return
	}
	if err.Error() == "not found" {
		// Unclassified memorydb-style absence: confirm via Has(key) so real
		// errors on existing keys or Has failures are still latched.
		if has, hasErr := s.BufferedKVStore.Has(key); hasErr != nil {
			s.record(hasErr)
		} else if has {
			s.record(err)
		}
		return
	}
	// Any non-not-found error (including Pebble I/O errors or injected storage
	// errors even if Has wasn't intercepted) is latched immediately.
	s.record(err)
}

func (s *stickyErrBufferedKV) Put(key, value []byte) error {
	err := s.BufferedKVStore.Put(key, value)
	s.record(err)
	return err
}

func (s *stickyErrBufferedKV) Delete(key []byte) error {
	err := s.BufferedKVStore.Delete(key)
	s.record(err)
	return err
}

func (s *stickyErrBufferedKV) Has(key []byte) (bool, error) {
	ok, err := s.BufferedKVStore.Has(key)
	s.record(err)
	return ok, err
}

func (s *stickyErrBufferedKV) Get(key []byte) ([]byte, error) {
	val, err := s.BufferedKVStore.Get(key)
	if err != nil {
		s.recordReadErr(key, err)
	}
	return val, err
}

func (s *stickyErrBufferedKV) GetNoCopyCached(key []byte) ([]byte, error) {
	var (
		val []byte
		err error
	)
	if reader, ok := s.BufferedKVStore.(cachedNoCopyKeyReader); ok {
		val, err = reader.GetNoCopyCached(key)
	} else {
		val, err = s.BufferedKVStore.Get(key)
	}
	if err != nil {
		s.recordReadErr(key, err)
	}
	return val, err
}

func (s *stickyErrBufferedKV) GetNoCopyCachedKeyParts(first, second []byte) ([]byte, error) {
	if reader, ok := s.BufferedKVStore.(cachedNoCopyKeyPartsReader); ok {
		val, err := reader.GetNoCopyCachedKeyParts(first, second)
		if err != nil && !s.IsKeyNotFound(err) {
			if err.Error() == "not found" {
				key := make([]byte, 0, len(first)+len(second))
				key = append(key, first...)
				key = append(key, second...)
				s.recordReadErr(key, err)
			} else {
				s.record(err)
			}
		}
		return val, err
	}
	key := make([]byte, 0, len(first)+len(second))
	key = append(key, first...)
	key = append(key, second...)
	return s.Get(key)
}

func (s *stickyErrBufferedKV) GetNoCopyCachedStateAccountLatest(prefix []byte, accountID tcommon.AccountID) ([]byte, error) {
	if reader, ok := s.BufferedKVStore.(cachedNoCopyStateAccountLatestReader); ok {
		val, err := reader.GetNoCopyCachedStateAccountLatest(prefix, accountID)
		if err != nil && !s.IsKeyNotFound(err) {
			if err.Error() == "not found" {
				key := make([]byte, 0, len(prefix)+tcommon.AccountIDLength)
				key = append(key, prefix...)
				key = append(key, accountID[:]...)
				s.recordReadErr(key, err)
			} else {
				s.record(err)
			}
		}
		return val, err
	}
	key := make([]byte, 0, len(prefix)+tcommon.AccountIDLength)
	key = append(key, prefix...)
	key = append(key, accountID[:]...)
	return s.Get(key)
}

func (s *stickyErrBufferedKV) GetNoCopyCachedStateKVLatest(prefix []byte, accountID tcommon.AccountID, generation uint64, domain uint16, logicalKey []byte) ([]byte, error) {
	if reader, ok := s.BufferedKVStore.(cachedNoCopyStateKVLatestReader); ok {
		val, err := reader.GetNoCopyCachedStateKVLatest(prefix, accountID, generation, domain, logicalKey)
		if err != nil && !s.IsKeyNotFound(err) {
			if err.Error() == "not found" {
				key := make([]byte, 0, len(prefix)+tcommon.AccountIDLength+10+len(logicalKey))
				key = append(key, prefix...)
				key = append(key, accountID[:]...)
				var numeric [10]byte
				binary.BigEndian.PutUint64(numeric[:8], generation)
				binary.BigEndian.PutUint16(numeric[8:], domain)
				key = append(key, numeric[:]...)
				key = append(key, logicalKey...)
				s.recordReadErr(key, err)
			} else {
				s.record(err)
			}
		}
		return val, err
	}
	key := make([]byte, 0, len(prefix)+tcommon.AccountIDLength+10+len(logicalKey))
	key = append(key, prefix...)
	key = append(key, accountID[:]...)
	var numeric [10]byte
	binary.BigEndian.PutUint64(numeric[:8], generation)
	binary.BigEndian.PutUint16(numeric[8:], domain)
	key = append(key, numeric[:]...)
	key = append(key, logicalKey...)
	return s.Get(key)
}

func (s *stickyErrBufferedKV) ReadTaposRefFast(slot uint16) ([8]byte, bool, bool) {
	if reader, ok := s.BufferedKVStore.(interface {
		ReadTaposRefFast(uint16) ([8]byte, bool, bool)
	}); ok {
		return reader.ReadTaposRefFast(slot)
	}
	return [8]byte{}, false, false
}

func (s *stickyErrBufferedKV) BlockHashByNumber(number uint64) (tcommon.Hash, bool) {
	hash, found, _ := s.BlockHashByNumberStrict(number)
	return hash, found
}

func (s *stickyErrBufferedKV) BlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	hash, found, err := vm.BlockHashByNumberStrict(s.BufferedKVStore, number)
	if err != nil {
		s.record(err)
	}
	return hash, found, err
}

func applyTransaction(statedb *state.StateDB, dynProps *state.DynamicProperties, tx *types.Transaction, prevBlockTime int64, hasHeadSlot bool, headSlot, blockTime int64, blockNum uint64, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, energyLimitForkBlockNum int64, genesisHash tcommon.Hash, coinbase tcommon.Address, validate, validateEnvelope bool, trustTransactionRet bool, forkPassCache *forks.VersionPassCache, tracer vm.Tracer) (result *actuator.Result, err error) {
	return applyTransactionWithScratch(statedb, dynProps, tx, prevBlockTime, hasHeadSlot, headSlot, blockTime, blockNum, db, activeWitnesses, energyLimitForkBlockNum, genesisHash, coinbase, validate, validateEnvelope, trustTransactionRet, forkPassCache, tracer, nil, nil, nil)
}

func applyTransactionWithScratch(statedb *state.StateDB, dynProps *state.DynamicProperties, tx *types.Transaction, prevBlockTime int64, hasHeadSlot bool, headSlot, blockTime int64, blockNum uint64, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, energyLimitForkBlockNum int64, genesisHash tcommon.Hash, coinbase tcommon.Address, validate, validateEnvelope bool, trustTransactionRet bool, forkPassCache *forks.VersionPassCache, tracer vm.Tracer, scratch *applyTransactionScratch, internalTxArena *vm.InternalTransactionArena, executionLogArena *vm.ExecutionLogArena) (result *actuator.Result, err error) {
	defer func() {
		if scratch != nil {
			scratch.stickyDB = stickyErrBufferedKV{}
		}
		if recovered := recover(); recovered != nil {
			if overflow, ok := tcommon.ArithmeticOverflowFromPanic(recovered); ok {
				result = nil
				err = overflow
				return
			}
			panic(recovered)
		}
	}()
	var stickyDB *stickyErrBufferedKV
	if db != nil {
		if scratch != nil {
			scratch.stickyDB = stickyErrBufferedKV{BufferedKVStore: db}
			stickyDB = &scratch.stickyDB
		} else {
			stickyDB = &stickyErrBufferedKV{BufferedKVStore: db}
		}
		db = stickyDB
	}
	stateFailure := func(stage string) error {
		if stateErr := statedb.Error(); stateErr != nil {
			return fmt.Errorf("%s: rooted state access failed: %w", stage, stateErr)
		}
		if stickyDB != nil && stickyDB.firstErr != nil {
			return fmt.Errorf("%s: %w: %w", stage, errTransactionStorage, stickyDB.firstErr)
		}
		return nil
	}
	if err := stateFailure("transaction start"); err != nil {
		return nil, err
	}
	if err := ValidateContractCount(tx); err != nil {
		return nil, err
	}
	if forkPassCache == nil {
		forkPassCache = forks.NewVersionPassCache()
	}
	if genesisHash == (tcommon.Hash{}) && db != nil {
		h, found, err := rawdb.ReadHotGenesisBlockHash(db)
		if err != nil {
			return nil, fmt.Errorf("read genesis: %w", err)
		}
		if !found {
			h, found = stickyDB.BlockHashByNumber(0)
			if stickyDB.firstErr != nil {
				return nil, fmt.Errorf("read genesis: %w", stickyDB.firstErr)
			}
		}
		if found {
			genesisHash = h
		}
	}
	isNile := genesisHash == params.NileGenesisHash

	// Block-apply reject for ExchangeTransactionContract once VERSION_4_8_0_1
	// activates. Mirrors java-tron Manager.processBlock's per-tx
	// rejectExchangeTransaction call (master 45e3bf88ca). Nile had already
	// assigned wire version 33 to its earlier release-v4.8.1 deployment when
	// upstream later introduced VERSION_4_8_0_1 as 33. Nile therefore rolled
	// the exchange-disable feature out under version 34; treating its old v33
	// blocks as VERSION_4_8_0_1 rejects canonical pre-rollout transactions
	// (first observed at Nile block 63,172,360). Mainnet keeps upstream's v33
	// gate. java-tron evaluates the gate against the previous block timestamp.
	if tx.ContractType() == corepb.Transaction_Contract_ExchangeTransactionContract && !dynProps.AllowHardenExchangeCalculation() {
		var exchangeRejected bool
		if isNile {
			// Nile wire v34 is VERSION_4_8_0_1 at a 70% quorum.
			exchangeRejected = forkPassCache.Pass(statedb, 34, prevBlockTime, dynProps.MaintenanceTimeInterval(), true)
		} else {
			exchangeRejected = forkPassCache.Pass(statedb, 33, prevBlockTime, dynProps.MaintenanceTimeInterval(), false)
		}
		if exchangeRejected {
			return nil, ErrExchangeRejected
		}
	}
	// java-tron Manager.validateCommon applies the synthetic "clear ret +
	// two MAX_RESULT_SIZE_IN_TX slots" size gate to pending transactions,
	// but only applies it to in-block transactions after
	// consensus_logic_optimization. Older mainnet blocks can otherwise fail
	// replay even though their actual protobuf bytes are below 500 KiB.
	buildingBlock := scratch != nil && scratch.buildingBlock
	isInBlock := buildingBlock || trustTransactionRet
	validateResultSize := !isInBlock || dynProps.ConsensusLogicOptimization()
	wireSizes, err := validateTxCommonWithSizes(tx, prevBlockTime, validateResultSize)
	if err != nil {
		return nil, err
	}
	// java Manager.validateCommon adds an in-block expiration LOWER bound once
	// consensus_logic_optimization is active: the tx must not already be expired
	// as of the next block slot. nextSlotTime = latestBlockHeaderTimestamp +
	// slotCount*BLOCK_INTERVAL, slotCount = 1 (+ MaintenanceSkipSlots when the head
	// was a maintenance block, StateFlag==1). During in-block validation both impls
	// read the head's (prev block's) timestamp + state flag, so prevBlockTime +
	// dynProps.StateFlag() here match java's getNextBlockSlotTime. Canonical blocks
	// never contain a sub-slot-expiration tx (java rejects at produce), so this only
	// adds java's reject of a non-canonical block.
	if dynProps.ConsensusLogicOptimization() {
		slotCount := int64(1)
		if dynProps.StateFlag() == 1 {
			slotCount += dynProps.MaintenanceSkipSlots()
		}
		if tx.Expiration() < prevBlockTime+slotCount*params.BlockProducedInterval {
			return nil, ErrTransactionExpiration
		}
	}

	// java BandwidthProcessor.consume always rejects (in-block too) a tx whose
	// serialized result exceeds MAX_RESULT_SIZE_IN_TX(64) per contract —
	// getResultSerializedSize() = sum of each Result's serialized size. gtron
	// strips ret for the 500KB byte-size gate but lacked this per-ret guard.
	// proto.Size(r) == java result.getSerializedSize() for the same message, and
	// canonical blocks always satisfy it (java enforces at produce), so this only
	// rejects a crafted block carrying an oversized ret.
	{
		retPB := tx.Proto()
		if int64(wireSizes.results) > maxResultSizeInTx*int64(len(retPB.GetRawData().GetContract())) {
			return nil, ErrTransactionResultTooLarge
		}
	}

	act, err := actuator.CreateActuator(tx)
	if err != nil {
		return nil, fmt.Errorf("create actuator: %w", err)
	}

	var ctx *actuator.Context
	var resultSink *actuator.Result
	if scratch == nil {
		ctx = new(actuator.Context)
	} else {
		ctx = &scratch.context
		resultSink = &scratch.result
	}
	*ctx = actuator.Context{
		State:                      statedb,
		DynProps:                   dynProps,
		Tx:                         tx,
		BlockTime:                  blockTime,
		PrevBlockTime:              prevBlockTime,
		HeadSlot:                   headSlot,
		HasHeadSlot:                hasHeadSlot,
		BlockNumber:                blockNum,
		Coinbase:                   coinbase,
		GenesisHash:                genesisHash,
		EnergyLimitForkBlockNum:    energyLimitForkBlockNum,
		HasEnergyLimitForkBlockNum: true,
		DB:                         db,
		ActiveWitnesses:            activeWitnesses,
		TrustTransactionRet:        trustTransactionRet,
		ForkPassCache:              forkPassCache,
		ResultSink:                 resultSink,
		InternalTransactionArena:   internalTxArena,
		ExecutionLogArena:          executionLogArena,
		Tracer:                     tracer,
	}
	if scratch != nil {
		ctx.PrecompileHook = scratch.precompileHook
		ctx.CallTraceHook = scratch.callTraceHook
		ctx.MarketMakerHook = scratch.marketMakerHook
		ctx.TraceDeadline = scratch.traceDeadline
		ctx.SkipInternalTransactions = scratch.skipInternalTx && tracer == nil
		if scratch.enableBlockTemplates {
			ctx.BlockTVMConfig = &scratch.tvmConfig
			ctx.BlockTVMConfigReady = &scratch.tvmConfigReady
		}
	}

	nilePQ1Active := isNile && forkPassCache.Pass(statedb, 37, prevBlockTime, dynProps.MaintenanceTimeInterval(), true)

	if validateEnvelope {
		// VERSION_4_7_1 (value 27): java-tron swapped the multi-sig dedup
		// key from raw signature bytes to recovered address. We mirror by
		// passing the fork-pass result through.
		multiSigByAddress := forkPassCache.Pass(statedb, 27, prevBlockTime, dynProps.MaintenanceTimeInterval(), isNile)
		if err := ValidateTxEnvelopeOnNetwork(tx, statedb, multiSigByAddress, nilePQ1Active, dynProps); err != nil {
			return nil, fmt.Errorf("validate envelope: %w", err)
		}
		// The builder checks TAPOS separately to distinguish I/O failure
		// from stale references, and supports engine-less local chains.
		if !buildingBlock {
			if err := ValidateTAPOSStrict(tx, db); err != nil {
				return nil, fmt.Errorf("validate tapos: %w", err)
			}
		}
	}

	return executeTransaction(ctx, act, validate, wireSizes, bandwidthConsumeOptions{
		pending:       !isInBlock,
		nilePQ1Active: nilePQ1Active,
	}, stateFailure)
}

// executeTransaction retries a producer VM timeout once. Each attempt owns
// its pre-fee snapshots, so the accepted receipt pays bandwidth and fees once.
func executeTransaction(ctx *actuator.Context, act actuator.Actuator, validate bool, sizes transactionWireSizes, opt bandwidthConsumeOptions, stateFailure func(string) error) (*actuator.Result, error) {
	retry := !opt.pending && !ctx.TrustTransactionRet && isVMContractType(ctx.Tx.ContractType())
	for {
		result, err := executeTransactionAttempt(ctx, act, validate, sizes, opt, retry, stateFailure)
		if err != nil || !retry || result.ContractRet != int32(corepb.Transaction_Result_OUT_OF_TIME) {
			return result, err
		}
		retry = false
	}
}

func executeTransactionAttempt(ctx *actuator.Context, act actuator.Actuator, validate bool, sizes transactionWireSizes, opt bandwidthConsumeOptions, retryTimeout bool, stateFailure func(string) error) (*actuator.Result, error) {
	statedb, dynProps := ctx.State, ctx.DynProps
	txSnap := statedb.Snapshot()
	dpSnap := dynProps.Snapshot()
	committed := false
	defer func() {
		if !committed {
			statedb.RevertToSnapshot(txSnap)
			dynProps.RevertToSnapshot(dpSnap)
		}
	}()

	bwResult, err := consumeBandwidthWithResourceTimeAndSizes(statedb, dynProps, ctx.Tx, ctx.PrevBlockTime, ctx.ResourceTime(), sizes, opt)
	if stateErr := stateFailure("bandwidth"); stateErr != nil {
		return nil, stateErr
	}
	if err != nil {
		return nil, fmt.Errorf("bandwidth: %w", err)
	}

	multiSignFee, err := actuator.ConsumeMultiSignFee(ctx)
	if stateErr := stateFailure("multi-sign fee"); stateErr != nil {
		return nil, stateErr
	}
	if err != nil {
		return nil, fmt.Errorf("multi-sign fee: %w", err)
	}
	memoFee, err := actuator.ConsumeMemoFee(ctx)
	if stateErr := stateFailure("memo fee"); stateErr != nil {
		return nil, stateErr
	}
	if err != nil {
		return nil, fmt.Errorf("memo fee: %w", err)
	}

	// Match java-tron Manager.processTransaction (lines 1555-1561): run
	// act.Validate inside the transaction snapshot AFTER bandwidth, multi-sign,
	// and memo fees have been deducted so balance/net-usage checks observe
	// post-fee state (e.g. DelegateResource BANDWIDTH and VM callValue) and any
	// validation writes (e.g. ShieldedTransfer ZKProofResult) revert cleanly on
	// failure.
	if validate {
		validateErr := act.Validate(ctx)
		if err := stateFailure("validate"); err != nil {
			return nil, err
		}
		if validateErr != nil {
			return nil, fmt.Errorf("validate: %w", validateErr)
		}
	}

	result, err := act.Execute(ctx)
	if stateErr := stateFailure("execute"); stateErr != nil {
		return nil, stateErr
	}
	if err != nil {
		return nil, fmt.Errorf("execute: %w", err)
	}

	if retryTimeout && result.ContractRet == int32(corepb.Transaction_Result_OUT_OF_TIME) {
		vm.ReleaseExecutionLogs(result.Logs)
		result.Logs = nil
		return result, nil
	}

	// Settle the energy bill after Execute returns, mirroring java-tron's
	// VMActuator -> TransactionTrace.pay -> ReceiptCapsule.payEnergyBill
	// chain. For non-TVM actuators result.EnergyUsageTotal is zero and
	// PayEnergyBill is a no-op; for VMActuator it does the stake/balance
	// split, debits the caller, and routes the bill (transactionFeePool /
	// burn_trx_amount / blackhole). Failures here are unwound by
	// reverting to the pre-Execute snapshot — keeps state consistent if
	// the caller doesn't have enough TRX to cover the overage. Mirrors
	// java's BalanceInsufficientException re-throw at line 299 of
	// ReceiptCapsule.java.
	if err := actuator.PayEnergyBill(ctx, result); err != nil {
		return nil, fmt.Errorf("pay energy bill: %w", err)
	}
	if stateErr := stateFailure("pay energy bill"); stateErr != nil {
		return nil, stateErr
	}

	result.NetUsage = bwResult.NetUsage
	result.NetFee = bwResult.NetFee
	result.NetFeeForBandwidth = bwResult.NetFeeForBandwidth
	result.Fee += multiSignFee + memoFee

	if stateErr := stateFailure("transaction finalize"); stateErr != nil {
		return nil, stateErr
	}
	dynProps.CommitSnapshot(dpSnap)
	committed = true
	return result, nil
}

// transactionInfoSlot keeps the fixed-size pieces of one transaction receipt
// in one allocation. Each slot owns its ID and repeated-contract-result cell,
// preserving per-TransactionInfo mutation isolation.
type transactionInfoSlot struct {
	info              corepb.TransactionInfo
	receipt           corepb.ResourceReceipt
	id                tcommon.Hash
	contractAddress   [tcommon.AddressLength]byte
	contractResult    [1][]byte
	internalTxArena   vm.InternalTransactionArena
	executionLogArena vm.ExecutionLogArena
	logs              []*transactionInfoLogSlot
	logPointers       []*corepb.TransactionInfo_Log
}

// transactionInfoLogSlot owns the stable-address protobuf shell and slice
// headers for one receipt log. transactionInfoSlot is recycled only after
// async metadata serialization completes, so these can be reused without
// crossing ownership boundaries while the VM-owned topic/data bytes remain
// borrowed as before. The parent stores pointers so slice growth never copies
// a protobuf message after its internal message state has been used.
type transactionInfoLogSlot struct {
	log     corepb.TransactionInfo_Log
	address [tcommon.AddressLength]byte
	topics  [][]byte
}

// transactionInfoBatch owns the contiguous receipt storage for one block.
// Canonical range execution may recycle a batch after the metadata writer has
// consumed every TransactionInfo; public ProcessBlock callers keep the
// allocation-per-call ownership contract by passing no batch.
type transactionInfoBatch struct {
	slots []transactionInfoSlot
	infos []*corepb.TransactionInfo
}

func (b *transactionInfoBatch) prepare(n int) ([]transactionInfoSlot, []*corepb.TransactionInfo) {
	if n == 0 {
		b.slots = b.slots[:0]
		b.infos = b.infos[:0]
		return b.slots, b.infos
	}
	if cap(b.slots) < n {
		newCap := n
		if grown := cap(b.slots) + cap(b.slots)/2; grown > newCap {
			newCap = grown
		}
		if newCap < 16 {
			newCap = 16
		}
		b.slots = make([]transactionInfoSlot, n, newCap)
		b.infos = make([]*corepb.TransactionInfo, n, newCap)
	} else {
		b.slots = b.slots[:n]
		b.infos = b.infos[:n]
	}
	return b.slots, b.infos
}

// transactionInfoBatchPool is bounded by the commit pipeline depth. A batch
// handed to async commit is returned only after the worker has serialized its
// infos, so foreground execution can never overwrite worker-owned protobufs.
type transactionInfoBatchPool struct {
	free chan *transactionInfoBatch
}

func newTransactionInfoBatchPool(depth int) *transactionInfoBatchPool {
	if depth < 1 {
		depth = 1
	}
	return &transactionInfoBatchPool{free: make(chan *transactionInfoBatch, depth)}
}

func (p *transactionInfoBatchPool) acquire() *transactionInfoBatch {
	select {
	case batch := <-p.free:
		return batch
	default:
		return new(transactionInfoBatch)
	}
}

func (p *transactionInfoBatchPool) release(batch *transactionInfoBatch) {
	if p == nil || batch == nil {
		return
	}
	select {
	case p.free <- batch:
	default:
		// The pool is only a reuse hint. Dropping an unexpected surplus keeps
		// retention bounded without adding synchronization to block execution.
	}
}

// buildTransactionInfo constructs a TransactionInfo. processBlock uses
// transactionInfoSlot.build with a block-sized slot array whose log and
// internal-transaction arenas remain owned until metadata serialization has
// completed; standalone callers keep their supplied immutable result payloads.
func buildTransactionInfo(tx *types.Transaction, result *actuator.Result, blockNum uint64, blockTime int64, supportTransactionFeePool bool) *corepb.TransactionInfo {
	return new(transactionInfoSlot).build(tx, result, blockNum, blockTime, supportTransactionFeePool)
}

func (slot *transactionInfoSlot) build(tx *types.Transaction, result *actuator.Result, blockNum uint64, blockTime int64, supportTransactionFeePool bool) *corepb.TransactionInfo {
	// Break a prior occupant's result reference even when the new transaction
	// does not publish ContractResult. The full info assignment below clears all
	// other pointer-bearing protobuf fields before they are rebuilt.
	slot.contractResult[0] = nil
	slot.id = types.CanonicalJavaTransactionHash(tx)
	isVMContract := isVMContractType(tx.ContractType())

	// Receipt fields mirror java-tron `Protocol.ResourceReceipt`: EnergyUsage
	// is the stake-funded portion only (proto field 1), EnergyUsageTotal is
	// the full VM energy spent (proto field 4) and EnergyFee is the
	// balance-paid bill in SUN (proto field 2). The split between
	// EnergyUsed/EnergyFee is set by actuator.PayEnergyBill.
	slot.receipt = corepb.ResourceReceipt{
		EnergyUsage:        result.EnergyUsed,
		EnergyFee:          result.EnergyFee,
		OriginEnergyUsage:  result.OriginEnergyUsage,
		EnergyUsageTotal:   result.EnergyUsageTotal,
		NetUsage:           result.NetUsage,
		NetFee:             result.NetFee,
		EnergyPenaltyTotal: result.EnergyPenaltyTotal,
	}
	info := &slot.info
	*info = corepb.TransactionInfo{
		Id:             slot.id[:],
		Fee:            result.Fee + result.NetFee,
		BlockNumber:    int64(blockNum),
		BlockTimeStamp: blockTime,
		Receipt:        &slot.receipt,
	}
	if isVMContract {
		info.Receipt.Result = corepb.Transaction_ResultContractResult(result.ContractRet)
	}
	if supportTransactionFeePool {
		if result.NetFeeForBandwidth {
			info.PackingFee += result.NetFee
		}
		if corepb.Transaction_ResultContractResult(result.ContractRet) != corepb.Transaction_Result_OUT_OF_TIME {
			info.PackingFee += result.EnergyFee
		}
	}

	if result.ContractResultPresent || len(result.ContractResult) > 0 {
		slot.contractResult[0] = result.ContractResult
		info.ContractResult = slot.contractResult[:]
	} else if !isVMContract && result.ContractRet == int32(corepb.Transaction_Result_SUCCESS) {
		slot.contractResult[0] = []byte{}
		info.ContractResult = slot.contractResult[:]
	}

	if len(result.ContractAddress) > 0 {
		addressLen := copy(slot.contractAddress[:], result.ContractAddress)
		info.ContractAddress = slot.contractAddress[:addressLen:addressLen]
	}
	if result.AssetIssueID != "" {
		info.AssetIssueID = result.AssetIssueID
	}
	if result.WithdrawAmount != 0 {
		info.WithdrawAmount = result.WithdrawAmount
	}
	if result.UnfreezeAmount != 0 {
		info.UnfreezeAmount = result.UnfreezeAmount
	}
	if result.WithdrawExpireAmount != 0 {
		info.WithdrawExpireAmount = result.WithdrawExpireAmount
	}
	if len(result.CancelUnfreezeV2Amount) > 0 {
		info.CancelUnfreezeV2Amount = result.CancelUnfreezeV2Amount
	}
	if result.ExchangeReceivedAmount != 0 {
		info.ExchangeReceivedAmount = result.ExchangeReceivedAmount
	}
	if result.ExchangeInjectAnotherAmount != 0 {
		info.ExchangeInjectAnotherAmount = result.ExchangeInjectAnotherAmount
	}
	if result.ExchangeWithdrawAnotherAmount != 0 {
		info.ExchangeWithdrawAnotherAmount = result.ExchangeWithdrawAnotherAmount
	}
	if result.ShieldedTransactionFee != 0 {
		info.ShieldedTransactionFee = result.ShieldedTransactionFee
	}
	if result.ExchangeID != 0 {
		info.ExchangeId = result.ExchangeID
	}
	if len(result.OrderID) > 0 {
		info.OrderId = result.OrderID
	}
	if len(result.OrderDetails) > 0 {
		info.OrderDetails = result.OrderDetails
	}

	slot.prepareLogs(len(result.Logs))
	for i := range result.Logs {
		l := &result.Logs[i]
		logSlot := slot.logs[i]
		pbLog := &logSlot.log
		*pbLog = corepb.TransactionInfo_Log{
			Address: logSlot.setAddress(l.Address),
			Data:    l.Data,
		}
		pbLog.Topics = logSlot.setTopics(l)
		slot.logPointers[i] = pbLog
	}
	if len(slot.logPointers) > 0 {
		info.Log = slot.logPointers[:len(slot.logPointers):len(slot.logPointers)]
	}
	// java-tron persists ProgramResult.internalTransactions in TransactionInfo
	// only when its node-local saveInternalTx option is enabled. The execution
	// arena is owned by this
	// transactionInfoSlot and the batch is not recycled until synchronous or
	// asynchronous metadata serialization completes, so no deep copy is needed
	// on the canonical hot path. Cap the view to prevent append from reaching
	// arena-owned spare entries.
	if len(result.InternalTransactions) > 0 {
		info.InternalTransactions = result.InternalTransactions[:len(result.InternalTransactions):len(result.InternalTransactions)]
	}
	if result.ContractRet > 1 {
		info.Result = corepb.TransactionInfo_FAILED
		if len(result.ResMessage) > 0 {
			info.ResMessage = result.ResMessage
		}
	}

	return info
}

func buildTransactionResult(result *actuator.Result) *corepb.Transaction_Result {
	ret := &corepb.Transaction_Result{
		Ret:         corepb.Transaction_Result_SUCESS,
		ContractRet: corepb.Transaction_ResultContractResult(result.ContractRet),
	}
	if result.AssetIssueID != "" {
		ret.AssetIssueID = result.AssetIssueID
	}
	if result.WithdrawAmount != 0 {
		ret.WithdrawAmount = result.WithdrawAmount
	}
	if result.UnfreezeAmount != 0 {
		ret.UnfreezeAmount = result.UnfreezeAmount
	}
	if result.WithdrawExpireAmount != 0 {
		ret.WithdrawExpireAmount = result.WithdrawExpireAmount
	}
	if len(result.CancelUnfreezeV2Amount) > 0 {
		ret.CancelUnfreezeV2Amount = result.CancelUnfreezeV2Amount
	}
	if result.ExchangeReceivedAmount != 0 {
		ret.ExchangeReceivedAmount = result.ExchangeReceivedAmount
	}
	if result.ExchangeInjectAnotherAmount != 0 {
		ret.ExchangeInjectAnotherAmount = result.ExchangeInjectAnotherAmount
	}
	if result.ExchangeWithdrawAnotherAmount != 0 {
		ret.ExchangeWithdrawAnotherAmount = result.ExchangeWithdrawAnotherAmount
	}
	if result.ShieldedTransactionFee != 0 {
		ret.ShieldedTransactionFee = result.ShieldedTransactionFee
	}
	if result.ExchangeID != 0 {
		ret.ExchangeId = result.ExchangeID
	}
	if len(result.OrderID) > 0 {
		ret.OrderId = result.OrderID
	}
	if len(result.OrderDetails) > 0 {
		ret.OrderDetails = result.OrderDetails
	}
	return ret
}

func isVMContractType(contractType corepb.Transaction_Contract_ContractType) bool {
	return contractType == corepb.Transaction_Contract_CreateSmartContract ||
		contractType == corepb.Transaction_Contract_TriggerSmartContract
}

func (slot *transactionInfoLogSlot) setAddress(addr tcommon.Address) []byte {
	if addr[0] == tcommon.AddressPrefixMainnet {
		copy(slot.address[:tcommon.AccountIDLength], addr[1:])
		return slot.address[:tcommon.AccountIDLength:tcommon.AccountIDLength]
	}
	copy(slot.address[:], addr[:])
	return slot.address[:tcommon.AddressLength:tcommon.AddressLength]
}

func (slot *transactionInfoLogSlot) setTopics(log *vm.Log) [][]byte {
	topicCount := log.TopicCount()
	oldLen := len(slot.topics)
	if cap(slot.topics) < topicCount {
		slot.topics = make([][]byte, topicCount)
	} else {
		if topicCount < oldLen {
			clear(slot.topics[topicCount:oldLen])
		}
		slot.topics = slot.topics[:topicCount]
	}
	for i := range topicCount {
		slot.topics[i] = log.Topic(i)
	}
	if len(slot.topics) > 0 {
		return slot.topics[:len(slot.topics):len(slot.topics)]
	}
	return nil
}

func (slot *transactionInfoSlot) prepareLogs(n int) {
	oldLogs := len(slot.logs)
	for i := n; i < oldLogs; i++ {
		slot.logs[i].log = corepb.TransactionInfo_Log{}
		clear(slot.logs[i].topics)
		slot.logs[i].topics = slot.logs[i].topics[:0]
	}
	if cap(slot.logs) < n {
		old := slot.logs[:cap(slot.logs)]
		slot.logs = make([]*transactionInfoLogSlot, n)
		copy(slot.logs, old)
	} else {
		slot.logs = slot.logs[:n]
	}
	for i := oldLogs; i < n; i++ {
		if slot.logs[i] == nil {
			slot.logs[i] = new(transactionInfoLogSlot)
		}
	}
	oldPointers := len(slot.logPointers)
	if cap(slot.logPointers) < n {
		slot.logPointers = make([]*corepb.TransactionInfo_Log, n)
	} else {
		if n < oldPointers {
			clear(slot.logPointers[n:oldPointers])
		}
		slot.logPointers = slot.logPointers[:n]
	}
}

// ProcessBlock executes all transactions in a block and pays the block reward.
// It does NOT commit state — the caller (InsertBlock/BuildBlock) is responsible
// for committing after any post-processing (e.g., maintenance).
// Returns the TransactionInfos for all executed transactions.
//
// With validateEnvelope enabled all signatures and permissions are checked
// against the parent state before tx 0. TAPOS, duplicates and actuator
// preconditions are checked in execution order.
//
// The db parameter carries non-rooted chain/runtime data visible during
// execution, such as TAPOS references and genesis witness metadata. Mutable
// state writes go through StateDB typed stores.
func ProcessBlock(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, validateEnvelope bool, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, error) {
	txInfos, _, err := processBlock(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, params.DefaultBlockNumForEnergyLimit, validateEnvelope, optionalGenesisHash(genesisHashOpt), nil, nil, nil, nil, nil, true, -1, nil)
	return txInfos, err
}

func ProcessBlockWithJavaAccountStateRoot(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, validateEnvelope bool, parentAccountStateRoot tcommon.Hash, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, tcommon.Hash, error) {
	return processBlock(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, params.DefaultBlockNumForEnergyLimit, validateEnvelope, optionalGenesisHash(genesisHashOpt), &parentAccountStateRoot, nil, nil, nil, nil, true, -1, nil)
}

func ProcessBlockWithEnergyFork(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, error) {
	txInfos, _, err := processBlock(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, optionalGenesisHash(genesisHashOpt), nil, nil, nil, nil, nil, true, -1, nil)
	return txInfos, err
}

func ProcessBlockWithJavaAccountStateRootAndEnergyFork(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, parentAccountStateRoot tcommon.Hash, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, tcommon.Hash, error) {
	return processBlock(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, optionalGenesisHash(genesisHashOpt), &parentAccountStateRoot, nil, nil, nil, nil, true, -1, nil)
}

// ProcessBlockTraced re-executes block against the supplied (copied) PARENT
// post-state, installing tracer only on the transaction at traceTxIndex. It is
// the debug_traceTransaction replay entry point: it does NOT commit, stops
// immediately after tracing traceTxIndex, skips post-transaction block rewards,
// and captures just the target tx's opcode/call stream (every earlier tx runs
// with a nil tracer at zero overhead). genesisHash is optional.
func ProcessBlockTraced(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, forkPassCache *forks.VersionPassCache, traceTxIndex int, tracer vm.Tracer, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, error) {
	return ProcessBlockTracedContext(context.Background(), statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, forkPassCache, traceTxIndex, tracer, genesisHashOpt...)
}

// ProcessBlockTracedContext is ProcessBlockTraced with cooperative context
// cancellation between replayed transactions.
func ProcessBlockTracedContext(ctx context.Context, statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, forkPassCache *forks.VersionPassCache, traceTxIndex int, tracer vm.Tracer, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, error) {
	txInfos, _, err := processBlockWithOptions(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, optionalGenesisHash(genesisHashOpt), nil, nil, nil, forkPassCache, nil, true, traceTxIndex, tracer, processBlockOptions{
		ctx:                  ctx,
		skipPostTransactions: true,
	})
	return txInfos, err
}

// ProcessBlockTracedFromContext re-executes block starting at startTxIndex
// against an already-positioned intra-block AsOf(txNum) state, installing
// tracer on traceTxIndex. When startTxIndex > 0, pre-tx block mutations
// (legacy repairs and TIP-2935 writeHistoryBlockHash) are skipped because they
// are already materialized at txNum >= beginTxNum.
func ProcessBlockTracedFromContext(ctx context.Context, statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, forkPassCache *forks.VersionPassCache, startTxIndex, traceTxIndex int, tracer vm.Tracer, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, error) {
	txInfos, _, err := processBlockWithOptions(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, optionalGenesisHash(genesisHashOpt), nil, nil, nil, forkPassCache, nil, true, traceTxIndex, tracer, processBlockOptions{
		ctx:                  ctx,
		skipPostTransactions: true,
		startTxIndex:         startTxIndex,
	})
	return txInfos, err
}

func processBlockTracedEach(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, forkPassCache *forks.VersionPassCache, tracerForTx func(index int, tx *types.Transaction) vm.Tracer, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, error) {
	return processBlockTracedEachContext(context.Background(), statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, forkPassCache, tracerForTx, genesisHashOpt...)
}

func processBlockTracedEachContext(ctx context.Context, statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, forkPassCache *forks.VersionPassCache, tracerForTx func(index int, tx *types.Transaction) vm.Tracer, genesisHashOpt ...tcommon.Hash) ([]*corepb.TransactionInfo, error) {
	txInfos, _, err := processBlockWithOptions(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, optionalGenesisHash(genesisHashOpt), nil, nil, nil, forkPassCache, nil, true, -1, nil, processBlockOptions{
		ctx:                  ctx,
		skipPostTransactions: true,
	}, tracerForTx)
	return txInfos, err
}

// ProcessBlockWithPrecompileHook re-executes block against the supplied parent
// post-state without committing or verifying transaction envelopes, invoking
// hook for every precompiled contract call (including inside reverted subframes
// or reverted transactions). It skips TransactionInfo collection and post-block
// reward/adaptive-energy settlement while keeping the TVM interpreter on its
// fast untraced loop.
func ProcessBlockWithPrecompileHook(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, forkPassCache *forks.VersionPassCache, hook func(txIndex int, tx *types.Transaction, ev vm.PrecompileCallEvent), genesisHashOpt ...tcommon.Hash) error {
	_, _, err := processBlockWithOptions(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, false, optionalGenesisHash(genesisHashOpt), nil, nil, nil, forkPassCache, nil, false, -1, nil, processBlockOptions{
		precompileHook:       hook,
		skipPostTransactions: true,
	})
	return err
}

// ProcessBlockWithCallTraces re-executes block against the supplied parent
// post-state on the fast untraced TVM loop (skipping signature checks, MuHash,
// TransactionInfo assembly, and post-block rewards) while collecting complete
// CallTraces (all 38 native contracts, TVM internal calls/creates/selfdestructs,
// and all 40 precompiles). Used by parallel offline backfill workers.
func ProcessBlockWithCallTraces(ctx context.Context, statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, forkPassCache *forks.VersionPassCache, collector *calltrace.BlockCollector, genesisHashOpt ...tcommon.Hash) (*rawdb.CallTraceBlockRecord, error) {
	if block == nil || block.Proto() == nil {
		return nil, errors.New("nil block")
	}
	if collector == nil {
		collector = new(calltrace.BlockCollector)
	}
	collector.Reset(block.Number(), len(block.Transactions()))
	_, _, err := processBlockWithOptions(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, false, optionalGenesisHash(genesisHashOpt), nil, nil, nil, forkPassCache, nil, false, -1, nil, processBlockOptions{
		ctx:                       ctx,
		canonicalStorageReadScope: true,
		callTraceCollector:        collector,
		skipPostTransactions:      true,
	})
	if err != nil {
		return nil, err
	}
	return collector.BuildRecord(), nil
}

func optionalGenesisHash(values []tcommon.Hash) tcommon.Hash {
	if len(values) == 0 {
		return tcommon.Hash{}
	}
	return values[0]
}

type processBlockOptions struct {
	canonicalStorageReadScope      bool
	timing                         *processBlockTiming
	saveInternalTx                 bool
	saveFeaturedInternalTx         bool
	saveCancelAllUnfreezeV2Details bool
	storageLearner                 *state.StateReadAhead
	// txExists reports whether tx (matching either its wire hash or canonical
	// Java hash) was already committed in an earlier canonical block (java-tron
	// Manager.validateDup). Consulted only when validateEnvelope is true. Any
	// storage/corruption error fails closed.
	txExists           func(*types.Transaction) (bool, error)
	precompileHook     func(txIndex int, tx *types.Transaction, ev vm.PrecompileCallEvent)
	callTraceCollector *calltrace.BlockCollector
	// ctx enables cooperative cancellation between transactions during trace
	// replays (debug_traceTransaction / debug_traceBlock*).
	ctx context.Context
	// skipPostTransactions skips end-of-block adaptive-energy updates, witness
	// rewards, and trailing transactions past traceTxIndex during read-only
	// trace replays whose mutated StateDB is never committed.
	skipPostTransactions bool
	// startTxIndex starts transaction execution at this ordinal when tracing
	// directly from an intra-block AsOf(txNum) state view (always 0 on canonical
	// block execution).
	startTxIndex int
	// cycleRewards and oldRewardVICache optionally expose BlockChain's active
	// reward sink and VI cache so standby witness reward settlement can batch
	// deltas in a stack slice without allocating a per-block map.
	cycleRewards     *cycleRewardAccumulator
	oldRewardVICache *state.OldRewardVICache
}

// processBlockTiming contains nested, diagnostic-only slices of applyBlock's
// Execute phase. It is deliberately passed through processBlockOptions so
// replay/debug callers pay no allocation and consensus behavior is untouched.
type processBlockTiming struct {
	Transactions       time.Duration
	VMTransactions     int
	NativeTransactions int
	VMExecution        time.Duration
	VMRawEnergyUsage   int64
	AccountStateRoot   time.Duration
	AdaptiveEnergy     time.Duration
	Rewards            time.Duration
}

func (t *processBlockTiming) observeTransactionType(contractType corepb.Transaction_Contract_ContractType) {
	if t == nil {
		return
	}
	if isVMContractType(contractType) {
		t.VMTransactions++
	} else {
		t.NativeTransactions++
	}
}

func (t *processBlockTiming) addVMExecution(duration time.Duration, rawEnergy int64) {
	if t == nil {
		return
	}
	t.VMExecution += duration
	t.VMRawEnergyUsage += rawEnergy
}

func processBlock(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, genesisHash tcommon.Hash, parentAccountStateRoot *tcommon.Hash, standbyPaySet *standbyWitnessPaySet, domainChanges *state.DomainChangeStage, forkPassCache *forks.VersionPassCache, txInfoBatch *transactionInfoBatch, collectTxInfos bool, traceTxIndex int, traceTracer vm.Tracer, traceForTxOpt ...func(index int, tx *types.Transaction) vm.Tracer) (txInfos []*corepb.TransactionInfo, javaAccountStateRoot tcommon.Hash, err error) {
	return processBlockWithOptions(statedb, dynProps, block, db, activeWitnesses, genesisTimestamp, energyLimitForkBlockNum, validateEnvelope, genesisHash, parentAccountStateRoot, standbyPaySet, domainChanges, forkPassCache, txInfoBatch, collectTxInfos, traceTxIndex, traceTracer, processBlockOptions{}, traceForTxOpt...)
}

func processBlockWithOptions(statedb *state.StateDB, dynProps *state.DynamicProperties, block *types.Block, db actuator.BufferedKVStore, activeWitnesses []tcommon.Address, genesisTimestamp int64, energyLimitForkBlockNum int64, validateEnvelope bool, genesisHash tcommon.Hash, parentAccountStateRoot *tcommon.Hash, standbyPaySet *standbyWitnessPaySet, domainChanges *state.DomainChangeStage, forkPassCache *forks.VersionPassCache, txInfoBatch *transactionInfoBatch, collectTxInfos bool, traceTxIndex int, traceTracer vm.Tracer, options processBlockOptions, traceForTxOpt ...func(index int, tx *types.Transaction) vm.Tracer) (txInfos []*corepb.TransactionInfo, javaAccountStateRoot tcommon.Hash, err error) {
	if block == nil || block.Proto() == nil {
		return nil, tcommon.Hash{}, errors.New("nil block")
	}
	transactions := block.Transactions()
	for i, tx := range transactions {
		if tx == nil || tx.Proto() == nil {
			return nil, tcommon.Hash{}, fmt.Errorf("tx %d: %w", i, ErrNoContract)
		}
	}
	// Fork stats and prevBlockTime are immutable throughout this block. Share
	// permanently-passed versions with the chain cache, but keep pending/false
	// results in a disposable block view so per-tx gates read each version only
	// once without delaying a quorum transition at the next block boundary.
	if forkPassCache == nil {
		forkPassCache = forks.NewVersionPassCache()
	}
	forkPassCache = forkPassCache.BlockScope()

	blockSnap := statedb.Snapshot()
	dpSnap := dynProps.Snapshot()
	defer func() {
		if err != nil {
			statedb.RevertToSnapshot(blockSnap)
			dynProps.RevertToSnapshot(dpSnap)
		} else {
			dynProps.CommitSnapshot(dpSnap)
		}
	}()
	// Capture the journal mark before pre-tx block mutations (TIP-2935
	// writeHistoryBlockHash) so tx 0's domain-change flush includes them in
	// flat temporal history on non-empty blocks instead of advancing
	// changeSet.journalMark past them.
	preTxDomainChangeMark := statedb.DomainChangeJournalMark()
	if domainChanges != nil {
		preTxDomainChangeMark = domainChanges.JournalMark()
	}

	// Reset per-block energy accumulator (matches java-tron Manager.processBlock).
	dynProps.SetBlockEnergyUsage(0)

	// Snapshot the chain head's timestamp before the tx loop. java-tron's
	// Manager.applyBlock runs processTransaction *before*
	// updateDynamicProperties(block), so during tx Execute the DP value
	// LatestBlockHeaderTimestamp is still the *previous* block's timestamp.
	// blockchain.go advances `LatestBlockHeaderTimestamp` only after this
	// function returns, so reading the DP here yields the prev-block
	// timestamp for the entire block.
	prevBlockTime := dynProps.LatestBlockHeaderTimestamp()
	prevBlockHeadSlot := HeadSlot(prevBlockTime, genesisTimestamp)

	// Manager.processBlock checks duplicate transactions before
	// preValidateTransactionSign, which marks every received transaction
	// verified against the parent AccountStore before tx 0 or history writes.
	if validateEnvelope && len(transactions) > 0 {
		var seenTxIDs map[tcommon.Hash]struct{}
		if len(transactions) > 1 {
			seenTxIDs = make(map[tcommon.Hash]struct{}, len(transactions))
		}
		for i, tx := range transactions {
			if options.ctx != nil && options.ctx.Err() != nil {
				return nil, tcommon.Hash{}, options.ctx.Err()
			}
			dupHash, canonHash, hasCanon := txLookupHashes(tx)
			if seenTxIDs != nil {
				if _, dup := seenTxIDs[dupHash]; dup {
					return nil, tcommon.Hash{}, fmt.Errorf("tx %d: %w", i, ErrDuplicateTransaction)
				}
				if hasCanon {
					if _, dup := seenTxIDs[canonHash]; dup {
						return nil, tcommon.Hash{}, fmt.Errorf("tx %d: %w", i, ErrDuplicateTransaction)
					}
				}
			}
			if options.txExists != nil {
				exists, dupErr := options.txExists(tx)
				if dupErr != nil {
					return nil, tcommon.Hash{}, fmt.Errorf("tx %d: check duplicate transaction: %w", i, dupErr)
				}
				if exists {
					return nil, tcommon.Hash{}, fmt.Errorf("tx %d: %w", i, ErrDuplicateTransaction)
				}
			}
			if seenTxIDs != nil {
				seenTxIDs[dupHash] = struct{}{}
				if hasCanon {
					seenTxIDs[canonHash] = struct{}{}
				}
			}
		}
		if genesisHash == (tcommon.Hash{}) && db != nil {
			h, _, readErr := vm.BlockHashByNumberStrict(db, 0)
			if readErr != nil {
				return nil, tcommon.Hash{}, fmt.Errorf("read genesis: %w", readErr)
			}
			genesisHash = h
		}
		isNile := genesisHash == params.NileGenesisHash
		interval := dynProps.MaintenanceTimeInterval()
		multiSigByAddress := forkPassCache.Pass(statedb, 27, prevBlockTime, interval, isNile)
		nilePQ1Active := isNile && forkPassCache.Pass(statedb, 37, prevBlockTime, interval, true)
		for i, tx := range transactions {
			if options.ctx != nil && options.ctx.Err() != nil {
				return nil, tcommon.Hash{}, options.ctx.Err()
			}
			envelopeErr := ValidateTxEnvelopeOnNetwork(tx, statedb, multiSigByAddress, nilePQ1Active, dynProps)
			if stateErr := statedb.Error(); stateErr != nil {
				return nil, tcommon.Hash{}, stateErr
			}
			if dpErr := dynProps.LazyError(); dpErr != nil {
				return nil, tcommon.Hash{}, dpErr
			}
			if envelopeErr != nil {
				return nil, tcommon.Hash{}, fmt.Errorf("tx %d: validate envelope: %w", i, envelopeErr)
			}
		}
	}
	if options.startTxIndex == 0 {
		writeHistoryBlockHash(statedb, dynProps, block.Number(), block.ParentHash())
	}
	accountStateMark := statedb.JournalMark()
	var txScratch applyTransactionScratch
	transactionStarted := time.Now()
	if options.canonicalStorageReadScope && len(transactions) > 0 {
		closeScope, openErr := statedb.BeginCanonicalStorageReadScope(block.Number())
		if openErr != nil {
			return nil, tcommon.Hash{}, openErr
		}
		defer func() { err = errors.Join(err, closeScope()) }()
	}
	txScratch.enableBlockTemplates = true
	txScratch.skipInternalTx = !options.saveInternalTx
	startIdx := options.startTxIndex
	if startIdx < 0 {
		startIdx = 0
	}
	endIdx := len(transactions) - 1
	if traceTxIndex >= startIdx && len(traceForTxOpt) == 0 && traceTxIndex < len(transactions) {
		endIdx = traceTxIndex
	}
	var txInfoSlots []transactionInfoSlot
	slotOffset := 0
	if txInfoBatch != nil {
		preparedSlots, preparedInfos := txInfoBatch.prepare(len(transactions))
		txInfoSlots = preparedSlots
		if collectTxInfos {
			txInfos = preparedInfos
		}
	} else {
		slotOffset = startIdx
		slotCount := 0
		if startIdx <= endIdx {
			slotCount = endIdx - startIdx + 1
		}
		if slotCount > 0 {
			txInfoSlots = make([]transactionInfoSlot, slotCount)
		}
		if collectTxInfos {
			txInfoLen := len(transactions)
			if traceTxIndex >= startIdx && len(traceForTxOpt) == 0 && traceTxIndex < len(transactions) {
				txInfoLen = traceTxIndex + 1
			}
			txInfos = make([]*corepb.TransactionInfo, txInfoLen)
		}
	}
	flushDomainChanges := func(txIndex int, mark int) error {
		if txIndex == 0 && preTxDomainChangeMark < mark {
			mark = preTxDomainChangeMark
		}
		if domainChanges != nil {
			if err := domainChanges.FlushOrdinal(mark, uint64(txIndex)); err != nil {
				return fmt.Errorf("tx %d domain changes: %w", txIndex, err)
			}
			return nil
		}
		txNum, err := statedb.DomainChangeTxNumAtOrdinal(uint64(txIndex))
		if err != nil {
			return fmt.Errorf("tx %d state txNum: %w", txIndex, err)
		}
		if err := statedb.FlushDomainChangesSince(mark, txNum); err != nil {
			return fmt.Errorf("tx %d domain changes: %w", txIndex, err)
		}
		return nil
	}

	var txCallTrace *calltrace.TxCollector
	type precompileHookCursor struct {
		idx int
		tx  *types.Transaction
	}
	var precompileCursor *precompileHookCursor
	if options.precompileHook != nil {
		precompileCursor = &precompileHookCursor{}
	}
	if options.callTraceCollector != nil {
		txCallTrace = new(calltrace.TxCollector)
		options.callTraceCollector.Reset(block.Number(), len(transactions))
		txScratch.callTraceHook = txCallTrace.HandleVMCallTrace
		txScratch.marketMakerHook = txCallTrace.RecordMarketMaker
		if precompileCursor != nil {
			txScratch.precompileHook = func(ev vm.PrecompileCallEvent) {
				txCallTrace.HandlePrecompile(ev)
				options.precompileHook(precompileCursor.idx, precompileCursor.tx, ev)
			}
		} else {
			txScratch.precompileHook = txCallTrace.HandlePrecompile
		}
	} else {
		txScratch.callTraceHook = nil
		txScratch.marketMakerHook = nil
		if precompileCursor != nil {
			txScratch.precompileHook = func(ev vm.PrecompileCallEvent) {
				options.precompileHook(precompileCursor.idx, precompileCursor.tx, ev)
			}
		} else {
			txScratch.precompileHook = nil
		}
	}

	for i := startIdx; i < len(transactions); i++ {
		tx := transactions[i]
		if options.ctx != nil {
			if err := options.ctx.Err(); err != nil {
				return nil, tcommon.Hash{}, err
			}
		}
		options.timing.observeTransactionType(tx.ContractType())
		if validateEnvelope {
			if err := ValidateTAPOSStrict(tx, db); err != nil {
				return nil, tcommon.Hash{}, fmt.Errorf("tx %d: validate tapos: %w", i, err)
			}
		}
		domainChangeMark := statedb.DomainChangeJournalMark()
		if domainChanges != nil {
			domainChangeMark = domainChanges.JournalMark()
		}
		if dynProps.ConsensusLogicOptimization() {
			if err := ValidateTxRetCount(tx); err != nil {
				return nil, tcommon.Hash{}, fmt.Errorf("tx %d: %w", i, err)
			}
		}
		// Permissions are already verified. Actuator validation still observes
		// the effects of all earlier transactions in this block.
		if statedb.BalanceTraceActive() {
			txHash := types.CanonicalJavaTransactionHash(tx)
			statedb.BeginBalanceTraceTransaction(txHash.Bytes(), tx.ContractType().String())
		}
		//
		// traceTracer is installed only on the target tx index (debug_traceTransaction
		// replay); -1 disables it for the normal block-apply path.
		var txTracer vm.Tracer
		if len(traceForTxOpt) > 0 && traceForTxOpt[0] != nil {
			txTracer = traceForTxOpt[0](i, tx)
		} else if traceTxIndex >= 0 && i == traceTxIndex {
			txTracer = traceTracer
		}
		slot := &txInfoSlots[i-slotOffset]
		internalTxArena := &slot.internalTxArena
		internalTxArena.Reset()
		executionLogArena := &slot.executionLogArena
		executionLogArena.Reset()
		var (
			observeStorage  bool
			observeContract tcommon.Address
			observeCall     state.TriggerStorageCallWords
		)
		if options.storageLearner != nil && tx.ContractType() == corepb.Transaction_Contract_TriggerSmartContract {
			if msg, decErr := tx.DecodedContract(); decErr == nil {
				if trig, ok := msg.(*contractpb.TriggerSmartContract); ok && len(trig.ContractAddress) == tcommon.AddressLength && len(trig.OwnerAddress) == tcommon.AddressLength && len(trig.Data) >= 4 {
					contractAddr := tcommon.BytesToAddress(trig.ContractAddress)
					var sel [4]byte
					copy(sel[:], trig.Data[:4])
					gen, hasGen := statedb.PeekAccountKVGeneration(contractAddr)
					if !hasGen || options.storageLearner.NeedsStorageObservation(contractAddr, gen, sel) {
						if callWords, matched := state.ExtractTriggerStorageWords(trig.OwnerAddress, trig.Data); matched {
							observeStorage = true
							observeContract = contractAddr
							observeCall = callWords
							statedb.BeginStorageReadObservation(contractAddr)
						}
					}
				}
			}
		}
		if txCallTrace != nil {
			txCallTrace.Reset()
		}
		if precompileCursor != nil {
			precompileCursor.idx = i
			precompileCursor.tx = tx
		}
		if txTracer != nil && options.ctx != nil {
			if deadline, ok := options.ctx.Deadline(); ok {
				txScratch.traceDeadline = deadline
			} else {
				txScratch.traceDeadline = time.Time{}
			}
		} else {
			txScratch.traceDeadline = time.Time{}
		}
		result, err := applyTransactionWithScratch(statedb, dynProps, tx, prevBlockTime, true, prevBlockHeadSlot, block.Timestamp(), block.Number(), db, activeWitnesses, energyLimitForkBlockNum, genesisHash, block.WitnessAddress(), true, false, true, forkPassCache, txTracer, &txScratch, internalTxArena, executionLogArena)
		if observeStorage {
			observedSlots := statedb.FinishStorageReadObservation()
			if err == nil && result != nil && result.ContractRet == int32(corepb.Transaction_Result_SUCCESS) && len(observedSlots) > 0 {
				if gen, hasGen := statedb.PeekAccountKVGeneration(observeContract); hasGen {
					options.storageLearner.ObserveContractSlotWords(observeContract, gen, observeCall, observedSlots)
				}
			}
		}
		if err != nil {
			return nil, tcommon.Hash{}, fmt.Errorf("tx %d: %w", i, err)
		}
		if err := ValidateTxVMContractRet(tx, corepb.Transaction_ResultContractResult(result.ContractRet)); err != nil {
			vm.ReleaseExecutionLogs(result.Logs)
			result.Logs = nil
			return nil, tcommon.Hash{}, fmt.Errorf("tx %d: %w", i, err)
		}
		if txCallTrace != nil {
			txSuccess := result != nil && (result.ContractRet == int32(corepb.Transaction_Result_SUCCESS) || result.ContractRet == int32(corepb.Transaction_Result_DEFAULT))
			var createdAddr *tcommon.Address
			if result != nil && len(result.ContractAddress) == tcommon.AddressLength && tx.ContractType() == corepb.Transaction_Contract_CreateSmartContract {
				a := tcommon.BytesToAddress(result.ContractAddress)
				createdAddr = &a
			}
			txCallTrace.RecordNativeContract(tx, createdAddr, txSuccess)
			options.callTraceCollector.FlushTx(uint32(i), txSuccess, txCallTrace)
		}
		if collectTxInfos {
			txInfos[i] = slot.build(tx, result, block.Number(), block.Timestamp(), dynProps.AllowTransactionFeePool())
		}
		var balanceTraceStatus string
		if statedb.BalanceTraceActive() {
			balanceTraceStatus = balanceTraceTransactionStatus(result)
		}
		// When collected, TransactionInfo now owns copies of the log slice headers
		// while their immutable payload bytes stay independently allocated. Stored
		// replay with an archived TransactionRet needs neither copy. In both cases,
		// recycle the VM's []Log backing before the block-local Result sink is
		// cleared by the next transaction.
		vm.ReleaseExecutionLogs(result.Logs)
		result.Logs = nil
		statedb.FinalizeTransaction()
		if statedb.BalanceTraceActive() {
			statedb.EndBalanceTraceTransaction(balanceTraceStatus)
		}
		if err := flushDomainChanges(i, domainChangeMark); err != nil {
			return nil, tcommon.Hash{}, err
		}

		accumulateBlockEnergyUsage(dynProps, statedb, prevBlockTime, result, forkPassCache)
		if isVMContractType(tx.ContractType()) {
			options.timing.addVMExecution(result.VMExecutionDuration, result.VMRawEnergyUsage)
		}
		if traceTxIndex >= 0 && len(traceForTxOpt) == 0 && i == traceTxIndex {
			if options.skipPostTransactions {
				if collectTxInfos {
					txInfos = txInfos[:i+1]
					filterTransactionInfoInternalTransactions(txInfos[startIdx:i+1], options.saveInternalTx, options.saveFeaturedInternalTx, options.saveCancelAllUnfreezeV2Details)
				}
				return txInfos, tcommon.Hash{}, nil
			}
			break
		}
	}

	if options.timing != nil {
		options.timing.Transactions = time.Since(transactionStarted)
	}
	if options.skipPostTransactions {
		filterTransactionInfoInternalTransactions(txInfos, options.saveInternalTx, options.saveFeaturedInternalTx, options.saveCancelAllUnfreezeV2Details)
		return txInfos, javaAccountStateRoot, nil
	}

	if parentAccountStateRoot != nil {
		phaseStart := time.Now()
		javaAccountStateRoot, err = defaultStateRootAdapter.JavaAccountStateRoot(statedb, *parentAccountStateRoot, accountStateMark)
		if err != nil {
			return nil, tcommon.Hash{}, fmt.Errorf("account state root: %w", err)
		}
		if options.timing != nil {
			options.timing.AccountStateRoot = time.Since(phaseStart)
		}
	}

	// Per-block adaptive energy limit adjustment. Under harden, an overflow in the
	// ceiling computation rejects the block (java ArithmeticException unwinds the
	// block-processing stack); the named-return + deferred revert above mirror that.
	if dynProps.AllowAdaptiveEnergy() {
		phaseStart := time.Now()
		UpdateTotalEnergyAverageUsage(dynProps, genesisTimestamp)
		if err = UpdateAdaptiveTotalEnergyLimit(dynProps); err != nil {
			return nil, tcommon.Hash{}, fmt.Errorf("adaptive total energy limit: %w", err)
		}
		if options.timing != nil {
			options.timing.AdaptiveEnergy = time.Since(phaseStart)
		}
	}

	// Pay block reward to witness (and standby top-127 when change_delegation
	// is active — the new-algorithm reward path goes through payBlockReward
	// which splits by brokerage and accumulates the voter pool). java-tron
	// runs this after adaptive-energy updates, then pays the transaction-fee
	// pool reward from the same payReward path.
	witnessAddr := block.WitnessAddress()
	if witnessAddr != (tcommon.Address{}) {
		phaseStart := time.Now()
		payBlockReward(db, statedb, dynProps, witnessAddr, dynProps.WitnessPayPerBlock())
		// java-tron observes WitnessStore at reward time, after transactions.
		// The cached set is reusable only while StateDB's membership/vote
		// generation still matches; payStandbyWitnessWithSet rebuilds from the
		// post-transaction view on any mutation, preserving the same result.
		payStandbyWitnessWithSetAndSink(db, statedb, dynProps, standbyPaySet, options.cycleRewards, options.oldRewardVICache)
		payTransactionFeeReward(db, statedb, dynProps, witnessAddr)
		if err := statedb.Error(); err != nil {
			return nil, tcommon.Hash{}, fmt.Errorf("post-transaction reward state error: %w", err)
		}
		if options.timing != nil {
			options.timing.Rewards = time.Since(phaseStart)
		}
	}
	filterTransactionInfoInternalTransactions(txInfos, options.saveInternalTx, options.saveFeaturedInternalTx, options.saveCancelAllUnfreezeV2Details)

	return txInfos, javaAccountStateRoot, nil
}

// filterTransactionInfoInternalTransactions mirrors java-tron's
// TransactionUtil.newTransactionInfo node-local vm.save* filtering.
func filterTransactionInfoInternalTransactions(infos []*corepb.TransactionInfo, saveInternal, saveFeatured, saveCancelDetails bool) {
	for _, info := range infos {
		if info == nil || len(info.InternalTransactions) == 0 {
			continue
		}
		if !saveInternal {
			info.InternalTransactions = nil
			continue
		}
		if !saveFeatured {
			kept := info.InternalTransactions[:0]
			for _, internal := range info.InternalTransactions {
				if internal == nil {
					continue
				}
				note := internal.Note
				if bytes.Equal(note, []byte("call")) || bytes.Equal(note, []byte("create")) || bytes.Equal(note, []byte("suicide")) {
					kept = append(kept, internal)
				}
			}
			if len(kept) == 0 {
				info.InternalTransactions = nil
			} else {
				info.InternalTransactions = kept[:len(kept):len(kept)]
			}
			continue
		}
		if !saveCancelDetails {
			for _, internal := range info.InternalTransactions {
				if internal != nil && bytes.Equal(internal.Note, []byte("cancelAllUnfreezeV2")) {
					internal.Extra = ""
				}
			}
		}
	}
}

func balanceTraceTransactionStatus(result *actuator.Result) string {
	if result == nil {
		return "SUCCESS"
	}
	ret := corepb.Transaction_ResultContractResult(result.ContractRet)
	if ret == corepb.Transaction_Result_DEFAULT {
		return "SUCCESS"
	}
	status := ret.String()
	if status == "" {
		return "SUCCESS"
	}
	return status
}
