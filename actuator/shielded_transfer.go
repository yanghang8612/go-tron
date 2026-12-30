package actuator

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/zksnark"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// ShieldedTransferActuator handles shielded (Sapling) ZEN token transfers.
type ShieldedTransferActuator struct{}

const (
	zcEncCiphertextSize = 580
	zcOutCiphertextSize = 80
	zcElementSize       = 32
	zcProofSize         = 192
	zcSignatureSize     = 64

	maxLocalZKProofCacheEntries = 8192
)

var (
	localZKProofCacheMu   sync.RWMutex
	localZKProofCache     = make(map[common.Hash]bool, 256)
	localZKProofCacheRing [maxLocalZKProofCacheEntries]common.Hash
	localZKProofCacheHead int
	localZKProofCacheFull bool
)

type shieldedProofBinding struct {
	txHash common.Hash
	key    common.Hash
}

// The transaction ID alone does not bind the state-dependent creation fee
// or the configured ZEN token used to build the signing hash.
func localZKProofKey(txHash common.Hash, valueBalance int64, signHash []byte) common.Hash {
	var input [32 + 8 + 32]byte
	copy(input[:32], txHash[:])
	binary.BigEndian.PutUint64(input[32:40], uint64(valueBalance))
	copy(input[40:], signHash)
	return sha256.Sum256(input[:])
}

func readLocalZKProofResult(key common.Hash) (bool, bool) {
	localZKProofCacheMu.RLock()
	val, ok := localZKProofCache[key]
	localZKProofCacheMu.RUnlock()
	return val, ok
}

func writeLocalZKProofResult(key common.Hash, val bool) {
	if key == (common.Hash{}) {
		return
	}
	localZKProofCacheMu.Lock()
	if _, exists := localZKProofCache[key]; !exists {
		if localZKProofCacheFull {
			delete(localZKProofCache, localZKProofCacheRing[localZKProofCacheHead])
		}
		localZKProofCacheRing[localZKProofCacheHead] = key
		localZKProofCacheHead++
		if localZKProofCacheHead >= maxLocalZKProofCacheEntries {
			localZKProofCacheHead = 0
			localZKProofCacheFull = true
		}
	}
	localZKProofCache[key] = val
	localZKProofCacheMu.Unlock()
}

type historicalShieldedProofCompat struct {
	genesisHash common.Hash
	blockNumber uint64
	txHash      common.Hash
	contractRet corepb.Transaction_ResultContractResult
}

var historicalShieldedProofCompatEntries = []historicalShieldedProofCompat{
	{
		genesisHash: params.NileGenesisHash,
		blockNumber: 1_685_186,
		txHash:      common.HexToHash("c3739ddc0909642006876309440c3733d0bcda66500f958cbc7090d984676f68"),
		contractRet: corepb.Transaction_Result_SUCCESS,
	},
	{
		genesisHash: params.NileGenesisHash,
		blockNumber: 1_685_793,
		txHash:      common.HexToHash("d43de24389ee218b53452153403ac78590bc1e96391522ed5f80306a2f811a80"),
		contractRet: corepb.Transaction_Result_SUCCESS,
	},
	{
		genesisHash: params.NileGenesisHash,
		blockNumber: 1_685_975,
		txHash:      common.HexToHash("30ea095b1eab1deedf01e40a1045916b71a36dd8fc3b21488037f84d07a84d6a"),
		contractRet: corepb.Transaction_Result_SUCCESS,
	},
}

func (a *ShieldedTransferActuator) getContract(ctx *Context) (*contractpb.ShieldedTransferContract, error) {
	return decodedContract[*contractpb.ShieldedTransferContract](ctx, "ShieldedTransferContract")
}

// calcFee returns the fee charged for this shielded transaction in ZEN smallest units.
// If the transparent receiver account does not yet exist, the create-account fee applies.
func (a *ShieldedTransferActuator) calcFee(ctx *Context, c *contractpb.ShieldedTransferContract) int64 {
	if usesHistoricalNileShieldedSingleFee(ctx) {
		return ctx.DynProps.ShieldedTransactionFee()
	}
	if len(c.TransparentToAddress) > 0 {
		to := common.BytesToAddress(c.TransparentToAddress)
		if !ctx.State.AccountExists(to) {
			return ctx.DynProps.ShieldedTransactionCreateAccountFee()
		}
	}
	return ctx.DynProps.ShieldedTransactionFee()
}

func (a *ShieldedTransferActuator) Validate(ctx *Context) error {
	if !ctx.DynProps.AllowSameTokenName() {
		return errors.New("shielded transaction is not allowed before ALLOW_SAME_TOKEN_NAME")
	}
	if !ctx.DynProps.AllowShieldedTransaction() {
		return errors.New("shielded transactions are not enabled")
	}
	c, err := a.getContract(ctx)
	if err != nil {
		return err
	}

	hasFrom := len(c.TransparentFromAddress) > 0
	hasTo := len(c.TransparentToAddress) > 0

	if hasFrom && len(c.SpendDescription) > 0 {
		return errors.New("shielded transfer has more than one sender")
	}
	if !hasFrom && len(c.SpendDescription) == 0 {
		return errors.New("shielded transfer has no sender")
	}
	if len(c.SpendDescription) > 1 {
		return errors.New("shielded transfer has too many spend notes")
	}
	if len(c.ReceiveDescription) == 0 {
		return errors.New("shielded transfer has no output commitment")
	}
	if len(c.ReceiveDescription) > 2 {
		return errors.New("shielded transfer has too many receivers")
	}
	if c.FromAmount < 0 {
		return errors.New("from_amount must not be negative")
	}
	if c.ToAmount < 0 {
		return errors.New("to_amount must not be negative")
	}
	if !hasFrom && c.FromAmount != 0 {
		return errors.New("from_amount must be zero without transparent sender")
	}
	if !hasTo && c.ToAmount != 0 {
		return errors.New("to_amount must be zero without transparent receiver")
	}

	var from common.Address
	if hasFrom {
		var err error
		from, err = checkedAddress(c.TransparentFromAddress, "transparent_from_address")
		if err != nil {
			return err
		}
		if c.FromAmount <= 0 {
			return errors.New("from_amount must be greater than 0")
		}
	}
	var to common.Address
	if hasTo {
		var err error
		to, err = checkedAddress(c.TransparentToAddress, "transparent_to_address")
		if err != nil {
			return err
		}
		if c.ToAmount <= 0 {
			return errors.New("to_amount must be greater than 0")
		}
		if hasFrom && to == from {
			return errors.New("can't transfer zen to yourself")
		}
	}

	proofCompatReplay := isHistoricalNileShieldedProofCompatReplay(ctx)

	// Check for double spends
	seenNullifiers := make(map[string]struct{}, len(c.SpendDescription))
	for _, spend := range c.SpendDescription {
		if len(spend.Nullifier) == 0 {
			return errors.New("spend description missing nullifier")
		}
		key := string(spend.Nullifier)
		if _, ok := seenNullifiers[key]; ok {
			return errors.New("duplicate sapling nullifiers in this transaction")
		}
		seenNullifiers[key] = struct{}{}
		if !proofCompatReplay {
			if !zksnark.NewMerkleContainer(ctx.State).AnchorExists(spend.Anchor) {
				return errors.New("Rt is invalid.")
			}
			if ctx.State.HasNullifier(spend.Nullifier) {
				return errors.New("note has been spend in this transaction")
			}
		}
	}
	seenCommitments := make(map[string]struct{}, len(c.ReceiveDescription))
	for _, recv := range c.ReceiveDescription {
		if len(recv.NoteCommitment) == 0 {
			return errors.New("receive description missing note commitment")
		}
		key := string(recv.NoteCommitment)
		if _, ok := seenCommitments[key]; ok {
			return errors.New("duplicate cm in receive_description")
		}
		seenCommitments[key] = struct{}{}
	}

	fee := a.calcFee(ctx, c)

	// Check transparent sender has sufficient ZEN balance
	zenID := ctx.DynProps.ZenTokenID()
	projectedZEN := make(map[common.Address]int64, 3)
	zenBal := func(addr common.Address) int64 {
		if bal, seen := projectedZEN[addr]; seen {
			return bal
		}
		bal := ctx.State.GetTRC10Balance(addr, zenID)
		projectedZEN[addr] = bal
		return bal
	}
	if hasFrom {
		if !ctx.State.AccountExists(from) {
			return errors.New("transparent sender account does not exist")
		}
		fromBal := zenBal(from)
		if fromBal < c.FromAmount {
			return errors.New("insufficient ZEN balance for shielded transfer")
		}
		if c.FromAmount <= fee {
			return errors.New("fromAmount must be greater than fee")
		}
		projectedZEN[from] = fromBal - c.FromAmount
	}
	blackhole := ctx.State.BlackholeAddress()
	bhBal, ok := checkedAddInt64(zenBal(blackhole), fee)
	if !ok || bhBal < 0 {
		return errors.New("blackhole ZEN balance overflow")
	}
	projectedZEN[blackhole] = bhBal
	if hasTo {
		toBal := zenBal(to)
		if toBal > math.MaxInt64-c.ToAmount {
			return errors.New("recipient ZEN balance overflow")
		}
		projectedZEN[to] = toBal + c.ToAmount
	}

	txHash := ctx.Tx.Hash()
	txID := txHash.Bytes()

	valueBalance, ok := checkedSubInt64(c.ToAmount, c.FromAmount)
	if ok {
		valueBalance, ok = checkedAddInt64(valueBalance, fee)
	}
	if !ok {
		_ = ctx.State.WriteZKProofResult(txID, false)
		return errors.New("shielded pool value overflow")
	}
	signHash, err := shieldedTransactionSignHash(ctx, c)
	if err != nil {
		return err
	}
	key := localZKProofKey(txHash, valueBalance, signHash)
	previous := ctx.shieldedProof
	ctx.shieldedProof = &shieldedProofBinding{txHash: txHash, key: key}

	recordProofFail := func(cacheLocally bool) {
		if cacheLocally {
			writeLocalZKProofResult(key, false)
		}
		_ = ctx.State.WriteZKProofResult(txID, false)
	}
	recordProofPass := func(cacheLocally bool) error {
		if cacheLocally {
			writeLocalZKProofResult(key, true)
		}
		return ctx.State.WriteZKProofResult(txID, true)
	}

	// Even a verified proof cannot authorize an insolvent pool.
	newPool, ok := checkedAddInt64(ctx.DynProps.TotalShieldedPoolValue(), -valueBalance)
	if valueBalance == math.MinInt64 || !ok || newPool < 0 {
		recordProofFail(true)
		return errors.New("total shielded pool value can not below 0")
	}
	// Java's rooted row retains its wire-compatible transaction ID. A row
	// staged by a previous attempt is stale when its verification inputs changed.
	skipProofVerification := proofCompatReplay
	cached, found, err := ctx.State.ReadZKProofResultStrict(txID)
	if err != nil {
		return err
	}
	if previous != nil && previous.txHash == txHash && previous.key != key {
		found = false
	}
	if !found {
		cached, found = readLocalZKProofResult(key)
		if found && !cached {
			recordProofFail(false)
		}
	}
	if found {
		if cached {
			return recordProofPass(false)
		}
		if !proofCompatReplay && !isHistoricalShieldedProofCompatAllowed(ctx, txHash) {
			return errors.New("record is fail, skip proof")
		}
		skipProofVerification = true
	}
	if skipProofVerification {
		// Do not cache historical ContractRet-gated bypasses in the process-wide
		// local cache so mismatched-Ret validations still run real proof checks.
		return recordProofPass(false)
	}

	if err := validateShieldedProofShape(c); err != nil {
		recordProofFail(true)
		return err
	}
	if err := zksnark.VerifyShieldedTransfer(c, valueBalance, signHash); err != nil {
		if isHistoricalShieldedProofCompatAllowed(ctx, txHash) {
			return recordProofPass(false)
		}
		// Only cache deterministic proof failures when the Sapling backend is
		// actually available (not transient missing-params errors).
		cacheNegative := !errors.Is(err, zksnark.ErrProofVerificationUnavailable) &&
			!errors.Is(err, zksnark.ErrProofParamsUnavailable)
		recordProofFail(cacheNegative)
		return err
	}

	return recordProofPass(true)
}

func isHistoricalNileShieldedProofCompatReplay(ctx *Context) bool {
	if ctx == nil || !forks.HistoricalNileShieldedTransfer(ctx.EffectiveGenesisHash(), ctx.BlockNumber) {
		return false
	}
	ret, ok := expectedContractRet(ctx)
	return ok && ret == corepb.Transaction_Result_SUCCESS
}

func usesHistoricalNileShieldedSingleFee(ctx *Context) bool {
	return isHistoricalNileShieldedProofCompatReplay(ctx)
}

func isHistoricalShieldedProofCompatAllowed(ctx *Context, txHash common.Hash) bool {
	entry, ok := findHistoricalShieldedProofCompat(ctx, txHash)
	if !ok {
		return false
	}
	if ret, ok := expectedContractRet(ctx); ok && ret != entry.contractRet {
		return false
	}
	return true
}

func findHistoricalShieldedProofCompat(ctx *Context, txHash common.Hash) (historicalShieldedProofCompat, bool) {
	if ctx == nil {
		return historicalShieldedProofCompat{}, false
	}
	genesisHash := ctx.EffectiveGenesisHash()
	for _, entry := range historicalShieldedProofCompatEntries {
		if ctx.BlockNumber == entry.blockNumber && txHash == entry.txHash && genesisHash == entry.genesisHash {
			return entry, true
		}
	}
	return historicalShieldedProofCompat{}, false
}

func validateShieldedProofShape(c *contractpb.ShieldedTransferContract) error {
	for _, spend := range c.SpendDescription {
		if len(spend.ValueCommitment) != zcElementSize ||
			len(spend.Anchor) != zcElementSize ||
			len(spend.Nullifier) != zcElementSize ||
			len(spend.Rk) != zcElementSize ||
			len(spend.Zkproof) != zcProofSize ||
			len(spend.SpendAuthoritySignature) != zcSignatureSize {
			return errors.New("librustzcashSaplingCheckSpend error")
		}
	}
	for _, recv := range c.ReceiveDescription {
		if len(recv.CEnc) != zcEncCiphertextSize || len(recv.COut) != zcOutCiphertextSize {
			return errors.New("Cout or CEnc size error")
		}
		if len(recv.ValueCommitment) != zcElementSize ||
			len(recv.NoteCommitment) != zcElementSize ||
			len(recv.Epk) != zcElementSize ||
			len(recv.Zkproof) != zcProofSize {
			return errors.New("librustzcashSaplingCheckOutput error")
		}
	}
	if len(c.BindingSignature) != zcSignatureSize {
		return errors.New("librustzcashSaplingFinalCheck error")
	}
	return nil
}

func shieldedTransactionSignHash(ctx *Context, c *contractpb.ShieldedTransferContract) ([]byte, error) {
	if ctx == nil || ctx.Tx == nil || ctx.Tx.Proto() == nil || ctx.Tx.Proto().RawData == nil {
		return nil, errors.New("transaction raw data missing")
	}
	signContract := &contractpb.ShieldedTransferContract{
		TransparentFromAddress: c.TransparentFromAddress,
		FromAmount:             c.FromAmount,
		ReceiveDescription:     c.ReceiveDescription,
		TransparentToAddress:   c.TransparentToAddress,
		ToAmount:               c.ToAmount,
	}
	for _, spend := range c.SpendDescription {
		cloned := proto.Clone(spend).(*contractpb.SpendDescription)
		cloned.SpendAuthoritySignature = nil
		signContract.SpendDescription = append(signContract.SpendDescription, cloned)
	}
	param, err := anypb.New(signContract)
	if err != nil {
		return nil, err
	}
	raw := proto.Clone(ctx.Tx.Proto().RawData).(*corepb.TransactionRaw)
	raw.Contract = []*corepb.Transaction_Contract{{
		Type:      corepb.Transaction_Contract_ShieldedTransferContract,
		Parameter: param,
	}}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return nil, err
	}
	zen, ok := ctx.DynProps.GetString("zen_token_id")
	if !ok {
		zen = strconv.FormatInt(ctx.DynProps.ZenTokenID(), 10)
	}
	tokenHash := sha256.Sum256([]byte(zen))
	merged := make([]byte, 0, len(tokenHash)+len(rawBytes))
	merged = append(merged, tokenHash[:]...)
	merged = append(merged, rawBytes...)
	sum := sha256.Sum256(merged)
	return sum[:], nil
}

func (a *ShieldedTransferActuator) Execute(ctx *Context) (*Result, error) {
	c, err := a.getContract(ctx)
	if err != nil {
		return nil, err
	}

	zenID := ctx.DynProps.ZenTokenID()
	fee := a.calcFee(ctx, c)

	blackhole := ctx.State.BlackholeAddress()
	// Preflight the credit before mutating either account. If Blackhole
	// funds the transfer, its debit precedes the fee in Java.
	balance := ctx.State.GetTRC10Balance(blackhole, zenID)
	if err := ctx.State.Error(); err != nil {
		return nil, err
	}
	var from common.Address
	if len(c.TransparentFromAddress) > 0 {
		from, err = checkedAddress(c.TransparentFromAddress, "transparent_from_address")
		if err != nil {
			return nil, err
		}
		if from == blackhole {
			var ok bool
			if balance, ok = checkedSubInt64(balance, c.FromAmount); !ok {
				return nil, &common.ArithmeticOverflowError{Operation: "blackhole ZEN balance overflow"}
			}
		}
	}
	if _, ok := checkedAddInt64(balance, fee); !ok {
		return nil, &common.ArithmeticOverflowError{Operation: "blackhole ZEN balance overflow"}
	}
	if len(c.TransparentFromAddress) > 0 {
		if err := ctx.State.SubTRC10Balance(from, zenID, c.FromAmount); err != nil {
			return nil, err
		}
	}
	if fee > 0 {
		ctx.State.AddTRC10Balance(blackhole, zenID, fee)
	} else if fee == 0 {
		// Commons.adjustAssetBalanceV2 still puts the account, without a map entry.
		ctx.State.MarkJavaAccountStorePut(blackhole)
	} else if err := ctx.State.SubTRC10Balance(blackhole, zenID, -fee); err != nil {
		return nil, err
	}

	// Record spend nullifiers to prevent double-spend. Enforce HasNullifier
	// unconditionally in Execute (matching java-tron ShieldedTransferActuator.executeShielded).
	for _, spend := range c.SpendDescription {
		if len(spend.Nullifier) == 0 {
			continue
		}
		if ctx.State.HasNullifier(spend.Nullifier) {
			return nil, errors.New("double spend")
		}
		if err := ctx.State.WriteNullifier(spend.Nullifier); err != nil {
			return nil, err
		}
	}

	merkle := zksnark.NewMerkleContainer(ctx.State)
	if len(c.ReceiveDescription) > 0 {
		if cur := merkle.GetCurrent(); cur != nil {
			if err := cur.WfCheck(); err != nil {
				return nil, fmt.Errorf("merkle tree wfcheck: %w", err)
			}
		}
	}
	for _, recv := range c.ReceiveDescription {
		if len(recv.NoteCommitment) == 0 {
			continue
		}
		if err := ctx.State.AppendNoteCommitment(recv.NoteCommitment); err != nil {
			return nil, err
		}
		var cm zksnark.PedersenHash
		copy(cm[:], recv.NoteCommitment)
		if err := merkle.AppendCommitment(cm); err != nil {
			return nil, fmt.Errorf("append commitment to merkle tree: %w", err)
		}
	}

	// Credit transparent receiver
	if len(c.TransparentToAddress) > 0 {
		to, err := checkedAddress(c.TransparentToAddress, "transparent_to_address")
		if err != nil {
			return nil, err
		}
		if !ctx.State.AccountExists(to) {
			ctx.State.CreateAccountWithTime(to, corepb.AccountType_Normal, ctx.HeadBlockTimestamp())
			if ctx.DynProps.AllowMultiSign() {
				ctx.State.ApplyDefaultAccountPermissions(to, ctx.DynProps)
			}
		}
		ctx.State.AddTRC10Balance(to, zenID, c.ToAmount)
	}

	// Adjust and verify shielded pool total matching java-tron
	// Commons.adjustTotalShieldedPoolValue(addExact(subtractExact(toAmount, fromAmount), fee)).
	valueBalance, ok := checkedSubInt64(c.ToAmount, c.FromAmount)
	if !ok {
		return nil, errors.New("shielded pool value overflow")
	}
	valueBalance, ok = checkedAddInt64(valueBalance, fee)
	if !ok {
		return nil, errors.New("shielded pool value overflow")
	}
	newPool, ok := checkedAddInt64(ctx.DynProps.TotalShieldedPoolValue(), -valueBalance)
	if valueBalance == math.MinInt64 || !ok || newPool < 0 {
		return nil, errors.New("total shielded pool value can not below 0")
	}
	ctx.DynProps.AdjustTotalShieldedPoolValue(-valueBalance)

	return &Result{ShieldedTransactionFee: fee, ContractRet: 1}, nil
}
