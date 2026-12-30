package jsonrpc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/bits"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
)

const (
	otsAPILevel        = 8
	otsDefaultPageSize = 25
	otsMaxPageSize     = 100
)

// OtsAPI implements the full Erigon Otterscan API Level 8 ("ots_*") JSON-RPC
// namespace on top of go-tron's unified CallTraces index, Ancient Freezer V2,
// and AsOf(txNum) tracing engine.
type OtsAPI struct {
	backend       Backend
	traceResolved TraceResolvedTxBackend
}

// NewOtsAPI constructs an OtsAPI backed by backend.
func NewOtsAPI(backend Backend) *OtsAPI {
	return &OtsAPI{
		backend:       backend,
		traceResolved: asTraceResolvedTxBackend(backend),
	}
}

// OtsTraceEntry mirrors Erigon's ots_traceTransaction output element.
type OtsTraceEntry struct {
	Type  string `json:"type"`
	Depth int    `json:"depth"`
	From  string `json:"from"`
	To    string `json:"to"`
	Value string `json:"value"`
	Input string `json:"input"`
}

// OtsInternalOperation mirrors Erigon's ots_getInternalOperations output element.
// Type codes match Otterscan spec: 0=TRANSFER, 1=SELFDESTRUCT, 2=CREATE, 3=CREATE2.
type OtsInternalOperation struct {
	Type  int    `json:"type"`
	From  string `json:"from"`
	To    string `json:"to"`
	Value string `json:"value"`
}

// OtsContractCreator mirrors Erigon's ots_getContractCreator return object.
type OtsContractCreator struct {
	Hash    string `json:"hash"`
	Creator string `json:"creator"`
}

// OtsSearchTransactionsResult mirrors Erigon's ots_searchTransactionsBefore/After
// paginated response.
type OtsSearchTransactionsResult struct {
	Txs       []*rpcTransaction `json:"txs"`
	Receipts  []*rpcReceipt     `json:"receipts"`
	FirstPage bool              `json:"firstPage"`
	LastPage  bool              `json:"lastPage"`
}

// OtsIssuance mirrors Erigon's ots_getBlockDetails issuance object.
type OtsIssuance struct {
	BlockReward string `json:"blockReward"`
	UncleReward string `json:"uncleReward"`
	Issuance    string `json:"issuance"`
}

// OtsBlockDetails mirrors Erigon's ots_getBlockDetails / ots_getBlockDetailsByHash.
type OtsBlockDetails struct {
	Block     interface{} `json:"block"`
	TotalFees string      `json:"totalFees"`
	Issuance  OtsIssuance `json:"issuance"`
}

// OtsBlockTransactions mirrors Erigon's ots_getBlockTransactions paginated view.
type OtsBlockTransactions struct {
	FullBlock *rpcBlock     `json:"fullblock"`
	Receipts  []*rpcReceipt `json:"receipts"`
}

// GetApiLevel serves ots_getApiLevel.
func (o *OtsAPI) GetApiLevel() uint64 {
	return otsAPILevel
}

// HasCode serves ots_hasCode: reports whether addr has non-empty deployed code
// at blockTag (default "latest").
func (o *OtsAPI) HasCode(ctx context.Context, addrHex string, blockTag *string) (bool, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return false, &invalidParamsError{message: fmt.Sprintf("ots_hasCode: invalid address: %v", err)}
	}
	tag := "latest"
	if blockTag != nil && strings.TrimSpace(*blockTag) != "" {
		tag = *blockTag
	}
	num, isLatest, err := resolveBlockTagForBackend(tag, o.backend)
	if err != nil {
		return false, wrapBlockTagError("ots_hasCode: invalid block tag: ", err)
	}
	var code []byte
	if isLatest {
		code, err = o.backend.GetCode(addr)
	} else {
		code, err = o.backend.GetCodeAtContext(ctx, addr, num)
	}
	if err != nil {
		return false, err
	}
	return len(code) > 0, nil
}

// GetTransactionError serves ots_getTransactionError: returns raw ABI-encoded
// revert bytes ("0x...") for a failed transaction, or "0x" if none.
func (o *OtsAPI) GetTransactionError(ctx context.Context, hashHex string) (string, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return "", err
	}
	tx, block, index, err := o.backend.GetTransactionByHash(hash)
	if err != nil {
		return "", err
	}
	if tx == nil {
		return "0x", nil
	}
	// Fast zero-replay path: read stored ContractResult from TransactionInfo.
	if info, err := o.backend.GetTransactionInfo(hash); err == nil && info != nil {
		if info.Result == corepb.TransactionInfo_FAILED ||
			(info.Receipt != nil && info.Receipt.Result != corepb.Transaction_Result_DEFAULT && info.Receipt.Result != corepb.Transaction_Result_SUCCESS) {
			if len(info.ContractResult) > 0 && len(info.ContractResult[0]) > 0 {
				return "0x" + hex.EncodeToString(info.ContractResult[0]), nil
			}
		} else {
			return "0x", nil
		}
	}
	if !isVMTransaction(tx) {
		return "0x", nil
	}
	// Fallback: AsOf replay with flatCallTracer to recover revert output.
	var raw interface{}
	if o.traceResolved != nil {
		raw, err = o.traceResolved.TraceResolvedTransactionContext(ctx, hash, block, index, parityFlatTraceConfig())
	} else {
		raw, err = o.backend.TraceTransactionContext(ctx, hash, parityFlatTraceConfig())
	}
	if err != nil {
		return "", err
	}
	frames, err := extractFlatCallFrames(raw)
	if err != nil {
		return "", err
	}
	if len(frames) > 0 && frames[0].Error != "" && frames[0].Result != nil && frames[0].Result.Output != "" {
		return frames[0].Result.Output, nil
	}
	return "0x", nil
}

// TraceTransaction serves ots_traceTransaction: returns Otterscan's flattened
// call trace entries for txHash.
func (o *OtsAPI) TraceTransaction(ctx context.Context, hashHex string) ([]OtsTraceEntry, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
	tx, block, index, err := o.backend.GetTransactionByHash(hash)
	if err != nil {
		return nil, err
	}
	if tx == nil {
		return nil, nil
	}
	if err := validateTransactionLookupMetadata(hash, tx, block, index); err != nil {
		return nil, err
	}
	if !isVMTransaction(tx) {
		if frame, ok := nativeTransferFlatFrame(tx); ok {
			return []OtsTraceEntry{{
				Type:  "CALL",
				Depth: 0,
				From:  frame.Action.From,
				To:    frame.Action.To,
				Value: frame.Action.Value,
				Input: "0x",
			}}, nil
		}
		return []OtsTraceEntry{}, nil
	}

	var raw interface{}
	if o.traceResolved != nil {
		raw, err = o.traceResolved.TraceResolvedTransactionContext(ctx, hash, block, index, parityFlatTraceConfig())
	} else {
		raw, err = o.backend.TraceTransactionContext(ctx, hash, parityFlatTraceConfig())
	}
	if err != nil {
		return nil, err
	}
	frames, err := extractFlatCallFrames(raw)
	if err != nil {
		return nil, err
	}
	out := make([]OtsTraceEntry, 0, len(frames))
	for _, f := range frames {
		depth := len(f.TraceAddress)
		switch f.Type {
		case "suicide":
			out = append(out, OtsTraceEntry{
				Type:  "SELFDESTRUCT",
				Depth: depth,
				From:  f.Action.Address,
				To:    f.Action.RefundAddress,
				Value: nonEmptyOr(f.Action.Balance, "0x0"),
				Input: "0x",
			})
		case "create":
			typ := strings.ToUpper(nonEmptyOr(f.Action.CreationMethod, "CREATE"))
			to := ""
			if f.Result != nil {
				to = f.Result.Address
			}
			out = append(out, OtsTraceEntry{
				Type:  typ,
				Depth: depth,
				From:  f.Action.From,
				To:    to,
				Value: nonEmptyOr(f.Action.Value, "0x0"),
				Input: nonEmptyOr(f.Action.Init, "0x"),
			})
		default:
			typ := strings.ToUpper(nonEmptyOr(f.Action.CallType, "CALL"))
			out = append(out, OtsTraceEntry{
				Type:  typ,
				Depth: depth,
				From:  f.Action.From,
				To:    f.Action.To,
				Value: nonEmptyOr(f.Action.Value, "0x0"),
				Input: nonEmptyOr(f.Action.Input, "0x"),
			})
		}
	}
	return out, nil
}

// GetInternalOperations serves ots_getInternalOperations: returns internal value
// transfers, SELFDESTRUCTs, and CREATE/CREATE2 operations emitted by txHash.
func (o *OtsAPI) GetInternalOperations(ctx context.Context, hashHex string) ([]OtsInternalOperation, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
	tx, block, index, err := o.backend.GetTransactionByHash(hash)
	if err != nil {
		return nil, err
	}
	if tx == nil {
		return nil, nil
	}
	if err := validateTransactionLookupMetadata(hash, tx, block, index); err != nil {
		return nil, err
	}
	if !isVMTransaction(tx) {
		return []OtsInternalOperation{}, nil
	}
	var raw interface{}
	if o.traceResolved != nil {
		raw, err = o.traceResolved.TraceResolvedTransactionContext(ctx, hash, block, index, parityFlatTraceConfig())
	} else {
		raw, err = o.backend.TraceTransactionContext(ctx, hash, parityFlatTraceConfig())
	}
	if err != nil {
		return nil, err
	}
	frames, err := extractFlatCallFrames(raw)
	if err != nil {
		return nil, err
	}
	out := make([]OtsInternalOperation, 0)
	for _, f := range frames {
		if f.Error != "" {
			continue
		}
		switch f.Type {
		case "suicide":
			out = append(out, OtsInternalOperation{
				Type:  1, // SELFDESTRUCT
				From:  f.Action.Address,
				To:    f.Action.RefundAddress,
				Value: nonEmptyOr(f.Action.Balance, "0x0"),
			})
		case "create":
			opType := 2 // CREATE
			if strings.EqualFold(f.Action.CreationMethod, "create2") {
				opType = 3 // CREATE2
			}
			to := ""
			if f.Result != nil {
				to = f.Result.Address
			}
			out = append(out, OtsInternalOperation{
				Type:  opType,
				From:  f.Action.From,
				To:    to,
				Value: nonEmptyOr(f.Action.Value, "0x0"),
			})
		default:
			// Include nested value-bearing CALL frames (skip depth-0 root tx).
			if len(f.TraceAddress) > 0 && !isZeroHexQty(f.Action.Value) {
				out = append(out, OtsInternalOperation{
					Type:  0, // TRANSFER
					From:  f.Action.From,
					To:    f.Action.To,
					Value: f.Action.Value,
				})
			}
		}
	}
	return out, nil
}

func isZeroHexQty(s string) bool {
	if s == "" || s == "0x" || s == "0x0" || s == "0" {
		return true
	}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] != '0' {
			return false
		}
	}
	return true
}

// GetContractCreator serves ots_getContractCreator: resolves the creating tx
// hash and creator address for addr. Uses O(1) CallTraces RoleCreate lookup when
// indexed, falling back to binary search over GetCodeAtContext when CallTraces
// is disabled.
func (o *OtsAPI) GetContractCreator(ctx context.Context, addrHex string) (*OtsContractCreator, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_getContractCreator: invalid address: %v", err)}
	}
	targetID := addr.AccountID()

	// Fast O(1) path via CallTraces RoleCreate index.
	if ctBackend, ok := o.backend.(CallTraceBackend); ok {
		hit, found, indexed, err := ctBackend.FindContractCreation(ctx, targetID)
		if err != nil {
			return nil, err
		}
		if indexed {
			if !found {
				return nil, nil
			}
			return o.resolveCreatorFromTx(ctx, hit.BlockNum, int(hit.TxIndex), targetID)
		}
	}

	// Fallback when CallTraces is not enabled: binary search GetCodeAtContext.
	head := o.backend.BlockNumber()
	codeHead, err := o.backend.GetCode(addr)
	if err != nil {
		return nil, err
	}
	if len(codeHead) == 0 {
		return nil, nil
	}
	lo, hi := uint64(0), head
	for lo < hi {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		mid := lo + (hi-lo)/2
		code, err := o.backend.GetCodeAtContext(ctx, addr, mid)
		if err != nil {
			return nil, err
		}
		if len(code) > 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	block, err := o.backend.GetBlockByNumber(lo)
	if err != nil || block == nil {
		return nil, err
	}
	for txIdx := range block.Transactions() {
		cc, err := o.resolveCreatorFromTx(ctx, lo, txIdx, targetID)
		if err != nil {
			return nil, err
		}
		if cc != nil {
			return cc, nil
		}
	}
	return nil, nil
}

func (o *OtsAPI) resolveCreatorFromTx(ctx context.Context, blockNum uint64, txIndex int, targetID common.AccountID) (*OtsContractCreator, error) {
	block, err := o.backend.GetBlockByNumber(blockNum)
	if err != nil || block == nil {
		return nil, err
	}
	txs := block.Transactions()
	if txIndex < 0 || txIndex >= len(txs) || txs[txIndex] == nil {
		return nil, nil
	}
	tx := txs[txIndex]
	hash := types.CanonicalJavaTransactionHash(tx)
	txHash := hexHash(hash)

	// Top-level CreateSmartContract fast path.
	if tx.ContractType() == corepb.Transaction_Contract_CreateSmartContract {
		if msg, err := tx.DecodedContract(); err == nil {
			if csc, ok := msg.(*contractpb.CreateSmartContract); ok && len(csc.OwnerAddress) > 0 {
				return &OtsContractCreator{
					Hash:    txHash,
					Creator: "0x" + hex.EncodeToString(common.BytesToAddress(csc.OwnerAddress).AccountID().Bytes()),
				}, nil
			}
		}
	}

	// Internal factory CREATE/CREATE2 path: replay tx with flatCallTracer to
	// find the exact create frame whose result.address matches targetID.
	if !isVMTransaction(tx.Proto()) {
		return nil, nil
	}
	var raw interface{}
	if o.traceResolved != nil {
		raw, err = o.traceResolved.TraceResolvedTransactionContext(ctx, hash, block, txIndex, parityFlatTraceConfig())
	} else {
		raw, err = o.backend.TraceTransactionContext(ctx, hash, parityFlatTraceConfig())
	}
	if err != nil {
		return nil, err
	}
	frames, err := extractFlatCallFrames(raw)
	if err != nil {
		return nil, err
	}
	for _, f := range frames {
		if f.Type != "create" || f.Error != "" || f.Result == nil {
			continue
		}
		if resID, ok := accountIDFromHexAddress(f.Result.Address); ok && resID == targetID {
			creator := f.Action.From
			if fromID, ok := accountIDFromHexAddress(f.Action.From); ok {
				creator = "0x" + hex.EncodeToString(fromID[:])
			}
			return &OtsContractCreator{
				Hash:    txHash,
				Creator: creator,
			}, nil
		}
	}
	return nil, nil
}

func parseOtsBlockNumberParam(raw json.RawMessage) (uint64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, nil
	}
	var n uint64
	if err := json.Unmarshal(raw, &n); err == nil {
		return n, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		s = strings.TrimSpace(s)
		if s == "" || s == "0" || s == "0x0" {
			return 0, nil
		}
		return parseQuantityParam(s, "blockNumber")
	}
	return 0, fmt.Errorf("invalid block number %s", string(raw))
}

func normalizeOtsPageSize(size uint64) int {
	if size == 0 {
		return otsDefaultPageSize
	}
	if size > otsMaxPageSize {
		return otsMaxPageSize
	}
	return int(size)
}

func (o *OtsAPI) hydrateSearchHits(ctx context.Context, hits []rawdb.CallTraceHit) ([]*rpcTransaction, []*rpcReceipt, error) {
	if len(hits) == 0 {
		return []*rpcTransaction{}, []*rpcReceipt{}, nil
	}
	type blockBundle struct {
		block *types.Block
		infos []*corepb.TransactionInfo
		price int64
	}
	bundles := make(map[uint64]*blockBundle)
	txsOut := make([]*rpcTransaction, 0, len(hits))
	rcptsOut := make([]*rpcReceipt, 0, len(hits))

	for _, hit := range hits {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
		}
		b, loaded := bundles[hit.BlockNum]
		if !loaded {
			blk, err := o.backend.GetBlockByNumber(hit.BlockNum)
			if err != nil {
				return nil, nil, err
			}
			if blk == nil {
				return nil, nil, fmt.Errorf("ots search: block %d not found", hit.BlockNum)
			}
			infos, err := o.backend.GetTransactionInfoByBlockNum(hit.BlockNum)
			if err != nil {
				return nil, nil, err
			}
			b = &blockBundle{
				block: blk,
				infos: infos,
				price: blockEnergyFee(o.backend, blk),
			}
			bundles[hit.BlockNum] = b
		}
		blkTxs := b.block.Transactions()
		idx := int(hit.TxIndex)
		if idx < 0 || idx >= len(blkTxs) || blkTxs[idx] == nil {
			continue
		}
		tx := blkTxs[idx]
		txHash := types.CanonicalJavaTransactionHash(tx)
		rpcTx, err := txToRPCWithBackend(o.backend, tx.Proto(), txHash, b.block, idx)
		if err != nil {
			return nil, nil, err
		}
		var info *corepb.TransactionInfo
		if idx < len(b.infos) {
			info = b.infos[idx]
		}
		var progress receiptProgress
		for j := 0; j < idx && j < len(b.infos); j++ {
			if b.infos[j] != nil {
				progress.add(b.infos[j])
			}
		}
		rpcRcpt := receiptToRPC(txHash, tx, info, b.block, idx, progress, b.price)
		txsOut = append(txsOut, rpcTx)
		rcptsOut = append(rcptsOut, rpcRcpt)
	}
	return txsOut, rcptsOut, nil
}

// SearchTransactionsBefore serves ots_searchTransactionsBefore: returns up to
// pageSize transactions involving addr strictly before blockNum (or from HEAD
// when blockNum == 0), ordered newest-first.
func (o *OtsAPI) SearchTransactionsBefore(ctx context.Context, addrHex string, blockNumRaw json.RawMessage, pageSize uint64) (*OtsSearchTransactionsResult, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_searchTransactionsBefore: invalid address: %v", err)}
	}
	blockNum, err := parseOtsBlockNumberParam(blockNumRaw)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_searchTransactionsBefore: %v", err)}
	}
	ctBackend, ok := o.backend.(CallTraceBackend)
	if !ok {
		return nil, &invalidParamsError{message: "ots_searchTransactionsBefore: call-trace index backend unavailable"}
	}
	head := o.backend.BlockNumber()
	limit := normalizeOtsPageSize(pageSize)
	addrID := addr.AccountID()

	var toBlock uint64
	if blockNum == 0 || blockNum > head {
		toBlock = head
	} else {
		toBlock = blockNum - 1
	}

	// Enforce fail-closed coverage on the requested range [0, toBlock].
	var hits []rawdb.CallTraceHit
	hasMoreOlder := false
	err = ctBackend.IterateAddressCallTraces(ctx, addrID, 0, toBlock, 0, true, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		if len(hits) >= limit {
			hasMoreOlder = true
			return false, nil
		}
		hits = append(hits, h)
		return true, nil
	})
	if err != nil {
		return nil, err
	}

	firstPage := true
	if blockNum > 0 && blockNum <= head {
		// Check whether any hit exists at or after blockNum.
		err = ctBackend.IterateAddressCallTraces(ctx, addrID, blockNum, head, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
			firstPage = false
			return false, nil
		})
		if err != nil {
			return nil, err
		}
	}

	txs, receipts, err := o.hydrateSearchHits(ctx, hits)
	if err != nil {
		return nil, err
	}
	return &OtsSearchTransactionsResult{
		Txs:       txs,
		Receipts:  receipts,
		FirstPage: firstPage,
		LastPage:  !hasMoreOlder,
	}, nil
}

// SearchTransactionsAfter serves ots_searchTransactionsAfter: returns up to
// pageSize transactions involving addr strictly after blockNum, returned in
// Otterscan's canonical descending order.
func (o *OtsAPI) SearchTransactionsAfter(ctx context.Context, addrHex string, blockNumRaw json.RawMessage, pageSize uint64) (*OtsSearchTransactionsResult, error) {
	addr, err := parseCompatibleAddress(addrHex)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_searchTransactionsAfter: invalid address: %v", err)}
	}
	blockNum, err := parseOtsBlockNumberParam(blockNumRaw)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_searchTransactionsAfter: %v", err)}
	}
	ctBackend, ok := o.backend.(CallTraceBackend)
	if !ok {
		return nil, &invalidParamsError{message: "ots_searchTransactionsAfter: call-trace index backend unavailable"}
	}
	head := o.backend.BlockNumber()
	limit := normalizeOtsPageSize(pageSize)
	addrID := addr.AccountID()

	fromBlock := blockNum + 1
	if blockNum == 0 {
		fromBlock = 0
	}
	if fromBlock > head {
		// Still enforce coverage check at head.
		if _, err := ctBackend.CallTraceCoverage(); err != nil {
			return nil, err
		}
		return &OtsSearchTransactionsResult{
			Txs:       []*rpcTransaction{},
			Receipts:  []*rpcReceipt{},
			FirstPage: true,
			LastPage:  true,
		}, nil
	}

	var hits []rawdb.CallTraceHit
	hasMoreNewer := false
	err = ctBackend.IterateAddressCallTraces(ctx, addrID, fromBlock, head, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		if len(hits) >= limit {
			hasMoreNewer = true
			return false, nil
		}
		hits = append(hits, h)
		return true, nil
	})
	if err != nil {
		return nil, err
	}

	// Reverse ascending page into Otterscan's newest-first order.
	for i, j := 0, len(hits)-1; i < j; i, j = i+1, j-1 {
		hits[i], hits[j] = hits[j], hits[i]
	}

	lastPage := true
	if fromBlock > 0 {
		err = ctBackend.IterateAddressCallTraces(ctx, addrID, 0, fromBlock-1, 0, true, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
			lastPage = false
			return false, nil
		})
		if err != nil {
			return nil, err
		}
	}

	txs, receipts, err := o.hydrateSearchHits(ctx, hits)
	if err != nil {
		return nil, err
	}
	return &OtsSearchTransactionsResult{
		Txs:       txs,
		Receipts:  receipts,
		FirstPage: !hasMoreNewer,
		LastPage:  lastPage,
	}, nil
}

// GetBlockDetails serves ots_getBlockDetails.
func (o *OtsAPI) GetBlockDetails(ctx context.Context, blockParam json.RawMessage) (*OtsBlockDetails, error) {
	num, err := parseOtsBlockNumberParam(blockParam)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_getBlockDetails: %v", err)}
	}
	block, err := o.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return o.buildBlockDetails(block)
}

// GetBlockDetailsByHash serves ots_getBlockDetailsByHash.
func (o *OtsAPI) GetBlockDetailsByHash(ctx context.Context, hashHex string) (*OtsBlockDetails, error) {
	hash, err := parseHash32Param(hashHex)
	if err != nil {
		return nil, err
	}
	block, err := o.backend.GetBlockByHash(hash)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return o.buildBlockDetails(block)
}

func (o *OtsAPI) buildBlockDetails(block *types.Block) (*OtsBlockDetails, error) {
	if block == nil {
		return nil, nil
	}
	rpcBlk, err := blockToRPCWithBackend(o.backend, block, false)
	if err != nil {
		return nil, err
	}
	var totalFeesSUN int64
	if block.Number() > 0 {
		if infos, err := o.backend.GetTransactionInfoByBlockNum(block.Number()); err == nil {
			for _, info := range infos {
				if info != nil {
					totalFeesSUN += info.GetFee()
				}
			}
		}
	}
	return &OtsBlockDetails{
		Block:     rpcBlk,
		TotalFees: hexUint64(uint64(totalFeesSUN)),
		Issuance: OtsIssuance{
			BlockReward: "0x0",
			UncleReward: "0x0",
			Issuance:    "0x0",
		},
	}, nil
}

// GetBlockTransactions serves ots_getBlockTransactions: returns one page of
// full transactions and receipts for the selected block.
func (o *OtsAPI) GetBlockTransactions(ctx context.Context, blockParam json.RawMessage, pageNumber, pageSize uint64) (*OtsBlockTransactions, error) {
	num, err := parseOtsBlockNumberParam(blockParam)
	if err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_getBlockTransactions: %v", err)}
	}
	block, err := o.backend.GetBlockByNumber(num)
	if err != nil {
		if blockLookupNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	limit := normalizeOtsPageSize(pageSize)
	hi, lo := bits.Mul64(pageNumber, uint64(limit))
	if limit <= 0 || hi != 0 || lo >= uint64(len(block.Transactions())) {
		rpcBlk := blockToRPC(block, false)
		rpcBlk.Transactions = []rpcTransaction{}
		return &OtsBlockTransactions{FullBlock: rpcBlk, Receipts: []*rpcReceipt{}}, nil
	}
	start := int(lo)
	rpcBlk, err := blockToRPCWithBackend(o.backend, block, true)
	if err != nil {
		return nil, err
	}
	allRcptsRaw, err := blockReceiptsToRPC(o.backend, block)
	if err != nil {
		return nil, err
	}
	var allRcpts []*rpcReceipt
	switch v := allRcptsRaw.(type) {
	case []*rpcReceipt:
		allRcpts = v
	case []rpcReceipt:
		allRcpts = make([]*rpcReceipt, len(v))
		for i := range v {
			c := v[i]
			allRcpts[i] = &c
		}
	}

	switch fullTxs := rpcBlk.Transactions.(type) {
	case []rpcTransaction:
		if start >= len(fullTxs) {
			rpcBlk.Transactions = []rpcTransaction{}
			return &OtsBlockTransactions{FullBlock: rpcBlk, Receipts: []*rpcReceipt{}}, nil
		}
		end := min(start+limit, len(fullTxs))
		rpcBlk.Transactions = fullTxs[start:end]
		var rcptPage []*rpcReceipt
		if start < len(allRcpts) {
			rEnd := min(end, len(allRcpts))
			rcptPage = allRcpts[start:rEnd]
		} else {
			rcptPage = []*rpcReceipt{}
		}
		return &OtsBlockTransactions{
			FullBlock: rpcBlk,
			Receipts:  rcptPage,
		}, nil
	case []*rpcTransaction:
		if start >= len(fullTxs) {
			rpcBlk.Transactions = []*rpcTransaction{}
			return &OtsBlockTransactions{FullBlock: rpcBlk, Receipts: []*rpcReceipt{}}, nil
		}
		end := min(start+limit, len(fullTxs))
		rpcBlk.Transactions = fullTxs[start:end]
		var rcptPage []*rpcReceipt
		if start < len(allRcpts) {
			rEnd := min(end, len(allRcpts))
			rcptPage = allRcpts[start:rEnd]
		} else {
			rcptPage = []*rpcReceipt{}
		}
		return &OtsBlockTransactions{
			FullBlock: rpcBlk,
			Receipts:  rcptPage,
		}, nil
	default:
		rpcBlk.Transactions = []rpcTransaction{}
		return &OtsBlockTransactions{FullBlock: rpcBlk, Receipts: []*rpcReceipt{}}, nil
	}
}

// GetTransactionBySenderAndNonce serves ots_getTransactionBySenderAndNonce.
// TRON accounts do not use Ethereum sequential transaction nonces, so this
// returns null cleanly for Otterscan UI compatibility.
func (o *OtsAPI) GetTransactionBySenderAndNonce(ctx context.Context, senderHex string, nonce uint64) (*string, error) {
	if _, err := parseCompatibleAddress(senderHex); err != nil {
		return nil, &invalidParamsError{message: fmt.Sprintf("ots_getTransactionBySenderAndNonce: invalid address: %v", err)}
	}
	return nil, nil
}

// unused import guard for proto/tracers when needed.
var _ = proto.Marshal
var _ tracers.FlatCallFrame
