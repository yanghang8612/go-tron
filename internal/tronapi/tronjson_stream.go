package tronapi

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	tronEncoderMaxPooledBufCap     = 512 << 10 // 512 KiB
	tronEncoderMaxPooledScratchCap = 64 << 10  // 64 KiB
	tronEncoderFlushThreshold      = 64 << 10  // 64 KiB chunked flush for list/block streams
	maxAnyUnpackDepth              = 8
	maxAnyUnpacksPerMessage        = 16384
)

// isVisibleNameStringField mirrors java-tron HttpSelfFormatFieldName.isNameStringFormat
// exhaustively for all bytes fields rendered as UTF-8 text when visible=true.
func isVisibleNameStringField(fullName protoreflect.FullName) bool {
	switch fullName {
	case "protocol.Return.message",
		"protocol.Address.host",
		"protocol.Note.memo",
		"protocol.AccountId.name",
		"protocol.authority.permission_name",
		"protocol.TransactionInfo.resMessage",
		"protocol.Transaction.Contract.ContractName",
		"protocol.Account.account_name",
		"protocol.Account.asset_issued_name",
		"protocol.Account.asset_issued_ID",
		"protocol.Account.account_id",
		"protocol.AccountUpdateContract.account_name",
		"protocol.SetAccountIdContract.account_id",
		"protocol.TransferAssetContract.asset_name",
		"protocol.ParticipateAssetIssueContract.asset_name",
		"protocol.WitnessCreateContract.url",
		"protocol.WitnessUpdateContract.update_url",
		"protocol.AssetIssueContract.name",
		"protocol.AssetIssueContract.abbr",
		"protocol.AssetIssueContract.description",
		"protocol.AssetIssueContract.url",
		"protocol.UpdateAssetContract.description",
		"protocol.UpdateAssetContract.url",
		"protocol.ExchangeCreateContract.first_token_id",
		"protocol.ExchangeCreateContract.second_token_id",
		"protocol.ExchangeInjectContract.token_id",
		"protocol.ExchangeWithdrawContract.token_id",
		"protocol.ExchangeTransactionContract.token_id",
		"protocol.Exchange.first_token_id",
		"protocol.Exchange.second_token_id",
		"protocol.MarketSellAssetContract.sell_token_id",
		"protocol.MarketSellAssetContract.buy_token_id",
		"protocol.MarketOrder.sell_token_id",
		"protocol.MarketOrder.buy_token_id",
		"protocol.MarketOrderPair.sell_token_id",
		"protocol.MarketOrderPair.buy_token_id",
		"protocol.MarketPriceList.sell_token_id",
		"protocol.MarketPriceList.buy_token_id":
		return true
	default:
		return false
	}
}

// isVisibleAddressField mirrors java-tron HttpSelfFormatFieldName.isAddressFormat
// exhaustively for all bytes fields rendered as Base58Check when visible=true.
func isVisibleAddressField(fullName protoreflect.FullName) bool {
	switch fullName {
	case "protocol.DelegatedResourceMessage.fromAddress",
		"protocol.DelegatedResourceMessage.toAddress",
		"protocol.TransactionSignWeight.approved_list",
		"protocol.TransactionApprovedList.approved_list",
		"protocol.PrivateParameters.transparent_from_address",
		"protocol.PrivateParameters.transparent_to_address",
		"protocol.PrivateParametersWithoutAsk.transparent_from_address",
		"protocol.PrivateParametersWithoutAsk.transparent_to_address",
		"protocol.PrivateShieldedTRC20Parameters.transparent_to_address",
		"protocol.PrivateShieldedTRC20Parameters.shielded_TRC20_contract_address",
		"protocol.PrivateShieldedTRC20ParametersWithoutAsk.transparent_to_address",
		"protocol.PrivateShieldedTRC20ParametersWithoutAsk.shielded_TRC20_contract_address",
		"protocol.IvkDecryptTRC20Parameters.shielded_TRC20_contract_address",
		"protocol.OvkDecryptTRC20Parameters.shielded_TRC20_contract_address",
		"protocol.NfTRC20Parameters.shielded_TRC20_contract_address",
		"protocol.ShieldedTRC20TriggerContractParameters.transparent_to_address",
		"protocol.DecryptNotesTRC20.NoteTx.transparent_to_address",
		"protocol.AccountCreateContract.owner_address",
		"protocol.AccountCreateContract.account_address",
		"protocol.AccountUpdateContract.owner_address",
		"protocol.SetAccountIdContract.owner_address",
		"protocol.TransferContract.owner_address",
		"protocol.TransferContract.to_address",
		"protocol.CancelDeferredTransactionContract.ownerAddress",
		"protocol.TransferAssetContract.owner_address",
		"protocol.TransferAssetContract.to_address",
		"protocol.VoteAssetContract.owner_address",
		"protocol.VoteAssetContract.vote_address",
		"protocol.VoteWitnessContract.Vote.vote_address",
		"protocol.VoteWitnessContract.owner_address",
		"protocol.UpdateSettingContract.owner_address",
		"protocol.UpdateSettingContract.contract_address",
		"protocol.UpdateEnergyLimitContract.owner_address",
		"protocol.UpdateEnergyLimitContract.contract_address",
		"protocol.ClearABIContract.owner_address",
		"protocol.ClearABIContract.contract_address",
		"protocol.WitnessCreateContract.owner_address",
		"protocol.WitnessUpdateContract.owner_address",
		"protocol.AssetIssueContract.owner_address",
		"protocol.ParticipateAssetIssueContract.owner_address",
		"protocol.ParticipateAssetIssueContract.to_address",
		"protocol.FreezeBalanceContract.owner_address",
		"protocol.FreezeBalanceContract.receiver_address",
		"protocol.UnfreezeBalanceContract.owner_address",
		"protocol.UnfreezeBalanceContract.receiver_address",
		"protocol.UnfreezeAssetContract.owner_address",
		"protocol.WithdrawBalanceContract.owner_address",
		"protocol.UpdateAssetContract.owner_address",
		"protocol.ProposalCreateContract.owner_address",
		"protocol.ProposalApproveContract.owner_address",
		"protocol.ProposalDeleteContract.owner_address",
		"protocol.CreateSmartContract.owner_address",
		"protocol.TriggerSmartContract.owner_address",
		"protocol.TriggerSmartContract.contract_address",
		"protocol.BuyStorageContract.owner_address",
		"protocol.BuyStorageBytesContract.owner_address",
		"protocol.SellStorageContract.owner_address",
		"protocol.ExchangeCreateContract.owner_address",
		"protocol.ExchangeInjectContract.owner_address",
		"protocol.ExchangeWithdrawContract.owner_address",
		"protocol.ExchangeTransactionContract.owner_address",
		"protocol.AccountPermissionUpdateContract.owner_address",
		"protocol.UpdateBrokerageContract.owner_address",
		"protocol.ShieldedTransferContract.transparent_from_address",
		"protocol.ShieldedTransferContract.transparent_to_address",
		"protocol.FreezeBalanceV2Contract.owner_address",
		"protocol.UnfreezeBalanceV2Contract.owner_address",
		"protocol.WithdrawExpireUnfreezeContract.owner_address",
		"protocol.DelegateResourceContract.owner_address",
		"protocol.DelegateResourceContract.receiver_address",
		"protocol.UnDelegateResourceContract.owner_address",
		"protocol.UnDelegateResourceContract.receiver_address",
		"protocol.CancelAllUnfreezeV2Contract.owner_address",
		"protocol.CanDelegatedMaxSizeRequestMessage.owner_address",
		"protocol.GetAvailableUnfreezeCountRequestMessage.owner_address",
		"protocol.CanWithdrawUnfreezeAmountRequestMessage.owner_address",
		"protocol.AccountId.address",
		"protocol.Vote.vote_address",
		"protocol.Proposal.proposer_address",
		"protocol.Proposal.approvals",
		"protocol.Exchange.creator_address",
		"protocol.Account.address",
		"protocol.Key.address",
		"protocol.DelegatedResource.from",
		"protocol.DelegatedResource.to",
		"protocol.Witness.address",
		"protocol.Votes.address",
		"protocol.TransactionInfo.Log.address",
		"protocol.TransactionInfo.contract_address",
		"protocol.DeferredTransaction.senderAddress",
		"protocol.DeferredTransaction.receiverAddress",
		"protocol.BlockHeader.raw.witness_address",
		"protocol.SmartContract.origin_address",
		"protocol.SmartContract.contract_address",
		"protocol.InternalTransaction.caller_address",
		"protocol.InternalTransaction.transferTo_address",
		"protocol.DelegatedResourceAccountIndex.account",
		"protocol.DelegatedResourceAccountIndex.fromAccounts",
		"protocol.DelegatedResourceAccountIndex.toAccounts",
		"protocol.AccountIdentifier.address",
		"protocol.TransactionBalanceTrace.Operation.address",
		"protocol.MarketSellAssetContract.owner_address",
		"protocol.MarketCancelOrderContract.owner_address",
		"protocol.MarketOrder.owner_address":
		return true
	default:
		return false
	}
}

type tronFieldPlan struct {
	fd            protoreflect.FieldDescriptor
	name          string
	keyPrefix     []byte // pre-encoded `"name":`
	kind          protoreflect.Kind
	isList        bool
	isMap         bool
	isAny         bool
	isAssetID     bool
	isAccountName bool
	isVisibleAddr bool
	isLogAddr     bool
	isBlockTxs    bool
	emitEmptyList bool
	mapKeyPlan    *tronFieldPlan
	mapValPlan    *tronFieldPlan
}

type tronMsgPlan struct {
	fields     []tronFieldPlan
	anyTypeURL protoreflect.FieldDescriptor
	anyValue   protoreflect.FieldDescriptor
	blockHdr   protoreflect.FieldDescriptor
	txRawData  protoreflect.FieldDescriptor
}

var (
	tronMsgPlanCache sync.Map // protoreflect.MessageDescriptor -> *tronMsgPlan
	tronAnyTypeCache sync.Map // protoreflect.FullName -> protoreflect.MessageType (hits only; bounded by registry)
)

func buildFieldPlan(fd protoreflect.FieldDescriptor, isBlock bool) tronFieldPlan {
	name := string(fd.Name())
	keyPrefix := make([]byte, 0, len(name)+3)
	keyPrefix = appendJSONString(keyPrefix, name)
	keyPrefix = append(keyPrefix, ':')

	fullName := fd.FullName()
	kind := fd.Kind()
	p := tronFieldPlan{
		fd:        fd,
		name:      name,
		keyPrefix: keyPrefix,
		kind:      kind,
		isList:    fd.IsList(),
		isMap:     fd.IsMap(),
	}
	if kind == protoreflect.BytesKind {
		p.isAssetID = fullName == "protocol.Account.asset_issued_ID"
		p.isAccountName = isVisibleNameStringField(fullName)
		p.isLogAddr = fullName == "protocol.TransactionInfo.Log.address"
		p.isVisibleAddr = isVisibleAddressField(fullName)
	} else if kind == protoreflect.MessageKind || kind == protoreflect.GroupKind {
		p.isAny = fd.Message().FullName() == "google.protobuf.Any"
		p.isBlockTxs = isBlock && p.isList && name == "transactions"
		p.emitEmptyList = p.isList && fullName == "protocol.Transaction.raw.contract"
	}
	if p.isMap {
		kp := buildFieldPlan(fd.MapKey(), false)
		vp := buildFieldPlan(fd.MapValue(), false)
		p.mapKeyPlan = &kp
		p.mapValPlan = &vp
	}
	return p
}

func getTronMsgPlan(md protoreflect.MessageDescriptor) *tronMsgPlan {
	if v, ok := tronMsgPlanCache.Load(md); ok {
		return v.(*tronMsgPlan)
	}
	fields := md.Fields()
	isBlock := md.FullName() == "protocol.Block"
	plan := &tronMsgPlan{
		fields: make([]tronFieldPlan, fields.Len()),
	}
	for i := 0; i < fields.Len(); i++ {
		plan.fields[i] = buildFieldPlan(fields.Get(i), isBlock)
	}
	sort.Slice(plan.fields, func(i, j int) bool {
		return plan.fields[i].name < plan.fields[j].name
	})
	if md.FullName() == "google.protobuf.Any" {
		plan.anyTypeURL = fields.ByName("type_url")
		plan.anyValue = fields.ByName("value")
	}
	if isBlock {
		plan.blockHdr = fields.ByName("block_header")
	}
	if md.FullName() == "protocol.Transaction" {
		plan.txRawData = fields.ByName("raw_data")
	}
	actual, _ := tronMsgPlanCache.LoadOrStore(md, plan)
	return actual.(*tronMsgPlan)
}

func resolveAnyMessageType(typeURL string) (protoreflect.MessageType, bool) {
	slash := strings.LastIndexByte(typeURL, '/')
	if slash < 0 || slash+1 >= len(typeURL) {
		return nil, false
	}
	name := protoreflect.FullName(typeURL[slash+1:])
	if v, ok := tronAnyTypeCache.Load(name); ok {
		return v.(protoreflect.MessageType), true
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(name)
	if err != nil {
		// Never cache misses: untrusted type URLs must not grow tronAnyTypeCache.
		return nil, false
	}
	// Cache keyed strictly by registered protoreflect.FullName (bounded set),
	// never by arbitrary caller-controlled typeURL prefixes.
	tronAnyTypeCache.Store(mt.Descriptor().FullName(), mt)
	return mt, true
}

type tronEncoder struct {
	opts       tronJSON
	buf        []byte
	rawScratch []byte
	anyDepth   int
	anyUnpacks int
	writeErr   error
}

var tronEncoderPool = sync.Pool{
	New: func() any {
		return &tronEncoder{
			buf:        make([]byte, 0, 4096),
			rawScratch: make([]byte, 0, 1024),
		}
	},
}

func acquireTronEncoder(opts tronJSON) *tronEncoder {
	enc := tronEncoderPool.Get().(*tronEncoder)
	enc.opts = opts
	enc.buf = enc.buf[:0]
	enc.rawScratch = enc.rawScratch[:0]
	enc.anyDepth = 0
	enc.anyUnpacks = 0
	enc.writeErr = nil
	return enc
}

func releaseTronEncoder(enc *tronEncoder) {
	enc.writeErr = nil
	if cap(enc.buf) > tronEncoderMaxPooledBufCap {
		enc.buf = make([]byte, 0, 4096)
	} else {
		enc.buf = enc.buf[:0]
	}
	if cap(enc.rawScratch) > tronEncoderMaxPooledScratchCap {
		enc.rawScratch = make([]byte, 0, 1024)
	} else {
		enc.rawScratch = enc.rawScratch[:0]
	}
	tronEncoderPool.Put(enc)
}

type tronExtraField struct {
	name      string
	keyPrefix []byte
	rawBytes  []byte // encoded as lowercase hex string when non-nil
}

var (
	keyBlockID         = []byte(`"blockID":`)
	keyContractAddress = []byte(`"contract_address":`)
	keyRawDataHex      = []byte(`"raw_data_hex":`)
	keyTxID            = []byte(`"txID":`)
	keyTypeURL         = []byte(`"type_url":`)
	keyValue           = []byte(`"value":`)
	keyMapKey          = []byte(`{"key":`)
	keyMapValue        = []byte(`,"value":`)
)

func (opts tronJSON) marshalStream(msg proto.Message) ([]byte, error) {
	if msg == nil {
		return []byte("{}"), nil
	}
	enc := acquireTronEncoder(opts)
	defer releaseTronEncoder(enc)
	enc.appendMessage(msg.ProtoReflect(), nil, false)
	out := make([]byte, len(enc.buf))
	copy(out, enc.buf)
	return out, nil
}

func (opts tronJSON) writeMessage(w http.ResponseWriter, msg proto.Message) {
	w.Header().Set("Content-Type", "application/json;charset=utf-8")
	if msg == nil {
		_, _ = w.Write([]byte("{}\n"))
		return
	}
	enc := acquireTronEncoder(opts)
	defer releaseTronEncoder(enc)
	enc.appendMessage(msg.ProtoReflect(), nil, false)
	enc.buf = append(enc.buf, '\n')
	_, _ = w.Write(enc.buf)
}

func (opts tronJSON) marshalBlockBytes(msg proto.Message) ([]byte, error) {
	if msg == nil {
		return []byte("{}"), nil
	}
	enc := acquireTronEncoder(opts)
	defer releaseTronEncoder(enc)
	enc.appendBlock(msg)
	out := make([]byte, len(enc.buf))
	copy(out, enc.buf)
	return out, nil
}

func (opts tronJSON) writeBlock(w http.ResponseWriter, msg proto.Message) {
	w.Header().Set("Content-Type", "application/json;charset=utf-8")
	if msg == nil {
		_, _ = w.Write([]byte("{}\n"))
		return
	}
	enc := acquireTronEncoder(opts)
	defer releaseTronEncoder(enc)
	enc.appendBlock(msg)
	enc.buf = append(enc.buf, '\n')
	_, _ = w.Write(enc.buf)
}

func (enc *tronEncoder) flush(w http.ResponseWriter) bool {
	if enc.writeErr != nil {
		enc.buf = enc.buf[:0]
		return false
	}
	if len(enc.buf) == 0 {
		return true
	}
	_, err := w.Write(enc.buf)
	enc.buf = enc.buf[:0]
	if err != nil {
		enc.writeErr = err
		return false
	}
	return true
}

func (enc *tronEncoder) flushIfNeeded(w http.ResponseWriter) bool {
	if enc.writeErr != nil {
		enc.buf = enc.buf[:0]
		return false
	}
	if len(enc.buf) >= tronEncoderFlushThreshold {
		return enc.flush(w)
	}
	return true
}

func (opts tronJSON) writeMessageArray(w http.ResponseWriter, count int, at func(int) proto.Message) {
	w.Header().Set("Content-Type", "application/json")
	enc := acquireTronEncoder(opts)
	defer releaseTronEncoder(enc)
	enc.buf = append(enc.buf, '[')
	for i := 0; i < count; i++ {
		if i > 0 {
			enc.buf = append(enc.buf, ',')
		}
		msg := at(i)
		if msg == nil {
			enc.buf = append(enc.buf, "{}"...)
		} else {
			enc.anyUnpacks = 0
			enc.anyDepth = 0
			enc.appendMessage(msg.ProtoReflect(), nil, false)
		}
		if !enc.flushIfNeeded(w) {
			return
		}
	}
	enc.buf = append(enc.buf, ']')
	enc.flush(w)
}

func (opts tronJSON) writeWrappedMessageArray(w http.ResponseWriter, key string, count int, at func(int) proto.Message) {
	w.Header().Set("Content-Type", "application/json")
	enc := acquireTronEncoder(opts)
	defer releaseTronEncoder(enc)
	enc.buf = append(enc.buf, '{')
	enc.buf = appendJSONString(enc.buf, key)
	enc.buf = append(enc.buf, ':', '[')
	for i := 0; i < count; i++ {
		if i > 0 {
			enc.buf = append(enc.buf, ',')
		}
		msg := at(i)
		if msg == nil {
			enc.buf = append(enc.buf, "{}"...)
		} else {
			enc.anyUnpacks = 0
			enc.anyDepth = 0
			enc.appendMessage(msg.ProtoReflect(), nil, false)
		}
		if !enc.flushIfNeeded(w) {
			return
		}
	}
	enc.buf = append(enc.buf, ']', '}')
	enc.flush(w)
}

func (opts tronJSON) writeBlockList(w http.ResponseWriter, blocks []*types.Block) {
	w.Header().Set("Content-Type", "application/json;charset=utf-8")
	enc := acquireTronEncoder(opts)
	defer releaseTronEncoder(enc)
	enc.buf = append(enc.buf, `{"block":[`...)
	for i, b := range blocks {
		if i > 0 {
			enc.buf = append(enc.buf, ',')
		}
		if b == nil {
			enc.buf = append(enc.buf, "{}"...)
		} else {
			enc.anyUnpacks = 0
			enc.anyDepth = 0
			enc.appendBlock(b.Proto())
		}
		if !enc.flushIfNeeded(w) {
			return
		}
	}
	enc.buf = append(enc.buf, "]}\n"...)
	enc.flush(w)
}

func (enc *tronEncoder) appendBlock(msg proto.Message) {
	if msg == nil {
		enc.buf = append(enc.buf, "{}"...)
		return
	}
	pm := msg.ProtoReflect()
	var idBuf [32]byte
	var extras [1]tronExtraField
	var extraSlice []tronExtraField
	if enc.computeBlockID(pm, &idBuf) {
		extras[0] = tronExtraField{
			name:      "blockID",
			keyPrefix: keyBlockID,
			rawBytes:  idBuf[:],
		}
		extraSlice = extras[:1]
	}
	enc.appendMessage(pm, extraSlice, true)
}

func (enc *tronEncoder) computeBlockID(pm protoreflect.Message, out *[32]byte) bool {
	plan := getTronMsgPlan(pm.Descriptor())
	headerFD := plan.blockHdr
	if headerFD == nil {
		headerFD = pm.Descriptor().Fields().ByName("block_header")
	}
	if headerFD == nil || !pm.Has(headerFD) {
		return false
	}
	headerMsg := pm.Get(headerFD).Message()
	rawFD := headerMsg.Descriptor().Fields().ByName("raw_data")
	if rawFD == nil || !headerMsg.Has(rawFD) {
		return false
	}
	rawMsg := headerMsg.Get(rawFD).Message()
	var (
		rawBytes []byte
		err      error
	)
	if hdrRaw, ok := rawMsg.Interface().(*corepb.BlockHeaderRaw); ok && types.ProtoHasUnknownFields(rawMsg) {
		rawBytes, err = types.CanonicalJavaBlockHeaderRawBytes(hdrRaw)
	} else {
		rawBytes, err = (proto.MarshalOptions{}).MarshalAppend(enc.rawScratch[:0], rawMsg.Interface())
		if err == nil {
			enc.rawScratch = rawBytes[:0]
		}
	}
	if err != nil {
		return false
	}
	numFD := rawMsg.Descriptor().Fields().ByName("number")
	blockNum := rawMsg.Get(numFD).Int()
	hash := sha256.Sum256(rawBytes)
	binary.BigEndian.PutUint64(out[:8], uint64(blockNum))
	copy(out[8:], hash[8:])
	return true
}

func (enc *tronEncoder) appendBlockTransaction(txMsg protoreflect.Message) {
	plan := getTronMsgPlan(txMsg.Descriptor())
	rawFD := plan.txRawData
	if rawFD == nil {
		rawFD = txMsg.Descriptor().Fields().ByName("raw_data")
	}
	var extras [3]tronExtraField
	var extraSlice []tronExtraField
	var hash [32]byte
	var contractAddr common.Address
	if rawFD != nil && txMsg.Has(rawFD) {
		rawReflect := txMsg.Get(rawFD).Message()
		rawMsg := rawReflect.Interface()
		var (
			rawBytes []byte
			err      error
		)
		if rawPB, ok := rawMsg.(*corepb.TransactionRaw); ok && types.ProtoHasUnknownFields(rawReflect) {
			rawBytes, err = types.CanonicalJavaTransactionRawBytes(rawPB)
		} else {
			rawBytes, err = (proto.MarshalOptions{}).MarshalAppend(enc.rawScratch[:0], rawMsg)
		}
		if err == nil {
			hash = sha256.Sum256(rawBytes)
			// Preserve rawBytes slice while emitting extras inside appendMessage;
			// nested messages inside a transaction never touch enc.rawScratch.
			if cap(rawBytes) <= tronEncoderMaxPooledScratchCap {
				enc.rawScratch = rawBytes
			}
			idx := 0
			if addr, ok := computeCreateSmartContractAddress(rawMsg, hash[:]); ok {
				contractAddr = addr
				extras[idx] = tronExtraField{
					name:      "contract_address",
					keyPrefix: keyContractAddress,
					rawBytes:  contractAddr[:],
				}
				idx++
			}
			extras[idx] = tronExtraField{
				name:      "raw_data_hex",
				keyPrefix: keyRawDataHex,
				rawBytes:  rawBytes,
			}
			idx++
			extras[idx] = tronExtraField{
				name:      "txID",
				keyPrefix: keyTxID,
				rawBytes:  hash[:],
			}
			idx++
			extraSlice = extras[:idx]
		}
	}
	enc.appendMessage(txMsg, extraSlice, false)
	enc.rawScratch = enc.rawScratch[:0]
}

// appendMessage streams msg as a JSON object with fields in strict alphabetical
// order, merging any sorted extraFields so output is byte-for-byte identical to
// encoding/json.Marshal over map[string]any.
func (enc *tronEncoder) appendMessage(msg protoreflect.Message, extraFields []tronExtraField, withBlockTxFields bool) {
	prevInTxExt := enc.opts.inTxExtention
	if msg.Descriptor().FullName() == "protocol.TransactionExtention" {
		enc.opts.inTxExtention = true
	}
	defer func() { enc.opts.inTxExtention = prevInTxExt }()
	plan := getTronMsgPlan(msg.Descriptor())
	enc.buf = append(enc.buf, '{')
	first := true
	extraIdx := 0

	emitExtra := func(ef tronExtraField) {
		if !first {
			enc.buf = append(enc.buf, ',')
		}
		first = false
		enc.buf = append(enc.buf, ef.keyPrefix...)
		enc.buf = appendHexJSONString(enc.buf, ef.rawBytes)
	}

	for i := range plan.fields {
		fp := &plan.fields[i]
		if !msg.Has(fp.fd) {
			// Mirror java-tron Util.printTransactionToJSON (Util.java:302,343):
			// explicitly include "contract":[] on Transaction.raw_data even when empty.
			if !fp.emitEmptyList {
				continue
			}
			for extraIdx < len(extraFields) && extraFields[extraIdx].name < fp.name {
				emitExtra(extraFields[extraIdx])
				extraIdx++
			}
			if !first {
				enc.buf = append(enc.buf, ',')
			}
			first = false
			enc.buf = append(enc.buf, fp.keyPrefix...)
			enc.buf = append(enc.buf, '[', ']')
			continue
		}
		for extraIdx < len(extraFields) && extraFields[extraIdx].name < fp.name {
			emitExtra(extraFields[extraIdx])
			extraIdx++
		}
		if !first {
			enc.buf = append(enc.buf, ',')
		}
		first = false
		enc.buf = append(enc.buf, fp.keyPrefix...)
		enc.appendValue(fp, msg.Get(fp.fd), withBlockTxFields && fp.isBlockTxs)
	}
	for extraIdx < len(extraFields) {
		emitExtra(extraFields[extraIdx])
		extraIdx++
	}
	enc.buf = append(enc.buf, '}')
}

func (enc *tronEncoder) appendValue(fp *tronFieldPlan, val protoreflect.Value, isBlockTxs bool) {
	if fp.isList {
		list := val.List()
		if fp.emitEmptyList {
			enc.appendTxContracts(list)
			return
		}
		n := list.Len()
		enc.buf = append(enc.buf, '[')
		for i := 0; i < n; i++ {
			if i > 0 {
				enc.buf = append(enc.buf, ',')
			}
			if isBlockTxs {
				enc.appendBlockTransaction(list.Get(i).Message())
			} else {
				enc.appendSingular(fp, list.Get(i))
			}
		}
		enc.buf = append(enc.buf, ']')
		return
	}
	if fp.isMap {
		enc.appendMap(fp, val.Map())
		return
	}
	enc.appendSingular(fp, val)
}

func (enc *tronEncoder) appendTxContracts(list protoreflect.List) {
	enc.buf = append(enc.buf, '[')
	emitted := 0
	for i := 0; i < list.Len(); i++ {
		c, ok := list.Get(i).Message().Interface().(*corepb.Transaction_Contract)
		if !ok || c == nil {
			continue
		}
		typeURL, valueBytes, inner, hasClass, keep := prepareTxContractPresentation(c, enc.anyDepth, &enc.anyUnpacks)
		if !keep {
			continue
		}
		if emitted > 0 {
			enc.buf = append(enc.buf, ',')
		}
		emitted++
		enc.buf = append(enc.buf, '{')
		if pid := c.GetPermissionId(); pid > 0 {
			enc.buf = append(enc.buf, `"Permission_id":`...)
			enc.buf = strconv.AppendInt(enc.buf, int64(pid), 10)
			enc.buf = append(enc.buf, ',')
		}
		enc.buf = append(enc.buf, `"parameter":{`...)
		enc.buf = append(enc.buf, keyTypeURL...)
		enc.buf = appendJSONString(enc.buf, typeURL)
		if inner != nil {
			enc.buf = append(enc.buf, ',')
			enc.buf = append(enc.buf, keyValue...)
			enc.anyDepth++
			if inner.ProtoReflect().Descriptor().FullName() == "protocol.ProposalCreateContract" {
				if entries, ok := extractOrderedInt64MapEntries(valueBytes, 2); ok && len(entries) > 0 {
					enc.appendOrderedProposalCreateMessage(inner.ProtoReflect(), entries)
				} else {
					enc.appendMessage(inner.ProtoReflect(), nil, false)
				}
			} else {
				enc.appendMessage(inner.ProtoReflect(), nil, false)
			}
			enc.anyDepth--
		} else if hasClass && len(valueBytes) > 0 {
			enc.buf = append(enc.buf, ',')
			enc.buf = append(enc.buf, keyValue...)
			enc.buf = appendHexJSONString(enc.buf, valueBytes)
		}
		enc.buf = append(enc.buf, `},"type":`...)
		enc.buf = appendJSONString(enc.buf, formatTxContractType(c.GetType()))
		enc.buf = append(enc.buf, '}')
	}
	enc.buf = append(enc.buf, ']')
}

func (enc *tronEncoder) appendMap(fp *tronFieldPlan, m protoreflect.Map) {
	type mapEntry struct {
		sortKey string
		k       protoreflect.Value
		v       protoreflect.Value
	}
	entries := make([]mapEntry, 0, m.Len())
	m.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		kv := k.Value()
		var sk string
		if fp.mapKeyPlan.kind == protoreflect.StringKind {
			sk = kv.String()
		} else {
			sk = fmt.Sprint(kv.Interface())
		}
		entries = append(entries, mapEntry{sortKey: sk, k: kv, v: v})
		return true
	})
	sort.Slice(entries, func(i, j int) bool { return entries[i].sortKey < entries[j].sortKey })
	enc.buf = append(enc.buf, '[')
	for i := range entries {
		if i > 0 {
			enc.buf = append(enc.buf, ',')
		}
		enc.buf = append(enc.buf, keyMapKey...)
		enc.appendSingular(fp.mapKeyPlan, entries[i].k)
		enc.buf = append(enc.buf, keyMapValue...)
		enc.appendSingular(fp.mapValPlan, entries[i].v)
		enc.buf = append(enc.buf, '}')
	}
	enc.buf = append(enc.buf, ']')
}

func (enc *tronEncoder) appendSingular(fp *tronFieldPlan, val protoreflect.Value) {
	switch fp.kind {
	case protoreflect.BytesKind:
		b := val.Bytes()
		if len(b) == 0 {
			enc.buf = append(enc.buf, `""`...)
			return
		}
		if fp.isAssetID {
			enc.buf = appendJSONStringBytes(enc.buf, b)
			return
		}
		if enc.opts.visible {
			if fp.isAccountName && utf8.Valid(b) {
				enc.buf = appendJSONStringBytes(enc.buf, b)
				return
			}
			if fp.isLogAddr && len(b) > 0 && len(b) <= 20 {
				if enc.opts.inTxExtention {
					if b58, ok := encodeJavaBase58Check(b); ok {
						enc.buf = append(enc.buf, '"')
						enc.buf = append(enc.buf, b58...)
						enc.buf = append(enc.buf, '"')
						return
					}
				}
				var addr common.Address
				addr[0] = common.AddressPrefixMainnet
				copy(addr[common.AddressLength-len(b):], b)
				b58 := crypto.AddressToBase58(addr)
				enc.buf = append(enc.buf, '"')
				enc.buf = append(enc.buf, b58...)
				enc.buf = append(enc.buf, '"')
				return
			}
			if fp.isVisibleAddr {
				if b58, ok := encodeJavaBase58Check(b); ok {
					enc.buf = append(enc.buf, '"')
					enc.buf = append(enc.buf, b58...)
					enc.buf = append(enc.buf, '"')
					return
				}
			}
		}
		enc.buf = appendHexJSONString(enc.buf, b)

	case protoreflect.MessageKind, protoreflect.GroupKind:
		if fp.isAny {
			enc.appendAny(val.Message())
			return
		}
		enc.appendMessage(val.Message(), nil, false)

	case protoreflect.EnumKind:
		ed := fp.fd.Enum().Values().ByNumber(val.Enum())
		if ed != nil {
			enc.buf = appendJSONString(enc.buf, string(ed.Name()))
			return
		}
		enc.buf = appendJSONString(enc.buf, fmt.Sprintf("UNKNOWN_ENUM_VALUE_%s_%d", fp.fd.Enum().Name(), val.Enum()))

	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		enc.buf = strconv.AppendInt(enc.buf, val.Int(), 10)

	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		if enc.opts.int64AsString {
			enc.buf = append(enc.buf, '"')
			enc.buf = strconv.AppendInt(enc.buf, val.Int(), 10)
			enc.buf = append(enc.buf, '"')
			return
		}
		enc.buf = strconv.AppendInt(enc.buf, val.Int(), 10)

	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		enc.buf = strconv.AppendUint(enc.buf, val.Uint(), 10)

	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if enc.opts.int64AsString {
			enc.buf = append(enc.buf, '"')
			enc.buf = strconv.AppendUint(enc.buf, val.Uint(), 10)
			enc.buf = append(enc.buf, '"')
			return
		}
		enc.buf = strconv.AppendUint(enc.buf, val.Uint(), 10)

	case protoreflect.FloatKind:
		if raw, err := json.Marshal(float32(val.Float())); err == nil {
			enc.buf = append(enc.buf, raw...)
		} else {
			enc.buf = append(enc.buf, '0')
		}

	case protoreflect.DoubleKind:
		if raw, err := json.Marshal(val.Float()); err == nil {
			enc.buf = append(enc.buf, raw...)
		} else {
			enc.buf = append(enc.buf, '0')
		}

	case protoreflect.BoolKind:
		enc.buf = strconv.AppendBool(enc.buf, val.Bool())

	case protoreflect.StringKind:
		enc.buf = appendJSONString(enc.buf, val.String())

	default:
		enc.buf = appendJSONString(enc.buf, fmt.Sprint(val.Interface()))
	}
}

func (enc *tronEncoder) appendAny(msg protoreflect.Message) {
	plan := getTronMsgPlan(msg.Descriptor())
	typeURL := msg.Get(plan.anyTypeURL).String()
	valueBytes := msg.Get(plan.anyValue).Bytes()

	enc.buf = append(enc.buf, '{')
	enc.buf = append(enc.buf, keyTypeURL...)
	enc.buf = appendJSONString(enc.buf, typeURL)

	if len(valueBytes) > 0 {
		enc.buf = append(enc.buf, ',')
		enc.buf = append(enc.buf, keyValue...)
		if enc.anyDepth < maxAnyUnpackDepth && enc.anyUnpacks < maxAnyUnpacksPerMessage {
			if mt, ok := resolveAnyMessageType(typeURL); ok {
				inner := mt.New().Interface()
				if err := proto.Unmarshal(valueBytes, inner); err == nil {
					enc.anyDepth++
					enc.anyUnpacks++
					if inner.ProtoReflect().Descriptor().FullName() == "protocol.ProposalCreateContract" {
						if entries, ok := extractOrderedInt64MapEntries(valueBytes, 2); ok && len(entries) > 0 {
							enc.appendOrderedProposalCreateMessage(inner.ProtoReflect(), entries)
							enc.anyDepth--
							enc.buf = append(enc.buf, '}')
							return
						}
					}
					enc.appendMessage(inner.ProtoReflect(), nil, false)
					enc.anyDepth--
					enc.buf = append(enc.buf, '}')
					return
				}
			}
		}
		enc.buf = appendHexJSONString(enc.buf, valueBytes)
	}
	enc.buf = append(enc.buf, '}')
}

func (enc *tronEncoder) appendOrderedProposalCreateMessage(msg protoreflect.Message, entries []orderedInt64MapEntry) {
	plan := getTronMsgPlan(msg.Descriptor())
	enc.buf = append(enc.buf, '{')
	first := true
	for i := range plan.fields {
		fp := &plan.fields[i]
		if !msg.Has(fp.fd) {
			continue
		}
		if !first {
			enc.buf = append(enc.buf, ',')
		}
		first = false
		enc.buf = append(enc.buf, fp.keyPrefix...)
		if fp.name == "parameters" {
			enc.buf = append(enc.buf, '[')
			for j, e := range entries {
				if j > 0 {
					enc.buf = append(enc.buf, ',')
				}
				enc.buf = append(enc.buf, keyMapKey...)
				if enc.opts.int64AsString {
					enc.buf = append(enc.buf, '"')
					enc.buf = strconv.AppendInt(enc.buf, e.key, 10)
					enc.buf = append(enc.buf, '"')
				} else {
					enc.buf = strconv.AppendInt(enc.buf, e.key, 10)
				}
				enc.buf = append(enc.buf, keyMapValue...)
				if enc.opts.int64AsString {
					enc.buf = append(enc.buf, '"')
					enc.buf = strconv.AppendInt(enc.buf, e.value, 10)
					enc.buf = append(enc.buf, '"')
				} else {
					enc.buf = strconv.AppendInt(enc.buf, e.value, 10)
				}
				enc.buf = append(enc.buf, '}')
			}
			enc.buf = append(enc.buf, ']')
			continue
		}
		enc.appendValue(fp, msg.Get(fp.fd), false)
	}
	enc.buf = append(enc.buf, '}')
}

func appendHexJSONString(dst, src []byte) []byte {
	need := len(src)*2 + 2
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start, max(cap(dst)*2, start+need))
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+need]
	dst[start] = '"'
	hex.Encode(dst[start+1:start+need-1], src)
	dst[start+need-1] = '"'
	return dst
}

const hexDigits = "0123456789abcdef"

// appendJSONString encodes s as a JSON string matching encoding/json.Marshal
// (including HTML escaping of '<', '>', '&' and U+2028/U+2029).
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '"', '\\':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, 0xef, 0xbf, 0xbd)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[c&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	dst = append(dst, '"')
	return dst
}

func appendJSONStringBytes(dst, b []byte) []byte {
	return appendJSONString(dst, string(b))
}
