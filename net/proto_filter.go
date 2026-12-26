package net

import (
	"encoding/binary"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	// minTransactionSize matches java-tron Constant.MIN_TRANSACTION_SIZE (80)
	// so Merkle leaf encodings are strictly larger than the 64-byte internal
	// Merkle node input (Zellic 3.23 / #7066 / #7115).
	minTransactionSize    = 80
	maxAdvBlockTxCount    = maxAdvBlockSize / minTransactionSize
	maxTrxFetchPerPeer    = 1000
	blockWitnessSigLength = 65
	maxProtoNestingDepth  = 100
	maxAuthsPerWireTx     = 64
	maxAuthsPerTrxsBatch  = 1000
)

// precheckGroupDepth ensures raw protobuf wire framing does not exceed
// maxProtoNestingDepth via nested StartGroup/EndGroup tags (protowire's
// default recursion limit is 10,000, matching java-tron's 100-level cap).
func precheckWireField(b []byte, depth int) (protowire.Number, protowire.Type, int, error) {
	if depth > maxProtoNestingDepth {
		return 0, 0, 0, fmt.Errorf("protobuf nesting depth exceeds %d", maxProtoNestingDepth)
	}
	num, typ, n := protowire.ConsumeTag(b)
	if n < 0 {
		return 0, 0, 0, protowire.ParseError(n)
	}
	if !num.IsValid() {
		return 0, 0, 0, fmt.Errorf("invalid protobuf field number %d", num)
	}
	rest := b[n:]
	if typ == protowire.StartGroupType {
		// Walk group explicitly with bounded depth so deeply nested groups fail fast.
		off := 0
		for off < len(rest) {
			gNum, gTyp, gn := protowire.ConsumeTag(rest[off:])
			if gn < 0 {
				return 0, 0, 0, protowire.ParseError(gn)
			}
			if !gNum.IsValid() {
				return 0, 0, 0, fmt.Errorf("invalid protobuf field number %d", gNum)
			}
			if gTyp == protowire.EndGroupType {
				if gNum != num {
					return 0, 0, 0, fmt.Errorf("mismatched protobuf end group %d != %d", gNum, num)
				}
				return num, typ, n + off + gn, nil
			}
			_, _, fm, err := precheckWireField(rest[off:], depth+1)
			if err != nil {
				return 0, 0, 0, err
			}
			off += fm
		}
		return 0, 0, 0, fmt.Errorf("unterminated protobuf group %d", num)
	}
	m := protowire.ConsumeFieldValue(num, typ, rest)
	if m < 0 {
		return 0, 0, 0, protowire.ParseError(m)
	}
	return num, typ, n + m, nil
}

// txWireAuthsCount inspects raw Transaction wire bytes for any TransactionRaw.auths
// field (field 9) BEFORE proto.Unmarshal materializes heap objects (Zellic 3.7 / #7064).
// Counts every auths occurrence so excessive floods fail closed before unmarshal
// while normal v4.8.2.4 transactions carrying <= maxAuthsPerWireTx entries can
// be skipped per-transaction without disconnecting honest peers.
func txWireAuthsCount(txBytes []byte) (int, error) {
	b := txBytes
	count := 0
	for len(b) > 0 {
		num, typ, n, err := precheckWireField(b, 0)
		if err != nil {
			return 0, err
		}
		fieldBytes := b[:n]
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			_, _, tagLen := protowire.ConsumeTag(fieldBytes)
			rawBytes, m := protowire.ConsumeBytes(fieldBytes[tagLen:])
			if m < 0 {
				return 0, protowire.ParseError(m)
			}
			rb := rawBytes
			for len(rb) > 0 {
				rNum, rTyp, rn, rErr := precheckWireField(rb, 1)
				if rErr != nil {
					return 0, rErr
				}
				if rNum == 9 && rTyp == protowire.BytesType {
					count++
					if count > maxAuthsPerWireTx {
						return count, fmt.Errorf("transaction auths count exceeds max %d", maxAuthsPerWireTx)
					}
				}
				rb = rb[rn:]
			}
		}
	}
	return count, nil
}

func txWireHasAuths(txBytes []byte) (bool, error) {
	n, err := txWireAuthsCount(txBytes)
	return n > 0, err
}

// precheckBlockRaw enforces BlockMessage.precheck limits (size <= maxAdvBlockSize,
// valid top-level protobuf framing with bounded group depth, and transaction
// count <= maxAdvBlockTxCount) prior to full protobuf materialization.
func precheckBlockRaw(payload []byte) error {
	if len(payload) > maxAdvBlockSize {
		return fmt.Errorf("adv block size %d exceeds max %d", len(payload), maxAdvBlockSize)
	}
	b := payload
	txCount := 0
	for len(b) > 0 {
		num, typ, n, err := precheckWireField(b, 0)
		if err != nil {
			return err
		}
		if num == 1 && typ == protowire.BytesType {
			txCount++
			if txCount > maxAdvBlockTxCount {
				return fmt.Errorf("block transaction count exceeds max %d", maxAdvBlockTxCount)
			}
		}
		b = b[n:]
	}
	return nil
}

// precheckTrxsRaw enforces TransactionsMessage.precheck limits (non-empty,
// valid top-level protobuf framing, transaction count <= maxTrxFetchPerPeer,
// and zero-allocation rejection of unused raw_data.auths fields per Zellic 3.7).
func precheckTrxsRaw(payload []byte) error {
	b := payload
	txCount := 0
	totalAuths := 0
	for len(b) > 0 {
		num, typ, n, err := precheckWireField(b, 0)
		if err != nil {
			return err
		}
		fieldBytes := b[:n]
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			txCount++
			if txCount > maxTrxFetchPerPeer {
				return fmt.Errorf("transactions count exceeds max %d", maxTrxFetchPerPeer)
			}
			_, _, tagLen := protowire.ConsumeTag(fieldBytes)
			txBytes, m := protowire.ConsumeBytes(fieldBytes[tagLen:])
			if m < 0 {
				return protowire.ParseError(m)
			}
			authsCount, err := txWireAuthsCount(txBytes)
			if err != nil {
				return err
			}
			if authsCount > 0 {
				totalAuths += authsCount
				if totalAuths > maxAuthsPerTrxsBatch {
					return fmt.Errorf("batch auths count exceeds max %d", maxAuthsPerTrxsBatch)
				}
			}
		}
	}
	if txCount == 0 {
		return fmt.Errorf("empty transactions message")
	}
	if totalAuths > 0 {
		return core.ErrTransactionHasAuths
	}
	return nil
}

// validateBlockHeaderAndTxs enforces java-tron 4.8.3 TronNetDelegate.validBlock
// and BlockCapsule header invariants before block insertion or relay:
//   - non-nil BlockHeader/RawData, positive block Number
//   - 32-byte ParentHash whose embedded height equals Number-1
//   - 21-byte WitnessAddress (always when engine is wired or WitnessAddress is set)
//   - every transaction has exactly 1 contract
//   - when consensus engine is wired (all production chains): serialized tx
//     size >= 80B (Zellic 3.23) and valid transaction Merkle root (#7066)
func validateBlockHeaderAndTxs(chain *core.BlockChain, block *types.Block) error {
	if block == nil || block.Proto() == nil || block.Proto().BlockHeader == nil || block.Proto().BlockHeader.RawData == nil {
		return fmt.Errorf("block missing header raw_data")
	}
	raw := block.Proto().BlockHeader.RawData
	if raw.Number <= 0 {
		return fmt.Errorf("invalid block number %d", raw.Number)
	}
	if len(raw.ParentHash) != tcommon.HashLength {
		return fmt.Errorf("invalid parent hash length %d", len(raw.ParentHash))
	}
	parentNum := binary.BigEndian.Uint64(raw.ParentHash[:8])
	if parentNum != uint64(raw.Number)-1 {
		return fmt.Errorf("parent hash height %d != block number - 1 (%d)", parentNum, uint64(raw.Number)-1)
	}
	strict := chain == nil || chain.HasEngine()
	if (strict || len(raw.WitnessAddress) > 0) && len(raw.WitnessAddress) != tcommon.AddressLength {
		return fmt.Errorf("invalid witness address length %d", len(raw.WitnessAddress))
	}
	for i, tx := range block.Proto().GetTransactions() {
		if tx == nil || tx.GetRawData() == nil || len(tx.GetRawData().GetContract()) != 1 {
			return fmt.Errorf("block %d tx %d invalid contract count", raw.Number, i)
		}
		if strict {
			txSize := proto.Size(tx)
			if txSize < minTransactionSize {
				return fmt.Errorf("block %d tx %d size %d below minimum %d", raw.Number, i, txSize, minTransactionSize)
			}
		}
	}
	if strict || len(raw.TxTrieRoot) > 0 {
		return block.ValidateTransactionMerkleRoot()
	}
	return nil
}

// stripAllUnknownFields recursively clears unknown protobuf fields from m and
// any nested message fields (used when sanitizing inbound P2P transactions so
// unknown wire blobs cannot inflate queued/cached memory).
func stripAllUnknownFields(m protoreflect.Message) {
	if !m.IsValid() {
		return
	}
	if len(m.GetUnknown()) > 0 {
		m.SetUnknown(nil)
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() != protoreflect.MessageKind {
				return true
			}
			list := v.List()
			for i := 0; i < list.Len(); i++ {
				stripAllUnknownFields(list.Get(i).Message())
			}
		case fd.IsMap():
			if fd.MapValue().Kind() != protoreflect.MessageKind {
				return true
			}
			v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
				stripAllUnknownFields(mv.Message())
				return true
			})
		case fd.Kind() == protoreflect.MessageKind:
			stripAllUnknownFields(v.Message())
		}
		return true
	})
}

func isProtoFilterEnabled(chain *core.BlockChain) bool {
	if chain == nil {
		return false
	}
	return chain.BufferedDPInt64("allow_proto_filter_num") == 1
}

func isPQSignaturesEnabled(chain *core.BlockChain) bool {
	if chain == nil || chain.DynProps() == nil {
		return false
	}
	return chain.DynProps().AllowPQSignatures()
}

func newContractProtoMessage(ct corepb.Transaction_Contract_ContractType) proto.Message {
	switch ct {
	case corepb.Transaction_Contract_AccountCreateContract:
		return &contractpb.AccountCreateContract{}
	case corepb.Transaction_Contract_TransferContract:
		return &contractpb.TransferContract{}
	case corepb.Transaction_Contract_TransferAssetContract:
		return &contractpb.TransferAssetContract{}
	case corepb.Transaction_Contract_VoteWitnessContract:
		return &contractpb.VoteWitnessContract{}
	case corepb.Transaction_Contract_WitnessCreateContract:
		return &contractpb.WitnessCreateContract{}
	case corepb.Transaction_Contract_AssetIssueContract:
		return &contractpb.AssetIssueContract{}
	case corepb.Transaction_Contract_WitnessUpdateContract:
		return &contractpb.WitnessUpdateContract{}
	case corepb.Transaction_Contract_ParticipateAssetIssueContract:
		return &contractpb.ParticipateAssetIssueContract{}
	case corepb.Transaction_Contract_AccountUpdateContract:
		return &contractpb.AccountUpdateContract{}
	case corepb.Transaction_Contract_FreezeBalanceContract:
		return &contractpb.FreezeBalanceContract{}
	case corepb.Transaction_Contract_UnfreezeBalanceContract:
		return &contractpb.UnfreezeBalanceContract{}
	case corepb.Transaction_Contract_WithdrawBalanceContract:
		return &contractpb.WithdrawBalanceContract{}
	case corepb.Transaction_Contract_UnfreezeAssetContract:
		return &contractpb.UnfreezeAssetContract{}
	case corepb.Transaction_Contract_UpdateAssetContract:
		return &contractpb.UpdateAssetContract{}
	case corepb.Transaction_Contract_ProposalCreateContract:
		return &contractpb.ProposalCreateContract{}
	case corepb.Transaction_Contract_ProposalApproveContract:
		return &contractpb.ProposalApproveContract{}
	case corepb.Transaction_Contract_ProposalDeleteContract:
		return &contractpb.ProposalDeleteContract{}
	case corepb.Transaction_Contract_SetAccountIdContract:
		return &contractpb.SetAccountIdContract{}
	case corepb.Transaction_Contract_CreateSmartContract:
		return &contractpb.CreateSmartContract{}
	case corepb.Transaction_Contract_TriggerSmartContract:
		return &contractpb.TriggerSmartContract{}
	case corepb.Transaction_Contract_UpdateSettingContract:
		return &contractpb.UpdateSettingContract{}
	case corepb.Transaction_Contract_ExchangeCreateContract:
		return &contractpb.ExchangeCreateContract{}
	case corepb.Transaction_Contract_ExchangeInjectContract:
		return &contractpb.ExchangeInjectContract{}
	case corepb.Transaction_Contract_ExchangeWithdrawContract:
		return &contractpb.ExchangeWithdrawContract{}
	case corepb.Transaction_Contract_ExchangeTransactionContract:
		return &contractpb.ExchangeTransactionContract{}
	case corepb.Transaction_Contract_UpdateEnergyLimitContract:
		return &contractpb.UpdateEnergyLimitContract{}
	case corepb.Transaction_Contract_AccountPermissionUpdateContract:
		return &contractpb.AccountPermissionUpdateContract{}
	case corepb.Transaction_Contract_ClearABIContract:
		return &contractpb.ClearABIContract{}
	case corepb.Transaction_Contract_UpdateBrokerageContract:
		return &contractpb.UpdateBrokerageContract{}
	case corepb.Transaction_Contract_ShieldedTransferContract:
		return &contractpb.ShieldedTransferContract{}
	case corepb.Transaction_Contract_MarketSellAssetContract:
		return &contractpb.MarketSellAssetContract{}
	case corepb.Transaction_Contract_MarketCancelOrderContract:
		return &contractpb.MarketCancelOrderContract{}
	case corepb.Transaction_Contract_FreezeBalanceV2Contract:
		return &contractpb.FreezeBalanceV2Contract{}
	case corepb.Transaction_Contract_UnfreezeBalanceV2Contract:
		return &contractpb.UnfreezeBalanceV2Contract{}
	case corepb.Transaction_Contract_WithdrawExpireUnfreezeContract:
		return &contractpb.WithdrawExpireUnfreezeContract{}
	case corepb.Transaction_Contract_DelegateResourceContract:
		return &contractpb.DelegateResourceContract{}
	case corepb.Transaction_Contract_UnDelegateResourceContract:
		return &contractpb.UnDelegateResourceContract{}
	case corepb.Transaction_Contract_CancelAllUnfreezeV2Contract:
		return &contractpb.CancelAllUnfreezeV2Contract{}
	default:
		return nil
	}
}

// validateContractProto mirrors java-tron TransactionCapsule.validContractProto:
// it unpacks contract.Parameter into the expected concrete contract protobuf
// and checks that no unknown fields were present inside the Any payload.
func validateContractProto(tx *corepb.Transaction) error {
	if tx == nil || tx.GetRawData() == nil || len(tx.GetRawData().GetContract()) != 1 {
		return fmt.Errorf("proto filter: transaction contract size must be 1")
	}
	contract := tx.GetRawData().GetContract()[0]
	if contract == nil || contract.Parameter == nil {
		return fmt.Errorf("proto filter: contract missing parameter")
	}
	msg := newContractProtoMessage(contract.Type)
	if msg == nil {
		return fmt.Errorf("proto filter: unsupported contract type %d", contract.Type)
	}
	if !contract.Parameter.MessageIs(msg) {
		return fmt.Errorf("proto filter: parameter type %q does not match contract type %v", contract.Parameter.GetTypeUrl(), contract.Type)
	}
	if err := (proto.UnmarshalOptions{RecursionLimit: 100}).Unmarshal(contract.Parameter.Value, msg); err != nil {
		return fmt.Errorf("proto filter: invalid %v parameter: %w", contract.Type, err)
	}
	if messageHasUnknownFields(msg.ProtoReflect()) {
		return fmt.Errorf("proto filter: %v parameter contains unknown protobuf fields", contract.Type)
	}
	return nil
}

func checkProtoFilterEnvelope(raw []byte, msg proto.Message, label string) error {
	if msg == nil {
		return fmt.Errorf("proto filter: nil %s", label)
	}
	if messageHasUnknownFields(msg.ProtoReflect()) {
		return fmt.Errorf("%s contains unknown protobuf fields", label)
	}
	if proto.Size(msg) != len(raw) {
		return fmt.Errorf("%s has non-canonical protobuf wire length %d != %d", label, len(raw), proto.Size(msg))
	}
	return nil
}

func blockHasAnyPqAuthSig(pb *corepb.Block) bool {
	if pb.GetBlockHeader().GetPqAuthSig() != nil {
		return true
	}
	for _, tx := range pb.GetTransactions() {
		if tx.GetPqAuthSig() != nil {
			return true
		}
	}
	return false
}

func checkProtoFilterBlockPrePQFields(pb *corepb.Block) error {
	if pb.GetBlockHeader().GetPqAuthSig() != nil {
		return fmt.Errorf("adv block header contains pre-PQ pq_auth_sig")
	}
	for _, tx := range pb.GetTransactions() {
		if tx.GetPqAuthSig() != nil {
			return fmt.Errorf("adv block transaction contains pre-PQ pq_auth_sig")
		}
	}
	return nil
}

func checkProtoFilterBlockEnvelopeAndContracts(chain *core.BlockChain, raw []byte, pb *corepb.Block) error {
	if !isProtoFilterEnabled(chain) {
		return nil
	}
	if err := checkProtoFilterEnvelope(raw, pb, "adv block"); err != nil {
		return err
	}
	for _, tx := range pb.GetTransactions() {
		if err := validateContractProto(tx); err != nil {
			return err
		}
	}
	return nil
}

func checkProtoFilterBlock(chain *core.BlockChain, raw []byte, pb *corepb.Block) error {
	if !isProtoFilterEnabled(chain) {
		return nil
	}
	if !isPQSignaturesEnabled(chain) {
		if err := checkProtoFilterBlockPrePQFields(pb); err != nil {
			return err
		}
	}
	return checkProtoFilterBlockEnvelopeAndContracts(chain, raw, pb)
}

func checkProtoFilterTx(chain *core.BlockChain, raw []byte, pb *corepb.Transaction) error {
	if !isProtoFilterEnabled(chain) {
		return nil
	}
	if !isPQSignaturesEnabled(chain) && pb.GetPqAuthSig() != nil {
		return fmt.Errorf("transaction contains pre-PQ pq_auth_sig")
	}
	if err := checkProtoFilterEnvelope(raw, pb, "transaction"); err != nil {
		return err
	}
	return validateContractProto(pb)
}

func checkProtoFilterTrxs(chain *core.BlockChain, raw []byte, pb *corepb.Transactions) error {
	if !isProtoFilterEnabled(chain) {
		return nil
	}
	if !isPQSignaturesEnabled(chain) {
		for _, tx := range pb.GetTransactions() {
			if tx.GetPqAuthSig() != nil {
				return fmt.Errorf("transactions contain pre-PQ pq_auth_sig")
			}
		}
	}
	if err := checkProtoFilterEnvelope(raw, pb, "transactions"); err != nil {
		return err
	}
	for _, tx := range pb.GetTransactions() {
		if err := validateContractProto(tx); err != nil {
			return err
		}
	}
	return nil
}

// messageHasUnknownFields recursively checks whether m or any nested protobuf
// message carries unrecognised wire fields (matching CodedInputStream
// shouldDiscardUnknownFields + Message.compareBytes).
func messageHasUnknownFields(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() != protoreflect.MessageKind {
				return true
			}
			list := v.List()
			for i := 0; i < list.Len(); i++ {
				if messageHasUnknownFields(list.Get(i).Message()) {
					found = true
					return false
				}
			}
		case fd.IsMap():
			if fd.MapValue().Kind() != protoreflect.MessageKind {
				return true
			}
			v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
				if messageHasUnknownFields(mv.Message()) {
					found = true
					return false
				}
				return true
			})
			if found {
				return false
			}
		case fd.Kind() == protoreflect.MessageKind:
			if messageHasUnknownFields(v.Message()) {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

// sanitizeBlockPB delegates to types.SanitizeBlockPB, stripping unknown fields
// from Block and BlockHeader and truncating oversized WitnessSignature to 65 bytes
// while preserving transaction unknown fields for historical pre-PQ blocks.
func sanitizeBlockPB(pb *corepb.Block) bool {
	return types.SanitizeBlockPB(pb)
}
