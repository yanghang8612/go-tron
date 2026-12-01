package net

import (
	"fmt"

	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	minTransactionSize    = 64
	maxAdvBlockTxCount    = maxAdvBlockSize / minTransactionSize
	maxTrxFetchPerPeer    = 1000
	blockWitnessSigLength = 65
)

// precheckBlockRaw enforces BlockMessage.precheck limits (size <= maxAdvBlockSize,
// valid top-level protobuf framing, and transaction count <= maxAdvBlockTxCount)
// prior to full protobuf materialization.
func precheckBlockRaw(payload []byte) error {
	if len(payload) > maxAdvBlockSize {
		return fmt.Errorf("adv block size %d exceeds max %d", len(payload), maxAdvBlockSize)
	}
	b := payload
	txCount := 0
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			txCount++
			if txCount > maxAdvBlockTxCount {
				return fmt.Errorf("block transaction count exceeds max %d", maxAdvBlockTxCount)
			}
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return protowire.ParseError(m)
		}
		b = b[m:]
	}
	return nil
}

// precheckTrxsRaw enforces TransactionsMessage.precheck limits (valid top-level
// protobuf framing and transaction count <= maxTrxFetchPerPeer).
func precheckTrxsRaw(payload []byte) error {
	b := payload
	txCount := 0
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			txCount++
			if txCount > maxTrxFetchPerPeer {
				return fmt.Errorf("transactions count exceeds max %d", maxTrxFetchPerPeer)
			}
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return protowire.ParseError(m)
		}
		b = b[m:]
	}
	return nil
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
	case corepb.Transaction_Contract_VoteAssetContract:
		return &contractpb.VoteAssetContract{}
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
	if tx == nil || tx.GetRawData() == nil || len(tx.GetRawData().GetContract()) < 1 {
		return fmt.Errorf("proto filter: transaction missing contract")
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
	if err := proto.Unmarshal(contract.Parameter.Value, msg); err != nil {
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

func checkProtoFilterBlock(chain *core.BlockChain, raw []byte, pb *corepb.Block) error {
	if !isProtoFilterEnabled(chain) {
		return nil
	}
	if !isPQSignaturesEnabled(chain) {
		if pb.GetBlockHeader().GetPqAuthSig() != nil {
			return fmt.Errorf("adv block header contains pre-PQ pq_auth_sig")
		}
		for _, tx := range pb.GetTransactions() {
			if tx.GetPqAuthSig() != nil {
				return fmt.Errorf("adv block transaction contains pre-PQ pq_auth_sig")
			}
		}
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
