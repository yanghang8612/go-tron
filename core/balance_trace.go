package core

import (
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type blockBalanceTraceData struct {
	trace           *contractpb.BlockBalanceTrace
	accountBalances map[tcommon.Address]int64
}

// Genesis transfers are allocations. Manager.initAccountHistoryBalance records
// one credit per transaction, with no debit against the synthetic owner.
func genesisBalanceTrace(block *types.Block) (*blockBalanceTraceData, error) {
	data := &blockBalanceTraceData{
		trace:           &contractpb.BlockBalanceTrace{BlockIdentifier: blockBalanceIdentifier(block), Timestamp: block.Timestamp()},
		accountBalances: make(map[tcommon.Address]int64),
	}
	for i, tx := range block.Transactions() {
		var transfer contractpb.TransferContract
		if tx.Contract().GetType() != corepb.Transaction_Contract_TransferContract || tx.Contract().GetParameter() == nil {
			return nil, fmt.Errorf("invalid genesis transfer %d", i)
		}
		if err := tx.Contract().Parameter.UnmarshalTo(&transfer); err != nil {
			return nil, fmt.Errorf("decode genesis transfer %d: %w", i, err)
		}
		if len(transfer.ToAddress) != tcommon.AddressLength {
			return nil, fmt.Errorf("invalid genesis receiver %d", i)
		}
		data.accountBalances[tcommon.BytesToAddress(transfer.ToAddress)] = transfer.Amount
		data.trace.TransactionBalanceTrace = append(data.trace.TransactionBalanceTrace, &contractpb.TransactionBalanceTrace{
			TransactionIdentifier: types.CanonicalJavaTransactionHash(tx).Bytes(), Type: tx.ContractType().String(), Status: "SUCCESS",
			Operation: []*contractpb.TransactionBalanceTrace_Operation{{Address: transfer.ToAddress, Amount: transfer.Amount}},
		})
	}
	return data, nil
}

// Old traces used wire hashes. Match by ID, since transactions without
// balance operations have no entry. Never mutate a shared cold-reader result.
func normalizeBalanceTraceIDs(trace *contractpb.BlockBalanceTrace, block *types.Block) *contractpb.BlockBalanceTrace {
	if len(trace.GetTransactionBalanceTrace()) == 0 {
		return trace
	}
	var aliases map[tcommon.Hash]tcommon.Hash
	for _, tx := range block.Transactions() {
		if canonical, wire := types.CanonicalJavaTransactionHash(tx), tx.Hash(); canonical != wire {
			if aliases == nil {
				aliases = make(map[tcommon.Hash]tcommon.Hash)
			}
			aliases[wire] = canonical
		}
	}
	if len(aliases) == 0 {
		return trace
	}
	out := trace
	for i, row := range trace.TransactionBalanceTrace {
		id := row.GetTransactionIdentifier()
		if canonical, ok := aliases[tcommon.BytesToHash(id)]; ok && len(id) == tcommon.HashLength {
			if out == trace {
				out = proto.Clone(trace).(*contractpb.BlockBalanceTrace)
			}
			out.TransactionBalanceTrace[i].TransactionIdentifier = canonical.Bytes()
		}
	}
	return out
}
