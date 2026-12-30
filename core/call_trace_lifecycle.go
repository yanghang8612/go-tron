package core

import (
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

const (
	// CallTraceColdStepBlocks aligns immutable cold .cti segments with Ancient V2
	// and hot epoch boundaries (65,536 blocks).
	CallTraceColdStepBlocks uint64 = rawdb.CallTracePostingEpochBlocks
)

// CallTracesEnabled reports whether online CallTraces capture is enabled on bc.
func (bc *BlockChain) CallTracesEnabled() bool {
	return bc != nil && bc.config != nil && bc.config.CallTracesEnabled
}

type callTraceStageStore interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
}

// stageCallTrace normalizes rec in place, persists call-trace-block-v1 into
// store, and initializes call-trace-meta-v1-hot-coverage on the first captured
// block. Callers must invoke this strictly in canonical block order (either
// synchronously under chainmu after settling async commits, or on the single
// serial FIFO async-commit worker via the bare LayerView).
func (bc *BlockChain) stageCallTrace(store callTraceStageStore, rec *rawdb.CallTraceBlockRecord, blockHash tcommon.Hash) error {
	if rec == nil {
		return nil
	}
	rec.Entries = rawdb.NormalizeCallTraceBlockEntries(rec.Entries)
	if err := rawdb.WriteNormalizedCallTraceBlock(store, rec); err != nil {
		return fmt.Errorf("stage call-trace block %d: %w", rec.BlockNum, err)
	}
	if _, hasCov, covErr := rawdb.ReadCallTraceHotCoverage(store); covErr != nil {
		return fmt.Errorf("read call-trace hot coverage: %w", covErr)
	} else if !hasCov {
		if err := rawdb.WriteCallTraceHotCoverage(store, rawdb.CallTraceHotCoverageMeta{
			FromBlock: rec.BlockNum,
			FromHash:  blockHash,
		}); err != nil {
			return fmt.Errorf("stage call-trace hot coverage: %w", err)
		}
	}
	return nil
}

// resolveCallTraceBlockBeginTxNum returns the first global txNum of blockNum.
// When temporal StateTxRange is present (standard full/archive nodes), it reads
// the exact canonical BeginTxNum; when HistoryEnabled is true, missing
// StateTxRange fails closed instead of fabricating a synthetic txNum. On
// lightweight dev/unit-test chains with HistoryEnabled=false it synthesizes a
// monotonic per-block slot (blockNum * (1<<20)).
func (bc *BlockChain) resolveCallTraceBlockBeginTxNum(blockNum uint64) (uint64, error) {
	return bc.resolveCallTraceBlockBeginTxNumWithSnapshots(blockNum, nil)
}

func (bc *BlockChain) resolveCallTraceBlockBeginTxNumWithSnapshots(blockNum uint64, extraMgr *snapshots.Manager) (uint64, error) {
	if bc == nil || bc.chaindb == nil {
		return 0, fmt.Errorf("calltrace: nil blockchain")
	}
	if h, ok := bc.buffer.LayerHistoryByBlock(blockNum); ok && h.HasState() {
		return h.BeginTxNum, nil
	}
	if bc.archiveJournal != nil {
		sv, release := bc.archiveJournal.PinStateView(blockNum)
		tr, ok, err := sv.ReadStateTxRange(blockNum)
		release()
		if err != nil {
			return 0, err
		}
		if ok {
			return tr.BeginTxNum, nil
		}
	}
	if bc.buffer != nil {
		tr, ok, err := rawdb.ReadStateTxRange(bc.buffer, blockNum)
		if err != nil {
			return 0, fmt.Errorf("calltrace: read buffered StateTxRange for block %d: %w", blockNum, err)
		}
		if ok {
			return tr.BeginTxNum, nil
		}
	}
	tr, ok, err := rawdb.ReadStateTxRange(bc.chaindb, blockNum)
	if err != nil {
		return 0, fmt.Errorf("calltrace: read StateTxRange for block %d: %w", blockNum, err)
	}
	if ok {
		return tr.BeginTxNum, nil
	}
	if mgr := bc.stateCodeColdHistory; mgr != nil {
		if m, ok := mgr.(*snapshots.Manager); ok {
			tr, found, err := m.StateTxRangeForBlock(blockNum)
			if err != nil {
				return 0, fmt.Errorf("calltrace: read cold StateTxRange for block %d: %w", blockNum, err)
			}
			if found && tr != nil {
				return tr.BeginTxNum, nil
			}
		}
	}
	if extraMgr != nil {
		tr, found, err := extraMgr.StateTxRangeForBlock(blockNum)
		if err != nil {
			return 0, fmt.Errorf("calltrace: read snapshot StateTxRange for block %d: %w", blockNum, err)
		}
		if found && tr != nil {
			return tr.BeginTxNum, nil
		}
	}
	if bc.config != nil && bc.config.HistoryEnabled {
		return 0, fmt.Errorf("calltrace: missing StateTxRange for block %d", blockNum)
	}
	// Fallback for lightweight dev/unit-test chains without StateTxRange.
	return blockNum << 20, nil
}

func (bc *BlockChain) resolveCallTraceBlockHash(blockNum uint64) (tcommon.Hash, error) {
	if blk := bc.GetBlockByNumber(blockNum); blk != nil {
		return blk.Hash(), nil
	}
	return tcommon.Hash{}, fmt.Errorf("calltrace: canonical block %d not found", blockNum)
}
