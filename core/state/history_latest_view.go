package state

import (
	tcommon "github.com/tronprotocol/go-tron/common"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// SetHistoricalLatestView redirects StateDB flat-latest reads through a
// PersistentHistoryReader at blockNum. This is intended for read-only archive
// execution, such as Solidity/PBFT constant calls, where opening an old
// commitment root is not enough: the flat latest account/KV mirrors point at
// head unless callers explicitly supply an as-of latest view.
func (s *StateDB) SetHistoricalLatestView(reader *PersistentHistoryReader, blockNum uint64) {
	if s == nil || reader == nil {
		return
	}
	view := historicalLatestView{reader: reader, blockNum: blockNum}
	s.flatLatestReader = view
	s.setAccountKVLatestView(view, view)
}

// SetHistoricalLatestViewAtTxNum redirects StateDB flat-latest reads through a
// PersistentHistoryReader at an exact intra-block targetTxNum. cycleBlockNum
// must be a block whose current_cycle_number matches targetTxNum (typically the
// parent block when jumping inside blockNum before post-block maintenance).
func (s *StateDB) SetHistoricalLatestViewAtTxNum(reader *PersistentHistoryReader, cycleBlockNum, targetTxNum uint64) {
	if s == nil || reader == nil {
		return
	}
	view := historicalLatestView{
		reader:      reader,
		blockNum:    cycleBlockNum,
		useTxNum:    true,
		targetTxNum: targetTxNum,
	}
	s.flatLatestReader = view
	s.setAccountKVLatestView(view, view)
}

type historicalLatestView struct {
	reader      *PersistentHistoryReader
	blockNum    uint64
	useTxNum    bool
	targetTxNum uint64
}

func (v historicalLatestView) AccountLatest(owner tcommon.Address) ([]byte, bool, error) {
	if v.reader == nil {
		return nil, false, nil
	}
	if v.useTxNum {
		headTxNum, err := v.reader.stateTxNumAtBlockEnd(v.reader.headNum)
		if err != nil {
			return nil, false, err
		}
		return v.reader.readStateAccountLatestAsOfTxNum(owner, v.targetTxNum, headTxNum)
	}
	if v.blockNum >= v.reader.headNum {
		latest, err := v.reader.latestAtHead()
		if err != nil {
			return nil, false, err
		}
		return latest.AccountLatest(owner)
	}
	return v.reader.readStateAccountLatestAsOf(owner, v.blockNum, v.reader.headNum)
}

func (v historicalLatestView) KVGeneration(owner tcommon.Address) (uint64, bool, error) {
	if v.reader == nil {
		return 0, false, nil
	}
	targetTxNum := v.targetTxNum
	if !v.useTxNum {
		var err error
		targetTxNum, err = v.reader.stateTxNumAtBlockEnd(v.blockNum)
		if err != nil {
			return 0, false, err
		}
	}
	headTxNum, err := v.reader.stateTxNumAtBlockEnd(v.reader.headNum)
	if err != nil {
		return 0, false, err
	}
	return v.reader.readStateKVGenerationAsOfTxNum(owner, targetTxNum, headTxNum)
}

func (v historicalLatestView) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if v.reader == nil {
		return nil, false, nil
	}
	if !v.useTxNum {
		return v.reader.AccountKVAt(owner, domain, key, v.blockNum)
	}
	head, err := v.reader.stateTxNumAtBlockEnd(v.reader.headNum)
	if err != nil {
		return nil, false, err
	}
	generation, live, err := v.reader.liveKVGenerationAtTxNum(owner, v.targetTxNum, head)
	if err != nil || !live {
		return nil, false, err
	}
	return v.KVLatest(owner, generation, domain, key)
}

func (v historicalLatestView) KVLatest(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if v.reader == nil {
		return nil, false, nil
	}
	if v.useTxNum {
		headTxNum, err := v.reader.stateTxNumAtBlockEnd(v.reader.headNum)
		if err != nil {
			return nil, false, err
		}
		return v.reader.readStateKVAsOfTxNumWithBlock(owner, generation, domain, key, v.blockNum, v.reader.headNum, v.targetTxNum, headTxNum)
	}
	return v.reader.readStateKVAsOf(owner, generation, domain, key, v.blockNum, v.reader.headNum)
}

func (v historicalLatestView) KVLatestBatch(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte) (map[string][]byte, error) {
	if v.reader == nil {
		return map[string][]byte{}, nil
	}
	if v.useTxNum {
		headTxNum, err := v.reader.stateTxNumAtBlockEnd(v.reader.headNum)
		if err != nil {
			return nil, err
		}
		return v.reader.readStateKVBatchAsOfTxNum(owner, generation, domain, keys, v.blockNum, v.reader.headNum, v.targetTxNum, headTxNum)
	}
	return v.reader.readStateKVBatchAsOf(owner, generation, domain, keys, v.blockNum, v.reader.headNum)
}

func (v historicalLatestView) DomainIterate(owner tcommon.Address, domain kvdomains.KVDomain, prefix []byte, fn statedomains.IterateFunc) error {
	if v.reader == nil {
		return nil
	}
	if v.useTxNum {
		return v.reader.AccountKVPrefixAtTxNum(owner, domain, prefix, v.targetTxNum, fn)
	}
	return v.reader.AccountKVPrefixAt(owner, domain, prefix, v.blockNum, fn)
}

func (v historicalLatestView) KVLatestPrefix(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte, fn func(key, value []byte) (bool, error)) error {
	if v.reader == nil {
		return nil
	}
	if v.useTxNum {
		return v.reader.KVLatestPrefixAtTxNum(owner, generation, domain, prefix, v.targetTxNum, fn)
	}
	return v.reader.KVLatestPrefixAt(owner, generation, domain, prefix, v.blockNum, fn)
}
