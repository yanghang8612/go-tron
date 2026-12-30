package calltrace

import (
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
)

const (
	txCollectorInlineCap = 64
)

type addrRoleEntry struct {
	addr common.AccountID
	role rawdb.CallTraceRole
}

type pendingCommittedAddr struct {
	addr common.AccountID
}

type frameMark struct {
	creates     int
	precompiles int
	depth       int
	isCreate    bool
}

// TxCollector captures deduplicated 20-byte AccountID participation roles for a
// single transaction with near-zero allocation overhead by reusing backing
// slices across transactions in a block.
//
// It combines:
//   - All 38 TRON native contract types (via tx.DecodedContract()),
//   - MarketSellAsset matched resting maker addresses,
//   - TVM internal CALL/CALLTOKEN/STATICCALL/DELEGATECALL/CALLCODE/CREATE/CREATE2/
//     SELFDESTRUCT and 5 TRON native VM opcodes (FREEZE/UNFREEZE/VOTE/DELEGATE),
//   - All 40 EVM/TRON/PQ precompile calls with frame-stack ancestor-revert tracking.
type TxCollector struct {
	inline      [txCollectorInlineCap]addrRoleEntry
	inlineLen   int
	overflow    map[common.AccountID]rawdb.CallTraceRole
	overflowOrd []common.AccountID

	pendingCreates     []pendingCommittedAddr
	pendingPrecompiles []pendingCommittedAddr
	frameMarks         []frameMark
}

// Reset clears per-transaction state while retaining reusable slice capacity.
func (c *TxCollector) Reset() {
	c.inlineLen = 0
	if len(c.overflow) > 0 {
		clear(c.overflow)
		c.overflowOrd = c.overflowOrd[:0]
	}
	c.pendingCreates = c.pendingCreates[:0]
	c.pendingPrecompiles = c.pendingPrecompiles[:0]
	c.frameMarks = c.frameMarks[:0]
}

func accountIDFromBytes(raw []byte) (common.AccountID, bool) {
	switch len(raw) {
	case common.AddressLength:
		var id common.AccountID
		copy(id[:], raw[1:])
		return id, true
	case common.AccountIDLength:
		var id common.AccountID
		copy(id[:], raw)
		return id, true
	default:
		return common.AccountID{}, false
	}
}

func accountIDFromAddr(addr common.Address) (common.AccountID, bool) {
	if addr == (common.Address{}) {
		return common.AccountID{}, false
	}
	return addr.AccountID(), true
}

// Add merges role bits for a 20-byte AccountID.
func (c *TxCollector) Add(id common.AccountID, role rawdb.CallTraceRole) {
	if role == 0 {
		return
	}
	if c.overflow == nil || len(c.overflow) == 0 {
		for i := 0; i < c.inlineLen; i++ {
			if c.inline[i].addr == id {
				c.inline[i].role |= role
				return
			}
		}
		if c.inlineLen < txCollectorInlineCap {
			c.inline[c.inlineLen] = addrRoleEntry{addr: id, role: role}
			c.inlineLen++
			return
		}
		// Spill inline table into map for unusually wide transactions.
		if c.overflow == nil {
			c.overflow = make(map[common.AccountID]rawdb.CallTraceRole, txCollectorInlineCap*2)
		}
		c.overflowOrd = c.overflowOrd[:0]
		for i := 0; i < c.inlineLen; i++ {
			c.overflow[c.inline[i].addr] = c.inline[i].role
			c.overflowOrd = append(c.overflowOrd, c.inline[i].addr)
		}
		c.inlineLen = 0
	}
	if prev, exists := c.overflow[id]; exists {
		c.overflow[id] = prev | role
		return
	}
	c.overflow[id] = role
	c.overflowOrd = append(c.overflowOrd, id)
}

func (c *TxCollector) addAddr(addr common.Address, role rawdb.CallTraceRole) {
	if id, ok := accountIDFromAddr(addr); ok {
		c.Add(id, role)
	}
}

func (c *TxCollector) addRaw(raw []byte, role rawdb.CallTraceRole) {
	if id, ok := accountIDFromBytes(raw); ok {
		c.Add(id, role)
	}
}

// RecordMarketMaker records a matched resting maker address from
// MarketSellAssetActuator.
func (c *TxCollector) RecordMarketMaker(maker common.Address) {
	c.addAddr(maker, rawdb.CallTraceRoleTo|rawdb.CallTraceRoleInternal)
}

// HandleVMCallTrace processes lightweight TVM call/create/selfdestruct/native-op
// events without touching the traced opcode loop.
func (c *TxCollector) HandleVMCallTrace(ev vm.CallTraceEvent) {
	switch ev.Kind {
	case vm.CallTraceFrameEnter:
		c.frameMarks = append(c.frameMarks, frameMark{
			creates:     len(c.pendingCreates),
			precompiles: len(c.pendingPrecompiles),
			depth:       ev.Depth,
			isCreate:    ev.IsCreate,
		})
		fromRole := rawdb.CallTraceRoleFrom
		toRole := rawdb.CallTraceRoleTo
		if ev.Depth > 0 {
			fromRole |= rawdb.CallTraceRoleInternal
			toRole |= rawdb.CallTraceRoleInternal
		}
		c.addAddr(ev.From, fromRole)
		c.addAddr(ev.To, toRole)

	case vm.CallTraceFrameExit:
		var mark frameMark
		hasMark := len(c.frameMarks) > 0
		if hasMark {
			mark = c.frameMarks[len(c.frameMarks)-1]
			c.frameMarks = c.frameMarks[:len(c.frameMarks)-1]
		}
		if ev.Failed {
			// A frame may fail before the precompile dispatcher is reached.
			if ev.IsPrecompile {
				c.addAddr(ev.To, rawdb.CallTraceRoleTo|rawdb.CallTraceRolePrecompile|rawdb.CallTraceRolePrecompileFail)
			}
			// Rewind only creates and precompile calls recorded inside this
			// failed frame and its descendants, preserving succeeded siblings.
			if hasMark {
				if mark.creates <= len(c.pendingCreates) {
					c.pendingCreates = c.pendingCreates[:mark.creates]
				}
				if mark.precompiles <= len(c.pendingPrecompiles) {
					c.pendingPrecompiles = c.pendingPrecompiles[:mark.precompiles]
				}
			}
		} else if ev.IsCreate {
			if id, ok := accountIDFromAddr(ev.To); ok {
				c.pendingCreates = append(c.pendingCreates, pendingCommittedAddr{addr: id})
			}
		}

	case vm.CallTraceSelfDestruct:
		c.addAddr(ev.From, rawdb.CallTraceRoleFrom|rawdb.CallTraceRoleInternal)
		c.addAddr(ev.To, rawdb.CallTraceRoleTo|rawdb.CallTraceRoleInternal)

	case vm.CallTraceNativeOp:
		c.addAddr(ev.From, rawdb.CallTraceRoleFrom|rawdb.CallTraceRoleInternal)
		c.addAddr(ev.To, rawdb.CallTraceRoleTo|rawdb.CallTraceRoleInternal)
	}
}

// HandlePrecompile processes a TVM precompiled contract invocation event.
// Precompile addresses are indexed directly into CallTraces alongside regular
// addresses with explicit precompile status and commit flags.
func (c *TxCollector) HandlePrecompile(ev vm.PrecompileCallEvent) {
	c.addAddr(ev.Caller, rawdb.CallTraceRoleFrom|rawdb.CallTraceRoleInternal)
	role := rawdb.CallTraceRoleTo | rawdb.CallTraceRoleInternal | rawdb.CallTraceRolePrecompile
	if ev.Success && ev.Err == nil {
		role |= rawdb.CallTraceRolePrecompileOk
	} else {
		role |= rawdb.CallTraceRolePrecompileFail
	}
	if id, ok := accountIDFromAddr(ev.Target); ok {
		c.Add(id, role)
		if ev.Success && ev.Err == nil {
			c.pendingPrecompiles = append(c.pendingPrecompiles, pendingCommittedAddr{addr: id})
		}
	}
}

// RecordNativeContract extracts top-level address participants across all 38
// TRON native contract types using the cached decoded contract protobuf.
//
// Policy boundaries:
//   - Implicit fee burns to BlackholeAddress and contract.OriginAddress energy
//     sponsors are intentionally excluded.
//   - AccountPermissionUpdateContract records owner_address as RoleFrom and
//     does not pollute RoleTo with authorized multisig key addresses.
//   - TRC-20 Transfer recipients are served by Event-Log V8 (not CallTraces).
type ownerAddressGetter interface {
	GetOwnerAddress() []byte
}

func (c *TxCollector) RecordNativeContract(tx *types.Transaction, createdContract *common.Address, txSuccess bool) {
	if tx == nil || tx.Contract() == nil {
		return
	}
	msg, err := tx.DecodedContract()
	if err != nil || msg == nil {
		return
	}

	switch ct := tx.ContractType(); ct {
	// Group A: Transfers & Account Creation
	case corepb.Transaction_Contract_TransferContract:
		if m, ok := msg.(*contractpb.TransferContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.ToAddress, rawdb.CallTraceRoleTo)
		}
	case corepb.Transaction_Contract_TransferAssetContract:
		if m, ok := msg.(*contractpb.TransferAssetContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.ToAddress, rawdb.CallTraceRoleTo)
		}
	case corepb.Transaction_Contract_ParticipateAssetIssueContract:
		if m, ok := msg.(*contractpb.ParticipateAssetIssueContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.ToAddress, rawdb.CallTraceRoleTo)
		}
	case corepb.Transaction_Contract_AccountCreateContract:
		if m, ok := msg.(*contractpb.AccountCreateContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.AccountAddress, rawdb.CallTraceRoleTo)
		}

	// Group B: Staking V1 & Resource Delegation V2
	case corepb.Transaction_Contract_FreezeBalanceContract:
		if m, ok := msg.(*contractpb.FreezeBalanceContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			if len(m.ReceiverAddress) > 0 {
				c.addRaw(m.ReceiverAddress, rawdb.CallTraceRoleTo)
			}
		}
	case corepb.Transaction_Contract_UnfreezeBalanceContract:
		if m, ok := msg.(*contractpb.UnfreezeBalanceContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			if len(m.ReceiverAddress) > 0 {
				c.addRaw(m.ReceiverAddress, rawdb.CallTraceRoleTo)
			}
		}
	case corepb.Transaction_Contract_DelegateResourceContract:
		if m, ok := msg.(*contractpb.DelegateResourceContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			if len(m.ReceiverAddress) > 0 {
				c.addRaw(m.ReceiverAddress, rawdb.CallTraceRoleTo)
			}
		}
	case corepb.Transaction_Contract_UnDelegateResourceContract:
		if m, ok := msg.(*contractpb.UnDelegateResourceContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			if len(m.ReceiverAddress) > 0 {
				c.addRaw(m.ReceiverAddress, rawdb.CallTraceRoleTo)
			}
		}

	// Group C: Voting & Permission Updates
	case corepb.Transaction_Contract_VoteWitnessContract:
		if m, ok := msg.(*contractpb.VoteWitnessContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			for _, v := range m.Votes {
				if v != nil && len(v.VoteAddress) > 0 {
					c.addRaw(v.VoteAddress, rawdb.CallTraceRoleTo)
				}
			}
		}
	case corepb.Transaction_Contract_AccountPermissionUpdateContract:
		if m, ok := msg.(*contractpb.AccountPermissionUpdateContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
		}

	// Group D: Smart Contract Management & Execution
	case corepb.Transaction_Contract_CreateSmartContract:
		if m, ok := msg.(*contractpb.CreateSmartContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			if createdContract != nil && *createdContract != (common.Address{}) {
				role := rawdb.CallTraceRoleTo
				if txSuccess {
					role |= rawdb.CallTraceRoleCreate
				}
				c.addAddr(*createdContract, role)
			}
		}
	case corepb.Transaction_Contract_TriggerSmartContract:
		if m, ok := msg.(*contractpb.TriggerSmartContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.ContractAddress, rawdb.CallTraceRoleTo)
		}
	case corepb.Transaction_Contract_UpdateSettingContract:
		if m, ok := msg.(*contractpb.UpdateSettingContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.ContractAddress, rawdb.CallTraceRoleTo)
		}
	case corepb.Transaction_Contract_UpdateEnergyLimitContract:
		if m, ok := msg.(*contractpb.UpdateEnergyLimitContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.ContractAddress, rawdb.CallTraceRoleTo)
		}
	case corepb.Transaction_Contract_ClearABIContract:
		if m, ok := msg.(*contractpb.ClearABIContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			c.addRaw(m.ContractAddress, rawdb.CallTraceRoleTo)
		}

	// Group E: On-chain Market Orderbook & Shielded Transfers
	case corepb.Transaction_Contract_MarketSellAssetContract:
		if m, ok := msg.(*contractpb.MarketSellAssetContract); ok {
			c.addRaw(m.OwnerAddress, rawdb.CallTraceRoleFrom)
			// Resting maker counterparties are recorded via RecordMarketMaker hook.
		}
	case corepb.Transaction_Contract_ShieldedTransferContract:
		if m, ok := msg.(*contractpb.ShieldedTransferContract); ok {
			if len(m.TransparentFromAddress) > 0 {
				c.addRaw(m.TransparentFromAddress, rawdb.CallTraceRoleFrom)
			}
			if len(m.TransparentToAddress) > 0 {
				c.addRaw(m.TransparentToAddress, rawdb.CallTraceRoleTo)
			}
		}

	// Group F: All 21 Single-Party Self-Operations (all carry GetOwnerAddress)
	default:
		if og, ok := msg.(ownerAddressGetter); ok {
			if owner := og.GetOwnerAddress(); len(owner) > 0 {
				c.addRaw(owner, rawdb.CallTraceRoleFrom)
			}
		}
	}
}

// BlockCollector accumulates deduplicated CallTraceBlockEntry rows across all
// transactions in a single block.
type BlockCollector struct {
	BlockNum               uint64
	TxCount                uint32
	PrecompilePresenceMask uint64
	Entries                []rawdb.CallTraceBlockEntry
}

// Reset prepares the BlockCollector for a new block while retaining slice capacity.
func (b *BlockCollector) Reset(blockNum uint64, txCount int) {
	b.BlockNum = blockNum
	b.TxCount = uint32(txCount)
	b.PrecompilePresenceMask = 0
	b.Entries = b.Entries[:0]
}

// FlushTx commits a finished transaction's deduplicated address roles from tc
// into the block collector, applying committed CREATE / precompile flags when
// txSuccess is true.
func (b *BlockCollector) FlushTx(txIndex uint32, txSuccess bool, tc *TxCollector) {
	if b == nil || tc == nil || (b.TxCount > 0 && txIndex >= b.TxCount) {
		return
	}
	if len(tc.frameMarks) > 0 {
		// Unbalanced frame stack (e.g. abnormal VM abort): unwind uncommitted
		// creates/precompiles back to the earliest unclosed frame mark.
		first := tc.frameMarks[0]
		if first.creates <= len(tc.pendingCreates) {
			tc.pendingCreates = tc.pendingCreates[:first.creates]
		}
		if first.precompiles <= len(tc.pendingPrecompiles) {
			tc.pendingPrecompiles = tc.pendingPrecompiles[:first.precompiles]
		}
		tc.frameMarks = tc.frameMarks[:0]
	}
	if txSuccess {
		for _, p := range tc.pendingCreates {
			tc.Add(p.addr, rawdb.CallTraceRoleCreate)
		}
		for _, p := range tc.pendingPrecompiles {
			tc.Add(p.addr, rawdb.CallTraceRolePrecompileCommit)
		}
	}

	if len(tc.overflow) > 0 {
		if b.Entries == nil && b.TxCount > 0 {
			b.Entries = make([]rawdb.CallTraceBlockEntry, 0, min(uint64(b.TxCount)*2, 4096))
		}
		for _, id := range tc.overflowOrd {
			role := tc.overflow[id]
			if role&rawdb.CallTraceRolePrecompile != 0 {
				b.PrecompilePresenceMask |= vm.PrecompileBitMaskFromAccountID(id)
			}
			b.Entries = append(b.Entries, rawdb.CallTraceBlockEntry{
				Addr:    id,
				TxIndex: txIndex,
				Role:    role,
			})
		}
		return
	}

	if tc.inlineLen == 0 {
		return
	}
	if b.Entries == nil && b.TxCount > 0 {
		b.Entries = make([]rawdb.CallTraceBlockEntry, 0, min(uint64(b.TxCount)*2, 4096))
	}
	for i := 0; i < tc.inlineLen; i++ {
		e := tc.inline[i]
		if e.role&rawdb.CallTraceRolePrecompile != 0 {
			b.PrecompilePresenceMask |= vm.PrecompileBitMaskFromAccountID(e.addr)
		}
		b.Entries = append(b.Entries, rawdb.CallTraceBlockEntry{
			Addr:    e.addr,
			TxIndex: txIndex,
			Role:    e.role,
		})
	}
}

// BuildRecord returns a normalized CallTraceBlockRecord ready for persistence.
func (b *BlockCollector) BuildRecord() *rawdb.CallTraceBlockRecord {
	entries := make([]rawdb.CallTraceBlockEntry, len(b.Entries))
	copy(entries, b.Entries)
	entries = rawdb.NormalizeCallTraceBlockEntries(entries)
	return &rawdb.CallTraceBlockRecord{
		BlockNum:               b.BlockNum,
		TxCount:                b.TxCount,
		PrecompilePresenceMask: b.PrecompilePresenceMask,
		Entries:                entries,
	}
}

// TakeRawRecord transfers ownership of the collector's accumulated unnormalized
// Entries slice into a CallTraceBlockRecord and detaches b.Entries.
// Oversized reusable backing slices (cap > 2*len or empty after reuse) are
// trimmed/dropped so retained LayerHistoryData records never pin slack capacity.
func (b *BlockCollector) TakeRawRecord() *rawdb.CallTraceBlockRecord {
	entries := b.Entries
	if len(entries) == 0 {
		entries = nil
	} else if cap(entries) > 2*len(entries) {
		trimmed := make([]rawdb.CallTraceBlockEntry, len(entries))
		copy(trimmed, entries)
		entries = trimmed
	}
	rec := &rawdb.CallTraceBlockRecord{
		BlockNum:               b.BlockNum,
		TxCount:                b.TxCount,
		PrecompilePresenceMask: b.PrecompilePresenceMask,
		Entries:                entries,
	}
	b.Entries = nil
	return rec
}
