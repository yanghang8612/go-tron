package jsonrpc

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/vm/tracers"
)

const (
	precompileCallsDefaultLimit      = 100
	precompileCallsMaxLimit          = 1000
	precompileCallsMaxHydratedLimit  = 100
)

// GtronAPI exposes go-tron-specific operational diagnostics and precompile
// audit retrieval endpoints.
type GtronAPI struct {
	backend       Backend
	traceResolved TraceResolvedTxBackend
}

func NewGtronAPI(backend Backend) *GtronAPI {
	return &GtronAPI{
		backend:       backend,
		traceResolved: asTraceResolvedTxBackend(backend),
	}
}

func (api *GtronAPI) FreezerStatus() (*FreezerStatus, error) {
	return api.backend.FreezerStatus()
}

func (api *GtronAPI) StageStatus() (*StageStatus, error) {
	return api.backend.StageStatus()
}

func (api *GtronAPI) StorageAlerts() (*StorageAlerts, error) {
	alertsBackend, ok := api.backend.(StorageAlertsBackend)
	if !ok {
		return nil, fmt.Errorf("gtron_storageAlerts is not supported by this backend")
	}
	return alertsBackend.StorageAlerts()
}

// PrecompileCallsFilter configures gtron_getPrecompileCalls.
type PrecompileCallsFilter struct {
	FromBlock     *string  `json:"fromBlock,omitempty"`
	ToBlock       *string  `json:"toBlock,omitempty"`
	Targets       []string `json:"targets,omitempty"` // discriminants ("0x06"), addresses, or ["all"]
	Op            string   `json:"op,omitempty"`      // "all" | "CALL" | "STATICCALL" | "DELEGATECALL" | "CALLCODE"
	Status        string   `json:"status,omitempty"`  // "all" | "success" | "failed"
	CommittedOnly bool     `json:"committedOnly,omitempty"`
	HydrateFrames bool     `json:"hydrateFrames,omitempty"`
	Order         string   `json:"order,omitempty"`  // "desc" (default) | "asc"
	Cursor        string   `json:"cursor,omitempty"` // hex txNum cursor
	Limit         uint64   `json:"limit,omitempty"`
}

// PrecompileCallItem is one transaction hit returned by gtron_getPrecompileCalls.
type PrecompileCallItem struct {
	BlockNumber  uint64                  `json:"blockNumber"`
	BlockHash    string                  `json:"blockHash"`
	TxIndex      uint32                  `json:"txIndex"`
	TxHash       string                  `json:"txHash"`
	TxNum        uint64                  `json:"txNum"`
	Target       string                  `json:"target"`
	Discriminant string                  `json:"discriminant"`
	AnySuccess   bool                    `json:"anySuccess"`
	AnyFailure   bool                    `json:"anyFailure"`
	Committed    bool                    `json:"committed"`
	Frames       []tracers.FlatCallFrame `json:"frames,omitempty"`
}

// PrecompileCallsCoverage reports the active indexed block range.
type PrecompileCallsCoverage struct {
	FromBlock uint64 `json:"fromBlock"`
	ToBlock   uint64 `json:"toBlock"`
}

// PrecompileCallsResult is the paginated response of gtron_getPrecompileCalls.
type PrecompileCallsResult struct {
	Items      []PrecompileCallItem    `json:"items"`
	NextCursor string                  `json:"nextCursor,omitempty"`
	Coverage   PrecompileCallsCoverage `json:"coverage"`
}

func parsePrecompileTargets(raw []string) ([]common.AccountID, error) {
	if len(raw) == 0 {
		raw = []string{"all"}
	}
	seen := make(map[common.AccountID]struct{})
	var out []common.AccountID
	addDisc := func(disc uint64) {
		id := common.PrecompileAccountID(disc)
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	for _, s := range raw {
		s = strings.TrimSpace(s)
		if strings.EqualFold(s, "all") {
			for _, d := range common.KnownPrecompileDiscriminants() {
				addDisc(d)
			}
			continue
		}
		// Try discriminant hex/decimal first (e.g., "0x06", "0x01000001", "6").
		if len(s) <= 18 {
			var disc uint64
			var err error
			if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
				disc, err = strconv.ParseUint(s[2:], 16, 64)
			} else {
				disc, err = strconv.ParseUint(s, 10, 64)
			}
			if err == nil {
				if _, ok := common.PrecompileBitIndex(disc); ok {
					addDisc(disc)
					continue
				}
			}
		}
		addr, err := parseCompatibleAddress(s)
		if err != nil {
			return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: invalid target %q: %v", s, err)}
		}
		disc, ok := common.IsKnownPrecompileAddress(addr)
		if !ok {
			return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: address %q is not a canonical precompile", s)}
		}
		addDisc(disc)
	}
	return out, nil
}

// GetPrecompileCalls serves gtron_getPrecompileCalls: sub-second paginated
// retrieval of all direct and indirect invocations of TRON/EVM/PQ precompiles
// backed by the unified CallTraces index (with uint64 precompilePresenceMask
// header skip and optional AsOf frame hydration).
func (api *GtronAPI) GetPrecompileCalls(ctx context.Context, filter PrecompileCallsFilter) (*PrecompileCallsResult, error) {
	ctBackend, ok := api.backend.(CallTraceBackend)
	if !ok {
		return nil, &invalidParamsError{message: "gtron_getPrecompileCalls: call-trace index backend unavailable"}
	}
	head := api.backend.BlockNumber()
	fromBlock := uint64(0)
	if filter.FromBlock != nil && strings.TrimSpace(*filter.FromBlock) != "" {
		n, _, err := resolveBlockTag(*filter.FromBlock, api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
		if err != nil {
			return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: invalid fromBlock: %v", err)}
		}
		fromBlock = n
	}
	toBlock := head
	if filter.ToBlock != nil && strings.TrimSpace(*filter.ToBlock) != "" {
		n, _, err := resolveBlockTag(*filter.ToBlock, api.backend.BlockNumber, api.backend.SolidifiedBlockNum)
		if err != nil {
			return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: invalid toBlock: %v", err)}
		}
		toBlock = n
	}
	if toBlock > head {
		toBlock = head
	}
	targets, err := parsePrecompileTargets(filter.Targets)
	if err != nil {
		return nil, err
	}

	desc := !strings.EqualFold(strings.TrimSpace(filter.Order), "asc")
	var cursorTxNum uint64
	useCursor := false
	if c := strings.TrimSpace(filter.Cursor); c != "" {
		v, err := parseQuantityParam(c, "cursor")
		if err != nil {
			return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: invalid cursor: %v", err)}
		}
		cursorTxNum = v
		useCursor = true
	}

	opFilter := strings.ToLower(strings.TrimSpace(filter.Op))
	if opFilter == "all" {
		opFilter = ""
	}
	needHydrate := filter.HydrateFrames || opFilter != ""

	limit := int(filter.Limit)
	if limit <= 0 {
		limit = precompileCallsDefaultLimit
	}
	maxLimit := precompileCallsMaxLimit
	if needHydrate {
		maxLimit = precompileCallsMaxHydratedLimit
	}
	if limit > maxLimit {
		return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: limit %d exceeds max %d", limit, maxLimit)}
	}

	roleFilter := rawdb.CallTraceRolePrecompile
	switch strings.ToLower(strings.TrimSpace(filter.Status)) {
	case "", "all":
	case "success":
		roleFilter |= rawdb.CallTraceRolePrecompileOk
	case "failed":
		roleFilter |= rawdb.CallTraceRolePrecompileFail
	default:
		return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: invalid status %q", filter.Status)}
	}
	if filter.CommittedOnly {
		roleFilter |= rawdb.CallTraceRolePrecompileCommit
	}

	type targetHit struct {
		hit    rawdb.CallTraceHit
		target common.AccountID
	}
	var allHits []targetHit
	more := false
	// Collect per-target hits (roleFilter requires ALL bits in roleFilter to match!).
	for _, target := range targets {
		perTargetCount := 0
		err := ctBackend.IterateAddressCallTraces(ctx, target, fromBlock, toBlock, rawdb.CallTraceRolePrecompile, desc, cursorTxNum, useCursor, func(h rawdb.CallTraceHit) (bool, error) {
			if h.Role&roleFilter != roleFilter {
				return true, nil
			}
			if perTargetCount > limit {
				more = true
				return false, nil
			}
			allHits = append(allHits, targetHit{hit: h, target: target})
			perTargetCount++
			return true, nil
		})
		if err != nil {
			return nil, err
		}
	}

	// Sort combined multi-target hits by txNum (and target tie-breaker).
	for i := 1; i < len(allHits); i++ {
		for j := i; j > 0; j-- {
			a, b := allHits[j-1], allHits[j]
			swap := false
			if desc {
				swap = b.hit.TxNum > a.hit.TxNum
			} else {
				swap = b.hit.TxNum < a.hit.TxNum
			}
			if !swap {
				break
			}
			allHits[j-1], allHits[j] = b, a
		}
	}

	cov, err := ctBackend.CallTraceCoverage()
	if err != nil {
		return nil, err
	}

	blocks := make(map[uint64]*types.Block)
	items := make([]PrecompileCallItem, 0, min(limit, len(allHits)))
	traceAPI := NewTraceAPI(api.backend)
	for idx, th := range allHits {
		if len(items) >= limit {
			more = true
			break
		}
		blk, ok := blocks[th.hit.BlockNum]
		if !ok {
			var berr error
			blk, berr = api.backend.GetBlockByNumber(th.hit.BlockNum)
			if berr != nil {
				return nil, berr
			}
			blocks[th.hit.BlockNum] = blk
		}
		if blk == nil || int(th.hit.TxIndex) >= len(blk.Transactions()) {
			continue
		}
		tx := blk.Transactions()[th.hit.TxIndex]
		if tx == nil {
			continue
		}
		disc, _ := common.IsKnownPrecompileAccountID(th.target)
		item := PrecompileCallItem{
			BlockNumber:  th.hit.BlockNum,
			BlockHash:    "0x" + blk.Hash().Hex(),
			TxIndex:      th.hit.TxIndex,
			TxHash:       "0x" + tx.Hash().Hex(),
			TxNum:        th.hit.TxNum,
			Target:       "0x" + th.target.Address(common.AddressPrefixMainnet).Hex(),
			Discriminant: fmt.Sprintf("0x%x", disc),
			AnySuccess:   th.hit.Role&rawdb.CallTraceRolePrecompileOk != 0,
			AnyFailure:   th.hit.Role&rawdb.CallTraceRolePrecompileFail != 0,
			Committed:    th.hit.Role&rawdb.CallTraceRolePrecompileCommit != 0,
		}
		if needHydrate {
			frames, err := traceAPI.traceSingleTxFlat(ctx, blk, int(th.hit.TxIndex), true)
			if err != nil {
				return nil, err
			}
			var matchedFrames []tracers.FlatCallFrame
			for _, f := range frames {
				toID, ok := accountIDFromHexAddress(f.Action.To)
				if !ok || toID != th.target {
					continue
				}
				if opFilter != "" && !strings.EqualFold(f.Action.CallType, opFilter) {
					continue
				}
				matchedFrames = append(matchedFrames, f)
			}
			if opFilter != "" && len(matchedFrames) == 0 {
				continue
			}
			if filter.HydrateFrames {
				item.Frames = matchedFrames
			}
		}
		items = append(items, item)
		if idx < len(allHits)-1 && len(items) >= limit {
			more = true
		}
	}

	res := &PrecompileCallsResult{
		Items: items,
		Coverage: PrecompileCallsCoverage{
			FromBlock: cov.FromBlock,
			ToBlock:   cov.ToBlock,
		},
	}
	if more && len(items) > 0 {
		res.NextCursor = hexUint64(items[len(items)-1].TxNum)
	}
	return res, nil
}
