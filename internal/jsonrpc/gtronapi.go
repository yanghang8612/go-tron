package jsonrpc

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/vm/tracers"
)

const (
	precompileCallsDefaultLimit     = 100
	precompileCallsMaxLimit         = 1000
	precompileCallsMaxHydratedLimit = 100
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
	Cursor        string   `json:"cursor,omitempty"` // txNum[:target] in hex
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
		n, _, err := resolveBlockTagForBackend(*filter.FromBlock, api.backend)
		if err != nil {
			return nil, wrapBlockTagError("gtron_getPrecompileCalls: invalid fromBlock: ", err)
		}
		fromBlock = n
	}
	toBlock := head
	if filter.ToBlock != nil && strings.TrimSpace(*filter.ToBlock) != "" {
		n, _, err := resolveBlockTagForBackend(*filter.ToBlock, api.backend)
		if err != nil {
			return nil, wrapBlockTagError("gtron_getPrecompileCalls: invalid toBlock: ", err)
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
	var cursorTxNum, cursorTarget uint64
	cursor := strings.TrimSpace(filter.Cursor)
	useCursor := cursor != ""
	var composite bool
	if useCursor {
		var tx, disc string
		tx, disc, composite = strings.Cut(cursor, ":")
		cursorTxNum, err = parseQuantityParam(tx, "cursor")
		if err == nil && composite {
			cursorTarget, err = strconv.ParseUint(strings.TrimPrefix(disc, "0x"), 16, 64)
		}
		if err != nil {
			return nil, &invalidParamsError{message: "gtron_getPrecompileCalls: invalid cursor"}
		}
	}

	opFilter := strings.ToLower(strings.TrimSpace(filter.Op))
	if opFilter == "all" {
		opFilter = ""
	}
	needHydrate := filter.HydrateFrames || opFilter != ""

	maxLimit := precompileCallsMaxLimit
	if needHydrate {
		maxLimit = precompileCallsMaxHydratedLimit
	}
	if filter.Limit > uint64(maxLimit) {
		return nil, &invalidParamsError{message: fmt.Sprintf("gtron_getPrecompileCalls: limit %d exceeds max %d", filter.Limit, maxLimit)}
	}

	limit := int(filter.Limit)
	if limit == 0 {
		limit = precompileCallsDefaultLimit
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

	// Each index is ordered by TxNum. Merge bounded windows instead of
	// materializing the range or cutting it off before the opcode filter.
	type stream struct {
		target               common.AccountID
		disc                 uint64
		hits                 []rawdb.CallTraceHit
		cursor               uint64
		useCursor, exhausted bool
	}
	streams := make([]stream, len(targets))
	for i, target := range targets {
		disc, _ := common.IsKnownPrecompileAccountID(target)
		st := &streams[i]
		*st = stream{target: target, disc: disc, cursor: cursorTxNum, useCursor: useCursor}
		// Targets sort ascending within each transaction in both directions.
		// Reopen the boundary transaction only for siblings after the cursor.
		if composite && disc > cursorTarget {
			switch {
			case desc && cursorTxNum < math.MaxUint64:
				st.cursor++
			case !desc && cursorTxNum > 0:
				st.cursor--
			default:
				st.useCursor = false
			}
		}
	}
	window := min(limit+1, 64)
	refill := func(st *stream) error {
		err := ctBackend.IterateAddressCallTraces(ctx, st.target, fromBlock, toBlock, rawdb.CallTraceRolePrecompile, desc, st.cursor, st.useCursor, func(h rawdb.CallTraceHit) (bool, error) {
			if h.Role&roleFilter != roleFilter {
				return true, nil
			}
			if st.useCursor && (desc && h.TxNum >= st.cursor || !desc && h.TxNum <= st.cursor) {
				return true, nil
			}
			st.hits = append(st.hits, h)
			return len(st.hits) < window, nil
		})
		if len(st.hits) < window {
			st.exhausted = true
		} else {
			st.cursor = st.hits[len(st.hits)-1].TxNum
			st.useCursor = true
		}
		return err
	}
	cov, err := ctBackend.CallTraceCoverage()
	if err != nil {
		return nil, err
	}

	items := make([]PrecompileCallItem, 0, limit+1)
	traceAPI := NewTraceAPI(api.backend)
	var blk *types.Block
	var frames []tracers.FlatCallFrame
	var frameTx uint64
	var haveFrames bool
	for len(items) <= limit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var next *stream
		for i := range streams {
			st := &streams[i]
			if len(st.hits) == 0 && !st.exhausted {
				if err := refill(st); err != nil {
					return nil, err
				}
			}
			if len(st.hits) == 0 {
				continue
			}
			if next == nil {
				next = st
				continue
			}
			a, b := st.hits[0].TxNum, next.hits[0].TxNum
			if (a == b && st.disc < next.disc) || (desc && a > b) || (!desc && a < b) {
				next = st
			}
		}
		if next == nil {
			break
		}
		hit := next.hits[0]
		next.hits = next.hits[1:]
		if blk == nil || blk.Number() != hit.BlockNum {
			blk, err = api.backend.GetBlockByNumber(hit.BlockNum)
			if err != nil {
				return nil, err
			}
		}
		if blk == nil || int(hit.TxIndex) >= len(blk.Transactions()) {
			continue
		}
		tx := blk.Transactions()[hit.TxIndex]
		if tx == nil {
			continue
		}
		disc := next.disc
		item := PrecompileCallItem{
			BlockNumber:  hit.BlockNum,
			BlockHash:    hexHash(types.CanonicalJavaBlockHash(blk)),
			TxIndex:      hit.TxIndex,
			TxHash:       hexHash(types.CanonicalJavaTransactionHash(tx)),
			TxNum:        hit.TxNum,
			Target:       "0x" + next.target.Address(common.AddressPrefixMainnet).Hex(),
			Discriminant: fmt.Sprintf("0x%x", disc),
			AnySuccess:   hit.Role&rawdb.CallTraceRolePrecompileOk != 0,
			AnyFailure:   hit.Role&rawdb.CallTraceRolePrecompileFail != 0,
			Committed:    hit.Role&rawdb.CallTraceRolePrecompileCommit != 0,
		}
		if needHydrate {
			if !haveFrames || frameTx != hit.TxNum {
				frames, err = traceAPI.traceSingleTxFlat(ctx, blk, int(hit.TxIndex), true)
				if err != nil {
					return nil, err
				}
				frameTx, haveFrames = hit.TxNum, true
			}
			var matchedFrames []tracers.FlatCallFrame
			for _, f := range frames {
				toID, ok := accountIDFromHexAddress(f.Action.To)
				if !ok || toID != next.target {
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
	}

	res := &PrecompileCallsResult{
		Items: items,
		Coverage: PrecompileCallsCoverage{
			FromBlock: cov.FromBlock,
			ToBlock:   cov.ToBlock,
		},
	}
	if len(items) > limit {
		res.Items = items[:limit]
		last := items[limit-1]
		res.NextCursor = hexUint64(last.TxNum) + ":" + last.Discriminant
	}
	return res, nil
}
