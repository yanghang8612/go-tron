package jsonrpc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/tronprotocol/go-tron/common"
)

// maxFilterTopics is the maximum number of indexed topic positions in EVM/TVM logs.
const maxFilterTopics = 4

// logFilterArgs is the eth log filter object. Address and Topics are kept raw
// because each is polymorphic: address is string|[]string and topics is an
// array of null|string|[]string.
type logFilterArgs struct {
	FromBlock string          `json:"fromBlock"`
	ToBlock   string          `json:"toBlock"`
	BlockHash *string         `json:"blockHash"`
	Address   json.RawMessage `json:"address"`
	Topics    json.RawMessage `json:"topics"`
}

// MaxLogBlockRange is the default block-number difference for log scans.
const MaxLogBlockRange = 5000

// DefaultMaxSubTopics is the default maximum OR-topic alternatives per topic position.
const DefaultMaxSubTopics = 1000

// LogQueryLimits configures JSON-RPC eth_getLogs / filter / subscription limits.
// Zero fields inherit MaxLogBlockRange, DefaultMaxSubTopics, and MaxFilterAddresses.
type LogQueryLimits struct {
	MaxBlockRange uint64
	MaxSubTopics  int
	MaxAddresses  int
}

// DefaultLogQueryLimits returns the default log query limits.
func DefaultLogQueryLimits() LogQueryLimits {
	return LogQueryLimits{
		MaxBlockRange: MaxLogBlockRange,
		MaxSubTopics:  DefaultMaxSubTopics,
		MaxAddresses:  MaxFilterAddresses,
	}
}

func (l LogQueryLimits) normalized() LogQueryLimits {
	if l.MaxBlockRange == 0 {
		l.MaxBlockRange = MaxLogBlockRange
	}
	if l.MaxSubTopics <= 0 {
		l.MaxSubTopics = DefaultMaxSubTopics
	}
	if l.MaxAddresses <= 0 {
		l.MaxAddresses = MaxFilterAddresses
	}
	return l
}

// parseLogFilterJSON parses an eth filter object into the shared LogFilter
// shape used by eth_getLogs, eth_newFilter, and log subscriptions. When
// resolveLatest is nil, "latest"/"pending" tags leave the corresponding bound
// open (nil) so subscription filters do not bind a backend head at creation time.
func parseLogFilterJSON(raw json.RawMessage, resolveLatest func() uint64) (LogFilter, error) {
	return parseLogFilterJSONWithLimits(raw, resolveLatest, DefaultLogQueryLimits())
}

func parseLogFilterJSONWithLimits(raw json.RawMessage, resolveLatest func() uint64, limits LogQueryLimits) (LogFilter, error) {
	var obj logFilterArgs
	if err := json.Unmarshal(raw, &obj); err != nil {
		return LogFilter{}, fmt.Errorf("invalid filter: %w", err)
	}
	return logFilterFromArgsWithLimits(obj, resolveLatest, nil, limits)
}

func logFilterFromArgs(obj logFilterArgs, resolveLatest, resolveFinalized func() uint64) (LogFilter, error) {
	return logFilterFromArgsWithLimits(obj, resolveLatest, resolveFinalized, DefaultLogQueryLimits())
}

func logFilterFromArgsWithLimits(obj logFilterArgs, resolveLatest, resolveFinalized func() uint64, limits LogQueryLimits) (LogFilter, error) {
	limits = limits.normalized()
	if resolveFinalized == nil &&
		(strings.EqualFold(obj.FromBlock, "finalized") || strings.EqualFold(obj.ToBlock, "finalized")) {
		return LogFilter{}, &invalidParamsError{message: "invalid block range"}
	}
	parseRangeBound := func(tag string) (*uint64, error) {
		height, kind, err := parseBlockTag(tag)
		if err != nil {
			return nil, err
		}
		switch kind {
		case blockTagFinalized:
			if resolveFinalized == nil {
				return nil, &invalidParamsError{message: "invalid block range"}
			}
			n := resolveFinalized()
			return &n, nil
		case blockTagLatest:
			if resolveLatest == nil {
				return nil, nil
			}
			n := resolveLatest()
			return &n, nil
		default:
			return &height, nil
		}
	}

	filter := LogFilter{}
	if obj.BlockHash != nil {
		h, err := parseHash32Param(*obj.BlockHash, "blockHash")
		if err != nil {
			return filter, err
		}
		filter.BlockHash = &h
	} else {
		if obj.FromBlock != "" {
			n, err := parseRangeBound(obj.FromBlock)
			if err != nil {
				return filter, &invalidParamsError{message: fmt.Sprintf("invalid fromBlock: %v", err)}
			}
			filter.FromBlock = n
		}
		if obj.ToBlock != "" {
			n, err := parseRangeBound(obj.ToBlock)
			if err != nil {
				return filter, &invalidParamsError{message: fmt.Sprintf("invalid toBlock: %v", err)}
			}
			filter.ToBlock = n
		}
	}

	if trimmedAddr := bytes.TrimSpace(obj.Address); len(trimmedAddr) > 0 && !bytes.Equal(trimmedAddr, []byte("null")) {
		addresses, err := parseFilterAddressesWithLimit(trimmedAddr, limits.MaxAddresses)
		if err != nil {
			return filter, err
		}
		filter.Addresses = addresses
	}

	if trimmedTopics := bytes.TrimSpace(obj.Topics); len(trimmedTopics) > 0 && !bytes.Equal(trimmedTopics, []byte("null")) {
		var rawTopics []json.RawMessage
		if err := json.Unmarshal(trimmedTopics, &rawTopics); err != nil {
			return filter, &invalidParamsError{message: "invalid topics"}
		}
		if len(rawTopics) > maxFilterTopics {
			return filter, &invalidParamsError{message: fmt.Sprintf("exceed max topic slots: %d", maxFilterTopics)}
		}
		filter.Topics = make([][]common.Hash, len(rawTopics))
		for i, rt := range rawTopics {
			trimmed := bytes.TrimSpace(rt)
			if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
				continue
			}
			switch trimmed[0] {
			case '"':
				var single string
				if err := json.Unmarshal(trimmed, &single); err != nil {
					return filter, &invalidParamsError{message: fmt.Sprintf("invalid topic at index %d", i)}
				}
				h, err := parseTopicParam(single, fmt.Sprintf("topic at index %d", i))
				if err != nil {
					return filter, err
				}
				filter.Topics[i] = []common.Hash{h}
			case '[':
				var rawMulti []json.RawMessage
				if err := json.Unmarshal(trimmed, &rawMulti); err != nil {
					return filter, &invalidParamsError{message: fmt.Sprintf("invalid topic at index %d", i)}
				}
				if len(rawMulti) > limits.MaxSubTopics {
					return filter, &invalidParamsError{message: fmt.Sprintf("exceed max topics: %d", limits.MaxSubTopics)}
				}
				hashes := make([]common.Hash, 0, len(rawMulti))
				for _, elem := range rawMulti {
					elemTrim := bytes.TrimSpace(elem)
					var s string
					if len(elemTrim) == 0 || elemTrim[0] != '"' || json.Unmarshal(elemTrim, &s) != nil {
						return filter, &invalidParamsError{message: fmt.Sprintf("invalid topic at index %d", i)}
					}
					h, err := parseTopicParam(s, fmt.Sprintf("topic at index %d", i))
					if err != nil {
						return filter, err
					}
					hashes = append(hashes, h)
				}
				filter.Topics[i] = hashes
			default:
				return filter, &invalidParamsError{message: fmt.Sprintf("invalid topic at index %d", i)}
			}
		}
	}

	return filter, nil
}

func rpcLogFilter(obj logFilterArgs, head uint64, resolveFinalized func() uint64) (LogFilter, error) {
	return rpcLogFilterWithLimits(obj, head, resolveFinalized, DefaultLogQueryLimits())
}

func rpcLogFilterWithLimits(obj logFilterArgs, head uint64, resolveFinalized func() uint64, limits LogQueryLimits) (LogFilter, error) {
	if obj.BlockHash != nil && (obj.FromBlock != "" || obj.ToBlock != "") {
		return LogFilter{}, &invalidParamsError{message: "cannot specify both BlockHash and FromBlock/ToBlock, choose one or the other"}
	}
	if strings.EqualFold(obj.FromBlock, "latest") {
		obj.FromBlock = "latest"
	}
	if strings.EqualFold(obj.ToBlock, "latest") {
		// An open end follows the head when a stored filter is queried.
		obj.ToBlock = ""
	}
	filter, err := logFilterFromArgsWithLimits(obj, func() uint64 { return head }, resolveFinalized, limits)
	if err != nil || filter.BlockHash != nil {
		return filter, err
	}
	if filter.FromBlock == nil {
		from := head
		if filter.ToBlock != nil {
			from = min(from, *filter.ToBlock)
		}
		filter.FromBlock = &from
	}
	if filter.ToBlock != nil && *filter.FromBlock > *filter.ToBlock {
		return LogFilter{}, &invalidParamsError{message: "please verify: fromBlock <= toBlock"}
	}
	return filter, nil
}

func validateLogBlockRange(filter LogFilter, head uint64) error {
	return validateLogBlockRangeWithLimit(filter, head, MaxLogBlockRange)
}

func validateLogBlockRangeWithLimit(filter LogFilter, head uint64, maxRange uint64) error {
	if maxRange == 0 {
		maxRange = MaxLogBlockRange
	}
	if filter.BlockHash != nil || filter.FromBlock == nil {
		return nil
	}
	to := head
	if filter.ToBlock != nil {
		to = min(to, *filter.ToBlock)
	}
	if to > *filter.FromBlock && to-*filter.FromBlock > maxRange {
		return &invalidParamsError{message: fmt.Sprintf("exceed max block range: %d", maxRange)}
	}
	return nil
}

// parseLogFilterObject parses a websocket eth_subscribe log filter. It is kept
// as a small wrapper for the subscription code path.
func parseLogFilterObject(raw json.RawMessage) (LogFilter, error) {
	return parseLogFilterJSON(raw, nil)
}

func parseLogFilterObjectWithLimits(raw json.RawMessage, limits LogQueryLimits) (LogFilter, error) {
	return parseLogFilterJSONWithLimits(raw, nil, limits)
}
