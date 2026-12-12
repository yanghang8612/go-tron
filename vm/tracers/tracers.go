// Package tracers provides the standard TVM execution tracers (the EIP-3155
// struct logger and the call tracer) that back the debug_trace* JSON-RPC
// namespace. They consume the vm.Tracer hook stream and render a
// JSON-serialisable result. Mirrors go-ethereum's eth/tracers, adapted to TVM
// energy semantics (energy fills geth's "gas" slots).
package tracers

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/tronprotocol/go-tron/vm"
)

// Tracer is a vm.Tracer that can render its accumulated trace as a
// JSON-serialisable value for a debug_trace* response.
type Tracer interface {
	vm.Tracer
	GetResult() (interface{}, error)
}

// OverrideAccount mirrors go-ethereum/Erigon's ethapi.OverrideAccount for
// debug_traceCall stateOverrides.
type OverrideAccount struct {
	Balance   *string           `json:"balance,omitempty"`
	Code      *string           `json:"code,omitempty"`
	State     map[string]string `json:"state,omitempty"`
	StateDiff map[string]string `json:"stateDiff,omitempty"`
}

// BlockOverrides mirrors go-ethereum/Erigon's ethapi.BlockOverrides for
// debug_traceCall blockOverrides. Both Geth-style ("coinbase", "baseFee",
// "random") and execution-apis ("feeRecipient", "baseFeePerGas", "prevRandao")
// field aliases are accepted.
type BlockOverrides struct {
	Number        *string           `json:"number,omitempty"`
	Difficulty    *string           `json:"difficulty,omitempty"`
	Time          *string           `json:"time,omitempty"`
	GasLimit      *string           `json:"gasLimit,omitempty"`
	Coinbase      *string           `json:"coinbase,omitempty"`
	FeeRecipient  *string           `json:"feeRecipient,omitempty"`
	Random        *string           `json:"random,omitempty"`
	PrevRandao    *string           `json:"prevRandao,omitempty"`
	BaseFee       *string           `json:"baseFee,omitempty"`
	BaseFeePerGas *string           `json:"baseFeePerGas,omitempty"`
	BlockHashes   map[string]string `json:"blockHashes,omitempty"`
}

// TraceConfig is the geth debug_trace* configuration object: the named-tracer
// selector and its config, plus the struct-log toggles (consumed when no named
// tracer is selected). Matches go-ethereum's TraceConfig JSON shape so existing
// debug tooling interoperates.
type TraceConfig struct {
	Tracer         *string                    `json:"tracer,omitempty"`
	TracerConfig   json.RawMessage            `json:"tracerConfig,omitempty"`
	Timeout        *string                    `json:"timeout,omitempty"`
	Reexec         *uint64                    `json:"reexec,omitempty"`
	StateOverrides map[string]OverrideAccount `json:"stateOverrides,omitempty"`
	BlockOverrides *BlockOverrides            `json:"blockOverrides,omitempty"`

	// Struct-logger toggles (used only by the default tracer).
	DisableStack     bool `json:"disableStack"`
	DisableMemory    bool `json:"disableMemory"`
	DisableStorage   bool `json:"disableStorage"`
	EnableReturnData bool `json:"enableReturnData"`
	Limit            int  `json:"limit"`
}

// ParseTimeout parses cfg.Timeout (a Go duration string such as "5s" or
// "250ms"). A nil or empty Timeout returns (0, nil). Non-positive or malformed
// durations return an error.
func ParseTimeout(cfg *TraceConfig) (time.Duration, error) {
	if cfg == nil || cfg.Timeout == nil || *cfg.Timeout == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(*cfg.Timeout)
	if err != nil {
		return 0, fmt.Errorf("invalid trace timeout %q: %w", *cfg.Timeout, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("invalid trace timeout %q: must be positive", *cfg.Timeout)
	}
	return d, nil
}

// New builds the tracer named by cfg.Tracer: the default struct logger when the
// name is empty/absent, "callTracer" for the call tree, otherwise an error. A
// nil cfg yields the default struct logger with default toggles.
func New(cfg *TraceConfig) (Tracer, error) {
	if cfg == nil || cfg.Tracer == nil || *cfg.Tracer == "" {
		logCfg := LogConfig{}
		if cfg != nil {
			logCfg = LogConfig{
				DisableStack:     cfg.DisableStack,
				DisableMemory:    cfg.DisableMemory,
				DisableStorage:   cfg.DisableStorage,
				EnableReturnData: cfg.EnableReturnData,
				Limit:            cfg.Limit,
			}
		}
		return NewStructLogger(logCfg), nil
	}
	switch *cfg.Tracer {
	case "callTracer":
		return newCallTracerWithConfig(cfg.TracerConfig)
	case "flatCallTracer":
		return newFlatCallTracerWithConfig(cfg.TracerConfig)
	case "4byteTracer":
		return newFourByteTracer(), nil
	case "prestateTracer":
		return newPrestateTracerWithConfig(cfg.TracerConfig)
	default:
		return nil, fmt.Errorf("unknown tracer %q", *cfg.Tracer)
	}
}
