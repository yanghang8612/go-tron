package vm

import (
	tcommon "github.com/tronprotocol/go-tron/common"
)

// CallTraceEventKind identifies a lightweight TVM execution boundary emitted to
// TVMConfig.CallTraceHook. Leaving CallTraceHook nil adds a single nil-pointer
// check per call/create/selfdestruct/native-op and keeps the interpreter on its
// untraced fast loop.
type CallTraceEventKind uint8

const (
	CallTraceFrameEnter CallTraceEventKind = iota + 1
	CallTraceFrameExit
	CallTraceSelfDestruct
	CallTraceNativeOp
)

// CallTraceEvent is a value-type notification passed to TVMConfig.CallTraceHook
// without heap allocation.
type CallTraceEvent struct {
	Kind         CallTraceEventKind
	Op           OpCode
	Depth        int
	From         tcommon.Address
	To           tcommon.Address
	IsCreate     bool
	IsPrecompile bool
	Failed       bool
}

// Forward canonical precompile helpers from common so vm callers keep a single
// source of truth without creating import cycles with core/state/snapshots.
func KnownPrecompileDiscriminants() []uint64                  { return tcommon.KnownPrecompileDiscriminants() }
func PrecompileAccountID(disc uint64) tcommon.AccountID       { return tcommon.PrecompileAccountID(disc) }
func PrecompileBitIndex(disc uint64) (uint, bool)             { return tcommon.PrecompileBitIndex(disc) }
func IsKnownPrecompileAccountID(id tcommon.AccountID) (uint64, bool) { return tcommon.IsKnownPrecompileAccountID(id) }
func IsKnownPrecompileAddress(addr tcommon.Address) (uint64, bool)   { return tcommon.IsKnownPrecompileAddress(addr) }
func PrecompileBitMaskFromAccountID(id tcommon.AccountID) uint64     { return tcommon.PrecompileBitMaskFromAccountID(id) }
func PrecompileBitMask(addr tcommon.Address) uint64                  { return tcommon.PrecompileBitMask(addr) }
