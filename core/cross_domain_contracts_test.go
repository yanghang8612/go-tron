package core

import (
	"testing"

	"github.com/tronprotocol/go-tron/internal/jsonrpc"
)

// Compile-time cross-domain contract checks verifying *TronBackend satisfies
// all optional JSON-RPC interfaces added across fix-jsonrpc and fix-tronapi-backend.
var (
	_ jsonrpc.Backend                = (*TronBackend)(nil)
	_ jsonrpc.CallContextBackend     = (*TronBackend)(nil)
	_ jsonrpc.TraceCallMultiBackend  = (*TronBackend)(nil)
	_ jsonrpc.TraceResolvedTxBackend = (*TronBackend)(nil)
	_ jsonrpc.LogsContextBackend     = (*TronBackend)(nil)
	_ jsonrpc.BatchContextBackend    = (*TronBackend)(nil)
)

func TestTronBackendSatisfiesJSONRPCOptionalInterfaces(t *testing.T) {
	var b jsonrpc.Backend = (*TronBackend)(nil)
	if _, ok := b.(jsonrpc.CallContextBackend); !ok {
		t.Fatal("*TronBackend does not implement jsonrpc.CallContextBackend")
	}
	if _, ok := b.(jsonrpc.TraceCallMultiBackend); !ok {
		t.Fatal("*TronBackend does not implement jsonrpc.TraceCallMultiBackend")
	}
	if _, ok := b.(jsonrpc.TraceResolvedTxBackend); !ok {
		t.Fatal("*TronBackend does not implement jsonrpc.TraceResolvedTxBackend")
	}
	if _, ok := b.(jsonrpc.LogsContextBackend); !ok {
		t.Fatal("*TronBackend does not implement jsonrpc.LogsContextBackend")
	}
	if _, ok := b.(jsonrpc.BatchContextBackend); !ok {
		t.Fatal("*TronBackend does not implement jsonrpc.BatchContextBackend")
	}
}
