package calltrace

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/vm"
)

func TestR2Batch1PrecompileFailureBeforeExecution(t *testing.T) {
	var tc TxCollector
	target := testAddr(1)
	ev := vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.CALL, From: testAddr(90), To: target, IsPrecompile: true}
	tc.HandleVMCallTrace(ev)
	ev.Kind, ev.Failed = vm.CallTraceFrameExit, true
	tc.HandleVMCallTrace(ev)
	var bc BlockCollector
	bc.Reset(9, 1)
	bc.FlushTx(0, false, &tc)
	record := bc.BuildRecord()
	if bit := vm.PrecompileBitMask(target); bit == 0 || record.PrecompilePresenceMask != bit {
		t.Fatal("missing precompile mask")
	}
	want := rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileFail
	for _, e := range record.Entries {
		if e.Addr == target.AccountID() && e.Role&want == want && e.Role&rawdb.CallTraceRolePrecompileCommit == 0 {
			return
		}
	}
	t.Fatal("missing failed precompile role")
}
