package freezer

import "os"

// SetFreezerMetaFaultHookForTest installs freezerMetaFaultHook for external
// end-to-end tests in package freezer_test and returns a restore closure.
// Compiled only during `go test`.
func SetFreezerMetaFaultHookForTest(hook func(stage, metaPath, tmpPath string, tmpFile *os.File) error) func() {
	prev := freezerMetaFaultHook
	freezerMetaFaultHook = hook
	return func() {
		freezerMetaFaultHook = prev
	}
}

// TableMetaStateForTest exposes cached metadata offset and dirty flags for
// external end-to-end tests in package freezer_test.
func (f *Freezer) TableMetaStateForTest(table string) (flushOffset int64, dirty, renamedDirty bool) {
	tbl := f.tables[table]
	if tbl == nil {
		return 0, false, false
	}
	tbl.lock.RLock()
	defer tbl.lock.RUnlock()
	if tbl.metadata == nil {
		return 0, false, false
	}
	return tbl.metadata.flushOffset, tbl.metadata.flushOffsetDirty, tbl.metadata.flushOffsetRenamedDirty
}
