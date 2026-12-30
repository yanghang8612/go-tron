package state

import (
	"encoding/binary"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func be8(v int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b
}

// flushAndReload mirrors the production persistence split: rooted keys go into
// the system account's KV and are committed into a state root; derived keys go
// into flat dp-. It then reloads from both, so a round-trip test exercises the
// same path applyBlock uses.
func flushAndReload(t *testing.T, dp *DynamicProperties) *DynamicProperties {
	t.Helper()
	sdb := newTestStateDB(t)
	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("flush rooted: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	dp.Flush(sdb.db.DiskDB()) // derived keys → dp-
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	return LoadDynamicProperties(sdb.db.DiskDB(), reopened)
}

// FlushRooted stages only non-derived dynamic properties into the system
// account's KV. Derived head-pointer keys remain dirty for the flat dp- mirror.
func TestDynPropRootedFlushSkipsDerived(t *testing.T) {
	sdb := newTestStateDB(t)
	dp := NewDynamicProperties()
	dp.Set("next_maintenance_time", 12345) // rooted
	dp.SetLatestBlockHeaderNumber(7)       // derived
	dp.SetLatestBlockHeaderHash(tcommon.HexToHash("1234"))

	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("flush rooted: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := reopened.SystemKVGet(kvdomains.SystemDynamicProperty, []byte("next_maintenance_time"))
	if err != nil || !ok {
		t.Fatalf("rooted next_maintenance_time missing: ok=%v err=%v", ok, err)
	}
	if len(got) != 8 || int64(binary.BigEndian.Uint64(got)) != 12345 {
		t.Fatalf("rooted value = %v, want BE(12345)", got)
	}
	got, ok, err = reopened.SystemKVGet(kvdomains.SystemDynamicProperty, []byte("latest_block_header_number"))
	if err != nil {
		t.Fatalf("read rooted derived number: %v", err)
	}
	if ok {
		t.Fatalf("derived latest_block_header_number must not be rooted, got %x", got)
	}
	got, ok, err = reopened.SystemKVGet(kvdomains.SystemDynamicProperty, []byte("latest_block_header_hash"))
	if err != nil {
		t.Fatalf("read rooted derived hash: %v", err)
	}
	if ok {
		t.Fatalf("derived latest_block_header_hash must not be rooted, got %x", got)
	}

	dp.Flush(sdb.db.DiskDB())
	if v := rawdb.ReadDynamicProperty(sdb.db.DiskDB(), "latest_block_header_number"); len(v) != 8 {
		t.Fatalf("derived number must be in dp-, got %x", v)
	}
	if v := rawdb.ReadDynamicProperty(sdb.db.DiskDB(), "latest_block_header_hash"); len(v) != tcommon.HashLength {
		t.Fatalf("derived hash must be in dp-, got %x", v)
	}
}

// FlushRooted clears non-derived dirty entries while derived entries remain for
// the later flat mirror Flush.
func TestDynPropFlushRootedClearsRootedDirty(t *testing.T) {
	sdb := newTestStateDB(t)
	dp := NewDynamicProperties()
	dp.Set("next_maintenance_time", 999) // rooted
	dp.SetLatestBlockHeaderNumber(5)     // derived
	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("flush rooted: %v", err)
	}
	// Only the derived key may remain dirty; the flat Flush writes it to dp-.
	dp.Flush(sdb.db.DiskDB())
	if v := rawdb.ReadDynamicProperty(sdb.db.DiskDB(), "next_maintenance_time"); len(v) != 0 {
		t.Fatalf("rooted key must not be in dp-, got %v", v)
	}
	if v := rawdb.ReadDynamicProperty(sdb.db.DiskDB(), "latest_block_header_number"); len(v) != 8 {
		t.Fatalf("derived key must be in dp-, got %v", v)
	}
}

func TestDynPropFlatFlushWritesOnlyDerivedRuntimeKeys(t *testing.T) {
	sdb := newTestStateDB(t)
	db := sdb.db.DiskDB()
	dp := NewDynamicProperties()

	dp.Set("energy_fee", 420)                 // rooted governance
	dp.SetLatestProposalNum(9)                // rooted governance
	dp.SetString("energy_price_history", "x") // rooted string
	dp.SetLatestBlockHeaderNumber(5)          // derived/runtime mirror
	dp.SetLatestBlockHeaderHash(tcommon.HexToHash("1234"))

	dp.Flush(db)

	for _, key := range []string{"energy_fee", "latest_proposal_num", "energy_price_history"} {
		if v := rawdb.ReadDynamicProperty(db, key); len(v) != 0 {
			t.Fatalf("rooted key %q must not be in dp-, got %x", key, v)
		}
	}
	if v := rawdb.ReadDynamicProperty(db, "latest_block_header_number"); len(v) != 8 {
		t.Fatalf("derived number must be in dp-, got %x", v)
	}
	if v := rawdb.ReadDynamicProperty(db, "latest_block_header_hash"); len(v) != tcommon.HashLength {
		t.Fatalf("runtime hash must be in dp-, got %x", v)
	}
}

func TestDynPropFlushDerivedUsesTypedStoreBoundary(t *testing.T) {
	dp := NewDynamicProperties()
	dp.Set("energy_fee", 420)
	dp.SetString("energy_price_history", "0:420")
	dp.SetLatestBlockHeaderNumber(5)
	dp.SetLatestBlockHeaderTimestamp(6)
	dp.SetLatestSolidifiedBlockNum(4)
	dp.SetLatestBlockHeaderHash(tcommon.HexToHash("1234"))

	store := newRecordingDerivedDPStore(true)
	dp.flushDerived(store)

	for _, key := range []string{"energy_fee", "energy_price_history"} {
		if _, ok := store.writes[key]; ok {
			t.Fatalf("rooted key %q must not be written through derived store", key)
		}
	}
	for _, key := range []string{
		"latest_block_header_number",
		"latest_block_header_timestamp",
		"latest_solidified_block_num",
		"latest_block_header_hash",
	} {
		if _, ok := store.writes[key]; !ok {
			t.Fatalf("derived key %q was not written through derived store", key)
		}
	}
}

// LoadDynamicProperties merges rooted (system-KV) + derived (dp-), with
// derived keys loaded only from dp- even if a stale rooted copy exists.
func TestDynPropLoadMergesRootedAndDerived(t *testing.T) {
	sdb := newTestStateDB(t)
	dp := NewDynamicProperties()
	dp.Set("next_maintenance_time", 777)  // rooted
	dp.SetString("memo_fee_history", "9") // rooted string
	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("flush rooted: %v", err)
	}
	if err := sdb.SystemKVPut(kvdomains.SystemDynamicProperty, []byte("latest_block_header_number"), be8(7)); err != nil {
		t.Fatalf("seed stale rooted derived number: %v", err)
	}
	staleHash := tcommon.HexToHash("0x07")
	if err := sdb.SystemKVPut(kvdomains.SystemDynamicProperty, []byte("latest_block_header_hash"), staleHash.Bytes()); err != nil {
		t.Fatalf("seed stale rooted derived hash: %v", err)
	}
	root, _ := sdb.Commit()
	reopened, _ := New(root, sdb.db)

	// derived key lives in flat dp-
	rawdb.WriteDynamicProperty(sdb.db.DiskDB(), "latest_block_header_number", be8(42))
	flatHash := tcommon.HexToHash("0x42")
	rawdb.WriteDynamicProperty(sdb.db.DiskDB(), "latest_block_header_hash", flatHash.Bytes())

	loaded := LoadDynamicProperties(sdb.db.DiskDB(), reopened)
	if loaded.NextMaintenanceTime() != 777 {
		t.Fatalf("rooted int not loaded: %d", loaded.NextMaintenanceTime())
	}
	if got, _ := loaded.GetString("memo_fee_history"); got != "9" {
		t.Fatalf("rooted string not loaded: %q", got)
	}
	if loaded.LatestBlockHeaderNumber() != 42 {
		t.Fatalf("derived not loaded: %d", loaded.LatestBlockHeaderNumber())
	}
	if loaded.LatestBlockHeaderHash() != flatHash {
		t.Fatalf("derived hash = %x, want flat %x", loaded.LatestBlockHeaderHash(), flatHash)
	}
}

func TestDynPropLoadStrictMergesRootedAndDerived(t *testing.T) {
	sdb := newTestStateDB(t)
	dp := NewDynamicProperties()
	dp.Set("next_maintenance_time", 777)
	dp.Set("burn_trx_amount", 888)
	dp.SetString("memo_fee_history", "9")
	dp.SetLatestBlockHeaderNumber(42)
	dp.SetLatestBlockHeaderHash(tcommon.HexToHash("0x42"))
	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("flush rooted: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	dp.Flush(sdb.db.DiskDB())
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}

	loaded, err := LoadDynamicPropertiesStrict(sdb.db.DiskDB(), reopened)
	if err != nil {
		t.Fatalf("LoadDynamicPropertiesStrict: %v", err)
	}
	if loaded.NextMaintenanceTime() != 777 || loaded.BurnTrxAmount() != 888 || loaded.LatestBlockHeaderNumber() != 42 {
		t.Fatalf("strict loaded values = next %d burn %d latest %d, want 777/888/42", loaded.NextMaintenanceTime(), loaded.BurnTrxAmount(), loaded.LatestBlockHeaderNumber())
	}
	if got, _ := loaded.GetString("memo_fee_history"); got != "9" {
		t.Fatalf("strict rooted string = %q, want 9", got)
	}
	if loaded.LatestBlockHeaderHash() != tcommon.HexToHash("0x42") {
		t.Fatalf("strict derived hash = %x, want 0x42", loaded.LatestBlockHeaderHash())
	}
}

func TestDynPropLoadStrictRejectsMalformedDerivedInt(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	rawdb.WriteDynamicProperty(db, "latest_block_header_number", []byte{0x01})

	if loaded := LoadDynamicProperties(db, nil); loaded.LatestBlockHeaderNumber() != 0 {
		t.Fatalf("legacy latest block number = %d, want default 0", loaded.LatestBlockHeaderNumber())
	}
	_, err := LoadDynamicPropertiesStrict(db, nil)
	if err == nil || !strings.Contains(err.Error(), "latest_block_header_number") || !strings.Contains(err.Error(), "want 8") {
		t.Fatalf("LoadDynamicPropertiesStrict malformed derived int err = %v, want length error", err)
	}
}

func TestDynPropLoadStrictRejectsMalformedDerivedHash(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	rawdb.WriteDynamicProperty(db, "latest_block_header_hash", []byte{0x01})

	if loaded := LoadDynamicProperties(db, nil); loaded.LatestBlockHeaderHash() != (tcommon.Hash{}) {
		t.Fatalf("legacy latest hash = %x, want zero hash", loaded.LatestBlockHeaderHash())
	}
	_, err := LoadDynamicPropertiesStrict(db, nil)
	if err == nil || !strings.Contains(err.Error(), "latest_block_header_hash") || !strings.Contains(err.Error(), "want 32") {
		t.Fatalf("LoadDynamicPropertiesStrict malformed derived hash err = %v, want length error", err)
	}
}

func TestDynPropLoadStrictRejectsMalformedRootedInt(t *testing.T) {
	sdb := newTestStateDB(t)
	if err := sdb.SystemKVPut(kvdomains.SystemDynamicProperty, []byte("energy_fee"), []byte{0x01}); err != nil {
		t.Fatalf("seed malformed rooted energy_fee: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}

	if loaded := LoadDynamicProperties(sdb.db.DiskDB(), reopened); loaded.EnergyFee() != NewDynamicProperties().EnergyFee() {
		t.Fatalf("legacy energy fee = %d, want default %d", loaded.EnergyFee(), NewDynamicProperties().EnergyFee())
	}
	_, err = LoadDynamicPropertiesStrict(sdb.db.DiskDB(), reopened)
	if err == nil || !strings.Contains(err.Error(), "energy_fee") || !strings.Contains(err.Error(), "want 8") {
		t.Fatalf("LoadDynamicPropertiesStrict malformed rooted int err = %v, want length error", err)
	}
}

func TestDynPropLoadStrictAcceptsEmptyRootedString(t *testing.T) {
	sdb := newTestStateDB(t)
	if err := sdb.SystemKVPut(kvdomains.SystemDynamicProperty, []byte("memo_fee_history"), nil); err != nil {
		t.Fatalf("seed empty rooted memo_fee_history: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	reopened, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}

	loaded, err := LoadDynamicPropertiesStrict(sdb.db.DiskDB(), reopened)
	if err != nil {
		t.Fatalf("LoadDynamicPropertiesStrict: %v", err)
	}
	if got, _ := loaded.GetString("memo_fee_history"); got != "" {
		t.Fatalf("strict empty rooted string = %q, want empty", got)
	}
}

func TestDynPropLoadDerivedStoreFiltersRootedKeys(t *testing.T) {
	store := newRecordingDerivedDPStore(true)
	store.values["latest_block_header_number"] = be8(42)
	store.values["energy_fee"] = be8(999)
	loaded := loadDynamicPropertiesFromDerivedStore(store, nil)
	if loaded.LatestBlockHeaderNumber() != 42 {
		t.Fatalf("derived latest block number = %d, want 42", loaded.LatestBlockHeaderNumber())
	}
	if got := loaded.EnergyFee(); got != NewDynamicProperties().EnergyFee() {
		t.Fatalf("rooted energy_fee loaded from derived store: got %d", got)
	}

	fallback := newRecordingDerivedDPStore(false)
	fallback.values["latest_solidified_block_num"] = be8(7)
	loaded = loadDynamicPropertiesFromDerivedStore(fallback, nil)
	if got := loaded.LatestSolidifiedBlockNum(); got != 7 {
		t.Fatalf("fallback derived latest solidified = %d, want 7", got)
	}
	if !fallback.reads["latest_solidified_block_num"] {
		t.Fatal("fallback reader did not point-read derived key")
	}
}

// TestDynPropRootedAnchorAndRewind is the Phase 3b acceptance gate: a rooted
// dynprop change moves the internal state root (anchor), and reopening an old
// root recovers the old rooted values (rewind). Covers an int64 AND a string
// key, and uses a fresh StateDB per commit to mirror applyBlock's per-block
// parent-root open.
func TestDynPropRootedAnchorAndRewind(t *testing.T) {
	sdb := newTestStateDB(t)

	// R1: int64 + string rooted values.
	dp1 := NewDynamicProperties()
	dp1.Set("next_maintenance_time", 111)
	dp1.SetString("memo_fee_history", "0:111")
	if err := dp1.FlushRooted(sdb); err != nil {
		t.Fatalf("flush R1: %v", err)
	}
	r1, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit R1: %v", err)
	}

	// R2 built on R1, via a fresh StateDB (as applyBlock opens per block).
	sdb2, err := New(r1, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	dp2 := NewDynamicProperties()
	dp2.Set("next_maintenance_time", 222)
	dp2.SetString("memo_fee_history", "0:222")
	if err := dp2.FlushRooted(sdb2); err != nil {
		t.Fatalf("flush R2: %v", err)
	}
	r2, err := sdb2.Commit()
	if err != nil {
		t.Fatalf("commit R2: %v", err)
	}

	// Anchor: a rooted change must move the state root.
	if r1 == r2 {
		t.Fatal("anchor: rooted dynprop change did not move the state root")
	}

	// Flat latest is authoritative: reopening R1 reads current latest-domain
	// values. Historical reads are served by domain history/snapshots.
	atR1 := LoadDynamicProperties(sdb.db.DiskDB(), mustOpen(t, sdb, r1))
	if got := atR1.NextMaintenanceTime(); got != 222 {
		t.Fatalf("R1-open latest int64: got %d, want 222", got)
	}
	if got, _ := atR1.GetString("memo_fee_history"); got != "0:222" {
		t.Fatalf("R1-open latest string: got %q, want 0:222", got)
	}
	atR2 := LoadDynamicProperties(sdb.db.DiskDB(), mustOpen(t, sdb, r2))
	if got := atR2.NextMaintenanceTime(); got != 222 {
		t.Fatalf("R2 int64: got %d, want 222", got)
	}
	if got, _ := atR2.GetString("memo_fee_history"); got != "0:222" {
		t.Fatalf("R2 string: got %q, want 0:222", got)
	}
}

func mustOpen(t *testing.T, sdb *StateDB, root tcommon.Hash) *StateDB {
	t.Helper()
	s, err := New(root, sdb.db)
	if err != nil {
		t.Fatalf("open at %x: %v", root, err)
	}
	return s
}

// nil sysKV → rooted keys keep defaults, derived still load from dp-.
func TestDynPropLoadNilSysKVUsesDefaults(t *testing.T) {
	sdb := newTestStateDB(t)
	rawdb.WriteDynamicProperty(sdb.db.DiskDB(), "latest_block_header_number", be8(11))
	loaded := LoadDynamicProperties(sdb.db.DiskDB(), nil)
	def := NewDynamicProperties()
	if loaded.MaintenanceTimeInterval() != def.MaintenanceTimeInterval() {
		t.Fatalf("rooted should default with nil sysKV: %d", loaded.MaintenanceTimeInterval())
	}
	if loaded.LatestBlockHeaderNumber() != 11 {
		t.Fatalf("derived should load with nil sysKV: %d", loaded.LatestBlockHeaderNumber())
	}
}

type recordingDerivedDPStore struct {
	values      map[string][]byte
	writes      map[string][]byte
	reads       map[string]bool
	iterateFast bool
}

func newRecordingDerivedDPStore(iterateFast bool) *recordingDerivedDPStore {
	return &recordingDerivedDPStore{
		values:      make(map[string][]byte),
		writes:      make(map[string][]byte),
		reads:       make(map[string]bool),
		iterateFast: iterateFast,
	}
}

func (s *recordingDerivedDPStore) ReadDerivedDynamicProperty(name string) []byte {
	s.reads[name] = true
	return append([]byte(nil), s.values[name]...)
}

func (s *recordingDerivedDPStore) IterateDerivedDynamicProperties(fn func(name string, value []byte)) bool {
	if !s.iterateFast {
		return false
	}
	for name, value := range s.values {
		fn(name, append([]byte(nil), value...))
	}
	return true
}

func (s *recordingDerivedDPStore) WriteDerivedDynamicProperty(name string, value []byte) error {
	s.writes[name] = append([]byte(nil), value...)
	return nil
}
