package state

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"strings"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/params"
)

// BlockFilledSlotsNumber is the size of the BLOCK_FILLED_SLOTS rolling window
// (java-tron ChainConstant.BLOCK_FILLED_SLOTS_NUMBER). Each slot holds 0 or 1.
const BlockFilledSlotsNumber = 128

// ContractTypeBitmapBytes is the length of the available_contract_type and
// active_default_operations bitmaps (256 contract types in 32 bytes).
const ContractTypeBitmapBytes = 32

// padBitmapDefault returns a 32-byte bitmap with the given prefix and zero
// remainder, matching java-tron DynamicPropertiesStore.init() defaults.
func padBitmapDefault(prefix []byte) string {
	out := make([]byte, ContractTypeBitmapBytes)
	copy(out, prefix)
	return string(out)
}

// defaultStringProps holds the initial values for string-typed DP keys.
// These are stored as raw bytes in the DB (not as int64). UTF-8 is not
// enforced — values may be arbitrary byte sequences (e.g. block_filled_slots
// is 128 raw 0/1 bytes; available_contract_type is 32 bytes).
// Price-history format: "timestamp1:price1,timestamp2:price2,..."
// Default prices match java-tron DynamicPropertiesStore constants:
//
//	DEFAULT_ENERGY_FEE = 100, DEFAULT_TRANSACTION_FEE = 10, MEMO_FEE = 0.
//
// available_contract_type / active_default_operations: byte-for-byte the
// java-tron defaults 7fff1fc0037e... / 7fff1fc0033e... padded to 32 bytes.
var defaultStringProps = map[string]string{
	"energy_price_history":      "0:100",
	"bandwidth_price_history":   "0:10",
	"memo_fee_history":          "0:0",
	"block_filled_slots":        string(bytes.Repeat([]byte{1}, BlockFilledSlotsNumber)),
	"available_contract_type":   padBitmapDefault([]byte{0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x7e}),
	"active_default_operations": padBitmapDefault([]byte{0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x3e}),
}

var emptyBlockFilledSlots = string(make([]byte, BlockFilledSlotsNumber))

var defaultProps = map[string]int64{
	"maintenance_time_interval":                 21600000,
	"maintenance_skip_slots":                    0,
	"account_upgrade_cost":                      9999000000,
	"create_account_fee":                        100000,
	"transaction_fee":                           10,
	"asset_issue_fee":                           1024000000,
	"witness_pay_per_block":                     32000000,
	"witness_127_pay_per_block":                 16000000,
	"witness_standby_allowance":                 115200000000,
	"create_new_account_fee_in_system_contract": 0,
	"create_new_account_bandwidth_rate":         1,
	"energy_fee":                                100,
	"max_cpu_time_of_one_tx":                    50,
	"total_energy_current_limit":                50000000000,
	"total_energy_limit":                        50000000000,
	"total_energy_target_limit":                 3472222,
	"total_energy_average_usage":                0,
	"total_net_limit":                           43200000000,
	// Internal resource-weight counters (in TRX units, per java-tron
	// DynamicPropertiesStore.addTotalNetWeight comment "The unit is trx").
	// Default 0 — grown by freeze actuators, shrunk by unfreeze.
	"total_net_weight":              0,
	"total_energy_weight":           0,
	"total_tron_power_weight":       0,
	"unfreeze_delay_days":           0,
	"latest_block_header_timestamp": 0,
	"latest_block_header_number":    0,
	"latest_solidified_block_num":   0,
	"next_maintenance_time":         0,
	// state_flag = 1 iff the most recently applied block triggered a
	// maintenance pass. java-tron `DynamicPropertiesStore` stateFlag, written
	// by `MaintenanceManager.applyBlock` and read by
	// `DposSlot.getTime`/`StatisticManager.applyBlock` to know whether to add
	// `MAINTENANCE_SKIP_SLOTS` when computing the slot of the current block.
	"state_flag":                    0,
	"allow_new_resource_model":      0,
	"free_net_limit":                5000,
	"latest_proposal_num":           0,
	"token_id_num":                  1_000_000,
	"latest_exchange_num":           0,
	"exchange_create_fee":           1_024_000_000,
	"exchange_balance_limit":        1_000_000_000_000_000,
	"allow_same_token_name":         0,
	"allow_delegate_resource":       0,
	"allow_adaptive_energy":         0,
	"allow_multi_sign":              0,
	"change_delegation":             0,
	"allow_tvm_transfer_trc10":      0,
	"allow_tvm_constantinople":      0,
	"allow_tvm_solidity059":         0,
	"allow_tvm_istanbul":            0,
	"allow_market_transaction":      0,
	"allow_tvm_freeze":              0,
	"allow_tvm_vote":                0,
	"allow_pbft":                    0,
	"allow_tvm_london":              0,
	"allow_tvm_compatible_evm":      0,
	"allow_dynamic_energy":          0,
	"allow_tvm_blob":                0,
	"allow_tvm_cancun":              0,
	"allow_energy_adjustment":       0,
	"forbid_transfer_to_contract":   0,
	"update_account_permission_fee": 100_000_000,
	"total_sign_num":                5,
	// proposal_expire_time is mainnet-biased: java-tron's getter returns
	// CommonParameter.proposalExpireTime when the DP store is empty, and
	// mainnet config.conf:681 sets that to 259_200_000 (3 days). Nile's
	// config-nile.conf:517 sets it to 600_000 (10 min) instead, so
	// params/nile.go MUST override this at genesis — without that
	// override the bare default leaks through, every proposal expires
	// ~3 days past the maintenance boundary it should land on, and on
	// Nile soak proposal #1 was processed ~12 cycles late against a
	// rotated-out active witness set (CANCELED on gtron vs APPROVED on
	// Nile-live — diagnosed 2026-05-11).
	"proposal_expire_time":                    259_200_000,
	"allow_shielded_transaction":              0,
	"zen_token_id":                            1_000_016,
	"total_shielded_pool_value":               0,
	"shielded_transaction_fee":                100_000,
	"shielded_transaction_create_account_fee": 1_000_000,

	// M1.1: chain parameters backfilled from java-tron mainnet fixture
	// (test/fixtures/00-genesis-dp-mainnet/fixture.json). Defaults align
	// to java-tron's DynamicPropertiesStore initial values. Adaptive /
	// reward / dynamic-energy *behaviour* is not yet implemented — these
	// keys only ensure that initial state and governance proposals
	// serialize to the same DB shape as java-tron.
	"adaptive_resource_limit_multiplier": 1000,
	// 14400 = 24 * 60 * 10; mirrors java-tron DynamicPropertiesStore.init()
	// which seeds the genesis ratio at "one minute / 10 of total limit".
	// total_energy_target_limit's default of 3_472_222 above is derived as
	// 50_000_000_000 / 14400 — they must agree at genesis.
	"adaptive_resource_limit_target_ratio":          14400,
	"block_energy_usage":                            0,
	"total_energy_average_time":                     0,
	"current_cycle_number":                          0,
	"new_reward_algorithm_effective_cycle":          9_223_372_036_854_775_807, // Long.MAX_VALUE — disabled until set by proposal
	"allow_account_asset_optimization":              0,
	"allow_account_state_root":                      0,
	"allow_asset_optimization":                      0,
	"allow_cancel_all_unfreeze_v2":                  0,
	"allow_creation_of_contracts":                   0,
	"allow_delegate_optimization":                   0,
	"allow_higher_limit_for_max_cpu_time_of_one_tx": 0,
	"allow_new_reward":                              0,
	"allow_old_reward_opt":                          0,
	"allow_blackhole_optimization":                  0,
	"allow_optimized_return_value_of_chain_id":      0,
	"allow_proto_filter_num":                        0,
	"allow_shielded_trc20_transaction":              0,
	"allow_strict_math":                             0,
	"allow_transaction_fee_pool":                    0,
	"allow_tvm_osaka":                               0,
	"allow_tvm_prague":                              0,
	"block_hash_history_installed":                  0,
	"allow_tvm_selfdestruct_restriction":            0,
	"allow_tvm_shanghai":                            0,
	"allow_update_account_name":                     0,
	"allow_harden_resource_calculation":             0,
	"allow_harden_exchange_calculation":             0,
	"allow_optimize_tvm_storage":                    0,
	"allow_strict_ecdsa_validation":                 0,
	"close_exchange":                                0,
	"allow_optimize_tvm_storage_key":                0,
	"allow_tvm_vote_power_optimization":             0,
	"allow_tvm_resource_optimization":               0,
	"allow_fn_dsa_512":                              0,
	"allow_ml_dsa_44":                               0,
	"consensus_logic_optimization":                  0,
	"dynamic_energy_increase_factor":                0,
	"dynamic_energy_max_factor":                     0,
	"dynamic_energy_threshold":                      0,
	"market_cancel_fee":                             0,
	"market_quantity_limit":                         1_000_000_000_000_000,
	"market_sell_fee":                               0,
	"max_create_account_tx_size":                    1000,
	"max_delegate_lock_period":                      86400,
	"max_fee_limit":                                 1_000_000_000,
	"burn_trx_amount":                               0,
	"memo_fee":                                      0,
	"multi_sign_fee":                                1_000_000,
	"remove_the_power_of_the_gr":                    0,

	// M1.6: storage market keys — initialized by java-tron DynamicPropertiesStore
	// but never modified on mainnet (feature was never activated). Present for
	// completeness so DP serializes identically to java-tron's initial state.
	"total_storage_pool":        100_000_000_000_000, // 100 TRX in sun
	"total_storage_tax":         0,
	"total_storage_reserved":    137_438_953_472, // 128 GiB in bytes
	"storage_exchange_tax_rate": 10,

	// §1.6: freeze/supply/bandwidth/accounting keys missing from earlier
	// backfills. Defaults verified against java-tron DynamicPropertiesStore.
	// java-tron seeds these migration markers at 0 in DynamicPropertiesStore,
	// then completes the corresponding startup migrations before accepting a
	// block. go-tron writes the already-migrated representation directly, so
	// its post-start/genesis state must carry the completed value.
	"token_update_done":                1,
	"abi_move_done":                    1,
	"energy_price_history_done":        1,
	"bandwidth_price_history_done":     1,
	"set_blackhole_account_permission": 1,
	"turkish_key_migration_done":       1,
	// Obsolete java-tron flags remain in long-lived Nile databases even though
	// their proposal/runtime code was later removed. They were config-defaulted
	// to zero and are retained here solely for state-store compatibility.
	"allow_receipts_merkle_root":    0,
	"allow_tvm_asset_issue":         0,
	"allow_tvm_stake":               0,
	"max_frozen_time":               3,
	"min_frozen_time":               3,
	"max_frozen_supply_number":      10,
	"max_frozen_supply_time":        3652,
	"min_frozen_supply_time":        1,
	"witness_allowance_frozen_time": 1,
	"one_day_net_limit":             57_600_000_000,
	"public_net_limit":              14_400_000_000,
	"public_net_usage":              0,
	"public_net_time":               0,
	"transaction_fee_pool":          0,
	"total_transaction_cost":        0,
	"total_create_account_cost":     0,
	"total_create_witness_cost":     0,
	"block_filled_slots_index":      0,
	"version_number":                0,
}

// DynamicProperties holds runtime-adjustable chain parameters stored as key-value pairs.
type DynamicProperties struct {
	props                 map[string]int64
	dirty                 map[string]struct{}
	stringProps           map[string]string
	stringDirty           map[string]struct{}
	latestBlockHeaderHash common.Hash
	hashDirty             bool
	slotVals              [dpIntSlotCount]int64
	slotSynced            bool

	// journal stores only properties actually changed while a snapshot is
	// active. Historical sync takes one block snapshot plus one nested snapshot
	// per transaction; copying the entire ~130-key property map at every one of
	// those boundaries was a major allocation hotspot even though a normal
	// transaction changes only a handful of counters.
	journal   []dynamicPropertyChange
	snapshots []int

	// Optional lazy loader for historical TVM constant-call execution so cold
	// callers only prefetch/read core execution flags up front and demand-load
	// infrequent staking/resource counters on access.
	lazyLoader *dpLazyLoader
	// A cached historical context must never retain its source StateDB.
	detachedLoader *dpLazyLoader
	flushErr       error
}

type dpLazyLoader struct {
	state      *StateDB
	baseLoaded map[string]struct{} // immutable shared set of eagerly loaded keys
	loaded     map[string]struct{}
	err        error
}

func (dp *DynamicProperties) copyLoader() *dpLazyLoader {
	l := dp.lazyLoader
	if l == nil {
		l = dp.detachedLoader
	}
	if l == nil {
		return nil
	}
	return &dpLazyLoader{baseLoaded: l.baseLoaded, loaded: maps.Clone(l.loaded), err: l.err}
}

func (l *dpLazyLoader) isLoaded(key string) bool {
	if _, ok := l.baseLoaded[key]; ok {
		return true
	}
	_, ok := l.loaded[key]
	return ok
}

func (l *dpLazyLoader) markLoaded(key string) {
	if _, ok := l.baseLoaded[key]; ok {
		return
	}
	if l.loaded == nil {
		l.loaded = make(map[string]struct{})
	}
	l.loaded[key] = struct{}{}
}

type dynamicPropertyChangeKind uint8

const (
	dynamicIntChange dynamicPropertyChangeKind = iota
	dynamicStringChange
	dynamicHashChange
)

type dynamicPropertyChange struct {
	kind dynamicPropertyChangeKind
	key  string

	intValue    int64
	stringValue string
	hashValue   common.Hash
	existed     bool
	dirty       bool
}

func sameDynamicProperty(a, b dynamicPropertyChange) bool {
	if a.kind != b.kind {
		return false
	}
	if a.kind == dynamicHashChange {
		return true
	}
	return a.key == b.key
}

func (dp *DynamicProperties) journaledSince(boundary int, kind dynamicPropertyChangeKind, key string) bool {
	for i := len(dp.journal) - 1; i >= boundary; i-- {
		change := dp.journal[i]
		if change.kind == kind && (kind == dynamicHashChange || change.key == key) {
			return true
		}
	}
	return false
}

// NewDynamicProperties creates a DynamicProperties with default values.
func NewDynamicProperties() *DynamicProperties {
	dp := &DynamicProperties{
		props:       make(map[string]int64, len(defaultProps)),
		dirty:       make(map[string]struct{}),
		stringProps: make(map[string]string, len(defaultStringProps)),
		stringDirty: make(map[string]struct{}),
	}
	for k, v := range defaultProps {
		dp.props[k] = v
	}
	// Keep the optional override in the load registry, but leave it absent
	// until explicitly set. Java skips two maintenance slots by default and
	// a configured zero must still be distinguishable from an absent row.
	delete(dp.props, "maintenance_skip_slots")
	for k, v := range defaultStringProps {
		dp.stringProps[k] = v
	}
	dp.rebuildIntSlots()
	return dp
}

// Copy returns a deep copy of the DynamicProperties object, including dirty
// flags. Callers can mutate the copy without changing the original.
func (dp *DynamicProperties) Copy() *DynamicProperties {
	if dp == nil {
		return nil
	}
	out := &DynamicProperties{
		props:                 cloneNonEmptyMap(dp.props),
		dirty:                 cloneNonEmptyMap(dp.dirty),
		stringProps:           cloneNonEmptyMap(dp.stringProps),
		stringDirty:           cloneNonEmptyMap(dp.stringDirty),
		latestBlockHeaderHash: dp.latestBlockHeaderHash,
		hashDirty:             dp.hashDirty,
		slotVals:              dp.slotVals,
		slotSynced:            dp.slotSynced && dp.lazyLoader == nil,
		detachedLoader:        dp.copyLoader(),
		flushErr:              dp.flushErr,
	}
	return out
}

// CopyInto overwrites dst with an independent snapshot while retaining dst's
// map buckets and journal storage. It is intended for bounded snapshot pools;
// ordinary callers should use Copy when they do not own reusable destination
// storage. dst must not be dp.
func (dp *DynamicProperties) CopyInto(dst *DynamicProperties) *DynamicProperties {
	if dp == nil {
		return nil
	}
	if dst == dp {
		return dp.Copy()
	}
	if dst == nil {
		dst = new(DynamicProperties)
	}
	dst.props = copyDynamicPropertyMapInto(dst.props, dp.props)
	dst.dirty = copyDynamicPropertyMapInto(dst.dirty, dp.dirty)
	dst.stringProps = copyDynamicPropertyMapInto(dst.stringProps, dp.stringProps)
	dst.stringDirty = copyDynamicPropertyMapInto(dst.stringDirty, dp.stringDirty)
	dst.latestBlockHeaderHash = dp.latestBlockHeaderHash
	dst.hashDirty = dp.hashDirty
	dst.slotVals = dp.slotVals
	dst.slotSynced = dp.slotSynced && dp.lazyLoader == nil
	dst.lazyLoader = nil
	dst.detachedLoader = dp.copyLoader()
	dst.flushErr = dp.flushErr
	clear(dst.journal[:cap(dst.journal)])
	dst.journal = dst.journal[:0]
	clear(dst.snapshots[:cap(dst.snapshots)])
	dst.snapshots = dst.snapshots[:0]
	return dst
}

func copyDynamicPropertyMapInto[K comparable, V any](dst, src map[K]V) map[K]V {
	if dst == nil {
		dst = make(map[K]V, len(src))
	} else {
		clear(dst)
	}
	maps.Copy(dst, src)
	return dst
}

func cloneNonEmptyMap[K comparable, V any](in map[K]V) map[K]V {
	if len(in) == 0 {
		return nil
	}
	return maps.Clone(in)
}

// derivedDPKeys are runtime head pointers mirrored to flat dp- for startup,
// crash recovery, and diagnostic readers that do not have a state root in hand.
// They are intentionally not part of the rooted SystemDynamicProperty domain:
// they can be re-derived from the canonical head and would otherwise add several
// high-frequency writes to every historical block.
var derivedDPKeys = map[string]struct{}{
	"latest_block_header_number":    {},
	"latest_block_header_timestamp": {},
	"latest_block_header_hash":      {},
	"latest_solidified_block_num":   {},
}

var derivedDPKeyOrder = []string{
	"latest_block_header_number",
	"latest_block_header_timestamp",
	"latest_block_header_hash",
	"latest_solidified_block_num",
}

func isDerivedDPKey(k string) bool { _, ok := derivedDPKeys[k]; return ok }

// tvmExecutionDPKeys lists the low-churn governance, fork, and dynamic-energy
// SystemDynamicProperty keys consulted by VM setup and common TVM opcodes
// (CHAINID, ENERGY_FEE, SLOAD/SSTORE storage optimization, dynamic energy).
// Per-block high-churn counters (e.g. total_energy_average_usage,
// block_energy_usage, block_filled_slots) and rare staking-precompile
// weights are excluded so historical eth_call avoids scanning them unless read.
var tvmExecutionDPKeys = []string{
	"maintenance_time_interval",
	"max_cpu_time_of_one_tx",
	"energy_fee",
	"unfreeze_delay_days",
	"current_cycle_number",
	"dynamic_energy_threshold",
	"dynamic_energy_increase_factor",
	"dynamic_energy_max_factor",
	"allow_higher_limit_for_max_cpu_time_of_one_tx",
	"allow_multi_sign",
	"allow_delegate_resource",
	"allow_new_resource_model",
	"allow_tvm_transfer_trc10",
	"allow_tvm_constantinople",
	"allow_tvm_solidity059",
	"allow_tvm_istanbul",
	"allow_tvm_freeze",
	"allow_shielded_trc20_transaction",
	"allow_tvm_vote",
	"allow_tvm_london",
	"allow_tvm_compatible_evm",
	"allow_dynamic_energy",
	"allow_energy_adjustment",
	"allow_tvm_shanghai",
	"allow_tvm_blob",
	"allow_tvm_cancun",
	"allow_tvm_selfdestruct_restriction",
	"allow_tvm_prague",
	"allow_tvm_osaka",
	"allow_fn_dsa_512",
	"allow_ml_dsa_44",
	"allow_optimized_return_value_of_chain_id",
	"allow_optimize_tvm_storage",
	"allow_strict_ecdsa_validation",
	"allow_optimize_tvm_storage_key",
	"allow_tvm_vote_power_optimization",
	"allow_tvm_resource_optimization",
	"allow_strict_math",
	"allow_harden_resource_calculation",
	"allow_cancel_all_unfreeze_v2",
}

var tvmExecutionDPKeySet = func() map[string]struct{} {
	m := make(map[string]struct{}, len(tvmExecutionDPKeys))
	for _, k := range tvmExecutionDPKeys {
		m[k] = struct{}{}
	}
	return m
}()

// FlushRooted stages dirty non-derived dynamic properties into the system
// account's SystemDynamicProperty KV (committed by statedb.Commit, thus part of
// the internal full-state root). Derived keys are intentionally left dirty so
// the post-Commit Flush(db) mirrors them to flat dp- only.
// Encoding matches dp-: int64 → 8-byte BE, string → raw bytes.
func (dp *DynamicProperties) FlushRooted(s *StateDB) error {
	buf := make([]byte, 8)
	for k := range dp.dirty {
		if isDerivedDPKey(k) {
			continue
		}
		binary.BigEndian.PutUint64(buf, uint64(dp.props[k]))
		if err := s.setAccountKVFinalNoRead(common.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte(k), buf); err != nil {
			return err
		}
		delete(dp.dirty, k)
	}
	for k := range dp.stringDirty {
		if isDerivedDPKey(k) {
			continue
		}
		if err := s.setAccountKVFinalNoRead(common.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte(k), []byte(dp.stringProps[k])); err != nil {
			return err
		}
		delete(dp.stringDirty, k)
	}
	return nil
}

// loadDerived reads ONLY the derived runtime keys from the flat dynamic-property
// mirror. Rooted governance keys no longer live in dp-, so the historical
// all-keys prefix scan is filtered down to the derived subset.
func (dp *DynamicProperties) loadDerived(store derivedDynamicPropertyReader) {
	if store == nil {
		return
	}
	if store.IterateDerivedDynamicProperties(func(name string, value []byte) {
		if isDerivedDPKey(name) {
			applyLoadedDPValue(dp, name, value)
		}
	}) {
		return
	}
	for k := range derivedDPKeys {
		applyLoadedDPValue(dp, k, store.ReadDerivedDynamicProperty(k))
	}
}

// LoadDynamicProperties builds DynamicProperties from persisted state. Flat dp-
// supplies the derived/runtime keys; the rooted system account KV supplies the
// non-derived governance/economic keys whenever a state root is available.
func LoadDynamicProperties(db ethdb.KeyValueReader, sysKV *StateDB) *DynamicProperties {
	return loadDynamicPropertiesFromDerivedStore(newRawDBDerivedDynamicPropertyReader(db), sysKV)
}

// LoadDynamicPropertiesStrict loads rooted dynamic properties while surfacing
// storage errors. Fresh databases use the rooted SystemDynamicProperty domain;
// the derived mirror remains a non-consensus compatibility cache.
func LoadDynamicPropertiesStrict(db ethdb.KeyValueReader, sysKV *StateDB) (*DynamicProperties, error) {
	return loadDynamicPropertiesFromDerivedStoreStrict(newRawDBDerivedDynamicPropertyReader(db), sysKV)
}

func loadDynamicPropertiesFromDerivedStoreStrict(store derivedDynamicPropertyReader, sysKV *StateDB) (*DynamicProperties, error) {
	dp := NewDynamicProperties()
	if err := dp.loadDerivedStrict(store); err != nil {
		return nil, err
	}
	if sysKV == nil {
		return dp, nil
	}
	keyNames := make([]string, 0, len(defaultProps)+len(defaultStringProps))
	for k := range defaultProps {
		if !isDerivedDPKey(k) {
			keyNames = append(keyNames, k)
		}
	}
	for k := range defaultStringProps {
		if !isDerivedDPKey(k) {
			keyNames = append(keyNames, k)
		}
	}
	if err := dp.loadRootedKeysStrict(sysKV, keyNames); err != nil {
		return nil, err
	}
	return dp, nil
}

// LoadTVMExecutionDynamicPropertiesStrict eagerly loads only derived keys plus
// tvmExecutionDPKeys and installs sysKV as an on-demand fallback for any other
// rooted property accessed during execution.
func LoadTVMExecutionDynamicPropertiesStrict(db ethdb.KeyValueReader, sysKV *StateDB) (*DynamicProperties, error) {
	dp := NewDynamicProperties()
	if err := dp.loadDerivedStrict(newRawDBDerivedDynamicPropertyReader(db)); err != nil {
		return nil, err
	}
	if sysKV == nil {
		return dp, nil
	}
	if err := dp.loadRootedKeysStrict(sysKV, tvmExecutionDPKeys); err != nil {
		return nil, err
	}
	dp.AttachTVMLazyLoader(sysKV)
	return dp, nil
}

// AttachTVMLazyLoader installs sysKV as an on-demand fallback for rooted
// dynamic properties outside tvmExecutionDPKeys. It is intended for cloned
// snapshots served out of a solidified historical TVM DP cache so rare
// property accesses still resolve strictly against the caller's StateDB.
func (dp *DynamicProperties) AttachTVMLazyLoader(sysKV *StateDB) {
	if dp == nil || sysKV == nil {
		return
	}
	if dp.detachedLoader != nil {
		dp.lazyLoader, dp.detachedLoader = dp.detachedLoader, nil
	}
	if dp.lazyLoader == nil {
		dp.lazyLoader = &dpLazyLoader{baseLoaded: tvmExecutionDPKeySet}
	}
	dp.lazyLoader.state = sysKV
	for k := range dp.dirty {
		dp.lazyLoader.markLoaded(k)
	}
	for k := range dp.stringDirty {
		dp.lazyLoader.markLoaded(k)
	}
	if dp.lazyLoader.err != nil {
		sysKV.recordStateError("attach lazy dynamic properties", dp.lazyLoader.err)
	}
}

func (dp *DynamicProperties) loadRootedKeysStrict(sysKV *StateDB, keyNames []string) error {
	keys := make([][]byte, 0, len(keyNames))
	for _, k := range keyNames {
		if !isDerivedDPKey(k) {
			keys = append(keys, []byte(k))
		}
	}
	vals, err := sysKV.SystemKVGetBatch(kvdomains.SystemDynamicProperty, keys)
	if err != nil {
		return fmt.Errorf("load rooted dynamic properties: %w", err)
	}
	for _, k := range keyNames {
		if isDerivedDPKey(k) {
			continue
		}
		v, ok := vals[k]
		if !ok {
			continue
		}
		if _, isStr := defaultStringProps[k]; isStr {
			dp.stringProps[k] = string(v)
			continue
		}
		if len(v) != 8 {
			return fmt.Errorf("dynamic property %q has length %d, want 8", k, len(v))
		}
		val := int64(binary.BigEndian.Uint64(v))
		dp.props[k] = val
		dp.syncIntSlot(k, val)
	}
	return nil
}

// LazyError returns the first error encountered by on-demand DP loading.
func (dp *DynamicProperties) LazyError() error {
	if dp != nil && dp.detachedLoader != nil {
		return dp.detachedLoader.err
	}
	if dp == nil || dp.lazyLoader == nil {
		return nil
	}
	return dp.lazyLoader.err
}

// A detached copy has values only for its loaded keys. Report accidental
// access to an unloaded key until AttachTVMLazyLoader supplies the view.
func (dp *DynamicProperties) checkDetachedKey(key string) {
	if l := dp.detachedLoader; l != nil && l.err == nil && !isDerivedDPKey(key) && !l.isLoaded(key) {
		l.err = fmt.Errorf("dynamic property %q requires a historical state view", key)
	}
}

func (dp *DynamicProperties) ensureLazyInt(key string) {
	if dp != nil && dp.detachedLoader != nil {
		dp.checkDetachedKey(key)
		return
	}
	if dp == nil || dp.lazyLoader == nil || dp.lazyLoader.state == nil || isDerivedDPKey(key) {
		return
	}
	if dp.lazyLoader.isLoaded(key) {
		return
	}
	val, ok, err := dp.lazyLoader.state.GetAccountKV(common.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte(key))
	if err == nil {
		err = dp.lazyLoader.state.Error()
	}
	if err != nil {
		if dp.lazyLoader.err == nil {
			dp.lazyLoader.err = dp.lazyLoader.state.recordStateError(fmt.Sprintf("load dynamic property %q", key), err)
		}
		return
	}
	if ok {
		if len(val) != 8 {
			if dp.lazyLoader.err == nil {
				dp.lazyLoader.err = dp.lazyLoader.state.recordStateError("load dynamic property", fmt.Errorf("dynamic property %q has length %d, want 8", key, len(val)))
			}
			return
		}
		if dp.props == nil {
			dp.props = make(map[string]int64)
		}
		parsed := int64(binary.BigEndian.Uint64(val))
		dp.props[key] = parsed
		dp.syncIntSlot(key, parsed)
	}
	dp.lazyLoader.markLoaded(key)
}

func (dp *DynamicProperties) ensureLazyString(key string) {
	if dp != nil && dp.detachedLoader != nil {
		dp.checkDetachedKey(key)
		return
	}
	if dp == nil || dp.lazyLoader == nil || dp.lazyLoader.state == nil || isDerivedDPKey(key) {
		return
	}
	if dp.lazyLoader.isLoaded(key) {
		return
	}
	val, ok, err := dp.lazyLoader.state.GetAccountKV(common.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte(key))
	if err == nil {
		err = dp.lazyLoader.state.Error()
	}
	if err != nil {
		if dp.lazyLoader.err == nil {
			dp.lazyLoader.err = dp.lazyLoader.state.recordStateError(fmt.Sprintf("load dynamic property %q", key), err)
		}
		return
	}
	if ok {
		if dp.stringProps == nil {
			dp.stringProps = make(map[string]string)
		}
		dp.stringProps[key] = string(val)
	}
	dp.lazyLoader.markLoaded(key)
}

func (dp *DynamicProperties) ensureAllLazyInt() {
	if dp == nil || dp.lazyLoader == nil {
		return
	}
	for k := range defaultProps {
		if !isDerivedDPKey(k) {
			dp.ensureLazyInt(k)
		}
	}
}

func (dp *DynamicProperties) ensureAllLazyString() {
	if dp == nil || dp.lazyLoader == nil {
		return
	}
	for k := range defaultStringProps {
		if !isDerivedDPKey(k) {
			dp.ensureLazyString(k)
		}
	}
}

func (dp *DynamicProperties) loadDerivedStrict(store derivedDynamicPropertyReader) error {
	if store == nil {
		return nil
	}
	strictStore, ok := store.(strictDerivedDynamicPropertyReader)
	if !ok {
		return fmt.Errorf("dynamic properties: derived store does not support strict reads")
	}
	if iterated, err := strictStore.IterateDerivedDynamicPropertiesStrict(func(name string, value []byte) error {
		if !isDerivedDPKey(name) {
			return nil
		}
		return applyLoadedDPValueStrict(dp, name, value)
	}); err != nil {
		return err
	} else if iterated {
		return nil
	}
	for _, k := range derivedDPKeyOrder {
		value, ok, err := strictStore.ReadDerivedDynamicPropertyStrict(k)
		if err != nil {
			return fmt.Errorf("read derived dynamic property %q: %w", k, err)
		}
		if ok {
			if err := applyLoadedDPValueStrict(dp, k, value); err != nil {
				return err
			}
		}
	}
	return nil
}

func loadDynamicPropertiesFromDerivedStore(store derivedDynamicPropertyReader, sysKV *StateDB) *DynamicProperties {
	dp := NewDynamicProperties()
	dp.loadDerived(store)
	if sysKV == nil {
		return dp
	}
	keys := make([][]byte, 0, len(defaultProps)+len(defaultStringProps))
	for k := range defaultProps {
		if isDerivedDPKey(k) {
			continue
		}
		keys = append(keys, []byte(k))
	}
	for k := range defaultStringProps {
		if isDerivedDPKey(k) {
			continue
		}
		keys = append(keys, []byte(k))
	}
	vals, err := sysKV.SystemKVGetBatch(kvdomains.SystemDynamicProperty, keys)
	if err != nil {
		sysKV.recordStateError("load dynamic properties", err)
		return dp
	}
	for k := range defaultProps {
		if isDerivedDPKey(k) {
			continue
		}
		if v, ok := vals[k]; ok {
			if len(v) != 8 {
				sysKV.recordStateError("decode dynamic property", fmt.Errorf("dynamic property %q has length %d, want 8", k, len(v)))
				continue
			}
			val := int64(binary.BigEndian.Uint64(v))
			dp.props[k] = val
			dp.syncIntSlot(k, val)
		}
	}
	for k := range defaultStringProps {
		if isDerivedDPKey(k) {
			continue
		}
		if v, ok := vals[k]; ok {
			dp.stringProps[k] = string(v)
		}
	}
	return dp
}

// applyLoadedDPValue routes one (name, value) pair from a DP prefix scan
// into the appropriate field on dp. Unknown names — keys the chain wrote
// that aren't part of the defaults set — are silently dropped, matching the
// pre-existing per-key path which only ever read the known default names.
func applyLoadedDPValue(dp *DynamicProperties, name string, value []byte) {
	if _, ok := defaultProps[name]; ok {
		if len(value) == 8 {
			val := int64(binary.BigEndian.Uint64(value))
			dp.props[name] = val
			dp.syncIntSlot(name, val)
		}
		return
	}
	if _, ok := defaultStringProps[name]; ok {
		if len(value) > 0 {
			dp.stringProps[name] = string(value)
		}
		return
	}
	if name == "latest_block_header_hash" && len(value) == common.HashLength {
		dp.latestBlockHeaderHash = common.BytesToHash(value)
	}
}

func applyLoadedDPValueStrict(dp *DynamicProperties, name string, value []byte) error {
	if _, ok := defaultProps[name]; ok {
		if len(value) != 8 {
			return fmt.Errorf("dynamic property %q has length %d, want 8", name, len(value))
		}
		val := int64(binary.BigEndian.Uint64(value))
		dp.props[name] = val
		dp.syncIntSlot(name, val)
		return nil
	}
	if _, ok := defaultStringProps[name]; ok {
		dp.stringProps[name] = string(value)
		return nil
	}
	if name == "latest_block_header_hash" {
		if len(value) != common.HashLength {
			return fmt.Errorf("dynamic property %q has length %d, want %d", name, len(value), common.HashLength)
		}
		dp.latestBlockHeaderHash = common.BytesToHash(value)
	}
	return nil
}

// Flush mirrors only derived/runtime dirty props to flat dp-, then clears dirty
// state. Rooted governance properties live in SystemDynamicProperty KV and must
// not keep writing the legacy dp- namespace.
func (dp *DynamicProperties) Flush(db ethdb.KeyValueWriter) {
	// Compatibility entry point. Failed keys stay dirty for the next flush.
	if err := dp.FlushStrict(db); err != nil && dp.lazyLoader != nil {
		if dp.lazyLoader.err == nil {
			dp.lazyLoader.err = err
		}
		dp.lazyLoader.state.recordStateError("flush dynamic properties", err)
	}
}

// FlushStrict persists derived runtime fields only, returning the first error.
func (dp *DynamicProperties) FlushStrict(db ethdb.KeyValueWriter) error {
	dp.flushErr = dp.flushDerived(newRawDBDerivedDynamicPropertyWriter(db))
	return dp.flushErr
}

// FlushError reports the result of the last Flush or FlushStrict call.
func (dp *DynamicProperties) FlushError() error { return dp.flushErr }

func (dp *DynamicProperties) flushDerived(store derivedDynamicPropertyWriter) error {
	for k := range dp.dirty {
		if isDerivedDPKey(k) {
			if err := store.WriteDerivedDynamicProperty(k, binary.BigEndian.AppendUint64(nil, uint64(dp.props[k]))); err != nil {
				return err
			}
			delete(dp.dirty, k)
		}
	}
	for k := range dp.stringDirty {
		if isDerivedDPKey(k) {
			if err := store.WriteDerivedDynamicProperty(k, []byte(dp.stringProps[k])); err != nil {
				return err
			}
			delete(dp.stringDirty, k)
		}
	}
	if dp.hashDirty {
		if err := store.WriteDerivedDynamicProperty("latest_block_header_hash", dp.latestBlockHeaderHash.Bytes()); err != nil {
			return err
		}
		dp.hashDirty = false
	}
	return nil
}

// Get returns the value for a key and whether it was found.
func (dp *DynamicProperties) Get(key string) (int64, bool) {
	dp.ensureLazyInt(key)
	v, ok := dp.props[key]
	return v, ok
}

func (dp *DynamicProperties) readInt(key string) int64 {
	if dp == nil {
		return 0
	}
	dp.ensureLazyInt(key)
	return dp.props[key]
}

func (dp *DynamicProperties) readString(key string) string {
	if dp == nil {
		return ""
	}
	dp.ensureLazyString(key)
	return dp.stringProps[key]
}

func (dp *DynamicProperties) addCommutativeInt(key string, delta int64) {
	if dp == nil {
		return
	}
	dp.Set(key, dp.readInt(key)+delta)
}

// DefaultDPInt64 returns the int64 default for a DynamicProperties key. The
// second return is false when the key is not part of the defaults set —
// callers that need to distinguish "unknown key" from "zero default" should
// check it; callers that just want the value can ignore the bool.
//
// This is exported so hot-path callers can do single-key rawdb point reads
// and still fall back to the same defaults that LoadDynamicProperties would
// have applied, without paying for the 133-key scan. Mainnet genesis ships
// many DP keys absent (DynamicProperties is an empty map), so an absent-key
// lookup must NOT be silently treated as zero: e.g. `maintenance_time_interval`
// defaults to 21_600_000, and treating it as 0 would silently corrupt epoch
// math in callers like the PBFT SRL lookup.
func DefaultDPInt64(key string) (int64, bool) {
	v, ok := defaultProps[key]
	return v, ok
}

// Set sets a value and marks the key dirty when the stored value changes.
func (dp *DynamicProperties) Set(key string, value int64) {
	dp.ensureLazyInt(key)
	if current, ok := dp.props[key]; ok && current == value {
		return
	}
	if len(dp.snapshots) > 0 {
		boundary := dp.snapshots[len(dp.snapshots)-1]
		if !dp.journaledSince(boundary, dynamicIntChange, key) {
			previous, existed := dp.props[key]
			_, dirty := dp.dirty[key]
			dp.journal = append(dp.journal, dynamicPropertyChange{
				kind:     dynamicIntChange,
				key:      key,
				intValue: previous,
				existed:  existed,
				dirty:    dirty,
			})
		}
	}
	dp.setIntUnjournaled(key, value)
}

func (dp *DynamicProperties) setIntUnjournaled(key string, value int64) {
	if dp.props == nil {
		dp.props = make(map[string]int64)
	}
	if dp.dirty == nil {
		dp.dirty = make(map[string]struct{})
	}
	dp.props[key] = value
	dp.syncIntSlot(key, value)
	dp.dirty[key] = struct{}{}
}

// Keys returns every currently-known DP key (defaults plus anything Set()).
// The result is unsorted; callers that need stability (e.g. the conformance
// digest) must sort it themselves.
func (dp *DynamicProperties) Keys() []string {
	dp.ensureAllLazyInt()
	out := make([]string, 0, len(dp.props))
	for k := range dp.props {
		out = append(out, k)
	}
	return out
}

// StringKeys returns every currently-known string-typed DP key.
// The result is unsorted; callers that need stability must sort it themselves.
func (dp *DynamicProperties) StringKeys() []string {
	dp.ensureAllLazyString()
	out := make([]string, 0, len(dp.stringProps))
	for k := range dp.stringProps {
		out = append(out, k)
	}
	return out
}

// --- Typed getters ---

func (dp *DynamicProperties) MaintenanceTimeInterval() int64 {
	return dp.readIntSlot(dpSlotMaintenanceTimeInterval, "maintenance_time_interval")
}

func (dp *DynamicProperties) NextMaintenanceTime() int64 {
	return dp.readIntSlot(dpSlotNextMaintenanceTime, "next_maintenance_time")
}

// StateFlag is 1 iff the most recently applied block triggered a maintenance
// pass; the next block reads it to know whether to add MAINTENANCE_SKIP_SLOTS
// when computing slot offsets (mirrors java-tron `lastHeadBlockIsMaintenance`).
func (dp *DynamicProperties) StateFlag() int64 {
	return dp.readIntSlot(dpSlotStateFlag, "state_flag")
}

func (dp *DynamicProperties) SetStateFlag(v int64) {
	dp.Set("state_flag", v)
}

// MaintenanceSkipSlots returns the number of slots skipped after a maintenance
// block, matching java-tron DynamicPropertiesStore.getMaintenanceSkipSlots().
// Defaults to params.MaintenanceSkipSlots unless explicitly overridden in props.
func (dp *DynamicProperties) MaintenanceSkipSlots() int64 {
	if dp != nil {
		dp.ensureLazyInt("maintenance_skip_slots")
		if v, ok := dp.props["maintenance_skip_slots"]; ok && v >= 0 {
			return v
		}
	}
	return params.MaintenanceSkipSlots
}

func (dp *DynamicProperties) LatestBlockHeaderNumber() int64 {
	return dp.readIntSlot(dpSlotLatestBlockHeaderNumber, "latest_block_header_number")
}

func (dp *DynamicProperties) LatestBlockHeaderTimestamp() int64 {
	return dp.readIntSlot(dpSlotLatestBlockHeaderTimestamp, "latest_block_header_timestamp")
}

func (dp *DynamicProperties) LatestSolidifiedBlockNum() int64 {
	return dp.readIntSlot(dpSlotLatestSolidifiedBlockNum, "latest_solidified_block_num")
}

func (dp *DynamicProperties) WitnessPayPerBlock() int64 {
	return dp.readIntSlot(dpSlotWitnessPayPerBlock, "witness_pay_per_block")
}

func (dp *DynamicProperties) WitnessStandbyAllowance() int64 {
	return dp.readIntSlot(dpSlotWitnessStandbyAllowance, "witness_standby_allowance")
}

func (dp *DynamicProperties) TransactionFee() int64 {
	return dp.readIntSlot(dpSlotTransactionFee, "transaction_fee")
}

func (dp *DynamicProperties) EnergyFee() int64 {
	return dp.readIntSlot(dpSlotEnergyFee, "energy_fee")
}

func (dp *DynamicProperties) CreateAccountFee() int64 {
	return dp.readIntSlot(dpSlotCreateAccountFee, "create_account_fee")
}

func (dp *DynamicProperties) CreateNewAccountFeeInSystemContract() int64 {
	return dp.readIntSlot(dpSlotCreateNewAccountFeeInSystemContract, "create_new_account_fee_in_system_contract")
}

// CreateNewAccountBandwidthRate is the bytes-per-bandwidth-credit ratio used
// when consuming personal staked bandwidth for txs that materialize a new
// account (TransferContract / TransferAssetContract / AccountCreateContract).
// Default 1; mirrors java-tron `getCreateNewAccountBandwidthRate`.
func (dp *DynamicProperties) CreateNewAccountBandwidthRate() int64 {
	return dp.readIntSlot(dpSlotCreateNewAccountBandwidthRate, "create_new_account_bandwidth_rate")
}

func (dp *DynamicProperties) TotalEnergyCurrentLimit() int64 {
	return dp.readIntSlot(dpSlotTotalEnergyCurrentLimit, "total_energy_current_limit")
}
func (dp *DynamicProperties) SetTotalEnergyCurrentLimit(v int64) {
	dp.Set("total_energy_current_limit", v)
}

func (dp *DynamicProperties) BlockEnergyUsage() int64 {
	return dp.readIntSlot(dpSlotBlockEnergyUsage, "block_energy_usage")
}
func (dp *DynamicProperties) SetBlockEnergyUsage(v int64) {
	dp.Set("block_energy_usage", v)
}

func (dp *DynamicProperties) TotalEnergyAverageTime() int64 {
	return dp.readIntSlot(dpSlotTotalEnergyAverageTime, "total_energy_average_time")
}
func (dp *DynamicProperties) SetTotalEnergyAverageTime(v int64) {
	dp.Set("total_energy_average_time", v)
}

func (dp *DynamicProperties) TotalNetLimit() int64 {
	return dp.readIntSlot(dpSlotTotalNetLimit, "total_net_limit")
}

// --- Resource weight counters ---
// Mirror java-tron's TOTAL_{NET,ENERGY,TRON_POWER}_WEIGHT in
// DynamicPropertiesStore. Unit is TRX (not SUN); actuators convert
// frozen SUN amounts via `amount / TRX_PRECISION` before calling Add*.

func (dp *DynamicProperties) TotalNetWeight() int64 {
	return dp.readIntSlot(dpSlotTotalNetWeight, "total_net_weight")
}
func (dp *DynamicProperties) SetTotalNetWeight(v int64) {
	dp.Set("total_net_weight", v)
}

func (dp *DynamicProperties) TotalEnergyWeight() int64 {
	return dp.readIntSlot(dpSlotTotalEnergyWeight, "total_energy_weight")
}
func (dp *DynamicProperties) SetTotalEnergyWeight(v int64) {
	dp.Set("total_energy_weight", v)
}

func (dp *DynamicProperties) TotalTronPowerWeight() int64 {
	return dp.readIntSlot(dpSlotTotalTronPowerWeight, "total_tron_power_weight")
}
func (dp *DynamicProperties) SetTotalTronPowerWeight(v int64) {
	dp.Set("total_tron_power_weight", v)
}

// AddTotalNetWeight adds delta to total_net_weight and clamps the result
// to >= 0 when allow_new_reward is active, mirroring java-tron's
// DynamicPropertiesStore.addTotalNetWeight. delta == 0 is a no-op and
// leaves the dirty flag unset.
func (dp *DynamicProperties) AddTotalNetWeight(delta int64) {
	if delta == 0 {
		return
	}
	next := dp.TotalNetWeight() + delta
	if dp.AllowNewReward() && next < 0 {
		next = 0
	}
	dp.SetTotalNetWeight(next)
}

// AddTotalEnergyWeight — see AddTotalNetWeight.
func (dp *DynamicProperties) AddTotalEnergyWeight(delta int64) {
	if delta == 0 {
		return
	}
	next := dp.TotalEnergyWeight() + delta
	if dp.AllowNewReward() && next < 0 {
		next = 0
	}
	dp.SetTotalEnergyWeight(next)
}

// AddTotalTronPowerWeight — see AddTotalNetWeight.
func (dp *DynamicProperties) AddTotalTronPowerWeight(delta int64) {
	if delta == 0 {
		return
	}
	next := dp.TotalTronPowerWeight() + delta
	if dp.AllowNewReward() && next < 0 {
		next = 0
	}
	dp.SetTotalTronPowerWeight(next)
}

func (dp *DynamicProperties) UnfreezeDelayDays() int64 {
	return dp.readIntSlot(dpSlotUnfreezeDelayDays, "unfreeze_delay_days")
}
func (dp *DynamicProperties) SetUnfreezeDelayDays(days int64) {
	dp.Set("unfreeze_delay_days", days)
}

// SupportUnfreezeDelay mirrors java-tron DynamicPropertiesStore.supportUnfreezeDelay():
// the StakingV2 operations (FreezeV2, UnfreezeV2, WithdrawExpireUnfreeze, DelegateResource,
// UnDelegateResource) are gated on proposal #70 (unfreeze_delay_days), not proposal #51
// (allow_new_resource_model). The two proposals activate at different blocks on mainnet.
func (dp *DynamicProperties) SupportUnfreezeDelay() bool {
	return dp.UnfreezeDelayDays() > 0
}

// SupportCancelAllUnfreezeV2 mirrors java-tron
// DynamicPropertiesStore.supportAllowCancelAllUnfreezeV2():
// requires BOTH allow_cancel_all_unfreeze_v2 (proposal #71) AND unfreeze_delay_days > 0
// (proposal #70).
func (dp *DynamicProperties) SupportCancelAllUnfreezeV2() bool {
	return dp.AllowCancelAllUnfreezeV2() && dp.SupportUnfreezeDelay()
}

func (dp *DynamicProperties) MaxCpuTimeOfOneTx() int64 {
	return dp.readIntSlot(dpSlotMaxCpuTimeOfOneTx, "max_cpu_time_of_one_tx")
}

func (dp *DynamicProperties) AllowNewResourceModel() bool {
	return dp.readBoolSlot(dpSlotAllowNewResourceModel, "allow_new_resource_model")
}
func (dp *DynamicProperties) SetAllowNewResourceModel(v bool) {
	if v {
		dp.Set("allow_new_resource_model", 1)
	} else {
		dp.Set("allow_new_resource_model", 0)
	}
}

func (dp *DynamicProperties) AllowSameTokenName() bool {
	return dp.readBoolSlot(dpSlotAllowSameTokenName, "allow_same_token_name")
}
func (dp *DynamicProperties) SetAllowSameTokenName(v bool) {
	if v {
		dp.Set("allow_same_token_name", 1)
	} else {
		dp.Set("allow_same_token_name", 0)
	}
}

func (dp *DynamicProperties) AllowDelegateResource() bool {
	return dp.readBoolSlot(dpSlotAllowDelegateResource, "allow_delegate_resource")
}
func (dp *DynamicProperties) SetAllowDelegateResource(v bool) {
	if v {
		dp.Set("allow_delegate_resource", 1)
	} else {
		dp.Set("allow_delegate_resource", 0)
	}
}

func (dp *DynamicProperties) AllowAdaptiveEnergy() bool {
	return dp.readBoolSlot(dpSlotAllowAdaptiveEnergy, "allow_adaptive_energy")
}
func (dp *DynamicProperties) SetAllowAdaptiveEnergy(v bool) {
	if v {
		dp.Set("allow_adaptive_energy", 1)
	} else {
		dp.Set("allow_adaptive_energy", 0)
	}
}

func (dp *DynamicProperties) AllowMultiSign() bool {
	return dp.readBoolSlot(dpSlotAllowMultiSign, "allow_multi_sign")
}
func (dp *DynamicProperties) SetAllowMultiSign(v bool) {
	if v {
		dp.Set("allow_multi_sign", 1)
	} else {
		dp.Set("allow_multi_sign", 0)
	}
}

func (dp *DynamicProperties) ChangeDelegation() bool {
	return dp.readBoolSlot(dpSlotChangeDelegation, "change_delegation")
}
func (dp *DynamicProperties) SetChangeDelegation(v bool) {
	if v {
		dp.Set("change_delegation", 1)
	} else {
		dp.Set("change_delegation", 0)
	}
}

func (dp *DynamicProperties) AllowTvmTransferTrc10() bool {
	return dp.readBoolSlot(dpSlotAllowTvmTransferTrc10, "allow_tvm_transfer_trc10")
}
func (dp *DynamicProperties) SetAllowTvmTransferTrc10(v bool) {
	if v {
		dp.Set("allow_tvm_transfer_trc10", 1)
	} else {
		dp.Set("allow_tvm_transfer_trc10", 0)
	}
}

func (dp *DynamicProperties) AllowTvmConstantinople() bool {
	return dp.readBoolSlot(dpSlotAllowTvmConstantinople, "allow_tvm_constantinople")
}
func (dp *DynamicProperties) SetAllowTvmConstantinople(v bool) {
	if v {
		dp.Set("allow_tvm_constantinople", 1)
	} else {
		dp.Set("allow_tvm_constantinople", 0)
	}
}

func (dp *DynamicProperties) AllowTvmSolidity059() bool {
	return dp.readBoolSlot(dpSlotAllowTvmSolidity059, "allow_tvm_solidity059")
}
func (dp *DynamicProperties) SetAllowTvmSolidity059(v bool) {
	if v {
		dp.Set("allow_tvm_solidity059", 1)
	} else {
		dp.Set("allow_tvm_solidity059", 0)
	}
}

func (dp *DynamicProperties) AllowTvmIstanbul() bool {
	return dp.readBoolSlot(dpSlotAllowTvmIstanbul, "allow_tvm_istanbul")
}
func (dp *DynamicProperties) SetAllowTvmIstanbul(v bool) {
	if v {
		dp.Set("allow_tvm_istanbul", 1)
	} else {
		dp.Set("allow_tvm_istanbul", 0)
	}
}

func (dp *DynamicProperties) AllowMarketTransaction() bool {
	return dp.readBoolSlot(dpSlotAllowMarketTransaction, "allow_market_transaction")
}
func (dp *DynamicProperties) SetAllowMarketTransaction(v bool) {
	if v {
		dp.Set("allow_market_transaction", 1)
	} else {
		dp.Set("allow_market_transaction", 0)
	}
}

func (dp *DynamicProperties) AllowTvmFreeze() bool {
	return dp.readBoolSlot(dpSlotAllowTvmFreeze, "allow_tvm_freeze")
}
func (dp *DynamicProperties) SetAllowTvmFreeze(v bool) {
	if v {
		dp.Set("allow_tvm_freeze", 1)
	} else {
		dp.Set("allow_tvm_freeze", 0)
	}
}

// AllowTvmShieldedToken / SetAllowTvmShieldedToken are compatibility wrappers.
// VM precompiles named this historically; java-tron gates them on
// allow_shielded_trc20_transaction (proposal #39). Delegate so the flag
// flips when proposal #39 passes.
func (dp *DynamicProperties) AllowTvmShieldedToken() bool { return dp.AllowShieldedTrc20Transaction() }
func (dp *DynamicProperties) SetAllowTvmShieldedToken(v bool) {
	dp.SetAllowShieldedTrc20Transaction(v)
}

func (dp *DynamicProperties) AllowTvmVote() bool {
	return dp.readBoolSlot(dpSlotAllowTvmVote, "allow_tvm_vote")
}
func (dp *DynamicProperties) SetAllowTvmVote(v bool) {
	if v {
		dp.Set("allow_tvm_vote", 1)
	} else {
		dp.Set("allow_tvm_vote", 0)
	}
}

func (dp *DynamicProperties) AllowPbft() bool {
	return dp.readBoolSlot(dpSlotAllowPbft, "allow_pbft")
}
func (dp *DynamicProperties) SetAllowPbft(v bool) {
	if v {
		dp.Set("allow_pbft", 1)
	} else {
		dp.Set("allow_pbft", 0)
	}
}

// AllowStakingV2 / SetAllowStakingV2 are aliases for AllowNewResourceModel
// (proposal #51, allow_new_resource_model). These are used by the VM precompile
// layer and the secondary TRON_POWER resource checks inside FreezeV2/UnfreezeV2
// actuators. They do NOT gate the top-level StakingV2 operations — that gate is
// SupportUnfreezeDelay() (= unfreeze_delay_days > 0, proposal #70).
func (dp *DynamicProperties) AllowStakingV2() bool     { return dp.AllowNewResourceModel() }
func (dp *DynamicProperties) SetAllowStakingV2(v bool) { dp.SetAllowNewResourceModel(v) }

func (dp *DynamicProperties) AllowTvmLondon() bool {
	return dp.readBoolSlot(dpSlotAllowTvmLondon, "allow_tvm_london")
}
func (dp *DynamicProperties) SetAllowTvmLondon(v bool) {
	if v {
		dp.Set("allow_tvm_london", 1)
	} else {
		dp.Set("allow_tvm_london", 0)
	}
}

func (dp *DynamicProperties) AllowTvmCompatibleEvm() bool {
	return dp.readBoolSlot(dpSlotAllowTvmCompatibleEvm, "allow_tvm_compatible_evm")
}
func (dp *DynamicProperties) SetAllowTvmCompatibleEvm(v bool) {
	if v {
		dp.Set("allow_tvm_compatible_evm", 1)
	} else {
		dp.Set("allow_tvm_compatible_evm", 0)
	}
}

func (dp *DynamicProperties) AllowDynamicEnergy() bool {
	return dp.readBoolSlot(dpSlotAllowDynamicEnergy, "allow_dynamic_energy")
}
func (dp *DynamicProperties) SetAllowDynamicEnergy(v bool) {
	if v {
		dp.Set("allow_dynamic_energy", 1)
	} else {
		dp.Set("allow_dynamic_energy", 0)
	}
}

func (dp *DynamicProperties) AllowTvmBlob() bool {
	return dp.readBoolSlot(dpSlotAllowTvmBlob, "allow_tvm_blob")
}
func (dp *DynamicProperties) SetAllowTvmBlob(v bool) {
	if v {
		dp.Set("allow_tvm_blob", 1)
	} else {
		dp.Set("allow_tvm_blob", 0)
	}
}

func (dp *DynamicProperties) AllowTvmCancun() bool {
	return dp.readBoolSlot(dpSlotAllowTvmCancun, "allow_tvm_cancun")
}
func (dp *DynamicProperties) SetAllowTvmCancun(v bool) {
	if v {
		dp.Set("allow_tvm_cancun", 1)
	} else {
		dp.Set("allow_tvm_cancun", 0)
	}
}

func (dp *DynamicProperties) AllowEnergyAdjustment() bool {
	return dp.readBoolSlot(dpSlotAllowEnergyAdjustment, "allow_energy_adjustment")
}
func (dp *DynamicProperties) SetAllowEnergyAdjustment(v bool) {
	if v {
		dp.Set("allow_energy_adjustment", 1)
	} else {
		dp.Set("allow_energy_adjustment", 0)
	}
}

func (dp *DynamicProperties) FreeNetLimit() int64 {
	return dp.readIntSlot(dpSlotFreeNetLimit, "free_net_limit")
}

func (dp *DynamicProperties) LatestBlockHeaderHash() common.Hash {
	return dp.latestBlockHeaderHash
}

// --- Typed setters ---

func (dp *DynamicProperties) SetNextMaintenanceTime(t int64) {
	dp.Set("next_maintenance_time", t)
}

func (dp *DynamicProperties) SetLatestBlockHeaderNumber(n int64) {
	dp.Set("latest_block_header_number", n)
}

func (dp *DynamicProperties) SetLatestBlockHeaderTimestamp(t int64) {
	dp.Set("latest_block_header_timestamp", t)
}

func (dp *DynamicProperties) SetLatestSolidifiedBlockNum(n int64) {
	dp.Set("latest_solidified_block_num", n)
}

func (dp *DynamicProperties) SetLatestBlockHeaderHash(h common.Hash) {
	if dp.latestBlockHeaderHash == h {
		return
	}
	if len(dp.snapshots) > 0 {
		boundary := dp.snapshots[len(dp.snapshots)-1]
		if !dp.journaledSince(boundary, dynamicHashChange, "") {
			dp.journal = append(dp.journal, dynamicPropertyChange{
				kind:      dynamicHashChange,
				hashValue: dp.latestBlockHeaderHash,
				dirty:     dp.hashDirty,
			})
		}
	}
	dp.latestBlockHeaderHash = h
	dp.hashDirty = true
}

// LatestProposalNum mirrors java-tron `DynamicPropertiesStore.LATEST_PROPOSAL_NUM`:
// the most recently assigned proposal id. Genesis = 0; `ProposalCreate`
// pre-increments to assign each new id.
func (dp *DynamicProperties) LatestProposalNum() int64 {
	return dp.readIntSlot(dpSlotLatestProposalNum, "latest_proposal_num")
}

func (dp *DynamicProperties) SetLatestProposalNum(id int64) {
	dp.Set("latest_proposal_num", id)
}

// TokenIdNum mirrors java-tron `DynamicPropertiesStore.TOKEN_ID_NUM`:
// the most recently assigned TRC10 token id. Genesis = 1_000_000;
// `AssetIssueActuator` pre-increments to assign each new id.
func (dp *DynamicProperties) TokenIdNum() int64 {
	return dp.readIntSlot(dpSlotTokenIdNum, "token_id_num")
}

func (dp *DynamicProperties) SetTokenIdNum(id int64) { dp.Set("token_id_num", id) }

// LatestExchangeNum mirrors java-tron `DynamicPropertiesStore.LATEST_EXCHANGE_NUM`:
// the most recently assigned exchange id. Genesis = 0;
// `ExchangeCreateActuator` pre-increments to assign each new id.
func (dp *DynamicProperties) LatestExchangeNum() int64 {
	return dp.readIntSlot(dpSlotLatestExchangeNum, "latest_exchange_num")
}

func (dp *DynamicProperties) SetLatestExchangeNum(id int64) { dp.Set("latest_exchange_num", id) }

// AssetIssueFee returns the fee (in SUN) required to issue a TRC10 token.
func (dp *DynamicProperties) AssetIssueFee() int64 {
	return dp.readIntSlot(dpSlotAssetIssueFee, "asset_issue_fee")
}

// ExchangeCreateFee returns the fee (in SUN) required to create a DEX exchange.
// Matches java-tron DynamicPropertiesStore.getExchangeCreateFee (default 1024 TRX).
func (dp *DynamicProperties) ExchangeCreateFee() int64 {
	return dp.readIntSlot(dpSlotExchangeCreateFee, "exchange_create_fee")
}

// SetExchangeCreateFee updates the exchange creation fee.
func (dp *DynamicProperties) SetExchangeCreateFee(fee int64) { dp.Set("exchange_create_fee", fee) }

// ExchangeBalanceLimit returns the maximum per-token balance an exchange may hold.
// Matches java-tron DynamicPropertiesStore.getExchangeBalanceLimit (default 1e15).
func (dp *DynamicProperties) ExchangeBalanceLimit() int64 {
	return dp.readIntSlot(dpSlotExchangeBalanceLimit, "exchange_balance_limit")
}

// SetExchangeBalanceLimit updates the exchange balance limit.
func (dp *DynamicProperties) SetExchangeBalanceLimit(limit int64) {
	dp.Set("exchange_balance_limit", limit)
}

// AccountUpgradeCost returns the fee (in SUN) to upgrade an account to witness.
func (dp *DynamicProperties) AccountUpgradeCost() int64 {
	return dp.readIntSlot(dpSlotAccountUpgradeCost, "account_upgrade_cost")
}

// ForbidTransferToContract returns true if TRX/TRC10 transfers to smart contracts are forbidden.
func (dp *DynamicProperties) ForbidTransferToContract() bool {
	return dp.readBoolSlot(dpSlotForbidTransferToContract, "forbid_transfer_to_contract")
}

// UpdateAccountPermissionFee returns the fee (in SUN) to update account permissions.
func (dp *DynamicProperties) UpdateAccountPermissionFee() int64 {
	return dp.readIntSlot(dpSlotUpdateAccountPermissionFee, "update_account_permission_fee")
}

// TotalSignNum returns the maximum total number of keys across all permissions.
func (dp *DynamicProperties) TotalSignNum() int64 {
	return dp.readIntSlot(dpSlotTotalSignNum, "total_sign_num")
}

// ProposalExpireTime returns the proposal expiration window in milliseconds (default 3 days).
func (dp *DynamicProperties) ProposalExpireTime() int64 {
	return dp.ProposalExpireTimeForNetwork(false)
}

// ProposalExpireTimeForNetwork returns the proposal expiration window in
// milliseconds, falling back to Nile's 600,000 ms (10 min) or Mainnet's
// 259,200,000 ms (3 days) when the stored slot is outside (0, 31_536_003_000).
func (dp *DynamicProperties) ProposalExpireTimeForNetwork(isNile bool) int64 {
	v := dp.readIntSlot(dpSlotProposalExpireTime, "proposal_expire_time")
	if v <= 0 || v >= 31_536_003_000 {
		if isNile {
			return 600_000
		}
		return defaultProps["proposal_expire_time"]
	}
	return v
}

// AllowShieldedTransaction returns true if shielded (Sapling) transactions are enabled.
func (dp *DynamicProperties) AllowShieldedTransaction() bool {
	return dp.readBoolSlot(dpSlotAllowShieldedTransaction, "allow_shielded_transaction")
}
func (dp *DynamicProperties) SetAllowShieldedTransaction(v bool) {
	if v {
		dp.Set("allow_shielded_transaction", 1)
	} else {
		dp.Set("allow_shielded_transaction", 0)
	}
}

// ZenTokenID returns the TRC10 token ID of the ZEN token (default 1000016).
func (dp *DynamicProperties) ZenTokenID() int64 {
	return dp.readIntSlot(dpSlotZenTokenID, "zen_token_id")
}

// TotalShieldedPoolValue returns the total ZEN value currently held in the shielded pool.
func (dp *DynamicProperties) TotalShieldedPoolValue() int64 {
	return dp.readIntSlot(dpSlotTotalShieldedPoolValue, "total_shielded_pool_value")
}

// AdjustTotalShieldedPoolValue adds delta to the total shielded pool value.
func (dp *DynamicProperties) AdjustTotalShieldedPoolValue(delta int64) {
	dp.Set("total_shielded_pool_value", dp.readIntSlot(dpSlotTotalShieldedPoolValue, "total_shielded_pool_value")+delta)
}

// ShieldedTransactionFee returns the fee (in ZEN smallest unit) for a shielded transaction.
func (dp *DynamicProperties) ShieldedTransactionFee() int64 {
	return dp.readIntSlot(dpSlotShieldedTransactionFee, "shielded_transaction_fee")
}

// ShieldedTransactionCreateAccountFee returns the fee when a shielded tx creates a new account.
func (dp *DynamicProperties) ShieldedTransactionCreateAccountFee() int64 {
	return dp.readIntSlot(dpSlotShieldedTransactionCreateAccountFee, "shielded_transaction_create_account_fee")
}

// All returns a read-only copy of all dynamic properties.
func (dp *DynamicProperties) All() map[string]int64 {
	dp.ensureAllLazyInt()
	result := make(map[string]int64, len(dp.props))
	for k, v := range dp.props {
		result[k] = v
	}
	return result
}

// Snapshot returns an ID that can be passed to RevertToSnapshot or
// CommitSnapshot. Changes are journaled lazily, so taking a snapshot allocates
// no maps and rollback work is proportional to the number of changed keys.
func (dp *DynamicProperties) Snapshot() int {
	id := len(dp.snapshots)
	dp.snapshots = append(dp.snapshots, len(dp.journal))
	return id
}

// SnapshotChanged reports whether a real dynamic-property mutation was
// journaled since snapshot id. Callers must query it before CommitSnapshot:
// committing a nested transaction compacts duplicate property pre-images into
// the parent block snapshot, which intentionally loses the per-transaction
// boundary. This observation is read-only and does not affect rollback.
func (dp *DynamicProperties) SnapshotChanged(id int) bool {
	return dp != nil && id >= 0 && id < len(dp.snapshots) && len(dp.journal) > dp.snapshots[id]
}

// RevertToSnapshot restores every dynamic-property mutation made since id.
// Like StateDB.RevertToSnapshot, it also discards id and all snapshots nested
// inside it.
func (dp *DynamicProperties) RevertToSnapshot(id int) {
	if id < 0 || id >= len(dp.snapshots) {
		return
	}
	journalLen := dp.snapshots[id]
	for i := len(dp.journal) - 1; i >= journalLen; i-- {
		change := dp.journal[i]
		switch change.kind {
		case dynamicIntChange:
			if change.existed {
				dp.props[change.key] = change.intValue
				dp.syncIntSlot(change.key, change.intValue)
			} else {
				delete(dp.props, change.key)
				dp.syncIntSlot(change.key, 0)
			}
			if change.dirty {
				dp.dirty[change.key] = struct{}{}
			} else {
				delete(dp.dirty, change.key)
			}
		case dynamicStringChange:
			if change.existed {
				dp.stringProps[change.key] = change.stringValue
			} else {
				delete(dp.stringProps, change.key)
			}
			if change.dirty {
				dp.stringDirty[change.key] = struct{}{}
			} else {
				delete(dp.stringDirty, change.key)
			}
		case dynamicHashChange:
			dp.latestBlockHeaderHash = change.hashValue
			dp.hashDirty = change.dirty
		}
	}
	clear(dp.journal[journalLen:])
	dp.journal = dp.journal[:journalLen]
	dp.snapshots = dp.snapshots[:id]
}

// CommitSnapshot accepts the changes made since id. When id is the outermost
// snapshot the undo log is no longer reachable and is cleared. Committing a
// nested transaction snapshot merges its first-touch pre-images into the
// parent, so the enclosing block can still roll back without retaining one
// copy of the same property pre-image per successful transaction.
func (dp *DynamicProperties) CommitSnapshot(id int) {
	if id < 0 || id >= len(dp.snapshots) {
		return
	}
	// Snapshots are committed from the inside out. Refuse to remove a marker
	// that still has live children, since their index IDs would otherwise move.
	if id != len(dp.snapshots)-1 {
		return
	}
	if id == 0 {
		clear(dp.journal)
		dp.journal = dp.journal[:0]
		dp.snapshots = dp.snapshots[:0]
		return
	}
	// Once the child commits, only the parent's earliest pre-image for each
	// property is needed to roll back the enclosing snapshot. Compact the child
	// segment in place: retain properties first touched by the child, discard
	// later pre-images for properties the parent already journals. The DP key
	// set is small, so the bounded linear scan avoids allocating a map on every
	// transaction commit.
	parentBoundary := dp.snapshots[id-1]
	childBoundary := dp.snapshots[id]
	write := childBoundary
	for i := childBoundary; i < len(dp.journal); i++ {
		change := dp.journal[i]
		redundant := false
		for j := parentBoundary; j < write; j++ {
			if sameDynamicProperty(dp.journal[j], change) {
				redundant = true
				break
			}
		}
		if !redundant {
			dp.journal[write] = change
			write++
		}
	}
	clear(dp.journal[write:])
	dp.journal = dp.journal[:write]
	dp.snapshots = dp.snapshots[:id]
}

// ---------------------------------------------------------------------------
// M1.1 backfilled accessors.
//
// These mirror java-tron's DynamicPropertiesStore getter/setter names; the
// backing string keys are enforced by dynamic_properties_fixture_test.go.
// Behaviour coupled to these flags (adaptive energy recalc, reward v2,
// dynamic energy scaling, storage rent, ...) is out of M1.1 scope — see
// M1.4–M1.8 of PLAN.md.
// ---------------------------------------------------------------------------

func boolSet(dp *DynamicProperties, key string, v bool) {
	if v {
		dp.Set(key, 1)
	} else {
		dp.Set(key, 0)
	}
}

// Numeric params.

func (dp *DynamicProperties) AdaptiveResourceLimitMultiplier() int64 {
	return dp.readIntSlot(dpSlotAdaptiveResourceLimitMultiplier, "adaptive_resource_limit_multiplier")
}
func (dp *DynamicProperties) SetAdaptiveResourceLimitMultiplier(v int64) {
	dp.Set("adaptive_resource_limit_multiplier", v)
}

func (dp *DynamicProperties) AdaptiveResourceLimitTargetRatio() int64 {
	return dp.readIntSlot(dpSlotAdaptiveResourceLimitTargetRatio, "adaptive_resource_limit_target_ratio")
}
func (dp *DynamicProperties) SetAdaptiveResourceLimitTargetRatio(v int64) {
	dp.Set("adaptive_resource_limit_target_ratio", v)
}

func (dp *DynamicProperties) TotalEnergyLimit() int64 {
	return dp.readIntSlot(dpSlotTotalEnergyLimit, "total_energy_limit")
}

// SetTotalEnergyLimit mirrors java-tron's saveTotalEnergyLimit2 (proposal #19):
// updates the base limit, recomputes targetLimit, and (only when adaptive
// energy is OFF) also sets currentLimit to match.
func (dp *DynamicProperties) SetTotalEnergyLimit(v int64) {
	dp.Set("total_energy_limit", v)
	ratio := dp.AdaptiveResourceLimitTargetRatio()
	if ratio > 0 {
		dp.SetTotalEnergyTargetLimit(v / ratio)
	}
	if !dp.AllowAdaptiveEnergy() {
		dp.SetTotalEnergyCurrentLimit(v)
	}
}

// SetTotalEnergyLimitV1 mirrors java-tron's deprecated saveTotalEnergyLimit
// (proposal #17). Updates the base limit and recomputes targetLimit only;
// does NOT touch currentLimit. #17 has been fork-locked since VERSION_3_2_2
// (proposal validator rejects new #17 proposals on mainnet), so this
// setter exists for early replay / private chains only.
func (dp *DynamicProperties) SetTotalEnergyLimitV1(v int64) {
	dp.Set("total_energy_limit", v)
	ratio := dp.AdaptiveResourceLimitTargetRatio()
	if ratio > 0 {
		dp.SetTotalEnergyTargetLimit(v / ratio)
	}
}

func (dp *DynamicProperties) TotalEnergyTargetLimit() int64 {
	return dp.readIntSlot(dpSlotTotalEnergyTargetLimit, "total_energy_target_limit")
}
func (dp *DynamicProperties) SetTotalEnergyTargetLimit(v int64) {
	dp.Set("total_energy_target_limit", v)
}

func (dp *DynamicProperties) TotalEnergyAverageUsage() int64 {
	return dp.readIntSlot(dpSlotTotalEnergyAverageUsage, "total_energy_average_usage")
}
func (dp *DynamicProperties) SetTotalEnergyAverageUsage(v int64) {
	dp.Set("total_energy_average_usage", v)
}

func (dp *DynamicProperties) DynamicEnergyIncreaseFactor() int64 {
	return dp.readIntSlot(dpSlotDynamicEnergyIncreaseFactor, "dynamic_energy_increase_factor")
}
func (dp *DynamicProperties) SetDynamicEnergyIncreaseFactor(v int64) {
	dp.Set("dynamic_energy_increase_factor", v)
}

func (dp *DynamicProperties) DynamicEnergyMaxFactor() int64 {
	return dp.readIntSlot(dpSlotDynamicEnergyMaxFactor, "dynamic_energy_max_factor")
}
func (dp *DynamicProperties) SetDynamicEnergyMaxFactor(v int64) {
	dp.Set("dynamic_energy_max_factor", v)
}

func (dp *DynamicProperties) DynamicEnergyThreshold() int64 {
	return dp.readIntSlot(dpSlotDynamicEnergyThreshold, "dynamic_energy_threshold")
}
func (dp *DynamicProperties) SetDynamicEnergyThreshold(v int64) {
	dp.Set("dynamic_energy_threshold", v)
}

func (dp *DynamicProperties) MarketCancelFee() int64 {
	return dp.readIntSlot(dpSlotMarketCancelFee, "market_cancel_fee")
}
func (dp *DynamicProperties) SetMarketCancelFee(v int64) {
	dp.Set("market_cancel_fee", v)
}

func (dp *DynamicProperties) MarketSellFee() int64 {
	return dp.readIntSlot(dpSlotMarketSellFee, "market_sell_fee")
}
func (dp *DynamicProperties) SetMarketSellFee(v int64) {
	dp.Set("market_sell_fee", v)
}

func (dp *DynamicProperties) MarketQuantityLimit() int64 {
	return dp.readIntSlot(dpSlotMarketQuantityLimit, "market_quantity_limit")
}
func (dp *DynamicProperties) SetMarketQuantityLimit(v int64) {
	dp.Set("market_quantity_limit", v)
}

func (dp *DynamicProperties) MaxCreateAccountTxSize() int64 {
	return dp.readIntSlot(dpSlotMaxCreateAccountTxSize, "max_create_account_tx_size")
}
func (dp *DynamicProperties) SetMaxCreateAccountTxSize(v int64) {
	dp.Set("max_create_account_tx_size", v)
}

func (dp *DynamicProperties) MaxDelegateLockPeriod() int64 {
	return dp.readIntSlot(dpSlotMaxDelegateLockPeriod, "max_delegate_lock_period")
}
func (dp *DynamicProperties) SetMaxDelegateLockPeriod(v int64) {
	dp.Set("max_delegate_lock_period", v)
}

// SupportMaxDelegateLockPeriod mirrors java-tron
// `DynamicPropertiesStore.supportMaxDelegateLockPeriod`: contract-supplied
// lockPeriod is honored only after proposal #78 (raises max_delegate_lock_period
// above the bootstrap default of `DelegatePeriod/BlockProducedInterval` = 86400
// blocks) AND proposal #70 (unfreeze_delay_days > 0) have both activated.
func (dp *DynamicProperties) SupportMaxDelegateLockPeriod() bool {
	return dp.MaxDelegateLockPeriod() > params.DelegatePeriod/params.BlockProducedInterval &&
		dp.UnfreezeDelayDays() > 0
}

func (dp *DynamicProperties) MaxFeeLimit() int64 {
	return dp.readIntSlot(dpSlotMaxFeeLimit, "max_fee_limit")
}
func (dp *DynamicProperties) SetMaxFeeLimit(v int64) { dp.Set("max_fee_limit", v) }

func (dp *DynamicProperties) BurnTrxAmount() int64 {
	return dp.readIntSlot(dpSlotBurnTrxAmount, "burn_trx_amount")
}

// AddBurnTrx accumulates burned TRX (in SUN). Only called when AllowBlackholeOptimization
// is active; mirrors java-tron DynamicPropertiesStore.burnTrx.
func (dp *DynamicProperties) AddBurnTrx(amount int64) {
	if amount <= 0 {
		return
	}
	dp.addCommutativeInt("burn_trx_amount", amount)
}

func (dp *DynamicProperties) MemoFee() int64 {
	return dp.readIntSlot(dpSlotMemoFee, "memo_fee")
}
func (dp *DynamicProperties) SetMemoFee(v int64) { dp.Set("memo_fee", v) }

func (dp *DynamicProperties) MultiSignFee() int64 {
	return dp.readIntSlot(dpSlotMultiSignFee, "multi_sign_fee")
}
func (dp *DynamicProperties) SetMultiSignFee(v int64) { dp.Set("multi_sign_fee", v) }

func (dp *DynamicProperties) Witness127PayPerBlock() int64 {
	return dp.readIntSlot(dpSlotWitness127PayPerBlock, "witness_127_pay_per_block")
}
func (dp *DynamicProperties) SetWitness127PayPerBlock(v int64) {
	dp.Set("witness_127_pay_per_block", v)
}

// Boolean / integer flag params.

func (dp *DynamicProperties) AllowAccountAssetOptimization() bool {
	return dp.readBoolSlot(dpSlotAllowAccountAssetOptimization, "allow_account_asset_optimization")
}
func (dp *DynamicProperties) SetAllowAccountAssetOptimization(v bool) {
	boolSet(dp, "allow_account_asset_optimization", v)
}

func (dp *DynamicProperties) AllowAccountStateRoot() bool {
	return dp.readBoolSlot(dpSlotAllowAccountStateRoot, "allow_account_state_root")
}
func (dp *DynamicProperties) SetAllowAccountStateRoot(v bool) {
	boolSet(dp, "allow_account_state_root", v)
}

func (dp *DynamicProperties) AllowAssetOptimization() bool {
	return dp.readBoolSlot(dpSlotAllowAssetOptimization, "allow_asset_optimization")
}
func (dp *DynamicProperties) SetAllowAssetOptimization(v bool) {
	boolSet(dp, "allow_asset_optimization", v)
}

func (dp *DynamicProperties) AllowCancelAllUnfreezeV2() bool {
	return dp.readBoolSlot(dpSlotAllowCancelAllUnfreezeV2, "allow_cancel_all_unfreeze_v2")
}
func (dp *DynamicProperties) SetAllowCancelAllUnfreezeV2(v bool) {
	boolSet(dp, "allow_cancel_all_unfreeze_v2", v)
}

func (dp *DynamicProperties) AllowCreationOfContracts() bool {
	return dp.readBoolSlot(dpSlotAllowCreationOfContracts, "allow_creation_of_contracts")
}
func (dp *DynamicProperties) SetAllowCreationOfContracts(v bool) {
	boolSet(dp, "allow_creation_of_contracts", v)
}

func (dp *DynamicProperties) AllowDelegateOptimization() bool {
	return dp.readBoolSlot(dpSlotAllowDelegateOptimization, "allow_delegate_optimization")
}
func (dp *DynamicProperties) SetAllowDelegateOptimization(v bool) {
	boolSet(dp, "allow_delegate_optimization", v)
}

func (dp *DynamicProperties) AllowHigherLimitForMaxCpuTimeOfOneTx() bool {
	return dp.readBoolSlot(dpSlotAllowHigherLimitForMaxCpuTimeOfOneTx, "allow_higher_limit_for_max_cpu_time_of_one_tx")
}
func (dp *DynamicProperties) SetAllowHigherLimitForMaxCpuTimeOfOneTx(v bool) {
	boolSet(dp, "allow_higher_limit_for_max_cpu_time_of_one_tx", v)
}

func (dp *DynamicProperties) AllowNewReward() bool {
	return dp.readIntSlot(dpSlotAllowNewReward, "allow_new_reward") == 1
}
func (dp *DynamicProperties) SetAllowNewReward(v bool) {
	boolSet(dp, "allow_new_reward", v)
}

func (dp *DynamicProperties) AllowOldRewardOpt() bool {
	return dp.readBoolSlot(dpSlotAllowOldRewardOpt, "allow_old_reward_opt")
}
func (dp *DynamicProperties) SetAllowOldRewardOpt(v bool) {
	boolSet(dp, "allow_old_reward_opt", v)
}

func (dp *DynamicProperties) CurrentCycleNumber() int64 {
	return dp.readIntSlot(dpSlotCurrentCycleNumber, "current_cycle_number")
}
func (dp *DynamicProperties) SetCurrentCycleNumber(v int64) {
	dp.Set("current_cycle_number", v)
}

// NewRewardAlgorithmEffectiveCycle returns the cycle at which the VI-based
// reward algorithm takes over. Defaults to math.MaxInt64 (disabled) until
// the proposal activates; then set by proposal application to the current
// cycle + 1.
func (dp *DynamicProperties) NewRewardAlgorithmEffectiveCycle() int64 {
	return dp.readIntSlot(dpSlotNewRewardAlgorithmEffectiveCycle, "new_reward_algorithm_effective_cycle")
}

// SetNewRewardAlgorithmEffectiveCycle writes v unconditionally.
// Tests and rare migration paths use this; ordinary proposal application
// MUST go through SaveNewRewardAlgorithmEffectiveCycle so the one-shot
// guard mirrors java-tron.
func (dp *DynamicProperties) SetNewRewardAlgorithmEffectiveCycle(v int64) {
	dp.Set("new_reward_algorithm_effective_cycle", v)
}

// SaveNewRewardAlgorithmEffectiveCycle is the proposal-side entry point.
// Mirrors java-tron DynamicPropertiesStore.saveNewRewardAlgorithmEffectiveCycle:
// only writes (currentCycle+1) if the cycle is still Long.MAX_VALUE
// (i.e. unset). Proposals #59 (ALLOW_TVM_VOTE) and #67 (ALLOW_NEW_REWARD)
// both call this — whichever activates first locks the cycle, and the
// second call is a no-op.
func (dp *DynamicProperties) SaveNewRewardAlgorithmEffectiveCycle() {
	if dp.NewRewardAlgorithmEffectiveCycle() != 9_223_372_036_854_775_807 {
		return
	}
	dp.Set("new_reward_algorithm_effective_cycle", dp.CurrentCycleNumber()+1)
}

// UseNewRewardAlgorithm mirrors java-tron's useNewRewardAlgorithm:
// true once the effective cycle has been set (i.e., != MaxInt64).
func (dp *DynamicProperties) UseNewRewardAlgorithm() bool {
	return dp.NewRewardAlgorithmEffectiveCycle() != 9_223_372_036_854_775_807
}

// AllowBlackHoleOptimization mirrors java-tron's getAllowBlackHoleOptimization
// (DP key ALLOW_BLACKHOLE_OPTIMIZATION). Note: the /wallet/getchainparameters
// HTTP API still exposes this value under the legacy label
// "getAllowOptimizeBlackHole" for SDK compatibility (see Wallet.java:1354).
func (dp *DynamicProperties) AllowBlackHoleOptimization() bool {
	return dp.readBoolSlot(dpSlotAllowBlackHoleOptimization, "allow_blackhole_optimization")
}
func (dp *DynamicProperties) SetAllowBlackHoleOptimization(v bool) {
	boolSet(dp, "allow_blackhole_optimization", v)
}

func (dp *DynamicProperties) AllowOptimizedReturnValueOfChainId() bool {
	return dp.readBoolSlot(dpSlotAllowOptimizedReturnValueOfChainId, "allow_optimized_return_value_of_chain_id")
}
func (dp *DynamicProperties) SetAllowOptimizedReturnValueOfChainId(v bool) {
	boolSet(dp, "allow_optimized_return_value_of_chain_id", v)
}

func (dp *DynamicProperties) AllowProtoFilterNum() int64 {
	return dp.readIntSlot(dpSlotAllowProtoFilterNum, "allow_proto_filter_num")
}
func (dp *DynamicProperties) SetAllowProtoFilterNum(v int64) {
	dp.Set("allow_proto_filter_num", v)
}

func (dp *DynamicProperties) AllowShieldedTrc20Transaction() bool {
	return dp.readBoolSlot(dpSlotAllowShieldedTrc20Transaction, "allow_shielded_trc20_transaction")
}
func (dp *DynamicProperties) SetAllowShieldedTrc20Transaction(v bool) {
	boolSet(dp, "allow_shielded_trc20_transaction", v)
}

func (dp *DynamicProperties) AllowStrictMath() bool {
	return dp.readBoolSlot(dpSlotAllowStrictMath, "allow_strict_math")
}
func (dp *DynamicProperties) SetAllowStrictMath(v bool) {
	boolSet(dp, "allow_strict_math", v)
}

func (dp *DynamicProperties) AllowTransactionFeePool() bool {
	return dp.readBoolSlot(dpSlotAllowTransactionFeePool, "allow_transaction_fee_pool")
}
func (dp *DynamicProperties) SetAllowTransactionFeePool(v bool) {
	boolSet(dp, "allow_transaction_fee_pool", v)
}

func (dp *DynamicProperties) AllowTvmOsaka() bool {
	return dp.readBoolSlot(dpSlotAllowTvmOsaka, "allow_tvm_osaka")
}
func (dp *DynamicProperties) SetAllowTvmOsaka(v bool) {
	boolSet(dp, "allow_tvm_osaka", v)
}

func (dp *DynamicProperties) AllowTvmPrague() bool {
	return dp.readBoolSlot(dpSlotAllowTvmPrague, "allow_tvm_prague")
}
func (dp *DynamicProperties) SetAllowTvmPrague(v bool) {
	boolSet(dp, "allow_tvm_prague", v)
}

func (dp *DynamicProperties) BlockHashHistoryInstalled() bool {
	return dp.readBoolSlot(dpSlotBlockHashHistoryInstalled, "block_hash_history_installed")
}
func (dp *DynamicProperties) SetBlockHashHistoryInstalled(v bool) {
	boolSet(dp, "block_hash_history_installed", v)
}

func (dp *DynamicProperties) AllowTvmSelfdestructRestriction() bool {
	return dp.readBoolSlot(dpSlotAllowTvmSelfdestructRestriction, "allow_tvm_selfdestruct_restriction")
}
func (dp *DynamicProperties) SetAllowTvmSelfdestructRestriction(v bool) {
	boolSet(dp, "allow_tvm_selfdestruct_restriction", v)
}

func (dp *DynamicProperties) AllowTvmShanghai() bool {
	return dp.readBoolSlot(dpSlotAllowTvmShanghai, "allow_tvm_shanghai")
}
func (dp *DynamicProperties) SetAllowTvmShanghai(v bool) {
	boolSet(dp, "allow_tvm_shanghai", v)
}

func (dp *DynamicProperties) AllowUpdateAccountName() bool {
	return dp.readBoolSlot(dpSlotAllowUpdateAccountName, "allow_update_account_name")
}
func (dp *DynamicProperties) SetAllowUpdateAccountName(v bool) {
	boolSet(dp, "allow_update_account_name", v)
}

func (dp *DynamicProperties) ConsensusLogicOptimization() bool {
	return dp.readBoolSlot(dpSlotConsensusLogicOptimization, "consensus_logic_optimization")
}
func (dp *DynamicProperties) SetConsensusLogicOptimization(v bool) {
	boolSet(dp, "consensus_logic_optimization", v)
}

func (dp *DynamicProperties) AllowHardenResourceCalculation() bool {
	return dp.readBoolSlot(dpSlotAllowHardenResourceCalculation, "allow_harden_resource_calculation")
}
func (dp *DynamicProperties) SetAllowHardenResourceCalculation(v bool) {
	boolSet(dp, "allow_harden_resource_calculation", v)
}

func (dp *DynamicProperties) AllowHardenExchangeCalculation() bool {
	return dp.readBoolSlot(dpSlotAllowHardenExchangeCalculation, "allow_harden_exchange_calculation")
}
func (dp *DynamicProperties) SetAllowHardenExchangeCalculation(v bool) {
	boolSet(dp, "allow_harden_exchange_calculation", v)
}

func (dp *DynamicProperties) AllowFnDsa512() bool {
	return dp.readBoolSlot(dpSlotAllowFnDsa512, "allow_fn_dsa_512")
}
func (dp *DynamicProperties) SetAllowFnDsa512(v bool) {
	boolSet(dp, "allow_fn_dsa_512", v)
}

func (dp *DynamicProperties) AllowMlDsa44() bool {
	return dp.readBoolSlot(dpSlotAllowMlDsa44, "allow_ml_dsa_44")
}
func (dp *DynamicProperties) SetAllowMlDsa44(v bool) {
	boolSet(dp, "allow_ml_dsa_44", v)
}

// AllowPQSignatures reports whether the chain interprets PQAuthSig protobuf
// fields as signatures. Before either PQ proposal activates, those field
// numbers are unknown to legacy java-tron and must remain semantically inert:
// historical transactions may carry empty unknown fields at those tags.
func (dp *DynamicProperties) AllowPQSignatures() bool {
	return dp != nil && (dp.AllowFnDsa512() || dp.AllowMlDsa44())
}

// RemoveThePowerOfTheGr mirrors java-tron's getRemoveThePowerOfTheGr,
// which stores 0 (initial) or -1 (executed) — it is not a classic bool.
func (dp *DynamicProperties) RemoveThePowerOfTheGr() int64 {
	return dp.readIntSlot(dpSlotRemoveThePowerOfTheGr, "remove_the_power_of_the_gr")
}
func (dp *DynamicProperties) SetRemoveThePowerOfTheGr(v int64) {
	dp.Set("remove_the_power_of_the_gr", v)
}

// M1.6: storage market — dormant on mainnet (feature never activated).
// Keys are initialized to java-tron defaults and never modified at runtime.

func (dp *DynamicProperties) TotalStoragePool() int64 {
	return dp.readIntSlot(dpSlotTotalStoragePool, "total_storage_pool")
}
func (dp *DynamicProperties) SetTotalStoragePool(v int64) {
	dp.Set("total_storage_pool", v)
}

func (dp *DynamicProperties) TotalStorageTax() int64 {
	return dp.readIntSlot(dpSlotTotalStorageTax, "total_storage_tax")
}
func (dp *DynamicProperties) SetTotalStorageTax(v int64) {
	dp.Set("total_storage_tax", v)
}

func (dp *DynamicProperties) TotalStorageReserved() int64 {
	return dp.readIntSlot(dpSlotTotalStorageReserved, "total_storage_reserved")
}
func (dp *DynamicProperties) SetTotalStorageReserved(v int64) {
	dp.Set("total_storage_reserved", v)
}

func (dp *DynamicProperties) StorageExchangeTaxRate() int64 {
	return dp.readIntSlot(dpSlotStorageExchangeTaxRate, "storage_exchange_tax_rate")
}
func (dp *DynamicProperties) SetStorageExchangeTaxRate(v int64) {
	dp.Set("storage_exchange_tax_rate", v)
}

// §1.6: freeze/supply/bandwidth/accounting accessors.

func (dp *DynamicProperties) MaxFrozenTime() int64 {
	return dp.readIntSlot(dpSlotMaxFrozenTime, "max_frozen_time")
}
func (dp *DynamicProperties) SetMaxFrozenTime(v int64) {
	dp.Set("max_frozen_time", v)
}

func (dp *DynamicProperties) MinFrozenTime() int64 {
	return dp.readIntSlot(dpSlotMinFrozenTime, "min_frozen_time")
}
func (dp *DynamicProperties) SetMinFrozenTime(v int64) {
	dp.Set("min_frozen_time", v)
}

func (dp *DynamicProperties) MaxFrozenSupplyNumber() int64 {
	return dp.readIntSlot(dpSlotMaxFrozenSupplyNumber, "max_frozen_supply_number")
}
func (dp *DynamicProperties) SetMaxFrozenSupplyNumber(v int64) {
	dp.Set("max_frozen_supply_number", v)
}

func (dp *DynamicProperties) MaxFrozenSupplyTime() int64 {
	return dp.readIntSlot(dpSlotMaxFrozenSupplyTime, "max_frozen_supply_time")
}
func (dp *DynamicProperties) SetMaxFrozenSupplyTime(v int64) {
	dp.Set("max_frozen_supply_time", v)
}

func (dp *DynamicProperties) MinFrozenSupplyTime() int64 {
	return dp.readIntSlot(dpSlotMinFrozenSupplyTime, "min_frozen_supply_time")
}
func (dp *DynamicProperties) SetMinFrozenSupplyTime(v int64) {
	dp.Set("min_frozen_supply_time", v)
}

func (dp *DynamicProperties) WitnessAllowanceFrozenTime() int64 {
	return dp.readIntSlot(dpSlotWitnessAllowanceFrozenTime, "witness_allowance_frozen_time")
}
func (dp *DynamicProperties) SetWitnessAllowanceFrozenTime(v int64) {
	dp.Set("witness_allowance_frozen_time", v)
}

func (dp *DynamicProperties) OneDayNetLimit() int64 {
	return dp.readIntSlot(dpSlotOneDayNetLimit, "one_day_net_limit")
}
func (dp *DynamicProperties) SetOneDayNetLimit(v int64) {
	dp.Set("one_day_net_limit", v)
}

func (dp *DynamicProperties) PublicNetLimit() int64 {
	return dp.readIntSlot(dpSlotPublicNetLimit, "public_net_limit")
}
func (dp *DynamicProperties) SetPublicNetLimit(v int64) {
	dp.Set("public_net_limit", v)
}

func (dp *DynamicProperties) PublicNetUsage() int64 {
	return dp.readIntSlot(dpSlotPublicNetUsage, "public_net_usage")
}
func (dp *DynamicProperties) SetPublicNetUsage(v int64) {
	dp.Set("public_net_usage", v)
}

func (dp *DynamicProperties) PublicNetTime() int64 {
	return dp.readIntSlot(dpSlotPublicNetTime, "public_net_time")
}
func (dp *DynamicProperties) SetPublicNetTime(v int64) {
	dp.Set("public_net_time", v)
}

func (dp *DynamicProperties) TransactionFeePool() int64 {
	return dp.readIntSlot(dpSlotTransactionFeePool, "transaction_fee_pool")
}
func (dp *DynamicProperties) SetTransactionFeePool(v int64) {
	dp.Set("transaction_fee_pool", v)
}

// AddTransactionFeePool accumulates `amount` (in SUN) into the per-block
// transaction fee pool. Mirrors java-tron's
// DynamicPropertiesStore.addTransactionFeePool, which is invoked from
// ReceiptCapsule.payEnergyBill (and BandwidthProcessor.consume*) whenever
// `supportTransactionFeePool` is active and the contract result is not
// OUT_OF_TIME. Manager.payReward pays the block witness the current
// transaction-fee-pool share once per block, then subtracts that share from
// this property.
func (dp *DynamicProperties) AddTransactionFeePool(amount int64) {
	if amount <= 0 {
		return
	}
	dp.addCommutativeInt("transaction_fee_pool", amount)
}

func (dp *DynamicProperties) TotalTransactionCost() int64 {
	return dp.readIntSlot(dpSlotTotalTransactionCost, "total_transaction_cost")
}
func (dp *DynamicProperties) SetTotalTransactionCost(v int64) {
	dp.Set("total_transaction_cost", v)
}
func (dp *DynamicProperties) AddTotalTransactionCost(amount int64) {
	if amount == 0 {
		return
	}
	dp.addCommutativeInt("total_transaction_cost", amount)
}

func (dp *DynamicProperties) TotalCreateAccountCost() int64 {
	return dp.readIntSlot(dpSlotTotalCreateAccountCost, "total_create_account_cost")
}
func (dp *DynamicProperties) SetTotalCreateAccountCost(v int64) {
	dp.Set("total_create_account_cost", v)
}
func (dp *DynamicProperties) AddTotalCreateAccountCost(amount int64) {
	if amount == 0 {
		return
	}
	dp.addCommutativeInt("total_create_account_cost", amount)
}

// TotalCreateWitnessCost returns the cumulative TRX (in SUN) burned to upgrade
// accounts to witnesses. Mirrors java-tron TOTAL_CREATE_WITNESS_FEE (note the
// java DB key string is "TOTAL_CREATE_WITNESS_FEE" while the constant is
// TOTAL_CREATE_WITNESS_COST).
func (dp *DynamicProperties) TotalCreateWitnessCost() int64 {
	return dp.readIntSlot(dpSlotTotalCreateWitnessCost, "total_create_witness_cost")
}
func (dp *DynamicProperties) SetTotalCreateWitnessCost(v int64) {
	dp.Set("total_create_witness_cost", v)
}
func (dp *DynamicProperties) AddTotalCreateWitnessCost(amount int64) {
	if amount == 0 {
		return
	}
	dp.addCommutativeInt("total_create_witness_cost", amount)
}

func (dp *DynamicProperties) BlockFilledSlotsIndex() int64 {
	return dp.readIntSlot(dpSlotBlockFilledSlotsIndex, "block_filled_slots_index")
}
func (dp *DynamicProperties) SetBlockFilledSlotsIndex(v int64) {
	dp.Set("block_filled_slots_index", v)
}

// BlockFilledSlots returns the 128-byte rolling window of produced/missed slot
// flags (1 = produced, 0 = missed). Mirrors java-tron BLOCK_FILLED_SLOTS.
func (dp *DynamicProperties) BlockFilledSlots() []byte {
	v := dp.readString("block_filled_slots")
	if len(v) != BlockFilledSlotsNumber {
		return make([]byte, BlockFilledSlotsNumber)
	}
	return []byte(v)
}

// SetBlockFilledSlots replaces the rolling window. Length must equal
// BlockFilledSlotsNumber; otherwise this panics (programmer error).
func (dp *DynamicProperties) SetBlockFilledSlots(v []byte) {
	if len(v) != BlockFilledSlotsNumber {
		panic("dynamic_properties: SetBlockFilledSlots length mismatch")
	}
	dp.SetString("block_filled_slots", string(v))
}

// ApplyBlockToFilledSlots writes filled (1 if true, 0 if false) at the current
// index, then advances index modulo BlockFilledSlotsNumber. Mirrors java-tron
// DynamicPropertiesStore.applyBlock.
func (dp *DynamicProperties) ApplyBlockToFilledSlots(filled bool) {
	slots := dp.readString("block_filled_slots")
	slotsValid := len(slots) == BlockFilledSlotsNumber
	if !slotsValid {
		slots = emptyBlockFilledSlots
	}
	idx := dp.BlockFilledSlotsIndex()
	if idx < 0 || idx >= BlockFilledSlotsNumber {
		idx = 0
	}
	next := byte(0)
	if filled {
		next = 1
	}
	if !slotsValid || slots[idx] != next {
		var updated strings.Builder
		updated.Grow(BlockFilledSlotsNumber)
		updated.WriteString(slots[:idx])
		updated.WriteByte(next)
		updated.WriteString(slots[idx+1:])
		dp.SetString("block_filled_slots", updated.String())
	}
	dp.SetBlockFilledSlotsIndex((idx + 1) % BlockFilledSlotsNumber)
}

// CalculateFilledSlotsCount returns the percentage of produced slots in the
// rolling window (0..100). Mirrors java-tron calculateFilledSlotsCount.
func (dp *DynamicProperties) CalculateFilledSlotsCount() int64 {
	var sum int64
	for _, v := range dp.BlockFilledSlots() {
		sum += int64(v)
	}
	return 100 * sum / BlockFilledSlotsNumber
}

// AvailableContractType returns the 32-byte bitmap of contract types that
// custom permissions are allowed to reference in their operations bitmap.
// Mirrors java-tron AVAILABLE_CONTRACT_TYPE.
func (dp *DynamicProperties) AvailableContractType() []byte {
	v := dp.readString("available_contract_type")
	if len(v) != ContractTypeBitmapBytes {
		out := make([]byte, ContractTypeBitmapBytes)
		copy(out, v)
		return out
	}
	return []byte(v)
}

// SetAvailableContractType replaces the bitmap. Length must equal
// ContractTypeBitmapBytes; otherwise this panics (programmer error).
func (dp *DynamicProperties) SetAvailableContractType(v []byte) {
	if len(v) != ContractTypeBitmapBytes {
		panic("dynamic_properties: SetAvailableContractType length mismatch")
	}
	dp.SetString("available_contract_type", string(v))
}

// ActiveDefaultOperations returns the 32-byte bitmap of contract types that
// appear by default in a newly-created account's active permission. Mirrors
// java-tron ACTIVE_DEFAULT_OPERATIONS.
func (dp *DynamicProperties) ActiveDefaultOperations() []byte {
	v := dp.readString("active_default_operations")
	if len(v) != ContractTypeBitmapBytes {
		out := make([]byte, ContractTypeBitmapBytes)
		copy(out, v)
		return out
	}
	return []byte(v)
}

// SetActiveDefaultOperations replaces the bitmap. Length must equal
// ContractTypeBitmapBytes; otherwise this panics (programmer error).
func (dp *DynamicProperties) SetActiveDefaultOperations(v []byte) {
	if len(v) != ContractTypeBitmapBytes {
		panic("dynamic_properties: SetActiveDefaultOperations length mismatch")
	}
	dp.SetString("active_default_operations", string(v))
}

// IsContractTypeAvailable reports whether bit `id` is set in the
// available_contract_type bitmap. id must be in [0, 256).
func (dp *DynamicProperties) IsContractTypeAvailable(id int) bool {
	if id < 0 || id >= ContractTypeBitmapBytes*8 {
		return false
	}
	avail := dp.AvailableContractType()
	return avail[id/8]&(1<<(id%8)) != 0
}

// AddSystemContractAndSetPermission OR-ins bit `id` into BOTH the
// available_contract_type and active_default_operations bitmaps. Mirrors
// java-tron DynamicPropertiesStore.addSystemContractAndSetPermission. Idempotent.
func (dp *DynamicProperties) AddSystemContractAndSetPermission(id int) {
	if id < 0 || id >= ContractTypeBitmapBytes*8 {
		panic("dynamic_properties: AddSystemContractAndSetPermission id out of range")
	}
	avail := dp.AvailableContractType()
	avail[id/8] |= 1 << (id % 8)
	dp.SetAvailableContractType(avail)

	active := dp.ActiveDefaultOperations()
	active[id/8] |= 1 << (id % 8)
	dp.SetActiveDefaultOperations(active)
}

func (dp *DynamicProperties) VersionNumber() int64 {
	return dp.readIntSlot(dpSlotVersionNumber, "version_number")
}
func (dp *DynamicProperties) SetVersionNumber(v int64) {
	dp.Set("version_number", v)
}

// --- String DP properties ---

// GetString returns the value and existence flag for a string-typed DP key.
func (dp *DynamicProperties) GetString(key string) (string, bool) {
	dp.ensureLazyString(key)
	v, ok := dp.stringProps[key]
	return v, ok
}

// SetString sets a string-typed DP key and marks it dirty when it changes.
func (dp *DynamicProperties) SetString(key string, value string) {
	dp.ensureLazyString(key)
	if current, ok := dp.stringProps[key]; ok && current == value {
		return
	}
	if len(dp.snapshots) > 0 {
		boundary := dp.snapshots[len(dp.snapshots)-1]
		if !dp.journaledSince(boundary, dynamicStringChange, key) {
			previous, existed := dp.stringProps[key]
			_, dirty := dp.stringDirty[key]
			dp.journal = append(dp.journal, dynamicPropertyChange{
				kind:        dynamicStringChange,
				key:         key,
				stringValue: previous,
				existed:     existed,
				dirty:       dirty,
			})
		}
	}
	if dp.stringProps == nil {
		dp.stringProps = make(map[string]string)
	}
	if dp.stringDirty == nil {
		dp.stringDirty = make(map[string]struct{})
	}
	dp.stringProps[key] = value
	dp.stringDirty[key] = struct{}{}
}

// Price-history accessors.
// Format: "timestamp1:price1,timestamp2:price2,..."
// Timestamps are proposal expiration times (milliseconds since epoch, matches
// java-tron ProposalService.proposalCapsule.getExpirationTime()).

func (dp *DynamicProperties) EnergyPriceHistory() string {
	return dp.readString("energy_price_history")
}
func (dp *DynamicProperties) SetEnergyPriceHistory(v string) {
	dp.SetString("energy_price_history", v)
}

func (dp *DynamicProperties) BandwidthPriceHistory() string {
	return dp.readString("bandwidth_price_history")
}
func (dp *DynamicProperties) SetBandwidthPriceHistory(v string) {
	dp.SetString("bandwidth_price_history", v)
}

func (dp *DynamicProperties) MemoFeeHistory() string {
	return dp.readString("memo_fee_history")
}
func (dp *DynamicProperties) SetMemoFeeHistory(v string) {
	dp.SetString("memo_fee_history", v)
}

func (dp *DynamicProperties) EnergyPriceHistoryDone() int64 {
	return dp.readIntSlot(dpSlotEnergyPriceHistoryDone, "energy_price_history_done")
}
func (dp *DynamicProperties) SetEnergyPriceHistoryDone(v int64) {
	dp.Set("energy_price_history_done", v)
}

func (dp *DynamicProperties) BandwidthPriceHistoryDone() int64 {
	return dp.readIntSlot(dpSlotBandwidthPriceHistoryDone, "bandwidth_price_history_done")
}
func (dp *DynamicProperties) SetBandwidthPriceHistoryDone(v int64) {
	dp.Set("bandwidth_price_history_done", v)
}

func (dp *DynamicProperties) AllowOptimizeTvmStorage() bool {
	return dp.readIntSlot(dpSlotAllowOptimizeTvmStorage, "allow_optimize_tvm_storage") == 1
}

func (dp *DynamicProperties) AllowOptimizeTvmStorageKey() bool {
	return dp.readIntSlot(dpSlotAllowOptimizeTvmStorageKey, "allow_optimize_tvm_storage_key") == 1
}

func (dp *DynamicProperties) AllowStrictEcdsaValidation() bool {
	return dp.readIntSlot(dpSlotAllowStrictEcdsaValidation, "allow_strict_ecdsa_validation") == 1
}

func (dp *DynamicProperties) CloseExchange() int64 {
	return dp.readIntSlot(dpSlotCloseExchange, "close_exchange")
}

func (dp *DynamicProperties) AllowTvmVotePowerOptimization() bool {
	return dp.readIntSlot(dpSlotAllowTvmVotePowerOptimization, "allow_tvm_vote_power_optimization") == 1
}

func (dp *DynamicProperties) AllowTvmResourceOptimization() bool {
	return dp.readIntSlot(dpSlotAllowTvmResourceOptimization, "allow_tvm_resource_optimization") == 1
}
