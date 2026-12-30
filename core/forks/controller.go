package forks

import (
	"math"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
)

// ForkController tallies per-block SR votes for software fork versions and
// answers Pass(version) against java-tron's activation rules (hardForkTime
// + rate quorum for versions > VERSION_4_0; strict all-slots-upgrade for
// older versions). Production block execution binds the controller to StateDB's
// rooted SystemForkVote domain; the rawdb-backed constructor remains for tests
// and compatibility readers that do not have a StateDB handle.
//
// The block pipeline feeds it via UpdateJavaAtBlock; Update remains a low-level
// bitmap helper used by focused tests. Reader paths query via Pass / PassAtBlock.
// Runtime governance switches are read directly from DynamicProperties via
// forks.IsActive rather than through ForkController.
//
// Not thread-safe for concurrent Update — the block-processing pipeline is
// serial. Reads (Pass) are protected by a mutex because audit-loop callers
// (actuators, rpc) may race with producer updates.
type ForkController struct {
	store                      ForkStatsStore
	nile                       bool
	energyLimitForkBlockNum    int64
	hasEnergyLimitForkBlockNum bool
	lastBlockNum               int64
	lastErr                    error
	mu                         sync.RWMutex
}

type keyValueReadWriter interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
}

type ForkStatsReader interface {
	ReadForkStats(version int32) []byte
}

type ForkStatsBatchReader interface {
	ReadForkStatsBatch(versions []int32) map[int32][]byte
}

type ForkStatsStore interface {
	ForkStatsReader
	WriteForkStats(version int32, stats []byte)
}

type rawDBForkStatsStore struct {
	db keyValueReadWriter
}

func (s rawDBForkStatsStore) ReadForkStats(version int32) []byte {
	return rawdb.ReadForkStats(s.db, version)
}

func (s rawDBForkStatsStore) WriteForkStats(version int32, stats []byte) {
	rawdb.WriteForkStats(s.db, version, stats)
}

// NewForkController binds a controller to a KV store.
func NewForkController(db keyValueReadWriter, nile ...bool) *ForkController {
	return NewForkControllerFromStore(rawDBForkStatsStore{db: db}, nile...)
}

// NewForkControllerFromStore binds a controller to a typed fork-stats store.
func NewForkControllerFromStore(store ForkStatsStore, nile ...bool) *ForkController {
	return &ForkController{store: store, nile: len(nile) > 0 && nile[0]}
}

// NewForkControllerFromState binds a controller to StateDB's rooted
// SystemForkVote domain.
func NewForkControllerFromState(statedb *state.StateDB, nile ...bool) *ForkController {
	return NewForkControllerFromStore(statedb, nile...)
}

// SetEnergyLimitForkBlockNum configures the block-height threshold used by
// java-tron ForkController.checkForEnergyLimit() when evaluating
// VersionEnergyLimit (5). Pass uses the reader height or the last successful
// update/reset height. PassAtBlock always uses its explicit height.
func (fc *ForkController) SetEnergyLimitForkBlockNum(forkBlock int64) {
	fc.mu.Lock()
	fc.energyLimitForkBlockNum = forkBlock
	fc.hasEnergyLimitForkBlockNum = true
	fc.mu.Unlock()
}

var knownVersionValues = func() []int32 {
	values := make([]int32, len(KnownVersions))
	for i, vp := range KnownVersions {
		values[i] = vp.Value
	}
	return values
}()

// Update records the vote carried by a block: the producing SR's slot is
// marked VoteUpgrade in every known version bitmap with Value <= blockVersion,
// and VoteDowngrade in all higher versions. Mirrors java-tron
// ForkController.update(BlockCapsule).
//
// witnessCount must equal len(activeWitnesses) at this block height; if a
// stored bitmap is nil or has a different length, it's reset to a fresh
// zero slice of witnessCount.
func (fc *ForkController) Update(blockVersion int32, slot, witnessCount int) {
	if blockVersion < KnownVersions[0].Value {
		return
	}
	if slot < 0 || slot >= witnessCount {
		return
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()

	fc.lastErr = nil
	var changes []forkStatsChange
	var batchStats map[int32][]byte
	_, strict := fc.store.(ForkStatsStrictReader)
	if br, ok := fc.store.(ForkStatsBatchReader); ok && !strict {
		batchStats = br.ReadForkStatsBatch(knownVersionValues[:len(fc.versions())])
		if fc.lastErr = statsError(fc.store); fc.lastErr != nil {
			return
		}
	}
	for _, vp := range fc.versions() {
		stats := batchStats[vp.Value]
		if batchStats == nil {
			stats, fc.lastErr = readForkStatsChecked(fc.store, vp.Value)
			if fc.lastErr != nil {
				return
			}
		}
		changed := false
		if len(stats) != witnessCount {
			stats = make([]byte, witnessCount)
			changed = true
		} else {
			// Copy so we don't mutate the db-returned slice in place (Pebble reuses).
			fresh := make([]byte, witnessCount)
			copy(fresh, stats)
			stats = fresh
		}
		want := VoteDowngrade
		if vp.Value <= blockVersion {
			want = VoteUpgrade
		}
		if stats[slot] != want {
			stats[slot] = want
			changed = true
		}
		if changed {
			changes = append(changes, forkStatsChange{vp.Value, stats})
		}
	}
	fc.writeChanges(changes)
}

// UpdateJava applies java-tron's ForkController.update state machine and
// returns the VERSION_NUMBER value the caller must persist. In particular,
// java updates only the block's current version bitmap; lower versions are
// filled only after the current version already passed on a previous block,
// and higher versions are downgraded only when their bitmap already exists.
//
// latestBlockTime is the current block timestamp (java calls update after
// updateDynamicProperties). latestVersion is DynamicProperties.VERSION_NUMBER.
func (fc *ForkController) UpdateJava(blockVersion int32, slot, witnessCount int, latestVersion int32, latestBlockTime, maintenanceIntervalMs int64) (int32, bool) {
	latest, advanced, _ := fc.updateJava(blockVersion, slot, witnessCount, latestVersion, 0, false, latestBlockTime, maintenanceIntervalMs)
	return latest, advanced
}

// UpdateJavaAtBlock is the block-height-aware variant of UpdateJava.
func (fc *ForkController) UpdateJavaAtBlock(blockVersion int32, slot, witnessCount int, latestVersion int32, blockNum int64, latestBlockTime, maintenanceIntervalMs int64) (int32, bool) {
	latest, advanced, _ := fc.UpdateJavaAtBlockStrict(blockVersion, slot, witnessCount, latestVersion, blockNum, latestBlockTime, maintenanceIntervalMs)
	return latest, advanced
}

// UpdateJavaAtBlockStrict returns the unchanged version and no advancement
// on a read failure. No bitmap is written until all reads have succeeded.
func (fc *ForkController) UpdateJavaAtBlockStrict(blockVersion int32, slot, witnessCount int, latestVersion int32, blockNum, latestBlockTime, maintenanceIntervalMs int64) (int32, bool, error) {
	return fc.updateJava(blockVersion, slot, witnessCount, latestVersion, blockNum, true, latestBlockTime, maintenanceIntervalMs)
}

// LastError reports a read failure in the most recent update or reset.
// Callers that need the error tied to a specific update should use the strict API.
func (fc *ForkController) LastError() error {
	fc.mu.RLock()
	defer fc.mu.RUnlock()
	return fc.lastErr
}

func (fc *ForkController) updateJava(blockVersion int32, slot, witnessCount int, latestVersion int32, blockNum int64, hasBlockNum bool, latestBlockTime, maintenanceIntervalMs int64) (int32, bool, error) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.lastErr = nil
	if blockVersion < KnownVersions[0].Value || latestVersion >= blockVersion || slot < 0 || slot >= witnessCount {
		if hasBlockNum {
			fc.lastBlockNum = blockNum
		}
		return latestVersion, false, nil
	}
	// Evaluate pass before recording the current vote. The next block after
	// quorum advances VERSION_NUMBER. Each bitmap is read at most once.
	current, advance, err := fc.readVersion(blockVersion, blockNum, hasBlockNum, latestBlockTime, maintenanceIntervalMs)
	if err != nil {
		fc.lastErr = err
		return latestVersion, false, err
	}
	var changes []forkStatsChange
	for _, vp := range fc.versions() {
		v := vp.Value
		if v == blockVersion || v < blockVersion && !advance {
			continue
		}
		stats, passed, err := fc.readVersion(v, blockNum, hasBlockNum, latestBlockTime, maintenanceIntervalMs)
		if err != nil {
			fc.lastErr = err
			return latestVersion, false, err
		}
		if passed {
			continue
		}
		if v > blockVersion {
			// Downgrade only existing votes, never materialize future bitmaps.
			if slot >= len(stats) || stats[slot] == VoteDowngrade {
				continue
			}
			stats = append([]byte(nil), stats...)
			stats[slot] = VoteDowngrade
		} else {
			// Once the current version passes, fill all unpassed lower versions.
			if len(stats) == 0 {
				stats = make([]byte, witnessCount)
			} else {
				stats = append([]byte(nil), stats...)
			}
			changed := false
			for i, vote := range stats {
				if vote != VoteUpgrade {
					stats[i] = VoteUpgrade
					changed = true
				}
			}
			if !changed {
				continue
			}
		}
		changes = append(changes, forkStatsChange{v, stats})
	}
	if !advance && (len(current) != witnessCount || current[slot] != VoteUpgrade) {
		if len(current) != witnessCount {
			current = make([]byte, witnessCount)
		} else {
			current = append([]byte(nil), current...)
		}
		current[slot] = VoteUpgrade
		changes = append(changes, forkStatsChange{blockVersion, current})
	}
	fc.writeChanges(changes)
	if hasBlockNum {
		fc.lastBlockNum = blockNum
	}
	if advance {
		return blockVersion, true, nil
	}
	return latestVersion, false, nil
}

// Pass reports whether `version` is activated given `latestBlockTime` (ms).
// For versions > VERSION_4_0, both (a) latestBlockTime >= HardForkTime
// ceil-aligned to the maintenance interval and (b) >= ceil(rate% * length)
// slots voting VoteUpgrade must hold. For older versions every slot in the
// bitmap must read VoteUpgrade.
//
// Version 5 uses the configured height gate. maintenanceIntervalMs is the
// chain's maintenance period in milliseconds.
func (fc *ForkController) Pass(version int32, latestBlockTime, maintenanceIntervalMs int64) bool {
	fc.mu.RLock()
	defer fc.mu.RUnlock()
	return fc.passLocked(version, 0, false, latestBlockTime, maintenanceIntervalMs)
}

// PassAtBlock reports whether `version` is activated at blockNum and
// latestBlockTime. When SetEnergyLimitForkBlockNum has been configured on fc,
// VersionEnergyLimit (5) checks blockNum >= energyLimitForkBlockNum directly
// instead of consulting a version-5 bitmap (matching java-tron
// ForkController.checkForEnergyLimit).
func (fc *ForkController) PassAtBlock(version int32, blockNum int64, latestBlockTime, maintenanceIntervalMs int64) bool {
	fc.mu.RLock()
	defer fc.mu.RUnlock()
	return fc.passLocked(version, blockNum, true, latestBlockTime, maintenanceIntervalMs)
}

// Stats returns the raw bitmap for a version, primarily for tests and
// diagnostic endpoints. Nil means no update has touched this version yet.
func (fc *ForkController) Stats(version int32) []byte {
	fc.mu.RLock()
	defer fc.mu.RUnlock()
	stats, _ := readForkStatsChecked(fc.store, version)
	return stats
}

// Reset clears each existing bitmap that has not yet activated. Called at
// maintenance-period boundaries to rebuild vote tallies against the new active
// witness set. Missing versions stay missing, matching java-tron.
//
// Unlike java-tron's downgrade(), this does NOT try to preserve slot
// votes across witness-set churn — the next round of Updates will
// refill from fresh. witnessCount is the size of the new active set.
func (fc *ForkController) Reset(latestBlockTime, maintenanceIntervalMs int64, witnessCount int) {
	fc.resetLocked(0, false, latestBlockTime, maintenanceIntervalMs, witnessCount)
}

// ResetAtBlock is the block-height-aware variant of Reset, preserving java-tron's
// block-number pass(ENERGY_LIMIT=5) check during maintenance resets.
func (fc *ForkController) ResetAtBlock(blockNum int64, latestBlockTime, maintenanceIntervalMs int64, witnessCount int) {
	fc.resetLocked(blockNum, true, latestBlockTime, maintenanceIntervalMs, witnessCount)
}

func (fc *ForkController) resetLocked(blockNum int64, hasBlockNum bool, latestBlockTime, maintenanceIntervalMs int64, witnessCount int) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.lastErr = nil
	var changes []forkStatsChange
	for _, vp := range fc.versions() {
		stats, passed, err := fc.readVersion(vp.Value, blockNum, hasBlockNum, latestBlockTime, maintenanceIntervalMs)
		if err != nil {
			fc.lastErr = err
			return
		}
		if stats != nil && !passed {
			changes = append(changes, forkStatsChange{vp.Value, make([]byte, witnessCount)})
		}
	}
	fc.writeChanges(changes)
	if hasBlockNum {
		fc.lastBlockNum = blockNum
	}
}

func (fc *ForkController) energyLimitPass(blockNum int64, hasBlockNum bool) (bool, bool, error) {
	if !hasBlockNum {
		blockNum = fc.lastBlockNum
	}
	return energyLimitPass(fc.store, blockNum, hasBlockNum, fc.energyLimitForkBlockNum, fc.hasEnergyLimitForkBlockNum)
}

// readVersion returns the original bitmap and its activation state together.
// A configured v5 can pass without consulting any bitmap.
func (fc *ForkController) readVersion(version int32, blockNum int64, hasBlockNum bool, latestBlockTime, maintenanceIntervalMs int64) ([]byte, bool, error) {
	if version == VersionEnergyLimit {
		passed, configured, err := fc.energyLimitPass(blockNum, hasBlockNum)
		if err != nil || configured && passed {
			return nil, passed, err
		}
		if configured {
			stats, err := readForkStatsChecked(fc.store, version)
			return stats, false, err
		}
	}
	stats, err := readForkStatsChecked(fc.store, version)
	vp, known := lookupNetworkVersion(version, fc.nile)
	return stats, known && passFromStats(stats, vp, latestBlockTime, maintenanceIntervalMs), err
}

func (fc *ForkController) passLocked(version int32, blockNum int64, hasBlockNum bool, latestBlockTime, maintenanceIntervalMs int64) bool {
	if version == VersionEnergyLimit {
		passed, configured, err := fc.energyLimitPass(blockNum, hasBlockNum)
		if configured || err != nil {
			return err == nil && passed
		}
	}
	vp, ok := lookupNetworkVersion(version, fc.nile)
	if !ok {
		return false
	}
	stats, err := readForkStatsChecked(fc.store, version)
	return err == nil && passFromStats(stats, vp, latestBlockTime, maintenanceIntervalMs)
}

// passFromStats is the pure activation check shared by ForkController.Pass,
// passLocked, and the stateless PassVersion helper.
func passFromStats(stats []byte, vp VersionParam, latestBlockTime, maintenanceIntervalMs int64) bool {
	if len(stats) == 0 {
		return false
	}
	if vp.Value <= Version4_0 {
		// Legacy: every slot must have voted upgrade, matching java-tron's
		// ForkController.check(). VersionEnergyLimit (5) is handled via its
		// block-height threshold in ForkController.PassAtBlock / passLocked
		// when SetEnergyLimitForkBlockNum is configured.
		for _, b := range stats {
			if b != VoteUpgrade {
				return false
			}
		}
		return true
	}
	if maintenanceIntervalMs <= 0 {
		return false
	}
	// Ceil-align HardForkTime to the next maintenance boundary.
	alignedHardForkTime := ((vp.HardForkTime-1)/maintenanceIntervalMs + 1) * maintenanceIntervalMs
	if latestBlockTime < alignedHardForkTime {
		return false
	}
	upvotes := 0
	for _, b := range stats {
		if b == VoteUpgrade {
			upvotes++
		}
	}
	required := int(math.Ceil(float64(vp.HardForkRate) * float64(len(stats)) / 100.0))
	return upvotes >= required
}

func (fc *ForkController) versions() []VersionParam {
	return networkVersions(fc.nile)
}
