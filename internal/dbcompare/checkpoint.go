package dbcompare

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const storeCheckpointVersion = 4

type storeCheckpointMeta struct {
	Version                       int              `json:"version"`
	Store                         string           `json:"store"`
	Height                        uint64           `json:"height"`
	GtronHead                     uint64           `json:"gtron_head"`
	JavaHead                      uint64           `json:"java_head"`
	Network                       string           `json:"network"`
	GtronCanonicalTargetBlockHash string           `json:"gtron_canonical_target_block_hash,omitempty"`
	GtronTargetBlockBodySHA256    string           `json:"gtron_target_block_body_sha256,omitempty"`
	GtronHeadBlockHash            string           `json:"gtron_head_block_hash,omitempty"`
	GtronHeaderPropertyHash       string           `json:"gtron_header_property_hash,omitempty"`
	JavaBlockIndexTargetHash      string           `json:"java_block_index_target_hash,omitempty"`
	JavaTargetBlockBodySHA256     string           `json:"java_target_block_body_sha256,omitempty"`
	JavaHeaderPropertyHash        string           `json:"java_header_property_hash,omitempty"`
	GtronGenesisHash              string           `json:"gtron_genesis_hash,omitempty"`
	GtronGenesisBlockBodySHA256   string           `json:"gtron_genesis_block_body_sha256,omitempty"`
	JavaGenesisHash               string           `json:"java_genesis_hash,omitempty"`
	JavaGenesisBlockBodySHA256    string           `json:"java_genesis_block_body_sha256,omitempty"`
	GtronStateRoot                string           `json:"gtron_state_root,omitempty"`
	GtronMuHashRoot               string           `json:"gtron_muhash_root,omitempty"`
	JavaRoot                      string           `json:"java_root,omitempty"`
	JavaEngine                    string           `json:"java_engine,omitempty"`
	JavaSplitBlockNum             uint64           `json:"java_split_block_num,omitempty"`
	JavaDiscoveredStores          []string         `json:"java_discovered_stores,omitempty"`
	JavaWALRecoveredStores        map[string]int   `json:"java_wal_recovered_stores,omitempty"`
	ReverseAccounts               bool             `json:"reverse_accounts"`
	ReverseStores                 bool             `json:"reverse_stores"`
	StrictLegacyStats             bool             `json:"strict_legacy_stats,omitempty"`
	StorageMode                   string           `json:"storage_mode"`
	StorageOwnersVerified         bool             `json:"storage_owners_verified,omitempty"`
	CodeColdHistory               bool             `json:"code_cold_history,omitempty"`
	CodeColdTxNum                 uint64           `json:"code_cold_tx_num,omitempty"`
	AsOf                          *AsOfOverlayMeta `json:"as_of,omitempty"`
	MaxDifferences                int              `json:"max_differences"`
	MaxDifferencesPerStore        int              `json:"max_differences_per_store"`
	CheckpointFingerprint         string           `json:"checkpoint_fingerprint,omitempty"`
}

func normalizeStorageMode(mode string) string {
	if strings.EqualFold(strings.TrimSpace(mode), "full-index") {
		return "full-index"
	}
	return "bucket"
}

func (m storeCheckpointMeta) normalized() storeCheckpointMeta {
	m.Store = strings.ToLower(strings.TrimSpace(m.Store))
	m.StorageMode = normalizeStorageMode(m.StorageMode)
	if len(m.JavaDiscoveredStores) == 0 {
		m.JavaDiscoveredStores = nil
	} else {
		cloned := append([]string(nil), m.JavaDiscoveredStores...)
		sort.Strings(cloned)
		m.JavaDiscoveredStores = cloned
	}
	if len(m.JavaWALRecoveredStores) == 0 {
		m.JavaWALRecoveredStores = nil
	}
	return m
}

func (m storeCheckpointMeta) fingerprint() (string, error) {
	raw, err := json.Marshal(m.normalized())
	if err != nil {
		return "", fmt.Errorf("marshal checkpoint metadata: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

type storeCheckpoint struct {
	Version              int                 `json:"version"`
	Fingerprint          string              `json:"fingerprint"`
	Meta                 storeCheckpointMeta `json:"meta"`
	Height               uint64              `json:"height"`
	GtronHead            uint64              `json:"gtron_head"`
	JavaHead             uint64              `json:"java_head"`
	Result               StoreResult         `json:"result"`
	Differences          []Difference        `json:"differences,omitempty"`
	DifferencesTruncated bool                `json:"differences_truncated,omitempty"`
}

func checkpointPath(dir, store string) string {
	safe := strings.ReplaceAll(store, string(filepath.Separator), "_")
	return filepath.Join(dir, safe+".checkpoint.json")
}

func loadStoreCheckpoint(dir, store string, wantMeta storeCheckpointMeta) (*storeCheckpoint, bool, error) {
	if dir == "" {
		return nil, false, nil
	}
	raw, err := os.ReadFile(checkpointPath(dir, store))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read store checkpoint %s: %w", store, err)
	}
	var cp storeCheckpoint
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, false, fmt.Errorf("decode store checkpoint %s: %w", store, err)
	}
	wantMeta = wantMeta.normalized()
	wantFP, err := wantMeta.fingerprint()
	if err != nil {
		return nil, false, err
	}
	if cp.Version != storeCheckpointVersion || cp.Meta.Version != storeCheckpointVersion {
		return nil, false, nil
	}
	if cp.Height != wantMeta.Height || cp.GtronHead != wantMeta.GtronHead || cp.JavaHead != wantMeta.JavaHead ||
		!equalStoreName(cp.Result.Name, store) || !equalStoreName(cp.Meta.Store, store) {
		return nil, false, nil
	}
	if cp.Fingerprint == "" || cp.Fingerprint != wantFP {
		return nil, false, nil
	}
	gotFP, err := cp.Meta.fingerprint()
	if err != nil || gotFP != wantFP {
		return nil, false, nil
	}
	return &cp, true, nil
}

func saveStoreCheckpoint(dir string, cp storeCheckpoint) error {
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create checkpoint dir %s: %w", dir, err)
	}
	data, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dst := checkpointPath(dir, cp.Result.Name)
	safe := strings.ReplaceAll(cp.Result.Name, string(filepath.Separator), "_")
	f, err := os.CreateTemp(dir, safe+".checkpoint.*.tmp")
	if err != nil {
		return fmt.Errorf("create checkpoint temp %s: %w", dst, err)
	}
	tmp := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write checkpoint temp %s: %w", tmp, err)
	}
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		return fmt.Errorf("chmod checkpoint temp %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close checkpoint temp %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		return fmt.Errorf("publish checkpoint %s: %w", dst, err)
	}
	cleanup = false
	return nil
}

func parseValidatedStoreSet(flagName string, names []string, requireNonEmpty bool) (map[string]struct{}, error) {
	if len(names) == 0 {
		return nil, nil
	}
	out := make(map[string]struct{}, len(names))
	var unknown []string
	seenUnknown := make(map[string]struct{})
	for _, raw := range names {
		for _, part := range strings.Split(raw, ",") {
			name := strings.TrimSpace(part)
			if name == "" {
				continue
			}
			if !isComparableStore(name) {
				if _, dup := seenUnknown[name]; !dup {
					seenUnknown[name] = struct{}{}
					unknown = append(unknown, name)
				}
				continue
			}
			out[strings.ToLower(name)] = struct{}{}
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return nil, fmt.Errorf("unknown %s store(s): %s", flagName, strings.Join(unknown, ", "))
	}
	if requireNonEmpty && len(out) == 0 {
		return nil, fmt.Errorf("%s did not select any store", flagName)
	}
	return out, nil
}

// ValidateStoreSelection validates --only-store, --stores, and --exclude-stores
// against the comparable store registry and returns the canonical list of
// effective stores that will run. It returns an error when any store name is
// unknown or when the effective store selection is empty.
func ValidateStoreSelection(onlyStore string, stores, excludeStores []string) ([]string, error) {
	_, _, selected, err := resolveStoreSelection(onlyStore, stores, excludeStores)
	return selected, err
}

func resolveStoreSelection(onlyStore string, stores, excludeStores []string) (include map[string]struct{}, exclude map[string]struct{}, selected []string, err error) {
	if onlyStore != "" {
		onlySet, err := parseValidatedStoreSet("only-store", []string{onlyStore}, true)
		if err != nil {
			return nil, nil, nil, err
		}
		include = onlySet
	}
	if len(stores) > 0 {
		storeSet, err := parseValidatedStoreSet("stores", stores, true)
		if err != nil {
			return nil, nil, nil, err
		}
		if include == nil {
			include = storeSet
		} else {
			for k := range storeSet {
				include[k] = struct{}{}
			}
		}
	}
	if len(excludeStores) > 0 {
		exclude, err = parseValidatedStoreSet("exclude-stores", excludeStores, true)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	all := ComparableStoreNames()
	selected = make([]string, 0, len(all))
	for _, name := range all {
		lower := strings.ToLower(name)
		if len(include) > 0 {
			if _, ok := include[lower]; !ok {
				continue
			}
		}
		if len(exclude) > 0 {
			if _, excluded := exclude[lower]; excluded {
				continue
			}
		}
		selected = append(selected, name)
	}
	if len(selected) == 0 {
		return nil, nil, nil, fmt.Errorf("effective store selection is empty after applying store filters")
	}
	return include, exclude, selected, nil
}

func normalizeStoreSet(names []string) map[string]struct{} {
	if len(names) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(names))
	for _, raw := range names {
		for _, part := range strings.Split(raw, ",") {
			name := strings.ToLower(strings.TrimSpace(part))
			if name != "" {
				out[name] = struct{}{}
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (c *comparer) storeSelected(name string) bool {
	lower := strings.ToLower(name)
	if len(c.includeStores) > 0 {
		if _, ok := c.includeStores[lower]; !ok {
			return false
		}
	}
	if len(c.excludeStores) > 0 {
		if _, excluded := c.excludeStores[lower]; excluded {
			return false
		}
	}
	return true
}
