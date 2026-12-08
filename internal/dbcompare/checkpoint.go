package dbcompare

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type storeCheckpoint struct {
	Height      uint64       `json:"height"`
	GtronHead   uint64       `json:"gtron_head"`
	JavaHead    uint64       `json:"java_head"`
	Result      StoreResult  `json:"result"`
	Differences []Difference `json:"differences,omitempty"`
}

func checkpointPath(dir, store string) string {
	safe := strings.ReplaceAll(store, string(filepath.Separator), "_")
	return filepath.Join(dir, safe+".checkpoint.json")
}

func loadStoreCheckpoint(dir, store string, height, gtronHead, javaHead uint64) (*storeCheckpoint, bool, error) {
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
	if cp.Height != height || cp.GtronHead != gtronHead || cp.JavaHead != javaHead || !equalStoreName(cp.Result.Name, store) {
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
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write checkpoint temp %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("publish checkpoint %s: %w", dst, err)
	}
	return nil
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
