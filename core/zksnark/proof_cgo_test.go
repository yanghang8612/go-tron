//go:build sapling && cgo

package zksnark

import (
	"bytes"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"golang.org/x/crypto/blake2b"
)

func TestProofParamValidation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "key.params")
	data, err := hex.DecodeString(nileSpendVKHex)
	if err != nil {
		t.Fatal(err)
	}
	digest := func(b []byte) string { h := blake2b.Sum512(b); return hex.EncodeToString(h[:]) }
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if got := readProofParam(path, len(data), digest(data), 8); !bytes.Equal(got, data) {
		t.Fatal("valid header rejected")
	}
	for _, bad := range []string{"", path + "\x00", path + "\xff"} {
		if validProofPath(bad) {
			t.Fatalf("invalid path accepted %q", bad)
		}
	}
	for _, tc := range []struct {
		path string
		size int
		hash string
	}{
		{dir, len(data), digest(data)}, {path, len(data) + 1, digest(data)}, {path, len(data) - 1, digest(data)}, {path, len(data), saplingSpendParamHash},
	} {
		if readProofParam(tc.path, tc.size, tc.hash, 8) != nil {
			t.Fatal("accepted invalid parameters")
		}
	}
	for _, off := range []int{0, 96, 192, 384, 576, 672, 864, 868, len(data) - 96} {
		bad := bytes.Clone(data)
		bad[off] = 0xff
		if err = os.WriteFile(path, bad, 0600); err != nil {
			t.Fatal(err)
		}
		if readProofParam(path, len(bad), digest(bad), 8) != nil {
			t.Fatalf("accepted bad VK at %d", off)
		}
	}
	if parseSaplingVK(data[:len(data)-1], 8) != nil || parseSaplingVK(data, 6) != nil {
		t.Fatal("invalid IC accepted")
	}
}

func TestProofParamStaging(t *testing.T) {
	spend, output := []byte("spend"), []byte("output")
	dir, err := stageProofParams(spend, output)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	spend[0] = 0
	for name, want := range map[string]string{"sapling-spend.params": "spend", "sapling-output.params": "output"} {
		path := filepath.Join(dir, name)
		if b, err := os.ReadFile(path); err != nil || string(b) != want {
			t.Fatalf("staged bytes %q %v", b, err)
		}
		if runtime.GOOS != "windows" {
			for p, wantMode := range map[string]os.FileMode{dir: 0700, path: 0400} {
				st, err := os.Stat(p)
				if err != nil || st.Mode().Perm() != wantMode {
					t.Fatalf("wrong permissions for %s", p)
				}
			}
		}
	}
	units := proofPathUnits("a🗝")
	if runtime.GOOS == "windows" {
		if len(units) != 3 || uint32(units[1]) != 0xd83d || uint32(units[2]) != 0xdddd {
			t.Fatal("expected UTF-16 code units")
		}
	} else if len(units) != 5 || units[1] != 0xf0 {
		t.Fatal("expected UTF-8")
	}
}

func TestProofParamInitRemovesStaging(t *testing.T) {
	dir := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, dir)
	}
	if err := CheckProofParams(); err != nil {
		t.Skip(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("leftover staging files %v %v", entries, err)
	}
}
