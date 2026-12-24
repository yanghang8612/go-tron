package freezer

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func TestV1AuditF14_ModifyAncientsRejectsUnresolvedDiskTail(t *testing.T) {
	dir := t.TempDir()
	tables := map[string]TableConfig{
		"bodies":      {NoSnappy: true},
		"tx_infos":    {NoSnappy: true},
		"state_roots": {NoSnappy: true},
	}
	f, err := NewFreezer(dir, "", false, 64<<20, tables)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Publish two 4-block V2 segments [0,4) and [4,8).
	for seg := uint64(0); seg < 2; seg++ {
		start := seg * 4
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for i := start; i < start+4; i++ {
				if err := op.AppendRaw("bodies", i, []byte("body")); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", i, []byte("tx")); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", i, []byte("root")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("append seg %d: %v", seg, err)
		}
	}

	// Simulate tail rename succeeding on disk while in-memory tail remained 0
	// and pending publication flag stayed set (e.g. post-rename syncDir failure).
	base := filepath.Join(dir, "v2")
	if err := writeV2TailState(base, v2TailState{Version: v2TailVersion, Tail: 4, Head: 8}); err != nil {
		t.Fatal(err)
	}
	f.v2PublishPending.Store(true)

	called := false
	_, err = f.ModifyAncients(func(op AncientWriteOp) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrUnresolvedV2Publication) {
		t.Fatalf("ModifyAncients with unresolved diskTail = %v, want ErrUnresolvedV2Publication", err)
	}
	if called {
		t.Fatal("ModifyAncients invoked callback despite unresolved disk tail advance")
	}
}

func TestV1AuditF15_ProgressCompleteReleasesTailMutation(t *testing.T) {
	dir := t.TempDir()
	tables := map[string]TableConfig{
		"bodies":      {NoSnappy: true},
		"tx_infos":    {NoSnappy: true},
		"state_roots": {NoSnappy: true},
	}
	f, err := NewFreezer(dir, "", false, 64<<20, tables)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	done := make(chan error, 1)
	go func() {
		_, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 4,
			FrameBlocks:   2,
			MaxSegments:   2,
			Online:        true,
			SourceHead:    8,
			Source: func(kind string, number uint64) ([]byte, error) {
				return []byte("payload"), nil
			},
			Progress: func(p V2MigrationProgress) {
				if p.Stage != "complete" {
					return
				}
				// Must not deadlock on tailMutation when callback mutates via ModifyAncients.
				_, _ = f.ModifyAncients(func(op AncientWriteOp) error {
					return errors.New("intentional callback abort")
				})
			},
		})
		done <- err
	}()

	select {
	case err := <-done:
		if !errors.Is(err, errV2LayoutChanged) {
			t.Fatalf("MigrateV2 after callback ModifyAncients = %v, want errV2LayoutChanged", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("MigrateV2 deadlocked inside Progress(\"complete\") callback")
	}
}

func TestV1AuditF16_RejectsTruncated1To5ByteLegacyV1Index(t *testing.T) {
	tables := map[string]TableConfig{
		"bodies": {NoSnappy: true},
	}
	for _, ext := range []string{".cidx", ".ridx"} {
		for size := 1; size <= 5; size++ {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "bodies"+ext), make([]byte, size), 0o600); err != nil {
				t.Fatal(err)
			}
			f, err := NewFreezer(dir, "", false, 64<<20, tables)
			if err == nil {
				_ = f.Close()
				t.Fatalf("NewFreezer accepted truncated %d-byte %s index", size, ext)
			}
		}
	}
}

func TestV1AuditF21_ClosedFreezerGuards(t *testing.T) {
	dir := t.TempDir()
	tables := map[string]TableConfig{
		"bodies": {NoSnappy: true},
	}
	f, err := NewFreezer(dir, "", false, 64<<20, tables)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.AncientCount("bodies"); !errors.Is(err, errClosed) {
		t.Fatalf("closed AncientCount err = %v, want errClosed", err)
	}
	if f.CanAppendV2Direct(0) {
		t.Fatal("closed CanAppendV2Direct returned true")
	}
	if _, canAppend, observed := f.TryDirectV2AppendStatus(); !observed || canAppend {
		t.Fatalf("closed TryDirectV2AppendStatus = (canAppend=%v, observed=%v), want (false, true)", canAppend, observed)
	}
}

func TestV1AuditF18_Codec1RawDictAndTxidlessReadAndCleanupCompat(t *testing.T) {
	dir := t.TempDir()
	tables := map[string]TableConfig{
		"bodies":      {NoSnappy: true},
		"tx_infos":    {NoSnappy: true},
		"state_roots": {NoSnappy: true},
	}
	f, err := NewFreezer(dir, "", false, 64<<20, tables)
	if err != nil {
		t.Fatal(err)
	}

	wantBodies := [][]byte{
		bytes.Repeat([]byte("tron-block-header-and-tx-body-0-"), 16),
		bytes.Repeat([]byte("tron-block-header-and-tx-body-1-"), 16),
		bytes.Repeat([]byte("tron-block-header-and-tx-body-2-"), 16),
		bytes.Repeat([]byte("tron-block-header-and-tx-body-3-"), 16),
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for i := uint64(0); i < 4; i++ {
			if err := op.AppendRaw("bodies", i, wantBodies[i]); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", i, []byte("txinfo")); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", i, []byte("root")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. Replace bodies segment with an authentic codec-1 (v2CodecBodiesRawDict) segment.
	base := filepath.Join(dir, "v2")
	bodySegPath := filepath.Join(base, "bodies", v2SegmentName(0, 4))
	rawDict := bytes.Repeat([]byte("tron-block-header-and-tx-body-"), 8)
	writeCodec1SegmentForTest(t, bodySegPath, 0, 4, wantBodies, rawDict)

	// 2. Rename tx_infos segment to -txidless.gtv2 and flip TxInfoIDsCompacted=true in manifest.
	oldTxPath := filepath.Join(base, "tx_infos", v2SegmentName(0, 4))
	newTxName := v2RewrittenTxInfoSegmentName(0, 4)
	newTxPath := filepath.Join(base, "tx_infos", newTxName)
	txBytes, err := os.ReadFile(oldTxPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(newTxPath, txBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(base, "manifests", v2ManifestName(0, 4))
	mBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var m v2Manifest
	if err := json.Unmarshal(mBytes, &m); err != nil {
		t.Fatal(err)
	}
	m.Tables["tx_infos"] = newTxName
	m.TxInfoIDsCompacted = true
	updatedManifest, err := json.Marshal(&m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, updatedManifest, 0o600); err != nil {
		t.Fatal(err)
	}

	// Reopen: verifies codec-1 raw-dict reading + -txidless.gtv2 reading & superseded original cleanup.
	reopened, err := NewFreezer(dir, "", false, 64<<20, tables)
	if err != nil {
		t.Fatalf("reopen codec-1 + txidless freezer failed: %v", err)
	}
	defer reopened.Close()

	for i, want := range wantBodies {
		got, err := reopened.Ancient("bodies", uint64(i))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("codec-1 Ancient(bodies, %d) = (%x, %v), want %x", i, got, err, want)
		}
	}
	rangeGot, err := reopened.AncientRange("bodies", 0, 4, 1<<20)
	if err != nil || len(rangeGot) != 4 {
		t.Fatalf("codec-1 AncientRange = (len=%d, err=%v)", len(rangeGot), err)
	}
	if gotTx, err := reopened.Ancient("tx_infos", 0); err != nil || string(gotTx) != "txinfo" {
		t.Fatalf("txidless Ancient(tx_infos, 0) = (%q, %v)", gotTx, err)
	}

	// Verify tail expiry cleanly unlinks both codec-1 and -txidless.gtv2 files.
	if _, _, _, err := reopened.ExpireV2Tail(4); err != nil {
		t.Fatalf("ExpireV2Tail(4) on codec-1 + txidless: %v", err)
	}
	for _, p := range []string{bodySegPath, newTxPath, oldTxPath} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected expired file %s removed, stat err=%v", p, err)
		}
	}
}

func writeCodec1SegmentForTest(t *testing.T, path string, start, count uint64, records [][]byte, rawDict []byte) {
	t.Helper()
	var frameBuf bytes.Buffer
	var lenBuf [binary.MaxVarintLen64]byte
	for _, rec := range records {
		n := binary.PutUvarint(lenBuf[:], uint64(len(rec)))
		frameBuf.Write(lenBuf[:n])
		frameBuf.Write(rec)
	}
	rawFrame := frameBuf.Bytes()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderDictRaw(v2DictionaryID(start), rawDict))
	if err != nil {
		t.Fatalf("zstd raw dict encoder: %v", err)
	}
	defer enc.Close()
	compressed := enc.EncodeAll(rawFrame, nil)

	table := make([]byte, v2FrameEntrySize)
	dataOffset := uint64(v2HeaderSize + len(table) + len(rawDict))
	binary.BigEndian.PutUint64(table[0:8], 0)
	binary.BigEndian.PutUint32(table[8:12], uint32(count))
	binary.BigEndian.PutUint64(table[16:24], dataOffset)
	binary.BigEndian.PutUint64(table[24:32], uint64(len(compressed)))
	binary.BigEndian.PutUint64(table[32:40], uint64(len(rawFrame)))
	binary.BigEndian.PutUint32(table[40:44], crc32.Checksum(compressed, v2CRC))

	header := make([]byte, v2HeaderSize)
	copy(header[:8], v2Magic)
	binary.BigEndian.PutUint32(header[8:12], v2Version)
	binary.BigEndian.PutUint32(header[12:16], uint32(count))
	binary.BigEndian.PutUint64(header[16:24], start)
	binary.BigEndian.PutUint64(header[24:32], count)
	binary.BigEndian.PutUint64(header[32:40], 1)
	binary.BigEndian.PutUint64(header[40:48], dataOffset)
	binary.BigEndian.PutUint32(header[48:52], crc32.Checksum(table, v2CRC))
	binary.BigEndian.PutUint32(header[52:56], v2CodecBodiesRawDict)
	binary.BigEndian.PutUint32(header[56:60], crc32.Checksum(header[:56], v2CRC))
	binary.BigEndian.PutUint32(header[60:64], crc32.Checksum(rawDict, v2CRC))

	var out bytes.Buffer
	out.Write(header)
	out.Write(table)
	out.Write(rawDict)
	out.Write(compressed)
	if err := os.WriteFile(path, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}
