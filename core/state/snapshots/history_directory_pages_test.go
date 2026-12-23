package snapshots

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func buildStateDomainChangeV13AccessorBytes(t testing.TB, keyCount int) []byte {
	t.Helper()
	dir := t.TempDir()
	changes := make([]*rawdb.StateDomainChange, keyCount)
	for i := 0; i < keyCount; i++ {
		changes[i] = binaryStateDomainChange(uint64(i+1), uint64(i+1), 1, fmt.Sprintf("k-%06d", i))
	}
	_, _, accRef, err := writeHistorySegmentFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: 1, ToTxNum: uint64(keyCount), Path: "history/state-domain-change-v13-dir-test.seg",
	}, changes)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, accRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type historyPageProbe struct {
	data  []byte
	calls int
	fail  bool
}

func (p *historyPageProbe) ReadAt(dst []byte, off int64) (int, error) {
	p.calls++
	if p.fail {
		return 0, io.ErrUnexpectedEOF
	}
	return bytes.NewReader(p.data).ReadAt(dst, off)
}

func TestHistoryDirectoryPagesBoundedReuseAndIsolation(t *testing.T) {
	data := make([]byte, historyDirectoryPageSize*12+51)
	for i := range data {
		data[i] = byte(i % 251)
	}
	src := &historyPageProbe{data: data}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := acquireHistoryDirectoryPages(ctx, src, 120, uint64(len(data)-120))
	defer releaseHistoryDirectoryPages(p)
	var got [23]byte
	for i := 0; i < 3; i++ {
		if _, e := p.ReadAt(got[:], 137); e != nil || !bytes.Equal(got[:], data[137:160]) {
			t.Fatalf("read %x %v", got, e)
		}
	}
	if src.calls != 1 {
		t.Fatalf("calls %d, want one page", src.calls)
	}
	got[0] ^= 1
	if _, e := p.ReadAt(got[:], 137); e != nil || got[0] != data[137] {
		t.Fatal("output aliases a page")
	}
	// Cross a page and then cycle beyond capacity; old slots must not retain
	// their previous identities when overwritten.
	for i := 0; i < 12; i++ {
		off := int64(120 + i*historyDirectoryPageSize)
		if _, e := p.ReadAt(got[:], off); e != nil || !bytes.Equal(got[:], data[off:off+23]) {
			t.Fatalf("eviction read %d %v", i, e)
		}
	}
	if p.count != historyDirectoryPageCount {
		t.Fatal("unbounded page count")
	}
	if _, e := p.ReadAt(got[:], 137); e != nil || !bytes.Equal(got[:], data[137:160]) {
		t.Fatal("eviction changed bytes")
	}
	if _, e := p.ReadAt(got[:], 120+historyDirectoryPageSize-11); e != nil || !bytes.Equal(got[:], data[120+historyDirectoryPageSize-11:120+historyDirectoryPageSize+12]) {
		t.Fatal("cross page read")
	}
	cancel()
	if _, e := p.ReadAt(got[:], 137); !errors.Is(e, context.Canceled) {
		t.Fatal("cached read ignored cancel")
	}
	other := acquireHistoryDirectoryPages(context.Background(), &historyPageProbe{data: bytes.Repeat([]byte{99}, len(data))}, 120, uint64(len(data)-120))
	if _, e := other.ReadAt(got[:], 137); e != nil || got[0] != 99 {
		t.Fatal("cross reader page leak")
	}
	releaseHistoryDirectoryPages(other)
}

func TestHistoryDirectoryPagesFailedFillAndShortFinalPage(t *testing.T) {
	src := &historyPageProbe{data: bytes.Repeat([]byte{7}, historyDirectoryPageSize+23)}
	p := acquireHistoryDirectoryPages(context.Background(), src, 0, uint64(len(src.data)))
	defer releaseHistoryDirectoryPages(p)
	var got [8]byte
	if _, e := p.ReadAt(got[:], historyDirectoryPageSize+15); e != nil {
		t.Fatal(e)
	}
	src.fail = true
	if _, e := p.ReadAt(got[:], 0); !errors.Is(e, io.ErrUnexpectedEOF) {
		t.Fatal("missing failed fill")
	}
	src.fail = false
	if _, e := p.ReadAt(got[:], 0); e != nil || got[0] != 7 {
		t.Fatal("failed page published")
	}
	if _, e := p.ReadAt(got[:], int64(len(src.data)-3)); !errors.Is(e, io.EOF) {
		t.Fatal("lost ReaderAt EOF")
	}
}

func TestHistoryDirectoryCoalescingRetainsCRCAndBounds(t *testing.T) {
	data := buildStateDomainChangeV13AccessorBytes(t, 2048)
	h, e := decodeStateDomainChangeBinaryAccessorV13Header(bytes.NewReader(data), uint64(len(data)))
	if e != nil {
		t.Fatal(e)
	}
	src := &historyPageProbe{data: data}
	block, e := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(src, h, 1)
	if e != nil || len(block.firstKey) == 0 || src.calls != 2 {
		t.Fatalf("coalesced entry calls=%d err=%v", src.calls, e)
	}
	// Locate the first CRC-protected entry through the offset table and flip its
	// content. Coalescing/windowing must not bypass its existing CRC check.
	bad := append([]byte(nil), data...)
	off := int(h.headerSize + h.blockCount*8)
	bad[off+3] ^= 1
	if _, e := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(bytes.NewReader(bad), h, 0); e == nil {
		t.Fatal("directory CRC corruption accepted")
	}
	pages := acquireHistoryDirectoryPages(context.Background(), bytes.NewReader(bad), h.headerSize, h.blockDirLen)
	defer releaseHistoryDirectoryPages(pages)
	if _, e := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(pages, h, 0); e == nil {
		t.Fatal("page cache bypassed directory CRC")
	}
}

func TestHistoryAccessorKeySearchReusesOnlyItsOwnDecodedFences(t *testing.T) {
	data := buildStateDomainChangeV13AccessorBytes(t, 2048)
	h, err := decodeStateDomainChangeBinaryAccessorV13Header(bytes.NewReader(data), uint64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	source := &historyPageProbe{data: data}
	search := historyAccessorKeySearch{r: source, h: h}
	first, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(bytes.NewReader(data), h, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		got, index, found, err := search.find(first.firstKey)
		if err != nil || !found || index != 0 || !bytes.Equal(got.firstKey, first.firstKey) {
			t.Fatal(index, found, err)
		}
	}
	cachedReads := source.calls
	if cachedReads > 2 {
		t.Fatal("batch reparsed its small directory", cachedReads)
	}
	// A new descriptor/search must validate the current bytes independently.
	bad := append([]byte(nil), data...)
	bad[h.headerSize+h.blockCount*8+3] ^= 1
	fresh := historyAccessorKeySearch{r: bytes.NewReader(bad), h: h}
	if _, _, _, err := fresh.find(first.firstKey); err == nil {
		t.Fatal("fresh search reused old parsed fences")
	}
}
