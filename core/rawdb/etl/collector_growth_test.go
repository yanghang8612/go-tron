package etl

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"unsafe"
)

func TestCollectorGrowthPreservesLatestOperationAndRetry(t *testing.T) {
	for _, limit := range []int{1 << 20, 4096} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			c := newTestCollector(t, Options{BufferLimit: limit})
			defer c.Close()
			// Ensure cold growth across small->slab transition even when pool is warm.
			c.disableRowPool = true
			for i := 0; i < 4096; i++ {
				key := fmt.Sprintf("%04d", i)
				mustPut(t, c, key, "old")
			}
			for i := 4095; i >= 0; i-- {
				key := fmt.Sprintf("%04d", i)
				if i%2 == 0 {
					mustDelete(t, c, key)
				} else {
					mustPut(t, c, key, "new")
				}
			}
			writer := newRecordingWriter()
			if _, err := c.LoadInterruptible(writer, func() bool { return true }); !errors.Is(err, ErrLoadInterrupted) {
				t.Fatalf("interrupt: %v", err)
			}
			if c.sortOrderBuf != nil || c.sortScratchBuf != nil {
				t.Fatalf("immediate interrupt retained sort buffers: order=%v scratch=%v", c.sortOrderBuf != nil, c.sortScratchBuf != nil)
			}
			if len(writer.ops) != 0 {
				t.Fatalf("interrupted writes: %d", len(writer.ops))
			}
			stats, err := c.Load(writer)
			if err != nil {
				t.Fatal(err)
			}
			if stats.Applied != 4096 || stats.AppliedDeletes != 2048 || stats.AppliedPuts != 2048 {
				t.Fatalf("stats: %+v", stats)
			}
			for i := 0; i < 4096; i++ {
				key := fmt.Sprintf("%04d", i)
				value, ok := writer.data[key]
				if i%2 == 0 {
					if ok {
						t.Fatalf("deleted key %s present", key)
					}
				} else if !ok || string(value) != "new" {
					t.Fatalf("key %s: %q present %v", key, value, ok)
				}
			}
		})
	}
}

func TestCollectorGrowthPoolBoundary(t *testing.T) {
	// Multiple slabs must clear all written entries and pool each individual slab <= 1 MiB.
	var table entryTable
	for i := 0; i < collectorRowSlabSize+7; i++ {
		table.appendEntry(entry{key: []byte{byte(i)}, value: []byte{byte(i)}, op: opPut}, true)
	}
	if len(table.slabs) != 2 || table.count != collectorRowSlabSize+7 {
		t.Fatalf("unexpected slab layout: slabs=%d count=%d", len(table.slabs), table.count)
	}
	s0, s1 := table.slabs[0], table.slabs[1]
	slabsPut, smallPut := 0, 0
	table.release(false, func(any) { slabsPut++ }, func(any) { smallPut++ })
	if slabsPut != 2 || smallPut != 0 || table.hasRetained() || s0[0].key != nil || s0[collectorRowSlabSize-1].value != nil || s1[6].key != nil {
		t.Fatalf("slab release put=(%d,%d) retained=%v s0[0]=%v s0[-1]=%v s1[6]=%v",
			slabsPut, smallPut, table.hasRetained(), s0[0].key, s0[collectorRowSlabSize-1].value, s1[6].key)
	}

	// Collector-owned oversized sortOrder/sortScratch buffers (>1 MiB) are dropped cleanly, never pooled.
	overOrd := make([]uint32, collectorOrderPoolMaxCapacity+1)
	overOrd[collectorOrderPoolMaxCapacity] = 77
	overScratch := make([]uint32, collectorOrderPoolMaxCapacity+1)
	overScratch[collectorOrderPoolMaxCapacity] = 88
	cOver := Collector{opts: Options{BufferLimit: 1 << 30}, sortOrderBuf: &overOrd, sortScratchBuf: &overScratch}
	slabsPut, smallPut, ordPut, scratchPut, arenaPut := 0, 0, 0, 0, 0
	cOver.releaseRowsInto(func(any) { slabsPut++ }, func(any) { smallPut++ }, func(any) { ordPut++ }, func(any) { scratchPut++ }, func(any) { arenaPut++ })
	if ordPut != 0 || scratchPut != 0 || cOver.sortOrderBuf != nil || cOver.sortScratchBuf != nil {
		t.Fatalf("oversized sort buffers put=(%d,%d)", ordPut, scratchPut)
	}
	if overOrd != nil || overScratch != nil {
		t.Fatal("oversized sort buffers not dropped cleanly")
	}

	// Bounded slabs + sort buffers reuse cleanly across spills and pool on release.
	cSmall := Collector{opts: Options{BufferLimit: 1 << 30}}
	for i := 0; i < 2*collectorRowSlabSize+5; i++ {
		cSmall.rows.appendEntry(entry{key: []byte{byte(i)}, op: opPut}, true)
	}
	firstSlab0 := cSmall.rows.slabs[0]
	cSmall.rows.resetForNextSpill()
	if cSmall.rows.count != 0 || len(cSmall.rows.slabs) != 3 || cSmall.rows.slabs[0] != firstSlab0 {
		t.Fatalf("resetForNextSpill mismatch: count=%d slabs=%d", cSmall.rows.count, len(cSmall.rows.slabs))
	}
	for sIdx, slab := range cSmall.rows.slabs {
		for slotIdx := range slab {
			if slab[slotIdx].key != nil || slab[slotIdx].value != nil || slab[slotIdx].op != 0 || slab[slotIdx].seq != 0 {
				t.Fatalf("dirty slab[%d][%d] after resetForNextSpill: %+v", sIdx, slotIdx, slab[slotIdx])
			}
		}
	}
	for i := 0; i < 17; i++ {
		cSmall.rows.appendEntry(entry{key: []byte{byte(i)}, op: opPut}, true)
	}
	if len(cSmall.rows.slabs) != 3 || cSmall.rows.slabs[0] != firstSlab0 {
		t.Fatalf("append after reset allocated unexpected slabs: len=%d", len(cSmall.rows.slabs))
	}
	sSmall := make([]uint32, 4, 16)
	sSmall[:cap(sSmall)][15] = 99
	cSmall.sortOrderBuf = &sSmall
	cSmall.releaseRowsInto(func(any) { slabsPut++ }, func(any) { smallPut++ }, func(any) { ordPut++ }, func(any) { scratchPut++ }, func(any) { arenaPut++ })
	if slabsPut != 3 || smallPut != 0 || ordPut != 1 || cSmall.rows.hasRetained() || sSmall[:cap(sSmall)][15] != 0 {
		t.Fatalf("bounded release slabs=%d small=%d ord=%d retained=%v stale=%d",
			slabsPut, smallPut, ordPut, cSmall.rows.hasRetained(), sSmall[:cap(sSmall)][15])
	}
	for sIdx, slab := range []*entrySlab{firstSlab0} {
		for slotIdx := range slab {
			if slab[slotIdx].key != nil || slab[slotIdx].value != nil || slab[slotIdx].op != 0 || slab[slotIdx].seq != 0 {
				t.Fatalf("dirty slab[%d][%d] after large->small->release: %+v", sIdx, slotIdx, slab[slotIdx])
			}
		}
	}

	// Small collectors (<= collectorSmallRowMax) must stay on small slice and never borrow a 256 KiB slab even when slab pool is warm.
	warm, err := NewCollector(Options{TempDir: t.TempDir(), BufferLimit: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < collectorSmallRowMax+1; i++ {
		if err := warm.PutOwned([]byte{byte(i)}, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := warm.Load(discardWriter{}); err != nil {
		t.Fatal(err)
	}
	_ = warm.Close()

	cTiny1, err := NewCollector(Options{TempDir: t.TempDir(), BufferLimit: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer cTiny1.Close()
	cTiny2, err := NewCollector(Options{TempDir: t.TempDir(), BufferLimit: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer cTiny2.Close()
	if err := cTiny1.PutOwned([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		if err := cTiny2.PutOwned([]byte{byte(i)}, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if len(cTiny1.rows.slabs) != 0 || len(cTiny2.rows.slabs) != 0 {
		t.Fatalf("small collectors borrowed slabs with warm pool: cTiny1=%d cTiny2=%d", len(cTiny1.rows.slabs), len(cTiny2.rows.slabs))
	}
	if cap(cTiny1.rows.small) > collectorSmallRowMax || cap(cTiny2.rows.small) > collectorSmallRowMax {
		t.Fatalf("small collector cap exceeded %d: (%d,%d)", collectorSmallRowMax, cap(cTiny1.rows.small), cap(cTiny2.rows.small))
	}
}

func TestCollectorPoolItemCapsUnder1MiB(t *testing.T) {
	pageRound := func(n int) int {
		const pageSize = 8 << 10
		if n <= 0 {
			return 0
		}
		return ((n + pageSize - 1) / pageSize) * pageSize
	}
	if got := pageRound(int(unsafe.Sizeof(entrySlab{}))); got > collectorPoolItemMaxBytes {
		t.Fatalf("collectorRowSlabPool max heap bytes %d > %d", got, collectorPoolItemMaxBytes)
	}
	if got := int(unsafe.Sizeof([]entry(nil))) + collectorSmallRowMax*int(unsafe.Sizeof(entry{})); got > collectorPoolItemMaxBytes {
		t.Fatalf("collectorSmallRowsPool max item bytes %d > %d", got, collectorPoolItemMaxBytes)
	}
	if got := int(unsafe.Sizeof([]uint32(nil))) + pageRound(collectorOrderPoolMaxCapacity*int(unsafe.Sizeof(uint32(0)))); got > collectorPoolItemMaxBytes {
		t.Fatalf("collectorOrderPool max heap bytes %d > %d", got, collectorPoolItemMaxBytes)
	}
	if got := int(unsafe.Sizeof([]entryOrderRange(nil))) + pageRound(collectorRadixRangePoolMaxCapacity*int(unsafe.Sizeof(entryOrderRange{}))); got > collectorPoolItemMaxBytes {
		t.Fatalf("collectorRadixRangePool max heap bytes %d > %d", got, collectorPoolItemMaxBytes)
	}
	if got := int(unsafe.Sizeof(bufio.Reader{})) + pageRound(runIOBufferSize); got > collectorPoolItemMaxBytes {
		t.Fatalf("collectorRunReaderPool max heap bytes %d > %d", got, collectorPoolItemMaxBytes)
	}
	if got := int(unsafe.Sizeof(bufio.Writer{})) + pageRound(runIOBufferSize); got > collectorPoolItemMaxBytes {
		t.Fatalf("collectorRunWriterPool max heap bytes %d > %d", got, collectorPoolItemMaxBytes)
	}

	arena := &collectorByteArena{}
	for i := 0; i < 16; i++ {
		_ = arena.alloc(collectorArenaChunkSize)
	}
	if arena.pooledBytes() <= collectorPoolBackingMaxBytes {
		t.Fatalf("expected 16x64KiB arena (+header/slice) to exceed pool backing cap %d, got %d", collectorPoolBackingMaxBytes, arena.pooledBytes())
	}
	c := Collector{arena: arena}
	arenaPut := 0
	c.releaseArenaInto(func(any) { arenaPut++ })
	if arenaPut != 0 {
		t.Fatalf("oversized arena pooled %d times, want 0", arenaPut)
	}
	// Small 15-chunk arena (960 KiB + slice/struct header) stays strictly <= 1 MiB, zeroes payloads, and is pooled once.
	small := &collectorByteArena{}
	for i := 0; i < 15; i++ {
		buf := small.alloc(collectorArenaChunkSize)
		buf[0] = 0xab
		buf[len(buf)-1] = 0xcd
	}
	if small.pooledBytes() > collectorPoolBackingMaxBytes {
		t.Fatalf("15-chunk arena pooledBytes %d > %d", small.pooledBytes(), collectorPoolBackingMaxBytes)
	}
	cSmall := Collector{arena: small}
	cSmall.releaseArenaInto(func(any) { arenaPut++ })
	if arenaPut != 1 || small.chunks[0][0] != 0 || small.chunks[14][collectorArenaChunkSize-1] != 0 {
		t.Fatalf("small arena release put=%d ch0[0]=%d ch14[-1]=%d",
			arenaPut, small.chunks[0][0], small.chunks[14][collectorArenaChunkSize-1])
	}

	// Order buffer clearing + oversized rejection (oversized uint32 slices drop
	// without paying a multi-MB memset).
	overOrd := make([]uint32, 4, collectorOrderPoolMaxCapacity+1)
	overOrd[:cap(overOrd)][collectorOrderPoolMaxCapacity] = 77
	ordPut := 0
	releaseEntryOrderBuffer(&overOrd, func(any) { ordPut++ })
	if ordPut != 0 || overOrd != nil {
		t.Fatalf("oversized order buffer release put=%d slice=%v", ordPut, overOrd)
	}
	smallOrd := make([]uint32, 2, 16)
	smallOrd[0] = 11
	smallOrd[:cap(smallOrd)][15] = 22
	releaseEntryOrderBuffer(&smallOrd, func(any) { ordPut++ })
	if ordPut != 1 || len(smallOrd) != 0 || smallOrd[:cap(smallOrd)][0] != 0 || smallOrd[:cap(smallOrd)][15] != 0 {
		t.Fatalf("small order buffer release put=%d len=%d", ordPut, len(smallOrd))
	}
}

func TestPutEncodedRollbackOnSpillFailure(t *testing.T) {
	failErr := errors.New("boom spill checkpoint")
	for _, tc := range []struct {
		name        string
		bufferLimit int
		firstKeyLen int
		firstValLen int
		failKeyLen  int
		failValLen  int
		useKeyAsVal bool
	}{
		{
			name:        "PutEncoded_Small",
			bufferLimit: 120,
			firstKeyLen: 8,
			firstValLen: 32,
			failKeyLen:  8,
			failValLen:  32,
		},
		{
			name:        "PutEncodedKeyAsValue_Small",
			bufferLimit: 120,
			firstKeyLen: 40,
			failKeyLen:  40,
			useKeyAsVal: true,
		},
		{
			// 60 KiB prefilled in chunk 0, then 10 KiB reservation crosses into chunk 1 and triggers spill failure.
			name:        "PutEncoded_ChunkCrossing",
			bufferLimit: 70 << 10,
			firstKeyLen: 8,
			firstValLen: (60 << 10) - 8,
			failKeyLen:  8,
			failValLen:  (10 << 10) - 8,
		},
		{
			// Existing small chunk 0, then >64 KiB oversized chunk triggers spill failure and is dropped by rollback.
			name:        "PutEncoded_OversizedReservation",
			bufferLimit: 75 << 10,
			firstKeyLen: 8,
			firstValLen: 64,
			failKeyLen:  8,
			failValLen:  (76 << 10),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shouldFail := false
			c := newTestCollector(t, Options{
				BufferLimit: tc.bufferLimit,
				Checkpoint: func(uint64) error {
					if shouldFail {
						return failErr
					}
					return nil
				},
			})
			defer c.Close()

			writeRow := func(kLen, vLen int, payload byte) error {
				if tc.useKeyAsVal {
					return c.PutEncodedKeyAsValue(kLen, func(k []byte) {
						k[0] = payload
					})
				}
				return c.PutEncoded(kLen, vLen, func(k, v []byte) {
					k[0] = payload
					v[0] = payload
				})
			}

			if err := writeRow(tc.firstKeyLen, tc.firstValLen, 1); err != nil {
				t.Fatalf("first write: %v", err)
			}
			wantPayloads := []byte{1}
			for byte(len(wantPayloads)) < 2 && c.bufferBytes+tc.failKeyLen+tc.failValLen+runEntryHeaderSize < tc.bufferLimit {
				p := byte(len(wantPayloads) + 1)
				if err := writeRow(tc.firstKeyLen, tc.firstValLen, p); err != nil {
					t.Fatalf("warmup write: %v", err)
				}
				wantPayloads = append(wantPayloads, p)
			}

			beforeRows := c.rows.count
			beforeBytes := c.bufferBytes
			beforeStats := c.Stats()
			beforeSeq := c.seq
			beforeCP := c.arena.checkpoint()

			// Crossing BufferLimit MUST fail via Checkpoint.
			shouldFail = true
			sawFail := false
			for i := byte(len(wantPayloads) + 1); i <= 20; i++ {
				err := writeRow(tc.failKeyLen, tc.failValLen, i)
				if err != nil {
					if !errors.Is(err, failErr) {
						t.Fatalf("unexpected error: %v", err)
					}
					sawFail = true
					break
				}
				wantPayloads = append(wantPayloads, i)
				beforeRows = c.rows.count
				beforeBytes = c.bufferBytes
				beforeStats = c.Stats()
				beforeSeq = c.seq
				beforeCP = c.arena.checkpoint()
			}
			if !sawFail {
				t.Fatal("expected spill failure error, loop finished without error")
			}

			if c.rows.count != beforeRows || c.bufferBytes != beforeBytes {
				t.Fatalf("row rollback mismatch: rows=%d/%d bytes=%d/%d", c.rows.count, beforeRows, c.bufferBytes, beforeBytes)
			}
			if c.Stats() != beforeStats || c.seq != beforeSeq {
				t.Fatalf("stats/seq rollback mismatch: stats=%+v/%+v seq=%d/%d", c.Stats(), beforeStats, c.seq, beforeSeq)
			}
			afterCP := c.arena.checkpoint()
			if afterCP != beforeCP {
				t.Fatalf("arena leaked across failed spill: got=%+v want=%+v", afterCP, beforeCP)
			}

			// Verify subsequent writes succeed once checkpoint recovers and only committed entries survive.
			shouldFail = false
			if err := writeRow(tc.firstKeyLen, tc.firstValLen, 99); err != nil {
				t.Fatalf("post-recovery write: %v", err)
			}
			wantPayloads = append(wantPayloads, 99)
			var gotPayloads []byte
			if _, err := c.Iterate(func(k, v []byte) error {
				if len(k) == 0 || len(v) == 0 {
					return errors.New("unexpected empty key/value")
				}
				if k[0] != v[0] {
					return fmt.Errorf("key/value mismatch: %d != %d", k[0], v[0])
				}
				gotPayloads = append(gotPayloads, k[0])
				return nil
			}); err != nil {
				t.Fatalf("Iterate: %v", err)
			}
			if !bytes.Equal(gotPayloads, wantPayloads) {
				t.Fatalf("payloads = %v, want %v", gotPayloads, wantPayloads)
			}
		})
	}
}

func TestPutEncodedRejectsReentrantWritesAndLifecycle(t *testing.T) {
	// Include a prior spill so runFiles is non-empty and arena is active.
	c := newTestCollector(t, Options{BufferLimit: 48})
	defer c.Close()

	if err := c.PutEncoded(4, 32, func(k, v []byte) {
		k[0], v[0] = 1, 1
	}); err != nil {
		t.Fatalf("seed PutEncoded failed: %v", err)
	}
	if c.Stats().SpilledRuns != 1 || len(c.runFiles) != 1 || c.rows.count != 0 {
		t.Fatalf("expected initial spill before reentrancy test, stats=%+v runFiles=%d rows=%d",
			c.Stats(), len(c.runFiles), c.rows.count)
	}

	var nestedErrs [8]error
	writer := newRecordingWriter()
	if err := c.PutEncoded(4, 4, func(k, v []byte) {
		k[0], v[0] = 2, 2
		nestedErrs[0] = c.Put([]byte("n0"), []byte("v0"))
		nestedErrs[1] = c.PutOwned([]byte("n1"), []byte("v1"))
		nestedErrs[2] = c.PutEncoded(4, 4, func(nk, nv []byte) {})
		nestedErrs[3] = c.Delete([]byte("n3"))
		_, nestedErrs[4] = c.Load(writer)
		_, nestedErrs[5] = c.LoadInterruptible(writer, func() bool { return true })
		_, nestedErrs[6] = c.Iterate(func(ik, iv []byte) error { return nil })
		nestedErrs[7] = c.Close()
		// Re-write after rejected lifecycle calls to ensure arena stayed untouched.
		k[1], v[1] = 0x55, 0x55
	}); err != nil {
		t.Fatalf("outer PutEncoded failed: %v", err)
	}
	for i, nerr := range nestedErrs {
		if nerr == nil {
			t.Fatalf("nestedErrs[%d] = nil, expected reentrancy error", i)
		}
	}
	if len(writer.ops) != 0 {
		t.Fatalf("rejected reentrant loads wrote %d ops", len(writer.ops))
	}
	if c.closed || c.loaded {
		t.Fatalf("reentrant lifecycle calls mutated collector state: closed=%v loaded=%v", c.closed, c.loaded)
	}

	var keyAsValErrs [3]error
	if err := c.PutEncodedKeyAsValue(4, func(k []byte) {
		k[0], k[1] = 3, 0x66
		keyAsValErrs[0] = c.PutEncodedKeyAsValue(4, func(nk []byte) {})
		_, keyAsValErrs[1] = c.LoadInterruptible(writer, func() bool { return true })
		keyAsValErrs[2] = c.Close()
	}); err != nil {
		t.Fatalf("outer PutEncodedKeyAsValue failed: %v", err)
	}
	for i, nerr := range keyAsValErrs {
		if nerr == nil {
			t.Fatalf("keyAsValErrs[%d] = nil, expected reentrancy error", i)
		}
	}

	// Flag must be cleared so subsequent writes and Iterate succeed cleanly.
	if err := c.Put([]byte{4, 0x77}, []byte{4, 0x77}); err != nil {
		t.Fatalf("post-callback Put failed: %v", err)
	}
	if got := c.Stats().Collected; got != 4 {
		t.Fatalf("Collected=%d, want 4", got)
	}
	var gotFirstBytes [][2]byte
	if _, err := c.Iterate(func(k, v []byte) error {
		gotFirstBytes = append(gotFirstBytes, [2]byte{k[0], k[1]})
		if k[0] != v[0] || k[1] != v[1] {
			return fmt.Errorf("entry corruption: k=%x v=%x", k, v)
		}
		return nil
	}); err != nil {
		t.Fatalf("Iterate after rejected reentrant lifecycle failed: %v", err)
	}
	if len(gotFirstBytes) != 4 {
		t.Fatalf("Iterate count=%d, want 4", len(gotFirstBytes))
	}
}

func TestPutEncodedRollbackOnEncodePanic(t *testing.T) {
	panicErr := errors.New("boom encode panic")
	for _, tc := range []struct {
		name        string
		keyLen      int
		valLen      int
		useKeyAsVal bool
	}{
		{name: "PutEncoded_Inline", keyLen: 8, valLen: 64},
		{name: "PutEncoded_OversizedChunk", keyLen: 8, valLen: 72 << 10},
		{name: "PutEncodedKeyAsValue_OversizedChunk", keyLen: 72 << 10, useKeyAsVal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCollector(t, Options{BufferLimit: 1 << 20})
			defer c.Close()

			if err := c.PutEncoded(4, 4, func(k, v []byte) {
				copy(k, "k001")
				copy(v, "v001")
			}); err != nil {
				t.Fatalf("seed PutEncoded: %v", err)
			}
			beforeCP := c.arena.checkpoint()

			var recovered any
			func() {
				defer func() {
					recovered = recover()
				}()
				if tc.useKeyAsVal {
					_ = c.PutEncodedKeyAsValue(tc.keyLen, func(k []byte) {
						k[0] = 0xff
						panic(panicErr)
					})
				} else {
					_ = c.PutEncoded(tc.keyLen, tc.valLen, func(k, v []byte) {
						k[0], v[0] = 0xff, 0xff
						panic(panicErr)
					})
				}
			}()

			if recovered != panicErr {
				t.Fatalf("recovered=%v, want %v", recovered, panicErr)
			}
			if c.inEncodeCallback {
				t.Fatal("inEncodeCallback remained true after encode panic")
			}
			if gotCP := c.arena.checkpoint(); gotCP != beforeCP {
				t.Fatalf("arena leaked across encode panic: got=%+v want=%+v", gotCP, beforeCP)
			}
			if err := c.PutEncoded(4, 4, func(k, v []byte) {
				copy(k, "k002")
				copy(v, "v002")
			}); err != nil {
				t.Fatalf("post-panic PutEncoded: %v", err)
			}
			var gotKeys []string
			if _, err := c.Iterate(func(k, v []byte) error {
				gotKeys = append(gotKeys, string(k)+":"+string(v))
				return nil
			}); err != nil {
				t.Fatalf("Iterate after panic recovery: %v", err)
			}
			if len(gotKeys) != 2 || gotKeys[0] != "k001:v001" || gotKeys[1] != "k002:v002" {
				t.Fatalf("unexpected Iterate entries: %v", gotKeys)
			}
		})
	}
}

func TestPutEncodedSpillFailureAtSlabBoundaries(t *testing.T) {
	failErr := errors.New("slab boundary spill failure")
	for _, targetRows := range []int{collectorSmallRowMax + 1, collectorRowSlabSize + 1} {
		t.Run(fmt.Sprint(targetRows), func(t *testing.T) {
			const rowBytes = 8 + 16 + runEntryHeaderSize
			shouldFail := false
			checkpointCalls := 0
			sawAllocatedSortBuffers := false
			nestedInterruptCalled := false
			var reentrantLoadErr error
			var c *Collector
			c = newTestCollector(t, Options{
				BufferLimit: targetRows * rowBytes,
				Checkpoint: func(uint64) error {
					if !shouldFail {
						return nil
					}
					checkpointCalls++
					// Fail on the post-sort checkpoint so both sortOrderBuf and
					// radix sortScratchBuf are genuinely allocated before failure,
					// and verify reentrant LoadInterruptible is rejected BEFORE
					// consulting interrupted or touching outer sort buffers.
					if checkpointCalls == 2 {
						ordPtr, scratchPtr := c.sortOrderBuf, c.sortScratchBuf
						sawAllocatedSortBuffers = ordPtr != nil && scratchPtr != nil
						_, reentrantLoadErr = c.LoadInterruptible(discardWriter{}, func() bool {
							nestedInterruptCalled = true
							return true
						})
						if c.sortOrderBuf != ordPtr || c.sortScratchBuf != scratchPtr {
							t.Errorf("reentrant LoadInterruptible disturbed outer sort buffers")
						}
						return failErr
					}
					return nil
				},
			})
			defer c.Close()

			for i := 0; i < targetRows-1; i++ {
				idx := i
				if err := c.PutEncoded(8, 16, func(k, v []byte) {
					binary.BigEndian.PutUint64(k, uint64(idx))
					binary.BigEndian.PutUint64(v, uint64(idx+1))
				}); err != nil {
					t.Fatalf("write[%d]: %v", i, err)
				}
			}
			beforeRows := c.rows.count
			beforeBytes := c.bufferBytes
			beforeStats := c.Stats()
			beforeSeq := c.seq
			beforeCP := c.arena.checkpoint()

			shouldFail = true
			err := c.PutEncoded(8, 16, func(k, v []byte) {
				binary.BigEndian.PutUint64(k, uint64(targetRows))
				binary.BigEndian.PutUint64(v, uint64(targetRows+1))
			})
			if !errors.Is(err, failErr) {
				t.Fatalf("expected %v at row %d, got %v", failErr, targetRows, err)
			}
			if !sawAllocatedSortBuffers {
				t.Fatalf("post-sort checkpoint did not observe allocated sort buffers at row %d", targetRows)
			}
			if reentrantLoadErr == nil || errors.Is(reentrantLoadErr, ErrLoadInterrupted) || nestedInterruptCalled {
				t.Fatalf("reentrant LoadInterruptible guard failed at row %d: err=%v nestedInterrupt=%v", targetRows, reentrantLoadErr, nestedInterruptCalled)
			}
			if c.rows.count != beforeRows || c.bufferBytes != beforeBytes || c.Stats() != beforeStats || c.seq != beforeSeq {
				t.Fatalf("rollback mismatch at row %d: rows=%d/%d stats=%+v/%+v", targetRows, c.rows.count, beforeRows, c.Stats(), beforeStats)
			}
			if gotCP := c.arena.checkpoint(); gotCP != beforeCP {
				t.Fatalf("arena mismatch: %+v vs %+v", gotCP, beforeCP)
			}
			if c.sortOrderBuf != nil || c.sortScratchBuf != nil {
				t.Fatalf("failed spill retained sort buffers: order=%v scratch=%v", c.sortOrderBuf != nil, c.sortScratchBuf != nil)
			}

			shouldFail = false
			if err := c.PutEncoded(8, 16, func(k, v []byte) {
				binary.BigEndian.PutUint64(k, uint64(targetRows-1))
				binary.BigEndian.PutUint64(v, uint64(targetRows+99))
			}); err != nil {
				t.Fatalf("recovery write[%d]: %v", targetRows, err)
			}
			var gotCount uint64
			stats, err := c.Iterate(func(k, v []byte) error {
				gotCount++
				return nil
			})
			if err != nil {
				t.Fatalf("Iterate: %v", err)
			}
			if gotCount != uint64(targetRows) || stats.Applied != uint64(targetRows) || stats.SpilledRuns != 1 {
				t.Fatalf("got=%d stats=%+v, want %d across 1 spill", gotCount, stats, targetRows)
			}
		})
	}
}

func TestCollectorInMemoryInterruptAfterSortReleasesSortBuffers(t *testing.T) {
	const total = 1500
	c := newTestCollector(t, Options{BufferLimit: 1 << 20})
	defer c.Close()

	for i := total - 1; i >= 0; i-- {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		if err := c.PutOwned(k[:], []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}

	var partial []uint64
	interruptNow := false
	_, err := c.LoadInterruptible(&recordingHookWriter{
		onPut: func(k, v []byte) error {
			partial = append(partial, binary.BigEndian.Uint64(k))
			interruptNow = true
			return nil
		},
	}, func() bool {
		return interruptNow
	})
	if !errors.Is(err, ErrLoadInterrupted) {
		t.Fatalf("err = %v, want ErrLoadInterrupted", err)
	}
	if len(partial) != 1024 {
		t.Fatalf("expected 1024 partial Puts before interrupt check, got %d", len(partial))
	}
	if c.sortOrderBuf != nil || c.sortScratchBuf != nil {
		t.Fatalf("in-memory interrupt retained sort buffers: order=%v scratch=%v", c.sortOrderBuf != nil, c.sortScratchBuf != nil)
	}
	if c.rows.count != total {
		t.Fatalf("rows discarded across retryable interrupt: got %d want %d", c.rows.count, total)
	}

	var got []uint64
	stats, err := c.Iterate(func(k, v []byte) error {
		got = append(got, binary.BigEndian.Uint64(k))
		return nil
	})
	if err != nil {
		t.Fatalf("retry Iterate: %v", err)
	}
	if stats.Applied != total || len(got) != total {
		t.Fatalf("stats=%+v got=%d", stats, len(got))
	}
	for i := 0; i < total; i++ {
		if got[i] != uint64(i) {
			t.Fatalf("got[%d]=%d, want %d", i, got[i], i)
		}
	}
}

type recordingHookWriter struct {
	onPut func(k, v []byte) error
}

func (w *recordingHookWriter) Put(k, v []byte) error { return w.onPut(k, v) }
func (w *recordingHookWriter) Delete([]byte) error   { return nil }

func TestCollectorArenaDetachesOversizedAndClipsAdjacentViews(t *testing.T) {
	// BASE-B3-01: mixed oversized (>64 KiB) + normal allocations across repeated
	// spills must NOT accumulate skipped 64 KiB chunks.
	c := newTestCollector(t, Options{BufferLimit: 128 << 10})
	defer c.Close()
	// Start from a fresh arena so a warm pooled arena from prior tests does not
	// obscure the chunk-growth check.
	c.arena = &collectorByteArena{}
	for i := 0; i < 20; i++ {
		if err := c.PutEncoded(16, (80<<10)-16, func(k, v []byte) {
			binary.BigEndian.PutUint64(k, uint64(i*2))
			v[0] = byte(i)
		}); err != nil {
			t.Fatalf("oversized PutEncoded[%d]: %v", i, err)
		}
		if err := c.PutEncoded(16, (48<<10)-16, func(k, v []byte) {
			binary.BigEndian.PutUint64(k, uint64(i*2+1))
			v[0] = byte(i + 1)
		}); err != nil {
			t.Fatalf("normal PutEncoded[%d]: %v", i, err)
		}
	}
	if c.Stats().SpilledRuns < 10 {
		t.Fatalf("expected >= 10 spills, got %d", c.Stats().SpilledRuns)
	}
	if len(c.arena.chunks) > 2 {
		t.Fatalf("arena leaked ordinary chunks across mixed-size spills: chunks=%d", len(c.arena.chunks))
	}

	// BASE-B3-02: PutEncodedKeyAsValue slices must be capacity-clipped so
	// appending in an Iterate visitor cannot overwrite adjacent records.
	c2 := newTestCollector(t, Options{BufferLimit: 1 << 20})
	defer c2.Close()
	if err := c2.PutEncodedKeyAsValue(2, func(k []byte) { copy(k, "aa") }); err != nil {
		t.Fatal(err)
	}
	if err := c2.PutEncodedKeyAsValue(2, func(k []byte) { copy(k, "bb") }); err != nil {
		t.Fatal(err)
	}
	var seen []string
	if _, err := c2.Iterate(func(k, v []byte) error {
		seen = append(seen, string(k))
		_ = append(v, 'X', 'Y')
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != "aa" || seen[1] != "bb" {
		t.Fatalf("adjacent PutEncodedKeyAsValue views corrupted: %v", seen)
	}
}
