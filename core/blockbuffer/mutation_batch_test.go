package blockbuffer

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
)

func TestApplyMutationBatchParityOrderDefensiveCopyAndRace(t *testing.T) {
	baseBatch := rawdb.NewMemoryDatabase()
	baseSingle := rawdb.NewMemoryDatabase()
	defer func() { _ = baseBatch.Close(); _ = baseSingle.Close() }()

	// Seed base keys that will be overwritten, deleted, or kept.
	for i := 0; i < 32; i++ {
		k := fmt.Sprintf("kv-seed-%04d", i)
		v := fmt.Sprintf("base-val-%04d", i)
		_ = baseBatch.Put([]byte(k), []byte(v))
		_ = baseSingle.Put([]byte(k), []byte(v))
	}

	bufBatch := New(baseBatch)
	bufSingle := New(baseSingle)
	bufBatch.SetMaxInflight(4)
	bufSingle.SetMaxInflight(4)

	type op struct {
		key string
		val []byte
		del bool
	}
	ops := []op{
		{key: "kv-seed-0001", val: []byte("updated-1")},
		{key: "kv-seed-0002", del: true},
		{key: "kv-seed-0003", val: []byte("temp-3")},
		{key: "kv-seed-0003", del: true}, // duplicate key: put then delete -> must end deleted
		{key: "kv-seed-0004", del: true},
		{key: "kv-seed-0004", val: []byte("revived-4")}, // duplicate key: delete then put -> must end revived
		{key: "kv-empty-val", val: []byte{}},
		{key: "kv-nil-val", val: nil},
	}
	for i := 0; i < 200; i++ {
		ops = append(ops, op{
			key: fmt.Sprintf("kv-item-%04d", i),
			val: bytes.Repeat([]byte{byte(i + 1)}, 33),
		})
	}
	// Overwrite several items in-batch to verify last-writer-wins order.
	for i := 0; i < 20; i++ {
		ops = append(ops, op{
			key: fmt.Sprintf("kv-item-%04d", i*5),
			val: []byte(fmt.Sprintf("final-override-%04d", i)),
		})
	}

	// Test both Buffer.ApplyMutationBatch (active layer) and LayerView.ApplyMutationBatch.
	for _, useView := range []bool{false, true} {
		h1 := common.Hash{1: 1}
		bufBatch.BeginBlock(h1, 1)
		hB, _ := bufBatch.NewestInflight()
		bufSingle.BeginBlock(h1, 1)
		hS, _ := bufSingle.NewestInflight()

		// Pre-populate prefix iterator / snapshot on layer so invalidation is exercised.
		it := bufBatch.NewIterator([]byte("kv-"), nil)
		for it.Next() {
		}
		it.Release()

		totalKey, totalVal := 0, 0
		for _, o := range ops {
			totalKey += len(o.key)
			if !o.del {
				totalVal += len(o.val)
			}
		}

		// Reuse scratch slices inside next(i) to prove defensive copy before advancing.
		scratchKey := make([]byte, 0, 64)
		scratchVal := make([]byte, 0, 64)
		nextFn := func(i int) ([]byte, []byte, bool) {
			o := ops[i]
			scratchKey = append(scratchKey[:0], o.key...)
			if o.del {
				return scratchKey, nil, true
			}
			scratchVal = append(scratchVal[:0], o.val...)
			return scratchKey, scratchVal, false
		}

		var err error
		if useView {
			err = bufBatch.ViewLayer(hB).ApplyMutationBatch(len(ops), totalKey, totalVal, nextFn)
		} else {
			err = bufBatch.ApplyMutationBatch(len(ops), totalKey, totalVal, nextFn)
		}
		if err != nil {
			t.Fatalf("useView=%v ApplyMutationBatch failed: %v", useView, err)
		}
		// Clobber scratch buffers after call to prove no aliasing.
		for i := range scratchKey {
			scratchKey[i] = 0xFF
		}
		for i := range scratchVal {
			scratchVal[i] = 0xAA
		}

		// Apply identical ops individually to reference buffer.
		vS := bufSingle.ViewLayer(hS)
		for _, o := range ops {
			if o.del {
				if err := vS.Delete([]byte(o.key)); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := vS.Put([]byte(o.key), o.val); err != nil {
					t.Fatal(err)
				}
			}
		}

		if err := bufBatch.CommitInflight(hB); err != nil {
			t.Fatal(err)
		}
		if err := bufSingle.CommitInflight(hS); err != nil {
			t.Fatal(err)
		}

		// Compare every iterated key/value byte-for-byte.
		itB := bufBatch.NewIterator([]byte("kv-"), nil)
		itS := bufSingle.NewIterator([]byte("kv-"), nil)
		count := 0
		for {
			nb, ns := itB.Next(), itS.Next()
			if nb != ns {
				t.Fatalf("useView=%v iterator length mismatch at item %d: batch=%v single=%v", useView, count, nb, ns)
			}
			if !nb {
				break
			}
			if !bytes.Equal(itB.Key(), itS.Key()) || !bytes.Equal(itB.Value(), itS.Value()) {
				t.Fatalf("useView=%v mismatch at item %d: batch=(%q,%x) single=(%q,%x)", useView, count, itB.Key(), itB.Value(), itS.Key(), itS.Value())
			}
			count++
		}
		itB.Release()
		itS.Release()
		if count == 0 {
			t.Fatal("expected non-empty iteration")
		}

		// Verify deleted keys return not-found on Get/Has.
		for _, gone := range []string{"kv-seed-0002", "kv-seed-0003"} {
			if has, err := bufBatch.Has([]byte(gone)); err != nil || has {
				t.Fatalf("useView=%v expected %q deleted, got has=%v err=%v", useView, gone, has, err)
			}
		}

		// Verify fail-closed bounds checks.
		bufBatch.BeginBlock(common.Hash{1: 2}, 2)
		hErr, _ := bufBatch.NewestInflight()
		if err := bufBatch.ViewLayer(hErr).ApplyMutationBatch(1, 2, 0, func(int) ([]byte, []byte, bool) {
			return []byte("too-long-key"), nil, true
		}); err == nil {
			t.Fatal("expected error when key exceeds reserved arena")
		}
		if err := bufBatch.ViewLayer(hErr).ApplyMutationBatch(1, 3, 2, func(int) ([]byte, []byte, bool) {
			return []byte("abc"), []byte("too-long-val"), false
		}); err == nil {
			t.Fatal("expected error when value exceeds reserved arena")
		}
		if err := bufBatch.ViewLayer(hErr).ApplyMutationBatch(1, -1, 0, func(int) ([]byte, []byte, bool) {
			return nil, nil, true
		}); err == nil {
			t.Fatal("expected error for negative byte size")
		}
		bufBatch.DiscardInflight(hErr)

		// Verify concurrent reads while writing into another in-flight layer under -race.
		bufBatch.BeginBlock(common.Hash{1: 3}, 2)
		hConc, _ := bufBatch.NewestInflight()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_, _ = bufBatch.Get([]byte(fmt.Sprintf("kv-item-%04d", i)))
			}
		}()
		go func() {
			defer wg.Done()
			_ = bufBatch.ViewLayer(hConc).ApplyMutationBatch(50, 50*12, 50*8, func(i int) ([]byte, []byte, bool) {
				var k [12]byte
				copy(k[:], "kv-conc-")
				binary.BigEndian.PutUint32(k[8:], uint32(i))
				var v [8]byte
				binary.BigEndian.PutUint64(v[:], uint64(i))
				return k[:], v[:], false
			})
		}()
		wg.Wait()
		bufBatch.DiscardInflight(hConc)

		// Clean buffers for second iteration.
		bufBatch.Discard()
		bufSingle.Discard()
	}
}

func BenchmarkLayerViewApplyMutationBatch(b *testing.B) {
	const count = 400
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	totalKey, totalVal := 0, 0
	for i := 0; i < count; i++ {
		k := make([]byte, 64)
		copy(k, "sk-")
		binary.BigEndian.PutUint64(k[56:], uint64(i))
		v := make([]byte, 33)
		v[0] = 0x01
		binary.BigEndian.PutUint64(v[25:], uint64(i+1))
		keys[i] = k
		vals[i] = v
		totalKey += len(k)
		totalVal += len(v)
	}

	b.Run("ApplyMutationBatch", func(b *testing.B) {
		base := rawdb.NewMemoryDatabase()
		defer func() { _ = base.Close() }()
		buf := New(base)
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			var bh common.Hash
			binary.BigEndian.PutUint64(bh[24:], uint64(iter+1))
			buf.BeginBlock(bh, uint64(iter+1))
			h, _ := buf.NewestInflight()
			v := buf.ViewLayer(h)
			if err := v.ApplyMutationBatch(count, totalKey, totalVal, func(i int) ([]byte, []byte, bool) {
				return keys[i], vals[i], false
			}); err != nil {
				b.Fatal(err)
			}
			buf.DiscardInflight(h)
		}
	})

	b.Run("IndividualPut", func(b *testing.B) {
		base := rawdb.NewMemoryDatabase()
		defer func() { _ = base.Close() }()
		buf := New(base)
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			var bh common.Hash
			binary.BigEndian.PutUint64(bh[24:], uint64(iter+1))
			buf.BeginBlock(bh, uint64(iter+1))
			h, _ := buf.NewestInflight()
			v := buf.ViewLayer(h)
			for i := 0; i < count; i++ {
				if err := v.Put(keys[i], vals[i]); err != nil {
					b.Fatal(err)
				}
			}
			buf.DiscardInflight(h)
		}
	})
}
