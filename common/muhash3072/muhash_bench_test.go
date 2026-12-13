package muhash3072

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"testing"
)

func BenchmarkAccumulatorBlockUpdates(b *testing.B) {
	for _, n := range []int{0, 1, 64, 256} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			before, after := make([][32]byte, n), make([][32]byte, n)
			old, next := NewAccumulator(), NewAccumulator()
			for i := range before {
				var seed [9]byte
				binary.BigEndian.PutUint64(seed[:8], uint64(i))
				before[i] = sha256.Sum256(seed[:])
				seed[8] = 1
				after[i] = sha256.Sum256(seed[:])
				if err := old.Insert(before[i][:]); err != nil {
					b.Fatal(err)
				}
				if err := next.Insert(after[i][:]); err != nil {
					b.Fatal(err)
				}
			}
			base, err := old.Finalize()
			if err != nil {
				b.Fatal(err)
			}
			want, err := next.Finalize()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				a, e := FromState(base.State)
				if e != nil {
					b.Fatal(e)
				}
				a, e = a.Clone()
				if e != nil {
					b.Fatal(e)
				}
				for j := range before {
					if e := a.Remove(before[j][:]); e != nil {
						b.Fatal(e)
					}
					if e := a.Insert(after[j][:]); e != nil {
						b.Fatal(e)
					}
				}
				got, e := a.Finalize()
				if e != nil || got != want {
					b.Fatal(e, "state mismatch")
				}
			}
		})
	}
}

func BenchmarkMuHashOps(b *testing.B) {
	items := make([][32]byte, 64)
	for i := range items {
		var seed [8]byte
		binary.BigEndian.PutUint64(seed[:], uint64(i+1))
		items[i] = sha256.Sum256(seed[:])
	}

	b.Run("Insert", func(b *testing.B) {
		a := NewAccumulator()
		_ = a.Insert(items[0][:])
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := a.Insert(items[i%len(items)][:]); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Remove", func(b *testing.B) {
		a := NewAccumulator()
		_ = a.Remove(items[0][:])
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := a.Remove(items[i%len(items)][:]); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Combine", func(b *testing.B) {
		a := NewAccumulator()
		other := NewAccumulator()
		_ = a.Insert(items[0][:])
		_ = other.Insert(items[1][:])
		_ = other.Remove(items[2][:])
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := a.Combine(other); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Finalize", func(b *testing.B) {
		a := NewAccumulator()
		_ = a.Insert(items[0][:])
		_ = a.Remove(items[1][:])
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := a.Finalize(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
