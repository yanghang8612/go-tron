package rawdb

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func TestStripTransactionInfoID(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
		want []byte
	}{
		{"empty", nil, nil},
		{"absent", []byte{0x10, 0x81, 0}, []byte{0x10, 0x81, 0}},
		{"other wire type", []byte{0x08, 0x01}, []byte{0x08, 0x01}},
		{"only empty ID", []byte{0x0a, 0}, []byte{}},
		{"middle", []byte{0x10, 0x81, 0, 0x0a, 1, 7, 0x18, 9}, []byte{0x10, 0x81, 0, 0x18, 9}},
		{"repeated", []byte{0x0a, 0, 0x08, 1, 0x0a, 2, 5, 6, 0x10, 9, 0x0a, 0}, []byte{0x08, 1, 0x10, 9}},
		{"nested", []byte{0x42, 2, 0x0a, 0, 0x0a, 0}, []byte{0x42, 2, 0x0a, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := bytes.Clone(tc.data)
			got, removed, err := stripTransactionInfoID(tc.data)
			if err != nil || removed != len(tc.data)-len(tc.want) || !bytes.Equal(got, tc.want) {
				t.Fatalf("got %x, removed %d, err %v, want %x", got, removed, err, tc.want)
			}
			if !bytes.Equal(before, tc.data) {
				t.Fatal("input mutated")
			}
			if removed == 0 && len(got) != 0 && &got[0] != &tc.data[0] {
				t.Fatal("unchanged result must alias input")
			}
		})
	}
}

func TestStripTransactionInfoIDsMixed(t *testing.T) {
	// An ID-less receipt between two stripped receipts must never be reused as
	// writable scratch. A non-minimal outer tag and length are canonicalized
	// when any ID is stripped, even if the first receipt has no ID.
	tail := []byte{
		0x10, 1,
		0x1a, 5, 0x0a, 1, 7, 0x10, 2,
		0x1a, 2, 0x10, 3,
		0x1a, 4, 0x10, 4, 0x0a, 0,
		0x1a, 2, 0x0a, 0,
		0x18, 5,
	}
	want := []byte{
		0x08, 0x81, 0,
		0x1a, 2, 0x10, 1,
		0x1a, 2, 0x10, 2,
		0x1a, 2, 0x10, 3,
		0x1a, 2, 0x10, 4,
		0x1a, 0,
		0x18, 5,
	}
	for _, header := range [][]byte{{0x1a, 2}, {0x9a, 0, 2}, {0x1a, 0x82, 0}} {
		data := append([]byte{0x08, 0x81, 0}, header...)
		data = append(data, tail...)
		before := bytes.Clone(data)
		got, removed, err := stripTransactionInfoIDs(data)
		if err != nil || removed != 7 || !bytes.Equal(got, want) {
			t.Fatalf("header %x got %x, removed %d, err %v, want %x", header, got, removed, err, want)
		}
		if !bytes.Equal(data, before) {
			t.Fatal("input mutated during scratch reuse")
		}
	}
}

func TestStripTransactionInfoIDMalformed(t *testing.T) {
	for _, data := range [][]byte{{0x80}, {0x0a, 2, 1}, {0x0a, 0, 0x10, 0x80}, {0x0a, 0, 0}} {
		if got, removed, err := stripTransactionInfoID(data); err == nil || got != nil || removed != 0 {
			t.Fatalf("malformed receipt %x returned %x, %d, %v", data, got, removed, err)
		}
		ret := protowire.AppendBytes([]byte{0x1a}, data)
		if got, removed, err := stripTransactionInfoIDs(ret); err == nil || got != nil || removed != 0 {
			t.Fatalf("malformed receipt in %x returned %x, %d, %v", ret, got, removed, err)
		}
	}
	for _, data := range [][]byte{{0x80}, {0x1a, 2, 1}, {0x1a, 2, 0x0a, 0, 0x08}} {
		if got, removed, err := stripTransactionInfoIDs(data); err == nil || got != nil || removed != 0 {
			t.Fatalf("malformed row %x returned %x, %d, %v", data, got, removed, err)
		}
	}
}

func TestStripTransactionInfoIDNoAlloc(t *testing.T) {
	data := bytes.Repeat([]byte{0x10, 7}, 128)
	ret := protowire.AppendBytes([]byte{0x1a}, data)
	allocs := testing.AllocsPerRun(100, func() {
		got, removed, err := stripTransactionInfoID(data)
		if err != nil || removed != 0 || &got[0] != &data[0] {
			t.Fatal("expected original receipt")
		}
		got, removed, err = stripTransactionInfoIDs(ret)
		if err != nil || removed != 0 || &got[0] != &ret[0] {
			t.Fatal("expected original row")
		}
	})
	if allocs != 0 {
		t.Fatalf("ID-less receipt allocated %v times, want 0", allocs)
	}
}

func BenchmarkStripTransactionInfoIDs(b *testing.B) {
	for _, tc := range []struct {
		name    string
		idEvery int
	}{
		{"AllIDs", 1},
		{"Mixed", 2},
		{"NoIDs", 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			data := []byte{0x08, 7}
			wantRemoved := 0
			for i := 0; i < 128; i++ {
				var info []byte
				if tc.idEvery > 0 && i%tc.idEvery == 0 {
					info = protowire.AppendBytes([]byte{0x0a}, bytes.Repeat([]byte{byte(i)}, 32))
					wantRemoved += len(info)
				}
				info = append(info, 0x10, 0x80, 1, 0x18, 7, 0x2a)
				info = protowire.AppendBytes(info, bytes.Repeat([]byte{byte(i)}, 96))
				data = protowire.AppendBytes(append(data, 0x1a), info)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, removed, err := stripTransactionInfoIDs(data); err != nil || removed != wantRemoved {
					b.Fatalf("removed %d, err %v", removed, err)
				}
			}
		})
	}
}
