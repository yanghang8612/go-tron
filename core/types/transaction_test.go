package types

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"sync"
	"testing"
	"unsafe"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestTransactionHash(t *testing.T) {
	transfer := &contractpb.TransferContract{
		OwnerAddress: []byte{0x41, 0x01},
		ToAddress:    []byte{0x41, 0x02},
		Amount:       1000000,
	}
	anyParam, _ := anypb.New(transfer)

	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: anyParam,
				},
			},
			Timestamp:  12345,
			Expiration: 99999,
		},
	}

	tx := NewTransactionFromPB(pb)
	h := tx.Hash()
	if h.IsEmpty() {
		t.Fatal("tx hash should not be empty")
	}
	h2 := tx.Hash()
	if h != h2 {
		t.Fatal("tx hash not deterministic")
	}
}

func TestTransactionContractType(t *testing.T) {
	transfer := &contractpb.TransferContract{
		OwnerAddress: []byte{0x41, 0x01},
		ToAddress:    []byte{0x41, 0x02},
		Amount:       100,
	}
	anyParam, _ := anypb.New(transfer)

	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: anyParam,
				},
			},
		},
	}

	tx := NewTransactionFromPB(pb)
	ct := tx.ContractType()
	if ct != corepb.Transaction_Contract_TransferContract {
		t.Fatalf("expected TransferContract, got %v", ct)
	}
}

func TestTransactionDecodedContractMemoized(t *testing.T) {
	transfer := &contractpb.TransferContract{
		OwnerAddress: []byte{0x41, 0x01},
		ToAddress:    []byte{0x41, 0x02},
		Amount:       100,
	}
	parameter, err := anypb.New(transfer)
	if err != nil {
		t.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: parameter,
		}},
	}})

	const readers = 32
	results := make(chan proto.Message, readers)
	errs := make(chan error, readers)
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			msg, err := tx.DecodedContract()
			results <- msg
			errs <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("DecodedContract: %v", err)
		}
	}
	var first proto.Message
	for msg := range results {
		if first == nil {
			first = msg
			continue
		}
		if msg != first {
			t.Fatal("DecodedContract returned different message instances")
		}
	}
	got, ok := first.(*contractpb.TransferContract)
	if !ok {
		t.Fatalf("decoded type = %T, want *TransferContract", first)
	}
	if !proto.Equal(got, transfer) {
		t.Fatalf("decoded contract = %v, want %v", got, transfer)
	}
}

func TestTransactionDecodedContractMemoizesError(t *testing.T) {
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type: corepb.Transaction_Contract_TransferContract,
			Parameter: &anypb.Any{
				TypeUrl: "type.googleapis.com/protocol.DoesNotExist",
				Value:   []byte{1, 2, 3},
			},
		}},
	}})

	msg1, err1 := tx.DecodedContract()
	msg2, err2 := tx.DecodedContract()
	if err1 == nil || err2 == nil {
		t.Fatalf("errors = (%v, %v), want both non-nil", err1, err2)
	}
	if msg1 != nil || msg2 != nil {
		t.Fatalf("messages = (%T, %T), want nil", msg1, msg2)
	}
	if err1 != err2 {
		t.Fatal("DecodedContract did not memoize the error instance")
	}
}

func TestBlockTransactionMemoizesSerializedSizes(t *testing.T) {
	transfer := &contractpb.TransferContract{
		OwnerAddress: []byte{0x41, 0x01},
		ToAddress:    []byte{0x41, 0x02},
		Amount:       100,
	}
	parameter, err := anypb.New(transfer)
	if err != nil {
		t.Fatal(err)
	}
	result := &corepb.Transaction_Result{ContractRet: corepb.Transaction_Result_SUCCESS}
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: parameter,
		}}},
		Signature: [][]byte{make([]byte, 65)},
		Ret:       []*corepb.Transaction_Result{result},
	}
	tx := NewBlockFromPB(&corepb.Block{Transactions: []*corepb.Transaction{pb}}).Transactions()[0]

	resultSize := proto.Size(result)
	want := TransactionSerializedSizes{
		Full:       proto.Size(pb),
		WithoutRet: proto.Size(pb) - protowire.SizeTag(5) - protowire.SizeBytes(resultSize),
		Results:    resultSize,
	}
	if got := tx.SerializedSizes(); got != want {
		t.Fatalf("serialized sizes = %+v, want %+v", got, want)
	}
	if got := (TransactionSerializedSizes{Full: int(tx.serializedSizeFull), WithoutRet: int(tx.serializedWithoutRet), Results: int(tx.serializedResults)}); got != want {
		t.Fatalf("block-member sizes were not retained: %+v", got)
	}
	// Block transaction protobufs are immutable by contract. Deliberately
	// mutating this fixture proves subsequent serial consumers use the memo
	// produced by preprocessing rather than walking the graph again.
	pb.Ret = nil
	if got := tx.SerializedSizes(); got != want {
		t.Fatalf("memoized sizes changed after fixture mutation: %+v", got)
	}
}

func TestStandaloneTransactionSerializedSizesTrackMutation(t *testing.T) {
	pb := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 1}}
	tx := NewTransactionFromPB(pb)
	before := tx.SerializedSizes()
	pb.Ret = append(pb.Ret, &corepb.Transaction_Result{ContractRet: corepb.Transaction_Result_SUCCESS})
	after := tx.SerializedSizes()
	if after.Full <= before.Full || after.Results == 0 || after.WithoutRet != before.WithoutRet {
		t.Fatalf("sizes did not track standalone mutation: before=%+v after=%+v", before, after)
	}
}

func TestTransactionContractOwnerAddressUsesDecodedContract(t *testing.T) {
	owner := []byte{0x41, 0x01}
	parameter, err := anypb.New(&contractpb.TransferContract{OwnerAddress: owner, ToAddress: []byte{0x41, 0x02}})
	if err != nil {
		t.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{
		Type:      corepb.Transaction_Contract_TransferContract,
		Parameter: parameter,
	}}}})
	got, shielded, err := tx.ContractOwnerAddress()
	if err != nil || shielded || !bytes.Equal(got, owner) {
		t.Fatalf("owner = %x shielded=%t err=%v", got, shielded, err)
	}
}

func TestTransactionDecodedTriggerContractUsesInlineSlot(t *testing.T) {
	want := &contractpb.TriggerSmartContract{
		OwnerAddress:    []byte{0x41, 0x01},
		ContractAddress: []byte{0x41, 0x02},
		Data:            []byte{0xaa, 0xbb, 0xcc},
		CallValue:       123,
	}
	parameter, err := anypb.New(want)
	if err != nil {
		t.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TriggerSmartContract,
			Parameter: parameter,
		}},
	}})

	gotMessage, err := tx.DecodedContract()
	if err != nil {
		t.Fatal(err)
	}
	got, ok := gotMessage.(*contractpb.TriggerSmartContract)
	if !ok {
		t.Fatalf("decoded type = %T, want *TriggerSmartContract", gotMessage)
	}
	if got != &tx.triggerContract {
		t.Fatal("trigger contract was not decoded into the wrapper's inline slot")
	}
	if &got.OwnerAddress[0] != &tx.triggerOwnerAddress[0] ||
		&got.ContractAddress[0] != &tx.triggerContractAddress[0] ||
		&got.Data[0] != &tx.triggerData[0] {
		t.Fatal("trigger byte fields did not use the wrapper's inline backing slots")
	}
	if !proto.Equal(got, want) {
		t.Fatalf("decoded trigger = %v, want %v", got, want)
	}
}

func TestTransactionDecodedTriggerContractOwnsLargerData(t *testing.T) {
	want := &contractpb.TriggerSmartContract{
		OwnerAddress:    []byte{0x41, 0x01},
		ContractAddress: []byte{0x41, 0x02},
		Data:            bytes.Repeat([]byte{0xaa}, triggerDataInlineSize+1),
	}
	parameter, err := anypb.New(want)
	if err != nil {
		t.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TriggerSmartContract,
			Parameter: parameter,
		}},
	}})
	message, err := tx.DecodedContract()
	if err != nil {
		t.Fatal(err)
	}
	got := message.(*contractpb.TriggerSmartContract)
	if &got.Data[0] == &tx.triggerData[0] {
		t.Fatal("larger trigger data unexpectedly used the inline backing slot")
	}
	for i := range parameter.Value {
		parameter.Value[i] ^= 0xff
	}
	if !proto.Equal(got, want) {
		t.Fatal("decoded trigger data aliases the Any wire buffer")
	}
}

func TestTransactionDecodedTransferContractUsesOwnedArena(t *testing.T) {
	want := &contractpb.TransferContract{
		OwnerAddress: bytes.Repeat([]byte{0x41}, common.AddressLength),
		ToAddress:    bytes.Repeat([]byte{0x42}, common.AddressLength),
		Amount:       1_000_000,
	}
	parameter, err := anypb.New(want)
	if err != nil {
		t.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: parameter,
		}},
	}})

	gotMessage, err := tx.DecodedContract()
	if err != nil {
		t.Fatal(err)
	}
	got, ok := gotMessage.(*contractpb.TransferContract)
	if !ok {
		t.Fatalf("decoded type = %T, want *TransferContract", gotMessage)
	}
	if !proto.Equal(got, want) {
		t.Fatalf("decoded transfer = %v, want %v", got, want)
	}
	// The generated decoder produces separate address objects. Adjacent spans
	// prove both fields instead reside in the wrapper's owned address arena.
	ownerEnd := uintptr(unsafe.Pointer(unsafe.SliceData(got.OwnerAddress))) + uintptr(len(got.OwnerAddress))
	toStart := uintptr(unsafe.Pointer(unsafe.SliceData(got.ToAddress)))
	if toStart != ownerEnd {
		t.Fatal("transfer addresses do not occupy adjacent owned spans")
	}
	for index := range parameter.Value {
		parameter.Value[index] ^= 0xff
	}
	if !proto.Equal(got, want) {
		t.Fatal("decoded transfer aliases the Any wire buffer")
	}
}

func TestTransactionDecodedTransferAssetContractUsesOwnedArena(t *testing.T) {
	want := &contractpb.TransferAssetContract{
		AssetName:    []byte("1000001"),
		OwnerAddress: bytes.Repeat([]byte{0x41}, common.AddressLength),
		ToAddress:    bytes.Repeat([]byte{0x42}, common.AddressLength),
		Amount:       1_000_000,
	}
	parameter, err := anypb.New(want)
	if err != nil {
		t.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferAssetContract,
			Parameter: parameter,
		}},
	}})

	gotMessage, err := tx.DecodedContract()
	if err != nil {
		t.Fatal(err)
	}
	got, ok := gotMessage.(*contractpb.TransferAssetContract)
	if !ok {
		t.Fatalf("decoded type = %T, want *TransferAssetContract", gotMessage)
	}
	if !proto.Equal(got, want) {
		t.Fatalf("decoded transfer asset = %v, want %v", got, want)
	}
	for index := range parameter.Value {
		parameter.Value[index] ^= 0xff
	}
	if !proto.Equal(got, want) {
		t.Fatal("decoded transfer asset aliases the Any wire buffer")
	}
}

func TestTransactionDecodedExchangeTransactionContractUsesOwnedArena(t *testing.T) {
	want := &contractpb.ExchangeTransactionContract{
		OwnerAddress: bytes.Repeat([]byte{0x41}, common.AddressLength),
		ExchangeId:   17,
		TokenId:      []byte("1000001"),
		Quant:        23,
		Expected:     29,
	}
	parameter, err := anypb.New(want)
	if err != nil {
		t.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_ExchangeTransactionContract,
			Parameter: parameter,
		}},
	}})

	gotMessage, err := tx.DecodedContract()
	if err != nil {
		t.Fatal(err)
	}
	got, ok := gotMessage.(*contractpb.ExchangeTransactionContract)
	if !ok {
		t.Fatalf("decoded type = %T, want *ExchangeTransactionContract", gotMessage)
	}
	if !proto.Equal(got, want) {
		t.Fatalf("decoded exchange transaction = %v, want %v", got, want)
	}
	clear(parameter.Value)
	if !proto.Equal(got, want) {
		t.Fatal("decoded exchange transaction aliases the Any wire buffer")
	}
}

func FuzzUnmarshalTransferContractOwnedEquivalent(f *testing.F) {
	seed, err := proto.Marshal(&contractpb.TransferContract{
		OwnerAddress: bytes.Repeat([]byte{0x41}, common.AddressLength),
		ToAddress:    bytes.Repeat([]byte{0x42}, common.AddressLength),
		Amount:       123,
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte(nil))
	f.Add(seed)
	f.Add(append(bytes.Clone(seed), protowire.AppendTag(nil, 100, protowire.VarintType)...))
	f.Fuzz(func(t *testing.T, data []byte) {
		if !transferDecodeReserveLayoutOK {
			t.Fatal("protobuf layout guard unexpectedly disabled transfer decoder")
		}
		decoded := new(decodedTransferContract)
		gotErr := decoded.unmarshal(data)
		var want contractpb.TransferContract
		wantErr := proto.Unmarshal(data, &want)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("error mismatch: owned=%v generated=%v, wire=%x", gotErr, wantErr, data)
		}
		if gotErr == nil && !equalDecodedProto(&decoded.contract, &want) {
			t.Fatalf("decode mismatch: owned=%v generated=%v, wire=%x", &decoded.contract, &want, data)
		}
	})
}

func FuzzUnmarshalTransferAssetContractOwnedEquivalent(f *testing.F) {
	seed, err := proto.Marshal(&contractpb.TransferAssetContract{
		AssetName:    []byte("1000001"),
		OwnerAddress: bytes.Repeat([]byte{0x41}, common.AddressLength),
		ToAddress:    bytes.Repeat([]byte{0x42}, common.AddressLength),
		Amount:       123,
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte(nil))
	f.Add(seed)
	f.Add(append(bytes.Clone(seed), protowire.AppendTag(nil, 100, protowire.VarintType)...))
	f.Fuzz(func(t *testing.T, data []byte) {
		if !transferAssetDecodeReserveLayoutOK {
			t.Fatal("protobuf layout guard unexpectedly disabled transfer asset decoder")
		}
		decoded := new(decodedTransferAssetContract)
		gotErr := decoded.unmarshal(data)
		var want contractpb.TransferAssetContract
		wantErr := proto.Unmarshal(data, &want)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("error mismatch: owned=%v generated=%v, wire=%x", gotErr, wantErr, data)
		}
		if gotErr == nil && !equalDecodedProto(&decoded.contract, &want) {
			t.Fatalf("decode mismatch: owned=%v generated=%v, wire=%x", &decoded.contract, &want, data)
		}
	})
}

func FuzzUnmarshalExchangeTransactionContractOwnedEquivalent(f *testing.F) {
	seed, err := proto.Marshal(&contractpb.ExchangeTransactionContract{
		OwnerAddress: bytes.Repeat([]byte{0x41}, common.AddressLength),
		ExchangeId:   17,
		TokenId:      []byte("1000001"),
		Quant:        23,
		Expected:     29,
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte(nil))
	f.Add(seed)
	f.Add(append(bytes.Clone(seed), protowire.AppendTag(nil, 100, protowire.VarintType)...))
	f.Fuzz(func(t *testing.T, data []byte) {
		if !exchangeTxDecodeReserveLayoutOK {
			t.Fatal("protobuf layout guard unexpectedly disabled exchange transaction decoder")
		}
		decoded := new(decodedExchangeTransactionContract)
		gotErr := decoded.unmarshal(data)
		var want contractpb.ExchangeTransactionContract
		wantErr := proto.Unmarshal(data, &want)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("error mismatch: owned=%v generated=%v, wire=%x", gotErr, wantErr, data)
		}
		if gotErr == nil && !equalDecodedProto(&decoded.contract, &want) {
			t.Fatalf("decode mismatch: owned=%v generated=%v, wire=%x", &decoded.contract, &want, data)
		}
	})
}

func FuzzUnmarshalTriggerContractInlineEquivalent(f *testing.F) {
	seed, err := proto.Marshal(&contractpb.TriggerSmartContract{
		OwnerAddress:    bytes.Repeat([]byte{0x41}, common.AddressLength),
		ContractAddress: bytes.Repeat([]byte{0x42}, common.AddressLength),
		Data:            bytes.Repeat([]byte{0xaa}, triggerDataInlineSize),
		CallValue:       123,
		CallTokenValue:  456,
		TokenId:         789,
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte(nil))
	f.Add(seed)
	f.Add(append(bytes.Clone(seed), protowire.AppendTag(nil, 100, protowire.VarintType)...))
	f.Fuzz(func(t *testing.T, data []byte) {
		if !triggerDecodeReserveLayoutOK {
			t.Fatal("protobuf layout guard unexpectedly disabled trigger decoder")
		}
		tx := new(Transaction)
		gotErr := tx.unmarshalTriggerContractInline(data)
		var want contractpb.TriggerSmartContract
		wantErr := proto.Unmarshal(data, &want)
		if (gotErr == nil) != (wantErr == nil) {
			t.Fatalf("error mismatch: inline=%v generated=%v, wire=%x", gotErr, wantErr, data)
		}
		if gotErr == nil && !equalDecodedProto(&tx.triggerContract, &want) {
			t.Fatalf("decode mismatch: inline=%v generated=%v, wire=%x", &tx.triggerContract, &want, data)
		}
	})
}

var decodedContractBenchmarkSink proto.Message

var transactionHashBenchmarkSink common.Hash

var recoverSignerBenchmarkSink common.Address

func benchmarkTransactionPB(b testing.TB) *corepb.Transaction {
	b.Helper()
	transfer := &contractpb.TransferContract{
		OwnerAddress: bytes.Repeat([]byte{0x41}, common.AddressLength),
		ToAddress:    bytes.Repeat([]byte{0x42}, common.AddressLength),
		Amount:       1_000_000,
	}
	parameter, err := anypb.New(transfer)
	if err != nil {
		b.Fatal(err)
	}
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: parameter,
			}},
			RefBlockBytes: []byte{0x12, 0x34},
			RefBlockHash:  bytes.Repeat([]byte{0x56}, 8),
			Expiration:    1_800_000_000_000,
			Timestamp:     1_799_999_940_000,
		},
		Signature: [][]byte{bytes.Repeat([]byte{0x78}, 65)},
		Ret: []*corepb.Transaction_Result{{
			Fee:         100_000,
			ContractRet: corepb.Transaction_Result_SUCCESS,
		}},
	}
}

func BenchmarkTransactionHashCold(b *testing.B) {
	pb := benchmarkTransactionPB(b)
	b.ReportAllocs()
	for b.Loop() {
		tx := NewTransactionFromPB(pb)
		transactionHashBenchmarkSink = tx.Hash()
	}
}

func BenchmarkTransactionDecodedContract(b *testing.B) {
	transfer := &contractpb.TransferContract{
		OwnerAddress: make([]byte, common.AddressLength),
		ToAddress:    make([]byte, common.AddressLength),
		Amount:       1_000_000,
	}
	parameter, err := anypb.New(transfer)
	if err != nil {
		b.Fatal(err)
	}
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: parameter,
		}},
	}})
	if _, err := tx.DecodedContract(); err != nil {
		b.Fatal(err)
	}

	b.Run("AnyUnmarshalNew", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			decodedContractBenchmarkSink, _ = parameter.UnmarshalNew()
		}
	})
	b.Run("OwnedTransfer", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			decoded := new(decodedTransferContract)
			_ = decoded.unmarshal(parameter.Value)
			decodedContractBenchmarkSink = &decoded.contract
		}
	})
	b.Run("Memoized", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			decodedContractBenchmarkSink, _ = tx.DecodedContract()
		}
	})
}

func BenchmarkTransactionDecodedTriggerContractCold(b *testing.B) {
	for _, size := range []int{68, 128, 196} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			trigger := &contractpb.TriggerSmartContract{
				OwnerAddress:    make([]byte, common.AddressLength),
				ContractAddress: make([]byte, common.AddressLength),
				Data:            make([]byte, size),
				CallValue:       1_000_000,
			}
			parameter, err := anypb.New(trigger)
			if err != nil {
				b.Fatal(err)
			}
			pb := &corepb.Transaction{RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: parameter,
				}},
			}}
			b.ReportAllocs()
			for b.Loop() {
				tx := NewTransactionFromPB(pb)
				decodedContractBenchmarkSink, err = tx.DecodedContract()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkTransactionDecodedTransferContractCold(b *testing.B) {
	transfer := &contractpb.TransferContract{
		OwnerAddress: make([]byte, common.AddressLength),
		ToAddress:    make([]byte, common.AddressLength),
		Amount:       1_000_000,
	}
	parameter, err := anypb.New(transfer)
	if err != nil {
		b.Fatal(err)
	}
	pb := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: parameter,
		}},
	}}
	b.ReportAllocs()
	for b.Loop() {
		tx := NewTransactionFromPB(pb)
		decodedContractBenchmarkSink, err = tx.DecodedContract()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTransactionDecodedTransferAssetContractCold(b *testing.B) {
	transfer := &contractpb.TransferAssetContract{
		AssetName:    []byte("1000001"),
		OwnerAddress: make([]byte, common.AddressLength),
		ToAddress:    make([]byte, common.AddressLength),
		Amount:       1_000_000,
	}
	parameter, err := anypb.New(transfer)
	if err != nil {
		b.Fatal(err)
	}
	pb := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferAssetContract,
			Parameter: parameter,
		}},
	}}
	generatedPB := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			// Deliberately choose a different envelope enum so DecodedContract
			// takes its generic UnmarshalNew path for the same Any payload.
			Type:      corepb.Transaction_Contract_AssetIssueContract,
			Parameter: parameter,
		}},
	}}
	b.Run("AnyUnmarshalNew", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			decodedContractBenchmarkSink, err = parameter.UnmarshalNew()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Owned", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tx := NewTransactionFromPB(pb)
			decodedContractBenchmarkSink, err = tx.DecodedContract()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("GeneratedTransaction", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tx := NewTransactionFromPB(generatedPB)
			decodedContractBenchmarkSink, err = tx.DecodedContract()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkTransactionDecodedExchangeTransactionContractCold(b *testing.B) {
	exchange := &contractpb.ExchangeTransactionContract{
		OwnerAddress: make([]byte, common.AddressLength),
		ExchangeId:   17,
		TokenId:      []byte("1000001"),
		Quant:        23,
		Expected:     29,
	}
	parameter, err := anypb.New(exchange)
	if err != nil {
		b.Fatal(err)
	}
	pb := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_ExchangeTransactionContract,
			Parameter: parameter,
		}},
	}}
	generatedPB := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_ExchangeCreateContract,
			Parameter: parameter,
		}},
	}}
	b.Run("Owned", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tx := NewTransactionFromPB(pb)
			decodedContractBenchmarkSink, err = tx.DecodedContract()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("GeneratedTransaction", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tx := NewTransactionFromPB(generatedPB)
			decodedContractBenchmarkSink, err = tx.DecodedContract()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkTransactionRecoverSignerCachedHash(b *testing.B) {
	const rawDataHex = "0a02dc902208d3638f92df8a2be94090a0eafb8a2e5a69080112650a2d747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412340a1541b0e03d96eec5aba4037e4fca2431da6fdba85068121541b03c7de5f60a49a2f3098463691ca2e137d822d618e0d691d01270bfa9cdd28a2e"
	const sigHex = "c37ebd8ba2abfdcd2945d3f63994165bf778fe35415dd6aed37b77446ef9783170f0742aa17d7fa56fb98c65e67db7190b927272a95e2de72dee1cb9d166c6441c"
	rawData, _ := hex.DecodeString(rawDataHex)
	rawPB := &corepb.TransactionRaw{}
	if err := proto.Unmarshal(rawData, rawPB); err != nil {
		b.Fatal(err)
	}
	sig, _ := hex.DecodeString(sigHex)
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: rawPB, Signature: [][]byte{sig}})
	tx.Hash()

	b.ReportAllocs()
	for b.Loop() {
		addrs, err := tx.recoverSigners()
		if err != nil {
			b.Fatal(err)
		}
		recoverSignerBenchmarkSink = addrs[0]
	}
}

// TestRecoverSigners_JavaSignatureV pins java-tron Rsv.fromSignature parity for
// 65-byte signatures whose v byte is already 27/28. The fixture is Nile block
// 3,595,432 tx 76d86fa20262de881670ff502e4164fb99f6b39f9652a00f0c173ab60aa2ae10;
// its signature ends in 0x1c. go-ethereum expects recovery id 0/1, so passing
// the raw signature directly rejects a block java-tron accepts.
func TestRecoverSigners_JavaSignatureV(t *testing.T) {
	rawDataHex := "0a02dc902208d3638f92df8a2be94090a0eafb8a2e5a69080112650a2d747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412340a1541b0e03d96eec5aba4037e4fca2431da6fdba85068121541b03c7de5f60a49a2f3098463691ca2e137d822d618e0d691d01270bfa9cdd28a2e"
	sigHex := "c37ebd8ba2abfdcd2945d3f63994165bf778fe35415dd6aed37b77446ef9783170f0742aa17d7fa56fb98c65e67db7190b927272a95e2de72dee1cb9d166c6441c"
	const wantBase58 = "TS6SZL6hBF4pVU6oyvSJubZqKfi73BV48F"
	const wantTxID = "76d86fa20262de881670ff502e4164fb99f6b39f9652a00f0c173ab60aa2ae10"

	rawData, err := hex.DecodeString(rawDataHex)
	if err != nil {
		t.Fatalf("decode rawData: %v", err)
	}
	rawPB := &corepb.TransactionRaw{}
	if err := proto.Unmarshal(rawData, rawPB); err != nil {
		t.Fatalf("unmarshal rawData: %v", err)
	}
	sig, err := hex.DecodeString(sigHex)
	if err != nil {
		t.Fatalf("decode sig: %v", err)
	}
	if len(sig) != 65 {
		t.Fatalf("sig len=%d, want 65", len(sig))
	}
	if sig[64] != 28 {
		t.Fatalf("sig v=%d, want 28", sig[64])
	}

	tx := NewTransactionFromPB(&corepb.Transaction{
		RawData:   rawPB,
		Signature: [][]byte{sig},
	})
	if got := tx.Hash(); hex.EncodeToString(got[:]) != wantTxID {
		t.Fatalf("txID mismatch: got %x, want %s", got, wantTxID)
	}
	addrs, err := tx.RecoverSigners()
	if err != nil {
		t.Fatalf("RecoverSigners: %v", err)
	}
	if len(addrs) != 1 {
		t.Fatalf("addrs len=%d, want 1", len(addrs))
	}
	if got := crypto.AddressToBase58(addrs[0]); got != wantBase58 {
		t.Fatalf("addr = %s, want %s", got, wantBase58)
	}
}

// TestRecoverSigners_TolerateTrailingBytes pins parity with java-tron's
// TransactionCapsule.checkWeight (size >= 65) + Rsv.fromSignature (decode
// bytes [0:65], drop the rest). The fixture is Nile testnet tx
// 8cc541fdad2c576291387462a9ec9f50594b13f05fa03b7d7916f348649a4909 at block
// 1,793,761: a real on-chain SUCCESS tx whose two signatures are 66 bytes
// each with a stray trailing 0x02. Refusing it desyncs go-tron from java.
func TestRecoverSigners_TolerateTrailingBytes(t *testing.T) {
	rawDataHex := "0a025edf22080676873b0a339fee40a8a4a2a7f62d5a66080112620a2d747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412310a15411563915e194d8cfba1943570603f7606a31155081215419cf784b4cc7531f1598c4c322de9afdc597fe76018f80a70bfde9ea7f62d"
	sigsHex := []string{
		"c668cccaa6a194e305ed4b43090cbaa07f171c7efc97e2610e6ab803fb1612274f53783162f60f150dd7fb348eb5edeca38d5033631823aecabbd8b0bd96d3a00102",
		"a7e196759699ac9731cff8b4434392a8075c1f672f3f5e1a2604fc99ce047b72178aa267a6e32873d4eeb7657106ec3cab7358729cebcfbf3b9c80d66f4c84ca0102",
	}
	wantBase58 := []string{
		"TBvJUBXorwBPzqvV38vjDgegj5Eh6g2Tsq",
		"TJRabPrwbZy45sbavfcjinPJC18kjpRTv8",
	}
	const wantTxID = "8cc541fdad2c576291387462a9ec9f50594b13f05fa03b7d7916f348649a4909"

	rawData, err := hex.DecodeString(rawDataHex)
	if err != nil {
		t.Fatalf("decode rawData: %v", err)
	}
	rawPB := &corepb.TransactionRaw{}
	if err := proto.Unmarshal(rawData, rawPB); err != nil {
		t.Fatalf("unmarshal rawData: %v", err)
	}
	sigs := make([][]byte, len(sigsHex))
	for i, sh := range sigsHex {
		b, err := hex.DecodeString(sh)
		if err != nil {
			t.Fatalf("decode sig[%d]: %v", i, err)
		}
		if len(b) != 66 {
			t.Fatalf("sig[%d] len=%d, want 66 (this fixture is precisely about the +1-byte case)", i, len(b))
		}
		sigs[i] = b
	}

	tx := NewTransactionFromPB(&corepb.Transaction{
		RawData:   rawPB,
		Signature: sigs,
	})
	if got := tx.Hash(); hex.EncodeToString(got[:]) != wantTxID {
		t.Fatalf("txID mismatch: got %x, want %s", got, wantTxID)
	}

	addrs, err := tx.RecoverSigners()
	if err != nil {
		t.Fatalf("RecoverSigners: %v", err)
	}
	if len(addrs) != len(wantBase58) {
		t.Fatalf("addrs len=%d, want %d", len(addrs), len(wantBase58))
	}
	for i, a := range addrs {
		got := crypto.AddressToBase58(a)
		if got != wantBase58[i] {
			t.Fatalf("addrs[%d] = %s, want %s", i, got, wantBase58[i])
		}
	}
}

func TestSignatureForRecoveryBorrowsCanonicalInput(t *testing.T) {
	canonical := make([]byte, 66)
	canonical[64] = 1
	canonical[65] = 0x7f
	got, err := signatureForRecovery(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 65 || got[64] != 1 {
		t.Fatalf("canonical recovery signature = %x", got)
	}
	if &got[0] != &canonical[0] {
		t.Fatal("canonical v=0/1 signature should borrow immutable protobuf bytes")
	}

	javaStyle := append([]byte(nil), canonical...)
	javaStyle[64] = 28
	normalized, err := signatureForRecovery(javaStyle)
	if err != nil {
		t.Fatal(err)
	}
	if normalized[64] != 1 {
		t.Fatalf("normalized recovery id = %d, want 1", normalized[64])
	}
	if &normalized[0] == &javaStyle[0] {
		t.Fatal("Java-style v=27/28 signature must use a normalized copy")
	}
	if javaStyle[64] != 28 {
		t.Fatal("normalization mutated protobuf signature")
	}
}

// TestRecoverSigners_RejectsShortSignature pins the lower bound: java's
// checkWeight throws SignatureFormatException on sig.size() < 65, and so
// must we.
func TestRecoverSigners_RejectsShortSignature(t *testing.T) {
	tx := NewTransactionFromPB(&corepb.Transaction{
		RawData:   &corepb.TransactionRaw{Timestamp: 1, Expiration: 2},
		Signature: [][]byte{make([]byte, 64)},
	})
	if _, err := tx.RecoverSigners(); err != ErrBadSignatureLength {
		t.Fatalf("err = %v, want ErrBadSignatureLength", err)
	}
	// The memoized error must be byte-for-byte the same on the second call —
	// the parallel pre-pass warms this and the serial path must observe the
	// identical rejection.
	if _, err := tx.RecoverSigners(); err != ErrBadSignatureLength {
		t.Fatalf("memoized err = %v, want ErrBadSignatureLength", err)
	}
}

// TestRecoverSigners_MemoIsIdentical proves the RecoverSigners memo returns a
// value identical to a fresh, un-memoized recovery — the invariant the parallel
// pre-verification pass relies on (warm a memo, serial path reads it, identical
// accept/reject). Uses the same golden vector as TestRecoverSigners_JavaSignatureV.
func TestRecoverSigners_MemoIsIdentical(t *testing.T) {
	rawDataHex := "0a02dc902208d3638f92df8a2be94090a0eafb8a2e5a69080112650a2d747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412340a1541b0e03d96eec5aba4037e4fca2431da6fdba85068121541b03c7de5f60a49a2f3098463691ca2e137d822d618e0d691d01270bfa9cdd28a2e"
	sigHex := "c37ebd8ba2abfdcd2945d3f63994165bf778fe35415dd6aed37b77446ef9783170f0742aa17d7fa56fb98c65e67db7190b927272a95e2de72dee1cb9d166c6441c"
	rawData, _ := hex.DecodeString(rawDataHex)
	rawPB := &corepb.TransactionRaw{}
	if err := proto.Unmarshal(rawData, rawPB); err != nil {
		t.Fatalf("unmarshal rawData: %v", err)
	}
	sig, _ := hex.DecodeString(sigHex)

	mk := func() *Transaction {
		return NewTransactionFromPB(&corepb.Transaction{RawData: proto.Clone(rawPB).(*corepb.TransactionRaw), Signature: [][]byte{append([]byte(nil), sig...)}})
	}
	// Reference: a fresh tx, first (cold) recovery.
	want, err := mk().RecoverSigners()
	if err != nil {
		t.Fatalf("reference recovery: %v", err)
	}

	// A second tx: warm it once, then read it again — both reads must equal the
	// cold reference. (Same instance is what Block.Transactions() now returns.)
	tx := mk()
	warm1, err := tx.RecoverSigners()
	if err != nil {
		t.Fatalf("warm recovery: %v", err)
	}
	warm2, _ := tx.RecoverSigners()
	if len(warm1) != len(want) || len(warm2) != len(want) {
		t.Fatalf("len mismatch: cold=%d warm1=%d warm2=%d", len(want), len(warm1), len(warm2))
	}
	for i := range want {
		if warm1[i] != want[i] || warm2[i] != want[i] {
			t.Fatalf("addr[%d] mismatch: cold=%x warm1=%x warm2=%x", i, want[i], warm1[i], warm2[i])
		}
	}
}

// TestRecoverSigners_ConcurrentWarmIsRaceFree exercises the sync.Once memo under
// many concurrent callers (the parallel pre-pass shape) — run with -race. All
// goroutines must observe the same recovered address.
func TestRecoverSigners_ConcurrentWarmIsRaceFree(t *testing.T) {
	rawDataHex := "0a02dc902208d3638f92df8a2be94090a0eafb8a2e5a69080112650a2d747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412340a1541b0e03d96eec5aba4037e4fca2431da6fdba85068121541b03c7de5f60a49a2f3098463691ca2e137d822d618e0d691d01270bfa9cdd28a2e"
	sigHex := "c37ebd8ba2abfdcd2945d3f63994165bf778fe35415dd6aed37b77446ef9783170f0742aa17d7fa56fb98c65e67db7190b927272a95e2de72dee1cb9d166c6441c"
	rawData, _ := hex.DecodeString(rawDataHex)
	rawPB := &corepb.TransactionRaw{}
	if err := proto.Unmarshal(rawData, rawPB); err != nil {
		t.Fatalf("unmarshal rawData: %v", err)
	}
	sig, _ := hex.DecodeString(sigHex)
	tx := NewTransactionFromPB(&corepb.Transaction{RawData: rawPB, Signature: [][]byte{sig}})

	const n = 32
	results := make([][]common.Address, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			addrs, err := tx.RecoverSigners()
			if err != nil {
				t.Errorf("goroutine %d: %v", i, err)
				return
			}
			results[i] = addrs
		}(i)
	}
	wg.Wait()
	for i := 1; i < n; i++ {
		if len(results[i]) != len(results[0]) {
			t.Fatalf("goroutine %d len mismatch", i)
		}
		for j := range results[0] {
			if results[i][j] != results[0][j] {
				t.Fatalf("goroutine %d addr[%d] diverged: %x vs %x", i, j, results[i][j], results[0][j])
			}
		}
	}
}

func TestCanonicalSignatureKey_NormalizesLikeJavaTron(t *testing.T) {
	sig0 := make([]byte, 66)
	for i := range 64 {
		sig0[i] = byte(i + 1)
	}
	sig0[64] = 1
	sig0[65] = 2
	sig28 := append([]byte(nil), sig0...)
	sig28[64] = 28
	sig28[65] = 3

	key0, err := CanonicalSignatureKey(sig0)
	if err != nil {
		t.Fatalf("CanonicalSignatureKey(v=1): %v", err)
	}
	key28, err := CanonicalSignatureKey(sig28)
	if err != nil {
		t.Fatalf("CanonicalSignatureKey(v=28): %v", err)
	}
	if key0 != key28 {
		t.Fatal("v=1 and v=28 should dedupe to the same java-tron signature key")
	}
	if len(key0) != 65 {
		t.Fatalf("key len=%d, want 65", len(key0))
	}
	if key0[0] != 28 {
		t.Fatalf("key header=%d, want 28", key0[0])
	}

	bad := append([]byte(nil), sig0...)
	bad[64] = 26
	if _, err := CanonicalSignatureKey(bad); !errors.Is(err, ErrBadSignatureRecoveryID) {
		t.Fatalf("bad recovery id err=%v, want ErrBadSignatureRecoveryID", err)
	}
}

func TestTransactionMarshalRoundTrip(t *testing.T) {
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  42,
			Expiration: 100,
		},
	}
	tx := NewTransactionFromPB(pb)
	data, err := tx.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	tx2, err := UnmarshalTransaction(data)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(tx.Proto(), tx2.Proto()) {
		t.Fatal("round trip failed")
	}
}

func TestCanonicalTransactionHashSizesAndSigners(t *testing.T) {
	raw, _ := hex.DecodeString("7002f80101f201810041f0018200f30188028200f401")
	canon, _ := hex.DecodeString("7002f00102f2010141f301880202f401f80101")
	want := sha256.Sum256(canon)
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sig, err := crypto.Sign(want[:], key)
	if err != nil {
		t.Fatal(err)
	}
	txWire := append(hashWireBytes(1, raw), hashWireBytes(2, sig)...)
	canonical := append(hashWireBytes(1, canon), hashWireBytes(2, sig)...)
	wire := hashWireBytes(1, txWire)
	b, err := UnmarshalBlock(wire)
	if err != nil {
		t.Fatal(err)
	}
	var pb corepb.Transaction
	if err := proto.Unmarshal(txWire, &pb); err != nil {
		t.Fatal(err)
	}
	for _, tx := range []*Transaction{NewTransactionFromPB(&pb), b.Transactions()[0]} {
		if CanonicalJavaTransactionHash(tx) != want || tx.Hash() == want || !tx.HasUnknownWireFields() {
			t.Fatalf("unexpected hashes wire=%x canon=%x want=%x", tx.Hash(), CanonicalJavaTransactionHash(tx), want)
		}
		if sizes := tx.SerializedSizes(); sizes.Full != len(canonical) || sizes.WithoutRet != len(canonical) {
			t.Fatalf("sizes %+v", sizes)
		}
		for _, strict := range []bool{false, true} {
			addrs, err := tx.RecoverSignersWithMode(strict)
			if err != nil || len(addrs) != 1 || addrs[0] != crypto.PubkeyToAddress(&key.PublicKey) {
				t.Fatalf("signer %v %v", addrs, err)
			}
		}
	}
	assertBlockTransactionHashOracles(t, wire)
	emptyTx := NewTransactionFromPB(&corepb.Transaction{})
	if CanonicalJavaTransactionHash(emptyTx) != sha256.Sum256(nil) || emptyTx.Hash() != (common.Hash{}) {
		t.Fatal("missing raw_data digest")
	}
}

func TestTransactionUnknownWireFilter(t *testing.T) {
	pb := benchmarkTransactionPB(t)
	unk := hashWireVarint(99, 1)
	if NewTransactionFromPB(pb).HasUnknownWireFields() {
		t.Fatal("clean rejected")
	}
	for _, mutate := range []func(*corepb.Transaction){
		func(m *corepb.Transaction) { m.ProtoReflect().SetUnknown(unk) },
		func(m *corepb.Transaction) { m.RawData.ProtoReflect().SetUnknown(unk) },
		func(m *corepb.Transaction) { m.RawData.Contract[0].ProtoReflect().SetUnknown(unk) },
		func(m *corepb.Transaction) { m.RawData.Contract[0].Parameter.ProtoReflect().SetUnknown(unk) },
		func(m *corepb.Transaction) { p := m.RawData.Contract[0].Parameter; p.Value = append(p.Value, unk...) },
		func(m *corepb.Transaction) {
			p := m.RawData.Contract[0].Parameter
			p.Value = append(p.Value, p.Value...)
		},
		func(m *corepb.Transaction) {
			m.Ret = []*corepb.Transaction_Result{{}}
			m.Ret[0].ProtoReflect().SetUnknown(unk)
		},
	} {
		m := proto.Clone(pb).(*corepb.Transaction)
		mutate(m)
		if !NewTransactionFromPB(m).HasUnknownWireFields() {
			t.Fatalf("accepted %v", m)
		}
	}
	raw := hashWireBytes(1, []byte{0x70, 0x81, 0})
	tx, err := UnmarshalTransaction(raw)
	if err != nil || !tx.HasUnknownWireFields() {
		t.Fatalf("nonminimal timestamp escaped filter: %v", err)
	}
	b, err := UnmarshalBlock(hashWireBytes(1, raw))
	if err != nil || !b.Transactions()[0].HasUnknownWireFields() {
		t.Fatalf("block nonminimal timestamp escaped filter: %v", err)
	}
}

func TestTransactionParameterTypeBinding(t *testing.T) {
	checked := 0
	for n, name := range corepb.Transaction_Contract_ContractType_name {
		typ := corepb.Transaction_Contract_ContractType(n)
		switch typ {
		case corepb.Transaction_Contract_VoteAssetContract, corepb.Transaction_Contract_GetContract, corepb.Transaction_Contract_CustomContract:
			continue
		}
		mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName("protocol." + name))
		if err != nil {
			t.Fatal(err)
		}
		p, err := anypb.New(mt.New().Interface())
		if err != nil {
			t.Fatal(err)
		}
		c := &corepb.Transaction_Contract{Type: typ, Parameter: p}
		pb := &corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{c}}}
		if _, err := NewTransactionFromPB(pb).DecodedContract(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, wrong := range []string{"TransferContract", "TriggerSmartContract"} {
			if wrong == name {
				continue
			}
			p.TypeUrl = "type.googleapis.com/protocol." + wrong
			if _, err := NewTransactionFromPB(pb).DecodedContract(); err == nil {
				t.Fatalf("%s accepted %s", name, wrong)
			}
		}
		checked++
	}
	if checked != 38 {
		t.Fatalf("tested %d contracts", checked)
	}
}

func TestTransactionLegacyFieldAndSanitize(t *testing.T) {
	wire := append(hashWireBytes(1, hashWireVarint(99, 2)), hashWireBytes(6, []byte{0xff})...)
	tx, err := UnmarshalTransaction(wire)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tx.Marshal()
	if err != nil || !bytes.Equal(out, wire) || len(tx.pb.PqAuthSig) != 0 {
		t.Fatalf("legacy round trip %x, %v", out, err)
	}
	clean := tx.CloneWithoutRet()
	if !tx.Sanitize() || tx.Sanitize() || !proto.Equal(clean.pb, tx.pb) || !clean.HasUnknownWireFields() {
		t.Fatal("outer-only sanitization failed")
	}
	if _, err := UnmarshalTransaction(append(wire, 0x80)); err == nil {
		t.Fatal("accepted truncated transaction")
	}
}

func TestTransactionResetCachesAndNilAccess(t *testing.T) {
	for _, tx := range []*Transaction{nil, {}, {pb: &corepb.Transaction{}}, {pb: &corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{nil}}}}} {
		if tx.ContractType() != ContractTypeNone || tx.Contract() != nil || tx.Timestamp() != 0 || tx.Expiration() != 0 || tx.FeeLimit() != 0 || tx.Signatures() != nil {
			t.Fatal("nil envelope")
		}
		if _, err := tx.DecodedContract(); err == nil {
			t.Fatal("missing contract")
		}
		tx.ResetCaches()
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pb, _ := makeSignedTestTransferPB(t, 1, key)
	tx := NewTransactionFromPB(pb)
	oldHash, oldSize := tx.Hash(), tx.SerializedSizes()
	if _, err := tx.DecodedContract(); err != nil {
		t.Fatal(err)
	}
	tx.RecoverSigners()
	tx.RecoverSignersStrict()
	tx.SetValidatedPermToken(9)
	tx.Proto().RawData.Timestamp = 1 << 40
	tx.Contract().Parameter.TypeUrl = "invalid"
	tx.ResetCaches()
	if oldHash == tx.Hash() || oldSize == tx.SerializedSizes() || tx.HasCachedSigners(false) || tx.HasCachedSigners(true) || tx.ValidatedPermToken() != 0 {
		t.Fatal("stale cache")
	}
	if _, err := tx.DecodedContract(); err == nil {
		t.Fatal("stale decoded contract")
	}
}

// Keep the wrapper outside the loop to isolate the cold digest's allocation cost.
func BenchmarkCanonicalTransactionHash(b *testing.B) {
	tx := NewTransactionFromPB(benchmarkTransactionPB(b))
	b.ReportAllocs()
	for b.Loop() {
		tx.ResetCaches()
		transactionHashBenchmarkSink = tx.Hash()
	}
}
