package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func noncanonicalIdentityBlock(t *testing.T) (*types.Block, []byte) {
	t.Helper()
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 7)
	unknown = protowire.AppendVarint(protowire.AppendTag(unknown, 50, protowire.VarintType), 3)
	pb := newBlockProto(77, 77000)
	pb.BlockHeader.RawData.ProtoReflect().SetUnknown(unknown)
	raw := &corepb.TransactionRaw{Timestamp: 10001, Expiration: 20001}
	raw.ProtoReflect().SetUnknown(unknown)
	pb.Transactions = []*corepb.Transaction{{RawData: raw}}
	block := types.NewBlockFromPB(pb)
	data, err := block.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, n := TransactionIndexHashes(block.Transactions()[0]); n != 2 || block.Hash() == types.CanonicalJavaBlockHash(block) {
		t.Fatal("fixture requires noncanonical tx and header")
	}
	return block, data
}

func TestTransactionAliasesAcrossHotAndRebuiltIndexes(t *testing.T) {
	block, _ := noncanonicalIdentityBlock(t)
	tx := block.Transactions()[0]
	hashes, _ := TransactionIndexHashes(tx)
	db := NewMemoryChainDB()
	if err := WriteBlock(db, block); err != nil {
		t.Fatal(err)
	}
	if err := WriteTransactionInfosByBlock(db, 77, []*corepb.TransactionInfo{{Id: hashes[1][:], BlockNumber: 77, Fee: 99}}); err != nil {
		t.Fatal(err)
	}
	if err := WriteTransactionIndices(db, block.Transactions(), 77); err != nil {
		t.Fatal(err)
	}
	for _, hash := range hashes {
		for _, hint := range []int{0, 1} {
			if _, idx, ok := findTransactionInBlock(block, hash[:], hint, true); !ok || idx != 0 {
				t.Fatalf("hint %d failed for %x", hint, hash)
			}
		}
		if ok, err := coldTransactionPositionMatchesReadableBlock(db, hash[:], ChainIndexTxLookup{BlockNum: 77}); err != nil || !ok {
			t.Fatalf("position %v %v", ok, err)
		}
		if _, _, idx, ok, err := ReadTransactionByHashStrict(db, hash[:]); err != nil || !ok || idx != 0 {
			t.Fatalf("transaction %d %v %v", idx, ok, err)
		}
		if info, ok, err := ReadTransactionInfoStrict(db, hash[:]); err != nil || !ok || info.GetFee() != 99 {
			t.Fatalf("info %v %v %v", info, ok, err)
		}
		if _, _, _, idx, _, ok, err := ReadTransactionReceiptDataStrict(db, hash[:]); err != nil || !ok || idx != 0 {
			t.Fatalf("receipt %d %v %v", idx, ok, err)
		}
	}
	opts := etl.Options{TempDir: t.TempDir()}
	derived, lookup := NewMemoryDatabase(), NewMemoryDatabase()
	if _, err := RebuildTransactionDerivedIndexesFromBlocks(db, derived, 77, 77, opts); err != nil {
		t.Fatal(err)
	}
	result, err := RebuildTransactionLookupFromBlocks(db, lookup, 77, 77, opts)
	if err != nil || result.ToBlockHash != types.CanonicalJavaBlockHash(block) {
		t.Fatalf("lookup %+v %v", result, err)
	}
	for _, reader := range []ethdb.KeyValueReader{db, derived, lookup} {
		for _, h := range hashes {
			val, err := reader.Get(txKey(h[:]))
			if err != nil || len(val) != 8 || binary.BigEndian.Uint64(val) != 77 {
				t.Fatalf("hash %x: %x %v", h, val, err)
			}
		}
	}

	// Exercise cold positional reads with a retained ID under the other alias.
	requireStorageSuccess(t, db.Delete(txKey(hashes[0][:])))
	db.SetChainIndexReader(&fakeChainIndex{
		txs:       map[common.Hash]uint64{hashes[0]: 77},
		positions: map[common.Hash]ChainIndexTxLookup{hashes[0]: {BlockNum: 77}},
	})
	if info, ok, err := ReadTransactionInfoStrict(db, hashes[0][:]); err != nil || !ok || info.GetFee() != 99 {
		t.Fatalf("cold position: %v %v %v", info, ok, err)
	}
	info, gotTx, gotBlock, idx, siblings, found, err := ReadTransactionReceiptDataStrict(db, hashes[0][:])
	if err != nil || !found || info.GetFee() != 99 || !proto.Equal(gotTx, tx.Proto()) || gotBlock == nil || gotBlock.Hash() != block.Hash() || idx != 0 || len(siblings) != 1 || !proto.Equal(siblings[0], info) {
		t.Fatalf("cold aliased receipt: %v tx=%v block=%v index=%d siblings=%v found=%v err=%v", info, gotTx, gotBlock, idx, siblings, found, err)
	}
	requireStorageSuccess(t, db.Delete(blockKey(77)))
	if _, _, err := ReadTransactionInfoStrict(db, hashes[0][:]); err == nil {
		t.Fatal("trusted a mismatched explicit ID without a readable body")
	}
}

func TestTransactionIndexDeduplicatesSingleHash(t *testing.T) {
	block, _ := derivedRebuildTestBlock(t, 1, 1)
	tx := block.Transactions()[0]
	txs := []*types.Transaction{tx, tx, tx}
	w := &ownedValueTxIndexWriter{KeyValueStore: NewMemoryDatabase()}
	if err := WriteTransactionIndices(w, txs, 12); err != nil {
		t.Fatal(err)
	}
	if n := CountTransactionIndexRows(txs); n != 1 || w.ownedCalls != 1 {
		t.Fatalf("count %d writes %d", n, w.ownedCalls)
	}
}

func TestExternalLogsUseCanonicalJavaIdentity(t *testing.T) {
	block, body := noncanonicalIdentityBlock(t)
	hash := types.CanonicalJavaTransactionHash(block.Transactions()[0])
	log := &corepb.TransactionInfo_Log{Address: []byte{0x31}, Data: bytes.Repeat([]byte{1}, 512)}
	encoded, err := marshalTransactionInfosByBlock(77, []*corepb.TransactionInfo{{BlockNumber: 77, Log: []*corepb.TransactionInfo_Log{log}}}, block.Timestamp())
	if err != nil {
		t.Fatal(err)
	}
	external, err := CompactAncientV2RecordWithExternalLogs(ancientTxInfos, 77, encoded, body)
	if err != nil || !bytes.HasPrefix(external, []byte(transactionRetEnvelopeMagic)) {
		t.Fatalf("missing external envelope: %v", err)
	}
	anc := &countingTxIndexAncientReader{fakeAncient: newFakeAncient(), coverage: 78, candidates: map[[32]byte][]uint64{hash: {77}}}
	anc.put(ancientBlocks, 77, body)
	anc.put(ancientTxInfos, 77, external)
	row := EventLog{BlockNum: 77, TxHash: hash, BlockHash: types.CanonicalJavaBlockHash(block), Address: testChainDBEventLogAddress(0x31), Log: log}
	db := NewChainDB(pinnedKVStoreWrapper{NewMemoryDatabase()}, anc)
	db.SetEventLogReader(&recordingCoveredEventLogReader{covered: true, rows: []EventLog{row}})
	check := func(infos []*corepb.TransactionInfo, ok bool, err error) {
		t.Helper()
		if err != nil || !ok || len(infos) != 1 || len(infos[0].Log) != 1 || !proto.Equal(infos[0].Log[0], log) {
			t.Fatalf("hydration %v %v %v", infos, ok, err)
		}
		db.ancientTxInfos.reset()
	}
	check(ReadTransactionInfosForBlockStrict(db, block))
	check(ReadTransactionInfosByBlockStrict(db, 77))
	if info, ok, err := ReadTransactionInfoStrict(db, hash[:]); err != nil || !ok || len(info.Log) != 1 {
		t.Fatalf("single %v %v %v", info, ok, err)
	}
	visited := 0
	covered, err := db.IterateCoveredEventLogs(77, 77, EventLogFilter{}, func(EventLog) (bool, error) { visited++; return true, nil })
	if err != nil || !covered || visited != 1 {
		t.Fatalf("canonical logs %d %v %v", visited, covered, err)
	}

	// Externalization can also retain an explicit, noncanonical wire ID.
	db.ancientTxInfos.reset()
	wire := block.Transactions()[0].Hash()
	encoded, err = marshalTransactionInfosByBlock(77, []*corepb.TransactionInfo{{BlockNumber: 77, Id: wire[:], Log: []*corepb.TransactionInfo_Log{log}}}, block.Timestamp())
	requireStorageSuccess(t, err)
	external, _, err = ExternalizeTransactionInfoLogs(encoded)
	requireStorageSuccess(t, err)
	anc.put(ancientTxInfos, 77, external)
	check(ReadTransactionInfosForBlockStrict(db, block))
	check(ReadTransactionInfosByBlockStrict(db, 77))
}

func TestAncientReceiptCacheRejectsMismatchedExplicitID(t *testing.T) {
	block, raw := noncanonicalIdentityBlock(t)
	h := types.CanonicalJavaTransactionHash(block.Transactions()[0])
	anc := &countingTxIndexAncientReader{fakeAncient: newFakeAncient(), coverage: 78, candidates: map[[32]byte][]uint64{h: {77}}}
	anc.put(ancientBlocks, 77, raw)
	infos, err := marshalTransactionInfosByBlock(77, []*corepb.TransactionInfo{{Id: bytes.Repeat([]byte{9}, 32)}}, 77000)
	if err != nil {
		t.Fatal(err)
	}
	anc.put(ancientTxInfos, 77, infos)
	db := NewChainDB(NewMemoryDatabase(), anc)
	if _, ok, err := ReadTransactionInfosByBlockStrict(db, 77); err != nil || !ok {
		t.Fatalf("prime %v %v", ok, err)
	}
	if _, _, err := ReadTransactionInfoStrict(db, h[:]); err == nil {
		t.Fatal("accepted cached foreign ID")
	}
	if _, _, err := ReadTransactionInfosForBlockStrict(db, block); err == nil {
		t.Fatal("accepted cached block with foreign ID")
	}
}

func TestChainReadViewCanonicalAncientFallback(t *testing.T) {
	block, body := noncanonicalIdentityBlock(t)
	h := types.CanonicalJavaBlockHash(block)
	anc := newFakeAncient()
	anc.put(ancientBlocks, 77, body)
	anc.put(ancientTxInfos, 77, []byte{7})
	root := common.Hash{42}
	anc.put(ancientStateRoots, 77, root[:])
	hot := NewMemoryDatabase()
	if err := WriteStageProgressWithHash(hot, StageFinish, 77, h); err != nil {
		t.Fatal(err)
	}
	view := NewChainDBReadView(hot, anc)
	if got, ok, err := ReadBlockRawStrict(view, 77); err != nil || !ok || !bytes.Equal(got, body) {
		t.Fatalf("body %v %v", ok, err)
	}
	if got, ok, err := ReadBlockHashByNumberStrict(view, 77); err != nil || !ok || got != h {
		t.Fatalf("hash %x %v %v", got, ok, err)
	}
	if got, ok, err := ReadTransactionInfosRawStrict(view, 77); err != nil || !ok || !bytes.Equal(got, []byte{7}) {
		t.Fatalf("receipt %x %v %v", got, ok, err)
	}
	if got, ok, err := ReadBlockStateRootRawStrict(view, h); err != nil || !ok || !bytes.Equal(got, root[:]) {
		t.Fatalf("root %x %v %v", got, ok, err)
	}
	if got, ok, err := ReadVerifiedStageProgressBlock(view, StageFinish); err != nil || !ok || got != 77 {
		t.Fatalf("stage %d %v %v", got, ok, err)
	}
	if err := hot.Put(blockKey(78), body); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadBlockHashByNumberStrict(view, 78); err == nil {
		t.Fatal("wrong row height accepted")
	}
}

type shortLookupReader struct {
	*ChainDB
	calls int
	stall bool
}

func (s *shortLookupReader) AncientRange(kind string, start, count, maxBytes uint64) ([][]byte, error) {
	s.calls++
	if count > 1024 || maxBytes == 0 || maxBytes > 16<<20 {
		return nil, errors.New("unbounded read")
	}
	if s.stall {
		return nil, nil
	}
	return s.ChainDB.AncientRange(kind, start, 1, maxBytes)
}

func TestTransactionLookupShortAncientChunks(t *testing.T) {
	anc := newFakeAncient()
	db := &shortLookupReader{ChainDB: NewChainDB(NewMemoryDatabase(), anc)}
	for n := uint64(1); n <= 3; n++ {
		b, _ := derivedRebuildTestBlock(t, n, 1)
		raw, err := b.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		if n < 3 {
			anc.put(ancientBlocks, n, raw)
		} else if err := WriteBlock(db, b); err != nil {
			t.Fatal(err)
		}
	}
	result, err := RebuildTransactionLookupFromBlocks(db, db, 1, 3, etl.Options{TempDir: t.TempDir()})
	if err != nil || result.AncientBlocksScanned != 2 || result.HotBlocksScanned != 1 || db.calls != 2 {
		t.Fatalf("result %+v calls %d %v", result, db.calls, err)
	}
	db.calls = 0
	consume := func(uint64, []byte, bool) error { return nil }
	if err := iterateTransactionLookupBlockRange(db, 1, 5000, func() bool { return db.calls == 1 }, consume); !errors.Is(err, ErrTransactionLookupRebuildInterrupted) {
		t.Fatalf("interrupt %v", err)
	}
	db.stall = true
	if err := iterateTransactionLookupBlockRange(db, 1, 2, nil, consume); err == nil {
		t.Fatal("accepted empty range")
	}
}

type tailOnlyIndex struct{ *compactIndexCoveredAncient }

func (tailOnlyIndex) Tail() (uint64, error)                        { return 5, nil }
func (tailOnlyIndex) AncientNoCopy(string, uint64) ([]byte, error) { return []byte("borrowed"), nil }

type boundedChainIndex struct {
	*fakeChainIndex
	lower uint64
}

func (c *boundedChainIndex) TransactionBlockNumberByHashSince(h common.Hash, minBlock uint64) (uint64, bool, error) {
	c.lower = minBlock
	n, ok := c.txs[h]
	return n, ok && n >= minBlock, nil
}

func TestAncientIndexTailGapsAndBasicFallback(t *testing.T) {
	old := tailOnlyIndex{&compactIndexCoveredAncient{newFakeAncient(), 10}}
	next := stubAncientTxIndexReader{tail: 20, cov: 30}
	both := fallbackAncientReader{readers: []AncientReader{next, old}}
	if hasAncientTransactionIndexForReader(old, 0) || both.HasTransactionIndexBlock(0) || both.HasTransactionIndexBlock(15) || !both.HasTransactionIndexBlock(6) || !both.HasTransactionIndexBlock(20) {
		t.Fatal("incorrect expired or disjoint coverage")
	}
	if data, err := both.AncientNoCopy(ancientBlocks, 6); err != nil || string(data) != "borrowed" {
		t.Fatalf("no copy %q %v", data, err)
	}
	db := NewChainDB(NewMemoryDatabase(), both)
	h := common.Hash{44}
	basic := &fakeChainIndex{txs: map[common.Hash]uint64{h: 15}}
	bounded := &boundedChainIndex{fakeChainIndex: basic}
	if n, ok, err := ReadTransactionIndexSinceStrictWithCursorAndChainIndex(db, nil, bounded, h[:], 6); err != nil || !ok || n != 15 || bounded.lower != 6 {
		t.Fatalf("pinned index %d %v %v lower=%d", n, ok, err, bounded.lower)
	}
	db.SetChainIndexReader(bounded)
	if n, ok, err := ReadTransactionIndexSinceStrict(db, h[:], 6); err != nil || !ok || n != 15 || bounded.lower != 6 {
		t.Fatalf("gap %d %v %v lower=%d", n, ok, err, bounded.lower)
	}
	if _, ok, err := ReadTransactionIndexSinceStrict(db, h[:], 20); err != nil || ok || bounded.lower != 30 {
		t.Fatalf("contiguous %v %v lower=%d", ok, err, bounded.lower)
	}
	db.SetChainIndexReader(basic)
	for _, num := range []uint64{2, 15, 37} {
		basic.txs[h] = num
		if n, ok, err := ReadTransactionIndexSinceStrict(db, h[:], 6); err != nil || ok != (num >= 6) || ok && n != num {
			t.Fatalf("basic %d: %d %v %v", num, n, ok, err)
		}
	}
}

func TestAncientReceiptCacheRejectsCorruptSiblingAfterByBlockPrime(t *testing.T) {
	pb := newBlockProto(78, 78000)
	pb.Transactions = []*corepb.Transaction{
		{RawData: &corepb.TransactionRaw{Timestamp: 10001, Expiration: 20001}},
		{RawData: &corepb.TransactionRaw{Timestamp: 10002, Expiration: 20002}},
	}
	block := types.NewBlockFromPB(pb)
	raw, err := block.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	tx0Hash := types.CanonicalJavaTransactionHash(block.Transactions()[0])
	tx1Hash := types.CanonicalJavaTransactionHash(block.Transactions()[1])

	anc := &countingTxIndexAncientReader{
		fakeAncient: newFakeAncient(),
		coverage:    79,
		candidates: map[[32]byte][]uint64{
			tx0Hash: {78},
			tx1Hash: {78},
		},
	}
	anc.put(ancientBlocks, 78, raw)
	// Receipt 0 has a valid omitted ID, while sibling Receipt 1 has an unrelated 32-byte ID.
	infosRaw, err := marshalTransactionInfosByBlock(78, []*corepb.TransactionInfo{
		{BlockNumber: 78, Fee: 10},
		{BlockNumber: 78, Id: bytes.Repeat([]byte{0xee}, 32), Fee: 20},
	}, 78000)
	if err != nil {
		t.Fatal(err)
	}
	anc.put(ancientTxInfos, 78, infosRaw)
	db := NewChainDB(NewMemoryDatabase(), anc)

	// 1. Cold cache ReadTransactionInfoStrict(tx0) rejects corrupt sibling receipt.
	if _, _, err := ReadTransactionInfoStrict(db, tx0Hash[:]); err == nil {
		t.Fatal("cold cache ReadTransactionInfoStrict(tx0) unexpectedly succeeded despite corrupt sibling receipt")
	}

	// 2. Prime cache via ReadTransactionInfosByBlockStrict(78).
	if _, ok, err := ReadTransactionInfosByBlockStrict(db, 78); err != nil || !ok {
		t.Fatalf("ReadTransactionInfosByBlockStrict(78) = (%v, %v), want (true, nil)", ok, err)
	}

	// 3. Warm cache ReadTransactionInfoStrict(tx0) MUST still reject corrupt sibling receipt.
	if _, _, err := ReadTransactionInfoStrict(db, tx0Hash[:]); err == nil {
		t.Fatal("warm cache ReadTransactionInfoStrict(tx0) accepted corrupt sibling receipt after by-block prime")
	}
}

func TestValidateAndNormalizeTransactionInfosMixedAlternateIDsAndDecodedForBlock(t *testing.T) {
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 200, protowire.VarintType), 1)
	unknown = protowire.AppendVarint(protowire.AppendTag(unknown, 199, protowire.VarintType), 2)
	pb := newBlockProto(79, 79000)
	t0Raw := &corepb.TransactionRaw{Timestamp: 2}
	t0Raw.ProtoReflect().SetUnknown(unknown)
	t1Raw := &corepb.TransactionRaw{Timestamp: 3}
	t1Raw.ProtoReflect().SetUnknown(unknown)
	pb.Transactions = []*corepb.Transaction{{RawData: t0Raw}, {RawData: t1Raw}}
	block := types.NewBlockFromPB(pb)
	body, err := block.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	txs := block.Transactions()
	canon0 := types.CanonicalJavaTransactionHash(txs[0])
	canon1 := types.CanonicalJavaTransactionHash(txs[1])
	if txs[0].Hash() == canon0 || txs[1].Hash() == canon1 {
		t.Fatal("expected distinct Go wire and canonical Java tx hashes")
	}
	canonHashes := []common.Hash{canon0, canon1}

	for _, withLogs := range []bool{false, true} {
		for _, withUnknownReceiptField := range []bool{false, true} {
			var logs []*corepb.TransactionInfo_Log
			if withLogs {
				logs = []*corepb.TransactionInfo_Log{{Address: bytes.Repeat([]byte{0x41}, 21), Data: bytes.Repeat([]byte{0xaa}, 256)}}
			}
			info0 := &corepb.TransactionInfo{BlockNumber: 79, Id: txs[0].Hash().Bytes(), Fee: 111, Log: logs}
			if withUnknownReceiptField {
				info0.ProtoReflect().SetUnknown(unknown)
			}
			infos := []*corepb.TransactionInfo{
				info0,
				{BlockNumber: 79, Id: canon1.Bytes(), Fee: 222},
			}
			retRaw, err := marshalTransactionInfosByBlock(79, infos, 79000)
			if err != nil {
				t.Fatal(err)
			}
			var ret corepb.TransactionRet
			if err := proto.Unmarshal(retRaw, &ret); err != nil {
				t.Fatal(err)
			}
			snapBefore := proto.Clone(&ret).(*corepb.TransactionRet)

			for _, externalize := range []bool{false, true} {
				want, wantErr := PrepareAncientV2TransactionInfos(79, txs, retRaw, body, externalize)
				got, gotErr := PrepareAncientV2TransactionInfosDecodedForBlock(79, &ret, txs, retRaw, body, externalize)
				if (wantErr != nil) != (gotErr != nil) || !bytes.Equal(want, got) {
					t.Fatalf("withLogs=%v unknown=%v externalize=%v parity mismatch: wantErr=%v gotErr=%v len(want)=%d len(got)=%d",
						withLogs, withUnknownReceiptField, externalize, wantErr, gotErr, len(want), len(got))
				}
				if !proto.Equal(&ret, snapBefore) {
					t.Fatal("PrepareAncientV2TransactionInfosDecodedForBlock mutated caller TransactionRet")
				}
			}

			// ValidateAndNormalizeTransactionInfosForRawBlock accepts mixed IDs and normalizes to canonical.
			if err := ValidateAndNormalizeTransactionInfosForRawBlock(79, body, canonHashes, ret.Transactioninfo, "mixed id test"); err != nil {
				t.Fatalf("ValidateAndNormalizeTransactionInfosForRawBlock(withLogs=%v unknown=%v): %v", withLogs, withUnknownReceiptField, err)
			}
			if !bytes.Equal(ret.Transactioninfo[0].Id, canon0[:]) || !bytes.Equal(ret.Transactioninfo[1].Id, canon1[:]) {
				t.Fatalf("normalized IDs = (%x, %x), want (%x, %x)",
					ret.Transactioninfo[0].Id, ret.Transactioninfo[1].Id, canon0, canon1)
			}
		}
	}

	// Unrelated 32-byte ID must still fail closed.
	badInfos := []*corepb.TransactionInfo{
		{BlockNumber: 79, Id: bytes.Repeat([]byte{0xdd}, 32)},
		{BlockNumber: 79, Id: canon1.Bytes()},
	}
	if err := ValidateAndNormalizeTransactionInfosForRawBlock(79, body, canonHashes, badInfos, "corrupt id test"); err == nil {
		t.Fatal("expected ValidateAndNormalizeTransactionInfosForRawBlock to reject unrelated 32-byte receipt ID")
	}
}
