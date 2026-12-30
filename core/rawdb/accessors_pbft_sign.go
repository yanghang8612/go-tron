package rawdb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

var latestPbftNumMu sync.Mutex

// DeleteLatestPbftBlockNum removes the LATEST_PBFT_BLOCK_NUM singleton key.
// Called by ResetMutableState's singleton list or when clamping down to zero.
func DeleteLatestPbftBlockNum(db ethdb.KeyValueWriter) error {
	return db.Delete(latestPbftBlockNumKey)
}

// ClampLatestPbftBlockNum reconciles LATEST_PBFT_BLOCK_NUM after a rewind,
// fork switch, or post-crash cleanup so it never exceeds maxBlockNum and never
// points to an unconfirmed block lacking a surviving psd-BLOCK<num> proof.
// Reconciliation never advances an existing cursor.
func ClampLatestPbftBlockNum(r ethdb.KeyValueReader, w ethdb.KeyValueWriter, maxBlockNum int64) error {
	latestPbftNumMu.Lock()
	defer latestPbftNumMu.Unlock()
	cur, present, err := ReadLatestPbftBlockNumStrict(r)
	if err != nil || !present {
		return err
	}
	if cur < 0 {
		return fmt.Errorf("rawdb: negative latest PBFT block number %d", cur)
	}
	if maxBlockNum < 0 {
		return w.Delete(latestPbftBlockNumKey)
	}
	limit := min(cur, maxBlockNum)
	if cur <= maxBlockNum {
		valid, err := survivingBlockSignData(r, cur)
		if err != nil || valid {
			return err
		}
		limit--
	}
	target := int64(-1)
	if itdb, ok := r.(ethdb.Iteratee); ok {
		best, found, err := maxSurvivingBlockSignDataAtOrBelow(itdb, limit)
		if err != nil {
			return err
		}
		if found {
			target = best
		}
	} else if limit >= 0 {
		if valid, err := survivingBlockSignData(r, limit); err != nil {
			return err
		} else if valid {
			target = limit
		}
	}
	if target < 0 {
		return w.Delete(latestPbftBlockNumKey)
	}
	val := make([]byte, 8)
	binary.BigEndian.PutUint64(val, uint64(target))
	return w.Put(latestPbftBlockNumKey, val)
}

// Legacy proofs remain readable for sync. Without positive provenance
// neither a valid certificate nor the cursor itself proves live confirmation.
func liveBlockSignData(r ethdb.KeyValueReader, num int64) (bool, error) {
	histOnly, err := readKeyPresence(r, pbftHistoricalBlockSignKey(num), fmt.Sprintf("pbft historical block sign marker %d", num))
	if err != nil || histOnly {
		return false, err
	}
	marker, ok, err := readPresentValue(r, pbftLiveBlockSignKey(num), "pbft live marker")
	if err != nil || !ok {
		return false, err
	}
	if !bytes.Equal(marker, []byte{1}) {
		return false, fmt.Errorf("rawdb: invalid live PBFT marker at %d", num)
	}
	return true, nil
}

func survivingBlockSignData(r ethdb.KeyValueReader, num int64) (bool, error) {
	if live, err := liveBlockSignData(r, num); err != nil || !live {
		return false, err
	}
	result, ok, err := ReadBlockSignDataStrict(r, num)
	if err != nil || !ok {
		return false, err
	}
	return canonicalBlockCertificate(r, num, result)
}

// BLOCK commits store the serialized PBFTMessage.Raw in Data. Check the
// signed height and hash against the surviving body, or its recent hash ring
// entry when the body is unavailable. A reverse mapping alone may be stale.
func canonicalBlockCertificate(r ethdb.KeyValueReader, num int64, result *corepb.PBFTCommitResult) (bool, error) {
	var raw corepb.PBFTMessage_Raw
	if len(result.Data) == 0 || proto.Unmarshal(result.Data, &raw) != nil ||
		raw.DataType != corepb.PBFTMessage_BLOCK || raw.ViewN != num || len(raw.Data) != common.HashLength {
		return false, nil
	}
	height := uint64(num)
	var hash common.Hash
	var ok bool
	var err error
	if reader, yes := r.(BlockHashReaderStrict); yes {
		hash, ok, err = reader.BlockHashByNumberStrict(height)
	} else {
		hash, ok, err = ReadBlockHashByNumberStrict(r, height)
	}
	if err != nil || ok {
		return err == nil && bytes.Equal(raw.Data, hash[:]), err
	}
	ring, present, err := readPresentValue(r, blockNumberHashKey(height), "PBFT block hash")
	if err != nil {
		return false, err
	}
	if present {
		if len(ring) != common.HashLength {
			return false, fmt.Errorf("rawdb: malformed block hash ring entry at %d", height)
		}
		if binary.BigEndian.Uint64(ring[:8]) == height {
			return bytes.Equal(raw.Data, ring), nil
		}
	}
	// On stores retaining only hash lookups, require the certificate's own
	// hash to map back to its height.
	lookup, present, err := readPresentValue(r, blockHashKey(raw.Data), "PBFT block number")
	if err != nil || !present {
		return false, err
	}
	if len(lookup) != 8 {
		return false, fmt.Errorf("rawdb: malformed PBFT block number lookup at %d", height)
	}
	return binary.BigEndian.Uint64(lookup) == height, nil
}

func maxSurvivingBlockSignDataAtOrBelow(itdb ethdb.Iteratee, maxBlockNum int64) (int64, bool, error) {
	if itdb == nil || maxBlockNum < 0 {
		return -1, false, nil
	}
	prefix := make([]byte, len(pbftSignDataPrefix)+len("BLOCK"))
	copy(prefix, pbftSignDataPrefix)
	copy(prefix[len(pbftSignDataPrefix):], "BLOCK")
	r, ok := itdb.(ethdb.KeyValueReader)
	if !ok {
		return -1, false, fmt.Errorf("rawdb: PBFT reconciliation requires a block reader")
	}
	it := itdb.NewIterator(prefix, nil)
	best := int64(-1)
	found := false
	for it.Next() {
		num, ok := parseDecimalInt64Suffix(it.Key()[len(prefix):])
		if !ok || num < 0 || num > maxBlockNum {
			continue
		}
		if num <= best || !bytes.Equal(it.Key(), pbftBlockSignKey(num)) {
			continue
		}
		live, err := liveBlockSignData(r, num)
		if err != nil {
			it.Release()
			return -1, false, err
		}
		if !live {
			continue
		}
		var result corepb.PBFTCommitResult
		if err := proto.Unmarshal(it.Value(), &result); err != nil {
			it.Release()
			return -1, false, fmt.Errorf("rawdb: decode pbft block sign data %d: %w", num, err)
		}
		valid, err := canonicalBlockCertificate(r, num, &result)
		if err != nil {
			it.Release()
			return -1, false, err
		}
		if valid {
			best, found = num, true
		}
	}
	it.Release()
	if err := it.Error(); err != nil {
		return -1, false, err
	}
	return best, found, nil
}

// WriteLatestPbftBlockNum records the highest PBFT-confirmed block number.
// It never upgrades a proof's provenance. Live publication writes the proof
// and marker with WriteBlockSignData in the same batch as this cursor.
// Only-increases: if num <= current stored value the write is skipped, matching
// java-tron commonDataBase semantics.
func WriteLatestPbftBlockNum(db ethdb.KeyValueStore, num int64) {
	latestPbftNumMu.Lock()
	defer latestPbftNumMu.Unlock()
	if cur := ReadLatestPbftBlockNum(db); num <= cur {
		return
	}
	val := make([]byte, 8)
	binary.BigEndian.PutUint64(val, uint64(num))
	db.Put(latestPbftBlockNumKey, val) //nolint:errcheck
}

// ReadLatestPbftBlockNum returns the stored latest PBFT-confirmed block number,
// or -1 if none has been written yet.
func ReadLatestPbftBlockNum(db ethdb.KeyValueReader) int64 {
	val, err := db.Get(latestPbftBlockNumKey)
	if err != nil || len(val) != 8 {
		return -1
	}
	return int64(binary.BigEndian.Uint64(val))
}

// ReadLatestPbftBlockNumStrict returns the stored latest PBFT-confirmed block
// number and surfaces storage/corruption errors. Missing rows return
// (-1, false, nil).
func ReadLatestPbftBlockNumStrict(db ethdb.KeyValueReader) (int64, bool, error) {
	val, ok, err := readPresentValue(db, latestPbftBlockNumKey, "latest pbft block number")
	if err != nil || !ok {
		return -1, ok, err
	}
	if len(val) != 8 {
		return -1, false, fmt.Errorf("rawdb: decode latest pbft block number: length %d, want 8", len(val))
	}
	return int64(binary.BigEndian.Uint64(val)), true, nil
}

// WriteBlockSignData stores a per-block live PBFT commit result — the quorum
// signatures collected for blockNum — and clears any historical-only provenance
// marker so live confirmation supersedes historical sync evidence. Mirrors
// java-tron PbftSignDataStore.putBlockSignData.
func WriteBlockSignData(db ethdb.KeyValueWriter, blockNum int64, r *corepb.PBFTCommitResult) error {
	if r == nil {
		return fmt.Errorf("pbft sign data: nil PBFTCommitResult")
	}
	data, err := proto.Marshal(r)
	if err != nil {
		return fmt.Errorf("pbft sign data: marshal: %w", err)
	}
	if err := db.Put(pbftBlockSignKey(blockNum), data); err != nil {
		return err
	}
	if err := db.Put(pbftLiveBlockSignKey(blockNum), []byte{1}); err != nil {
		return err
	}
	return db.Delete(pbftHistoricalBlockSignKey(blockNum))
}

// WriteHistoricalBlockSignData stores a per-block PBFT commit result received
// via historical 0x14 PBFT_COMMIT_MSG sync. The caller preserves any
// valid existing proof under its proof lock. A replacement is always
// historical, even if the overwritten row was a stale live certificate.
func WriteHistoricalBlockSignData(db ethdb.KeyValueStore, blockNum int64, r *corepb.PBFTCommitResult) error {
	if r == nil {
		return fmt.Errorf("pbft sign data: nil PBFTCommitResult")
	}
	data, err := proto.Marshal(r)
	if err != nil {
		return fmt.Errorf("pbft sign data: marshal: %w", err)
	}
	// Mark first so a partial write can never promote the replacement;
	// capturePbftUndo independently captures all three keys on fork switch.
	if err := db.Put(pbftHistoricalBlockSignKey(blockNum), []byte{1}); err != nil {
		return err
	}
	if err := db.Delete(pbftLiveBlockSignKey(blockNum)); err != nil {
		return err
	}
	return db.Put(pbftBlockSignKey(blockNum), data)
}

// ReadBlockSignData returns the PBFTCommitResult stored for blockNum, or
// nil if absent.
func ReadBlockSignData(db ethdb.KeyValueReader, blockNum int64) *corepb.PBFTCommitResult {
	data, err := db.Get(pbftBlockSignKey(blockNum))
	if err != nil || len(data) == 0 {
		return nil
	}
	var r corepb.PBFTCommitResult
	if err := proto.Unmarshal(data, &r); err != nil {
		return nil
	}
	return &r
}

// ReadBlockSignDataStrict returns the PBFTCommitResult stored for blockNum and
// surfaces storage/corruption errors. Missing rows return (nil, false, nil).
// A present zero-byte protobuf decodes as an empty PBFTCommitResult with
// ok=true.
func ReadBlockSignDataStrict(db ethdb.KeyValueReader, blockNum int64) (*corepb.PBFTCommitResult, bool, error) {
	data, ok, err := readPresentValue(db, pbftBlockSignKey(blockNum), fmt.Sprintf("pbft block sign data %d", blockNum))
	if err != nil || !ok {
		return nil, ok, err
	}
	var r corepb.PBFTCommitResult
	if err := proto.Unmarshal(data, &r); err != nil {
		return nil, true, fmt.Errorf("rawdb: decode pbft block sign data %d: %w", blockNum, err)
	}
	return &r, true, nil
}

// HasBlockSignData reports whether a commit result is recorded for
// blockNum — useful to skip signing a block that's already finalised.
func HasBlockSignData(db ethdb.KeyValueReader, blockNum int64) bool {
	ok, _ := db.Has(pbftBlockSignKey(blockNum))
	return ok
}

// HasBlockSignDataStrict reports whether a commit result is recorded for
// blockNum and surfaces storage errors.
func HasBlockSignDataStrict(db ethdb.KeyValueReader, blockNum int64) (bool, error) {
	return readKeyPresence(db, pbftBlockSignKey(blockNum), fmt.Sprintf("pbft block sign data %d", blockNum))
}

// HasAnyBlockSignData reports whether any per-block PBFT sign-data (`psd-BLOCK*`)
// row exists in db using a single prefix seek. PBFT block sign keys use decimal
// block numbers rather than fixed-width big-endian bytes, so range deletes are
// unsafe, but a single seek lets block expiry skip 65k futile point deletes when
// no PBFT sign rows exist.
func HasAnyBlockSignData(db ethdb.Iteratee) (bool, error) {
	if db == nil {
		return false, nil
	}
	prefix := make([]byte, len(pbftSignDataPrefix)+len("BLOCK"))
	copy(prefix, pbftSignDataPrefix)
	copy(prefix[len(pbftSignDataPrefix):], "BLOCK")
	it := db.NewIterator(prefix, nil)
	defer it.Release()
	has := it.Next()
	return has, it.Error()
}

// DeleteBlockSignData removes the per-block entry and both provenance markers.
func DeleteBlockSignData(db ethdb.KeyValueWriter, blockNum int64) error {
	if err := db.Delete(pbftBlockSignKey(blockNum)); err != nil {
		return err
	}
	if err := db.Delete(pbftLiveBlockSignKey(blockNum)); err != nil {
		return err
	}
	return db.Delete(pbftHistoricalBlockSignKey(blockNum))
}

// WriteSrSignData stores the per-epoch SR-list commit result. Mirrors
// PbftSignDataStore.putSrSignData.
func WriteSrSignData(db ethdb.KeyValueWriter, epoch int64, r *corepb.PBFTCommitResult) error {
	if r == nil {
		return fmt.Errorf("pbft sign data: nil PBFTCommitResult")
	}
	data, err := proto.Marshal(r)
	if err != nil {
		return fmt.Errorf("pbft sign data: marshal: %w", err)
	}
	return db.Put(pbftSrSignKey(epoch), data)
}

// ReadSrSignData returns the per-epoch SR-list PBFTCommitResult or nil.
func ReadSrSignData(db ethdb.KeyValueReader, epoch int64) *corepb.PBFTCommitResult {
	data, err := db.Get(pbftSrSignKey(epoch))
	if err != nil || len(data) == 0 {
		return nil
	}
	var r corepb.PBFTCommitResult
	if err := proto.Unmarshal(data, &r); err != nil {
		return nil
	}
	return &r
}

// ReadSrSignDataStrict returns the per-epoch SR-list PBFTCommitResult and
// surfaces storage/corruption errors. Missing rows return (nil, false, nil).
// A present zero-byte protobuf decodes as an empty PBFTCommitResult with
// ok=true.
func ReadSrSignDataStrict(db ethdb.KeyValueReader, epoch int64) (*corepb.PBFTCommitResult, bool, error) {
	data, ok, err := readPresentValue(db, pbftSrSignKey(epoch), fmt.Sprintf("pbft sr sign data %d", epoch))
	if err != nil || !ok {
		return nil, ok, err
	}
	var r corepb.PBFTCommitResult
	if err := proto.Unmarshal(data, &r); err != nil {
		return nil, true, fmt.Errorf("rawdb: decode pbft sr sign data %d: %w", epoch, err)
	}
	return &r, true, nil
}

// DeleteSrSignData removes the per-epoch SR-list entry.
func DeleteSrSignData(db ethdb.KeyValueWriter, epoch int64) error {
	return db.Delete(pbftSrSignKey(epoch))
}

// DeleteBlockSignDataAbove removes all persisted psd-BLOCK<num> rows (and any
// associated psd-HIST<num> provenance markers) whose decimal block number
// strictly exceeds maxBlockNum.
func DeleteBlockSignDataAbove(itdb ethdb.Iteratee, w ethdb.KeyValueWriter, maxBlockNum int64) (int, error) {
	if itdb == nil || w == nil {
		return 0, nil
	}
	prefix := make([]byte, len(pbftSignDataPrefix)+len("BLOCK"))
	copy(prefix, pbftSignDataPrefix)
	copy(prefix[len(pbftSignDataPrefix):], "BLOCK")
	it := itdb.NewIterator(prefix, nil)
	deleted := 0
	for it.Next() {
		num, ok := parseDecimalInt64Suffix(it.Key()[len(prefix):])
		if !ok || num <= maxBlockNum {
			continue
		}
		if err := w.Delete(it.Key()); err != nil {
			it.Release()
			return deleted, err
		}
		deleted++
	}
	err := it.Error()
	it.Release()
	if err != nil {
		return deleted, err
	}
	for _, markerPrefix := range [][]byte{pbftHistoricalBlockSignPrefix(), pbftLiveBlockSignPrefix()} {
		markers := itdb.NewIterator(markerPrefix, nil)
		for markers.Next() {
			num, ok := parseDecimalInt64Suffix(markers.Key()[len(markerPrefix):])
			if !ok || num <= maxBlockNum {
				continue
			}
			if err := w.Delete(markers.Key()); err != nil {
				markers.Release()
				return deleted, err
			}
			deleted++
		}
		err := markers.Error()
		markers.Release()
		if err != nil {
			return deleted, err
		}
	}
	return deleted, nil
}

// DeleteSrSignDataAbove removes all persisted psd-SRL<epoch> rows whose
// decimal epoch strictly exceeds maxEpoch.
func DeleteSrSignDataAbove(itdb ethdb.Iteratee, w ethdb.KeyValueWriter, maxEpoch int64) (int, error) {
	if itdb == nil || w == nil {
		return 0, nil
	}
	prefix := make([]byte, len(pbftSignDataPrefix)+len("SRL"))
	copy(prefix, pbftSignDataPrefix)
	copy(prefix[len(pbftSignDataPrefix):], "SRL")
	it := itdb.NewIterator(prefix, nil)
	defer it.Release()
	deleted := 0
	for it.Next() {
		epoch, ok := parseDecimalInt64Suffix(it.Key()[len(prefix):])
		if !ok || epoch <= maxEpoch {
			continue
		}
		if err := w.Delete(it.Key()); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, it.Error()
}

func parseDecimalInt64Suffix(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	var v int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := int64(c - '0')
		if v > (1<<63-1-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	return v, true
}
