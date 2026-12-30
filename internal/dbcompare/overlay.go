package dbcompare

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"sort"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
)

const (
	asOfOverlayMetaVersion = 4

	// overlayHeaderSize stores (txNum u64, seq u64, exists u8) ahead of the raw
	// Pebble value so incremental construction always retains the earliest
	// pre-image strictly after targetTxNum regardless of source scan order.
	overlayHeaderSize = 17
	overlayAbsent     = byte(0)
	overlayPresent    = byte(1)
)

var (
	overlayMetaKey     = []byte("\x00asof-meta-v1")
	errOverlayNotFound = errors.New("dbcompare overlay: key not found")
	errOverlayReadOnly = errors.New("dbcompare overlay: store is read-only")
)

// AsOfOverlayMeta records the provenance of a materialized reverse-changeset
// overlay so repeated or resumed comparisons can reuse it without rescanning.
type AsOfOverlayMeta struct {
	Version              int    `json:"version"`
	TargetHeight         uint64 `json:"target_height"`
	TargetBlockHash      string `json:"target_block_hash"`
	TargetTxNum          uint64 `json:"target_tx_num"`
	BaseHeadHeight       uint64 `json:"base_head_height"`
	BaseHeadHash         string `json:"base_head_hash"`
	BaseHeadTxNum        uint64 `json:"base_head_tx_num"`
	CommitmentHeadSHA256 string `json:"commitment_head_sha256,omitempty"`
	ManifestSHA256       string `json:"manifest_sha256,omitempty"`
	ColdChanges          uint64 `json:"cold_changes"`
	HotChanges           uint64 `json:"hot_changes"`
	OverlayKeys          uint64 `json:"overlay_keys"`
	BuiltUnix            int64  `json:"built_unix"`
	Complete             bool   `json:"complete"`
}

// OverlayKV presents a read-only ethdb.KeyValueStore view that layers a small
// reverse-changeset Pebble overlay on top of a read-only chaindata Pebble DB.
type OverlayKV struct {
	overlay ethdb.KeyValueStore
	base    ethdb.KeyValueStore
}

var _ ethdb.KeyValueStore = (*OverlayKV)(nil)

func NewOverlayKV(overlay, base ethdb.KeyValueStore) *OverlayKV {
	return &OverlayKV{overlay: overlay, base: base}
}

func decodeOverlayEntry(raw []byte) (txNum, seq uint64, exists bool, value []byte, err error) {
	if len(raw) < overlayHeaderSize {
		return 0, 0, false, nil, fmt.Errorf("dbcompare overlay: corrupt entry len=%d", len(raw))
	}
	txNum = binary.BigEndian.Uint64(raw[0:8])
	seq = binary.BigEndian.Uint64(raw[8:16])
	switch raw[16] {
	case overlayAbsent:
		return txNum, seq, false, nil, nil
	case overlayPresent:
		return txNum, seq, true, raw[17:], nil
	default:
		return 0, 0, false, nil, fmt.Errorf("dbcompare overlay: invalid presence tag %#x", raw[16])
	}
}

func encodeOverlayEntry(txNum, seq uint64, exists bool, value []byte) []byte {
	size := overlayHeaderSize
	if exists {
		size += len(value)
	}
	buf := make([]byte, size)
	binary.BigEndian.PutUint64(buf[0:8], txNum)
	binary.BigEndian.PutUint64(buf[8:16], seq)
	if exists {
		buf[16] = overlayPresent
		copy(buf[17:], value)
	} else {
		buf[16] = overlayAbsent
	}
	return buf
}

func (o *OverlayKV) isKeyNotFound(store ethdb.KeyValueStore, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errOverlayNotFound) {
		return true
	}
	if checker, ok := store.(interface{ IsKeyNotFound(error) bool }); ok && checker.IsKeyNotFound(err) {
		return true
	}
	return false
}

func (o *OverlayKV) IsKeyNotFound(err error) bool {
	return o.isKeyNotFound(o.base, err) || o.isKeyNotFound(o.overlay, err)
}

func (o *OverlayKV) getOverlay(key []byte) (exists bool, value []byte, hit bool, err error) {
	if bytes.Equal(key, overlayMetaKey) {
		return false, nil, false, nil
	}
	raw, found, err := readOptionalKey(o.overlay, key)
	if err != nil || !found {
		return false, nil, false, err
	}
	_, _, exists, val, decErr := decodeOverlayEntry(raw)
	if decErr != nil {
		return false, nil, false, decErr
	}
	if !exists {
		return false, nil, true, nil
	}
	return true, append([]byte(nil), val...), true, nil
}

func (o *OverlayKV) Get(key []byte) ([]byte, error) {
	exists, val, hit, err := o.getOverlay(key)
	if err != nil {
		return nil, err
	}
	if hit {
		if !exists {
			return nil, errOverlayNotFound
		}
		return val, nil
	}
	return o.base.Get(key)
}

func (o *OverlayKV) Has(key []byte) (bool, error) {
	exists, _, hit, err := o.getOverlay(key)
	if err != nil {
		return false, err
	}
	if hit {
		return exists, nil
	}
	return o.base.Has(key)
}

func (o *OverlayKV) GetWithPresence(key []byte) ([]byte, bool, error) {
	exists, val, hit, err := o.getOverlay(key)
	if err != nil {
		return nil, false, err
	}
	if hit {
		return val, exists, nil
	}
	if reader, ok := o.base.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return reader.GetWithPresence(key)
	}
	val, getErr := o.base.Get(key)
	if getErr != nil {
		if o.isKeyNotFound(o.base, getErr) {
			return nil, false, nil
		}
		has, hasErr := o.base.Has(key)
		if hasErr == nil && !has {
			return nil, false, nil
		}
		return nil, false, getErr
	}
	return val, true, nil
}

func (o *OverlayKV) Put([]byte, []byte) error         { return errOverlayReadOnly }
func (o *OverlayKV) Delete([]byte) error              { return errOverlayReadOnly }
func (o *OverlayKV) DeleteRange([]byte, []byte) error { return errOverlayReadOnly }
func (o *OverlayKV) NewBatch() ethdb.Batch            { panic(errOverlayReadOnly) }
func (o *OverlayKV) NewBatchWithSize(int) ethdb.Batch { panic(errOverlayReadOnly) }
func (o *OverlayKV) Compact([]byte, []byte) error     { return nil }
func (o *OverlayKV) SyncKeyValue() error              { return nil }
func (o *OverlayKV) Close() error                     { return nil }
func (o *OverlayKV) Stat() (string, error) {
	baseStat, bErr := o.base.Stat()
	ovStat, oErr := o.overlay.Stat()
	return "overlay:\n" + ovStat + "\nbase:\n" + baseStat, errors.Join(oErr, bErr)
}

func (o *OverlayKV) NewIterator(prefix, start []byte) ethdb.Iterator {
	return &overlayIterator{
		ovIt:   o.overlay.NewIterator(prefix, start),
		baseIt: o.base.NewIterator(prefix, start),
	}
}

type overlayIterator struct {
	ovIt   ethdb.Iterator
	baseIt ethdb.Iterator
	ovOK   bool
	baseOK bool
	inited bool
	key    []byte
	val    []byte
	err    error
}

func (it *overlayIterator) advanceOverlay() {
	for {
		it.ovOK = it.ovIt.Next()
		if !it.ovOK {
			return
		}
		if bytes.Equal(it.ovIt.Key(), overlayMetaKey) {
			continue
		}
		return
	}
}

func (it *overlayIterator) advanceBase() {
	it.baseOK = it.baseIt.Next()
}

func (it *overlayIterator) Next() bool {
	if it.err != nil {
		return false
	}
	if !it.inited {
		it.inited = true
		it.advanceOverlay()
		it.advanceBase()
	}
	for it.ovOK || it.baseOK {
		var cmp int
		switch {
		case it.ovOK && it.baseOK:
			cmp = bytes.Compare(it.ovIt.Key(), it.baseIt.Key())
		case it.ovOK:
			cmp = -1
		default:
			cmp = 1
		}
		if cmp <= 0 {
			it.key = append(it.key[:0], it.ovIt.Key()...)
			_, _, exists, val, err := decodeOverlayEntry(it.ovIt.Value())
			if err != nil {
				it.err = err
				return false
			}
			if exists {
				it.val = append(it.val[:0], val...)
			}
			it.advanceOverlay()
			if cmp == 0 {
				it.advanceBase()
			}
			if !exists {
				continue
			}
			return true
		}
		it.key = append(it.key[:0], it.baseIt.Key()...)
		it.val = append(it.val[:0], it.baseIt.Value()...)
		it.advanceBase()
		return true
	}
	it.key = nil
	it.val = nil
	return false
}

func (it *overlayIterator) Error() error {
	return errors.Join(it.err, it.ovIt.Error(), it.baseIt.Error())
}

func (it *overlayIterator) Key() []byte   { return it.key }
func (it *overlayIterator) Value() []byte { return it.val }
func (it *overlayIterator) Release() {
	it.ovIt.Release()
	it.baseIt.Release()
}

// overlayDirectWriter writes authoritative reconstructed metadata into the
// overlay store at sentinel order (0, 0).
type overlayDirectWriter struct {
	batch ethdb.Batch
}

func (w overlayDirectWriter) Put(key, value []byte) error {
	return w.batch.Put(key, encodeOverlayEntry(0, 0, true, value))
}

func (w overlayDirectWriter) Delete(key []byte) error {
	return w.batch.Put(key, encodeOverlayEntry(0, 0, false, nil))
}

// AsOfOverlayConfig holds the read-only inputs needed to project a newer gtron
// database back to an exact historical block height H via reverse changesets.
type AsOfOverlayConfig struct {
	BaseChainData   ethdb.KeyValueStore
	HistoryDB       ethdb.KeyValueStore // optional separate direct-history Pebble
	SnapshotManager *snapshots.Manager  // optional cold state-snapshots
	ChainDB         *rawdb.ChainDB      // block/txinfo reader backed by chaindata + ancient
	OverlayDB       ethdb.KeyValueStore // writable Pebble for storing the overlay
	JournalDir      string              // optional <datadir>/gtron/journal for greenfield uncoldified tail
	TargetHeight    uint64
	Logf            func(format string, args ...any)
}

type overlayPendingEntry struct {
	txNum  uint64
	seq    uint64
	exists bool
	value  []byte
}

func isEarlierOrder(txA, seqA, txB, seqB uint64) bool {
	return txA < txB || (txA == txB && seqA < seqB)
}

func lookupBlockTxRange(chainData, historyDB ethdb.KeyValueStore, snapshotMgr *snapshots.Manager, journalDir string, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	var journalIdx *archivejournal.ReadOnlyStateJournalIndex
	if journalDir != "" {
		var err error
		journalIdx, err = archivejournal.OpenReadOnlyStateJournalIndex(journalDir)
		if err != nil {
			return nil, false, err
		}
	}
	return lookupBlockTxRangeWithJournal(chainData, historyDB, snapshotMgr, journalIdx, blockNum)
}

func lookupBlockTxRangeWithJournal(chainData, historyDB ethdb.KeyValueStore, snapshotMgr *snapshots.Manager, journalIdx *archivejournal.ReadOnlyStateJournalIndex, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if historyDB != nil {
		if row, ok, err := rawdb.ReadStateTxRange(historyDB, blockNum); err != nil {
			return nil, false, err
		} else if ok {
			return row, true, nil
		}
	}
	if row, ok, err := rawdb.ReadStateTxRange(chainData, blockNum); err != nil {
		return nil, false, err
	} else if ok {
		return row, true, nil
	}
	if journalIdx != nil {
		if row, ok, err := journalIdx.ReadStateTxRange(blockNum); err != nil {
			return nil, false, err
		} else if ok {
			return row, true, nil
		}
	}
	if snapshotMgr != nil {
		if row, ok, err := snapshotMgr.StateTxRangeForBlock(blockNum); err != nil {
			return nil, false, err
		} else if ok {
			return row, true, nil
		}
	}
	if blockNum == 0 {
		return &rawdb.StateTxRange{BlockNum: 0, BeginTxNum: 0, EndTxNum: 0}, true, nil
	}
	return nil, false, nil
}

// readOptionalKey distinguishes a Bloom false positive from a failed read.
// Stores without a not-found classifier must establish absence before Get.
func readOptionalKey(db ethdb.KeyValueReader, key []byte) ([]byte, bool, error) {
	classifier, classified := db.(interface{ IsKeyNotFound(error) bool })
	if !classified {
		if has, err := db.Has(key); err != nil || !has {
			return nil, false, err
		}
	}
	raw, err := db.Get(key)
	if err != nil {
		if classified && classifier.IsKeyNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read key %x: %w", key, err)
	}
	return raw, true, nil
}

func readOverlayOrder(db ethdb.KeyValueReader, key []byte) (txNum, seq uint64, found bool, err error) {
	raw, found, err := readOptionalKey(db, key)
	if err != nil || !found {
		return 0, 0, false, err
	}
	txNum, seq, _, _, err = decodeOverlayEntry(raw)
	return txNum, seq, true, err
}

func ReadAsOfOverlayMeta(overlay ethdb.KeyValueReader) (*AsOfOverlayMeta, bool, error) {
	raw, found, err := readOptionalKey(overlay, overlayMetaKey)
	if err != nil || !found {
		return nil, false, err
	}
	var meta AsOfOverlayMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, false, fmt.Errorf("decode as-of overlay metadata: %w", err)
	}
	if meta.Version <= 0 || meta.Version > asOfOverlayMetaVersion {
		return nil, false, fmt.Errorf("invalid or unsupported as-of overlay metadata version %d", meta.Version)
	}
	return &meta, true, nil
}

// BuildAsOfOverlay materializes the exact pre-image of every flat latest key
// mutated in (TargetHeight, baseHeadHeight] into OverlayDB, plus reconstructed
// derived head metadata, TAPOS ring, and current-cycle pending voter rewards.
// If OverlayDB already holds a completed overlay matching the exact target and
// base head identities, it is reused without rescanning.
func BuildAsOfOverlay(ctx context.Context, cfg AsOfOverlayConfig) (*AsOfOverlayMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	logf := cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	if cfg.BaseChainData == nil || cfg.OverlayDB == nil || cfg.ChainDB == nil {
		return nil, errors.New("as-of overlay: base chaindata, chainDB, and overlayDB are required")
	}

	baseHeadHash := rawdb.ReadHeadBlockHash(cfg.BaseChainData)
	if baseHeadHash == (tcommon.Hash{}) {
		return nil, errors.New("as-of overlay: gtron base head hash is missing")
	}
	baseHeadNumPtr := rawdb.ReadBlockNumber(cfg.ChainDB, baseHeadHash)
	if baseHeadNumPtr == nil {
		return nil, fmt.Errorf("as-of overlay: gtron base head number missing for %x", baseHeadHash)
	}
	baseHeadNum := *baseHeadNumPtr
	if cfg.TargetHeight > baseHeadNum {
		return nil, fmt.Errorf("as-of overlay: target height %d exceeds gtron base head %d", cfg.TargetHeight, baseHeadNum)
	}

	targetBlock := rawdb.ReadBlock(cfg.ChainDB, cfg.TargetHeight)
	if targetBlock == nil {
		return nil, fmt.Errorf("as-of overlay: target block %d not found in gtron chaindata/ancient", cfg.TargetHeight)
	}
	targetHash := targetBlock.Hash()
	commitHeadSHA, manifestSHA, err := computeOverlayBaseProvenance(cfg.BaseChainData, cfg.SnapshotManager)
	if err != nil {
		return nil, fmt.Errorf("as-of overlay: compute base provenance: %w", err)
	}

	existing, hasMeta, err := ReadAsOfOverlayMeta(cfg.OverlayDB)
	if err != nil {
		return nil, fmt.Errorf("as-of overlay: read metadata: %w", err)
	}
	if !hasMeta {
		it := cfg.OverlayDB.NewIterator(nil, nil)
		nonempty := it.Next()
		err := it.Error()
		it.Release()
		if err != nil {
			return nil, fmt.Errorf("as-of overlay: check empty database: %w", err)
		}
		if nonempty {
			return nil, errors.New("as-of overlay: refusing to overwrite a non-empty non-overlay database without overlay metadata")
		}
	}
	if hasMeta && existing.Complete &&
		existing.Version == asOfOverlayMetaVersion &&
		existing.TargetHeight == cfg.TargetHeight &&
		existing.TargetBlockHash == targetHash.Hex() &&
		existing.BaseHeadHeight == baseHeadNum &&
		existing.BaseHeadHash == baseHeadHash.Hex() &&
		existing.CommitmentHeadSHA256 == commitHeadSHA &&
		existing.ManifestSHA256 == manifestSHA {
		logf("reusing completed as-of overlay v%d target=%d base_head=%d keys=%d", existing.Version, existing.TargetHeight, existing.BaseHeadHeight, existing.OverlayKeys)
		return existing, nil
	}

	var journalIdx *archivejournal.ReadOnlyStateJournalIndex
	if cfg.JournalDir != "" {
		journalIdx, err = archivejournal.OpenReadOnlyStateJournalIndex(cfg.JournalDir)
		if err != nil {
			return nil, fmt.Errorf("as-of overlay: open read-only state journal %q: %w", cfg.JournalDir, err)
		}
	}

	targetRange, ok, err := lookupBlockTxRangeWithJournal(cfg.BaseChainData, cfg.HistoryDB, cfg.SnapshotManager, journalIdx, cfg.TargetHeight)
	if err != nil || !ok {
		return nil, fmt.Errorf("as-of overlay: resolve target tx range for block %d (found=%t): %w", cfg.TargetHeight, ok, err)
	}
	headRange, ok, err := lookupBlockTxRangeWithJournal(cfg.BaseChainData, cfg.HistoryDB, cfg.SnapshotManager, journalIdx, baseHeadNum)
	if err != nil || !ok {
		return nil, fmt.Errorf("as-of overlay: resolve head tx range for block %d (found=%t): %w", baseHeadNum, ok, err)
	}
	targetTxNum := targetRange.EndTxNum
	headTxNum := headRange.EndTxNum
	logf("building as-of overlay target=%d (txEnd=%d) from base_head=%d (txEnd=%d) blocks=%d",
		cfg.TargetHeight, targetTxNum, baseHeadNum, headTxNum, baseHeadNum-cfg.TargetHeight)

	// Verify continuous history coverage across (targetTxNum, headTxNum].
	var coldEndTxNum uint64
	if cfg.SnapshotManager != nil {
		if manifest := cfg.SnapshotManager.Manifest(); manifest != nil && manifest.VisibleTxEnd > 0 {
			coldEndTxNum = snapshots.ContiguousHistoryVisibleTxEnd(manifest, snapshots.SegmentDatasetStateDomainChange, max(1, targetTxNum+1))
		}
	}
	hotSource := cfg.BaseChainData
	if cfg.HistoryDB != nil {
		hotSource = cfg.HistoryDB
	}
	hotStartBlock := cfg.TargetHeight + 1
	if coldEndTxNum > targetTxNum {
		// Find first block whose EndTxNum exceeds coldEndTxNum so we only verify
		// hot coverage where cold segments stop. Still start hot scan slightly
		// earlier (at the boundary block) to prevent off-by-one gaps.
		hotStartBlock = findFirstHotBlockAfterTxNum(cfg.BaseChainData, cfg.HistoryDB, cfg.SnapshotManager, journalIdx, cfg.TargetHeight+1, baseHeadNum, coldEndTxNum)
	}
	// A restored cut can leave just a range in chaindata. Require actual
	// changes for non-empty ranges, even if the cold manifest covers the cut.
	needsChanges := make(map[uint64]struct{})
	if hotStartBlock > cfg.TargetHeight+1 {
		err := rawdb.IterateStateTxRangesByBlockRange(cfg.BaseChainData, cfg.TargetHeight+1, hotStartBlock-1, func(tr *rawdb.StateTxRange) (bool, error) {
			if tr.EndTxNum > tr.BeginTxNum {
				needsChanges[tr.BlockNum] = struct{}{}
			}
			return true, ctx.Err()
		})
		if err != nil {
			return nil, fmt.Errorf("as-of overlay: check restored tx ranges: %w", err)
		}
	}
	for blk := hotStartBlock; blk <= baseHeadNum; blk++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tr, ok, err := rawdb.ReadStateTxRange(hotSource, blk)
		if err != nil {
			return nil, fmt.Errorf("as-of overlay: check hot tx range at block %d: %w", blk, err)
		}
		if !ok && journalIdx.HasBlock(blk) {
			// Avoid decoding every journal frame twice. Check its range only
			// if the changeset scan below emits no rows for this block.
			needsChanges[blk] = struct{}{}
			continue
		}
		if !ok && cfg.SnapshotManager != nil {
			tr, ok, err = cfg.SnapshotManager.StateTxRangeForBlock(blk)
			if err != nil {
				return nil, fmt.Errorf("as-of overlay: check cold tx range at block %d: %w", blk, err)
			}
		}
		if !ok {
			return nil, fmt.Errorf("as-of overlay: history coverage gap at block %d (coldVisibleTxEnd=%d, headTxNum=%d)", blk, coldEndTxNum, headTxNum)
		}
		// Even a zero-transaction block can have block-final changes in a
		// cold segment outside the contiguous prefix.
		if tr.EndTxNum > tr.BeginTxNum || cfg.SnapshotManager != nil {
			needsChanges[blk] = struct{}{}
		}
	}

	// Opening an uninitialized state would make state.New attempt to create
	// a commitment through the read-only overlay. Reject it before reset.
	if commitHeadSHA == "" {
		return nil, fmt.Errorf("as-of overlay: missing base state commitment: %w", rawdb.ErrStateCommitmentHead)
	}

	// Keep a recognizable incomplete sentinel throughout reset and construction
	// so a failed build can be retried without trusting an unmarked database.
	incomplete, err := json.Marshal(AsOfOverlayMeta{Version: asOfOverlayMetaVersion})
	if err != nil {
		return nil, err
	}
	if err := cfg.OverlayDB.Put(overlayMetaKey, incomplete); err != nil {
		return nil, fmt.Errorf("as-of overlay: mark incomplete: %w", err)
	}
	if hasMeta {
		if err := clearOverlayDB(cfg.OverlayDB); err != nil {
			return nil, fmt.Errorf("as-of overlay: reset incomplete overlay: %w", err)
		}
	}

	const (
		flushThresholdBytes   = 128 << 20
		maxCommittedOrderSize = 2_000_000
	)
	type overlayOrder struct {
		txNum uint64
		seq   uint64
	}
	bloom := newOverlayBloom()
	committedOrder := make(map[string]overlayOrder, 65536)
	pending := make(map[string]overlayPendingEntry, 65536)
	pendingBytes := 0
	var overlayKeyCount uint64

	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		batch := cfg.OverlayDB.NewBatchWithSize(pendingBytes)
		defer batch.Close()
		for k, entry := range pending {
			keyBytes := []byte(k)
			if bloom.mayContain(keyBytes) {
				exTx, exSeq, found, err := readOverlayOrder(cfg.OverlayDB, keyBytes)
				if err != nil {
					return err
				}
				if found {
					if !isEarlierOrder(entry.txNum, entry.seq, exTx, exSeq) {
						if len(committedOrder) < maxCommittedOrderSize {
							committedOrder[k] = overlayOrder{txNum: exTx, seq: exSeq}
						}
						continue
					}
				} else {
					overlayKeyCount++
				}
			} else {
				overlayKeyCount++
			}
			if err := batch.Put(keyBytes, encodeOverlayEntry(entry.txNum, entry.seq, entry.exists, entry.value)); err != nil {
				return err
			}
			bloom.add(keyBytes)
			if _, exists := committedOrder[k]; exists || len(committedOrder) < maxCommittedOrderSize {
				committedOrder[k] = overlayOrder{txNum: entry.txNum, seq: entry.seq}
			}
		}
		if err := batch.Write(); err != nil {
			return err
		}
		clear(pending)
		pendingBytes = 0
		return nil
	}

	materializeValue := func(c *rawdb.StateDomainChange) []byte {
		if !c.PrevExists {
			return nil
		}
		switch c.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest, rawdb.StateFlatDomainKVGeneration:
			return append([]byte(nil), c.Prev...)
		case rawdb.StateFlatDomainKVLatest:
			return rawdb.EncodeStateKVLatestValue(c.Prev)
		default:
			return nil
		}
	}

	recordChange := func(c *rawdb.StateDomainChange) error {
		if c == nil || c.TxNum <= targetTxNum || c.TxNum > headTxNum {
			return nil
		}
		delete(needsChanges, c.BlockNum)
		var physKey []byte
		switch c.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest:
			physKey = rawdb.StateAccountLatestCommitmentKey(c.Owner)
		case rawdb.StateFlatDomainKVGeneration:
			physKey = rawdb.StateKVGenerationCommitmentKey(c.Owner)
		case rawdb.StateFlatDomainKVLatest:
			physKey = rawdb.StateKVLatestCommitmentKey(c.Owner, c.Generation, c.Domain, c.Key)
		default:
			return fmt.Errorf("as-of overlay: unsupported flat domain %v at txNum=%d", c.FlatDomain, c.TxNum)
		}
		kStr := string(physKey)
		if cur, ok := pending[kStr]; ok {
			if !isEarlierOrder(c.TxNum, c.Seq, cur.txNum, cur.seq) {
				return nil
			}
			physVal := materializeValue(c)
			pendingBytes -= len(cur.value)
			pending[kStr] = overlayPendingEntry{txNum: c.TxNum, seq: c.Seq, exists: c.PrevExists, value: physVal}
			pendingBytes += len(physVal)
			return nil
		}
		if ex, ok := committedOrder[kStr]; ok {
			if !isEarlierOrder(c.TxNum, c.Seq, ex.txNum, ex.seq) {
				return nil
			}
		} else if bloom.mayContain(physKey) {
			exTx, exSeq, found, err := readOverlayOrder(cfg.OverlayDB, physKey)
			if err != nil {
				return err
			}
			if found {
				if len(committedOrder) < maxCommittedOrderSize {
					committedOrder[kStr] = overlayOrder{txNum: exTx, seq: exSeq}
				}
				if !isEarlierOrder(c.TxNum, c.Seq, exTx, exSeq) {
					return nil
				}
			}
		}
		physVal := materializeValue(c)
		pending[kStr] = overlayPendingEntry{txNum: c.TxNum, seq: c.Seq, exists: c.PrevExists, value: physVal}
		pendingBytes += len(physKey) + len(physVal) + 48
		if pendingBytes >= flushThresholdBytes {
			return flushPending()
		}
		return nil
	}

	var coldChanges, hotChanges uint64
	started := time.Now()
	lastLog := started

	// 1. Scan cold state-snapshots covering (targetTxNum, min(headTxNum, coldEndTxNum)].
	if cfg.SnapshotManager != nil && coldEndTxNum > targetTxNum {
		coldTo := headTxNum
		if coldEndTxNum < coldTo {
			coldTo = coldEndTxNum
		}
		logf("scanning cold state-domain-change snapshots txRange=[%d,%d]", targetTxNum+1, coldTo)
		if err := cfg.SnapshotManager.IterateStateDomainChanges(targetTxNum+1, coldTo, func(c *rawdb.StateDomainChange) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			coldChanges++
			if err := recordChange(c); err != nil {
				return false, err
			}
			if now := time.Now(); now.Sub(lastLog) >= 5*time.Second {
				lastLog = now
				logf("as-of overlay cold scan changes=%d overlay_keys=%d elapsed=%s", coldChanges, overlayKeyCount, now.Sub(started).Truncate(time.Millisecond))
			}
			return true, nil
		}); err != nil {
			return nil, fmt.Errorf("as-of overlay: scan cold changesets: %w", err)
		}
		if err := flushPending(); err != nil {
			return nil, fmt.Errorf("as-of overlay: flush after cold scan: %w", err)
		}
	}

	// 2. Scan hot history changesets (Pebble and/or greenfield ArchiveJournal) for [hotStartBlock, baseHeadNum].
	if hotStartBlock <= baseHeadNum {
		logf("scanning hot changesets blocks=[%d,%d]", hotStartBlock, baseHeadNum)
		if err := rawdb.IterateStateDomainChangesByBlockRangeContext(ctx, hotSource, hotStartBlock, baseHeadNum, func(c *rawdb.StateDomainChange) (bool, error) {
			hotChanges++
			if err := recordChange(c); err != nil {
				return false, err
			}
			if now := time.Now(); now.Sub(lastLog) >= 5*time.Second {
				lastLog = now
				logf("as-of overlay hot scan block=%d/%d changes=%d overlay_keys=%d elapsed=%s", c.BlockNum, baseHeadNum, hotChanges, overlayKeyCount, now.Sub(started).Truncate(time.Millisecond))
			}
			return true, nil
		}); err != nil {
			return nil, fmt.Errorf("as-of overlay: scan hot changesets: %w", err)
		}
		if journalIdx != nil {
			if err := journalIdx.IterateStateDomainChanges(ctx, hotStartBlock, baseHeadNum, func(c *rawdb.StateDomainChange) (bool, error) {
				hotChanges++
				if err := recordChange(c); err != nil {
					return false, err
				}
				if now := time.Now(); now.Sub(lastLog) >= 5*time.Second {
					lastLog = now
					logf("as-of overlay journal scan block=%d/%d changes=%d overlay_keys=%d elapsed=%s", c.BlockNum, baseHeadNum, hotChanges, overlayKeyCount, now.Sub(started).Truncate(time.Millisecond))
				}
				return true, nil
			}); err != nil {
				return nil, fmt.Errorf("as-of overlay: scan archive journal changesets: %w", err)
			}
		}
		if err := flushPending(); err != nil {
			return nil, fmt.Errorf("as-of overlay: flush after hot scan: %w", err)
		}
	}
	// A windowed restore can have cold rows outside the contiguous prefix.
	// Probe only unresolved blocks and never infer coverage from metadata alone.
	for blk := range needsChanges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tr, found, err := lookupBlockTxRangeWithJournal(cfg.BaseChainData, cfg.HistoryDB, cfg.SnapshotManager, journalIdx, blk)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("as-of overlay: history coverage gap at block %d", blk)
		}
		if blk < hotStartBlock {
			visit := func(c *rawdb.StateDomainChange) (bool, error) {
				hotChanges++
				return true, recordChange(c)
			}
			if err := rawdb.IterateStateDomainChangesContext(ctx, hotSource, blk, visit); err != nil {
				return nil, err
			}
			if err := journalIdx.IterateStateDomainChanges(ctx, blk, blk, visit); err != nil {
				return nil, err
			}
		} else if cfg.SnapshotManager != nil {
			err := cfg.SnapshotManager.IterateStateDomainChanges(tr.BeginTxNum, tr.EndTxNum, func(c *rawdb.StateDomainChange) (bool, error) {
				if c.BlockNum != blk {
					return true, nil
				}
				coldChanges++
				return true, recordChange(c)
			})
			if err != nil {
				return nil, fmt.Errorf("as-of overlay: cold changes at block %d: %w", blk, err)
			}
		}
		if _, missing := needsChanges[blk]; missing && tr.EndTxNum > tr.BeginTxNum {
			return nil, fmt.Errorf("as-of overlay: history coverage gap at block %d: no changesets for tx range [%d,%d]", blk, tr.BeginTxNum, tr.EndTxNum)
		}
	}
	if err := flushPending(); err != nil {
		return nil, fmt.Errorf("as-of overlay: flush boundary changes: %w", err)
	}
	bloom = nil
	committedOrder = nil
	pending = nil

	// 3. Reconstruct derived head metadata, solidified height, TAPOS ring, and
	// current-cycle pending voter rewards at TargetHeight using the reverted view.
	revertedView := NewOverlayKV(cfg.OverlayDB, cfg.BaseChainData)
	revertedState, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(revertedView)))
	if err != nil {
		return nil, fmt.Errorf("as-of overlay: open reverted state: %w", err)
	}
	dp, err := state.LoadDynamicPropertiesStrict(revertedView, revertedState)
	if err != nil {
		return nil, fmt.Errorf("as-of overlay: load reverted properties: %w", err)
	}
	dp.SetLatestBlockHeaderNumber(int64(cfg.TargetHeight))
	dp.SetLatestBlockHeaderTimestamp(targetBlock.Timestamp())
	dp.SetLatestBlockHeaderHash(targetHash)
	dp.SetLatestSolidifiedBlockNum(solidifiedBlockAtTargetHeight(revertedState, dp, cfg.BaseChainData, cfg.ChainDB, cfg.TargetHeight))

	metaBatch := cfg.OverlayDB.NewBatch()
	w := overlayDirectWriter{batch: metaBatch}
	rawdb.WriteHeadBlockHash(w, targetHash)
	dp.Flush(w)
	if cfg.TargetHeight < baseHeadNum {
		// This flat maintenance record has no historical before-images. An
		// empty list explicitly masks the base head's previous witness set.
		if err := rawdb.WritePreviousShuffledWitnesses(w, nil); err != nil {
			metaBatch.Close()
			return nil, fmt.Errorf("as-of overlay: mask previous shuffled witnesses: %w", err)
		}
	}

	// Rebuild the 65,536-slot TAPOS ring ending at TargetHeight.
	var taposStart uint64
	if cfg.TargetHeight >= 65535 {
		taposStart = cfg.TargetHeight - 65535
	}
	logf("rebuilding TAPOS ring blocks=[%d,%d]", taposStart, cfg.TargetHeight)
	for n := taposStart; n <= cfg.TargetHeight; n++ {
		h, ok := rawdb.ReadBlockHash(cfg.ChainDB, n)
		if !ok || h == (tcommon.Hash{}) {
			b := rawdb.ReadBlock(cfg.ChainDB, n)
			if b == nil {
				metaBatch.Close()
				return nil, fmt.Errorf("as-of overlay: block %d missing while rebuilding TAPOS", n)
			}
			h = b.Hash()
		}
		if err := rawdb.WriteTaposRef(w, n, h); err != nil {
			metaBatch.Close()
			return nil, err
		}
	}
	if cfg.TargetHeight < 65535 {
		// Remove slots written only after TargetHeight on short chains.
		limit := baseHeadNum
		if limit > 65535 {
			limit = 65535
		}
		for n := cfg.TargetHeight + 1; n <= limit; n++ {
			if err := w.Delete(rawdb.TaposRefStorageKey(n)); err != nil {
				metaBatch.Close()
				return nil, err
			}
		}
	}

	// Reconstruct non-rooted current-cycle pending voter rewards at TargetHeight.
	if err := reconstructCycleRewardPendingAtHeight(w, cfg.ChainDB, revertedState, dp, targetBlock, logf); err != nil {
		metaBatch.Close()
		return nil, fmt.Errorf("as-of overlay: reconstruct pending cycle rewards: %w", err)
	}

	// Reconstruct TIP-2935 BlockHashHistory slots that were mutated before tx 0
	// in non-empty blocks (whose journal entries are skipped by per-tx flushing).
	if err := reconstructHistoryBlockHashAtHeight(w, revertedView, cfg.ChainDB, dp, cfg.TargetHeight, logf); err != nil {
		metaBatch.Close()
		return nil, fmt.Errorf("as-of overlay: reconstruct TIP-2935 history block hashes: %w", err)
	}

	if err := revertedState.Error(); err != nil {
		metaBatch.Close()
		return nil, fmt.Errorf("as-of overlay: read reverted state: %w", err)
	}
	if err := metaBatch.Write(); err != nil {
		metaBatch.Close()
		return nil, fmt.Errorf("as-of overlay: write derived metadata: %w", err)
	}
	metaBatch.Close()

	meta := &AsOfOverlayMeta{
		Version:              asOfOverlayMetaVersion,
		TargetHeight:         cfg.TargetHeight,
		TargetBlockHash:      targetHash.Hex(),
		TargetTxNum:          targetTxNum,
		BaseHeadHeight:       baseHeadNum,
		BaseHeadHash:         baseHeadHash.Hex(),
		BaseHeadTxNum:        headTxNum,
		CommitmentHeadSHA256: commitHeadSHA,
		ManifestSHA256:       manifestSHA,
		ColdChanges:          coldChanges,
		HotChanges:           hotChanges,
		OverlayKeys:          overlayKeyCount,
		BuiltUnix:            time.Now().Unix(),
		Complete:             true,
	}
	rawMeta, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if err := cfg.OverlayDB.Put(overlayMetaKey, rawMeta); err != nil {
		return nil, fmt.Errorf("as-of overlay: write meta sentinel: %w", err)
	}
	if err := cfg.OverlayDB.SyncKeyValue(); err != nil {
		return nil, fmt.Errorf("as-of overlay: sync overlay: %w", err)
	}
	logf("as-of overlay complete target=%d cold_changes=%d hot_changes=%d overlay_keys=%d elapsed=%s",
		cfg.TargetHeight, coldChanges, hotChanges, overlayKeyCount, time.Since(started).Truncate(time.Millisecond))
	return meta, nil
}

func clearOverlayDB(db ethdb.KeyValueStore) error {
	// Keep the destructive primitive safe even if called outside the builder.
	meta, found, err := ReadAsOfOverlayMeta(db)
	if err != nil {
		return err
	}
	if !found || meta.Complete {
		return errors.New("refusing to clear a database without an incomplete overlay marker")
	}
	it := db.NewIterator(nil, nil)
	defer it.Release()
	batch := db.NewBatch()
	defer batch.Close()
	for it.Next() {
		if bytes.Equal(it.Key(), overlayMetaKey) {
			continue
		}
		if err := batch.Delete(append([]byte(nil), it.Key()...)); err != nil {
			return err
		}
		if batch.ValueSize() >= 16<<20 {
			if err := batch.Write(); err != nil {
				return err
			}
			batch.Reset()
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	if batch.ValueSize() > 0 {
		return batch.Write()
	}
	return nil
}

func findFirstHotBlockAfterTxNum(chainData, historyDB ethdb.KeyValueStore, snapshotMgr *snapshots.Manager, journalIdx *archivejournal.ReadOnlyStateJournalIndex, lo, hi, coldEndTxNum uint64) uint64 {
	// Binary search for the smallest block in [lo, hi] whose EndTxNum > coldEndTxNum.
	left, right := lo, hi+1
	for left < right {
		mid := left + (right-left)/2
		r, ok, err := lookupBlockTxRangeWithJournal(chainData, historyDB, snapshotMgr, journalIdx, mid)
		if err != nil || !ok {
			// Conservative: start hot scan at lo if txRange lookup is unavailable.
			return lo
		}
		if r.EndTxNum > coldEndTxNum {
			right = mid
		} else {
			left = mid + 1
		}
	}
	return left
}

func computeOverlayBaseProvenance(base ethdb.KeyValueReader, snapMgr *snapshots.Manager) (commitSHA, manifestSHA string, err error) {
	if base != nil {
		head, present, readErr := rawdb.ReadStateCommitmentHead(base)
		if readErr != nil {
			return "", "", readErr
		}
		if present {
			enc, encErr := rawdb.EncodeStateCommitmentHead(head)
			if encErr != nil {
				return "", "", encErr
			}
			sum := sha256.Sum256(enc)
			commitSHA = hex.EncodeToString(sum[:])
		}
	}
	if snapMgr != nil {
		if manifest := snapMgr.Manifest(); manifest != nil {
			raw, mErr := json.Marshal(manifest)
			if mErr != nil {
				return "", "", mErr
			}
			sum := sha256.Sum256(raw)
			manifestSHA = hex.EncodeToString(sum[:])
		}
	}
	return commitSHA, manifestSHA, nil
}

func solidifiedBlockFromState(sdb *state.StateDB) int64 {
	active := sdb.ReadActiveWitnesses()
	if len(active) == 0 {
		return 0
	}
	nums := make([]int64, 0, len(active))
	for _, addr := range active {
		nums = append(nums, sdb.ReadWitnessLatestBlock(addr))
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	pos := int(float64(len(nums)) * 0.3)
	if pos >= len(nums) {
		pos = len(nums) - 1
	}
	return nums[pos]
}

func solidifiedBlockAtTargetHeight(
	sdb *state.StateDB,
	dp *state.DynamicProperties,
	baseChainData ethdb.KeyValueReader,
	chainDB *rawdb.ChainDB,
	height uint64,
) int64 {
	cur := solidifiedBlockFromState(sdb)
	if chainDB == nil || dp == nil || height == 0 {
		return cur
	}
	interval := dp.MaintenanceTimeInterval()
	nextMaint := dp.NextMaintenanceTime()
	if interval <= 0 || nextMaint <= interval {
		return cur
	}
	prevBoundaryTime := nextMaint - interval
	const maxMaintWalk = 2048
	maintNum := uint64(0)
	for steps := 0; steps < maxMaintWalk && height > uint64(steps); steps++ {
		num := height - uint64(steps)
		blk := rawdb.ReadBlock(chainDB, num)
		if blk == nil {
			break
		}
		if blk.Timestamp() < prevBoundaryTime {
			maintNum = num + 1
			break
		}
	}
	if maintNum <= 1 || maintNum > height {
		return cur
	}
	prevSet := make(map[tcommon.Address]int64, 27)
	if baseChainData != nil {
		if rawNext, ok, err := rawdb.ReadDynamicPropertyStrict(baseChainData, "next_maintenance_time"); err == nil && ok && len(rawNext) == 8 && int64(binary.BigEndian.Uint64(rawNext)) == nextMaint {
			for _, addr := range rawdb.ReadPreviousShuffledWitnesses(baseChainData) {
				prevSet[addr] = 0
			}
		}
	}
	haveExactSet := len(prevSet) > 0
	remaining := len(prevSet)
	const maxPreMaintWalk = 1024
	for steps := uint64(0); steps < maxPreMaintWalk && maintNum-1 >= steps+1; steps++ {
		if haveExactSet && remaining == 0 {
			break
		}
		num := (maintNum - 1) - steps
		blk := rawdb.ReadBlock(chainDB, num)
		if blk == nil {
			break
		}
		if blk.Timestamp() < prevBoundaryTime-interval {
			break
		}
		w := blk.WitnessAddress()
		if haveExactSet {
			if prev, wanted := prevSet[w]; wanted && prev == 0 {
				prevSet[w] = int64(num)
				remaining--
			}
		} else if _, seen := prevSet[w]; !seen {
			prevSet[w] = int64(num)
		}
	}
	if len(prevSet) == 0 {
		return cur
	}
	nums := make([]int64, 0, len(prevSet))
	for _, n := range prevSet {
		nums = append(nums, n)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	pos := int(float64(len(nums)) * 0.3)
	if pos >= len(nums) {
		pos = len(nums) - 1
	}
	if nums[pos] > cur {
		return nums[pos]
	}
	return cur
}

// reconstructCycleRewardPendingAtHeight rebuilds the non-rooted current-cycle
// voter reward accumulator at targetBlock by summing voter rewards from the
// block immediately following the last maintenance boundary up to targetBlock.
func reconstructCycleRewardPendingAtHeight(
	w ethdb.KeyValueWriter,
	chainDB *rawdb.ChainDB,
	sdb *state.StateDB,
	dp *state.DynamicProperties,
	targetBlock *types.Block,
	logf func(string, ...any),
) error {
	if !dp.ChangeDelegation() || dp.StateFlag() == 1 || targetBlock.Number() == 0 {
		return rawdb.DeleteCycleRewardPending(w)
	}
	cycle := dp.CurrentCycleNumber()
	interval := dp.MaintenanceTimeInterval()
	nextMaint := dp.NextMaintenanceTime()
	if interval <= 0 || nextMaint <= interval {
		return rawdb.DeleteCycleRewardPending(w)
	}
	prevBoundary := nextMaint - interval

	// Find the maintenance boundary block M <= targetBlock where the current
	// cycle started: M is the earliest block in this cycle whose timestamp >=
	// prevBoundary (its predecessor had timestamp < prevBoundary).
	//
	// In java-tron (Manager.processBlock: if (block.getNum() != 1)), block #1
	// only initializes next_maintenance_time to the grid and skips doMaintenance,
	// so cycle 0 is never flushed at block #1 and accumulates rewards across all
	// blocks [1, targetBlock] (maintBlock = 0). Any real doMaintenance (block >= 2)
	// with change_delegation active increments current_cycle_number to >= 1.
	var maintBlock uint64
	foundMaint := false
	const maxCycleLookback = 20000
	if cycle == 0 {
		maintBlock = 0
		foundMaint = true
	} else {
		minSearch := uint64(0)
		if targetBlock.Number() > maxCycleLookback {
			minSearch = targetBlock.Number() - maxCycleLookback
		}
		for n := targetBlock.Number(); n > minSearch; n-- {
			b := rawdb.ReadBlock(chainDB, n)
			if b == nil {
				return fmt.Errorf("block %d missing while locating maintenance boundary", n)
			}
			if b.Timestamp() < prevBoundary {
				// Block n (n >= 1) is the last block BEFORE prevBoundary, so n+1
				// (M >= 2) was the maintenance boundary block that flushed cycle-1.
				maintBlock = n + 1
				foundMaint = true
				break
			}
		}
	}
	if !foundMaint {
		return fmt.Errorf("maintenance boundary before block %d (prevBoundary=%d) not found within %d blocks", targetBlock.Number(), prevBoundary, maxCycleLookback)
	}
	if maintBlock >= targetBlock.Number() {
		return rawdb.DeleteCycleRewardPending(w)
	}

	// Build standby pay set once — witness vote counts and cycle brokerage are
	// constant throughout (maintBlock, targetBlock].
	type standbyEntry struct {
		addr      tcommon.Address
		votes     int64
		brokerage int
	}
	addrs := sdb.ReadWitnessIndex()
	votes := make([]dpos.WitnessVote, 0, len(addrs))
	for _, a := range addrs {
		if witness := sdb.GetWitness(a); witness != nil {
			votes = append(votes, dpos.WitnessVote{Address: a, Votes: witness.VoteCount()})
		}
	}
	sorted := dpos.SortWitnessesByVotesWithOptimization(votes, dp.ConsensusLogicOptimization())
	if len(sorted) > 127 {
		sorted = sorted[:127]
	}
	standby := make([]standbyEntry, 0, len(sorted))
	var voteSum int64
	for _, v := range sorted {
		if v.Votes < 1 {
			continue
		}
		voteSum += v.Votes
		standby = append(standby, standbyEntry{
			addr:      v.Address,
			votes:     v.Votes,
			brokerage: sdb.ReadCycleBrokerage(cycle, v.Address.Bytes()),
		})
	}

	rewards := make(map[tcommon.Address]int64, 160)
	addVoterShare := func(addr tcommon.Address, brokerage int, amount int64) {
		if amount <= 0 {
			return
		}
		brokerageAmount := tcommon.JavaDoubleToInt64((float64(brokerage) / 100.0) * float64(amount))
		if voterAmount := amount - brokerageAmount; voterAmount > 0 {
			rewards[addr] += voterAmount
		}
	}

	blockPay := dp.WitnessPayPerBlock()
	standbyPay := dp.Witness127PayPerBlock()
	feePoolEnabled := dp.AllowTransactionFeePool()
	brokerageCache := make(map[tcommon.Address]int, 64)
	getBrokerage := func(addr tcommon.Address) int {
		if b, ok := brokerageCache[addr]; ok {
			return b
		}
		b := sdb.ReadCycleBrokerage(cycle, addr.Bytes())
		brokerageCache[addr] = b
		return b
	}

	logf("reconstructing pending cycle rewards cycle=%d blocks=(%d,%d]", cycle, maintBlock, targetBlock.Number())
	for n := maintBlock + 1; n <= targetBlock.Number(); n++ {
		b := rawdb.ReadBlock(chainDB, n)
		if b == nil {
			return fmt.Errorf("block %d missing while reconstructing pending cycle rewards", n)
		}
		producer := b.WitnessAddress()
		if producer != (tcommon.Address{}) {
			addVoterShare(producer, getBrokerage(producer), blockPay)
		}
		if standbyPay > 0 && voteSum >= 1 {
			eachVotePay := float64(standbyPay) / float64(voteSum)
			for _, st := range standby {
				pay := tcommon.JavaDoubleToInt64(float64(st.votes) * eachVotePay)
				addVoterShare(st.addr, st.brokerage, pay)
			}
		}
		if feePoolEnabled && len(b.Transactions()) > 0 {
			infos := rawdb.ReadTransactionInfosByBlock(chainDB, n)
			if len(infos) != len(b.Transactions()) {
				return fmt.Errorf("block %d tx infos=%d != transactions=%d", n, len(infos), len(b.Transactions()))
			}
			var packingFee int64
			for _, info := range infos {
				if info != nil {
					packingFee += info.GetPackingFee()
				}
			}
			if producer != (tcommon.Address{}) && packingFee > 0 {
				addVoterShare(producer, getBrokerage(producer), packingFee)
			}
		}
	}
	if len(rewards) == 0 {
		return rawdb.DeleteCycleRewardPending(w)
	}
	return rawdb.WriteCycleRewardPending(w, cycle, rewards)
}

const tip2935ServeWindow = uint64(8191)

var tip2935HistoryStorageAddress = func() tcommon.Address {
	b, err := hex.DecodeString("410000f90827f1c53a10cb7a02335b175320002935")
	if err != nil {
		panic(err)
	}
	return tcommon.BytesToAddress(b)
}()

// reconstructHistoryBlockHashAtHeight deterministically reverts TIP-2935
// BlockHashHistory storage slots whose stored block hash still reflects a
// height strictly greater than targetHeight. core/state_processor.go writes
// writeHistoryBlockHash before tx 0's domainChangeMark, so non-empty blocks
// omit these ring-buffer writes from StateDomainChange history.
func reconstructHistoryBlockHashAtHeight(
	w ethdb.KeyValueWriter,
	revertedView ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	dp *state.DynamicProperties,
	targetHeight uint64,
	logf func(string, ...any),
) error {
	if dp == nil || !dp.BlockHashHistoryInstalled() || targetHeight == 0 {
		return nil
	}
	gen, genOK, err := state.ReadKVGenerationLatest(revertedView, tip2935HistoryStorageAddress)
	if err != nil {
		return err
	}
	if !genOK {
		gen = 0
	}
	optimized := dp.AllowOptimizeTvmStorage() || dp.AllowOptimizeTvmStorageKey()
	var updated int
	for slot := uint64(0); slot < tip2935ServeWindow; slot++ {
		if targetHeight-1 < slot {
			continue
		}
		var slotWord tcommon.Hash
		binary.BigEndian.PutUint64(slotWord[24:], slot)
		optKey := state.OptimizedStorageRowKey(tip2935HistoryStorageAddress, slotWord, nil)
		legKey := state.LegacyStorageRowKey(tip2935HistoryStorageAddress, slotWord, nil)

		curOpt, okOpt, err := rawdb.ReadStateKVLatest(revertedView, tip2935HistoryStorageAddress, gen, kvdomains.ContractStorage, optKey)
		if err != nil {
			return err
		}
		curLeg, okLeg, err := rawdb.ReadStateKVLatest(revertedView, tip2935HistoryStorageAddress, gen, kvdomains.ContractStorage, legKey[:])
		if err != nil {
			return err
		}
		staleOpt := okOpt && len(curOpt) >= 8 && binary.BigEndian.Uint64(curOpt[:8]) > targetHeight
		staleLeg := okLeg && len(curLeg) >= 8 && binary.BigEndian.Uint64(curLeg[:8]) > targetHeight
		if !staleOpt && !staleLeg {
			continue
		}

		parentNum := targetHeight - 1 - ((targetHeight - 1 - slot) % tip2935ServeWindow)
		parentHash, ok := rawdb.ReadBlockHash(chainDB, parentNum)
		if !ok || parentHash == (tcommon.Hash{}) {
			b := rawdb.ReadBlock(chainDB, parentNum)
			if b == nil {
				return fmt.Errorf("block %d missing while reconstructing TIP-2935 slot %d", parentNum, slot)
			}
			parentHash = b.Hash()
		}
		optPhys := rawdb.StateKVLatestCommitmentKey(tip2935HistoryStorageAddress, gen, kvdomains.ContractStorage, optKey)
		legPhys := rawdb.StateKVLatestCommitmentKey(tip2935HistoryStorageAddress, gen, kvdomains.ContractStorage, legKey[:])
		if optimized {
			if err := w.Put(optPhys, rawdb.EncodeStateKVLatestValue(parentHash[:])); err != nil {
				return err
			}
			if okLeg {
				if err := w.Delete(legPhys); err != nil {
					return err
				}
			}
		} else {
			if err := w.Put(legPhys, rawdb.EncodeStateKVLatestValue(parentHash[:])); err != nil {
				return err
			}
			if okOpt {
				if err := w.Delete(optPhys); err != nil {
					return err
				}
			}
		}
		updated++
	}
	if updated > 0 {
		logf("reconstructed TIP-2935 BlockHashHistory slots=%d target=%d optimized=%t", updated, targetHeight, optimized)
	}
	return nil
}

// overlayBloom is a 64 MiB zero-allocation Bloom filter (536,870,912 bits, 4
// probes) that eliminates redundant Pebble point lookups during reverse
// changeset materialization. False positives fall back to exact OverlayDB.Get.
type overlayBloom struct {
	bits  []uint64
	seed1 maphash.Seed
	seed2 maphash.Seed
}

const overlayBloomMask = (uint64(1) << 29) - 1

func newOverlayBloom() *overlayBloom {
	return &overlayBloom{
		bits:  make([]uint64, 1<<23),
		seed1: maphash.MakeSeed(),
		seed2: maphash.MakeSeed(),
	}
}

func (b *overlayBloom) hashes(key []byte) (uint64, uint64) {
	return maphash.Bytes(b.seed1, key), maphash.Bytes(b.seed2, key) | 1
}

func (b *overlayBloom) add(key []byte) {
	h1, h2 := b.hashes(key)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & overlayBloomMask
		b.bits[bit>>6] |= 1 << (bit & 63)
	}
}

func (b *overlayBloom) mayContain(key []byte) bool {
	h1, h2 := b.hashes(key)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & overlayBloomMask
		if b.bits[bit>>6]&(1<<(bit&63)) == 0 {
			return false
		}
	}
	return true
}
