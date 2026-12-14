package freezer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
)

// expiryDeleteBatchBytes bounds each Pebble delete batch during rolling block
// expiry so background cleanup avoids multi-ten-MiB L0 write bursts while
// syncing.
var (
	directV2HashSliceAllocCount      atomic.Uint64
	expiryCleanupHashChunkFlushCount atomic.Uint64
	expiryCleanupMaxHashSliceCap     atomic.Uint64
)

const (
	expiryDeleteBatchBytes           = 2 << 20
	expiryCleanupHashChunkBlocks     = 4096
	defaultExpiryTxHashSpoolMemBytes = 4 << 20 // 4 MiB (~131k tx hashes) before spilling to temp file
	expiryTxHashSpoolChunkBytes      = 256 << 10
	expiryTxHashSpoolPrefix          = ".gtron-expiry-txspool-"
	expiryTxHashSpoolSuffix          = ".tmp"
)

var (
	expiryTxHashSpoolMemBytes       = defaultExpiryTxHashSpoolMemBytes
	expiryTxHashSpoolCRC            = crc32.MakeTable(crc32.Castagnoli)
	expiryTxHashSpoolCreateTemp     = os.CreateTemp
	errExpiryTxHashSpoolUnavailable = errors.New("freezer: expiry tx-hash spool unavailable")
)

// expiryTxHashSpool retains validated 32-byte transaction hashes collected
// during pass 1 of expireDirectHotSegment so pass 2 can delete tx-*/ti-*
// without re-reading every hot block body and re-hashing every transaction.
// Memory is strictly capped at memLimit; larger segments spill to CRC32C-
// checksummed sequential chunks in a temporary file removed on close.
// Any spool I/O failure degrades gracefully to the hot-body fallback path.
type expiryTxHashSpool struct {
	dir      string
	memLimit int
	mem      []byte
	file     *os.File
	path     string
	rows     uint64
	spilled  bool
	failed   bool
}

func newExpiryTxHashSpool(dir string, memLimit int) *expiryTxHashSpool {
	if memLimit <= 0 {
		memLimit = expiryTxHashSpoolMemBytes
	}
	memLimit = (memLimit / tcommon.HashLength) * tcommon.HashLength
	if memLimit < tcommon.HashLength {
		memLimit = tcommon.HashLength
	}
	return &expiryTxHashSpool{
		dir:      dir,
		memLimit: memLimit,
	}
}

func (s *expiryTxHashSpool) appendHashes(hashes []tcommon.Hash) {
	if s == nil || s.failed || len(hashes) == 0 {
		return
	}
	for _, h := range hashes {
		if !s.spilled {
			if len(s.mem)+tcommon.HashLength > s.memLimit {
				file, err := expiryTxHashSpoolCreateTemp(s.dir, expiryTxHashSpoolPrefix+"*"+expiryTxHashSpoolSuffix)
				if err != nil {
					s.fail()
					return
				}
				s.file = file
				s.path = file.Name()
				s.spilled = true
				if err := s.flushChunks(); err != nil {
					s.fail()
					return
				}
				chunkCap := min(s.memLimit, expiryTxHashSpoolChunkBytes)
				chunkCap = max((chunkCap/tcommon.HashLength)*tcommon.HashLength, tcommon.HashLength)
				s.mem = make([]byte, 0, chunkCap)
			} else if len(s.mem)+tcommon.HashLength > cap(s.mem) {
				nextCap := cap(s.mem) * 2
				if nextCap < 4096 {
					nextCap = 4096
				}
				if nextCap > s.memLimit {
					nextCap = s.memLimit
				}
				nextCap = (nextCap / tcommon.HashLength) * tcommon.HashLength
				if nextCap < len(s.mem)+tcommon.HashLength {
					nextCap = s.memLimit
				}
				buf := make([]byte, len(s.mem), nextCap)
				copy(buf, s.mem)
				s.mem = buf
			}
		} else if len(s.mem)+tcommon.HashLength > cap(s.mem) {
			if err := s.flushChunks(); err != nil {
				s.fail()
				return
			}
		}
		s.mem = append(s.mem, h[:]...)
		s.rows++
	}
}

func (s *expiryTxHashSpool) flushChunks() error {
	for offset := 0; offset < len(s.mem); {
		end := min(len(s.mem), offset+expiryTxHashSpoolChunkBytes)
		chunk := s.mem[offset:end]
		var header [8]byte
		binary.BigEndian.PutUint32(header[:4], uint32(len(chunk)))
		binary.BigEndian.PutUint32(header[4:], crc32.Checksum(chunk, expiryTxHashSpoolCRC))
		if _, err := s.file.Write(header[:]); err != nil {
			return err
		}
		if _, err := s.file.Write(chunk); err != nil {
			return err
		}
		offset = end
	}
	s.mem = s.mem[:0]
	return nil
}

func (s *expiryTxHashSpool) finishWrite() error {
	if s == nil || s.failed {
		return errExpiryTxHashSpoolUnavailable
	}
	if s.spilled {
		if len(s.mem) > 0 {
			if err := s.flushChunks(); err != nil {
				s.fail()
				return err
			}
		}
		if _, err := s.file.Seek(0, io.SeekStart); err != nil {
			s.fail()
			return err
		}
	}
	return nil
}

func (s *expiryTxHashSpool) forEach(fn func(hash []byte) error) (spoolErr error, callbackErr error) {
	if s == nil || s.failed {
		return errExpiryTxHashSpoolUnavailable, nil
	}
	var seen uint64
	visit := func(data []byte) (error, error) {
		if uint64(len(data)/tcommon.HashLength) > s.rows-seen {
			return errors.New("freezer: expiry tx-hash spool excessive rows"), nil
		}
		for len(data) > 0 {
			if err := fn(data[:tcommon.HashLength]); err != nil {
				return nil, err
			}
			data = data[tcommon.HashLength:]
			seen++
		}
		return nil, nil
	}
	if !s.spilled {
		if sErr, cErr := visit(s.mem); sErr != nil || cErr != nil {
			return sErr, cErr
		}
	} else {
		if _, err := s.file.Seek(0, io.SeekStart); err != nil {
			return err, nil
		}
		readBuf := s.mem[:0]
		if cap(readBuf) < expiryTxHashSpoolChunkBytes {
			readBuf = make([]byte, 0, expiryTxHashSpoolChunkBytes)
		}
		for {
			var header [8]byte
			if _, err := io.ReadFull(s.file, header[:]); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				return err, nil
			}
			size := int(binary.BigEndian.Uint32(header[:4]))
			if size == 0 || size%tcommon.HashLength != 0 || size > cap(readBuf) {
				return errors.New("freezer: expiry tx-hash spool invalid chunk size"), nil
			}
			chunk := readBuf[:size]
			if _, err := io.ReadFull(s.file, chunk); err != nil {
				return err, nil
			}
			if crc32.Checksum(chunk, expiryTxHashSpoolCRC) != binary.BigEndian.Uint32(header[4:]) {
				return errors.New("freezer: expiry tx-hash spool checksum mismatch"), nil
			}
			if sErr, cErr := visit(chunk); sErr != nil || cErr != nil {
				return sErr, cErr
			}
		}
	}
	if seen != s.rows {
		return fmt.Errorf("freezer: expiry tx-hash spool read %d rows, want %d", seen, s.rows), nil
	}
	return nil, nil
}

func (s *expiryTxHashSpool) fail() {
	if s == nil {
		return
	}
	s.failed = true
	s.close()
}

func (s *expiryTxHashSpool) close() {
	if s == nil {
		return
	}
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	if s.path != "" {
		_ = os.Remove(s.path)
		s.path = ""
	}
	s.mem = nil
}

// cleanupOrphanExpiryTxSpools removes any leftover direct-expiry spool temp
// files from a prior killed process inside dir. Because Runner executes direct
// expiry passes serially, no live spool exists at the start of a pass.
func cleanupOrphanExpiryTxSpools(dir string) {
	if dir == "" {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, expiryTxHashSpoolPrefix) && strings.HasSuffix(name, expiryTxHashSpoolSuffix) {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
}

// BlockExpiryStore is the optional ancient-store surface used by Erigon-aligned
// full and minimal modes to permanently discard historical blocks, receipts,
// and transaction indexes outside the rolling retention window without building
// cold chain snapshots.
type BlockExpiryStore interface {
	Tail() (uint64, error)
	V2Tail() uint64
	ExpirableV2Tail(targetTail uint64) uint64
	ExpireV2Tail(targetTail uint64) (oldTail, newTail uint64, removedSegments int, err error)
	AdvanceExpiredV2Range(from, to uint64) error
	TruncateTail(items uint64) (uint64, error)
	PruneTailFiles() (uint64, error)
}

func (r *Runner) blockExpiryEnabled() bool {
	return r != nil && r.cfg.BlockExpiryWindow > 0
}

func (r *Runner) blockExpiryFloor() uint64 {
	floor, _ := r.resolveBlockExpiryFloor()
	return floor
}

func (r *Runner) resolveBlockExpiryFloor() (uint64, error) {
	var floor uint64
	if r == nil {
		return 0, nil
	}
	if r.freezer != nil {
		gotExactTail := false
		if tailer, ok := r.freezer.(rawdb.AncientTailReader); ok {
			tail, err := tailer.Tail()
			if err != nil {
				return floor, fmt.Errorf("freezer: read ancient tail for expiry floor: %w", err)
			}
			gotExactTail = true
			if tail > floor {
				floor = tail
			}
		}
		if v2Tailer, ok := r.freezer.(interface{ V2Tail() uint64 }); ok {
			if tail := v2Tailer.V2Tail(); tail > floor {
				floor = tail
			}
		}
		if !gotExactTail {
			count, err := r.freezer.AncientCount(rawdbAncientBlocks)
			if err != nil {
				return floor, fmt.Errorf("freezer: read ancient block count for expiry floor: %w", err)
			}
			if count > floor {
				probeNum := floor
				hasAtFloor, err := r.freezer.HasAncient(rawdbAncientBlocks, probeNum)
				if err != nil {
					return floor, fmt.Errorf("freezer: probe ancient block %d for expiry floor: %w", probeNum, err)
				}
				if !hasAtFloor {
					lo, hi := floor+1, count
					for lo < hi {
						mid := lo + (hi-lo)/2
						hasMid, mErr := r.freezer.HasAncient(rawdbAncientBlocks, mid)
						if mErr != nil {
							return lo, fmt.Errorf("freezer: probe ancient block %d for expiry floor: %w", mid, mErr)
						}
						if hasMid {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
					floor = lo
				}
			}
		}
	}
	if r.chain != nil && r.chain.DB() != nil {
		stageTail, hasStage, err := rawdb.ReadChainBlockExpiryTail(r.chain.DB())
		if err != nil {
			return 0, fmt.Errorf("freezer: read chain block expiry tail: %w", err)
		}
		// Never grant missing-row exemptions from an unverified or hash-mismatched
		// StageChainBlockExpiry marker. Stale markers strictly below an already
		// authoritative freezer floor remain repairable without raising floor;
		// any marker at or above the authoritative floor (or when floor == 0)
		// MUST pass canonical hash verification before proceeding (R25-P1-4).
		if hasStage && (floor == 0 || stageTail >= floor) {
			verifiedTail, _, verifyErr := r.verifiedStageBlock(rawdb.StageChainBlockExpiry)
			if verifyErr != nil {
				return 0, verifyErr
			}
			if verifiedTail > floor {
				floor = verifiedTail
			}
		}
	}
	return floor, nil
}

// computeBlockExpiryTarget computes the exclusive upper bound for rolling block
// expiry (blocks [1, target) may be expired while genesis #0 and block target
// remain readable). Beyond the configured rolling window and freeze ceiling,
// target is clamped to verified StageTxLookup and (unless disabled) verified
// StageStateHistoryIndex watermarks so expiry never removes blocks still needed
// to verify or advance those derived stages. Verification errors fail closed.
func (r *Runner) computeBlockExpiryTarget(solid, freezeTo uint64) (uint64, error) {
	if !r.blockExpiryEnabled() || solid <= r.cfg.BlockExpiryWindow {
		return 0, nil
	}
	target := solid - r.cfg.BlockExpiryWindow
	if capExclusive := freezeTo + 1; target > capExclusive {
		target = capExclusive
	}
	if target == 0 {
		return 0, nil
	}
	txLookupBlock, hasTxLookup, err := r.verifiedStageBlock(rawdb.StageTxLookup)
	if err != nil {
		return 0, err
	}
	if hasTxLookup && txLookupBlock < target {
		target = txLookupBlock
	}
	if !r.cfg.DisableStateHistoryIndexExpiryGuard {
		histIdxBlock, hasHistIdx, err := r.verifiedStageBlock(rawdb.StageStateHistoryIndex)
		if err != nil {
			return 0, err
		}
		if hasHistIdx && histIdxBlock < target {
			target = histIdxBlock
		}
	}
	return target, nil
}

// pinGenesisHot ensures genesis block #0 (body, hash->number index, optional
// tx_infos and state root) is durably persisted in hot Pebble before block #0
// is removed from ancient storage. Startup, CHAINID, and P2P Hello always rely
// on block #0 remaining readable even when blocks [1, tail) have expired.
func (r *Runner) pinGenesisHot() error {
	if r == nil || r.chain == nil || r.chain.DB() == nil {
		return errors.New("freezer: nil chain database while pinning genesis")
	}
	db := r.chain.DB()
	if existingHash, ok, err := rawdb.ReadHotGenesisBlockHash(db); err != nil {
		return fmt.Errorf("freezer: inspect hot genesis block before expiry: %w", err)
	} else if ok {
		if err := rawdb.WriteBlockNumber(db, existingHash, 0); err != nil {
			return fmt.Errorf("freezer: pin genesis block number: %w", err)
		}
		return syncKVStore(db)
	}
	if r.freezer == nil {
		return errors.New("freezer: genesis block missing from hot KV and ancient store is nil")
	}
	rawBody, err := r.freezer.Ancient(rawdbAncientBlocks, 0)
	if err != nil {
		return fmt.Errorf("freezer: read ancient genesis block before expiry: %w", err)
	}
	genesisBlock, err := coretypes.UnmarshalBlock(rawBody)
	if err != nil {
		return fmt.Errorf("freezer: decode ancient genesis block before expiry: %w", err)
	}
	if genesisBlock.Number() != 0 {
		return fmt.Errorf("freezer: ancient genesis block has number %d", genesisBlock.Number())
	}
	batch := db.NewBatch()
	defer batch.Close()
	if err := rawdb.WriteBlockEncoded(batch, genesisBlock, rawBody); err != nil {
		return fmt.Errorf("freezer: pin genesis block body: %w", err)
	}
	if rawTxInfos, err := r.freezer.Ancient(rawdbAncientTxInfos, 0); err == nil && len(rawTxInfos) > 0 {
		if err := rawdb.WriteTransactionInfosRaw(batch, 0, rawTxInfos); err != nil {
			return fmt.Errorf("freezer: pin genesis tx infos: %w", err)
		}
	}
	if rawRoot, err := r.freezer.Ancient(rawdbAncientStateRoots, 0); err == nil && len(rawRoot) == tcommon.HashLength {
		if err := rawdb.WriteBlockStateRoot(batch, genesisBlock.Hash(), tcommon.BytesToHash(rawRoot)); err != nil {
			return fmt.Errorf("freezer: pin genesis state root: %w", err)
		}
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("freezer: commit pinned genesis batch: %w", err)
	}
	if err := syncKVStore(db); err != nil {
		return fmt.Errorf("freezer: sync pinned genesis: %w", err)
	}
	if pinnedHash, ok, err := rawdb.ReadHotGenesisBlockHash(db); err != nil || !ok || pinnedHash != genesisBlock.Hash() {
		return fmt.Errorf("freezer: genesis block verification failed after pin (ok=%v err=%v)", ok, err)
	}
	return nil
}

func syncKVStore(db ethdb.KeyValueStore) error {
	if syncer, ok := db.(interface{ SyncKeyValue() error }); ok {
		return syncer.SyncKeyValue()
	}
	return nil
}

// newHotExpiryBatch allocates a batch sized on the hot engine only when db
// supports split hot/history sizing, avoiding unnecessary history-engine batch
// reservations for hot-only expiry deletes. Callers should defer batch.Close().
func newHotExpiryBatch(db ethdb.KeyValueStore, size int) ethdb.Batch {
	if splitter, ok := db.(interface {
		NewSplitBatchWithSize(hotSize, historySize int) ethdb.Batch
	}); ok {
		return splitter.NewSplitBatchWithSize(size, 0)
	}
	return db.NewBatchWithSize(size)
}

// extractExpiryBlockIdentity extracts the canonical block hash and (when
// wantTxHashes is true) every transaction hash from rawBody using the canonical
// wire scanner without full protobuf unmarshaling, falling back to
// UnmarshalBlock only for non-canonical wire encodings. Context cancellation is
// always propagated and mismatched block numbers are rejected fail-closed.
func extractExpiryBlockIdentity(ctx context.Context, num uint64, rawBody []byte, wantTxHashes bool, txScratch []tcommon.Hash) (tcommon.Hash, []tcommon.Hash, error) {
	if !wantTxHashes {
		gotNum, hash, err := coretypes.ExtractBlockWireHeader(ctx, rawBody)
		if err == nil && gotNum == num {
			return hash, txScratch[:0], nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return tcommon.Hash{}, txScratch[:0], err
		}
		blk, unmarshalErr := coretypes.UnmarshalBlock(rawBody)
		if unmarshalErr != nil {
			return tcommon.Hash{}, txScratch[:0], unmarshalErr
		}
		if blk.Number() != num {
			return tcommon.Hash{}, txScratch[:0], fmt.Errorf("freezer: block row %d contains block number %d", num, blk.Number())
		}
		return blk.Hash(), txScratch[:0], nil
	}
	gotNum, hash, txHashes, err := coretypes.ExtractBlockWireIdentity(ctx, rawBody, txScratch[:0])
	if err == nil && gotNum == num {
		return hash, txHashes, nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return tcommon.Hash{}, txScratch[:0], err
	}
	blk, unmarshalErr := coretypes.UnmarshalBlock(rawBody)
	if unmarshalErr != nil {
		return tcommon.Hash{}, txScratch[:0], unmarshalErr
	}
	if blk.Number() != num {
		return tcommon.Hash{}, txScratch[:0], fmt.Errorf("freezer: block row %d contains block number %d", num, blk.Number())
	}
	txs := blk.Transactions()
	txScratch = txScratch[:0]
	for _, tx := range txs {
		txScratch = append(txScratch, tx.Hash())
	}
	return blk.Hash(), txScratch, nil
}

// deleteBlockScopedDerivedHotRows removes hot block-keyed derived rows
// (at-* account traces, btrace-* balance traces, psd-* PBFT sign data, tbi-*
// shielded tree block index, mti-* shielded merkle roots by block) for [lo, hi],
// always skipping genesis block #0. Each family is probed once before writing
// deletes so nodes without optional traces/PBFT/shielded data do zero point
// deletes instead of 65k+ reads and 260k+ tombstones per segment.
func deleteBlockScopedDerivedHotRows(db ethdb.KeyValueStore, lo, hi uint64) error {
	if db == nil {
		return nil
	}
	if lo == 0 {
		lo = 1
	}
	if lo > hi {
		return nil
	}

	// 1. Account traces (at-*) + balance traces (btrace-*): iterate only
	// existing btrace-* rows in [lo, hi] instead of issuing 65k point reads.
	var atBatch ethdb.Batch
	defer func() {
		if atBatch != nil {
			atBatch.Close()
		}
	}()
	flushAT := func() error {
		if atBatch == nil || atBatch.ValueSize() == 0 {
			return nil
		}
		if err := atBatch.Write(); err != nil {
			return err
		}
		atBatch.Reset()
		return nil
	}
	hadBalanceTraces := false
	if err := rawdb.IterateBlockBalanceTraceRows(db, int64(lo), int64(hi), func(blockNum int64, raw []byte) (bool, error) {
		hadBalanceTraces = true
		btrace, err := rawdb.DecodeBlockBalanceTraceStrict(blockNum, raw)
		if err != nil {
			return false, fmt.Errorf("freezer: read expiring balance trace %d: %w", blockNum, err)
		}
		if btrace != nil {
			if atBatch == nil {
				atBatch = db.NewBatch()
			}
			seenOwners := make(map[tcommon.Address]struct{})
			for _, txTrace := range btrace.GetTransactionBalanceTrace() {
				for _, op := range txTrace.GetOperation() {
					addrBytes := op.GetAddress()
					if len(addrBytes) != tcommon.AddressLength {
						continue
					}
					addr := tcommon.BytesToAddress(addrBytes)
					if _, dup := seenOwners[addr]; dup {
						continue
					}
					seenOwners[addr] = struct{}{}
					if err := rawdb.DeleteAccountTrace(atBatch, addr.Bytes(), blockNum); err != nil {
						return false, fmt.Errorf("freezer: delete expiring account trace %d owner %x: %w", blockNum, addr, err)
					}
				}
			}
			if atBatch.ValueSize() >= expiryDeleteBatchBytes {
				if err := flushAT(); err != nil {
					return false, err
				}
			}
		}
		return true, nil
	}); err != nil {
		return err
	}
	if err := flushAT(); err != nil {
		return err
	}
	if hadBalanceTraces {
		if err := rawdb.DeleteBlockBalanceTraceRange(db, int64(lo), int64(hi)); err != nil {
			return err
		}
	}

	// 2. Shielded tree-block-index (tbi-*) and merkle-tree-index (mti-*):
	// big-endian height-ordered, probed once before issuing a range delete.
	if err := rawdb.DeleteTreeBlockIndexRange(db, int64(lo), int64(hi)); err != nil {
		return err
	}
	if err := rawdb.DeleteMerkleTreeRootByBlockRange(db, int64(lo), int64(hi)); err != nil {
		return err
	}

	// 3. PBFT block sign data (psd-BLOCK<decimal>): decimal string keys cannot
	// be range-deleted, so probe the prefix once and skip all 65k point deletes
	// when no PBFT block sign rows exist.
	hasPSD, err := rawdb.HasAnyBlockSignData(db)
	if err != nil {
		return err
	}
	if !hasPSD {
		return nil
	}
	psdBatch := db.NewBatch()
	defer psdBatch.Close()
	for num := lo; num <= hi; num++ {
		if err := rawdb.DeleteBlockSignData(psdBatch, int64(num)); err != nil {
			return err
		}
		if psdBatch.ValueSize() >= expiryDeleteBatchBytes {
			if err := psdBatch.Write(); err != nil {
				return err
			}
			psdBatch.Reset()
		}
	}
	if psdBatch.ValueSize() > 0 {
		return psdBatch.Write()
	}
	return nil
}

func deleteExpiringBlockHashes(db ethdb.KeyValueStore, lo, hi uint64, blockHashes []tcommon.Hash) error {
	if lo > hi {
		return nil
	}
	fullCount := uint64(len(blockHashes)) == hi-lo+1
	allHeightPrefixed := fullCount
	if allHeightPrefixed {
		for i, hash := range blockHashes {
			if binary.BigEndian.Uint64(hash[:8]) != lo+uint64(i) {
				allHeightPrefixed = false
				break
			}
		}
	}
	if allHeightPrefixed {
		_, _, err := rawdb.DeleteFrozenBlockHashesInRange(db, lo, hi)
		return err
	}
	if len(blockHashes) > 0 {
		bhBatch := newHotExpiryBatch(db, expiryDeleteBatchBytes)
		defer bhBatch.Close()
		for _, hash := range blockHashes {
			if err := rawdb.DeleteBlockNumber(bhBatch, hash); err != nil {
				return err
			}
			if bhBatch.ValueSize() >= expiryDeleteBatchBytes {
				if err := bhBatch.Write(); err != nil {
					return err
				}
				bhBatch.Reset()
			}
		}
		if bhBatch.ValueSize() > 0 {
			if err := bhBatch.Write(); err != nil {
				return err
			}
		}
		if fullCount {
			return nil
		}
	}
	// Cover any height-prefixed canonical bh-* rows not represented in a
	// partial or empty blockHashes slice.
	_, _, err := rawdb.DeleteFrozenBlockHashesInRange(db, lo, hi)
	return err
}

// deleteExpiredDerivedHotArtifactsFromHotBodies streams hot block bodies in
// [lo, hi] to delete derived/index rows (tx-*, legacy ti-* when present, bh-*,
// bsr-*, at-*, btrace-*, psd-*, tbi-*, mti-*, sb-*) while keeping b-* and
// tib-* intact so a crash before AdvanceExpiredV2Range can safely retry.
// Always skips genesis block #0.
func (r *Runner) deleteExpiredDerivedHotArtifactsFromHotBodies(lo, hi uint64, blockHashes []tcommon.Hash) (int, error) {
	if r == nil || r.chain == nil || r.chain.DB() == nil {
		return 0, nil
	}
	db := r.chain.DB()
	if lo == 0 {
		lo = 1
		if len(blockHashes) > 0 {
			blockHashes = blockHashes[1:]
		}
	}
	if lo > hi {
		return 0, nil
	}
	hasLegacyTxInfo, err := rawdb.HasAnyTransactionInfo(db)
	if err != nil {
		return 0, err
	}
	syncActive := r.cfg.SyncActive != nil && r.cfg.SyncActive()

	// 1. Stream hot tx-index (tx-*) and legacy per-tx receipt (ti-*) deletes
	// directly from hot block bodies without buffering millions of tx hashes.
	txBatch := newHotExpiryBatch(db, expiryDeleteBatchBytes)
	defer txBatch.Close()
	flushTx := func() error {
		if txBatch.ValueSize() == 0 {
			return nil
		}
		if err := txBatch.Write(); err != nil {
			return err
		}
		txBatch.Reset()
		if syncActive {
			runtime.Gosched()
		}
		return nil
	}
	var (
		txKeyBuf   [3 + tcommon.HashLength]byte
		tiKeyBuf   [3 + tcommon.HashLength]byte
		txScratch  []tcommon.Hash
		txsDeleted int
	)
	for num := lo; num <= hi; num++ {
		if err := r.checkStopping(); err != nil {
			return txsDeleted, err
		}
		rawBody, ok, err := r.chain.ReadBlockRawStrict(num)
		if err != nil {
			return txsDeleted, fmt.Errorf("freezer: read hot block %d for direct expiry cleanup: %w", num, err)
		}
		if !ok || len(rawBody) == 0 {
			return txsDeleted, errMissingBlock(num)
		}
		_, txHashes, err := extractExpiryBlockIdentity(r.pauseCtx, num, rawBody, true, txScratch)
		if err != nil {
			return txsDeleted, fmt.Errorf("freezer: decode hot block %d for direct expiry cleanup: %w", num, err)
		}
		txScratch = txHashes
		for _, h := range txHashes {
			if err := rawdb.DeleteTransactionIndexInto(txBatch, txKeyBuf[:], h[:]); err != nil {
				return txsDeleted, err
			}
			if hasLegacyTxInfo {
				if err := rawdb.DeleteTransactionInfoInto(txBatch, tiKeyBuf[:], h[:]); err != nil {
					return txsDeleted, err
				}
			}
			txsDeleted++
			if txBatch.ValueSize() >= expiryDeleteBatchBytes {
				if err := flushTx(); err != nil {
					return txsDeleted, err
				}
			}
		}
	}
	if err := flushTx(); err != nil {
		return txsDeleted, err
	}

	// 2. Delete bsr-*, bh-*, block-keyed derived rows, and section blooms.
	if err := deleteExpiredDerivedHotNonTxArtifacts(db, lo, hi, blockHashes); err != nil {
		return txsDeleted, err
	}
	return txsDeleted, nil
}

func deleteExpiredDerivedHotNonTxArtifacts(db ethdb.KeyValueStore, lo, hi uint64, blockHashes []tcommon.Hash) error {
	if len(blockHashes) > 0 && uint64(len(blockHashes)-1) == hi-lo {
		if err := rawdb.DeleteFrozenBlockStateRoots(db, blockHashes); err != nil {
			return err
		}
	}
	if err := deleteExpiringBlockHashes(db, lo, hi, blockHashes); err != nil {
		return err
	}
	if err := deleteBlockScopedDerivedHotRows(db, lo, hi); err != nil {
		return err
	}
	if _, err := rawdb.DeleteHotSectionBloomsBefore(db, hi+1); err != nil {
		return err
	}
	return nil
}

// deleteExpiredDerivedHotArtifactsFromSpool streams tx-*/ti-* deletions from
// the validated pass-1 tx-hash spool (avoiding a second pass over hot block
// bodies and SHA-256 tx hashing), then deletes bsr-*, bh-*, block-scoped
// derived rows, and section blooms. If the spool itself encounters an I/O or
// corruption error, it transparently falls back to scanning hot block bodies.
func (r *Runner) deleteExpiredDerivedHotArtifactsFromSpool(lo, hi uint64, blockHashes []tcommon.Hash, spool *expiryTxHashSpool) (int, error) {
	if r == nil || r.chain == nil || r.chain.DB() == nil {
		return 0, nil
	}
	db := r.chain.DB()
	origLo, origBlockHashes := lo, blockHashes
	if lo == 0 {
		lo = 1
		if len(blockHashes) > 0 {
			blockHashes = blockHashes[1:]
		}
	}
	if lo > hi {
		return 0, nil
	}
	hasLegacyTxInfo, err := rawdb.HasAnyTransactionInfo(db)
	if err != nil {
		return 0, err
	}
	syncActive := r.cfg.SyncActive != nil && r.cfg.SyncActive()

	txBatch := newHotExpiryBatch(db, expiryDeleteBatchBytes)
	defer txBatch.Close()
	flushTx := func() error {
		if txBatch.ValueSize() == 0 {
			return nil
		}
		if err := txBatch.Write(); err != nil {
			return err
		}
		txBatch.Reset()
		if syncActive {
			runtime.Gosched()
		}
		return nil
	}
	var (
		txKeyBuf   [3 + tcommon.HashLength]byte
		tiKeyBuf   [3 + tcommon.HashLength]byte
		txsDeleted int
	)
	if err := r.checkStopping(); err != nil {
		return 0, err
	}
	spoolErr, cbErr := spool.forEach(func(hash []byte) error {
		if txsDeleted&1023 == 0 {
			if err := r.checkStopping(); err != nil {
				return err
			}
		}
		if err := rawdb.DeleteTransactionIndexInto(txBatch, txKeyBuf[:], hash); err != nil {
			return err
		}
		if hasLegacyTxInfo {
			if err := rawdb.DeleteTransactionInfoInto(txBatch, tiKeyBuf[:], hash); err != nil {
				return err
			}
		}
		txsDeleted++
		if txBatch.ValueSize() >= expiryDeleteBatchBytes {
			return flushTx()
		}
		return nil
	})
	if cbErr != nil {
		return txsDeleted, cbErr
	}
	if spoolErr != nil {
		spool.close()
		return r.deleteExpiredDerivedHotArtifactsFromHotBodies(origLo, hi, origBlockHashes)
	}
	if err := flushTx(); err != nil {
		return txsDeleted, err
	}
	if err := deleteExpiredDerivedHotNonTxArtifacts(db, lo, hi, blockHashes); err != nil {
		return txsDeleted, err
	}
	return txsDeleted, nil
}

// expireDirectHotSegment skips V2 Zstd compression and tx-index publication
// during catch-up sync when the entire next direct segment [freezeFromN, capExclusive)
// is already older than the block-expiry boundary.
//
// Crash-safe commit order:
//  1. Pin genesis #0 hot (when freezeFromN == 0).
//  2. Persist StageChainBlockExpiry = capExclusive (fsync) so readers/P2P fail
//     closed immediately on crash.
//  3. Delete all derived hot keys (tx-*, ti-*, bh-*, bsr-*, at-*, btrace-*,
//     psd-*, tbi-*, mti-*, sb-*) while b-* bodies remain intact for retry.
//  4. Advance ancient V2 tail (atomic tail.json fsync).
//  5. Delete hot b-*/tib-* range and advance remaining freezer stage bounds.
//     A crash between (4) and (5) leaves zero derived orphans; restart's
//     HasHotFrozenBlockRows sweep finishes deleting b-*/tib-*.
func (r *Runner) expireDirectHotSegment(freezeFromN, capExclusive uint64) (uint64, error) {
	return r.expireDirectHotSegmentChecked(freezeFromN, capExclusive, false)
}

func (r *Runner) expireDirectHotSegmentChecked(freezeFromN, capExclusive uint64, prechecked bool) (uint64, error) {
	store, ok := r.freezer.(BlockExpiryStore)
	if !ok || capExclusive <= freezeFromN {
		return 0, nil
	}
	frameBlocks := r.cfg.V2FrameBlocks
	if frameBlocks == 0 {
		frameBlocks = defaultV2FrameBlocks
	}
	if err := rawdbfreezer.ValidateV2DirectSegmentDimensions(freezeFromN, capExclusive-freezeFromN, frameBlocks); err != nil {
		return 0, fmt.Errorf("freezer: invalid direct expiry segment dimensions [%d,%d): %w", freezeFromN, capExclusive, err)
	}
	if !prechecked {
		releaseExpiryLease, err := r.checkCanAdvanceExpiredV2RangeWithLease(freezeFromN, capExclusive)
		if err != nil {
			return 0, err
		}
		defer releaseExpiryLease()
	}
	db := r.chain.DB()
	// Verify the retained boundary block capExclusive exists and has a canonical
	// hash before advancing the irreversible expiry boundary.
	boundaryHash, hasBoundary, err := r.chain.ReadBlockHashByNumberStrict(capExclusive)
	if err != nil {
		return 0, fmt.Errorf("freezer: read canonical boundary block %d before direct expiry: %w", capExclusive, err)
	}
	if !hasBoundary || boundaryHash == (tcommon.Hash{}) {
		return 0, nil
	}
	if freezeFromN == 0 {
		if err := r.pinGenesisHot(); err != nil {
			return 0, err
		}
	}

	var spoolDir string
	if dirProvider, ok := r.freezer.(interface{ AncientDatadir() (string, error) }); ok {
		if d, err := dirProvider.AncientDatadir(); err == nil && d != "" {
			spoolDir = d
			cleanupOrphanExpiryTxSpools(spoolDir)
		}
	}
	spool := newExpiryTxHashSpool(spoolDir, expiryTxHashSpoolMemBytes)
	defer spool.close()

	directV2HashSliceAllocCount.Add(1)
	blockHashes := make([]tcommon.Hash, 0, capExclusive-freezeFromN)
	var validateTxScratch []tcommon.Hash
	for num := freezeFromN; num < capExclusive; num++ {
		if err := r.checkStopping(); err != nil {
			return 0, err
		}
		rawBody, ok, err := r.chain.ReadBlockRawStrict(num)
		if err != nil {
			return 0, fmt.Errorf("freezer: read hot block %d for direct expiry: %w", num, err)
		}
		if !ok || len(rawBody) == 0 {
			return 0, errMissingBlock(num)
		}
		// Validate both header and transaction wire frames BEFORE durably
		// advancing StageChainBlockExpiry so corrupt bodies fail closed
		// without stranding the expiry boundary ahead of V2Tail.
		hash, txHashes, err := extractExpiryBlockIdentity(r.pauseCtx, num, rawBody, num > 0, validateTxScratch)
		if err != nil {
			return 0, fmt.Errorf("freezer: decode hot block %d for direct expiry: %w", num, err)
		}
		validateTxScratch = txHashes
		blockHashes = append(blockHashes, hash)
		if num > 0 && len(txHashes) > 0 {
			spool.appendHashes(txHashes)
		}
	}

	frozenHi := capExclusive - 1
	lastExpiredHash := blockHashes[len(blockHashes)-1]
	// Publish the expiry floor durably before removing any hot derived keys.
	if err := r.advanceExpiryStageOnly(db, capExclusive, boundaryHash); err != nil {
		return 0, err
	}
	// Remove derived hot rows while b-*/tib-* are still intact so any crash
	// before AdvanceExpiredV2Range can retry cleanly without orphaning keys.
	var txsDeleted int
	if spoolErr := spool.finishWrite(); spoolErr == nil {
		txsDeleted, err = r.deleteExpiredDerivedHotArtifactsFromSpool(freezeFromN, frozenHi, blockHashes, spool)
	} else {
		txsDeleted, err = r.deleteExpiredDerivedHotArtifactsFromHotBodies(freezeFromN, frozenHi, blockHashes)
	}
	spool.close()
	if err != nil {
		return 0, fmt.Errorf("freezer: delete expired hot block artifacts [%d,%d]: %w", freezeFromN, frozenHi, err)
	}
	// Durably flush async Pebble deletions before advancing V2Tail (tail.json
	// fsync); otherwise a power loss after tail advance could lose derived
	// deletions while restart reconciliation removes b-*/tib-* and permanently
	// orphans tx-*/ti-*/bh-*/bsr-* rows.
	if err := syncKVStore(db); err != nil {
		return 0, fmt.Errorf("freezer: sync deleted hot block artifacts [%d,%d] before V2 tail advance: %w", freezeFromN, frozenHi, err)
	}
	if err := store.AdvanceExpiredV2Range(freezeFromN, capExclusive); err != nil {
		r.v2ExpiryReconcilePending.Store(true)
		r.clearReconciledV2ExpiryState()
		return 0, fmt.Errorf("freezer: advance expired V2 range [%d,%d): %w", freezeFromN, capExclusive, err)
	}
	r.v2ExpiryReconcilePending.Store(false)
	r.noteCleanV2ExpiryReconciliation(capExclusive)
	compactLo := freezeFromN
	if compactLo == 0 {
		compactLo = 1
	}
	if compactLo <= frozenHi {
		if err := rawdb.DeleteFrozenBlockRange(db, compactLo, frozenHi); err != nil {
			return 0, fmt.Errorf("freezer: delete expired hot bodies [%d,%d]: %w", compactLo, frozenHi, err)
		}
	}

	if err := r.writeExpiredStageBounds(db, frozenHi, lastExpiredHash, capExclusive, boundaryHash); err != nil {
		return 0, err
	}
	if err := r.checkStopping(); err != nil {
		return 0, err
	}
	if compactLo <= frozenHi {
		r.compactFrozenHotRanges(compactLo, frozenHi, "block-expiry")
	}
	expired := capExclusive - freezeFromN
	r.lastPassFrom.Store(freezeFromN)
	r.lastPassTo.Store(capExclusive)
	r.blockExpiryBlocksExpired.Add(expired)
	r.blockExpiryDirectHotExpired.Add(expired)
	r.blockExpiryTail.Store(capExclusive)
	log.Info("Expired historical blocks directly",
		"from", freezeFromN, "to", capExclusive,
		"blocks", expired, "txsDeleted", txsDeleted, "tail", capExclusive)
	return expired, r.sampleHotBlockNamespaceSize()
}

func (r *Runner) isExpiryStageSynced(blockNum uint64, blockHash tcommon.Hash) bool {
	r.v2ExpiryReconcileMu.Lock()
	defer r.v2ExpiryReconcileMu.Unlock()
	return r.syncedExpiryStageValid &&
		r.syncedExpiryStageBlock == blockNum &&
		r.syncedExpiryStageHash == blockHash
}

func (r *Runner) recordSyncedExpiryStage(blockNum uint64, blockHash tcommon.Hash) {
	r.v2ExpiryReconcileMu.Lock()
	r.syncedExpiryStageValid = true
	r.syncedExpiryStageBlock = blockNum
	r.syncedExpiryStageHash = blockHash
	r.v2ExpiryReconcileMu.Unlock()
}

func (r *Runner) advanceExpiryStageOnly(db ethdb.KeyValueStore, newTail uint64, newTailHash tcommon.Hash) error {
	cur, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageChainBlockExpiry)
	if err != nil {
		return err
	}
	if ok && cur.BlockNum > newTail {
		if _, _, verifyErr := r.verifiedStageBlock(rawdb.StageChainBlockExpiry); verifyErr != nil {
			return verifyErr
		}
		if !r.isExpiryStageSynced(cur.BlockNum, cur.BlockHash) {
			if err := syncKVStore(db); err != nil {
				return err
			}
			r.recordSyncedExpiryStage(cur.BlockNum, cur.BlockHash)
		}
		return nil
	}
	if ok && cur.BlockNum == newTail && cur.HasBlockHash && cur.BlockHash == newTailHash {
		if !r.isExpiryStageSynced(newTail, newTailHash) {
			if err := syncKVStore(db); err != nil {
				return err
			}
			r.recordSyncedExpiryStage(newTail, newTailHash)
		}
		return nil
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, newTail, newTailHash); err != nil {
		return err
	}
	if err := syncKVStore(db); err != nil {
		return err
	}
	r.recordSyncedExpiryStage(newTail, newTailHash)
	return nil
}

func (r *Runner) writeExpiredStageBounds(db ethdb.KeyValueStore, lastExpiredBlock uint64, lastExpiredHash tcommon.Hash, newTail uint64, newTailHash tcommon.Hash) error {
	advanceHashBound := func(stage rawdb.StageID, blockNum uint64, blockHash tcommon.Hash) error {
		cur, ok, err := rawdb.ReadStageProgressRow(db, stage)
		if err != nil {
			return err
		}
		if ok && cur.BlockNum > blockNum {
			return nil
		}
		if ok && cur.BlockNum == blockNum && cur.HasBlockHash && cur.BlockHash == blockHash {
			return nil
		}
		return rawdb.WriteStageProgressWithHash(db, stage, blockNum, blockHash)
	}
	if err := advanceHashBound(rawdb.StageChainFreezer, lastExpiredBlock, lastExpiredHash); err != nil {
		return err
	}
	if err := advanceHashBound(rawdb.StageChainFreezerStateRootPrune, lastExpiredBlock, lastExpiredHash); err != nil {
		return err
	}
	if err := advanceHashBound(rawdb.StageChainFreezerBlockHashPrune, lastExpiredBlock, lastExpiredHash); err != nil {
		return err
	}
	if curTxPrune, ok, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune); err != nil {
		return err
	} else if !ok || curTxPrune < newTail {
		if err := rawdb.WriteStageProgress(db, rawdb.StageFreezerTxIndexPrune, newTail); err != nil {
			return err
		}
	}
	if err := advanceHashBound(rawdb.StageChainBlockExpiry, newTail, newTailHash); err != nil {
		return err
	}
	if err := syncKVStore(db); err != nil {
		return err
	}
	r.recordSyncedExpiryStage(newTail, newTailHash)
	return nil
}

func (r *Runner) clearReconciledV2ExpiryState() {
	r.v2ExpiryReconcileMu.Lock()
	r.v2ExpiryReconciledValid = false
	r.v2ExpiryReconciledV2Tail = 0
	r.v2ExpiryReconciledTxTail = 0
	r.v2ExpiryReconciledTxCov = 0
	r.v2ExpiryReconcileMu.Unlock()
}

func (r *Runner) isV2ExpiryStateReconciled(v2Tail, txTail, txCov uint64) bool {
	r.v2ExpiryReconcileMu.Lock()
	defer r.v2ExpiryReconcileMu.Unlock()
	return r.v2ExpiryReconciledValid &&
		r.v2ExpiryReconciledV2Tail == v2Tail &&
		r.v2ExpiryReconciledTxTail == txTail &&
		r.v2ExpiryReconciledTxCov == txCov
}

func (r *Runner) recordReconciledV2ExpiryState(v2Tail, txTail, txCov uint64) {
	r.v2ExpiryReconcileMu.Lock()
	r.v2ExpiryReconciledValid = true
	r.v2ExpiryReconciledV2Tail = v2Tail
	r.v2ExpiryReconciledTxTail = txTail
	r.v2ExpiryReconciledTxCov = txCov
	r.v2ExpiryReconcileMu.Unlock()
}

func (r *Runner) hasPendingV2ExpiryCleanup() bool {
	checker, ok := r.freezer.(interface{ HasPendingV2ExpiryCleanup() bool })
	return ok && checker.HasPendingV2ExpiryCleanup()
}

func (r *Runner) hasUnresolvedV2Publication() bool {
	checker, ok := r.freezer.(interface{ HasUnresolvedV2Publication() bool })
	return ok && checker.HasUnresolvedV2Publication()
}

type v2CoverageReader interface {
	V2Coverage() uint64
}

func (r *Runner) resolveV2Coverage() (uint64, bool, error) {
	if r == nil || r.freezer == nil {
		return 0, false, nil
	}
	if covReader, ok := r.freezer.(v2CoverageReader); ok {
		return covReader.V2Coverage(), true, nil
	}
	if statsReader, ok := r.freezer.(rawdb.AncientStatsReader); ok {
		stats, err := statsReader.Stats()
		if err != nil {
			return 0, false, fmt.Errorf("freezer: inspect store stats for V2 coverage: %w", err)
		}
		return stats.V2Coverage, true, nil
	}
	return 0, false, nil
}

func (r *Runner) acquireV2ExpiryLeaseForDir(dir string) (func(), error) {
	if lessor, ok := r.freezer.(interface{ AcquireV2ExpiryLease() (func(), error) }); ok {
		return lessor.AcquireV2ExpiryLease()
	}
	if dir != "" {
		return rawdbfreezer.AcquireV2ExpiryLeaseOnDisk(dir)
	}
	return nil, errors.New("freezer: store lacks publication-fence capability for destructive block expiry")
}

func (r *Runner) resolveExpiryLeaseDir() (string, error) {
	if _, hasDirectLease := r.freezer.(interface{ AcquireV2ExpiryLease() (func(), error) }); hasDirectLease {
		return "", nil
	}
	if dirProvider, ok := r.freezer.(interface{ AncientDatadir() (string, error) }); ok {
		d, err := dirProvider.AncientDatadir()
		if err != nil {
			return "", fmt.Errorf("freezer: resolve ancient datadir for publication fence: %w", err)
		}
		if d == "" {
			return "", errors.New("freezer: empty ancient datadir blocks publication fence")
		}
		return d, nil
	}
	if statsReader, ok := r.freezer.(rawdb.AncientStatsReader); ok {
		s, err := statsReader.Stats()
		if err != nil {
			return "", fmt.Errorf("freezer: inspect store stats for publication fence: %w", err)
		}
		if s.ReadOnly {
			return "", errors.New("freezer: cannot acquire publication fence on read-only store")
		}
		if s.Datadir != "" {
			return s.Datadir, nil
		}
	}
	return "", errors.New("freezer: store lacks publication-fence capability for destructive block expiry")
}

// verifyPersistentAncientRange verifies uncached persistent readability for
// every retained block in [from, to) across tables when the store exposes
// VerifyPersistentRange or AncientDatadir/Stats. Returns verifiedUncached=true
// ONLY when the entire requested retained range [from, to) was persistently
// verified without cache; returns verifiedUncached=false when uncached
// verification cannot cover the full range (e.g. mandatory-only adapter or
// read-only/unregistered directory adapter with a V1 suffix, R24-P1-2).
func (r *Runner) verifyPersistentAncientRange(from, to uint64, tables ...string) (bool, error) {
	if to <= from || len(tables) == 0 || r == nil || r.freezer == nil {
		return true, nil
	}
	if err := r.checkStopping(); err != nil {
		return false, err
	}
	ctx := r.pauseCtx
	if ctx == nil {
		ctx = context.Background()
	}
	mapStopErr := func(err error) error {
		if err != nil && errors.Is(err, context.Canceled) && r.checkStopping() != nil {
			return errRunnerStopping
		}
		return err
	}
	if verifier, ok := r.freezer.(interface {
		VerifyPersistentRangeContext(ctx context.Context, from, to uint64, tables ...string) error
	}); ok {
		if err := mapStopErr(verifier.VerifyPersistentRangeContext(ctx, from, to, tables...)); err != nil {
			return false, err
		}
		return true, nil
	}
	if verifier, ok := r.freezer.(interface {
		VerifyPersistentRange(from, to uint64, tables ...string) error
	}); ok {
		if err := verifier.VerifyPersistentRange(from, to, tables...); err != nil {
			return false, err
		}
		return true, nil
	}
	if dirProvider, ok := r.freezer.(interface{ AncientDatadir() (string, error) }); ok {
		dir, err := dirProvider.AncientDatadir()
		if err != nil {
			return false, fmt.Errorf("freezer: resolve ancient datadir for persistent verification: %w", err)
		}
		if dir != "" {
			verified, vErr := rawdbfreezer.VerifyPersistentRangeOnDiskContext(ctx, dir, from, to, tables...)
			return verified, mapStopErr(vErr)
		}
	}
	if statsReader, ok := r.freezer.(rawdb.AncientStatsReader); ok {
		st, err := statsReader.Stats()
		if err != nil {
			return false, fmt.Errorf("freezer: read ancient stats for persistent verification: %w", err)
		}
		if st.Datadir != "" {
			verified, vErr := rawdbfreezer.VerifyPersistentRangeOnDiskContext(ctx, st.Datadir, from, to, tables...)
			return verified, mapStopErr(vErr)
		}
	}
	return false, nil
}

// verifyPersistentStateRoots verifies uncached persistent readability for
// state_roots in [from, to) and invokes inspect with the uncached on-disk
// payload bytes for each block in [from, to). Returns verifiedUncached=true
// ONLY when the entire range [from, to) was verified uncached on disk
// (R25-P1-3, R25-P1-8).
func (r *Runner) verifyPersistentStateRoots(from, to uint64, inspect func(blockNum uint64, ancientRoot []byte) error) (bool, error) {
	if to <= from || r == nil || r.freezer == nil {
		return true, nil
	}
	if err := r.checkStopping(); err != nil {
		return false, err
	}
	ctx := r.pauseCtx
	if ctx == nil {
		ctx = context.Background()
	}
	mapStopErr := func(err error) error {
		if err != nil && errors.Is(err, context.Canceled) && r.checkStopping() != nil {
			return errRunnerStopping
		}
		return err
	}
	if verifier, ok := r.freezer.(interface {
		VerifyPersistentStateRootsContext(ctx context.Context, from, to uint64, inspect func(blockNum uint64, ancientRoot []byte) error) error
	}); ok {
		if err := mapStopErr(verifier.VerifyPersistentStateRootsContext(ctx, from, to, inspect)); err != nil {
			return false, err
		}
		return true, nil
	}
	if dirProvider, ok := r.freezer.(interface{ AncientDatadir() (string, error) }); ok {
		dir, err := dirProvider.AncientDatadir()
		if err != nil {
			return false, fmt.Errorf("freezer: resolve ancient datadir for state-root persistent verification: %w", err)
		}
		if dir != "" {
			verified, vErr := rawdbfreezer.VerifyPersistentStateRootsOnDiskContext(ctx, dir, from, to, inspect)
			return verified, mapStopErr(vErr)
		}
	}
	if statsReader, ok := r.freezer.(rawdb.AncientStatsReader); ok {
		st, err := statsReader.Stats()
		if err != nil {
			return false, fmt.Errorf("freezer: read ancient stats for state-root persistent verification: %w", err)
		}
		if st.Datadir != "" {
			verified, vErr := rawdbfreezer.VerifyPersistentStateRootsOnDiskContext(ctx, st.Datadir, from, to, inspect)
			return verified, mapStopErr(vErr)
		}
	}
	return false, nil
}

func (r *Runner) checkCanAdvanceExpiredV2Range(from, to uint64) error {
	release, err := r.checkCanAdvanceExpiredV2RangeWithLease(from, to)
	if err != nil {
		return err
	}
	release()
	return nil
}

func (r *Runner) checkCanAdvanceExpiredV2RangeWithLease(from, to uint64) (func(), error) {
	if checker, ok := r.freezer.(interface{ CanAdvanceExpiredV2Range(from, to uint64) error }); ok {
		leaseDir, dirErr := r.resolveExpiryLeaseDir()
		if dirErr != nil {
			return nil, dirErr
		}
		release, leaseErr := r.acquireV2ExpiryLeaseForDir(leaseDir)
		if leaseErr != nil {
			return nil, leaseErr
		}
		held := release
		defer func() {
			if held != nil {
				held()
			}
		}()
		if err := checker.CanAdvanceExpiredV2Range(from, to); err != nil {
			return nil, err
		}
		held = nil
		return release, nil
	}
	var (
		hasStats             bool
		stats                rawdbfreezer.Stats
		matchingPendingStats bool
		dir                  string
		hasDir               bool
	)
	if dirProvider, ok := r.freezer.(interface{ AncientDatadir() (string, error) }); ok {
		d, err := dirProvider.AncientDatadir()
		if err != nil {
			return nil, fmt.Errorf("freezer: resolve ancient datadir before direct expiry [%d,%d): %w", from, to, err)
		}
		if d == "" {
			return nil, fmt.Errorf("freezer: empty ancient datadir blocks direct expiry [%d,%d)", from, to)
		}
		dir = d
		hasDir = true
	}
	if statsReader, ok := r.freezer.(rawdb.AncientStatsReader); ok {
		s, statsErr := statsReader.Stats()
		if statsErr != nil {
			return nil, fmt.Errorf("freezer: inspect store stats before direct expiry [%d,%d): %w", from, to, statsErr)
		}
		if s.ReadOnly {
			return nil, fmt.Errorf("freezer: cannot advance expired V2 range [%d,%d) on read-only store", from, to)
		}
		if s.PendingManifestRewrite {
			return nil, fmt.Errorf("freezer: %w manifest replacement blocks direct expiry [%d,%d)", rawdbfreezer.ErrUnresolvedV2Publication, from, to)
		}
		stats = s
		hasStats = true
		matchingPendingStats = s.PendingDirectExpiry && s.PendingDirectExpiryFrom == from && s.PendingDirectExpiryTo == to
		if !hasDir && s.Datadir != "" {
			dir = s.Datadir
			hasDir = true
		}
	}
	if hasDir {
		var (
			installedCov  uint64
			hasCov        bool
			installedTail uint64
		)
		if covReader, ok := r.freezer.(v2CoverageReader); ok {
			installedCov = covReader.V2Coverage()
			hasCov = true
		} else if hasStats {
			installedCov = stats.V2Coverage
			hasCov = true
		}
		if !hasCov {
			return nil, fmt.Errorf("freezer: store lacks V2 coverage inspection capability for direct expiry [%d,%d)", from, to)
		}
		release, leaseErr := r.acquireV2ExpiryLeaseForDir(dir)
		if leaseErr != nil {
			return nil, leaseErr
		}
		held := release
		defer func() {
			if held != nil {
				held()
			}
		}()
		if store, ok := r.freezer.(BlockExpiryStore); ok {
			installedTail = store.V2Tail()
		}
		matchingRetryAhead, err := rawdbfreezer.CheckDirectV2ExpiryOnDiskState(dir, installedCov, installedTail, from, to)
		if err != nil {
			return nil, err
		}
		if !matchingRetryAhead && !matchingPendingStats && r.hasUnresolvedV2Publication() {
			return nil, fmt.Errorf("freezer: %w blocks direct expiry [%d,%d)", rawdbfreezer.ErrUnresolvedV2Publication, from, to)
		}
		held = nil
		return release, nil
	}
	if checker, ok := r.freezer.(interface{ HasUnresolvedV2Publication() bool }); ok {
		if !hasStats {
			return nil, fmt.Errorf("freezer: store lacks writable-state inspection capability for direct expiry [%d,%d)", from, to)
		}
		release, leaseErr := r.acquireV2ExpiryLeaseForDir("")
		if leaseErr != nil {
			return nil, leaseErr
		}
		held := release
		defer func() {
			if held != nil {
				held()
			}
		}()
		if !matchingPendingStats && checker.HasUnresolvedV2Publication() {
			return nil, fmt.Errorf("freezer: %w blocks direct expiry [%d,%d)", rawdbfreezer.ErrUnresolvedV2Publication, from, to)
		}
		held = nil
		return release, nil
	}
	return nil, fmt.Errorf("freezer: store lacks publication-safety inspection capability for direct expiry [%d,%d)", from, to)
}

func (r *Runner) checkCanExpireV2Tail(targetTail uint64) error {
	release, err := r.checkCanExpireV2TailWithLease(targetTail)
	if err != nil {
		return err
	}
	release()
	return nil
}

func (r *Runner) checkCanExpireV2TailWithLease(targetTail uint64) (func(), error) {
	if checker, ok := r.freezer.(interface{ CanExpireV2Tail(targetTail uint64) error }); ok {
		leaseDir, dirErr := r.resolveExpiryLeaseDir()
		if dirErr != nil {
			return nil, dirErr
		}
		release, leaseErr := r.acquireV2ExpiryLeaseForDir(leaseDir)
		if leaseErr != nil {
			return nil, leaseErr
		}
		held := release
		defer func() {
			if held != nil {
				held()
			}
		}()
		if err := checker.CanExpireV2Tail(targetTail); err != nil {
			return nil, err
		}
		held = nil
		return release, nil
	}
	var (
		hasStats bool
		stats    rawdbfreezer.Stats
		dir      string
		hasDir   bool
	)
	if dirProvider, ok := r.freezer.(interface{ AncientDatadir() (string, error) }); ok {
		d, err := dirProvider.AncientDatadir()
		if err != nil {
			return nil, fmt.Errorf("freezer: resolve ancient datadir before tail expiry to %d: %w", targetTail, err)
		}
		if d == "" {
			return nil, fmt.Errorf("freezer: empty ancient datadir blocks tail expiry to %d", targetTail)
		}
		dir = d
		hasDir = true
	}
	if statsReader, ok := r.freezer.(rawdb.AncientStatsReader); ok {
		s, statsErr := statsReader.Stats()
		if statsErr != nil {
			return nil, fmt.Errorf("freezer: inspect store stats before tail expiry to %d: %w", targetTail, statsErr)
		}
		if s.ReadOnly {
			return nil, fmt.Errorf("freezer: cannot expire V2 tail to %d on read-only store", targetTail)
		}
		if s.PendingManifestRewrite {
			return nil, fmt.Errorf("freezer: %w manifest replacement blocks V2 tail expiry to %d", rawdbfreezer.ErrUnresolvedV2Publication, targetTail)
		}
		stats = s
		hasStats = true
		if !hasDir && s.Datadir != "" {
			dir = s.Datadir
			hasDir = true
		}
	}
	if hasDir {
		var (
			installedCov  uint64
			hasCov        bool
			installedTail uint64
			candidateTail uint64
		)
		if covReader, ok := r.freezer.(v2CoverageReader); ok {
			installedCov = covReader.V2Coverage()
			hasCov = true
		} else if hasStats {
			installedCov = stats.V2Coverage
			hasCov = true
		}
		if !hasCov {
			return nil, fmt.Errorf("freezer: store lacks V2 coverage inspection capability for tail expiry to %d", targetTail)
		}
		release, leaseErr := r.acquireV2ExpiryLeaseForDir(dir)
		if leaseErr != nil {
			return nil, leaseErr
		}
		held := release
		defer func() {
			if held != nil {
				held()
			}
		}()
		if store, ok := r.freezer.(BlockExpiryStore); ok {
			installedTail = store.V2Tail()
			if installedCov > 0 {
				candidateTail = store.ExpirableV2Tail(targetTail)
				if candidateTail > installedCov {
					candidateTail = store.ExpirableV2Tail(installedCov)
				}
			}
		}
		diskTailAhead, err := rawdbfreezer.CheckRetainedV2ExpiryOnDisk(dir, installedCov, installedTail, candidateTail)
		if err != nil {
			return nil, fmt.Errorf("freezer: inspect unresolved V2 publication before tail expiry: %w", err)
		}
		if !diskTailAhead && r.hasUnresolvedV2Publication() {
			return nil, fmt.Errorf("freezer: %w blocks V2 tail expiry to %d", rawdbfreezer.ErrUnresolvedV2Publication, targetTail)
		}
		held = nil
		return release, nil
	}
	if checker, ok := r.freezer.(interface{ HasUnresolvedV2Publication() bool }); ok {
		if !hasStats {
			return nil, fmt.Errorf("freezer: store lacks writable-state inspection capability for tail expiry to %d", targetTail)
		}
		release, leaseErr := r.acquireV2ExpiryLeaseForDir("")
		if leaseErr != nil {
			return nil, leaseErr
		}
		held := release
		defer func() {
			if held != nil {
				held()
			}
		}()
		if checker.HasUnresolvedV2Publication() {
			return nil, fmt.Errorf("freezer: %w blocks V2 tail expiry to %d", rawdbfreezer.ErrUnresolvedV2Publication, targetTail)
		}
		held = nil
		return release, nil
	}
	return nil, fmt.Errorf("freezer: store lacks publication-safety inspection capability for tail expiry to %d", targetTail)
}

func (r *Runner) checkCanTruncateV1Tail(targetTail uint64) error {
	release, err := r.checkCanTruncateV1TailWithLease(targetTail)
	if err != nil {
		return err
	}
	release()
	return nil
}

func (r *Runner) checkCanTruncateV1TailWithLease(targetTail uint64) (func(), error) {
	if checker, ok := r.freezer.(interface{ CanTruncateTail(uint64) error }); ok {
		leaseDir, dirErr := r.resolveExpiryLeaseDir()
		if dirErr != nil {
			return nil, dirErr
		}
		release, leaseErr := r.acquireV2ExpiryLeaseForDir(leaseDir)
		if leaseErr != nil {
			return nil, leaseErr
		}
		held := release
		defer func() {
			if held != nil {
				held()
			}
		}()
		if err := checker.CanTruncateTail(targetTail); err != nil {
			return nil, err
		}
		held = nil
		return release, nil
	}
	release, err := r.checkCanExpireV2TailWithLease(targetTail)
	if err != nil {
		return nil, err
	}
	held := release
	defer func() {
		if held != nil {
			held()
		}
	}()
	if dirProvider, ok := r.freezer.(interface{ AncientDatadir() (string, error) }); ok {
		dir, dErr := dirProvider.AncientDatadir()
		if dErr != nil {
			return nil, fmt.Errorf("freezer: resolve ancient datadir before V1 tail truncation to %d: %w", targetTail, dErr)
		}
		if dir != "" {
			if err := rawdbfreezer.CanTruncateTailOnDisk(dir, targetTail); err != nil {
				return nil, err
			}
			held = nil
			return release, nil
		}
	}
	statsReader, ok := r.freezer.(rawdb.AncientStatsReader)
	if !ok {
		return nil, fmt.Errorf("freezer: store lacks V1 tail truncation eligibility inspection capability for tail %d", targetTail)
	}
	stats, err := statsReader.Stats()
	if err != nil {
		return nil, fmt.Errorf("freezer: inspect V1 table stats before tail truncation to %d: %w", targetTail, err)
	}
	if stats.ReadOnly {
		return nil, errors.New("freezer: cannot truncate V1 tail on read-only store")
	}
	if len(stats.Tables) == 0 {
		return nil, fmt.Errorf("freezer: store lacks V1 table prunability inspection capability for tail truncation to %d", targetTail)
	}
	if targetTail > stats.Head {
		return nil, errors.New("tail truncation above head")
	}
	if stats.V2Coverage > 0 && targetTail > stats.V2Coverage {
		return nil, fmt.Errorf("tail truncation %d exceeds immutable V2 coverage %d", targetTail, stats.V2Coverage)
	}
	for _, table := range stats.Tables {
		if !table.Prunable {
			return nil, fmt.Errorf("freezer table %s is not prunable", table.Name)
		}
		if targetTail > table.Head {
			return nil, errors.New("tail truncation above head")
		}
	}
	held = nil
	return release, nil
}

// canResolvePendingExpiryInThisPass reports whether a subsequent step in the
// current OnePass() can complete an unresolved V2 publication (direct V2
// manifest recovery, direct hot expiry retry, or retained V2 tail expiry retry)
// before old-tail cleanup reconciliation should run.
func (r *Runner) canResolvePendingExpiryInThisPass(store BlockExpiryStore, freezeFromN, solid, freezeTo uint64, hasStageAheadPrechecked bool) bool {
	if store == nil || !r.blockExpiryEnabled() {
		return false
	}
	if hasStageAheadPrechecked {
		// preflightDirectExpiryState already verified bounds, dependent stages,
		// direct layout, and checkCanAdvanceExpiredV2Range for this stage-ahead
		// recovery; it runs independently of ordinary promotion admission.
		return true
	}
	if r.canDeferExpiryForDirectRecovery(freezeFromN, freezeTo) {
		return true
	}
	if r.cfg.V2Enabled && r.cfg.DirectV2 {
		if directAppender, ok := r.freezer.(V2DirectAppender); ok && directAppender.CanAppendV2Direct(freezeFromN) {
			if r.cfg.V2SegmentBlocks > 0 &&
				(r.cfg.V2PromotionAllowed == nil || r.cfg.V2PromotionAllowed()) &&
				freezeTo >= freezeFromN &&
				freezeFromN%r.cfg.V2SegmentBlocks == 0 &&
				freezeTo+1-freezeFromN >= r.cfg.V2SegmentBlocks {
				capExclusive := freezeFromN + r.cfg.V2SegmentBlocks
				if expireTarget, err := r.computeBlockExpiryTarget(solid, freezeTo); err == nil && capExclusive <= expireTarget {
					if r.checkCanAdvanceExpiredV2Range(freezeFromN, capExclusive) == nil {
						return true
					}
				}
			}
		}
	}
	v2Coverage, hasV2Cov, covErr := r.resolveV2Coverage()
	if covErr == nil && hasV2Cov && v2Coverage > store.V2Tail() {
		if expireTarget, err := r.retainedV2ExpiryTarget(store, v2Coverage, solid, freezeTo); err == nil {
			alignedTarget := store.ExpirableV2Tail(expireTarget)
			if alignedTarget > v2Coverage {
				alignedTarget = store.ExpirableV2Tail(v2Coverage)
			}
			if alignedTarget > store.V2Tail() && r.checkCanExpireV2Tail(alignedTarget) == nil {
				return true
			}
		}
	}
	return false
}

// canDeferExpiryForDirectRecovery reports whether the current pass will enter
// direct V2 migration immediately to reconcile an unresolved direct V2
// publication before expiry runs on a subsequent pass.
func (r *Runner) canDeferExpiryForDirectRecovery(freezeFromN, freezeTo uint64) bool {
	if !r.cfg.V2Enabled || !r.cfg.DirectV2 || r.cfg.V2SegmentBlocks == 0 {
		return false
	}
	if r.cfg.V2PromotionAllowed != nil && !r.cfg.V2PromotionAllowed() {
		return false
	}
	if freezeTo < freezeFromN || freezeFromN%r.cfg.V2SegmentBlocks != 0 {
		return false
	}
	if freezeTo+1-freezeFromN < r.cfg.V2SegmentBlocks {
		return false
	}
	directAppender, ok := r.freezer.(V2DirectAppender)
	return ok && directAppender.CanAppendV2Direct(freezeFromN)
}

func (r *Runner) noteCleanV2ExpiryReconciliation(v2Tail uint64) {
	if v2Tail == 0 || r.hasPendingV2ExpiryCleanup() {
		r.clearReconciledV2ExpiryState()
		return
	}
	var (
		hasTxCov bool
		txCov    uint64
		txTail   uint64
	)
	if txIdx, ok := r.freezer.(TransactionIndexCompactor); ok {
		hasTxCov = true
		txCov = txIdx.TransactionIndexCoverage()
	}
	if txTailer, ok := r.freezer.(interface{ TransactionIndexTail() uint64 }); ok {
		txTail = txTailer.TransactionIndexTail()
	}
	if hasTxCov && txCov < v2Tail {
		r.clearReconciledV2ExpiryState()
		return
	}
	r.recordReconciledV2ExpiryState(v2Tail, txTail, txCov)
}

// validateStageAheadDirectExpiryBounds validates geometry and stage prerequisites
// for a verified stage-ahead direct-expiry boundary strictly without mutating state.
func (r *Runner) validateStageAheadDirectExpiryBounds(freezeFromN, verifiedTail, solid, finishStage uint64, hasFinishStage bool) error {
	if verifiedTail > solid {
		return fmt.Errorf("freezer: stage-ahead direct expiry boundary %d exceeds solidified block %d", verifiedTail, solid)
	}
	if hasFinishStage && verifiedTail > finishStage+1 {
		return fmt.Errorf("freezer: stage-ahead direct expiry boundary %d exceeds verified finish stage %d", verifiedTail, finishStage)
	}
	if r.cfg.V2SegmentBlocks > 0 {
		frameBlocks := r.cfg.V2FrameBlocks
		if frameBlocks == 0 {
			frameBlocks = defaultV2FrameBlocks
		}
		if err := rawdbfreezer.ValidateV2DirectSegmentDimensions(freezeFromN, r.cfg.V2SegmentBlocks, frameBlocks); err != nil {
			return fmt.Errorf("freezer: invalid direct V2 segment dimensions: %w", err)
		}
		if freezeFromN%r.cfg.V2SegmentBlocks != 0 {
			return fmt.Errorf("freezer: direct ancient head %d is not aligned to configured V2SegmentBlocks %d", freezeFromN, r.cfg.V2SegmentBlocks)
		}
		if verifiedTail%r.cfg.V2SegmentBlocks != 0 {
			return fmt.Errorf("freezer: stage-ahead direct expiry boundary %d is not aligned to configured V2SegmentBlocks %d", verifiedTail, r.cfg.V2SegmentBlocks)
		}
	}
	txLookupBlock, hasTxLookup, err := r.verifiedStageBlock(rawdb.StageTxLookup)
	if err != nil {
		return err
	}
	if hasTxLookup && txLookupBlock < verifiedTail {
		return fmt.Errorf("freezer: stage-ahead direct expiry boundary %d exceeds verified %s %d", verifiedTail, rawdb.StageTxLookup, txLookupBlock)
	}
	if !r.cfg.DisableStateHistoryIndexExpiryGuard {
		histIdxBlock, hasHistIdx, err := r.verifiedStageBlock(rawdb.StageStateHistoryIndex)
		if err != nil {
			return err
		}
		if hasHistIdx && histIdxBlock < verifiedTail {
			return fmt.Errorf("freezer: stage-ahead direct expiry boundary %d exceeds verified %s %d", verifiedTail, rawdb.StageStateHistoryIndex, histIdxBlock)
		}
	}
	return nil
}

// preflightDirectExpiryState validates direct-V2 head alignment and any
// stage-ahead direct-expiry prerequisites BEFORE expireRetainedAncient can
// delete derived hot rows or mutate ancient tail state. Returns the
// pre-validated stage-ahead capExclusive when stage-ahead eligibility passed so
// reconcileStageAheadDirectExpiry can avoid repeating opaque manifest scans
// unless intervening retained expiry changed the layout.
func (r *Runner) preflightDirectExpiryState(freezeFromN, solid, finishStage uint64, hasFinishStage bool) (uint64, bool, func(), error) {
	if !r.blockExpiryEnabled() || !r.cfg.V2Enabled || !r.cfg.DirectV2 {
		return 0, false, nil, nil
	}
	directAppender, ok := r.freezer.(V2DirectAppender)
	if !ok || !directAppender.CanAppendV2Direct(freezeFromN) {
		return 0, false, nil, nil
	}
	if r.cfg.V2SegmentBlocks > 0 && freezeFromN%r.cfg.V2SegmentBlocks != 0 {
		return 0, false, nil, fmt.Errorf("freezer: direct ancient head %d is not aligned to configured V2SegmentBlocks %d", freezeFromN, r.cfg.V2SegmentBlocks)
	}
	stageTail, hasStage, err := rawdb.ReadChainBlockExpiryTail(r.chain.DB())
	if err != nil {
		return 0, false, nil, err
	}
	if !hasStage || stageTail <= freezeFromN {
		return 0, false, nil, nil
	}
	verifiedTail, ok, err := r.verifiedStageBlock(rawdb.StageChainBlockExpiry)
	if err != nil {
		return 0, false, nil, err
	}
	if !ok || verifiedTail <= freezeFromN {
		return 0, false, nil, nil
	}
	if err := r.validateStageAheadDirectExpiryBounds(freezeFromN, verifiedTail, solid, finishStage, hasFinishStage); err != nil {
		return 0, false, nil, err
	}
	capExclusive := verifiedTail
	if r.cfg.V2SegmentBlocks > 0 && capExclusive-freezeFromN > r.cfg.V2SegmentBlocks {
		capExclusive = freezeFromN + r.cfg.V2SegmentBlocks
	}
	releaseLease, err := r.checkCanAdvanceExpiredV2RangeWithLease(freezeFromN, capExclusive)
	if err != nil {
		return 0, false, nil, err
	}
	return capExclusive, true, releaseLease, nil
}

// reconcileStageAheadDirectExpiry completes an interrupted direct hot-expiry
// transaction whose durable StageChainBlockExpiry marker already advanced past
// freezeFromN before AdvanceExpiredV2Range ran. Running this before
// serviceDirectTransactionIndexDebt prevents a stage-ahead crash from stalling
// on transaction-index prune/coverage checks, while preserving canonical
// boundary verification, derived-stage guards, and hot deletion durability.
func (r *Runner) reconcileStageAheadDirectExpiry(freezeFromN, solid, finishStage uint64, hasFinishStage bool) (uint64, bool, error) {
	return r.reconcileStageAheadDirectExpiryWithPrecheck(freezeFromN, solid, finishStage, hasFinishStage, 0, false)
}

func (r *Runner) reconcileStageAheadDirectExpiryWithPrecheck(freezeFromN, solid, finishStage uint64, hasFinishStage bool, precheckedCap uint64, hasPrechecked bool) (uint64, bool, error) {
	if !r.blockExpiryEnabled() || !r.cfg.V2Enabled || !r.cfg.DirectV2 {
		return 0, false, nil
	}
	store, ok := r.freezer.(BlockExpiryStore)
	if !ok {
		return 0, false, nil
	}
	stageTail, hasStage, err := rawdb.ReadChainBlockExpiryTail(r.chain.DB())
	if err != nil {
		return 0, false, err
	}
	if !hasStage || stageTail <= freezeFromN {
		return 0, false, nil
	}
	// Verify the persisted expiry boundary is hash-bound to the canonical chain
	// before acting on it; corrupt or unverified markers fail closed.
	verifiedTail, ok, err := r.verifiedStageBlock(rawdb.StageChainBlockExpiry)
	if err != nil {
		return 0, false, err
	}
	if !ok || verifiedTail <= freezeFromN {
		return 0, false, nil
	}
	if err := r.validateStageAheadDirectExpiryBounds(freezeFromN, verifiedTail, solid, finishStage, hasFinishStage); err != nil {
		return 0, false, err
	}
	capExclusive := verifiedTail
	if r.cfg.V2SegmentBlocks > 0 && capExclusive-freezeFromN > r.cfg.V2SegmentBlocks {
		capExclusive = freezeFromN + r.cfg.V2SegmentBlocks
	}
	if !(hasPrechecked && capExclusive == precheckedCap) {
		releaseLease, err := r.checkCanAdvanceExpiredV2RangeWithLease(freezeFromN, capExclusive)
		if err != nil {
			return 0, false, err
		}
		defer releaseLease()
	}
	if curV2Tail := store.V2Tail(); curV2Tail < freezeFromN {
		if curV2Tail == 0 {
			if err := r.pinGenesisHot(); err != nil {
				return 0, false, err
			}
		}
		if err := r.cleanupHotRowsBeforeAncientExpiry(curV2Tail, freezeFromN); err != nil {
			return 0, false, err
		}
		if err := syncKVStore(r.chain.DB()); err != nil {
			return 0, false, fmt.Errorf("freezer: sync derived hot deletions [%d,%d) before stage-ahead direct expiry: %w", curV2Tail, freezeFromN, err)
		}
	}
	expired, err := r.expireDirectHotSegmentChecked(freezeFromN, capExclusive, true)
	if err != nil {
		return 0, false, err
	}
	return expired, true, nil
}

// reconcilePendingV2Expiry retries expired V2 file cleanup and transaction-index
// tail reconciliation whenever a prior expiry pass failed after advancing
// V2Tail, startup recorded pending post-unlink cleanup, or the transaction-index
// tail/coverage still lags V2Tail. Legitimate compacted runs straddling V2Tail
// are reconciled once per (v2Tail, txTail, txCov) state so subsequent clean
// passes avoid repeated ExpireV2Tail locks and manifest directory scans.
func (r *Runner) reconcilePendingV2Expiry(store BlockExpiryStore) error {
	_, err := r.reconcilePendingV2ExpiryWithDefer(store, nil)
	return err
}

func (r *Runner) reconcilePendingV2ExpiryWithDefer(store BlockExpiryStore, canDefer func() bool) (deferred bool, err error) {
	if store == nil {
		return false, nil
	}
	v2Tail := store.V2Tail()
	if v2Tail == 0 {
		r.v2ExpiryReconcilePending.Store(false)
		r.clearReconciledV2ExpiryState()
		return false, nil
	}
	var (
		hasTxCov  bool
		txCov     uint64
		hasTxTail bool
		txTail    uint64
	)
	if txIdx, ok := r.freezer.(TransactionIndexCompactor); ok {
		hasTxCov = true
		txCov = txIdx.TransactionIndexCoverage()
	}
	if txTailer, ok := r.freezer.(interface{ TransactionIndexTail() uint64 }); ok {
		hasTxTail = true
		txTail = txTailer.TransactionIndexTail()
	}
	needReconcile := r.v2ExpiryReconcilePending.Load() || r.hasPendingV2ExpiryCleanup()
	if !needReconcile {
		if hasTxCov && txCov < v2Tail {
			needReconcile = true
		} else if hasTxTail && txTail < v2Tail && !r.isV2ExpiryStateReconciled(v2Tail, txTail, txCov) {
			needReconcile = true
		}
	}
	if !needReconcile {
		return false, nil
	}
	if canErr := r.checkCanExpireV2Tail(v2Tail); canErr != nil {
		if errors.Is(canErr, rawdbfreezer.ErrUnresolvedV2Publication) && canDefer != nil && canDefer() {
			return true, nil
		}
		r.v2ExpiryReconcilePending.Store(true)
		r.clearReconciledV2ExpiryState()
		return false, fmt.Errorf("freezer: reconcile expired ancient V2 tail %d: %w", v2Tail, canErr)
	}
	if _, _, _, err := store.ExpireV2Tail(v2Tail); err != nil {
		r.v2ExpiryReconcilePending.Store(true)
		r.clearReconciledV2ExpiryState()
		return false, fmt.Errorf("freezer: reconcile expired ancient V2 tail %d: %w", v2Tail, err)
	}
	r.v2ExpiryReconcilePending.Store(false)
	r.noteCleanV2ExpiryReconciliation(v2Tail)
	return false, nil
}

func (r *Runner) retainedV2ExpiryTarget(store BlockExpiryStore, v2Coverage, solid, freezeTo uint64) (uint64, error) {
	expireTarget, err := r.computeBlockExpiryTarget(solid, freezeTo)
	if err != nil {
		return 0, err
	}
	// If a prior retained ExpireV2Tail durably advanced StageChainBlockExpiry
	// ahead of the installed V2 tail (within v2Coverage) before failing
	// post-rename, honor that verified stage floor so recovery still completes
	// even if BlockExpiryWindow was widened between passes, while still
	// clamping to dependent stage watermarks.
	if v2Coverage > 0 && store != nil {
		if stageTail, hasStage, stageErr := rawdb.ReadChainBlockExpiryTail(r.chain.DB()); stageErr != nil {
			return 0, stageErr
		} else if hasStage && stageTail > expireTarget && stageTail > store.V2Tail() && stageTail <= v2Coverage && stageTail <= solid {
			verifiedTail, ok, verifyErr := r.verifiedStageBlock(rawdb.StageChainBlockExpiry)
			if verifyErr != nil {
				return 0, verifyErr
			}
			if ok && verifiedTail > expireTarget && verifiedTail <= v2Coverage && verifiedTail <= solid {
				bounded := verifiedTail
				txLookupBlock, hasTxLookup, err := r.verifiedStageBlock(rawdb.StageTxLookup)
				if err != nil {
					return 0, err
				}
				if hasTxLookup && txLookupBlock < bounded {
					bounded = txLookupBlock
				}
				if !r.cfg.DisableStateHistoryIndexExpiryGuard {
					histIdxBlock, hasHistIdx, err := r.verifiedStageBlock(rawdb.StageStateHistoryIndex)
					if err != nil {
						return 0, err
					}
					if hasHistIdx && histIdxBlock < bounded {
						bounded = histIdxBlock
					}
				}
				if bounded > expireTarget {
					expireTarget = bounded
				}
			}
		}
	}
	return expireTarget, nil
}

// expireRetainedAncient physically drops already-frozen V2 segments or V1
// shards whose blocks have fallen outside BlockExpiryWindow. Genesis #0 is
// pinned in hot KV before block 0 leaves ancient, and any remaining hot tx-*,
// bh-*, bsr-*, bt-*, or sb-* rows for the expired prefix are cleaned up first.
func (r *Runner) expireRetainedAncient(solid, freezeTo uint64) (uint64, error) {
	return r.expireRetainedAncientWithDefer(solid, freezeTo, nil, 0, false)
}

func (r *Runner) expireRetainedAncientWithDefer(solid, freezeTo uint64, canDefer func() bool, deferredReconcileTail uint64, hasDeferredReconcile bool) (uint64, error) {
	if !r.blockExpiryEnabled() {
		return 0, nil
	}
	store, ok := r.freezer.(BlockExpiryStore)
	if !ok {
		return 0, nil
	}
	v2Coverage, hasV2Cov, covErr := r.resolveV2Coverage()
	if covErr != nil {
		return 0, covErr
	}
	if !hasV2Cov {
		return 0, errors.New("freezer: store lacks V2 coverage inspection capability for retained block expiry")
	}
	expireTarget, err := r.retainedV2ExpiryTarget(store, v2Coverage, solid, freezeTo)
	if err != nil {
		return 0, err
	}
	if expireTarget == 0 {
		return 0, nil
	}
	db := r.chain.DB()

	if v2Coverage > 0 {
		currentTail := store.V2Tail()
		alignedTarget := store.ExpirableV2Tail(expireTarget)
		if alignedTarget > v2Coverage {
			alignedTarget = store.ExpirableV2Tail(v2Coverage)
		}
		if alignedTarget <= currentTail {
			if hasDeferredReconcile && currentTail == deferredReconcileTail {
				return 0, nil
			}
			_, recErr := r.reconcilePendingV2ExpiryWithDefer(store, canDefer)
			return 0, recErr
		}
		releaseExpiryLease, err := r.checkCanExpireV2TailWithLease(alignedTarget)
		if err != nil {
			return 0, err
		}
		defer releaseExpiryLease()
		boundaryHash, hasBoundary, err := r.chain.ReadBlockHashByNumberStrict(alignedTarget)
		if err != nil {
			return 0, fmt.Errorf("freezer: read canonical boundary block %d before V2 expiry: %w", alignedTarget, err)
		}
		if !hasBoundary || boundaryHash == (tcommon.Hash{}) {
			return 0, nil
		}
		if currentTail == 0 {
			if err := r.pinGenesisHot(); err != nil {
				return 0, err
			}
		}
		lastExpiredHash, hasLast, err := r.chain.ReadBlockHashByNumberStrict(alignedTarget - 1)
		if err != nil {
			return 0, fmt.Errorf("freezer: read expiring block %d hash: %w", alignedTarget-1, err)
		}
		if !hasLast {
			return 0, nil
		}
		// Clean up any hot tx-* and derived rows not yet pruned before
		// unlinking the V2 segment that owns those block bodies.
		if err := r.advanceExpiryStageOnly(db, alignedTarget, boundaryHash); err != nil {
			return 0, err
		}
		if err := r.cleanupHotRowsBeforeAncientExpiry(currentTail, alignedTarget); err != nil {
			return 0, err
		}
		if err := syncKVStore(db); err != nil {
			return 0, fmt.Errorf("freezer: sync derived hot deletions [%d,%d) before V2 tail expiry: %w", currentTail, alignedTarget, err)
		}
		oldTail, newTail, removedSegs, err := store.ExpireV2Tail(alignedTarget)
		if err != nil {
			r.v2ExpiryReconcilePending.Store(true)
			r.clearReconciledV2ExpiryState()
			return 0, fmt.Errorf("freezer: expire ancient V2 tail to %d: %w", alignedTarget, err)
		}
		r.v2ExpiryReconcilePending.Store(false)
		r.noteCleanV2ExpiryReconciliation(newTail)
		if newTail <= oldTail {
			return 0, nil
		}
		if err := r.writeExpiredStageBounds(db, newTail-1, lastExpiredHash, newTail, boundaryHash); err != nil {
			return newTail - oldTail, err
		}
		r.blockExpiryBlocksExpired.Add(newTail - oldTail)
		if removedSegs > 0 {
			r.blockExpirySegmentsRemoved.Add(uint64(removedSegs))
		}
		r.blockExpiryTail.Store(newTail)
		log.Info("Expired ancient V2 segments",
			"oldTail", oldTail, "newTail", newTail,
			"segments", removedSegs, "blocks", newTail-oldTail)
		return newTail - oldTail, nil
	}

	// Legacy V1-only store path.
	ancientHead, err := r.freezer.AncientCount(rawdbAncientBlocks)
	if err != nil || ancientHead == 0 {
		return 0, err
	}
	currentTail, err := store.Tail()
	if err != nil {
		return 0, err
	}
	targetTail := expireTarget
	if targetTail > ancientHead {
		targetTail = ancientHead
	}
	if targetTail <= currentTail {
		return 0, nil
	}
	releaseV1Lease, err := r.checkCanTruncateV1TailWithLease(targetTail)
	if err != nil {
		return 0, err
	}
	defer releaseV1Lease()
	boundaryHash, hasBoundary, err := r.chain.ReadBlockHashByNumberStrict(targetTail)
	if err != nil {
		return 0, fmt.Errorf("freezer: read canonical boundary block %d before V1 expiry: %w", targetTail, err)
	}
	if !hasBoundary || boundaryHash == (tcommon.Hash{}) {
		return 0, nil
	}
	if currentTail == 0 {
		if err := r.pinGenesisHot(); err != nil {
			return 0, err
		}
	}
	lastExpiredHash, hasLast, err := r.chain.ReadBlockHashByNumberStrict(targetTail - 1)
	if err != nil {
		return 0, fmt.Errorf("freezer: read expiring V1 block %d hash: %w", targetTail-1, err)
	}
	if !hasLast {
		return 0, nil
	}
	if err := r.advanceExpiryStageOnly(db, targetTail, boundaryHash); err != nil {
		return 0, err
	}
	if err := r.cleanupHotRowsBeforeAncientExpiry(currentTail, targetTail); err != nil {
		return 0, err
	}
	if err := syncKVStore(db); err != nil {
		return 0, fmt.Errorf("freezer: sync derived hot deletions [%d,%d) before V1 tail expiry: %w", currentTail, targetTail, err)
	}
	oldTail, err := store.TruncateTail(targetTail)
	if err != nil {
		return 0, fmt.Errorf("freezer: truncate V1 tail to %d: %w", targetTail, err)
	}
	var expiredBlocks uint64
	if targetTail > oldTail {
		expiredBlocks = targetTail - oldTail
	}
	removedFiles, err := store.PruneTailFiles()
	if err != nil {
		return expiredBlocks, fmt.Errorf("freezer: prune V1 tail files at %d: %w", targetTail, err)
	}
	if err := r.writeExpiredStageBounds(db, targetTail-1, lastExpiredHash, targetTail, boundaryHash); err != nil {
		return expiredBlocks, err
	}
	if expiredBlocks > 0 {
		r.blockExpiryBlocksExpired.Add(expiredBlocks)
	}
	if removedFiles > 0 {
		r.blockExpirySegmentsRemoved.Add(removedFiles)
	}
	r.blockExpiryTail.Store(targetTail)
	log.Info("Expired ancient V1 tail",
		"oldTail", oldTail, "newTail", targetTail,
		"removedFiles", removedFiles, "blocks", expiredBlocks)
	return expiredBlocks, nil
}

// cleanupHotRowsBeforeAncientExpiry removes any remaining hot tx-*, ti-*, bh-*,
// bsr-*, bt-*, and sb-* rows covering [max(1, from), to) while those block
// bodies are still readable from ancient storage. Already-pruned bsr-*/bh-*
// stages and empty legacy ti-*/btrace-*/psd-*/tbi-*/mti-* families are skipped
// without emitting futile tombstones, and tx-* deletes stream block-by-block
// via the wire identity scanner to avoid large heap spikes during sync.
func (r *Runner) cleanupHotRowsBeforeAncientExpiry(from, to uint64) error {
	db := r.chain.DB()
	lo := from
	if lo == 0 {
		lo = 1
	}
	if lo >= to {
		return nil
	}
	hi := to - 1
	txPruned, _, err := rawdb.ReadStageProgress(db, rawdb.StageFreezerTxIndexPrune)
	if err != nil {
		return err
	}
	needTxDeleteFrom := lo
	if txPruned > needTxDeleteFrom {
		needTxDeleteFrom = txPruned
	}
	needTx := needTxDeleteFrom < to

	stageCoversHi := func(stage rawdb.StageID) (bool, error) {
		row, ok, err := rawdb.ReadStageProgressRow(db, stage)
		if err != nil || !ok || !row.HasBlockHash || row.BlockNum < hi {
			return false, err
		}
		canonicalHash, found, err := r.chain.ReadBlockHashByNumberStrict(row.BlockNum)
		if err != nil {
			return false, fmt.Errorf("freezer: verify %s stage %d before expiry: %w", stage, row.BlockNum, err)
		}
		return found && canonicalHash != (tcommon.Hash{}) && canonicalHash == row.BlockHash, nil
	}
	srCovered, err := stageCoversHi(rawdb.StageChainFreezerStateRootPrune)
	if err != nil {
		return err
	}
	hasHotSRInRange := false
	if srCovered {
		hasHotSRInRange, err = rawdb.HasAnyHotBlockStateRootInRange(db, lo, hi)
		if err != nil {
			return err
		}
	}
	needSR := !srCovered || hasHotSRInRange || r.preservedNonCanonicalSR.Load()

	bhCovered, err := stageCoversHi(rawdb.StageChainFreezerBlockHashPrune)
	if err != nil {
		return err
	}
	needBH := !bhCovered

	// Check legacy per-tx receipt presence unconditionally (O(1) prefix seek):
	// StageFreezerTxIndexPrune only deletes tx-* rows, so legacy ti-* rows must
	// still be removed before expiring ancient bodies even when needTx is false.
	hasLegacyTxInfo, err := rawdb.HasAnyTransactionInfo(db)
	if err != nil {
		return err
	}

	if needTx || hasLegacyTxInfo || needSR || needBH {
		syncActive := r.cfg.SyncActive != nil && r.cfg.SyncActive()

		var (
			txBatch     ethdb.Batch
			txKeyBuf    [3 + tcommon.HashLength]byte
			tiKeyBuf    [3 + tcommon.HashLength]byte
			txScratch   []tcommon.Hash
			blockHashes []tcommon.Hash
		)
		if needTx || hasLegacyTxInfo {
			txBatch = newHotExpiryBatch(db, expiryDeleteBatchBytes)
			defer txBatch.Close()
		}
		flushTx := func() error {
			if txBatch == nil || txBatch.ValueSize() == 0 {
				return nil
			}
			if err := txBatch.Write(); err != nil {
				return err
			}
			txBatch.Reset()
			if syncActive {
				runtime.Gosched()
			}
			return nil
		}
		var chunkLo uint64 = lo
		if needSR || needBH {
			chunkCap := to - lo
			if chunkCap > expiryCleanupHashChunkBlocks {
				chunkCap = expiryCleanupHashChunkBlocks
			}
			blockHashes = make([]tcommon.Hash, 0, int(chunkCap))
			for {
				curMax := expiryCleanupMaxHashSliceCap.Load()
				if uint64(cap(blockHashes)) <= curMax {
					break
				}
				if expiryCleanupMaxHashSliceCap.CompareAndSwap(curMax, uint64(cap(blockHashes))) {
					break
				}
			}
		}
		flushHashChunk := func(cLo, cHi uint64) error {
			if !needSR && !needBH {
				return nil
			}
			if cLo > cHi {
				return nil
			}
			if needSR && len(blockHashes) > 0 {
				if err := rawdb.DeleteFrozenBlockStateRoots(db, blockHashes); err != nil {
					return err
				}
			}
			if needBH {
				if err := deleteExpiringBlockHashes(db, cLo, cHi, blockHashes); err != nil {
					return err
				}
			}
			expiryCleanupHashChunkFlushCount.Add(1)
			blockHashes = blockHashes[:0]
			if syncActive {
				runtime.Gosched()
			}
			return nil
		}
		noCopyReader, hasNoCopy := r.freezer.(interface {
			AncientNoCopy(kind string, number uint64) ([]byte, error)
		})
		for num := lo; num < to; num++ {
			if err := r.checkStopping(); err != nil {
				return err
			}
			wantTx := needTx && num >= needTxDeleteFrom
			needTxHashes := wantTx || hasLegacyTxInfo
			if !needTxHashes && !needSR && !needBH {
				continue
			}
			var rawBody []byte
			if hasNoCopy {
				rawBody, err = noCopyReader.AncientNoCopy(rawdbAncientBlocks, num)
			} else {
				rawBody, err = r.freezer.Ancient(rawdbAncientBlocks, num)
			}
			if err != nil {
				has, hasErr := r.freezer.HasAncient(rawdbAncientBlocks, num)
				if hasErr == nil && !has {
					if (needSR || needBH) && num-chunkLo+1 >= expiryCleanupHashChunkBlocks {
						if err := flushHashChunk(chunkLo, num); err != nil {
							return err
						}
						chunkLo = num + 1
					}
					continue
				}
				return fmt.Errorf("freezer: read ancient block %d before expiry: %w", num, err)
			}
			hash, txHashes, err := extractExpiryBlockIdentity(r.pauseCtx, num, rawBody, needTxHashes, txScratch)
			if err != nil {
				return fmt.Errorf("freezer: decode ancient block %d before expiry: %w", num, err)
			}
			if needTxHashes {
				txScratch = txHashes
				for _, h := range txHashes {
					if wantTx {
						if err := rawdb.DeleteTransactionIndexInto(txBatch, txKeyBuf[:], h[:]); err != nil {
							return err
						}
					}
					if hasLegacyTxInfo {
						if err := rawdb.DeleteTransactionInfoInto(txBatch, tiKeyBuf[:], h[:]); err != nil {
							return err
						}
					}
					if txBatch.ValueSize() >= expiryDeleteBatchBytes {
						if err := flushTx(); err != nil {
							return err
						}
					}
				}
			}
			if needSR || needBH {
				blockHashes = append(blockHashes, hash)
				if uint64(len(blockHashes)) >= expiryCleanupHashChunkBlocks || num-chunkLo+1 >= expiryCleanupHashChunkBlocks {
					if err := flushHashChunk(chunkLo, num); err != nil {
						return err
					}
					chunkLo = num + 1
				}
			}
		}
		if err := flushTx(); err != nil {
			return err
		}
		if needSR || needBH {
			if err := flushHashChunk(chunkLo, hi); err != nil {
				return err
			}
		}
	}
	if err := deleteBlockScopedDerivedHotRows(db, lo, hi); err != nil {
		return err
	}
	if _, err := rawdb.DeleteHotSectionBloomsBefore(db, to); err != nil {
		return err
	}
	return nil
}
