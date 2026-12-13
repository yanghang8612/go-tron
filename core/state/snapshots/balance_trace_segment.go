package snapshots

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

const (
	BalanceTraceSegmentVersion        = 1
	balanceTraceHeaderSize            = 8 + 8 + 8 + 8 + 8 + 8 + 8
	balanceTraceBlockIndexEntrySize   = 8 + 8 + 8
	balanceTraceAccountIndexEntrySize = common.AddressLength + 8 + 8
	balanceTraceAccountETLKeySize     = common.AddressLength + 8
	balanceTraceAccountETLValueSize   = 8
)

var balanceTraceMagic = [8]byte{'g', 't', 'b', 't', 'r', 'c', '1', '\n'}

type BalanceTraceSegment struct {
	ref    SegmentRef
	file   *os.File
	header balanceTraceHeader
}

type balanceTraceHeader struct {
	fromBlock          uint64
	toBlock            uint64
	blockCount         uint64
	accountCount       uint64
	blockIndexOffset   uint64
	accountIndexOffset uint64
}

type balanceTraceBlockIndexEntry struct {
	blockNum uint64
	offset   uint64
	length   uint64
}

type balanceTraceAccountIndexEntry struct {
	owner    common.Address
	blockNum uint64
	balance  int64
}

func BalanceTraceSegmentPath(fromBlock, toBlock uint64) string {
	return fmt.Sprintf("trace/balance-trace-%d-%d.seg", fromBlock, toBlock)
}

func BuildBalanceTraceSegmentFromDB(db ethdb.Iteratee, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return BuildBalanceTraceSegmentFromDBWithOptions(db, dir, relPath, fromBlock, toBlock, RestoreETLOptions{})
}

func BuildBalanceTraceSegmentFromDBWithOptions(db ethdb.Iteratee, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions) (SegmentRef, error) {
	return buildBalanceTraceSegmentFromDBWithScope(db, dir, relPath, fromBlock, toBlock, opts, nil)
}

func buildBalanceTraceSegmentFromDBWithScope(db ethdb.Iteratee, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions, ownerScope *pendingOutputScope) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil database")
	}
	if dir == "" {
		return SegmentRef{}, errors.New("snapshots: balance trace segment directory is empty")
	}
	if toBlock < fromBlock {
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if toBlock > math.MaxInt64 {
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace to-block %d exceeds int64 block number range", toBlock)
	}
	if relPath == "" {
		relPath = BalanceTraceSegmentPath(fromBlock, toBlock)
	}
	ref := SegmentRef{
		Dataset:   SegmentDatasetBalanceTrace,
		Kind:      SegmentBalanceTrace,
		FromTxNum: fromBlock,
		ToTxNum:   toBlock,
		Path:      filepath.ToSlash(relPath),
	}
	if err := validateSegmentRef(ref); err != nil {
		return SegmentRef{}, err
	}

	blockCount, err := countBalanceTraceBlockRows(db, fromBlock, toBlock)
	if err != nil {
		return SegmentRef{}, err
	}
	collector, err := etl.NewCollector(opts.collectorOptions())
	if err != nil {
		return SegmentRef{}, err
	}
	defer collector.Close()
	accountCount, err := collectBalanceTraceAccountRowsToETL(db, fromBlock, toBlock, collector)
	if err != nil {
		return SegmentRef{}, err
	}
	return writeBalanceTraceSegmentFromDB(db, dir, ref, blockCount, accountCount, collector, ownerScope)
}

func BuildBalanceTraceSegmentFromReader(reader rawdb.BalanceTraceReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return BuildBalanceTraceSegmentFromReaderWithOptions(reader, dir, relPath, fromBlock, toBlock, RestoreETLOptions{})
}

func BuildBalanceTraceSegmentFromReaderWithOptions(reader rawdb.BalanceTraceReader, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions) (SegmentRef, error) {
	return buildBalanceTraceSegmentFromReaderWithScope(reader, dir, relPath, fromBlock, toBlock, opts, nil)
}

func buildBalanceTraceSegmentFromReaderWithScope(reader rawdb.BalanceTraceReader, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions, ownerScope *pendingOutputScope) (SegmentRef, error) {
	if reader == nil {
		return SegmentRef{}, errors.New("snapshots: nil balance trace reader")
	}
	if dir == "" {
		return SegmentRef{}, errors.New("snapshots: balance trace segment directory is empty")
	}
	if toBlock < fromBlock {
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if toBlock > math.MaxInt64 {
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace to-block %d exceeds int64 block number range", toBlock)
	}
	if relPath == "" {
		relPath = BalanceTraceSegmentPath(fromBlock, toBlock)
	}
	ref := SegmentRef{
		Dataset:   SegmentDatasetBalanceTrace,
		Kind:      SegmentBalanceTrace,
		FromTxNum: fromBlock,
		ToTxNum:   toBlock,
		Path:      filepath.ToSlash(relPath),
	}
	if err := validateSegmentRef(ref); err != nil {
		return SegmentRef{}, err
	}

	collector, err := etl.NewCollector(opts.collectorOptions())
	if err != nil {
		return SegmentRef{}, err
	}
	defer collector.Close()

	var blockCount uint64
	var accountCount uint64
	for blockNum := fromBlock; ; blockNum++ {
		trace, ok, err := reader.BlockBalanceTrace(int64(blockNum))
		if err != nil {
			return SegmentRef{}, err
		}
		if ok {
			if err := validateBalanceTracePayloadBlockNumber(int64(blockNum), trace); err != nil {
				return SegmentRef{}, err
			}
			blockCount++
			touched, err := balanceTraceTouchedAccounts(trace)
			if err != nil {
				return SegmentRef{}, err
			}
			for _, owner := range touched {
				traceBlock, balance, ok, err := reader.AccountTraceAtOrBefore(owner[:], int64(blockNum))
				if err != nil {
					return SegmentRef{}, err
				}
				if !ok || traceBlock != int64(blockNum) {
					return SegmentRef{}, fmt.Errorf("snapshots: missing exact AccountTrace owner=%x block=%d for balance trace reader build", owner[:], blockNum)
				}
				if err := collector.Put(balanceTraceAccountETLKey(owner[:], blockNum), balanceTraceAccountETLValue(balance)); err != nil {
					return SegmentRef{}, err
				}
				accountCount++
			}
		}
		if blockNum == toBlock {
			break
		}
	}
	return writeBalanceTraceSegmentFromReader(reader, dir, ref, blockCount, accountCount, collector, ownerScope)
}

var balanceTracePreRenameValidate = func(absPath string, ref SegmentRef) error {
	return checkBalanceTraceSegmentFile(absPath, ref, true)
}

func CheckBalanceTraceSegment(dir string, ref SegmentRef) error {
	if err := validateBalanceTraceRef(ref); err != nil {
		return err
	}
	if err := checkSegmentFileMetadata(dir, ref, false); err != nil {
		return err
	}
	return checkBalanceTraceSegmentFile(filepath.Join(dir, ref.Path), ref, false)
}

func checkBalanceTraceSegmentFile(absPath string, ref SegmentRef, requireSize bool) error {
	if err := validateBalanceTraceRef(ref); err != nil {
		return err
	}
	file, err := os.Open(absPath)
	if err != nil {
		return err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	if !stat.Mode().IsRegular() {
		return fmt.Errorf("snapshots: balance trace segment %q is not a regular file", ref.Path)
	}
	if (requireSize || ref.Size != 0) && uint64(stat.Size()) != ref.Size {
		return fmt.Errorf("snapshots: balance trace segment %q size %d, want %d", ref.Path, stat.Size(), ref.Size)
	}
	header, err := readBalanceTraceHeader(file)
	if err != nil {
		return err
	}
	if err := validateBalanceTraceHeader(ref, header, uint64(stat.Size())); err != nil {
		return err
	}
	requiredAccounts, err := checkBalanceTraceBlockIndex(file, ref, header)
	if err != nil {
		return err
	}
	return checkBalanceTraceAccountIndex(file, ref, header, requiredAccounts)
}

func OpenBalanceTraceSegment(dir string, ref SegmentRef) (*BalanceTraceSegment, error) {
	if err := validateBalanceTraceRef(ref); err != nil {
		return nil, err
	}
	file, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return nil, err
	}
	header, err := readBalanceTraceHeader(file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := validateBalanceTraceHeader(ref, header, uint64(stat.Size())); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &BalanceTraceSegment{ref: ref, file: file, header: header}, nil
}

func (s *BalanceTraceSegment) Close() error {
	if s == nil || s.file == nil {
		return nil
	}
	return s.file.Close()
}

func (s *BalanceTraceSegment) BlockBalanceTrace(blockNum int64) (*contractpb.BlockBalanceTrace, bool, error) {
	raw, ok, err := s.blockBalanceTraceRaw(blockNum)
	if err != nil || !ok {
		return nil, ok, err
	}
	var trace contractpb.BlockBalanceTrace
	if err := proto.Unmarshal(raw, &trace); err != nil {
		return nil, false, fmt.Errorf("snapshots: decode balance trace block %d: %w", blockNum, err)
	}
	if err := validateBalanceTracePayloadBlockNumber(blockNum, &trace); err != nil {
		return &trace, true, err
	}
	return &trace, true, nil
}

func (s *BalanceTraceSegment) AccountTraceAtOrBefore(owner []byte, blockNum int64) (int64, int64, bool, error) {
	if s == nil || s.file == nil || blockNum < 0 || len(owner) != common.AddressLength {
		return 0, 0, false, nil
	}
	queryBlock := uint64(blockNum)
	if queryBlock < s.header.fromBlock {
		return 0, 0, false, nil
	}
	lo, hi := uint64(0), s.header.accountCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		entry, err := readBalanceTraceAccountIndexEntryAt(s.file, balanceTraceAccountEntryOffset(s.header, mid))
		if err != nil {
			return 0, 0, false, err
		}
		if compareBalanceTraceAccountEntry(entry, owner, queryBlock) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= s.header.accountCount {
		return 0, 0, false, nil
	}
	entry, err := readBalanceTraceAccountIndexEntryAt(s.file, balanceTraceAccountEntryOffset(s.header, lo))
	if err != nil {
		return 0, 0, false, err
	}
	if !bytes.Equal(entry.owner[:], owner) || entry.blockNum > queryBlock {
		return 0, 0, false, nil
	}
	return int64(entry.blockNum), entry.balance, true, nil
}

func (m *Manager) BlockBalanceTrace(blockNum int64) (*contractpb.BlockBalanceTrace, bool, error) {
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, false, err
	}
	if blockNum < 0 {
		return nil, false, nil
	}
	queryBlock := uint64(blockNum)
	for _, ref := range balanceTraceRefs(manifest) {
		if queryBlock < ref.FromTxNum || queryBlock > ref.ToTxNum {
			continue
		}
		seg, err := OpenBalanceTraceSegment(m.dir, ref)
		if err != nil {
			return nil, false, err
		}
		trace, ok, lookupErr := seg.BlockBalanceTrace(blockNum)
		closeErr := seg.Close()
		if lookupErr != nil {
			return nil, false, lookupErr
		}
		if closeErr != nil {
			return nil, false, closeErr
		}
		if ok {
			return trace, true, nil
		}
	}
	return nil, false, nil
}

func (m *Manager) AccountTraceAtOrBefore(owner []byte, blockNum int64) (int64, int64, bool, error) {
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return 0, 0, false, err
	}
	for _, ref := range balanceTraceRefs(manifest) {
		if blockNum >= 0 && uint64(blockNum) < ref.FromTxNum {
			continue
		}
		seg, err := OpenBalanceTraceSegment(m.dir, ref)
		if err != nil {
			return 0, 0, false, err
		}
		traceBlock, balance, ok, lookupErr := seg.AccountTraceAtOrBefore(owner, blockNum)
		closeErr := seg.Close()
		if lookupErr != nil {
			return 0, 0, false, lookupErr
		}
		if closeErr != nil {
			return 0, 0, false, closeErr
		}
		if ok {
			return traceBlock, balance, true, nil
		}
	}
	return 0, 0, false, nil
}

func balanceTraceRefs(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	refs := make([]SegmentRef, 0)
	for _, ref := range manifest.Segments {
		if ref.Kind != SegmentBalanceTrace || ref.normalizedDataset() != SegmentDatasetBalanceTrace {
			continue
		}
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].ToTxNum != refs[j].ToTxNum {
			return refs[i].ToTxNum > refs[j].ToTxNum
		}
		if refs[i].FromTxNum != refs[j].FromTxNum {
			return refs[i].FromTxNum > refs[j].FromTxNum
		}
		return refs[i].Path < refs[j].Path
	})
	return refs
}

func countBalanceTraceBlockRows(db ethdb.Iteratee, fromBlock, toBlock uint64) (uint64, error) {
	var blockCount uint64
	if err := rawdb.IterateBlockBalanceTraceRows(db, int64(fromBlock), int64(toBlock), func(_ int64, _ []byte) (bool, error) {
		blockCount++
		return true, nil
	}); err != nil {
		return 0, err
	}
	return blockCount, nil
}

func collectBalanceTraceAccountRowsToETL(db ethdb.Iteratee, fromBlock, toBlock uint64, collector *etl.Collector) (uint64, error) {
	if collector == nil {
		return 0, errors.New("snapshots: nil balance trace account ETL collector")
	}
	var accountCount uint64
	if err := rawdb.IterateAccountTraceRows(db, int64(fromBlock), int64(toBlock), func(owner []byte, blockNum int64, balance int64) (bool, error) {
		if len(owner) != common.AddressLength {
			return false, fmt.Errorf("snapshots: account trace owner length %d, want %d", len(owner), common.AddressLength)
		}
		if blockNum < 0 {
			return false, fmt.Errorf("snapshots: negative account trace block %d", blockNum)
		}
		if err := collector.Put(balanceTraceAccountETLKey(owner, uint64(blockNum)), balanceTraceAccountETLValue(balance)); err != nil {
			return false, err
		}
		accountCount++
		return true, nil
	}); err != nil {
		return 0, err
	}
	return accountCount, nil
}

func writeBalanceTraceSegmentFromDB(db ethdb.Iteratee, dir string, ref SegmentRef, blockCount, accountCount uint64, accountCollector *etl.Collector, ownerScope *pendingOutputScope) (SegmentRef, error) {
	return writeBalanceTraceSegment(dir, ref, blockCount, accountCount, accountCollector, ownerScope, func(fn func(uint64, []byte) error) error {
		return rawdb.IterateBlockBalanceTraceRows(db, int64(ref.FromTxNum), int64(ref.ToTxNum), func(blockNum int64, raw []byte) (bool, error) {
			if blockNum < 0 {
				return false, fmt.Errorf("snapshots: negative balance trace block %d", blockNum)
			}
			if err := fn(uint64(blockNum), raw); err != nil {
				return false, err
			}
			return true, nil
		})
	})
}

func writeBalanceTraceSegmentFromReader(reader rawdb.BalanceTraceReader, dir string, ref SegmentRef, blockCount, accountCount uint64, accountCollector *etl.Collector, ownerScope *pendingOutputScope) (SegmentRef, error) {
	return writeBalanceTraceSegment(dir, ref, blockCount, accountCount, accountCollector, ownerScope, func(fn func(uint64, []byte) error) error {
		for blockNum := ref.FromTxNum; ; blockNum++ {
			trace, ok, err := reader.BlockBalanceTrace(int64(blockNum))
			if err != nil {
				return err
			}
			if ok {
				if err := validateBalanceTracePayloadBlockNumber(int64(blockNum), trace); err != nil {
					return err
				}
				raw, err := proto.Marshal(trace)
				if err != nil {
					return fmt.Errorf("snapshots: marshal balance trace block %d: %w", blockNum, err)
				}
				if err := fn(blockNum, raw); err != nil {
					return err
				}
			}
			if blockNum == ref.ToTxNum {
				break
			}
		}
		return nil
	})
}

func writeBalanceTraceSegment(dir string, ref SegmentRef, blockCount, accountCount uint64, accountCollector *etl.Collector, ownerScope *pendingOutputScope, iterateBlocks func(func(uint64, []byte) error) error) (SegmentRef, error) {
	if accountCollector == nil {
		return SegmentRef{}, errors.New("snapshots: nil balance trace account ETL collector")
	}
	if iterateBlocks == nil {
		return SegmentRef{}, errors.New("snapshots: nil balance trace block iterator")
	}
	blockIndexBytes, overflow := checkedMul(blockCount, balanceTraceBlockIndexEntrySize)
	if overflow {
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace block index entries %d overflow size", blockCount)
	}
	blockPayloadOffset, overflow := checkedAdd(balanceTraceHeaderSize, blockIndexBytes)
	if overflow {
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace block payload offset overflow")
	}
	abs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return SegmentRef{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	header := balanceTraceHeader{
		fromBlock:        ref.FromTxNum,
		toBlock:          ref.ToTxNum,
		blockCount:       blockCount,
		accountCount:     accountCount,
		blockIndexOffset: uint64(balanceTraceHeaderSize),
	}
	if err := writeBalanceTraceHeader(tmp, header); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if _, err := tmp.Seek(int64(blockPayloadOffset), io.SeekStart); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	var blockOrdinal uint64
	var prevBlock uint64
	if err := iterateBlocks(func(num uint64, raw []byte) error {
		if blockOrdinal > 0 && num <= prevBlock {
			return fmt.Errorf("snapshots: balance trace blocks are not strictly increasing")
		}
		if num < ref.FromTxNum || num > ref.ToTxNum {
			return fmt.Errorf("snapshots: balance trace block %d outside [%d,%d]", num, ref.FromTxNum, ref.ToTxNum)
		}
		offset, err := tmp.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		if _, err := tmp.Write(raw); err != nil {
			return err
		}
		entry := balanceTraceBlockIndexEntry{
			blockNum: num,
			offset:   uint64(offset),
			length:   uint64(len(raw)),
		}
		if err := writeBalanceTraceBlockIndexEntryAt(tmp, header.blockIndexOffset+blockOrdinal*balanceTraceBlockIndexEntrySize, entry); err != nil {
			return err
		}
		prevBlock = num
		blockOrdinal++
		return nil
	}); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if blockOrdinal != blockCount {
		_ = tmp.Close()
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace block rows %d, want %d", blockOrdinal, blockCount)
	}
	accountOffset, err := tmp.Seek(0, io.SeekCurrent)
	if err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	header.accountIndexOffset = uint64(accountOffset)
	accountWriter := &balanceTraceAccountIndexETLWriter{
		file:         tmp,
		header:       header,
		accountCount: accountCount,
	}
	if _, err := accountCollector.Load(accountWriter); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if accountWriter.accountOrdinal != accountCount {
		_ = tmp.Close()
		return SegmentRef{}, fmt.Errorf("snapshots: balance trace account rows %d, want %d", accountWriter.accountOrdinal, accountCount)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := writeBalanceTraceHeader(tmp, header); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Close(); err != nil {
		return SegmentRef{}, err
	}

	size, checksum, err := stateDomainChangeBinaryFileMetadata(tmpName)
	if err != nil {
		return SegmentRef{}, err
	}
	ref.Size = size
	ref.Checksum = checksum
	ref.Path = contentAddressedSnapshotPath(ref.Path, ref.Checksum)
	// Validate the exclusively owned temporary file BEFORE renaming into the
	// content-addressed destination so transient validation errors never remove
	// or corrupt an already-active shared balance-trace file.
	if err := balanceTracePreRenameValidate(tmpName, ref); err != nil {
		return SegmentRef{}, fmt.Errorf("snapshots: validate balance trace segment %q: %w", ref.Path, err)
	}
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, tmpName, ref.Size, ref.Checksum, ownerScope); err != nil {
		if outcome.Created {
			if ownerScope == nil && !hasPendingSnapshotBuild(dir) {
				reclaimUnreferencedBuiltOutcome(dir, nil, ref, outcome)
			}
			return ref, err
		}
		return SegmentRef{}, err
	}
	return ref, nil
}

func balanceTraceTouchedAccounts(trace *contractpb.BlockBalanceTrace) ([]common.Address, error) {
	if trace == nil {
		return nil, nil
	}
	touched := make(map[common.Address]struct{})
	for _, txTrace := range trace.GetTransactionBalanceTrace() {
		if txTrace == nil {
			continue
		}
		for _, op := range txTrace.GetOperation() {
			if op == nil {
				continue
			}
			addr := op.GetAddress()
			if len(addr) != common.AddressLength {
				return nil, fmt.Errorf("snapshots: malformed balance trace address length %d, want %d", len(addr), common.AddressLength)
			}
			touched[common.BytesToAddress(addr)] = struct{}{}
		}
	}
	out := make([]common.Address, 0, len(touched))
	for owner := range touched {
		out = append(out, owner)
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i][:], out[j][:]) < 0
	})
	return out, nil
}

type balanceTraceAccountIndexETLWriter struct {
	file           *os.File
	header         balanceTraceHeader
	accountCount   uint64
	accountOrdinal uint64
	prevAccount    *balanceTraceAccountIndexEntry
}

func (w *balanceTraceAccountIndexETLWriter) Put(key, value []byte) error {
	if w == nil || w.file == nil {
		return errors.New("snapshots: nil balance trace account ETL writer")
	}
	if w.accountOrdinal >= w.accountCount {
		return fmt.Errorf("snapshots: balance trace account ETL row %d exceeds expected row count %d", w.accountOrdinal, w.accountCount)
	}
	entry, err := balanceTraceAccountEntryFromETLKeyValue(key, value)
	if err != nil {
		return err
	}
	if entry.blockNum < w.header.fromBlock || entry.blockNum > w.header.toBlock {
		return fmt.Errorf("snapshots: balance trace account ETL row points to block %d outside [%d,%d]", entry.blockNum, w.header.fromBlock, w.header.toBlock)
	}
	if w.prevAccount != nil && compareBalanceTraceAccountEntries(*w.prevAccount, entry) >= 0 {
		return fmt.Errorf("snapshots: balance trace account ETL rows are not strictly sorted")
	}
	if err := writeBalanceTraceAccountIndexEntry(w.file, entry); err != nil {
		return err
	}
	prev := entry
	w.prevAccount = &prev
	w.accountOrdinal++
	return nil
}

func (w *balanceTraceAccountIndexETLWriter) Delete(key []byte) error {
	return errors.New("snapshots: balance trace account ETL writer does not support deletes")
}

func validateBalanceTraceRef(ref SegmentRef) error {
	if err := validateSegmentRef(ref); err != nil {
		return err
	}
	if ref.Kind != SegmentBalanceTrace {
		return fmt.Errorf("snapshots: expected %s segment, got %s", SegmentBalanceTrace, ref.Kind)
	}
	if ref.normalizedDataset() != SegmentDatasetBalanceTrace {
		return fmt.Errorf("snapshots: balance trace segment %q dataset %q, want %q", ref.Path, ref.Dataset, SegmentDatasetBalanceTrace)
	}
	return nil
}

func validateBalanceTracePayloadBlockNumber(blockNum int64, trace *contractpb.BlockBalanceTrace) error {
	if trace == nil {
		return errors.New("snapshots: nil BlockBalanceTrace")
	}
	if id := trace.GetBlockIdentifier(); id != nil && id.GetNumber() != blockNum {
		return fmt.Errorf("snapshots: balance trace payload number %d does not match requested block %d", id.GetNumber(), blockNum)
	}
	return nil
}

func validateBalanceTraceHeader(ref SegmentRef, header balanceTraceHeader, fileSize uint64) error {
	if header.fromBlock != ref.FromTxNum || header.toBlock != ref.ToTxNum {
		return fmt.Errorf("snapshots: balance trace segment %q range [%d,%d], want [%d,%d]",
			ref.Path, header.fromBlock, header.toBlock, ref.FromTxNum, ref.ToTxNum)
	}
	if header.blockIndexOffset != balanceTraceHeaderSize {
		return fmt.Errorf("snapshots: balance trace segment %q block index offset %d, want %d", ref.Path, header.blockIndexOffset, balanceTraceHeaderSize)
	}
	blockIndexBytes, overflow := checkedMul(header.blockCount, balanceTraceBlockIndexEntrySize)
	if overflow {
		return fmt.Errorf("snapshots: balance trace segment %q block index size overflow", ref.Path)
	}
	minAccountOffset, overflow := checkedAdd(header.blockIndexOffset, blockIndexBytes)
	if overflow {
		return fmt.Errorf("snapshots: balance trace segment %q account offset overflow", ref.Path)
	}
	if header.accountIndexOffset < minAccountOffset || header.accountIndexOffset > fileSize {
		return fmt.Errorf("snapshots: balance trace segment %q account index offset %d outside [%d,%d]",
			ref.Path, header.accountIndexOffset, minAccountOffset, fileSize)
	}
	accountBytes, overflow := checkedMul(header.accountCount, balanceTraceAccountIndexEntrySize)
	if overflow {
		return fmt.Errorf("snapshots: balance trace segment %q account index size overflow", ref.Path)
	}
	expectedSize, overflow := checkedAdd(header.accountIndexOffset, accountBytes)
	if overflow {
		return fmt.Errorf("snapshots: balance trace segment %q size overflow", ref.Path)
	}
	if expectedSize != fileSize {
		return fmt.Errorf("snapshots: balance trace segment %q size %d, want %d", ref.Path, fileSize, expectedSize)
	}
	return nil
}

type balanceTraceAccountRequirement struct {
	owner    common.Address
	blockNum uint64
}

func checkBalanceTraceBlockIndex(file io.ReaderAt, ref SegmentRef, header balanceTraceHeader) (map[balanceTraceAccountRequirement]struct{}, error) {
	requiredAccounts := make(map[balanceTraceAccountRequirement]struct{})
	var prev uint64
	for i := uint64(0); i < header.blockCount; i++ {
		entry, err := readBalanceTraceBlockIndexEntryAt(file, header.blockIndexOffset+i*balanceTraceBlockIndexEntrySize)
		if err != nil {
			return nil, err
		}
		if entry.blockNum < ref.FromTxNum || entry.blockNum > ref.ToTxNum {
			return nil, fmt.Errorf("snapshots: balance trace segment %q block index entry %d points to block %d outside [%d,%d]",
				ref.Path, i, entry.blockNum, ref.FromTxNum, ref.ToTxNum)
		}
		if i > 0 && entry.blockNum <= prev {
			return nil, fmt.Errorf("snapshots: balance trace segment %q block index is not sorted", ref.Path)
		}
		if err := validateBalanceTracePayloadBounds(header, entry); err != nil {
			return nil, fmt.Errorf("snapshots: balance trace segment %q block %d: %w", ref.Path, entry.blockNum, err)
		}
		raw, err := readBalanceTracePayloadAt(file, entry.offset, entry.length, header.accountIndexOffset)
		if err != nil {
			return nil, err
		}
		var trace contractpb.BlockBalanceTrace
		if err := proto.Unmarshal(raw, &trace); err != nil {
			return nil, fmt.Errorf("snapshots: decode balance trace block %d: %w", entry.blockNum, err)
		}
		if err := validateBalanceTracePayloadBlockNumber(int64(entry.blockNum), &trace); err != nil {
			return nil, fmt.Errorf("snapshots: balance trace segment %q block %d: %w", ref.Path, entry.blockNum, err)
		}
		for _, txTrace := range trace.GetTransactionBalanceTrace() {
			if txTrace == nil {
				continue
			}
			for _, op := range txTrace.GetOperation() {
				if op == nil {
					continue
				}
				addr := op.GetAddress()
				if len(addr) != common.AddressLength {
					return nil, fmt.Errorf("snapshots: balance trace segment %q block %d operation address length %d, want %d",
						ref.Path, entry.blockNum, len(addr), common.AddressLength)
				}
				requiredAccounts[balanceTraceAccountRequirement{
					owner:    common.BytesToAddress(addr),
					blockNum: entry.blockNum,
				}] = struct{}{}
			}
		}
		prev = entry.blockNum
	}
	return requiredAccounts, nil
}

func checkBalanceTraceAccountIndex(file io.ReaderAt, ref SegmentRef, header balanceTraceHeader, required map[balanceTraceAccountRequirement]struct{}) error {
	var prev *balanceTraceAccountIndexEntry
	for i := uint64(0); i < header.accountCount; i++ {
		entry, err := readBalanceTraceAccountIndexEntryAt(file, balanceTraceAccountEntryOffset(header, i))
		if err != nil {
			return err
		}
		if entry.blockNum < ref.FromTxNum || entry.blockNum > ref.ToTxNum {
			return fmt.Errorf("snapshots: balance trace segment %q account entry %d points to block %d outside [%d,%d]",
				ref.Path, i, entry.blockNum, ref.FromTxNum, ref.ToTxNum)
		}
		if prev != nil && compareBalanceTraceAccountEntries(*prev, entry) >= 0 {
			return fmt.Errorf("snapshots: balance trace segment %q account index is not sorted", ref.Path)
		}
		cp := entry
		prev = &cp
		delete(required, balanceTraceAccountRequirement{owner: entry.owner, blockNum: entry.blockNum})
	}
	for missing := range required {
		return fmt.Errorf("snapshots: balance trace segment %q missing account index owner=%x block=%d for block trace operation",
			ref.Path, missing.owner[:], missing.blockNum)
	}
	return nil
}

func validateBalanceTracePayloadBounds(header balanceTraceHeader, entry balanceTraceBlockIndexEntry) error {
	blockIndexBytes, overflow := checkedMul(header.blockCount, balanceTraceBlockIndexEntrySize)
	if overflow {
		return fmt.Errorf("block index size overflow")
	}
	payloadStart, overflow := checkedAdd(header.blockIndexOffset, blockIndexBytes)
	if overflow {
		return fmt.Errorf("payload start overflow")
	}
	end, overflow := checkedAdd(entry.offset, entry.length)
	if overflow || entry.offset < payloadStart || end > header.accountIndexOffset {
		return fmt.Errorf("payload [%d,%d] outside payload section [%d,%d]", entry.offset, end, payloadStart, header.accountIndexOffset)
	}
	return nil
}

func writeBalanceTraceHeader(w io.Writer, header balanceTraceHeader) error {
	var raw [balanceTraceHeaderSize]byte
	copy(raw[0:8], balanceTraceMagic[:])
	binary.BigEndian.PutUint64(raw[8:16], header.fromBlock)
	binary.BigEndian.PutUint64(raw[16:24], header.toBlock)
	binary.BigEndian.PutUint64(raw[24:32], header.blockCount)
	binary.BigEndian.PutUint64(raw[32:40], header.accountCount)
	binary.BigEndian.PutUint64(raw[40:48], header.blockIndexOffset)
	binary.BigEndian.PutUint64(raw[48:56], header.accountIndexOffset)
	_, err := w.Write(raw[:])
	return err
}

func readBalanceTraceHeader(r io.Reader) (balanceTraceHeader, error) {
	var raw [balanceTraceHeaderSize]byte
	if _, err := io.ReadFull(r, raw[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return balanceTraceHeader{}, io.ErrUnexpectedEOF
		}
		return balanceTraceHeader{}, err
	}
	if headerMagic := [8]byte(raw[0:8]); headerMagic != balanceTraceMagic {
		return balanceTraceHeader{}, errors.New("snapshots: invalid balance trace segment magic")
	}
	return balanceTraceHeader{
		fromBlock:          binary.BigEndian.Uint64(raw[8:16]),
		toBlock:            binary.BigEndian.Uint64(raw[16:24]),
		blockCount:         binary.BigEndian.Uint64(raw[24:32]),
		accountCount:       binary.BigEndian.Uint64(raw[32:40]),
		blockIndexOffset:   binary.BigEndian.Uint64(raw[40:48]),
		accountIndexOffset: binary.BigEndian.Uint64(raw[48:56]),
	}, nil
}

func writeBalanceTraceBlockIndexEntryAt(file *os.File, offset uint64, entry balanceTraceBlockIndexEntry) error {
	var raw [balanceTraceBlockIndexEntrySize]byte
	binary.BigEndian.PutUint64(raw[0:8], entry.blockNum)
	binary.BigEndian.PutUint64(raw[8:16], entry.offset)
	binary.BigEndian.PutUint64(raw[16:24], entry.length)
	_, err := file.WriteAt(raw[:], int64(offset))
	return err
}

func readBalanceTraceBlockIndexEntryAt(file io.ReaderAt, offset uint64) (balanceTraceBlockIndexEntry, error) {
	var raw [balanceTraceBlockIndexEntrySize]byte
	if _, err := file.ReadAt(raw[:], int64(offset)); err != nil {
		return balanceTraceBlockIndexEntry{}, err
	}
	return balanceTraceBlockIndexEntry{
		blockNum: binary.BigEndian.Uint64(raw[0:8]),
		offset:   binary.BigEndian.Uint64(raw[8:16]),
		length:   binary.BigEndian.Uint64(raw[16:24]),
	}, nil
}

func readBalanceTracePayloadAt(file io.ReaderAt, offset, length, maxEnd uint64) ([]byte, error) {
	end, overflow := checkedAdd(offset, length)
	if overflow || end > maxEnd {
		return nil, fmt.Errorf("snapshots: balance trace payload [%d,%d] exceeds segment bound %d", offset, end, maxEnd)
	}
	if length > uint64(^uint(0)>>1) || offset > math.MaxInt64 {
		return nil, fmt.Errorf("snapshots: balance trace payload offset=%d length=%d overflows", offset, length)
	}
	out := make([]byte, int(length))
	if len(out) == 0 {
		return out, nil
	}
	if _, err := file.ReadAt(out, int64(offset)); err != nil {
		return nil, err
	}
	return out, nil
}

func writeBalanceTraceAccountIndexEntry(w io.Writer, entry balanceTraceAccountIndexEntry) error {
	var raw [balanceTraceAccountIndexEntrySize]byte
	copy(raw[0:common.AddressLength], entry.owner[:])
	binary.BigEndian.PutUint64(raw[common.AddressLength:common.AddressLength+8], entry.blockNum)
	binary.BigEndian.PutUint64(raw[common.AddressLength+8:], uint64(entry.balance))
	_, err := w.Write(raw[:])
	return err
}

func readBalanceTraceAccountIndexEntryAt(file io.ReaderAt, offset uint64) (balanceTraceAccountIndexEntry, error) {
	var raw [balanceTraceAccountIndexEntrySize]byte
	if _, err := file.ReadAt(raw[:], int64(offset)); err != nil {
		return balanceTraceAccountIndexEntry{}, err
	}
	var owner common.Address
	copy(owner[:], raw[0:common.AddressLength])
	return balanceTraceAccountIndexEntry{
		owner:    owner,
		blockNum: binary.BigEndian.Uint64(raw[common.AddressLength : common.AddressLength+8]),
		balance:  int64(binary.BigEndian.Uint64(raw[common.AddressLength+8:])),
	}, nil
}

func balanceTraceAccountEntryOffset(header balanceTraceHeader, ordinal uint64) uint64 {
	return header.accountIndexOffset + ordinal*balanceTraceAccountIndexEntrySize
}

func compareBalanceTraceAccountEntries(a, b balanceTraceAccountIndexEntry) int {
	if cmp := bytes.Compare(a.owner[:], b.owner[:]); cmp != 0 {
		return cmp
	}
	return compareBalanceTraceUint64(balanceTraceAccountBlockSuffix(a.blockNum), balanceTraceAccountBlockSuffix(b.blockNum))
}

func compareBalanceTraceAccountEntry(entry balanceTraceAccountIndexEntry, owner []byte, blockNum uint64) int {
	if cmp := bytes.Compare(entry.owner[:], owner); cmp != 0 {
		return cmp
	}
	return compareBalanceTraceUint64(balanceTraceAccountBlockSuffix(entry.blockNum), balanceTraceAccountBlockSuffix(blockNum))
}

func compareBalanceTraceUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func balanceTraceAccountBlockSuffix(blockNum uint64) uint64 {
	const longMax uint64 = 0x7FFFFFFFFFFFFFFF
	return blockNum ^ longMax
}

func balanceTraceAccountETLKey(owner []byte, blockNum uint64) []byte {
	key := make([]byte, balanceTraceAccountETLKeySize)
	copy(key[0:common.AddressLength], owner)
	binary.BigEndian.PutUint64(key[common.AddressLength:], balanceTraceAccountBlockSuffix(blockNum))
	return key
}

func balanceTraceAccountETLValue(balance int64) []byte {
	value := make([]byte, balanceTraceAccountETLValueSize)
	binary.BigEndian.PutUint64(value, uint64(balance))
	return value
}

func balanceTraceAccountEntryFromETLKeyValue(key, value []byte) (balanceTraceAccountIndexEntry, error) {
	if len(key) != balanceTraceAccountETLKeySize {
		return balanceTraceAccountIndexEntry{}, fmt.Errorf("snapshots: balance trace account ETL key length %d, want %d", len(key), balanceTraceAccountETLKeySize)
	}
	if len(value) != balanceTraceAccountETLValueSize {
		return balanceTraceAccountIndexEntry{}, fmt.Errorf("snapshots: balance trace account ETL value length %d, want %d", len(value), balanceTraceAccountETLValueSize)
	}
	var owner common.Address
	copy(owner[:], key[0:common.AddressLength])
	blockSuffix := binary.BigEndian.Uint64(key[common.AddressLength:])
	return balanceTraceAccountIndexEntry{
		owner:    owner,
		blockNum: balanceTraceAccountBlockSuffix(blockSuffix),
		balance:  int64(binary.BigEndian.Uint64(value)),
	}, nil
}
