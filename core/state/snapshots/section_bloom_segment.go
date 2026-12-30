package snapshots

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	SectionBloomSegmentVersion      = 1
	sectionBloomHeaderSize          = 8 + 8 + 8 + 8 + 8 + 8
	sectionBloomIndexEntrySize      = 8 + 8 + 8 + 8
	sectionBloomMaxDecodedBytesSize = rawdb.SectionBloomByteSize
	sectionBloomETLKeySize          = 8 + 8
)

var sectionBloomMagic = [8]byte{'g', 't', 's', 'b', 'l', 'm', '1', '\n'}

type SectionBloomSegment struct {
	ref    SegmentRef
	file   *os.File
	header sectionBloomHeader
	size   uint64
}

type sectionBloomHeader struct {
	fromBlock     uint64
	toBlock       uint64
	rowCount      uint64
	indexOffset   uint64
	payloadOffset uint64
}

type sectionBloomIndexEntry struct {
	section  uint64
	bitIndex uint64
	offset   uint64
	length   uint64
}

type sectionBloomRowIterator interface {
	IterateSectionBloomRows(fromSection, toSection uint64, fn func(section, bitIndex uint64, raw []byte) error) error
}

func SectionBloomSegmentPath(fromBlock, toBlock uint64) string {
	return fmt.Sprintf("log/section-bloom-%d-%d.seg", fromBlock, toBlock)
}

func BuildSectionBloomSegmentFromDB(db ethdb.Iteratee, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return BuildSectionBloomSegmentFromDBWithOptions(db, dir, relPath, fromBlock, toBlock, RestoreETLOptions{})
}

func BuildSectionBloomSegmentFromDBWithOptions(db ethdb.Iteratee, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions) (SegmentRef, error) {
	return buildSectionBloomSegmentFromDBWithScope(db, dir, relPath, fromBlock, toBlock, opts, nil)
}

func buildSectionBloomSegmentFromDBWithScope(db ethdb.Iteratee, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions, ownerScope *pendingOutputScope) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil database")
	}
	if dir == "" {
		return SegmentRef{}, errors.New("snapshots: section bloom segment directory is empty")
	}
	if toBlock < fromBlock {
		return SegmentRef{}, fmt.Errorf("snapshots: section bloom range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if relPath == "" {
		relPath = SectionBloomSegmentPath(fromBlock, toBlock)
	}
	ref := SegmentRef{
		Dataset:   SegmentDatasetSectionBloom,
		Kind:      SegmentSectionBloom,
		FromTxNum: fromBlock,
		ToTxNum:   toBlock,
		Path:      filepath.ToSlash(relPath),
	}
	if err := validateSectionBloomRef(ref); err != nil {
		return SegmentRef{}, err
	}
	collector, err := etl.NewCollector(opts.collectorOptions())
	if err != nil {
		return SegmentRef{}, err
	}
	defer collector.Close()
	rowCount, err := collectSectionBloomRowsToETL(db, fromBlock, toBlock, collector)
	if err != nil {
		return SegmentRef{}, err
	}
	return writeSectionBloomSegmentFromETLWithScope(dir, ref, collector, rowCount, ownerScope)
}

func BuildSectionBloomSegmentFromReader(reader rawdb.SectionBloomReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return BuildSectionBloomSegmentFromReaderWithOptions(reader, dir, relPath, fromBlock, toBlock, RestoreETLOptions{})
}

func BuildSectionBloomSegmentFromReaderWithOptions(reader rawdb.SectionBloomReader, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions) (SegmentRef, error) {
	return buildSectionBloomSegmentFromReaderWithScope(reader, dir, relPath, fromBlock, toBlock, opts, nil)
}

func buildSectionBloomSegmentFromReaderWithScope(reader rawdb.SectionBloomReader, dir, relPath string, fromBlock, toBlock uint64, opts RestoreETLOptions, ownerScope *pendingOutputScope) (SegmentRef, error) {
	if reader == nil {
		return SegmentRef{}, errors.New("snapshots: nil section bloom reader")
	}
	if dir == "" {
		return SegmentRef{}, errors.New("snapshots: section bloom segment directory is empty")
	}
	if toBlock < fromBlock {
		return SegmentRef{}, fmt.Errorf("snapshots: section bloom range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if relPath == "" {
		relPath = SectionBloomSegmentPath(fromBlock, toBlock)
	}
	ref := SegmentRef{
		Dataset:   SegmentDatasetSectionBloom,
		Kind:      SegmentSectionBloom,
		FromTxNum: fromBlock,
		ToTxNum:   toBlock,
		Path:      filepath.ToSlash(relPath),
	}
	if err := validateSectionBloomRef(ref); err != nil {
		return SegmentRef{}, err
	}
	collector, err := etl.NewCollector(opts.collectorOptions())
	if err != nil {
		return SegmentRef{}, err
	}
	defer collector.Close()
	rowCount, err := collectSectionBloomRowsFromReaderToETL(reader, fromBlock, toBlock, collector)
	if err != nil {
		return SegmentRef{}, err
	}
	return writeSectionBloomSegmentFromETLWithScope(dir, ref, collector, rowCount, ownerScope)
}

func CheckSectionBloomSegment(dir string, ref SegmentRef) error {
	if err := validateSectionBloomRef(ref); err != nil {
		return err
	}
	if err := checkSegmentFileMetadata(dir, ref, false); err != nil {
		return err
	}
	file, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	header, err := readSectionBloomHeader(file)
	if err != nil {
		return err
	}
	fileSize := uint64(stat.Size())
	if err := validateSectionBloomHeader(ref, header, fileSize); err != nil {
		return err
	}
	return checkSectionBloomIndex(file, ref, header, fileSize)
}

func OpenSectionBloomSegment(dir string, ref SegmentRef) (*SectionBloomSegment, error) {
	if err := validateSectionBloomRef(ref); err != nil {
		return nil, err
	}
	file, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return nil, err
	}
	header, err := readSectionBloomHeader(file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := validateSectionBloomHeader(ref, header, uint64(stat.Size())); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &SectionBloomSegment{ref: ref, file: file, header: header, size: uint64(stat.Size())}, nil
}

func (s *SectionBloomSegment) Close() error {
	if s == nil || s.file == nil {
		return nil
	}
	return s.file.Close()
}

func (s *SectionBloomSegment) SectionBloom(section, bitIndex uint64) ([]byte, bool, error) {
	if s == nil || s.file == nil || bitIndex >= rawdb.SectionBloomBitSize {
		return nil, false, nil
	}
	if !sectionBloomRefCoversSection(s.ref, section) {
		return nil, false, nil
	}
	lo, hi := uint64(0), s.header.rowCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		entry, err := readSectionBloomIndexEntryAt(s.file, sectionBloomIndexEntryOffset(s.header, mid))
		if err != nil {
			return nil, false, err
		}
		if compareSectionBloomEntry(entry, section, bitIndex) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= s.header.rowCount {
		return nil, false, nil
	}
	entry, err := readSectionBloomIndexEntryAt(s.file, sectionBloomIndexEntryOffset(s.header, lo))
	if err != nil {
		return nil, false, err
	}
	if entry.section != section || entry.bitIndex != bitIndex {
		return nil, false, nil
	}
	raw, err := s.readSectionBloomPayload(entry)
	if err != nil {
		return nil, false, err
	}
	return raw, true, nil
}

func (s *SectionBloomSegment) IterateRows(fn func(section, bitIndex uint64, raw []byte) error) error {
	if s == nil || s.file == nil || fn == nil {
		return nil
	}
	for i := uint64(0); i < s.header.rowCount; i++ {
		entry, err := readSectionBloomIndexEntryAt(s.file, sectionBloomIndexEntryOffset(s.header, i))
		if err != nil {
			return err
		}
		raw, err := s.readSectionBloomPayload(entry)
		if err != nil {
			return err
		}
		if err := fn(entry.section, entry.bitIndex, raw); err != nil {
			return err
		}
	}
	return nil
}

func (s *SectionBloomSegment) readSectionBloomPayload(entry sectionBloomIndexEntry) ([]byte, error) {
	if s == nil || s.file == nil {
		return nil, errors.New("snapshots: nil section bloom segment")
	}
	if err := validateSectionBloomLookupEntry(s.ref, s.header, s.size, entry); err != nil {
		return nil, err
	}
	raw, err := readSectionBloomPayloadAt(s.file, entry.offset, entry.length, s.size)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func (s *SectionBloomSegment) SectionBloomBitSet(section, bitIndex uint64) ([]byte, bool, error) {
	raw, ok, err := s.SectionBloom(section, bitIndex)
	if err != nil || !ok {
		return nil, ok, err
	}
	decoded, err := rawdb.DecodeSectionBloomBitSet(raw)
	if err != nil {
		return nil, false, fmt.Errorf("snapshots: section bloom segment %q decode %d/%d: %w", s.ref.Path, section, bitIndex, err)
	}
	return decoded, true, nil
}

func (m *Manager) SectionBloom(section, bitIndex uint64) ([]byte, bool, error) {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, false, err
	}
	for _, ref := range sectionBloomRefs(manifest) {
		if !sectionBloomRefCoversSection(ref, section) {
			continue
		}
		seg, err := OpenSectionBloomSegment(m.dir, ref)
		if err != nil {
			return nil, false, err
		}
		raw, ok, lookupErr := seg.SectionBloom(section, bitIndex)
		closeErr := seg.Close()
		if lookupErr != nil {
			return nil, false, lookupErr
		}
		if closeErr != nil {
			return nil, false, closeErr
		}
		if ok {
			return raw, true, nil
		}
	}
	return nil, false, nil
}

func (m *Manager) SectionBloomBitSet(section, bitIndex uint64) ([]byte, bool, error) {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, false, err
	}
	for _, ref := range sectionBloomRefs(manifest) {
		if !sectionBloomRefCoversSection(ref, section) {
			continue
		}
		seg, err := OpenSectionBloomSegment(m.dir, ref)
		if err != nil {
			return nil, false, err
		}
		bitset, ok, lookupErr := seg.SectionBloomBitSet(section, bitIndex)
		closeErr := seg.Close()
		if lookupErr != nil {
			return nil, false, lookupErr
		}
		if closeErr != nil {
			return nil, false, closeErr
		}
		if ok {
			return bitset, true, nil
		}
	}
	return nil, false, nil
}

func (m *Manager) IterateSectionBloomRows(fromSection, toSection uint64, fn func(section, bitIndex uint64, raw []byte) error) error {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if m == nil || fn == nil {
		return nil
	}
	if toSection < fromSection {
		return fmt.Errorf("snapshots: section bloom section range [%d,%d] is inverted", fromSection, toSection)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return err
	}
	for _, ref := range sectionBloomRefs(manifest) {
		refFromSection := ref.FromTxNum / rawdb.SectionBloomBlockPerSection
		refToSection := ref.ToTxNum / rawdb.SectionBloomBlockPerSection
		if refToSection < fromSection || refFromSection > toSection {
			continue
		}
		seg, err := OpenSectionBloomSegment(m.dir, ref)
		if err != nil {
			return err
		}
		iterateErr := seg.IterateRows(func(section, bitIndex uint64, raw []byte) error {
			if section < fromSection || section > toSection {
				return nil
			}
			return fn(section, bitIndex, raw)
		})
		closeErr := seg.Close()
		if iterateErr != nil {
			return iterateErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func sectionBloomRefs(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	refs := make([]SegmentRef, 0)
	for _, ref := range manifest.Segments {
		if ref.Kind != SegmentSectionBloom || ref.normalizedDataset() != SegmentDatasetSectionBloom {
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

func collectSectionBloomRowsToETL(db ethdb.Iteratee, fromBlock, toBlock uint64, collector *etl.Collector) (uint64, error) {
	fromSection := fromBlock / rawdb.SectionBloomBlockPerSection
	toSection := toBlock / rawdb.SectionBloomBlockPerSection
	var rowCount uint64
	if err := rawdb.IterateSectionBloomRows(db, func(section, bitIndex uint64, value []byte) (bool, error) {
		if section < fromSection || section > toSection {
			return true, nil
		}
		if _, err := rawdb.DecodeSectionBloomBitSet(value); err != nil {
			return false, fmt.Errorf("snapshots: section bloom row %d/%d: decode: %w", section, bitIndex, err)
		}
		if err := collector.Put(sectionBloomETLKey(section, bitIndex), value); err != nil {
			return false, err
		}
		rowCount++
		return true, nil
	}); err != nil {
		return 0, err
	}
	return rowCount, nil
}

func collectSectionBloomRowsFromReaderToETL(reader rawdb.SectionBloomReader, fromBlock, toBlock uint64, collector *etl.Collector) (uint64, error) {
	fromSection := fromBlock / rawdb.SectionBloomBlockPerSection
	toSection := toBlock / rawdb.SectionBloomBlockPerSection
	if iterator, ok := reader.(sectionBloomRowIterator); ok {
		return collectSectionBloomRowsFromIteratorToETL(iterator, fromSection, toSection, collector)
	}
	var rowCount uint64
	for section := fromSection; ; section++ {
		for bitIndex := uint64(0); bitIndex < rawdb.SectionBloomBitSize; bitIndex++ {
			value, ok, err := reader.SectionBloom(section, bitIndex)
			if err != nil {
				return 0, err
			}
			if !ok {
				continue
			}
			if err := putSectionBloomRowToETL(collector, section, bitIndex, value); err != nil {
				return 0, err
			}
			rowCount++
		}
		if section == toSection {
			break
		}
	}
	return rowCount, nil
}

func collectSectionBloomRowsFromIteratorToETL(iterator sectionBloomRowIterator, fromSection, toSection uint64, collector *etl.Collector) (uint64, error) {
	var rowCount uint64
	if err := iterator.IterateSectionBloomRows(fromSection, toSection, func(section, bitIndex uint64, value []byte) error {
		if section < fromSection || section > toSection {
			return nil
		}
		if err := putSectionBloomRowToETL(collector, section, bitIndex, value); err != nil {
			return err
		}
		rowCount++
		return nil
	}); err != nil {
		return 0, err
	}
	return rowCount, nil
}

func putSectionBloomRowToETL(collector *etl.Collector, section, bitIndex uint64, value []byte) error {
	if bitIndex >= rawdb.SectionBloomBitSize {
		return fmt.Errorf("snapshots: section bloom row %d/%d exceeds bit index %d", section, bitIndex, rawdb.SectionBloomBitSize-1)
	}
	if _, err := rawdb.DecodeSectionBloomBitSet(value); err != nil {
		return fmt.Errorf("snapshots: section bloom row %d/%d: decode: %w", section, bitIndex, err)
	}
	return collector.Put(sectionBloomETLKey(section, bitIndex), append([]byte(nil), value...))
}

func writeSectionBloomSegmentFromETL(dir string, ref SegmentRef, collector *etl.Collector, rowCount uint64) (SegmentRef, error) {
	return writeSectionBloomSegmentFromETLWithScope(dir, ref, collector, rowCount, nil)
}

func writeSectionBloomSegmentFromETLWithScope(dir string, ref SegmentRef, collector *etl.Collector, rowCount uint64, ownerScope *pendingOutputScope) (SegmentRef, error) {
	writer, err := newSectionBloomSegmentETLWriter(dir, ref, rowCount)
	if err != nil {
		return SegmentRef{}, err
	}
	writer.ownerScope = ownerScope
	finalized := false
	defer func() {
		if !finalized {
			writer.abort()
		}
	}()
	if _, err := collector.Load(writer); err != nil {
		return SegmentRef{}, err
	}
	out, err := writer.finalize()
	if err != nil {
		return SegmentRef{}, err
	}
	finalized = true
	return out, nil
}

type sectionBloomSegmentETLWriter struct {
	dir           string
	ref           SegmentRef
	ownerScope    *pendingOutputScope
	tmp           *os.File
	tmpName       string
	header        sectionBloomHeader
	rowCount      uint64
	rowIndex      uint64
	payloadOffset uint64
	offset        uint64
}

func newSectionBloomSegmentETLWriter(dir string, ref SegmentRef, rowCount uint64) (*sectionBloomSegmentETLWriter, error) {
	indexBytes, overflow := checkedMul(rowCount, sectionBloomIndexEntrySize)
	if overflow {
		return nil, fmt.Errorf("snapshots: section bloom index entries %d overflow size", rowCount)
	}
	payloadOffset, overflow := checkedAdd(sectionBloomHeaderSize, indexBytes)
	if overflow {
		return nil, fmt.Errorf("snapshots: section bloom payload offset overflow")
	}
	if payloadOffset > math.MaxInt64 {
		return nil, fmt.Errorf("snapshots: section bloom payload offset %d overflows int64", payloadOffset)
	}
	abs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return nil, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	header := sectionBloomHeader{
		fromBlock:     ref.FromTxNum,
		toBlock:       ref.ToTxNum,
		rowCount:      rowCount,
		indexOffset:   uint64(sectionBloomHeaderSize),
		payloadOffset: payloadOffset,
	}
	if err := writeSectionBloomHeader(tmp, header); err != nil {
		return nil, err
	}
	if _, err := tmp.Seek(int64(payloadOffset), io.SeekStart); err != nil {
		return nil, err
	}
	ok = true
	return &sectionBloomSegmentETLWriter{
		dir:           dir,
		ref:           ref,
		tmp:           tmp,
		tmpName:       tmpName,
		header:        header,
		rowCount:      rowCount,
		payloadOffset: payloadOffset,
		offset:        payloadOffset,
	}, nil
}

func (w *sectionBloomSegmentETLWriter) Put(key, value []byte) error {
	if w == nil || w.tmp == nil {
		return errors.New("snapshots: nil section bloom segment ETL writer")
	}
	if w.rowIndex >= w.rowCount {
		return fmt.Errorf("snapshots: section bloom ETL row %d exceeds expected row count %d", w.rowIndex, w.rowCount)
	}
	section, bitIndex, err := parseSectionBloomETLKey(key)
	if err != nil {
		return err
	}
	if _, err := w.tmp.Write(value); err != nil {
		return err
	}
	entry := sectionBloomIndexEntry{
		section:  section,
		bitIndex: bitIndex,
		offset:   w.offset,
		length:   uint64(len(value)),
	}
	if err := writeSectionBloomIndexEntryAt(w.tmp, w.header.indexOffset+w.rowIndex*sectionBloomIndexEntrySize, entry); err != nil {
		return err
	}
	w.offset += uint64(len(value))
	w.rowIndex++
	return nil
}

func (w *sectionBloomSegmentETLWriter) Delete(key []byte) error {
	return errors.New("snapshots: section bloom segment ETL writer does not support deletes")
}

func (w *sectionBloomSegmentETLWriter) finalize() (SegmentRef, error) {
	if w == nil || w.tmp == nil {
		return SegmentRef{}, errors.New("snapshots: nil section bloom segment ETL writer")
	}
	if w.rowIndex != w.rowCount {
		return SegmentRef{}, fmt.Errorf("snapshots: section bloom ETL wrote %d rows, want %d", w.rowIndex, w.rowCount)
	}
	if err := w.tmp.Sync(); err != nil {
		return SegmentRef{}, err
	}
	if err := w.tmp.Close(); err != nil {
		return SegmentRef{}, err
	}
	w.tmp = nil
	size, checksum, err := stateDomainChangeBinaryFileMetadata(w.tmpName)
	if err != nil {
		return SegmentRef{}, err
	}
	ref := w.ref
	ref.Size = size
	ref.Checksum = checksum
	ref.Path = contentAddressedSnapshotPath(ref.Path, ref.Checksum)
	outcome, err := installImmutableSnapshotFile(w.dir, ref.Path, w.tmpName, ref.Size, ref.Checksum, w.ownerScope)
	if outcome.SrcConsumed {
		w.tmpName = ""
	}
	if err != nil {
		if w.ownerScope == nil && outcome.Created {
			reclaimUnreferencedBuiltOutcome(w.dir, nil, ref, outcome)
		}
		return SegmentRef{}, err
	}
	return ref, nil
}

func (w *sectionBloomSegmentETLWriter) abort() {
	if w == nil {
		return
	}
	if w.tmp != nil {
		_ = w.tmp.Close()
		w.tmp = nil
	}
	if w.tmpName != "" {
		_ = os.Remove(w.tmpName)
		w.tmpName = ""
	}
}

func sectionBloomETLKey(section, bitIndex uint64) []byte {
	key := make([]byte, sectionBloomETLKeySize)
	binary.BigEndian.PutUint64(key[0:8], section)
	binary.BigEndian.PutUint64(key[8:16], bitIndex)
	return key
}

func parseSectionBloomETLKey(key []byte) (uint64, uint64, error) {
	if len(key) != sectionBloomETLKeySize {
		return 0, 0, fmt.Errorf("snapshots: section bloom ETL key length %d, want %d", len(key), sectionBloomETLKeySize)
	}
	section := binary.BigEndian.Uint64(key[0:8])
	bitIndex := binary.BigEndian.Uint64(key[8:16])
	if bitIndex >= rawdb.SectionBloomBitSize {
		return 0, 0, fmt.Errorf("snapshots: section bloom ETL bit index %d exceeds %d", bitIndex, rawdb.SectionBloomBitSize-1)
	}
	return section, bitIndex, nil
}

func validateSectionBloomRef(ref SegmentRef) error {
	if err := validateSegmentRef(ref); err != nil {
		return err
	}
	if ref.Kind != SegmentSectionBloom {
		return fmt.Errorf("snapshots: expected %s segment, got %s", SegmentSectionBloom, ref.Kind)
	}
	if ref.normalizedDataset() != SegmentDatasetSectionBloom {
		return fmt.Errorf("snapshots: section bloom segment %q dataset %q, want %q", ref.Path, ref.Dataset, SegmentDatasetSectionBloom)
	}
	if err := validateSectionBloomFullSectionRange(ref); err != nil {
		return err
	}
	return nil
}

func validateSectionBloomFullSectionRange(ref SegmentRef) error {
	if ref.ToTxNum < ref.FromTxNum {
		return fmt.Errorf("snapshots: section bloom segment %q range [%d,%d] is inverted", ref.Path, ref.FromTxNum, ref.ToTxNum)
	}
	blocksPerSection := uint64(rawdb.SectionBloomBlockPerSection)
	if ref.FromTxNum%blocksPerSection != 0 {
		return fmt.Errorf("snapshots: section bloom segment %q range [%d,%d] must start on a complete %d-block section boundary",
			ref.Path, ref.FromTxNum, ref.ToTxNum, blocksPerSection)
	}
	if ref.ToTxNum == ^uint64(0) || (ref.ToTxNum+1)%blocksPerSection != 0 {
		return fmt.Errorf("snapshots: section bloom segment %q range [%d,%d] must end on a complete %d-block section boundary",
			ref.Path, ref.FromTxNum, ref.ToTxNum, blocksPerSection)
	}
	return nil
}

func validateSectionBloomHeader(ref SegmentRef, header sectionBloomHeader, fileSize uint64) error {
	if header.fromBlock != ref.FromTxNum || header.toBlock != ref.ToTxNum {
		return fmt.Errorf("snapshots: section bloom segment %q range [%d,%d], want [%d,%d]",
			ref.Path, header.fromBlock, header.toBlock, ref.FromTxNum, ref.ToTxNum)
	}
	if header.indexOffset != sectionBloomHeaderSize {
		return fmt.Errorf("snapshots: section bloom segment %q index offset %d, want %d", ref.Path, header.indexOffset, sectionBloomHeaderSize)
	}
	indexBytes, overflow := checkedMul(header.rowCount, sectionBloomIndexEntrySize)
	if overflow {
		return fmt.Errorf("snapshots: section bloom segment %q index size overflow", ref.Path)
	}
	wantPayloadOffset, overflow := checkedAdd(header.indexOffset, indexBytes)
	if overflow {
		return fmt.Errorf("snapshots: section bloom segment %q payload offset overflow", ref.Path)
	}
	if header.payloadOffset != wantPayloadOffset {
		return fmt.Errorf("snapshots: section bloom segment %q payload offset %d, want %d", ref.Path, header.payloadOffset, wantPayloadOffset)
	}
	if header.payloadOffset > fileSize {
		return fmt.Errorf("snapshots: section bloom segment %q payload offset %d exceeds size %d", ref.Path, header.payloadOffset, fileSize)
	}
	return nil
}

func checkSectionBloomIndex(file io.ReaderAt, ref SegmentRef, header sectionBloomHeader, fileSize uint64) error {
	var prev *sectionBloomIndexEntry
	expectedOffset := header.payloadOffset
	for i := uint64(0); i < header.rowCount; i++ {
		entry, err := readSectionBloomIndexEntryAt(file, sectionBloomIndexEntryOffset(header, i))
		if err != nil {
			return err
		}
		if err := validateSectionBloomLookupEntry(ref, header, fileSize, entry); err != nil {
			return fmt.Errorf("snapshots: section bloom segment %q entry %d: %w", ref.Path, i, err)
		}
		if prev != nil && compareSectionBloomEntries(*prev, entry) >= 0 {
			return fmt.Errorf("snapshots: section bloom segment %q index is not sorted", ref.Path)
		}
		end, overflow := checkedAdd(entry.offset, entry.length)
		if overflow || entry.offset != expectedOffset || end > fileSize {
			return fmt.Errorf("snapshots: section bloom segment %q entry %d payload [%d,%d] outside expected offset %d/size %d",
				ref.Path, i, entry.offset, end, expectedOffset, fileSize)
		}
		raw, err := readSectionBloomPayloadAt(file, entry.offset, entry.length, fileSize)
		if err != nil {
			return err
		}
		decoded, err := rawdb.DecodeSectionBloomBitSet(raw)
		if err != nil {
			return fmt.Errorf("snapshots: section bloom segment %q entry %d decode %d/%d: %w", ref.Path, i, entry.section, entry.bitIndex, err)
		}
		if len(decoded) > sectionBloomMaxDecodedBytesSize {
			return fmt.Errorf("snapshots: section bloom segment %q entry %d decoded bitset has %d bytes, want <= %d",
				ref.Path, i, len(decoded), sectionBloomMaxDecodedBytesSize)
		}
		cp := entry
		prev = &cp
		expectedOffset = end
	}
	if expectedOffset != fileSize {
		return fmt.Errorf("snapshots: section bloom segment %q size %d, want %d", ref.Path, fileSize, expectedOffset)
	}
	return nil
}

func validateSectionBloomLookupEntry(ref SegmentRef, header sectionBloomHeader, fileSize uint64, entry sectionBloomIndexEntry) error {
	if !sectionBloomRefCoversSection(ref, entry.section) {
		return fmt.Errorf("entry points to section %d outside source block range [%d,%d]", entry.section, ref.FromTxNum, ref.ToTxNum)
	}
	if entry.bitIndex >= rawdb.SectionBloomBitSize {
		return fmt.Errorf("entry bit index %d exceeds %d", entry.bitIndex, rawdb.SectionBloomBitSize)
	}
	if entry.length == 0 {
		return fmt.Errorf("entry has empty payload")
	}
	end, overflow := checkedAdd(entry.offset, entry.length)
	if overflow || entry.offset < header.payloadOffset || end > fileSize {
		return fmt.Errorf("entry payload [%d,%d] outside payload range [%d,%d]", entry.offset, end, header.payloadOffset, fileSize)
	}
	return nil
}

func writeSectionBloomHeader(w io.Writer, header sectionBloomHeader) error {
	var raw [sectionBloomHeaderSize]byte
	copy(raw[0:8], sectionBloomMagic[:])
	binary.BigEndian.PutUint64(raw[8:16], header.fromBlock)
	binary.BigEndian.PutUint64(raw[16:24], header.toBlock)
	binary.BigEndian.PutUint64(raw[24:32], header.rowCount)
	binary.BigEndian.PutUint64(raw[32:40], header.indexOffset)
	binary.BigEndian.PutUint64(raw[40:48], header.payloadOffset)
	_, err := w.Write(raw[:])
	return err
}

func readSectionBloomHeader(r io.Reader) (sectionBloomHeader, error) {
	var raw [sectionBloomHeaderSize]byte
	if _, err := io.ReadFull(r, raw[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return sectionBloomHeader{}, io.ErrUnexpectedEOF
		}
		return sectionBloomHeader{}, err
	}
	if headerMagic := [8]byte(raw[0:8]); headerMagic != sectionBloomMagic {
		return sectionBloomHeader{}, errors.New("snapshots: invalid section bloom segment magic")
	}
	return sectionBloomHeader{
		fromBlock:     binary.BigEndian.Uint64(raw[8:16]),
		toBlock:       binary.BigEndian.Uint64(raw[16:24]),
		rowCount:      binary.BigEndian.Uint64(raw[24:32]),
		indexOffset:   binary.BigEndian.Uint64(raw[32:40]),
		payloadOffset: binary.BigEndian.Uint64(raw[40:48]),
	}, nil
}

func writeSectionBloomIndexEntryAt(file *os.File, offset uint64, entry sectionBloomIndexEntry) error {
	var raw [sectionBloomIndexEntrySize]byte
	binary.BigEndian.PutUint64(raw[0:8], entry.section)
	binary.BigEndian.PutUint64(raw[8:16], entry.bitIndex)
	binary.BigEndian.PutUint64(raw[16:24], entry.offset)
	binary.BigEndian.PutUint64(raw[24:32], entry.length)
	_, err := file.WriteAt(raw[:], int64(offset))
	return err
}

func readSectionBloomIndexEntryAt(file io.ReaderAt, offset uint64) (sectionBloomIndexEntry, error) {
	var raw [sectionBloomIndexEntrySize]byte
	if _, err := file.ReadAt(raw[:], int64(offset)); err != nil {
		return sectionBloomIndexEntry{}, err
	}
	return sectionBloomIndexEntry{
		section:  binary.BigEndian.Uint64(raw[0:8]),
		bitIndex: binary.BigEndian.Uint64(raw[8:16]),
		offset:   binary.BigEndian.Uint64(raw[16:24]),
		length:   binary.BigEndian.Uint64(raw[24:32]),
	}, nil
}

func readSectionBloomPayloadAt(file io.ReaderAt, offset, length, fileSize uint64) ([]byte, error) {
	end, overflow := checkedAdd(offset, length)
	if overflow || end > fileSize {
		return nil, fmt.Errorf("snapshots: section bloom payload [%d,%d] exceeds segment size %d", offset, end, fileSize)
	}
	if length > uint64(^uint(0)>>1) || offset > math.MaxInt64 {
		return nil, fmt.Errorf("snapshots: section bloom payload offset=%d length=%d overflows", offset, length)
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

func sectionBloomIndexEntryOffset(header sectionBloomHeader, ordinal uint64) uint64 {
	return header.indexOffset + ordinal*sectionBloomIndexEntrySize
}

func compareSectionBloomEntries(a, b sectionBloomIndexEntry) int {
	if a.section < b.section {
		return -1
	}
	if a.section > b.section {
		return 1
	}
	return compareSectionBloomUint64(a.bitIndex, b.bitIndex)
}

func compareSectionBloomEntry(entry sectionBloomIndexEntry, section, bitIndex uint64) int {
	if entry.section < section {
		return -1
	}
	if entry.section > section {
		return 1
	}
	return compareSectionBloomUint64(entry.bitIndex, bitIndex)
}

func compareSectionBloomUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func sectionBloomRefCoversSection(ref SegmentRef, section uint64) bool {
	if ref.ToTxNum < ref.FromTxNum {
		return false
	}
	fromSection := ref.FromTxNum / rawdb.SectionBloomBlockPerSection
	toSection := ref.ToTxNum / rawdb.SectionBloomBlockPerSection
	return section >= fromSection && section <= toSection
}
