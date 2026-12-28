package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const fusedTransactionIndexETLBufferBytes = 32 << 20

var (
	v2ReconcileSyncDir                 = syncDir
	openTransactionIndexStoreForReload = OpenTransactionIndexStore
)

// V2MigrationOptions controls direct publication of immutable Zstd V2 segments.
// SegmentBlocks bounds temporary disk use and FrameBlocks controls random-read
// amplification. Mainnet measurement selected 64 records per frame and 65,536
// records per segment.
type V2MigrationOptions struct {
	// CooperativeYield optionally yields publication locks at bounded windows.
	CooperativeYield *V2CooperativeYield
	Tables           []string
	SegmentBlocks    uint64
	FrameBlocks      uint32
	MaxSegments      uint64
	// CompressionWorkers bounds independent frame encoders; zero uses the CPU
	// default (at most eight), and one preserves the serial frame encoder.
	CompressionWorkers int
	// PreparationWorkers explicitly opts into parallel Transform calls over
	// owned input records. Zero/one retain serial Source/Transform semantics.
	PreparationWorkers int
	// TimeBudget is a soft wall-clock limit checked only between published segments.
	TimeBudget time.Duration
	Online     bool
	Context    context.Context
	// Progress reports migration checkpoints.
	Progress func(V2MigrationProgress)
	// Source and SourceHead supply canonical hot rows for direct V2 publication.
	// Source is required; V1-to-V2 migration has been removed.
	Source     func(kind string, number uint64) ([]byte, error)
	SourceHead uint64
	// SourceReturnsOwned opts out of defensive bytes.Clone copies in MigrateV2
	// when Source is non-nil and every table kind returns freshly allocated,
	// exclusively owned byte slices that are never reused across reads.
	SourceReturnsOwned bool
	// Transform optionally rewrites a row before compression. body is the
	// corresponding source bodies row when kind == "tx_infos", and nil for other
	// tables. It must be deterministic because verification invokes it again.
	// It runs concurrently only when PreparationWorkers is explicitly above one.
	Transform func(kind string, number uint64, data, body []byte) ([]byte, error)
	// TransactionIndexEntries enables fused immutable transaction-index construction.
	TransactionIndexEntries        func(number uint64, body []byte) ([]TransactionIndexEntry, error)
	TransactionIndexPrefixBits     uint32
	TransactionIndexETLTempDir     string
	TransactionIndexETLBufferBytes int
	// AllowRestoreAlignmentBridge permits publishing one verified bridge segment
	// [start, start+SegmentBlocks) from an unaligned snapshot-restored head to
	// the next configured segment boundary (requires MaxSegments == 1 and
	// SourceHead == start + SegmentBlocks).
	AllowRestoreAlignmentBridge bool
	// BeforeTransactionIndexPublish is an optional prerequisite hook running
	// after the V2 manifest is durable and before the tx-index manifest is published.
	BeforeTransactionIndexPublish func() error
}

type V2MigrationProgress struct {
	Stage         string
	Table         string
	Segment       uint64
	Start         uint64
	End           uint64
	Rows          uint64
	Head          uint64
	Elapsed       time.Duration
	PhysicalBytes uint64
}

type V2MigrationResult struct {
	Start                       uint64
	End                         uint64
	Head                        uint64
	Segments                    uint64
	FrameBlocks                 uint32
	SegmentBlocks               uint64
	PhysicalBytesBefore         uint64
	PhysicalBytesAfter          uint64
	TransactionIndexRuns        uint64
	TransactionIndexRows        uint64
	TransactionIndexSpilledRuns uint64
	Elapsed                     time.Duration
	BudgetExhausted             bool
}

// publishDirectV2BatchLocked publishes [start, start+count) as one immutable V2
// segment family from an in-memory batch (used by ModifyAncients). Caller must
// hold tailMutation, v2Migrate, and writeLock.
func (f *Freezer) publishDirectV2BatchLocked(start, count uint64, frameBlocks uint32, tables []string, source func(string, uint64) ([]byte, error)) (resultErr error) {
	if _, err := v2ValidatedFrameCount(start, count, frameBlocks); err != nil {
		return err
	}
	base := filepath.Join(f.datadir, "v2")
	defer func() {
		if resultErr != nil {
			f.v2OrphanTempsDirty.Store(true)
		}
	}()
	tableSet := f.configuredTableSet()
	f.v2Mu.RLock()
	v2TableErr := validateV2StoreTableSet(f.v2, tableSet)
	f.v2Mu.RUnlock()
	if v2TableErr != nil {
		return v2TableErr
	}
	manifest := v2Manifest{
		Version:     v2Version,
		Start:       start,
		Count:       count,
		FrameBlocks: frameBlocks,
		Tables:      make(map[string]string, len(tables)),
	}
	var unpublished []string
	cleanupUnpublished := func() {
		if len(unpublished) == 0 {
			return
		}
		referenced, err := durableV2ManifestSegmentPaths(base)
		if err != nil {
			return
		}
		for _, path := range unpublished {
			if _, ok := referenced[filepath.Clean(path)]; ok {
				continue
			}
			_ = os.Remove(path)
		}
	}
	ctx := context.Background()
	for _, kind := range tables {
		name := v2SegmentName(start, count)
		path := filepath.Join(base, kind, name)
		read := func(number uint64) ([]byte, error) {
			return source(kind, number)
		}
		if err := writeV2TableSegmentWithCheckpoint(path, kind, start, count, frameBlocks, read, read, 1, count, nil); err != nil {
			if _, statErr := os.Stat(path); statErr == nil {
				unpublished = append(unpublished, path)
			}
			cleanupUnpublished()
			return fmt.Errorf("write ancient V2 %s segment %d: %w", kind, start, err)
		}
		unpublished = append(unpublished, path)
		if err := verifyV2SegmentWithCheckpoint(ctx, path, kind, start, count, read, nil); err != nil {
			cleanupUnpublished()
			return err
		}
		manifest.Tables[kind] = name
	}
	endMigratePub, pubGateErr := f.beginV2MigratePublication()
	if pubGateErr != nil {
		cleanupUnpublished()
		return pubGateErr
	}
	defer endMigratePub()

	end := start + count
	installedTailBefore := f.V2Tail()
	f.mutationGeneration.Add(1)
	wasPending := f.hasUnresolvedV2Publication()
	f.v2PublishPending.Store(true)
	renamed, pubErr := publishV2ManifestWithRenamed(base, manifest)
	if pubErr != nil {
		f.v2OrphanTempsDirty.Store(true)
		if !renamed && !wasPending && f.v2DurableCoverage.Load() <= f.V2Coverage() {
			if active, _, _ := f.getPendingTailAdvance(); !active {
				f.clearPendingV2Publication()
			}
		}
		if !renamed {
			cleanupUnpublished()
		}
		return fmt.Errorf("publish ancient V2 segment %d: %w", start, pubErr)
	}
	f.recordDurableV2Coverage(end)
	if err := verifyV2PublishedManifestAndPayloads(base, manifest, installedTailBefore, start, true); err != nil {
		return fmt.Errorf("verify published ancient V2 after segment %d: %w", start, err)
	}
	if err := f.installV2ManifestStateIncremental(manifest, nil, nil, nil, transactionIndexManifestRun{}, end, true); err != nil {
		return fmt.Errorf("install ancient V2 after segment %d: %w", start, err)
	}
	f.clearPendingV2Publication()
	f.mutationGeneration.Add(1)
	return nil
}

func (f *Freezer) MigrateV2(options V2MigrationOptions) (result V2MigrationResult, resultErr error) {
	if options.Source == nil {
		return result, errors.New("ancient V2: direct source is required (legacy V1 migration has been removed)")
	}
	f.v2BuildMu.Lock()
	defer f.v2BuildMu.Unlock()
	f.tailMutation.Lock()
	tailLocked := true
	v2MigrateLocked, writeLocked := false, false
	defer func() {
		if writeLocked {
			f.writeLock.Unlock()
		}
		if v2MigrateLocked {
			f.v2Migrate.Unlock()
		}
		if tailLocked {
			f.tailMutation.Unlock()
		}
	}()
	f.v2Migrate.Lock()
	v2MigrateLocked = true
	f.writeLock.Lock()
	writeLocked = true

	if err := f.withRecoveryCheckReadLock(writeLocked, nil); err != nil {
		return result, err
	}
	if options.CooperativeYield != nil && (options.CooperativeYield.Due == nil || options.CooperativeYield.Yield == nil) {
		return result, errors.New("ancient V2: cooperative yield requires both hooks")
	}
	if f.readonly {
		return result, errReadOnly
	}
	if len(options.Tables) == 0 {
		return result, fmt.Errorf("ancient V2: no tables selected")
	}
	options.Tables = append([]string(nil), options.Tables...)
	if len(options.Tables) != len(f.tables) {
		return result, fmt.Errorf("ancient V2: all %d freezer tables must be selected", len(f.tables))
	}
	if options.SegmentBlocks == 0 {
		options.SegmentBlocks = v2DefaultSegments
	}
	if options.FrameBlocks == 0 {
		options.FrameBlocks = v2DefaultFrames
	}
	if options.Context == nil {
		options.Context = context.Background()
	}
	if !options.Online {
		return result, errors.New("ancient V2: direct source requires online publication")
	}
	if options.SegmentBlocks%uint64(options.FrameBlocks) != 0 {
		return result, fmt.Errorf("ancient V2: segment blocks %d must be divisible by frame blocks %d", options.SegmentBlocks, options.FrameBlocks)
	}
	if _, err := v2ValidatedFrameCount(0, options.SegmentBlocks, options.FrameBlocks); err != nil {
		return result, err
	}
	for _, kind := range options.Tables {
		if _, ok := f.tables[kind]; !ok {
			return result, fmt.Errorf("ancient V2: unknown table %s", kind)
		}
	}
	for kind := range f.tables {
		found := false
		for _, selected := range options.Tables {
			if selected == kind {
				found = true
				break
			}
		}
		if !found {
			return result, fmt.Errorf("ancient V2: freezer table %s is not selected", kind)
		}
	}
	tableSet := f.configuredTableSet()
	f.v2Mu.RLock()
	v2TableErr := validateV2StoreTableSet(f.v2, tableSet)
	f.v2Mu.RUnlock()
	if v2TableErr != nil {
		return result, v2TableErr
	}

	started := time.Now()
	start := f.V2Coverage()
	recoveredDirectSegments := uint64(0)
	if !f.canAppendV2DirectLocked(start) {
		return result, fmt.Errorf("ancient V2: direct append at %d requires matching head and coverage", start)
	}
	recoveredEnd, recovered, err := f.recoverPublishedDirectV2(options, start)
	if err != nil {
		return result, err
	}
	if recovered {
		indexRuns, indexRows := f.transactionIndexRangeStats(start, recoveredEnd)
		if options.SourceHead == recoveredEnd || options.MaxSegments == 1 {
			return V2MigrationResult{
				Start:                start,
				End:                  recoveredEnd,
				Head:                 options.SourceHead,
				Segments:             1,
				FrameBlocks:          options.FrameBlocks,
				SegmentBlocks:        options.SegmentBlocks,
				PhysicalBytesBefore:  f.selectedPhysicalBytes(options.Tables, writeLocked),
				PhysicalBytesAfter:   f.selectedPhysicalBytes(options.Tables, writeLocked),
				Elapsed:              time.Since(started),
				TransactionIndexRuns: indexRuns,
				TransactionIndexRows: indexRows,
			}, nil
		}
		result.Start = start
		result.End = recoveredEnd
		result.Segments = 1
		result.TransactionIndexRuns = indexRuns
		result.TransactionIndexRows = indexRows
		start = recoveredEnd
		recoveredDirectSegments = 1
	}
	if recoveredDirectSegments == 0 {
		result.Start = start
	}
	result.FrameBlocks = options.FrameBlocks
	result.SegmentBlocks = options.SegmentBlocks
	result.PhysicalBytesBefore = f.selectedPhysicalBytes(options.Tables, writeLocked)

	if !f.canAppendV2DirectLocked(start) {
		return result, fmt.Errorf("ancient V2: direct append at %d requires matching head and coverage", start)
	}
	head := options.SourceHead
	if head <= start {
		return result, fmt.Errorf("ancient V2: direct source head %d must exceed coverage %d", head, start)
	}
	result.Head = head
	var target uint64
	if options.AllowRestoreAlignmentBridge {
		if options.MaxSegments != 1 || head < start || head-start != options.SegmentBlocks {
			return result, fmt.Errorf("ancient V2: restore alignment bridge requires exact single segment [%d,%d), got head=%d maxSegments=%d", start, start+options.SegmentBlocks, head, options.MaxSegments)
		}
		target = head
	} else {
		target = head / options.SegmentBlocks * options.SegmentBlocks
		if start > target || start%options.SegmentBlocks != 0 {
			return result, fmt.Errorf("ancient V2 coverage %d is not aligned to target %d", start, target)
		}
	}
	base := filepath.Join(f.datadir, "v2")
	if f.v2OrphanTempsDirty.Load() {
		if removeOrphanV2Temps(base) {
			f.v2OrphanTempsDirty.Store(false)
		}
	}
	defer func() {
		if resultErr != nil {
			f.v2OrphanTempsDirty.Store(true)
		}
	}()
	generation := f.mutationGeneration.Load()
	var checkpoint func() error
	if options.CooperativeYield != nil {
		checkpoint = func() error {
			dueHistory := options.CooperativeYield.Due != nil && options.CooperativeYield.Due()
			dueForeground := !dueHistory &&
				options.CooperativeYield.ForegroundShouldYield != nil &&
				options.CooperativeYield.ForegroundYield != nil &&
				options.CooperativeYield.ForegroundShouldYield()
			if !dueHistory && !dueForeground {
				return options.Context.Err()
			}
			f.writeLock.Unlock()
			writeLocked = false
			f.v2Migrate.Unlock()
			v2MigrateLocked = false
			f.tailMutation.Unlock()
			tailLocked = false
			var yieldErr error
			if dueHistory {
				yieldErr = options.CooperativeYield.Yield(options.Context)
			} else {
				yieldErr = options.CooperativeYield.ForegroundYield(options.Context)
			}
			f.tailMutation.Lock()
			tailLocked = true
			f.v2Migrate.Lock()
			v2MigrateLocked = true
			f.writeLock.Lock()
			writeLocked = true
			if yieldErr != nil {
				return yieldErr
			}
			if f.closed.Load() {
				return errClosed
			}
			if err := f.checkRecoveryErr(); err != nil {
				return err
			}
			if err := options.Context.Err(); err != nil {
				return err
			}
			if f.mutationGeneration.Load() != generation || f.hasUnresolvedV2Publication() || !f.canAppendV2DirectLocked(start) {
				return errV2LayoutChanged
			}
			return nil
		}
	}
	sourceReader := options.Source
	transactionIndexCoverage := f.TransactionIndexCoverage()
	for start < target && (options.MaxSegments == 0 || result.Segments < options.MaxSegments) {
		if result.Segments > 0 && options.TimeBudget > 0 && time.Since(started) >= options.TimeBudget {
			result.BudgetExhausted = true
			break
		}
		if err := options.Context.Err(); err != nil {
			return result, err
		}
		segmentStarted := time.Now()
		count := options.SegmentBlocks
		if _, err := v2ValidatedFrameCount(start, count, options.FrameBlocks); err != nil {
			return result, err
		}
		manifest := v2Manifest{
			Version:     v2Version,
			Start:       start,
			Count:       count,
			FrameBlocks: options.FrameBlocks,
			Tables:      make(map[string]string, len(options.Tables)),
		}
		if options.Transform != nil {
			manifest.TxInfoIDsCompacted = true
		}
		var unpublished []string
		buildTransactionIndex := options.TransactionIndexEntries != nil && transactionIndexCoverage == start
		var transactionIndexCollector *etl.Collector
		if buildTransactionIndex {
			tempDir := options.TransactionIndexETLTempDir
			if tempDir == "" {
				tempDir = filepath.Join(f.datadir, transactionIndexDirectoryName, "etl")
			}
			if _, err := etl.CleanupStaleCollectors(tempDir); err != nil {
				return result, fmt.Errorf("clean fused transaction-index ETL scratch: %w", err)
			}
			bufferBytes := options.TransactionIndexETLBufferBytes
			if bufferBytes <= 0 {
				bufferBytes = fusedTransactionIndexETLBufferBytes
			}
			var err error
			transactionIndexCollector, err = etl.NewCollector(etl.Options{TempDir: tempDir, BufferLimit: bufferBytes})
			if err != nil {
				return result, fmt.Errorf("create fused transaction-index ETL collector: %w", err)
			}
			defer func() {
				if transactionIndexCollector != nil {
					_ = transactionIndexCollector.Close()
				}
			}()
		}
		cleanupUnpublished := func() {
			if len(unpublished) == 0 {
				return
			}
			referenced, err := durableV2ManifestSegmentPaths(base)
			if err != nil {
				return
			}
			for _, path := range unpublished {
				if _, ok := referenced[filepath.Clean(path)]; ok {
					continue
				}
				_ = os.Remove(path)
			}
		}
		for _, kind := range options.Tables {
			if options.CooperativeYield != nil && options.CooperativeYield.Phase != nil {
				options.CooperativeYield.Phase("writing")
			}
			name := v2SegmentName(start, count)
			path := filepath.Join(base, kind, name)
			lastProgress := time.Now()
			readSource := func(number uint64) ([]byte, error) {
				data, err := options.Source(kind, number)
				if err != nil {
					return nil, fmt.Errorf("read ancient V2 source %s[%d]: %w", kind, number, err)
				}
				return data, nil
			}
			readPrepared := func(number uint64) ([]byte, error) {
				data, err := readSource(number)
				if err != nil {
					return nil, err
				}
				return f.transformV2MigrationRecord(options, kind, number, data, sourceReader)
			}
			var prepared *v2PreparedReader
			windowRecords := count
			if options.CooperativeYield != nil {
				windowRecords = max(uint64(options.FrameBlocks), v2CooperativeRecords/uint64(options.FrameBlocks)*uint64(options.FrameBlocks))
			}
			skipSourceClone := options.Source != nil && options.SourceReturnsOwned
			if options.PreparationWorkers > 1 && options.Transform != nil && kind != "state_roots" {
				readPrepared = func(number uint64) ([]byte, error) {
					if prepared == nil || number == prepared.end {
						windowCount := min(windowRecords, start+count-number)
						prepared = newV2PreparedReader(options.Context, number, windowCount, options.PreparationWorkers,
							func(number uint64) ([]byte, []byte, error) {
								data, err := readSource(number)
								if err != nil {
									return nil, nil, err
								}
								// Copy before any other source read unless the source
								// guarantees freshly owned slices across kinds/calls.
								if !skipSourceClone {
									data = bytes.Clone(data)
								}
								var body []byte
								if kind == "tx_infos" {
									body, err = sourceReader("bodies", number)
									if err != nil {
										return nil, nil, err
									}
									if !skipSourceClone {
										body = bytes.Clone(body)
									}
								}
								return data, body, nil
							}, func(number uint64, data, body []byte) ([]byte, error) {
								return options.Transform(kind, number, data, body)
							})
					}
					return prepared.Read(number)
				}
			}
			readForWrite := func(number uint64) ([]byte, error) {
				if err := options.Context.Err(); err != nil {
					return nil, err
				}
				data, err := readPrepared(number)
				if err != nil {
					return nil, err
				}
				if buildTransactionIndex && kind == "bodies" {
					entries, err := options.TransactionIndexEntries(number, data)
					if err != nil {
						return nil, fmt.Errorf("collect transaction index for body %d: %w", number, err)
					}
					for _, entry := range entries {
						entry := entry
						if err := transactionIndexCollector.PutEncoded(40, 0, func(key, _ []byte) {
							copy(key[:32], entry.Hash[:])
							binary.BigEndian.PutUint64(key[32:], entry.Location)
						}); err != nil {
							return nil, err
						}
					}
				}
				if options.Progress != nil && time.Since(lastProgress) >= 30*time.Second {
					progress := V2MigrationProgress{
						Stage:   "writing",
						Table:   kind,
						Segment: result.Segments + 1,
						Start:   start,
						End:     start + count,
						Rows:    number - start + 1,
						Head:    head,
						Elapsed: time.Since(segmentStarted),
					}
					if writeLocked {
						f.writeLock.Unlock()
						writeLocked = false
					}
					if v2MigrateLocked {
						f.v2Migrate.Unlock()
						v2MigrateLocked = false
					}
					if tailLocked {
						f.tailMutation.Unlock()
						tailLocked = false
					}
					options.Progress(progress)
					f.tailMutation.Lock()
					tailLocked = true
					f.v2Migrate.Lock()
					v2MigrateLocked = true
					f.writeLock.Lock()
					writeLocked = true
					lastProgress = time.Now()
					if f.closed.Load() {
						return nil, errClosed
					}
					if err := f.checkRecoveryErr(); err != nil {
						return nil, err
					}
					if err := options.Context.Err(); err != nil {
						return nil, err
					}
					if f.mutationGeneration.Load() != generation || f.hasUnresolvedV2Publication() || !f.canAppendV2DirectLocked(start) {
						return nil, errV2LayoutChanged
					}
				}
				return data, nil
			}
			var readExpectedCalls uint64
			readExpected := func(number uint64) ([]byte, error) {
				if checkpoint != nil && readExpectedCalls&15 == 0 {
					if err := checkpoint(); err != nil {
						return nil, err
					}
				}
				readExpectedCalls++
				data, err := readSource(number)
				if err != nil {
					return nil, err
				}
				return f.transformV2MigrationRecord(options, kind, number, data, sourceReader)
			}
			writeErr := func() error {
				defer func() {
					if prepared != nil {
						prepared.Close()
					}
				}()
				return writeV2TableSegmentWithCheckpoint(path, kind, start, count, options.FrameBlocks, readForWrite, readExpected, options.CompressionWorkers, windowRecords, checkpoint)
			}()
			if writeErr != nil {
				if _, statErr := os.Stat(path); statErr == nil {
					unpublished = append(unpublished, path)
				}
				cleanupUnpublished()
				return result, fmt.Errorf("write ancient V2 %s segment %d: %w", kind, start, writeErr)
			}
			unpublished = append(unpublished, path)
			if options.CooperativeYield != nil && options.CooperativeYield.Phase != nil {
				options.CooperativeYield.Phase("verification")
			}
			if err := verifyV2SegmentWithCheckpoint(options.Context, path, kind, start, count, readExpected, checkpoint); err != nil {
				cleanupUnpublished()
				return result, err
			}
			manifest.Tables[kind] = name
		}
		if options.CooperativeYield != nil && options.CooperativeYield.Phase != nil {
			options.CooperativeYield.Phase("index")
		}
		var transactionIndexResult TransactionIndexBuildResult
		if buildTransactionIndex {
			path := TransactionIndexRunPath(f.datadir, start, start+count)
			var err error
			transactionIndexResult, _, err = buildOrRecoverTransactionIndexRun(options.Context, path, start, start+count, options.TransactionIndexPrefixBits, transactionIndexCollector)
			if err != nil {
				cleanupUnpublished()
				return result, fmt.Errorf("build fused transaction index [%d,%d): %w", start, start+count, err)
			}
			if transactionIndexResult.Rows != transactionIndexCollector.Stats().Collected {
				cleanupUnpublished()
				return result, fmt.Errorf("build fused transaction index [%d,%d): wrote %d rows from %d collected entries", start, start+count, transactionIndexResult.Rows, transactionIndexCollector.Stats().Collected)
			}
			result.TransactionIndexSpilledRuns += uint64(transactionIndexCollector.Stats().SpilledRuns)
			if err := transactionIndexCollector.Close(); err != nil {
				cleanupUnpublished()
				return result, fmt.Errorf("close fused transaction-index ETL collector: %w", err)
			}
			transactionIndexCollector = nil
		}
		if options.CooperativeYield != nil && options.CooperativeYield.Phase != nil {
			options.CooperativeYield.Phase("commit")
		}
		endMigratePub, pubGateErr := f.beginV2MigratePublication()
		if pubGateErr != nil {
			cleanupUnpublished()
			return result, pubGateErr
		}
		end := start + count
		if err := func() error {
			defer endMigratePub()
			manifestRenamed := false
			if err := f.withRecoveryCheckReadLock(writeLocked, func() error {
				if f.hasUnresolvedV2Publication() {
					return errV2LayoutChanged
				}
				if f.mutationGeneration.Load() != generation || !f.canAppendV2DirectLocked(start) {
					return errV2LayoutChanged
				}
				f.v2Mu.RLock()
				err := validateV2StoreTableSet(f.v2, tableSet)
				f.v2Mu.RUnlock()
				if err != nil {
					return err
				}
				if len(manifest.Tables) != len(tableSet) {
					return fmt.Errorf("ancient V2 candidate manifest at %d has %d tables, want %d", manifest.Start, len(manifest.Tables), len(tableSet))
				}
				for kind := range tableSet {
					if name, ok := manifest.Tables[kind]; !ok || name == "" {
						return fmt.Errorf("ancient V2 candidate manifest at %d is missing table %s", manifest.Start, kind)
					}
				}
				wasPending := f.hasUnresolvedV2Publication()
				f.v2PublishPending.Store(true)
				renamed, pubErr := publishV2ManifestWithRenamed(base, manifest)
				manifestRenamed = renamed
				if pubErr != nil {
					f.v2OrphanTempsDirty.Store(true)
					if !renamed && !wasPending && f.v2DurableCoverage.Load() <= f.V2Coverage() {
						if active, _, _ := f.getPendingTailAdvance(); !active {
							f.clearPendingV2Publication()
						}
					}
					return pubErr
				}
				return nil
			}); err != nil {
				if errors.Is(err, errV2LayoutChanged) || !manifestRenamed {
					cleanupUnpublished()
				}
				if errors.Is(err, errV2LayoutChanged) {
					return err
				}
				return fmt.Errorf("publish ancient V2 segment %d: %w", start, err)
			}
			f.recordDurableV2Coverage(end)
			installedTailBefore := f.V2Tail()
			var (
				canAppendTxIndex    bool
				appendTxIndexTarget *TransactionIndexStore
				expectedTxTail      uint64
				expectedTxRuns      []transactionIndexManifestRun
			)
			if buildTransactionIndex {
				txBase := filepath.Join(f.datadir, transactionIndexDirectoryName)
				var (
					liveTxStore *TransactionIndexStore
					liveTxTail  uint64
					liveTxCov   uint64
				)
				f.v2Mu.RLock()
				liveTxStore = f.txIndex
				if liveTxStore != nil {
					liveTxTail = liveTxStore.Tail()
					liveTxCov = liveTxStore.Coverage()
					expectedTxTail = liveTxTail
					expectedTxRuns = append([]transactionIndexManifestRun(nil), liveTxStore.manifestRuns...)
				}
				f.v2Mu.RUnlock()
				if options.BeforeTransactionIndexPublish != nil {
					if err := options.BeforeTransactionIndexPublish(); err != nil {
						return fmt.Errorf("publish fused transaction index [%d,%d): prerequisite: %w", start, end, err)
					}
				}
				if liveTxStore != nil && (liveTxCov > 0 || liveTxTail > 0) {
					if err := validateSelectedTransactionIndexStore(f.datadir, liveTxStore); err != nil {
						return fmt.Errorf("publish fused transaction index [%d,%d): persisted manifest diverged from live store: %w", start, end, err)
					}
				} else {
					diskManifest, mErr := readTransactionIndexManifest(txBase)
					if mErr == nil {
						if vErr := validateTransactionIndexManifest(diskManifest); vErr != nil {
							return fmt.Errorf("publish fused transaction index [%d,%d): invalid persisted manifest: %w", start, end, vErr)
						}
						if diskManifest.TailBlock != 0 || len(diskManifest.Runs) != 0 {
							return fmt.Errorf("publish fused transaction index [%d,%d): persisted manifest [%d, runs=%d) conflicts with empty live store", start, end, diskManifest.TailBlock, len(diskManifest.Runs))
						}
					} else if !errors.Is(mErr, os.ErrNotExist) {
						return fmt.Errorf("publish fused transaction index [%d,%d): inspect persisted manifest: %w", start, end, mErr)
					}
				}
				if liveTxStore != nil && liveTxCov == start {
					canAppendTxIndex = true
					appendTxIndexTarget = liveTxStore
				}
				if err := f.withRecoveryCheckReadLock(writeLocked, func() error {
					return PublishTransactionIndexRun(f.datadir, transactionIndexResult)
				}); err != nil {
					return fmt.Errorf("publish fused transaction index [%d,%d): %w", start, end, err)
				}
				postManifest, postErr := readTransactionIndexManifest(txBase)
				if postErr != nil {
					return fmt.Errorf("verify published fused transaction index [%d,%d): %w", start, end, postErr)
				}
				if vErr := validateTransactionIndexManifest(postManifest); vErr != nil {
					return fmt.Errorf("verify published fused transaction index [%d,%d): %w", start, end, vErr)
				}
				wantRun := transactionIndexManifestRunForResult(transactionIndexResult)
				if postManifest.TailBlock != expectedTxTail || len(postManifest.Runs) != len(expectedTxRuns)+1 {
					return fmt.Errorf("verify published fused transaction index [%d,%d): manifest tail=%d runs=%d != expected tail=%d runs=%d",
						start, end, postManifest.TailBlock, len(postManifest.Runs), expectedTxTail, len(expectedTxRuns)+1)
				}
				for i := range expectedTxRuns {
					if postManifest.Runs[i] != expectedTxRuns[i] {
						return fmt.Errorf("verify published fused transaction index [%d,%d): retained run %d diverged after publish", start, end, i)
					}
				}
				if postManifest.Runs[len(expectedTxRuns)] != wantRun {
					return fmt.Errorf("verify published fused transaction index [%d,%d): published run %+v != expected %+v", start, end, postManifest.Runs[len(expectedTxRuns)], wantRun)
				}
				result.TransactionIndexRuns++
				result.TransactionIndexRows += transactionIndexResult.Rows
				transactionIndexCoverage = end
				f.recordDurableTxIndexCoverage(end)
			}
			if err := verifyV2PublishedManifestAndPayloads(base, manifest, installedTailBefore, start, true); err != nil {
				return fmt.Errorf("verify published ancient V2 after segment %d: %w", start, err)
			}
			var (
				newIndex   *TransactionIndexStore
				appendRun  *TransactionIndexRun
				appendDecl transactionIndexManifestRun
			)
			if buildTransactionIndex {
				if canAppendTxIndex {
					openedRun, err := OpenTransactionIndexRun(transactionIndexResult.Path)
					if err != nil {
						return fmt.Errorf("prepare transaction index run after segment %d: %w", start, err)
					}
					appendRun = openedRun
					appendDecl = transactionIndexManifestRunForResult(transactionIndexResult)
				} else {
					openedIndex, err := OpenTransactionIndexStore(f.datadir)
					if err != nil {
						return fmt.Errorf("prepare transaction index after segment %d: %w", start, err)
					}
					if err := validateReplacementTxIndex("prepare fused transaction index", openedIndex, f.TransactionIndexTail(), end, end); err != nil {
						_ = openedIndex.Close()
						return err
					}
					newIndex = openedIndex
				}
			}
			if err := f.withRecoveryCheckReadLock(writeLocked, func() error {
				return f.installV2ManifestStateIncremental(manifest, newIndex, appendTxIndexTarget, appendRun, appendDecl, end, true)
			}); err != nil {
				if appendRun != nil {
					_ = appendRun.Close()
				}
				if newIndex != nil {
					_ = newIndex.Close()
				}
				return fmt.Errorf("install ancient V2 after segment %d: %w", start, err)
			}
			f.clearPendingV2Publication()
			return nil
		}(); err != nil {
			return result, err
		}
		start = end
		result.End = end
		result.Segments++
		generation = f.mutationGeneration.Load()
		if options.Progress != nil {
			progress := V2MigrationProgress{
				Stage:         "complete",
				Segment:       result.Segments,
				Start:         manifest.Start,
				End:           end,
				Head:          head,
				Elapsed:       time.Since(segmentStarted),
				PhysicalBytes: f.selectedPhysicalBytes(options.Tables, writeLocked),
			}
			if writeLocked {
				f.writeLock.Unlock()
				writeLocked = false
			}
			if v2MigrateLocked {
				f.v2Migrate.Unlock()
				v2MigrateLocked = false
			}
			if tailLocked {
				f.tailMutation.Unlock()
				tailLocked = false
			}
			options.Progress(progress)
			f.tailMutation.Lock()
			tailLocked = true
			f.v2Migrate.Lock()
			v2MigrateLocked = true
			f.writeLock.Lock()
			writeLocked = true
			if f.closed.Load() {
				return result, errClosed
			}
			if err := f.withRecoveryCheckReadLock(writeLocked, nil); err != nil {
				return result, err
			}
			if f.mutationGeneration.Load() != generation || f.hasUnresolvedV2Publication() || !f.canAppendV2DirectLocked(start) {
				return result, errV2LayoutChanged
			}
			generation = f.mutationGeneration.Load()
		}
	}
	if result.End == 0 {
		result.End = result.Start
	}
	result.PhysicalBytesAfter = f.selectedPhysicalBytes(options.Tables, writeLocked)
	result.Elapsed = time.Since(started)
	return result, nil
}

var errRecoveredTransactionIndexMismatch = errors.New("recovered transaction index run does not match current source")

func verifyRecoveredTransactionIndexRunMatchesIterator(
	ctx context.Context,
	run *TransactionIndexRun,
	expectedRows uint64,
	iterate TransactionIndexIterator,
	onEntry func(TransactionIndexEntry) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		hasBucket  bool
		curPrefix  uint32
		curIdx     int
		curRows    int
		v4Suffixes []uint64
		locData    []byte
		blockBits  uint32
		ordBits    uint32
		matched    uint64
	)
	loadBucket := func(prefix uint32) error {
		if hasBucket {
			if prefix < curPrefix || curIdx != curRows {
				return errRecoveredTransactionIndexMismatch
			}
		}
		var err error
		v4Suffixes, locData, blockBits, ordBits, err = run.readEncodedV4Bucket(prefix)
		if err != nil {
			return err
		}
		curRows = len(v4Suffixes)
		curPrefix = prefix
		curIdx = 0
		hasBucket = true
		return nil
	}

	err := iterate(func(entry TransactionIndexEntry) error {
		if matched&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		prefix, wantFP := transactionIndexV4PrefixSuffix(entry.Hash, run.prefixBits)
		if !hasBucket || prefix != curPrefix {
			if err := loadBucket(prefix); err != nil {
				return err
			}
		}
		if curIdx >= curRows {
			return errRecoveredTransactionIndexMismatch
		}
		gotFP := v4Suffixes[curIdx]
		gotLoc, locErr := run.decodeV3Location(locData, curIdx, blockBits, ordBits)
		if locErr != nil {
			return errRecoveredTransactionIndexMismatch
		}
		if gotFP != wantFP || gotLoc != entry.Location {
			return errRecoveredTransactionIndexMismatch
		}
		if onEntry != nil {
			if err := onEntry(entry); err != nil {
				return err
			}
		}
		curIdx++
		matched++
		return nil
	})
	if err != nil {
		return err
	}
	if hasBucket && curIdx != curRows {
		return fmt.Errorf("%w: bucket %d consumed %d of %d rows", errRecoveredTransactionIndexMismatch, curPrefix, curIdx, curRows)
	}
	if matched != expectedRows {
		return fmt.Errorf("%w: matched %d rows from %d expected entries", errRecoveredTransactionIndexMismatch, matched, expectedRows)
	}
	return nil
}

func verifyRecoveredTransactionIndexRunMatchesCollector(
	ctx context.Context,
	run *TransactionIndexRun,
	start, end, expectedRows uint64,
	collector *etl.Collector,
	onEntry func(TransactionIndexEntry) error,
) error {
	iterate := func(yield func(TransactionIndexEntry) error) error {
		var (
			seen     bool
			previous [32]byte
		)
		_, err := collector.Iterate(func(key, _ []byte) error {
			if len(key) != 40 {
				return fmt.Errorf("fused transaction-index ETL key length %d, want 40", len(key))
			}
			var entry TransactionIndexEntry
			copy(entry.Hash[:], key[:32])
			entry.Location = binary.BigEndian.Uint64(key[32:])
			if seen && bytes.Equal(previous[:], entry.Hash[:]) {
				return fmt.Errorf("duplicate transaction hash %x in ancient V2 range [%d,%d)", entry.Hash, start, end)
			}
			previous = entry.Hash
			seen = true
			return yield(entry)
		})
		return err
	}
	return verifyRecoveredTransactionIndexRunMatchesIterator(ctx, run, expectedRows, iterate, onEntry)
}

func removeUnpublishedTransactionIndexRun(path string) error {
	txBase := filepath.Dir(filepath.Dir(path))
	manifest, err := readTransactionIndexManifest(txBase)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect transaction index manifest before replacing %q: %w", path, err)
	}
	if err == nil {
		baseName := filepath.Base(path)
		for _, run := range manifest.Runs {
			if run.File == baseName {
				return fmt.Errorf("transaction index run %q is referenced by published manifest", path)
			}
		}
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale uncommitted transaction index run %q: %w", path, err)
	}
	return nil
}

// BuildOrRecoverTransactionIndexRun verifies any existing uncommitted run at
// path against collector's entries and ensures the runs directory is synced.
func BuildOrRecoverTransactionIndexRun(
	ctx context.Context,
	path string,
	start, end uint64,
	prefixBits uint32,
	collector *etl.Collector,
	onEntry func(TransactionIndexEntry) error,
	onReset func(),
) (TransactionIndexBuildResult, bool, error) {
	expectedRows := collector.Stats().Collected
	configuredMax := prefixBits
	if configuredMax == 0 {
		configuredMax = transactionIndexDefaultPrefixBits
	}
	prefixBits = AdaptiveTransactionIndexPrefixBits(expectedRows, prefixBits)
	needReplace := false
	if run, err := OpenTransactionIndexRun(path); err == nil {
		canRecover := run.StartBlock() == start && run.EndBlock() == end && run.PrefixBits() <= configuredMax && run.Rows() == expectedRows
		if canRecover {
			if err := run.VerifyContext(ctx); err != nil {
				_ = run.Close()
				if ctx != nil && ctx.Err() != nil {
					return TransactionIndexBuildResult{}, false, ctx.Err()
				}
				canRecover = false
			}
		}
		if canRecover {
			matchErr := verifyRecoveredTransactionIndexRunMatchesCollector(ctx, run, start, end, expectedRows, collector, onEntry)
			if matchErr == nil {
				syncErr := v2ReconcileSyncDir(filepath.Dir(path))
				res := TransactionIndexBuildResult{Path: path, Rows: run.Rows(), StartBlock: start, EndBlock: end, PrefixBits: run.PrefixBits(), FileBytes: run.Size()}
				_ = run.Close()
				if syncErr != nil {
					return TransactionIndexBuildResult{}, false, fmt.Errorf("sync recovered transaction index runs directory: %w", syncErr)
				}
				return res, true, nil
			}
			_ = run.Close()
			if !errors.Is(matchErr, errRecoveredTransactionIndexMismatch) {
				return TransactionIndexBuildResult{}, false, matchErr
			}
			if onReset != nil {
				onReset()
			}
			needReplace = true
		} else {
			_ = run.Close()
			needReplace = true
		}
	} else if !os.IsNotExist(err) {
		if ctx != nil && ctx.Err() != nil {
			return TransactionIndexBuildResult{}, false, ctx.Err()
		}
		needReplace = true
	}
	if needReplace {
		if err := removeUnpublishedTransactionIndexRun(path); err != nil {
			return TransactionIndexBuildResult{}, false, err
		}
	}
	result, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
		Context:    ctx,
		PrefixBits: prefixBits,
		StartBlock: start,
		EndBlock:   end,
		Iterate: func(yield func(TransactionIndexEntry) error) error {
			var previous [32]byte
			seen := false
			_, err := collector.Iterate(func(key, _ []byte) error {
				if len(key) != 40 {
					return fmt.Errorf("fused transaction-index ETL key length %d, want 40", len(key))
				}
				var entry TransactionIndexEntry
				copy(entry.Hash[:], key[:32])
				entry.Location = binary.BigEndian.Uint64(key[32:])
				if seen && bytes.Equal(previous[:], entry.Hash[:]) {
					return fmt.Errorf("duplicate transaction hash %x in ancient V2 range [%d,%d)", entry.Hash, start, end)
				}
				previous = entry.Hash
				seen = true
				if onEntry != nil {
					if err := onEntry(entry); err != nil {
						return err
					}
				}
				return yield(entry)
			})
			return err
		},
	})
	return result, false, err
}

func buildOrRecoverTransactionIndexRun(ctx context.Context, path string, start, end uint64, prefixBits uint32, collector *etl.Collector) (TransactionIndexBuildResult, bool, error) {
	return BuildOrRecoverTransactionIndexRun(ctx, path, start, end, prefixBits, collector, nil, nil)
}

type publishedSyncDirEntry struct {
	path          string
	label         string
	allowNotExist bool
}

func collectPublishedTransactionIndexSyncDirs(ancientDir string, index *TransactionIndexStore) []publishedSyncDirEntry {
	if index == nil || (index.Coverage() == 0 && index.Tail() == 0) {
		return nil
	}
	txBase := filepath.Join(ancientDir, transactionIndexDirectoryName)
	var entries []publishedSyncDirEntry
	hasRuns := len(index.runs) > 0
	if hasRuns || index.Tail() > 0 {
		entries = append(entries, publishedSyncDirEntry{
			path:          filepath.Join(txBase, transactionIndexRunsDirectory),
			label:         "transaction index runs directory",
			allowNotExist: !hasRuns,
		})
	}
	entries = append(entries,
		publishedSyncDirEntry{
			path:  txBase,
			label: "transaction index directory",
		},
		publishedSyncDirEntry{
			path:  filepath.Clean(ancientDir),
			label: "ancient root directory",
		},
	)
	return entries
}

func collectPublishedV2SyncDirs(ancientDir string, tables []string, store *v2Store, index *TransactionIndexStore) []publishedSyncDirEntry {
	base := filepath.Join(ancientDir, "v2")
	entries := make([]publishedSyncDirEntry, 0, len(tables)+5)
	for _, kind := range tables {
		hasSegments := store != nil && len(store.segments[kind]) > 0
		if !hasSegments && (store == nil || store.tail == 0) {
			continue
		}
		entries = append(entries, publishedSyncDirEntry{
			path:          filepath.Join(base, kind),
			label:         fmt.Sprintf("ancient V2 %s directory", kind),
			allowNotExist: !hasSegments,
		})
	}
	entries = append(entries,
		publishedSyncDirEntry{
			path:          filepath.Join(base, "manifests"),
			label:         "ancient V2 manifests directory",
			allowNotExist: store != nil && store.tail == store.coverage,
		},
		publishedSyncDirEntry{
			path:  base,
			label: "ancient V2 directory",
		},
	)
	txEntries := collectPublishedTransactionIndexSyncDirs(ancientDir, index)
	if len(txEntries) > 0 {
		entries = append(entries, txEntries...)
	} else {
		entries = append(entries, publishedSyncDirEntry{
			path:  filepath.Clean(ancientDir),
			label: "ancient root directory",
		})
	}
	return entries
}

func syncPublishedDirEntries(entries []publishedSyncDirEntry) error {
	for _, entry := range entries {
		if err := v2ReconcileSyncDir(entry.path); err != nil {
			if entry.allowNotExist && errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("sync %s: %w", entry.label, err)
		}
	}
	return nil
}

func syncPublishedTransactionIndexDirs(ancientDir string, index *TransactionIndexStore) error {
	return syncPublishedDirEntries(collectPublishedTransactionIndexSyncDirs(ancientDir, index))
}

func syncPublishedV2Dirs(ancientDir string, tables []string, store *v2Store, index *TransactionIndexStore) error {
	return syncPublishedDirEntries(collectPublishedV2SyncDirs(ancientDir, tables, store, index))
}

func (f *Freezer) syncLiveTransactionIndexDirs() error {
	f.v2Mu.RLock()
	entries := collectPublishedTransactionIndexSyncDirs(f.datadir, f.txIndex)
	f.v2Mu.RUnlock()
	return syncPublishedDirEntries(entries)
}

// recoverPublishedDirectV2 handles the narrow same-process crash window where
// the immutable manifest reached disk but the live store was not installed.
func (f *Freezer) recoverPublishedDirectV2(options V2MigrationOptions, start uint64) (uint64, bool, error) {
	if !f.hasUnresolvedV2Publication() {
		return start, false, nil
	}
	endPub, err := f.beginV2MigratePublication()
	if err != nil {
		return start, false, err
	}
	defer endPub()
	if !f.canAppendV2DirectLocked(start) {
		return start, false, fmt.Errorf("ancient V2: direct append at %d requires matching head and coverage", start)
	}
	installedTail := f.V2Tail()
	diskTail, durableCoverage, err := durableV2StateOnDisk(f.datadir)
	if err != nil {
		return start, false, fmt.Errorf("inspect durable ancient V2 coverage before direct publish: %w", err)
	}
	if recorded := f.v2DurableCoverage.Load(); recorded > durableCoverage {
		durableCoverage = recorded
	}
	if diskTail > installedTail && durableCoverage <= start {
		return start, false, fmt.Errorf("ancient V2: %w tail %d exceeds installed tail %d", ErrUnresolvedV2Publication, diskTail, installedTail)
	}
	if durableCoverage <= start {
		f.clearPendingV2Publication()
		return start, false, nil
	}
	expectedEnd := start + options.SegmentBlocks
	if expectedEnd < start || options.SourceHead < expectedEnd {
		return start, false, fmt.Errorf("ancient V2: %w coverage %d conflicts with requested direct segment [%d,%d) (source head %d)", ErrUnresolvedV2Publication, durableCoverage, start, expectedEnd, options.SourceHead)
	}
	if durableCoverage != expectedEnd {
		return start, false, fmt.Errorf("ancient V2: %w coverage %d conflicts with requested direct segment [%d,%d)", ErrUnresolvedV2Publication, durableCoverage, start, expectedEnd)
	}
	if _, statErr := os.Stat(filepath.Join(f.datadir, "v2", "manifests", v2ManifestName(start, options.SegmentBlocks))); statErr != nil {
		return start, false, fmt.Errorf("recover published ancient V2 manifest [%d,%d): %w", start, expectedEnd, statErr)
	}
	newStore, err := openV2Store(f.datadir)
	if err != nil {
		return start, false, fmt.Errorf("recover published ancient V2 segment %d: %w", start, err)
	}
	if err := validateV2StoreTableSet(newStore, f.configuredTableSet()); err != nil {
		_ = newStore.Close()
		return start, false, err
	}
	if newStore.tail != installedTail {
		gotTail := newStore.tail
		_ = newStore.Close()
		return start, false, fmt.Errorf("ancient V2: %w tail %d conflicts with installed tail %d", ErrUnresolvedV2Publication, gotTail, installedTail)
	}
	if newStore.coverage != expectedEnd {
		gotCov := newStore.coverage
		_ = newStore.Close()
		return start, false, fmt.Errorf("recover published ancient V2 coverage %d, want %d", gotCov, expectedEnd)
	}
	if err := verifyV2StoreRangeIntegrity(newStore, f.configuredTableSet(), start, expectedEnd); err != nil {
		_ = newStore.Close()
		return start, false, fmt.Errorf("verify recovered ancient V2 segment [%d,%d): %w", start, expectedEnd, err)
	}
	liveTxTail := f.TransactionIndexTail()
	liveTxCov := f.TransactionIndexCoverage()
	if durTx := f.v2DurableTxIndexCoverage.Load(); durTx > liveTxCov {
		liveTxCov = durTx
	}
	newIndex, err := openTransactionIndexStoreForReload(f.datadir)
	if err != nil {
		_ = newStore.Close()
		return start, false, fmt.Errorf("recover published transaction index: %w", err)
	}
	if err := validateReplacementTxIndex("recover direct transaction index", newIndex, liveTxTail, liveTxCov, expectedEnd); err != nil {
		_ = newIndex.Close()
		_ = newStore.Close()
		return start, false, err
	}
	if err := syncPublishedV2Dirs(f.datadir, options.Tables, newStore, newIndex); err != nil {
		_ = newIndex.Close()
		_ = newStore.Close()
		return start, false, err
	}

	f.recordDurableV2Coverage(expectedEnd)
	f.v2Mu.Lock()
	f.txIndexMu.Lock()
	oldStore, oldIndex := f.v2, f.txIndex
	f.v2, f.txIndex = newStore, newIndex
	f.txIndexMu.Unlock()
	f.head.Store(expectedEnd)
	f.v2Tail.Store(newStore.tail)
	f.v2PendingTailAdvance = false
	f.v2PendingTailAdvanceFrom = 0
	f.v2PendingTailAdvanceTo = 0
	f.v2PublishPending.Store(false)
	f.v2Mu.Unlock()
	if oldIndex != nil {
		_ = oldIndex.Close()
	}
	if oldStore != nil {
		_ = oldStore.Close()
	}
	return expectedEnd, true, nil
}

func (f *Freezer) transactionIndexRangeStats(start, end uint64) (runs, rows uint64) {
	if f == nil || end <= start {
		return 0, 0
	}
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.txIndex == nil {
		return 0, 0
	}
	for _, run := range f.txIndex.runs {
		if run.StartBlock() < start || run.EndBlock() > end {
			continue
		}
		runs++
		rows += run.Rows()
	}
	return runs, rows
}

func (f *Freezer) transformV2MigrationRecord(options V2MigrationOptions, kind string, number uint64, data []byte, readSource func(string, uint64) ([]byte, error)) ([]byte, error) {
	if options.Transform == nil {
		return data, nil
	}
	var body []byte
	if kind == "tx_infos" {
		if options.Source == nil || !options.SourceReturnsOwned {
			// Source implementations may reuse a buffer across table kinds.
			data = bytes.Clone(data)
		}
		var err error
		body, err = readSource("bodies", number)
		if err != nil {
			return nil, fmt.Errorf("read source bodies[%d] for transform: %w", number, err)
		}
	}
	return options.Transform(kind, number, data, body)
}

func (f *Freezer) selectedPhysicalBytes(tables []string, writeLocked bool) uint64 {
	if !writeLocked {
		f.writeLock.RLock()
		defer f.writeLock.RUnlock()
	}
	var total uint64
	f.v2Mu.RLock()
	if f.v2 != nil {
		for _, kind := range tables {
			total += f.v2.size(kind)
		}
	}
	f.v2Mu.RUnlock()
	return total
}

func (f *Freezer) replaceV2Store(store *v2Store) {
	f.v2Mu.Lock()
	oldStore := f.v2
	f.v2 = store
	if store != nil {
		f.v2Tail.Store(store.tail)
	}
	f.updateSizeGaugeLocked()
	f.v2Mu.Unlock()
	if oldStore != nil {
		_ = oldStore.Close()
	}
}

func (f *Freezer) installV2Manifest(manifest v2Manifest) error {
	return f.installV2ManifestState(manifest, nil, 0, false)
}

func verifyV2StoreRangeIntegrity(store *v2Store, expectedTables map[string]struct{}, from, to uint64) error {
	if store == nil || to <= from {
		return nil
	}
	names := make([]string, 0, len(expectedTables))
	for kind := range expectedTables {
		names = append(names, kind)
	}
	sort.Strings(names)
	for _, kind := range names {
		segs := store.segments[kind]
		idx := sort.Search(len(segs), func(i int) bool {
			s := segs[i]
			if s.count > math.MaxUint64-s.start {
				return true
			}
			return s.start+s.count > from
		})
		covered := from
		for i := idx; i < len(segs); i++ {
			seg := segs[i]
			if seg.start >= to {
				break
			}
			if seg.start > covered {
				return fmt.Errorf("ancient V2 table %s missing segment covering [%d,%d)", kind, covered, seg.start)
			}
			if err := verifyV2SegmentFileIntegrity(seg.path, kind, seg.start, seg.count, seg.frameBlocks); err != nil {
				return err
			}
			if seg.start+seg.count > covered {
				covered = seg.start + seg.count
			}
		}
		if covered < to {
			return fmt.Errorf("ancient V2 table %s coverage %d falls short of %d", kind, covered, to)
		}
	}
	return nil
}

func (f *Freezer) installV2ManifestState(manifest v2Manifest, index *TransactionIndexStore, logicalHead uint64, direct bool) error {
	return f.installV2ManifestStateIncremental(manifest, index, nil, nil, transactionIndexManifestRun{}, logicalHead, direct)
}

func (f *Freezer) installV2ManifestStateIncremental(
	manifest v2Manifest,
	replaceIndex *TransactionIndexStore,
	appendTarget *TransactionIndexStore,
	appendRun *TransactionIndexRun,
	appendDecl transactionIndexManifestRun,
	logicalHead uint64,
	direct bool,
) error {
	base := filepath.Join(f.datadir, "v2")
	readers, err := openV2ManifestReaders(base, manifest)
	if err != nil {
		return err
	}
	var (
		oldIndex   *TransactionIndexStore
		addedBytes uint64
	)
	f.v2Mu.Lock()
	store := f.v2
	if store == nil {
		err = errors.New("ancient V2 store is closed")
	} else if appendRun != nil && (f.txIndex != appendTarget || appendTarget == nil || appendTarget.coverage != manifest.Start) {
		err = errors.New("transaction index install: live store changed during installation")
	} else {
		if appendRun == nil && replaceIndex != nil {
			var liveTail, liveCov uint64
			if f.txIndex != nil {
				liveTail, liveCov = f.txIndex.Tail(), f.txIndex.Coverage()
			}
			if durTx := f.v2DurableTxIndexCoverage.Load(); durTx > liveCov {
				liveCov = durTx
			}
			err = validateReplacementTxIndex("install manifest transaction index", replaceIndex, liveTail, liveCov, manifest.Start+manifest.Count)
		}
		if err == nil {
			err = store.installManifestReaders(manifest, readers)
		}
		if err == nil {
			for _, r := range readers {
				if r != nil {
					if r.size > math.MaxUint64-addedBytes {
						addedBytes = math.MaxUint64
						break
					}
					addedBytes += r.size
				}
			}
			if appendRun != nil || replaceIndex != nil {
				f.txIndexMu.Lock()
				if appendRun != nil {
					appendTarget.runs = append(appendTarget.runs, appendRun)
					appendTarget.manifestRuns = append(appendTarget.manifestRuns, appendDecl)
					appendTarget.coverage = appendDecl.EndBlock
				} else if replaceIndex != nil {
					oldIndex, f.txIndex = f.txIndex, replaceIndex
				}
				f.txIndexMu.Unlock()
			}
			if direct {
				f.head.Store(logicalHead)
			}
			f.updateSizeGaugeLocked()
		}
	}
	f.v2Mu.Unlock()
	if err != nil {
		closeV2SegmentReaders(readers)
		return err
	}
	f.markWriteBytes(addedBytes)
	if oldIndex != nil {
		_ = oldIndex.Close()
	}
	return nil
}

func verifyV2Segment(ctx context.Context, path, kind string, start, count uint64, readV1 func(uint64) ([]byte, error)) error {
	return verifyV2SegmentWithCheckpoint(ctx, path, kind, start, count, readV1, nil)
}

func verifyV2SegmentWithCheckpoint(ctx context.Context, path, kind string, start, count uint64, readV1 func(uint64) ([]byte, error), checkpoint func() error) error {
	reader, err := openV2Segment(path, kind)
	if err != nil {
		return fmt.Errorf("open new ancient V2 segment %s: %w", path, err)
	}
	decoder, err := newV2Decoder()
	if err != nil {
		reader.Close()
		return err
	}
	store := newV2Store("")
	store.segments[kind] = []*v2SegmentReader{reader}
	store.decoder = decoder
	defer store.Close()
	frameDecoder := store.decoder
	if len(reader.dictionary) != 0 {
		dictDec, err := store.acquireDictDecoder(reader)
		if err != nil {
			return fmt.Errorf("create ancient V2 dict decoder for %s: %w", path, err)
		}
		defer dictDec.unref()
		frameDecoder = dictDec.decoder
	}
	var (
		compressedBuf []byte
		decodedBuf    []byte
		recordsBuf    []v2RecordBounds
	)
	for frameIndex, frame := range reader.frames {
		if checkpoint != nil && frameIndex%32 == 0 {
			if err := checkpoint(); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := validateV2FrameLimits(reader.path, frame); err != nil {
			return fmt.Errorf("verify ancient V2 %s frame %d: %w", kind, frameIndex, err)
		}
		need := int(frame.compressedLen)
		if cap(compressedBuf) < need {
			compressedBuf = make([]byte, need)
		} else {
			compressedBuf = compressedBuf[:need]
		}
		decoded, err := decodeV2FrameInto(reader, frameIndex, frameDecoder, compressedBuf, decodedBuf, recordsBuf)
		if err != nil {
			return fmt.Errorf("verify ancient V2 %s frame %d: %w", kind, frameIndex, err)
		}
		decodedBuf = decoded.data
		recordsBuf = decoded.records
		if len(decoded.records) != int(frame.records) {
			return fmt.Errorf("verify ancient V2 %s frame %d: record count %d, want %d", kind, frameIndex, len(decoded.records), frame.records)
		}
	}
	checks := []uint64{start, start + count/2, start + count - 1}
	for _, number := range checks {
		want, err := readV1(number)
		if err != nil {
			return err
		}
		got, err := store.read(kind, number)
		if err != nil {
			return fmt.Errorf("verify ancient V2 %s[%d]: %w", kind, number, err)
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("verify ancient V2 %s[%d]: byte mismatch", kind, number)
		}
	}
	return nil
}

var v2OrphanTempWalkCount atomic.Uint64

func removeOrphanV2Temps(base string) bool {
	v2OrphanTempWalkCount.Add(1)
	if _, err := os.Stat(base); errors.Is(err, os.ErrNotExist) {
		return true
	}
	clean := true
	_ = filepath.WalkDir(base, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				clean = false
			}
			return nil
		}
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".tmp") {
			if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				clean = false
			}
		}
		return nil
	})
	return clean
}
