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

// V2MigrationOptions controls conversion of prunable V1 tables into immutable
// Zstd segments. Online installs each published segment before reclaiming its
// V1 source; the offline command keeps the lower-overhead final reload path.
// SegmentBlocks bounds temporary disk use and FrameBlocks controls random-read
// amplification. Mainnet measurement selected 64 records per frame and 65,536
// records per segment.
type V2MigrationOptions struct {
	// CooperativeYield is supported only for a direct source; nil preserves
	// the original uninterrupted migration path.
	CooperativeYield *V2CooperativeYield
	Tables           []string
	SegmentBlocks    uint64
	FrameBlocks      uint32
	MaxSegments      uint64
	// CompressionWorkers bounds independent frame encoders; zero uses the CPU
	// default (at most eight), and one preserves the serial frame encoder. Source
	// reads and record delivery remain ordered; PreparationWorkers controls CPU
	// transforms. Verification and durable publication follow the joined writer.
	CompressionWorkers int
	// PreparationWorkers explicitly opts into parallel Transform calls over
	// owned input records. Zero/one retain serial Source/Transform semantics;
	// Source remains serial, on a dedicated producer when preparing in parallel.
	// Callers opting in must make Transform safe for independent concurrent record
	// numbers. In-flight records and input allocations are bounded; publication
	// stays ordered and all producer/workers join before verification or return.
	PreparationWorkers int
	// TimeBudget is a soft wall-clock limit. It is checked only between fully
	// published segments, so a segment that has started is either committed
	// through its fsync/publication boundary or rolled back by the existing
	// context cancellation path. Zero disables the limit.
	TimeBudget time.Duration
	KeepV1     bool
	Online     bool
	Context    context.Context
	// Progress reports migration checkpoints. "complete" callbacks run after
	// releasing v2Migrate and writeLock while keeping v2BuildMu and
	// tailMutation held, so callers may invoke TruncateHead without deadlocking
	// while external TruncateTail/ExpireV2Tail/AdvanceExpiredV2Range remain
	// serialized; "complete" callbacks must not re-enter MigrateV2, RewriteV2*,
	// TruncateTail, ExpireV2Tail, AdvanceExpiredV2Range, or Close. Mid-segment
	// "writing" callbacks run under the migration locks (including writeLock in
	// direct mode when Source != nil), so they must not invoke mutating or
	// closing Freezer methods, and in direct mode must not invoke any blocking
	// Freezer methods that acquire writeLock (including Stats, V1Tail,
	// CanAppendV2Direct, AncientSize, mutating, or closing methods).
	Progress func(V2MigrationProgress)
	// Source and SourceHead enable fresh-sync direct V2 publication. Source
	// reads canonical hot rows without first copying them into V1; SourceHead is
	// the exclusive, complete-segment boundary available from that source.
	// Direct publication is accepted only when V1 has no live suffix and V2 is
	// already the complete logical ancient prefix. Direct-mode migration holds
	// writeLock while invoking Source, Transform, and TransactionIndexEntries,
	// so those callbacks must not invoke any blocking Freezer methods that
	// acquire writeLock (including Stats, V1Tail, CanAppendV2Direct,
	// AncientSize, mutating, or closing methods).
	Source     func(kind string, number uint64) ([]byte, error)
	SourceHead uint64
	// SourceReturnsOwned opts out of defensive bytes.Clone copies in MigrateV2
	// when Source is non-nil and every table kind returns freshly allocated,
	// exclusively owned byte slices that are never reused across reads.
	// Ignored when Source is nil (V1 table migration).
	SourceReturnsOwned bool
	// Transform optionally rewrites a row before compression. body is the
	// corresponding source bodies row when kind == "tx_infos", and nil for other
	// tables. It must be deterministic because verification invokes it again.
	// It runs concurrently only when PreparationWorkers is explicitly above one.
	Transform func(kind string, number uint64, data, body []byte) ([]byte, error)
	// TransactionIndexEntries enables fused immutable transaction-index
	// construction. It is called while the bodies V1 row is already in memory,
	// avoiding a second segment scan. Fusion is attempted only when the current
	// transaction-index coverage equals the V2 segment start; older databases
	// with an index gap keep using the independent resumable backfill path.
	TransactionIndexEntries    func(number uint64, body []byte) ([]TransactionIndexEntry, error)
	TransactionIndexPrefixBits uint32
	// TransactionIndexETL* bound fused-index sorting memory and place spill
	// files. The default 32 MiB encoded-input buffer keeps total collector
	// working memory below roughly 128 MiB while allowing arbitrarily large
	// segments to spill to disk.
	TransactionIndexETLTempDir     string
	TransactionIndexETLBufferBytes int
	// BeforeTransactionIndexPublish is an optional prerequisite hook. It runs
	// after the V2 manifest is durable but before the transaction-index manifest
	// is published, inside the v2BuildMu/tailMutation/v2Migrate publication
	// critical section (and with writeLock held in direct mode when
	// Source != nil). Returning an error leaves V1 data intact and is safe to
	// resume; primarily useful for callers that need an external commit barrier.
	// Callbacks must not re-enter mutating or closing Freezer methods
	// (MigrateV2, RewriteV2TransactionInfos, TruncateHead, TruncateTail,
	// Expire*, AdvanceExpiredV2Range, Close), and in direct mode must not invoke
	// any blocking Freezer methods that acquire writeLock (including Stats,
	// V1Tail, CanAppendV2Direct, CanAdvanceExpiredV2Range, CanTruncateTail,
	// AncientSize).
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
	KeptV1                      bool
	PhysicalBytesBefore         uint64
	PhysicalBytesAfter          uint64
	TransactionIndexRuns        uint64
	TransactionIndexRows        uint64
	TransactionIndexSpilledRuns uint64
	Elapsed                     time.Duration
	BudgetExhausted             bool
}

func (f *Freezer) MigrateV2(options V2MigrationOptions) (result V2MigrationResult, resultErr error) {
	direct := options.Source != nil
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
	if direct {
		f.writeLock.Lock()
		writeLocked = true
	}
	if err := f.withRecoveryCheckReadLock(writeLocked, nil); err != nil {
		return result, err
	}
	if options.CooperativeYield != nil && (!direct || options.CooperativeYield.Due == nil || options.CooperativeYield.Yield == nil) {
		return result, errors.New("ancient V2: cooperative yield requires a direct source and both hooks")
	}
	if f.readonly {
		return result, errReadOnly
	}
	if len(options.Tables) == 0 {
		return result, fmt.Errorf("ancient V2: no tables selected")
	}
	// Copy caller-owned table selection at entry so concurrent or callback
	// mutations cannot alter later segments' table families after validation.
	options.Tables = append([]string(nil), options.Tables...)
	// The current freezer persists one virtual tail for the complete table set.
	// Reclaiming only a subset would hide an unconverted table (notably
	// state_roots) at the same boundary. Require a complete segment family so
	// publication followed by TruncateTail cannot create a cross-table gap.
	if len(options.Tables) != len(f.tables) {
		return result, fmt.Errorf("ancient V2: all %d freezer tables must be selected before V1 reclamation", len(f.tables))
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
	if direct && (!options.Online || options.KeepV1) {
		return result, errors.New("ancient V2: direct source requires online publication without V1 retention")
	}
	if options.SegmentBlocks%uint64(options.FrameBlocks) != 0 {
		return result, fmt.Errorf("ancient V2: segment blocks %d must be divisible by frame blocks %d", options.SegmentBlocks, options.FrameBlocks)
	}
	if _, err := v2ValidatedFrameCount(0, options.SegmentBlocks, options.FrameBlocks); err != nil {
		return result, err
	}
	for _, kind := range options.Tables {
		table := f.tables[kind]
		if table == nil {
			return result, fmt.Errorf("ancient V2: unknown table %s", kind)
		}
		if !table.config.prunable {
			return result, fmt.Errorf("ancient V2: table %s is not prunable", kind)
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
	if direct {
		// Enforce direct-mode eligibility BEFORE recovering any disk-ahead
		// manifest so direct recovery can never lower f.head over a live V1 suffix.
		if !f.canAppendV2DirectLocked(start) {
			return result, fmt.Errorf("ancient V2: direct append at %d requires a fully reclaimed V1 suffix", start)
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
	} else {
		reconciledStart, err := f.reconcilePublishedV2Locked(start, options.Tables)
		if err != nil {
			return result, err
		}
		start = reconciledStart
	}
	if recoveredDirectSegments == 0 {
		result.Start = start
	}
	result.FrameBlocks = options.FrameBlocks
	result.SegmentBlocks = options.SegmentBlocks
	result.KeptV1 = options.KeepV1
	result.PhysicalBytesBefore = f.selectedPhysicalBytes(options.Tables, writeLocked)

	// A crash after publishing a manifest but before V1 tail reclamation leaves
	// safe duplicate data. Reconcile it before writing the next segment.
	if direct {
		if !f.canAppendV2DirectLocked(start) {
			return result, fmt.Errorf("ancient V2: direct append at %d requires a fully reclaimed V1 suffix", start)
		}
	} else if !options.KeepV1 && f.tail.Load() < start {
		if err := f.syncLivePublishedV2Dirs(options.Tables); err != nil {
			return result, fmt.Errorf("ancient V2 sync before V1 tail reclaim: %w", err)
		}
		if _, err := f.truncateTailLocked(start); err != nil {
			return result, fmt.Errorf("ancient V2 reconcile V1 tail: %w", err)
		}
		if _, err := f.PruneTailFiles(); err != nil {
			return result, fmt.Errorf("ancient V2 reconcile V1 files: %w", err)
		}
	}
	if !direct && f.tail.Load() > start {
		return result, fmt.Errorf("%w: coverage %d is behind V1 tail %d", ErrV2SourcePruned, start, f.tail.Load())
	}

	head := options.SourceHead
	if !direct {
		head = f.head.Load()
		for _, kind := range options.Tables {
			if count := f.tables[kind].items.Load(); count < head {
				head = count
			}
		}
	} else if head <= start {
		return result, fmt.Errorf("ancient V2: direct source head %d must exceed coverage %d", head, start)
	}
	result.Head = head
	target := head / options.SegmentBlocks * options.SegmentBlocks
	if start > target || start%options.SegmentBlocks != 0 {
		return result, fmt.Errorf("ancient V2 coverage %d is not aligned to target %d", start, target)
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
	// Only v2BuildMu stays owned during a cooperative handoff so orphan temp
	// files remain protected while cold readers/pruners/TruncateHead can acquire
	// tailMutation, v2Migrate, and writeLock without deadlocking. Revalidate
	// closed state and mutations (including ABA and unresolved V2 publications)
	// before any further source I/O or publication.
	generation := f.mutationGeneration.Load()
	var checkpoint func() error
	if options.CooperativeYield != nil {
		checkpoint = func() error {
			if !options.CooperativeYield.Due() {
				return options.Context.Err()
			}
			f.writeLock.Unlock()
			writeLocked = false
			f.v2Migrate.Unlock()
			v2MigrateLocked = false
			f.tailMutation.Unlock()
			tailLocked = false
			yieldErr := options.CooperativeYield.Yield(options.Context)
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
	sourceReader := readSourceForKind(options, f, direct)
	transactionIndexCoverage := f.TransactionIndexCoverage()
	for start < target && (options.MaxSegments == 0 || result.Segments < options.MaxSegments) {
		// Do not interrupt an in-flight segment merely because its estimate was
		// imperfect. Publication and V1 reclamation form the crash-safe unit, so
		// the budget is deliberately enforced at the next segment boundary.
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
		// Only append a fused run when it continues the currently published
		// immutable index. A pre-existing gap is intentionally left to the
		// independent backfill path instead of creating an unpublishable run.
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
				// Fail safe: if committed manifests cannot be inspected, do not
				// risk unlinking a segment file referenced by a durable manifest.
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
				var data []byte
				var err error
				if direct {
					data, err = options.Source(kind, number)
				} else {
					data, err = f.tables[kind].Retrieve(number)
				}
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
					options.Progress(V2MigrationProgress{
						Stage:   "writing",
						Table:   kind,
						Segment: result.Segments + 1,
						Start:   start,
						End:     start + count,
						Rows:    number - start + 1,
						Head:    head,
						Elapsed: time.Since(segmentStarted),
					})
					lastProgress = time.Now()
				}
				return data, nil
			}
			readExpected := func(number uint64) ([]byte, error) {
				if checkpoint != nil {
					if err := checkpoint(); err != nil {
						return nil, err
					}
				}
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
			var recovered bool
			var err error
			transactionIndexResult, recovered, err = buildOrRecoverTransactionIndexRun(options.Context, path, start, start+count, options.TransactionIndexPrefixBits, transactionIndexCollector)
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
			_ = recovered // Recovery and a fresh build have identical publication semantics.
		}
		if options.CooperativeYield != nil && options.CooperativeYield.Phase != nil {
			options.CooperativeYield.Phase("commit")
		}
		if !direct {
			// Establish a durable V1 source flushOffset covering [0, start+count)
			// BEFORE making the immutable V2 manifest durable so a crash before
			// V1 reclamation cannot rewind V1 head below published V2 coverage
			// (for both KeepV1=false and KeepV1=true).
			// Lock order: v2BuildMu -> tailMutation -> v2Migrate -> writeLock -> table.lock.
			f.writeLock.Lock()
			var v1SyncErr error
			if f.closed.Load() {
				v1SyncErr = errClosed
			} else if err := f.checkRecoveryErr(); err != nil {
				v1SyncErr = err
			} else {
				segEnd := start + count
				for _, kind := range options.Tables {
					if err := f.tables[kind].prepareForTailTruncation(segEnd); err != nil {
						v1SyncErr = fmt.Errorf("sync V1 table %s through %d before V2 publication: %w", kind, segEnd, err)
						break
					}
				}
			}
			f.writeLock.Unlock()
			if v1SyncErr != nil {
				cleanupUnpublished()
				return result, v1SyncErr
			}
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
				if (options.Online || result.Segments == 0) && f.hasUnresolvedV2Publication() {
					return errV2LayoutChanged
				}
				if direct && (f.mutationGeneration.Load() != generation || !f.canAppendV2DirectLocked(start)) {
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
					if !renamed && !wasPending && !f.hasPendingManifestRewrite() && f.v2DurableCoverage.Load() <= f.V2Coverage() {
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
				if options.Online {
					f.v2Mu.RLock()
					liveTxStore = f.txIndex
					if liveTxStore != nil {
						liveTxTail = liveTxStore.Tail()
						liveTxCov = liveTxStore.Coverage()
						expectedTxTail = liveTxTail
						expectedTxRuns = append([]transactionIndexManifestRun(nil), liveTxStore.manifestRuns...)
					}
					f.v2Mu.RUnlock()
				} else {
					preManifest, preErr := readTransactionIndexManifest(txBase)
					if preErr == nil {
						if vErr := validateTransactionIndexManifest(preManifest); vErr != nil {
							return fmt.Errorf("publish fused transaction index [%d,%d): invalid pre-publish manifest: %w", start, end, vErr)
						}
						expectedTxTail = preManifest.TailBlock
						expectedTxRuns = append([]transactionIndexManifestRun(nil), preManifest.Runs...)
					} else if !errors.Is(preErr, os.ErrNotExist) {
						return fmt.Errorf("publish fused transaction index [%d,%d): read pre-publish manifest: %w", start, end, preErr)
					}
				}
				if options.BeforeTransactionIndexPublish != nil {
					if err := options.BeforeTransactionIndexPublish(); err != nil {
						return fmt.Errorf("publish fused transaction index [%d,%d): prerequisite: %w", start, end, err)
					}
				}
				// Revalidate persisted tx-index prefix AFTER BeforeTransactionIndexPublish
				// and BEFORE PublishTransactionIndexRun so an external manifest replacement
				// (e.g. jumping TailBlock to start) cannot silently drop retained runs
				// while fast-append extends the stale live reader (R25-P1-6).
				if options.Online {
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
				} else {
					diskManifest, mErr := readTransactionIndexManifest(txBase)
					if mErr == nil {
						if vErr := validateTransactionIndexManifest(diskManifest); vErr != nil {
							return fmt.Errorf("publish fused transaction index [%d,%d): invalid persisted manifest: %w", start, end, vErr)
						}
						if diskManifest.TailBlock != expectedTxTail || len(diskManifest.Runs) != len(expectedTxRuns) {
							return fmt.Errorf("publish fused transaction index [%d,%d): persisted manifest changed during prerequisite", start, end)
						}
						for i := range expectedTxRuns {
							if diskManifest.Runs[i] != expectedTxRuns[i] {
								return fmt.Errorf("publish fused transaction index [%d,%d): persisted run %d changed during prerequisite", start, end, i)
							}
						}
					} else if !errors.Is(mErr, os.ErrNotExist) || len(expectedTxRuns) > 0 || expectedTxTail > 0 {
						return fmt.Errorf("publish fused transaction index [%d,%d): persisted manifest changed during prerequisite: %w", start, end, mErr)
					}
				}
				if err := f.withRecoveryCheckReadLock(writeLocked, func() error {
					return PublishTransactionIndexRun(f.datadir, transactionIndexResult)
				}); err != nil {
					return fmt.Errorf("publish fused transaction index [%d,%d): %w", start, end, err)
				}
				// Verify the published manifest retained the complete prefix and
				// appended the exact published run before installing or advancing
				// the durable coverage high-water mark (R25-P1-6).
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
			if options.Online {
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
					return f.installV2ManifestStateIncremental(manifest, newIndex, appendTxIndexTarget, appendRun, appendDecl, end, direct)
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
			} else if direct {
				if err := verifyV2PublishedManifestAndPayloads(base, manifest, installedTailBefore, start, true); err != nil {
					return fmt.Errorf("verify published ancient V2 after direct segment %d: %w", start, err)
				}
				f.head.Store(end)
			}
			return nil
		}(); err != nil {
			return result, err
		}
		if options.Online && !direct && !options.KeepV1 {
			if _, err := f.truncateTailLocked(end); err != nil {
				return result, fmt.Errorf("reclaim V1 through %d: %w", end, err)
			}
			if _, err := f.PruneTailFiles(); err != nil {
				return result, fmt.Errorf("reclaim V1 files through %d: %w", end, err)
			}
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
			// Release writeLock/v2Migrate around the inter-segment "complete"
			// callback while keeping v2BuildMu and tailMutation held so
			// TruncateHead cannot self-deadlock while external TruncateTail,
			// ExpireV2Tail, and AdvanceExpiredV2Range stay serialized against
			// this migration. Re-acquire and revalidate layout before continuing.
			if writeLocked {
				f.writeLock.Unlock()
				writeLocked = false
			}
			if v2MigrateLocked {
				f.v2Migrate.Unlock()
				v2MigrateLocked = false
			}
			options.Progress(progress)
			f.v2Migrate.Lock()
			v2MigrateLocked = true
			if direct {
				f.writeLock.Lock()
				writeLocked = true
			}
			if err := f.withRecoveryCheckReadLock(writeLocked, nil); err != nil {
				return result, err
			}
			if options.Online && f.hasUnresolvedV2Publication() {
				return result, errV2LayoutChanged
			}
			if direct {
				if !f.canAppendV2DirectLocked(start) {
					return result, errV2LayoutChanged
				}
				generation = f.mutationGeneration.Load()
			} else {
				if f.tail.Load() > start {
					return result, fmt.Errorf("%w: coverage %d is behind V1 tail %d", ErrV2SourcePruned, start, f.tail.Load())
				}
				cov := f.V2Coverage()
				if recorded := f.v2DurableCoverage.Load(); recorded > cov {
					cov = recorded
				}
				if cov != start {
					return result, errV2LayoutChanged
				}
				curHead := f.head.Load()
				for _, kind := range options.Tables {
					if count := f.tables[kind].items.Load(); count < curHead {
						curHead = count
					}
				}
				head = curHead
				result.Head = head
				if newTarget := head / options.SegmentBlocks * options.SegmentBlocks; newTarget < target {
					target = newTarget
				}
			}
		}
	}
	if result.End == 0 {
		result.End = result.Start
	}
	if !options.Online {
		installedTail := f.V2Tail()
		installedCov := f.V2Coverage()
		newStore, err := openV2Store(f.datadir)
		if err != nil {
			return result, fmt.Errorf("reload ancient V2: %w", err)
		}
		if err := validateV2StoreTableSet(newStore, tableSet); err != nil {
			_ = newStore.Close()
			return result, err
		}
		v1Tail := f.tail.Load()
		v1Head := f.head.Load()
		if newStore.tail != installedTail {
			gotTail := newStore.tail
			_ = newStore.Close()
			return result, fmt.Errorf("reload ancient V2: reloaded tail %d != installed tail %d", gotTail, installedTail)
		}
		if newStore.coverage < installedCov {
			gotCov := newStore.coverage
			_ = newStore.Close()
			return result, fmt.Errorf("reload ancient V2: reloaded coverage %d regressed below installed coverage %d", gotCov, installedCov)
		}
		if newStore.coverage < result.End {
			gotCov := newStore.coverage
			_ = newStore.Close()
			return result, fmt.Errorf("reload ancient V2: reloaded coverage %d is below migrated end %d", gotCov, result.End)
		}
		if newStore.coverage < v1Tail {
			gotCov := newStore.coverage
			_ = newStore.Close()
			return result, fmt.Errorf("reload ancient V2: reloaded coverage %d leaves gap before V1 tail %d", gotCov, v1Tail)
		}
		if !direct && newStore.coverage > v1Head {
			gotCov := newStore.coverage
			_ = newStore.Close()
			return result, fmt.Errorf("reload ancient V2: reloaded coverage %d exceeds V1 head %d", gotCov, v1Head)
		}
		var newIndex *TransactionIndexStore
		if result.TransactionIndexRuns > 0 {
			installedTxTail := f.TransactionIndexTail()
			installedTxCov := f.TransactionIndexCoverage()
			openedIndex, err := openTransactionIndexStoreForReload(f.datadir)
			if err != nil {
				_ = newStore.Close()
				return result, fmt.Errorf("reload fused transaction index: %w", err)
			}
			minCov := installedTxCov
			if transactionIndexCoverage > minCov {
				minCov = transactionIndexCoverage
			}
			if durTx := f.v2DurableTxIndexCoverage.Load(); durTx > minCov {
				minCov = durTx
			}
			if err := validateReplacementTxIndex("reload fused transaction index", openedIndex, installedTxTail, minCov, newStore.coverage); err != nil {
				_ = openedIndex.Close()
				_ = newStore.Close()
				return result, err
			}
			newIndex = openedIndex
		} else if txCov := f.TransactionIndexCoverage(); txCov > newStore.coverage {
			gotCov := newStore.coverage
			_ = newStore.Close()
			return result, fmt.Errorf("reload ancient V2: reloaded coverage %d is below existing transaction index coverage %d", gotCov, txCov)
		}
		var oldStore *v2Store
		var oldIndex *TransactionIndexStore
		if err := f.withRecoveryCheckReadLock(writeLocked, func() error {
			f.recordDurableV2Coverage(newStore.coverage)
			f.v2Mu.Lock()
			oldStore = f.v2
			f.v2 = newStore
			f.v2Tail.Store(newStore.tail)
			if newIndex != nil {
				f.txIndexMu.Lock()
				oldIndex = f.txIndex
				f.txIndex = newIndex
				f.txIndexMu.Unlock()
			}
			f.v2PendingTailAdvance = false
			f.v2PendingTailAdvanceFrom = 0
			f.v2PendingTailAdvanceTo = 0
			f.v2PendingManifestRewrite = false
			f.v2PublishPending.Store(false)
			f.v2Mu.Unlock()
			return nil
		}); err != nil {
			if newIndex != nil {
				_ = newIndex.Close()
			}
			_ = newStore.Close()
			return result, err
		}
		if oldIndex != nil {
			_ = oldIndex.Close()
		}
		if oldStore != nil {
			_ = oldStore.Close()
		}
		if !direct && !options.KeepV1 && f.tail.Load() < result.End {
			if _, err := f.truncateTailLocked(result.End); err != nil {
				return result, fmt.Errorf("reclaim V1 through %d: %w", result.End, err)
			}
			if _, err := f.PruneTailFiles(); err != nil {
				return result, fmt.Errorf("reclaim V1 files through %d: %w", result.End, err)
			}
		}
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
		fpData     []byte
		v4Suffixes []uint64
		locData    []byte
		width      int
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
		if run.version == transactionIndexVersionV4 {
			v4Suffixes, locData, blockBits, ordBits, err = run.readEncodedV4Bucket(prefix)
			if err == nil {
				curRows = len(v4Suffixes)
			}
		} else if run.version == transactionIndexVersionV3 {
			fpData, locData, curRows, blockBits, ordBits, err = run.readEncodedV3Bucket(prefix)
		} else {
			fpData, locData, width, err = run.readEncodedBucket(prefix)
			if err == nil {
				curRows = len(fpData) / 8
			}
		}
		if err != nil {
			return err
		}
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
		var (
			prefix uint32
			wantFP uint64
		)
		if run.version == transactionIndexVersionV4 {
			prefix, wantFP = transactionIndexV4PrefixSuffix(entry.Hash, run.prefixBits)
		} else if run.version == transactionIndexVersionV3 {
			prefix, wantFP = transactionIndexV3PrefixSuffix(entry.Hash, run.prefixBits)
		} else {
			prefix, wantFP = transactionIndexPrefixFingerprint(entry.Hash, run.prefixBits)
		}
		if !hasBucket || prefix != curPrefix {
			if err := loadBucket(prefix); err != nil {
				return err
			}
		}
		if curIdx >= curRows {
			return errRecoveredTransactionIndexMismatch
		}
		var (
			gotFP  uint64
			gotLoc uint64
			locErr error
		)
		if run.version == transactionIndexVersionV4 {
			gotFP = v4Suffixes[curIdx]
			gotLoc, locErr = run.decodeV3Location(locData, curIdx, blockBits, ordBits)
		} else if run.version == transactionIndexVersionV3 {
			gotFP = readBitPackedUint64(fpData, uint64(curIdx)*uint64(run.fingerprintBits), run.fingerprintBits)
			gotLoc, locErr = run.decodeV3Location(locData, curIdx, blockBits, ordBits)
		} else {
			gotFP = binary.BigEndian.Uint64(fpData[curIdx*8 : (curIdx+1)*8])
			gotLoc, locErr = run.decodeLocation(locData[curIdx*width:(curIdx+1)*width], width)
		}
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
// path against collector's entries (rebuilding and replacing an unpublished
// run when metadata, checksums, or entries disagree) and ensures the runs
// directory is synced before returning. When onEntry is non-nil it receives
// every sorted entry of the recovered or built run; when onReset is non-nil it
// is invoked before falling back from a mismatched recovery scan to a rebuild.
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
			// Uncommitted run at path does not match the current source (e.g.
			// after TruncateHead and re-append); remove and rebuild cleanly.
			needReplace = true
		} else {
			_ = run.Close()
			needReplace = true
		}
	} else if !os.IsNotExist(err) {
		// Uncommitted file at path is unreadable/corrupt; replace it unless
		// the caller cancelled context.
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

func readSourceForKind(options V2MigrationOptions, f *Freezer, direct bool) func(string, uint64) ([]byte, error) {
	if direct {
		return options.Source
	}
	return func(kind string, number uint64) ([]byte, error) {
		table := f.tables[kind]
		if table == nil {
			return nil, fmt.Errorf("ancient V2: unknown source table %s", kind)
		}
		return table.Retrieve(number)
	}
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

func (f *Freezer) syncLivePublishedV2Dirs(tables []string) error {
	f.v2Mu.RLock()
	entries := collectPublishedV2SyncDirs(f.datadir, tables, f.v2, f.txIndex)
	f.v2Mu.RUnlock()
	return syncPublishedDirEntries(entries)
}

func (f *Freezer) syncLiveTransactionIndexDirs() error {
	f.v2Mu.RLock()
	entries := collectPublishedTransactionIndexSyncDirs(f.datadir, f.txIndex)
	f.v2Mu.RUnlock()
	return syncPublishedDirEntries(entries)
}

// reconcilePublishedV2Locked aligns live V2 and transaction-index state with
// any already-durable on-disk V2 manifests or published transaction-index runs
// ahead of live state (for example after an interrupted offline migration or a
// failure between manifest rename/publication and live installation). Directory
// metadata is synced before newly discovered manifests authorize live adoption
// or V1 reclamation. The caller must hold v2BuildMu, tailMutation, and
// v2Migrate.
func (f *Freezer) reconcilePublishedV2Locked(start uint64, tables []string) (uint64, error) {
	endPub, err := f.beginV2MigratePublication()
	if err != nil {
		return start, err
	}
	defer endPub()
	var (
		diskTail        uint64
		durableCoverage uint64
	)
	installedTail := f.V2Tail()
	if f.hasUnresolvedV2Publication() {
		if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
			return start, err
		} else if conflict {
			return start, fmt.Errorf("ancient V2: %w tx_infos manifest replacement must be reconciled before migration", ErrUnresolvedV2Publication)
		}
		var err error
		diskTail, durableCoverage, err = durableV2StateOnDisk(f.datadir)
		if err != nil {
			return start, fmt.Errorf("inspect durable ancient V2 coverage: %w", err)
		}
		if diskTail > installedTail {
			return start, fmt.Errorf("ancient V2: %w tail %d exceeds installed tail %d", ErrUnresolvedV2Publication, diskTail, installedTail)
		}
	}
	if durableCoverage <= start {
		liveTxCoverage := f.TransactionIndexCoverage()
		durTxCoverage := f.v2DurableTxIndexCoverage.Load()
		if liveTxCoverage < start || durTxCoverage > liveTxCoverage {
			liveTxTail := f.TransactionIndexTail()
			diskIndex, err := openTransactionIndexStoreForReload(f.datadir)
			if err != nil {
				return start, fmt.Errorf("reconcile published transaction index: %w", err)
			}
			minTxCov := liveTxCoverage
			if durTxCoverage > minTxCov {
				minTxCov = durTxCoverage
			}
			if err := validateReplacementTxIndex("reconcile transaction index", diskIndex, liveTxTail, minTxCov, start); err != nil {
				_ = diskIndex.Close()
				return start, err
			}
			if diskIndex.Coverage() > liveTxCoverage {
				if err := syncPublishedTransactionIndexDirs(f.datadir, diskIndex); err != nil {
					_ = diskIndex.Close()
					return start, err
				}
				if err := f.withRecoveryCheckReadLock(false, func() error {
					f.replaceTransactionIndexStore(diskIndex)
					f.recordDurableTxIndexCoverage(diskIndex.Coverage())
					return nil
				}); err != nil {
					_ = diskIndex.Close()
					return start, err
				}
			} else {
				_ = diskIndex.Close()
			}
		}
		if f.hasUnresolvedV2Publication() && f.v2DurableCoverage.Load() <= start && diskTail <= installedTail {
			f.clearPendingV2Publication()
		}
		return start, nil
	}
	newStore, err := openV2Store(f.datadir)
	if err != nil {
		return start, fmt.Errorf("reconcile published ancient V2: %w", err)
	}
	if err := validateV2StoreTableSet(newStore, f.configuredTableSet()); err != nil {
		_ = newStore.Close()
		return start, err
	}
	if newStore.tail != installedTail {
		gotTail := newStore.tail
		_ = newStore.Close()
		return start, fmt.Errorf("ancient V2: %w tail %d conflicts with installed tail %d", ErrUnresolvedV2Publication, gotTail, installedTail)
	}
	if newStore.coverage <= start {
		_ = newStore.Close()
		if f.v2DurableCoverage.Load() <= start && diskTail <= installedTail {
			f.clearPendingV2Publication()
		}
		return start, nil
	}
	if head := f.head.Load(); newStore.coverage > head {
		cov := newStore.coverage
		_ = newStore.Close()
		return start, fmt.Errorf("reconcile published ancient V2 coverage %d exceeds freezer head %d", cov, head)
	}
	if err := verifyV2StoreRangeIntegrity(newStore, f.configuredTableSet(), start, newStore.coverage); err != nil {
		_ = newStore.Close()
		return start, fmt.Errorf("verify reconciled ancient V2 [%d,%d): %w", start, newStore.coverage, err)
	}
	liveTxTail := f.TransactionIndexTail()
	liveTxCov := f.TransactionIndexCoverage()
	if durTx := f.v2DurableTxIndexCoverage.Load(); durTx > liveTxCov {
		liveTxCov = durTx
	}
	newIndex, err := openTransactionIndexStoreForReload(f.datadir)
	if err != nil {
		_ = newStore.Close()
		return start, fmt.Errorf("reconcile published transaction index: %w", err)
	}
	if err := validateReplacementTxIndex("reconcile transaction index", newIndex, liveTxTail, liveTxCov, newStore.coverage); err != nil {
		_ = newIndex.Close()
		_ = newStore.Close()
		return start, err
	}
	if err := syncPublishedV2Dirs(f.datadir, tables, newStore, newIndex); err != nil {
		_ = newIndex.Close()
		_ = newStore.Close()
		return start, err
	}
	var oldStore *v2Store
	var oldIndex *TransactionIndexStore
	if err := f.withRecoveryCheckReadLock(false, func() error {
		f.recordDurableV2Coverage(newStore.coverage)
		f.v2Mu.Lock()
		f.txIndexMu.Lock()
		oldStore, oldIndex = f.v2, f.txIndex
		f.v2, f.txIndex = newStore, newIndex
		f.txIndexMu.Unlock()
		f.v2Tail.Store(newStore.tail)
		f.v2PendingTailAdvance = false
		f.v2PendingTailAdvanceFrom = 0
		f.v2PendingTailAdvanceTo = 0
		f.v2PendingManifestRewrite = false
		f.v2PublishPending.Store(false)
		f.v2Mu.Unlock()
		return nil
	}); err != nil {
		_ = newIndex.Close()
		_ = newStore.Close()
		return start, err
	}
	if oldIndex != nil {
		_ = oldIndex.Close()
	}
	if oldStore != nil {
		_ = oldStore.Close()
	}
	return newStore.coverage, nil
}

// recoverPublishedDirectV2 handles the narrow same-process crash window where
// the immutable manifest reached disk but the live store was not installed.
// A manifest is the commit marker, so retrying must adopt it instead of
// rewriting or deleting any of its referenced segment files.
func (f *Freezer) recoverPublishedDirectV2(options V2MigrationOptions, start uint64) (uint64, bool, error) {
	// Fast path: when no V2 publication is unresolved, live installed coverage
	// already matches durable on-disk manifests in O(1) without scanning disk.
	if !f.hasUnresolvedV2Publication() {
		return start, false, nil
	}
	endPub, err := f.beginV2MigratePublication()
	if err != nil {
		return start, false, err
	}
	defer endPub()
	if !f.canAppendV2DirectLocked(start) {
		return start, false, fmt.Errorf("ancient V2: direct append at %d requires a fully reclaimed V1 suffix", start)
	}
	if conflict, err := f.hasPendingManifestRewriteConflict(); err != nil {
		return start, false, err
	} else if conflict {
		return start, false, fmt.Errorf("ancient V2: %w tx_infos manifest replacement must be reconciled before direct migration", ErrUnresolvedV2Publication)
	}
	installedTail := f.V2Tail()
	// Discover any disk-ahead published V2 coverage AND tail independently of
	// the caller's requested SegmentBlocks so retrying with a changed segment
	// size cannot miss an already-durable manifest or clear an unresolved tail.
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
	// Verify full compressed-payload integrity across every table in the
	// recovered direct segment(s) BEFORE installing newStore, advancing f.head,
	// or allowing the caller to delete surviving hot rows (R23-P1-4).
	if err := verifyV2StoreRangeIntegrity(newStore, f.configuredTableSet(), start, expectedEnd); err != nil {
		_ = newStore.Close()
		return start, false, fmt.Errorf("verify recovered ancient V2 segment [%d,%d): %w", start, expectedEnd, err)
	}
	liveTxTail := f.TransactionIndexTail()
	liveTxCov := f.TransactionIndexCoverage()
	if durTx := f.v2DurableTxIndexCoverage.Load(); durTx > liveTxCov {
		liveTxCov = durTx
	}
	newIndex, err := OpenTransactionIndexStore(f.datadir)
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
	// Publish head strictly before v2Tail so lock-free readers never observe
	// V2Tail() > Ancients().
	f.head.Store(expectedEnd)
	f.v2Tail.Store(newStore.tail)
	f.v2PendingTailAdvance = false
	f.v2PendingTailAdvanceFrom = 0
	f.v2PendingTailAdvanceTo = 0
	f.v2PendingManifestRewrite = false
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
	for _, kind := range tables {
		if table := f.tables[kind]; table != nil {
			if size, err := table.size(); err == nil {
				total += size
			}
		}
		f.v2Mu.RLock()
		if f.v2 != nil {
			total += f.v2.size(kind)
		}
		f.v2Mu.RUnlock()
	}
	return total
}

func (f *Freezer) replaceV2Store(store *v2Store) {
	f.v2Mu.Lock()
	oldStore := f.v2
	f.v2 = store
	if store != nil {
		f.v2Tail.Store(store.tail)
	}
	f.v2Mu.Unlock()
	if oldStore != nil {
		_ = oldStore.Close()
	}
}

// installV2Manifest makes one newly published segment family visible to
// concurrent readers without rebuilding the complete V2 store. Segment files
// are opened and validated before taking v2Mu; under the lock the append is
// infallible after continuity/table-set checks, so readers observe either the
// old prefix or the complete extended prefix. V1 reclamation happens only
// after this method returns successfully.
func (f *Freezer) installV2Manifest(manifest v2Manifest) error {
	return f.installV2ManifestState(manifest, nil, 0, false)
}

// verifyV2StoreRangeIntegrity verifies full compressed-payload integrity
// (CRC32C, Zstd decompression, exact uncompressed length, and record framing)
// for every segment in store overlapping [from, to) across all configured
// tables, ensuring no gap or corrupted recovered segment is ever installed.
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

// installV2ManifestState makes the complete published state visible under one
// v2Mu critical section. When direct is true, readers therefore cannot observe
// new V2 coverage with an old transaction-index store or logical head.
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
	var oldIndex *TransactionIndexStore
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
		}
	}
	f.v2Mu.Unlock()
	if err != nil {
		closeV2SegmentReaders(readers)
		return err
	}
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
