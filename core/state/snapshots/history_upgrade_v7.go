package snapshots

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

// HistoryV7UpgradeOptions controls online/offline transcoding of chronological
// V6 (.seg gtcblk01/gtsdcseg) + V6..V12 (.kv) history segments into key-clustered
// self-indexed V7 (.seg gtkcseg1) + V13 (.kv gtsdckv1 v13) pairs.
type HistoryV7UpgradeOptions struct {
	DryRun            bool
	Workers           int
	MaxSegments       uint64
	MinSavingsPercent uint64
	ETLBufferLimit    int
	RetainObsolete    bool
	SkipHistoryPaths  map[string]struct{}
	OnProgress        func(HistoryV7UpgradeProgress)
}

type HistoryV7UpgradeProgress struct {
	TotalEligible  int
	Completed      int
	Upgraded       int
	Skipped        int
	Deferred       int
	FromTxNum      uint64
	ToTxNum        uint64
	OldHistoryPath string
	NewHistoryPath string
	BytesBefore    uint64
	BytesAfter     uint64
	SkipReason     string
	Elapsed        time.Duration
}

type HistoryV7UpgradeResult struct {
	SnapshotDir       string   `json:"snapshotDir"`
	DryRun            bool     `json:"dryRun"`
	TotalSegments     int      `json:"totalSegments"`
	AlreadyV7         int      `json:"alreadyV7Segments"`
	EligibleV6        int      `json:"eligibleV6Segments"`
	OtherSegments     int      `json:"otherSegments"`
	Upgraded          int      `json:"upgradedSegments"`
	Skipped           int      `json:"skippedSegments"`
	Deferred          int      `json:"deferredSegments"`
	RemainingEligible int      `json:"remainingEligibleSegments"`
	SegBytesBefore    uint64   `json:"segBytesBefore"`
	AccBytesBefore    uint64   `json:"accBytesBefore"`
	IdxBytesBefore    uint64   `json:"idxBytesBefore"`
	BytesBefore       uint64   `json:"bytesBefore"`
	SegBytesAfter     uint64   `json:"segBytesAfter"`
	AccBytesAfter     uint64   `json:"accBytesAfter"`
	BytesAfter        uint64   `json:"bytesAfter"`
	BytesSaved        int64    `json:"bytesSaved"`
	SkippedPaths      []string `json:"skippedPaths,omitempty"`
	LastFromTxNum     uint64   `json:"lastFromTxNum,omitempty"`
	LastToTxNum       uint64   `json:"lastToTxNum,omitempty"`
	ElapsedSeconds    float64  `json:"elapsedSeconds"`
}

type historyV7UpgradeCandidate struct {
	candidate  historyCompactionCandidate
	accessor   SegmentRef
	index      SegmentRef
	hasIndex   bool
	accVersion uint32
	totalBytes uint64
}

type historyV7Built struct {
	entry   historyV7UpgradeCandidate
	files   historyKeyClusteredBuiltFiles
	skipped bool
	reason  string
}

func probeHistorySegmentMagic(dir string, ref SegmentRef) ([8]byte, bool, error) {
	var magic [8]byte
	if ref.Path == "" {
		return magic, false, nil
	}
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return magic, false, err
	}
	_, readErr := io.ReadFull(f, magic[:])
	closeErr := f.Close()
	if readErr != nil {
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return magic, false, nil
		}
		return magic, false, readErr
	}
	if closeErr != nil {
		return magic, false, closeErr
	}
	return magic, true, nil
}

func collectHistoryV7UpgradeCandidates(dir string, manifest *Manifest, skip map[string]struct{}) (eligible []historyV7UpgradeCandidate, alreadyV7, eligibleV6, other, total int, err error) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, 0, 0, 0, 0, errors.New("snapshots: state-domain-change dataset unavailable")
	}
	candidates := historyCompactionCandidates(manifest, cfg)
	total = len(candidates)
	for _, c := range candidates {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			other++
			continue
		}
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		if !okAcc {
			other++
			continue
		}
		idxRef, hasIdx := historyCompactionCompanion(c, SegmentInverted)
		segMagic, okMagic, probeErr := probeHistorySegmentMagic(dir, c.history)
		if probeErr != nil {
			return nil, 0, 0, 0, 0, fmt.Errorf("snapshots: probe history %q: %w", c.history.Path, probeErr)
		}
		if !okMagic {
			other++
			continue
		}
		if segMagic == historyKeyClusteredSegmentMagic {
			alreadyV7++
			continue
		}
		if string(segMagic[:]) == historyReferenceMagic {
			other++
			continue
		}
		if string(segMagic[:]) != compressedBlockMagic && segMagic != stateDomainChangeBinarySegmentMagic {
			other++
			continue
		}
		accVer, isRawKV, kvErr := probeHistoryAccessorV12Version(dir, accRef)
		if kvErr != nil {
			return nil, 0, 0, 0, 0, fmt.Errorf("snapshots: probe accessor %q: %w", accRef.Path, kvErr)
		}
		if !isRawKV || !isStateDomainChangeKeyAccessor(accVer) || isHistoryKeyClusteredAccessor(accVer) {
			other++
			continue
		}
		if _, ignored := skip[c.history.Path]; ignored {
			other++
			continue
		}
		totalBytes := c.history.Size + accRef.Size
		if hasIdx {
			totalBytes += idxRef.Size
		}
		eligibleV6++
		eligible = append(eligible, historyV7UpgradeCandidate{
			candidate:  c,
			accessor:   accRef,
			index:      idxRef,
			hasIndex:   hasIdx,
			accVersion: accVer,
			totalBytes: totalBytes,
		})
	}
	// Upgrade largest segments first so the highest-yield Stage-2 segments
	// reclaim disk space earliest.
	sort.Slice(eligible, func(i, j int) bool {
		if eligible[i].totalBytes != eligible[j].totalBytes {
			return eligible[i].totalBytes > eligible[j].totalBytes
		}
		return eligible[i].candidate.history.FromTxNum < eligible[j].candidate.history.FromTxNum
	})
	return eligible, alreadyV7, eligibleV6, other, total, nil
}

// UpgradeHistoryV7Context transcodes eligible chronological V6 + V6..V12
// state-domain-change segments into key-clustered V7 (.seg gtkcseg1) +
// ultra-compact V13 (.kv gtsdckv1 v13, SelfIndexed=true) pairs.
//
// Each upgraded segment is proved lossless before atomic manifest publication:
//   - Bit-exact StateTxRange SHA-256 parity
//   - Bit-exact sorted dictionary SHA-256 parity
//   - Exact 128-bit commutative multiset commitment over every
//     (keyID, txNum, txSubSeq, prevExists, prev) record read back from V7
//   - Complete O(1)-RAM lockstep V7 <-> V13 companion verification
func UpgradeHistoryV7Context(ctx context.Context, dir string, opts HistoryV7UpgradeOptions) (*HistoryV7UpgradeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dir == "" {
		return nil, errors.New("snapshots: V7 history upgrade directory is empty")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	rootSyncFn := func(d string) error {
		return syncSnapshotOutputDirWithSync(d, filepath.Join(d, ManifestFile), nil)
	}
	// KC-05: If an earlier interrupted publication (e.g. post-rename dir-sync
	// or staging rebind failure) left staging cold dependencies unreconciled
	// (ready == false), reconcile and restore readiness BEFORE attempting any
	// further V7 upgrades or returning success on an already-current retry.
	if !opts.DryRun {
		if bound, present := historyStagingRetentionFor(dir); present && !bound.isReady() {
			if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, rootSyncFn); err != nil {
				return nil, err
			}
			if !bound.isReady() {
				return nil, errors.New("snapshots: history staging cold dependencies not reconciled")
			}
		}
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	if !opts.DryRun && manifest.HistoryStagingResetEpoch != 0 && !historyStagingColdRetentionActive(dir) {
		return nil, errors.New("snapshots: refusing V7 upgrade on staging reset-epoch manifest without bound staging manager")
	}
	eligible, alreadyV7, eligibleV6, other, total, err := collectHistoryV7UpgradeCandidates(dir, manifest, opts.SkipHistoryPaths)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	res := &HistoryV7UpgradeResult{
		SnapshotDir:       dir,
		DryRun:            opts.DryRun,
		TotalSegments:     total,
		AlreadyV7:         alreadyV7,
		EligibleV6:        eligibleV6,
		OtherSegments:     other,
		RemainingEligible: len(eligible),
	}
	for _, e := range eligible {
		res.SegBytesBefore += e.candidate.history.Size
		res.AccBytesBefore += e.accessor.Size
		if e.hasIndex {
			res.IdxBytesBefore += e.index.Size
		}
		res.BytesBefore += e.totalBytes
	}
	if opts.DryRun {
		res.SegBytesAfter = res.SegBytesBefore
		res.AccBytesAfter = res.AccBytesBefore
		res.BytesAfter = res.BytesBefore
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, nil
	}
	reconcileAndSyncFinal := func() error {
		if err := rootSyncFn(dir); err != nil {
			return err
		}
		if bound, present := historyStagingRetentionFor(dir); present && !bound.isReady() {
			if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, rootSyncFn); err != nil {
				return err
			}
			if !bound.isReady() {
				return errors.New("snapshots: history staging cold dependencies not reconciled")
			}
		}
		return nil
	}
	if len(eligible) == 0 {
		res.SegBytesAfter = res.SegBytesBefore
		res.AccBytesAfter = res.AccBytesBefore
		res.BytesAfter = res.BytesBefore
		if err := reconcileAndSyncFinal(); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, nil
	}
	if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, jErr
	} else if pending {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, errPendingHistoryMigrationJournal
	}

	// KC-16: Filter out candidates currently protected by active staging proof
	// reads BEFORE applying MaxSegments so a busy largest segment is deferred
	// without repeated wasted transcoding or starving other eligible segments.
	rawCandidates := make([]historyCompactionCandidate, len(eligible))
	for i, e := range eligible {
		rawCandidates[i] = e.candidate
	}
	allowedCandidates := filterHistoryProofProtectedCandidates(dir, rawCandidates)
	allowedPaths := make(map[string]struct{}, len(allowedCandidates))
	for _, c := range allowedCandidates {
		allowedPaths[c.history.Path] = struct{}{}
	}
	workList := make([]historyV7UpgradeCandidate, 0, len(allowedCandidates))
	for _, e := range eligible {
		if _, ok := allowedPaths[e.candidate.history.Path]; !ok {
			res.Deferred++
			continue
		}
		workList = append(workList, e)
	}
	if opts.MaxSegments > 0 && uint64(len(workList)) > opts.MaxSegments {
		workList = workList[:opts.MaxSegments]
	}
	// Reset byte totals to track only segments completed in this run.
	res.SegBytesBefore = 0
	res.AccBytesBefore = 0
	res.IdxBytesBefore = 0
	res.BytesBefore = 0
	if len(workList) == 0 {
		if err := reconcileAndSyncFinal(); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, nil
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = min(2, max(1, runtime.GOMAXPROCS(0)))
	}
	if workers > len(workList) {
		workers = len(workList)
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan historyV7UpgradeCandidate)
	var publishMu sync.Mutex
	var firstErr error
	var errOnce sync.Once
	setErr := func(e error) {
		if e == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = e
			cancel()
		})
	}

	completed := 0
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for entry := range jobs {
				if err := contextError(workCtx); err != nil {
					return
				}
				built, err := transcodeHistorySegmentToV7Files(workCtx, dir, entry, opts.MinSavingsPercent, opts.ETLBufferLimit)
				if err != nil {
					setErr(err)
					return
				}
				publishMu.Lock()
				if built.skipped {
					completed++
					res.Skipped++
					res.RemainingEligible--
					res.SegBytesBefore += entry.candidate.history.Size
					res.AccBytesBefore += entry.accessor.Size
					if entry.hasIndex {
						res.IdxBytesBefore += entry.index.Size
					}
					res.BytesBefore += entry.totalBytes
					res.SegBytesAfter += entry.candidate.history.Size
					res.AccBytesAfter += entry.accessor.Size
					res.BytesAfter += entry.totalBytes
					res.SkippedPaths = append(res.SkippedPaths, entry.candidate.history.Path)
					if opts.OnProgress != nil {
						opts.OnProgress(HistoryV7UpgradeProgress{
							TotalEligible:  len(workList),
							Completed:      completed,
							Upgraded:       res.Upgraded,
							Skipped:        res.Skipped,
							Deferred:       res.Deferred,
							FromTxNum:      entry.candidate.history.FromTxNum,
							ToTxNum:        entry.candidate.history.ToTxNum,
							OldHistoryPath: entry.candidate.history.Path,
							BytesBefore:    entry.totalBytes,
							BytesAfter:     entry.totalBytes,
							SkipReason:     built.reason,
							Elapsed:        time.Since(started),
						})
					}
					publishMu.Unlock()
					continue
				}
				newHistPath, published, skipReason, deferred, pubErr := publishHistoryV7Built(workCtx, dir, built, !opts.RetainObsolete)
				if published {
					// KC-05: Preserve accurate publication statistics whenever
					// manifest publication committed, even if a post-publish
					// step (staging rebind or obsolete file deletion) errored.
					completed++
					newTotal := built.files.SegSize + built.files.AccSize
					res.Upgraded++
					res.RemainingEligible--
					res.SegBytesBefore += entry.candidate.history.Size
					res.AccBytesBefore += entry.accessor.Size
					if entry.hasIndex {
						res.IdxBytesBefore += entry.index.Size
					}
					res.BytesBefore += entry.totalBytes
					res.SegBytesAfter += built.files.SegSize
					res.AccBytesAfter += built.files.AccSize
					res.BytesAfter += newTotal
					res.BytesSaved += signedByteSavings(entry.totalBytes, newTotal)
					res.LastFromTxNum = entry.candidate.history.FromTxNum
					res.LastToTxNum = entry.candidate.history.ToTxNum
					if opts.OnProgress != nil {
						opts.OnProgress(HistoryV7UpgradeProgress{
							TotalEligible:  len(workList),
							Completed:      completed,
							Upgraded:       res.Upgraded,
							Skipped:        res.Skipped,
							Deferred:       res.Deferred,
							FromTxNum:      entry.candidate.history.FromTxNum,
							ToTxNum:        entry.candidate.history.ToTxNum,
							OldHistoryPath: entry.candidate.history.Path,
							NewHistoryPath: newHistPath,
							BytesBefore:    entry.totalBytes,
							BytesAfter:     newTotal,
							Elapsed:        time.Since(started),
						})
					}
				}
				if pubErr != nil {
					publishMu.Unlock()
					setErr(pubErr)
					return
				}
				if !published {
					completed++
					if deferred {
						res.Deferred++
					} else {
						res.Skipped++
						res.RemainingEligible--
						res.SkippedPaths = append(res.SkippedPaths, entry.candidate.history.Path)
					}
					if opts.OnProgress != nil {
						opts.OnProgress(HistoryV7UpgradeProgress{
							TotalEligible:  len(workList),
							Completed:      completed,
							Upgraded:       res.Upgraded,
							Skipped:        res.Skipped,
							Deferred:       res.Deferred,
							FromTxNum:      entry.candidate.history.FromTxNum,
							ToTxNum:        entry.candidate.history.ToTxNum,
							OldHistoryPath: entry.candidate.history.Path,
							BytesBefore:    entry.totalBytes,
							BytesAfter:     entry.totalBytes,
							SkipReason:     skipReason,
							Elapsed:        time.Since(started),
						})
					}
					publishMu.Unlock()
					continue
				}
				publishMu.Unlock()
			}
		}()
	}

sendLoop:
	for _, entry := range workList {
		select {
		case <-workCtx.Done():
			break sendLoop
		case jobs <- entry:
		}
	}
	close(jobs)
	wg.Wait()

	if firstErr != nil {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, firstErr
	}
	if err := contextError(ctx); err != nil {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, err
	}
	if err := reconcileAndSyncFinal(); err != nil {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, err
	}
	res.ElapsedSeconds = time.Since(started).Seconds()
	return res, nil
}

// mixHistoryV7RecordHash computes an independent 128-bit SplitMix64 digest over
// one canonical history tuple (keyID, txNum, txSubSeq, prevExists, prev).
// Summing both lanes modulo 2^64 across all records proves an exact bijection
// between chronological V6 .seg and key-clustered V7 .seg regardless of order.
func mixHistoryV7RecordHash(keyID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) (uint64, uint64) {
	var flag uint64
	if prevExists {
		flag = 1
	}
	a := txNum ^ (uint64(keyID) * 0x9e3779b97f4a7c15) ^ (uint64(txSubSeq) * 0xbf58476d1ce4e5b9) ^ (flag << 63) ^ uint64(len(prev))
	b := (uint64(keyID) + 0x9e3779b97f4a7c15) ^ (txNum * 0x94d049bb133111eb) ^ (uint64(txSubSeq) * 0x517cc1b727220a95) ^ (flag * 0xd6e8feb86659fd93) ^ (uint64(len(prev)) << 17)

	i := 0
	for ; i+8 <= len(prev); i += 8 {
		w := binary.LittleEndian.Uint64(prev[i : i+8])
		a = (a ^ w) * 0xbf58476d1ce4e5b9
		a ^= a >> 27
		b = (b ^ (w + 0x9e3779b97f4a7c15)) * 0x94d049bb133111eb
		b ^= b >> 31
	}
	if i < len(prev) {
		var tail uint64
		for shift := uint(0); i < len(prev); i, shift = i+1, shift+8 {
			tail |= uint64(prev[i]) << shift
		}
		a = (a ^ tail) * 0xbf58476d1ce4e5b9
		b = (b ^ (tail + 0x517cc1b727220a95)) * 0x94d049bb133111eb
	}

	a = (a ^ (a >> 30)) * 0xbf58476d1ce4e5b9
	a = (a ^ (a >> 27)) * 0x94d049bb133111eb
	a ^= a >> 31

	b = (b ^ (b >> 30)) * 0x94d049bb133111eb
	b = (b ^ (b >> 27)) * 0xbf58476d1ce4e5b9
	b ^= b >> 31
	return a, b
}

func transcodeHistorySegmentToV7Files(
	ctx context.Context,
	dir string,
	entry historyV7UpgradeCandidate,
	minSavingsPercent uint64,
	etlBufferLimit int,
) (historyV7Built, error) {
	if err := contextError(ctx); err != nil {
		return historyV7Built{}, err
	}
	oldH, oldA := entry.candidate.history, entry.accessor

	// KC-01: Authenticate both source .seg and .kv against their manifest
	// SHA-256 checksums and root/path bindings before reading a single record,
	// then construct readers directly from the authenticated file descriptors.
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: bind snapshot root for V7 upgrade of %q: %w", oldH.Path, err)
	}
	segRaw, segStat, segNormRel, segPhys, segFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, oldH, true)
	if err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: authenticate history %q for V7 upgrade: %w", oldH.Path, err)
	}
	segReader, logicalSize, segHeader, err := openHistorySegmentFromFileContext(ctx, dir, oldH, segRaw, segStat, 1, false)
	if err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: open history %q for V7 upgrade: %w", oldH.Path, err)
	}
	segClosed := false
	defer func() {
		if !segClosed {
			_ = segReader.Close()
		}
	}()

	if segHeader.version != stateDomainChangeBinaryVersionV6 {
		return historyV7Built{entry: entry, skipped: true, reason: "non-v6-history"}, nil
	}
	if segHeader.count == 0 {
		return historyV7Built{entry: entry, skipped: true, reason: "empty"}, nil
	}
	if segHeader.fromTxNum != oldH.FromTxNum || segHeader.toTxNum != oldH.ToTxNum {
		return historyV7Built{}, fmt.Errorf("snapshots: history %q range [%d,%d] != manifest [%d,%d]", oldH.Path, segHeader.fromTxNum, segHeader.toTxNum, oldH.FromTxNum, oldH.ToTxNum)
	}

	accRaw, accStat, accNormRel, accPhys, accFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, oldA, true)
	if err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: authenticate accessor %q for V7 upgrade: %w", oldA.Path, err)
	}
	accReader, accHeader, accSize, err := openStateDomainChangeBinaryAccessorFromFileContext(ctx, oldA, accRaw, accStat, 1)
	if err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: open accessor %q for V7 upgrade: %w", oldA.Path, err)
	}
	accClosed := false
	defer func() {
		if !accClosed {
			_ = accReader.Close()
		}
	}()

	if !isStateDomainChangeKeyAccessor(accHeader.version) || isHistoryKeyClusteredAccessor(accHeader.version) {
		return historyV7Built{entry: entry, skipped: true, reason: "unsupported-accessor"}, nil
	}
	v6AccHeader, err := decodeStateDomainChangeBinaryAccessorKeyHeader(contextReaderAt{ctx: ctx, r: accReader}, accSize)
	if err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: decode accessor %q for V7 upgrade: %w", oldA.Path, err)
	}
	if v6AccHeader.recordCount != segHeader.count || v6AccHeader.fromTxNum != segHeader.fromTxNum || v6AccHeader.toTxNum != segHeader.toTxNum {
		return historyV7Built{}, fmt.Errorf("snapshots: history %q and accessor %q counts/ranges mismatch", oldH.Path, oldA.Path)
	}
	segDigest, err := readStateDomainChangeBinaryV6DictionaryCommitment(segReader)
	if err != nil {
		return historyV7Built{}, err
	}
	if segDigest != v6AccHeader.dictionaryDigest {
		return historyV7Built{}, fmt.Errorf("snapshots: history %q and accessor %q dictionary digest mismatch", oldH.Path, oldA.Path)
	}

	// Step 1: Read & hash source StateTxRange table verbatim.
	txRangeCount, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(segReader, logicalSize, oldH, segHeader)
	if err != nil {
		return historyV7Built{}, err
	}
	txTableBytes := txRangeCount * stateDomainChangeBinaryTxRangeSize
	txRaw := make([]byte, txTableBytes)
	if txTableBytes > 0 {
		txStart := stateDomainChangeBinaryTxRangeTableStart(segHeader.version) + 8
		if _, err := segReader.ReadAt(txRaw, int64(txStart)); err != nil {
			return historyV7Built{}, fmt.Errorf("snapshots: read StateTxRange table of %q: %w", oldH.Path, err)
		}
	}
	srcTxHash := sha256.Sum256(txRaw)

	// Step 2: Single sequential pass over source V6 .seg collecting
	// (keyID, txNum, txSubSeq) -> (prevExists, prev) into bounded ETL while
	// computing the 128-bit commutative multiset commitment.
	etlOpts := etl.Options{
		TempDir:     filepath.Join(dir, "etl"),
		BufferLimit: etlBufferLimit,
	}
	if etlOpts.BufferLimit <= 0 {
		etlOpts.BufferLimit = 64 << 20
	}
	collector, err := etl.NewCollector(etlOpts)
	if err != nil {
		return historyV7Built{}, err
	}
	defer collector.Close()

	var compressedRecords *compressedBlockReader
	if contextual, ok := segReader.(*stateDomainChangeHistoryReader); ok {
		compressedRecords, _ = contextual.historySegmentReader.(*compressedBlockReader)
	}

	// Track referenced dictionary keyIDs so legal V6 segments containing
	// zero-posting dictionary keys (KC-10) can be densely remapped without
	// dropping any record or failing on gaps.
	usedKeyBits := make([]uint64, (v6AccHeader.keyCount+63)/64)
	var usedKeyCount uint64

	var (
		offset            = payloadOffset
		compressedScratch []byte
		rawFrameHdr       [21]byte
		rawPrevScratch    []byte
		v6Change          rawdb.StateDomainChange
		etlKey            [16]byte
		etlVal            []byte
		prevTx            uint64
		txSubSeq          uint32
		srcHashLo         uint64
		srcHashHi         uint64
	)
	for i := uint64(0); i < segHeader.count; i++ {
		if i&1023 == 0 {
			if err := contextError(ctx); err != nil {
				return historyV7Built{}, err
			}
		}
		var (
			keyID      uint32
			txNum      uint64
			prevExists bool
			prevBytes  []byte
			nextOff    uint64
		)
		if compressedRecords != nil {
			var payload []byte
			var borrowed bool
			payload, nextOff, borrowed, err = compressedRecords.ReadRecordFrameAt(offset, compressedScratch)
			if err != nil {
				return historyV7Built{}, fmt.Errorf("snapshots: read V6 record %d of %q: %w", i, oldH.Path, err)
			}
			if !borrowed {
				compressedScratch = payload
			}
			keyID, err = decodeStateDomainChangeRecordV6Into(payload, &v6Change)
			if err != nil {
				return historyV7Built{}, fmt.Errorf("snapshots: decode V6 record %d of %q: %w", i, oldH.Path, err)
			}
			txNum = v6Change.TxNum
			prevExists = v6Change.PrevExists
			prevBytes = v6Change.Prev
		} else {
			if offset > logicalSize || logicalSize-offset < 21 {
				return historyV7Built{}, io.ErrUnexpectedEOF
			}
			if _, err := segReader.ReadAt(rawFrameHdr[:], int64(offset)); err != nil {
				return historyV7Built{}, err
			}
			payloadLen := uint64(binary.BigEndian.Uint32(rawFrameHdr[0:4]))
			keyID = binary.BigEndian.Uint32(rawFrameHdr[4:8])
			txNum = binary.BigEndian.Uint64(rawFrameHdr[8:16])
			if rawFrameHdr[16] > 1 {
				return historyV7Built{}, errors.New("snapshots: invalid V6 prevExists byte")
			}
			prevExists = rawFrameHdr[16] == 1
			prevLen := uint64(binary.BigEndian.Uint32(rawFrameHdr[17:21]))
			if payloadLen != 17+prevLen || payloadLen > logicalSize-offset-4 {
				return historyV7Built{}, errors.New("snapshots: malformed V6 record frame length")
			}
			if prevLen > 0 {
				if uint64(cap(rawPrevScratch)) < prevLen {
					rawPrevScratch = make([]byte, prevLen)
				} else {
					rawPrevScratch = rawPrevScratch[:prevLen]
				}
				if _, err := segReader.ReadAt(rawPrevScratch, int64(offset+21)); err != nil {
					return historyV7Built{}, err
				}
				prevBytes = rawPrevScratch
			}
			nextOff = offset + 4 + payloadLen
		}
		if uint64(keyID) >= v6AccHeader.keyCount {
			return historyV7Built{}, fmt.Errorf("snapshots: V6 record %d keyID %d >= keyCount %d", i, keyID, v6AccHeader.keyCount)
		}
		wordIdx := uint64(keyID) >> 6
		bitMask := uint64(1) << (uint64(keyID) & 63)
		if usedKeyBits[wordIdx]&bitMask == 0 {
			usedKeyBits[wordIdx] |= bitMask
			usedKeyCount++
		}
		if txNum < segHeader.fromTxNum || txNum > segHeader.toTxNum {
			return historyV7Built{}, fmt.Errorf("snapshots: V6 record %d txNum %d outside [%d,%d]", i, txNum, segHeader.fromTxNum, segHeader.toTxNum)
		}
		if i == 0 || txNum != prevTx {
			if i > 0 && txNum < prevTx {
				return historyV7Built{}, fmt.Errorf("snapshots: V6 record %d txNum regressed %d < %d", i, txNum, prevTx)
			}
			txSubSeq = 0
			prevTx = txNum
		} else {
			txSubSeq++
		}
		lo, hi := mixHistoryV7RecordHash(keyID, txNum, txSubSeq, prevExists, prevBytes)
		srcHashLo += lo
		srcHashHi += hi

		binary.BigEndian.PutUint32(etlKey[0:4], keyID)
		binary.BigEndian.PutUint64(etlKey[4:12], txNum)
		binary.BigEndian.PutUint32(etlKey[12:16], txSubSeq)
		need := 1 + len(prevBytes)
		if cap(etlVal) < need {
			etlVal = make([]byte, need)
		} else {
			etlVal = etlVal[:need]
		}
		if prevExists {
			etlVal[0] = 1
		} else {
			etlVal[0] = 0
		}
		copy(etlVal[1:], prevBytes)
		if err := collector.Put(etlKey[:], etlVal); err != nil {
			return historyV7Built{}, err
		}
		offset = nextOff
	}
	if offset != logicalSize {
		return historyV7Built{}, fmt.Errorf("snapshots: source V6 history %q has trailing bytes (%d != %d)", oldH.Path, offset, logicalSize)
	}
	// KC-01: Verify source .seg descriptor and path binding remained unchanged
	// throughout the full sequential scan before closing the descriptor.
	if err := rootBinding.verify(oldH.Path); err != nil {
		return historyV7Built{}, err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segRaw, segStat, segFP, oldH.Path); err != nil {
		return historyV7Built{}, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, segPhys, segStat, oldH.Path); err != nil {
		return historyV7Built{}, err
	}
	// Close source .seg early so its page buffers are freed before V7 emission.
	if err := segReader.Close(); err != nil {
		return historyV7Built{}, err
	}
	segClosed = true

	// Step 3: Stream sorted (keyID, txNum, txSubSeq) records from ETL in lockstep
	// with sequential source .kv dictionary blocks directly into V7 + V13 writer.
	accBlocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(contextReaderAt{ctx: ctx, r: accReader}, v6AccHeader)
	if err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: read source dictionary directory %q: %w", oldA.Path, err)
	}
	var ownerCache *historyOwnerPageCache
	if v6AccHeader.owners != nil {
		ownerCache = newHistoryOwnerPageCache()
	}
	srcBlockKeys := uint64(v6AccHeader.effectiveBlockKeys())
	curSrcBlockIdx := -1
	var curSrcRecords []stateDomainChangeBinaryAccessorV6Record
	srcKeyByID := func(keyID uint32) ([]byte, error) {
		bi := int(uint64(keyID) / srcBlockKeys)
		if bi < 0 || bi >= len(accBlocks) {
			return nil, errors.New("snapshots: source keyID outside dictionary directory")
		}
		if bi != curSrcBlockIdx {
			recs, err := stateDomainChangeBinaryAccessorV6ReadBlockWithOwnerCache(
				contextReaderAt{ctx: ctx, r: accReader}, accSize, v6AccHeader, accBlocks[bi], uint32(uint64(bi)*srcBlockKeys), ownerCache,
			)
			if err != nil {
				return nil, err
			}
			curSrcBlockIdx = bi
			curSrcRecords = recs
		}
		within := int(uint64(keyID) % srcBlockKeys)
		if within >= len(curSrcRecords) {
			return nil, errors.New("snapshots: source keyID outside dictionary block")
		}
		return curSrcRecords[within].key, nil
	}

	scratchDir := filepath.Dir(filepath.Join(dir, oldH.Path))
	scratchBase := fmt.Sprintf(".v7-upgrade-%d-%d", oldH.FromTxNum, oldH.ToTxNum)
	var knownDictDigest *[sha256.Size]byte
	if usedKeyCount == v6AccHeader.keyCount {
		digestCopy := v6AccHeader.dictionaryDigest
		knownDictDigest = &digestCopy
	}
	writer, err := newHistoryKeyClusteredWriter(ctx, historyKeyClusteredWriterOptions{
		Dir:                  scratchDir,
		BaseName:             scratchBase,
		FromTxNum:            segHeader.fromTxNum,
		ToTxNum:              segHeader.toTxNum,
		KnownRecordCount:     segHeader.count,
		KnownKeyCount:        usedKeyCount,
		KnownDictDigest:      knownDictDigest,
		UseBetterCompression: true,
	}, func(dst io.Writer) (uint64, error) {
		if len(txRaw) > 0 {
			if _, err := dst.Write(txRaw); err != nil {
				return 0, err
			}
		}
		return txRangeCount, nil
	})
	if err != nil {
		return historyV7Built{}, err
	}
	writerFinished := false
	defer func() {
		if !writerFinished {
			writer.Abort()
		}
	}()

	var (
		activeSrcKeyID  uint32
		activeDenseID   uint32
		emittedKeys     uint64
		etlRecs         uint64
		etlSrcHashLo    uint64
		etlSrcHashHi    uint64
		wantDenseHashLo uint64
		wantDenseHashHi uint64
		inKey           bool
	)
	denseDictHash := sha256.New()
	var keyLenBuf [4]byte
	etlOut := &funcETLWriter{
		put: func(k, v []byte) error {
			if err := contextError(ctx); err != nil {
				return err
			}
			if len(k) != 16 || len(v) < 1 {
				return errors.New("snapshots: corrupt V7 upgrade ETL entry")
			}
			srcKeyID := binary.BigEndian.Uint32(k[0:4])
			txNum := binary.BigEndian.Uint64(k[4:12])
			txSubSeq := binary.BigEndian.Uint32(k[12:16])
			prevExists := v[0] == 1
			prev := v[1:]
			if !inKey || srcKeyID != activeSrcKeyID {
				if inKey {
					if srcKeyID <= activeSrcKeyID {
						return fmt.Errorf("snapshots: V7 upgrade ETL keyID regressed (%d <= %d)", srcKeyID, activeSrcKeyID)
					}
					if err := writer.EndKey(); err != nil {
						return err
					}
				}
				if uint64(srcKeyID) >= v6AccHeader.keyCount || usedKeyBits[uint64(srcKeyID)>>6]&(uint64(1)<<(uint64(srcKeyID)&63)) == 0 {
					return fmt.Errorf("snapshots: V7 upgrade ETL emitted unreferenced source keyID %d", srcKeyID)
				}
				keyBytes, err := srcKeyByID(srcKeyID)
				if err != nil {
					return err
				}
				if err := writer.BeginKey(keyBytes); err != nil {
					return err
				}
				binary.BigEndian.PutUint32(keyLenBuf[:], uint32(len(keyBytes)))
				_, _ = denseDictHash.Write(keyLenBuf[:])
				_, _ = denseDictHash.Write(keyBytes)
				activeSrcKeyID = srcKeyID
				activeDenseID = uint32(emittedKeys)
				emittedKeys++
				inKey = true
			}
			loSrc, hiSrc := mixHistoryV7RecordHash(srcKeyID, txNum, txSubSeq, prevExists, prev)
			etlSrcHashLo += loSrc
			etlSrcHashHi += hiSrc
			loDense, hiDense := mixHistoryV7RecordHash(activeDenseID, txNum, txSubSeq, prevExists, prev)
			wantDenseHashLo += loDense
			wantDenseHashHi += hiDense
			etlRecs++
			return writer.AddRecord(txNum, txSubSeq, prevExists, prev)
		},
	}
	if _, err := loadHistoryETLContext(ctx, collector, etlOut); err != nil {
		return historyV7Built{}, err
	}
	if inKey {
		if err := writer.EndKey(); err != nil {
			return historyV7Built{}, err
		}
	}
	if emittedKeys != usedKeyCount || etlRecs != segHeader.count || etlSrcHashLo != srcHashLo || etlSrcHashHi != srcHashHi {
		return historyV7Built{}, fmt.Errorf("snapshots: V7 upgrade ETL parity mismatch (keys=%d/%d recs=%d/%d)",
			emittedKeys, usedKeyCount, etlRecs, segHeader.count)
	}
	var wantDictDigest [sha256.Size]byte
	copy(wantDictDigest[:], denseDictHash.Sum(nil))
	if usedKeyCount == v6AccHeader.keyCount && wantDictDigest != v6AccHeader.dictionaryDigest {
		return historyV7Built{}, errors.New("snapshots: V7 upgrade dense dictionary digest mismatch")
	}

	// KC-01: Verify source .kv descriptor and path binding remained unchanged
	// across all dictionary block reads before closing and finalizing.
	if err := rootBinding.verify(oldA.Path); err != nil {
		return historyV7Built{}, err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, oldA.Path); err != nil {
		return historyV7Built{}, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, oldA.Path); err != nil {
		return historyV7Built{}, err
	}
	if err := accReader.Close(); err != nil {
		return historyV7Built{}, err
	}
	accClosed = true

	builtFiles, err := writer.Finish()
	if err != nil {
		return historyV7Built{}, err
	}
	writerFinished = true
	keepFiles := false
	defer func() {
		if !keepFiles {
			if builtFiles.SegTmpPath != "" {
				_ = os.Remove(builtFiles.SegTmpPath)
			}
			if builtFiles.AccTmpPath != "" {
				_ = os.Remove(builtFiles.AccTmpPath)
			}
		}
	}()

	// Step 4: Enforce net savings gate before read-back verification/publish.
	newTotalBytes := builtFiles.SegSize + builtFiles.AccSize
	if newTotalBytes >= entry.totalBytes {
		return historyV7Built{entry: entry, skipped: true, reason: "no-savings"}, nil
	}
	if minSavingsPercent >= 100 {
		return historyV7Built{entry: entry, skipped: true, reason: "below-min-savings"}, nil
	}
	if minSavingsPercent > 0 {
		saved := entry.totalBytes - newTotalBytes
		if saved*100 < entry.totalBytes*minSavingsPercent {
			return historyV7Built{entry: entry, skipped: true, reason: "below-min-savings"}, nil
		}
	}

	// Step 5: Fail-closed full read-back verification of newly written V7 .seg + V13 .kv:
	//   1) Exact StateTxRange table SHA-256 == srcTxHash
	//   2) Full lockstep V7 <-> V13 companion verification
	//   3) Exact 128-bit commutative multiset commitment == (wantDenseHashLo, wantDenseHashHi)
	if err := verifyUpgradedV7TempFiles(ctx, builtFiles, segHeader, usedKeyCount, wantDictDigest, txRangeCount, srcTxHash, wantDenseHashLo, wantDenseHashHi); err != nil {
		return historyV7Built{}, fmt.Errorf("snapshots: V7 upgrade read-back proof failed for %q: %w", oldH.Path, err)
	}

	keepFiles = true
	return historyV7Built{entry: entry, files: builtFiles}, nil
}

func verifyUpgradedV7TempFiles(
	ctx context.Context,
	built historyKeyClusteredBuiltFiles,
	srcSegHeader stateDomainChangeBinaryHeader,
	wantKeyCount uint64,
	wantDictDigest [sha256.Size]byte,
	wantTxRangeCount uint64,
	wantTxHash [sha256.Size]byte,
	wantHashLo, wantHashHi uint64,
) error {
	segFile, err := os.Open(built.SegTmpPath)
	if err != nil {
		return err
	}
	segStat, err := segFile.Stat()
	if err != nil {
		_ = segFile.Close()
		return err
	}
	if uint64(segStat.Size()) != built.SegSize {
		_ = segFile.Close()
		return fmt.Errorf("V7 temp seg size %d != %d", segStat.Size(), built.SegSize)
	}
	kc, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, segFile, segStat, 1)
	if err != nil {
		return err
	}
	defer kc.Close()

	if kc.header.fromTxNum != srcSegHeader.fromTxNum ||
		kc.header.toTxNum != srcSegHeader.toTxNum ||
		kc.header.count != srcSegHeader.count ||
		kc.keyCount != wantKeyCount ||
		kc.dictDigest != wantDictDigest ||
		kc.txRangeCount != wantTxRangeCount {
		return errors.New("V7 read-back header metadata mismatch")
	}

	// Verify bit-exact StateTxRange table SHA-256.
	txTableBytes := wantTxRangeCount * stateDomainChangeBinaryTxRangeSize
	dstTxRaw := make([]byte, txTableBytes)
	if txTableBytes > 0 {
		if _, err := kc.ReadAt(dstTxRaw, int64(historyKeyClusteredHeaderSize+8)); err != nil {
			return err
		}
	}
	if sha256.Sum256(dstTxRaw) != wantTxHash {
		return errors.New("V7 read-back StateTxRange SHA-256 mismatch")
	}

	// Verify V13 accessor structure and lockstep V7 <-> V13 correspondence.
	// The 128-bit multiset proof below already proves an exact bijection with
	// the authenticated sequential V6 stream's dense 0..k-1 per-tx ordinals.
	accFile, err := os.Open(built.AccTmpPath)
	if err != nil {
		return err
	}
	accStat, err := accFile.Stat()
	if err != nil {
		_ = accFile.Close()
		return err
	}
	if uint64(accStat.Size()) != built.AccSize {
		_ = accFile.Close()
		return fmt.Errorf("V13 temp accessor size %d != %d", accStat.Size(), built.AccSize)
	}
	accPages := newHistoryAccessorPages(ctx, accFile, built.AccSize)
	defer accPages.Close()

	if err := verifyHistoryKeyClusteredCompanionPairWithOptions(ctx, kc, contextReaderAt{ctx: ctx, r: accPages}, built.AccSize, false); err != nil {
		return err
	}

	// Verify exact 128-bit commutative multiset commitment across EVERY record
	// decoded back from the V7 pages.
	var dstHashLo, dstHashHi, dstRecs uint64
	for pageIdx, entry := range kc.pages {
		if err := contextError(ctx); err != nil {
			return err
		}
		raw, err := kc.readPageRaw(ctx, pageIdx)
		if err != nil {
			return err
		}
		if err := iterateClusteredPageRecords(raw, entry, func(keyID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) error {
			lo, hi := mixHistoryV7RecordHash(keyID, txNum, txSubSeq, prevExists, prev)
			dstHashLo += lo
			dstHashHi += hi
			dstRecs++
			return nil
		}); err != nil {
			return err
		}
	}
	if dstRecs != srcSegHeader.count || dstHashLo != wantHashLo || dstHashHi != wantHashHi {
		return fmt.Errorf("V7 read-back record multiset mismatch (recs=%d/%d lo=%x/%x hi=%x/%x)",
			dstRecs, srcSegHeader.count, dstHashLo, wantHashLo, dstHashHi, wantHashHi)
	}
	return nil
}

var testAfterHistoryV7InstallHook func(dir string)

func publishHistoryV7Built(ctx context.Context, dir string, built historyV7Built, deleteObsolete bool) (newHistoryPath string, published bool, skipReason string, deferred bool, retErr error) {
	defer func() {
		if built.files.SegTmpPath != "" {
			_ = os.Remove(built.files.SegTmpPath)
		}
		if built.files.AccTmpPath != "" {
			_ = os.Remove(built.files.AccTmpPath)
		}
	}()
	if err := contextError(ctx); err != nil {
		return "", false, "", false, err
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return "", false, "", false, errors.New("snapshots: state-domain-change dataset unavailable")
	}

	oldH := built.entry.candidate.history
	oldA := built.entry.accessor
	oldRefs := []SegmentRef{oldH, oldA}
	if built.entry.hasIndex {
		oldRefs = append(oldRefs, built.entry.index)
	}

	// Coordinate with active history staging proof builds before publishing.
	releaseProofRange, claimed, claimErr := claimHistoryProofRange(dir, oldH.FromTxNum, oldH.ToTxNum, true)
	if claimErr != nil {
		return "", false, "", false, claimErr
	}
	if !claimed {
		return "", false, "proof-range-busy", true, nil
	}
	defer releaseProofRange()

	newH := oldH
	newH.Size = built.files.SegSize
	newH.Checksum = built.files.SegChecksum
	newH.Rows = built.files.RecordCount
	newH.Path = contentAddressedSnapshotPath(oldH.Path, newH.Checksum)
	if newH.Path == oldH.Path || !isStateDomainChangeBinarySegmentPath(newH.Path) {
		return "", false, "", false, fmt.Errorf("snapshots: invalid V7 destination path %q", newH.Path)
	}
	newA := oldA
	newA.Path = cfg.HistoryAccessorPathFor(newH.Path)
	newA.Size = built.files.AccSize
	newA.Checksum = built.files.AccChecksum
	newA.Rows = built.files.RecordCount
	newA.SelfIndexed = true
	if newA.Path == "" || newA.Path == oldA.Path {
		return "", false, "", false, errors.New("snapshots: invalid V13 destination accessor path")
	}

	ctx, releasePending := withPendingOutputScope(ctx, dir)
	pendingScope := pendingOutputScopeFromContext(ctx)
	defer releasePending()

	latestManifest, err := LoadProductionManifest(dir)
	if err != nil {
		return "", false, "", false, err
	}
	if !manifestHasExactActiveRefs(latestManifest, oldRefs...) {
		return "", false, "source-changed", false, nil
	}

	cleanupPending := func() {
		created := pendingScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, latestManifest, created...)
	}

	var (
		errV7SourceChanged = errors.New("snapshots: V7 upgrade source segment changed")
		newRefs            = []SegmentRef{newH, newA}
		manifestPublished  bool
	)

	// Install destination files BEFORE acquiring stagingBinding.publication /
	// stagingBinding.mu to preserve the acyclic lock hierarchy.
	segOutcome, segErr := installImmutableSnapshotFile(dir, newH.Path, built.files.SegTmpPath, newH.Size, newH.Checksum, pendingScope)
	if segOutcome.SrcConsumed {
		built.files.SegTmpPath = ""
	}
	if segErr != nil {
		cleanupPending()
		return "", false, "", false, segErr
	}
	accOutcome, accErr := installImmutableSnapshotFile(dir, newA.Path, built.files.AccTmpPath, newA.Size, newA.Checksum, pendingScope)
	if accOutcome.SrcConsumed {
		built.files.AccTmpPath = ""
	}
	if accErr != nil {
		cleanupPending()
		return "", false, "", false, accErr
	}
	if hook := testAfterHistoryV7InstallHook; hook != nil {
		hook(dir)
	}
	if err := contextError(ctx); err != nil {
		cleanupPending()
		return "", false, "", false, err
	}

	// KC-13: If history staging holds active cold bindings on the replaced
	// segment, pre-authenticate the newly installed V7+V13 pair and precompute
	// per-block staging digests in ONE single pass OUTSIDE bound.publication
	// and bound.mu so lock hold time during manifest publication is minimal.
	var precomputedV7 *historyStagingV7PrecomputedCache
	if bound, present := historyStagingRetentionFor(dir); present && bound.manager != nil {
		var oldIdx SegmentRef
		if built.entry.hasIndex {
			oldIdx = built.entry.index
		}
		var preErr error
		precomputedV7, preErr = precomputeHistoryV7StagingRebindCache(ctx, dir, bound.manager, oldH, oldIdx, oldA, newH, newA)
		if preErr != nil {
			cleanupPending()
			return "", false, "", false, preErr
		}
	}

	if err := func() error {
		var stagingBinding *historyStagingRetentionBinding
		if bound, present := historyStagingRetentionFor(dir); present {
			releasePub, err := bound.publication.acquireWrite(ctx)
			if err != nil {
				return err
			}
			defer releasePub()
			bound.mu.Lock()
			defer bound.mu.Unlock()
			if !bound.ready {
				return errors.New("snapshots: history staging cold dependencies not reconciled")
			}
			stagingBinding = bound
		}

		prevStagingReady := false
		_, err = NewAggregator(dir).integrateWithPhysicalCheckCoordinatedAndSync(
			newH.FromTxNum,
			newH.ToTxNum,
			newRefs,
			manifestPublishSyncDir,
			stagingBinding != nil,
			func(current *Manifest) error {
				if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
					return jErr
				} else if pending {
					return errPendingHistoryMigrationJournal
				}
				if stagingBinding == nil && historyStagingColdRetentionActive(dir) {
					return errors.New("snapshots: history staging cold binding registered concurrently during V7 upgrade")
				}
				if !manifestHasExactActiveRefs(current, oldRefs...) {
					return errV7SourceChanged
				}
				if stagingBinding != nil {
					prevStagingReady = stagingBinding.ready
					stagingBinding.setReadyLocked(false)
				}
				return nil
			},
			func(mergedManifest *Manifest) error {
				manifestPublished = true
				if stagingBinding != nil {
					reconcileCtx := withHistoryStagingV7PrecomputedCache(ctx, precomputedV7)
					if err := reconcileHistoryStagingColdDependencies(reconcileCtx, dir, mergedManifest, stagingBinding.manager); err != nil {
						return fmt.Errorf("snapshots: V7 manifest published but staging cold rebind pending: %w", err)
					}
					ready, isoErr := stagingBinding.verifyReadyForManifest(ctx, mergedManifest)
					if isoErr != nil || !ready {
						stagingBinding.setReadyLocked(false)
						if isoErr != nil {
							return fmt.Errorf("snapshots: V7 manifest failed staging readiness verification: %w", isoErr)
						}
						return errors.New("snapshots: V7 manifest lost reset cold isolation")
					}
					stagingBinding.setReadyLocked(true)
				}
				return nil
			},
		)
		if err != nil {
			if stagingBinding != nil && prevStagingReady && !manifestPublished && !isManifestPostRenameSyncError(err) {
				stagingBinding.setReadyLocked(prevStagingReady)
			}
			return err
		}
		return nil
	}(); err != nil {
		if !manifestPublished && !isManifestPostRenameSyncError(err) {
			cleanupPending()
		} else {
			releasePending()
		}
		if errors.Is(err, errV7SourceChanged) {
			return "", false, "source-changed", false, nil
		}
		if manifestPublished {
			return newH.Path, true, "", false, err
		}
		return "", false, "", false, err
	}
	releasePending()
	if deleteObsolete {
		if err := deleteObsoleteHistoryCompactionFiles(dir, []historyCompactionCandidate{built.entry.candidate}, newRefs); err != nil {
			return newH.Path, true, "", false, err
		}
	}
	return newH.Path, true, "", false, nil
}
