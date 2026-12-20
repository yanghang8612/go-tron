package snapshots

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

// HistoryAccessorV12UpgradeOptions controls direct streaming V9/V10 -> V12
// accessor upgrades. The upgrade reads only the existing .idx and .kv files
// (without decompressing .seg or running ETL), builds the GTTRUN11 tx-run table,
// drops per-posting delta_txNum and singleton (txNum, offset), proves exact
// (ordinal, txNum) equivalence against .idx, verifies the full V12 file, and
// atomically publishes a new content-addressed trio by hard-linking unchanged
// .seg/.idx companions.
//
// Rollback note: V12 accessors with GTTRUN11 directories > 1 MiB require a
// binary whose historyTxDirectoryLimit supports 16 MiB sparse directories.
type HistoryAccessorV12UpgradeOptions struct {
	DryRun            bool
	Workers           int
	MaxSegments       uint64
	MinSavingsPercent uint64
	RetainObsolete    bool
	SkipAccessorPaths map[string]struct{}
	OnProgress        func(HistoryAccessorV12UpgradeProgress)
}

type HistoryAccessorV12UpgradeProgress struct {
	TotalEligible   int
	Completed       int
	Upgraded        int
	Skipped         int
	FromTxNum       uint64
	ToTxNum         uint64
	OldAccessorPath string
	NewAccessorPath string
	SourceVersion   uint32
	BytesBefore     uint64
	BytesAfter      uint64
	SkipReason      string
	Elapsed         time.Duration
}

type HistoryAccessorV12UpgradeResult struct {
	SnapshotDir       string   `json:"snapshotDir"`
	DryRun            bool     `json:"dryRun"`
	TotalTrios        int      `json:"totalTrios"`
	AlreadyV12        int      `json:"alreadyV12Trios"`
	EligibleV9        int      `json:"eligibleV9Trios"`
	EligibleV10       int      `json:"eligibleV10Trios"`
	OtherTrios        int      `json:"otherTrios"`
	Upgraded          int      `json:"upgradedTrios"`
	Skipped           int      `json:"skippedTrios"`
	RemainingEligible int      `json:"remainingEligibleTrios"`
	BytesBefore       uint64   `json:"bytesBefore"`
	BytesAfter        uint64   `json:"bytesAfter"`
	BytesSaved        int64    `json:"bytesSaved"`
	SkippedPaths      []string `json:"skippedPaths,omitempty"`
	LastFromTxNum     uint64   `json:"lastFromTxNum,omitempty"`
	LastToTxNum       uint64   `json:"lastToTxNum,omitempty"`
	ElapsedSeconds    float64  `json:"elapsedSeconds"`
}

type historyAccessorV12Candidate struct {
	candidate historyCompactionCandidate
	index     SegmentRef
	accessor  SegmentRef
	version   uint32
}

type historyAccessorV12Built struct {
	entry    historyAccessorV12Candidate
	tmpPath  string
	newSize  uint64
	checksum string
	skipped  bool
	reason   string
}

func probeHistoryAccessorV12Version(dir string, ref SegmentRef) (uint32, bool, error) {
	if ref.Path == "" {
		return 0, false, nil
	}
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return 0, false, err
	}
	var hdr [12]byte
	_, readErr := io.ReadFull(f, hdr[:])
	closeErr := f.Close()
	if readErr != nil {
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return 0, false, nil
		}
		return 0, false, readErr
	}
	if closeErr != nil {
		return 0, false, closeErr
	}
	if string(hdr[:8]) != string(stateDomainChangeBinaryAccessorMagic[:]) {
		return 0, false, nil
	}
	return binary.BigEndian.Uint32(hdr[8:12]), true, nil
}

func collectHistoryAccessorV12Candidates(dir string, manifest *Manifest, skip map[string]struct{}) (eligible []historyAccessorV12Candidate, alreadyV12, eligibleV9, eligibleV10, other, total int, err error) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, 0, 0, 0, 0, 0, errors.New("snapshots: state-domain-change dataset unavailable")
	}
	candidates := historyCompactionCandidates(manifest, cfg)
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].history.FromTxNum < candidates[j].history.FromTxNum
	})
	total = len(candidates)
	for _, c := range candidates {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			other++
			continue
		}
		idxRef, okIdx := historyCompactionCompanion(c, SegmentInverted)
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		if !okAcc || (!okIdx && !accRef.SelfIndexed) {
			other++
			continue
		}
		ver, isRawKV, probeErr := probeHistoryAccessorV12Version(dir, accRef)
		if probeErr != nil {
			return nil, 0, 0, 0, 0, 0, fmt.Errorf("snapshots: probe accessor %q: %w", accRef.Path, probeErr)
		}
		if !isRawKV {
			other++
			continue
		}
		switch ver {
		case stateDomainChangeBinaryAccessorVersionV12:
			alreadyV12++
		case stateDomainChangeBinaryAccessorVersionV9:
			if !okIdx {
				other++
				continue
			}
			if _, ignored := skip[accRef.Path]; ignored {
				other++
				continue
			}
			eligibleV9++
			eligible = append(eligible, historyAccessorV12Candidate{candidate: c, index: idxRef, accessor: accRef, version: ver})
		case stateDomainChangeBinaryAccessorVersionV10:
			if !okIdx {
				other++
				continue
			}
			if _, ignored := skip[accRef.Path]; ignored {
				other++
				continue
			}
			eligibleV10++
			eligible = append(eligible, historyAccessorV12Candidate{candidate: c, index: idxRef, accessor: accRef, version: ver})
		default:
			other++
		}
	}
	return eligible, alreadyV12, eligibleV9, eligibleV10, other, total, nil
}

// hasEligibleHistoryAccessorV12 probes for at least one active raw V9/V10
// state-domain-change accessor that can be upgraded to V12. It stops at the
// first eligible segment.
func hasEligibleHistoryAccessorV12(dir string, manifest *Manifest, skip map[string]struct{}) (bool, error) {
	if dir == "" || manifest == nil {
		return false, nil
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return false, nil
	}
	for _, c := range historyCompactionCandidates(manifest, cfg) {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			continue
		}
		if _, okIdx := historyCompactionCompanion(c, SegmentInverted); !okIdx {
			continue
		}
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		if !okAcc {
			continue
		}
		if _, ignored := skip[accRef.Path]; ignored {
			continue
		}
		ver, isRawKV, err := probeHistoryAccessorV12Version(dir, accRef)
		if err != nil {
			return false, err
		}
		if isRawKV && (ver == stateDomainChangeBinaryAccessorVersionV9 || ver == stateDomainChangeBinaryAccessorVersionV10) {
			return true, nil
		}
	}
	return false, nil
}

// UpgradeHistoryAccessorsV12Context upgrades eligible V9/V10 state-domain-change
// accessors in dir to V12. With DryRun=true it reports the exact inventory
// without writing files or modifying manifest.json. Parallel workers transcode
// into private temp files while atomic manifest publication and obsolete file
// reclamation are serialized.
func UpgradeHistoryAccessorsV12Context(ctx context.Context, dir string, opts HistoryAccessorV12UpgradeOptions) (*HistoryAccessorV12UpgradeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dir == "" {
		return nil, errors.New("snapshots: V12 accessor upgrade directory is empty")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	eligible, alreadyV12, eligibleV9, eligibleV10, other, total, err := collectHistoryAccessorV12Candidates(dir, manifest, opts.SkipAccessorPaths)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	res := &HistoryAccessorV12UpgradeResult{
		SnapshotDir:       dir,
		DryRun:            opts.DryRun,
		TotalTrios:        total,
		AlreadyV12:        alreadyV12,
		EligibleV9:        eligibleV9,
		EligibleV10:       eligibleV10,
		OtherTrios:        other,
		RemainingEligible: len(eligible),
	}
	for _, e := range eligible {
		res.BytesBefore += e.accessor.Size
	}
	if opts.DryRun || len(eligible) == 0 {
		res.BytesAfter = res.BytesBefore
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

	workList := eligible
	if opts.MaxSegments > 0 && uint64(len(workList)) > opts.MaxSegments {
		workList = workList[:opts.MaxSegments]
	}
	// Track BytesBefore/BytesAfter over the segments actually completed in this
	// run so counters stay self-consistent even if canceled mid-batch.
	res.BytesBefore = 0

	workers := opts.Workers
	if workers <= 0 {
		workers = min(4, max(1, runtime.GOMAXPROCS(0)))
	}
	if workers > len(workList) {
		workers = len(workList)
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan historyAccessorV12Candidate)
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
				built, err := transcodeHistoryAccessorToV12File(workCtx, dir, entry, opts.MinSavingsPercent)
				if err != nil {
					setErr(err)
					return
				}
				publishMu.Lock()
				if built.skipped {
					completed++
					res.Skipped++
					res.RemainingEligible--
					res.BytesBefore += entry.accessor.Size
					res.BytesAfter += entry.accessor.Size
					res.SkippedPaths = append(res.SkippedPaths, entry.accessor.Path)
					if opts.OnProgress != nil {
						opts.OnProgress(HistoryAccessorV12UpgradeProgress{
							TotalEligible:   len(workList),
							Completed:       completed,
							Upgraded:        res.Upgraded,
							Skipped:         res.Skipped,
							FromTxNum:       entry.accessor.FromTxNum,
							ToTxNum:         entry.accessor.ToTxNum,
							OldAccessorPath: entry.accessor.Path,
							SourceVersion:   entry.version,
							BytesBefore:     entry.accessor.Size,
							BytesAfter:      entry.accessor.Size,
							SkipReason:      built.reason,
							Elapsed:         time.Since(started),
						})
					}
					publishMu.Unlock()
					continue
				}
				newAccessorPath, published, skipReason, pubErr := publishHistoryAccessorV12Built(workCtx, dir, built, !opts.RetainObsolete)
				if pubErr != nil {
					publishMu.Unlock()
					setErr(pubErr)
					return
				}
				completed++
				if !published {
					res.Skipped++
					res.RemainingEligible--
					res.BytesBefore += entry.accessor.Size
					res.BytesAfter += entry.accessor.Size
					res.SkippedPaths = append(res.SkippedPaths, entry.accessor.Path)
					if opts.OnProgress != nil {
						opts.OnProgress(HistoryAccessorV12UpgradeProgress{
							TotalEligible:   len(workList),
							Completed:       completed,
							Upgraded:        res.Upgraded,
							Skipped:         res.Skipped,
							FromTxNum:       entry.accessor.FromTxNum,
							ToTxNum:         entry.accessor.ToTxNum,
							OldAccessorPath: entry.accessor.Path,
							SourceVersion:   entry.version,
							BytesBefore:     entry.accessor.Size,
							BytesAfter:      entry.accessor.Size,
							SkipReason:      skipReason,
							Elapsed:         time.Since(started),
						})
					}
					publishMu.Unlock()
					continue
				}
				res.Upgraded++
				res.RemainingEligible--
				res.BytesBefore += entry.accessor.Size
				res.BytesAfter += built.newSize
				res.BytesSaved += signedByteSavings(entry.accessor.Size, built.newSize)
				res.LastFromTxNum = entry.accessor.FromTxNum
				res.LastToTxNum = entry.accessor.ToTxNum
				if opts.OnProgress != nil {
					opts.OnProgress(HistoryAccessorV12UpgradeProgress{
						TotalEligible:   len(workList),
						Completed:       completed,
						Upgraded:        res.Upgraded,
						Skipped:         res.Skipped,
						FromTxNum:       entry.accessor.FromTxNum,
						ToTxNum:         entry.accessor.ToTxNum,
						OldAccessorPath: entry.accessor.Path,
						NewAccessorPath: newAccessorPath,
						SourceVersion:   entry.version,
						BytesBefore:     entry.accessor.Size,
						BytesAfter:      built.newSize,
						Elapsed:         time.Since(started),
					})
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

	res.ElapsedSeconds = time.Since(started).Seconds()
	if firstErr != nil {
		return res, firstErr
	}
	if err := contextError(ctx); err != nil {
		return res, err
	}
	return res, nil
}

// mixHistoryOrdinalTxHash computes an independent 128-bit SplitMix64 digest
// for one (ordinal, txNum) pair. Summing both 64-bit lanes modulo 2^64 across
// all ordinals yields an order-independent multiset commitment proving exact
// bijection between .idx chronological runs and every .kv posting/singleton.
func mixHistoryOrdinalTxHash(ordinal uint32, txNum uint64) (uint64, uint64) {
	a := txNum ^ (uint64(ordinal) * 0x9e3779b97f4a7c15) ^ 0xbf58476d1ce4e5b9
	a = (a ^ (a >> 30)) * 0xbf58476d1ce4e5b9
	a = (a ^ (a >> 27)) * 0x94d049bb133111eb
	a ^= a >> 31

	b := (uint64(ordinal) + 0x9e3779b97f4a7c15) ^ (txNum * 0x94d049bb133111eb) ^ 0x517cc1b727220a95
	b = (b ^ (b >> 30)) * 0x94d049bb133111eb
	b = (b ^ (b >> 27)) * 0xbf58476d1ce4e5b9
	b ^= b >> 31
	return a, b
}

func transcodeHistoryAccessorToV12File(ctx context.Context, dir string, entry historyAccessorV12Candidate, minSavingsPercent uint64) (historyAccessorV12Built, error) {
	if err := contextError(ctx); err != nil {
		return historyAccessorV12Built{}, err
	}
	oldH, oldI, oldA := entry.candidate.history, entry.index, entry.accessor
	srcAbs := filepath.Join(dir, oldA.Path)
	srcFile, err := os.Open(srcAbs)
	if err != nil {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: open V9/V10 accessor %q: %w", oldA.Path, err)
	}
	srcStat, err := srcFile.Stat()
	if err != nil {
		_ = srcFile.Close()
		return historyAccessorV12Built{}, err
	}
	srcSize := uint64(srcStat.Size())
	if srcSize != oldA.Size {
		_ = srcFile.Close()
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: accessor %q size %d != manifest size %d", oldA.Path, srcSize, oldA.Size)
	}

	// Use historyAccessorPages for fast buffered small directory reads while
	// keeping direct preads unlocked. srcReader.Close() closes srcFile and
	// returns its pooled directory page buffer.
	srcReader := newHistoryAccessorPages(ctx, srcFile, srcSize)
	defer srcReader.Close()
	h, err := decodeStateDomainChangeBinaryAccessorV7Header(srcReader, srcSize)
	if err != nil {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: decode V9/V10 accessor %q: %w", oldA.Path, err)
	}
	if h.version != stateDomainChangeBinaryAccessorVersionV9 && h.version != stateDomainChangeBinaryAccessorVersionV10 {
		return historyAccessorV12Built{entry: entry, skipped: true, reason: "unsupported-version"}, nil
	}
	if h.recordCount == 0 || h.keyCount == 0 {
		return historyAccessorV12Built{entry: entry, skipped: true, reason: "empty"}, nil
	}
	if h.fromTxNum != oldA.FromTxNum || h.toTxNum != oldA.ToTxNum {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: accessor %q tx range [%d..%d] != manifest [%d..%d]", oldA.Path, h.fromTxNum, h.toTxNum, oldA.FromTxNum, oldA.ToTxNum)
	}

	// Authenticate .seg dictionary commitment against source .kv header before
	// doing any work (header-only read; does not decompress .seg payload).
	segReader, _, _, err := openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(ctx, dir, oldH, 1)
	if err != nil {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: open history %q for V12 upgrade: %w", oldH.Path, err)
	}
	segDigest, segDigestErr := readStateDomainChangeBinaryV6DictionaryCommitment(segReader)
	_ = segReader.Close()
	if segDigestErr != nil {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: read history %q dictionary digest: %w", oldH.Path, segDigestErr)
	}
	if segDigest != h.dictionaryDigest {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: history %q and accessor %q dictionary digest mismatch", oldH.Path, oldA.Path)
	}

	// Step 1: Stream .idx sequentially to build GTTRUN11 and the 128-bit
	// commutative (ordinal, txNum) commitment without touching .seg payload.
	scratchDir := filepath.Dir(srcAbs)
	scratchBase := fmt.Sprintf(".v12-upgrade-%d-%d", oldA.FromTxNum, oldA.ToTxNum)
	txBuilder, err := newHistoryTxBuilder(scratchDir, scratchBase)
	if err != nil {
		return historyAccessorV12Built{}, err
	}
	defer txBuilder.Close()

	hIdxLo, hIdxHi, err := populateTxBuilderFromIndex(ctx, dir, oldI, h, txBuilder)
	if err != nil {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: stream index %q for V12 upgrade: %w", oldI.Path, err)
	}
	if err := txBuilder.Finish(); err != nil {
		return historyAccessorV12Built{}, err
	}
	if txBuilder.tooLarge {
		return historyAccessorV12Built{entry: entry, skipped: true, reason: "tx-directory-limit"}, nil
	}
	if txBuilder.rows != h.recordCount {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: index %q row count %d != accessor %q record count %d", oldI.Path, txBuilder.rows, oldA.Path, h.recordCount)
	}

	// Step 2: Decode optional V10 owner table once so V12 owner-compressed key
	// blocks can be emitted and compared against plain V12 key blocks.
	var owners *historyOwnerTable
	if h.owners != nil {
		if err := checkHistoryOwnerDictionary(srcReader, h); err != nil {
			return historyAccessorV12Built{}, fmt.Errorf("snapshots: verify V10 owner dictionary %q: %w", oldA.Path, err)
		}
		values := make([][20]byte, 0, h.owners.count)
		ownerPages := ceilDiv(h.owners.count, historyOwnerPageRows)
		for page := uint64(0); page < ownerPages; page++ {
			if err := contextError(ctx); err != nil {
				return historyAccessorV12Built{}, err
			}
			var dirEntry [historyOwnerEntrySize]byte
			if _, err := srcReader.ReadAt(dirEntry[:], int64(h.owners.prefixSize+h.owners.dataLen+page*historyOwnerEntrySize)); err != nil {
				return historyAccessorV12Built{}, err
			}
			off, n, _, err := historyOwnerPageBounds(h.owners, page, dirEntry[:])
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			stored := make([]byte, n)
			if _, err := srcReader.ReadAt(stored, int64(h.owners.prefixSize+off)); err != nil {
				return historyAccessorV12Built{}, err
			}
			vs, err := decodeHistoryOwnerPage(h.owners, page, dirEntry[:], stored)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			values = append(values, vs...)
		}
		owners, err = makeHistoryOwnerTable(values)
		if err != nil {
			return historyAccessorV12Built{}, err
		}
	}

	// Step 3: Stream all key blocks and multi-posting lists from source .kv into
	// temporary V12 key and posting streams while proving exact bijection on
	// every (ordinal, txNum) pair.
	srcBlocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(srcReader, h)
	if err != nil {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: read block directory %q: %w", oldA.Path, err)
	}
	postingFile, postingName, err := createStateDomainChangeBinaryTempFileInDir(scratchDir, scratchBase+".postings")
	if err != nil {
		return historyAccessorV12Built{}, err
	}
	defer func() { _ = postingFile.Close(); _ = os.Remove(postingName) }()
	postingWriter := bufio.NewWriterSize(contextWriter{ctx: ctx, w: postingFile}, 1<<20)

	keyFile, keyName, err := createStateDomainChangeBinaryTempFileInDir(scratchDir, scratchBase+".keys")
	if err != nil {
		return historyAccessorV12Built{}, err
	}
	defer func(f *os.File, n string) { _ = f.Close(); _ = os.Remove(n) }(keyFile, keyName)
	keyWriter := bufio.NewWriterSize(contextWriter{ctx: ctx, w: keyFile}, 1<<20)

	var plainFile *os.File
	var plainWriter *bufio.Writer
	var plainOffset uint64
	var plainLargest int
	var plainBlocks []stateDomainChangeBinaryAccessorV6Block
	if owners != nil {
		var plainName string
		plainFile, plainName, err = createStateDomainChangeBinaryTempFileInDir(scratchDir, scratchBase+".plain-keys")
		if err != nil {
			return historyAccessorV12Built{}, err
		}
		defer func(f *os.File, n string) { _ = f.Close(); _ = os.Remove(n) }(plainFile, plainName)
		plainWriter = bufio.NewWriterSize(contextWriter{ctx: ctx, w: plainFile}, 1<<20)
		plainBlocks = make([]stateDomainChangeBinaryAccessorV6Block, 0, len(srcBlocks))
	}

	postingScratch := &historyPostingScratch{ctx: ctx, dir: scratchDir, base: scratchBase + ".posting-frames"}
	defer postingScratch.Close()

	seenOrdinal := make([]byte, (h.recordCount+7)/8)
	var hKvLo, hKvHi, kvRows, sourcePostingEnd, newPostingOff, keyOffset uint64
	var largestRawKeyBlock int
	blocks := make([]stateDomainChangeBinaryAccessorV6Block, 0, len(srcBlocks))
	var ownerCache *historyOwnerPageCache
	if h.owners != nil {
		ownerCache = newHistoryOwnerPageCache()
	}

	markOrdinal := func(ordinal uint32, txNum uint64) error {
		if uint64(ordinal) >= h.recordCount || txNum < h.fromTxNum || txNum > h.toTxNum {
			return errors.New("snapshots: V9/V10 posting ordinal or txNum outside segment bounds")
		}
		mask := byte(1 << (ordinal & 7))
		if seenOrdinal[ordinal>>3]&mask != 0 {
			return errors.New("snapshots: V9/V10 duplicate record ordinal across postings")
		}
		seenOrdinal[ordinal>>3] |= mask
		lo, hi := mixHistoryOrdinalTxHash(ordinal, txNum)
		hKvLo += lo
		hKvHi += hi
		kvRows++
		return nil
	}

	var encodedFrame []byte
	for bi, block := range srcBlocks {
		if err := contextError(ctx); err != nil {
			return historyAccessorV12Built{}, err
		}
		records, err := stateDomainChangeBinaryAccessorV6ReadBlockWithOwnerCache(srcReader, srcSize, h, block, uint32(bi*int(stateDomainChangeBinaryAccessorV6BlockKeys)), ownerCache)
		if err != nil {
			return historyAccessorV12Built{}, fmt.Errorf("snapshots: read key block %d of %q: %w", bi, oldA.Path, err)
		}
		ks := make([]stateDomainChangeBinaryAccessorV6Key, len(records))
		for i, rec := range records {
			if rec.inline {
				if rec.postings != 1 {
					return historyAccessorV12Built{}, errors.New("snapshots: invalid inline singleton posting count")
				}
				if err := markOrdinal(rec.inlinePosting.recordIndex, rec.inlinePosting.txNum); err != nil {
					return historyAccessorV12Built{}, err
				}
				ks[i] = stateDomainChangeBinaryAccessorV6Key{
					key:           rec.key,
					keyID:         rec.keyID,
					postingCount:  1,
					inlinePosting: rec.inlinePosting,
				}
				continue
			}
			if rec.postings < 2 {
				return historyAccessorV12Built{}, errors.New("snapshots: non-inline posting list has < 2 postings")
			}
			if rec.postingOff != sourcePostingEnd {
				return historyAccessorV12Built{}, errors.New("snapshots: non-contiguous source posting stream")
			}
			frames, err := stateDomainChangeBinaryAccessorV7PostingFrames(srcReader, h, rec)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			if err := postingScratch.Reset(); err != nil {
				return historyAccessorV12Built{}, err
			}
			newFrames := make([]stateDomainChangeBinaryAccessorV7Frame, 0, len(frames))
			var keyPostingEnd uint64
			var keyRows uint64
			var prevGlobalTx uint64
			var prevGlobalOrd uint32
			havePrevGlobal := false
			for _, f := range frames {
				ps, frameEnd, err := readHistoryAccessorRawFrame(srcReader, h, rec, f)
				if err != nil {
					return historyAccessorV12Built{}, err
				}
				keyPostingEnd = max(keyPostingEnd, frameEnd)
				if len(ps) == 0 || len(ps) > int(stateDomainChangeBinaryAccessorV7FramePostings) {
					return historyAccessorV12Built{}, errors.New("snapshots: invalid source posting frame length")
				}
				encodedFrame = encodedFrame[:0]
				for j, p := range ps {
					if err := markOrdinal(p.recordIndex, p.txNum); err != nil {
						return historyAccessorV12Built{}, err
					}
					if havePrevGlobal && (p.txNum < prevGlobalTx || p.recordIndex <= prevGlobalOrd) {
						return historyAccessorV12Built{}, errors.New("snapshots: source postings out of order across frames")
					}
					if j == 0 {
						encodedFrame = binary.AppendUvarint(encodedFrame, uint64(p.recordIndex))
					} else {
						encodedFrame = binary.AppendUvarint(encodedFrame, uint64(p.recordIndex-ps[j-1].recordIndex))
					}
					prevGlobalTx, prevGlobalOrd, havePrevGlobal = p.txNum, p.recordIndex, true
				}
				dataOff := postingScratch.size
				if err := postingScratch.Write(encodedFrame); err != nil {
					return historyAccessorV12Built{}, err
				}
				newFrames = append(newFrames, stateDomainChangeBinaryAccessorV7Frame{
					firstTx: ps[0].txNum,
					dataOff: uint32(dataOff),
					dataLen: uint32(len(encodedFrame)),
					count:   uint16(len(ps)),
					crc:     crc32.ChecksumIEEE(encodedFrame),
				})
				keyRows += uint64(len(ps))
			}
			if keyRows != uint64(rec.postings) {
				return historyAccessorV12Built{}, errors.New("snapshots: source key posting count mismatch")
			}
			sourcePostingEnd += keyPostingEnd
			writtenBytes, writtenCount, err := writeStateDomainChangeBinaryAccessorV7PostingFrames(postingWriter, postingScratch, newFrames)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			if writtenCount != rec.postings {
				return historyAccessorV12Built{}, errors.New("snapshots: V12 posting count mismatch")
			}
			ks[i] = stateDomainChangeBinaryAccessorV6Key{
				key:          rec.key,
				keyID:        rec.keyID,
				postingOff:   newPostingOff,
				postingCount: writtenCount,
			}
			newPostingOff += writtenBytes
		}

		var raw, stored []byte
		var storedLen uint32
		if owners != nil {
			raw, stored, storedLen, err = encodeHistoryOwnerKeyBlockVersion(ks, h.fromTxNum, owners, &largestRawKeyBlock, stateDomainChangeBinaryAccessorVersionV12)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			plain, err := encodeStateDomainChangeBinaryAccessorKeyBlockVersion(ks, h.fromTxNum, stateDomainChangeBinaryAccessorVersionV12)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			packed, flags, err := compressHistoryDictionaryKeyBlock(plain, &plainLargest)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			if _, err := plainWriter.Write(packed); err != nil {
				return historyAccessorV12Built{}, err
			}
			plainBlocks = append(plainBlocks, stateDomainChangeBinaryAccessorV6Block{
				firstKey: block.firstKey,
				dataOff:  plainOffset,
				dataLen:  flags,
				rawLen:   uint32(len(plain)),
				checksum: crc32.ChecksumIEEE(plain),
				keyCount: uint32(len(ks)),
			})
			plainOffset += uint64(len(packed))
		} else {
			raw, err = encodeStateDomainChangeBinaryAccessorKeyBlockVersion(ks, h.fromTxNum, stateDomainChangeBinaryAccessorVersionV12)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
			stored, storedLen, err = compressHistoryDictionaryKeyBlock(raw, &largestRawKeyBlock)
			if err != nil {
				return historyAccessorV12Built{}, err
			}
		}
		if _, err := keyWriter.Write(stored); err != nil {
			return historyAccessorV12Built{}, err
		}
		blocks = append(blocks, stateDomainChangeBinaryAccessorV6Block{
			firstKey: block.firstKey,
			dataOff:  keyOffset,
			dataLen:  storedLen,
			rawLen:   uint32(len(raw)),
			checksum: crc32.ChecksumIEEE(raw),
			keyCount: uint32(len(ks)),
		})
		keyOffset += uint64(len(stored))
	}

	// Prove 100% posting coverage AND exact 128-bit (ordinal, txNum) equivalence
	// between the source .kv and the .idx-derived GTTRUN11 table.
	if sourcePostingEnd != h.postingLen {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: source posting stream length mismatch (%d != %d)", sourcePostingEnd, h.postingLen)
	}
	if kvRows != h.recordCount {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: source posting row count mismatch (%d != %d)", kvRows, h.recordCount)
	}
	if hKvLo != hIdxLo || hKvHi != hIdxHi {
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: source accessor %q and index %q (ordinal, txNum) commitment mismatch", oldA.Path, oldI.Path)
	}

	if err := postingWriter.Flush(); err != nil {
		return historyAccessorV12Built{}, err
	}
	if err := keyWriter.Flush(); err != nil {
		return historyAccessorV12Built{}, err
	}
	keyStat, err := keyFile.Stat()
	if err != nil {
		return historyAccessorV12Built{}, err
	}
	useFile, useStat, useBlocks := keyFile, keyStat, blocks
	if owners != nil {
		if err := plainWriter.Flush(); err != nil {
			return historyAccessorV12Built{}, err
		}
		plainStat, err := plainFile.Stat()
		if err != nil {
			return historyAccessorV12Built{}, err
		}
		if uint64(keyStat.Size())+owners.size() >= uint64(plainStat.Size()) {
			owners = nil
			useFile, useStat, useBlocks = plainFile, plainStat, plainBlocks
		}
	}
	postingStat, err := postingFile.Stat()
	if err != nil {
		return historyAccessorV12Built{}, err
	}
	if uint64(postingStat.Size()) != newPostingOff {
		return historyAccessorV12Built{}, errors.New("snapshots: V12 posting file size mismatch")
	}

	// Step 4: Assemble final V12 .kv temp file, copying GTOFFS09 verbatim.
	dirLen := uint64(len(useBlocks)) * 8
	for _, b := range useBlocks {
		dirLen += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	}
	sparse := encodeHistoryAccessorSparseDirectory(useBlocks)
	dirLen += uint64(len(sparse))

	tmp, tmpName, err := createStateDomainChangeBinaryTempFileInDir(scratchDir, scratchBase+".v12.kv")
	if err != nil {
		return historyAccessorV12Built{}, err
	}
	keepTmp := false
	defer func() {
		if !keepTmp {
			if tmp != nil {
				_ = tmp.Close()
			}
			_ = os.Remove(tmpName)
		}
	}()
	output := bufio.NewWriterSize(contextWriter{ctx: ctx, w: tmp}, 1<<20)
	meta := newSnapshotMetadataWriter(output)

	var header [stateDomainChangeBinaryAccessorV7HeaderSize]byte
	copy(header[:8], stateDomainChangeBinaryAccessorMagic[:])
	binary.BigEndian.PutUint32(header[8:12], stateDomainChangeBinaryAccessorVersionV12)
	binary.BigEndian.PutUint64(header[12:20], h.fromTxNum)
	binary.BigEndian.PutUint64(header[20:28], h.toTxNum)
	binary.BigEndian.PutUint64(header[28:36], h.recordCount)
	binary.BigEndian.PutUint32(header[36:40], stateDomainChangeBinaryAccessorV6BlockKeys)
	binary.BigEndian.PutUint64(header[40:48], h.keyCount)
	binary.BigEndian.PutUint64(header[48:56], uint64(len(useBlocks)))
	binary.BigEndian.PutUint64(header[56:64], dirLen)
	binary.BigEndian.PutUint64(header[64:72], uint64(useStat.Size()))
	copy(header[72:104], h.dictionaryDigest[:])
	binary.BigEndian.PutUint64(header[104:112], uint64(postingStat.Size()))
	binary.BigEndian.PutUint32(header[116:120], uint32(len(sparse)))
	binary.BigEndian.PutUint32(header[112:116], stateDomainChangeAccessorHeaderCRC(header[:], stateDomainChangeBinaryAccessorVersionV12))
	if _, err := meta.Write(header[:]); err != nil {
		return historyAccessorV12Built{}, err
	}

	keyDataBase := stateDomainChangeBinaryAccessorV7HeaderSize + dirLen
	entryOffset := stateDomainChangeBinaryAccessorV7HeaderSize + uint64(len(useBlocks))*8
	var offsetRaw [8]byte
	for _, b := range useBlocks {
		binary.BigEndian.PutUint64(offsetRaw[:], entryOffset)
		if _, err := meta.Write(offsetRaw[:]); err != nil {
			return historyAccessorV12Built{}, err
		}
		entryOffset += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	}
	var tail [stateDomainChangeBinaryAccessorV6BlockTail]byte
	for _, b := range useBlocks {
		if len(b.firstKey) > math.MaxUint16 {
			return historyAccessorV12Built{}, errors.New("snapshots: V12 key too long")
		}
		var l [2]byte
		binary.BigEndian.PutUint16(l[:], uint16(len(b.firstKey)))
		if _, err := meta.Write(l[:]); err != nil {
			return historyAccessorV12Built{}, err
		}
		if _, err := meta.Write(b.firstKey); err != nil {
			return historyAccessorV12Built{}, err
		}
		binary.BigEndian.PutUint64(tail[0:8], keyDataBase+b.dataOff)
		binary.BigEndian.PutUint32(tail[8:12], b.dataLen)
		binary.BigEndian.PutUint32(tail[12:16], b.rawLen)
		binary.BigEndian.PutUint32(tail[16:20], b.checksum)
		binary.BigEndian.PutUint32(tail[20:24], b.keyCount)
		c := crc32.NewIEEE()
		_, _ = c.Write(b.firstKey)
		_, _ = c.Write(tail[:24])
		binary.BigEndian.PutUint32(tail[24:28], c.Sum32())
		if _, err := meta.Write(tail[:]); err != nil {
			return historyAccessorV12Built{}, err
		}
	}
	if _, err := meta.Write(sparse); err != nil {
		return historyAccessorV12Built{}, err
	}
	for _, src := range []*os.File{useFile, postingFile} {
		if _, err := src.Seek(0, io.SeekStart); err != nil {
			return historyAccessorV12Built{}, err
		}
		if _, err := copyStateDomainChangeHistoryData(meta, contextReader{ctx: ctx, r: src}); err != nil {
			return historyAccessorV12Built{}, err
		}
	}

	// Copy position-independent GTOFFS09 offset locator verbatim from source .kv.
	offsetEnd := h.offsetDirectory + ceilDiv(h.recordCount, historyOffsetPageRows)*historyOffsetEntrySize + historyOffsetFooterSize
	if offsetEnd < h.offsetDataBase || offsetEnd > srcSize {
		return historyAccessorV12Built{}, errors.New("snapshots: invalid source GTOFFS09 bounds")
	}
	offsetLen := int64(offsetEnd - h.offsetDataBase)
	copiedOffsets, err := copyStateDomainChangeHistoryData(meta, contextReader{ctx: ctx, r: io.NewSectionReader(srcFile, int64(h.offsetDataBase), offsetLen)})
	if err != nil {
		return historyAccessorV12Built{}, err
	}
	if copiedOffsets != offsetLen {
		return historyAccessorV12Built{}, io.ErrUnexpectedEOF
	}
	if owners != nil {
		if err := owners.appendTo(meta, meta.size); err != nil {
			return historyAccessorV12Built{}, err
		}
	}
	if err := txBuilder.AppendTo(meta, meta.size, owners != nil); err != nil {
		return historyAccessorV12Built{}, err
	}
	if err := output.Flush(); err != nil {
		return historyAccessorV12Built{}, err
	}
	if err := tmp.Sync(); err != nil {
		return historyAccessorV12Built{}, err
	}

	fileMeta := meta.Metadata()
	newSize := fileMeta.size
	if newSize >= oldA.Size {
		return historyAccessorV12Built{entry: entry, skipped: true, reason: "no-savings"}, nil
	}
	if minSavingsPercent >= 100 {
		return historyAccessorV12Built{entry: entry, skipped: true, reason: "below-min-savings"}, nil
	}
	if minSavingsPercent > 0 {
		saved := oldA.Size - newSize
		if saved*100 < oldA.Size*minSavingsPercent {
			return historyAccessorV12Built{entry: entry, skipped: true, reason: "below-min-savings"}, nil
		}
	}

	// Step 5: Fail-closed full structural verification of the newly written V12 file
	// before allowing publication.
	verifyReader := newHistoryAccessorPages(ctx, tmp, newSize)
	newHeader, err := decodeStateDomainChangeBinaryAccessorV7Header(verifyReader, newSize)
	if err != nil {
		_ = verifyReader.Close()
		tmp = nil
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: verify V12 header: %w", err)
	}
	if newHeader.version != stateDomainChangeBinaryAccessorVersionV12 ||
		newHeader.fromTxNum != h.fromTxNum ||
		newHeader.toTxNum != h.toTxNum ||
		newHeader.recordCount != h.recordCount ||
		newHeader.keyCount != h.keyCount ||
		newHeader.dictionaryDigest != h.dictionaryDigest ||
		newHeader.txRuns == nil {
		_ = verifyReader.Close()
		tmp = nil
		return historyAccessorV12Built{}, errors.New("snapshots: V12 output metadata mismatch")
	}
	if err := checkStateDomainChangeBinaryAccessorV7(verifyReader, newSize); err != nil {
		_ = verifyReader.Close()
		tmp = nil
		return historyAccessorV12Built{}, fmt.Errorf("snapshots: verify V12 accessor structure: %w", err)
	}
	if err := verifyReader.Close(); err != nil {
		tmp = nil
		return historyAccessorV12Built{}, err
	}
	tmp = nil
	keepTmp = true
	return historyAccessorV12Built{
		entry:    entry,
		tmpPath:  tmpName,
		newSize:  newSize,
		checksum: "sha256:" + hex.EncodeToString(fileMeta.checksum[:]),
	}, nil
}

func populateTxBuilderFromIndex(ctx context.Context, dir string, idxRef SegmentRef, h stateDomainChangeBinaryAccessorV6Header, txBuilder *historyTxBuilder) (uint64, uint64, error) {
	reader, idxHeader, err := openStateDomainChangeBinaryIndexReaderContext(ctx, dir, idxRef)
	if err != nil {
		return 0, 0, err
	}
	defer reader.Close()
	if idxHeader.fromTxNum != h.fromTxNum || idxHeader.toTxNum != h.toTxNum {
		return 0, 0, fmt.Errorf("index tx range [%d..%d] != accessor [%d..%d]", idxHeader.fromTxNum, idxHeader.toTxNum, h.fromTxNum, h.toTxNum)
	}

	var hLo, hHi uint64
	var expectedOrd uint64
	addEntry := func(entry stateDomainChangeBinaryTxOffset) error {
		if entry.count == 0 || entry.count > math.MaxUint32 || entry.recordIndex > math.MaxUint32 {
			return errors.New("invalid index entry count or ordinal")
		}
		if entry.recordIndex != expectedOrd {
			return fmt.Errorf("index ordinal gap: got %d, want %d", entry.recordIndex, expectedOrd)
		}
		if err := txBuilder.AddRun(entry.txNum, uint32(entry.recordIndex), uint32(entry.count)); err != nil {
			return err
		}
		for k := uint64(0); k < entry.count; k++ {
			lo, hi := mixHistoryOrdinalTxHash(uint32(entry.recordIndex+k), entry.txNum)
			hLo += lo
			hHi += hi
		}
		expectedOrd += entry.count
		return nil
	}

	if v7, ok := reader.(*stateDomainChangeBinaryIndexV7Reader); ok {
		for frameIdx := uint64(0); frameIdx < uint64(len(v7.frames)); frameIdx++ {
			if err := contextError(ctx); err != nil {
				return 0, 0, err
			}
			entries, err := v7.decodeFrame(frameIdx)
			if err != nil {
				return 0, 0, err
			}
			for _, entry := range entries {
				if err := addEntry(entry); err != nil {
					return 0, 0, err
				}
			}
		}
	} else {
		for i := uint64(0); i < idxHeader.count; i++ {
			if i%4096 == 0 {
				if err := contextError(ctx); err != nil {
					return 0, 0, err
				}
			}
			entry, err := readStateDomainChangeBinaryIndexEntryAt(reader, i)
			if err != nil {
				return 0, 0, err
			}
			if err := addEntry(entry); err != nil {
				return 0, 0, err
			}
		}
	}
	if expectedOrd != h.recordCount {
		return 0, 0, fmt.Errorf("index covered %d records, want %d", expectedOrd, h.recordCount)
	}
	return hLo, hHi, nil
}

var testAfterHistoryAccessorV12InstallHook func(dir string)

func installHistoryAccessorV12HardLink(ctx context.Context, dir, srcRel, dstRel string, ref SegmentRef, ownerScope *pendingOutputScope) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if dir == "" || srcRel == "" || dstRel == "" {
		return errors.New("snapshots: empty V12 hard-link directory or relative path")
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return err
	}
	var slot *abandonedSlotReservation
	if ownerScope == nil || !ownerScope.noAbandonedCleanup {
		var slotErr error
		slot, slotErr = reserveAbandonedOutputSlot(canonRoot)
		if slotErr != nil {
			return slotErr
		}
	}
	slotAdopted := false
	standalonePinnedPhys := ""
	defer func() {
		if standalonePinnedPhys != "" {
			unpinOutputOwnership(canonRoot, standalonePinnedPhys)
		}
		if !slotAdopted && slot != nil {
			slot.release()
		}
	}()
	srcNorm, _, srcPhys, err := resolveValidatedSnapshotPath(canonRoot, srcRel)
	if err != nil {
		return err
	}
	dstNorm, dstFinalAbs, dstPhys, err := resolveValidatedSnapshotPath(canonRoot, dstRel)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dstPhys), 0o755); err != nil {
		return err
	}

	var (
		created     bool
		ownerEpoch  uint64
		createdPhys string
		createdRel  string
	)
	installErr := func() error {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		var pathErr error
		srcNorm, _, srcPhys, pathErr = resolveValidatedSnapshotPath(canonRoot, srcNorm)
		if pathErr != nil {
			return pathErr
		}
		dstNorm, dstFinalAbs, dstPhys, pathErr = resolveValidatedSnapshotPath(canonRoot, dstNorm)
		if pathErr != nil {
			return pathErr
		}

		endInstall := beginPendingOutputInstall(canonRoot, dstNorm)
		defer endInstall()

		reuseExisting := func(info os.FileInfo) error {
			if !info.Mode().IsRegular() {
				return fmt.Errorf("snapshots: refusing to reuse non-regular snapshot destination %q", dstNorm)
			}
			existingSize, existingChecksum, existingFP, fpStable, metaErr := hashImmutableSnapshotFileWithFingerprint(dstPhys)
			if metaErr != nil {
				return fmt.Errorf("snapshots: inspect existing snapshot file %q before V12 hard-link: %w", dstNorm, metaErr)
			}
			if ref.Checksum == "" || existingSize != ref.Size || !strings.EqualFold(existingChecksum, ref.Checksum) {
				return fmt.Errorf("snapshots: conflicting existing file at %q (existing size=%d checksum=%s, expected size=%d checksum=%s)",
					dstNorm, existingSize, existingChecksum, ref.Size, ref.Checksum)
			}
			if fpStable {
				recordVerifiedSnapshotFileFingerprint(canonRoot, dstNorm, existingSize, existingChecksum, existingFP, true)
			}
			recordReusedOutputOwnership(canonRoot, dstPhys, ownerScope, dstNorm)
			if ownerScope != nil {
				ownerScope.EnsurePinnedWithIdentity(dstNorm, existingSize, existingChecksum)
			}
			return syncSnapshotOutputDirWithSync(canonRoot, dstFinalAbs, nil)
		}

		if info, statErr := os.Lstat(dstPhys); statErr == nil {
			return reuseExisting(info)
		} else if !os.IsNotExist(statErr) {
			return statErr
		}

		if err := checkMissingReferencedPathLocked(canonRoot, dstNorm, ref.Size, ref.Checksum, ownerScope, 1, false); err != nil {
			return err
		}
		srcInfo, srcErr := os.Lstat(srcPhys)
		if srcErr != nil {
			return srcErr
		}
		if !srcInfo.Mode().IsRegular() {
			return fmt.Errorf("snapshots: refusing to hard-link non-regular source snapshot file %q", srcNorm)
		}
		invalidateVerifiedSnapshotFileStat(canonRoot, dstNorm)
		if err := os.Link(srcPhys, dstPhys); err != nil {
			if os.IsExist(err) {
				info, statErr := os.Lstat(dstPhys)
				if statErr != nil {
					return statErr
				}
				return reuseExisting(info)
			}
			return err
		}
		if ownerScope == nil {
			ownerEpoch = recordCreatedOutputOwnershipAndPin(canonRoot, dstPhys)
			standalonePinnedPhys = dstPhys
		} else {
			ownerEpoch = recordCreatedOutputOwnership(canonRoot, dstPhys)
			ownerScope.EnsurePinnedWithIdentity(dstNorm, ref.Size, ref.Checksum)
			if !ownerScope.noAbandonedCleanup {
				if ownerScope.RecordCreatedWithOwnershipAndSlot(dstNorm, ref.Size, ref.Checksum, ownerEpoch, dstPhys, slot) {
					slotAdopted = true
				}
			}
		}
		created = true
		createdPhys = dstPhys
		createdRel = dstNorm
		return syncSnapshotOutputDirWithSync(canonRoot, dstFinalAbs, nil)
	}()
	if installErr != nil && created && ownerScope == nil {
		cand := builtOutputCleanupCandidate{
			ref:        SegmentRef{Path: createdRel, Size: ref.Size, Checksum: ref.Checksum},
			ownerEpoch: ownerEpoch,
			physKey:    createdPhys,
			slot:       slot,
			ownPinDir:  canonRoot,
		}
		slotAdopted = true
		standalonePinnedPhys = ""
		reclaimUnreferencedBuiltOutputs(canonRoot, nil, cand)
	}
	return installErr
}

func publishHistoryAccessorV12Built(ctx context.Context, dir string, built historyAccessorV12Built, deleteObsolete bool) (newAccessorPath string, published bool, skipReason string, retErr error) {
	defer func() {
		if built.tmpPath != "" {
			_ = os.Remove(built.tmpPath)
		}
	}()
	if err := contextError(ctx); err != nil {
		return "", false, "", err
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return "", false, "", errors.New("snapshots: state-domain-change dataset unavailable")
	}

	oldH, oldI, oldA := built.entry.candidate.history, built.entry.index, built.entry.accessor
	newA := oldA
	newA.Size = built.newSize
	newA.Checksum = built.checksum
	newA.Path = contentAddressedSnapshotPath(oldA.Path, newA.Checksum)
	if newA.Path == oldA.Path || !strings.HasSuffix(newA.Path, ".kv") {
		return "", false, "", fmt.Errorf("snapshots: invalid V12 destination path %q", newA.Path)
	}
	newH := oldH
	newH.Path = strings.TrimSuffix(newA.Path, ".kv") + ".seg"
	newI := oldI
	newI.Path = cfg.HistoryIndexPathFor(newH.Path)
	if cfg.HistoryAccessorPathFor(newH.Path) != newA.Path || newH.Path == oldH.Path || newI.Path == oldI.Path {
		return "", false, "", errors.New("snapshots: V12 trio companion stem mismatch")
	}

	ctx, releasePending := withPendingOutputScope(ctx, dir)
	pendingScope := pendingOutputScopeFromContext(ctx)
	defer releasePending()

	latestManifest, err := LoadProductionManifest(dir)
	if err != nil {
		return "", false, "", err
	}
	if !manifestHasExactActiveRefs(latestManifest, oldH, oldI, oldA) {
		return "", false, "source-changed", nil
	}

	cleanupPending := func() {
		created := pendingScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, latestManifest, created...)
	}

	var (
		errV12SourceChanged = errors.New("snapshots: V12 upgrade source trio changed")
		newRefs             = []SegmentRef{newH, newI, newA}
		manifestPublished   bool
	)

	// Install destination files BEFORE acquiring stagingBinding.publication /
	// stagingBinding.mu so installImmutableSnapshotFile (which may acquire
	// historyRetirement -> manifestPublicationMu) and rollback reclamation
	// (reclaimUnreferencedBuiltOutputs, which acquires historyRetirement ->
	// manifestPublicationMu) never invert lock order with stagingBinding.
	for _, pair := range []struct {
		src string
		dst string
		ref SegmentRef
	}{
		{oldH.Path, newH.Path, newH},
		{oldI.Path, newI.Path, newI},
	} {
		if linkErr := installHistoryAccessorV12HardLink(ctx, dir, pair.src, pair.dst, pair.ref, pendingScope); linkErr != nil {
			if os.IsNotExist(linkErr) {
				if cur, curErr := LoadProductionManifest(dir); curErr == nil && !manifestHasExactActiveRefs(cur, oldH, oldI, oldA) {
					linkErr = errV12SourceChanged
				}
			}
			cleanupPending()
			if errors.Is(linkErr, errV12SourceChanged) {
				return "", false, "source-changed", nil
			}
			return "", false, "", linkErr
		}
	}
	accOutcome, accErr := installImmutableSnapshotFile(dir, newA.Path, built.tmpPath, newA.Size, newA.Checksum, pendingScope)
	if accOutcome.SrcConsumed {
		built.tmpPath = ""
	}
	if accErr != nil {
		cleanupPending()
		return "", false, "", accErr
	}
	if hook := testAfterHistoryAccessorV12InstallHook; hook != nil {
		hook(dir)
	}
	if err := contextError(ctx); err != nil {
		cleanupPending()
		return "", false, "", err
	}

	// Acquire optional staging publication barrier only around coordinated
	// manifest publication. Release bound.mu and bound.publication BEFORE
	// rollback reclamation (reclaimUnreferencedBuiltOutputs) AND before
	// deleteObsoleteHistoryCompactionFiles so neither self-deadlocks nor
	// inverts lock order with historyRetirement -> manifestPublicationMu.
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
					return errors.New("snapshots: history staging cold binding registered concurrently during V12 upgrade")
				}
				if !manifestHasExactActiveRefs(current, oldH, oldI, oldA) {
					return errV12SourceChanged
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
					if err := reconcileHistoryStagingColdDependencies(ctx, dir, mergedManifest, stagingBinding.manager); err != nil {
						return fmt.Errorf("snapshots: V12 manifest published but staging cold rebind pending: %w", err)
					}
					ready, isoErr := stagingBinding.verifyReadyForManifest(ctx, mergedManifest)
					if isoErr != nil || !ready {
						stagingBinding.setReadyLocked(false)
						if isoErr != nil {
							return fmt.Errorf("snapshots: V12 manifest failed staging readiness verification: %w", isoErr)
						}
						return errors.New("snapshots: V12 manifest lost reset cold isolation")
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
		// Reclaim unreferenced newly created outputs STRICTLY AFTER releasing
		// bound.mu and bound.publication, and ONLY on definitive pre-rename
		// failures; never reclaim after an uncertain post-rename sync error.
		if !manifestPublished && !isManifestPostRenameSyncError(err) {
			cleanupPending()
		} else {
			releasePending()
		}
		if errors.Is(err, errV12SourceChanged) {
			return "", false, "source-changed", nil
		}
		if manifestPublished {
			return newA.Path, true, "", err
		}
		return "", false, "", err
	}
	releasePending()
	if deleteObsolete {
		if err := deleteObsoleteHistoryCompactionFiles(dir, []historyCompactionCandidate{built.entry.candidate}, newRefs); err != nil {
			return newA.Path, true, "", err
		}
	}
	return newA.Path, true, "", nil
}

func manifestHasExactActiveRefs(manifest *Manifest, wants ...SegmentRef) bool {
	if manifest == nil {
		return false
	}
	for _, want := range wants {
		found := false
		for _, active := range manifest.Segments {
			if active == want {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
