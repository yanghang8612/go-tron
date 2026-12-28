package snapshots

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

var coldSnapshotLog = gtronlog.NewModule("state/snapshots")

const (
	defaultColdSnapshotBatchBlocks = uint64(5_000)
	defaultColdSnapshotMetrics     = "state/snapshot/cold/"
	// DefaultLatestBuildBlocks is the default latest-snapshot build cadence
	// (~33h of TRON blocks). Coarse because latest builds full-scan every latest
	// keyspace.
	DefaultLatestBuildBlocks = defaultColdSnapshotBatchBlocks * 8 // 40_000

	busyHistoryCompactionInputBytes         = uint64(256 << 20)
	busyHistoryCompactionLogicalBytes       = uint64(1024 << 20)
	busyHistoryCompactionInputRecords       = uint64(8_000_000)
	busyHistoryCompactionSources            = uint64(16)
	idleHistoryCompactionMaxInputBytes      = uint64(4 << 30)
	idleHistoryCompactionMaxInputRecords    = uint64(128_000_000)
	idleHistoryCompactionMaxSources         = uint64(64)
	sectionBloomCatchupMaxSections          = uint64(256) // 524,288 blocks per catch-up segment
)

// ChainSource is the narrow chain surface needed by canonical event-log
// verification.
type ChainSource interface {
	DB() AggregatorDB
	LatestSolidifiedBlockNum() int64
}

type canonicalHashSource interface {
	CanonicalBlockHash(blockNum uint64) (common.Hash, bool)
}

type canonicalHashLookupSource interface {
	CanonicalBlockHashStrict(blockNum uint64) (common.Hash, bool, error)
}

func coldSnapshotPhaseDuration(start time.Time) time.Duration {
	if start.IsZero() {
		return 0
	}
	if d := time.Since(start); d > 0 {
		return d
	}
	return 0
}

func writeSnapshotBuildStage(writer ethdb.KeyValueWriter, stage rawdb.StageID, block uint64, hash common.Hash) error {
	if writer == nil {
		return errNilStageProgressStore
	}
	if hash == (common.Hash{}) {
		return fmt.Errorf("snapshots: missing canonical hash for %s stage block %d", stage, block)
	}
	return rawdb.WriteStageProgressWithHash(writer, stage, block, hash)
}

func normalizeColdSnapshotMetricNamespace(namespace string) string {
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return "state/snapshot/cold/"
	}
	if !strings.HasSuffix(namespace, "/") {
		namespace += "/"
	}
	return namespace
}

func coldSnapshotUintGauge(value uint64) int64 {
	const maxInt64GaugeValue = uint64(1<<63 - 1)
	if value > maxInt64GaugeValue {
		return int64(maxInt64GaugeValue)
	}
	return int64(value)
}

func segmentRefsSize(refs []SegmentRef) uint64 {
	var total uint64
	for _, ref := range refs {
		total += ref.Size
	}
	return total
}

func loadOptionalProductionManifest(dir string) (*Manifest, error) {
	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return manifest, nil
}

// HistoryCoverageError means the manifest's durable history cursor is ahead
// of the continuously visible files for one dataset.
type HistoryCoverageError struct {
	Progress   uint64
	Dataset    SegmentDataset
	VisibleEnd uint64
}

func (e *HistoryCoverageError) Error() string {
	return fmt.Sprintf("snapshots: history progress %d exceeds visible %s coverage %d", e.Progress, e.Dataset, e.VisibleEnd)
}

func (e *HistoryCoverageError) Gap() uint64 {
	if e == nil || e.Progress <= e.VisibleEnd {
		return 0
	}
	return e.Progress - e.VisibleEnd
}

func coldSnapshotVisibleTxEnd(dir string, dataset SegmentDataset) (uint64, error) {
	manifest, err := loadOptionalProductionManifest(dir)
	if err != nil {
		return 0, err
	}
	return coldSnapshotVisibleTxEndFromManifest(manifest, dataset)
}

func coldSnapshotVisibleTxEndFromManifest(manifest *Manifest, dataset SegmentDataset) (uint64, error) {
	return coldSnapshotVisibleTxEndFromManifestFrom(manifest, dataset, manifestHistoryCoverageOrigin(manifest))
}

func coldSnapshotVisibleTxEndFromManifestFrom(manifest *Manifest, dataset SegmentDataset, requiredStart uint64) (uint64, error) {
	if manifest == nil {
		return 0, nil
	}
	startTx := manifestHistoryCoverageOrigin(manifest)
	if requiredStart > 0 && requiredStart < startTx {
		startTx = requiredStart
	}
	visibleEnd := ContiguousHistoryVisibleTxEnd(manifest, dataset, startTx)
	if manifest.Progress != nil && manifest.Progress.HistoryBuildTxNum > visibleEnd {
		return 0, &HistoryCoverageError{
			Progress:   manifest.Progress.HistoryBuildTxNum,
			Dataset:    dataset,
			VisibleEnd: visibleEnd,
		}
	}
	return visibleEnd, nil
}

func stateDomainChangeHistorySegmentPath(fromTxNum, toTxNum uint64) string {
	if cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange); ok {
		return cfg.HistoryPath(fromTxNum, toTxNum)
	}
	return fmt.Sprintf("history/state-domain-change-%d-%d.seg", fromTxNum, toTxNum)
}

type coldSidecarBlockRange struct {
	from uint64
	to   uint64
}

func nextColdSidecarManifestGap(refs []SegmentRef, fromBlock, toBlock, batchBlocks uint64) (coldSidecarBlockRange, bool) {
	if toBlock < fromBlock {
		return coldSidecarBlockRange{}, false
	}
	refs = append([]SegmentRef(nil), refs...)
	sortSegmentRefsAscending(refs)
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return boundedColdSidecarRange(next, min(toBlock, ref.FromTxNum-1), batchBlocks)
		}
		if ref.ToTxNum >= toBlock {
			return coldSidecarBlockRange{}, false
		}
		if ref.ToTxNum == ^uint64(0) {
			return coldSidecarBlockRange{}, false
		}
		next = ref.ToTxNum + 1
	}
	if next > toBlock {
		return coldSidecarBlockRange{}, false
	}
	return boundedColdSidecarRange(next, toBlock, batchBlocks)
}

func boundedColdSidecarRange(fromBlock, toBlock, batchBlocks uint64) (coldSidecarBlockRange, bool) {
	if toBlock < fromBlock {
		return coldSidecarBlockRange{}, false
	}
	if batchBlocks > 0 {
		batchEnd := fromBlock + batchBlocks - 1
		if batchEnd < fromBlock || batchEnd > toBlock {
			batchEnd = toBlock
		}
		toBlock = batchEnd
	}
	return coldSidecarBlockRange{from: fromBlock, to: toBlock}, true
}

func nextEventLogCatchupRange(manifest *Manifest, toBlock, batchBlocks uint64) (coldSidecarBlockRange, bool) {
	if manifest == nil || toBlock < 1 {
		return coldSidecarBlockRange{}, false
	}
	next := uint64(1)
	if covered, ok := eventLogBuildBlockFromManifest(manifest); ok {
		if covered == ^uint64(0) || covered >= toBlock {
			return coldSidecarBlockRange{}, false
		}
		next = covered + 1
	}
	start, end := next, next
	foundOverlap := false
	for {
		changed := false
		for i := range manifest.Segments {
			ref := &manifest.Segments[i]
			if ref.normalizedDataset() != SegmentDatasetEventLog || (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) {
				continue
			}
			if ref.FromTxNum > end || ref.ToTxNum < start {
				continue
			}
			foundOverlap = true
			if ref.FromTxNum < start {
				start = ref.FromTxNum
				changed = true
			}
			if ref.ToTxNum > end {
				end = ref.ToTxNum
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	if foundOverlap {
		return coldSidecarBlockRange{from: start, to: end}, true
	}
	end = toBlock
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() != SegmentDatasetEventLog || (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) {
			continue
		}
		if ref.FromTxNum > start && ref.FromTxNum-1 < end {
			end = ref.FromTxNum - 1
		}
	}
	return boundedColdSidecarRange(start, end, batchBlocks)
}

func sectionBloomFullSectionCoverage(manifest *Manifest, maxSection uint64) ([]bool, error) {
	maxInt := uint64(^uint(0) >> 1)
	if maxSection > maxInt-2 {
		return nil, fmt.Errorf("snapshots: section bloom coverage %d exceeds addressable memory", maxSection)
	}
	delta := make([]int64, int(maxSection)+2)
	blocksPerSection := uint64(rawdb.SectionBloomBlockPerSection)
	if manifest != nil {
		for _, ref := range manifest.Segments {
			if ref.Kind != SegmentSectionBloom || ref.normalizedDataset() != SegmentDatasetSectionBloom {
				continue
			}
			first := ref.FromTxNum / blocksPerSection
			if ref.FromTxNum%blocksPerSection != 0 {
				first++
			}
			last := ref.ToTxNum / blocksPerSection
			if ref.ToTxNum%blocksPerSection != blocksPerSection-1 {
				if last == 0 {
					continue
				}
				last--
			}
			if first > last || first > maxSection {
				continue
			}
			if last > maxSection {
				last = maxSection
			}
			delta[int(first)]++
			delta[int(last)+1]--
		}
	}
	covered := make([]bool, int(maxSection)+1)
	var active int64
	for section := range covered {
		active += delta[section]
		covered[section] = active > 0
	}
	return covered, nil
}

func nextSectionBloomCatchupRange(manifest *Manifest, cutoffBlock uint64) (coldSidecarBlockRange, bool, error) {
	if cutoffBlock < rawdb.SectionBloomBlockPerSection-1 {
		return coldSidecarBlockRange{}, false, nil
	}
	maxSection := cutoffBlock / rawdb.SectionBloomBlockPerSection
	covered, err := sectionBloomFullSectionCoverage(manifest, maxSection)
	if err != nil {
		return coldSidecarBlockRange{}, false, err
	}
	for section := uint64(0); section <= maxSection; section++ {
		toBlock := sectionBloomSectionEndBlock(section)
		if toBlock > cutoffBlock {
			break
		}
		if !covered[section] {
			endSection := section
			endToBlock := toBlock
			for endSection+1 <= maxSection && endSection-section+1 < sectionBloomCatchupMaxSections {
				nextTo := sectionBloomSectionEndBlock(endSection + 1)
				if nextTo > cutoffBlock || covered[endSection+1] {
					break
				}
				endSection++
				endToBlock = nextTo
			}
			return coldSidecarBlockRange{
				from: section * rawdb.SectionBloomBlockPerSection,
				to:   endToBlock,
			}, true, nil
		}
	}
	return coldSidecarBlockRange{}, false, nil
}
