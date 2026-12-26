package pebbledb

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strconv"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"
)

const sstUserPropBlockSize = "gtron.block_size"

func isSmallBlockSST(props *sstable.Properties, smallBlockCutoff uint64) bool {
	if props == nil || smallBlockCutoff == 0 {
		return false
	}
	if props.UserProperties != nil {
		if raw, ok := props.UserProperties[sstUserPropBlockSize]; ok {
			if cfgBlockSize, err := strconv.ParseUint(raw, 10, 64); err == nil && cfgBlockSize > 0 {
				return cfgBlockSize < smallBlockCutoff
			}
		}
	}
	if props.NumDataBlocks <= 1 {
		return false
	}
	rawBytes := props.RawKeySize + props.RawValueSize
	avgRaw := rawBytes / props.NumDataBlocks
	return avgRaw > 0 && avgRaw < smallBlockCutoff
}

// SSTCompressionBucket summarizes SSTables sharing a level and compression codec.
type SSTCompressionBucket struct {
	Level              int    `json:"level"`
	Compression        string `json:"compression"`
	Files              int    `json:"files"`
	PhysicalBytes      uint64 `json:"physical_bytes"`
	DataBytes          uint64 `json:"data_bytes"`
	RawBytes           uint64 `json:"raw_bytes"`
	DataBlocks         uint64 `json:"data_blocks"`
	AvgRawBlockBytes   uint64 `json:"avg_raw_block_bytes"`
	SmallBlockFiles    int    `json:"small_block_files"`
	SmallBlockBytes    uint64 `json:"small_block_bytes"`
	LegacyNonZstdFiles int    `json:"legacy_non_zstd_files"`
	LegacyNonZstdBytes uint64 `json:"legacy_non_zstd_bytes"`
}

// SSTCompressionReport summarizes live SSTable compression codecs and block sizes
// across all Pebble levels.
type SSTCompressionReport struct {
	Path               string                 `json:"path"`
	TotalFiles         int                    `json:"total_files"`
	TotalPhysicalBytes uint64                 `json:"total_physical_bytes"`
	L6Files            int                    `json:"l6_files"`
	L6PhysicalBytes    uint64                 `json:"l6_physical_bytes"`
	L6NonZstdFiles     int                    `json:"l6_non_zstd_files"`
	L6NonZstdBytes     uint64                 `json:"l6_non_zstd_bytes"`
	L6SmallBlockFiles  int                    `json:"l6_small_block_files"`
	L6SmallBlockBytes  uint64                 `json:"l6_small_block_bytes"`
	SmallBlockCutoff   uint64                 `json:"small_block_cutoff_bytes"`
	Buckets            []SSTCompressionBucket `json:"buckets"`
}

// DefaultSmallBlockCutoffBytes classifies pre-16KiB SSTables (previously 4KiB)
// by average uncompressed data-block size.
const DefaultSmallBlockCutoffBytes = uint64(8 << 10)

// InspectSSTCompression inspects SSTable properties on an already-open Database.
func (d *Database) InspectSSTCompression(smallBlockCutoff uint64) (*SSTCompressionReport, error) {
	if d == nil || !d.acquireHandleRef() {
		return nil, pebble.ErrClosed
	}
	defer d.releaseHandleRef()
	if d.db == nil {
		return nil, pebble.ErrClosed
	}
	return d.inspectSSTCompressionLocked(smallBlockCutoff)
}

func (d *Database) inspectSSTCompressionLocked(smallBlockCutoff uint64) (*SSTCompressionReport, error) {
	if smallBlockCutoff == 0 {
		smallBlockCutoff = DefaultSmallBlockCutoffBytes
	}
	levels, err := d.db.SSTables(pebble.WithProperties())
	if err != nil {
		return nil, err
	}
	type bucketKey struct {
		level int
		comp  string
	}
	byKey := make(map[bucketKey]*SSTCompressionBucket)
	report := &SSTCompressionReport{
		Path:             d.fn,
		SmallBlockCutoff: smallBlockCutoff,
	}
	lastLevel := len(levels) - 1
	for lvl, tables := range levels {
		for _, tbl := range tables {
			comp := "Unknown"
			var dataBytes, rawBytes, dataBlocks uint64
			if tbl.Properties != nil {
				if tbl.Properties.CompressionName != "" {
					comp = tbl.Properties.CompressionName
				}
				dataBytes = tbl.Properties.DataSize
				rawBytes = tbl.Properties.RawKeySize + tbl.Properties.RawValueSize
				dataBlocks = tbl.Properties.NumDataBlocks
			}
			isSmall := isSmallBlockSST(tbl.Properties, smallBlockCutoff)
			isNonZstd := comp != pebble.ZstdCompression.String()

			k := bucketKey{level: lvl, comp: comp}
			b := byKey[k]
			if b == nil {
				b = &SSTCompressionBucket{Level: lvl, Compression: comp}
				byKey[k] = b
			}
			b.Files++
			b.PhysicalBytes += tbl.Size
			b.DataBytes += dataBytes
			b.RawBytes += rawBytes
			b.DataBlocks += dataBlocks
			if isSmall {
				b.SmallBlockFiles++
				b.SmallBlockBytes += tbl.Size
			}
			if isNonZstd {
				b.LegacyNonZstdFiles++
				b.LegacyNonZstdBytes += tbl.Size
			}

			report.TotalFiles++
			report.TotalPhysicalBytes += tbl.Size
			if lvl == lastLevel {
				report.L6Files++
				report.L6PhysicalBytes += tbl.Size
				if isNonZstd {
					report.L6NonZstdFiles++
					report.L6NonZstdBytes += tbl.Size
				}
				if isSmall {
					report.L6SmallBlockFiles++
					report.L6SmallBlockBytes += tbl.Size
				}
			}
		}
	}
	buckets := make([]SSTCompressionBucket, 0, len(byKey))
	for _, b := range byKey {
		if b.DataBlocks > 0 {
			b.AvgRawBlockBytes = b.RawBytes / b.DataBlocks
		}
		buckets = append(buckets, *b)
	}
	sort.Slice(buckets, func(i, j int) bool {
		if buckets[i].Level != buckets[j].Level {
			return buckets[i].Level < buckets[j].Level
		}
		return buckets[i].Compression < buckets[j].Compression
	})
	report.Buckets = buckets
	return report, nil
}

// LegacyL6CompactOptions configures targeted offline L6 recompression.
type LegacyL6CompactOptions struct {
	IncludeSmallBlocks bool
	SmallBlockCutoff   uint64
	MaxBatchBytes      uint64
	DryRun             bool
}

// LegacyL6CompactResult reports the outcome of CompactLegacyL6SSTs.
type LegacyL6CompactResult struct {
	TargetFiles           int    `json:"target_files"`
	TargetBytes           uint64 `json:"target_bytes"`
	SkippedOversizedFiles int    `json:"skipped_oversized_files,omitempty"`
	SkippedOversizedBytes uint64 `json:"skipped_oversized_bytes,omitempty"`
	RangesCompacted       int    `json:"ranges_compacted"`
	BeforeTotalBytes      uint64 `json:"before_total_bytes"`
	AfterTotalBytes       uint64 `json:"after_total_bytes"`
	BeforeL6Bytes         uint64 `json:"before_l6_bytes"`
	AfterL6Bytes          uint64 `json:"after_l6_bytes"`
	DryRun                bool   `json:"dry_run"`
}

type keySpan struct {
	start        []byte
	end          []byte
	endExclusive bool
	files        int
	bytes        uint64
}

// CompactLegacyL6SSTs rewrites only L6 SSTables that are non-ZSTD (e.g. legacy
// Snappy) or, when IncludeSmallBlocks is set, were written with a small block
// size (recorded via gtron.block_size or inferred from average raw data-block
// size below SmallBlockCutoff on older SSTables). Already-upgraded 16 KiB Zstd
// L6 tables are left untouched.
func (d *Database) CompactLegacyL6SSTs(ctx context.Context, opts LegacyL6CompactOptions) (*LegacyL6CompactResult, error) {
	if d == nil || !d.acquireHandleRef() {
		return nil, pebble.ErrClosed
	}
	defer d.releaseHandleRef()
	if d.db == nil {
		return nil, pebble.ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.SmallBlockCutoff == 0 {
		opts.SmallBlockCutoff = DefaultSmallBlockCutoffBytes
	}
	if opts.MaxBatchBytes == 0 {
		opts.MaxBatchBytes = 4 << 30 // 4 GiB bounded compaction windows
	}

	before, err := d.inspectSSTCompressionLocked(opts.SmallBlockCutoff)
	if err != nil {
		return nil, err
	}
	levels, err := d.db.SSTables(pebble.WithProperties())
	if err != nil {
		return nil, err
	}
	if len(levels) == 0 {
		return &LegacyL6CompactResult{DryRun: opts.DryRun}, nil
	}
	l6 := levels[len(levels)-1]
	var spans []keySpan
	res := &LegacyL6CompactResult{
		BeforeTotalBytes: before.TotalPhysicalBytes,
		BeforeL6Bytes:    before.L6PhysicalBytes,
		AfterTotalBytes:  before.TotalPhysicalBytes,
		AfterL6Bytes:     before.L6PhysicalBytes,
		DryRun:           opts.DryRun,
	}

	prevMatched := false
	for _, tbl := range l6 {
		comp := ""
		if tbl.Properties != nil {
			comp = tbl.Properties.CompressionName
		}
		isNonZstd := comp != pebble.ZstdCompression.String()
		isSmall := opts.IncludeSmallBlocks && isSmallBlockSST(tbl.Properties, opts.SmallBlockCutoff)
		if !isNonZstd && !isSmall {
			prevMatched = false
			continue
		}
		if len(tbl.Smallest.UserKey) == 0 && len(tbl.Largest.UserKey) == 0 {
			prevMatched = false
			continue
		}
		if opts.MaxBatchBytes > 0 && tbl.Size > opts.MaxBatchBytes {
			res.SkippedOversizedFiles++
			res.SkippedOversizedBytes += tbl.Size
			prevMatched = false
			continue
		}
		res.TargetFiles++
		res.TargetBytes += tbl.Size

		startKey := append([]byte(nil), tbl.Smallest.UserKey...)
		endKey := append([]byte(nil), tbl.Largest.UserKey...)
		endExclusive := tbl.Largest.IsExclusiveSentinel()
		if prevMatched && len(spans) > 0 && spans[len(spans)-1].bytes+tbl.Size <= opts.MaxBatchBytes {
			c := bytes.Compare(spans[len(spans)-1].end, endKey)
			if c < 0 {
				spans[len(spans)-1].end = endKey
				spans[len(spans)-1].endExclusive = endExclusive
				spans[len(spans)-1].files++
				spans[len(spans)-1].bytes += tbl.Size
				prevMatched = true
				continue
			}
			if c == 0 {
				spans[len(spans)-1].endExclusive = spans[len(spans)-1].endExclusive && endExclusive
				spans[len(spans)-1].files++
				spans[len(spans)-1].bytes += tbl.Size
				prevMatched = true
				continue
			}
		}
		spans = append(spans, keySpan{
			start:        startKey,
			end:          endKey,
			endExclusive: endExclusive,
			files:        1,
			bytes:        tbl.Size,
		})
		prevMatched = true
	}

	if opts.DryRun || len(spans) == 0 {
		return res, nil
	}
	for _, sp := range spans {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if err := d.db.RewriteBottomLevelRange(sp.start, sp.end, sp.endExclusive); err != nil {
			return res, fmt.Errorf("pebbledb: rewrite L6 range: %w", err)
		}
		res.RangesCompacted++
	}
	after, err := d.inspectSSTCompressionLocked(opts.SmallBlockCutoff)
	if err != nil {
		return res, err
	}
	res.AfterTotalBytes = after.TotalPhysicalBytes
	res.AfterL6Bytes = after.L6PhysicalBytes
	return res, nil
}
