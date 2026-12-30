package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/calltrace"
	"github.com/tronprotocol/go-tron/core/forks"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/urfave/cli/v2"
)

var (
	backfillOutputFlag = &cli.StringFlag{
		Name:  "output",
		Usage: "Output staging directory for backfilled .cti segments, .ctr routing shard, and backfill-progress.json",
	}
	backfillInputFlag = &cli.StringFlag{
		Name:  "input",
		Usage: "Input staging directory produced by backfill-call-traces",
	}
	backfillWorkersFlag = &cli.IntFlag{
		Name:  "workers",
		Usage: "Number of parallel shard workers for backfill execution",
		Value: 4,
	}
	backfillSegmentBlocksFlag = &cli.Uint64Flag{
		Name:  "segment-blocks",
		Usage: "Base block span per .cti segment (default 65536, aligned with Ancient V2 and hot epochs)",
		Value: core.CallTraceColdStepBlocks,
	}
	backfillCompactFlag = &cli.BoolFlag{
		Name:  "compact",
		Usage: "Merge completed base .cti segments in power-of-2 steps (up to 16x) and build GTCTRT01 routing shard",
		Value: true,
	}
	backfillPruneHotFlag = &cli.BoolFlag{
		Name:  "prune-hot",
		Usage: "Reclaim overlapping hot call-trace-block-v1 and call-trace-posting-v1 epochs via DeleteRange after atomic import",
		Value: true,
	}
	backfillColdChunkFlag = &cli.Uint64Flag{
		Name:  "cold-chunk-blocks",
		Usage: "Blocks per cold state-snapshot unwind chunk",
		Value: 512,
	}
)

// callTraceBackfillProgress persists completed base segments in outputDir so an
// interrupted multi-day mainnet backfill resumes cleanly from the last 65,536-
// block boundary without duplicating work.
type callTraceBackfillProgress struct {
	FromBlock     uint64                      `json:"fromBlock"`
	ToBlock       uint64                      `json:"toBlock"`
	SegmentBlocks uint64                      `json:"segmentBlocks"`
	Completed     []statesnapshots.SegmentRef `json:"completed"`
	Compacted     []statesnapshots.SegmentRef `json:"compacted,omitempty"`
	Routing       []statesnapshots.SegmentRef `json:"routing,omitempty"`
	UpdatedUnix   int64                       `json:"updatedUnix"`
}

const callTraceBackfillProgressFile = "backfill-progress.json"

func loadBackfillProgress(dir string) (*callTraceBackfillProgress, error) {
	raw, err := os.ReadFile(filepath.Join(dir, callTraceBackfillProgressFile))
	if err != nil {
		if os.IsNotExist(err) {
			return &callTraceBackfillProgress{}, nil
		}
		return nil, err
	}
	var p callTraceBackfillProgress
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

func saveBackfillProgress(dir string, p *callTraceBackfillProgress) error {
	p.UpdatedUnix = time.Now().Unix()
	raw, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, "."+callTraceBackfillProgressFile+".tmp")
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, callTraceBackfillProgressFile))
}

// ── Lightweight read-only + writable overlay KV store for offline unwind ─────

const (
	bfOverlayDel byte = 0x00
	bfOverlayPut byte = 0x01
)

var errBFOverlayNotFound = errors.New("backfill overlay: not found")

type bfOverlayKV struct {
	base  ethdb.KeyValueStore
	delta ethdb.KeyValueStore
}

func (o *bfOverlayKV) IsKeyNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errBFOverlayNotFound) {
		return true
	}
	type chk interface{ IsKeyNotFound(error) bool }
	if c, ok := o.delta.(chk); ok && c.IsKeyNotFound(err) {
		return true
	}
	if c, ok := o.base.(chk); ok && c.IsKeyNotFound(err) {
		return true
	}
	return false
}

func (o *bfOverlayKV) Has(key []byte) (bool, error) {
	if raw, err := o.delta.Get(key); err == nil {
		return len(raw) > 0 && raw[0] == bfOverlayPut, nil
	}
	return o.base.Has(key)
}

func (o *bfOverlayKV) Get(key []byte) ([]byte, error) {
	if raw, err := o.delta.Get(key); err == nil {
		if len(raw) == 0 || raw[0] == bfOverlayDel {
			return nil, errBFOverlayNotFound
		}
		return bytes.Clone(raw[1:]), nil
	}
	return o.base.Get(key)
}

func (o *bfOverlayKV) Put(key, value []byte) error {
	buf := make([]byte, 1+len(value))
	buf[0] = bfOverlayPut
	copy(buf[1:], value)
	return o.delta.Put(key, buf)
}

func (o *bfOverlayKV) Delete(key []byte) error {
	return o.delta.Put(key, []byte{bfOverlayDel})
}

func (o *bfOverlayKV) DeleteRange(start, end []byte) error {
	return errors.New("backfill overlay: DeleteRange unsupported")
}

func (o *bfOverlayKV) NewBatch() ethdb.Batch            { return &bfOverlayBatch{ov: o} }
func (o *bfOverlayKV) NewBatchWithSize(int) ethdb.Batch { return &bfOverlayBatch{ov: o} }
func (o *bfOverlayKV) Stat() (string, error)            { return "", nil }
func (o *bfOverlayKV) Compact([]byte, []byte) error     { return nil }
func (o *bfOverlayKV) SyncKeyValue() error              { return nil }
func (o *bfOverlayKV) Close() error                     { return nil }

func (o *bfOverlayKV) NewIterator(prefix, start []byte) ethdb.Iterator {
	return &bfOverlayIter{
		baseIt:  o.base.NewIterator(prefix, start),
		deltaIt: o.delta.NewIterator(prefix, start),
	}
}

type bfOverlayBatch struct {
	ov  *bfOverlayKV
	ops []struct {
		key []byte
		val []byte
		del bool
	}
	size int
}

func (b *bfOverlayBatch) Put(k, v []byte) error {
	b.ops = append(b.ops, struct {
		key []byte
		val []byte
		del bool
	}{key: bytes.Clone(k), val: bytes.Clone(v)})
	b.size += len(k) + len(v)
	return nil
}
func (b *bfOverlayBatch) Delete(k []byte) error {
	b.ops = append(b.ops, struct {
		key []byte
		val []byte
		del bool
	}{key: bytes.Clone(k), del: true})
	b.size += len(k)
	return nil
}
func (b *bfOverlayBatch) DeleteRange(start, end []byte) error {
	return errors.New("backfill overlay batch: DeleteRange unsupported")
}
func (b *bfOverlayBatch) ValueSize() int { return b.size }
func (b *bfOverlayBatch) Write() error {
	db := b.ov.delta.NewBatch()
	defer db.Close()
	for _, op := range b.ops {
		if op.del {
			if err := db.Put(op.key, []byte{bfOverlayDel}); err != nil {
				return err
			}
		} else {
			buf := make([]byte, 1+len(op.val))
			buf[0] = bfOverlayPut
			copy(buf[1:], op.val)
			if err := db.Put(op.key, buf); err != nil {
				return err
			}
		}
	}
	return db.Write()
}
func (b *bfOverlayBatch) Reset() { b.ops = b.ops[:0]; b.size = 0 }
func (b *bfOverlayBatch) Replay(w ethdb.KeyValueWriter) error {
	for _, op := range b.ops {
		if op.del {
			if err := w.Delete(op.key); err != nil {
				return err
			}
		} else if err := w.Put(op.key, op.val); err != nil {
			return err
		}
	}
	return nil
}
func (b *bfOverlayBatch) Close() {}

type bfOverlayIter struct {
	baseIt  ethdb.Iterator
	deltaIt ethdb.Iterator
	init    bool
	baseOK  bool
	deltaOK bool
	curKey  []byte
	curVal  []byte
	err     error
}

func (it *bfOverlayIter) Next() bool {
	if !it.init {
		it.init = true
		it.baseOK = it.baseIt.Next()
		it.deltaOK = it.deltaIt.Next()
	}
	for it.baseOK || it.deltaOK {
		if it.deltaOK && (!it.baseOK || bytes.Compare(it.deltaIt.Key(), it.baseIt.Key()) <= 0) {
			dk := bytes.Clone(it.deltaIt.Key())
			dv := bytes.Clone(it.deltaIt.Value())
			same := it.baseOK && bytes.Equal(dk, it.baseIt.Key())
			it.deltaOK = it.deltaIt.Next()
			if same {
				it.baseOK = it.baseIt.Next()
			}
			if len(dv) > 0 && dv[0] == bfOverlayPut {
				it.curKey = dk
				it.curVal = dv[1:]
				return true
			}
			continue // Tombstone hides base key.
		}
		it.curKey = bytes.Clone(it.baseIt.Key())
		it.curVal = bytes.Clone(it.baseIt.Value())
		it.baseOK = it.baseIt.Next()
		return true
	}
	return false
}
func (it *bfOverlayIter) Error() error {
	return errors.Join(it.err, it.baseIt.Error(), it.deltaIt.Error())
}
func (it *bfOverlayIter) Key() []byte   { return it.curKey }
func (it *bfOverlayIter) Value() []byte { return it.curVal }
func (it *bfOverlayIter) Release()      { it.baseIt.Release(); it.deltaIt.Release() }

type bfOverlayDatabase struct {
	ethdb.Database
	ov *bfOverlayKV
}

func (d *bfOverlayDatabase) IsKeyNotFound(err error) bool { return d.ov.IsKeyNotFound(err) }

type bfVMKVStore struct {
	*blockbuffer.Buffer
	chainDB *rawdb.ChainDB
}

func (s bfVMKVStore) BlockHashByNumber(number uint64) (tcommon.Hash, bool) {
	if h, ok := rawdb.ReadBlockHashKV(s.Buffer, number); ok {
		return h, true
	}
	return rawdb.ReadBlockHash(s.chainDB, number)
}

func (s bfVMKVStore) BlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	if h, ok, err := s.Buffer.BlockHashByNumberStrict(number); err != nil || ok {
		return h, ok, err
	}
	b, ok, err := rawdb.ReadBlockStrict(s.chainDB, number)
	if err != nil || !ok {
		return tcommon.Hash{}, ok, err
	}
	return b.Hash(), true, nil
}

// ── State unwinder (hot history + cold state-snapshots) ──────────────────────

type bfUnwinder struct {
	histDB          ethdb.KeyValueStore
	journalDir      string
	journalIdx      *archivejournal.ReadOnlyStateJournalIndex
	snapMgr         *statesnapshots.Manager
	coldChunkBlocks uint64
	coldFrom        uint64
	coldTo          uint64
	coldByBlock     map[uint64][]*rawdb.StateDomainChange
}

func (u *bfUnwinder) ensureJournalIndex() (*archivejournal.ReadOnlyStateJournalIndex, error) {
	if u.journalIdx != nil || u.journalDir == "" {
		return u.journalIdx, nil
	}
	idx, err := archivejournal.OpenReadOnlyStateJournalIndex(u.journalDir)
	if err != nil {
		return nil, err
	}
	u.journalIdx = idx
	return idx, nil
}

func bfChangeKey(c *rawdb.StateDomainChange) (string, error) {
	switch c.FlatDomain {
	case rawdb.StateFlatDomainAccountLatest:
		return string(rawdb.StateAccountLatestCommitmentKey(c.Owner)), nil
	case rawdb.StateFlatDomainKVLatest:
		if !kvdomains.IsRegistered(c.Domain) {
			return "", fmt.Errorf("unwind: unregistered KV domain %#04x", uint16(c.Domain))
		}
		return string(rawdb.StateKVLatestCommitmentKey(c.Owner, c.Generation, c.Domain, c.Key)), nil
	case rawdb.StateFlatDomainKVGeneration:
		return string(rawdb.StateKVGenerationCommitmentKey(c.Owner)), nil
	default:
		return "", fmt.Errorf("unwind: unknown flat domain %d", uint8(c.FlatDomain))
	}
}

func bfEarlier(a, b *rawdb.StateDomainChange) bool {
	if a.BlockNum != b.BlockNum {
		return a.BlockNum < b.BlockNum
	}
	if a.TxNum != b.TxNum {
		return a.TxNum < b.TxNum
	}
	return a.Seq < b.Seq
}

func bfApplyBefore(w ethdb.KeyValueWriter, c *rawdb.StateDomainChange) error {
	if c.PrevExists {
		switch c.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest:
			return rawdb.WriteStateAccountLatest(w, c.Owner, c.Prev)
		case rawdb.StateFlatDomainKVLatest:
			return rawdb.WriteStateKVLatest(w, c.Owner, c.Generation, c.Domain, c.Key, c.Prev)
		case rawdb.StateFlatDomainKVGeneration:
			if len(c.Prev) != 8 {
				return fmt.Errorf("unwind: bad KV generation length %d", len(c.Prev))
			}
			return rawdb.WriteStateKVGeneration(w, c.Owner, binary.BigEndian.Uint64(c.Prev))
		}
	}
	switch c.FlatDomain {
	case rawdb.StateFlatDomainAccountLatest:
		return rawdb.DeleteStateAccountLatest(w, c.Owner)
	case rawdb.StateFlatDomainKVLatest:
		return rawdb.DeleteStateKVLatest(w, c.Owner, c.Generation, c.Domain, c.Key)
	case rawdb.StateFlatDomainKVGeneration:
		return rawdb.DeleteStateKVGeneration(w, c.Owner)
	}
	return fmt.Errorf("unwind: unknown flat domain %d", uint8(c.FlatDomain))
}

func (u *bfUnwinder) unwindRange(ctx context.Context, dst ethdb.KeyValueStore, fromBlock, toBlock uint64) error {
	if fromBlock <= toBlock {
		return nil
	}
	u.coldByBlock = nil
	cur := fromBlock
	for cur > toBlock {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		hasHot := false
		if u.histDB != nil {
			var err error
			_, hasHot, err = rawdb.ReadStateTxRange(u.histDB, cur)
			if err != nil {
				return err
			}
		}
		hasJournal := false
		var jIdx *archivejournal.ReadOnlyStateJournalIndex
		if !hasHot && u.journalDir != "" {
			var jErr error
			jIdx, jErr = u.ensureJournalIndex()
			if jErr != nil {
				return fmt.Errorf("unwind: open read-only journal %q: %w", u.journalDir, jErr)
			}
			hasJournal = jIdx != nil && jIdx.HasBlock(cur)
		}
		earliest := make(map[string]*rawdb.StateDomainChange, 4096)
		var nextCur uint64
		if hasHot {
			chunkStart := toBlock + 1
			if cur > 2048 && cur-2048+1 > chunkStart {
				chunkStart = cur - 2048 + 1
			}
			actual := cur
			for b := cur; b >= chunkStart; b-- {
				tr, ok, err := rawdb.ReadStateTxRange(u.histDB, b)
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				hasChanges := false
				if err := rawdb.IterateStateDomainChanges(u.histDB, b, func(c *rawdb.StateDomainChange) (bool, error) {
					hasChanges = true
					k, err := bfChangeKey(c)
					if err != nil {
						return false, err
					}
					if prev, ok := earliest[k]; !ok || bfEarlier(c, prev) {
						earliest[k] = c
					}
					return true, nil
				}); err != nil {
					return err
				}
				if !hasChanges && tr.EndTxNum > tr.BeginTxNum {
					// Flush any higher hot rows before applying a sparse boundary
					// through the same multi-tier lookup as single-block replay.
					if b == cur {
						if _, err := u.unwindBlock(dst, b); err != nil {
							return err
						}
					}
					break
				}
				actual = b
				if b == chunkStart {
					break
				}
			}
			nextCur = actual - 1
		} else if hasJournal {
			chunkStart := toBlock + 1
			if cur > 2048 && cur-2048+1 > chunkStart {
				chunkStart = cur - 2048 + 1
			}
			actual := cur
			for b := cur; b >= chunkStart; b-- {
				if !jIdx.HasBlock(b) {
					break
				}
				actual = b
				if b == chunkStart {
					break
				}
			}
			if err := jIdx.IterateStateDomainChanges(ctx, actual, cur, func(c *rawdb.StateDomainChange) (bool, error) {
				k, err := bfChangeKey(c)
				if err != nil {
					return false, err
				}
				if prev, ok := earliest[k]; !ok || bfEarlier(c, prev) {
					earliest[k] = c
				}
				return true, nil
			}); err != nil {
				return fmt.Errorf("unwind: scan journal [%d,%d]: %w", actual, cur, err)
			}
			nextCur = actual - 1
		} else {
			if u.snapMgr == nil {
				return fmt.Errorf("unwind: block %d absent from hot history and no state-snapshots", cur)
			}
			chunkStart := toBlock + 1
			if cur > u.coldChunkBlocks && cur-u.coldChunkBlocks+1 > chunkStart {
				chunkStart = cur - u.coldChunkBlocks + 1
			}
			endTR, found, err := u.snapMgr.StateTxRangeForBlock(cur)
			if err != nil || !found {
				return fmt.Errorf("unwind: cold tx-range end %d: found=%v err=%w", cur, found, err)
			}
			startTR, found, err := u.snapMgr.StateTxRangeForBlock(chunkStart)
			if err != nil || !found {
				chunkStart = cur
				startTR = endTR
			}
			if err := u.snapMgr.IterateStateDomainChanges(startTR.BeginTxNum, endTR.EndTxNum, func(c *rawdb.StateDomainChange) (bool, error) {
				if c.BlockNum < chunkStart || c.BlockNum > cur {
					return true, nil
				}
				k, err := bfChangeKey(c)
				if err != nil {
					return false, err
				}
				if prev, ok := earliest[k]; !ok || bfEarlier(c, prev) {
					earliest[k] = c
				}
				return true, nil
			}); err != nil {
				return err
			}
			nextCur = chunkStart - 1
		}
		batch := dst.NewBatch()
		for _, c := range earliest {
			if err := bfApplyBefore(batch, c); err != nil {
				batch.Close()
				return err
			}
		}
		if err := batch.Write(); err != nil {
			batch.Close()
			return err
		}
		batch.Close()
		cur = nextCur
	}
	return nil
}

func (u *bfUnwinder) unwindBlock(dst ethdb.KeyValueStore, blockNum uint64) (dpTouched bool, err error) {
	if blockNum == 0 {
		return false, errors.New("unwind: cannot unwind genesis block 0")
	}
	var changes []*rawdb.StateDomainChange
	var needChanges bool
	if u.histDB != nil {
		if tr, hasHot, herr := rawdb.ReadStateTxRange(u.histDB, blockNum); herr != nil {
			return false, herr
		} else if hasHot {
			// The restore cut has a sparse range row even when all changes are cold.
			needChanges = tr.EndTxNum > tr.BeginTxNum
			earliest := make(map[string]*rawdb.StateDomainChange, 128)
			if err := rawdb.IterateStateDomainChanges(u.histDB, blockNum, func(c *rawdb.StateDomainChange) (bool, error) {
				k, kerr := bfChangeKey(c)
				if kerr != nil {
					return false, kerr
				}
				if prev, ok := earliest[k]; !ok || bfEarlier(c, prev) {
					earliest[k] = c
				}
				return true, nil
			}); err != nil {
				return false, err
			}
			if len(earliest) > 0 || !needChanges {
				changes = make([]*rawdb.StateDomainChange, 0, len(earliest))
			}
			for _, c := range earliest {
				changes = append(changes, c)
			}
		}
	}
	if changes == nil && u.journalDir != "" {
		jIdx, jErr := u.ensureJournalIndex()
		if jErr != nil {
			return false, fmt.Errorf("unwind: open read-only journal %q: %w", u.journalDir, jErr)
		}
		if jIdx != nil && jIdx.HasBlock(blockNum) {
			earliest := make(map[string]*rawdb.StateDomainChange, 128)
			if err := jIdx.IterateStateDomainChanges(context.Background(), blockNum, blockNum, func(c *rawdb.StateDomainChange) (bool, error) {
				k, kerr := bfChangeKey(c)
				if kerr != nil {
					return false, kerr
				}
				if prev, ok := earliest[k]; !ok || bfEarlier(c, prev) {
					earliest[k] = c
				}
				return true, nil
			}); err != nil {
				return false, err
			}
			if len(earliest) > 0 || !needChanges {
				changes = make([]*rawdb.StateDomainChange, 0, len(earliest))
			}
			for _, c := range earliest {
				changes = append(changes, c)
			}
		}
	}
	if changes == nil {
		if u.snapMgr == nil {
			return false, fmt.Errorf("unwind: block %d missing changesets in hot history, journal and state-snapshots", blockNum)
		}
		if u.coldByBlock == nil || blockNum < u.coldFrom || blockNum > u.coldTo {
			start := uint64(1)
			if u.coldChunkBlocks > 0 && blockNum >= u.coldChunkBlocks {
				start = blockNum - u.coldChunkBlocks + 1
			}
			endTR, found, err := u.snapMgr.StateTxRangeForBlock(blockNum)
			if err != nil {
				return false, fmt.Errorf("unwind: cold tx-range %d: %w", blockNum, err)
			}
			if !found {
				return false, fmt.Errorf("unwind: missing cold tx-range and changesets for block %d", blockNum)
			}
			needChanges = needChanges || endTR.EndTxNum > endTR.BeginTxNum
			startTR, found, err := u.snapMgr.StateTxRangeForBlock(start)
			if err != nil || !found {
				start = blockNum
				startTR = endTR
			}
			byBlock := make(map[uint64]map[string]*rawdb.StateDomainChange)
			if err := u.snapMgr.IterateStateDomainChanges(startTR.BeginTxNum, endTR.EndTxNum, func(c *rawdb.StateDomainChange) (bool, error) {
				if c.BlockNum < start || c.BlockNum > blockNum {
					return true, nil
				}
				k, kerr := bfChangeKey(c)
				if kerr != nil {
					return false, kerr
				}
				m := byBlock[c.BlockNum]
				if m == nil {
					m = make(map[string]*rawdb.StateDomainChange, 64)
					byBlock[c.BlockNum] = m
				}
				if prev, ok := m[k]; !ok || bfEarlier(c, prev) {
					m[k] = c
				}
				return true, nil
			}); err != nil {
				return false, err
			}
			u.coldByBlock = make(map[uint64][]*rawdb.StateDomainChange, len(byBlock))
			for b, m := range byBlock {
				list := make([]*rawdb.StateDomainChange, 0, len(m))
				for _, c := range m {
					list = append(list, c)
				}
				u.coldByBlock[b] = list
			}
			u.coldFrom = start
			u.coldTo = blockNum
		}
		changes = u.coldByBlock[blockNum]
		delete(u.coldByBlock, blockNum)
	}
	if len(changes) == 0 {
		if needChanges {
			return false, fmt.Errorf("unwind: missing changesets for non-empty block %d across hot history, journal and cold snapshots", blockNum)
		}
		return false, nil
	}
	batch := dst.NewBatch()
	defer batch.Close()
	for _, c := range changes {
		if c.FlatDomain == rawdb.StateFlatDomainKVLatest && (c.Domain == kvdomains.SystemDynamicProperty || c.Domain == kvdomains.SystemWitnessSchedule || c.Domain == kvdomains.SystemForkVote) {
			dpTouched = true
		}
		if err := bfApplyBefore(batch, c); err != nil {
			return false, err
		}
	}
	return dpTouched, batch.Write()
}

// ── CallTraces Backfill Engine ───────────────────────────────────────────────

type callTraceBackfillConfig struct {
	HotDB                   ethdb.KeyValueStore
	HistDB                  ethdb.KeyValueStore
	JournalDir              string
	ChainDB                 *rawdb.ChainDB
	SnapMgr                 *statesnapshots.Manager
	HeadBlock               uint64
	FromBlock               uint64
	ToBlock                 uint64
	SegmentBlocks           uint64
	Workers                 int
	ColdChunkBlocks         uint64
	Compact                 bool
	GenesisHash             tcommon.Hash
	GenesisTimestamp        int64
	EnergyLimitForkBlockNum int64
	OutputDir               string
	ProgressOut             io.Writer
}

func resolveBackfillBeginTxNum(histDB ethdb.KeyValueReader, journalIdx *archivejournal.ReadOnlyStateJournalIndex, snapMgr *statesnapshots.Manager, blk uint64) uint64 {
	if histDB != nil {
		if tr, ok, err := rawdb.ReadStateTxRange(histDB, blk); err == nil && ok {
			return tr.BeginTxNum
		}
	}
	if journalIdx != nil {
		if tr, ok, err := journalIdx.ReadStateTxRange(blk); err == nil && ok && tr != nil {
			return tr.BeginTxNum
		}
	}
	if snapMgr != nil {
		if tr, ok, err := snapMgr.StateTxRangeForBlock(blk); err == nil && ok && tr != nil {
			return tr.BeginTxNum
		}
	}
	return blk << 20
}

func blockHasVMOrMarketTx(block *types.Block) bool {
	for _, tx := range block.Transactions() {
		switch tx.ContractType() {
		case corepb.Transaction_Contract_CreateSmartContract,
			corepb.Transaction_Contract_TriggerSmartContract,
			corepb.Transaction_Contract_MarketSellAssetContract:
			return true
		}
	}
	return false
}

func collectNonVMBlockRecord(block *types.Block) *rawdb.CallTraceBlockRecord {
	txs := block.Transactions()
	var bc calltrace.BlockCollector
	bc.Reset(block.Number(), len(txs))
	var tc calltrace.TxCollector
	for i, tx := range txs {
		tc.Reset()
		txSuccess := true
		if ret := tx.Proto().GetRet(); len(ret) > 0 {
			cr := ret[0].GetContractRet()
			txSuccess = cr == corepb.Transaction_Result_DEFAULT || cr == corepb.Transaction_Result_SUCCESS
		}
		tc.RecordNativeContract(tx, nil, txSuccess)
		bc.FlushTx(uint32(i), txSuccess, &tc)
	}
	return bc.BuildRecord()
}

// runCallTraceBackfill executes parallel sharded CallTraces backfill across
// [cfg.FromBlock, cfg.ToBlock], writing 65,536-block-aligned .cti segments (with
// checkpoint resume), optional power-of-2 compaction merges, and a GTCTRT01 .ctr
// routing shard into cfg.OutputDir.
func runCallTraceBackfill(ctx context.Context, cfg callTraceBackfillConfig) (*callTraceBackfillProgress, error) {
	if cfg.ToBlock < cfg.FromBlock || cfg.FromBlock == 0 {
		return nil, fmt.Errorf("backfill: invalid range [%d,%d]", cfg.FromBlock, cfg.ToBlock)
	}
	if cfg.SegmentBlocks == 0 {
		cfg.SegmentBlocks = core.CallTraceColdStepBlocks
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.ColdChunkBlocks == 0 {
		cfg.ColdChunkBlocks = 512
	}
	if err := os.MkdirAll(cfg.OutputDir, 0o755); err != nil {
		return nil, err
	}

	prog, err := loadBackfillProgress(cfg.OutputDir)
	if err != nil {
		return nil, err
	}
	if prog.SegmentBlocks != 0 && prog.SegmentBlocks != cfg.SegmentBlocks {
		prog.Completed = nil
		prog.Compacted = nil
		prog.Routing = nil
		prog.FromBlock = 0
		prog.ToBlock = 0
	}
	// Clear derived compacted/routing pointers whenever the requested bounds no
	// longer match existing compacted segments so a narrower or shifted rerun
	// never causes import-call-traces to publish stale wider artifacts.
	if len(prog.Compacted) > 0 {
		compFrom := prog.Compacted[0].FromTxNum
		compTo := prog.Compacted[len(prog.Compacted)-1].ToTxNum
		if compFrom != cfg.FromBlock || compTo != cfg.ToBlock {
			prog.Compacted = nil
			prog.Routing = nil
		}
	}
	if prog.FromBlock == 0 || cfg.FromBlock < prog.FromBlock {
		prog.FromBlock = cfg.FromBlock
	}
	if cfg.ToBlock > prog.ToBlock {
		prog.ToBlock = cfg.ToBlock
	}
	prog.SegmentBlocks = cfg.SegmentBlocks

	// Build list of base segments covering [FromBlock, ToBlock] aligned to SegmentBlocks.
	type segJob struct {
		from uint64
		to   uint64
	}
	var validCompacted []statesnapshots.SegmentRef
	for _, cref := range prog.Compacted {
		if err := statesnapshots.CheckCallTraceSegment(cfg.OutputDir, cref); err == nil {
			validCompacted = append(validCompacted, cref)
		}
	}
	isCoveredByCompacted := func(j segJob) bool {
		for _, cref := range validCompacted {
			if cref.FromTxNum <= j.from && cref.ToTxNum >= j.to {
				return true
			}
		}
		return false
	}

	completedByRange := make(map[segJob]statesnapshots.SegmentRef, len(prog.Completed))
	retiredCompletedByRange := make(map[segJob]statesnapshots.SegmentRef, len(prog.Completed))
	for _, ref := range prog.Completed {
		job := segJob{from: ref.FromTxNum, to: ref.ToTxNum}
		// Verify completed segment still exists and is intact on resume, or was
		// already compacted into a verified validCompacted segment.
		if err := statesnapshots.CheckCallTraceSegment(cfg.OutputDir, ref); err == nil {
			completedByRange[job] = ref
		} else if isCoveredByCompacted(job) {
			retiredCompletedByRange[job] = ref
		}
	}

	var allJobs []segJob
	for cur := cfg.FromBlock; cur <= cfg.ToBlock; {
		end := ((cur/cfg.SegmentBlocks)+1)*cfg.SegmentBlocks - 1
		if end > cfg.ToBlock {
			end = cfg.ToBlock
		}
		allJobs = append(allJobs, segJob{from: cur, to: end})
		cur = end + 1
	}

	var pending []segJob
	for _, j := range allJobs {
		if _, done := completedByRange[j]; !done && !isCoveredByCompacted(j) {
			pending = append(pending, j)
		}
	}

	if len(pending) > 0 {
		var sharedJournalIdx *archivejournal.ReadOnlyStateJournalIndex
		if cfg.JournalDir != "" {
			var jErr error
			sharedJournalIdx, jErr = archivejournal.OpenReadOnlyStateJournalIndex(cfg.JournalDir)
			if jErr != nil {
				return nil, fmt.Errorf("open read-only state journal %q: %w", cfg.JournalDir, jErr)
			}
		}
		// Partition pending segments across W workers (each worker owns a
		// contiguous shard of segments, pre-unwinding once from HeadBlock to its
		// shard's top block and walking downward so unwind work is amortized!).
		workers := min(cfg.Workers, len(pending))
		shards := make([][]segJob, workers)
		perWorker := (len(pending) + workers - 1) / workers
		for w := 0; w < workers; w++ {
			lo := w * perWorker
			if lo >= len(pending) {
				break
			}
			hi := min(lo+perWorker, len(pending))
			shards[w] = pending[lo:hi]
		}

		var (
			mu                     sync.Mutex
			blocksDone             atomic.Uint64
			firstErr               error
			wg                     sync.WaitGroup
			shardCtx, cancelShards = context.WithCancel(ctx)
		)
		defer cancelShards()

		totalBlocks := uint64(0)
		for _, j := range pending {
			totalBlocks += j.to - j.from + 1
		}
		started := time.Now()

		for w := range shards {
			shard := shards[w]
			if len(shard) == 0 {
				continue
			}
			wg.Add(1)
			go func(workerID int, jobs []segJob) {
				defer wg.Done()
				ov := &bfOverlayKV{base: cfg.HotDB, delta: memorydb.New()}
				ovDB := &bfOverlayDatabase{Database: ethrawdb.NewDatabase(ov), ov: ov}
				stateDBFactory := state.NewDatabase(ovDB)
				defer stateDBFactory.Close()

				unwinder := &bfUnwinder{
					histDB:          cfg.HistDB,
					journalDir:      cfg.JournalDir,
					journalIdx:      sharedJournalIdx,
					snapMgr:         cfg.SnapMgr,
					coldChunkBlocks: cfg.ColdChunkBlocks,
				}

				// Shard runs segments top-down so state unwind is strictly monotonic!
				shardTop := jobs[len(jobs)-1].to
				if cfg.HeadBlock > shardTop {
					if err := unwinder.unwindRange(shardCtx, ov, cfg.HeadBlock, shardTop); err != nil {
						mu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("worker %d pre-unwind to %d: %w", workerID, shardTop, err)
						}
						mu.Unlock()
						cancelShards()
						return
					}
				}

				curStateBlock := shardTop
				forkCache := forks.NewVersionPassCache()
				var blockCollector calltrace.BlockCollector

				for ji := len(jobs) - 1; ji >= 0; ji-- {
					job := jobs[ji]
					if shardCtx.Err() != nil {
						return
					}
					if curStateBlock > job.to {
						if err := unwinder.unwindRange(shardCtx, ov, curStateBlock, job.to); err != nil {
							mu.Lock()
							if firstErr == nil {
								firstErr = fmt.Errorf("worker %d gap unwind %d->%d: %w", workerID, curStateBlock, job.to, err)
							}
							mu.Unlock()
							cancelShards()
							return
						}
						curStateBlock = job.to
						forkCache = forks.NewVersionPassCache()
					}

					segLen := job.to - job.from + 1
					records := make([]*rawdb.CallTraceBlockRecord, int(segLen))
					beginTxNums := make([]uint64, int(segLen))
					var terminalHash tcommon.Hash

					for blkNum := job.to; blkNum >= job.from; blkNum-- {
						if shardCtx.Err() != nil {
							return
						}
						dpTouched, err := unwinder.unwindBlock(ov, blkNum)
						if err != nil {
							mu.Lock()
							if firstErr == nil {
								firstErr = fmt.Errorf("worker %d unwind block %d: %w", workerID, blkNum, err)
							}
							mu.Unlock()
							cancelShards()
							return
						}
						curStateBlock = blkNum - 1
						if dpTouched {
							forkCache = forks.NewVersionPassCache()
						}

						blk, ok, err := rawdb.ReadBlockStrict(cfg.ChainDB, blkNum)
						if err != nil || !ok || blk == nil {
							mu.Lock()
							if firstErr == nil {
								firstErr = fmt.Errorf("worker %d read block %d: ok=%v err=%w", workerID, blkNum, ok, err)
							}
							mu.Unlock()
							cancelShards()
							return
						}
						if blkNum == job.to {
							terminalHash = blk.Hash()
						}
						slot := int(blkNum - job.from)
						beginTxNums[slot] = resolveBackfillBeginTxNum(cfg.HistDB, sharedJournalIdx, cfg.SnapMgr, blkNum)

						if !blockHasVMOrMarketTx(blk) {
							// Ultra-fast pure body parse (>20,000 blk/s on pre-TVM & transfer-only blocks).
							records[slot] = collectNonVMBlockRecord(blk)
						} else {
							parentBlk, pok, perr := rawdb.ReadBlockStrict(cfg.ChainDB, blkNum-1)
							if perr != nil || !pok || parentBlk == nil {
								mu.Lock()
								if firstErr == nil {
									firstErr = fmt.Errorf("worker %d read parent block %d: ok=%v err=%w", workerID, blkNum-1, pok, perr)
								}
								mu.Unlock()
								cancelShards()
								return
							}
							var parentRoot tcommon.Hash
							if r, rok, _ := rawdb.ReadBlockStateRootStrict(cfg.ChainDB, blk.ParentHash()); rok {
								parentRoot = r
							}
							sdb, serr := state.New(parentRoot, stateDBFactory)
							if serr != nil {
								mu.Lock()
								if firstErr == nil {
									firstErr = fmt.Errorf("worker %d open state %d: %w", workerID, blkNum, serr)
								}
								mu.Unlock()
								cancelShards()
								return
							}
							sdb.SetAccountKVIndexStore(ov)
							sdb.SetStateCodeReader(ov)
							if cfg.SnapMgr != nil {
								sdb.SetCodeColdHistory(cfg.SnapMgr, ^uint64(0))
							}
							dp, derr := state.LoadTVMExecutionDynamicPropertiesStrict(nil, sdb)
							if derr != nil {
								mu.Lock()
								if firstErr == nil {
									firstErr = fmt.Errorf("worker %d load dp %d: %w", workerID, blkNum, derr)
								}
								mu.Unlock()
								cancelShards()
								return
							}
							dp.SetLatestBlockHeaderNumber(int64(parentBlk.Number()))
							dp.SetLatestBlockHeaderTimestamp(parentBlk.Timestamp())
							dp.SetLatestBlockHeaderHash(parentBlk.Hash())
							activeWitnesses := sdb.ReadActiveWitnesses()

							execBuf := blockbuffer.New(ov)
							execBuf.SetBaseReadCacheSize(0)
							execBuf.BeginBlock(blk.Hash(), blkNum)
							vmKV := bfVMKVStore{Buffer: execBuf, chainDB: cfg.ChainDB}

							rec, perr := core.ProcessBlockWithCallTraces(
								shardCtx, sdb, dp, blk, vmKV, activeWitnesses,
								cfg.GenesisTimestamp, cfg.EnergyLimitForkBlockNum,
								forkCache, &blockCollector, cfg.GenesisHash,
							)
							if perr != nil {
								mu.Lock()
								if firstErr == nil {
									firstErr = fmt.Errorf("worker %d execute block %d: %w", workerID, blkNum, perr)
								}
								mu.Unlock()
								cancelShards()
								return
							}
							records[slot] = rec
						}

						done := blocksDone.Add(1)
						if cfg.ProgressOut != nil && (done%10000 == 0 || done == totalBlocks) {
							el := time.Since(started).Seconds()
							fmt.Fprintf(cfg.ProgressOut, "backfill-call-traces: %d/%d blocks (%.1f blk/s)\n",
								done, totalBlocks, float64(done)/max(el, 1e-9))
						}
						if blkNum == job.from {
							break
						}
					}

					ref, err := statesnapshots.BuildCallTraceSegmentFromRecords(
						cfg.OutputDir, job.from, job.to, terminalHash, records, beginTxNums,
					)
					if err != nil {
						mu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("worker %d write .cti [%d,%d]: %w", workerID, job.from, job.to, err)
						}
						mu.Unlock()
						cancelShards()
						return
					}

					mu.Lock()
					completedByRange[job] = ref
					prog.Completed = make([]statesnapshots.SegmentRef, 0, len(completedByRange))
					for _, r := range completedByRange {
						prog.Completed = append(prog.Completed, r)
					}
					sort.Slice(prog.Completed, func(a, b int) bool {
						return prog.Completed[a].FromTxNum < prog.Completed[b].FromTxNum
					})
					_ = saveBackfillProgress(cfg.OutputDir, prog)
					mu.Unlock()
				}
			}(w, shard)
		}
		wg.Wait()
		if firstErr != nil {
			return prog, firstErr
		}
		if err := ctx.Err(); err != nil {
			return prog, err
		}
	}

	// Collect logical completed base segments and actual on-disk segments in ascending order.
	logicalCompleted := make([]statesnapshots.SegmentRef, 0, len(allJobs))
	diskSegs := make([]statesnapshots.SegmentRef, 0, len(allJobs)+len(validCompacted))
	usedCompacted := make(map[string]struct{}, len(validCompacted))
	usedLogicalCompacted := make(map[string]struct{}, len(validCompacted))
	for _, j := range allJobs {
		if ref, ok := completedByRange[j]; ok {
			logicalCompleted = append(logicalCompleted, ref)
			diskSegs = append(diskSegs, ref)
			continue
		}
		foundComp := false
		for _, cref := range validCompacted {
			if cref.FromTxNum <= j.from && cref.ToTxNum >= j.to {
				foundComp = true
				if rref, ok := retiredCompletedByRange[j]; ok {
					logicalCompleted = append(logicalCompleted, rref)
				} else if _, seen := usedLogicalCompacted[cref.Path]; !seen {
					usedLogicalCompacted[cref.Path] = struct{}{}
					logicalCompleted = append(logicalCompleted, cref)
				}
				if _, seen := usedCompacted[cref.Path]; !seen {
					usedCompacted[cref.Path] = struct{}{}
					diskSegs = append(diskSegs, cref)
				}
				break
			}
		}
		if !foundComp {
			return prog, fmt.Errorf("backfill: missing completed segment [%d,%d]", j.from, j.to)
		}
	}
	prog.Completed = logicalCompleted

	// Optional power-of-2 compaction (up to 16x base step) + GTCTRT01 routing shard.
	activeSegs := diskSegs
	var retiredBase []statesnapshots.SegmentRef
	compactedChanged := false
	if cfg.Compact {
		if len(diskSegs) > 1 {
			const maxMergeBatch = 16
			var merged []statesnapshots.SegmentRef
			for i := 0; i < len(diskSegs); {
				end := min(i+maxMergeBatch, len(diskSegs))
				if end-i == 1 {
					merged = append(merged, diskSegs[i])
				} else {
					mref, err := statesnapshots.MergeCallTraceSegments(ctx, cfg.OutputDir, diskSegs[i:end])
					if err != nil {
						return prog, fmt.Errorf("backfill compact [%d..%d]: %w", diskSegs[i].FromTxNum, diskSegs[end-1].ToTxNum, err)
					}
					compactedChanged = true
					merged = append(merged, mref)
					for _, src := range diskSegs[i:end] {
						if src.Path != mref.Path {
							retiredBase = append(retiredBase, src)
						}
					}
				}
				i = end
			}
			prog.Compacted = merged
			activeSegs = merged
		} else if len(diskSegs) == 1 && len(validCompacted) > 0 {
			prog.Compacted = diskSegs
		}
	}

	needRouting := len(pending) > 0 || compactedChanged || len(prog.Routing) == 0
	if !needRouting {
		for _, rref := range prog.Routing {
			if err := statesnapshots.CheckCallTraceRouting(cfg.OutputDir, rref); err != nil {
				needRouting = true
				break
			}
		}
	}
	if needRouting && len(activeSegs) > 0 && len(activeSegs) <= 2048 {
		rref, err := statesnapshots.BuildCallTraceRoutingShard(ctx, cfg.OutputDir, activeSegs)
		if err != nil {
			return prog, fmt.Errorf("backfill build GTCTRT01 routing: %w", err)
		}
		prog.Routing = []statesnapshots.SegmentRef{rref}
	}
	if err := saveBackfillProgress(cfg.OutputDir, prog); err != nil {
		return prog, err
	}
	for _, oldRef := range retiredBase {
		_ = os.Remove(filepath.Join(cfg.OutputDir, filepath.FromSlash(oldRef.Path)))
	}
	return prog, nil
}

// ── Atomic import into live state-snapshots/manifest.json ────────────────────

func copyOrLinkFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	if _, err := os.Stat(dst); err == nil {
		return nil // Content-addressed immutable file already present.
	}
	if err := os.Link(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".import.tmp"
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, dst)
}

func importCanonicalHash(db *rawdb.ChainDB, n uint64) (tcommon.Hash, error) {
	if db != nil {
		h, ok, err := readCanonicalJavaBlockHashByNumberStrict(db, n)
		if err != nil {
			return tcommon.Hash{}, err
		}
		if !ok {
			h, ok = rawdb.ReadBlockHash(db, n)
		}
		if ok && h != (tcommon.Hash{}) {
			return h, nil
		}
	}
	return tcommon.Hash{}, fmt.Errorf("import: canonical block %d not found in chainDB", n)
}

func verifyImportSegment(dir string, ref statesnapshots.SegmentRef, db *rawdb.ChainDB) error {
	if err := statesnapshots.CheckCallTraceSegment(dir, ref); err != nil {
		return fmt.Errorf("import: verify %s: %w", ref.Path, err)
	}
	hash, err := importCanonicalHash(db, ref.ToTxNum)
	if err != nil {
		return err
	}
	if ref.SourceBlockHash != "" && hash.Hex() != ref.SourceBlockHash {
		return fmt.Errorf("import: terminal block %d hash mismatch (segment %s != canonical %s)", ref.ToTxNum, ref.SourceBlockHash, hash.Hex())
	}
	return nil
}

func runCallTraceImport(
	inputDir, snapshotDir string,
	db ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	pruneHot bool,
) (int, int, error) {
	prog, err := loadBackfillProgress(inputDir)
	if err != nil {
		return 0, 0, fmt.Errorf("import: load backfill progress: %w", err)
	}
	indexRefs := prog.Compacted
	if len(indexRefs) == 0 {
		indexRefs = prog.Completed
	}
	if len(indexRefs) == 0 {
		return 0, 0, errors.New("import: no .cti segments found in input directory")
	}
	sort.Slice(indexRefs, func(i, j int) bool { return indexRefs[i].FromTxNum < indexRefs[j].FromTxNum })

	// 1. Strict pre-publish integrity, contiguity, and canonical block-hash verification.
	for i, ref := range indexRefs {
		if i > 0 && ref.FromTxNum != indexRefs[i-1].ToTxNum+1 {
			return 0, 0, fmt.Errorf("import: non-contiguous .cti gap between %d and %d", indexRefs[i-1].ToTxNum, ref.FromTxNum)
		}
		if err := verifyImportSegment(inputDir, ref, chainDB); err != nil {
			return 0, 0, err
		}
	}
	for _, rref := range prog.Routing {
		if err := statesnapshots.CheckCallTraceRouting(inputDir, rref); err != nil {
			return 0, 0, fmt.Errorf("import: verify routing %s: %w", rref.Path, err)
		}
	}

	// 2. Stage immutable .cti/.ctr files into snapshotDir/traces/.
	for _, ref := range indexRefs {
		src := filepath.Join(inputDir, filepath.FromSlash(ref.Path))
		dst := filepath.Join(snapshotDir, filepath.FromSlash(ref.Path))
		if err := copyOrLinkFile(src, dst); err != nil {
			return 0, 0, fmt.Errorf("import stage %s: %w", ref.Path, err)
		}
	}
	for _, rref := range prog.Routing {
		src := filepath.Join(inputDir, filepath.FromSlash(rref.Path))
		dst := filepath.Join(snapshotDir, filepath.FromSlash(rref.Path))
		if err := copyOrLinkFile(src, dst); err != nil {
			return 0, 0, fmt.Errorf("import stage routing %s: %w", rref.Path, err)
		}
	}

	// A windowed restore intentionally has no mutable manifest. Create
	// the empty base only after the incoming files have been authenticated.
	if _, err := os.Stat(filepath.Join(snapshotDir, statesnapshots.ManifestFile)); os.IsNotExist(err) {
		if err := statesnapshots.PublishManifest(snapshotDir, statesnapshots.NewManifest(0, 0, nil)); err != nil {
			return 0, 0, err
		}
	} else if err != nil {
		return 0, 0, err
	}
	// 3. Atomically publish into manifest.json.
	publishedManifest, err := statesnapshots.PublishCallTraceSegments(snapshotDir, indexRefs, prog.Routing)
	if err != nil {
		return 0, 0, fmt.Errorf("import publish manifest: %w", err)
	}

	// Only a verified prefix authorizes journal reclamation. Recheck earlier
	// imports too, including any suffix that became contiguous with this shard.
	count := len(indexRefs)
	if db == nil {
		return count, 0, nil
	}
	segs := publishedManifest.CallTraceIndexSegments()
	if len(segs) == 0 || segs[0].FromTxNum > 1 {
		return count, 0, nil
	}
	contigFrom, contigTo := segs[0].FromTxNum, segs[0].ToTxNum
	for _, ref := range segs {
		if ref.FromTxNum > contigTo+1 {
			break
		}
		if err := verifyImportSegment(snapshotDir, ref, chainDB); err != nil {
			return count, 0, err
		}
		contigTo = max(contigTo, ref.ToTxNum)
	}
	if err := statesnapshots.EnsureManifestDirSyncedForce(snapshotDir); err != nil {
		return count, 0, err
	}
	hash, err := importCanonicalHash(chainDB, contigTo)
	if err != nil {
		return count, 0, err
	}
	syncDB := resolveKeyValueSyncer(db)
	if err := writeMonotonicVerifiedStageSync(db, syncDB, rawdb.StageSnapshotCallTraceBuild, contigTo, hash); err != nil {
		return count, 0, err
	}
	endEpoch := rawdb.StateChangePostingExpiredEndEpoch(contigTo)
	if !pruneHot || endEpoch == 0 {
		return count, 0, nil
	}
	through := endEpoch*rawdb.CallTracePostingEpochBlocks - 1
	hash, err = importCanonicalHash(chainDB, through)
	if err != nil {
		return count, 0, err
	}
	dropped, err := rawdb.PruneHotCallTraceEpochsFrom(db, contigFrom, contigTo)
	if err != nil {
		return count, 0, fmt.Errorf("import prune hot epochs: %w", err)
	}
	if dropped > 0 {
		err = writeMonotonicVerifiedStageSync(db, syncDB, rawdb.StageCallTraceHotPrune, through, hash)
	}
	return count, dropped, err
}

// ── CLI entry points wired under `gtron snapshot` ────────────────────────────

func snapshotBackfillCallTracesCmd(c *cli.Context) error {
	cfg := makeConfig(c)
	genesis, err := dbReplayGenesis(c)
	if err != nil {
		return err
	}
	outDir := c.String(backfillOutputFlag.Name)
	if outDir == "" {
		return errors.New("--output staging directory is required")
	}
	base := filepath.Join(cfg.DataDir, "gtron")
	chaindataDir := filepath.Join(base, "chaindata")
	if err := ensureGreenfieldNoLegacyHistoryDir(chaindataDir); err != nil {
		return err
	}
	ancientDir := filepath.Join(base, "ancient")
	snapDir := snapshotDir(c, cfg.DataDir)

	hotDB, err := rawdb.NewPebbleDBReadOnly(chaindataDir, 512, 512)
	if err != nil {
		return fmt.Errorf("open chaindata read-only: %w", err)
	}
	defer hotDB.Close()
	if err := ensureGreenfieldChaindataMetadata(hotDB); err != nil {
		return err
	}

	var histDB ethdb.KeyValueStore = hotDB

	var ancientReader rawdb.AncientReader = rawdb.NoopAncient{}
	var fz *rawdbfreezer.Freezer
	if _, err := os.Stat(ancientDir); err == nil {
		fz, err = rawdbfreezer.NewFreezer(ancientDir, "", true, rawdbfreezer.FreezerTableSize, chainfreezer.FreezerTableSet())
		if err != nil {
			return fmt.Errorf("open ancient read-only: %w", err)
		}
		defer fz.Close()
		ancientReader = rawdb.NewFreezerReader(fz)
	}
	var snapMgr *statesnapshots.Manager
	if _, err := os.Stat(filepath.Join(snapDir, statesnapshots.ManifestFile)); err == nil {
		snapMgr, err = statesnapshots.OpenManager(snapDir)
		if err != nil {
			return fmt.Errorf("open state-snapshots: %w", err)
		}
		defer snapMgr.Close()
		if fz != nil {
			ancientReader = rawdb.NewFallbackAncientReader(rawdb.NewFreezerReader(fz), snapMgr)
		} else {
			ancientReader = snapMgr
		}
	}

	chainDB := rawdb.NewChainDB(hotDB, ancientReader)
	if snapMgr != nil {
		chainDB.SetChainIndexReader(snapMgr)
	}
	genesisHash := genesis.Config.GenesisHash
	if genesisHash == (tcommon.Hash{}) {
		genesisHash, err = importCanonicalHash(chainDB, 0)
		if err != nil {
			return fmt.Errorf("backfill genesis: %w", err)
		}
	}
	headHash := rawdb.ReadHeadBlockHash(hotDB)
	headPtr := rawdb.ReadBlockNumber(chainDB, headHash)
	if headPtr == nil {
		return errors.New("unable to determine HEAD block number from chaindata")
	}
	headBlock := *headPtr

	fromBlock := c.Uint64(snapshotFromBlockFlag.Name)
	if fromBlock == 0 {
		fromBlock = 1
	}
	toBlock := c.Uint64(snapshotToBlockFlag.Name)
	if toBlock == 0 || toBlock > headBlock {
		toBlock = headBlock
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	prog, err := runCallTraceBackfill(ctx, callTraceBackfillConfig{
		HotDB:                   hotDB,
		HistDB:                  histDB,
		JournalDir:              filepath.Join(base, "journal"),
		ChainDB:                 chainDB,
		SnapMgr:                 snapMgr,
		HeadBlock:               headBlock,
		FromBlock:               fromBlock,
		ToBlock:                 toBlock,
		SegmentBlocks:           c.Uint64(backfillSegmentBlocksFlag.Name),
		Workers:                 c.Int(backfillWorkersFlag.Name),
		ColdChunkBlocks:         c.Uint64(backfillColdChunkFlag.Name),
		Compact:                 c.Bool(backfillCompactFlag.Name),
		GenesisHash:             genesisHash,
		GenesisTimestamp:        genesis.Timestamp,
		EnergyLimitForkBlockNum: genesis.Config.EnergyLimitForkBlockNum(),
		OutputDir:               outDir,
		ProgressOut:             os.Stderr,
	})
	if err != nil {
		return err
	}
	fmt.Printf("CallTraces backfill complete: range=[%d,%d] baseSegments=%d compacted=%d routing=%d output=%s\n",
		prog.FromBlock, prog.ToBlock, len(prog.Completed), len(prog.Compacted), len(prog.Routing), outDir)
	return nil
}

func snapshotImportCallTracesCmd(c *cli.Context) (retErr error) {
	cfg := makeConfig(c)
	inDir := c.String(backfillInputFlag.Name)
	if inDir == "" {
		return errors.New("--input directory from backfill-call-traces is required")
	}
	snapDir := snapshotDir(c, cfg.DataDir)
	snapLock, err := acquireRuntimeSnapshotWriterLock(snapDir)
	if err != nil {
		return err
	}
	defer func() { _ = snapLock.Close() }()

	base := filepath.Join(cfg.DataDir, "gtron")
	chaindataDir := filepath.Join(base, "chaindata")
	if err := ensureGreenfieldNoLegacyHistoryDir(chaindataDir); err != nil {
		return err
	}
	ancientDir := filepath.Join(base, "ancient")

	hotDB, err := rawdb.NewPebbleDB(chaindataDir, 256, 256)
	if err != nil {
		return fmt.Errorf("open chaindata: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, hotDB.Close()) }()
	if err := ensureGreenfieldChaindataMetadata(hotDB); err != nil {
		return err
	}
	var fullDB ethdb.KeyValueStore = hotDB
	var ancientReader rawdb.AncientReader = rawdb.NoopAncient{}
	if _, err := os.Stat(ancientDir); err == nil {
		fz, err := rawdbfreezer.NewFreezer(ancientDir, "", true, rawdbfreezer.FreezerTableSize, chainfreezer.FreezerTableSet())
		if err != nil {
			return fmt.Errorf("open ancient: %w", err)
		}
		defer fz.Close()
		ancientReader = rawdb.NewFreezerReader(fz)
	}
	snapMgr, err := statesnapshots.OpenManager(snapDir)
	if err != nil {
		return fmt.Errorf("open state-snapshots: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, snapMgr.Close()) }()
	chainDB := rawdb.NewChainDB(fullDB, rawdb.NewFallbackAncientReader(ancientReader, snapMgr))
	chainDB.SetChainIndexReader(snapMgr)

	imported, prunedEpochs, err := runCallTraceImport(inDir, snapDir, fullDB, chainDB, c.Bool(backfillPruneHotFlag.Name))
	if err != nil {
		return err
	}
	fmt.Printf("Imported %d CallTraces .cti segments into %s (pruned %d overlapping hot epochs)\n",
		imported, snapDir, prunedEpochs)
	return nil
}
