package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/vm"
)

// scanHit is one JSONL record emitted whenever a watched precompiled contract
// is invoked during backward-unwind block execution.
type scanHit struct {
	BlockNum          uint64 `json:"block_num"`
	BlockTime         string `json:"block_time"`
	TxIndex           int    `json:"tx_index"`
	TxHash            string `json:"tx_hash"`
	TxType            string `json:"tx_type"`
	TxContractRet     string `json:"tx_contract_ret"`
	Op                string `json:"op"`
	Caller            string `json:"caller"`
	CallerBase58      string `json:"caller_base58"`
	Target            string `json:"target"`
	TargetDisc        string `json:"target_discriminant"`
	InputLen          int    `json:"input_len"`
	EnergyLimit       uint64 `json:"energy_limit"`
	EnergyUsed        uint64 `json:"energy_used"`
	PrecompileSuccess bool   `json:"precompile_success"`
	PrecompileErr     string `json:"precompile_err,omitempty"`
}

// scanSummary summarizes a completed offline precompile scan.
type scanSummary struct {
	StartedAt        string            `json:"started_at"`
	CompletedAt      string            `json:"completed_at"`
	ElapsedSeconds   float64           `json:"elapsed_seconds"`
	DataDir          string            `json:"datadir"`
	Network          string            `json:"network"`
	HeadBlock        uint64            `json:"head_block"`
	FromBlock        uint64            `json:"from_block"`
	ToBlock          uint64            `json:"to_block"`
	Targets          string            `json:"targets"`
	BlocksScanned    uint64            `json:"blocks_scanned"`
	VMBlocksExecuted uint64            `json:"vm_blocks_executed"`
	VMTxsExecuted    uint64            `json:"vm_txs_executed"`
	HotUnwindBlocks  uint64            `json:"hot_unwind_blocks"`
	ColdUnwindBlocks uint64            `json:"cold_unwind_blocks"`
	ExecErrors       uint64            `json:"exec_errors"`
	TotalHits        uint64            `json:"total_hits"`
	UniqueHitBlocks  int               `json:"unique_hit_blocks"`
	HitsByTarget     map[string]uint64 `json:"hits_by_target"`
	BlocksPerSecond  float64           `json:"blocks_per_second"`
	Interrupted      bool              `json:"interrupted,omitempty"`
	LastBlockScanned uint64            `json:"last_block_scanned,omitempty"`
}

// scanVMKVStore bridges a disposable execution blockbuffer with read-only
// ChainDB block-hash lookups (matching core.BlockChain.vmKV).
type scanVMKVStore struct {
	*blockbuffer.Buffer
	chainDB *rawdb.ChainDB
}

func (s scanVMKVStore) BlockHashByNumber(number uint64) (tcommon.Hash, bool) {
	if hash, ok := rawdb.ReadBlockHashKV(s.Buffer, number); ok {
		return hash, true
	}
	return rawdb.ReadBlockHash(s.chainDB, number)
}

func (s scanVMKVStore) BlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	if hash, found, err := s.Buffer.BlockHashByNumberStrict(number); err != nil || found {
		return hash, found, err
	}
	block, found, err := rawdb.ReadBlockStrict(s.chainDB, number)
	if err != nil || !found {
		return tcommon.Hash{}, found, err
	}
	return block.Hash(), true, nil
}

type targetFilter struct {
	all   bool
	discs map[uint64]struct{}
}

func parseTargetFilter(spec string) (targetFilter, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" || strings.EqualFold(trimmed, "all") {
		return targetFilter{all: true}, nil
	}
	discs := make(map[uint64]struct{})
	for _, part := range strings.Split(trimmed, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		v, err := strconv.ParseUint(p, 0, 64)
		if err != nil {
			return targetFilter{}, fmt.Errorf("invalid target precompile %q: %w", p, err)
		}
		discs[v] = struct{}{}
	}
	if len(discs) == 0 {
		return targetFilter{}, errors.New("targets list is empty")
	}
	return targetFilter{discs: discs}, nil
}

func (f targetFilter) match(addr tcommon.Address) (uint64, bool) {
	disc, ok := vm.PrecompileDiscriminant(addr)
	if !ok {
		return 0, false
	}
	if f.all {
		return disc, true
	}
	_, hit := f.discs[disc]
	return disc, hit
}

func resolveDataSubdirs(root string) (chaindataDir, historyDir, ancientDir, snapDir string) {
	base := root
	if _, err := os.Stat(filepath.Join(root, "gtron", "chaindata")); err == nil {
		base = filepath.Join(root, "gtron")
	}
	chaindataDir = filepath.Join(base, "chaindata")
	if _, err := os.Stat(filepath.Join(base, "history")); err == nil {
		historyDir = filepath.Join(base, "history")
	}
	if _, err := os.Stat(filepath.Join(base, "ancient")); err == nil {
		ancientDir = filepath.Join(base, "ancient")
		if resolved, err := filepath.EvalSymlinks(ancientDir); err == nil {
			ancientDir = resolved
		}
	}
	if _, err := os.Stat(filepath.Join(base, "state-snapshots")); err == nil {
		snapDir = filepath.Join(base, "state-snapshots")
		if resolved, err := filepath.EvalSymlinks(snapDir); err == nil {
			snapDir = resolved
		}
	}
	return
}

func blockVMTransactionCount(block *types.Block) int {
	count := 0
	for _, tx := range block.Transactions() {
		ct := tx.ContractType()
		if ct == corepb.Transaction_Contract_CreateSmartContract || ct == corepb.Transaction_Contract_TriggerSmartContract {
			count++
		}
	}
	return count
}

type scanConfig struct {
	Journal                 *archivejournal.ReadOnlyStateJournalIndex
	Context                 context.Context
	FromBlock               uint64
	ToBlock                 uint64
	ColdChunkBlocks         uint64
	ReadCacheBytes          int
	GenesisHash             tcommon.Hash
	GenesisTimestamp        int64
	EnergyLimitForkBlockNum int64
	Targets                 targetFilter
	StrictExec              bool
	ProgressInterval        time.Duration
	ProgressWriter          io.Writer
	HitWriter               io.Writer
}

func runBackwardScan(
	hotDB ethdb.KeyValueStore,
	histDB ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	snapMgr *statesnapshots.Manager,
	deltaDB ethdb.KeyValueStore,
	headBlock uint64,
	cfg scanConfig,
) (*scanSummary, error) {
	if cfg.FromBlock == 0 || cfg.FromBlock > headBlock {
		cfg.FromBlock = headBlock
	}
	if cfg.ToBlock == 0 {
		cfg.ToBlock = 1
	}
	if cfg.ToBlock > cfg.FromBlock {
		return nil, fmt.Errorf("invalid range: to (%d) > from (%d)", cfg.ToBlock, cfg.FromBlock)
	}

	started := time.Now()
	ctx := cfg.Context
	if ctx == nil {
		ctx = context.Background()
	}
	overlayDB := newOverlayDatabase(hotDB, deltaDB, false, cfg.ReadCacheBytes)
	defer overlayDB.overlay.ResetCache()
	stateDatabase := state.NewDatabase(overlayDB)
	defer stateDatabase.Close()
	unwinder := newBlockUnwinder(histDB, snapMgr, cfg.ColdChunkBlocks)
	unwinder.journal = cfg.Journal

	var hitEnc *json.Encoder
	var hitBuf *bufio.Writer
	if cfg.HitWriter != nil {
		hitBuf = bufio.NewWriterSize(cfg.HitWriter, 64*1024)
		hitEnc = json.NewEncoder(hitBuf)
		defer hitBuf.Flush()
	}

	summary := &scanSummary{
		StartedAt:    started.UTC().Format(time.RFC3339),
		HeadBlock:    headBlock,
		FromBlock:    cfg.FromBlock,
		ToBlock:      cfg.ToBlock,
		HitsByTarget: make(map[string]uint64),
	}
	hitBlocks := make(map[uint64]struct{})

	// First fast-unwind silently from headBlock down to cfg.FromBlock if caller
	// asked for a sub-range ending below HEAD.
	if headBlock > cfg.FromBlock {
		overlayDB.overlay.SetCachePaused(true)
		preStart := time.Now()
		lastPreLog := preStart
		totalPre := headBlock - cfg.FromBlock
		if err := unwinder.UnwindRange(ctx, overlayDB.overlay, headBlock, cfg.FromBlock, func(curBlock, hotB, coldB uint64) {
			if cfg.ProgressWriter != nil && cfg.ProgressInterval > 0 && time.Since(lastPreLog) >= cfg.ProgressInterval {
				done := headBlock - curBlock
				bps := float64(done) / time.Since(preStart).Seconds()
				fmt.Fprintf(cfg.ProgressWriter, "pre-unwind block=%d done=%d/%d (%.1f blk/s) hot=%d cold=%d\n",
					curBlock, done, totalPre, bps, hotB, coldB)
				lastPreLog = time.Now()
			}
		}); err != nil {
			overlayDB.overlay.SetCachePaused(false)
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				summary.Interrupted = true
				summary.CompletedAt = time.Now().UTC().Format(time.RFC3339)
				summary.ElapsedSeconds = time.Since(started).Seconds()
				summary.HotUnwindBlocks = unwinder.hotCount
				summary.ColdUnwindBlocks = unwinder.coldHits
				return summary, nil
			}
			return nil, fmt.Errorf("pre-unwind [%d..%d]: %w", cfg.FromBlock+1, headBlock, err)
		}
		overlayDB.overlay.SetCachePaused(false)
		if cfg.ProgressWriter != nil {
			el := time.Since(preStart).Seconds()
			fmt.Fprintf(cfg.ProgressWriter, "pre-unwind done: %d blocks down to %d in %.2fs (%.1f blk/s, hot=%d cold=%d)\n",
				totalPre, cfg.FromBlock, el, float64(totalPre)/max(el, 1e-9), unwinder.hotCount, unwinder.coldHits)
		}
	}

	scanStart := time.Now()
	lastProgress := scanStart
	var cachedBlock *types.Block
	var cachedBlockNum uint64
	readBlockCached := func(num uint64) (*types.Block, bool, error) {
		if cachedBlock != nil && cachedBlockNum == num {
			return cachedBlock, true, nil
		}
		b, ok, err := rawdb.ReadBlockStrict(chainDB, num)
		if err != nil || !ok || b == nil {
			return nil, ok, err
		}
		return b, true, nil
	}

	for n := cfg.FromBlock; n >= cfg.ToBlock; n-- {
		if ctx.Err() != nil {
			summary.Interrupted = true
			if cfg.ProgressWriter != nil {
				fmt.Fprintf(cfg.ProgressWriter, "precompile-scan interrupted before block %d; flushing outputs cleanly\n", n)
			}
			break
		}
		// Unwind block n -> overlay now reflects exact post-state of block n-1 (pre-state of n).
		if _, err := unwinder.UnwindBlock(overlayDB.overlay, n); err != nil {
			return nil, fmt.Errorf("unwind block %d: %w", n, err)
		}
		summary.BlocksScanned++
		summary.LastBlockScanned = n

		block, ok, err := readBlockCached(n)
		cachedBlock = nil
		if err != nil || !ok || block == nil {
			summary.ExecErrors++
			if cfg.StrictExec {
				return nil, fmt.Errorf("read block %d: ok=%v err=%w", n, ok, err)
			}
			if n == cfg.ToBlock {
				break
			}
			continue
		}

		vmTxs := blockVMTransactionCount(block)
		if vmTxs > 0 {
			summary.VMBlocksExecuted++
			summary.VMTxsExecuted += uint64(vmTxs)

			parentBlock, pok, perrRead := rawdb.ReadBlockStrict(chainDB, n-1)
			if perrRead != nil || !pok || parentBlock == nil {
				summary.ExecErrors++
				if cfg.StrictExec {
					return nil, fmt.Errorf("read parent block %d: ok=%v err=%w", n-1, pok, perrRead)
				}
				if n == cfg.ToBlock {
					break
				}
				continue
			}
			// Reuse parentBlock on the immediately following iteration n-1.
			cachedBlock = parentBlock
			cachedBlockNum = n - 1

			var parentRoot tcommon.Hash
			if r, rok, rerr := rawdb.ReadBlockStateRootStrict(chainDB, block.ParentHash()); rerr == nil && rok {
				parentRoot = r
			}
			statedb, serr := state.New(parentRoot, stateDatabase)
			if serr != nil {
				summary.ExecErrors++
				if cfg.StrictExec {
					return nil, fmt.Errorf("open state at block %d: %w", n, serr)
				}
				if n == cfg.ToBlock {
					break
				}
				continue
			}
			statedb.SetAccountKVIndexStore(overlayDB.overlay)
			statedb.SetStateCodeReader(overlayDB.overlay)
			if snapMgr != nil {
				statedb.SetCodeColdHistory(snapMgr, ^uint64(0))
			}

			dp, derr := state.LoadTVMExecutionDynamicPropertiesStrict(nil, statedb)
			if derr != nil {
				summary.ExecErrors++
				if cfg.StrictExec {
					return nil, fmt.Errorf("load dynamic properties at block %d: %w", n, derr)
				}
				if n == cfg.ToBlock {
					break
				}
				continue
			}
			// Derived DP head pointers are intentionally outside rooted history;
			// restore them to parent block n-1 so execution matches canonical applyBlock.
			dp.SetLatestBlockHeaderNumber(int64(parentBlock.Number()))
			dp.SetLatestBlockHeaderTimestamp(parentBlock.Timestamp())
			dp.SetLatestBlockHeaderHash(parentBlock.Hash())

			activeWitnesses := statedb.ReadActiveWitnesses()

			execBuf := blockbuffer.New(overlayDB.overlay)
			execBuf.SetBaseReadCacheSize(0)
			execBuf.BeginBlock(block.Hash(), n)
			vmKV := scanVMKVStore{Buffer: execBuf, chainDB: chainDB}

			blockTimeStr := time.UnixMilli(block.Timestamp()).UTC().Format(time.RFC3339)
			var blockHits []scanHit

			perr := core.ProcessBlockWithPrecompileHook(
				statedb,
				dp,
				block,
				vmKV,
				activeWitnesses,
				cfg.GenesisTimestamp,
				cfg.EnergyLimitForkBlockNum,
				nil,
				func(txIndex int, tx *types.Transaction, ev vm.PrecompileCallEvent) {
					disc, matched := cfg.Targets.match(ev.Target)
					if !matched {
						return
					}
					txRet := ""
					if len(tx.Proto().GetRet()) > 0 {
						txRet = tx.Proto().GetRet()[0].GetContractRet().String()
					}
					errStr := ""
					if ev.Err != nil {
						errStr = ev.Err.Error()
					}
					discKey := fmt.Sprintf("0x%02x", disc)
					blockHits = append(blockHits, scanHit{
						BlockNum:          n,
						BlockTime:         blockTimeStr,
						TxIndex:           txIndex,
						TxHash:            hex.EncodeToString(tx.Hash().Bytes()),
						TxType:            tx.ContractType().String(),
						TxContractRet:     txRet,
						Op:                ev.Op.String(),
						Caller:            "0x" + ev.Caller.Hex(),
						CallerBase58:      crypto.AddressToBase58(ev.Caller),
						Target:            "0x" + ev.Target.Hex(),
						TargetDisc:        discKey,
						InputLen:          ev.InputLen,
						EnergyLimit:       ev.EnergyLimit,
						EnergyUsed:        ev.EnergyUsed,
						PrecompileSuccess: ev.Success,
						PrecompileErr:     errStr,
					})
				},
				cfg.GenesisHash,
			)
			execBuf.Discard()

			for _, h := range blockHits {
				summary.TotalHits++
				summary.HitsByTarget[h.TargetDisc]++
				hitBlocks[n] = struct{}{}
				if hitEnc != nil {
					if werr := hitEnc.Encode(h); werr != nil {
						return nil, fmt.Errorf("write hit JSONL: %w", werr)
					}
				}
			}
			if len(blockHits) > 0 && hitBuf != nil {
				_ = hitBuf.Flush()
			}
			if perr != nil {
				summary.ExecErrors++
				if cfg.ProgressWriter != nil {
					fmt.Fprintf(cfg.ProgressWriter, "WARN block=%d exec_err=%v\n", n, perr)
				}
				if cfg.StrictExec {
					return nil, fmt.Errorf("execute block %d: %w", n, perr)
				}
			}
		}

		if cfg.ProgressWriter != nil && cfg.ProgressInterval > 0 && time.Since(lastProgress) >= cfg.ProgressInterval {
			elapsed := time.Since(scanStart).Seconds()
			bps := float64(summary.BlocksScanned) / max(elapsed, 1e-9)
			fmt.Fprintf(cfg.ProgressWriter, "progress block=%d scanned=%d/%d (%.1f blk/s) vmBlocks=%d vmTxs=%d hits=%d execErrs=%d hot=%d cold=%d\n",
				n, summary.BlocksScanned, cfg.FromBlock-cfg.ToBlock+1, bps,
				summary.VMBlocksExecuted, summary.VMTxsExecuted, summary.TotalHits, summary.ExecErrors,
				unwinder.hotCount, unwinder.coldHits)
			if hitBuf != nil {
				_ = hitBuf.Flush()
			}
			lastProgress = time.Now()
		}

		if n == cfg.ToBlock {
			break
		}
	}

	if hitBuf != nil {
		if err := hitBuf.Flush(); err != nil {
			return nil, fmt.Errorf("flush hit JSONL: %w", err)
		}
	}
	finished := time.Now()
	summary.CompletedAt = finished.UTC().Format(time.RFC3339)
	summary.ElapsedSeconds = finished.Sub(started).Seconds()
	summary.HotUnwindBlocks = unwinder.hotCount
	summary.ColdUnwindBlocks = unwinder.coldHits
	summary.UniqueHitBlocks = len(hitBlocks)
	if summary.ElapsedSeconds > 0 {
		summary.BlocksPerSecond = float64(summary.BlocksScanned) / summary.ElapsedSeconds
	}
	return summary, nil
}

func main() {
	os.Exit(run())
}

func run() int {
	datadir := flag.String("datadir", "", "path to offline read-only gtron datadir or clone directory (required)")
	network := flag.String("network", "mainnet", "network: mainnet or nile")
	fromBlock := flag.Uint64("from", 0, "highest block to scan (0 = clone HEAD)")
	toBlock := flag.Uint64("to", 0, "lowest block to scan inclusive (0 = from - blocks + 1)")
	blocks := flag.Uint64("blocks", params.HistoryDefaultPruneWindow, "number of blocks to walk backward when --to is 0 (default 262144 ≈ 9.1 days)")
	targets := flag.String("targets", "0x06,0x07,0x08", "comma-separated precompile discriminants (hex/dec) or 'all' (default: BN128 0x06,0x07,0x08)")
	overlayDir := flag.String("overlay-dir", "", "optional disposable Pebble directory for unwind deltas (keeps RAM bounded for long scans; empty = in-memory)")
	outPath := flag.String("out", "", "JSONL file for matched precompile call hits (empty or '-' = stdout)")
	summaryPath := flag.String("summary", "", "optional JSON summary output path")
	cacheMB := flag.Int("cache", 512, "read-only Pebble block cache MiB")
	handles := flag.Int("handles", 2500, "read-only Pebble file handle budget (set >= chaindata SST count to avoid table-cache thrashing)")
	readCacheMB := flag.Int("read-cache", 256, "off-heap overlay point-read cache MiB (accelerates hot state reads across blocks)")
	coldChunk := flag.Uint64("cold-chunk", defaultColdUnwindChunkBlocks, "blocks per cold snapshot streaming window (controls RAM during cold unwind)")
	progress := flag.Duration("progress", 10*time.Second, "progress log interval (0 disables)")
	cpuProfile := flag.String("cpuprofile", "", "optional CPU profile output path")
	strictExec := flag.Bool("strict-exec", false, "abort immediately if any block execution returns an error")
	flag.Parse()

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	if strings.TrimSpace(*cpuProfile) != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create cpuprofile: %v\n", err)
			return 1
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			_ = f.Close()
			fmt.Fprintf(os.Stderr, "start cpuprofile: %v\n", err)
			return 1
		}
		defer func() {
			pprof.StopCPUProfile()
			_ = f.Close()
		}()
	}

	if strings.TrimSpace(*datadir) == "" {
		fmt.Fprintln(os.Stderr, "error: --datadir is required (use a read-only clone or stopped datadir)")
		return 2
	}
	filter, err := parseTargetFilter(*targets)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 2
	}

	var (
		genesisHash     tcommon.Hash
		genesisTime     int64
		energyLimitFork int64
	)
	switch strings.ToLower(strings.TrimSpace(*network)) {
	case "mainnet":
		genesisHash = params.MainnetGenesisHash
		genesisTime = params.DefaultMainnetGenesis().Timestamp
		energyLimitFork = params.MainnetChainConfig.EnergyLimitForkBlockNum()
	case "nile":
		genesisHash = params.NileGenesisHash
		genesisTime = params.DefaultNileGenesis().Timestamp
		energyLimitFork = params.NileChainConfig.EnergyLimitForkBlockNum()
	default:
		fmt.Fprintf(os.Stderr, "error: unsupported --network %q (want mainnet or nile)\n", *network)
		return 2
	}

	chaindataDir, historyDir, ancientDir, snapDir := resolveDataSubdirs(*datadir)
	hotDB, err := rawdb.NewPebbleDBReadOnly(chaindataDir, *cacheMB, *handles)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open chaindata read-only (%s): %v\n", chaindataDir, err)
		return 1
	}
	defer hotDB.Close()

	var histDB ethdb.KeyValueStore
	if historyDir != "" {
		histDB, err = rawdb.NewPebbleDBReadOnly(historyDir, max(64, *cacheMB/4), max(128, *handles/4))
		if err != nil {
			fmt.Fprintf(os.Stderr, "open history read-only (%s): %v\n", historyDir, err)
			return 1
		}
		defer histDB.Close()
	} else {
		histDB = hotDB
	}

	// The read-only index closes its files internally and is empty if the
	// journal directory is absent. It never starts recovery on the source.
	journal, err := archivejournal.OpenReadOnlyStateJournalIndex(filepath.Join(filepath.Dir(chaindataDir), "journal"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "open read-only state journal: %v\n", err)
		return 1
	}

	var ancientReader rawdb.AncientReader = rawdb.NoopAncient{}
	var fz *rawdbfreezer.Freezer
	if ancientDir != "" {
		fz, err = rawdbfreezer.NewFreezer(ancientDir, "", true, rawdbfreezer.FreezerTableSize, chainfreezer.FreezerTableSet())
		if err != nil {
			fmt.Fprintf(os.Stderr, "open ancient read-only (%s): %v\n", ancientDir, err)
			return 1
		}
		defer fz.Close()
		ancientReader = rawdb.NewFreezerReader(fz)
	}

	var snapMgr *statesnapshots.Manager
	if snapDir != "" {
		snapMgr, err = statesnapshots.OpenManager(snapDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "open state-snapshots (%s): %v\n", snapDir, err)
			return 1
		}
		defer func() { _ = snapMgr.Close() }()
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

	headHash := rawdb.ReadHeadBlockHash(hotDB)
	headPtr := rawdb.ReadBlockNumber(chainDB, headHash)
	if headPtr == nil {
		if ch, present, cerr := rawdb.ReadStateCommitmentHead(hotDB); cerr == nil && present {
			n := ch.BlockNum
			headPtr = &n
		}
	}
	if headPtr == nil {
		fmt.Fprintln(os.Stderr, "error: unable to resolve clone HEAD block number")
		return 1
	}
	headNum := *headPtr

	from := *fromBlock
	if from == 0 || from > headNum {
		from = headNum
	}
	to := *toBlock
	if to == 0 {
		if *blocks > 0 && from >= *blocks {
			to = from - *blocks + 1
		} else {
			to = 1
		}
	}

	var deltaDB ethdb.KeyValueStore
	if strings.TrimSpace(*overlayDir) != "" {
		if entries, readErr := os.ReadDir(*overlayDir); readErr == nil && len(entries) > 0 {
			fmt.Fprintf(os.Stderr, "overlay-dir %s is not empty; use a fresh disposable directory per scan so stale unwind deltas cannot shadow hot state\n", *overlayDir)
			return 1
		} else if readErr != nil && !os.IsNotExist(readErr) {
			fmt.Fprintf(os.Stderr, "inspect overlay-dir (%s): %v\n", *overlayDir, readErr)
			return 1
		}
		if err := os.MkdirAll(*overlayDir, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "create overlay-dir: %v\n", err)
			return 1
		}
		overlayTune := rawdb.DefaultPebbleOptions()
		overlayTune.MemTableSizeBytes = 32 << 20
		overlayTune.MaxConcurrentCompactions = 1
		overlayTune.EnableL6Filter = true
		deltaDB, err = rawdb.NewPebbleDBWithOptions(*overlayDir, max(128, *cacheMB/2), max(256, *handles/2), overlayTune)
		if err != nil {
			fmt.Fprintf(os.Stderr, "open overlay pebble (%s): %v\n", *overlayDir, err)
			return 1
		}
		defer deltaDB.Close()
	} else {
		deltaDB = memorydb.New()
	}

	var hitWriter io.Writer = os.Stdout
	var outFile *os.File
	outClosed := false
	if *outPath != "" && *outPath != "-" {
		if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "create output dir: %v\n", err)
			return 1
		}
		outFile, err = os.Create(*outPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create output file: %v\n", err)
			return 1
		}
		defer func() {
			if !outClosed {
				_ = outFile.Close()
			}
		}()
		hitWriter = outFile
	}

	fmt.Fprintf(os.Stderr, "precompile-scan starting: datadir=%s network=%s head=%d range=[%d..%d] (%d blocks) targets=%s overlay=%s\n",
		*datadir, *network, headNum, to, from, from-to+1, *targets, func() string {
			if *overlayDir != "" {
				return *overlayDir
			}
			return "memory"
		}())

	summary, err := runBackwardScan(hotDB, histDB, chainDB, snapMgr, deltaDB, headNum, scanConfig{
		Journal:                 journal,
		Context:                 ctx,
		FromBlock:               from,
		ToBlock:                 to,
		ColdChunkBlocks:         *coldChunk,
		ReadCacheBytes:          max(0, *readCacheMB) << 20,
		GenesisHash:             genesisHash,
		GenesisTimestamp:        genesisTime,
		EnergyLimitForkBlockNum: energyLimitFork,
		Targets:                 filter,
		StrictExec:              *strictExec,
		ProgressInterval:        *progress,
		ProgressWriter:          os.Stderr,
		HitWriter:               hitWriter,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "scan failed: %v\n", err)
		return 1
	}
	summary.DataDir = *datadir
	summary.Network = *network
	summary.Targets = *targets

	if *summaryPath != "" {
		if err := os.MkdirAll(filepath.Dir(*summaryPath), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "create summary dir: %v\n", err)
			return 1
		}
		raw, _ := json.MarshalIndent(summary, "", "  ")
		if err := os.WriteFile(*summaryPath, raw, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write summary: %v\n", err)
			return 1
		}
	}

	keys := make([]string, 0, len(summary.HitsByTarget))
	for k := range summary.HitsByTarget {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var breakdown []string
	for _, k := range keys {
		breakdown = append(breakdown, fmt.Sprintf("%s=%d", k, summary.HitsByTarget[k]))
	}
	statusLabel := "done"
	if summary.Interrupted {
		statusLabel = "interrupted"
	}
	fmt.Fprintf(os.Stderr, "precompile-scan %s: blocks=%d lastBlock=%d vmBlocks=%d vmTxs=%d hits=%d (uniqueBlocks=%d %s) execErrs=%d hot=%d cold=%d elapsed=%.2fs (%.1f blk/s)\n",
		statusLabel, summary.BlocksScanned, summary.LastBlockScanned, summary.VMBlocksExecuted, summary.VMTxsExecuted, summary.TotalHits, summary.UniqueHitBlocks,
		strings.Join(breakdown, ","), summary.ExecErrors, summary.HotUnwindBlocks, summary.ColdUnwindBlocks,
		summary.ElapsedSeconds, summary.BlocksPerSecond)
	if outFile != nil {
		if err := outFile.Sync(); err != nil {
			fmt.Fprintf(os.Stderr, "sync output file: %v\n", err)
			return 1
		}
		outClosed = true
		if err := outFile.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close output file: %v\n", err)
			return 1
		}
	}
	if summary.Interrupted {
		return 130
	}
	return 0
}
