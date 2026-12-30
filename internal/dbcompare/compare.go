// Package dbcompare compares a stopped gtron Pebble database with a stopped
// java-tron LevelDB lite database at one exact block height.
package dbcompare

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ethereum/go-ethereum/ethdb"
	ethleveldb "github.com/ethereum/go-ethereum/ethdb/leveldb"
	"github.com/google/go-cmp/cmp"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

const maxDetailLen = 4096

const defaultProgressInterval = 5 * time.Second

// ProgressEvent reports comparison lifecycle and long-running scan progress.
// Callbacks are synchronous and must return quickly. Snapshot is an immutable
// point-in-time report suitable for refreshing a live JSON output file.
type ProgressEvent struct {
	Phase    string
	Store    string
	Rows     uint64
	Elapsed  time.Duration
	Detail   string
	Result   StoreResult
	Snapshot *Report
}

// Options controls comparison scope and retained diagnostic output.
type Options struct {
	Height                 uint64
	OnlyStore              string
	Stores                 []string
	ExcludeStores          []string
	CheckpointDir          string
	CheckpointFingerprint  string
	Network                string // "", "auto", "mainnet", "nile"
	ChainDB                *rawdb.ChainDB
	CodeColdHistory        state.StateCodeColdHistoryAtOrBefore
	CodeColdTxNum          uint64
	StorageMode            string // "", "bucket", "full-index"
	TmpDir                 string
	MaxDifferences         int
	MaxDifferencesPerStore int
	ReverseAccounts        bool
	ReverseStores          bool
	StrictLegacyStats      bool
	AsOfMeta               *AsOfOverlayMeta
	Workers                int
	Progress               func(ProgressEvent)
	ProgressInterval       time.Duration
	ProgressMaxDifferences *int
}

// Difference is one retained mismatch. Counts in StoreResult are authoritative;
// the list is capped by Options.MaxDifferences globally and optionally by
// Options.MaxDifferencesPerStore so an early high-volume store cannot consume
// every diagnostic slot.
type Difference struct {
	Store    string `json:"store"`
	Key      string `json:"key"`
	Kind     string `json:"kind"`
	Category string `json:"category,omitempty"`
	Detail   string `json:"detail,omitempty"`
}

// StoreBreakdown splits a large heterogeneous physical store into logical
// row categories. delegation uses this to keep account-vote, brokerage,
// reward, vote, vi, and cycle-marker counts independently visible.
type StoreBreakdown struct {
	Compared     uint64 `json:"compared"`
	Equal        uint64 `json:"equal"`
	Different    uint64 `json:"different"`
	MissingGtron uint64 `json:"missing_gtron"`
	Invalid      uint64 `json:"invalid"`
}

type StoreResult struct {
	Name         string                     `json:"name"`
	Scope        string                     `json:"scope"`
	Compared     uint64                     `json:"compared"`
	Equal        uint64                     `json:"equal"`
	Different    uint64                     `json:"different"`
	MissingGtron uint64                     `json:"missing_gtron"`
	MissingJava  uint64                     `json:"missing_java"`
	Invalid      uint64                     `json:"invalid"`
	Skipped      uint64                     `json:"skipped"`
	Present      bool                       `json:"present"`
	Breakdown    map[string]*StoreBreakdown `json:"breakdown,omitempty"`
}

func (s StoreResult) Mismatches() uint64 {
	return s.Different + s.MissingGtron + s.MissingJava + s.Invalid
}

type Report struct {
	Height                 uint64           `json:"height"`
	GtronHead              uint64           `json:"gtron_head"`
	JavaHead               uint64           `json:"java_head"`
	Network                string           `json:"network,omitempty"`
	JavaEngine             string           `json:"java_engine,omitempty"`
	JavaSplitBlockNum      uint64           `json:"java_split_block_num,omitempty"`
	AsOf                   *AsOfOverlayMeta `json:"as_of,omitempty"`
	SelectedStore          string           `json:"selected_store,omitempty"`
	StateCoverageComplete  bool             `json:"state_coverage_complete"`
	UnsupportedStateStores []string         `json:"unsupported_state_stores,omitempty"`
	UnclassifiedStores     []string         `json:"unclassified_stores,omitempty"`
	ExcludedStores         []string         `json:"excluded_non_state_stores,omitempty"`
	Stores                 []StoreResult    `json:"stores"`
	Differences            []Difference     `json:"differences,omitempty"`
	Progress               *ReportProgress  `json:"progress,omitempty"`
}

// ReportProgress describes the point-in-time state of an in-progress JSON
// snapshot. It is omitted from the final report.
type ReportProgress struct {
	Phase         string       `json:"phase"`
	Store         string       `json:"store,omitempty"`
	Stage         string       `json:"stage,omitempty"`
	Rows          uint64       `json:"rows"`
	ElapsedMillis int64        `json:"elapsed_ms"`
	CurrentResult *StoreResult `json:"current_result,omitempty"`
	Mismatches    uint64       `json:"mismatches"`
}

func (r *Report) Mismatches() uint64 {
	var total uint64
	for _, store := range r.Stores {
		total += store.Mismatches()
	}
	return total
}

type JavaStores struct {
	Root               string
	Engine             string
	SplitBlockNum      uint64
	WALRecoveredStores map[string]int
	Account            ethdb.KeyValueStore
	Witness            ethdb.KeyValueStore
	Contract           ethdb.KeyValueStore
	ABI                ethdb.KeyValueStore
	Code               ethdb.KeyValueStore
	Properties         ethdb.KeyValueStore
	BlockIndex         ethdb.KeyValueStore
	Block              ethdb.KeyValueStore
	stores             map[string]ethdb.KeyValueStore
	discovered         []string
	all                []ethdb.KeyValueStore
}

func (j *JavaStores) Store(name string) ethdb.KeyValueStore {
	return j.stores[name]
}

func (j *JavaStores) Discovered() []string {
	return append([]string(nil), j.discovered...)
}

// ResolveJavaDatabaseDir accepts either output-directory or its database child.
func ResolveJavaDatabaseDir(path string) string {
	if info, err := os.Stat(filepath.Join(path, "database")); err == nil && info.IsDir() {
		return filepath.Join(path, "database")
	}
	return path
}

// ResolveGtronChainDataDir accepts --datadir, <datadir>/gtron, or chaindata directly.
func ResolveGtronChainDataDir(path string) string {
	chaindata, _, _, _ := ResolveGtronDataSubdirs(path)
	return chaindata
}

// ResolveGtronDataSubdirs resolves chaindata, direct history, ancient freezer,
// and state-snapshots directories from --datadir, <datadir>/gtron, or chaindata.
func ResolveGtronDataSubdirs(path string) (chaindata, history, ancient, stateSnapshots string) {
	base := path
	if info, err := os.Stat(filepath.Join(path, "gtron", "chaindata")); err == nil && info.IsDir() {
		base = filepath.Join(path, "gtron")
		chaindata = filepath.Join(base, "chaindata")
	} else if info, err := os.Stat(filepath.Join(path, "chaindata")); err == nil && info.IsDir() {
		chaindata = filepath.Join(base, "chaindata")
	} else {
		chaindata = path
		if filepath.Base(filepath.Clean(path)) == "chaindata" {
			base = filepath.Dir(filepath.Clean(path))
		}
	}
	checkDir := func(sub string) string {
		p := filepath.Join(base, sub)
		if info, err := os.Stat(p); err == nil && info.IsDir() {
			return p
		}
		return ""
	}
	return chaindata, checkDir("history"), checkDir("ancient"), checkDir("state-snapshots")
}

// OpenJavaStores opens java-tron's standard LevelDB stores read-only. Nodes
// must be stopped first because both LevelDB and Pebble hold exclusive locks.
func OpenJavaStores(path string) (*JavaStores, error) {
	root := ResolveJavaDatabaseDir(path)
	j := &JavaStores{Root: root, Engine: "LEVELDB", WALRecoveredStores: make(map[string]int), stores: make(map[string]ethdb.KeyValueStore)}
	if splitNum, ok := readJavaSplitBlockNum(root); ok {
		j.SplitBlockNum = splitNum
	}
	if engine := detectJavaDBEngine(root); engine != "" {
		j.Engine = engine
	}
	if strings.EqualFold(j.Engine, "ROCKSDB") {
		return nil, fmt.Errorf("java-tron database at %s uses ROCKSDB (detected via engine.properties/OPTIONS); LevelDB lite snapshot is required for this build", root)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("read java-tron database directory %s: %w", root, err)
	}
	actualNames := make(map[string]string)
	for _, entry := range entries {
		if !entry.IsDir() || !looksLikeLevelDB(filepath.Join(root, entry.Name())) {
			continue
		}
		actualNames[strings.ToLower(entry.Name())] = entry.Name()
		j.discovered = append(j.discovered, entry.Name())
	}
	sort.Strings(j.discovered)
	open := func(name string, required bool) (ethdb.KeyValueStore, error) {
		actual, present := actualNames[strings.ToLower(name)]
		if !present {
			if required {
				return nil, fmt.Errorf("required java-tron store %q not found under %s", name, root)
			}
			return nil, nil
		}
		storePath := filepath.Join(root, actual)
		db, err := ethleveldb.New(storePath, 64, 64, "db-compare-"+name, true)
		if err != nil {
			return nil, fmt.Errorf("open java-tron store %q (only LevelDB is supported): %w", name, err)
		}
		wrapped, recovered, wErr := wrapJavaLevelDBWithWALRecovery(storePath, db)
		if wErr != nil {
			_ = db.Close()
			return nil, fmt.Errorf("recover active WAL for java-tron store %q: %w", name, wErr)
		}
		if recovered > 0 {
			j.WALRecoveredStores[name] = recovered
		}
		j.all = append(j.all, wrapped)
		j.stores[name] = wrapped
		return wrapped, nil
	}
	for _, spec := range javaStoreSpecs {
		if _, err = open(spec.Name, spec.Required); err != nil {
			j.Close()
			return nil, err
		}
	}
	// Keep the named handles used by the core comparison path.
	j.Account = j.Store("account")
	j.Witness = j.Store("witness")
	j.Contract = j.Store("contract")
	j.Properties = j.Store("properties")
	j.BlockIndex = j.Store("block-index")
	j.Block = j.Store("block")
	j.ABI = j.Store("abi")
	j.Code = j.Store("code")
	return j, nil
}

func readJavaSplitBlockNum(root string) (uint64, bool) {
	for _, candidate := range []string{
		filepath.Join(root, "info.properties"),
		filepath.Join(filepath.Dir(root), "info.properties"),
	} {
		f, err := os.Open(candidate)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if strings.HasPrefix(line, "#") || !strings.Contains(line, "=") {
				continue
			}
			parts := strings.SplitN(line, "=", 2)
			if strings.EqualFold(strings.TrimSpace(parts[0]), "split_block_num") {
				if n, err := strconv.ParseUint(strings.TrimSpace(parts[1]), 10, 64); err == nil {
					_ = f.Close()
					return n, true
				}
			}
		}
		_ = f.Close()
	}
	return 0, false
}

func detectJavaDBEngine(root string) string {
	for _, propDir := range []string{root, filepath.Join(root, "properties"), filepath.Join(root, "account")} {
		f, err := os.Open(filepath.Join(propDir, "engine.properties"))
		if err == nil {
			scanner := bufio.NewScanner(f)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if strings.HasPrefix(line, "#") || !strings.Contains(line, "=") {
					continue
				}
				parts := strings.SplitN(line, "=", 2)
				if strings.EqualFold(strings.TrimSpace(parts[0]), "ENGINE") || strings.EqualFold(strings.TrimSpace(parts[0]), "db_type") {
					val := strings.ToUpper(strings.TrimSpace(parts[1]))
					_ = f.Close()
					return val
				}
			}
			_ = f.Close()
		}
		if matches, _ := filepath.Glob(filepath.Join(propDir, "OPTIONS-*")); len(matches) > 0 {
			return "ROCKSDB"
		}
	}
	return ""
}

func looksLikeLevelDB(path string) bool {
	if info, err := os.Stat(filepath.Join(path, "CURRENT")); err == nil && !info.IsDir() {
		return true
	}
	matches, _ := filepath.Glob(filepath.Join(path, "MANIFEST-*"))
	return len(matches) != 0
}

func (j *JavaStores) Close() error {
	var errs []error
	for i := len(j.all) - 1; i >= 0; i-- {
		if err := j.all[i].Close(); err != nil {
			errs = append(errs, err)
		}
	}
	j.all = nil
	return errors.Join(errs...)
}

type comparer struct {
	opts                   Options
	report                 *Report
	differencesByStoreKind map[string]int
	includeStores          map[string]struct{}
	excludeStores          map[string]struct{}
	checkpointBase         storeCheckpointMeta
	checkpointDisabled     bool
	isNile                 bool
	energyLimitForkBlock   int64
	hasEnergyLimitFork     bool
	chain                  *rawdb.ChainDB
}

type progressCounter struct {
	c       *comparer
	result  *StoreResult
	store   string
	detail  string
	started time.Time
	last    time.Time
	rows    uint64
}

func (c *comparer) emitProgress(event ProgressEvent) {
	if c.opts.Progress != nil {
		event.Snapshot = c.progressSnapshot(event)
		c.opts.Progress(event)
	}
}

func (c *comparer) progressSnapshot(event ProgressEvent) *Report {
	snapshot := *c.report
	snapshot.UnsupportedStateStores = append([]string(nil), c.report.UnsupportedStateStores...)
	snapshot.UnclassifiedStores = append([]string(nil), c.report.UnclassifiedStores...)
	snapshot.ExcludedStores = append([]string(nil), c.report.ExcludedStores...)
	snapshot.Stores = cloneStoreResults(c.report.Stores)
	differenceLimit := len(c.report.Differences)
	if c.opts.ProgressMaxDifferences != nil && differenceLimit > *c.opts.ProgressMaxDifferences {
		differenceLimit = *c.opts.ProgressMaxDifferences
	}
	snapshot.Differences = sampleDifferencesByStoreKind(c.report.Differences, differenceLimit)
	if event.Result.Name != "" && event.Phase != "done" {
		snapshot.Stores = append(snapshot.Stores, cloneStoreResult(event.Result))
	}
	snapshot.Progress = &ReportProgress{
		Phase: event.Phase, Store: event.Store, Stage: event.Detail, Rows: event.Rows,
		ElapsedMillis: event.Elapsed.Milliseconds(),
	}
	if event.Result.Name != "" {
		current := cloneStoreResult(event.Result)
		snapshot.Progress.CurrentResult = &current
	}
	snapshot.Progress.Mismatches = snapshot.Mismatches()
	snapshot.Sort()
	return &snapshot
}

func cloneStoreResults(results []StoreResult) []StoreResult {
	out := make([]StoreResult, len(results))
	for i, result := range results {
		out[i] = cloneStoreResult(result)
	}
	return out
}

func cloneStoreResult(result StoreResult) StoreResult {
	if result.Breakdown != nil {
		breakdown := make(map[string]*StoreBreakdown, len(result.Breakdown))
		for category, stats := range result.Breakdown {
			if stats == nil {
				continue
			}
			cloned := *stats
			breakdown[category] = &cloned
		}
		result.Breakdown = breakdown
	}
	return result
}

// sampleDifferencesByStoreKind fills a bounded live snapshot round-robin across
// store+kind+category groups. A run of early missing_gtron rows therefore
// cannot hide later "different" rows or later logical subtypes.
func sampleDifferencesByStoreKind(differences []Difference, limit int) []Difference {
	if limit <= 0 || len(differences) == 0 {
		return nil
	}
	if limit >= len(differences) {
		return append([]Difference(nil), differences...)
	}
	order := make([]string, 0)
	groups := make(map[string][]Difference)
	for _, difference := range differences {
		group := differenceGroup(difference.Store, difference.Kind, difference.Category)
		if _, ok := groups[group]; !ok {
			order = append(order, group)
		}
		groups[group] = append(groups[group], difference)
	}
	out := make([]Difference, 0, limit)
	for row := 0; len(out) < limit; row++ {
		added := false
		for _, group := range order {
			if row >= len(groups[group]) {
				continue
			}
			out = append(out, groups[group][row])
			added = true
			if len(out) == limit {
				break
			}
		}
		if !added {
			break
		}
	}
	return out
}

// sampleDifferencesPerStore caps each store while round-robining its kinds.
// addDiff retains at most one per-kind budget, so this second-stage cap stays
// small while still guaranteeing representation of every observed kind.
func sampleDifferencesPerStore(differences []Difference, limit int) []Difference {
	if limit <= 0 || len(differences) == 0 {
		return append([]Difference(nil), differences...)
	}
	storeOrder := make([]string, 0)
	stores := make(map[string][]Difference)
	for _, difference := range differences {
		if _, ok := stores[difference.Store]; !ok {
			storeOrder = append(storeOrder, difference.Store)
		}
		stores[difference.Store] = append(stores[difference.Store], difference)
	}
	out := make([]Difference, 0, len(storeOrder)*limit)
	for _, store := range storeOrder {
		out = append(out, sampleDifferencesByStoreKind(stores[store], limit)...)
	}
	return out
}

func differenceGroup(store, kind string, category ...string) string {
	group := store + "\x00" + kind
	if len(category) != 0 && category[0] != "" {
		group += "\x00" + category[0]
	}
	return group
}

func (c *comparer) beginStore(result StoreResult) time.Time {
	started := time.Now()
	if !result.Present {
		c.emitProgress(ProgressEvent{Phase: "skip", Store: result.Name, Detail: "java store absent", Result: result})
		return started
	}
	c.emitProgress(ProgressEvent{Phase: "start", Store: result.Name, Result: result})
	return started
}

func (c *comparer) finishStore(result StoreResult, started time.Time) {
	if !result.Present {
		return
	}
	rows := result.Compared + result.MissingGtron + result.Invalid + result.Skipped
	c.emitProgress(ProgressEvent{
		Phase: "done", Store: result.Name, Rows: rows, Elapsed: time.Since(started), Result: result,
	})
}

func (c *comparer) trackStore(result *StoreResult) func() {
	started := c.beginStore(*result)
	return func() {
		c.report.Stores = append(c.report.Stores, *result)
		c.finishStore(*result, started)
	}
}

func (c *comparer) newProgressCounter(result *StoreResult, detail string) *progressCounter {
	now := time.Now()
	return &progressCounter{c: c, result: result, store: result.Name, detail: detail, started: now, last: now}
}

func (p *progressCounter) Add(delta uint64) {
	if p.c.opts.Progress == nil {
		p.rows += delta
		return
	}
	interval := p.c.opts.ProgressInterval
	if interval <= 0 {
		interval = defaultProgressInterval
	}
	now := time.Now()
	if p.rows == 0 || now.Sub(p.last) < interval {
		p.rows += delta
		return
	}
	p.last = now
	p.c.emitProgress(ProgressEvent{
		Phase: "progress", Store: p.store, Rows: p.rows, Elapsed: now.Sub(p.started), Detail: p.detail, Result: *p.result,
	})
	p.rows += delta
}

func Compare(gtron ethdb.KeyValueStore, java *JavaStores, opts Options) (*Report, error) {
	if opts.MaxDifferences <= 0 {
		opts.MaxDifferences = 100
	}
	includeStores, excludeStores, selectedStores, err := resolveStoreSelection(opts.OnlyStore, opts.Stores, opts.ExcludeStores)
	if err != nil {
		return nil, err
	}
	if opts.OnlyStore != "" {
		opts.Stores = append(append([]string(nil), opts.Stores...), opts.OnlyStore)
	}
	chainDB := opts.ChainDB
	if chainDB == nil {
		chainDB = rawdb.NewChainDB(gtron, rawdb.NoopAncient{})
	}
	c := &comparer{
		opts:          opts,
		includeStores: includeStores,
		excludeStores: excludeStores,
		chain:         chainDB,
		report: &Report{
			Height:            opts.Height,
			SelectedStore:     opts.OnlyStore,
			JavaEngine:        java.Engine,
			JavaSplitBlockNum: java.SplitBlockNum,
			AsOf:              opts.AsOfMeta,
		},
	}
	c.auditJavaStoreCoverage(java)

	gtronHeadNum, err := ReadGtronHead(gtron, chainDB)
	if err != nil {
		return nil, err
	}
	javaHeadNum, err := ReadJavaHead(java.Properties)
	if err != nil {
		return nil, err
	}
	c.report.GtronHead, c.report.JavaHead = gtronHeadNum, javaHeadNum
	c.detectNetwork(chainDB, java)
	c.emitProgress(ProgressEvent{
		Phase: "info", Detail: fmt.Sprintf("height guard requested=%d gtron=%d java=%d network=%s split_block_num=%d",
			opts.Height, gtronHeadNum, javaHeadNum, c.report.Network, java.SplitBlockNum),
	})
	if java.SplitBlockNum > 0 && javaHeadNum < java.SplitBlockNum {
		return nil, fmt.Errorf("java lite snapshot corrupt: java_head=%d < split_block_num=%d", javaHeadNum, java.SplitBlockNum)
	}
	if gtronHeadNum != opts.Height || javaHeadNum != opts.Height {
		return nil, fmt.Errorf("height guard failed: requested=%d gtron_head=%d java_head=%d", opts.Height, gtronHeadNum, javaHeadNum)
	}
	var cacheable bool
	c.checkpointBase, cacheable = c.buildCheckpointMetaBase(gtron, chainDB, java)
	c.checkpointDisabled = !cacheable

	// Fast path when only storage-row is selected (matches existing --only-store behavior).
	if len(selectedStores) == 1 && equalStoreName(selectedStores[0], "storage-row") {
		if err := c.runStore("storage-row", func() error {
			return c.compareStorageRows(gtron, java.Store("storage-row"), java.Store("contract"))
		}); err != nil {
			return nil, err
		}
		c.finalizeDifferenceSamples()
		return c.report, nil
	}

	statedb, err := c.newStateDB(gtron)
	if err != nil {
		return nil, fmt.Errorf("open gtron head state: %w", err)
	}
	dp, err := state.LoadDynamicPropertiesStrict(gtron, statedb)
	if err != nil {
		if statedb.Error() != nil {
			return nil, fmt.Errorf("load gtron dynamic properties state: %w", err)
		}
		return nil, fmt.Errorf("load gtron dynamic properties: %w", err)
	}
	if err := statedb.Error(); err != nil {
		return nil, fmt.Errorf("load gtron dynamic properties state: %w", err)
	}
	statedb.SetDynamicProperties(dp)

	if err := c.runStore("block", func() error { return c.compareBlock(gtron, java) }); err != nil {
		return nil, err
	}
	if err := c.runStore("properties", func() error { return c.compareProperties(gtron, statedb, dp, java.Properties) }); err != nil {
		return nil, err
	}
	if err := c.runStore("account", func() error { return c.compareAccounts(gtron, java.Account) }); err != nil {
		return nil, err
	}
	if err := c.runStore("witness", func() error { return c.compareWitnesses(gtron, statedb, java.Witness) }); err != nil {
		return nil, err
	}
	if err := c.runStore("contract", func() error { return c.compareContracts(gtron, java.Contract) }); err != nil {
		return nil, err
	}
	if err := c.runStore("abi", func() error { return c.compareABIs(gtron, java.ABI, java.Contract) }); err != nil {
		return nil, err
	}
	if err := c.runStore("code", func() error { return c.compareCode(gtron, java.Code) }); err != nil {
		return nil, err
	}
	if err := c.compareAdditionalStateStores(gtron, statedb, dp, java); err != nil {
		return nil, err
	}
	if len(c.includeStores) == 0 && len(c.excludeStores) == 0 {
		if err := c.reportUnsupportedStateStores(java); err != nil {
			return nil, err
		}
		c.finalizeStateCoverage(java)
	}
	c.finalizeDifferenceSamples()
	return c.report, nil
}

func (c *comparer) newStateDB(gtron ethdb.KeyValueStore) (*state.StateDB, error) {
	disk := rawdb.WrapKeyValueStore(gtron)
	stateDB := state.NewDatabase(disk)
	sdb, err := state.New(tcommon.Hash{}, stateDB)
	if err != nil {
		return nil, err
	}
	if c.opts.CodeColdHistory != nil {
		txNum := c.opts.CodeColdTxNum
		if txNum == 0 {
			txNum = ^uint64(0)
		}
		sdb.SetCodeColdHistory(c.opts.CodeColdHistory, txNum)
	}
	return sdb, nil
}

func (c *comparer) detectNetwork(chainDB *rawdb.ChainDB, java *JavaStores) {
	switch strings.ToLower(strings.TrimSpace(c.opts.Network)) {
	case "nile", "testnet":
		c.isNile = true
		c.report.Network = "nile"
		c.energyLimitForkBlock = params.NileChainConfig.EnergyLimitForkBlockNum()
		c.hasEnergyLimitFork = true
		return
	case "mainnet", "main":
		c.isNile = false
		c.report.Network = "mainnet"
		c.energyLimitForkBlock = params.MainnetChainConfig.EnergyLimitForkBlockNum()
		c.hasEnergyLimitFork = true
		return
	}
	var genesisHash tcommon.Hash
	if b0 := rawdb.ReadBlock(chainDB, 0); b0 != nil {
		genesisHash = b0.Hash()
	} else if java != nil && java.BlockIndex != nil {
		var zero [8]byte
		if id, err := java.BlockIndex.Get(zero[:]); err == nil && len(id) == tcommon.HashLength {
			genesisHash = tcommon.BytesToHash(id)
		}
	}
	switch genesisHash {
	case params.NileGenesisHash:
		c.isNile = true
		c.report.Network = "nile"
		c.energyLimitForkBlock = params.NileChainConfig.EnergyLimitForkBlockNum()
		c.hasEnergyLimitFork = true
	case params.MainnetGenesisHash:
		c.isNile = false
		c.report.Network = "mainnet"
		c.energyLimitForkBlock = params.MainnetChainConfig.EnergyLimitForkBlockNum()
		c.hasEnergyLimitFork = true
	default:
		c.report.Network = "unknown"
	}
}

func readKVStrict(store ethdb.KeyValueStore, key []byte) ([]byte, bool, error) {
	if store == nil {
		return nil, false, nil
	}
	has, err := store.Has(key)
	if err != nil {
		return nil, false, err
	}
	if !has {
		return nil, false, nil
	}
	val, err := store.Get(key)
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

func (c *comparer) buildCheckpointMetaBase(gtron ethdb.KeyValueStore, chainDB *rawdb.ChainDB, java *JavaStores) (storeCheckpointMeta, bool) {
	cacheable := true
	meta := storeCheckpointMeta{
		Version:                storeCheckpointVersion,
		Height:                 c.opts.Height,
		GtronHead:              c.report.GtronHead,
		JavaHead:               c.report.JavaHead,
		Network:                c.report.Network,
		ReverseAccounts:        c.opts.ReverseAccounts,
		ReverseStores:          c.opts.ReverseStores,
		StrictLegacyStats:      c.opts.StrictLegacyStats,
		StorageMode:            normalizeStorageMode(c.opts.StorageMode),
		CodeColdHistory:        c.opts.CodeColdHistory != nil,
		CodeColdTxNum:          c.opts.CodeColdTxNum,
		MaxDifferences:         c.opts.MaxDifferences,
		MaxDifferencesPerStore: c.opts.MaxDifferencesPerStore,
		CheckpointFingerprint:  c.opts.CheckpointFingerprint,
	}
	if c.opts.AsOfMeta != nil {
		asOfCopy := *c.opts.AsOfMeta
		meta.AsOf = &asOfCopy
	}
	var headHash tcommon.Hash
	if gtron != nil {
		h, ok, err := rawdb.ReadHeadBlockHashStrict(gtron)
		if err != nil {
			cacheable = false
		} else if ok && h != (tcommon.Hash{}) {
			headHash = h
			meta.GtronHeadBlockHash = h.Hex()
		}
		if rawProp, ok, err := rawdb.ReadDynamicPropertyStrict(gtron, "latest_block_header_hash"); err != nil {
			cacheable = false
		} else if ok {
			meta.GtronHeaderPropertyHash = "present:" + hex.EncodeToString(rawProp)
		}
	}
	if chainDB != nil {
		var stateRootTarget tcommon.Hash
		if h, ok, err := chainDB.BlockHashByNumberStrict(c.opts.Height); err != nil {
			cacheable = false
		} else if ok && h != (tcommon.Hash{}) {
			meta.GtronCanonicalTargetBlockHash = h.Hex()
			stateRootTarget = h
		} else {
			stateRootTarget = headHash
		}
		if raw, ok, err := rawdb.ReadBlockRawStrict(chainDB, c.opts.Height); err != nil {
			cacheable = false
		} else if ok {
			sum := sha256.Sum256(raw)
			meta.GtronTargetBlockBodySHA256 = "present:" + hex.EncodeToString(sum[:])
		}
		if stateRootTarget != (tcommon.Hash{}) {
			if root, ok, err := rawdb.ReadBlockStateRootStrict(chainDB, stateRootTarget); err != nil {
				cacheable = false
			} else if ok && root != (tcommon.Hash{}) {
				meta.GtronStateRoot = root.Hex()
			}
		}
		if g0, ok, err := chainDB.BlockHashByNumberStrict(0); err != nil {
			cacheable = false
		} else if ok && g0 != (tcommon.Hash{}) {
			meta.GtronGenesisHash = g0.Hex()
		}
		if c.opts.Height > 0 {
			if raw, ok, err := rawdb.ReadBlockRawStrict(chainDB, 0); err != nil {
				cacheable = false
			} else if ok {
				sum := sha256.Sum256(raw)
				meta.GtronGenesisBlockBodySHA256 = "present:" + hex.EncodeToString(sum[:])
			}
		}
	}
	if gtron != nil {
		if head, ok, err := rawdb.ReadStateCommitmentHead(gtron); err != nil {
			cacheable = false
		} else if ok {
			meta.GtronMuHashRoot = fmt.Sprintf("%d:%s:%s", head.BlockNum, head.BlockHash.Hex(), head.Root.Hex())
		}
	}
	if java != nil {
		meta.JavaRoot = java.Root
		meta.JavaEngine = java.Engine
		meta.JavaSplitBlockNum = java.SplitBlockNum
		if discovered := java.Discovered(); len(discovered) > 0 {
			sort.Strings(discovered)
			meta.JavaDiscoveredStores = discovered
		}
		if len(java.WALRecoveredStores) > 0 {
			meta.JavaWALRecoveredStores = make(map[string]int, len(java.WALRecoveredStores))
			for k, v := range java.WALRecoveredStores {
				meta.JavaWALRecoveredStores[k] = v
			}
		}
		if java.BlockIndex != nil {
			var num [8]byte
			binary.BigEndian.PutUint64(num[:], c.opts.Height)
			if id, present, err := readKVStrict(java.BlockIndex, num[:]); err != nil {
				cacheable = false
			} else if present {
				meta.JavaBlockIndexTargetHash = "present:" + hex.EncodeToString(id)
				if java.Block != nil {
					if raw, bodyPresent, err := readKVStrict(java.Block, id); err != nil {
						cacheable = false
					} else if bodyPresent {
						sum := sha256.Sum256(raw)
						meta.JavaTargetBlockBodySHA256 = "present:" + hex.EncodeToString(sum[:])
					}
				}
			}
			var zero [8]byte
			if id, present, err := readKVStrict(java.BlockIndex, zero[:]); err != nil {
				cacheable = false
			} else if present {
				meta.JavaGenesisHash = "present:" + hex.EncodeToString(id)
				if c.opts.Height > 0 && java.Block != nil {
					if raw, bodyPresent, err := readKVStrict(java.Block, id); err != nil {
						cacheable = false
					} else if bodyPresent {
						sum := sha256.Sum256(raw)
						meta.JavaGenesisBlockBodySHA256 = "present:" + hex.EncodeToString(sum[:])
					}
				}
			}
		}
		if java.Properties != nil {
			type rawKV struct {
				key []byte
				val []byte
			}
			var headerProps []rawKV
			it := java.Properties.NewIterator(nil, nil)
			for it.Next() {
				if normalizePropertyKey(it.Key()) == "latest_block_header_hash" {
					headerProps = append(headerProps, rawKV{
						key: append([]byte(nil), it.Key()...),
						val: append([]byte(nil), it.Value()...),
					})
				}
			}
			if err := it.Error(); err != nil {
				cacheable = false
			}
			it.Release()
			if len(headerProps) > 0 {
				sort.Slice(headerProps, func(i, j int) bool {
					return bytes.Compare(headerProps[i].key, headerProps[j].key) < 0
				})
				h := sha256.New()
				var lenBuf [8]byte
				binary.BigEndian.PutUint64(lenBuf[:], uint64(len(headerProps)))
				h.Write(lenBuf[:])
				for _, kv := range headerProps {
					binary.BigEndian.PutUint64(lenBuf[:], uint64(len(kv.key)))
					h.Write(lenBuf[:])
					h.Write(kv.key)
					binary.BigEndian.PutUint64(lenBuf[:], uint64(len(kv.val)))
					h.Write(lenBuf[:])
					h.Write(kv.val)
				}
				meta.JavaHeaderPropertyHash = "present:" + hex.EncodeToString(h.Sum(nil))
			}
		}
	}
	return meta, cacheable
}

func (c *comparer) checkpointMetaForStore(name string) storeCheckpointMeta {
	meta := c.checkpointBase
	meta.Version = storeCheckpointVersion
	meta.Store = strings.ToLower(strings.TrimSpace(name))
	// Pre-owner-check results cannot certify placement of storage rows.
	meta.StorageOwnersVerified = meta.Store == "storage-row"
	meta.Height = c.opts.Height
	meta.GtronHead = c.report.GtronHead
	meta.JavaHead = c.report.JavaHead
	if meta.Network == "" {
		meta.Network = c.report.Network
	}
	meta.ReverseAccounts = c.opts.ReverseAccounts
	meta.ReverseStores = c.opts.ReverseStores
	meta.StrictLegacyStats = c.opts.StrictLegacyStats
	meta.StorageMode = normalizeStorageMode(c.opts.StorageMode)
	meta.CodeColdHistory = c.opts.CodeColdHistory != nil
	meta.CodeColdTxNum = c.opts.CodeColdTxNum
	meta.MaxDifferences = c.opts.MaxDifferences
	meta.MaxDifferencesPerStore = c.opts.MaxDifferencesPerStore
	meta.CheckpointFingerprint = c.opts.CheckpointFingerprint
	if c.opts.AsOfMeta != nil && meta.AsOf == nil {
		asOfCopy := *c.opts.AsOfMeta
		meta.AsOf = &asOfCopy
	}
	return meta
}

func (c *comparer) runStore(name string, fn func() error) error {
	if !c.storeSelected(name) {
		return nil
	}
	// "properties" compares ~80 tiny keys (<0.2ms) including derived flat DB
	// properties outside rooted state; always recompute it fresh rather than
	// loading or saving a checkpoint.
	checkpointsEnabled := c.opts.CheckpointDir != "" && !c.checkpointDisabled && !equalStoreName(name, "properties")
	meta := c.checkpointMetaForStore(name)
	if checkpointsEnabled {
		if cp, ok, err := loadStoreCheckpoint(c.opts.CheckpointDir, name, meta); err != nil {
			return err
		} else if ok {
			if !(cp.DifferencesTruncated && c.opts.MaxDifferencesPerStore <= 0 && len(c.report.Differences)+len(cp.Differences) < c.opts.MaxDifferences) {
				for _, d := range cp.Differences {
					c.addCategorizedDiff(d.Store, d.Key, d.Kind, d.Category, d.Detail)
				}
				// Emit skip progress BEFORE appending cp.Result to c.report.Stores so
				// progressSnapshot includes cp.Result once (matching beginStore's absent-store skip).
				c.emitProgress(ProgressEvent{
					Phase: "skip", Store: name, Detail: "loaded from checkpoint", Result: cp.Result,
				})
				c.report.Stores = append(c.report.Stores, cp.Result)
				return nil
			}
		}
	}
	beforeStores := len(c.report.Stores)
	beforeDiffs := len(c.report.Differences)
	if err := fn(); err != nil {
		return err
	}
	if checkpointsEnabled && len(c.report.Stores) == beforeStores+1 {
		res := c.report.Stores[beforeStores]
		var storeDiffs []Difference
		for _, d := range c.report.Differences[beforeDiffs:] {
			if equalStoreName(d.Store, res.Name) {
				storeDiffs = append(storeDiffs, d)
			}
		}
		fp, err := meta.fingerprint()
		if err != nil {
			return err
		}
		if err := saveStoreCheckpoint(c.opts.CheckpointDir, storeCheckpoint{
			Version:              storeCheckpointVersion,
			Fingerprint:          fp,
			Meta:                 meta,
			Height:               c.opts.Height,
			GtronHead:            c.report.GtronHead,
			JavaHead:             c.report.JavaHead,
			Result:               res,
			Differences:          storeDiffs,
			DifferencesTruncated: res.Mismatches() > uint64(len(storeDiffs)),
		}); err != nil {
			return err
		}
	}
	return nil
}

func (c *comparer) reportUnsupportedStateStores(java *JavaStores) error {
	for _, spec := range javaStoreSpecs {
		if !spec.State || spec.Compare {
			continue
		}
		db := java.Store(spec.Name)
		result := StoreResult{Name: spec.Name, Scope: spec.Scope, Present: db != nil}
		started := c.beginStore(result)
		if db != nil {
			progress := c.newProgressCounter(&result, "counting unsupported java rows")
			it := db.NewIterator(nil, nil)
			for it.Next() {
				progress.Add(1)
				result.Skipped++
			}
			err := it.Error()
			it.Release()
			if err != nil {
				return fmt.Errorf("enumerate unsupported java-tron state store %q: %w", spec.Name, err)
			}
		}
		c.report.Stores = append(c.report.Stores, result)
		c.finishStore(result, started)
	}
	return nil
}

func (c *comparer) auditJavaStoreCoverage(java *JavaStores) {
	for _, discovered := range java.Discovered() {
		spec, ok := javaStoreSpecByName(discovered)
		if !ok {
			c.report.UnclassifiedStores = append(c.report.UnclassifiedStores, discovered)
			continue
		}
		if spec.State && !spec.Compare {
			c.report.UnsupportedStateStores = append(c.report.UnsupportedStateStores, spec.Name)
		}
		if !spec.State {
			c.report.ExcludedStores = append(c.report.ExcludedStores, spec.Name+" ("+spec.Scope+")")
		}
	}
}

func (c *comparer) finalizeStateCoverage(java *JavaStores) {
	reported := make(map[string]bool)
	for _, result := range c.report.Stores {
		reported[result.Name] = true
	}
	for _, spec := range javaStoreSpecs {
		if !spec.State || !spec.Compare || java.Store(spec.Name) == nil {
			continue
		}
		if !reported[spec.Name] {
			c.report.UnsupportedStateStores = append(c.report.UnsupportedStateStores, spec.Name+" (adapter not run)")
		}
	}
	sort.Strings(c.report.UnsupportedStateStores)
	sort.Strings(c.report.UnclassifiedStores)
	sort.Strings(c.report.ExcludedStores)
	c.report.StateCoverageComplete = len(c.report.UnsupportedStateStores) == 0 && len(c.report.UnclassifiedStores) == 0
}

// ReadGtronHead returns the current canonical block height from gtron chaindata/chainDB.
func ReadGtronHead(db ethdb.KeyValueStore, chainDB *rawdb.ChainDB) (uint64, error) {
	hash := rawdb.ReadHeadBlockHash(db)
	if hash == (tcommon.Hash{}) {
		return 0, errors.New("gtron head hash is missing")
	}
	if chainDB == nil {
		chainDB = rawdb.NewChainDB(db, rawdb.NoopAncient{})
	}
	num := rawdb.ReadBlockNumber(chainDB, hash)
	if num == nil {
		// Fallback to derived DP header number when head block hash lookup relies on ancient.
		if raw := rawdb.ReadDynamicProperty(db, "latest_block_header_number"); len(raw) == 8 {
			return binary.BigEndian.Uint64(raw), nil
		}
		return 0, fmt.Errorf("gtron head number missing for hash %x", hash)
	}
	return *num, nil
}

// ReadJavaHead returns latest_block_header_number from java-tron's properties store.
func ReadJavaHead(db ethdb.KeyValueStore) (uint64, error) {
	it := db.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		if normalizePropertyKey(it.Key()) != "latest_block_header_number" {
			continue
		}
		if len(it.Value()) != 8 {
			return 0, fmt.Errorf("java latest_block_header_number has %d bytes, want 8", len(it.Value()))
		}
		return binary.BigEndian.Uint64(it.Value()), nil
	}
	if err := it.Error(); err != nil {
		return 0, err
	}
	return 0, errors.New("java properties/latest_block_header_number is missing")
}

func (c *comparer) compareBlock(gtron ethdb.KeyValueStore, java *JavaStores) error {
	r := StoreResult{Name: "block", Scope: "chain", Present: true}
	defer c.trackStore(&r)()
	chainDB := c.chain
	if chainDB == nil {
		chainDB = rawdb.NewChainDB(gtron, rawdb.NoopAncient{})
	}
	heights := []uint64{c.opts.Height}
	if c.opts.Height > 0 {
		// Also verify genesis block 0 when present in the Java lite snapshot.
		var zero [8]byte
		has, err := java.BlockIndex.Has(zero[:])
		if err != nil {
			return fmt.Errorf("check java genesis block-index presence: %w", err)
		}
		if has {
			heights = []uint64{0, c.opts.Height}
		}
	}
	for _, height := range heights {
		var num [8]byte
		binary.BigEndian.PutUint64(num[:], height)
		javaID, ok, err := readKVStrict(java.BlockIndex, num[:])
		if err != nil {
			return fmt.Errorf("read java block-index %d: %w", height, err)
		}
		if !ok {
			r.MissingJava++
			c.addDiff("block", fmt.Sprint(height), "missing_java", "block-index row missing")
			continue
		}
		javaRaw, ok, err := readKVStrict(java.Block, javaID)
		if err != nil {
			return fmt.Errorf("read java block %d (%x): %w", height, javaID, err)
		}
		if !ok {
			r.MissingJava++
			c.addDiff("block", fmt.Sprint(height), "missing_java", "block row missing for block-index id "+hex.EncodeToString(javaID))
			continue
		}
		gblock, ok, err := rawdb.ReadBlockStrict(chainDB, height)
		if err != nil {
			return fmt.Errorf("read gtron canonical block %d: %w", height, err)
		}
		if !ok || gblock == nil {
			r.MissingGtron++
			c.addDiff("block", fmt.Sprint(height), "missing_gtron", "canonical block row missing")
			continue
		}
		var jblock corepb.Block
		if err := proto.Unmarshal(javaRaw, &jblock); err != nil {
			r.Invalid++
			c.addDiff("block", fmt.Sprint(height), "invalid_java", err.Error())
			continue
		}
		r.Compared++
		if proto.Equal(gblock.Proto(), &jblock) && bytes.Equal(gblock.Hash().Bytes(), javaID) {
			r.Equal++
			continue
		}
		r.Different++
		c.addProtoDiff("block", fmt.Sprint(height), &jblock, gblock.Proto())
	}
	return nil
}

type strictForkStatsStore struct {
	sdb *state.StateDB
	err error
}

func (s *strictForkStatsStore) ReadForkStats(version int32) []byte {
	data, ok, err := s.sdb.GetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemForkVote, rawdb.ForkStatsStateKey(version))
	if err != nil {
		if s.err == nil {
			s.err = fmt.Errorf("read gtron fork stats %d: %w", version, err)
		}
		return nil
	}
	if err := s.sdb.Error(); err != nil {
		if s.err == nil {
			s.err = fmt.Errorf("compare gtron properties state: %w", err)
		}
		return nil
	}
	if !ok {
		return nil
	}
	return data
}

func (s *strictForkStatsStore) WriteForkStats(int32, []byte) {}

// deprecatedJavaLegacyProperties lists the exact 7 keys removed from java-tron's
// DynamicPropertiesStore in commit 686e461d08 (2018-07-10). Modern java-tron
// never writes or reads them, but in-place-upgraded 2018 mainnet snapshots still
// retain those dead rows on disk. Any unknown property outside this explicit
// allowlist MUST remain a missing_gtron mismatch.
var deprecatedJavaLegacyProperties = map[string]struct{}{
	"block_filled_slots_number":         {},
	"block_net_usage":                   {},
	"max_frozen_number":                 {},
	"max_vote_number":                   {},
	"non_existent_account_transfer_min": {},
	"single_repeat":                     {},
	"vote_reward_rate":                  {},
}

type singleVersionForkStatsStore struct {
	version int32
	stats   []byte
}

func (s *singleVersionForkStatsStore) ReadForkStats(version int32) []byte {
	if version == s.version {
		return s.stats
	}
	return nil
}

func (s *singleVersionForkStatsStore) WriteForkStats(int32, []byte) {}

func isValidForkStatsBitmap(stats []byte) bool {
	if len(stats) == 0 {
		return false
	}
	for _, b := range stats {
		if b != forks.VoteDowngrade && b != forks.VoteUpgrade {
			return false
		}
	}
	return true
}

// allowLegacyMainnetStats reports whether pre-v3.7 Mainnet non-consensus
// statistic drift (witness.totalMissed from pre-v3.7 Manager.java and
// BLOCK_FILLED_SLOTS_INDEX historical ring-cursor offset) is normalized.
// Strictly scoped to mainnet when StrictLegacyStats is false; Nile, unknown/dev
// chains, and --strict-legacy-stats remain raw-strict.
func (c *comparer) allowLegacyMainnetStats() bool {
	return !c.opts.StrictLegacyStats && c.report != nil && c.report.Network == "mainnet"
}

// forkVersionBitmapsEquivalentPassed reports whether differing fork_version_<V>
// vote bitmaps are semantically equivalent because version V has already passed
// activation on both sides. Pre-v4.7.2 java-tron (before commit 25df6605ab,
// 2023-05-25) kept recording votes until 27/27 slots upgraded, whereas modern
// java-tron and go-tron stop recording votes once pass(V) reaches quorum and
// advances latest_version.
func (c *comparer) forkVersionBitmapsEquivalentPassed(
	version int32,
	javaStats, gtronStats []byte,
	dp *state.DynamicProperties,
) bool {
	if len(javaStats) == 0 || len(javaStats) != len(gtronStats) {
		return false
	}
	if !isValidForkStatsBitmap(javaStats) || !isValidForkStatsBitmap(gtronStats) {
		return false
	}
	if int64(version) > dp.VersionNumber() {
		return false
	}
	blockNum := int64(c.opts.Height)
	if blockNum == 0 {
		blockNum = dp.LatestBlockHeaderNumber()
	}
	ts := dp.LatestBlockHeaderTimestamp()
	maintInterval := dp.MaintenanceTimeInterval()
	newSingleFC := func(stats []byte) *forks.ForkController {
		fc := forks.NewForkControllerFromStore(&singleVersionForkStatsStore{
			version: version,
			stats:   stats,
		}, c.isNile)
		if c.hasEnergyLimitFork {
			fc.SetEnergyLimitForkBlockNum(c.energyLimitForkBlock)
		}
		return fc
	}
	return newSingleFC(gtronStats).PassAtBlock(version, blockNum, ts, maintInterval) &&
		newSingleFC(javaStats).PassAtBlock(version, blockNum, ts, maintInterval)
}

func decodeFilledSlotsIndex(raw []byte) (int, bool) {
	var v int64
	switch len(raw) {
	case 4:
		v = int64(int32(binary.BigEndian.Uint32(raw)))
	case 8:
		v = int64(binary.BigEndian.Uint64(raw))
	default:
		return 0, false
	}
	if v < 0 || v >= state.BlockFilledSlotsNumber {
		return 0, false
	}
	return int(v), true
}

func rotateFilledSlots(slots []byte, idx int) []byte {
	out := make([]byte, len(slots))
	copy(out, slots[idx:])
	copy(out[len(slots)-idx:], slots[:idx])
	return out
}

func (c *comparer) compareProperties(gtron ethdb.KeyValueStore, sdb *state.StateDB, dp *state.DynamicProperties, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "properties", Scope: "state", Present: true}
	defer c.trackStore(&r)()
	javaKeys := make(map[string][]byte)
	forkStore := &strictForkStatsStore{sdb: sdb}
	forkController := forks.NewForkControllerFromStore(forkStore, c.isNile)
	if c.hasEnergyLimitFork {
		forkController.SetEnergyLimitForkBlockNum(c.energyLimitForkBlock)
	}
	type javaPropertyRow struct {
		rawKey []byte
		name   string
		value  []byte
	}
	var (
		javaRows           []javaPropertyRow
		javaFilledSlots    []byte
		javaFilledSlotsIdx int
		hasJavaFilledIdx   bool
	)
	progress := c.newProgressCounter(&r, "comparing java properties")
	it := java.NewIterator(nil, nil)
	for it.Next() {
		rawKey := append([]byte(nil), it.Key()...)
		name := normalizePropertyKey(rawKey)
		value := normalizeJavaPropertyValue(name, it.Value())
		javaKeys[name] = value
		javaRows = append(javaRows, javaPropertyRow{rawKey: rawKey, name: name, value: value})
		switch name {
		case "block_filled_slots":
			javaFilledSlots = value
		case "block_filled_slots_index":
			javaFilledSlotsIdx, hasJavaFilledIdx = decodeFilledSlotsIndex(value)
		}
	}
	itErr := it.Error()
	it.Release()
	if itErr != nil {
		return itErr
	}

	rawGtronFilledSlots, hasGtronFilledSlots := dp.GetString("block_filled_slots")
	gtronFilledIdx, hasGtronFilledIdx := dp.Get("block_filled_slots_index")
	canRotateFilledSlots := c.allowLegacyMainnetStats() &&
		hasJavaFilledIdx &&
		hasGtronFilledSlots &&
		hasGtronFilledIdx &&
		len(javaFilledSlots) == state.BlockFilledSlotsNumber &&
		len(rawGtronFilledSlots) == state.BlockFilledSlotsNumber &&
		gtronFilledIdx >= 0 && gtronFilledIdx < state.BlockFilledSlotsNumber
	filledSlotsRotatedMatch := canRotateFilledSlots &&
		bytes.Equal(rotateFilledSlots(javaFilledSlots, javaFilledSlotsIdx), rotateFilledSlots([]byte(rawGtronFilledSlots), int(gtronFilledIdx)))

	for _, row := range javaRows {
		progress.Add(1)
		name := row.name
		value := row.value
		var want []byte
		switch {
		case name == "latest_block_header_hash":
			want = dp.LatestBlockHeaderHash().Bytes()
		case strings.HasPrefix(name, "fork_version_"):
			version, err := strconv.ParseInt(strings.TrimPrefix(name, "fork_version_"), 10, 32)
			if err != nil {
				r.Invalid++
				c.addDiff("properties", printableKey(row.rawKey), "invalid_java", "invalid fork version property name")
				continue
			}
			want = forkStore.ReadForkStats(int32(version))
			if forkStore.err != nil {
				return forkStore.err
			}
			if want == nil {
				r.MissingGtron++
				c.addDiff("properties", printableKey(row.rawKey), "missing_gtron", "rooted fork-version bitmap not found")
				continue
			}
			r.Compared++
			if bytes.Equal(value, want) {
				r.Equal++
				continue
			}
			if c.forkVersionBitmapsEquivalentPassed(int32(version), value, want, dp) {
				r.Equal++
			} else {
				r.Different++
				c.addByteDiff("properties", printableKey(row.rawKey), value, want)
			}
			continue
		case strings.HasPrefix(name, "fork_controller"):
			version, err := strconv.ParseInt(strings.TrimPrefix(name, "fork_controller"), 10, 32)
			if err != nil {
				r.Invalid++
				c.addDiff("properties", printableKey(row.rawKey), "invalid_java", "invalid fork-controller property name")
				continue
			}
			passed := forkController.PassAtBlock(int32(version), int64(c.opts.Height), dp.LatestBlockHeaderTimestamp(), dp.MaintenanceTimeInterval())
			if forkStore.err != nil {
				return forkStore.err
			}
			want = []byte(strconv.FormatBool(passed))
		default:
			if v, ok := dp.Get(name); ok {
				switch len(value) {
				case 4:
					if v < math.MinInt32 || v > math.MaxInt32 {
						r.Compared++
						r.Different++
						c.addDiff("properties", printableKey(row.rawKey), "different",
							fmt.Sprintf("java=%d gtron=%d outside int32 range", int32(binary.BigEndian.Uint32(value)), v))
						continue
					}
					want = make([]byte, 4)
					binary.BigEndian.PutUint32(want, uint32(v))
				case 8:
					want = make([]byte, 8)
					binary.BigEndian.PutUint64(want, uint64(v))
				default:
					r.Invalid++
					c.addDiff("properties", printableKey(row.rawKey), "invalid_java", fmt.Sprintf("numeric property value has %d bytes, want 4 or 8", len(value)))
					continue
				}
			} else if v, ok := dp.GetString(name); ok {
				want = []byte(v)
			} else if _, deprecated := deprecatedJavaLegacyProperties[name]; deprecated {
				r.Skipped++
				continue
			} else {
				r.MissingGtron++
				c.addDiff("properties", printableKey(row.rawKey), "missing_gtron", "java dynamic property is not implemented by gtron")
				continue
			}
		}
		if name == "block_filled_slots" && canRotateFilledSlots {
			javaRot := rotateFilledSlots(value, javaFilledSlotsIdx)
			gtronRot := rotateFilledSlots(want, int(gtronFilledIdx))
			r.Compared++
			if bytes.Equal(javaRot, gtronRot) {
				r.Equal++
			} else {
				r.Different++
				c.addByteDiff("properties", printableKey(row.rawKey), javaRot, gtronRot)
			}
			continue
		}
		if name == "block_filled_slots_index" && !bytes.Equal(value, want) && filledSlotsRotatedMatch {
			r.Skipped++
			continue
		}
		r.Compared++
		if bytes.Equal(value, want) {
			r.Equal++
		} else {
			r.Different++
			c.addByteDiff("properties", printableKey(row.rawKey), value, want)
		}
	}
	// Reverse-check only values that are actually persisted. DynamicProperties
	// contains a full defaults table, but a default that was never written is
	// not a gtron-only state row.
	gtronKeys := make(map[string]struct{})
	if err := sdb.IterateAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, nil,
		func(key, _ []byte) (bool, error) {
			gtronKeys[string(key)] = struct{}{}
			return true, nil
		}); err != nil {
		if sdb.Error() != nil {
			return fmt.Errorf("compare gtron properties state: %w", err)
		}
		return err
	}
	if err := rawdb.IterateDynamicPropertiesStrict(gtron, func(name string, _ []byte) error {
		gtronKeys[name] = struct{}{}
		return nil
	}); err != nil {
		return fmt.Errorf("iterate gtron dynamic properties: %w", err)
	}
	var (
		genesisRecipe    *params.Genesis
		hasGenesisRecipe bool
	)
	if c.report != nil && c.report.Network == "unknown" {
		var err error
		genesisRecipe, hasGenesisRecipe, err = loadStateGenesisRecipe(gtron)
		if err != nil {
			return err
		}
	}
	for name := range gtronKeys {
		// block_hash_history_installed is a gtron-internal TIP-2935 installation
		// sentinel; Java derives installation by checking contract/code presence
		// at 410000f90827f1c53a10cb7a02335b175320002935 (verified in account/code/storage-row).
		if name == "block_hash_history_installed" {
			r.Skipped++
			continue
		}
		if _, ok := javaKeys[name]; !ok {
			if c.isCustomGenesisLazyCommitteeSeed(name, dp, genesisRecipe, hasGenesisRecipe) {
				r.Skipped++
				continue
			}
			r.MissingJava++
			c.addDiff("properties", name, "missing_java", "persisted gtron property has no normalized java key")
		}
	}
	if err := sdb.Error(); err != nil {
		return fmt.Errorf("compare gtron properties state: %w", err)
	}
	return nil
}

// javaLazyCommitteeConfigProperties lists DynamicPropertiesStore getters in
// java-tron that fall back directly to CommonParameter.getInstance().get*()
// without persisting an initial genesis row in DynamicPropertiesStore.init()
// until an on-chain governance proposal calls save*(). On custom/private
// genesis chains, gtron materializes genesis.DynamicProperties into state so
// subsequent restarts remain self-contained without --genesis.
var javaLazyCommitteeConfigProperties = map[string]struct{}{
	"allow_cancel_all_unfreeze_v2": {},
	"allow_energy_adjustment":      {},
	"allow_old_reward_opt":         {},
	"allow_strict_math":            {},
	"allow_tvm_blob":               {},
	"allow_tvm_cancun":             {},
	"allow_tvm_shanghai":           {},
	"consensus_logic_optimization": {},
	"max_create_account_tx_size":   {},
	"proposal_expire_time":         {},
}

func loadStateGenesisRecipe(gtron ethdb.KeyValueStore) (*params.Genesis, bool, error) {
	if gtron == nil {
		return nil, false, nil
	}
	_, raw, present, err := rawdb.ReadStateGenesisRecipe(gtron)
	if err != nil {
		return nil, false, fmt.Errorf("read gtron genesis recipe: %w", err)
	}
	if !present || len(raw) == 0 {
		return nil, false, nil
	}
	var gen params.Genesis
	if err := json.Unmarshal(raw, &gen); err != nil {
		return nil, false, fmt.Errorf("decode gtron genesis recipe: %w", err)
	}
	return &gen, true, nil
}

func (c *comparer) isCustomGenesisLazyCommitteeSeed(name string, dp *state.DynamicProperties, recipe *params.Genesis, hasRecipe bool) bool {
	if c.report == nil || c.report.Network != "unknown" || !hasRecipe || recipe == nil || len(recipe.DynamicProperties) == 0 {
		return false
	}
	if _, lazy := javaLazyCommitteeConfigProperties[name]; !lazy {
		return false
	}
	seedVal, ok := recipe.DynamicProperties[name]
	if !ok {
		found := false
		for k, v := range recipe.DynamicProperties {
			if normalizePropertyKey([]byte(k)) == name {
				seedVal = v
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	curVal, ok := dp.Get(name)
	return ok && curVal == seedVal
}

func expectedJavaGenesisEmptyAccountIDOwner(gtron ethdb.KeyValueStore) (tcommon.Address, bool, error) {
	recipe, ok, err := loadStateGenesisRecipe(gtron)
	if err != nil {
		return tcommon.Address{}, false, err
	}
	if ok && recipe != nil && len(recipe.Accounts) > 0 {
		last := recipe.Accounts[len(recipe.Accounts)-1].Address
		if last != (tcommon.Address{}) {
			return last, true, nil
		}
	}
	if gtron != nil {
		bh, present, err := rawdb.ReadGenesisBlackholeAddressStrict(gtron)
		if err != nil {
			return tcommon.Address{}, false, fmt.Errorf("read gtron genesis blackhole address: %w", err)
		}
		if present && bh != (tcommon.Address{}) {
			return bh, true, nil
		}
	}
	return tcommon.Address{}, false, nil
}

type accountComparisonKind uint8

const (
	accountEqual accountComparisonKind = iota
	accountDifferent
	accountMissingGtron
	accountInvalidJava
	accountInvalidGtron
	accountSkipped
)

type accountComparisonResult struct {
	slot   int
	kind   accountComparisonKind
	key    string
	detail string
	want   *corepb.Account
	got    *corepb.Account
}

func (c *comparer) compareAccounts(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "account", Scope: "state", Present: true}
	defer c.trackStore(&r)()

	workers := c.workerCount()
	stage := fmt.Sprintf("streaming 3-way account merge-join (workers=%d, shards=256)", workers)
	c.emitProgress(ProgressEvent{Phase: "info", Store: r.Name, Detail: stage})
	progress := c.newProgressCounter(&r, stage)

	var (
		mu       sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
	}
	hasErr := func() bool {
		mu.Lock()
		failed := firstErr != nil
		mu.Unlock()
		return failed
	}

	recordCanonical := func(res accountComparisonResult) {
		mu.Lock()
		progress.Add(1)
		switch res.kind {
		case accountEqual:
			r.Compared++
			r.Equal++
		case accountDifferent:
			r.Compared++
			r.Different++
			c.addProtoDiff("account", res.key, res.want, res.got)
		case accountMissingGtron:
			r.MissingGtron++
			c.addDiff("account", res.key, "missing_gtron", res.detail)
		case accountInvalidJava:
			r.Invalid++
			c.addDiff("account", res.key, "invalid_java", res.detail)
		case accountInvalidGtron:
			r.Invalid++
			c.addDiff("account", res.key, "invalid_gtron", res.detail)
		}
		mu.Unlock()
	}

	// Sweep any non-0x41 Java keys (empty on mainnet; preserves exact behavior for
	// synthetic tests or malformed keys outside the 0x41 TRON address space).
	if err := c.compareNonMainnetPrefixJavaAccounts(gtron, java, recordCanonical); err != nil {
		return err
	}

	shards := make(chan byte, 256)
	for b := 0; b < 256; b++ {
		shards <- byte(b)
	}
	close(shards)

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			var (
				sdb           *state.StateDB
				fallbackCount int
				rows          []state.StreamAccountKVRow
				arena         []byte
			)
			ensureStateDB := func() (*state.StateDB, error) {
				if sdb != nil && fallbackCount < 1024 && sdb.Error() == nil {
					fallbackCount++
					return sdb, nil
				}
				var err error
				sdb, err = c.newStateDB(gtron)
				fallbackCount = 1
				return sdb, err
			}
			runFallback := func(key, rawValue []byte) {
				db, err := ensureStateDB()
				if err != nil {
					recordCanonical(accountComparisonResult{kind: accountInvalidGtron, key: printableKey(key), detail: err.Error()})
					return
				}
				recordCanonical(compareAccountCanonical(db, key, rawValue))
			}

			for shard := range shards {
				if hasErr() {
					return
				}
				if err := c.compareAccountShard(shard, gtron, java, &rows, &arena, runFallback, func(eq, total uint64) {
					mu.Lock()
					r.Compared += eq
					r.Equal += eq
					progress.Add(total)
					mu.Unlock()
				}, func(ownerHex string) {
					mu.Lock()
					r.MissingJava++
					c.addDiff("account", ownerHex, "missing_java", "gtron latest account has no java account row")
					progress.Add(1)
					mu.Unlock()
				}); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func compareAccountCanonical(sdb *state.StateDB, key, rawValue []byte) accountComparisonResult {
	var want corepb.Account
	if uErr := proto.Unmarshal(rawValue, &want); uErr != nil {
		return accountComparisonResult{kind: accountInvalidJava, key: printableKey(key), detail: uErr.Error()}
	}
	addr := tcommon.BytesToAddress(want.Address)
	keyHex := hex.EncodeToString(addr.Bytes())
	got := sdb.GetAccount(addr)
	if err := sdb.Error(); err != nil {
		return accountComparisonResult{kind: accountInvalidGtron, key: keyHex, detail: err.Error()}
	}
	if got == nil {
		return accountComparisonResult{kind: accountMissingGtron, key: keyHex, detail: "account not found"}
	}
	javaAccount, gtronAccount := normalizeAccountPairForStoreComparison(&want, got.Proto())
	if proto.Equal(javaAccount, gtronAccount) {
		return accountComparisonResult{kind: accountEqual, key: keyHex}
	}
	return accountComparisonResult{kind: accountDifferent, key: keyHex, want: javaAccount, got: gtronAccount}
}

func (c *comparer) compareNonMainnetPrefixJavaAccounts(
	gtron ethdb.KeyValueStore,
	java ethdb.KeyValueStore,
	record func(accountComparisonResult),
) error {
	var sdb *state.StateDB
	ensureDB := func() (*state.StateDB, error) {
		if sdb != nil && sdb.Error() == nil {
			return sdb, nil
		}
		var err error
		sdb, err = c.newStateDB(gtron)
		return sdb, err
	}
	handle := func(key, val []byte) {
		db, err := ensureDB()
		if err != nil {
			record(accountComparisonResult{kind: accountInvalidGtron, key: printableKey(key), detail: err.Error()})
			return
		}
		record(compareAccountCanonical(db, key, val))
	}

	// Keys strictly before 0x41.
	itLow := java.NewIterator(nil, nil)
	for itLow.Next() {
		k := itLow.Key()
		if len(k) > 0 && k[0] >= tcommon.AddressPrefixMainnet {
			break
		}
		handle(k, itLow.Value())
	}
	lowErr := itLow.Error()
	itLow.Release()
	if lowErr != nil {
		return lowErr
	}

	// Exact 1-byte key [0x41] (not covered by 2-byte [0x41, shard] iterators).
	if raw, err := java.Get([]byte{tcommon.AddressPrefixMainnet}); err == nil {
		handle([]byte{tcommon.AddressPrefixMainnet}, raw)
	}

	// Keys strictly after 0x41 (starting at 0x42).
	itHigh := java.NewIterator(nil, []byte{tcommon.AddressPrefixMainnet + 1})
	for itHigh.Next() {
		handle(itHigh.Key(), itHigh.Value())
	}
	highErr := itHigh.Error()
	itHigh.Release()
	return highErr
}

func (c *comparer) compareAccountShard(
	shard byte,
	gtron ethdb.KeyValueStore,
	java ethdb.KeyValueStore,
	rowsBuf *[]state.StreamAccountKVRow,
	arenaBuf *[]byte,
	runFallback func(key, rawValue []byte),
	flushEqual func(eq, total uint64),
	recordMissingJava func(ownerHex string),
) error {
	javaIt := java.NewIterator([]byte{tcommon.AddressPrefixMainnet, shard}, nil)
	defer javaIt.Release()
	accIt := rawdb.NewStateAccountLatestIterator(gtron, []byte{shard})
	defer accIt.Release()
	kvIt := rawdb.NewStateKVLatestOwnerPrefixIterator(gtron, []byte{shard})
	defer kvIt.Release()

	var (
		javaOK bool
		javaID tcommon.AccountID

		accOK bool
		accID tcommon.AccountID

		kvOK         bool
		kvID         tcommon.AccountID
		kvGen        uint64
		kvDomain     kvdomains.KVDomain
		kvLogicalKey []byte
	)

	javaAdvance := func() {
		for {
			if !javaIt.Next() {
				javaOK = false
				return
			}
			k := javaIt.Key()
			if len(k) != tcommon.AddressLength || k[0] != tcommon.AddressPrefixMainnet {
				runFallback(k, javaIt.Value())
				continue
			}
			copy(javaID[:], k[1:])
			javaOK = true
			return
		}
	}
	accAdvance := func() {
		for {
			if !accIt.Next() {
				accOK = false
				return
			}
			id, ok := rawdb.ParseStateAccountLatestKey(accIt.Key())
			if !ok {
				continue
			}
			accID = id
			accOK = true
			return
		}
	}
	kvAdvance := func() {
		for {
			if !kvIt.Next() {
				kvOK = false
				return
			}
			id, gen, domain, logicalKey, ok := rawdb.ParseStateKVLatestKeyNoCopy(kvIt.Key())
			if !ok {
				continue
			}
			kvID = id
			kvGen = gen
			kvDomain = domain
			kvLogicalKey = logicalKey
			kvOK = true
			return
		}
	}

	javaAdvance()
	accAdvance()
	kvAdvance()

	const flushBatch = 4096
	var pendingEq, pendingRows uint64
	flushPending := func() {
		if pendingEq > 0 || pendingRows > 0 {
			flushEqual(pendingEq, pendingRows)
			pendingEq = 0
			pendingRows = 0
		}
	}
	defer flushPending()

	for javaOK || accOK {
		var cmp int
		switch {
		case javaOK && accOK:
			cmp = bytes.Compare(javaID[:], accID[:])
		case javaOK:
			cmp = -1
		default:
			cmp = 1
		}

		if cmp < 0 {
			// Present in Java, absent in gtron's state-account-latest table.
			// Re-verify through canonical StateDB path before reporting missing_gtron.
			flushPending()
			runFallback(javaIt.Key(), javaIt.Value())
			javaAdvance()
			continue
		}
		if cmp > 0 {
			if c.opts.ReverseAccounts {
				owner := accID.Address(tcommon.AddressPrefixMainnet)
				if !tcommon.IsSystemAccount(owner) {
					has, err := java.Has(owner.Bytes())
					if err != nil {
						return err
					}
					if !has {
						flushPending()
						recordMissingJava(hex.EncodeToString(owner.Bytes()))
					} else {
						pendingRows++
					}
				} else {
					pendingRows++
				}
				if pendingRows >= flushBatch {
					flushPending()
				}
			}
			accAdvance()
			continue
		}

		// cmp == 0: present in both Java and gtron.
		rawJavaVal := javaIt.Value()
		var want corepb.Account
		if uErr := proto.Unmarshal(rawJavaVal, &want); uErr != nil {
			flushPending()
			runFallback(javaIt.Key(), rawJavaVal)
			javaAdvance()
			accAdvance()
			continue
		}
		owner := accID.Address(tcommon.AddressPrefixMainnet)
		if !bytes.Equal(want.Address, owner.Bytes()) {
			flushPending()
			runFallback(javaIt.Key(), rawJavaVal)
			javaAdvance()
			accAdvance()
			continue
		}

		gtronPB, gen, decErr := state.DecodeStateAccountCore(owner, accIt.Value())

		// Advance KV stream up to and across accID.
		for kvOK && bytes.Compare(kvID[:], accID[:]) < 0 {
			kvAdvance()
		}
		rows := (*rowsBuf)[:0]
		arena := (*arenaBuf)[:0]
		skipAssets := want.AssetOptimized
		var kvErr error
		for kvOK && kvID == accID {
			if decErr == nil && kvErr == nil && kvGen == gen &&
				kvDomain >= kvdomains.AccountPermissionAux && kvDomain <= kvdomains.AccountTronPowerAux &&
				!(skipAssets && (kvDomain == kvdomains.AccountAsset || kvDomain == kvdomains.AccountAssetV2)) {
				val, err := rawdb.DecodeStateKVLatestValueNoCopy(kvIt.Value())
				if err != nil {
					kvErr = err
				} else {
					kStart := len(arena)
					arena = append(arena, kvLogicalKey...)
					vStart := len(arena)
					arena = append(arena, val...)
					rows = append(rows, state.StreamAccountKVRow{
						Domain: kvDomain,
						Key:    arena[kStart:vStart],
						Value:  arena[vStart:],
					})
				}
			}
			kvAdvance()
		}

		matched := false
		if decErr == nil && kvErr == nil {
			if applyErr := state.ApplyStateAccountSplitDomains(gtronPB, rows, skipAssets); applyErr == nil {
				normalizeAccountPairInPlace(&want, gtronPB)
				matched = proto.Equal(&want, gtronPB)
			}
		}

		if cap(arena) > 64<<10 {
			arena = nil
		}
		if cap(rows) > 1024 {
			rows = nil
		}
		*rowsBuf = rows[:0]
		*arenaBuf = arena[:0]

		if matched {
			pendingEq++
			pendingRows++
			if pendingRows >= flushBatch {
				flushPending()
			}
		} else {
			// Canonical safety-belt re-verification before recording any diff or error.
			flushPending()
			runFallback(javaIt.Key(), rawJavaVal)
		}

		javaAdvance()
		accAdvance()
	}

	return errors.Join(javaIt.Error(), accIt.Error(), kvIt.Error())
}

// normalizeAccountPairInPlace applies normalizeAccountPairForStoreComparison's
// exact rules without cloning, for freshly unmarshaled comparison objects.
func normalizeAccountPairInPlace(j, g *corepb.Account) {
	if j.AssetOptimized {
		j.Asset = nil
		j.AssetV2 = nil
		g.Asset = nil
		g.AssetV2 = nil
		j.AssetOptimized = false
		g.AssetOptimized = false
	}
	if j.AccountResource != nil && proto.Equal(j.AccountResource, &corepb.Account_AccountResource{}) {
		j.AccountResource = nil
	}
	if g.AccountResource != nil && proto.Equal(g.AccountResource, &corepb.Account_AccountResource{}) {
		g.AccountResource = nil
	}
}

// normalizeAccountPairForStoreComparison strips inline asset maps ONLY when
// java-tron actually moved them out to AccountAssetStore (AssetOptimized=true).
// Unoptimized accounts retain inline Asset/AssetV2 so their TRC10 balances are
// verified directly inside the account comparison.
func normalizeAccountPairForStoreComparison(javaAccount, gtronAccount *corepb.Account) (*corepb.Account, *corepb.Account) {
	j := proto.Clone(javaAccount).(*corepb.Account)
	g := proto.Clone(gtronAccount).(*corepb.Account)
	if j.AssetOptimized {
		j.Asset = nil
		j.AssetV2 = nil
		g.Asset = nil
		g.AssetV2 = nil
		j.AssetOptimized = false
		g.AssetOptimized = false
	}
	if j.AccountResource != nil && proto.Equal(j.AccountResource, &corepb.Account_AccountResource{}) {
		j.AccountResource = nil
	}
	if g.AccountResource != nil && proto.Equal(g.AccountResource, &corepb.Account_AccountResource{}) {
		g.AccountResource = nil
	}
	return j, g
}

// java-tron's account-asset optimization moves both asset maps out of the
// Account protobuf and sets AssetOptimized. Retained for compatibility callers.
func normalizeAccountForStoreComparison(account *corepb.Account) *corepb.Account {
	cloned := proto.Clone(account).(*corepb.Account)
	cloned.Asset = nil
	cloned.AssetV2 = nil
	cloned.AssetOptimized = false
	if cloned.AccountResource != nil && proto.Equal(cloned.AccountResource, &corepb.Account_AccountResource{}) {
		cloned.AccountResource = nil
	}
	return cloned
}

func witnessEqualIgnoringTotalMissed(java, gtron *corepb.Witness) bool {
	jCopy := proto.Clone(java).(*corepb.Witness)
	gCopy := proto.Clone(gtron).(*corepb.Witness)
	jCopy.TotalMissed = 0
	gCopy.TotalMissed = 0
	return proto.Equal(jCopy, gCopy)
}

func (c *comparer) compareWitnesses(gtron ethdb.KeyValueStore, sdb *state.StateDB, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "witness", Scope: "state", Present: true}
	defer c.trackStore(&r)()
	ignoreTotalMissed := c.allowLegacyMainnetStats()
	progress := c.newProgressCounter(&r, "comparing java witnesses")
	it := java.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		progress.Add(1)
		var want corepb.Witness
		if err := proto.Unmarshal(it.Value(), &want); err != nil {
			r.Invalid++
			c.addDiff("witness", printableKey(it.Key()), "invalid_java", err.Error())
			continue
		}
		addr := tcommon.BytesToAddress(want.Address)
		got := sdb.GetWitness(addr)
		if got == nil {
			if err := sdb.Error(); err != nil {
				return fmt.Errorf("compare gtron witness state: %w", err)
			}
			r.MissingGtron++
			c.addDiff("witness", hex.EncodeToString(addr.Bytes()), "missing_gtron", "witness not found")
			continue
		}
		r.Compared++
		if proto.Equal(&want, got.Proto()) || (ignoreTotalMissed && witnessEqualIgnoringTotalMissed(&want, got.Proto())) {
			r.Equal++
		} else {
			r.Different++
			c.addProtoDiff("witness", hex.EncodeToString(addr.Bytes()), &want, got.Proto())
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	if err := sdb.Error(); err != nil {
		return fmt.Errorf("compare gtron witness state: %w", err)
	}
	if !c.opts.ReverseStores {
		return nil
	}
	witnessIndex, _, err := sdb.ReadWitnessIndexStrict()
	if err != nil {
		return fmt.Errorf("read gtron witness index: %w", err)
	}
	for _, addr := range witnessIndex {
		has, err := java.Has(addr.Bytes())
		if err != nil {
			return err
		}
		if !has {
			r.MissingJava++
			c.addDiff("witness", hex.EncodeToString(addr.Bytes()), "missing_java", "gtron witness index entry has no java witness row")
		}
	}
	return nil
}

type contractComparisonKind uint8

const (
	contractEqual contractComparisonKind = iota
	contractDifferent
	contractMissingGtron
	contractInvalidJavaKey
	contractInvalidJava
	contractInvalidGtron
)

type contractComparisonJob struct {
	slot  int
	key   []byte
	value []byte
}

type contractComparisonResult struct {
	slot   int
	kind   contractComparisonKind
	key    string
	detail string
	want   *contractpb.SmartContract
	got    *contractpb.SmartContract
}

func (c *comparer) workerCount() int {
	workers := c.opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
	}
	if workers < 1 {
		return 1
	}
	if workers > 64 {
		return 64
	}
	return workers
}

func compareContractJob(gtron ethdb.KeyValueStore, job contractComparisonJob) contractComparisonResult {
	result := contractComparisonResult{slot: job.slot, key: hex.EncodeToString(job.key)}
	if len(job.key) != tcommon.AddressLength {
		result.kind = contractInvalidJavaKey
		result.key = printableKey(job.key)
		result.detail = fmt.Sprintf("contract address is %d bytes, want %d", len(job.key), tcommon.AddressLength)
		return result
	}
	addr := tcommon.BytesToAddress(job.key)
	gotRaw, ok, err := state.ReadCommittedContractMetadataBytes(gtron, addr)
	if err != nil {
		result.kind = contractInvalidGtron
		result.detail = err.Error()
		return result
	}
	if ok && bytes.Equal(job.value, gotRaw) {
		result.kind = contractEqual
		return result
	}

	want := new(contractpb.SmartContract)
	if err := proto.Unmarshal(job.value, want); err != nil {
		result.kind = contractInvalidJava
		result.detail = err.Error()
		return result
	}
	if !ok {
		result.kind = contractMissingGtron
		result.detail = "contract metadata not found"
		return result
	}
	got := new(contractpb.SmartContract)
	if err := proto.Unmarshal(gotRaw, got); err != nil {
		result.kind = contractInvalidGtron
		result.detail = err.Error()
		return result
	}
	// java-tron 4.8.2.4 distinguishes absent SmartContract.code_hash (pre-Constantinople,
	// TIP-2935 BlockHashHistory, or post-proposal-102 empty-code contracts) from cached
	// Keccak256(code). When gtron already persisted CodeHash in ContractMetadata, or when
	// Java itself left CodeHash empty, compare them directly without overwriting. Only
	// project from StateAccountV3.CodeHash when Java has a non-empty CodeHash and gtron
	// has not materialized inline CodeHash (contracts synced before cacheContractCodeHash).
	if len(got.CodeHash) == 0 && len(want.CodeHash) > 0 {
		codeHash, accountOK, err := state.ReadCommittedAccountCodeHash(gtron, addr)
		if err != nil {
			result.kind = contractInvalidGtron
			result.detail = err.Error()
			return result
		}
		if !accountOK {
			result.kind = contractInvalidGtron
			result.detail = "contract account envelope not found"
			return result
		}
		if codeHash == (tcommon.Hash{}) {
			got.CodeHash = tcommon.Keccak256(nil).Bytes()
		} else {
			got.CodeHash = codeHash.Bytes()
		}
	}
	want.Abi = nil
	got.Abi = nil
	if proto.Equal(want, got) {
		result.kind = contractEqual
		return result
	}
	result.kind = contractDifferent
	result.want, result.got = want, got
	return result
}

func (c *comparer) applyContractResult(r *StoreResult, result contractComparisonResult) {
	switch result.kind {
	case contractEqual:
		r.Compared++
		r.Equal++
	case contractDifferent:
		r.Compared++
		r.Different++
		c.addProtoDiff("contract", result.key, result.want, result.got)
	case contractMissingGtron:
		r.MissingGtron++
		c.addDiff("contract", result.key, "missing_gtron", result.detail)
	case contractInvalidJavaKey:
		r.Invalid++
		c.addDiff("contract", result.key, "invalid_java_key", result.detail)
	case contractInvalidJava:
		r.Invalid++
		c.addDiff("contract", result.key, "invalid_java", result.detail)
	case contractInvalidGtron:
		r.Invalid++
		c.addDiff("contract", result.key, "invalid_gtron", result.detail)
	}
}

func (c *comparer) compareContracts(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore) error {
	r := StoreResult{Name: "contract", Scope: "state", Present: true}
	defer c.trackStore(&r)()
	workers := c.workerCount()
	batchSize := workers * 32
	stage := fmt.Sprintf("comparing java contracts (raw-byte fast path, workers=%d)", workers)
	c.emitProgress(ProgressEvent{Phase: "info", Store: r.Name, Detail: fmt.Sprintf("contract parallel workers=%d batch_size=%d", workers, batchSize)})
	progress := c.newProgressCounter(&r, stage)

	jobs := make(chan contractComparisonJob, batchSize)
	results := make(chan contractComparisonResult, batchSize)
	var workersWG sync.WaitGroup
	workersWG.Add(workers)
	for range workers {
		go func() {
			defer workersWG.Done()
			for job := range jobs {
				results <- compareContractJob(gtron, job)
			}
		}()
	}
	defer func() {
		close(jobs)
		workersWG.Wait()
	}()

	processBatch := func(batch []contractComparisonJob) {
		for _, job := range batch {
			jobs <- job
		}
		ordered := make([]contractComparisonResult, len(batch))
		for range batch {
			result := <-results
			ordered[result.slot] = result
		}
		for _, result := range ordered {
			progress.Add(1)
			c.applyContractResult(&r, result)
		}
	}

	it := java.NewIterator(nil, nil)
	defer it.Release()
	batch := make([]contractComparisonJob, 0, batchSize)
	for it.Next() {
		batch = append(batch, contractComparisonJob{
			slot: len(batch), key: append([]byte(nil), it.Key()...), value: append([]byte(nil), it.Value()...),
		})
		if len(batch) == batchSize {
			processBatch(batch)
			batch = batch[:0]
		}
	}
	processBatch(batch)
	iterErr := it.Error()
	if iterErr != nil {
		return iterErr
	}
	if !c.opts.ReverseStores {
		return nil
	}
	reverseProgress := c.newProgressCounter(&r, "checking gtron-only contracts")
	var lastOwner tcommon.Address
	var lastGen uint64
	var lastAlive bool
	haveOwner := false
	return state.IterateKVLatestDomainRows(gtron, kvdomains.ContractMetadata, func(row rawdb.StateKVLatestRow) (bool, error) {
		reverseProgress.Add(1)
		if !haveOwner || row.Owner != lastOwner {
			lastOwner, haveOwner = row.Owner, true
			_, alive, err := rawdb.ReadStateAccountLatest(gtron, row.Owner)
			if err != nil {
				return false, err
			}
			lastAlive = alive
			if !alive {
				return true, nil
			}
			gen, ok, err := state.ReadKVGenerationLatest(gtron, row.Owner)
			if err != nil {
				return false, err
			}
			if ok {
				lastGen = gen
			} else {
				lastGen = 0
			}
		}
		if !lastAlive || row.Generation != lastGen {
			return true, nil
		}
		has, err := java.Has(row.Owner.Bytes())
		if err != nil {
			return false, err
		}
		if !has {
			r.MissingJava++
			c.addDiff("contract", hex.EncodeToString(row.Owner.Bytes()), "missing_java", "gtron active ContractMetadata row has no java contract row")
		}
		return true, nil
	})
}

func (c *comparer) compareABIs(gtron ethdb.KeyValueStore, java, javaContracts ethdb.KeyValueStore) error {
	r := StoreResult{Name: "abi", Scope: "state", Present: java != nil}
	defer c.trackStore(&r)()
	if java == nil {
		return nil
	}
	type abiJob struct {
		slot  int
		key   []byte
		value []byte
	}
	type abiResult struct {
		slot   int
		key    string
		kind   accountComparisonKind
		detail string
		want   *contractpb.SmartContract_ABI
		got    *contractpb.SmartContract_ABI
	}
	workers := c.workerCount()
	batchSize := workers * 64
	progress := c.newProgressCounter(&r, fmt.Sprintf("comparing java ABIs (workers=%d)", workers))
	jobs := make(chan abiJob, batchSize)
	results := make(chan abiResult, batchSize)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			const resetEvery = 2048
			sdb, err := c.newStateDB(gtron)
			processed := 0
			for job := range jobs {
				if err != nil {
					results <- abiResult{slot: job.slot, kind: accountInvalidGtron, key: printableKey(job.key), detail: err.Error()}
					continue
				}
				if processed >= resetEvery {
					sdb, err = c.newStateDB(gtron)
					processed = 0
					if err != nil {
						results <- abiResult{slot: job.slot, kind: accountInvalidGtron, key: printableKey(job.key), detail: err.Error()}
						continue
					}
				}
				processed++
				var want contractpb.SmartContract_ABI
				if uErr := proto.Unmarshal(job.value, &want); uErr != nil {
					results <- abiResult{slot: job.slot, kind: accountInvalidJava, key: printableKey(job.key), detail: uErr.Error()}
					continue
				}
				addr := tcommon.BytesToAddress(job.key)
				keyHex := hex.EncodeToString(addr.Bytes())
				got := sdb.ReadContractABI(addr)
				if got == nil {
					if len(want.Entrys) == 0 {
						results <- abiResult{slot: job.slot, kind: accountEqual, key: keyHex}
						continue
					}
					if javaContracts != nil {
						if hasContract, hErr := javaContracts.Has(job.key); hErr == nil && !hasContract {
							results <- abiResult{slot: job.slot, kind: accountSkipped, key: keyHex}
							continue
						}
					}
					results <- abiResult{slot: job.slot, kind: accountMissingGtron, key: keyHex, detail: "contract ABI not found"}
					continue
				}
				if proto.Equal(&want, got) {
					results <- abiResult{slot: job.slot, kind: accountEqual, key: keyHex}
				} else {
					results <- abiResult{slot: job.slot, kind: accountDifferent, key: keyHex, want: &want, got: got}
				}
			}
		}()
	}

	processBatch := func(batch []abiJob) {
		for _, job := range batch {
			jobs <- job
		}
		ordered := make([]abiResult, len(batch))
		for range batch {
			res := <-results
			ordered[res.slot] = res
		}
		for _, res := range ordered {
			progress.Add(1)
			switch res.kind {
			case accountEqual:
				r.Compared++
				r.Equal++
			case accountDifferent:
				r.Compared++
				r.Different++
				c.addProtoDiff("abi", res.key, res.want, res.got)
			case accountMissingGtron:
				r.MissingGtron++
				c.addDiff("abi", res.key, "missing_gtron", res.detail)
			case accountInvalidJava:
				r.Invalid++
				c.addDiff("abi", res.key, "invalid_java", res.detail)
			case accountInvalidGtron:
				r.Invalid++
				c.addDiff("abi", res.key, "invalid_gtron", res.detail)
			case accountSkipped:
				r.Skipped++
			}
		}
	}

	it := java.NewIterator(nil, nil)
	batch := make([]abiJob, 0, batchSize)
	for it.Next() {
		batch = append(batch, abiJob{slot: len(batch), key: append([]byte(nil), it.Key()...), value: append([]byte(nil), it.Value()...)})
		if len(batch) == batchSize {
			processBatch(batch)
			batch = batch[:0]
		}
	}
	processBatch(batch)
	iterErr := it.Error()
	it.Release()
	close(jobs)
	wg.Wait()
	return iterErr
}

func (c *comparer) compareCode(gtron ethdb.KeyValueStore, java ethdb.KeyValueStore) error {
	coldTxNum := c.opts.CodeColdTxNum
	if coldTxNum == 0 {
		coldTxNum = ^uint64(0)
	}
	readCode := func(key []byte) ([]byte, bool, error) {
		if len(key) != tcommon.AddressLength {
			return nil, false, fmt.Errorf("code address is %d bytes, want %d", len(key), tcommon.AddressLength)
		}
		addr := tcommon.BytesToAddress(key)
		codeHash, ok, err := state.ReadCommittedAccountCodeHash(gtron, addr)
		if err != nil || !ok || codeHash == (tcommon.Hash{}) {
			return nil, false, err
		}
		code, present, err := rawdb.ReadStateCodeStrict(gtron, codeHash)
		if err != nil {
			return nil, false, err
		}
		if present && len(code) > 0 {
			return code, true, nil
		}
		if c.opts.CodeColdHistory != nil {
			coldCode, coldOK, coldErr := c.opts.CodeColdHistory.GetCodeAtOrBefore(codeHash, coldTxNum)
			if coldErr != nil {
				return nil, false, coldErr
			}
			if coldOK && len(coldCode) > 0 {
				return coldCode, true, nil
			}
		}
		return nil, false, nil
	}
	if err := c.compareByteStoreParallel("code", "state", java, readCode); err != nil {
		return err
	}
	if !c.opts.ReverseStores || java == nil || len(c.report.Stores) == 0 {
		return nil
	}
	r := &c.report.Stores[len(c.report.Stores)-1]
	if r.Name != "code" {
		return nil
	}
	emptyCodeHash := tcommon.Keccak256(nil)
	reverseProgress := c.newProgressCounter(r, "checking gtron-only contract code")
	return state.IterateAccountLatestRows(gtron, nil, func(owner tcommon.Address, value []byte) (bool, error) {
		reverseProgress.Add(1)
		if tcommon.IsSystemAccount(owner) {
			return true, nil
		}
		env, err := state.DecodeStateAccountV3(value)
		if err != nil {
			return false, err
		}
		if env.CodeHash == (tcommon.Hash{}) || env.CodeHash == emptyCodeHash {
			return true, nil
		}
		has, err := java.Has(owner.Bytes())
		if err != nil {
			return false, err
		}
		if !has {
			r.MissingJava++
			c.addDiff("code", hex.EncodeToString(owner.Bytes()), "missing_java", "gtron account has non-zero CodeHash without java code row")
		}
		return true, nil
	})
}

func normalizePropertyKey(key []byte) string {
	name := strings.ToLower(strings.TrimSpace(string(key)))
	switch name {
	case "total_create_witness_fee":
		return "total_create_witness_cost"
	case "allow_tvm_solidity_059":
		return "allow_tvm_solidity059"
	}
	return name
}

// javaSerializedLongPrefix is the 74-byte Java ObjectOutputStream header for
// java.lang.Long that legacy java-tron versions wrote for MAINTENANCE_TIME_INTERVAL
// ahead of the 8-byte big-endian int64 payload.
var javaSerializedLongPrefix = []byte{
	0xac, 0xed, 0x00, 0x05, 0x73, 0x72, 0x00, 0x0e,
	'j', 'a', 'v', 'a', '.', 'l', 'a', 'n', 'g', '.', 'L', 'o', 'n', 'g',
	0x3b, 0x8b, 0xe4, 0x90, 0xcc, 0x8f, 0x23, 0xdf, 0x02, 0x00, 0x01, 0x4a,
	0x00, 0x05, 'v', 'a', 'l', 'u', 'e', 0x78, 0x72, 0x00, 0x10,
	'j', 'a', 'v', 'a', '.', 'l', 'a', 'n', 'g', '.', 'N', 'u', 'm', 'b', 'e', 'r',
	0x86, 0xac, 0x95, 0x1d, 0x0b, 0x94, 0xe0, 0x8b, 0x02, 0x00, 0x00, 0x78, 0x70,
}

func normalizeJavaPropertyValue(name string, value []byte) []byte {
	if len(value) == len(javaSerializedLongPrefix)+8 && bytes.HasPrefix(value, javaSerializedLongPrefix) {
		return append([]byte(nil), value[len(javaSerializedLongPrefix):]...)
	}
	out := append([]byte(nil), value...)
	if name != "block_filled_slots" {
		return out
	}
	for i, b := range out {
		switch b {
		case '0':
			out[i] = 0
		case '1':
			out[i] = 1
		default:
			return append([]byte(nil), value...)
		}
	}
	return out
}

func (c *comparer) addProtoDiff(store, key string, java, gtron proto.Message) {
	if c.differenceLimitReached(store, "different") {
		return
	}
	detail := cmp.Diff(java, gtron, protocmp.Transform())
	c.addDiff(store, key, "different", truncate(detail, maxDetailLen))
}

func (c *comparer) addByteDiff(store, key string, java, gtron []byte) {
	if c.differenceLimitReached(store, "different") {
		return
	}
	c.addDiff(store, key, "different", byteDiffDetail(java, gtron))
}

func byteDiffDetail(java, gtron []byte) string {
	return fmt.Sprintf("java(%s) gtron(%s)", byteSideDetail(java), byteSideDetail(gtron))
}

func byteSideDetail(value []byte) string {
	return fmt.Sprintf("len=%d sha256=%x value=%s", len(value), sha256.Sum256(value), shortHex(value))
}

func (c *comparer) differenceLimitReached(store, kind string, category ...string) bool {
	// With a per-store budget, retain each store's candidates first and apply
	// the global cap round-robin after every store has been visited. Otherwise
	// comparison order would let early stores exhaust the global budget.
	if c.opts.MaxDifferencesPerStore <= 0 && len(c.report.Differences) >= c.opts.MaxDifferences {
		return true
	}
	return c.opts.MaxDifferencesPerStore > 0 &&
		c.differencesByStoreKind[differenceGroup(store, kind, category...)] >= c.opts.MaxDifferencesPerStore
}

func (c *comparer) finalizeDifferenceSamples() {
	if c.opts.MaxDifferencesPerStore > 0 {
		c.report.Differences = sampleDifferencesPerStore(c.report.Differences, c.opts.MaxDifferencesPerStore)
	}
	if len(c.report.Differences) > c.opts.MaxDifferences {
		c.report.Differences = sampleDifferencesByStoreKind(c.report.Differences, c.opts.MaxDifferences)
	}
}

func (c *comparer) addDiff(store, key, kind, detail string) {
	c.addCategorizedDiff(store, key, kind, "", detail)
}

func (c *comparer) addCategorizedDiff(store, key, kind, category, detail string) {
	if c.differenceLimitReached(store, kind, category) {
		return
	}
	c.report.Differences = append(c.report.Differences, Difference{
		Store: store, Key: key, Kind: kind, Category: category, Detail: detail,
	})
	if c.differencesByStoreKind == nil {
		c.differencesByStoreKind = make(map[string]int)
	}
	c.differencesByStoreKind[differenceGroup(store, kind, category)]++
}

func shortHex(b []byte) string {
	const max = 64
	if len(b) <= max {
		return hex.EncodeToString(b)
	}
	return hex.EncodeToString(b[:max]) + "..."
}

func printableKey(key []byte) string {
	if utf8.Valid(key) {
		printable := true
		for _, r := range string(key) {
			if r < 0x20 || r > 0x7e {
				printable = false
				break
			}
		}
		if printable {
			return string(key)
		}
	}
	return hex.EncodeToString(key)
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "\n... truncated ..."
}

// Sort stores and differences for deterministic JSON and tests.
func (r *Report) Sort() {
	sort.Slice(r.Stores, func(i, j int) bool { return r.Stores[i].Name < r.Stores[j].Name })
	sort.Slice(r.Differences, func(i, j int) bool {
		if r.Differences[i].Store != r.Differences[j].Store {
			return r.Differences[i].Store < r.Differences[j].Store
		}
		return r.Differences[i].Key < r.Differences[j].Key
	})
}

// Keep this compile-time assertion close to the block comparison: a gtron
// block must remain the native wrapper around the same protobuf type.
var _ interface{ Proto() *corepb.Block } = (*types.Block)(nil)
