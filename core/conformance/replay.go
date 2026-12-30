package conformance

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
)

// ReplayConfig configures a single ReplayRange call.
type ReplayConfig struct {
	RangeName       string
	SeedPath        string
	BlocksPath      string
	OraclePath      string
	AllowlistPath   string
	StartBlock      uint64       // optional; when > 0, enforces exact first block and contiguous range
	EndBlock        uint64       // optional; when > 0, enforces exact terminal block (rejects truncated streams)
	GenesisTime     int64        // ms; forwarded to ProcessBlock
	GenesisHash     tcommon.Hash // optional; forwarded to ProcessBlock when non-zero (e.g. Nile fork gates)
	ActiveWitnesses []tcommon.Address
	// AdvanceBlockContext publishes the successfully processed block's
	// number, timestamp and hash to DP before digesting and executing the
	// next block. When the seed includes block hashes it also extends that
	// lookup table. Leave false for legacy oracles with a fixed seed context.
	AdvanceBlockContext bool
}

// ReplayRange drives ProcessBlock over every block in BlocksPath, compares
// DigestB at each block to the corresponding OracleEntry, consults the
// allowlist for whitelisted divergences, and returns a Report.
//
// On a hard divergence the function returns with rep.FirstFailure populated
// and rep.Passed = false; subsequent blocks are not replayed. A harness-level
// error (unreadable files, proto parse failure) is returned as the error.
func ReplayRange(ctx context.Context, cfg ReplayConfig) (*Report, error) {
	loaded, err := LoadSeed(cfg.SeedPath)
	if err != nil {
		return nil, err
	}
	sdb, dp, closure, db := loaded.StateDB, loaded.DynProps, loaded.Closure, loaded.DiskDB

	blocks, err := openBlocksReader(cfg.BlocksPath)
	if err != nil {
		return nil, fmt.Errorf("open blocks: %w", err)
	}
	defer blocks.Close()

	oracle, err := openOracleReader(cfg.OraclePath)
	if err != nil {
		return nil, fmt.Errorf("open oracle: %w", err)
	}
	defer oracle.Close()

	allowlist, err := LoadAllowlist(cfg.AllowlistPath)
	if err != nil {
		return nil, err
	}

	rep := &Report{RangeName: cfg.RangeName, Passed: true}
	var (
		haveBlock    bool
		lastBlockNum uint64
	)

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		blk, err := blocks.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read block: %w", err)
		}
		if !haveBlock {
			if cfg.StartBlock > 0 && blk.Number() != cfg.StartBlock {
				return nil, fmt.Errorf("first block number mismatch: blocks.bin has %d, fixture startBlock is %d", blk.Number(), cfg.StartBlock)
			}
			haveBlock = true
		} else if blk.Number() != lastBlockNum+1 {
			return nil, fmt.Errorf("non-consecutive block height in blocks.bin: got %d after %d", blk.Number(), lastBlockNum)
		}
		lastBlockNum = blk.Number()

		ent, err := oracle.Next()
		if err == io.EOF {
			return nil, fmt.Errorf("oracle ran out at block %d", blk.Number())
		}
		if err != nil {
			return nil, fmt.Errorf("read oracle: %w", err)
		}
		if ent.BlockNum != blk.Number() {
			return nil, fmt.Errorf("oracle/block height mismatch: oracle=%d block=%d", ent.BlockNum, blk.Number())
		}

		// validateEnvelope=false: conformance replay consumes pre-validated
		// java-tron blocks; signatures have already been verified upstream.
		var procErr error
		if cfg.GenesisHash != (tcommon.Hash{}) {
			_, procErr = core.ProcessBlock(sdb, dp, blk, db, cfg.ActiveWitnesses, cfg.GenesisTime, false, cfg.GenesisHash)
		} else {
			_, procErr = core.ProcessBlock(sdb, dp, blk, db, cfg.ActiveWitnesses, cfg.GenesisTime, false)
		}
		if procErr != nil {
			div := &Divergence{
				BlockNum:   blk.Number(),
				FieldDiffs: []FieldDiff{{Field: "_processBlockError", Got: procErr.Error(), Want: "success"}},
			}
			rep.Passed = false
			rep.FirstFailure = div
			rep.BlockResults = append(rep.BlockResults, BlockResult{BlockNum: blk.Number(), Passed: false, Divergence: div})
			return rep, nil
		}

		if cfg.AdvanceBlockContext {
			dp.SetLatestBlockHeaderNumber(int64(blk.Number()))
			dp.SetLatestBlockHeaderTimestamp(blk.Timestamp())
			dp.SetLatestBlockHeaderHash(blk.Hash())
			if f, ok := db.(*fixtureDB); ok && f.hashes != nil {
				f.hashes[blk.Number()] = blk.Hash()
			}
		}

		gotB, err := DigestBStrict(sdb, db, closure, dp)
		if err != nil {
			return nil, fmt.Errorf("block %d digest B: %w", blk.Number(), err)
		}
		wantBytes, err := hex.DecodeString(ent.DigestB)
		if err != nil {
			return nil, fmt.Errorf("oracle digestB at block %d: %w", blk.Number(), err)
		}
		if len(wantBytes) != 32 {
			return nil, fmt.Errorf("oracle digestB at block %d: want 32 bytes, got %d", blk.Number(), len(wantBytes))
		}

		if digestMatches(gotB[:], wantBytes) {
			rep.BlockResults = append(rep.BlockResults, BlockResult{BlockNum: blk.Number(), Passed: true})
			continue
		}

		gotC, err := DigestCStrict(sdb, db, closure, dp)
		if err != nil {
			return nil, fmt.Errorf("block %d digest C: %w", blk.Number(), err)
		}
		diffs := diffC(gotC, ent.DiagC)

		// DigestB mismatch with no structural diffs means DigestC can't see
		// what DigestB flagged — e.g. oracle DigestB was hand-edited or
		// some canonical encoding detail the JSON view loses. Surface it as
		// a synthetic field so it can't be silently whitelisted.
		if len(diffs) == 0 {
			diffs = []FieldDiff{{
				Field: "_digestB",
				Got:   hex.EncodeToString(gotB[:]),
				Want:  ent.DigestB,
			}}
		}

		unhandled := make([]FieldDiff, 0, len(diffs))
		for _, d := range diffs {
			if strings.HasPrefix(d.Field, "_") || !allowlist.isAllowedAt(blk.Number(), d.Field, blk.Timestamp()) {
				unhandled = append(unhandled, d)
			}
		}

		if len(unhandled) == 0 {
			rep.AllowlistHits += len(diffs)
			rep.BlockResults = append(rep.BlockResults, BlockResult{BlockNum: blk.Number(), Passed: true})
			continue
		}

		div := &Divergence{
			BlockNum:   blk.Number(),
			FieldDiffs: unhandled,
			GotJSON:    gotC,
			WantJSON:   ent.DiagC,
		}
		rep.Passed = false
		rep.FirstFailure = div
		rep.BlockResults = append(rep.BlockResults, BlockResult{BlockNum: blk.Number(), Passed: false, Divergence: div})
		return rep, nil
	}

	if extra, err := oracle.Next(); err != io.EOF {
		if err != nil {
			return nil, fmt.Errorf("read trailing oracle: %w", err)
		}
		return nil, fmt.Errorf("blocks stream ended early: unread oracle entry at block %d", extra.BlockNum)
	}
	if cfg.EndBlock > 0 {
		if !haveBlock {
			return nil, fmt.Errorf("blocks stream is empty; expected [%d, %d]", cfg.StartBlock, cfg.EndBlock)
		}
		if lastBlockNum != cfg.EndBlock {
			return nil, fmt.Errorf("blocks stream truncated at %d before fixture endBlock %d", lastBlockNum, cfg.EndBlock)
		}
	}
	if len(rep.BlockResults) == 0 {
		return nil, fmt.Errorf("empty conformance range: zero blocks replayed")
	}

	rep.StaleAllowlistEntries = allowlist.Stale()
	return rep, nil
}

func digestMatches(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ---- blocks.bin reader ----

type blockReader struct {
	f   *os.File
	buf *bufio.Reader
}

func openBlocksReader(path string) (*blockReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &blockReader{f: f, buf: bufio.NewReader(f)}, nil
}

const maxConformanceBlockBytes = 64 << 20

func (r *blockReader) Next() (*types.Block, error) {
	n, err := binary.ReadUvarint(r.buf)
	if err != nil {
		return nil, err
	}
	if n > maxConformanceBlockBytes {
		return nil, fmt.Errorf("conformance block length %d exceeds limit %d", n, maxConformanceBlockBytes)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r.buf, buf); err != nil {
		if err == io.EOF && n > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return types.UnmarshalBlock(buf)
}

func (r *blockReader) Close() error { return r.f.Close() }

// WriteBlocks appends the given blocks to path in the blocks.bin length-prefix
// format. Used by the smoke-corpus generator and by tests.
func WriteBlocks(path string, blocks []*types.Block) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var buf [binary.MaxVarintLen64]byte
	for _, blk := range blocks {
		data, err := blk.Marshal()
		if err != nil {
			return err
		}
		n := binary.PutUvarint(buf[:], uint64(len(data)))
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
		if _, err := f.Write(data); err != nil {
			return err
		}
	}
	return nil
}

// ---- oracle.ndjson reader ----

type oracleReader struct {
	f       *os.File
	scanner *bufio.Scanner
}

func openOracleReader(path string) (*oracleReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	return &oracleReader{f: f, scanner: scanner}, nil
}

func (r *oracleReader) Next() (OracleEntry, error) {
	for r.scanner.Scan() {
		line := r.scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var ent OracleEntry
		if err := json.Unmarshal(line, &ent); err != nil {
			return OracleEntry{}, err
		}
		return ent, nil
	}
	if err := r.scanner.Err(); err != nil {
		return OracleEntry{}, err
	}
	return OracleEntry{}, io.EOF
}

func (r *oracleReader) Close() error { return r.f.Close() }

// WriteOracle writes entries as ndjson. Used by tests and by capture tooling.
func WriteOracle(path string, entries []OracleEntry) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	for _, e := range entries {
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
		if _, err := w.Write([]byte("\n")); err != nil {
			return err
		}
	}
	return w.Flush()
}

// ---- JSON diff ----

// diffC compares two DigestC JSON payloads and returns the flat list of
// field-level disagreements. Missing side → reported as "" for that side.
// Payload shape: { "accounts": {<hex>: {<field>: value}}, "dp": {<key>: v} }
func diffC(got, want json.RawMessage) []FieldDiff {
	var gotM, wantM map[string]json.RawMessage
	if (len(got) > 0 && json.Unmarshal(got, &gotM) != nil) || (len(want) > 0 && json.Unmarshal(want, &wantM) != nil) {
		return []FieldDiff{{Field: "_invalidDiagnostic", Got: string(got), Want: string(want)}}
	}
	if gotM == nil {
		gotM = map[string]json.RawMessage{}
	}
	if wantM == nil {
		wantM = map[string]json.RawMessage{}
	}

	var out []FieldDiff
	for _, k := range []string{"contractStorage", "contracts", "blockHashes"} {
		out = append(out, diffMap(k, gotM[k], wantM[k])...)
	}
	out = append(out, diffSubtree("account", gotM["accounts"], wantM["accounts"])...)
	out = append(out, diffMap("dp", gotM["dp"], wantM["dp"])...)
	out = append(out, diffDPStrings(gotM["dpStrings"], wantM["dpStrings"],
		gotM["dpStringsEncoding"], wantM["dpStringsEncoding"])...)
	sort.Slice(out, func(i, j int) bool { return out[i].Field < out[j].Field })
	return out
}

// diffDPStrings compares dpStrings maps fail-closed across encoding versions.
// Legacy encoding is recognized ONLY when dpStringsEncoding is absent. When
// present, it must be a non-empty JSON string; null, "", non-string JSON tokens,
// and mismatched unknown versions emit a top-level "dpStringsEncoding" diff
// even when dpStrings is empty. Across the known (legacy, reversible-hex-v1)
// pair, any differing key or ambiguous value (non-string such as null, "hex:"
// prefix, or U+FFFD) fails closed.
func diffDPStrings(got, want, gotEncRaw, wantEncRaw json.RawMessage) []FieldDiff {
	gotVer, gotPresent, gotOK := decodeDPStringEncoding(gotEncRaw)
	wantVer, wantPresent, wantOK := decodeDPStringEncoding(wantEncRaw)
	gotKnown := gotOK && (!gotPresent || gotVer == dpStringsEncodingVersion)
	wantKnown := wantOK && (!wantPresent || wantVer == dpStringsEncodingVersion)
	if !gotOK || !wantOK || (gotVer != wantVer && (!gotKnown || !wantKnown)) {
		out := []FieldDiff{{
			Field: "dpStringsEncoding",
			Got:   string(gotEncRaw),
			Want:  string(wantEncRaw),
		}}
		out = append(out, diffDPStringsFailClosedAll(got, want)...)
		return out
	}
	if gotVer == wantVer {
		return diffMap("dpStrings", got, want)
	}
	var gotM, wantM map[string]json.RawMessage
	if (len(got) > 0 && json.Unmarshal(got, &gotM) != nil) || (len(want) > 0 && json.Unmarshal(want, &wantM) != nil) {
		return []FieldDiff{{Field: "_invalidDiagnostic", Got: string(got), Want: string(want)}}
	}
	if gotM == nil {
		gotM = map[string]json.RawMessage{}
	}
	if wantM == nil {
		wantM = map[string]json.RawMessage{}
	}
	keys := unionKeys(gotM, wantM)
	var out []FieldDiff
	for _, k := range keys {
		g := string(gotM[k])
		w := string(wantM[k])
		if g != w || isCrossVersionAmbiguousDPString(gotM[k]) || isCrossVersionAmbiguousDPString(wantM[k]) {
			out = append(out, FieldDiff{Field: "dpStrings:" + k, Got: g, Want: w})
		}
	}
	return out
}

func diffDPStringsFailClosedAll(got, want json.RawMessage) []FieldDiff {
	var gotM, wantM map[string]json.RawMessage
	if (len(got) > 0 && json.Unmarshal(got, &gotM) != nil) || (len(want) > 0 && json.Unmarshal(want, &wantM) != nil) {
		return []FieldDiff{{Field: "_invalidDiagnostic", Got: string(got), Want: string(want)}}
	}
	if gotM == nil {
		gotM = map[string]json.RawMessage{}
	}
	if wantM == nil {
		wantM = map[string]json.RawMessage{}
	}
	keys := unionKeys(gotM, wantM)
	out := make([]FieldDiff, 0, len(keys))
	for _, k := range keys {
		out = append(out, FieldDiff{Field: "dpStrings:" + k, Got: string(gotM[k]), Want: string(wantM[k])})
	}
	return out
}

func decodeDPStringEncoding(raw json.RawMessage) (ver string, present bool, ok bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", false, true
	}
	if trimmed[0] != '"' {
		return "", true, false
	}
	if err := json.Unmarshal(trimmed, &ver); err != nil || ver == "" {
		return "", true, false
	}
	return ver, true, true
}

func isCrossVersionAmbiguousDPString(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false
	}
	if trimmed[0] != '"' {
		return true
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return true
	}
	return strings.HasPrefix(s, "hex:") || strings.ContainsRune(s, '\ufffd')
}

// diffSubtree compares a "accounts" subtree: { <hex>: { <field>: v } }.
func diffSubtree(prefix string, got, want json.RawMessage) []FieldDiff {
	var gotAccs, wantAccs map[string]json.RawMessage
	if (len(got) > 0 && json.Unmarshal(got, &gotAccs) != nil) || (len(want) > 0 && json.Unmarshal(want, &wantAccs) != nil) {
		return []FieldDiff{{Field: "_invalidDiagnostic", Got: string(got), Want: string(want)}}
	}
	if gotAccs == nil {
		gotAccs = map[string]json.RawMessage{}
	}
	if wantAccs == nil {
		wantAccs = map[string]json.RawMessage{}
	}
	keys := unionKeys(gotAccs, wantAccs)
	var out []FieldDiff
	for _, k := range keys {
		out = append(out, diffMap(prefix+":"+k, gotAccs[k], wantAccs[k])...)
	}
	return out
}

// diffMap compares two flat {k: v} JSON maps under a field prefix.
func diffMap(prefix string, got, want json.RawMessage) []FieldDiff {
	var gotM, wantM map[string]json.RawMessage
	if (len(got) > 0 && json.Unmarshal(got, &gotM) != nil) || (len(want) > 0 && json.Unmarshal(want, &wantM) != nil) {
		return []FieldDiff{{Field: "_invalidDiagnostic", Got: string(got), Want: string(want)}}
	}
	if gotM == nil {
		gotM = map[string]json.RawMessage{}
	}
	if wantM == nil {
		wantM = map[string]json.RawMessage{}
	}
	keys := unionKeys(gotM, wantM)
	var out []FieldDiff
	for _, k := range keys {
		g := string(gotM[k])
		w := string(wantM[k])
		if g != w {
			out = append(out, diffLeaf(prefix+":"+k, gotM[k], wantM[k])...)
		}
	}
	return out
}

func unionKeys(a, b map[string]json.RawMessage) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		seen[k] = struct{}{}
	}
	for k := range b {
		seen[k] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Compare repeated fields positionally and maps by key. A permission to
// differ at one leaf cannot cover a sibling change in the same container.
func diffLeaf(path string, g, w json.RawMessage) []FieldDiff {
	if bytes.Equal(g, w) {
		return nil
	}
	if len(g) > 0 && len(w) > 0 && g[0] == '{' && w[0] == '{' {
		return diffMap(path, g, w)
	}
	if len(g) > 0 && len(w) > 0 && g[0] == '[' && w[0] == '[' {
		var a, b []json.RawMessage
		if json.Unmarshal(g, &a) != nil || json.Unmarshal(w, &b) != nil {
			return []FieldDiff{{Field: "_invalidDiagnostic"}}
		}
		var out []FieldDiff
		for i := range max(len(a), len(b)) {
			var x, y json.RawMessage
			if i < len(a) {
				x = a[i]
			}
			if i < len(b) {
				y = b[i]
			}
			out = append(out, diffLeaf(fmt.Sprintf("%s:%d", path, i), x, y)...)
		}
		return out
	}
	return []FieldDiff{{Field: path, Got: string(g), Want: string(w)}}
}
