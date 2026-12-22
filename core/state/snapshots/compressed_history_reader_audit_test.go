package snapshots

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func TestStateDomainHistoryRecordReadersUseCompressedOpeners(t *testing.T) {
	expected := map[string][]string{
		// history_accessor_v3.go
		"iterateStateDomainChangeBinaryRecordsWithOffset":         nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV3Key":    nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV3Prefix": nil,
		"readStateDomainChangeBinaryAccessorV3Debug":              {"openHistorySegmentForRead"},
		"readStateDomainChangeBinaryRecordAtIndex":                nil,
		"stateDomainChangeBinaryAccessorV3TxLowerBound":           nil,

		// history_accessor_v4.go
		"iterateStateDomainChangeBinarySegmentByAccessorV4Key":    nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV4Prefix": nil,
		"readStateDomainChangeBinaryAccessorV4Debug":              {"openHistorySegmentForRead"},

		// history_accessor_v5.go
		"iterateStateDomainChangeBinarySegmentByAccessorV5Key":    nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV5Prefix": nil,
		"readStateDomainChangeBinaryAccessorV5Debug":              {"openHistorySegmentForRead"},
		"stateDomainChangeBinaryAccessorV5TxLowerBound":           nil,

		// history_binary.go
		"checkStateDomainChangeBinarySegment":                              {"openHistorySegmentFromFileContext"},
		"collectStateDomainChangeBinarySegmentV6Keys":                      {"openStateDomainChangeBinaryAccessorReader", "openStateDomainChangeBinarySegmentSequentialReader"},
		"copyStateDomainChangeBinarySegmentPayload":                        {"openStateDomainChangeBinarySegmentSequentialReader"},
		"iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache": {"acquireHistorySegmentReader", "openHistorySegmentForReadContext"},
		"iterateStateDomainChangeBinarySegmentByAccessorPrefixFile":        {"openHistorySegmentForRead", "openStateDomainChangeBinaryAccessorReader"},
		"iterateStateDomainChangeBinarySegmentByOpenAccessorKey":           nil,
		"iterateStateDomainChangeBinarySegmentTxRangeByAccessorFileContext": {"openHistorySegmentForRead", "openStateDomainChangeBinaryAccessorReader"},
		"iterateStateDomainChangeBinarySegmentTxRangeByIndexFile":          {"openHistorySegmentForRead"},
		"iterateStateDomainChangeBinaryTxRangesFromOpenIndex":              nil,
		"readStateDomainChangeBinaryIndexBlockBounds":                      nil,
		"readStateDomainChangeBinaryRecordAtBoundedIndex":                  nil,
		"readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate":       nil,
		"readStateDomainChangeBinarySegmentAndTxRanges":                    {"openHistorySegmentFromFileContext"},
		"readStateDomainChangeBinarySegmentByAccessorEntries":              {"openHistorySegmentForRead"},
		"readStateDomainChangeBinarySegmentTxRange":                        {"openHistorySegmentForRead"},
		"readStateDomainChangeBinaryTxRangeForBlockFromOpenIndex":          nil,
		"readStateDomainChangeBinaryTxRangeForTxNumByIndexFileContext":     {"openHistorySegmentForReadWithCacheLimitContext"},
		"restoreStateDomainChangeBinarySegmentAuthenticated":               {"openHistorySegmentFromFileContext"},
		"stateDomainChangeBinaryIndexBlockLowerBound":                      nil,
		"validateHistorySegmentReadable":                                   {"openHistorySegmentForSequentialRead"},
		"validateStateDomainChangeBinaryAccessorEntryAgainstSegment":       nil,
		"verifyStateDomainChangeBinaryIndexCoverageWithVisitor":            nil,

		// history_key_clustered_compaction.go
		"collectNonV7SourceForKeyClusteredCompaction": {"openStateDomainChangeBinarySegmentSequentialReader"},

		// history_key_oriented_v6.go
		"iterateStateDomainChangeBinarySegmentByAccessorV6Record": nil,
		"verifyStateDomainChangeBinaryAccessorV6Coverage":         nil,

		// history_key_oriented_v7.go (helper pass-throughs using caller-supplied reader/openSegment callback)
		"iterateStateDomainChangeBinarySegmentByAccessorV7KeysContext":           nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV7KeysLazyContext":       nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV7Record":                nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazy":            nil,
		"iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazyWithHydrate": nil,

		// history_reference_merge.go
		"scanReferenceMergeSourceProjection": {"openStateDomainChangeBinarySegmentSequentialReader"},

		// history_staging_proof.go (opens via (*HistoryStagingColdProver).openSpanTrio, audited below)
		"(*HistoryStagingColdProver).collectSpanRecords": nil,

		// history_stream_build.go
		"buildStateDomainChangeBinaryAccessorFromHistorySegment":   {"openHistorySegmentForSequentialRead"},
		"buildStateDomainChangeBinaryAccessorV6FromHistorySegment": {"openHistorySegmentForSequentialRead"},
	}

	files := parseHistorySourcesForAudit(t)
	actual := collectCompressedHistoryRecordReaders(files)

	if diff := compareCompressedHistoryRecordReaders(expected, actual); diff != "" {
		t.Fatalf("state-domain history record reader surface changed; route production readers through compressed-aware openers or update audited helper exceptions:\n%s", diff)
	}

	// Also verify helper opener (*HistoryStagingColdProver).openSpanTrio used by
	// collectSpanRecords routes exclusively through compressed-aware openers.
	openSpanOpeners, foundOpenSpan := findCompressedHistoryOpenersForFunc(files, "(*HistoryStagingColdProver).openSpanTrio")
	if !foundOpenSpan {
		t.Fatal("missing audited helper opener (*HistoryStagingColdProver).openSpanTrio")
	}
	if !sameCompressedHistoryAuditStringSet(openSpanOpeners, []string{"openHistorySegmentForReadWithCacheLimitContext"}) {
		t.Fatalf("(*HistoryStagingColdProver).openSpanTrio openers = %v, want [openHistorySegmentForReadWithCacheLimitContext]", openSpanOpeners)
	}
}

func TestStateDomainHistoryRecordReaderAuditRejectsRawOSOpen(t *testing.T) {
	const bypassSnippet = `package snapshots
import "os"
func bypassReader(path string) {
	f, _ := os.Open(path)
	_, _, _ = readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate(f, 0, 0, 0, false)
}
`
	file, err := parser.ParseFile(token.NewFileSet(), "history_synthetic.go", bypassSnippet, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse synthetic snippet: %v", err)
	}
	actual := collectCompressedHistoryRecordReaders([]*ast.File{file})
	if diff := compareCompressedHistoryRecordReaders(map[string][]string{}, actual); !strings.Contains(diff, "bypassReader") || !strings.Contains(diff, "raw:os.Open") {
		t.Fatalf("audit did not reject raw os.Open bypass reader; got diff:\n%s", diff)
	}
	// Even if a helper is listed as an exception (nil openers), sneaking in os.Open must fail.
	if diff := compareCompressedHistoryRecordReaders(map[string][]string{"bypassReader": nil}, actual); !strings.Contains(diff, "raw:os.Open") {
		t.Fatalf("audit did not reject raw os.Open inside pass-through helper; got diff:\n%s", diff)
	}

	// Even if a function calls a compressed opener, passing an os.Open handle
	// directly to a binary record reader must still be rejected.
	const mixedSnippet = `package snapshots
import "os"
func mixedBypassReader(dir, path string, ref SegmentRef) {
	_, _, _, _ = openHistorySegmentForRead(dir, ref)
	raw, _ := os.Open(path)
	_, _, _ = readStateDomainChangeBinaryRecordAtBoundedIndex(raw, 0, 0, 0)
}
`
	mixedFile, err := parser.ParseFile(token.NewFileSet(), "history_synthetic_mixed.go", mixedSnippet, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse mixed synthetic snippet: %v", err)
	}
	mixedActual := collectCompressedHistoryRecordReaders([]*ast.File{mixedFile})
	if diff := compareCompressedHistoryRecordReaders(map[string][]string{"mixedBypassReader": {"openHistorySegmentForRead"}}, mixedActual); !strings.Contains(diff, "raw:os.Open") {
		t.Fatalf("audit did not reject raw os.Open passed directly to record reader; got diff:\n%s", diff)
	}
}

func parseHistorySourcesForAudit(t *testing.T) []*ast.File {
	t.Helper()
	matches, err := filepath.Glob("history_*.go")
	if err != nil {
		t.Fatalf("glob history_*.go: %v", err)
	}
	sort.Strings(matches)
	fset := token.NewFileSet()
	var files []*ast.File
	for _, path := range matches {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		files = append(files, file)
	}
	if len(files) == 0 {
		t.Fatal("no non-test history_*.go files matched for compressed reader audit")
	}
	return files
}

func collectCompressedHistoryRecordReaders(files []*ast.File) map[string][]string {
	actual := make(map[string][]string)
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if !callsStateDomainRecordReader(fn.Body) {
				continue
			}
			actual[compressedHistoryAuditFuncName(fn)] = compressedHistoryOpeners(fn.Body)
		}
	}
	return actual
}

func findCompressedHistoryOpenersForFunc(files []*ast.File, target string) ([]string, bool) {
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if compressedHistoryAuditFuncName(fn) == target {
				return compressedHistoryOpeners(fn.Body), true
			}
		}
	}
	return nil, false
}

func compressedHistoryAuditFuncName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	return fmt.Sprintf("(%s).%s", compressedHistoryAuditExprName(fn.Recv.List[0].Type), fn.Name.Name)
}

func compressedHistoryAuditExprName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.StarExpr:
		return "*" + compressedHistoryAuditExprName(e.X)
	case *ast.SelectorExpr:
		return compressedHistoryAuditExprName(e.X) + "." + e.Sel.Name
	default:
		return fmt.Sprintf("%T", expr)
	}
}

func callsStateDomainRecordReader(body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(body, func(node ast.Node) bool {
		if found {
			return false
		}
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		var name string
		switch fn := call.Fun.(type) {
		case *ast.Ident:
			name = fn.Name
		case *ast.SelectorExpr:
			name = fn.Sel.Name
		default:
			return true
		}
		switch name {
		case "readStateDomainChangeBinaryRecordAtBoundedIndex",
			"readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate",
			"readStateDomainChangeBinaryRecordFrame",
			"iterateStateDomainChangeBinarySegmentByAccessorV7KeysLazyContext",
			"iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazy",
			"iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazyWithHydrate":
			found = true
			return false
		default:
			return true
		}
	})
	return found
}

func compressedHistoryOpeners(body *ast.BlockStmt) []string {
	watched := map[string]struct{}{
		"acquireHistorySegmentReader":                        {},
		"openHistorySegmentForRead":                          {},
		"openHistorySegmentForReadContext":                   {},
		"openHistorySegmentForReadWithCacheLimitContext":     {},
		"openHistorySegmentForSequentialRead":                {},
		"openHistorySegmentFromFileContext":                  {},
		"openStateDomainChangeBinaryAccessorReader":          {},
		"openStateDomainChangeBinarySegmentReader":           {},
		"openStateDomainChangeBinarySegmentSequentialReader": {},
	}
	seen := make(map[string]struct{})
	rawOpens := make(map[string]struct{})
	rawOpenVars := make(map[string]string)
	ast.Inspect(body, func(node ast.Node) bool {
		if assign, ok := node.(*ast.AssignStmt); ok && len(assign.Lhs) > 0 && len(assign.Rhs) == 1 {
			if call, ok := assign.Rhs[0].(*ast.CallExpr); ok {
				if rawKind := rawOSOpenKind(call); rawKind != "" {
					if lhs, ok := assign.Lhs[0].(*ast.Ident); ok && lhs.Name != "_" {
						rawOpenVars[lhs.Name] = rawKind
					}
				}
			}
		}
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		if rawKind := rawOSOpenKind(call); rawKind != "" {
			rawOpens[rawKind] = struct{}{}
		}
		switch fn := call.Fun.(type) {
		case *ast.Ident:
			if _, ok := watched[fn.Name]; ok {
				seen[fn.Name] = struct{}{}
			}
		case *ast.SelectorExpr:
			if _, ok := watched[fn.Sel.Name]; ok {
				seen[fn.Sel.Name] = struct{}{}
			}
		}
		return true
	})
	// Flag raw os.Open/os.OpenFile whenever a function has no compressed-aware
	// opener at all, or passes a raw os.Open handle directly to a record reader.
	if len(rawOpens) > 0 && len(seen) == 0 {
		for rawKind := range rawOpens {
			seen[rawKind] = struct{}{}
		}
	}
	if len(rawOpenVars) > 0 {
		ast.Inspect(body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok || !isStateDomainRecordReaderCall(call) || len(call.Args) == 0 {
				return true
			}
			if arg, ok := call.Args[0].(*ast.Ident); ok {
				if rawKind, isRaw := rawOpenVars[arg.Name]; isRaw {
					seen[rawKind] = struct{}{}
				}
			}
			return true
		})
	}
	return sortedCompressedHistoryAuditKeys(seen)
}

func rawOSOpenKind(call *ast.CallExpr) string {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || pkg.Name != "os" {
		return ""
	}
	if sel.Sel.Name == "Open" || sel.Sel.Name == "OpenFile" {
		return "raw:os." + sel.Sel.Name
	}
	return ""
}

func isStateDomainRecordReaderCall(call *ast.CallExpr) bool {
	var name string
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		name = fn.Name
	case *ast.SelectorExpr:
		name = fn.Sel.Name
	default:
		return false
	}
	switch name {
	case "readStateDomainChangeBinaryRecordAtBoundedIndex",
		"readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate",
		"readStateDomainChangeBinaryRecordFrame":
		return true
	default:
		return false
	}
}

func compareCompressedHistoryRecordReaders(expected, actual map[string][]string) string {
	var lines []string
	for name, want := range expected {
		got, ok := actual[name]
		if !ok {
			lines = append(lines, fmt.Sprintf("%s: missing audited record-reader call site", name))
			continue
		}
		if !sameCompressedHistoryAuditStringSet(got, want) {
			lines = append(lines, fmt.Sprintf("%s: compressed-aware openers got [%s], want [%s]",
				name, strings.Join(got, ","), strings.Join(sortedCompressedHistoryAuditStringSlice(want), ",")))
		}
	}
	for name, got := range actual {
		if _, ok := expected[name]; ok {
			continue
		}
		lines = append(lines, fmt.Sprintf("%s: unexpected state-domain record-reader call site with openers [%s]",
			name, strings.Join(got, ",")))
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func sameCompressedHistoryAuditStringSet(got, want []string) bool {
	got = sortedCompressedHistoryAuditStringSlice(got)
	want = sortedCompressedHistoryAuditStringSlice(want)
	return strings.Join(got, ",") == strings.Join(want, ",")
}

func sortedCompressedHistoryAuditKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func sortedCompressedHistoryAuditStringSlice(values []string) []string {
	out := append([]string(nil), values...)
	sort.Strings(out)
	return out
}
