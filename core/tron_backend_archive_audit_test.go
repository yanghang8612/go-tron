package core

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strings"
	"testing"
)

type archiveStateAtAssignment struct {
	session string
	line    int
}

func TestArchiveStateAtCallersCloseSession(t *testing.T) {
	const sourceFile = "tron_backend.go"

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, sourceFile, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", sourceFile, err)
	}

	expectedCallers := map[string]int{
		"CanDelegateResourceWithPQAt":                 1,
		"EstimateGasAtContext":                        1,
		"GetAccountAtContext":                         1,
		"GetAccountByIdAt":                            1,
		"GetAccountNetAtContext":                      1,
		"GetAccountResourceAtContext":                 1,
		"GetAssetIssueByAccountAt":                    1,
		"GetAssetIssueByIDAt":                         1,
		"GetAssetIssueByNameAtContext":                1,
		"GetAssetIssueListByNameAtContext":            1,
		"GetBalanceAtContext":                         1,
		"GetAvailableUnfreezeCountAt":                 1,
		"GetBandwidthPricesAt":                        1,
		"GetBrokerageInfoAt":                          1,
		"GetBurnTrxAt":                                1,
		"GetCanWithdrawUnfreezeAmountAt":              1,
		"GetChainParametersAtContext":                 1,
		"GetCodeAtContext":                            1,
		"GetContractAt":                               1,
		"GetContractInfoAtContext":                    1,
		"GetDelegatedResourceAccountIndexV2AtContext": 1,
		"GetDelegatedResourceAccountIndexAt":          1,
		"GetDelegatedResourceV2At":                    1,
		"GetDelegatedResourceAt":                      1,
		"GetEnergyPricesAt":                           1,
		"GetExchangeByIDAt":                           1,
		"GetMarketOrderByIDAtContext":                 1,
		"GetMarketOrderListByPairAtContext":           1,
		"GetMarketOrdersByAccountAtContext":           1,
		"GetMarketPairListAtContext":                  1,
		"GetMarketPriceByPairAtContext":               1,
		"GetMemoFeePricesAtContext":                   1,
		"GetProposalByIDAt":                           1,
		"GetRewardAtContext":                          1,
		"GetStorageAtBlockContext":                    1,
		"ListExchangesAtContext":                      1,
		"ListExchangesPaginatedAtContext":             1,
		"ListProposalsAtContext":                      1,
		"ListProposalsPaginatedAtContext":             1,
		"listWitnessesAtContext":                      1,
		"NextMaintenanceTimeAt":                       1,
		"TraceBlockContext":                           1,
		"estimateEnergyAtContext":                     1,
		"listAssetsAtContext":                         1,
		"listAssetsPaginatedAtContext":                1,
		"traceResolvedTransactionContext":             1,
		"traceStateContextContext":                    1,
		"triggerConstantContractAtContext":            1,
	}
	directCloseAllowed := map[string]bool{}
	releaseHandoffAllowed := map[string]bool{
		"traceStateContextContext": true,
	}

	actualCallers := make(map[string]int)
	var failures []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		funcName := fn.Name.Name
		callLines := archiveStateAtCallLines(fset, fn.Body)
		if len(callLines) == 0 {
			continue
		}
		actualCallers[funcName] = len(callLines)

		assignments := archiveStateAtAssignments(fset, fn.Body)
		if len(assignments) != len(callLines) {
			failures = append(failures, fmt.Sprintf("%s has %d archiveStateAt calls but %d session assignments", funcName, len(callLines), len(assignments)))
			continue
		}
		for _, assignment := range assignments {
			switch {
			case hasDeferSessionClose(fn.Body, assignment.session):
				continue
			case directCloseAllowed[funcName] && hasSessionCloseCall(fn.Body, assignment.session):
				continue
			case releaseHandoffAllowed[funcName] && hasReleaseHandoff(fn.Body, assignment.session):
				continue
			default:
				failures = append(failures, fmt.Sprintf("%s:%d opens archive session %q without an audited Close path", funcName, assignment.line, assignment.session))
			}
		}
	}
	if diff := compareArchiveStateAtCallers(expectedCallers, actualCallers); diff != "" {
		t.Fatalf("archiveStateAt caller set changed; audit the new close path and update this test:\n%s", diff)
	}
	if len(failures) > 0 {
		sort.Strings(failures)
		t.Fatalf("archiveStateAt session close audit failed:\n%s", strings.Join(failures, "\n"))
	}
}

func TestPublicBlockBoundArchiveAPIsUseArchiveBoundary(t *testing.T) {
	const sourceFile = "tron_backend.go"

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, sourceFile, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", sourceFile, err)
	}

	expected := map[string][]string{
		"CallAt":                                      {"CallAtContext"},
		"CallAtContext":                               {"triggerConstantContractAtContext"},
		"CanDelegateResourceAt":                       {"CanDelegateResourceWithPQAt"},
		"CanDelegateResourceWithPQAt":                 {"archiveStateAt"},
		"EstimateEnergyAt":                            {"EstimateEnergyWithOptionsAt"},
		"EstimateEnergyWithOptionsAt":                 {"EstimateEnergyWithOptionsAtContext"},
		"EstimateEnergyWithOptionsAtContext":          {"estimateEnergyAtContext"},
		"EstimateGasAt":                               {"EstimateGasAtContext"},
		"EstimateGasAtContext":                        {"archiveStateAt"},
		"GetAccountAt":                                {"GetAccountAtContext"},
		"GetAccountAtContext":                         {"archiveStateAt"},
		"GetAccountByIdAt":                            {"archiveStateAt"},
		"GetAccountNetAt":                             {"GetAccountNetAtContext"},
		"GetAccountNetAtContext":                      {"archiveStateAt"},
		"GetAccountResourceAt":                        {"GetAccountResourceAtContext"},
		"GetAccountResourceAtContext":                 {"archiveStateAt"},
		"GetAssetIssueByAccountAt":                    {"archiveStateAt"},
		"GetAssetIssueByIDAt":                         {"archiveStateAt"},
		"GetAssetIssueByNameAt":                       {"GetAssetIssueByNameAtContext"},
		"GetAssetIssueByNameAtContext":                {"archiveStateAt"},
		"GetAssetIssueListByNameAtContext":            {"archiveStateAt"},
		"GetAssetIssueListAt":                         {"GetAssetIssueListAtContext"},
		"GetAssetIssueListAtContext":                  {"listAssetsAtContext"},
		"GetAssetIssueListPaginatedAt":                {"GetAssetIssueListPaginatedAtContext"},
		"GetAssetIssueListPaginatedAtContext":         {"listAssetsPaginatedAtContext"},
		"GetAvailableUnfreezeCountAt":                 {"archiveStateAt"},
		"GetBalanceAt":                                {"GetBalanceAtContext"},
		"GetBalanceAtContext":                         {"archiveStateAt"},
		"GetBandwidthPricesAt":                        {"archiveStateAt"},
		"GetBrokerageInfoAt":                          {"archiveStateAt"},
		"GetBurnTrxAt":                                {"archiveStateAt"},
		"GetCanWithdrawUnfreezeAmountAt":              {"archiveStateAt"},
		"GetChainParametersAt":                        {"GetChainParametersAtContext"},
		"GetChainParametersAtContext":                 {"archiveStateAt"},
		"GetCodeAt":                                   {"GetCodeAtContext"},
		"GetCodeAtContext":                            {"archiveStateAt"},
		"GetContractAt":                               {"archiveStateAt"},
		"GetContractInfoAt":                           {"GetContractInfoAtContext"},
		"GetContractInfoAtContext":                    {"archiveStateAt"},
		"GetDelegatedResourceAccountIndexV2At":        {"GetDelegatedResourceAccountIndexV2AtContext"},
		"GetDelegatedResourceAccountIndexV2AtContext": {"archiveStateAt"},
		"GetDelegatedResourceAccountIndexAt":          {"archiveStateAt"},
		"GetDelegatedResourceV2At":                    {"archiveStateAt"},
		"GetDelegatedResourceAt":                      {"archiveStateAt"},
		"GetEnergyPricesAt":                           {"archiveStateAt"},
		"GetExchangeByIDAt":                           {"archiveStateAt"},
		"GetMarketOrderByIDAt":                        {"GetMarketOrderByIDAtContext"},
		"GetMarketOrderByIDAtContext":                 {"archiveStateAt"},
		"GetMarketOrderListByPairAt":                  {"GetMarketOrderListByPairAtContext"},
		"GetMarketOrderListByPairAtContext":           {"archiveStateAt"},
		"GetMarketOrdersByAccountAt":                  {"GetMarketOrdersByAccountAtContext"},
		"GetMarketOrdersByAccountAtContext":           {"archiveStateAt"},
		"GetMarketPairListAt":                         {"GetMarketPairListAtContext"},
		"GetMarketPairListAtContext":                  {"archiveStateAt"},
		"GetMarketPriceByPairAt":                      {"GetMarketPriceByPairAtContext"},
		"GetMarketPriceByPairAtContext":               {"archiveStateAt"},
		"GetMemoFeePricesAt":                          {"GetMemoFeePricesAtContext"},
		"GetMemoFeePricesAtContext":                   {"archiveStateAt"},
		"GetPaginatedNowWitnessListAt":                {"GetPaginatedNowWitnessListAtContext"},
		"GetPaginatedNowWitnessListAtContext":         {"listWitnessesAtContext"},
		"GetProposalByIDAt":                           {"archiveStateAt"},
		"GetRewardAt":                                 {"GetRewardAtContext"},
		"GetRewardAtContext":                          {"archiveStateAt"},
		"GetStorageAtBlock":                           {"GetStorageAtBlockContext"},
		"GetStorageAtBlockContext":                    {"archiveStateAt"},
		"ListExchangesAt":                             {"ListExchangesAtContext"},
		"ListExchangesAtContext":                      {"archiveStateAt"},
		"ListExchangesPaginatedAt":                    {"ListExchangesPaginatedAtContext"},
		"ListExchangesPaginatedAtContext":             {"archiveStateAt"},
		"ListProposalsAt":                             {"ListProposalsAtContext"},
		"ListProposalsAtContext":                      {"archiveStateAt"},
		"ListProposalsPaginatedAt":                    {"ListProposalsPaginatedAtContext"},
		"ListProposalsPaginatedAtContext":             {"archiveStateAt"},
		"ListWitnessesAt":                             {"ListWitnessesAtContext"},
		"ListWitnessesAtContext":                      {"listWitnessesAtContext"},
		"NextMaintenanceTimeAt":                       {"archiveStateAt"},
		"TriggerConstantContractAt":                   {"TriggerConstantContractAtContext"},
		"TriggerConstantContractAtContext":            {"TriggerConstantContractWithOptionsAtContext"},
		"TriggerConstantContractWithOptionsAt":        {"TriggerConstantContractWithOptionsAtContext"},
		"TriggerConstantContractWithOptionsAtContext": {"triggerConstantContractAtContext"},
	}

	actual := make(map[string][]string)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil || !isTronBackendMethod(fn) {
			continue
		}
		if !isPublicBlockBoundArchiveAPI(fn) {
			continue
		}
		actual[fn.Name.Name] = archiveBoundaryCallNames(fn.Body)
	}

	if diff := compareArchiveBoundaryAPIs(expected, actual); diff != "" {
		t.Fatalf("public block-bound archive API set changed; audit the archive/as-of boundary and update this test:\n%s", diff)
	}
}

func TestArchiveStateAtIsOnlyDirectlyCalled(t *testing.T) {
	const sourceFile = "tron_backend.go"

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, sourceFile, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", sourceFile, err)
	}

	offenders := archiveStateAtNonDirectReferences(fset, sourceFile, file)
	if len(offenders) > 0 {
		t.Fatalf("archiveStateAt must not be aliased or passed as a function value; indirect calls bypass the close/archive-boundary audit:\n%s",
			strings.Join(offenders, "\n"))
	}
}

func TestArchiveStateAtAuditRejectsFunctionValueAlias(t *testing.T) {
	const sourceFile = "fixture.go"
	const source = `package core

type TronBackend struct{}
type session struct{}

func (b *TronBackend) archiveStateAt(uint64) (*session, error) { return nil, nil }

func (b *TronBackend) GetAccountAt(blockNum uint64) error {
	open := b.archiveStateAt
	_, err := open(blockNum)
	return err
}
`

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, sourceFile, source, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", sourceFile, err)
	}
	offenders := archiveStateAtNonDirectReferences(fset, sourceFile, file)
	if len(offenders) != 1 || !strings.Contains(offenders[0], "archiveStateAt referenced outside a direct call") {
		t.Fatalf("offenders = %+v, want archiveStateAt function-value alias rejected", offenders)
	}
}

func archiveStateAtNonDirectReferences(fset *token.FileSet, sourceFile string, file *ast.File) []string {
	var offenders []string
	stack := make([]ast.Node, 0, 16)
	ast.Inspect(file, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		var parent ast.Node
		if len(stack) > 0 {
			parent = stack[len(stack)-1]
		}
		switch expr := n.(type) {
		case *ast.SelectorExpr:
			if isArchiveStateAtName(expr.Sel.Name) && !isDirectCallFun(parent, expr) {
				offenders = append(offenders, fmt.Sprintf("%s:%d: archiveStateAt referenced outside a direct call",
					sourceFile, fset.Position(expr.Pos()).Line))
			}
		case *ast.Ident:
			if isArchiveStateAtName(expr.Name) && !isFunctionName(parent, expr) && !isSelectorName(parent, expr) && !isDirectCallFun(parent, expr) {
				offenders = append(offenders, fmt.Sprintf("%s:%d: archiveStateAt referenced outside a direct call",
					sourceFile, fset.Position(expr.Pos()).Line))
			}
		}
		stack = append(stack, n)
		return true
	})
	return offenders
}

func archiveStateAtCallLines(fset *token.FileSet, body *ast.BlockStmt) []int {
	var lines []int
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || !isArchiveStateAtCall(call) {
			return true
		}
		lines = append(lines, fset.Position(call.Pos()).Line)
		return true
	})
	return lines
}

func archiveStateAtAssignments(fset *token.FileSet, body *ast.BlockStmt) []archiveStateAtAssignment {
	var assignments []archiveStateAtAssignment
	ast.Inspect(body, func(n ast.Node) bool {
		assign, ok := n.(*ast.AssignStmt)
		if !ok {
			return true
		}
		for _, rhs := range assign.Rhs {
			call, ok := rhs.(*ast.CallExpr)
			if !ok || !isArchiveStateAtCall(call) {
				continue
			}
			if len(assign.Lhs) == 0 {
				continue
			}
			session, ok := assign.Lhs[0].(*ast.Ident)
			if !ok || session.Name == "_" {
				continue
			}
			assignments = append(assignments, archiveStateAtAssignment{
				session: session.Name,
				line:    fset.Position(call.Pos()).Line,
			})
		}
		return true
	})
	return assignments
}

func isArchiveStateAtCall(call *ast.CallExpr) bool {
	switch fun := call.Fun.(type) {
	case *ast.SelectorExpr:
		return isArchiveStateAtName(fun.Sel.Name)
	case *ast.Ident:
		return isArchiveStateAtName(fun.Name)
	default:
		return false
	}
}

func isArchiveStateAtName(name string) bool {
	return name == "archiveStateAt"
}

func isDirectCallFun(parent ast.Node, expr ast.Expr) bool {
	call, ok := parent.(*ast.CallExpr)
	return ok && call.Fun == expr
}

func isFunctionName(parent ast.Node, ident *ast.Ident) bool {
	fn, ok := parent.(*ast.FuncDecl)
	return ok && fn.Name == ident
}

func isSelectorName(parent ast.Node, ident *ast.Ident) bool {
	sel, ok := parent.(*ast.SelectorExpr)
	return ok && sel.Sel == ident
}

func hasDeferSessionClose(body *ast.BlockStmt, session string) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if found {
			return false
		}
		deferStmt, ok := n.(*ast.DeferStmt)
		if !ok {
			return true
		}
		found = isSessionCloseCall(deferStmt.Call, session)
		return !found
	})
	return found
}

func hasSessionCloseCall(body *ast.BlockStmt, session string) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if found {
			return false
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		found = isSessionCloseCall(call, session)
		return !found
	})
	return found
}

func isSessionCloseCall(call *ast.CallExpr, session string) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Close" {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == session && len(call.Args) == 0
}

func hasReleaseHandoff(body *ast.BlockStmt, session string) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if found {
			return false
		}
		assign, ok := n.(*ast.AssignStmt)
		if !ok {
			return true
		}
		for i, rhs := range assign.Rhs {
			sel, ok := rhs.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Close" {
				continue
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok || ident.Name != session {
				continue
			}
			if i >= len(assign.Lhs) {
				continue
			}
			lhs, ok := assign.Lhs[i].(*ast.Ident)
			if ok && lhs.Name == "release" {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func compareArchiveStateAtCallers(expected, actual map[string]int) string {
	var lines []string
	for name, want := range expected {
		if got := actual[name]; got != want {
			lines = append(lines, fmt.Sprintf("%s: got %d call(s), want %d", name, got, want))
		}
	}
	for name, got := range actual {
		if _, ok := expected[name]; !ok {
			lines = append(lines, fmt.Sprintf("%s: got %d unexpected call(s)", name, got))
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func isTronBackendMethod(fn *ast.FuncDecl) bool {
	if fn == nil || fn.Recv == nil || len(fn.Recv.List) != 1 {
		return false
	}
	return exprTypeName(fn.Recv.List[0].Type) == "*TronBackend"
}

func isPublicBlockBoundArchiveAPI(fn *ast.FuncDecl) bool {
	if fn == nil || !ast.IsExported(fn.Name.Name) {
		return false
	}
	if !strings.HasSuffix(fn.Name.Name, "At") &&
		!strings.HasSuffix(fn.Name.Name, "AtBlock") &&
		!strings.HasSuffix(fn.Name.Name, "AtContext") &&
		!strings.HasSuffix(fn.Name.Name, "AtBlockContext") {
		return false
	}
	return hasUint64ParamNamed(fn.Type.Params, "blockNum")
}

func hasUint64ParamNamed(fields *ast.FieldList, name string) bool {
	if fields == nil {
		return false
	}
	for _, field := range fields.List {
		if exprTypeName(field.Type) != "uint64" {
			continue
		}
		for _, fieldName := range field.Names {
			if fieldName.Name == name {
				return true
			}
		}
	}
	return false
}

func exprTypeName(expr ast.Expr) string {
	switch typ := expr.(type) {
	case *ast.Ident:
		return typ.Name
	case *ast.StarExpr:
		return "*" + exprTypeName(typ.X)
	default:
		return ""
	}
}

func archiveBoundaryCallNames(body *ast.BlockStmt) []string {
	boundaries := map[string]struct{}{
		"CanDelegateResourceWithPQAt":                 {},
		"CallAtContext":                               {},
		"EstimateEnergyWithOptionsAt":                 {},
		"EstimateEnergyWithOptionsAtContext":          {},
		"EstimateGasAtContext":                        {},
		"GetAccountAtContext":                         {},
		"GetAccountNetAtContext":                      {},
		"GetAccountResourceAtContext":                 {},
		"GetAssetIssueByNameAtContext":                {},
		"GetAssetIssueListAtContext":                  {},
		"GetAssetIssueListByNameAtContext":            {},
		"GetAssetIssueListPaginatedAtContext":         {},
		"GetBalanceAtContext":                         {},
		"GetChainParametersAtContext":                 {},
		"GetCodeAtContext":                            {},
		"GetContractInfoAtContext":                    {},
		"GetDelegatedResourceAccountIndexV2AtContext": {},
		"GetMarketOrderByIDAtContext":                 {},
		"GetMarketOrderListByPairAtContext":           {},
		"GetMarketOrdersByAccountAtContext":           {},
		"GetMarketPairListAtContext":                  {},
		"GetMarketPriceByPairAtContext":               {},
		"GetMemoFeePricesAtContext":                   {},
		"GetPaginatedNowWitnessListAtContext":         {},
		"GetRewardAtContext":                          {},
		"GetStorageAtBlockContext":                    {},
		"ListExchangesAt":                             {},
		"ListExchangesAtContext":                      {},
		"ListExchangesPaginatedAtContext":             {},
		"ListProposalsAt":                             {},
		"ListProposalsAtContext":                      {},
		"ListProposalsPaginatedAtContext":             {},
		"ListWitnessesAtContext":                      {},
		"TriggerConstantContractAt":                   {},
		"TriggerConstantContractAtContext":            {},
		"TriggerConstantContractWithOptionsAtContext": {},
		"archiveStateAt":                              {},
		"estimateEnergyAtContext":                     {},
		"listAssetsAtContext":                         {},
		"listAssetsPaginatedAtContext":                {},
		"listWitnessesAtContext":                      {},
		"triggerConstantContractAtContext":            {},
	}
	seen := make(map[string]struct{})
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := archiveBoundaryCallName(call)
		if _, ok := boundaries[name]; ok {
			seen[name] = struct{}{}
		}
		return true
	})
	return sortedArchiveBoundaryKeys(seen)
}

func archiveBoundaryCallName(call *ast.CallExpr) string {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		if ident, ok := fun.X.(*ast.Ident); !ok || ident.Name != "b" {
			return ""
		}
		return fun.Sel.Name
	default:
		return ""
	}
}

func compareArchiveBoundaryAPIs(expected, actual map[string][]string) string {
	var lines []string
	for name, want := range expected {
		got, ok := actual[name]
		if !ok {
			lines = append(lines, fmt.Sprintf("%s: missing audited public archive method", name))
			continue
		}
		want = sortedStringSlice(want)
		got = sortedStringSlice(got)
		if strings.Join(got, ",") != strings.Join(want, ",") {
			lines = append(lines, fmt.Sprintf("%s: archive boundaries got [%s], want [%s]",
				name, strings.Join(got, ","), strings.Join(want, ",")))
		}
	}
	for name, got := range actual {
		if _, ok := expected[name]; ok {
			continue
		}
		lines = append(lines, fmt.Sprintf("%s: unexpected public block-bound archive method with boundaries [%s]",
			name, strings.Join(got, ",")))
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func sortedArchiveBoundaryKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func sortedStringSlice(values []string) []string {
	out := append([]string(nil), values...)
	sort.Strings(out)
	return out
}
