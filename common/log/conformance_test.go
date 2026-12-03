package log

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestRepositoryLoggingConformance enforces repository-wide logging guardrails
// across all production Go files so future changes cannot silently bypass
// common/log or reintroduce inconsistent prefixes, error keys, odd kv lists,
// err=<nil>, or non-canonical module names.
func TestRepositoryLoggingConformance(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		t.Skipf("go.mod not found at %s", repoRoot)
	}

	skipDirs := map[string]bool{
		".git":        true,
		".claude":     true,
		"third_party": true,
		"vendor":      true,
		"build":       true,
		"docs":        true,
		"proto":       true,
	}

	fset := token.NewFileSet()
	err = filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if skipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || strings.HasSuffix(name, ".pb.go") {
			return nil
		}
		rel, err := filepath.Rel(repoRoot, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if strings.HasPrefix(relSlash, "common/log/") {
			return nil
		}

		// 1. Parse full Go AST to inspect imports and structured logging call sites.
		fileAST, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Errorf("parse %s: %v", relSlash, err)
			return nil
		}
		gtronLogAliases := map[string]bool{}
		for _, imp := range fileAST.Imports {
			importPath := strings.Trim(imp.Path.Value, `"`)
			switch importPath {
			case "github.com/ethereum/go-ethereum/log":
				t.Errorf("%s imports github.com/ethereum/go-ethereum/log directly; use github.com/tronprotocol/go-tron/common/log", relSlash)
			case "log/slog":
				t.Errorf("%s imports log/slog directly; use github.com/tronprotocol/go-tron/common/log", relSlash)
			case "log":
				t.Errorf("%s imports stdlib log directly; use github.com/tronprotocol/go-tron/common/log", relSlash)
			case "github.com/sirupsen/logrus", "go.uber.org/zap", "golang.org/x/exp/slog":
				t.Errorf("%s imports third-party logger %q; use github.com/tronprotocol/go-tron/common/log", relSlash, importPath)
			case "github.com/tronprotocol/go-tron/common/log":
				alias := "log"
				if imp.Name != nil && imp.Name.Name != "" {
					alias = imp.Name.Name
				}
				gtronLogAliases[alias] = true
			}
		}

		// 2. Verify no redundant "Freezer: " message prefix returns.
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(data), `"Freezer: `) {
			t.Errorf("%s contains redundant \"Freezer: \" prefix; module tag [freezer] already identifies the subsystem", relSlash)
		}

		// 3. Enforce structured logging call invariants across ALL production Go files
		// (including sibling files that reference a package-level Module declared in
		// another file without importing common/log directly).
		ast.Inspect(fileAST, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			// Disallow legacy alias names in NewModule(...).
			if sel.Sel.Name == "NewModule" {
				if ident, ok := sel.X.(*ast.Ident); ok && gtronLogAliases[ident.Name] && len(call.Args) == 1 {
					if lit, ok := call.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						if modName, unqErr := strconv.Unquote(lit.Value); unqErr == nil {
							if canonical := CanonicalModule(modName); canonical != modName {
								pos := fset.Position(call.Pos())
								t.Errorf("%s:%d uses legacy module alias %q in NewModule; use canonical %q", relSlash, pos.Line, modName, canonical)
							}
						}
					}
				}
				return true
			}
			// Inspect Trace/Debug/Info/Warn/Error/Crit calls on logger variables/packages.
			switch sel.Sel.Name {
			case "Trace", "Debug", "Info", "Warn", "Error", "Crit":
			default:
				return true
			}
			if !looksLikeLoggerRecv(sel.X, gtronLogAliases) || call.Ellipsis.IsValid() || len(call.Args) < 1 {
				return true
			}
			kv := call.Args[1:]
			if len(kv)%2 != 0 {
				pos := fset.Position(call.Pos())
				t.Errorf("%s:%d %s call has odd key/value argument count (%d)", relSlash, pos.Line, sel.Sel.Name, len(kv))
				return true
			}
			for i := 0; i < len(kv); i += 2 {
				lit, ok := kv[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				key, unqErr := strconv.Unquote(lit.Value)
				if unqErr != nil {
					continue
				}
				pos := fset.Position(lit.Pos())
				if key == "error" {
					t.Errorf("%s:%d uses key %q in %s call; standardize on \"err\"", relSlash, pos.Line, key, sel.Sel.Name)
				}
				if key == "err" {
					if ident, ok := kv[i+1].(*ast.Ident); ok && ident.Name == "nil" {
						t.Errorf("%s:%d logs literal \"err\", nil in %s call; omit err on success", relSlash, pos.Line, sel.Sel.Name)
					}
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo: %v", err)
	}
}

func looksLikeLoggerRecv(expr ast.Expr, gtronLogAliases map[string]bool) bool {
	switch x := expr.(type) {
	case *ast.Ident:
		if gtronLogAliases[x.Name] {
			return true
		}
		lower := strings.ToLower(x.Name)
		return lower == "log" || lower == "logger" || strings.HasSuffix(lower, "log") || strings.HasSuffix(lower, "logger")
	case *ast.SelectorExpr:
		lower := strings.ToLower(x.Sel.Name)
		return lower == "log" || lower == "logger" || strings.HasSuffix(lower, "log") || strings.HasSuffix(lower, "logger")
	default:
		return false
	}
}
