package core

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func cachedAccountSource(call *ast.CallExpr) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch selector.Sel.Name {
	case "GetAccount", "AccountReference", "AccountResourceReference":
		return true
	default:
		return false
	}
}

func cachedAccountMutator(name string) bool {
	for _, prefix := range []string{"Set", "Add", "Reduce", "Remove", "Clear", "Initialize", "Invalidate"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// TestExecutionCodeDoesNotMutateCachedAccountReferences guards the ownership
// invariant that GetAccount and explicit reference helpers expose read-only
// cached wrappers; all mutations must go through StateDB so snapshots,
// journaling, and MuHash delta capture observe them.
func TestExecutionCodeDoesNotMutateCachedAccountReferences(t *testing.T) {
	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve test source path")
	}
	repositoryRoot := filepath.Dir(filepath.Dir(testFile))
	for _, directory := range []string{"actuator", "core", "vm"} {
		root := filepath.Join(repositoryRoot, directory)
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				if path == filepath.Join(repositoryRoot, "core", "state") || path == filepath.Join(repositoryRoot, "core", "types") {
					return filepath.SkipDir
				}
				return nil
			}
			if filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			fileSet := token.NewFileSet()
			file, parseErr := parser.ParseFile(fileSet, path, nil, 0)
			if parseErr != nil {
				return parseErr
			}
			for _, declaration := range file.Decls {
				function, isFunction := declaration.(*ast.FuncDecl)
				if !isFunction || function.Body == nil {
					continue
				}
				cached := map[string]struct{}{}
				ast.Inspect(function.Body, func(node ast.Node) bool {
					switch statement := node.(type) {
					case *ast.AssignStmt:
						if len(statement.Lhs) != len(statement.Rhs) {
							return true
						}
						for index, rhs := range statement.Rhs {
							call, isCall := rhs.(*ast.CallExpr)
							identifier, isIdentifier := statement.Lhs[index].(*ast.Ident)
							if isCall && isIdentifier && cachedAccountSource(call) {
								cached[identifier.Name] = struct{}{}
							}
						}
					case *ast.ValueSpec:
						if len(statement.Names) != len(statement.Values) {
							return true
						}
						for index, rhs := range statement.Values {
							call, isCall := rhs.(*ast.CallExpr)
							if isCall && cachedAccountSource(call) {
								cached[statement.Names[index].Name] = struct{}{}
							}
						}
					}
					return true
				})
				ast.Inspect(function.Body, func(node ast.Node) bool {
					call, isCall := node.(*ast.CallExpr)
					if isCall {
						selector, isSelector := call.Fun.(*ast.SelectorExpr)
						if isSelector && cachedAccountMutator(selector.Sel.Name) {
							switch receiver := selector.X.(type) {
							case *ast.Ident:
								if _, live := cached[receiver.Name]; live {
									t.Errorf("%s:%d %s mutates cached account %s via %s", path, fileSet.Position(call.Pos()).Line, function.Name.Name, receiver.Name, selector.Sel.Name)
								}
							case *ast.CallExpr:
								if cachedAccountSource(receiver) {
									t.Errorf("%s:%d %s directly mutates cached account via %s", path, fileSet.Position(call.Pos()).Line, function.Name.Name, selector.Sel.Name)
								}
							}
						}
					}
					assignment, isAssignment := node.(*ast.AssignStmt)
					if !isAssignment {
						return true
					}
					for _, lhs := range assignment.Lhs {
						field, isField := lhs.(*ast.SelectorExpr)
						if !isField {
							continue
						}
						protoCall, isProtoCall := field.X.(*ast.CallExpr)
						if !isProtoCall {
							continue
						}
						protoSelector, isProtoSelector := protoCall.Fun.(*ast.SelectorExpr)
						if !isProtoSelector {
							continue
						}
						receiver, isReceiver := protoSelector.X.(*ast.Ident)
						if isReceiver && protoSelector.Sel.Name == "Proto" {
							if _, live := cached[receiver.Name]; live {
								t.Errorf("%s:%d %s assigns through cached account %s.Proto().%s", path, fileSet.Position(lhs.Pos()).Line, function.Name.Name, receiver.Name, field.Sel.Name)
							}
						}
					}
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", directory, err)
		}
	}
}
