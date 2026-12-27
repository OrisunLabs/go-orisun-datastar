package uuidv7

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

// Parsing UUIDs is allowed anywhere; fresh allocation has one Go authority.
func TestFreshUUIDAllocationUsesUtility(t *testing.T) {
	root := filepath.Join("..", "..")
	for _, dir := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || path == filepath.Join(root, "internal", "uuidv7", "uuidv7.go") {
				return nil
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			imports := make(map[string]bool)
			for _, imp := range f.Imports {
				pkg, err := strconv.Unquote(imp.Path.Value)
				if err != nil {
					return err
				}
				if pkg != "github.com/google/uuid" {
					continue
				}
				name := "uuid"
				if imp.Name != nil {
					name = imp.Name.Name
				}
				if name == "." {
					t.Errorf("%s: dot UUID import bypasses generation ownership", path)
				}
				imports[name] = true
			}
			ast.Inspect(f, func(n ast.Node) bool {
				s, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				p, ok := s.X.(*ast.Ident)
				if ok && imports[p.Name] && strings.HasPrefix(s.Sel.Name, "New") {
					t.Errorf("%s: allocate UUIDs through internal/uuidv7", fset.Position(s.Pos()))
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, dir := range []string{"internal/views", "static"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || (!strings.HasSuffix(path, ".templ") && !strings.HasSuffix(path, ".js")) {
				return nil
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if strings.Contains(string(source), "randomUUID") {
				t.Errorf("%s: allocate IDs on the server through internal/uuidv7", path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
