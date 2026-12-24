package commandclock_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// wallClockAllowed are the files that read the wall clock for something other
// than a business moment: infrastructure timing, sessions (which PostgreSQL
// expires with its own now()) and delivery metadata.
var wallClockAllowed = map[string]bool{
	"internal/commandclock/commandclock.go":        true,
	"internal/eventstore/command_metadata.go":      true,
	"internal/eventstore/event_handler.go":         true,
	"internal/eventstore/event_handler_metrics.go": true,
	"internal/eventstore/orisun_embedded.go":       true,
	"internal/httpui/rate_limit.go":                true,
	"internal/httpui/request_logging.go":           true,
	"internal/httpui/router.go":                    true,
	"internal/auth/session_manager.go":             true,
}

func TestBusinessMomentsReadTheInjectedClock(t *testing.T) {
	root := filepath.Join("..", "..")
	unused := map[string]bool{}
	for file := range wallClockAllowed {
		unused[file] = true
	}
	for _, dir := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				selector, ok := node.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg, ok := selector.X.(*ast.Ident)
				if !ok || pkg.Name != "time" || (selector.Sel.Name != "Now" && selector.Sel.Name != "Since" && selector.Sel.Name != "Until") {
					return true
				}
				delete(unused, rel)
				if !wallClockAllowed[rel] {
					t.Errorf("%s: read commandclock.Now(ctx) instead of time.%s for a business moment", fset.Position(selector.Pos()), selector.Sel.Name)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for file := range unused {
		t.Errorf("%s no longer reads the wall clock: remove it from wallClockAllowed", file)
	}
}
