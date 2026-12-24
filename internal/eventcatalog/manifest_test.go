package eventcatalog

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

func TestApplicationManifestIsValid(t *testing.T) {
	if err := Application("go_orisun_datastar").Validate(); err != nil {
		t.Fatal(err)
	}
}

// An event type is a constant whose value is its own name, declared in the
// events.go of its package. One left out of the manifest cannot be saved, so
// catch it here instead of in a running command.
func TestApplicationManifestOwnsEveryDeclaredEventType(t *testing.T) {
	files, err := filepath.Glob("../features/*/events.go")
	if err != nil {
		t.Fatal(err)
	}
	var declared []string
	for _, path := range append(files, "../auth/events.go") {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range file.Decls {
			constants, ok := declaration.(*ast.GenDecl)
			if !ok || constants.Tok != token.CONST {
				continue
			}
			for _, spec := range constants.Specs {
				value := spec.(*ast.ValueSpec)
				for i, name := range value.Names {
					if i >= len(value.Values) {
						continue
					}
					if literal, ok := value.Values[i].(*ast.BasicLit); ok && literal.Value == strconv.Quote(name.Name) {
						declared = append(declared, name.Name)
					}
				}
			}
		}
	}
	owned := Application("app").EventTypes
	for _, eventType := range declared {
		if !slices.Contains(owned, eventType) {
			t.Errorf("%s is declared in events.go but missing from the manifest", eventType)
		}
	}
	for _, eventType := range owned {
		if !slices.Contains(declared, eventType) {
			t.Errorf("the manifest owns %s, which no events.go declares", eventType)
		}
	}
}
