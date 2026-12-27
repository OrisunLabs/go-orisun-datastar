// Package architecture_test holds rules that span packages.
package architecture_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/OrisunLabs/go-orisun-datastar/internal/sqlitetest"
)

const root = "../.."

// readModelEvidence names the child table that records which occurrences built
// each read model. Models are the ones sqlc generates from the migrations.
var readModelEvidence = map[string]string{
	"AuthUser":               "AuthEventPosition",
	"AnnouncementItem":       "AnnouncementEventPosition",
	"AnnouncementChangeItem": "AnnouncementChangeEventPosition",
	"ProfileStat":            "ProfileEventPosition",
	"TodoItem":               "TodoEventPosition",
}

func models(t *testing.T) map[string]*ast.StructType {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, "internal/dbsql/models.go"), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]*ast.StructType{}
	ast.Inspect(file, func(node ast.Node) bool {
		if spec, ok := node.(*ast.TypeSpec); ok {
			if model, ok := spec.Type.(*ast.StructType); ok {
				found[spec.Name.Name] = model
			}
		}
		return true
	})
	if len(found) == 0 {
		t.Fatal("no generated models found")
	}
	return found
}

func hasField(model *ast.StructType, name string) bool {
	return model != nil && slices.ContainsFunc(model.Fields.List, func(field *ast.Field) bool {
		return slices.ContainsFunc(field.Names, func(ident *ast.Ident) bool { return ident.Name == name })
	})
}

// SQLite keeps JSON in ordinary text columns, so the check looks for what such
// columns need: a JSON type, constraint or function in the migrated schema.
func TestColumnsHoldOneValue(t *testing.T) {
	db := sqlitetest.New(t)
	rows, err := db.QueryContext(t.Context(), "SELECT name, lower(sql) FROM sqlite_master WHERE sql IS NOT NULL")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	checked := 0
	for rows.Next() {
		var name, definition string
		if err := rows.Scan(&name, &definition); err != nil {
			t.Fatal(err)
		}
		checked++
		if strings.Contains(definition, "json") {
			t.Errorf("%s holds JSON: store one value per column and a child table per repeated value", name)
		}
	}
	if err := rows.Err(); err != nil || checked == 0 {
		t.Fatalf("checked %d definitions, error = %v", checked, err)
	}
}

func TestReadModelsRecordTheirOccurrences(t *testing.T) {
	found := models(t)
	for name, model := range found {
		if hasField(model, "LastEventCommitPosition") && readModelEvidence[name] == "" {
			t.Errorf("%s is built from events: add an <owner>_event_positions table and list it in readModelEvidence", name)
		}
	}
	for name, evidence := range readModelEvidence {
		for _, field := range []string{"RowKey", "CommitPosition", "PreparePosition", "EventType"} {
			if !hasField(found[evidence], field) {
				t.Errorf("%s evidence %s has no %s", name, evidence, field)
			}
		}
	}

	files, err := filepath.Glob(filepath.Join(root, "migrations/*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	var schema strings.Builder
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		schema.Write(data)
	}
	tables := regexp.MustCompile(`(?s)CREATE TABLE IF NOT EXISTS (\w+_event_positions)\s*\((.*?)\n\)`).FindAllStringSubmatch(schema.String(), -1)
	if len(tables) != len(readModelEvidence) {
		t.Errorf("found %d evidence tables, want %d", len(tables), len(readModelEvidence))
	}
	for _, table := range tables {
		if !strings.Contains(table[2], "PRIMARY KEY (row_key, commit_position, prepare_position)") {
			t.Errorf("%s: the primary key must be (row_key, commit_position, prepare_position)", table[1])
		}
		if !regexp.MustCompile(`CREATE UNIQUE INDEX IF NOT EXISTS \w+ ON ` + table[1] + ` \(commit_position, prepare_position\)`).MatchString(schema.String()) {
			t.Errorf("%s: replay looks occurrences up by position, so add a unique index on (commit_position, prepare_position)", table[1])
		}
	}
}

// directSQL reports calls that run SQL without a generated query. Only calls
// with arguments count, because url.URL.Query takes none.
func directSQL(file *ast.File) []*ast.SelectorExpr {
	var calls []*ast.SelectorExpr
	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && len(call.Args) > 0 {
			if method, ok := call.Fun.(*ast.SelectorExpr); ok &&
				slices.Contains([]string{"Exec", "ExecContext", "Query", "QueryContext", "QueryRow", "QueryRowContext", "Prepare", "PrepareContext"}, method.Sel.Name) {
				calls = append(calls, method)
			}
		}
		return true
	})
	return calls
}

// Migrations run SQL files and dbsql is the generated code; everything else
// goes through a query in queries/, where sqlc checks it against the schema.
func TestSQLRunsThroughGeneratedQueries(t *testing.T) {
	checked := 0
	for _, dir := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if slash := filepath.ToSlash(path); strings.HasSuffix(slash, "internal/dbsql") || strings.HasSuffix(slash, "internal/appdb") || strings.HasSuffix(slash, "internal/sqlitetest") {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			checked++
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			for _, call := range directSQL(file) {
				t.Errorf("%s: %s runs SQL directly: add the query to queries/ and use the generated method", fset.Position(call.Pos()), call.Sel.Name)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if checked == 0 {
		t.Fatal("no production files checked")
	}
}

func TestDirectSQLGuardSeesRealCalls(t *testing.T) {
	for source, want := range map[string]int{
		`db.ExecContext(ctx, "DELETE FROM x")`:          1,
		`tx.QueryRowContext(ctx, statement).Scan(&got)`: 1,
		`db.Query(statement)`:                           1,
		`request.URL.Query().Get("page")`:               0,
		`queries.ListTodos(ctx, user)`:                  0,
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "", "package p; func f() { "+source+" }", 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(directSQL(file)); got != want {
			t.Errorf("%s: found %d direct calls, want %d", source, got, want)
		}
	}
}
