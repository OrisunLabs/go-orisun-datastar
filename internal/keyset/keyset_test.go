package keyset

import (
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

type row struct{ Position }

func place(r row) Position { return r.Position }

// register holds n rows, newest first. Every two rows share a moment.
func register(n int) []row {
	rows := make([]row, n)
	for i := range rows {
		rows[i] = row{Position{time.Date(2026, 1, 1, 0, (n-i)/2, 0, 1000, time.UTC), fmt.Sprintf("00000000-0000-7000-8000-%012d", n-i)}}
	}
	return rows
}

func fetchFrom(rows []row) func(Cursor, int) ([]row, error) {
	return func(cursor Cursor, limit int) ([]row, error) {
		var found []row
		for _, candidate := range rows {
			if cursor.From != nil {
				order := candidate.At.Compare(cursor.From.At)
				if order == 0 {
					order = strings.Compare(candidate.ID, cursor.From.ID)
				}
				if cursor.Newer && order <= 0 || !cursor.Newer && order >= 0 {
					continue
				}
			}
			found = append(found, candidate)
		}
		if cursor.Newer {
			slices.Reverse(found)
		}
		return found[:min(len(found), limit)], nil
	}
}

func follow(t *testing.T, link string) Cursor {
	t.Helper()
	address, err := url.Parse(link)
	if err != nil {
		t.Fatal(err)
	}
	if address.Query().Get("status") != "done" {
		t.Fatalf("link lost the filter: %s", link)
	}
	cursor, err := ReadCursor(address.Query())
	if err != nil {
		t.Fatal(err)
	}
	return cursor
}

func TestPagesCoverEveryRowOnceInBothDirections(t *testing.T) {
	filters := url.Values{"status": {"done"}}
	for n := range 12 {
		rows := register(n)
		fetch := fetchFrom(rows)
		var pages []Page[row]
		var seen []row
		for cursor := (Cursor{}); ; {
			page, err := Load(cursor, 3, place, fetch)
			if err != nil {
				t.Fatal(err)
			}
			pages, seen = append(pages, page), append(seen, page.Rows...)
			_, older := page.Links("/list", filters)
			if older == "" {
				break
			}
			cursor = follow(t, older)
		}
		if len(seen) != n || n > 0 && !reflect.DeepEqual(seen, rows) {
			t.Fatalf("%d rows: saw %d going down", n, len(seen))
		}
		if pages[0].Newer != nil {
			t.Fatal("the first page links to newer rows")
		}
		for i := len(pages) - 1; i > 0; i-- {
			newer, _ := pages[i].Links("/list", filters)
			back, err := Load(follow(t, newer), 3, place, fetch)
			if err != nil || !reflect.DeepEqual(back, pages[i-1]) {
				t.Fatalf("%d rows: going up from page %d gave %+v, want %+v (%v)", n, i, back, pages[i-1], err)
			}
		}
	}
}

func TestNewRowsDoNotShiftAPage(t *testing.T) {
	rows := register(7)
	first, _ := Load(Cursor{}, 3, place, fetchFrom(rows[1:]))
	second, err := Load(Cursor{From: first.Older}, 3, place, fetchFrom(rows))
	if err != nil || !reflect.DeepEqual(second.Rows, rows[4:]) {
		t.Fatalf("%+v, %v", second.Rows, err)
	}
}

func TestReadCursorRefusesForeignAddresses(t *testing.T) {
	valid := Position{time.Unix(1, 0), "00000000-0000-7000-8000-000000000001"}.String()
	for _, query := range []string{"before=x", "before=" + strings.Split(valid, "_")[0], "after=2026-01-01T00:00:00Z_1", "before=" + valid + "&after=" + valid} {
		values, err := url.ParseQuery(query)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ReadCursor(values); err == nil {
			t.Errorf("accepted %s", query)
		}
	}
}
