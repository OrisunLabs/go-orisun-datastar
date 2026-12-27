// Package keyset pages through a register ordered by time and ID, newest first.
// A page starts at the last row seen instead of at a row number, so rows added
// meanwhile never shift or repeat others, and deep pages cost what the first does.
package keyset

import (
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ErrInvalidCursor refuses an address that this package did not write.
var ErrInvalidCursor = errors.New("invalid page address")

const (
	olderParameter = "before"
	newerParameter = "after"
)

// Position is a row's place in the register.
type Position struct {
	At time.Time
	ID string
}

func (p Position) String() string { return p.At.UTC().Format(time.RFC3339Nano) + "_" + p.ID }

func parsePosition(text string) (Position, error) {
	instant, id, _ := strings.Cut(text, "_")
	at, err := time.Parse(time.RFC3339Nano, instant)
	if err != nil {
		return Position{}, ErrInvalidCursor
	}
	if _, err := uuid.Parse(id); err != nil {
		return Position{}, ErrInvalidCursor
	}
	return Position{At: at, ID: id}, nil
}

// Cursor asks for the page next to a row. The zero Cursor is the first page.
type Cursor struct {
	From *Position
	// Newer asks for the rows before From on the page, not those after it.
	Newer bool
}

// ReadCursor reads the cursor that Page wrote into an address.
func ReadCursor(query url.Values) (Cursor, error) {
	older, newer := query.Get(olderParameter), query.Get(newerParameter)
	switch {
	case older == "" && newer == "":
		return Cursor{}, nil
	case older != "" && newer != "":
		return Cursor{}, ErrInvalidCursor
	}
	position, err := parsePosition(older + newer)
	if err != nil {
		return Cursor{}, err
	}
	return Cursor{From: &position, Newer: newer != ""}, nil
}

// Page is one page of rows, newest first. Newer and Older are nil when there is
// nothing on that side.
type Page[T any] struct {
	Rows         []T
	Newer, Older *Position
}

// Links returns the addresses of the neighboring pages, empty where there is
// none. Filters are kept.
func (p Page[T]) Links(path string, filters url.Values) (newer, older string) {
	link := func(parameter string, position *Position) string {
		if position == nil {
			return ""
		}
		query := url.Values{}
		for name, values := range filters {
			query[name] = values
		}
		query.Set(parameter, position.String())
		return path + "?" + query.Encode()
	}
	return link(newerParameter, p.Newer), link(olderParameter, p.Older)
}

// Load reads one page. Fetch returns at most limit rows next to the cursor,
// nearest first: newest first normally, oldest first when cursor.Newer is set.
func Load[T any](cursor Cursor, size int, position func(T) Position, fetch func(cursor Cursor, limit int) ([]T, error)) (Page[T], error) {
	rows, err := fetch(cursor, size+1) // One extra row tells whether more follow.
	if err != nil {
		return Page[T]{}, err
	}
	more := len(rows) > size
	if cursor.Newer && !more {
		// The top is in reach, so show it as a full first page.
		return Load(Cursor{}, size, position, fetch)
	}
	rows = rows[:min(len(rows), size)]
	if cursor.Newer {
		slices.Reverse(rows)
	}
	page := Page[T]{Rows: rows}
	if len(rows) == 0 {
		return page, nil
	}
	if cursor.From != nil {
		first := position(rows[0])
		page.Newer = &first
	}
	if more || cursor.Newer {
		last := position(rows[len(rows)-1])
		page.Older = &last
	}
	return page, nil
}
