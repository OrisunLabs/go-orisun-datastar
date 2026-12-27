package developmentseed

import (
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstoretest"
)

func TestSeedClockSpreadsHistoryOverThePast(t *testing.T) {
	// Just after midnight leaves the least room before now.
	now := time.Date(2026, 3, 1, 0, 0, 1, 0, time.UTC)
	clock := NewClock(now)
	start := clock.Now()
	if want := time.Date(2026, 2, 15, 9, 0, 0, 0, time.UTC); !start.Equal(want) {
		t.Fatalf("starts at %s, want %s", start, want)
	}
	store, keys := eventstoretest.New(t), memoryKeys{}
	ctx := commandclock.WithClock(t.Context(), clock)
	first, err := Seed(ctx, store, keys)
	if err != nil {
		t.Fatal(err)
	}
	if end := clock.Now(); !end.Before(now) || end.Sub(start) < 7*day {
		t.Fatalf("history runs from %s to %s, seen at %s", start, end, now)
	}
	facts := len(allFacts(t, store))
	// Later runs use the wall clock and must recognize the same history.
	second, err := Seed(t.Context(), store, keys)
	if err != nil || len(allFacts(t, store)) != facts || first.Users[0].ID != second.Users[0].ID {
		t.Fatalf("rerun changed the history: %v", err)
	}
}
