package developmentseed

import (
	"context"
	"sync"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
)

// historyDays is how far back the demo history of a reseed begins. It must
// exceed the sum of all pauses in one seed run.
const historyDays = 14

// Clock dates a fresh demo history over the past two weeks, so pages show
// believable dates. It stands still until the seed pauses between steps. Attach
// it with commandclock.WithClock, and only for a database that starts empty:
// existing facts would be newer than the ones it dates.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock starts at 09:00 UTC, two weeks before now.
func NewClock(now time.Time) *Clock {
	now = now.UTC()
	return &Clock{now: time.Date(now.Year(), now.Month(), now.Day()-historyDays, 9, 0, 0, 0, time.UTC)}
}

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *Clock) advance(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(by)
}

// pause lets demo time pass. On any other clock it does nothing.
func pause(ctx context.Context, by time.Duration) {
	if clock, ok := commandclock.ClockOf(ctx).(*Clock); ok {
		clock.advance(by)
	}
}
