// Package commandclock supplies the moment at which a command executes.
//
// Commands read it from Now instead of the wall clock, so expiry rules and
// recorded times can be tested at exact instants. The clock travels in the
// context: event handlers and HTTP requests inherit the one attached to the
// process's root context, and the wall clock applies when none is attached.
package commandclock

import (
	"context"
	"time"
)

// Clock answers the current instant.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

type fixedClock time.Time

func (f fixedClock) Now() time.Time { return time.Time(f) }

type clockKey struct{}

// WithClock returns a context whose commands read the moment from clock.
func WithClock(ctx context.Context, clock Clock) context.Context {
	return context.WithValue(ctx, clockKey{}, clock)
}

// WithNow returns a context whose commands execute at the given instant.
func WithNow(ctx context.Context, now time.Time) context.Context {
	return WithClock(ctx, fixedClock(now))
}

// ClockOf is the clock attached to ctx, or the wall clock when none is.
func ClockOf(ctx context.Context) Clock {
	if clock, ok := ctx.Value(clockKey{}).(Clock); ok {
		return clock
	}
	return systemClock{}
}

// Now returns the command moment in UTC. A command that uses the moment more
// than once reads it once, so its decision and its event agree.
func Now(ctx context.Context) time.Time {
	return ClockOf(ctx).Now().UTC()
}
