// Package justsaved lets a person see what they just saved. A command returns
// once its events are stored, and the read model behind the next page follows a
// moment later. These helpers wait for that moment, within a limit.
package justsaved

import (
	"context"
	"errors"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

const (
	// Patience bounds the wait, so a stopped projection delays a page but never
	// blocks it.
	Patience = 3 * time.Second
	// recheck covers a change notification that was lost or never subscribed to.
	recheck = 250 * time.Millisecond
)

// Wait returns true as soon as reached does, checking again after every change
// published on channel. It returns false when Patience runs out, ctx ends or
// reached fails. The save has already succeeded, so callers carry on either way.
func Wait(ctx context.Context, subscriber eventstore.MessageSubscriber, channel string, reached func(context.Context) (bool, error)) bool {
	ctx, cancel := context.WithTimeout(ctx, Patience)
	defer cancel()
	if ok, err := reached(ctx); ok || err != nil {
		return ok && err == nil
	}
	changed := make(chan struct{}, 1)
	// Subscribing before the next check leaves no gap for a change to fall into.
	if subscription, err := subscriber.Subscribe(ctx, channel, func(context.Context, []byte) {
		select {
		case changed <- struct{}{}:
		default:
		}
	}); err == nil {
		defer subscription.Close()
	}
	ticker := time.NewTicker(recheck)
	defer ticker.Stop()
	for {
		if ok, err := reached(ctx); ok || err != nil {
			return ok && err == nil
		}
		select {
		case <-changed:
		case <-ticker.C:
		case <-ctx.Done():
			return false
		}
	}
}

// Read is for the page of a single record. It returns what read finds, and
// while read answers eventstore.ErrNotFound it waits for the record to appear
// before answering that it does not exist. Any other error returns at once.
func Read[T any](ctx context.Context, subscriber eventstore.MessageSubscriber, channel string, read func(context.Context) (T, error)) (T, error) {
	var found T
	err := eventstore.ErrNotFound
	Wait(ctx, subscriber, channel, func(ctx context.Context) (bool, error) {
		next, nextErr := read(ctx)
		// A read cut off by the limit says nothing about the record.
		if ctx.Err() != nil && nextErr != nil {
			return false, nextErr
		}
		found, err = next, nextErr
		return !errors.Is(err, eventstore.ErrNotFound), nil
	})
	return found, err
}
