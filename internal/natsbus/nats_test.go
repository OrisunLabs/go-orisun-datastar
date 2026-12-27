package natsbus

import (
	"context"
	"testing"
)

func TestBusRejectsSubjectsThatAddressMoreOrLessThanOneChannel(t *testing.T) {
	bus := &Bus{} // Rejected before the connection is used.
	for _, subject := range []string{"", "todo.", ".todo", "todo..user", "todo.*", "todo.>", "todo.a b", "todo.a\tb", "todo.a\nb"} {
		if err := bus.Publish(t.Context(), subject, nil); err == nil {
			t.Errorf("published to %q", subject)
		}
		if _, err := bus.Subscribe(t.Context(), subject, func(context.Context, []byte) {}); err == nil {
			t.Errorf("subscribed to %q", subject)
		}
	}
	if err := validSubject("todo.0197a5c2-0000-7000-8000-000000000001"); err != nil {
		t.Error(err)
	}
}
