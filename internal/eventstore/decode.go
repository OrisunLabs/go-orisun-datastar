package eventstore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/google/uuid"
)

// DecodeData reads an event's data into target and enforces the exact stored
// shape: no unknown, missing or null fields. An absent optional field needs
// omitempty in the contract.
func DecodeData(event DomainEvent, eventType string, target any) error {
	if event.EventType != eventType {
		return fmt.Errorf("%w: expected %s, got %s", ErrInvalidEvent, eventType, event.EventType)
	}
	encoded, err := json.Marshal(event.Data)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEvent, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEvent, err)
	}
	if !reflect.DeepEqual(MustData(target), event.Data) {
		return fmt.Errorf("%w: missing, null or noncanonical fields in %s", ErrInvalidEvent, eventType)
	}
	return nil
}

// CanonicalID reports whether every value is a nonzero UUID in its usual form.
func CanonicalID(values ...string) bool {
	for _, value := range values {
		parsed, err := uuid.Parse(value)
		if err != nil || parsed == uuid.Nil || parsed.String() != value {
			return false
		}
	}
	return true
}

// Instant formats a moment as event contracts store it.
func Instant(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }

// ParseInstant accepts only what Instant writes.
func ParseInstant(value string) (time.Time, error) {
	at, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || at.IsZero() || Instant(at) != value {
		return time.Time{}, fmt.Errorf("%w: %q is not a canonical UTC instant", ErrInvalidEvent, value)
	}
	return at.UTC(), nil
}
