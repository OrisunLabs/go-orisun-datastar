// Package uuidv7 owns allocation of time-ordered UUIDs.
package uuidv7

import "github.com/google/uuid"

// New allocates a UUIDv7 using cryptographic randomness. Entropy failure is fatal.
func New() uuid.UUID {
	return uuid.Must(uuid.NewV7())
}

// NewString allocates a canonical UUIDv7 string.
func NewString() string {
	return New().String()
}
