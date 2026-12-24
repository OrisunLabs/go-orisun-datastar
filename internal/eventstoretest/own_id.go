package eventstoretest

import "github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"

// OwnID returns the <eventType>Id field of an event, or "" when it is missing.
func OwnID(event eventstore.DomainEvent) string {
	id, _ := event.Data[eventstore.OwnIDField(event.EventType)].(string)
	return id
}
