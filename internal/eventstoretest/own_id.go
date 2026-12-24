package eventstoretest

import (
	"strings"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// OwnID returns the <eventType>Id field of an event, or "" when it is missing.
func OwnID(event eventstore.DomainEvent) string {
	if event.EventType == "" {
		return ""
	}
	id, _ := event.Data[strings.ToLower(event.EventType[:1])+event.EventType[1:]+"Id"].(string)
	return id
}
