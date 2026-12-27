package eventstore

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
)

// Manifest declares everything one event boundary holds. A boundary is a
// separate event log: it has its own positions, and one save or consistency
// check never spans two of them.
type Manifest struct {
	// Boundary is the stored name. Renaming it starts an empty event log.
	Boundary    string
	Description string
	// EventTypes are the only types the boundary's store saves, reads or
	// subscribes to.
	EventTypes []string
	Indexes    []BoundaryIndexDefinition
	// EventHandlers are the names of the handlers that consume this boundary.
	EventHandlers []string
}

// Validate reports the first mistake that would otherwise surface as a query
// that silently matches nothing, or as a half-installed boundary.
func (m Manifest) Validate() error {
	if err := boundarymodel.ValidateName(m.Boundary); err != nil {
		return err
	}
	if len(m.EventTypes) == 0 {
		return fmt.Errorf("boundary %q owns no event types", m.Boundary)
	}
	if err := uniqueNames(m.EventTypes); err != nil {
		return fmt.Errorf("boundary %q event types: %w", m.Boundary, err)
	}
	if err := uniqueNames(m.EventHandlers); err != nil {
		return fmt.Errorf("boundary %q event handlers: %w", m.Boundary, err)
	}
	ownIDs := make(map[string]struct{}, len(m.EventTypes))
	for _, eventType := range m.EventTypes {
		ownIDs[OwnIDField(eventType)] = struct{}{}
	}
	names := make([]string, 0, len(m.Indexes))
	for _, index := range m.Indexes {
		names = append(names, index.Name)
		if len(index.Fields) == 0 || len(index.EventTypes) == 0 {
			return fmt.Errorf("boundary %q index %q needs fields and event types", m.Boundary, index.Name)
		}
		if size := len(m.Boundary + "_" + index.Name + "_idx"); size > 63 {
			return fmt.Errorf("boundary %q index %q makes a %d-byte database name; the limit is 63, so that it also fits PostgreSQL", m.Boundary, index.Name, size)
		}
		for _, eventType := range index.EventTypes {
			if !slices.Contains(m.EventTypes, eventType) {
				return fmt.Errorf("boundary %q index %q names event type %q, which the boundary does not own", m.Boundary, index.Name, eventType)
			}
		}
		for _, field := range index.Fields {
			scope, scoped := strings.CutPrefix(field, "scopes.")
			if _, owned := ownIDs[scope]; scoped && !owned {
				return fmt.Errorf("boundary %q index %q field %q does not name an event the boundary owns", m.Boundary, index.Name, field)
			}
		}
	}
	if err := uniqueNames(names); err != nil {
		return fmt.Errorf("boundary %q indexes: %w", m.Boundary, err)
	}
	return nil
}

// OwnIDField is the data field that identifies a fact of the given type.
func OwnIDField(eventType string) string {
	if eventType == "" {
		return ""
	}
	return strings.ToLower(eventType[:1]) + eventType[1:] + "Id"
}

func uniqueNames(names []string) error {
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name == "" || strings.TrimSpace(name) != name {
			return errors.New("a name is blank or has surrounding whitespace")
		}
		if _, duplicate := seen[name]; duplicate {
			return fmt.Errorf("%q is declared twice", name)
		}
		seen[name] = struct{}{}
	}
	return nil
}
