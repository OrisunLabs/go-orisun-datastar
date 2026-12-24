package eventstore

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	orisunapi "github.com/OrisunLabs/Orisun/orisun"
)

type BoundaryIndexDefinition struct {
	Name       string
	Fields     []string
	EventTypes []string
}

func ensureIndexes(ctx context.Context, manager orisunapi.BoundaryIndexManager, manifest Manifest) error {
	for _, definition := range manifest.Indexes {
		fields := make([]orisunapi.BoundaryIndexField, 0, len(definition.Fields))
		for _, field := range definition.Fields {
			fields = append(fields, orisunapi.BoundaryIndexField{JsonKey: toOrisunQueryKey(field), ValueType: "text"})
		}

		conditions := make([]orisunapi.BoundaryIndexCondition, 0, len(definition.EventTypes))
		for _, eventType := range definition.EventTypes {
			conditions = append(conditions, orisunapi.BoundaryIndexCondition{Key: toOrisunQueryKey(EventTypeField), Operator: "=", Value: eventType})
		}

		combinator := orisunapi.IndexCombinatorAND
		if len(conditions) > 1 {
			combinator = orisunapi.IndexCombinatorOR
		}
		err := manager.CreateBoundaryIndex(ctx, manifest.Boundary, definition.Name, fields, conditions, combinator)
		if err != nil && isDuplicateIndexError(err) {
			// Installing the same definition again succeeds, so this one differs
			// from what is stored. Queries still work, only without the new index.
			slog.Warn("event index keeps its older definition; give the changed index a new name", "boundary", manifest.Boundary, "index", definition.Name, "err", err)
			continue
		}
		if err != nil {
			return fmt.Errorf("install index %q of event boundary %q: %w", definition.Name, manifest.Boundary, err)
		}
	}
	return nil
}

func isDuplicateIndexError(err error) bool {
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "already exists") || strings.Contains(message, "duplicate") || strings.Contains(message, "exists")
}
