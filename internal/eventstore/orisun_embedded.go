package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/config"
	embeddedpg "github.com/OrisunLabs/Orisun/embedded/postgres"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	orisunlog "github.com/OrisunLabs/Orisun/logging"
	orisunapi "github.com/OrisunLabs/Orisun/orisun"
	"github.com/google/uuid"
	natsgo "github.com/nats-io/nats.go"
)

// EmbeddedOrisun is the running event store. It holds boundaries; events are
// saved and read through the BoundaryStore of one of them.
type EmbeddedOrisun struct {
	store *embeddedpg.Store

	mu     sync.Mutex
	opened map[string]struct{}
}

// BoundaryStore saves, reads and subscribes to the events of one boundary.
type BoundaryStore struct {
	client   OrisunBoundaryClient
	boundary string
	// owned holds the manifest's event types; nil leaves them unchecked.
	owned map[string]struct{}
}

var _ Store = (*BoundaryStore)(nil)

// OrisunBoundaryClient is the narrow embedded client shared by production and tests.
type OrisunBoundaryClient interface {
	GetWriteContext(context.Context, *orisunapi.GetWriteContextRequest) (*orisunapi.WriteContext, error)
	SaveEventsV2(context.Context, []orisunapi.EventWithMapTags, string, []*orisunapi.ConsistencyObservation) (*orisunapi.Position, error)
	GetEvents(context.Context, *orisunapi.GetEventsRequest) (orisunapi.ReadEventBatch, error)
	GetLatestByCriteria(context.Context, orisunapi.LatestByCriteriaQuery) (orisunapi.LatestByCriteriaBatch, error)
	SubscribeToEvents(context.Context, coreeventstore.SubscribeRequest, coreeventstore.EventHandler) error
}

// NewOrisunBoundaryStore adapts a client whose boundary is already provisioned.
// It has no manifest, so it accepts every event type: test fixtures use it, and
// the application uses OpenBoundary.
func NewOrisunBoundaryStore(client OrisunBoundaryClient, boundary string) *BoundaryStore {
	return &BoundaryStore{client: client, boundary: boundary}
}

// Boundary is the name of the boundary this store belongs to.
func (s *BoundaryStore) Boundary() string { return s.boundary }

type EmbeddedConfig struct {
	PostgresHost     string
	PostgresPort     string
	PostgresUser     string
	PostgresPassword string
	PostgresDatabase string
	PostgresSSLMode  string
	NATSStoreDir     string
	LogLevel         string
}

func StartEmbeddedOrisun(ctx context.Context, cfg EmbeddedConfig) (*EmbeddedOrisun, error) {
	// Orisun joins its settings into one string in which an empty value swallows
	// the next one, so it would silently store events in another database.
	if cfg.PostgresHost == "" || cfg.PostgresPort == "" || cfg.PostgresUser == "" || cfg.PostgresPassword == "" || cfg.PostgresDatabase == "" {
		return nil, errors.New("postgres host, port, user, password and database are all required")
	}
	appConfig, err := config.LoadConfig()
	if err != nil {
		return nil, err
	}
	if cfg.PostgresSSLMode == "" {
		cfg.PostgresSSLMode = "disable"
	}
	if cfg.NATSStoreDir == "" {
		cfg.NATSStoreDir = "/tmp/go-event-starter-orisun-nats"
	}
	if cfg.LogLevel == "" {
		cfg.LogLevel = "info"
	}

	appConfig.Backend.Type = "postgres"
	appConfig.Postgres.Host = cfg.PostgresHost
	appConfig.Postgres.Port = cfg.PostgresPort
	appConfig.Postgres.User = cfg.PostgresUser
	appConfig.Postgres.Password = cfg.PostgresPassword
	appConfig.Postgres.Name = cfg.PostgresDatabase
	appConfig.Postgres.SSLMode = cfg.PostgresSSLMode
	appConfig.Postgres.AdminSchema = "admin"
	appConfig.Postgres.ListenEnabled = true
	appConfig.Admin.Boundary = "orisun_admin"
	appConfig.Nats.StoreDir = cfg.NATSStoreDir
	appConfig.Nats.Port = -1
	appConfig.Nats.Cluster.Enabled = false
	appConfig.Logging.Level = cfg.LogLevel

	logger := orisunlog.InitializeDefaultLogger(appConfig.Logging)
	store, err := embeddedpg.Start(ctx, appConfig, logger)
	if err != nil {
		return nil, err
	}
	return &EmbeddedOrisun{store: store, opened: map[string]struct{}{}}, nil
}

// OpenBoundary creates the manifest's boundary when it is missing, waits until
// it is usable and installs its indexes. A boundary opens once per process, so
// two manifests cannot claim the same one.
func (s *EmbeddedOrisun) OpenBoundary(ctx context.Context, manifest Manifest) (*BoundaryStore, error) {
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, opened := s.opened[manifest.Boundary]; opened {
		return nil, fmt.Errorf("event boundary %q is already open", manifest.Boundary)
	}
	if err := ensureBoundary(ctx, s.store, manifest); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, s.store, manifest); err != nil {
		return nil, err
	}
	owned := make(map[string]struct{}, len(manifest.EventTypes))
	for _, eventType := range manifest.EventTypes {
		owned[eventType] = struct{}{}
	}
	s.opened[manifest.Boundary] = struct{}{}
	return &BoundaryStore{client: s.store, boundary: manifest.Boundary, owned: owned}, nil
}

func ensureBoundary(ctx context.Context, store *embeddedpg.Store, manifest Manifest) error {
	name := manifest.Boundary
	_, err := store.CreateBoundary(ctx, boundarymodel.Definition{
		Name:        name,
		Description: manifest.Description,
		Placement:   boundarymodel.Placement{Backend: "postgres", Namespace: "public"},
	})
	if err != nil {
		// Creation can race another instance or find an existing definition.
		// Verify the durable definition below before accepting either case.
		if _, lookupErr := store.GetBoundary(ctx, name); lookupErr != nil {
			return fmt.Errorf("create event boundary %q: %w", name, err)
		}
	}
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		// Orisun hides a new event from this lookup while an older transaction is
		// open anywhere on the server, so a boundary just created may be missing.
		boundary, lookupErr := store.GetBoundary(waitCtx, name)
		if lookupErr == nil {
			if boundary.Placement.Backend != "postgres" || boundary.Placement.Namespace != "public" {
				return fmt.Errorf("event boundary %q has unexpected placement: %+v", name, boundary.Placement)
			}
			if boundary.Status == boundarymodel.StatusFailed {
				return fmt.Errorf("event boundary %q provisioning failed: %s", name, boundary.LastError)
			}
			if boundary.Status == boundarymodel.StatusActive && store.RequireBoundaryActive(name) == nil {
				return nil
			}
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("wait for event boundary %q (a transaction left open on the server delays it): %w", name, errors.Join(waitCtx.Err(), lookupErr))
		case <-ticker.C:
		}
	}
}

// requireOwned refuses an event type of another boundary. A read of one would
// match nothing, which a command would take for "it never happened".
func (s *BoundaryStore) requireOwned(eventType string) error {
	if s.owned == nil {
		return nil
	}
	if _, owned := s.owned[eventType]; !owned {
		return fmt.Errorf("%w: boundary %q does not own event type %q", ErrForeignEvent, s.boundary, eventType)
	}
	return nil
}

func (s *BoundaryStore) requireOwnedCriteria(criteria []Criterion) error {
	for _, criterion := range criteria {
		for _, tag := range criterion.Tags {
			if tag.Key != EventTypeField {
				continue
			}
			if err := s.requireOwned(tag.Value); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *EmbeddedOrisun) Close(ctx context.Context) {
	if s == nil {
		return
	}
	if s.store != nil {
		s.store.Close(ctx)
	}
}

func (s *EmbeddedOrisun) NATSConnection() *natsgo.Conn {
	if s == nil || s.store == nil {
		return nil
	}
	return s.store.NATSConnection()
}

func (s *BoundaryStore) SaveEventsV2(ctx context.Context, events []DomainEvent, consistency []ConsistencyObservation) (WriteResult, error) {
	toSave := make([]orisunapi.EventWithMapTags, 0, len(events))
	for _, event := range events {
		if err := s.requireOwned(event.EventType); err != nil {
			return WriteResult{}, err
		}
		if err := validateEventScopePayload(event.Data); err != nil {
			return WriteResult{}, fmt.Errorf("%w: %s event: %v", ErrInvalidEvent, event.EventType, err)
		}
		toSave = append(toSave, orisunapi.EventWithMapTags{EventType: event.EventType, Data: flattenMap(event.Data), Metadata: event.Metadata})
	}
	observations := make([]*orisunapi.ConsistencyObservation, 0, len(consistency))
	for _, observation := range consistency {
		if err := s.requireOwnedCriteria(observation.Query.Criteria); err != nil {
			return WriteResult{}, err
		}
		observations = append(observations, &orisunapi.ConsistencyObservation{Query: toOrisunQuery(observation.Query), Position: toOrisunPosition(observation.Position)})
	}
	saved, err := s.client.SaveEventsV2(ctx, toSave, s.boundary, observations)
	if err != nil {
		if strings.Contains(err.Error(), "OptimisticConcurrencyException:StreamVersionConflict") {
			return WriteResult{}, fmt.Errorf("%w: %w", ErrConflict, err)
		}
		return WriteResult{}, err
	}
	return WriteResult{Position: fromOrisunPosition(saved)}, nil
}

func (s *BoundaryStore) GetEvents(ctx context.Context, from Position, count int, direction Direction, query Query) ([]ResolvedEvent, error) {
	if err := s.requireOwnedCriteria(query.Criteria); err != nil {
		return nil, err
	}
	if count <= 0 {
		count = 100
	}
	req := &orisunapi.GetEventsRequest{
		Boundary:     s.boundary,
		FromPosition: toOrisunPosition(from),
		Count:        uint32(count),
		Direction:    orisunapi.Direction_ASC,
		Query:        toOrisunQuery(query),
	}
	if direction == Backward {
		req.Direction = orisunapi.Direction_DESC
	}
	resp, err := s.client.GetEvents(ctx, req)
	if err != nil {
		return nil, err
	}
	resolved := make([]ResolvedEvent, 0, len(resp))
	for _, event := range resp {
		mapped, err := fromOrisunReadEvent(event)
		if err != nil {
			return nil, err
		}
		resolved = append(resolved, mapped)
	}
	return resolved, nil
}

func (s *BoundaryStore) GetLatestByCriteria(ctx context.Context, criteria []Criterion) (LatestByCriteriaResult, error) {
	if err := s.requireOwnedCriteria(criteria); err != nil {
		return LatestByCriteriaResult{}, err
	}
	batch, err := s.client.GetLatestByCriteria(ctx, orisunapi.LatestByCriteriaQuery{
		Boundary: s.boundary,
		Criteria: toOrisunReadCriteria(criteria),
	})
	if err != nil {
		return LatestByCriteriaResult{}, err
	}
	result := LatestByCriteriaResult{
		Results: make([]LatestCriterionResult, 0, len(batch.Matches)),
		ContextPosition: Position{
			Commit:  batch.ContextCommitPosition,
			Prepare: batch.ContextPreparePosition,
		},
	}
	for i, latest := range batch.Matches {
		mapped := LatestCriterionResult{Criterion: criteria[i]}
		if latest.Found {
			event, err := fromOrisunReadEvent(latest.Event)
			if err != nil {
				return LatestByCriteriaResult{}, err
			}
			mapped.Event = &event
		}
		result.Results = append(result.Results, mapped)
	}
	return result, nil
}

func (s *BoundaryStore) SubscribeToEvents(ctx context.Context, subscriberName string, after Position, query Query, handle func(context.Context, ResolvedEvent) error) error {
	if err := s.requireOwnedCriteria(query.Criteria); err != nil {
		return err
	}
	return s.client.SubscribeToEvents(ctx, coreeventstore.SubscribeRequest{
		Boundary:       s.boundary,
		SubscriberName: subscriberName,
		AfterPosition: &coreeventstore.Position{
			CommitPosition:  after.Commit,
			PreparePosition: after.Prepare,
		},
		Query: toOrisunCoreQuery(query),
	}, func(handlerCtx context.Context, event coreeventstore.ReadEvent) error {
		resolved, err := fromOrisunCoreReadEvent(event)
		if err != nil {
			return err
		}
		return handle(handlerCtx, resolved)
	})
}

func fromOrisunCoreReadEvent(event coreeventstore.ReadEvent) (ResolvedEvent, error) {
	data, err := decodeOrisunEventData(event.Data)
	if err != nil {
		return ResolvedEvent{}, err
	}
	metadata := map[string]any{}
	if event.Metadata != "" {
		_ = json.Unmarshal([]byte(event.Metadata), &metadata)
	}
	return ResolvedEvent{
		WriteID:  event.WriteID,
		Position: Position{Commit: event.Position.CommitPosition, Prepare: event.Position.PreparePosition},
		Event: DomainEvent{
			EventType: event.EventType,
			Data:      data,
			Metadata:  metadata,
		},
	}, nil
}

func toOrisunCoreQuery(query Query) coreeventstore.Query {
	criteria := make([]coreeventstore.Criterion, 0, len(query.Criteria))
	for _, criterion := range query.Criteria {
		tags := make([]coreeventstore.Tag, 0, len(criterion.Tags))
		for _, tag := range criterion.Tags {
			tags = append(tags, coreeventstore.Tag{Key: toOrisunQueryKey(tag.Key), Value: tag.Value})
		}
		criteria = append(criteria, coreeventstore.Criterion{Tags: tags})
	}
	return coreeventstore.Query{Criteria: criteria}
}

func fromOrisunReadEvent(event orisunapi.ReadEvent) (ResolvedEvent, error) {
	data, err := decodeOrisunEventData(event.Data)
	if err != nil {
		return ResolvedEvent{}, err
	}
	metadata := map[string]any{}
	if event.Metadata != "" {
		_ = json.Unmarshal([]byte(event.Metadata), &metadata)
	}
	return ResolvedEvent{
		WriteID:  event.WriteId,
		Position: Position{Commit: event.CommitPosition, Prepare: event.PreparePosition},
		Event: DomainEvent{
			EventType: event.EventType,
			Data:      data,
			Metadata:  metadata,
		},
	}, nil
}

func decodeOrisunEventData(encoded string) (map[string]any, error) {
	data := map[string]any{}
	if encoded != "" {
		if err := json.Unmarshal([]byte(encoded), &data); err != nil {
			return nil, err
		}
	}
	if err := rejectSingularScope(data); err != nil {
		return nil, fmt.Errorf("%w: stored event data: %v", ErrInvalidEvent, err)
	}
	data = unflattenMap(data)
	if err := validateEventScopePayload(data); err != nil {
		return nil, fmt.Errorf("%w: stored event data: %v", ErrInvalidEvent, err)
	}
	return data, nil
}

func rejectSingularScope(data map[string]any) error {
	for field := range data {
		if field == "scope" || strings.HasPrefix(field, "scope.") {
			return fmt.Errorf("singular event scope field %q is forbidden; use plural scopes", field)
		}
	}
	return nil
}

func validateEventScopePayload(data map[string]any) error {
	if err := rejectSingularScope(data); err != nil {
		return err
	}
	for field := range data {
		if strings.HasPrefix(field, "scopes.") {
			return fmt.Errorf("domain event scope field %q must be nested under scopes", field)
		}
	}
	raw, present := data["scopes"]
	if !present {
		return nil
	}
	scopes, ok := raw.(map[string]any)
	if !ok || len(scopes) == 0 {
		return errors.New("plural event scopes must be a non-empty object")
	}
	for field, rawValue := range scopes {
		if !validEventScopeField(field) {
			return fmt.Errorf("event scope field %q must be a lower-camel event-specific ID ending in Id", field)
		}
		value, ok := rawValue.(string)
		if !ok || !validCanonicalScopeEventID(value) {
			return fmt.Errorf("event scope %q must contain a canonical non-zero UUID", field)
		}
	}
	return nil
}

func validEventScopeField(field string) bool {
	if len(field) <= len("Id") || field[0] < 'a' || field[0] > 'z' || !strings.HasSuffix(field, "Id") {
		return false
	}
	for _, character := range field {
		if (character < 'a' || character > 'z') &&
			(character < 'A' || character > 'Z') &&
			(character < '0' || character > '9') {
			return false
		}
	}
	return true
}

func validCanonicalScopeEventID(value string) bool {
	parsed, err := uuid.Parse(value)
	return err == nil && parsed != uuid.Nil && parsed.String() == value
}

func toOrisunPosition(position Position) *orisunapi.Position {
	return &orisunapi.Position{CommitPosition: position.Commit, PreparePosition: position.Prepare}
}

func fromOrisunPosition(position *orisunapi.Position) Position {
	if position == nil {
		return NoEventPosition
	}
	return Position{Commit: position.CommitPosition, Prepare: position.PreparePosition}
}

func toOrisunQuery(query Query) *orisunapi.Query {
	if len(query.Criteria) == 0 {
		return nil
	}
	return &orisunapi.Query{Criteria: toOrisunCriteria(query.Criteria)}
}

func toOrisunCriteria(input []Criterion) []*orisunapi.Criterion {
	criteria := make([]*orisunapi.Criterion, 0, len(input))
	for _, criterion := range input {
		tags := make([]*orisunapi.Tag, 0, len(criterion.Tags))
		for _, tag := range criterion.Tags {
			tags = append(tags, &orisunapi.Tag{Key: toOrisunQueryKey(tag.Key), Value: tag.Value})
		}
		criteria = append(criteria, &orisunapi.Criterion{Tags: tags})
	}
	return criteria
}

func toOrisunReadCriteria(input []Criterion) []orisunapi.ReadCriterion {
	criteria := make([]orisunapi.ReadCriterion, 0, len(input))
	for _, criterion := range input {
		tags := make([]orisunapi.ReadTag, 0, len(criterion.Tags))
		for _, tag := range criterion.Tags {
			tags = append(tags, orisunapi.ReadTag{Key: toOrisunQueryKey(tag.Key), Value: tag.Value})
		}
		criteria = append(criteria, orisunapi.ReadCriterion{Tags: tags})
	}
	return criteria
}

func flattenMap(input map[string]any) map[string]any {
	output := map[string]any{}
	var walk func(prefix string, value any)
	walk = func(prefix string, value any) {
		switch typed := value.(type) {
		case map[string]any:
			// Keep empty objects: dropping them would change the stored payload.
			if len(typed) == 0 {
				if prefix != "" {
					output[prefix] = typed
				}
				return
			}
			for key, child := range typed {
				next := key
				if prefix != "" {
					next = prefix + "." + key
				}
				walk(next, child)
			}
		default:
			output[prefix] = typed
		}
	}
	for key, value := range input {
		walk(key, value)
	}
	return output
}

func unflattenMap(input map[string]any) map[string]any {
	output := map[string]any{}
	for key, value := range input {
		parts := strings.Split(key, ".")
		current := output
		for i, part := range parts {
			if i == len(parts)-1 {
				current[part] = value
				continue
			}
			next, ok := current[part].(map[string]any)
			if !ok {
				next = map[string]any{}
				current[part] = next
			}
			current = next
		}
	}
	return output
}

func PollingStoreDir() string {
	return fmt.Sprintf("/tmp/go-event-starter-orisun-%d", time.Now().UnixNano())
}

// Envelope selectors are mapped only at the storage boundary, including indexes.
func toOrisunQueryKey(key string) string {
	switch key {
	case EventTypeField:
		return "__eventType"
	default:
		return key
	}
}

// GetWriteContext reads the store-owned observations for a boundary-scoped write.
func (s *BoundaryStore) GetWriteContext(ctx context.Context, writeID string) (WriteContext, error) {
	stored, err := s.client.GetWriteContext(ctx, &orisunapi.GetWriteContextRequest{Boundary: s.boundary, WriteId: writeID})
	if err != nil {
		return WriteContext{}, err
	}
	result := WriteContext{WriteID: stored.WriteId, Consistency: make([]ConsistencyObservation, 0, len(stored.Consistency))}
	for _, observation := range stored.Consistency {
		query := Query{Criteria: make([]Criterion, 0, len(observation.Query.Criteria))}
		for _, criterion := range observation.Query.Criteria {
			tags := make([]Tag, 0, len(criterion.Tags))
			for _, tag := range criterion.Tags {
				key := tag.Key
				switch key {
				case "__eventType":
					key = EventTypeField
				}
				tags = append(tags, Tag{Key: key, Value: tag.Value})
			}
			query.Criteria = append(query.Criteria, Criterion{Tags: tags})
		}
		result.Consistency = append(result.Consistency, ConsistencyObservation{Query: query, Position: fromOrisunPosition(observation.Position)})
	}
	return result, nil
}
