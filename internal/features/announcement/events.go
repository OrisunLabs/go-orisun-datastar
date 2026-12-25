// Package announcement is the record layer of announcements: what each one says
// and whether it still stands. It knows nothing of how a change was proposed or
// approved. That is package announcementchange, which imports this one.
package announcement

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

const (
	AnnouncementDefined = "AnnouncementDefined"
	AnnouncementRevised = "AnnouncementRevised"
	AnnouncementRetired = "AnnouncementRetired"
)

const (
	DefinedIDField      = "announcementDefinedId"
	RevisedIDField      = "announcementRevisedId"
	RetiredIDField      = "announcementRetiredId"
	ScopeDefinedIDField = "scopes." + DefinedIDField
)

const (
	MaxTitle  = 160
	MaxBody   = 2000
	MaxReason = 500
)

// Channel announces that any announcement, or any change to one, was projected.
const Channel = "announcements"

// Terms are everything a revision may change. Each revision states all of them.
type Terms struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

// NormalizeTerms cleans what a person typed. Stored terms are always clean.
func NormalizeTerms(terms Terms) (Terms, error) {
	title, err := NormalizeText("title", terms.Title, MaxTitle)
	if err != nil {
		return Terms{}, err
	}
	body, err := NormalizeText("body", terms.Body, MaxBody)
	return Terms{Title: title, Body: body}, err
}

// NormalizeText trims a required text and unifies its line endings.
func NormalizeText(name, value string, limit int) (string, error) {
	value = strings.TrimSpace(strings.ReplaceAll(value, "\r\n", "\n"))
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	if !utf8.ValidString(value) {
		return "", fmt.Errorf("%s is not valid text", name)
	}
	if utf8.RuneCountInString(value) > limit {
		return "", fmt.Errorf("%s must be at most %d characters", name, limit)
	}
	return value, nil
}

// AnnouncementDefinedEvent gives an announcement its identity and first terms.
type AnnouncementDefinedEvent struct {
	AnnouncementDefinedID string `json:"announcementDefinedId"`
	Terms
	DefinedBy string `json:"definedBy"`
	DefinedAt string `json:"definedAt"`
}

type AnnouncementRevisedEvent struct {
	AnnouncementRevisedID string `json:"announcementRevisedId"`
	Terms
	RevisedBy string        `json:"revisedBy"`
	RevisedAt string        `json:"revisedAt"`
	Scopes    RevisedScopes `json:"scopes"`
}

// RevisedScopes names the revision this one replaces, absent for the first.
type RevisedScopes struct {
	AnnouncementDefinedID string `json:"announcementDefinedId"`
	AnnouncementRevisedID string `json:"announcementRevisedId,omitempty"`
}

type AnnouncementRetiredEvent struct {
	AnnouncementRetiredID string        `json:"announcementRetiredId"`
	Reason                string        `json:"reason"`
	RetiredBy             string        `json:"retiredBy"`
	RetiredAt             string        `json:"retiredAt"`
	Scopes                RetiredScopes `json:"scopes"`
}

type RetiredScopes struct {
	AnnouncementDefinedID string `json:"announcementDefinedId"`
}

func NewAnnouncementDefinedEvent(id string, terms Terms, definedBy string, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementDefined, Data: eventstore.MustData(AnnouncementDefinedEvent{
		AnnouncementDefinedID: id, Terms: terms, DefinedBy: definedBy, DefinedAt: eventstore.Instant(at),
	})}
	_, err := DecodeAnnouncementDefinedEvent(event)
	return event, err
}

func DecodeAnnouncementDefinedEvent(event eventstore.DomainEvent) (AnnouncementDefinedEvent, error) {
	var value AnnouncementDefinedEvent
	if err := eventstore.DecodeData(event, AnnouncementDefined, &value); err != nil {
		return value, err
	}
	return value, errors.Join(validateTerms(value.Terms), validateFact(value.DefinedAt, value.AnnouncementDefinedID, value.DefinedBy))
}

func NewAnnouncementRevisedEvent(id, definedID, replacedRevisionID string, terms Terms, revisedBy string, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementRevised, Data: eventstore.MustData(AnnouncementRevisedEvent{
		AnnouncementRevisedID: id, Terms: terms, RevisedBy: revisedBy, RevisedAt: eventstore.Instant(at),
		Scopes: RevisedScopes{AnnouncementDefinedID: definedID, AnnouncementRevisedID: replacedRevisionID},
	})}
	_, err := DecodeAnnouncementRevisedEvent(event)
	return event, err
}

func DecodeAnnouncementRevisedEvent(event eventstore.DomainEvent) (AnnouncementRevisedEvent, error) {
	var value AnnouncementRevisedEvent
	if err := eventstore.DecodeData(event, AnnouncementRevised, &value); err != nil {
		return value, err
	}
	replaced := value.Scopes.AnnouncementRevisedID
	if replaced != "" && (!eventstore.CanonicalID(replaced) || replaced == value.AnnouncementRevisedID) {
		return value, fmt.Errorf("%w: invalid replaced revision", eventstore.ErrInvalidEvent)
	}
	return value, errors.Join(validateTerms(value.Terms), validateFact(value.RevisedAt, value.AnnouncementRevisedID, value.RevisedBy, value.Scopes.AnnouncementDefinedID))
}

func NewAnnouncementRetiredEvent(id, definedID, reason, retiredBy string, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementRetired, Data: eventstore.MustData(AnnouncementRetiredEvent{
		AnnouncementRetiredID: id, Reason: reason, RetiredBy: retiredBy, RetiredAt: eventstore.Instant(at),
		Scopes: RetiredScopes{AnnouncementDefinedID: definedID},
	})}
	_, err := DecodeAnnouncementRetiredEvent(event)
	return event, err
}

func DecodeAnnouncementRetiredEvent(event eventstore.DomainEvent) (AnnouncementRetiredEvent, error) {
	var value AnnouncementRetiredEvent
	if err := eventstore.DecodeData(event, AnnouncementRetired, &value); err != nil {
		return value, err
	}
	if clean, err := NormalizeText("reason", value.Reason, MaxReason); err != nil || clean != value.Reason {
		return value, fmt.Errorf("%w: invalid retirement reason", eventstore.ErrInvalidEvent)
	}
	return value, validateFact(value.RetiredAt, value.AnnouncementRetiredID, value.RetiredBy, value.Scopes.AnnouncementDefinedID)
}

func validateTerms(terms Terms) error {
	if clean, err := NormalizeTerms(terms); err != nil || clean != terms {
		return fmt.Errorf("%w: invalid announcement terms", eventstore.ErrInvalidEvent)
	}
	return nil
}

func validateFact(instant string, ids ...string) error {
	if !eventstore.CanonicalID(ids...) {
		return fmt.Errorf("%w: invalid announcement identity, actor or ancestry", eventstore.ErrInvalidEvent)
	}
	_, err := eventstore.ParseInstant(instant)
	return err
}
