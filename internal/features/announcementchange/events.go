// Package announcementchange is the process layer of announcements: a member
// proposes a change, another member approves or rejects it, and an approved
// change is carried out on the record. Its events point down at record facts;
// record facts never mention a proposal.
package announcementchange

import (
	"errors"
	"fmt"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
)

const (
	AnnouncementChangeProposed  = "AnnouncementChangeProposed"
	AnnouncementChangeApproved  = "AnnouncementChangeApproved"
	AnnouncementChangeRejected  = "AnnouncementChangeRejected"
	AnnouncementChangeCompleted = "AnnouncementChangeCompleted"
	AnnouncementChangeFailed    = "AnnouncementChangeFailed"
)

const (
	ProposedIDField      = "announcementChangeProposedId"
	OperationIDField     = "operationId"
	ScopeProposedIDField = "scopes." + ProposedIDField
)

// Kind says which record fact an approved change writes.
type Kind string

const (
	Define Kind = "define"
	Revise Kind = "revise"
	Retire Kind = "retire"
)

// Change is what is proposed: terms to define or revise, a reason to retire.
type Change struct {
	Kind   Kind   `json:"kind"`
	Title  string `json:"title,omitempty"`
	Body   string `json:"body,omitempty"`
	Reason string `json:"reason,omitempty"`
}

func (c Change) Terms() announcement.Terms {
	return announcement.Terms{Title: c.Title, Body: c.Body}
}

// NormalizeChange cleans what a person typed and refuses fields of another kind.
func NormalizeChange(change Change) (Change, error) {
	switch change.Kind {
	case Define, Revise:
		terms, err := announcement.NormalizeTerms(change.Terms())
		if err != nil {
			return Change{}, err
		}
		if change.Reason != "" {
			return Change{}, fmt.Errorf("a proposal to %s takes no reason", change.Kind)
		}
		return Change{Kind: change.Kind, Title: terms.Title, Body: terms.Body}, nil
	case Retire:
		if change.Title != "" || change.Body != "" {
			return Change{}, errors.New("a proposal to retire takes only a reason")
		}
		reason, err := announcement.NormalizeText("reason", change.Reason, announcement.MaxReason)
		return Change{Kind: Retire, Reason: reason}, err
	}
	return Change{}, fmt.Errorf("unknown kind of change %q", change.Kind)
}

type AnnouncementChangeProposedEvent struct {
	AnnouncementChangeProposedID string `json:"announcementChangeProposedId"`
	Change                       Change `json:"change"`
	ProposedBy                   string `json:"proposedBy"`
	ProposedAt                   string `json:"proposedAt"`
	// Scopes pin what the proposer saw. A new announcement has nothing to pin.
	Scopes *Base `json:"scopes,omitempty"`
}

// Base is the announcement to change and its revision, empty for its first terms.
type Base struct {
	AnnouncementDefinedID string `json:"announcementDefinedId"`
	AnnouncementRevisedID string `json:"announcementRevisedId,omitempty"`
}

// AnnouncementChangeApprovedEvent pins the proposal instead of repeating it. It
// allocates OperationID, the ID that the record fact will take.
type AnnouncementChangeApprovedEvent struct {
	AnnouncementChangeApprovedID string        `json:"announcementChangeApprovedId"`
	OperationID                  string        `json:"operationId"`
	ApprovedBy                   string        `json:"approvedBy"`
	ApprovedAt                   string        `json:"approvedAt"`
	Scopes                       ProposalScope `json:"scopes"`
}

type ProposalScope struct {
	AnnouncementChangeProposedID string `json:"announcementChangeProposedId"`
}

type AnnouncementChangeRejectedEvent struct {
	AnnouncementChangeRejectedID string        `json:"announcementChangeRejectedId"`
	Reason                       string        `json:"reason"`
	RejectedBy                   string        `json:"rejectedBy"`
	RejectedAt                   string        `json:"rejectedAt"`
	Scopes                       ProposalScope `json:"scopes"`
}

// AnnouncementChangeCompletedEvent scopes the one record fact that carried the
// change out.
type AnnouncementChangeCompletedEvent struct {
	AnnouncementChangeCompletedID string        `json:"announcementChangeCompletedId"`
	CompletedAt                   string        `json:"completedAt"`
	Scopes                        OutcomeScopes `json:"scopes"`
}

// AnnouncementChangeFailedEvent scopes the one record fact that got there first.
type AnnouncementChangeFailedEvent struct {
	AnnouncementChangeFailedID string        `json:"announcementChangeFailedId"`
	FailedAt                   string        `json:"failedAt"`
	Scopes                     OutcomeScopes `json:"scopes"`
}

// OutcomeScopes holds the approval, its proposal and exactly one record fact.
type OutcomeScopes struct {
	AnnouncementChangeProposedID string `json:"announcementChangeProposedId"`
	AnnouncementChangeApprovedID string `json:"announcementChangeApprovedId"`
	AnnouncementDefinedID        string `json:"announcementDefinedId,omitempty"`
	AnnouncementRevisedID        string `json:"announcementRevisedId,omitempty"`
	AnnouncementRetiredID        string `json:"announcementRetiredId,omitempty"`
}

func (s OutcomeScopes) validate() error {
	fact := ""
	for _, id := range []string{s.AnnouncementDefinedID, s.AnnouncementRevisedID, s.AnnouncementRetiredID} {
		if id != "" && fact != "" {
			return fmt.Errorf("%w: an outcome names one record fact", eventstore.ErrInvalidEvent)
		}
		fact += id
	}
	if !eventstore.CanonicalID(s.AnnouncementChangeProposedID, s.AnnouncementChangeApprovedID, fact) {
		return fmt.Errorf("%w: invalid outcome scopes", eventstore.ErrInvalidEvent)
	}
	return nil
}

func NewAnnouncementChangeProposedEvent(id string, change Change, base *Base, proposedBy string, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementChangeProposed, Data: eventstore.MustData(AnnouncementChangeProposedEvent{
		AnnouncementChangeProposedID: id, Change: change, ProposedBy: proposedBy, ProposedAt: eventstore.Instant(at), Scopes: base,
	})}
	_, err := DecodeAnnouncementChangeProposedEvent(event)
	return event, err
}

func DecodeAnnouncementChangeProposedEvent(event eventstore.DomainEvent) (AnnouncementChangeProposedEvent, error) {
	var value AnnouncementChangeProposedEvent
	if err := eventstore.DecodeData(event, AnnouncementChangeProposed, &value); err != nil {
		return value, err
	}
	if clean, err := NormalizeChange(value.Change); err != nil || clean != value.Change {
		return value, fmt.Errorf("%w: invalid proposed change", eventstore.ErrInvalidEvent)
	}
	if err := validateBase(value.Change.Kind, value.Scopes); err != nil {
		return value, err
	}
	return value, validateFact(value.ProposedAt, value.AnnouncementChangeProposedID, value.ProposedBy)
}

func validateBase(kind Kind, base *Base) error {
	if (kind == Define) != (base == nil) {
		return fmt.Errorf("%w: only a new announcement has no base", eventstore.ErrInvalidEvent)
	}
	if base == nil {
		return nil
	}
	if !eventstore.CanonicalID(base.AnnouncementDefinedID) || base.AnnouncementRevisedID != "" && !eventstore.CanonicalID(base.AnnouncementRevisedID) {
		return fmt.Errorf("%w: invalid base", eventstore.ErrInvalidEvent)
	}
	return nil
}

func NewAnnouncementChangeApprovedEvent(id, operationID, proposalID, approvedBy string, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementChangeApproved, Data: eventstore.MustData(AnnouncementChangeApprovedEvent{
		AnnouncementChangeApprovedID: id, OperationID: operationID, ApprovedBy: approvedBy, ApprovedAt: eventstore.Instant(at), Scopes: ProposalScope{proposalID},
	})}
	_, err := DecodeAnnouncementChangeApprovedEvent(event)
	return event, err
}

func DecodeAnnouncementChangeApprovedEvent(event eventstore.DomainEvent) (AnnouncementChangeApprovedEvent, error) {
	var value AnnouncementChangeApprovedEvent
	if err := eventstore.DecodeData(event, AnnouncementChangeApproved, &value); err != nil {
		return value, err
	}
	if value.OperationID == value.AnnouncementChangeApprovedID || value.OperationID == value.Scopes.AnnouncementChangeProposedID {
		return value, fmt.Errorf("%w: a record fact never reuses a process ID", eventstore.ErrInvalidEvent)
	}
	return value, validateFact(value.ApprovedAt, value.AnnouncementChangeApprovedID, value.OperationID, value.ApprovedBy, value.Scopes.AnnouncementChangeProposedID)
}

func NewAnnouncementChangeRejectedEvent(id, proposalID, reason, rejectedBy string, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementChangeRejected, Data: eventstore.MustData(AnnouncementChangeRejectedEvent{
		AnnouncementChangeRejectedID: id, Reason: reason, RejectedBy: rejectedBy, RejectedAt: eventstore.Instant(at), Scopes: ProposalScope{proposalID},
	})}
	_, err := DecodeAnnouncementChangeRejectedEvent(event)
	return event, err
}

func DecodeAnnouncementChangeRejectedEvent(event eventstore.DomainEvent) (AnnouncementChangeRejectedEvent, error) {
	var value AnnouncementChangeRejectedEvent
	if err := eventstore.DecodeData(event, AnnouncementChangeRejected, &value); err != nil {
		return value, err
	}
	if clean, err := announcement.NormalizeText("reason", value.Reason, announcement.MaxReason); err != nil || clean != value.Reason {
		return value, fmt.Errorf("%w: invalid rejection reason", eventstore.ErrInvalidEvent)
	}
	return value, validateFact(value.RejectedAt, value.AnnouncementChangeRejectedID, value.RejectedBy, value.Scopes.AnnouncementChangeProposedID)
}

func NewAnnouncementChangeCompletedEvent(id string, scopes OutcomeScopes, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementChangeCompleted, Data: eventstore.MustData(AnnouncementChangeCompletedEvent{
		AnnouncementChangeCompletedID: id, CompletedAt: eventstore.Instant(at), Scopes: scopes,
	})}
	_, err := DecodeAnnouncementChangeCompletedEvent(event)
	return event, err
}

func DecodeAnnouncementChangeCompletedEvent(event eventstore.DomainEvent) (AnnouncementChangeCompletedEvent, error) {
	var value AnnouncementChangeCompletedEvent
	if err := eventstore.DecodeData(event, AnnouncementChangeCompleted, &value); err != nil {
		return value, err
	}
	return value, errors.Join(value.Scopes.validate(), validateFact(value.CompletedAt, value.AnnouncementChangeCompletedID))
}

func NewAnnouncementChangeFailedEvent(id string, scopes OutcomeScopes, at time.Time) (eventstore.DomainEvent, error) {
	event := eventstore.DomainEvent{EventType: AnnouncementChangeFailed, Data: eventstore.MustData(AnnouncementChangeFailedEvent{
		AnnouncementChangeFailedID: id, FailedAt: eventstore.Instant(at), Scopes: scopes,
	})}
	_, err := DecodeAnnouncementChangeFailedEvent(event)
	return event, err
}

func DecodeAnnouncementChangeFailedEvent(event eventstore.DomainEvent) (AnnouncementChangeFailedEvent, error) {
	var value AnnouncementChangeFailedEvent
	if err := eventstore.DecodeData(event, AnnouncementChangeFailed, &value); err != nil {
		return value, err
	}
	if value.Scopes.AnnouncementDefinedID != "" {
		return value, fmt.Errorf("%w: only a revision or retirement can defeat a change", eventstore.ErrInvalidEvent)
	}
	return value, errors.Join(value.Scopes.validate(), validateFact(value.FailedAt, value.AnnouncementChangeFailedID))
}

func validateFact(instant string, ids ...string) error {
	if !eventstore.CanonicalID(ids...) {
		return fmt.Errorf("%w: invalid change identity, actor or ancestry", eventstore.ErrInvalidEvent)
	}
	_, err := eventstore.ParseInstant(instant)
	return err
}
