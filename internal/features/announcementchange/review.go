package announcementchange

import (
	"errors"
	"fmt"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

var (
	// ErrOwnProposal keeps the two roles with two people.
	ErrOwnProposal = errors.New("another member must review your proposal")
	// ErrAlreadyDecided refuses a second, different decision.
	ErrAlreadyDecided = errors.New("this proposal was already decided")
)

// review is what the latest facts say about one proposal.
type review struct {
	proposal  AnnouncementChangeProposedEvent
	approval  *AnnouncementChangeApprovedEvent
	rejection *AnnouncementChangeRejectedEvent
	completed bool
	failed    bool
}

// foldReview reads one proposal from its facts, oldest first.
func foldReview(proposalID string, facts []eventstore.ResolvedEvent) (review, error) {
	var state review
	for _, fact := range facts {
		var owner string
		var err error
		switch fact.Event.EventType {
		case AnnouncementChangeProposed:
			state.proposal, err = DecodeAnnouncementChangeProposedEvent(fact.Event)
			owner = state.proposal.AnnouncementChangeProposedID
		case AnnouncementChangeApproved:
			var value AnnouncementChangeApprovedEvent
			value, err = DecodeAnnouncementChangeApprovedEvent(fact.Event)
			owner, state.approval = value.Scopes.AnnouncementChangeProposedID, &value
		case AnnouncementChangeRejected:
			var value AnnouncementChangeRejectedEvent
			value, err = DecodeAnnouncementChangeRejectedEvent(fact.Event)
			owner, state.rejection = value.Scopes.AnnouncementChangeProposedID, &value
		case AnnouncementChangeCompleted:
			var value AnnouncementChangeCompletedEvent
			value, err = DecodeAnnouncementChangeCompletedEvent(fact.Event)
			owner, state.completed = value.Scopes.AnnouncementChangeProposedID, true
		case AnnouncementChangeFailed:
			var value AnnouncementChangeFailedEvent
			value, err = DecodeAnnouncementChangeFailedEvent(fact.Event)
			owner, state.failed = value.Scopes.AnnouncementChangeProposedID, true
		default:
			return review{}, fmt.Errorf("%w: %s is not a review fact", eventstore.ErrInvalidEvent, fact.Event.EventType)
		}
		if err != nil {
			return review{}, err
		}
		if owner != proposalID || state.proposal.AnnouncementChangeProposedID == "" {
			return review{}, fmt.Errorf("%w: review facts are foreign or out of order", eventstore.ErrInvalidEvent)
		}
	}
	if state.proposal.AnnouncementChangeProposedID == "" {
		return review{}, eventstore.ErrNotFound
	}
	if state.approval != nil && state.rejection != nil || state.completed && state.failed || (state.completed || state.failed) && state.approval == nil {
		return review{}, fmt.Errorf("%w: contradictory review facts", eventstore.ErrInvalidEvent)
	}
	return state, nil
}
