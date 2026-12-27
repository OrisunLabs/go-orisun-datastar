package announcement

import (
	"errors"
	"fmt"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
)

// ErrUnchanged refuses a revision that says what the announcement already says.
var ErrUnchanged = errors.New("nothing to change: these are the current title and body")

// RevisedError refuses a change made against terms that were replaced since. It
// names the revision that replaced them.
type RevisedError struct{ AnnouncementRevisedID string }

func (*RevisedError) Error() string {
	return "the announcement was revised after this change was written"
}

// RetiredError refuses a change to a retired announcement and names its retirement.
type RetiredError struct{ AnnouncementRetiredID string }

func (*RetiredError) Error() string { return "the announcement was retired" }

// State is what an announcement's latest facts say.
type State struct {
	Defined bool
	Terms   Terms
	// RevisionID is empty until the first revision.
	RevisionID string
	RetiredID  string
}

// Fold reads the state of one announcement from its latest facts, oldest first.
func Fold(id string, facts []eventstore.ResolvedEvent) (State, error) {
	var state State
	for _, fact := range facts {
		var owner string
		switch fact.Event.EventType {
		case AnnouncementDefined:
			value, err := DecodeAnnouncementDefinedEvent(fact.Event)
			if err != nil {
				return State{}, err
			}
			owner, state.Defined, state.Terms = value.AnnouncementDefinedID, true, value.Terms
		case AnnouncementRevised:
			value, err := DecodeAnnouncementRevisedEvent(fact.Event)
			if err != nil {
				return State{}, err
			}
			owner, state.RevisionID, state.Terms = value.Scopes.AnnouncementDefinedID, value.AnnouncementRevisedID, value.Terms
		case AnnouncementRetired:
			value, err := DecodeAnnouncementRetiredEvent(fact.Event)
			if err != nil {
				return State{}, err
			}
			owner, state.RetiredID = value.Scopes.AnnouncementDefinedID, value.AnnouncementRetiredID
		default:
			return State{}, fmt.Errorf("%w: %s is not an announcement fact", eventstore.ErrInvalidEvent, fact.Event.EventType)
		}
		if owner != id || !state.Defined {
			return State{}, fmt.Errorf("%w: announcement facts are foreign or out of order", eventstore.ErrInvalidEvent)
		}
	}
	return state, nil
}

// RequireCurrent refuses a change unless the announcement still stands exactly
// as its author saw it.
func (s State) RequireCurrent(baseRevisionID string) error {
	switch {
	case !s.Defined:
		return eventstore.ErrNotFound
	case s.RetiredID != "":
		return &RetiredError{s.RetiredID}
	case s.RevisionID == "" && baseRevisionID != "":
		return fmt.Errorf("%w: the announcement has no such revision", eventstore.ErrInvalidEvent)
	case s.RevisionID != baseRevisionID:
		return &RevisedError{s.RevisionID}
	}
	return nil
}
