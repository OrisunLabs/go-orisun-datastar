package auth

import (
	"errors"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstoretest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

func TestValidateOTPStoresBothIndependentObservations(t *testing.T) {
	store, user, otp := otpStore(t)
	reader := &eventstoretest.Recorder{EmbeddedOrisun: store}
	err := ValidateEmailVerificationOTPCommandHandler(t.Context(), ValidateEmailVerificationOTPCommand{UserRegistrationStartedID: user, Code: "123456"}, store, reader)
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.Observations) != 2 {
		t.Fatalf("reads: %d", len(reader.Observations))
	}
	events, err := store.GetEvents(t.Context(), eventstore.NoEventPosition, 100, eventstore.Forward, eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{{Key: eventstore.EventTypeField, Value: EmailVerificationOTPValidated}, {Key: ScopeEmailVerificationOTPGeneratedIDField, Value: otp}}}}})
	if err != nil || len(events) != 1 {
		t.Fatalf("validation events=%v error=%v", events, err)
	}
	eventstoretest.AssertConsistency(t, store, events[0].WriteID, reader.Observations)
	if _, exists := events[0].Event.Metadata["scope_event_ids"]; exists {
		t.Fatal("obsolete scope IDs persisted")
	}
}

func TestValidateOTPRejectsConcurrentReplacement(t *testing.T) {
	store, user, _ := otpStore(t)
	reader := eventstoretest.AfterRead(t, store, eventstoretest.Reading(EmailVerificationOTPGenerated), func() {
		replacement := mustAuthEvent(NewEmailVerificationOTPGeneratedEvent(uuidv7.NewString(), "654321", time.Now().Add(time.Hour), user, nil))
		if _, err := store.SaveEventsV2(t.Context(), []eventstore.DomainEvent{replacement}, nil); err != nil {
			t.Fatal(err)
		}
	})
	err := ValidateEmailVerificationOTPCommandHandler(t.Context(), ValidateEmailVerificationOTPCommand{UserRegistrationStartedID: user, Code: "123456"}, store, reader)
	if !errors.Is(err, eventstore.ErrConflict) {
		t.Fatalf("got %v, want consistency conflict", err)
	}
}

func otpStore(t *testing.T) (*eventstore.EmbeddedOrisun, string, string) {
	t.Helper()
	user, otp := uuidv7.NewString(), uuidv7.NewString()
	store := eventstoretest.New(t,
		registrationStartedAuthEvent(t, user),
		mustAuthEvent(NewEmailVerificationOTPGeneratedEvent(otp, "123456", time.Now().Add(time.Hour), user, nil)),
	)
	return store, user, otp
}
