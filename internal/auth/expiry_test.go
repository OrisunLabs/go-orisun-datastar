package auth

import (
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstoretest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
)

var issuedAt = time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

func TestVerificationCodeExpiresFifteenMinutesAfterIssue(t *testing.T) {
	for name, test := range map[string]struct {
		after time.Duration
		valid bool
	}{
		"last second": {15*time.Minute - time.Second, true},
		"at expiry":   {15 * time.Minute, false},
	} {
		t.Run(name, func(t *testing.T) {
			registration := uuidv7.NewString()
			store := eventstoretest.New(t, registrationStartedAuthEvent(t, registration))
			generate := GenerateEmailVerificationOTPCommand{UserRegistrationStartedID: registration}
			issued, err := GenerateEmailVerificationOTPCommandHandler(commandclock.WithNow(t.Context(), issuedAt), generate, store, store)
			if err != nil || !issued.ExpiresAt.Equal(issuedAt.Add(15*time.Minute)) {
				t.Fatalf("issued = %+v error = %v", issued, err)
			}
			now := issuedAt.Add(test.after)
			ctx := commandclock.WithNow(t.Context(), now)
			err = ValidateEmailVerificationOTPCommandHandler(ctx, ValidateEmailVerificationOTPCommand{UserRegistrationStartedID: registration, Code: issued.Code}, store, store)
			facts := resetOutcomeFacts(t, store, EmailVerificationOTPValidated)
			if test.valid {
				if err != nil || len(facts) != 1 {
					t.Fatalf("validations = %d error = %v", len(facts), err)
				}
				validated, err := DecodeEmailVerificationOTPValidatedEvent(facts[0].Event)
				if err != nil || validated.ValidatedAt != formatEventTime(now) {
					t.Fatalf("validated at %s error = %v, want the command moment", validated.ValidatedAt, err)
				}
				return
			}
			if err == nil || len(facts) != 0 {
				t.Fatalf("expired code accepted: validations = %d error = %v", len(facts), err)
			}
			// An expired code no longer blocks a new one.
			if again, err := GenerateEmailVerificationOTPCommandHandler(ctx, generate, store, store); err != nil || again.Skipped {
				t.Fatalf("replacement = %+v error = %v", again, err)
			}
		})
	}
}

func TestPasswordResetExpiresThirtyMinutesAfterRequest(t *testing.T) {
	for name, test := range map[string]struct {
		after time.Duration
		valid bool
	}{
		"last second": {30*time.Minute - time.Second, true},
		"at expiry":   {30 * time.Minute, false},
	} {
		t.Run(name, func(t *testing.T) {
			root, keys := resetRequestFixture(t)
			store := eventstoretest.New(t, root)
			request, err := RequestPasswordResetCommandHandler(commandclock.WithNow(t.Context(), issuedAt), RequestPasswordResetCommand{EmailAddress: "reset@example.com"}, store, store, keys)
			if err != nil || !request.ExpiresAt.Equal(issuedAt.Add(30*time.Minute)) {
				t.Fatalf("expires at %s error = %v", request.ExpiresAt, err)
			}
			candidate := resetTokenCandidate{PasswordResetVerification{ID: request.PasswordResetRequestedID, UserID: keys.owner}}
			_, err = AuthorizePasswordResetCommandHandler(commandclock.WithNow(t.Context(), issuedAt.Add(test.after)), ResetPasswordCommand{Token: request.Token, Password: "updated123"}, candidate, store, store)
			if authorized := len(resetOutcomeFacts(t, store, PasswordResetAuthorized)); (err == nil) != test.valid || (authorized == 1) != test.valid {
				t.Fatalf("authorizations = %d error = %v, want valid = %v", authorized, err, test.valid)
			}
		})
	}
}
