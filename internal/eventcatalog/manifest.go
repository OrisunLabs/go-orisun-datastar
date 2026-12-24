// Package eventcatalog declares what each event boundary holds: its event types,
// indexes and handlers.
package eventcatalog

import (
	"github.com/OrisunLabs/go-orisun-datastar/internal/auth"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/profile"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/todo"
)

// Application is the boundary of accounts, profiles and todos. They share one
// because their commands and projections read each other's facts together.
func Application(boundary string) eventstore.Manifest {
	return eventstore.Manifest{
		Boundary:    boundary,
		Description: "Starter app events",
		EventTypes: []string{
			auth.UserRegistrationStarted,
			auth.UserRegistrationCompleted,
			auth.UserRegistrationFailed,
			auth.UserRegistered,
			auth.UserNameChanged,
			auth.EmailVerificationOTPGenerated,
			auth.EmailVerificationOTPValidated,
			auth.EmailVerificationOTPSent,
			auth.PasswordResetRequested,
			auth.PasswordResetEmailSent,
			auth.PasswordResetAuthorized,
			auth.PasswordResetCompleted,
			auth.PasswordChanged,
			auth.AccountDeletionRequested,
			auth.AccountDeleted,
			auth.AccountDeletionCompleted,
			auth.LoginAttemptRecorded,
			profile.ProfileBioUpdated,
			profile.ProfileImageUploaded,
			profile.ProfileHeaderImageUploaded,
			todo.TodoCreated,
			todo.TodoRenamed,
			todo.TodoCompleted,
			todo.TodoReopened,
			todo.TodoDeleted,
		},
		Indexes: applicationIndexes(),
		EventHandlers: []string{
			auth.RegistrationOTPToBeGeneratedEventHandlerName,
			auth.RegistrationExecutionEventHandlerName,
			auth.RegistrationCompletionEventHandlerName,
			auth.EmailValidationOTPToBeSentEventHandlerName,
			auth.PasswordResetEmailToBeSentEventHandlerName,
			auth.PasswordResetExecutionEventHandlerName,
			auth.PasswordResetCompletionEventHandlerName,
			auth.AccountDeletionEventHandlerName,
			auth.AccountDeletionCompletionEventHandlerName,
			auth.AuthUserProjectionEventHandlerName,
			profile.ProfileReadModelEventHandlerName,
			todo.TodoReadModelEventHandlerName,
		},
	}
}
