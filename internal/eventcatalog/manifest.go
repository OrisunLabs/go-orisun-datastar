// Package eventcatalog declares what each event boundary holds: its event types,
// indexes and handlers.
package eventcatalog

import (
	"github.com/OrisunLabs/go-orisun-datastar/internal/auth"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcementchange"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/profile"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/todo"
)

// Application is the boundary of accounts, profiles, todos and announcements.
// Accounts and profiles share one because their projections read each other's
// facts; the rest is small enough not to need its own.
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
			announcement.AnnouncementDefined,
			announcement.AnnouncementRevised,
			announcement.AnnouncementRetired,
			announcementchange.AnnouncementChangeProposed,
			announcementchange.AnnouncementChangeApproved,
			announcementchange.AnnouncementChangeRejected,
			announcementchange.AnnouncementChangeCompleted,
			announcementchange.AnnouncementChangeFailed,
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
			announcement.ReadModelEventHandlerName,
			announcementchange.ReadModelEventHandlerName,
			announcementchange.ExecutionEventHandlerName,
			announcementchange.CompletionEventHandlerName,
		},
	}
}
