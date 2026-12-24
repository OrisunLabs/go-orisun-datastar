package auth

import (
	"context"
	"errors"
	"fmt"

	"github.com/OrisunLabs/go-orisun-datastar/internal/commandclock"
	"github.com/OrisunLabs/go-orisun-datastar/internal/commandlimits"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"

	"github.com/OrisunLabs/go-orisun-datastar/internal/email"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/protectedpii"
)

type SendPasswordResetEmailCommand struct {
	PasswordResetRequestedID string
	Metadata                 CommandMetadata
}

type sendPasswordResetEmailContext struct {
	requestID, email, token, expiresAt string
	alreadySent                        bool
	position                           eventstore.Position
	query                              eventstore.Query
}

func SendPasswordResetEmailCommandHandler(ctx context.Context, command SendPasswordResetEmailCommand, saver eventstore.SaverV2, retriever eventstore.LatestRetriever, sender EmailSender, appURL string, keys SubjectPiiKeyReader) error {
	if err := commandlimits.Assert(command); err != nil {
		return err
	}
	model, err := loadSendPasswordResetEmailContext(ctx, command, retriever, keys)
	if err != nil {
		return err
	}
	if model.alreadySent {
		return nil
	}
	if model.requestID == "" {
		return errors.New("password reset request event not found")
	}

	resetURL := fmt.Sprintf("%s/reset-password/%s", appURL, model.token)
	if err := sender.Send(ctx, email.Message{
		To:    model.email,
		Title: "Reset your password",
		Body:  fmt.Sprintf(`Click the link below to reset your password. This link expires at %s.<br><br><a href="%s">%s</a>`, model.expiresAt, resetURL, resetURL),
	}); err != nil {
		return err
	}

	id := uuidv7.NewString()
	sent, err := NewPasswordResetEmailSentEvent(id, commandclock.Now(ctx), command.PasswordResetRequestedID, nil)
	if err != nil {
		return err
	}
	_, err = eventstore.SaveCommandEventsV2(ctx, saver, command.Metadata, []eventstore.DomainEvent{sent}, []eventstore.ConsistencyObservation{{Query: model.query, Position: model.position}})
	return err
}

func sendPasswordResetEmailCombineQueries(queries ...eventstore.Query) eventstore.Query {
	combined := eventstore.Query{}
	for _, query := range queries {
		combined.Criteria = append(combined.Criteria, query.Criteria...)
	}
	return combined
}

func sendPasswordResetEmailPasswordResetEmailSentQuery(requestID string) eventstore.Query {
	return eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{
		{Key: eventstore.EventTypeField, Value: PasswordResetEmailSent},
		{Key: ScopePasswordResetRequestedIDField, Value: requestID},
	}}}}
}

func sendPasswordResetEmailPasswordResetRequestedQuery(requestID string) eventstore.Query {
	return eventstore.Query{Criteria: []eventstore.Criterion{{Tags: []eventstore.Tag{
		{Key: eventstore.EventTypeField, Value: PasswordResetRequested},
		{Key: PasswordResetRequestedIDField, Value: requestID},
	}}}}
}

func loadSendPasswordResetEmailContext(ctx context.Context, command SendPasswordResetEmailCommand, retriever eventstore.LatestRetriever, keys SubjectPiiKeyReader) (*sendPasswordResetEmailContext, error) {
	requestedQuery := sendPasswordResetEmailPasswordResetRequestedQuery(command.PasswordResetRequestedID)
	sentQuery := sendPasswordResetEmailPasswordResetEmailSentQuery(command.PasswordResetRequestedID)
	query := sendPasswordResetEmailCombineQueries(requestedQuery, sentQuery)
	latest, err := retriever.GetLatestByCriteria(ctx, query.Criteria)
	if err != nil {
		return nil, err
	}

	model := &sendPasswordResetEmailContext{position: latest.ContextPosition, query: query}
	var requested *PasswordResetRequestedEvent
	for _, resolved := range eventstore.EventsFromLatest(latest.Results) {
		switch resolved.Event.EventType {
		case PasswordResetRequested:
			value, err := DecodePasswordResetRequestedEvent(resolved.Event)
			if err != nil {
				return nil, err
			}
			if value.PasswordResetRequestedID != command.PasswordResetRequestedID {
				return nil, errors.New("password reset request does not match context")
			}
			requested = &value
			model.requestID = value.PasswordResetRequestedID
			model.expiresAt = value.ExpiresAt
		case PasswordResetEmailSent:
			value, err := DecodePasswordResetEmailSentEvent(resolved.Event)
			if err != nil {
				return nil, err
			}
			if value.Scopes.PasswordResetRequestedID != command.PasswordResetRequestedID {
				return nil, errors.New("password reset email sent scope does not match request context")
			}
			model.alreadySent = true
		default:
			return nil, eventstore.ErrInvalidEvent
		}
	}
	if model.alreadySent {
		if requested == nil {
			return nil, errors.New("password reset request event not found")
		}
		return model, nil
	}
	if requested == nil {
		return model, nil
	}
	key, ok, err := keys.GetSubjectDataKey(ctx, requested.Scopes.UserRegisteredID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, eventstore.ErrNotFound
	}
	protector := protectedpii.FromEnv()
	model.email, err = protector.DecryptWithDataKey(requested.Email, key)
	if err != nil {
		return nil, err
	}
	model.token, err = protector.DecryptWithDataKey(requested.ResetToken, key)
	if err != nil {
		return nil, err
	}
	if model.token == "" || protector.SensitiveBlindIndex(PasswordResetRequestedTokenField, model.token) != requested.ResetTokenHash {
		return nil, eventstore.ErrInvalidEvent
	}
	return model, nil
}
