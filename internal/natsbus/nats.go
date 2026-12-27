package natsbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/nats-io/nats.go"
)

type Bus struct {
	conn *nats.Conn
	owns bool
}

func Connect(url string) (*Bus, error) {
	conn, err := nats.Connect(url)
	if err != nil {
		return nil, err
	}
	return &Bus{conn: conn, owns: true}, nil
}

func FromConn(conn *nats.Conn) (*Bus, error) {
	if conn == nil {
		return nil, errors.New("nats connection is nil")
	}
	return &Bus{conn: conn}, nil
}

func (b *Bus) Close() {
	if b.conn != nil && b.owns {
		b.conn.Close()
	}
}

func (b *Bus) Conn() *nats.Conn {
	return b.conn
}

// validSubject accepts only a subject naming one channel. A subject built from
// an empty or unexpected ID would otherwise never match its publisher, or
// listen to every user's channel through a wildcard.
func validSubject(subject string) error {
	for token := range strings.SplitSeq(subject, ".") {
		if token == "" || strings.ContainsAny(token, "*> \t\r\n") {
			return fmt.Errorf("invalid NATS subject %q", subject)
		}
	}
	return nil
}

func (b *Bus) Publish(ctx context.Context, subject string, data any) error {
	if err := validSubject(subject); err != nil {
		return err
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return b.conn.Publish(subject, payload)
}

func (b *Bus) Subscribe(ctx context.Context, subject string, handle func(context.Context, []byte)) (eventstore.MessageSubscription, error) {
	if err := validSubject(subject); err != nil {
		return nil, err
	}
	sub, err := b.conn.Subscribe(subject, func(msg *nats.Msg) {
		handle(ctx, msg.Data)
	})
	if err != nil {
		return nil, err
	}
	return &Subscription{sub: sub}, nil
}

type Subscription struct {
	sub *nats.Subscription
}

func (s *Subscription) Close() error {
	return s.sub.Unsubscribe()
}
