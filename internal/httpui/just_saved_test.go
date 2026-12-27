package httpui

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/OrisunLabs/go-orisun-datastar/internal/auth"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstoretest"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/profile"
	"github.com/OrisunLabs/go-orisun-datastar/internal/protectedpii"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
	"github.com/OrisunLabs/go-orisun-datastar/internal/views"
)

// laggingProjection has not applied the save when it is first asked.
type laggingProjection struct {
	streamProfiles
	asked []string
}

func (p *laggingProjection) ProjectionReached(_ context.Context, id string, position eventstore.Position) (bool, error) {
	p.asked = append(p.asked, id+" "+position.Key())
	return len(p.asked) > 1, nil
}

// neverAsked fails the test when a page waits for a read model it does not show.
type neverAsked struct {
	streamProfiles
	t *testing.T
}

func (p neverAsked) ProjectionReached(context.Context, string, eventstore.Position) (bool, error) {
	p.t.Error("waited for a read model the next page does not show")
	return true, nil
}

type quietSubscription struct{}

func (quietSubscription) Close() error { return nil }

type notifyingSubscriber struct{ channels []string }

func (s *notifyingSubscriber) Subscribe(ctx context.Context, channel string, handle func(context.Context, []byte)) (eventstore.MessageSubscription, error) {
	s.channels = append(s.channels, channel)
	handle(ctx, nil)
	return quietSubscription{}, nil
}

type discardStorage struct{}

func (discardStorage) PutObject(context.Context, string, []byte, string) error { return nil }
func (discardStorage) DeleteObject(context.Context, string) error              { return nil }
func (discardStorage) PublicURL(key string) string                             { return "/static/uploads/" + key }

func TestSavingAProfileWaitsForTheReadModelOfTheNextPage(t *testing.T) {
	form := func(values url.Values) (io.Reader, string) {
		return strings.NewReader(values.Encode()), "application/x-www-form-urlencoded"
	}
	image := func() (io.Reader, string) {
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		part, err := writer.CreateFormFile("file", "avatar.png")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = part.Write([]byte("image"))
		_ = writer.Close()
		return &body, writer.FormDataContentType()
	}
	for _, test := range []struct {
		name, event, next string
		account           bool // The next page shows the account, not the profile.
		repeats           bool // Saving the same value again stores nothing.
		body              func() (io.Reader, string)
		save              func(Server) http.HandlerFunc
	}{
		{"name", auth.UserNameChanged, "/profile/settings", true, true, func() (io.Reader, string) { return form(url.Values{"name": {"New Name"}}) }, func(s Server) http.HandlerFunc { return s.updateName }},
		{"bio", profile.ProfileBioUpdated, "/profile", false, true, func() (io.Reader, string) { return form(url.Values{"bio": {"New bio"}}) }, func(s Server) http.HandlerFunc { return s.updateBio }},
		{"avatar", profile.ProfileImageUploaded, "/profile", false, false, image, func(s Server) http.HandlerFunc { return s.uploadAvatar }},
		{"header", profile.ProfileHeaderImageUploaded, "/profile", false, false, image, func(s Server) http.HandlerFunc { return s.uploadHeader }},
	} {
		t.Run(test.name, func(t *testing.T) {
			owner := uuidv7.NewString()
			keys := &signupKeys{keys: map[string]protectedpii.SubjectDataKey{}}
			key, err := keys.GetOrCreateSubjectDataKey(t.Context(), owner)
			if err != nil {
				t.Fatal(err)
			}
			hash, err := bcrypt.GenerateFromPassword([]byte("secret123"), bcrypt.MinCost)
			if err != nil {
				t.Fatal(err)
			}
			at := time.Unix(1, 0).UTC()
			root, err := auth.NewUserRegisteredEvent(owner, "owner-user", "owner@example.com", "Owner", "User", 1990, string(hash), at, at, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			store := eventstoretest.New(t, root)
			subscriber, shown := &notifyingSubscriber{}, &laggingProjection{}
			app := Server{EventSaver: store, EventRetriever: store, PIIKeys: keys, ProfileStorage: discardStorage{}, Subscriber: subscriber, Accounts: neverAsked{t: t}, Profiles: shown}
			if test.account {
				app.Accounts, app.Profiles = shown, neverAsked{t: t}
			}
			save := func() {
				t.Helper()
				body, contentType := test.body()
				request := httptest.NewRequest("POST", "/", body)
				request.Header.Set("Content-Type", contentType)
				request = request.WithContext(context.WithValue(request.Context(), userKey, views.User{ID: owner, UserRegisteredID: owner}))
				response := httptest.NewRecorder()
				test.save(app)(response, request)
				if response.Header().Get("Location") != test.next && !strings.Contains(response.Body.String(), test.next) {
					t.Fatalf("no redirect to %s: %d %s", test.next, response.Code, response.Body)
				}
			}
			save()
			saved := signupFacts(t, store, test.event)
			if len(saved) != 1 {
				t.Fatalf("saved %d events", len(saved))
			}
			want := owner + " " + saved[0].Position.Key()
			if got := fmt.Sprint(shown.asked); got != fmt.Sprint([]string{want, want}) {
				t.Fatalf("asked for %s, want %s twice", got, want)
			}
			if fmt.Sprint(subscriber.channels) != fmt.Sprint([]string{profile.Channel(owner)}) {
				t.Fatalf("subscribed to %v", subscriber.channels)
			}
			if test.repeats {
				save()
				if len(shown.asked) != 2 {
					t.Fatal("waited although nothing was saved")
				}
			}
		})
	}
}
