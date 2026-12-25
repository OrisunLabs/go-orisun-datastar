package httpui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcementchange"
	"github.com/OrisunLabs/go-orisun-datastar/internal/keyset"
	"github.com/OrisunLabs/go-orisun-datastar/internal/views"
)

func TestAnnouncementChangePageOffersOnlyWhatTheViewerCanDo(t *testing.T) {
	now := time.Now()
	base := &announcementchange.Base{AnnouncementDefinedID: "notice", AnnouncementRevisedID: "r1"}
	record := &announcement.Announcement{ID: "notice", RevisionID: "r1", Title: "Hours", Body: "Nine"}
	moved := &announcement.Announcement{ID: "notice", RevisionID: "r2", Title: "Hours", Body: "Ten"}
	waiting := announcementchange.Item{ID: "c", ProposedBy: "maker", Base: base, Change: announcementchange.Change{Kind: announcementchange.Revise, Title: "Hours", Body: "Eleven"}}
	decided := waiting
	decided.Approval = &announcementchange.Decision{By: "checker", At: now}
	for name, test := range map[string]struct {
		item            announcementchange.Item
		record          *announcement.Announcement
		viewer, status  string
		approve, reject bool
	}{
		"author":    {waiting, record, "maker", "Waiting", false, false},
		"reviewer":  {waiting, record, "checker", "Waiting", true, true},
		"overtaken": {waiting, moved, "checker", "Outdated", false, true},
		"decided":   {decided, record, "checker", "Approved", false, false},
	} {
		t.Run(name, func(t *testing.T) {
			var html strings.Builder
			view := announcementChangeView(test.item, test.record, test.viewer)
			if err := views.AnnouncementChangePage(views.User{}, view).Render(context.Background(), &html); err != nil {
				t.Fatal(err)
			}
			page := html.String()
			if view.Status != test.status || !strings.Contains(page, test.status) {
				t.Errorf("status %q", view.Status)
			}
			if strings.Contains(page, `action="/announcements/changes/c/approve"`) != test.approve || strings.Contains(page, `action="/announcements/changes/c/reject"`) != test.reject {
				t.Error("page offers the wrong actions")
			}
		})
	}
}

type registerChanges struct {
	AnnouncementChangeReader
	filter announcementchange.Filter
	cursor keyset.Cursor
}

func (s *registerChanges) List(_ context.Context, filter announcementchange.Filter, cursor keyset.Cursor, _ int) (keyset.Page[announcementchange.Item], error) {
	s.filter, s.cursor = filter, cursor
	at := keyset.Position{At: time.Unix(5, 0), ID: "01940000-0000-7000-8000-000000000001"}
	return keyset.Page[announcementchange.Item]{Rows: []announcementchange.Item{{ID: at.ID, Change: announcementchange.Change{Kind: announcementchange.Define, Title: "Hours"}}}, Older: &at}, nil
}

func TestAnnouncementChangesPageReadsFiltersFromTheAddress(t *testing.T) {
	get := func(query string) (*registerChanges, *httptest.ResponseRecorder) {
		reader, response := &registerChanges{}, httptest.NewRecorder()
		request := httptest.NewRequest("GET", "/announcements/changes?"+query, nil)
		request = request.WithContext(context.WithValue(request.Context(), userKey, views.User{UserRegisteredID: "me-id", EmailVerified: true}))
		Server{Announcements: streamAnnouncements{}, AnnouncementChanges: reader}.announcementChangesPage(response, request)
		return reader, response
	}
	reader, response := get("status=completed&kind=revise&by=me")
	if want := (announcementchange.Filter{Status: announcementchange.Completed, Kind: announcementchange.Revise, ProposedBy: "me-id"}); reader.filter != want || response.Code != http.StatusOK {
		t.Fatalf("%d, filter %+v", response.Code, reader.filter)
	}
	page := response.Body.String()
	for _, part := range []string{`<option value="completed" selected>`, "Clear", "by=me&amp;kind=revise&amp;status=completed"} {
		if !strings.Contains(page, part) {
			t.Errorf("missing %s", part)
		}
	}
	reader, response = get("status=nonsense&by=someone-else&before=1970-01-01T00:00:05Z_01940000-0000-7000-8000-000000000001")
	if reader.filter != (announcementchange.Filter{}) || reader.cursor.From == nil || strings.Contains(response.Body.String(), "Clear") {
		t.Fatalf("filter %+v, cursor %+v", reader.filter, reader.cursor)
	}
	if _, response = get("before=1"); response.Code != http.StatusBadRequest {
		t.Fatalf("broken cursor answered %d", response.Code)
	}
}

func TestAnnouncementChangeTimeline(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 0, 0, time.UTC)
	checked := &announcementchange.Decision{By: "checker", At: at}
	for name, test := range map[string]struct {
		item  announcementchange.Item
		steps []string
	}{
		"waiting":  {announcementchange.Item{}, []string{"Proposed by you", "Review by another member"}},
		"approved": {announcementchange.Item{Approval: checked}, []string{"Proposed by you", "Approved by another member", "Updating the announcement"}},
		"done":     {announcementchange.Item{Approval: checked, CompletedAt: &at}, []string{"Proposed by you", "Approved by another member", "Done"}},
		"failed":   {announcementchange.Item{Approval: checked, FailedAt: &at}, []string{"Proposed by you", "Approved by another member", "Overtaken"}},
		"rejected": {announcementchange.Item{Rejection: checked, RejectionReason: "No"}, []string{"Proposed by you", "Rejected by another member"}},
	} {
		test.item.ProposedBy = "maker"
		var titles []string
		for _, step := range announcementChangeTimeline(test.item, "maker") {
			titles = append(titles, step.Title)
		}
		if !slices.Equal(titles, test.steps) {
			t.Errorf("%s: %v", name, titles)
		}
	}
}
