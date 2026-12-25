package httpui

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcementchange"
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
