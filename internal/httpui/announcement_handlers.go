package httpui

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/starfederation/datastar-go/datastar"

	"github.com/OrisunLabs/go-orisun-datastar/internal/eventstore"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcement"
	"github.com/OrisunLabs/go-orisun-datastar/internal/features/announcementchange"
	"github.com/OrisunLabs/go-orisun-datastar/internal/keyset"
	"github.com/OrisunLabs/go-orisun-datastar/internal/uuidv7"
	"github.com/OrisunLabs/go-orisun-datastar/internal/views"
	"github.com/OrisunLabs/go-orisun-datastar/internal/viewstore"
)

type AnnouncementReader interface {
	List(context.Context) ([]announcement.Announcement, error)
	Get(context.Context, string) (announcement.Announcement, error)
	// ByID returns the ones that exist, retired or not.
	ByID(context.Context, []string) (map[string]announcement.Announcement, error)
}

type AnnouncementChangeReader interface {
	Open(context.Context) ([]announcementchange.Item, error)
	Closed(context.Context) ([]announcementchange.Item, error)
	Get(context.Context, string) (announcementchange.Item, error)
	List(context.Context, announcementchange.Filter, keyset.Cursor, int) (keyset.Page[announcementchange.Item], error)
}

// Any verified member may propose or review: the starter has no roles. Check
// the member's permission here before relying on review for anything sensitive,
// because one person can register two accounts.
func (s Server) announcementRoutes(r chi.Router) {
	r.Get("/announcements", s.announcementsPage)
	r.Get("/announcements/stream", s.announcementsStream)
	r.Post("/announcements", s.proposeAnnouncement)
	r.Get("/announcements/{announcementID}/edit", s.announcementEditPage)
	r.Post("/announcements/{announcementID}/revise", s.proposeAnnouncementRevision)
	r.Post("/announcements/{announcementID}/retire", s.proposeAnnouncementRetirement)
	r.Get("/announcements/changes", s.announcementChangesPage)
	r.Get("/announcements/changes/{changeID}", s.announcementChangePage)
	r.Get("/announcements/changes/{changeID}/stream", s.announcementChangeStream)
	r.Post("/announcements/changes/{changeID}/approve", s.approveAnnouncementChange)
	r.Post("/announcements/changes/{changeID}/reject", s.rejectAnnouncementChange)
}

func (s Server) announcementsPage(w http.ResponseWriter, r *http.Request) {
	user := currentUser(r)
	board, err := s.announcementBoard(r.Context(), user.UserRegisteredID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_ = views.AnnouncementsPage(user, board).Render(r.Context(), w)
}

func (s Server) announcementsStream(w http.ResponseWriter, r *http.Request) {
	setRequestAction(r, "announcement.stream.connect", nil)
	user := currentUser(r)
	sse := newSSE(w, r)
	key := viewstore.AnnouncementsKey(s.sessionID(r), user.UserRegisteredID)
	err := streamViewStoreFatMorph[views.AnnouncementBoard](r.Context(), sse, viewStoreFatMorphConfig[views.AnnouncementBoard]{
		Key:   key,
		Store: s.ViewStore,
		Refresh: func(ctx context.Context) error {
			board, err := s.announcementBoard(ctx, user.UserRegisteredID)
			if err != nil {
				return err
			}
			return viewstore.PutState(ctx, s.ViewStore, key, board)
		},
		Subscribe: func(ctx context.Context, notify func()) (closeableSubscription, error) {
			return s.Subscriber.Subscribe(ctx, announcement.Channel, func(context.Context, []byte) { notify() })
		},
		Patch: func(sse *datastar.ServerSentEventGenerator, board views.AnnouncementBoard) error {
			return sse.PatchElementTempl(views.AnnouncementBoardView(board), datastar.WithSelector("#announcement-board"))
		},
	})
	if err != nil {
		_ = alert(sse, err.Error())
	}
}

func (s Server) announcementEditPage(w http.ResponseWriter, r *http.Request) {
	item, err := s.Announcements.Get(r.Context(), chi.URLParam(r, "announcementID"))
	if err == nil && item.RetiredAt != nil {
		err = eventstore.ErrNotFound
	}
	if err != nil {
		announcementPageError(w, r, err)
		return
	}
	_ = views.AnnouncementEditPage(currentUser(r), announcementView(item)).Render(r.Context(), w)
}

func (s Server) announcementChangePage(w http.ResponseWriter, r *http.Request) {
	user := currentUser(r)
	change, err := s.announcementChange(r.Context(), user.UserRegisteredID, chi.URLParam(r, "changeID"))
	if err != nil {
		announcementPageError(w, r, err)
		return
	}
	_ = views.AnnouncementChangePage(user, change).Render(r.Context(), w)
}

func (s Server) announcementChangeStream(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "changeID")
	setRequestAction(r, "announcement.change_stream.connect", map[string]any{"announcementChangeId": id})
	user := currentUser(r)
	sse := newSSE(w, r)
	key := viewstore.AnnouncementChangeKey(s.sessionID(r), user.UserRegisteredID, id)
	err := streamViewStoreFatMorph[views.AnnouncementChange](r.Context(), sse, viewStoreFatMorphConfig[views.AnnouncementChange]{
		Key:   key,
		Store: s.ViewStore,
		Refresh: func(ctx context.Context) error {
			change, err := s.announcementChange(ctx, user.UserRegisteredID, id)
			if err != nil {
				return err
			}
			return viewstore.PutState(ctx, s.ViewStore, key, change)
		},
		Subscribe: func(ctx context.Context, notify func()) (closeableSubscription, error) {
			return s.Subscriber.Subscribe(ctx, announcement.Channel, func(context.Context, []byte) { notify() })
		},
		Patch: func(sse *datastar.ServerSentEventGenerator, change views.AnnouncementChange) error {
			return sse.PatchElementTempl(views.AnnouncementChangeView(change), datastar.WithSelector("#announcement-change"))
		},
	})
	if err != nil {
		_ = alert(sse, err.Error())
	}
}

const (
	announcementChangesPath     = "/announcements/changes"
	announcementChangesPageSize = 20
)

// announcementChangesPage is not live: rows moving between pages while someone
// reads would be worse than a register that is current when it loads.
func (s Server) announcementChangesPage(w http.ResponseWriter, r *http.Request) {
	user := currentUser(r)
	filters := announcementChangeFilters(r.URL.Query())
	cursor, err := keyset.ReadCursor(r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	register := views.AnnouncementChangeRegister{Filters: filters}
	chosen := url.Values{}
	for _, filter := range filters {
		if filter.Value != "" {
			chosen.Set(filter.Name, filter.Value)
		}
	}
	register.Filtered = len(chosen) > 0
	filter := announcementchange.Filter{Status: announcementchange.Status(chosen.Get("status")), Kind: announcementchange.Kind(chosen.Get("kind"))}
	if chosen.Get("by") == "me" {
		filter.ProposedBy = user.UserRegisteredID
	}
	page, err := s.AnnouncementChanges.List(r.Context(), filter, cursor, announcementChangesPageSize)
	if err != nil {
		announcementPageError(w, r, err)
		return
	}
	register.Newer, register.Older = page.Links(announcementChangesPath, chosen)
	if register.Changes, err = s.announcementChangeViews(r.Context(), user.UserRegisteredID, page.Rows); err != nil {
		announcementPageError(w, r, err)
		return
	}
	_ = views.AnnouncementChangesPage(user, register).Render(r.Context(), w)
}

// announcementChangeFilters are the register's filters with the choices from the
// address. A value that is not offered counts as no choice.
func announcementChangeFilters(query url.Values) []views.Filter {
	filters := []views.Filter{
		{Name: "status", Label: "Status", Options: []views.Option{
			{Label: "Any"},
			{Value: string(announcementchange.Waiting), Label: "Waiting"},
			{Value: string(announcementchange.Approved), Label: "Approved"},
			{Value: string(announcementchange.Completed), Label: "Done"},
			{Value: string(announcementchange.Rejected), Label: "Rejected"},
			{Value: string(announcementchange.Failed), Label: "Overtaken"},
		}},
		{Name: "kind", Label: "Change", Options: []views.Option{
			{Label: "Any"},
			{Value: string(announcementchange.Define), Label: "Publish"},
			{Value: string(announcementchange.Revise), Label: "Revise"},
			{Value: string(announcementchange.Retire), Label: "Retire"},
		}},
		{Name: "by", Label: "Proposed by", Options: []views.Option{{Label: "Anyone"}, {Value: "me", Label: "Me"}}},
	}
	for i := range filters {
		value := query.Get(filters[i].Name)
		if slices.ContainsFunc(filters[i].Options, func(option views.Option) bool { return option.Value == value }) {
			filters[i].Value = value
		}
	}
	return filters
}

func announcementPageError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, eventstore.ErrNotFound) {
		http.NotFound(w, r)
		return
	}
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

func (s Server) proposeAnnouncement(w http.ResponseWriter, r *http.Request) {
	s.proposeAnnouncementChange(w, r, "announcement.propose", announcementchange.Change{Kind: announcementchange.Define, Title: r.FormValue("title"), Body: r.FormValue("body")}, nil)
}

func (s Server) proposeAnnouncementRevision(w http.ResponseWriter, r *http.Request) {
	s.proposeAnnouncementChange(w, r, "announcement.propose_revision", announcementchange.Change{Kind: announcementchange.Revise, Title: r.FormValue("title"), Body: r.FormValue("body")}, announcementBase(r))
}

func (s Server) proposeAnnouncementRetirement(w http.ResponseWriter, r *http.Request) {
	s.proposeAnnouncementChange(w, r, "announcement.propose_retirement", announcementchange.Change{Kind: announcementchange.Retire, Reason: r.FormValue("reason")}, announcementBase(r))
}

// announcementBase pins the revision the form was filled in against.
func announcementBase(r *http.Request) *announcementchange.Base {
	return &announcementchange.Base{AnnouncementDefinedID: chi.URLParam(r, "announcementID"), AnnouncementRevisedID: r.FormValue("baseRevisionId")}
}

func (s Server) proposeAnnouncementChange(w http.ResponseWriter, r *http.Request, action string, change announcementchange.Change, base *announcementchange.Base) {
	id := uuidv7.NewString()
	setRequestAction(r, action, map[string]any{"announcementChangeId": id})
	user := currentUser(r)
	err := announcementchange.ProposeAnnouncementChangeCommandHandler(r.Context(), announcementchange.ProposeAnnouncementChangeCommand{
		AnnouncementChangeProposedID: id, Change: change, Base: base, ProposedBy: user.UserRegisteredID,
		Metadata: eventstore.HTTPCommandMetadata(r, user.UserRegisteredID),
	}, s.EventSaver, s.EventRetriever)
	announcementCommandDone(w, r, err)
}

func (s Server) approveAnnouncementChange(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "changeID")
	setRequestAction(r, "announcement.approve", map[string]any{"announcementChangeId": id})
	user := currentUser(r)
	err := announcementchange.ApproveAnnouncementChangeCommandHandler(r.Context(), announcementchange.ApproveAnnouncementChangeCommand{
		AnnouncementChangeProposedID: id, ApprovedBy: user.UserRegisteredID,
		Metadata: eventstore.HTTPCommandMetadata(r, user.UserRegisteredID),
	}, s.EventSaver, s.EventRetriever)
	announcementCommandDone(w, r, err)
}

func (s Server) rejectAnnouncementChange(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "changeID")
	setRequestAction(r, "announcement.reject", map[string]any{"announcementChangeId": id})
	user := currentUser(r)
	err := announcementchange.RejectAnnouncementChangeCommandHandler(r.Context(), announcementchange.RejectAnnouncementChangeCommand{
		AnnouncementChangeProposedID: id, Reason: r.FormValue("reason"), RejectedBy: user.UserRegisteredID,
		Metadata: eventstore.HTTPCommandMetadata(r, user.UserRegisteredID),
	}, s.EventSaver, s.EventRetriever)
	announcementCommandDone(w, r, err)
}

// announcementCommandDone returns to the board, whose stream shows the outcome
// as soon as it is projected.
func announcementCommandDone(w http.ResponseWriter, r *http.Request, err error) {
	if err != nil {
		emptySSE(w, r, err)
		return
	}
	writeSSE(w, r, func(sse *datastar.ServerSentEventGenerator) error { return sse.Redirect("/announcements") })
}

func (s Server) announcementBoard(ctx context.Context, viewerID string) (views.AnnouncementBoard, error) {
	var board views.AnnouncementBoard
	items, err := s.Announcements.List(ctx)
	if err != nil {
		return board, err
	}
	for _, item := range items {
		board.Announcements = append(board.Announcements, announcementView(item))
	}
	open, err := s.AnnouncementChanges.Open(ctx)
	if err != nil {
		return board, err
	}
	closed, err := s.AnnouncementChanges.Closed(ctx)
	if err != nil {
		return board, err
	}
	changes, err := s.announcementChangeViews(ctx, viewerID, append(open, closed...))
	if err != nil {
		return board, err
	}
	board.Open, board.Closed = changes[:len(open)], changes[len(open):]
	return board, nil
}

func (s Server) announcementChange(ctx context.Context, viewerID, id string) (views.AnnouncementChange, error) {
	item, err := s.AnnouncementChanges.Get(ctx, id)
	if err != nil {
		return views.AnnouncementChange{}, err
	}
	changes, err := s.announcementChangeViews(ctx, viewerID, []announcementchange.Item{item})
	if err != nil {
		return views.AnnouncementChange{}, err
	}
	return changes[0], nil
}

func (s Server) announcementChangeViews(ctx context.Context, viewerID string, items []announcementchange.Item) ([]views.AnnouncementChange, error) {
	var ids []string
	for _, item := range items {
		if item.Base != nil {
			ids = append(ids, item.Base.AnnouncementDefinedID)
		}
	}
	records, err := s.Announcements.ByID(ctx, ids)
	if err != nil {
		return nil, err
	}
	changes := make([]views.AnnouncementChange, 0, len(items))
	for _, item := range items {
		var record *announcement.Announcement
		if item.Base != nil {
			if found, ok := records[item.Base.AnnouncementDefinedID]; ok {
				record = &found
			}
		}
		changes = append(changes, announcementChangeView(item, record, viewerID))
	}
	return changes, nil
}

const announcementTime = "Jan 2, 3:04 PM"

func announcementView(item announcement.Announcement) views.Announcement {
	return views.Announcement{ID: item.ID, RevisionID: item.RevisionID, Title: item.Title, Body: item.Body, Updated: item.UpdatedAt.Format(announcementTime)}
}

// announcementChangeView describes a proposal. Record is the announcement it
// would change, nil for a new one.
func announcementChangeView(item announcementchange.Item, record *announcement.Announcement, viewerID string) views.AnnouncementChange {
	change := views.AnnouncementChange{
		ID: item.ID, Title: item.Change.Title, Body: item.Change.Body, Reason: item.Change.Reason,
		Mine:     item.ProposedBy == viewerID,
		Proposed: item.ProposedAt.Format(announcementTime), Timeline: announcementChangeTimeline(item, viewerID),
	}
	subject := item.Change.Title
	if record != nil {
		subject = record.Title
	}
	switch item.Change.Kind {
	case announcementchange.Define:
		change.Heading = fmt.Sprintf("Publish “%s”", subject)
	case announcementchange.Revise:
		change.Heading = fmt.Sprintf("Revise “%s”", subject)
	case announcementchange.Retire:
		change.Heading = fmt.Sprintf("Retire “%s”", subject)
	}
	switch {
	case item.Rejection != nil:
		change.Status, change.Tone = "Rejected", views.ToneNeutral
	case item.FailedAt != nil:
		change.Status, change.Tone = "Overtaken by another change", views.ToneNeutral
	case item.CompletedAt != nil:
		change.Status, change.Tone = "Done", views.ToneSuccess
	case item.Approval != nil:
		change.Status, change.Tone = "Approved", views.ToneOpen
	default:
		change.Waiting = true
		change.Status, change.Tone = "Waiting", views.ToneOpen
		if record != nil {
			change.Outdated = record.RetiredAt != nil || record.RevisionID != item.Base.AnnouncementRevisedID
			current := announcementView(*record)
			change.Current = &current
		}
		if change.Outdated {
			change.Status, change.Tone = "Outdated", views.ToneNeutral
		}
	}
	return change
}

func announcementChangeTimeline(item announcementchange.Item, viewerID string) []views.TimelineStep {
	who := func(id string) string {
		if id == viewerID {
			return "you"
		}
		return "another member"
	}
	steps := []views.TimelineStep{{Title: "Proposed by " + who(item.ProposedBy), At: item.ProposedAt.Format(announcementTime)}}
	add := func(title, note string, at time.Time) {
		steps = append(steps, views.TimelineStep{Title: title, Note: note, At: at.Format(announcementTime)})
	}
	if item.Rejection != nil {
		add("Rejected by "+who(item.Rejection.By), item.RejectionReason, item.Rejection.At)
		return steps
	}
	if item.Approval == nil {
		next := "Your review"
		if item.ProposedBy == viewerID {
			next = "Review by another member"
		}
		return append(steps, views.TimelineStep{Title: next})
	}
	add("Approved by "+who(item.Approval.By), "", item.Approval.At)
	switch {
	case item.CompletedAt != nil:
		add("Done", "", *item.CompletedAt)
	case item.FailedAt != nil:
		add("Overtaken", "Another change reached the announcement first.", *item.FailedAt)
	default:
		steps = append(steps, views.TimelineStep{Title: "Updating the announcement"})
	}
	return steps
}
