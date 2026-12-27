package views

// Announcement is one standing announcement as a page shows it.
type Announcement struct {
	ID         string
	RevisionID string
	Title      string
	Body       string
	Updated    string
}

// AnnouncementChange is one proposal as a member sees it.
type AnnouncementChange struct {
	ID string
	// Heading says what would happen, such as `Revise "Office hours"`.
	Heading string
	// Title and Body are the proposed terms, empty when retiring.
	Title, Body string
	Reason      string
	Mine        bool
	Status      string
	Tone        StatusTone
	// Waiting is set until someone decides.
	Waiting bool
	// Outdated is set when the announcement changed after the proposal.
	Outdated bool
	Proposed string
	Timeline []TimelineStep
	// Current is what a revision would replace.
	Current *Announcement
}

// AnnouncementBoard is everything the announcements page keeps live.
type AnnouncementBoard struct {
	Announcements []Announcement
	Open          []AnnouncementChange
	Closed        []AnnouncementChange
}

// AnnouncementChangeRegister is one page of all proposals.
type AnnouncementChangeRegister struct {
	Changes      []AnnouncementChange
	Filters      []Filter
	Filtered     bool
	Newer, Older string
}

func announcementChangeDetails(change AnnouncementChange) []Detail {
	return []Detail{{"Title", change.Title}, {"Text", change.Body}, {"Reason", change.Reason}}
}

func announcementAuthor(change AnnouncementChange) string {
	if change.Mine {
		return "Proposed by you"
	}
	return "Proposed by another member"
}

func announcementTitleField(value string) Field {
	return Field{Name: "title", Type: "text", Label: "Title", Value: value, MaxLength: 160}
}

func announcementBodyField(value string) Field {
	return Field{Name: "body", Type: "textarea", Label: "Text", Value: value, MaxLength: 2000}
}

func announcementReasonField() Field {
	return Field{Name: "reason", Type: "text", Label: "Reason", MaxLength: 500}
}
