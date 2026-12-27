package views

import (
	"fmt"

	"github.com/a-h/templ"
)

// StatusTone says what a status means, so one color means one thing on every page.
type StatusTone string

const (
	// ToneSuccess is finished or healthy.
	ToneSuccess StatusTone = "success"
	// ToneOpen is still to be done.
	ToneOpen StatusTone = "open"
	// ToneNeutral is neither, such as something switched off.
	ToneNeutral StatusTone = "neutral"
)

// PageHeading introduces a page. Eyebrow and Subtitle may be empty.
type PageHeading struct {
	Eyebrow  string
	Title    string
	Subtitle string
}

// Form is a titled panel that posts to Action. Upload sends files with an
// ordinary browser request; other forms post through Datastar.
type Form struct {
	Title  string
	Action string
	Error  string
	Upload bool
}

// Field is one labelled control. Type is an input type or "textarea". A field
// must be filled in unless it is Optional.
type Field struct {
	Name      string
	Type      string
	Label     string
	Value     string
	Accept    string
	MaxLength int
	Optional  bool
}

// Filter is one choice in a FilterBar. Name is its query parameter.
type Filter struct {
	Name    string
	Label   string
	Value   string
	Options []Option
}

type Option struct{ Value, Label string }

// Detail is one labelled value of a record.
type Detail struct{ Label, Value string }

// TimelineStep is one thing that happened, or the one that has to happen next.
type TimelineStep struct{ Title, At, Note string }

// controlAttributes are shared by every kind of control. A refused field names
// its message, so assistive technology reads the two together.
func controlAttributes(field Field, message string) templ.Attributes {
	attributes := templ.Attributes{"name": field.Name, "required": !field.Optional}
	if field.MaxLength > 0 {
		attributes["maxlength"] = int64Label(int64(field.MaxLength))
	}
	if message != "" {
		attributes["aria-invalid"] = "true"
		attributes["aria-describedby"] = fieldErrorID(field)
	}
	return attributes
}

func fieldErrorID(field Field) string { return field.Name + "-error" }

func showDialog(id string) string {
	return fmt.Sprintf("document.getElementById('%s').showModal()", id)
}

func closeDialog(id string) string {
	return fmt.Sprintf("document.getElementById('%s').close()", id)
}
