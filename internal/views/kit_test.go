package views

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/a-h/templ"
)

func rendered(t *testing.T, component templ.Component) string {
	t.Helper()
	var html strings.Builder
	if err := component.Render(t.Context(), &html); err != nil {
		t.Fatal(err)
	}
	return html.String()
}

func containsAll(t *testing.T, html string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(html, part) {
			t.Errorf("missing %s in %s", part, html)
		}
	}
}

// Shared markup has one owner, so a change to it reaches every page.
func TestPagesComposeTheKit(t *testing.T) {
	owned := map[*regexp.Regexp]string{
		regexp.MustCompile(`class="[^"]*\bpage-(?:header|title|subtitle)\b`):         "PageHeader",
		regexp.MustCompile(`class="[^"]*\bstack-form\b`):                             "FormPanel",
		regexp.MustCompile(`<label\b|class="[^"]*\bform-field\b|<textarea\b|"file"`): "FormField",
		regexp.MustCompile(`class="[^"]*\balert-soft\b`):                             "FormError",
		regexp.MustCompile(`class="empty\b`):                                         "EmptyState",
		regexp.MustCompile(`class="[^"]*\b(?:status-)?badge\b`):                      "StatusBadge",
		regexp.MustCompile(`class="[^"]*\bloading\b`):                                "Working or SseIndicator",
		regexp.MustCompile(`<dialog\b`):                                              "Dialog",
	}
	templates, err := filepath.Glob("*.templ")
	if err != nil {
		t.Fatal(err)
	}
	kit, err := os.ReadFile("kit.templ")
	if err != nil {
		t.Fatal(err)
	}
	for markup, component := range owned {
		if !markup.Match(kit) {
			t.Errorf("the kit no longer has the markup of %s: update this rule", component)
		}
	}
	for _, template := range templates {
		if template == "kit.templ" {
			continue
		}
		source, err := os.ReadFile(template)
		if err != nil {
			t.Fatal(err)
		}
		for number, line := range strings.Split(string(source), "\n") {
			if strings.Contains(line, "Field{") {
				continue
			}
			for markup, component := range owned {
				if markup.MatchString(line) {
					t.Errorf("%s:%d: use %s from the kit", template, number+1, component)
				}
			}
		}
	}
}

func TestFormFieldTiesARefusalToItsControl(t *testing.T) {
	for _, kind := range []string{"text", "textarea", "file"} {
		field := Field{Name: "bio", Type: kind, Label: "Bio", MaxLength: 280}
		containsAll(t, rendered(t, FormField(field, "Too long")), "Bio</span>", ` name="bio"`, ` maxlength="280"`, " required", ` aria-invalid="true"`, ` aria-describedby="bio-error"`, `<small id="bio-error"`, `role="alert"`, "Too long")
		field.Optional = true
		accepted := rendered(t, FormField(field, ""))
		for _, unwanted := range []string{" required", "aria-invalid", "bio-error", "-error"} {
			if strings.Contains(accepted, unwanted) {
				t.Errorf("accepted optional %s renders %s: %s", kind, unwanted, accepted)
			}
		}
	}
	containsAll(t, rendered(t, FormField(Field{Name: "bio", Type: "textarea", Value: "<b>&"}, "")), ">&lt;b&gt;&amp;</textarea>")
	containsAll(t, rendered(t, FormField(Field{Name: "name", Type: "text", Value: `"quoted"`}, "")), `value="&#34;quoted&#34;"`)
}

func TestFormPanelNeverPutsValuesInTheAddress(t *testing.T) {
	posted := rendered(t, FormPanel(Form{Title: "Password", Action: "/settings/change-password", Error: "Refused"}))
	containsAll(t, posted, `method="post"`, `action="/settings/change-password"`, "data-on:submit=", `role="alert"`, "Refused")
	upload := rendered(t, FormPanel(Form{Title: "Avatar", Action: "/profile/avatar", Upload: true}))
	containsAll(t, upload, `method="post"`, `enctype="multipart/form-data"`)
	if strings.Contains(upload, "data-on:submit") || strings.Contains(upload, "alert") {
		t.Errorf("upload form = %s", upload)
	}
}
