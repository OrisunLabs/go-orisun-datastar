package views

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestStreamsOpenOnlyInAPageOnScreen(t *testing.T) {
	for name, stream := range map[string]string{"live": longRunningGetSSE("/todos/stream"), "reload": hotReloadSSE()} {
		if !strings.HasPrefix(stream, "document.hidden ? ") || !strings.Contains(stream, "el.isConnected && @get(") {
			t.Errorf("%s stream opens in a hidden page: %s", name, stream)
		}
	}
	if !strings.Contains(longRunningGetSSE("/todos/stream"), "requestCancellation: 'cleanup'") {
		t.Error("a live stream outlives its element")
	}
}

// Datastar ignores options it does not know, so a misspelled one fails silently.
func TestRequestOptionsExistInTheServedDatastar(t *testing.T) {
	script, err := os.ReadFile("../../static/datastar.js")
	if err != nil {
		t.Fatal(err)
	}
	options := regexp.MustCompile(`@\w+\('[^']*', \{([^}]*)\}\)`)
	for _, request := range []string{longRunningGetSSE("/x"), hotReloadSSE(), postFormSSE("/x")} {
		found := options.FindStringSubmatch(request)
		if found == nil {
			t.Fatalf("no request options in %s", request)
		}
		for option := range strings.SplitSeq(found[1], ", ") {
			name, _, _ := strings.Cut(option, ":")
			if !regexp.MustCompile(`\b` + name + `:`).Match(script) {
				t.Errorf("Datastar has no request option %q", name)
			}
		}
	}
}

func TestTemplatesOpenStreamsThroughTheHelpers(t *testing.T) {
	templates, err := filepath.Glob("*.templ")
	if err != nil || len(templates) == 0 {
		t.Fatalf("templates = %d, error = %v", len(templates), err)
	}
	for _, template := range templates {
		source, err := os.ReadFile(template)
		if err != nil {
			t.Fatal(err)
		}
		for number, line := range strings.Split(string(source), "\n") {
			if strings.Contains(line, "@get(") {
				t.Errorf("%s:%d: use longRunningGetSSE, which opens the stream only while the page is visible", template, number+1)
			}
		}
	}
}
