package views

import (
	"fmt"
	"os"
)

func postFormSSE(path string) string {
	return fmt.Sprintf("@post('%s', {contentType: 'form'})", path)
}

// openWhenShown starts a live stream once its page is on screen. A browser
// allows six connections to one HTTP/1.1 host across all its tabs. Datastar
// closes a page's streams when the page is hidden, but opens them in a page that
// starts out hidden, so a few links opened in background tabs would take every
// connection and the next page would never load.
func openWhenShown(get string) string {
	return fmt.Sprintf("document.hidden ? document.addEventListener('visibilitychange', () => el.isConnected && %s, {once: true}) : %s", get, get)
}

// longRunningGetSSE keeps a page live. The stream closes while the page is
// hidden, reopens with current state when it is shown again, and ends when its
// element is removed or replaced.
func longRunningGetSSE(path string) string {
	return openWhenShown(fmt.Sprintf("@get('%s', {requestCancellation: 'cleanup', retryMaxCount: 1000, retryInterval: 1000, retryMaxWait: 5000})", path))
}

func hotReloadSSE() string {
	return openWhenShown("@get('/reload', {retryMaxCount: 1000, retryInterval: 20, retryMaxWait: 200})")
}

func isDevelopment() bool {
	return os.Getenv("NODE_ENV") != "production"
}
