package web_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/meshtastic"
)

// TestMeshtasticNodeInfoRefreshIsGuarded pins what the key-refresh action must
// never do: transmit on the radio without an admin session and without a valid
// CSRF token. Both refusals happen before any frame could leave the station.
func TestMeshtasticNodeInfoRefreshIsGuarded(t *testing.T) {
	hub, err := meshtastic.NewHub(
		meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	env := newTestEnvAll(t, nil, nil, nil, hub, nil, &fakeMeshMsgs{})

	// No session at all.
	resp, _ := env.postForm("/api/meshtastic/nodeinfo", url.Values{})
	if resp.StatusCode != http.StatusSeeOther && resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("anonymous refresh = %d, want a refusal", resp.StatusCode)
	}

	// A logged-in admin without a CSRF token is still refused: the action
	// transmits on the air.
	env.login()
	resp, body := env.postForm("/api/meshtastic/nodeinfo", url.Values{})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("refresh without csrf = %d (%s), want 403", resp.StatusCode, body)
	}
}

// TestMeshtasticNodeInfoRefreshWithoutRadio pins the operator-visible failure:
// with no radio session there is nothing to ask, and the panel gets a readable
// error instead of a silent success.
func TestMeshtasticNodeInfoRefreshWithoutRadio(t *testing.T) {
	hub, err := meshtastic.NewHub(
		meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	env := newTestEnvAll(t, nil, nil, nil, hub, nil, &fakeMeshMsgs{})
	env.login()
	csrf := env.csrfFromPage("/meshtastic")
	resp, body := env.postForm("/api/meshtastic/nodeinfo", url.Values{"csrf": {csrf}})
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("refresh without a radio reported success: %s", body)
	}
	if !strings.Contains(body, "radio") && !strings.Contains(strings.ToLower(body), "channel") {
		t.Fatalf("the failure is unreadable: %s", body)
	}
}

// TestMeshtasticPageOffersKeyRefresh pins the control itself: the button lives
// with the nodes filter strip (outside the polled fragment, which is replaced
// every few seconds) and carries its labels.
func TestMeshtasticPageOffersKeyRefresh(t *testing.T) {
	hub, err := meshtastic.NewHub(
		meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	env := newTestEnvAll(t, nil, nil, nil, hub, nil, &fakeMeshMsgs{})
	env.login()
	_, html := env.get("/meshtastic")
	if !strings.Contains(html, `id="mesh-keyrefresh"`) {
		t.Fatalf("the key refresh button is missing: %.400s", html)
	}
	if !strings.Contains(html, "/api/meshtastic/nodeinfo") {
		t.Errorf("the button is not wired to its endpoint")
	}
	if !strings.Contains(html, `id="mesh-nodes-filter"`) {
		t.Fatalf("the nodes filter strip is missing")
	}
}
