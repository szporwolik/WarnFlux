package web_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/meshtastic"
)

// TestRadioConfigEndpointIsAdminOnly pins the guard on the new read endpoint: the
// radio's configuration is operational detail, not public data.
func TestRadioConfigEndpointIsAdminOnly(t *testing.T) {
	hub, err := meshtastic.NewHub(
		meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	env := newTestEnvAll(t, nil, nil, nil, hub, nil, &fakeMeshMsgs{})

	resp, _ := env.get("/api/meshtastic/radio")
	if resp.StatusCode != http.StatusSeeOther && resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("anonymous GET /api/meshtastic/radio = %d, want a refusal", resp.StatusCode)
	}

	env.login()
	resp, body := env.get("/api/meshtastic/radio")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin GET = %d (%s)", resp.StatusCode, body)
	}
	if !containsAll(body, `"hop_limit"`, `"position_broadcast_secs"`, `"channels"`) {
		t.Fatalf("the payload is missing fields: %s", body)
	}
}

// TestRadioProfileRequiresCSRF: applying the profile reconfigures the radio, so
// the same CSRF gate as every other transmitting action applies.
func TestRadioProfileRequiresCSRF(t *testing.T) {
	env := newMeshEnv(t)
	resp, _ := env.postForm("/api/meshtastic/radio", url.Values{})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("POST without csrf = %d, want 403", resp.StatusCode)
	}
}

// TestRadioProfileWithoutRadioIsHonest: with no session there is nothing to
// write, and the panel is told so instead of being shown a success.
func TestRadioProfileWithoutRadioIsHonest(t *testing.T) {
	env := newMeshEnv(t)
	csrf := env.csrfFromPage("/meshtastic")
	resp, body := env.postForm("/api/meshtastic/radio", url.Values{"csrf": {csrf}})
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("profile without a radio reported success: %s", body)
	}
}

// TestRadioCardIsRenderedForAdmins pins the panel card: the values the radio
// reported are visible, and the profile action is offered next to them.
func TestRadioCardIsRenderedForAdmins(t *testing.T) {
	env := newMeshEnv(t)
	_, page := env.get("/meshtastic")
	for _, want := range []string{`id="mesh-radio-profile"`, "/api/meshtastic/radio", "mesh-radio"} {
		if !contains(page, want) {
			t.Fatalf("the radio card is missing %q: %.300s", want, page)
		}
	}
}

func contains(haystack, needle string) bool {
	return len(haystack) >= len(needle) && indexOf(haystack, needle) >= 0
}

func containsAll(haystack string, needles ...string) bool {
	for _, n := range needles {
		if !contains(haystack, n) {
			return false
		}
	}
	return true
}

func indexOf(h, n string) int {
	for i := 0; i+len(n) <= len(h); i++ {
		if h[i:i+len(n)] == n {
			return i
		}
	}
	return -1
}
