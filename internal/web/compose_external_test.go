package web_test

import (
	"context"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/core"
	"github.com/szporwolik/WarnFlux/internal/dispatch"
	"github.com/szporwolik/WarnFlux/internal/dispatch/state"
	"github.com/szporwolik/WarnFlux/internal/storage/sqlite"
)

// TestExternalExpire pins the panel-side retirement of active
// communications that came from other sources: the Messages page lists
// them below the issued messages, the Expire action cancels the local
// record quietly (no notifications), routes the canonical transition and
// removes the retained broker document.
func TestExternalExpire(t *testing.T) {
	store, _, err := sqlite.Open(filepath.Join(t.TempDir(), "external.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	ev := core.HazardEvent{
		Source: "imgw-meteo", SourceID: "warn-42", Event: "Test noise",
		Severity: "minor", Urgency: "expected", Certainty: "observed",
		Headline: "Noise alert", Status: core.StatusActive,
	}
	if _, _, err := store.Ingest(ctx, ev, core.Fingerprint(ev)); err != nil {
		t.Fatalf("seed event: %v", err)
	}

	env := newTestEnvWithStore(t, store)
	env.login()

	// The Messages page lists the external communication below the
	// issued list, with the Expire action.
	resp, html := env.get("/compose")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /compose = %d", resp.StatusCode)
	}
	if !strings.Contains(html, "Active communications from other sources") ||
		!strings.Contains(html, "Noise alert") ||
		!strings.Contains(html, "/compose/expire-external") {
		t.Fatalf("compose page missing the external list: %.500s", html)
	}
	csrf := extractCSRF(t, html)

	// Unknown key: 404.
	resp, _ = env.postForm("/compose/expire-external", url.Values{"csrf": {csrf}, "event_key": {"imgw-meteo:nope"}})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expire unknown key = %d, want 404", resp.StatusCode)
	}

	// Expire the nuisance: local cancellation + broker tombstone.
	resp, _ = env.postForm("/compose/expire-external", url.Values{"csrf": {csrf}, "event_key": {ev.Key()}})
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/compose?msg=external-expired" {
		t.Fatalf("expire external = %d %q, want the flash redirect", resp.StatusCode, resp.Header.Get("Location"))
	}
	st, err := store.Get(ctx, ev.Key())
	if err != nil || st.Event.Status != core.StatusCancelled {
		t.Fatalf("stored status = %q, %v; want cancelled", st.Event.Status, err)
	}
	// The broker tombstone is best effort and runs in its own goroutine (a slow
	// broker must never hold the operator's request): wait for the effect, not
	// for the handler that scheduled it.
	tombstone := func() bool { return slices.Contains(env.pub.expiredSnapshot(), ev.Key()) }
	deadline := time.Now().Add(3 * time.Second)
	for !tombstone() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !tombstone() {
		t.Fatalf("broker tombstone missing for %s: %v", ev.Key(), env.pub.expiredSnapshot())
	}
	select {
	case got := <-env.ingress.Events():
		if got.Hazard == nil || got.Hazard.Type != dispatch.TransitionCancelled {
			t.Fatalf("transition = %+v, want cancelled", got.Hazard)
		}
	case <-time.After(time.Second):
		t.Fatal("no cancellation transition enqueued")
	}

	// The page no longer lists the retired communication.
	_, html = env.get("/compose")
	if strings.Contains(html, "Noise alert") {
		t.Fatalf("retired communication still listed: %.500s", html)
	}
}

// TestComposeRowDetailPopup pins the compose detail popup wiring: every
// message row is a click target carrying its event key, the shared
// detail dialog (the one the public page uses) is on the page, and the
// API the popup falls back to serves the message with its FULL payload —
// that is what the map inside the popup draws.
func TestComposeRowDetailPopup(t *testing.T) {
	env := newTestEnv(t)
	env.login()
	_, page := env.get("/compose")
	csrf := extractCSRF(t, page)

	expStr := time.Now().Add(6 * time.Hour).Format("2006-01-02T15:04")
	resp, _ := env.postForm("/compose", url.Values{
		"csrf":        {csrf},
		"event_key":   {"compose:popup-check"},
		"event":       {"Flood"},
		"headline":    {"Raba flooding"},
		"severity":    {"severe"},
		"status":      {"active"},
		"areas":       {"wieliczka"},
		"latitude":    {"49.985"},
		"longitude":   {"20.065"},
		"expires_at":  {expStr},
		"description": {"Heavy rain"},
		"instruction": {"Avoid the river bank."},
	})
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /compose = %d, want redirect", resp.StatusCode)
	}
	// The fake publisher does not echo: mirror the broker loopback into
	// the state the panel and the popup API both read.
	pub := env.pub.publishedSnapshot()
	if len(pub) != 1 {
		t.Fatalf("publisher saw %d publishes, want 1", len(pub))
	}
	if err := env.state.AddOrUpdateActive("local", "warnflux/active/compose/popup", pub[0]); err != nil {
		t.Fatal(err)
	}

	_, page = env.get("/compose")
	for _, want := range []string{
		`class="hazard-click"`,
		`data-key="compose:popup-check"`,
		`id="hz-dialog"`,
		`id="hz-content"`,
		"Click a message for every detail",
	} {
		if !strings.Contains(page, want) {
			t.Errorf("compose page missing %q", want)
		}
	}

	// The popup fetches unknown keys from the API: the payload must carry
	// the coordinates (the mini map) and the free-text details.
	resp, body := env.get("/api/hazard/compose:popup-check")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/hazard/compose:popup-check = %d: %s", resp.StatusCode, body)
	}
	for _, want := range []string{
		`"event_key":"compose:popup-check"`,
		`"latitude":49.985`,
		`"longitude":20.065`,
		`"description":"Heavy rain"`,
		`"instruction":"Avoid the river bank."`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("hazard payload missing %q: %s", want, body)
		}
	}
}

// TestComposeTimePrefillControls pins the prefill controls of the compose
// form: the "now" button and the lifetime buttons must be there and must
// be plain buttons (pressing one never publishes), each labelled with the
// lifetime it adds. The script behind them reads the operator's browser
// clock, so this markup is the contract the test can hold.
func TestComposeTimePrefillControls(t *testing.T) {
	env := newTestEnv(t)
	env.login()
	_, html := env.get("/compose")

	for _, want := range []string{
		`id="compose-effective"`,
		`<button type="button" class="btn-ghost btn-small" id="compose-effective-now">Now</button>`,
		`id="compose-expires"`,
		`<button type="button" class="btn-ghost btn-small" data-compose-add="1">+1h</button>`,
		`<button type="button" class="btn-ghost btn-small" data-compose-add="4">+4h</button>`,
		`<button type="button" class="btn-ghost btn-small" data-compose-add="12">+12h</button>`,
		`<button type="button" class="btn-ghost btn-small" data-compose-add="24">+24h</button>`,
		// A label may only contain the control it labels, so the buttons
		// live next to it and the field grid keeps them together.
		`<label for="compose-effective"><span>Effective at</span></label>`,
		`<label for="compose-expires"><span>Expires at</span></label>`,
		`class="field-quick"`,
		`id="compose-expires-hint"`,
		"count from the effective time",
		// Both time fields are plain ISO stamps with a 24-hour clock, and
		// both carry a format hint so the two cells stay symmetric. A
		// datetime-local control would render in the browser's locale
		// (a US browser shows "10/12/2026, 02:30 PM").
		`name="effective_at" id="compose-effective" class="compose-stamp"`,
		`name="expires_at" id="compose-expires" class="compose-stamp"`,
		`pattern="\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}"`,
		`id="compose-stamp-hint"`,
		"ISO format, 24-hour clock",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("compose form lacks %q", want)
		}
	}
	if strings.Contains(html, `type="datetime-local"`) {
		t.Error("the compose form still uses a locale-rendered datetime-local control")
	}
}

// TestPublicPagesTranslateTheEventType pins the public half of the reported
// leak: a canonical event type ("Road works") is a machine identity, so the
// public warning list and the archive must render it in the page language.
func TestPublicPagesTranslateTheEventType(t *testing.T) {
	env := newTestEnv(t)
	if err := env.state.AddOrUpdateActive("local", "warnflux/active/gddkia/typing", state.Hazard{
		EventKey: "gddkia:typing",
		Source:   "gddkia",
		Event:    "Road works",
		Severity: "minor",
		Headline: "S7 — zwężenie pasa",
		Status:   "active",
	}); err != nil {
		t.Fatal(err)
	}
	if resp, _ := env.get("/lang/pl"); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("GET /lang/pl = %d, want 303", resp.StatusCode)
	}
	_, page := env.get("/")
	if !strings.Contains(page, "Roboty drogowe") {
		t.Errorf("the public list does not translate the event type: %.400s", page)
	}
	if strings.Contains(page, "Road works") {
		t.Error("the public list leaked the canonical English event type")
	}

	// The archive renders the same field from the PERSISTED history, so it
	// needs a real event store.
	archStore, _, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = archStore.Close() })
	ended := archiveEvent("road", "S7 — zamknięty pas")
	ended.Event = "Road closure"
	ended.Severity = "severe"
	if _, _, err := archStore.Ingest(context.Background(), ended, "fp-road"); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	archEnv := newTestEnvWithStore(t, archStore)
	if resp, _ := archEnv.get("/lang/pl"); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("GET /lang/pl = %d, want 303", resp.StatusCode)
	}
	_, page = archEnv.get("/archive")
	if !strings.Contains(page, "Droga zamknięta") {
		t.Errorf("the archive does not translate the event type: %.400s", page)
	}
	if strings.Contains(page, "Road closure") {
		t.Error("the archive leaked the canonical English event type")
	}
}
