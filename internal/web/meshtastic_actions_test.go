package web_test

import (
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/meshtastic"
)

func newMeshEnv(t *testing.T) *testEnv {
	t.Helper()
	hub, err := meshtastic.NewHub(
		meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	hub.SeedNode("6d2c8f6c", "SP9SPM", "SPM", 50.1, 20.1, time.Now(), []string{"text", "telemetry"})
	hub.SeedNode("e53c0143", "whiskygolfromeo", "wgr", 0, 0, time.Now(), []string{"text"})
	env := newTestEnvAll(t, nil, nil, nil, hub, nil, &fakeMeshMsgs{})
	env.login()
	return env
}

// TestMeshNodeActionsSurviveThePoll is the reported "the Trasa and Wiadomość
// buttons disappear" bug: the nodes table is replaced by the polled fragment
// every few seconds, and that fragment used to be rendered without the session
// role — so after the first refresh the per-node actions vanished from an admin
// panel. Both renders must carry them.
func TestMeshNodeActionsSurviveThePoll(t *testing.T) {
	env := newMeshEnv(t)
	_, page := env.get("/meshtastic")
	if !strings.Contains(page, `class="btn-ghost btn-small mesh-trace"`) || !strings.Contains(page, `class="btn-ghost btn-small mesh-msg"`) {
		t.Fatalf("the nodes table has no per-node actions: %.400s", page)
	}
	resp, frag := env.get("/partials/meshtastic")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("partials/meshtastic = %d", resp.StatusCode)
	}
	if !strings.Contains(frag, "mesh-trace") || !strings.Contains(frag, "mesh-msg") {
		t.Fatalf("the polled table lost the per-node actions: %.400s", frag)
	}
}

// TestMeshTraceButtonIsNeverADeadEnd pins the other half: a node that has been
// quiet for a while keeps an ENABLED probe button (the server refuses with a
// readable reason), and the staleness window is wide enough that a station
// emitting telemetry every 30 minutes stays traceable.
func TestMeshTraceButtonIsNeverADeadEnd(t *testing.T) {
	env := newMeshEnv(t)
	_, frag := env.get("/partials/meshtastic")
	if strings.Contains(frag, `mesh-trace" disabled`) {
		t.Fatalf("a node carries a disabled trace button: %.400s", frag)
	}
	// The station-level action lives in the page, outside the polled fragment
	// (the poll replaces that fragment every 10 s and would wipe a control
	// inside it) and in its own action row: a button inside the tab strip
	// breaks the strip's underline and alignment.
	_, page := env.get("/meshtastic")
	if !strings.Contains(page, `id="mesh-keyrefresh"`) {
		t.Fatalf("the key refresh action is missing from the panel")
	}
	iTabs := strings.Index(page, `id="mesh-nodes-filter"`)
	iAction := strings.Index(page, `id="mesh-keyrefresh"`)
	if iTabs < 0 || iAction < 0 || iAction < iTabs {
		t.Fatalf("markers missing or out of order: tabs=%d action=%d", iTabs, iAction)
	}
	strip := page[iTabs:iAction]
	if !strings.Contains(strip, "mesh-actions") {
		t.Errorf("the key refresh button is not on its own action row: %.300s", strip)
	}
	if strings.Contains(strip, `class="page-tab`) == false {
		t.Errorf("the tab strip lost its tabs: %.300s", strip)
	}
}

// TestMeshTracerouteGateIsGenerous pins the server side of the same rule: the
// probe is refused only for a node that has been silent for hours, not for one
// whose last packet is older than the 30-minute node TTL.
func TestMeshTracerouteGateIsGenerous(t *testing.T) {
	hub, err := meshtastic.NewHub(
		meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	hub.SeedNode("6d2c8f6c", "SP9SPM", "SPM", 0, 0, time.Now().Add(-90*time.Minute), []string{"telemetry"})
	env := newTestEnvAll(t, nil, nil, nil, hub, nil, &fakeMeshMsgs{})
	env.login()
	csrf := env.csrfFromPage("/meshtastic")
	resp, body := env.postForm("/api/meshtastic/traceroute", map[string][]string{"csrf": {csrf}, "to": {"6d2c8f6c"}})
	// The radio is absent in the test env, so the probe fails — but it must NOT
	// be refused as "inactive": that answer is reserved for hours of silence.
	if resp.StatusCode == http.StatusConflict {
		t.Fatalf("a node heard 90 minutes ago was refused as inactive: %s", body)
	}
}
