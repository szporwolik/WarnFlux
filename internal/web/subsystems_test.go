package web_test

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/aprs"
	"github.com/szporwolik/WarnFlux/internal/gsm"
	"github.com/szporwolik/WarnFlux/internal/meshtastic"
	"github.com/szporwolik/WarnFlux/internal/plugin"
)

// TestRadioNavHiddenWhenSubsystemsOff pins the sidebar rule: a subsystem the
// station has switched off in its configuration offers no page in the menu.
// The hubs stay enabled for the map (the ADS-B source reads its area of
// interest from the APRS hub), so APRS is "on" only while an APRS backend
// plugin is enabled too.
func TestRadioNavDisabled(t *testing.T) {
	cfg := defaultTestWebConfig()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	aprsHub, err := aprs.NewHub(aprs.HubConfig{
		Enabled: true, Callsign: "SP9MOA-10", Icon: "/j", GridSquare: "JO90WW",
		RadiusKM: 60, StationTTL: 30 * time.Minute,
	}, logger)
	if err != nil {
		t.Fatal(err)
	}
	meshHub, err := meshtastic.NewHub(meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour}, logger)
	if err != nil {
		t.Fatal(err)
	}
	gsmHub := gsm.NewHub(gsm.Config{Enabled: false}, nil, logger)

	env := newTestEnvWebUsers(t, cfg, nil, nil, aprsHub, nil, meshHub, nil, nil, gsmHub, nil)
	env.router.statuses = []plugin.PluginStatus{
		{ID: "aprs-inet-main", Type: "aprs-inet", Kind: plugin.KindSource, State: plugin.StateDisabled},
		{ID: "aprs-radio-main", Type: "aprs-radio", Kind: plugin.KindSource, State: plugin.StateDisabled},
		{ID: "meshtastic", Type: "meshtastic", Kind: plugin.KindSource, State: plugin.StateRunning},
	}
	env.login()
	_, page := env.get("/dashboard")
	for _, href := range []string{`href="/aprs"`, `href="/gsm"`} {
		if strings.Contains(page, href) {
			t.Errorf("sidebar still offers %s with the subsystem off", href)
		}
	}
	if !strings.Contains(page, `href="/meshtastic"`) {
		t.Errorf("sidebar lost the meshtastic entry while the node integration is running")
	}

	// Enabling an APRS backend brings the entry back.
	env.router.statuses[0].State = plugin.StateRunning
	_, page = env.get("/dashboard")
	if !strings.Contains(page, `href="/aprs"`) {
		t.Errorf("sidebar misses the APRS entry while aprs-inet is running")
	}
}

// TestHomeHidesDisabledRadioCards pins the public page: the radio station
// cards exist only when the subsystem is really running, so a station with
// APRS (or Meshtastic) switched off does not offer an empty card or an empty
// map layer to the visitors.
func TestHomeHidesDisabledRadioCards(t *testing.T) {
	cfg := defaultTestWebConfig()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	aprsHub, err := aprs.NewHub(aprs.HubConfig{
		Enabled: true, Callsign: "SP9MOA-10", Icon: "/j", GridSquare: "JO90WW",
		RadiusKM: 60, StationTTL: 30 * time.Minute,
	}, logger)
	if err != nil {
		t.Fatal(err)
	}
	meshHub, err := meshtastic.NewHub(meshtastic.Config{Enabled: true, Device: "/dev/fake", NodeTTL: time.Hour}, logger)
	if err != nil {
		t.Fatal(err)
	}
	env := newTestEnvWebUsers(t, cfg, nil, nil, aprsHub, nil, meshHub, nil, nil, nil, nil)

	// APRS backends off, meshtastic plugin off: the map stays (the hub
	// supplies its centre) but neither radio card nor layer is offered.
	env.router.statuses = []plugin.PluginStatus{
		{ID: "aprs-inet-main", Type: "aprs-inet", Kind: plugin.KindSource, State: plugin.StateDisabled},
		{ID: "meshtastic", Type: "meshtastic", Kind: plugin.KindSource, State: plugin.StateDisabled},
	}
	_, page := env.get("/")
	if strings.Contains(page, `id="hw-stations"`) {
		t.Errorf("home page offers the radio-station card with APRS off")
	}
	if strings.Contains(page, `id="hw-mesh-block"`) {
		t.Errorf("home page offers the meshtastic card with the node integration off")
	}
	if strings.Contains(page, `data-aprs-stations="1"`) || strings.Contains(page, `data-mesh="1"`) {
		t.Errorf("map still advertises a disabled radio layer")
	}
	if !strings.Contains(page, `id="aprs-map"`) {
		t.Errorf("map disappeared although the APRS hub still supplies its centre")
	}

	// Both backends running: both cards and both layer flags come back.
	env.router.statuses[0].State = plugin.StateRunning
	env.router.statuses[1].State = plugin.StateRunning
	_, page = env.get("/")
	for _, want := range []string{`id="hw-stations"`, `id="hw-mesh-block"`, `data-aprs-stations="1"`, `data-mesh="1"`} {
		if !strings.Contains(page, want) {
			t.Errorf("home page misses %s with both radio backends running", want)
		}
	}
}
