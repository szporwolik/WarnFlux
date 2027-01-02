package web_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/aprs"
)

// TestHomeCustomBasemap pins the operator-configured basemap: the tile
// template, zoom range, panning box and credit line are stamped on the
// page so every map script (public and admin) uses them, and the default
// page carries none of it.
func TestHomeCustomBasemap(t *testing.T) {
	cfg := defaultTestWebConfig()
	cfg.TilesURL = "https://tiles.example.test/moa/{z}/{x}/{y}.jpg"
	cfg.TilesMinZoom = 10
	cfg.TilesMaxZoom = 18
	cfg.TilesBounds = "49.805,19.58,50.395,20.665"
	cfg.TilesAttribution = `MOA-EMCOM <a href="https://tiles.example.test/sources.txt">źródła</a>`

	hub, err := aprs.NewHub(aprs.HubConfig{
		Enabled:    true,
		Callsign:   "SP9MOA-10",
		Icon:       "/j",
		GridSquare: "JO90WW",
		RadiusKM:   25,
		StationTTL: 30 * time.Minute,
	}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	env := newTestEnvWeb(t, cfg, nil, hub, nil, nil, nil, nil)

	_, html := env.get("/")
	for _, want := range []string{
		`data-tiles-template="https://tiles.example.test/moa/{z}/{x}/{y}.jpg"`,
		`data-tiles-min-zoom="10"`,
		`data-tiles-max-zoom="18"`,
		`data-tiles-bounds="49.805,19.58,50.395,20.665"`,
		`id="aprs-tiles-attrib">MOA-EMCOM <a href="https://tiles.example.test/sources.txt">źródła</a></span>`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("home page missing %q", want)
		}
	}
	// The built-in provider credit must not survive next to the custom one.
	if strings.Contains(html, `id="aprs-tiles-attrib"><a href="https://www.openstreetmap.org/copyright"`) {
		t.Error("home page still shows the built-in tile credit with a custom basemap")
	}

	// Without web.tiles_url the page keeps the built-in basemap: no
	// data-tiles-* attributes and the default credit.
	_, plain := newTestEnvWithHub(t, hub).get("/")
	if strings.Contains(plain, "data-tiles-template") {
		t.Error("default page must not stamp custom tile attributes")
	}
	if !strings.Contains(plain, `id="aprs-tiles-attrib"><a href="https://www.openstreetmap.org/copyright"`) {
		t.Error("default page lost the built-in tile credit")
	}
}
