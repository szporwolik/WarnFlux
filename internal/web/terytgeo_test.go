package web_test

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/core"
	"github.com/szporwolik/WarnFlux/internal/storage/sqlite"
)

// TestEventsMapCarriesTerytCodes pins the warning-areas contract of the
// public map endpoint: an IMGW warning carries no coordinates but its
// TERYT areas, so /api/events must include it and expose the boundary
// codes (deduplicated; unknown codes dropped).
func TestEventsMapCarriesTerytCodes(t *testing.T) {
	store, _, err := sqlite.Open(filepath.Join(t.TempDir(), "teryt-events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	now := time.Now()
	expires := now.Add(2 * time.Hour)
	ev := core.HazardEvent{
		Source: "imgw-meteo", SourceID: "meteo-1", Event: "Silny wiatr",
		Severity: "severe", Headline: "Silny wiatr",
		Status: core.StatusActive, ExpiresAt: &expires,
		Areas: []string{
			"teryt:1209", "teryt:1219", "powiat:myslenicki",
			"miasto:wieliczka", "gmina:niepolomice", "teryt:9999",
		},
		ReceivedAt: now, UpdatedAt: now,
	}
	if _, _, err := store.Ingest(context.Background(), ev, core.Fingerprint(ev)); err != nil {
		t.Fatal(err)
	}

	env := newTestEnvFull(t, nil, nil, store, nil)
	resp, body := env.get("/api/events")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/events = %d", resp.StatusCode)
	}
	if !strings.Contains(body, `"event_key":"imgw-meteo:meteo-1"`) {
		t.Fatalf("area-only warning missing from /api/events: %s", body)
	}
	// 1209 (raw + powiat:myslenicki dedupe), 1219, 1219043 (gmina
	// Niepołomice) and 1219053 (miasto:wieliczka falls back to its gmina).
	if !strings.Contains(body, `"teryt":["1209","1219","1219043","1219053"]`) {
		t.Errorf("teryt codes = %s, want [1209 1219 1219043 1219053]", body)
	}
	if strings.Contains(body, `"latitude"`) {
		t.Errorf("area-only warning should not invent coordinates: %s", body)
	}
}

// TestTerytGeoEndpoint pins the boundary lookup the map's areas layer
// calls: known codes come back with name, level and outline; unknown ones
// are skipped; malformed codes never reach the catalogue. The client only
// asks for codes /api/events already resolved.
func TestTerytGeoEndpoint(t *testing.T) {
	env := newTestEnvFull(t, nil, nil, nil, nil)
	resp, body := env.get("/api/geo/teryt?codes=1209,12,1219043,1219054,9999,abc")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/geo/teryt = %d: %s", resp.StatusCode, body)
	}
	var got struct {
		Schema      int                      `json:"schema"`
		Attribution string                   `json:"attribution"`
		Units       map[string]terytUnitView `json:"units"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("decode /api/geo/teryt: %v: %s", err, body)
	}
	if got.Schema != 1 || got.Attribution != "GUGiK PRG" {
		t.Errorf("header = %d %q", got.Schema, got.Attribution)
	}
	for _, code := range []string{"1209", "12", "1219043"} {
		u, ok := got.Units[code]
		if !ok {
			t.Errorf("unit %s missing (got %v)", code, sortedKeys(got.Units))
			continue
		}
		if u.Name == "" || u.Level == "" || u.Area <= 0 || len(u.Polygons) == 0 {
			t.Errorf("unit %s = %+v, want name/level/area/polygons", code, u)
		}
	}
	for _, code := range []string{"9999", "1219054"} {
		if _, ok := got.Units[code]; ok {
			t.Errorf("unknown code %s came back", code)
		}
	}
	if u := got.Units["1209"]; u.Name != "powiat myślenicki" || u.Level != "powiat" {
		t.Errorf("1209 = %q %q, want powiat myślenicki / powiat", u.Name, u.Level)
	}
	// The outline is GeoJSON order [lon, lat]; Małopolska sits at 19-21 E.
	pt := got.Units["1209"].Polygons[0][0][0]
	if pt[0] < 19 || pt[0] > 21 || pt[1] < 49 || pt[1] > 51 {
		t.Errorf("first outline point = %v, want lon/lat inside Małopolska", pt)
	}
}

type terytCenterView struct {
	Lat float64 `json:"lat"`
	Lon float64 `json:"lon"`
}

type terytUnitView struct {
	Name     string          `json:"name"`
	Level    string          `json:"level"`
	Center   terytCenterView `json:"center"`
	Area     float64         `json:"area"`
	Polygons [][][][]float64 `json:"polygons"`
}

func sortedKeys(m map[string]terytUnitView) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
