package boundaries

import (
	"testing"

	"github.com/szporwolik/WarnFlux/internal/geo/terytdata"
)

func TestEmbeddedCatalogue(t *testing.T) {
	// 16 voivodeships, 380 poviats (cities with powiat rights included) and
	// the 183 Małopolska gminas.
	if got, want := Count(), 16+380+183; got != want {
		t.Fatalf("Count() = %d, want %d", got, want)
	}
	meta := Meta()
	if meta.Source == "" || meta.GeneratedAt == "" {
		t.Errorf("Meta() = %+v, want source and generated_at", meta)
	}
	if meta.Attribution != "GUGiK PRG" {
		t.Errorf("Attribution = %q, want GUGiK PRG", meta.Attribution)
	}
}

func TestLookupKnownUnits(t *testing.T) {
	cases := []struct{ code, level, name string }{
		{"12", terytdata.LevelVoivodeship, "małopolskie"},
		{"1209", terytdata.LevelPowiat, "powiat myślenicki"},
		{"1219", terytdata.LevelPowiat, "powiat wielicki"},
		{"1261", terytdata.LevelPowiat, "powiat Kraków"},
		{"1219043", terytdata.LevelGmina, "Niepołomice"},
		{"1219053", terytdata.LevelGmina, "Wieliczka"},
	}
	for _, c := range cases {
		u, ok := Lookup(c.code)
		if !ok {
			t.Errorf("Lookup(%q) = missing", c.code)
			continue
		}
		if u.Level != c.level || u.Name != c.name {
			t.Errorf("Lookup(%q) = %s %q, want %s %q", c.code, u.Level, u.Name, c.level, c.name)
		}
	}
	if _, ok := Lookup("9999"); ok {
		t.Error(`Lookup("9999") succeeded, want missing`)
	}
}

func TestResolve(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"1209", "1209", true},       // exact powiat
		{"12", "12", true},           // exact voivodeship
		{"1219043", "1219043", true}, // exact local gmina
		{"1261011", "1261011", true}, // Kraków city gmina
		{"1200000", "12", true},      // seven-digit padded voivodeship
		{"1219000", "1219", true},    // seven-digit padded powiat
		{"1219054", "1219053", true}, // miasto Wieliczka → gmina Wieliczka
		{"1219045", "1219043", true}, // obszar wiejski → gmina Niepołomice
		{"0201011", "0201", true},    // gmina outside the local layer → its powiat
		{"9999", "", false},          // unknown powiat
		{"9999011", "", false},       // unknown gmina outside every powiat
		{"12000", "", false},         // malformed length
		{"abcd", "", false},
		{"", "", false},
	}
	for _, c := range cases {
		got, ok := Resolve(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("Resolve(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

// TestEmbeddedUnitsAreSane walks the whole catalogue: every outline is
// closed and inside Poland, every area is positive and every label anchor
// lies inside its unit.
func TestEmbeddedUnitsAreSane(t *testing.T) {
	for code, u := range ready().units {
		if !u.Contains(u.Center.Lat, u.Center.Lon) {
			t.Errorf("%s (%s): center %.5f,%.5f lies outside the outline", code, u.Name, u.Center.Lat, u.Center.Lon)
		}
		if u.Area <= 0 {
			t.Errorf("%s (%s): area %v", code, u.Name, u.Area)
		}
		if len(u.Polygons) == 0 {
			t.Errorf("%s (%s): no polygons", code, u.Name)
			continue
		}
		for pi, poly := range u.Polygons {
			if len(poly) == 0 {
				t.Errorf("%s: polygon %d has no rings", code, pi)
				continue
			}
			for ri, ring := range poly {
				if len(ring) < 4 {
					t.Errorf("%s polygon %d ring %d: %d points", code, pi, ri, len(ring))
					continue
				}
				if ring[0] != ring[len(ring)-1] {
					t.Errorf("%s polygon %d ring %d: not closed", code, pi, ri)
				}
				for _, p := range ring {
					if p[0] < 13.5 || p[0] > 25.0 || p[1] < 48.5 || p[1] > 55.5 {
						t.Errorf("%s polygon %d ring %d: point %v outside Poland", code, pi, ri, p)
						break
					}
				}
			}
		}
	}
}
