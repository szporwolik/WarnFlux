// Package terytdata defines the boundary dataset WarnFlux ships for the
// Polish TERYT administrative units: voivodeships, poviats and the local
// gminas, with simplified outlines.
//
// The generator (cmd/geoteryt) writes a catalog per layer; the runtime
// catalogue (internal/geo/boundaries) embeds and merges them. Geometry is
// stored in GeoJSON coordinate order ([lon, lat]) per point; the label
// anchor is an explicit {lat, lon} object so the two can never be
// confused.
package terytdata

// Schema is the version of the boundary file format.
const Schema = 1

// Unit levels.
const (
	LevelVoivodeship = "wojewodztwo"
	LevelPowiat      = "powiat"
	LevelGmina       = "gmina"
)

// Point is one coordinate pair in GeoJSON order: [longitude, latitude].
type Point [2]float64

// Ring is one closed ring: the first and last points are equal.
type Ring []Point

// Polygon is one exterior ring followed by any interior rings (holes).
type Polygon []Ring

// MultiPolygon is a set of polygons forming one unit's outline.
type MultiPolygon []Polygon

// Center is a label anchor placed inside the unit's outline.
type Center struct {
	Lat float64 `json:"lat"`
	Lon float64 `json:"lon"`
}

// Unit is one territorial unit with its simplified outline.
type Unit struct {
	Name     string       `json:"name"`
	Level    string       `json:"level"`
	Center   Center       `json:"center"`
	Area     float64      `json:"area"`
	Polygons MultiPolygon `json:"polygons"`
}

// Catalog is one boundary file (one PRG layer, one or more voivodeships).
type Catalog struct {
	Schema      int             `json:"schema"`
	Source      string          `json:"source,omitempty"`
	Attribution string          `json:"attribution,omitempty"`
	Layer       string          `json:"layer,omitempty"`
	GeneratedAt string          `json:"generated_at,omitempty"`
	Units       map[string]Unit `json:"units"`
}

// IsCode reports whether s is a numeric TERYT code of a supported length
// (2 = voivodeship, 4 = powiat, 7 = gmina).
func IsCode(s string) bool {
	if len(s) != 2 && len(s) != 4 && len(s) != 7 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// LevelOfCode reports the unit level implied by a TERYT code's length.
func LevelOfCode(code string) string {
	switch len(code) {
	case 2:
		return LevelVoivodeship
	case 4:
		return LevelPowiat
	case 7:
		return LevelGmina
	}
	return ""
}

// Contains reports whether the unit's outline contains the point
// (lat, lon). Holes are excluded.
func (u Unit) Contains(lat, lon float64) bool {
	for _, poly := range u.Polygons {
		if poly.Contains(lon, lat) {
			return true
		}
	}
	return false
}

// Contains reports whether the point (lon, lat) lies inside the polygon's
// exterior ring and outside its holes.
func (p Polygon) Contains(lon, lat float64) bool {
	return pointInPolygon(lon, lat, p)
}

// pointInPolygon is a ray-casting test in (lon, lat) space: inside the
// exterior ring and outside every hole.
func pointInPolygon(lon, lat float64, poly Polygon) bool {
	if len(poly) == 0 || !inRing(lon, lat, poly[0]) {
		return false
	}
	for _, hole := range poly[1:] {
		if inRing(lon, lat, hole) {
			return false
		}
	}
	return true
}

func inRing(x, y float64, ring Ring) bool {
	if len(ring) < 3 {
		return false
	}
	inside := false
	j := len(ring) - 1
	for i := 0; i < len(ring); i++ {
		xi, yi := ring[i][0], ring[i][1]
		xj, yj := ring[j][0], ring[j][1]
		if (yi > y) != (yj > y) && x < (xj-xi)*(y-yi)/(yj-yi)+xi {
			inside = !inside
		}
		j = i
	}
	return inside
}
