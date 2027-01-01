// Command geoteryt builds the TERYT boundary dataset embedded in WarnFlux
// from the GUGiK PRG WFS (Państwowy Rejestr Granic, administrative
// boundaries).
//
// It is a developer tool: run it by hand when the PRG boundaries change,
// then commit the regenerated internal/geo/boundaries/data/*.json.gz files.
//
//	go run ./cmd/geoteryt
//	go run ./cmd/geoteryt -gmina-voivodeships 12,18
//
// Layers: A01 voivodeships (whole country, 16), A02 poviats (whole country,
// 380 — poviats and cities with powiat rights) and A03 gminas for the
// enumerated voivodeships only (the local detail). Every feature carries
// JPT_KOD_JE (the TERYT code) and JPT_NAZWA_ (the name); geometry comes as
// GML in EPSG:4326 with the axis order latitude longitude (the code checks
// Polish bounds so a flipped order can never slip through).
package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/szporwolik/WarnFlux/internal/geo/terytdata"
)

const (
	defaultBaseURL = "https://mapy.geoportal.gov.pl/wss/service/PZGIK/PRG/WFS/AdministrativeBoundaries"
	sourceLabel    = "GUGiK — Państwowy Rejestr Granic (WFS)"
	attribution    = "GUGiK PRG"
)

// Per-level Douglas-Peucker tolerances in degrees of latitude (~111 km):
// 0.0005 ≈ 55 m for poviats, 0.0003 ≈ 33 m for the local gminas and
// 0.0008 ≈ 90 m for the overview voivodeship outlines.
var defaultTolerance = map[string]float64{
	terytdata.LevelVoivodeship: 0.0008,
	terytdata.LevelPowiat:      0.0005,
	terytdata.LevelGmina:       0.0003,
}

func main() {
	base := flag.String("base-url", defaultBaseURL, "PRG WFS endpoint")
	outDir := flag.String("out", filepath.Join("internal", "geo", "boundaries", "data"), "output directory for *.json.gz")
	gminaVoiv := flag.String("gmina-voivodeships", "12", "comma-separated TERYT voivodeship codes whose gminas are bundled (empty = skip gminas)")
	batch := flag.Int("count", 1000, "feature limit per WFS request (raise it when a layer hits the limit)")
	tol := flag.Float64("tolerance", 0, "override the Douglas-Peucker tolerance in degrees (0 = per-level defaults)")
	flag.Parse()

	c := &client{base: *base, limit: *batch, http: &http.Client{Timeout: 240 * time.Second}}
	if err := run(c, *outDir, *gminaVoiv, *tol); err != nil {
		log.Fatalf("geoteryt: %v", err)
	}
}

func run(c *client, outDir, gminaVoiv string, tol float64) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	voivs, err := buildLayer(c, "ms:A01_Granice_wojewodztw", terytdata.LevelVoivodeship, "", c.limit, tol)
	if err != nil {
		return err
	}
	if err := writeCatalog(outDir, "wojewodztwa.json.gz", "A01_Granice_wojewodztw", voivs); err != nil {
		return err
	}

	powiats, err := buildLayer(c, "ms:A02_Granice_powiatow", terytdata.LevelPowiat, "", c.limit, tol)
	if err != nil {
		return err
	}
	if err := writeCatalog(outDir, "powiaty.json.gz", "A02_Granice_powiatow", powiats); err != nil {
		return err
	}

	codes := splitList(gminaVoiv)
	if len(codes) == 0 {
		return nil
	}
	bbox, err := voivodeshipsBBox(voivs, codes)
	if err != nil {
		return err
	}
	limit := c.limit
	if limit < 5000 {
		limit = 5000 // a bbox spans neighbouring voivodeships too
	}
	gminas, err := buildLayer(c, "ms:A03_Granice_gmin", terytdata.LevelGmina, bbox, limit, tol)
	if err != nil {
		return err
	}
	gminas = filterPrefix(gminas, codes)
	if len(gminas) == 0 {
		return fmt.Errorf("no gminas matched voivodeships %v", codes)
	}
	name := "gminy-" + strings.Join(codes, "-") + ".json.gz"
	return writeCatalog(outDir, name, "A03_Granice_gmin", gminas)
}

// splitList parses a comma-separated list, trimming blanks.
func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func filterPrefix(units map[string]terytdata.Unit, prefixes []string) map[string]terytdata.Unit {
	out := make(map[string]terytdata.Unit, len(units))
	for code, u := range units {
		for _, p := range prefixes {
			if strings.HasPrefix(code, p) {
				out[code] = u
				break
			}
		}
	}
	return out
}

// voivodeshipsBBox builds the WFS bbox filter around the given
// voivodeships' outlines (slightly padded so no border gmina is lost).
func voivodeshipsBBox(voivs map[string]terytdata.Unit, codes []string) (string, error) {
	minLat, minLon := math.Inf(1), math.Inf(1)
	maxLat, maxLon := math.Inf(-1), math.Inf(-1)
	for _, code := range codes {
		u, ok := voivs[code]
		if !ok {
			return "", fmt.Errorf("voivodeship %s missing from the A01 layer", code)
		}
		for _, poly := range u.Polygons {
			for _, ring := range poly {
				for _, p := range ring {
					lon, lat := p[0], p[1]
					minLat = math.Min(minLat, lat)
					maxLat = math.Max(maxLat, lat)
					minLon = math.Min(minLon, lon)
					maxLon = math.Max(maxLon, lon)
				}
			}
		}
	}
	if math.IsInf(minLat, 0) {
		return "", errors.New("voivodeship outlines carry no coordinates")
	}
	const pad = 0.02
	// The PRG endpoint takes the EPSG:4326 bbox in the CRS axis order:
	// minLat, minLon, maxLat, maxLon.
	return fmt.Sprintf("%.5f,%.5f,%.5f,%.5f,EPSG:4326", minLat-pad, minLon-pad, maxLat+pad, maxLon+pad), nil
}

// ---- WFS client ----

type client struct {
	base  string
	limit int
	http  *http.Client
}

func (c *client) get(q url.Values) ([]byte, error) {
	u := c.base + "?" + q.Encode()
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt*attempt) * 2 * time.Second)
		}
		resp, err := c.http.Get(u)
		if err != nil {
			lastErr = err
			continue
		}
		body, rerr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if rerr != nil {
			lastErr = rerr
			continue
		}
		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, snippet(body))
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				break // a malformed request will not heal on a retry
			}
			continue
		}
		return body, nil
	}
	return nil, lastErr
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 200 {
		s = s[:200]
	}
	return strings.Join(strings.Fields(s), " ")
}

// fetch downloads one feature type in a single request. The PRG server
// ignores the exact count (a page may come back a few features short) and
// paging an unordered result set duplicated features in practice, so the
// tool pulls the whole layer at once — the biggest one (all poviats) is
// ~45 MB — and stops loudly when the request limit is reached.
func (c *client) fetch(typename, bbox string, limit int) ([]wfsFeature, error) {
	q := url.Values{}
	q.Set("SERVICE", "WFS")
	q.Set("VERSION", "2.0.0")
	q.Set("REQUEST", "GetFeature")
	q.Set("typeNames", typename)
	q.Set("srsName", "EPSG:4326")
	q.Set("count", strconv.Itoa(limit))
	q.Set("STARTINDEX", "0")
	if bbox != "" {
		q.Set("bbox", bbox)
	}
	body, err := c.get(q)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", typename, err)
	}
	features, returned, err := parseCollection(body)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", typename, err)
	}
	if returned > 0 && returned != len(features) {
		return nil, fmt.Errorf("%s: inconsistent numberReturned=%d, features=%d", typename, returned, len(features))
	}
	if len(features) >= limit {
		return nil, fmt.Errorf("%s: hit the %d-feature limit, raise it with -count", typename, limit)
	}
	log.Printf("%s: %d features (%.1f MB GML)", typename, len(features), float64(len(body))/1e6)
	return features, nil
}

// ---- GML parsing ----

type wfsDoc struct {
	NumberReturned int         `xml:"numberReturned,attr"`
	Members        []wfsMember `xml:"member"`
}

type wfsMember struct {
	Feature wfsFeature `xml:",any"`
}

type wfsFeature struct {
	Kod    string      `xml:"JPT_KOD_JE"`
	Nazwa  string      `xml:"JPT_NAZWA_"`
	Wersja string      `xml:"WERSJA_OD"`
	Geom   wfsGeometry `xml:"msGeometry"`
}

type wfsGeometry struct {
	Polygon      *gmlPolygon `xml:"Polygon"`
	MultiSurface *gmlMulti   `xml:"MultiSurface"`
}

type gmlMulti struct {
	Members []gmlSurfaceMember `xml:"surfaceMember"`
}

type gmlSurfaceMember struct {
	Polygon *gmlPolygon `xml:"Polygon"`
}

type gmlPolygon struct {
	Exterior  *gmlRing  `xml:"exterior"`
	Interiors []gmlRing `xml:"interior"`
}

type gmlRing struct {
	LinearRing struct {
		PosList string `xml:"posList"`
	} `xml:"LinearRing"`
}

func parseCollection(body []byte) ([]wfsFeature, int, error) {
	if bytes.Contains(body, []byte("ExceptionReport")) {
		return nil, 0, fmt.Errorf("WFS exception: %s", snippet(body))
	}
	var doc wfsDoc
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, 0, fmt.Errorf("decode GML: %w", err)
	}
	features := make([]wfsFeature, 0, len(doc.Members))
	for _, m := range doc.Members {
		features = append(features, m.Feature)
	}
	return features, doc.NumberReturned, nil
}

// parsePosList decodes one gml:posList in EPSG:4326 def order
// (latitude, longitude) into GeoJSON-order points [lon, lat]. The Polish
// bounds check makes an axis-order surprise fail loudly.
func parsePosList(s string) ([]terytdata.Point, error) {
	fields := strings.Fields(s)
	if len(fields) < 6 || len(fields)%2 != 0 {
		return nil, fmt.Errorf("posList has %d values", len(fields))
	}
	out := make([]terytdata.Point, 0, len(fields)/2)
	for i := 0; i < len(fields); i += 2 {
		lat, err := strconv.ParseFloat(fields[i], 64)
		if err != nil {
			return nil, fmt.Errorf("posList latitude %q: %w", fields[i], err)
		}
		lon, err := strconv.ParseFloat(fields[i+1], 64)
		if err != nil {
			return nil, fmt.Errorf("posList longitude %q: %w", fields[i+1], err)
		}
		if lat < 48.5 || lat > 55.5 || lon < 13.5 || lon > 25.0 {
			return nil, fmt.Errorf("coordinate %.5f,%.5f lies outside Poland (axis order?)", lat, lon)
		}
		out = append(out, terytdata.Point{lon, lat})
	}
	return out, nil
}

func gmlPolygonToPolygon(g *gmlPolygon) (terytdata.Polygon, error) {
	if g == nil || g.Exterior == nil {
		return nil, nil
	}
	ext, err := parsePosList(g.Exterior.LinearRing.PosList)
	if err != nil {
		return nil, err
	}
	poly := terytdata.Polygon{ext}
	for _, in := range g.Interiors {
		ring, err := parsePosList(in.LinearRing.PosList)
		if err != nil {
			return nil, err
		}
		poly = append(poly, ring)
	}
	return poly, nil
}

func (f wfsFeature) rawPolygons() ([]terytdata.Polygon, error) {
	var polys []terytdata.Polygon
	if f.Geom.Polygon != nil {
		p, err := gmlPolygonToPolygon(f.Geom.Polygon)
		if err != nil {
			return nil, err
		}
		if len(p) > 0 {
			polys = append(polys, p)
		}
	}
	if f.Geom.MultiSurface != nil {
		for _, m := range f.Geom.MultiSurface.Members {
			p, err := gmlPolygonToPolygon(m.Polygon)
			if err != nil {
				return nil, err
			}
			if len(p) > 0 {
				polys = append(polys, p)
			}
		}
	}
	return polys, nil
}

// ---- layer building ----

func buildLayer(c *client, typename, level, bbox string, limit int, tolOverride float64) (map[string]terytdata.Unit, error) {
	features, err := c.fetch(typename, bbox, limit)
	if err != nil {
		return nil, err
	}
	tol := tolOverride
	if tol <= 0 {
		tol = defaultTolerance[level]
	}
	units := make(map[string]terytdata.Unit, len(features))
	for i, f := range features {
		code := strings.TrimSpace(f.Kod)
		if !terytdata.IsCode(code) {
			return nil, fmt.Errorf("%s feature %d: implausible TERYT code %q", typename, i, code)
		}
		if got := terytdata.LevelOfCode(code); got != level {
			return nil, fmt.Errorf("%s feature %d: code %s is %s, want %s", typename, i, code, got, level)
		}
		if _, dup := units[code]; dup {
			return nil, fmt.Errorf("%s: duplicate code %s", typename, code)
		}
		raw, err := f.rawPolygons()
		if err != nil {
			return nil, fmt.Errorf("%s feature %d (%s): %w", typename, i, code, err)
		}
		var polys terytdata.MultiPolygon
		for _, p := range raw {
			if sp := simplifyPolygon(p, tol); len(sp) > 0 {
				polys = append(polys, sp)
			}
		}
		if len(polys) == 0 {
			return nil, fmt.Errorf("%s feature %d (%s): no outline left after simplification", typename, i, code)
		}
		name := strings.TrimSpace(f.Nazwa)
		if name == "" {
			name = code
		}
		units[code] = terytdata.Unit{
			Name:     name,
			Level:    level,
			Center:   centerOf(polys),
			Area:     multiPolygonArea(polys),
			Polygons: polys,
		}
	}
	if len(units) == 0 {
		return nil, fmt.Errorf("%s: no features returned", typename)
	}
	return units, nil
}

// ---- simplification, area and label anchor ----

func simplifyPolygon(p terytdata.Polygon, tol float64) terytdata.Polygon {
	if len(p) == 0 {
		return nil
	}
	ext := simplifyRing(p[0], tol)
	if len(ext) == 0 {
		return nil
	}
	out := terytdata.Polygon{ext}
	for _, hole := range p[1:] {
		if h := simplifyRing(hole, tol); len(h) > 0 {
			out = append(out, h)
		}
	}
	return out
}

// cleanRing drops a repeated closing point and consecutive duplicates.
func cleanRing(raw []terytdata.Point) []terytdata.Point {
	pts := make([]terytdata.Point, 0, len(raw))
	for _, p := range raw {
		if len(pts) == 0 || pts[len(pts)-1] != p {
			pts = append(pts, p)
		}
	}
	for len(pts) > 1 && pts[0] == pts[len(pts)-1] {
		pts = pts[:len(pts)-1]
	}
	return pts
}

// simplifyRing applies Douglas-Peucker to a closed ring. The ring is split
// at the point farthest from its first vertex so both runs are ordinary
// open chains, then quantized to 4 decimal places (~11 m) and closed.
func simplifyRing(raw []terytdata.Point, tol float64) terytdata.Ring {
	pts := cleanRing(raw)
	if len(pts) < 3 {
		return nil
	}
	cosLat := math.Cos(meanLat(pts) * math.Pi / 180)
	far, best := 1, -1.0
	for i := 1; i < len(pts); i++ {
		dx := (pts[i][0] - pts[0][0]) * cosLat
		dy := pts[i][1] - pts[0][1]
		if d := dx*dx + dy*dy; d > best {
			best, far = d, i
		}
	}
	a := douglasPeucker(pts[:far+1], tol, cosLat)
	closed := append(append([]terytdata.Point(nil), pts[far:]...), pts[0])
	b := douglasPeucker(closed, tol, cosLat)
	open := append(a, b[1:]...)

	out := make(terytdata.Ring, 0, len(open))
	for _, p := range open {
		q := terytdata.Point{roundCoord(p[0]), roundCoord(p[1])}
		if len(out) == 0 || out[len(out)-1] != q {
			out = append(out, q)
		}
	}
	if len(out) < 2 || out[0] != out[len(out)-1] {
		out = append(out, out[0])
	}
	if len(out) < 4 {
		return nil
	}
	return out
}

func douglasPeucker(pts []terytdata.Point, tol, cosLat float64) []terytdata.Point {
	if len(pts) < 3 {
		return append([]terytdata.Point(nil), pts...)
	}
	keep := make([]bool, len(pts))
	keep[0] = true
	keep[len(pts)-1] = true
	type span struct{ i, j int }
	stack := []span{{0, len(pts) - 1}}
	for len(stack) > 0 {
		s := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if s.j <= s.i+1 {
			continue
		}
		idx := -1
		maxD := tol
		for k := s.i + 1; k < s.j; k++ {
			if d := perpDistance(pts[k], pts[s.i], pts[s.j], cosLat); d > maxD {
				maxD, idx = d, k
			}
		}
		if idx > 0 {
			keep[idx] = true
			stack = append(stack, span{s.i, idx}, span{idx, s.j})
		}
	}
	out := make([]terytdata.Point, 0, len(pts))
	for i, p := range pts {
		if keep[i] {
			out = append(out, p)
		}
	}
	return out
}

func perpDistance(p, a, b terytdata.Point, cosLat float64) float64 {
	px, py := p[0]*cosLat, p[1]
	ax, ay := a[0]*cosLat, a[1]
	bx, by := b[0]*cosLat, b[1]
	dx, dy := bx-ax, by-ay
	if dx == 0 && dy == 0 {
		return math.Hypot(px-ax, py-ay)
	}
	t := ((px-ax)*dx + (py-ay)*dy) / (dx*dx + dy*dy)
	if t < 0 {
		t = 0
	} else if t > 1 {
		t = 1
	}
	return math.Hypot(px-(ax+t*dx), py-(ay+t*dy))
}

func roundCoord(v float64) float64 {
	return math.Round(v*1e4) / 1e4
}

func meanLat(pts []terytdata.Point) float64 {
	if len(pts) == 0 {
		return 0
	}
	var sum float64
	for _, p := range pts {
		sum += p[1]
	}
	return sum / float64(len(pts))
}

// ringAreaM2 is the shoelace area in square metres with the longitude
// axis scaled by cosLat.
func ringAreaM2(r terytdata.Ring, cosLat float64) float64 {
	if len(r) < 3 {
		return 0
	}
	const mPerDeg = 111320.0
	var sum float64
	for i := 0; i < len(r); i++ {
		j := (i + 1) % len(r)
		x1, y1 := r[i][0]*cosLat*mPerDeg, r[i][1]*mPerDeg
		x2, y2 := r[j][0]*cosLat*mPerDeg, r[j][1]*mPerDeg
		sum += x1*y2 - x2*y1
	}
	return math.Abs(sum) / 2
}

func polygonAreaM2(p terytdata.Polygon) float64 {
	if len(p) == 0 {
		return 0
	}
	cosLat := math.Cos(meanLat(p[0]) * math.Pi / 180)
	area := ringAreaM2(p[0], cosLat)
	for _, hole := range p[1:] {
		area -= ringAreaM2(hole, cosLat)
	}
	if area < 0 {
		area = 0
	}
	return area
}

func multiPolygonArea(polys terytdata.MultiPolygon) float64 {
	var sum float64
	for _, p := range polys {
		sum += polygonAreaM2(p)
	}
	return sum
}

// centerOf picks the largest polygon and returns a label anchor that lies
// inside it (outside any hole): the centroid when it is already inside,
// otherwise the grid point with the largest distance to the boundary.
func centerOf(polys terytdata.MultiPolygon) terytdata.Center {
	bestIdx, bestArea := 0, -1.0
	for i, p := range polys {
		if a := polygonAreaM2(p); a > bestArea {
			bestArea, bestIdx = a, i
		}
	}
	poly := polys[bestIdx]
	ext := poly[0]
	cosLat := math.Cos(meanLat(ext) * math.Pi / 180)

	if lon, lat, ok := ringCentroid(ext, cosLat); ok && poly.Contains(lon, lat) {
		return terytdata.Center{Lat: roundCenter(lat), Lon: roundCenter(lon)}
	}

	minLon, minLat := math.Inf(1), math.Inf(1)
	maxLon, maxLat := math.Inf(-1), math.Inf(-1)
	for _, p := range ext {
		minLon = math.Min(minLon, p[0])
		maxLon = math.Max(maxLon, p[0])
		minLat = math.Min(minLat, p[1])
		maxLat = math.Max(maxLat, p[1])
	}
	const grid = 24
	bestDist := -1.0
	var bestLon, bestLat float64
	for i := 0; i < grid; i++ {
		lon := minLon + (float64(i)+0.5)*(maxLon-minLon)/grid
		for j := 0; j < grid; j++ {
			lat := minLat + (float64(j)+0.5)*(maxLat-minLat)/grid
			if !poly.Contains(lon, lat) {
				continue
			}
			if d := distanceToBoundary(lon, lat, poly, cosLat); d > bestDist {
				bestDist, bestLon, bestLat = d, lon, lat
			}
		}
	}
	if bestDist >= 0 {
		return terytdata.Center{Lat: roundCenter(bestLat), Lon: roundCenter(bestLon)}
	}
	// Degenerate outline: fall back to the first vertex (inside by construction).
	return terytdata.Center{Lat: ext[0][1], Lon: ext[0][0]}
}

func roundCenter(v float64) float64 {
	return math.Round(v*1e5) / 1e5
}

func ringCentroid(r terytdata.Ring, cosLat float64) (lon, lat float64, ok bool) {
	var a, cx, cy float64
	for i := 0; i < len(r); i++ {
		j := (i + 1) % len(r)
		x1, y1 := r[i][0]*cosLat, r[i][1]
		x2, y2 := r[j][0]*cosLat, r[j][1]
		cross := x1*y2 - x2*y1
		a += cross
		cx += (x1 + x2) * cross
		cy += (y1 + y2) * cross
	}
	if math.Abs(a) < 1e-12 {
		return 0, 0, false
	}
	return (cx / (3 * a)) / cosLat, cy / (3 * a), true
}

// distanceToBoundary is the smallest distance (in metres) from the point
// to any ring segment of the polygon.
func distanceToBoundary(lon, lat float64, poly terytdata.Polygon, cosLat float64) float64 {
	const mPerDeg = 111320.0
	px, py := lon*cosLat*mPerDeg, lat*mPerDeg
	best := math.Inf(1)
	for _, ring := range poly {
		for i := 0; i < len(ring); i++ {
			j := (i + 1) % len(ring)
			ax, ay := ring[i][0]*cosLat*mPerDeg, ring[i][1]*mPerDeg
			bx, by := ring[j][0]*cosLat*mPerDeg, ring[j][1]*mPerDeg
			dx, dy := bx-ax, by-ay
			var t float64
			if dx != 0 || dy != 0 {
				t = ((px-ax)*dx + (py-ay)*dy) / (dx*dx + dy*dy)
				if t < 0 {
					t = 0
				} else if t > 1 {
					t = 1
				}
			}
			if d := math.Hypot(px-(ax+t*dx), py-(ay+t*dy)); d < best {
				best = d
			}
		}
	}
	return best
}

// ---- output ----

func writeCatalog(dir, file, layer string, units map[string]terytdata.Unit) error {
	cat := terytdata.Catalog{
		Schema:      terytdata.Schema,
		Source:      sourceLabel,
		Attribution: attribution,
		Layer:       layer,
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Units:       units,
	}
	raw, err := json.Marshal(cat)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return err
	}
	if _, err := zw.Write(raw); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	path := filepath.Join(dir, file)
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		return err
	}
	log.Printf("wrote %s: %d units, %d bytes json, %d bytes gzip", path, len(units), len(raw), buf.Len())
	return nil
}
