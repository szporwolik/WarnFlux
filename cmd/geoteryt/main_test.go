package main

import (
	"math"
	"testing"

	"github.com/szporwolik/WarnFlux/internal/geo/terytdata"
)

// sampleGML is a trimmed WFS response carrying one single-Polygon feature
// and one MultiSurface with a hole, in the PRG shape (EPSG:4326 def order:
// latitude longitude).
const sampleGML = `<?xml version="1.0" encoding="UTF-8"?>
<wfs:FeatureCollection xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:wfs="http://www.opengis.net/wfs/2.0" xmlns:ms="http://mapserver.gis.umn.edu/mapserver" numberReturned="2" numberMatched="unknown">
  <wfs:member>
    <ms:A02_Granice_powiatow>
      <ms:JPT_KOD_JE>1209</ms:JPT_KOD_JE>
      <ms:JPT_NAZWA_>powiat myślenicki</ms:JPT_NAZWA_>
      <ms:WERSJA_OD>2026-06-16T09:55:54</ms:WERSJA_OD>
      <ms:msGeometry>
        <gml:Polygon gml:id=".1" srsName="urn:ogc:def:crs:EPSG::4326">
          <gml:exterior>
            <gml:LinearRing>
              <gml:posList srsDimension="2">49.700000 20.000000 49.700000 20.100000 49.800000 20.100000 49.800000 20.000000 49.700000 20.000000</gml:posList>
            </gml:LinearRing>
          </gml:exterior>
        </gml:Polygon>
      </ms:msGeometry>
    </ms:A02_Granice_powiatow>
  </wfs:member>
  <wfs:member>
    <ms:A02_Granice_powiatow>
      <ms:JPT_KOD_JE>1261</ms:JPT_KOD_JE>
      <ms:JPT_NAZWA_>powiat Kraków</ms:JPT_NAZWA_>
      <ms:WERSJA_OD>2026-06-16T09:55:54</ms:WERSJA_OD>
      <ms:msGeometry>
        <gml:MultiSurface gml:id=".1" srsName="urn:ogc:def:crs:EPSG::4326">
          <gml:surfaceMember>
            <gml:Polygon gml:id=".2">
              <gml:exterior>
                <gml:LinearRing>
                  <gml:posList srsDimension="2">50.000000 19.900000 50.000000 20.000000 50.050000 20.000000 50.050000 19.900000 50.000000 19.900000</gml:posList>
                </gml:LinearRing>
              </gml:exterior>
              <gml:interior>
                <gml:LinearRing>
                  <gml:posList srsDimension="2">50.010000 19.920000 50.010000 19.930000 50.020000 19.930000 50.020000 19.920000 50.010000 19.920000</gml:posList>
                </gml:LinearRing>
              </gml:interior>
            </gml:Polygon>
          </gml:surfaceMember>
        </gml:MultiSurface>
      </ms:msGeometry>
    </ms:A02_Granice_powiatow>
  </wfs:member>
</wfs:FeatureCollection>`

func TestParseCollection(t *testing.T) {
	features, returned, err := parseCollection([]byte(sampleGML))
	if err != nil {
		t.Fatalf("parseCollection: %v", err)
	}
	if returned != 2 || len(features) != 2 {
		t.Fatalf("returned=%d features=%d, want 2/2", returned, len(features))
	}
	if features[0].Kod != "1209" || features[0].Nazwa != "powiat myślenicki" {
		t.Errorf("feature 0 = %q %q", features[0].Kod, features[0].Nazwa)
	}
	raw, err := features[0].rawPolygons()
	if err != nil {
		t.Fatalf("feature 0 polygons: %v", err)
	}
	if len(raw) != 1 || len(raw[0]) != 1 {
		t.Fatalf("feature 0 polygons = %d x %d rings, want 1x1", len(raw), len(raw[0]))
	}
	// posList is latitude longitude; the stored point is GeoJSON [lon, lat].
	if got := raw[0][0][0]; got[0] != 20.0 || got[1] != 49.7 {
		t.Errorf("first point = %v, want [20 49.7]", got)
	}

	raw, err = features[1].rawPolygons()
	if err != nil {
		t.Fatalf("feature 1 polygons: %v", err)
	}
	if len(raw) != 1 || len(raw[0]) != 2 {
		t.Fatalf("feature 1 rings = %v, want exterior + hole", raw)
	}
}

func TestParsePosListRejectsFlippedAxisOrder(t *testing.T) {
	// Longitude first (20.0 49.7) would put latitude at 20 — outside Poland.
	if _, err := parsePosList("20.000000 49.700000 20.100000 49.700000 20.100000 49.800000 20.000000 49.700000"); err == nil {
		t.Fatal("parsePosList accepted an axis-swapped posList")
	}
}

func TestSimplifyRing(t *testing.T) {
	// A square with collinear points along the bottom edge: all interior
	// collinear points must collapse.
	raw := []terytdata.Point{
		{20.0, 49.0}, {20.0005, 49.0}, {20.001, 49.0}, {20.0015, 49.0},
		{20.002, 49.0}, {20.002, 49.001}, {20.002, 49.002},
		{20.0, 49.002}, {20.0, 49.001}, {20.0, 49.0},
	}
	ring := simplifyRing(raw, 0.0001)
	if len(ring) < 4 {
		t.Fatalf("ring = %v", ring)
	}
	if ring[0] != ring[len(ring)-1] {
		t.Errorf("ring not closed: first %v last %v", ring[0], ring[len(ring)-1])
	}
	if len(ring) > 6 {
		t.Errorf("ring has %d points, collinear points were not simplified: %v", len(ring), ring)
	}
}

func TestCenterOfLandsInsideConcavePolygon(t *testing.T) {
	// A U-shaped outline: the centroid falls in the notch outside the
	// shape, so the anchor search must pick a point inside a leg.
	poly := terytdata.Polygon{terytdata.Ring{
		{0.0, 0.0}, {3.0, 0.0}, {3.0, 3.0}, {2.0, 3.0},
		{2.0, 1.0}, {1.0, 1.0}, {1.0, 3.0}, {0.0, 3.0}, {0.0, 0.0},
	}}
	// Shift into Polish coordinates so the projection is realistic.
	for i := range poly[0] {
		poly[0][i] = terytdata.Point{20.0 + poly[0][i][0]*0.01, 50.0 + poly[0][i][1]*0.01}
	}
	c := centerOf(terytdata.MultiPolygon{poly})
	if !poly.Contains(c.Lon, c.Lat) {
		t.Errorf("center %.5f,%.5f lies outside the outline", c.Lat, c.Lon)
	}
}

func TestPolygonAreaAndCenter(t *testing.T) {
	// ~0.01° x 0.01° at 50°N is roughly 1.1 km x 0.71 km ≈ 0.78 km².
	ring := terytdata.Ring{
		{19.0, 50.0}, {19.01, 50.0}, {19.01, 50.01}, {19.0, 50.01}, {19.0, 50.0},
	}
	area := polygonAreaM2(terytdata.Polygon{ring})
	want := 0.01 * 111320 * 0.01 * 111320 * math.Cos(50.0*math.Pi/180)
	if math.Abs(area-want)/want > 0.02 {
		t.Errorf("area = %.0f m², want ~%.0f m²", area, want)
	}
	c := centerOf(terytdata.MultiPolygon{{ring}})
	if math.Abs(c.Lat-50.005) > 0.002 || math.Abs(c.Lon-19.005) > 0.002 {
		t.Errorf("center = %+v, want ~50.005/19.005", c)
	}
}
