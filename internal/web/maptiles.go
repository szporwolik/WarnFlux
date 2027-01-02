package web

import (
	"html/template"
	"net/url"
	"strings"
)

// mapTilesView carries the optional operator-configured basemap to the
// templates: one raster tile template used in both themes together with
// the zoom range and panning bounds that go with it. An empty URL keeps
// the built-in providers (OpenFreeMap vectors / Esri raster).
type mapTilesView struct {
	// URL is the tile template ({z}/{x}/{y}) — stamped on
	// <body data-tiles-template> for the map scripts (the attribute name
	// avoids "url" so html/template does not URL-escape the {z}/{x}/{y}
	// placeholders).
	URL string
	// MinZoom / MaxZoom clamp the map zoom range (0 = unclamped).
	MinZoom int
	MaxZoom int
	// Bounds limits map panning ("south,west,north,east", WGS84 degrees;
	// empty = unlimited).
	Bounds string
	// Attribution is the credit line rendered into the page (HTML
	// allowed: links). AttributionRaw is the same source text for the
	// <body data-tiles-attrib> attribute the JS-filled map credits read.
	Attribution    template.HTML
	AttributionRaw string
}

// mapTiles builds the template view of the configured custom basemap.
// Everything is empty unless web.tiles_url is set: the templates then
// render the built-in basemap credit and no data attributes.
func (s *Server) mapTiles() mapTilesView {
	if strings.TrimSpace(s.cfg.TilesURL) == "" {
		return mapTilesView{}
	}
	mv := mapTilesView{
		URL:     s.cfg.TilesURL,
		MinZoom: s.cfg.TilesMinZoom,
		MaxZoom: s.cfg.TilesMaxZoom,
		Bounds:  s.cfg.TilesBounds,
	}
	attrib := strings.TrimSpace(s.cfg.TilesAttribution)
	if attrib == "" {
		if u, err := url.Parse(mv.URL); err == nil && u.Host != "" {
			attrib = u.Host
		}
	}
	mv.AttributionRaw = attrib
	// Operator-authored config text, the same trust level as the About
	// page: rendered verbatim so credit links stay clickable.
	mv.Attribution = template.HTML(attrib)
	return mv
}
