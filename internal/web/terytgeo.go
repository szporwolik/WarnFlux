package web

import (
	"compress/gzip"
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"github.com/szporwolik/WarnFlux/internal/geo"
	"github.com/szporwolik/WarnFlux/internal/geo/boundaries"
	"github.com/szporwolik/WarnFlux/internal/geo/terytdata"
)

// terytCodes maps one hazard's area tokens onto the boundary codes the
// embedded TERYT catalogue carries. The raw `teryt:<code>` tokens (IMGW
// meteo warnings) are authoritative; the resolved <type>:<slug> tokens
// from the geo table cover sources that only publish names. Unknown
// tokens are skipped; the result is sorted and deduplicated.
func terytCodes(areas []string) []string {
	var codes []string
	seen := make(map[string]struct{})
	for _, raw := range areas {
		kind, val, ok := strings.Cut(strings.TrimSpace(raw), ":")
		if !ok {
			continue
		}
		kind = strings.ToLower(strings.TrimSpace(kind))
		val = strings.TrimSpace(val)
		if val == "" {
			continue
		}
		candidate := ""
		switch kind {
		case "teryt":
			candidate = val
		case "gmina", "miasto", "powiat", "wojewodztwo":
			if a, ok := geo.Lookup(val); ok {
				candidate = a.Code
			}
		}
		if candidate == "" {
			continue
		}
		code, ok := boundaries.Resolve(candidate)
		if !ok {
			continue
		}
		if _, dup := seen[code]; dup {
			continue
		}
		seen[code] = struct{}{}
		codes = append(codes, code)
	}
	sort.Strings(codes)
	return codes
}

// terytGeoView is the payload of GET /api/geo/teryt: the boundary units
// the map asked for (the codes come from /api/events' teryt field).
type terytGeoView struct {
	Schema      int                       `json:"schema"`
	Source      string                    `json:"source,omitempty"`
	Attribution string                    `json:"attribution,omitempty"`
	GeneratedAt string                    `json:"generated_at,omitempty"`
	Units       map[string]terytdata.Unit `json:"units"`
}

// terytGeoMaxCodes bounds one boundary lookup so a crafted URL cannot
// make the station marshal the whole country repeatedly.
const terytGeoMaxCodes = 400

// handleTerytGeo serves the outlines of the requested TERYT units (the
// public map's warning-areas layer). The data is embedded in the binary,
// so the answer is local and works in offline mode; responses are gzipped
// when the client accepts it.
func (s *Server) handleTerytGeo(w http.ResponseWriter, r *http.Request) {
	units := make(map[string]terytdata.Unit)
	asked := 0
	for _, part := range strings.Split(r.URL.Query().Get("codes"), ",") {
		if asked >= terytGeoMaxCodes {
			break
		}
		code := strings.TrimSpace(part)
		if !terytdata.IsCode(code) {
			continue
		}
		asked++
		if u, ok := boundaries.Lookup(code); ok {
			units[code] = u
		}
	}
	meta := boundaries.Meta()
	body, err := json.Marshal(terytGeoView{
		Schema:      terytdata.Schema,
		Source:      meta.Source,
		Attribution: meta.Attribution,
		GeneratedAt: meta.GeneratedAt,
		Units:       units,
	})
	if err != nil {
		s.logger.Warn("web: teryt geo marshal failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "public, max-age=300")
	h.Add("Vary", "Accept-Encoding")
	if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		h.Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		if _, err := gz.Write(body); err != nil {
			s.logger.Warn("web: teryt geo write failed", "error", err)
			return
		}
		if err := gz.Close(); err != nil {
			s.logger.Warn("web: teryt geo write failed", "error", err)
		}
		return
	}
	if _, err := w.Write(body); err != nil {
		s.logger.Warn("web: teryt geo write failed", "error", err)
	}
}
