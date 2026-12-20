package web

import (
	"bytes"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// web.base_path serves the whole UI under a URL prefix (e.g.
// https://lab.example.org/sosna) so one host can carry several services
// behind a reverse proxy. The application itself keeps generating
// root-relative URLs ("/login", "/static/app.js"); this middleware strips
// the prefix off incoming requests and re-prefixes every URL it emits:
// HTML attributes, string literals in scripts, redirect Location headers
// and cookie paths. The proxy forwards the prefixed paths unchanged.
//
// The probes (/healthz, /readyz, /metrics) stay reachable both with and
// without the prefix, so container health checks and scrapers need no
// knowledge of it.

// probePaths are answered at the site root even when a base path is set.
var probePaths = map[string]bool{
	"/healthz": true,
	"/readyz":  true,
	"/metrics": true,
}

// basePathSegments are the first path segments of the application's own
// URLs. Only those are re-prefixed inside scripts and inline markup: a bare
// "/…" string there is often not a URL at all (the APRS symbol table name,
// a JS regex, a date separator), so an allow-list keeps the rewrite honest.
var basePathSegments = []string{
	"access", "account", "api", "aprs", "archive", "audit", "compose",
	"config", "dashboard", "emcom", "forgot", "groups", "gsm", "health",
	"healthz", "help", "lang", "login", "logout", "logs", "mass", "meshmap",
	"meshtastic", "message", "messages", "metrics", "notifications",
	"partials", "readyz", "reset", "sources", "static", "tiles", "traffic",
	"users", "website",
}

var (
	// basePathAttrURL matches a root-relative URL in an HTML attribute
	// value: href="/x", src='/y', action="/z?q=1" (also the bare "/").
	basePathAttrURL = regexp.MustCompile(`(?i)\b(?:href|src|action|poster|formaction|data-url|data-href)=(["'])(/[^"']*)`)
	// basePathScriptURL matches a quoted root-relative URL in script code.
	basePathScriptURL = regexp.MustCompile(`(["'\x60])/(` + strings.Join(basePathSegments, "|") + `)(?:[/?#)"'\x60]|$)`)
	// basePathCSSURL matches a root-relative url() reference in a
	// stylesheet: url('/static/x.woff2'), url(/static/x.png).
	basePathCSSURL = regexp.MustCompile(`url\(\s*['"]?(/[^'")\s]*)`)
	// basePathCookiePath matches the Path attribute of a Set-Cookie value.
	basePathCookiePath = regexp.MustCompile(`(?i)(;\s*path=)(/[^;]*)`)
	// basePathHeadTag finds the <head> element the base-path meta goes after.
	basePathHeadTag = regexp.MustCompile(`(?i)<head[^>]*>`)
)

// basePathRewriter re-prefixes root-relative URLs in one response body.
type basePathRewriter struct{ base string }

// prefixedAt reports whether the root-relative URL at rest already carries
// the prefix.
func (rw basePathRewriter) prefixedAt(rest string) bool {
	if !strings.HasPrefix(rest, rw.base) {
		return false
	}
	tail := rest[len(rw.base):]
	if tail == "" {
		return true
	}
	switch tail[0] {
	case '/', '?', '#', '"', '\'', '`', '&', '>':
		return true
	}
	return false
}

// rewrite re-prefixes every root-relative URL in an HTML or script body that
// is not prefixed yet. Both patterns are scanned over the same text, so the
// insert positions are deduplicated before splicing. isHTML also injects the
// <meta name="wf-base"> the scripts read for the URLs they assemble at runtime.
func (rw basePathRewriter) rewrite(s string, isHTML bool) string {
	if rw.base == "" || !strings.Contains(s, "/") {
		return s
	}
	var positions []int
	add := func(pos int) {
		if pos < 0 || pos >= len(s) || rw.prefixedAt(s[pos:]) {
			return
		}
		positions = append(positions, pos)
	}
	for _, m := range basePathAttrURL.FindAllStringSubmatchIndex(s, -1) {
		add(m[4]) // start of the URL, right after the opening quote
	}
	for _, m := range basePathScriptURL.FindAllStringSubmatchIndex(s, -1) {
		add(m[3]) // right after the opening quote, at the "/"
	}
	out := rw.splice(s, positions)
	if isHTML {
		out = rw.injectMeta(out)
	}
	return out
}

// rewriteCSS re-prefixes the root-relative url() references of a stylesheet:
// a font or an image written as url('/static/...') keeps pointing at the
// embedded asset once the UI moved under web.base_path.
func (rw basePathRewriter) rewriteCSS(s string) string {
	if rw.base == "" || !strings.Contains(s, "url(") {
		return s
	}
	var positions []int
	for _, m := range basePathCSSURL.FindAllStringSubmatchIndex(s, -1) {
		pos := m[2] // start of the quoted path, at the "/"
		if pos < 0 || pos >= len(s) || rw.prefixedAt(s[pos:]) {
			continue
		}
		positions = append(positions, pos)
	}
	return rw.splice(s, positions)
}

// splice inserts the prefix at every position (sorted, deduplicated).
func (rw basePathRewriter) splice(s string, positions []int) string {
	if len(positions) == 0 {
		return s
	}
	sort.Ints(positions)
	var b strings.Builder
	b.Grow(len(s) + len(positions)*len(rw.base))
	last := 0
	for i, pos := range positions {
		if i > 0 && pos == positions[i-1] {
			continue
		}
		b.WriteString(s[last:pos])
		b.WriteString(rw.base)
		last = pos
	}
	b.WriteString(s[last:])
	return b.String()
}

// injectMeta stamps the prefix into the page so app.js can recognise its own
// URLs where they are assembled at runtime (the /message/<key> deep link).
func (rw basePathRewriter) injectMeta(html string) string {
	if strings.Contains(html, `name="wf-base"`) {
		return html
	}
	loc := basePathHeadTag.FindStringIndex(html)
	if loc == nil {
		return html
	}
	meta := `<meta name="wf-base" content="` + rw.base + `">`
	return html[:loc[1]] + meta + html[loc[1]:]
}

// prefixLocation re-prefixes a root-relative redirect target.
func (rw basePathRewriter) prefixLocation(loc string) string {
	if !strings.HasPrefix(loc, "/") || strings.HasPrefix(loc, "//") || rw.prefixedAt(loc) {
		return loc
	}
	return rw.base + loc
}

// prefixCookiePath re-prefixes the Path attribute of one Set-Cookie value.
func (rw basePathRewriter) prefixCookiePath(v string) string {
	return basePathCookiePath.ReplaceAllStringFunc(v, func(m string) string {
		sub := basePathCookiePath.FindStringSubmatch(m)
		if len(sub) < 3 || rw.prefixedAt(sub[2]) {
			return m
		}
		return sub[1] + rw.base + sub[2]
	})
}

// basePath serves next under the given URL prefix ("" = unchanged).
func basePath(prefix string, next http.Handler) http.Handler {
	if prefix == "" {
		return next
	}
	rw := basePathRewriter{base: prefix}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case p == prefix:
			target := prefix + "/"
			if r.URL.RawQuery != "" {
				target += "?" + r.URL.RawQuery
			}
			http.Redirect(w, r, target, http.StatusFound)
		case strings.HasPrefix(p, prefix+"/"):
			r.URL.Path = strings.TrimPrefix(p, prefix)
			r.URL.RawPath = ""
			out := &basePathResponse{ResponseWriter: w, rw: rw}
			next.ServeHTTP(out, r)
			out.finish()
		case probePaths[p]:
			next.ServeHTTP(w, r)
		default:
			http.NotFound(w, r)
		}
	})
}

// basePathResponse re-prefixes the URLs a handler emits. Bodies of markup
// and scripts are collected so their length can be recomputed; anything
// else (images, fonts, tiles) streams through untouched.
type basePathResponse struct {
	http.ResponseWriter
	rw      basePathRewriter
	status  int
	rewrite bool
	html    bool
	css     bool
	buf     bytes.Buffer
	wrote   bool
}

func (w *basePathResponse) WriteHeader(status int) {
	if w.wrote {
		return
	}
	w.wrote = true
	w.status = status
	h := w.ResponseWriter.Header()
	if loc := h.Get("Location"); loc != "" {
		h.Set("Location", w.rw.prefixLocation(loc))
	}
	if cookies, ok := h["Set-Cookie"]; ok {
		for i, c := range cookies {
			cookies[i] = w.rw.prefixCookiePath(c)
		}
	}
	// A partial response carries a byte range of the original file: its
	// length and Content-Range would no longer hold after a rewrite, so it
	// (like the bodyless statuses) streams through untouched.
	if status < 200 || status == http.StatusNoContent || status == http.StatusNotModified ||
		status == http.StatusPartialContent {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	ct := strings.ToLower(h.Get("Content-Type"))
	w.html = strings.Contains(ct, "text/html")
	w.css = strings.Contains(ct, "text/css")
	w.rewrite = w.html || w.css || strings.Contains(ct, "javascript")
	if !w.rewrite {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	h.Del("Content-Length")
}

func (w *basePathResponse) Write(b []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	if w.rewrite {
		return w.buf.Write(b)
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap exposes the underlying writer to http.ResponseController.
func (w *basePathResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// finish flushes the rewritten body. Everything else was forwarded as it
// was written.
func (w *basePathResponse) finish() {
	if !w.wrote || !w.rewrite {
		return
	}
	body := w.buf.String()
	if w.css {
		body = w.rw.rewriteCSS(body)
	} else {
		body = w.rw.rewrite(body, w.html)
	}
	w.ResponseWriter.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.ResponseWriter.WriteHeader(w.status)
	if body != "" {
		_, _ = io.WriteString(w.ResponseWriter, body)
	}
}
