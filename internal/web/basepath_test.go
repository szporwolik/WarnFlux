package web_test

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/szporwolik/WarnFlux/internal/web"
)

// TestBasePath serves the whole UI under a URL prefix: the prefixed paths
// answer, the bare ones are not reachable, and every URL the pages emit —
// links, scripts, redirects and cookies — carries the prefix.
func TestBasePath(t *testing.T) {
	cfg := defaultTestWebConfig()
	cfg.BasePath = "/sosna"
	env := newTestEnvWeb(t, cfg, nil, nil, nil, nil, nil, nil)

	// The bare prefix redirects to the canonical trailing-slash form.
	resp, _ := env.get("/sosna")
	if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/sosna/" {
		t.Fatalf("GET /sosna = %d %q, want 302 to /sosna/", resp.StatusCode, resp.Header.Get("Location"))
	}
	// Unprefixed UI paths do not exist any more.
	if resp, _ := env.get("/login"); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /login = %d, want 404 outside the base path", resp.StatusCode)
	}
	// Probes stay reachable at the site root for health checks and scrapers.
	if resp, _ := env.get("/healthz"); resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", resp.StatusCode)
	}

	resp, html := env.get("/sosna/login")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /sosna/login = %d", resp.StatusCode)
	}
	if strings.Contains(html, `href="/static/`) || strings.Contains(html, `action="/login`) {
		t.Errorf("login page kept a root-relative URL: %s", html)
	}
	if !strings.Contains(html, `href="/sosna/static/style.css`) {
		t.Errorf("login page misses the prefixed stylesheet: %s", html)
	}
	if !strings.Contains(html, `<meta name="wf-base" content="/sosna">`) {
		t.Errorf("login page misses the wf-base meta: %s", html)
	}

	// Logging in under the prefix: the form action, the redirect target and
	// the cookies all live under the prefix.
	csrf := extractCSRF(t, html)
	form := url.Values{"csrf": {csrf}, "username": {testUsername}, "password": {testPassword}}
	post, err := http.NewRequest(http.MethodPost, env.srv.URL+"/sosna/login", strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	post.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp2, err := env.client.Do(post)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /sosna/login = %d, want 303", resp2.StatusCode)
	}
	if loc := resp2.Header.Get("Location"); loc != "/sosna/dashboard" {
		t.Errorf("login redirect = %q, want /sosna/dashboard", loc)
	}
	for _, c := range resp2.Header.Values("Set-Cookie") {
		if !strings.Contains(c, "Path=/sosna") {
			t.Errorf("cookie outside the base path: %s", c)
		}
	}

	// An authenticated page renders with prefixed navigation.
	resp3, dash := env.get("/sosna/dashboard")
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("GET /sosna/dashboard = %d", resp3.StatusCode)
	}
	if !strings.Contains(dash, `href="/sosna/config"`) {
		t.Errorf("dashboard navigation is not prefixed: %s", dash)
	}

	// The embedded script is rewritten too: literal paths get the prefix and
	// non-URL literals stay untouched.
	jsResp, js := env.get("/sosna/static/app.js")
	if jsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /sosna/static/app.js = %d", jsResp.StatusCode)
	}
	if !strings.Contains(js, `"/sosna/api/tiles/maxzoom"`) {
		t.Errorf("app.js URLs are not prefixed")
	}
	if strings.Contains(js, `"/sosna/g"`) || strings.Contains(js, `"/sosna/" + anchor`) {
		t.Errorf("app.js got a non-URL literal rewritten")
	}

	// The weather icon font lives next to its stylesheet: a root-relative
	// url() there used to 404 under a base path and every icon rendered as
	// an empty box.
	_, iconsCSS := env.get("/sosna/static/weather-icons.css")
	if strings.Contains(iconsCSS, "url('/static/") || strings.Contains(iconsCSS, `url("/static/`) {
		t.Errorf("weather-icons.css still points at the site root")
	}
	if !strings.Contains(iconsCSS, "weather-icons/weathericons-regular-webfont.woff2") {
		t.Errorf("weather-icons.css lost its font reference")
	}

	// Responses whose body is not markup or script stream through with
	// their status and content intact (the API answers JSON).
	apiResp, apiBody := env.get("/sosna/api/tiles/maxzoom")
	if apiResp.StatusCode != http.StatusOK || !strings.HasPrefix(apiBody, `{"maxzoom":`) {
		t.Errorf("GET /sosna/api/tiles/maxzoom = %d %q", apiResp.StatusCode, apiBody)
	}
}

// TestBasePathRewrite pins the rewriting rules on the raw text: URLs are
// prefixed once, root links and cookie paths follow, and non-URL strings
// that merely contain a slash stay as they are.
func TestBasePathRewrite(t *testing.T) {
	in := `<a href="/">home</a><a href="/help">help</a><img src="/static/icons.svg">` +
		`<a href='https://example.org/'>ext</a>` +
		`<script>fetch("/partials/home");var s="/";x.replace(/a/g,"b");var m="/message/"+k;</script>` +
		`<a href="/sosna/already">again</a>`
	got := web.RewriteBaseURLsForTest("/sosna", in)
	for _, want := range []string{
		`href="/sosna/"`, `href="/sosna/help"`, `src="/sosna/static/icons.svg"`,
		`href='https://example.org/'`, `fetch("/sosna/partials/home")`,
		`var s="/"`, `x.replace(/a/g,"b")`, `var m="/sosna/message/"`, `href="/sosna/already"`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("rewrite lost %s in: %s", want, got)
		}
	}
	if strings.Contains(got, "/sosna/sosna") {
		t.Errorf("rewrite prefixed twice: %s", got)
	}
	if loc := web.PrefixLocationForTest("/sosna", "/login"); loc != "/sosna/login" {
		t.Errorf("Location %q was not prefixed", loc)
	}
	// An absolute Location (an external redirect) stays untouched.
	if loc := web.PrefixLocationForTest("/sosna", "https://example.org/x"); loc != "https://example.org/x" {
		t.Errorf("absolute Location was rewritten to %q", loc)
	}
	// Stylesheets: a root-relative url() is prefixed, a relative one stays
	// (the fonts next to the stylesheet keep resolving).
	css := `@font-face{src:url('/static/f.woff2') format('woff2')}` +
		`@font-face{src:url("fonts/inter.woff2")}` +
		`.x{background:url(/static/icons/a.png)}`
	cssOut := web.RewriteBaseCSSForTest("/sosna", css)
	for _, want := range []string{
		`url('/sosna/static/f.woff2')`, `url("fonts/inter.woff2")`, `url(/sosna/static/icons/a.png)`,
	} {
		if !strings.Contains(cssOut, want) {
			t.Errorf("CSS rewrite lost %s in: %s", want, cssOut)
		}
	}
	if strings.Contains(cssOut, "/sosna/sosna") {
		t.Errorf("CSS rewrite prefixed twice: %s", cssOut)
	}
}
