package web

import "net/http"

// Handler returns the root HTTP handler. Test seam used by httptest
// servers; mirrors the production wrapping (base path + security headers).
func (s *Server) Handler() http.Handler { return s.httpSrv.Handler }

// RewriteBaseURLsForTest exposes the body rewriter to the black-box tests.
func RewriteBaseURLsForTest(base, body string) string {
	return basePathRewriter{base: base}.rewrite(body, true)
}

// PrefixLocationForTest exposes the redirect rewrite to the black-box tests.
func PrefixLocationForTest(base, loc string) string {
	return basePathRewriter{base: base}.prefixLocation(loc)
}

// RewriteBaseCSSForTest exposes the stylesheet rewriter to the black-box tests.
func RewriteBaseCSSForTest(base, body string) string {
	return basePathRewriter{base: base}.rewriteCSS(body)
}
