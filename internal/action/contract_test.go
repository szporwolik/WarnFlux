package action

import "testing"

// TestPublicURL pins the absolute links outbound messages carry: the domain
// may arrive with a scheme, and the base path sits between the domain and the
// route so a link opens the instance where it is really served.
func TestPublicURL(t *testing.T) {
	cases := []struct {
		name string
		app  AppInfo
		path string
		want string
	}{
		{"host only", AppInfo{Domain: "sosna.sp9moa.pl"}, "/message/k", "https://sosna.sp9moa.pl/message/k"},
		{"scheme kept", AppInfo{Domain: "http://sosna.sp9moa.pl/"}, "/message/k", "http://sosna.sp9moa.pl/message/k"},
		{"base path", AppInfo{Domain: "lab.sp9moa.pl", BasePath: "/sosna"}, "/message/k", "https://lab.sp9moa.pl/sosna/message/k"},
		{"base path without slash", AppInfo{Domain: "lab.sp9moa.pl", BasePath: "sosna/"}, "/reset?token=t", "https://lab.sp9moa.pl/sosna/reset?token=t"},
		{"no domain", AppInfo{BasePath: "/sosna"}, "/message/k", ""},
		{"domain with path only", AppInfo{Domain: "https://"}, "/message/k", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PublicURL(tc.app, tc.path); got != tc.want {
				t.Errorf("PublicURL(%+v, %q) = %q, want %q", tc.app, tc.path, got, tc.want)
			}
		})
	}
}
