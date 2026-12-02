package probe

import (
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestConnectivityReportsIndependentStages(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ok" {
			w.WriteHeader(204)
			return
		}
		w.WriteHeader(503)
	}))
	defer s.Close()
	u, _ := url.Parse(s.URL)
	_, port, _ := net.SplitHostPort(u.Host)
	for _, tc := range []struct {
		target, dns, tcp, http string
		code                   int
	}{
		{"http://localhost:" + port + "/ok#fragment", "Succeeded", "Succeeded", "Succeeded", 204},
		{s.URL + "/fail", "Skipped", "Succeeded", "Failed", 503},
		{"https://name:secret@localhost/", "Skipped", "Skipped", "Skipped", 0},
	} {
		out := Connectivity(t.Context(), tc.target)
		if out.DNS != tc.dns || out.TCP != tc.tcp || out.HTTP != tc.http || out.HTTPStatus != tc.code {
			t.Fatal(out)
		}
	}
	s.Close()
	out := Connectivity(t.Context(), s.URL)
	if out.TCP != "Failed" || out.HTTP != "Skipped" {
		t.Fatal(out)
	}
}
