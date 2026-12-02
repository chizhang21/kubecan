package probe

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
)

func TestIsolationControlDetectsOutageBeforeRelease(t *testing.T) {
	var calls atomic.Int32
	outage := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 3 {
			w.WriteHeader(503)
			close(outage)
			return
		}
		_, _ = w.Write([]byte("marker"))
	}))
	defer s.Close()
	dir := t.TempDir()
	phase := filepath.Join(dir, "policy")
	result := make(chan api.IsolationResult, 1)
	go func() {
		result <- isolationClient(t.Context(), "allowed", strings.TrimPrefix(s.URL, "http://"), "marker", filepath.Join(dir, "ready"), phase)
	}()
	select {
	case <-outage:
	case <-time.After(10 * time.Second):
		t.Fatal("control did not sample")
	}
	if err := os.WriteFile(phase, []byte("policy-uid"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-result:
		if r.State != "ControlInterrupted" || r.PolicyUID != "policy-uid" {
			t.Fatal(r)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no receipt")
	}
}

func TestIsolationFinalControlFailureIsInconclusive(t *testing.T) {
	dir := t.TempDir()
	phase := filepath.Join(dir, "policy")
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 2:
			if err := os.WriteFile(phase, []byte("policy"), 0600); err != nil {
				t.Error(err)
			}
		case 3:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("marker"))
	}))
	defer s.Close()
	got := isolationClient(t.Context(), "allowed", strings.TrimPrefix(s.URL, "http://"), "marker", filepath.Join(dir, "ready"), phase)
	if got.ContinuousControl || got.State != "ControlInterrupted" || calls.Load() != 3 {
		t.Fatal(got, calls.Load())
	}
}
