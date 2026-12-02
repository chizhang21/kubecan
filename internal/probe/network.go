package probe

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
)

// Connectivity checks one HTTP origin using the Pod's DNS and routing.
// Reuse the TCP connection for HTTP so every successful stage describes the same peer.
func Connectivity(ctx context.Context, target string) (r api.NetworkResult) {
	r = api.NetworkResult{DNS: "Skipped", TCP: "Skipped", HTTP: "Skipped"}
	u, err := url.Parse(target)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		r.Message = "expected an HTTP or HTTPS URL with a hostname and no credentials"
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	host, port := u.Hostname(), u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	var ips []net.IPAddr
	serverName := host
	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		ips = []net.IPAddr{{IP: net.IP(ip.AsSlice()), Zone: ip.Zone()}}
		serverName = ip.WithZone("").String()
	} else {
		ips, err = net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil || len(ips) == 0 {
			r.DNS = "Failed"
			r.Message = fmt.Sprintf("DNS lookup for %s: %v", host, err)
			return
		}
		r.DNS = "Succeeded"
	}
	dialer := net.Dialer{Timeout: 4 * time.Second}
	var conn net.Conn
	for _, ip := range ips {
		conn, err = dialer.DialContext(ctx, "tcp", net.JoinHostPort(ip.String(), port))
		if err == nil {
			break
		}
	}
	if err != nil {
		r.TCP = "Failed"
		r.Message = fmt.Sprintf("TCP connection to %s:%s: %v", host, port, err)
		return
	}
	r.TCP = "Succeeded"
	defer conn.Close()
	used := false
	tr := &http.Transport{TLSClientConfig: &tls.Config{ServerName: serverName}, ForceAttemptHTTP2: true, DisableKeepAlives: true,
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			if used {
				return nil, errors.New("probe connection already consumed")
			}
			used = true
			return conn, nil
		}}
	defer tr.CloseIdleConnections()
	client := http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		r.HTTP = "Failed"
		r.Message = "invalid HTTP request"
		return
	}
	resp, err := client.Do(request)
	if err != nil {
		r.HTTP = "Failed"
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		r.Message = "HTTP request: " + err.Error()
		return
	}
	defer resp.Body.Close()
	r.HTTPStatus = resp.StatusCode
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		r.HTTP = "Failed"
		r.Message = fmt.Sprintf("HTTP returned %d", resp.StatusCode)
		return
	}
	r.HTTP = "Succeeded"
	return
}

// IsolationServer serves a per-check marker to distinguish the controlled backend from another HTTP service.
func IsolationServer(ctx context.Context, marker string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/marker", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, marker) })
	server := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = server.Close()
		case <-done:
		}
	}()
	defer close(done)
	err := server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

const IsolationReady = "/tmp/kubecan-baseline-ready"
const IsolationPhaseFile = "/etc/kubecan/policy"

// Read a unique marker over a fresh connection. Only a TCP connection denied or
// timed out provides evidence of ingress filtering; an HTTP error is inconclusive.
func isolationReach(ctx context.Context, endpoint, marker string) (string, error) {
	conn, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "tcp", endpoint)
	if err != nil {
		var netErr net.Error
		if ctx.Err() == nil && ((errors.As(err, &netErr) && netErr.Timeout()) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EHOSTUNREACH)) {
			return "Blocked", err
		}
		return "Unknown", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+endpoint+"/marker", nil)
	if err != nil {
		return "Unknown", err
	}
	if err := req.Write(conn); err != nil {
		return "Unknown", err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return "Unknown", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(len(marker)+1)))
	if err != nil {
		return "Unknown", err
	}
	if resp.StatusCode != 200 || string(body) != marker {
		return "Unknown", errors.New("unexpected isolation server response")
	}
	return "Reachable", nil
}

func IsolationClient(ctx context.Context, role, endpoint, marker string) api.IsolationResult {
	return isolationClient(ctx, role, endpoint, marker, IsolationReady, IsolationPhaseFile)
}

func isolationClient(ctx context.Context, role, endpoint, marker, readyFile, phaseFile string) (r api.IsolationResult) {
	// Baseline readiness belongs to this client Pod for the full check.
	before := time.Now().Add(45 * time.Second)
	var lastControl time.Time
	for {
		state, err := isolationReach(ctx, endpoint, marker)
		if state == "Reachable" {
			lastControl = time.Now()
			break
		}
		if time.Now().After(before) || ctx.Err() != nil {
			r.State = "BaselineUnreachable"
			r.Message = fmt.Sprint(err)
			return
		}
		if !sleepProbe(ctx, time.Second) {
			r.State = "BaselineUnreachable"
			return
		}
	}
	if err := os.WriteFile(readyFile, []byte(marker), 0600); err != nil {
		r.State = "Unknown"
		r.Message = err.Error()
		return
	}
	// Keep the permitted control live throughout the restricted client's samples.
	// The controller releases this client only after the restricted client exits.
	var controlErr error
	for ctx.Err() == nil {
		if role == "allowed" {
			state, err := isolationReach(ctx, endpoint, marker)
			now := time.Now()
			if controlErr == nil {
				switch {
				case state != "Reachable":
					controlErr = fmt.Errorf("permitted control interrupted: %v", err)
				case now.Sub(lastControl) > 2*time.Second:
					controlErr = errors.New("gap in permitted control samples exceeded two seconds")
				}
			}
			lastControl = now
		}
		token, err := os.ReadFile(phaseFile)
		if err == nil && len(token) > 0 {
			r.PolicyUID = strings.TrimSpace(string(token))
			break
		}
		if !sleepProbe(ctx, 300*time.Millisecond) {
			break
		}
	}
	if r.PolicyUID == "" {
		r.State = "Unknown"
		return
	}
	if controlErr != nil {
		r.State = "ControlInterrupted"
		r.Message = controlErr.Error()
		return
	}
	if role == "allowed" {
		state, err := isolationReach(ctx, endpoint, marker)
		r.State = "ControlInterrupted"
		switch {
		case state != "Reachable":
			r.Message = fmt.Sprintf("final permitted control read: %v", err)
		case time.Since(lastControl) > 2*time.Second:
			r.Message = "gap in permitted control samples exceeded two seconds"
		default:
			r.State, r.ContinuousControl = "Reachable", true
		}
		return
	}
	until := time.Now().Add(30 * time.Second)
	blocked := 0
	for {
		state, err := isolationReach(ctx, endpoint, marker)
		r.State = state
		if err != nil {
			r.Message = err.Error()
		} else {
			r.Message = ""
		}
		if state == "Blocked" {
			blocked++
		} else {
			blocked = 0
		}
		if blocked >= 3 {
			return
		}
		if time.Now().After(until) || !sleepProbe(ctx, 2*time.Second) {
			if state == "Blocked" && blocked < 3 {
				r.State = "Unknown"
			}
			return
		}
	}
}

func sleepProbe(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
