package probe

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The production probe invokes its own executable to test POSIX locks across processes.
func TestMain(m *testing.M) {
	if len(os.Args) == 3 && os.Args[1] == "probe-lock" {
		err := LockAttempt(os.Args[2])
		if errors.Is(err, ErrLockHeld) {
			os.Exit(3)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestMarkerSurvivesWriterRetryAndDetectsMismatch(t *testing.T) {
	if os.Geteuid() == 0 {
		// Run the public entry point as the probe image's non-root user.
		cmd := exec.Command("/proc/self/exe", "-test.run=^"+t.Name()+"$")
		cmd.Dir = "/"
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65532, Gid: 65532}}
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("non-root probe test: %v\n%s", err, output)
		}
		return
	}
	dir := t.TempDir()
	const marker = "check-id"
	path := filepath.Join(dir, "kubecan-"+marker)
	if err := Run(dir, "read", marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read on empty workspace returned %v, want missing file", err)
	}
	for range 2 {
		if err := Run(dir, "write", marker); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != marker {
		t.Fatalf("marker on disk = %q, err = %v", got, err)
	}
	if err := Run(dir, "read", marker); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("different value"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Run(dir, "read", marker); err == nil {
		t.Fatal("accepted wrong contents")
	}
}

func TestRenamePublishesEachReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "target")
	if err := verifyRenames(path, os.Rename); err != nil {
		t.Fatal(err)
	}
	calls := 0
	dir := t.TempDir()
	err := run(dir, "file-semantics", "regression", func(src, dst string) error {
		calls++
		if calls == 2 {
			return nil
		}
		return os.Rename(src, dst)
	})
	if err == nil || !strings.Contains(err.Error(), "did not publish replacement") || calls != 2 {
		t.Fatalf("no-op rename accepted or wrong failure: calls=%d err=%v", calls, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "kubecan-regression")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed file-semantics wrote a success marker", err)
	}
}

func TestSharedExchangeBindsBothParticipants(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type receipt struct {
		uid string
		err error
	}
	done := make(chan receipt, 1)
	go func() {
		uid, err := exchange(ctx, dir, "host", "check", "host-a")
		done <- receipt{uid, err}
	}()
	uid, err := exchange(ctx, dir, "peer", "check", "peer-b")
	if err != nil || uid != "host-a" {
		t.Fatal(uid, err)
	}
	if got := <-done; got.err != nil || got.uid != "peer-b" {
		t.Fatal(got)
	}
	// Neither replacement can complete serially against the preceding pair's files.
	for _, role := range []string{"peer", "host"} {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		uid, err := exchange(ctx, dir, role, "check", "replacement-"+role)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("%s accepted old markers: %s, %v", role, uid, err)
		}
	}
}

func TestLockChildReportsFilesystemError(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	err = runLockAttempt(exe, filepath.Join(t.TempDir(), "missing-file"))
	if err == nil || !strings.Contains(err.Error(), "no such file") || !strings.Contains(err.Error(), "missing-file") {
		t.Fatal(err)
	}
}
