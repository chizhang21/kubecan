package probe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var ErrLockHeld = errors.New("record lock is held")

// LockAttempt is a separate process because POSIX record locks are process-owned.
func LockAttempt(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	err = lock(f, syscall.F_WRLCK)
	if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EACCES) {
		return ErrLockHeld
	}
	return err
}
func runLockAttempt(exe, path string) error {
	output, err := exec.Command(exe, "probe-lock", path).CombinedOutput()
	if err != nil && len(output) > 0 {
		return fmt.Errorf("%w: %s", err, bytes.TrimSpace(output))
	}
	return err
}

func lock(f *os.File, t int16) error {
	l := syscall.Flock_t{Type: t, Whence: io.SeekStart}
	return syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &l)
}

func fileSemantics(dir string, rename func(string, string) error) error {
	work, err := os.MkdirTemp(dir, "semantics-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	path := filepath.Join(work, "data")
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.Write([]byte("00000000")); err != nil {
		return err
	}
	if _, err = f.WriteAt([]byte("AB"), 3); err != nil {
		return fmt.Errorf("offset write: %w", err)
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = matches(path, "000AB000"); err != nil {
		return fmt.Errorf("offset readback: %w", err)
	}
	link := filepath.Join(work, "link")
	if err = os.Symlink("data", link); err != nil {
		return fmt.Errorf("symlink: %w", err)
	}
	if err = matches(link, "000AB000"); err != nil {
		return err
	}
	if err = lock(f, syscall.F_WRLCK); err != nil {
		return fmt.Errorf("record lock: %w", err)
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	var exit *exec.ExitError
	if err := runLockAttempt(exe, path); !errors.As(err, &exit) || exit.ExitCode() != 3 {
		return fmt.Errorf("second process did not observe held record lock: %v", err)
	}
	if err := lock(f, syscall.F_UNLCK); err != nil {
		return err
	}
	if err := runLockAttempt(exe, path); err != nil {
		return fmt.Errorf("second process could not acquire released lock: %w", err)
	}
	return verifyRenames(path, rename)
}

// A background reader samples continuously. After each rename the writer waits
// for a new open by that reader to see the exact replacement before mutating again.
func verifyRenames(path string, rename func(string, string) error) (err error) {
	a, b := bytes.Repeat([]byte("a"), 4096), bytes.Repeat([]byte("b"), 4096)
	if err := os.WriteFile(path, a, 0600); err != nil {
		return err
	}
	want := make(chan []byte)
	seen := make(chan struct{})
	stop, done := make(chan struct{}), make(chan struct{})
	var readErr error
	go func() {
		defer close(done)
		for {
			var exact []byte
			select {
			case <-stop:
				return
			case exact = <-want:
			default:
			}
			data, e := os.ReadFile(path)
			switch {
			case e != nil:
				readErr = fmt.Errorf("rename read: %w", e)
				return
			case !bytes.Equal(data, a) && !bytes.Equal(data, b):
				readErr = errors.New("rename reader observed incomplete content")
				return
			case exact != nil && !bytes.Equal(data, exact):
				readErr = errors.New("rename did not publish replacement")
				return
			case exact != nil:
				seen <- struct{}{}
			}
		}
	}()
	defer func() { close(stop); <-done; err = errors.Join(err, readErr) }()
	observed := func(data []byte) bool {
		select {
		case want <- data:
		case <-done:
			return false
		}
		select {
		case <-seen:
			return true
		case <-done:
			return false
		}
	}
	if !observed(a) {
		return nil
	}
	tmp := filepath.Join(filepath.Dir(path), "replacement")
	for i := range 64 {
		data := b
		if i%2 == 1 {
			data = a
		}
		if err := os.WriteFile(tmp, data, 0600); err != nil {
			return err
		}
		if err := rename(tmp, path); err != nil {
			return err
		}
		if !observed(data) {
			return nil
		} // readErr is returned after the reader stops.
		if _, e := os.Lstat(tmp); !errors.Is(e, os.ErrNotExist) {
			return fmt.Errorf("rename source still observable after replacement %d: %v", i, e)
		}
	}
	return nil
}

func matches(path, want string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if string(b) != want {
		return fmt.Errorf("file %s differs from expected contents", filepath.Base(path))
	}
	return nil
}

func capacity(dir string, after bool) error {
	var before uint64
	if after {
		n, err := strconv.ParseUint(os.Getenv("FILESYSTEM_BYTES_BEFORE"), 10, 64)
		if err != nil {
			return fmt.Errorf("original filesystem capacity: %w", err)
		}
		before = n
	}
	// Node-side filesystem expansion can finish after the reader mounts the claim.
	until := time.Now().Add(90 * time.Second)
	for {
		var fs syscall.Statfs_t
		if err := syscall.Statfs(dir, &fs); err != nil {
			return err
		}
		n := uint64(fs.Bsize) * fs.Blocks
		if n > before || time.Now().After(until) {
			return os.WriteFile("/dev/termination-log", []byte(strconv.FormatUint(n, 10)), 0644)
		}
		time.Sleep(time.Second)
	}
}

// Each participant reports the UID it exchanged markers with. The controller
// compares both receipts with the live Pods before attributing node coverage.
func exchange(ctx context.Context, dir, role, checkUID, podUID string) (string, error) {
	if podUID == "" {
		return "", errors.New("missing shared probe Pod UID")
	}
	path := func(part string) string { return filepath.Join(dir, "kubecan-shared-"+checkUID+"-"+part) }
	put := func(part, value string) error {
		tmp := path(part) + ".tmp"
		if err := os.WriteFile(tmp, []byte(value), 0644); err != nil {
			return err
		}
		return os.Rename(tmp, path(part))
	}
	wait := func(part string, accept func(string) bool) (string, error) {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			b, err := os.ReadFile(path(part))
			if err == nil && accept(string(b)) {
				return string(b), nil
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return "", err
			}
			select {
			case <-ctx.Done():
				return "", fmt.Errorf("waiting for %s marker: %w", part, ctx.Err())
			case <-ticker.C:
			}
		}
	}
	if role == "host" {
		if err := put("request", podUID); err != nil {
			return "", err
		}
		prefix := podUID + " "
		pair, err := wait("reply", func(v string) bool { return strings.HasPrefix(v, prefix) && len(v) > len(prefix) })
		if err != nil {
			return "", err
		}
		return strings.TrimPrefix(pair, prefix), put("ack", pair)
	}
	hostUID, err := wait("request", func(v string) bool { return v != "" })
	if err != nil {
		return "", err
	}
	pair := hostUID + " " + podUID
	if err := put("reply", pair); err != nil {
		return "", err
	}
	_, err = wait("ack", func(v string) bool { return v == pair })
	return hostUID, err
}
