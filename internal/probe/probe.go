// Package probe is the workload run inside each disposable probe Pod.
package probe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

const MountPath = "/workspace"
const PodUIDEnv = "KUBECAN_POD_UID"

func Run(directory, operation, marker string) error {
	if os.Geteuid() == 0 {
		return errors.New("probe must run as a non-root user")
	}
	return run(directory, operation, marker, os.Rename)
}

func run(directory, operation, marker string, rename func(string, string) error) error {
	if operation == "runtime" {
		return nil
	}
	if marker == "" || filepath.Base(marker) != marker || marker == "." || marker == ".." {
		return errors.New("invalid check marker")
	}
	path := filepath.Join(directory, "kubecan-"+marker)
	switch operation {
	case "host", "peer":
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		partner, err := exchange(ctx, directory, operation, marker, os.Getenv(PodUIDEnv))
		if err != nil {
			return err
		}
		return os.WriteFile("/dev/termination-log", []byte(partner), 0644)
	case "file-semantics":
		if err := fileSemantics(directory, rename); err != nil {
			return err
		}
		return run(directory, "write", marker, rename)
	case "size-before", "size-after":
		action := "write"
		if operation == "size-after" {
			action = "read"
		}
		if err := run(directory, action, marker, rename); err != nil {
			return err
		}
		return capacity(directory, operation == "size-after")
	case "write":
		// A reconciler retry can repeat the write on the same temporary claim.
		if err := os.WriteFile(path, []byte(marker), 0600); err != nil {
			return fmt.Errorf("write marker: %w", err)
		}
	case "read":
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read marker: %w", err)
		}
		if !bytes.Equal(data, []byte(marker)) {
			return errors.New("workspace marker content differs from this check UID")
		}
	default:
		return fmt.Errorf("unknown probe operation %q", operation)
	}
	return nil
}
