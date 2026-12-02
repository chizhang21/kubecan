package nodeagent

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMissingOrRegularFileIsNotAKVMDevice(t *testing.T) {
	dir := t.TempDir()
	plain := filepath.Join(dir, "kvm")
	if err := os.WriteFile(plain, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{plain, filepath.Join(dir, "missing")} {
		if got := Observe(path, "/sys/class/misc/kvm/dev"); got.KVMDevice != "Absent" || got.ObservedAt.IsZero() {
			t.Errorf("%s: %+v", path, got)
		}
	}
}

func TestObserveRegisteredKVMDevice(t *testing.T) {
	number, err := os.ReadFile("/sys/class/misc/kvm/dev")
	if os.IsNotExist(err) {
		t.Skip("kernel has no registered KVM device")
	}
	if err != nil {
		t.Fatal(err)
	}
	path := "/dev/kvm"
	if _, err := os.Stat(path); os.IsNotExist(err) {
		path = filepath.Join("/dev/char", strings.TrimSpace(string(number)))
	}
	if _, err := os.Stat(path); os.IsNotExist(err) {
		t.Skipf("registered KVM device %s is not exposed here", path)
	} else if err != nil {
		t.Fatal(err)
	}
	if got := Observe(path, "/sys/class/misc/kvm/dev"); got.KVMDevice != "Present" || got.ObservedAt.IsZero() {
		t.Fatalf("%s: %+v", path, got)
	}
}

func TestKVMRequiresRegisteredDeviceIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kvm")
	if err := os.Symlink("/dev/null", path); err != nil {
		t.Fatal(err)
	}
	if got := Observe(path, "/sys/class/misc/kvm/dev").KVMDevice; got != "Absent" {
		t.Fatalf("/dev/null reported as %s", got)
	}
	registration := filepath.Join(t.TempDir(), "dev")
	if err := os.WriteFile(registration, []byte("1:3\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := deviceIdentity(path, registration); got != "Present" {
		t.Fatalf("matching device number reported as %s", got)
	}
}

func TestDirectedProbeCachesByNodeAndExpires(t *testing.T) {
	modules := t.TempDir()
	param := filepath.Join(modules, "kvm_amd", "parameters", "nested")
	if err := os.MkdirAll(filepath.Dir(param), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(param, []byte("1"), 0600); err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	p := directedProbe("kvm-host:node-a", modules, nil, now)
	if p == nil || p.Nested != "Enabled" {
		t.Fatal(p)
	}
	if err := os.WriteFile(param, []byte("0"), 0600); err != nil {
		t.Fatal(err)
	}
	later := metav1.NewTime(now.Add(time.Minute))
	if got := directedProbe(p.Request, modules, p, later); got != p {
		t.Fatal("discarded fresh evidence")
	}
	if got := directedProbe("kvm-host:node-b", modules, p, later); got == nil || got.Nested != "Disabled" {
		t.Fatal(got)
	}
	later = metav1.NewTime(now.Add(Freshness))
	if got := directedProbe(p.Request, modules, p, later); got == nil || got.Nested != "Disabled" {
		t.Fatal(got)
	}
	if got := directedProbe("", modules, p, later); got != nil {
		t.Fatal(got)
	}
}
