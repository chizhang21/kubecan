// Package nodeagent collects local Linux evidence and publishes it through the API server.
package nodeagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const Label = "kubecan.io/node-report"
const Prefix = "kubecan-report-"
const ProbeAnnotation = "kubecan.io/node-probe"
const ProbeName = "kvm-host"
const Heartbeat = time.Minute
const Freshness = 3 * Heartbeat

type Observation struct {
	NodeUID string `json:"nodeUID,omitempty"`
	// The wire field distinguishes verified device identities from older character-device observations.
	KVMDevice  string       `json:"kvmIdentity"`
	ObservedAt metav1.Time  `json:"observedAt"`
	Probe      *ProbeResult `json:"probe,omitempty"`
}

type ProbeResult struct {
	Request   string      `json:"request"`
	CheckedAt metav1.Time `json:"checkedAt"`
	Nested    string      `json:"nested"`
}

func Observe(path, registration string) Observation {
	return Observation{KVMDevice: deviceIdentity(path, registration), ObservedAt: metav1.Now()}
}

func deviceIdentity(path, registration string) string {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) || (err == nil && info.Mode()&os.ModeCharDevice == 0) {
		return "Absent"
	}
	if err != nil {
		return "Unknown"
	}
	number, err := os.ReadFile(registration)
	if errors.Is(err, os.ErrNotExist) {
		return "Absent"
	}
	if err != nil {
		return "Unknown"
	}
	dev := uint64(info.Sys().(*syscall.Stat_t).Rdev)
	if strings.TrimSpace(string(number)) == fmt.Sprintf("%d:%d", unix.Major(dev), unix.Minor(dev)) {
		return "Present"
	}
	return "Absent"
}

// The parameter describes the host module configuration, independently of workload access to KVM.
func nestedParameter(modules string) string {
	for _, module := range []string{"kvm_intel", "kvm_amd"} {
		data, err := os.ReadFile(filepath.Join(modules, module, "parameters", "nested"))
		if err != nil {
			continue
		}
		switch strings.TrimSpace(string(data)) {
		case "1", "Y":
			return "Enabled"
		case "0", "N":
			return "Disabled"
		}
	}
	return "Unknown"
}

func directedProbe(request, modules string, previous *ProbeResult, now metav1.Time) *ProbeResult {
	if !strings.HasPrefix(request, ProbeName+":") || len(request) == len(ProbeName)+1 {
		return nil
	}
	if previous != nil && previous.Request == request && now.Sub(previous.CheckedAt.Time) >= 0 && now.Sub(previous.CheckedAt.Time) < Freshness-Heartbeat {
		return previous
	}
	return &ProbeResult{Request: request, CheckedAt: now, Nested: nestedParameter(modules)}
}

func Run(ctx context.Context) error {
	name, uid, ns := os.Getenv("POD_NAME"), os.Getenv("POD_UID"), os.Getenv("POD_NAMESPACE")
	if name == "" || uid == "" || ns == "" {
		return fmt.Errorf("node agent needs downward API Pod name, UID and namespace")
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	cl, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	reports := cl.CoreV1().ConfigMaps(ns)
	tick := time.NewTicker(Heartbeat)
	defer tick.Stop()
	var previous *ProbeResult
	for {
		o := Observe("/host/dev/kvm", "/host/sys/class/misc/kvm/dev")
		request, readErr := os.ReadFile("/etc/kubecan/node-probe")
		if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
			log.Printf("read node probe: %v", readErr)
		}
		plan := strings.TrimSpace(string(request))
		kind, nodeUID, _ := strings.Cut(plan, ":")
		if kind == ProbeName || kind == "baseline" {
			o.NodeUID = nodeUID
		}
		previous = directedProbe(plan, "/host/sys/module", previous, o.ObservedAt)
		o.Probe = previous
		obs, err := json.Marshal(o)
		if err != nil {
			return err
		}
		report := core.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{
			Name: Prefix + uid, Namespace: ns, Labels: map[string]string{Label: "true"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: name, UID: types.UID(uid)}},
		}, Data: map[string]string{"observation": string(obs)}}
		data, err := json.Marshal(report)
		if err != nil {
			return err
		}
		_, err = reports.Patch(ctx, report.Name, types.ApplyPatchType, data, metav1.PatchOptions{FieldManager: "kubecan-node"})
		if err != nil {
			log.Printf("publish node observation: %v", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}
