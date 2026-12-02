package controller

import (
	"context"
	"encoding/json"
	"errors"
	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"github.com/chizhang21/kubecan/internal/nodeagent"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	node "k8s.io/api/node/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
	"time"
)

type denyAssignment struct{ client.Client }

func (c denyAssignment) Patch(context.Context, client.Object, client.Patch, ...client.PatchOption) error {
	return errors.New("admission denied")
}

func TestAgentProbeAssignmentAndEvidence(t *testing.T) {
	now := metav1.Now()
	ds := &apps.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "kubecan-node", Namespace: "kubecan-system", UID: "ds"}}
	n := core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "worker-v1", CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)), Labels: map[string]string{"pool": "vm", core.LabelOSStable: "linux"}}}
	p := &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: ds.Namespace, UID: "pod", Labels: map[string]string{"app": "kubecan-node"}, CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)), OwnerReferences: []metav1.OwnerReference{{Name: ds.Name, UID: ds.UID, Controller: ptr.To(true)}}}, Spec: core.PodSpec{NodeName: n.Name}, Status: core.PodStatus{Phase: core.PodRunning}}
	req := nodeagent.ProbeName + ":" + string(n.UID)
	o := nodeagent.Observation{NodeUID: string(n.UID), KVMDevice: "Absent", ObservedAt: now, Probe: &nodeagent.ProbeResult{Request: req, CheckedAt: now, Nested: "Enabled"}}
	buf, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	cm := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: nodeagent.Prefix + string(p.UID), Namespace: p.Namespace, Labels: map[string]string{nodeagent.Label: "true"}, OwnerReferences: []metav1.OwnerReference{{Name: p.Name, UID: p.UID}}}, Data: map[string]string{"observation": string(buf)}}
	s := runtime.NewScheme()
	for _, install := range []func(*runtime.Scheme) error{apps.AddToScheme, core.AddToScheme} {
		if err := install(s); err != nil {
			t.Fatal(err)
		}
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ds, p, cm).Build()
	d := Discovery{Client: cl, Reader: cl}
	run := func(classes ...api.RuntimeClassInfo) (*nodeagent.ProbeResult, *core.Pod) {
		t.Helper()
		rows, err := d.nodeReports(t.Context(), []core.Node{n}, classes)
		if err != nil {
			t.Fatal(err)
		}
		var pod core.Pod
		if err := cl.Get(t.Context(), client.ObjectKeyFromObject(p), &pod); err != nil {
			t.Fatal(err)
		}
		return rows[n.Name].Probe, &pod
	}
	rc := api.RuntimeClassInfo{Handler: "kata-qemu", Scheduling: &node.Scheduling{NodeSelector: map[string]string{"pool": "vm"}}}
	d.Client = denyAssignment{cl}
	rows, err := d.nodeReports(t.Context(), []core.Node{n}, []api.RuntimeClassInfo{rc})
	if err != nil || rows[n.Name].KVMDevice != "Absent" {
		t.Fatalf("failure to patch agent lost baseline: %v %v", rows, err)
	}
	d.Client = cl
	result, agent := run(rc)
	if agent.Annotations[nodeagent.ProbeAnnotation] != req || result == nil || result.Nested != "Enabled" {
		t.Fatal(agent.Annotations, result)
	}
	if _, same := run(rc); same.ResourceVersion != agent.ResourceVersion {
		t.Fatal("rewrote unchanged request")
	}
	n.Labels["pool"] = "ordinary"
	if result, pod := run(rc); result != nil || pod.Annotations[nodeagent.ProbeAnnotation] != "" {
		t.Fatal("removed selector retained assignment or evidence")
	}
	n.Labels["kubecan.io/probe-kvm"] = "true"
	if got, agent := run(); got == nil || agent.Annotations[nodeagent.ProbeAnnotation] != req {
		t.Fatal("explicit capability hint ignored")
	}
	n.CreationTimestamp = metav1.NewTime(p.CreationTimestamp.Time.Truncate(time.Second))
	if got, _ := run(rc); got == nil {
		t.Fatal("agent scheduled in node creation second lost")
	}
	n.Labels[core.LabelOSStable] = "windows"
	if needsKVMProbe(&n, []api.RuntimeClassInfo{{Handler: "kata"}}) {
		t.Fatal("targeted a node outside the Linux DaemonSet")
	}
	n.Labels[core.LabelOSStable] = "linux"
	n.UID = "worker-v2"
	n.CreationTimestamp = now
	if got, _ := run(rc); got != nil {
		t.Fatal("replacement inherited old evidence")
	}
}
