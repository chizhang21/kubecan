package controller

import (
	"testing"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestConnectivityUnderWorkloadIdentity(t *testing.T) {
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "endpoint", Namespace: "sandbox", UID: "net", CreationTimestamp: metav1.Now()}, Spec: api.CheckSpec{Type: "Network", Network: &api.NetworkCheck{Test: "Connectivity", URL: "http://svc.sandbox:8080/price$$", PodLabels: map[string]string{"team": "sandbox"}, ServiceAccountName: "agent"}}}
	cl := testClient(t, c)
	r := Check{Client: cl, Reader: cl, Image: "probe:1"}
	key := client.ObjectKeyFromObject(c)
	step := func() {
		t.Helper()
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	step()
	step()
	var p core.Pod
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(workload(c, "connectivity")), &p); err != nil {
		t.Fatal(err)
	}
	if p.Spec.ServiceAccountName != "agent" || p.Labels["team"] != "sandbox" || len(p.Spec.Volumes) != 0 || p.Spec.Containers[0].Args[0] != "network-probe" || p.Spec.Containers[0].Args[1] != "http://svc.sandbox:8080/price$$$$" || len(p.Spec.ReadinessGates) != 1 {
		t.Fatal(p.Spec)
	}
	p.Status = core.PodStatus{Phase: core.PodFailed, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 1, Message: `{"dns":"Succeeded","tcp":"Succeeded","http":"Failed","httpStatus":503,"message":"HTTP returned 503"}`}}}}}
	if err := cl.Status().Update(t.Context(), &p); err != nil {
		t.Fatal(err)
	}
	step()
	if err := cl.Get(t.Context(), key, c); err != nil || c.Status.Reason != "ConnectivityFailed" || c.Status.Network.HTTPStatus != 503 || c.Status.MountedNodes != nil {
		t.Fatal(c.Status, err)
	}
}

func TestNetworkProbeOOMPreservesKubeletReason(t *testing.T) {
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "endpoint", Namespace: "team", UID: "check"}, Spec: api.CheckSpec{Type: "Network", Network: &api.NetworkCheck{Test: "Connectivity", URL: "http://example.test"}}}
	p := workload(c, "connectivity")
	p.Status = core.PodStatus{Phase: core.PodFailed, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}}}}}
	cl := testClient(t, p)
	r := Check{Client: cl, Reader: cl}
	if err := r.runPod(t.Context(), c, "connectivity", false); err != nil || c.Status.Reason != "OOMKilled" {
		t.Fatal(c.Status, err)
	}
}

func TestConnectivityFinishedBeforeDeadlineSurvivesDelayedReconcile(t *testing.T) {
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "url", Namespace: "team", UID: "check", CreationTimestamp: metav1.NewTime(time.Now().Add(-6 * time.Minute))}, Spec: api.CheckSpec{Type: "Network", Network: &api.NetworkCheck{Test: "Connectivity", URL: "http://target"}}, Status: api.CheckStatus{Phase: "Running", Stage: "CheckConnectivity", ProbeImage: "builtin"}}
	p := workload(c, "connectivity")
	p.Status = core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{FinishedAt: metav1.NewTime(c.CreationTimestamp.Add(time.Minute)), Message: `{"dns":"Succeeded","tcp":"Succeeded","http":"Succeeded","httpStatus":204}`}}}}}
	cl := testClient(t, c, p)
	r := Check{Client: cl, Reader: cl}
	key := client.ObjectKeyFromObject(c)
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), key, c); err != nil || c.Status.Phase != "Succeeded" || c.Status.Network.HTTPStatus != 204 {
		t.Fatal(c.Status, err)
	}
}
