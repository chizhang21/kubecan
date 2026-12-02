package controller

import (
	"encoding/json"
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestIsolationRequiresBothBaselineClientsAndFreshPolicyEvidence(t *testing.T) {
	for _, tc := range []struct{ name, restricted, allowed, phase, reason string }{
		{"enforced", "Blocked", "Reachable", "Succeeded", "ProbeCompleted"},
		{"unenforced", "Reachable", "Reachable", "Failed", "PolicyNotEnforced"},
		{"interrupted-control", "Blocked", "ControlInterrupted", "Inconclusive", "IsolationControlInterrupted"},
		{"both-blocked", "Blocked", "Blocked", "Inconclusive", "AllowedClientUnreachable"},
		{"stale-receipt", "Blocked", "Reachable", "Inconclusive", "MissingIsolationEvidence"},
		{"replaced-client", "Blocked", "Reachable", "Inconclusive", "IsolationObjectChanged"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "policy", Namespace: "work", UID: "test", CreationTimestamp: metav1.Now()}, Spec: api.CheckSpec{Type: "Network", Network: &api.NetworkCheck{Test: "Isolation", ServiceAccountName: "tenant"}}}
			c.Status.ProbeImage = "builtin"
			svc := isolationService(c)
			svc.UID = "service"
			svc.Spec.ClusterIP = "10.1.2.3"
			objects := []client.Object{c, svc}
			for _, role := range []string{"server", "restricted", "allowed"} {
				p := isolationPod(c, role, svc.Spec.ClusterIP)
				p.UID = types.UID(role)
				if role == "server" {
					p.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
				}
				objects = append(objects, p)
			}
			cl := testClient(t, objects...)
			r := Check{Client: cl, Reader: cl, Image: "builtin"}
			key := client.ObjectKeyFromObject(c)
			step := func() {
				t.Helper()
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatal(err)
				}
				if err := cl.Get(ctx, key, c); err != nil {
					t.Fatal(err)
				}
			}
			pod := func(role string) *core.Pod {
				t.Helper()
				p := &core.Pod{}
				if err := cl.Get(ctx, client.ObjectKeyFromObject(isolationPod(c, role, svc.Spec.ClusterIP)), p); err != nil {
					t.Fatal(err)
				}
				return p
			}
			state := func(role, result, token string) {
				t.Helper()
				p := pod(role)
				s := core.ContainerStatus{Name: "probe", Ready: true, State: core.ContainerState{Running: &core.ContainerStateRunning{}}}
				if result != "" {
					data, _ := json.Marshal(api.IsolationResult{State: result, PolicyUID: token, ContinuousControl: role == "allowed"})
					s = core.ContainerStatus{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: string(data)}}}
				}
				p.Status = core.PodStatus{Phase: core.PodRunning, ContainerStatuses: []core.ContainerStatus{s}}
				if err := cl.Status().Update(ctx, p); err != nil {
					t.Fatal(err)
				}
			}
			step()
			state("allowed", "", "")
			step()
			policy := isolationPolicy(c)
			if c.Status.Isolation.BaselineVerified || !apierrors.IsNotFound(cl.Get(ctx, client.ObjectKeyFromObject(policy), &netv1.NetworkPolicy{})) {
				t.Fatal(c.Status)
			}
			state("restricted", "", "")
			step()
			if !c.Status.Isolation.BaselineVerified || c.Status.Stage != "ApplyIsolation" {
				t.Fatal(c.Status)
			}
			policy.UID = "policy"
			if err := cl.Create(ctx, policy); err != nil {
				t.Fatal(err)
			}
			step()
			step()
			if pod("allowed").Annotations[isolationPhase] != "" || pod("restricted").Annotations[isolationPhase] != "policy" {
				t.Fatal("client release order")
			}
			token := "policy"
			if tc.name == "stale-receipt" {
				token = "old"
			}
			if tc.name == "replaced-client" {
				p := pod("restricted")
				if err := cl.Delete(ctx, p); err != nil {
					t.Fatal(err)
				}
				p.ResourceVersion = ""
				p.UID = "new"
				if err := cl.Create(ctx, p); err != nil {
					t.Fatal(err)
				}
			}
			state("restricted", tc.restricted, token)
			step()
			if c.Status.CompletedAt == nil {
				if pod("allowed").Annotations[isolationPhase] != "policy" {
					t.Fatal("missing control release")
				}
				state("allowed", tc.allowed, token)
				step()
			}
			if c.Status.Phase != tc.phase || c.Status.Reason != tc.reason {
				t.Fatalf("%+v", c.Status)
			}
		})
	}
}

func TestIsolationCleanupRecoversUnrecordedOwnedService(t *testing.T) {
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "check", Namespace: "ns", UID: "check"}, Spec: api.CheckSpec{Type: "Network", Network: &api.NetworkCheck{Test: "Isolation"}}, Status: api.CheckStatus{Stage: "IsolationBaseline", Phase: "Failed", Reason: "DeadlineExceeded"}}
	svc := isolationService(c)
	svc.UID = "owned"
	cl := testClient(t, c, svc)
	r := Check{Client: cl, Reader: cl}
	if _, err := r.cleanup(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(svc), &core.Service{}); !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
}
