package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCutoffDuringPodLookup(t *testing.T) {
	for _, withPod := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing=%t", withPod), func(t *testing.T) {
			t.Parallel()
			cutoff := time.Now().Truncate(time.Second).Add(2 * time.Second)
			c := storageCheck("")
			c.Spec.Type, c.Status.Stage = "Runtime", execute
			c.CreationTimestamp = metav1.NewTime(cutoff.Add(-probeDeadline))
			objects := []client.Object{c}
			if withPod {
				p := workload(c, "runtime")
				p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{FinishedAt: metav1.NewTime(cutoff.Add(time.Second))}}}}
				objects = append(objects, p)
			}
			cl := testClient(t, objects...)
			paused := false
			reader := interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, underlying client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, isPod := obj.(*core.Pod); isPod && !paused {
					paused = true
					time.Sleep(time.Until(cutoff) + 10*time.Millisecond)
				}
				return underlying.Get(ctx, key, obj, opts...)
			}})
			r := Check{Client: cl, Reader: reader}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
			for range 2 {
				if _, err := r.Reconcile(t.Context(), req); err != nil {
					t.Fatal(err)
				}
			}
			if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil || c.Status.Reason != "DeadlineExceeded" {
				t.Fatal(c.Status, err)
			}
			var pods core.PodList
			if err := cl.List(t.Context(), &pods); err != nil || len(pods.Items) != len(objects)-1 {
				t.Fatal("unexpected creation", len(pods.Items), err)
			}
		})
	}
}

func TestDelayedReconcileUsesTimedProbeEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, kind, storageTest, stage, role, want string
		elapsed                                    time.Duration
	}{
		{"runtime", "Runtime", "", execute, "runtime", "ProbeCompleted", time.Minute},
		{"reader", "Storage", "Persistence", readMarker, "read", "ProbeCompleted", time.Minute},
		{"reader late", "Storage", "Persistence", readMarker, "read", "DeadlineExceeded", probeDeadline + time.Second},
		{"runtime late", "Runtime", "", execute, "runtime", "DeadlineExceeded", probeDeadline + time.Second},
		{"reader absent", "Storage", "Persistence", readMarker, "", "DeadlineExceeded", 0},
		{"claim replaced", "Storage", "Persistence", readMarker, "read", "ClaimChanged", time.Minute},
		{"writer only", "Storage", "Persistence", writeMarker, "write", "DeadlineExceeded", time.Minute},
		{"failed writer", "Storage", "Persistence", writeMarker, "write", "Error", time.Minute},
		{"legacy application writer", "Storage", "Application", writeMarker, "write", "DeadlineExceeded", time.Minute},
		{"application", "Storage", "Application", "RunApplication", "application", "ProbeCompleted", probeDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := storageCheck(tc.storageTest)
			c.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * probeDeadline).Truncate(time.Second))
			c.Spec.Type, c.Status.Stage = tc.kind, tc.stage
			if tc.name == "runtime late" {
				c.Status.Reason, c.Status.Message = "ImagePullBackOff", "old pull error"
			}
			if tc.storageTest == "Application" {
				c.Spec.Application = &api.ApplicationProbe{Image: "app", Command: []string{"validate"}}
			}
			objs := []client.Object{c}
			if tc.kind == "Storage" {
				pvc := volume(c)
				pvc.UID = c.Status.ClaimUID
				if tc.want == "ClaimChanged" {
					pvc.UID = "replacement"
				}
				objs = append(objs, pvc)
			}
			if tc.role != "" {
				pod := workload(c, tc.role)
				pod.Spec.NodeName = "worker"
				pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Reason: "Completed", FinishedAt: metav1.NewTime(c.CreationTimestamp.Add(tc.elapsed))}}}}
				if tc.want == "Error" || tc.name == "legacy application writer" {
					term := pod.Status.ContainerStatuses[0].State.Terminated
					term.ExitCode, term.Reason, term.Message = 1, "Error", "read-only filesystem"
				}
				objs = append(objs, pod)
			}
			cl := testClient(t, objs...)
			r := Check{Client: cl, Reader: cl}
			key := client.ObjectKeyFromObject(c)
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			if err := cl.Get(t.Context(), key, c); err != nil || c.Status.CompletedAt == nil || c.Status.Reason != tc.want {
				t.Fatal(c.Status, err)
			}
			if tc.name == "runtime late" && strings.Contains(c.Status.Message, "old pull error") {
				t.Fatal(c.Status)
			}
			var pods core.PodList
			if err := cl.List(t.Context(), &pods); err != nil || (tc.role == "" && len(pods.Items) != 0) || (tc.role != "" && len(pods.Items) != 1) {
				t.Fatal("unexpected probe creation", len(pods.Items), err)
			}
		})
	}
}

func TestIsolationDeadlineReportsBlockedParticipant(t *testing.T) {
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "check", Namespace: "work", UID: "check", CreationTimestamp: metav1.NewTime(time.Now().Add(-2 * probeDeadline))}, Spec: api.CheckSpec{Type: "Network", Network: &api.NetworkCheck{Test: "Isolation"}}, Status: api.CheckStatus{Phase: "Running", Stage: "IsolationBaseline"}}
	p := &core.Pod{ObjectMeta: childMeta(c, "restricted"), Status: core.PodStatus{Phase: core.PodPending, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Waiting: &core.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "registry unavailable"}}}}}}
	cl := testClient(t, c, p)
	r := Check{Client: cl, Reader: cl}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil || c.Status.Reason != "DeadlineExceeded" || !strings.Contains(c.Status.Message, "restricted: ImagePullBackOff registry unavailable") {
		t.Fatal(c.Status, err)
	}
}

func TestDeadlineWithRunningHostPreservesPeerFailure(t *testing.T) {
	c := storageCheck("SharedAccess")
	c.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * probeDeadline).Truncate(time.Second))
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	host, peer := workload(c, "host"), workload(c, "peer")
	host.UID, host.Spec.NodeName, host.Status.Phase = "host", "a", core.PodRunning
	host.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Running: &core.ContainerStateRunning{}}}}
	peer.UID, peer.Spec.NodeName, peer.Status.Phase = "peer", "b", core.PodFailed
	peer.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: "peer write permission denied", FinishedAt: metav1.NewTime(c.CreationTimestamp.Add(time.Minute))}}}}
	cl := testClient(t, c, pvc, host, peer)
	r := Check{Client: cl, Reader: cl}
	key := client.ObjectKeyFromObject(c)
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), key, c); err != nil {
		t.Fatal(err)
	}
	if c.Status.Reason != "Error" {
		t.Fatalf("got %s / %s", c.Status.Reason, c.Status.Message)
	}
}

func TestExpansionDeadlinePreservesCapacityReason(t *testing.T) {
	c := storageCheck("Expansion")
	c.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * probeDeadline).Truncate(time.Second))
	c.Status.Stage = readMarker
	target := resource.MustParse("2Gi")
	c.Status.FilesystemBytesBefore = 100
	c.Status.ExpansionTarget = &target
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	pvc.Status.Capacity = core.ResourceList{core.ResourceStorage: resource.MustParse("1Gi")}
	p := workload(c, "read")
	p.UID, p.Spec.NodeName = "pod", "a"
	p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{FinishedAt: metav1.NewTime(c.CreationTimestamp.Add(time.Minute)), Reason: "Completed", Message: "200"}}}}
	cl := testClient(t, c, p, pvc)
	r := Check{Client: cl, Reader: cl}
	key := client.ObjectKeyFromObject(c)
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), key, c); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(c.Status.Message, "Resizing") {
		t.Fatalf("got %s / %s", c.Status.Reason, c.Status.Message)
	}
}
