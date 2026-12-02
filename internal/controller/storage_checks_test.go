package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	node "k8s.io/api/node/v1"
	storage "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func storageCheck(test string) *api.CapabilityCheck {
	return &api.CapabilityCheck{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "run", UID: "run"},
		Spec:       api.CheckSpec{Type: "Storage", StorageClassName: "workspace", StorageTest: test},
		Status:     api.CheckStatus{Phase: "Running", Stage: writeMarker, StorageClassUID: "sc", ClaimUID: "claim", ProbeImage: "kubecan:test"},
	}
}

func TestProbeNodeIdentityAcrossNodeReplacement(t *testing.T) {
	ctx := t.Context()
	c := storageCheck("Persistence")
	p := workload(c, "write")
	p.UID, p.Spec.NodeName = "writer", "worker"
	p.CreationTimestamp = metav1.Unix(10, 0)
	p.Status.Conditions = []core.PodCondition{{Type: core.PodScheduled, Status: core.ConditionTrue, LastTransitionTime: metav1.Unix(20, 0)}}
	p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Running: &core.ContainerStateRunning{}}}}
	// The node joined after Pod creation, before scheduling.
	n := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "first", CreationTimestamp: metav1.Unix(15, 0)}}
	cl := testClient(t, n)
	r := Check{Client: cl, Reader: cl}
	record := func(role string) {
		t.Helper()
		if err := r.recordProbeNode(ctx, c, p, role); err != nil {
			t.Fatal(err)
		}
	}
	record("write")
	want := api.ProbeNode{Name: "worker", UID: "first", PodUID: "writer"}
	if c.Status.ProbeNodes["write"] != want {
		t.Fatal(c.Status.ProbeNodes)
	}
	if err := cl.Delete(ctx, n); err != nil {
		t.Fatal(err)
	}
	replacement := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "replacement", CreationTimestamp: metav1.Unix(30, 0)}}
	if err := cl.Create(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	record("write")
	if c.Status.ProbeNodes["write"] != want {
		t.Fatal("re-reading the same Pod changed its original execution evidence")
	}
	// First observation of an old Pod after replacement cannot identify its Node UID.
	p.UID = "unobserved-old-pod"
	record("read")
	if _, ok := c.Status.ProbeNodes["read"]; ok {
		t.Fatal("old Pod was attributed to the replacement node")
	}
	p.UID, p.CreationTimestamp = "new-reader", metav1.Unix(40, 0)
	p.Status.Conditions = nil
	record("read")
	if c.Status.ProbeNodes["read"] != (api.ProbeNode{Name: "worker", UID: "replacement", PodUID: "new-reader"}) {
		t.Fatal(c.Status.ProbeNodes)
	}
}

func TestMountedVolumeWithFailedWriter(t *testing.T) {
	c := storageCheck("Persistence")
	p := workload(c, "write")
	p.Spec.NodeName = "a"
	p.Status.Phase = core.PodFailed
	p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{
		Terminated: &core.ContainerStateTerminated{Reason: "Error", StartedAt: metav1.Now(), ExitCode: 1, Message: "write marker: permission denied"},
	}}}
	p.CreationTimestamp = metav1.Now()
	n := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "uid-a", CreationTimestamp: metav1.Unix(1, 0)}}
	cl := testClient(t, p, n)
	r := Check{Client: cl, Reader: cl}
	if err := r.runPod(t.Context(), c, "write", false); err != nil {
		t.Fatal(err)
	}
	if c.Status.Phase != "Failed" || !strings.Contains(c.Status.Message, "permission denied") {
		t.Fatal(c.Status)
	}
	report := discoveryWithChecks(t, []api.CapabilityCheck{*c})
	mount := findCapability(t, report.Capabilities, "Mount")
	if mount.State != "Verified" || !slices.Equal(verifiedNames(report, mount), []string{"a"}) {
		t.Fatal(mount)
	}
	if p := findCapability(t, report.Capabilities, "Persistence"); p.State != "CheckFailed" {
		t.Fatal(p)
	}
}

func TestRestoreUsesSnapshotMinimum(t *testing.T) {
	for _, tc := range []struct {
		name string
		size any
		want string
	}{{"absent", nil, "1Gi"}, {"smaller", "512Mi", "1Gi"}, {"larger", "4Gi", "4Gi"}, {"bytes", int64(4294967296), "4Gi"}} {
		t.Run(tc.name, func(t *testing.T) {
			c := storageCheck("Snapshot")
			c.Status.Stage, c.Status.SnapshotUID = "RestoreClaim", "snap"
			snap := snapshotObject("VolumeSnapshot")
			snap.SetNamespace(c.Namespace)
			snap.SetName(childMeta(c, "snapshot").Name)
			snap.SetUID(c.Status.SnapshotUID)
			if tc.size != nil {
				snap.Object["status"] = map[string]any{"restoreSize": tc.size}
			}
			cl := testClient(t, snap)
			r := Check{Client: cl, Reader: cl}
			if err := r.restore(t.Context(), c); err != nil {
				t.Fatal(err)
			}
			var pvc core.PersistentVolumeClaim
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(restored(c)), &pvc); err != nil {
				t.Fatal(err)
			}
			if c.Status.Stage != readMarker || pvc.Spec.Resources.Requests.Storage().Cmp(resource.MustParse(tc.want)) != 0 || pvc.Spec.DataSource.Name != snap.GetName() {
				t.Fatalf("stage %s, restore spec %+v", c.Status.Stage, pvc.Spec)
			}
		})
	}
}

type snapshotForbiddenReader struct{ client.Reader }

func (r snapshotForbiddenReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if obj.GetObjectKind().GroupVersionKind().Kind == "VolumeSnapshot" {
		return apierrors.NewForbidden(schema.GroupResource{Group: snapshotGroup, Resource: "volumesnapshots"}, key.Name, errors.New("snapshot access denied"))
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestCleanupAttemptsChildrenAfterSnapshotForbidden(t *testing.T) {
	c := storageCheck("Snapshot")
	c.Status.Stage = "CreateSnapshot"
	fail(c, "Forbidden", "snapshot access denied")
	pvc, dest, pod := volume(c), restored(c), workload(c, "write")
	pvc.UID, dest.UID, pod.UID = "volume", "restore", "writer"
	snap := snapshotObject("VolumeSnapshot")
	owner := childMeta(c, "snapshot")
	snap.SetName(owner.Name)
	snap.SetNamespace(owner.Namespace)
	snap.SetOwnerReferences(owner.OwnerReferences)
	snap.SetUID("snapshot")
	cl := testClient(t, pvc, dest, pod, snap)
	r := Check{Client: cl, Reader: snapshotForbiddenReader{cl}}
	if _, err := r.cleanup(t.Context(), c); !apierrors.IsForbidden(err) {
		t.Fatalf("expected cleanup to retry snapshot access, got %v", err)
	}
	for _, obj := range []client.Object{pvc, dest, pod} {
		if err := cl.Get(t.Context(), client.ObjectKeyFromObject(obj), obj); !apierrors.IsNotFound(err) {
			t.Fatalf("%s still exists: %v", obj.GetName(), err)
		}
	}
	r.Reader = cl
	if _, err := r.cleanup(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(snap), snap); !apierrors.IsNotFound(err) {
		t.Fatalf("snapshot cleanup after access was restored: %v", err)
	}
	result, err := r.cleanup(t.Context(), c)
	if err != nil || !result.IsZero() {
		t.Fatalf("cleanup after access was restored: %+v, %v", result, err)
	}
}

func TestTwoNodePreflightAccountsForRuntimePlacement(t *testing.T) {
	for _, tc := range []struct {
		name               string
		effect             core.TaintEffect
		tolerate, restrict bool
		writer             string
		wantPair           bool
	}{
		{"control-plane", core.TaintEffectNoSchedule, false, false, "", false},
		{"hard-eviction", core.TaintEffectNoExecute, false, false, "", false},
		{"advisory", core.TaintEffectPreferNoSchedule, false, false, "", true},
		{"runtime-tolerates", core.TaintEffectNoSchedule, true, false, "a", true},
		{"runtime-selects-one", core.TaintEffectNoSchedule, true, true, "", false},
		{"unavailable-writer", core.TaintEffectPreferNoSchedule, false, false, "absent", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := storageCheck("Migration")
			c.Status.Stage = resolve
			c.Spec.RuntimeClassName, c.Spec.NodeName = "sandbox", tc.writer
			rc := &node.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "sandbox"}, Scheduling: &node.Scheduling{}}
			if tc.tolerate {
				rc.Scheduling.Tolerations = []core.Toleration{{Key: "dedicated", Operator: core.TolerationOpExists, Effect: tc.effect}}
			}
			if tc.restrict {
				rc.Scheduling.NodeSelector = map[string]string{"pool": "b"}
			}
			objs := []client.Object{rc, &storage.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "workspace", UID: "sc"}}}
			for _, name := range []string{"a", "b"} {
				n := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{core.LabelOSStable: "linux", "pool": name}},
					Status: core.NodeStatus{Conditions: []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}}}}
				if name == "a" {
					n.Spec.Taints = []core.Taint{{Key: "dedicated", Effect: tc.effect}}
				}
				objs = append(objs, n)
			}
			cl := testClient(t, objs...)
			r := Check{Client: cl, Reader: cl}
			if err := r.advance(t.Context(), c, false); err != nil {
				t.Fatal(err)
			}
			if tc.wantPair {
				if c.Status.Stage != provision {
					t.Fatal(c.Status)
				}
			} else if c.Status.Phase != "Inconclusive" || c.Status.Reason != "InsufficientNodes" {
				t.Fatal(c.Status)
			}
		})
	}
}

func TestSharedReportsBlockedPeer(t *testing.T) {
	for _, hostPhase := range []core.PodPhase{core.PodRunning, core.PodFailed} {
		for _, deadline := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deadline=%t", hostPhase, deadline), func(t *testing.T) {
				c := storageCheck("SharedAccess")
				c.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * probeDeadline))
				c.Status.WriterNode = "a"
				host, peer := workload(c, "host"), workload(c, "peer")
				host.Spec.NodeName, peer.Spec.NodeName = "a", "b"
				host.Status.Phase, peer.Status.Phase = hostPhase, core.PodPending
				hostState := core.ContainerState{Running: &core.ContainerStateRunning{}}
				if hostPhase == core.PodFailed {
					hostState = core.ContainerState{Terminated: &core.ContainerStateTerminated{Reason: "Error", ExitCode: 1, StartedAt: c.CreationTimestamp, FinishedAt: metav1.NewTime(c.CreationTimestamp.Add(time.Minute)), Message: "timed out waiting for peer"}}
				}
				host.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: hostState}}
				peer.Status.ContainerStatuses = []core.ContainerStatus{
					{Name: "sidecar", State: core.ContainerState{Running: &core.ContainerStateRunning{}}},
					{Name: "probe", State: core.ContainerState{Waiting: &core.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "registry unavailable"}}},
				}
				cl := testClient(t, host, peer)
				r := Check{Client: cl, Reader: cl}
				if err := r.shared(t.Context(), c, deadline); err != nil {
					t.Fatal(err)
				}
				if c.Status.Reason != "ImagePullBackOff" || !strings.Contains(c.Status.Message, "peer: ImagePullBackOff registry unavailable") || (!deadline && !slices.Equal(c.Status.MountedNodes, []string{"a"})) {
					t.Fatal(c.Status)
				}
				if hostPhase == core.PodFailed && (c.Status.Phase != "Failed" || !strings.Contains(c.Status.Message, "timed out waiting for peer")) {
					t.Fatal(c.Status)
				}
			})
		}
	}
}

func TestAdmittedFSGroupControlsStorageResult(t *testing.T) {
	for _, tc := range []struct {
		name, role string
		actual     *int64
		ok         bool
	}{
		{"same", "read", ptr.To(int64(1234)), true}, {"changed", "application", ptr.To(int64(4321)), false}, {"removed", "peer", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := storageCheck("Application")
			c.Spec.Application = &api.ApplicationProbe{Image: "workload", Command: []string{"pwd"}}
			c.Spec.FSGroup = ptr.To(int64(1234))
			want := workload(c, tc.role)
			p := want.DeepCopy()
			p.UID = "admitted"
			p.Spec.SecurityContext.FSGroup = tc.actual
			if ok := acceptVolumeGroup(c, tc.role, p); ok != tc.ok {
				t.Fatalf("accepted=%v status=%+v", ok, c.Status)
			}
			got := c.Status.AdmittedVolumeGroups[tc.role]
			if got.PodUID != p.UID || !ptr.Equal(got.FSGroup, tc.actual) {
				t.Fatal(got)
			}
			if !tc.ok && (c.Status.Reason != "FSGroupMismatch" || c.Status.Phase != "Failed") {
				t.Fatal(c.Status)
			}
		})
	}
	legacy := finishedCheck("old", "Persistence", "Succeeded", 1)
	legacy.Spec.FSGroup = ptr.To(int64(1234))
	result := findCapability(t, discoveryWithChecks(t, []api.CapabilityCheck{legacy}).Capabilities, "Persistence")
	if result.State != "Inconclusive" || result.VerifiedCount != 0 || result.LastSuccess != "" || result.LastFailure != "" {
		t.Fatal(result)
	}
}

func TestMissingWriterGroupCannotCompleteAfterUpgrade(t *testing.T) {
	c := storageCheck("Persistence")
	c.Spec.FSGroup = ptr.To(int64(1234))
	c.Status.Stage = readMarker
	p := workload(c, "read")
	p.UID = "reader"
	p.Status = core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Reason: "Completed"}}}}}
	cl := testClient(t, p)
	r := Check{Client: cl, Reader: cl}
	if err := r.runPod(t.Context(), c, "read", false); err != nil {
		t.Fatal(err)
	}
	if c.Status.Phase != "Inconclusive" || c.Status.Reason != "MissingFSGroupEvidence" {
		t.Fatal(c.Status)
	}
}

func TestMountedPodWithMismatchedGroupStillReportsMount(t *testing.T) {
	c := storageCheck("Persistence")
	c.Spec.FSGroup = ptr.To(int64(1234))
	p := workload(c, "write")
	p.UID = "writer"
	p.Spec.SecurityContext.FSGroup = ptr.To(int64(4321))
	p.Spec.NodeName = "worker"
	p.CreationTimestamp = metav1.Unix(20, 0)
	p.Status = core.PodStatus{Phase: core.PodRunning, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Running: &core.ContainerStateRunning{}}}}}
	n := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "original", CreationTimestamp: metav1.Unix(10, 0)}}
	cl := testClient(t, p, n)
	r := Check{Client: cl, Reader: cl}
	if err := r.runPod(t.Context(), c, "write", false); err != nil {
		t.Fatal(err)
	}
	if c.Status.Reason != "FSGroupMismatch" || c.Status.ProbeNodes["write"].UID != "original" || !slices.Contains(c.Status.MountedNodes, "worker") {
		t.Fatal(c.Status)
	}
}

func TestReconcilePersistsSharedPeerAdmittedGroup(t *testing.T) {
	c := storageCheck("SharedAccess")
	c.CreationTimestamp = metav1.Now()
	c.Spec.FSGroup = ptr.To(int64(1234))
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	host := workload(c, "host")
	host.UID = "host-pod"
	host.Spec.NodeName = "a"
	c.Status.WriterNode = "a"
	peer := workload(c, "peer")
	peer.UID = "peer-pod"
	peer.Spec.NodeName = "b"
	peer.Spec.SecurityContext.FSGroup = ptr.To(int64(4321))
	cl := testClient(t, c, pvc, host, peer)
	r := Check{Client: cl, Reader: cl}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}); err != nil {
		t.Fatal(err)
	}
	var stored api.CapabilityCheck
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(c), &stored); err != nil {
		t.Fatal(err)
	}
	st := stored.Status
	if st.Reason != "FSGroupMismatch" || ptr.Deref(st.AdmittedVolumeGroups["host"].FSGroup, -1) != 1234 || ptr.Deref(st.AdmittedVolumeGroups["peer"].FSGroup, -1) != 4321 || st.AdmittedVolumeGroups["peer"].PodUID != "peer-pod" {
		t.Fatal(st)
	}
}

func TestApplicationUsesOnlyWorkloadContainerOnFreshPVC(t *testing.T) {
	c := storageCheck("Application")
	c.Status.Stage = provision
	c.Spec.Application = &api.ApplicationProbe{Image: "workload:readonly", Command: []string{"ls", "/workspace"}}
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	cl := testClient(t, pvc)
	r := Check{Client: cl, Reader: cl}
	for range 2 {
		if err := r.advance(t.Context(), c, false); err != nil {
			t.Fatal(err)
		}
	}
	if c.Status.Stage != "RunApplication" {
		t.Fatal(c.Status)
	}
	var pods core.PodList
	if err := cl.List(t.Context(), &pods); err != nil || len(pods.Items) != 1 {
		t.Fatal(err, len(pods.Items))
	}
	p := &pods.Items[0]
	container := p.Spec.Containers[0]
	if p.Name != childMeta(c, "application").Name || container.Image != c.Spec.Application.Image || !slices.Equal(container.Command, c.Spec.Application.Command) || p.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != pvc.Name {
		t.Fatal(p)
	}
	p.Status = core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Reason: "Completed"}}}}}
	if err := cl.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if err := r.advance(t.Context(), c, false); err != nil || c.Status.Phase != "Succeeded" || c.Status.WriterNode != "" {
		t.Fatal(c.Status, err)
	}
}

func TestUpgradeWaitsForOldApplicationWriterRemoval(t *testing.T) {
	c := storageCheck("Application")
	c.Spec.Application = &api.ApplicationProbe{Image: "tenant", Command: []string{"ls"}}
	writer := workload(c, "write")
	writer.Finalizers = []string{"test.kubecan.io/hold"}
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	cl := testClient(t, pvc, writer)
	r := Check{Client: cl, Reader: cl}
	for range 3 {
		if err := r.advance(t.Context(), c, false); err != nil {
			t.Fatal(err)
		}
	}
	if c.Status.Stage != release {
		t.Fatal(c.Status)
	}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(workload(c, "application")), &core.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatal("started application before old writer deletion", err)
	}
}

func TestPendingApplicationPreservesProvisioningError(t *testing.T) {
	c := storageCheck("Application")
	c.Status.Stage = "RunApplication"
	c.CreationTimestamp = metav1.Now()
	c.Spec.Application = &api.ApplicationProbe{Image: "workload", Command: []string{"ls"}}
	p := workload(c, "application")
	p.UID = "app"
	p.Status.Phase = core.PodPending
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	event := &core.Event{ObjectMeta: metav1.ObjectMeta{Namespace: c.Namespace, Name: "backend"}, Type: "Warning", Reason: "ProvisioningFailed", Message: "backend capacity exhausted", InvolvedObject: core.ObjectReference{UID: pvc.UID}}
	cl := testClient(t, c, p, pvc, event)
	r := Check{Client: cl, Reader: cl}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(c), c); err != nil || c.Status.Reason != event.Reason || c.Status.Message != event.Message {
		t.Fatal(c.Status, err)
	}
}

func TestNamedProbeExitsWhileSidecarContinues(t *testing.T) {
	for _, tc := range []struct {
		operation    string
		code         int32
		phase, stage string
	}{
		{"runtime", 0, "Succeeded", execute}, {"runtime", 7, "Failed", execute},
		{"write", 0, "Running", release}, {"read", 0, "Succeeded", readMarker},
	} {
		c := storageCheck("Persistence")
		if tc.operation == "runtime" {
			c.Spec = api.CheckSpec{Type: "Runtime", RuntimeClassName: "runc"}
			c.Status.Stage = execute
		}
		if tc.operation == "read" {
			c.Status.Stage = readMarker
		}
		p := workload(c, tc.operation)
		p.UID = "pod"
		p.Spec.Containers = append(p.Spec.Containers, core.Container{Name: "proxy", Image: "proxy"})
		p.Spec.NodeName = "worker"
		p.CreationTimestamp = metav1.Unix(20, 0)
		p.Status = core.PodStatus{Phase: core.PodRunning, ContainerStatuses: []core.ContainerStatus{
			{Name: "proxy", State: core.ContainerState{Running: &core.ContainerStateRunning{}}},
			{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: tc.code, Reason: "Exited"}}}}}
		n := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "worker-uid", CreationTimestamp: metav1.Unix(10, 0)}}
		cl := testClient(t, p, n)
		r := Check{Client: cl, Reader: cl}
		if err := r.runPod(t.Context(), c, tc.operation, false); err != nil || c.Status.Phase != tc.phase || c.Status.Stage != tc.stage {
			t.Fatal(tc, c.Status, err)
		}
		if tc.code == 0 && c.Status.ProbeNodes[tc.operation].UID != n.UID {
			t.Fatal("completed probe lost its node", c.Status.ProbeNodes)
		}
	}
}

func TestEvictedPodPreservesNamedProbeExit(t *testing.T) {
	p := core.Pod{Status: core.PodStatus{Phase: core.PodFailed, Reason: "Evicted", Message: "node low on ephemeral-storage",
		ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Reason: "Completed", ExitCode: 0}}}}}}
	why, detail := podProgress(&p)
	phase, _ := probePhase(&p)
	if phase != core.PodFailed || why != "Evicted" || !strings.Contains(detail, "ephemeral-storage") || !strings.Contains(detail, "probe exit 0") {
		t.Fatal(phase, why, detail)
	}
}

func TestSharedProbeExitWithRunningSidecars(t *testing.T) {
	for _, code := range []int32{0, 7} {
		c := storageCheck("SharedAccess")
		c.Status.WriterNode = "a"
		host, peer := workload(c, "host"), workload(c, "peer")
		host.Spec.NodeName, peer.Spec.NodeName = "a", "b"
		host.UID, peer.UID = "host-id", "peer-id"
		for _, p := range []*core.Pod{host, peer} {
			p.Spec.Containers = append(p.Spec.Containers, core.Container{Name: "proxy", Image: "proxy"})
			p.Status = core.PodStatus{Phase: core.PodRunning, ContainerStatuses: []core.ContainerStatus{{Name: "proxy", State: core.ContainerState{Running: &core.ContainerStateRunning{}}}, {Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{}}}}}
		}
		host.Status.ContainerStatuses[1].State.Terminated.Message = string(peer.UID)
		peer.Status.ContainerStatuses[1].State.Terminated.Message = string(host.UID)
		peer.Status.ContainerStatuses[1].State.Terminated.ExitCode = code
		cl := testClient(t, host, peer)
		r := Check{Client: cl, Reader: cl}
		if err := r.shared(t.Context(), c, false); err != nil || c.Status.CompletedAt == nil || (c.Status.Phase == "Succeeded") != (code == 0) {
			t.Fatal(code, c.Status, err)
		}
	}
}

func TestSnapshotReaderReportsRestoredClaimWarningThroughTimeout(t *testing.T) {
	c := storageCheck("Snapshot")
	c.Spec.SnapshotClassName = "snapclass"
	c.Status.Stage = readMarker
	c.Status.RestoredClaimUID = "restore-uid"
	c.CreationTimestamp = metav1.Now()
	source, dest := volume(c), restored(c)
	source.UID = c.Status.ClaimUID
	dest.UID = c.Status.RestoredClaimUID
	p := workload(c, "read")
	p.UID = "read"
	p.Status.Phase = core.PodPending
	p.Status.Conditions = []core.PodCondition{{Type: core.PodScheduled, Status: core.ConditionFalse, Reason: "Unschedulable", Message: "PVC pending"}}
	warning := func(name string, claim *core.PersistentVolumeClaim, msg string) *core.Event {
		return &core.Event{ObjectMeta: metav1.ObjectMeta{Namespace: c.Namespace, Name: name}, InvolvedObject: core.ObjectReference{UID: claim.UID}, Type: "Warning", Reason: "ProvisioningFailed", Message: msg}
	}
	stale := warning("old", source, "unrelated source failure")
	event := warning("current", dest, "CSI restore: insufficient capacity")
	cl := testClient(t, c, p, source, dest, stale, event)
	r := Check{Client: cl, Reader: cl}
	step := func() {
		t.Helper()
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(t.Context(), client.ObjectKeyFromObject(c), c); err != nil {
			t.Fatal(err)
		}
	}
	step()
	if c.Status.Reason != event.Reason || c.Status.Message != event.Message {
		t.Fatal(c.Status)
	}
	if err := cl.Delete(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	step()
	c.CreationTimestamp = metav1.NewTime(time.Now().Add(-probeDeadline - time.Minute))
	if err := cl.Update(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	step()
	if c.Status.Reason != "DeadlineExceeded" || !strings.Contains(c.Status.Message, event.Message) || strings.Contains(c.Status.Message, stale.Message) {
		t.Fatal(c.Status)
	}
}

func TestDeadlineReadsNewestLiveRestoreFailure(t *testing.T) {
	c := storageCheck("Snapshot")
	c.Status.Stage = readMarker
	c.Status.RestoredClaimUID = "dest"
	c.CreationTimestamp = metav1.NewTime(time.Now().Add(-probeDeadline - time.Minute))
	dest := restored(c)
	dest.UID = "dest"
	dest.Status.Phase = core.ClaimBound
	p := workload(c, "read")
	p.UID = "pod"
	p.Status.Phase = core.PodPending
	p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Waiting: &core.ContainerStateWaiting{Reason: "PodInitializing"}}}}
	old := &core.Event{ObjectMeta: metav1.ObjectMeta{Name: "provision", Namespace: c.Namespace, CreationTimestamp: metav1.Unix(100, 0)}, Type: "Warning", Reason: "ProvisioningFailed", Message: "old restore error", InvolvedObject: core.ObjectReference{UID: dest.UID}}
	mount := old.DeepCopy()
	mount.Name = "mount"
	mount.InvolvedObject.UID = p.UID
	mount.Reason = "FailedMount"
	mount.Message = "mount permission denied"
	mount.LastTimestamp = metav1.Unix(200, 0)
	cl := testClient(t, c, dest, p, old, mount)
	r := Check{Client: cl, Reader: cl}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(c), c); err != nil || c.Status.Reason != "DeadlineExceeded" || !strings.Contains(c.Status.Message, mount.Message) || strings.Contains(c.Status.Message, old.Message) {
		t.Fatal(c.Status, err)
	}
}

func TestSharedCompletionRequiresMatchingPodUIDs(t *testing.T) {
	for _, tc := range []struct{ name, peerReceipt, previous, want string }{
		{"current pair", "host-uid", "", sharedExchangeVerified},
		{"stale receipt", "old-host", "", "SharedExchangeUnconfirmed"},
		{"legacy exit", "", "", "SharedExchangeUnconfirmed"},
		{"replaced pod", "host-uid", "previous-peer", "SharedProbeChanged"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := storageCheck("SharedAccess")
			c.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * probeDeadline))
			if tc.previous != "" {
				c.Status.ProbeNodes = map[string]api.ProbeNode{"peer": {PodUID: types.UID(tc.previous)}}
			}
			pvc := volume(c)
			pvc.UID = c.Status.ClaimUID
			host, peer := workload(c, "host"), workload(c, "peer")
			host.UID, host.Spec.NodeName = "host-uid", "a"
			peer.UID, peer.Spec.NodeName = "peer-uid", "b"
			for _, p := range []*core.Pod{host, peer} {
				if env := p.Spec.Containers[0].Env; len(env) != 1 || env[0].ValueFrom.FieldRef.FieldPath != "metadata.uid" {
					t.Fatal("pod UID injection", env)
				}
				p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{FinishedAt: metav1.NewTime(c.CreationTimestamp.Add(time.Minute))}}}}
			}
			host.Status.ContainerStatuses[0].State.Terminated.Message = string(peer.UID)
			peer.Status.ContainerStatuses[0].State.Terminated.Message = tc.peerReceipt
			cl := testClient(t, c, pvc, host, peer)
			r := Check{Client: cl, Reader: cl}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
			if _, err := r.Reconcile(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil || c.Status.Reason != tc.want || (c.Status.Phase == "Succeeded") != (tc.want == sharedExchangeVerified) {
				t.Fatal(c.Status, err)
			}
		})
	}
}

func TestPendingSharedParticipantCannotBeReplaced(t *testing.T) {
	c := storageCheck("SharedAccess")
	host := workload(c, "host")
	host.UID = "original"
	cl := testClient(t, host)
	r := Check{Client: cl, Reader: cl}
	if err := r.shared(t.Context(), c, false); err != nil || c.Status.SharedPods["host"] != host.UID {
		t.Fatal(c.Status, err)
	}
	// Simulate upgrading a check that recorded admission before its Pod started.
	c.Status.SharedPods = nil
	c.Status.AdmittedVolumeGroups = map[string]api.AdmittedVolumeGroup{"host": {PodUID: host.UID}}
	if err := cl.Delete(t.Context(), host); err != nil {
		t.Fatal(err)
	}
	if err := r.shared(t.Context(), c, false); err != nil || c.Status.Phase != "Inconclusive" || c.Status.Reason != "SharedProbeChanged" {
		t.Fatal(c.Status, err)
	}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(host), host); !apierrors.IsNotFound(err) {
		t.Fatal("missing pinned host was recreated", err)
	}
}

func TestSharedAccessRejectsAdmittedRWO(t *testing.T) {
	for _, stage := range []string{provision, writeMarker} {
		c := storageCheck("SharedAccess")
		c.Status.Stage = stage
		c.CreationTimestamp = metav1.Now()
		pvc := volume(c)
		pvc.UID = c.Status.ClaimUID
		pvc.Spec.AccessModes = []core.PersistentVolumeAccessMode{core.ReadWriteOnce}
		cl := testClient(t, c, pvc)
		r := Check{Client: cl, Reader: cl}
		if err := r.advance(t.Context(), c, false); err != nil {
			t.Fatal(err)
		}
		if c.Status.Phase != "Inconclusive" || c.Status.Reason != "AccessModeMismatch" {
			t.Fatal(c.Status)
		}
		var pods core.PodList
		if err := cl.List(t.Context(), &pods); err != nil || len(pods.Items) != 0 {
			t.Fatal(err, pods.Items)
		}
	}
}

func TestExpansionReportsCSIWarningWhileWaitingAndAtDeadline(t *testing.T) {
	c := storageCheck("Expansion")
	c.Status.Stage = "ExpandClaim"
	target := resource.MustParse("2Gi")
	c.Status.ExpansionTarget = &target
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	pvc.Spec.VolumeName = "pv"
	pvc.Spec.Resources.Requests[core.ResourceStorage] = target
	pv := &core.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: core.PersistentVolumeSpec{ClaimRef: &core.ObjectReference{UID: pvc.UID}, Capacity: core.ResourceList{core.ResourceStorage: resource.MustParse("1Gi")}}}
	event := &core.Event{ObjectMeta: metav1.ObjectMeta{Namespace: c.Namespace, Name: "resize"}, Type: "Warning", Reason: "VolumeResizeFailed", Message: "backend quota exceeded", InvolvedObject: core.ObjectReference{UID: pvc.UID}}
	irrelevant := event.DeepCopy()
	irrelevant.Name = "other"
	irrelevant.Reason = "ProvisioningFailed"
	irrelevant.Message = "stale provisioning problem"
	irrelevant.LastTimestamp = metav1.Now()
	cl := testClient(t, pvc, pv, event, irrelevant)
	r := Check{Client: cl, Reader: cl}
	if err := r.advance(t.Context(), c, false); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if c.Status.Reason != "ResizeWarning" || !strings.Contains(c.Status.Message, event.Message) {
			t.Fatal(c.Status)
		}
		c.Status.Message = ""
		r.refreshDeadlineEvidence(t.Context(), c)
	}
}
