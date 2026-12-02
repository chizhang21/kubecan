package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	networking "k8s.io/api/networking/v1"
	node "k8s.io/api/node/v1"
	storage "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func testClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	for _, install := range []func(*runtime.Scheme) error{api.AddToScheme, core.AddToScheme, networking.AddToScheme, node.AddToScheme, storage.AddToScheme} {
		if err := install(s); err != nil {
			t.Fatal(err)
		}
	}
	return fake.NewClientBuilder().WithScheme(s).
		WithIndex(&core.Event{}, "type", func(o client.Object) []string { return []string{o.(*core.Event).Type} }).
		WithIndex(&core.Event{}, "involvedObject.uid", func(o client.Object) []string { return []string{string(o.(*core.Event).InvolvedObject.UID)} }).
		WithStatusSubresource(&api.CapabilityCheck{}, &api.CapabilityDiscovery{}).WithObjects(objects...).Build()
}

func TestDiscoveryDistinguishesMissingHandlerEvidenceFromZero(t *testing.T) {
	ctx := context.Background()
	rc := &node.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "kata"}, Handler: "kata"}
	sc := &storage.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "work", Annotations: map[string]string{"storageclass.kubernetes.io/is-default-class": "true"}}, Provisioner: "csi.example"}
	client := testClient(t, rc, sc, &storage.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: "csi.example"}})
	r := Discovery{Client: client, Reader: client}
	inventory, err := r.runtimes(ctx, nil)
	if err != nil || len(inventory) != 1 || inventory[0].ReportedNodes != nil {
		t.Fatalf("no node evidence: %+v %v", inventory, err)
	}
	nodes := []core.Node{{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "current-a"}, Status: core.NodeStatus{RuntimeHandlers: []core.NodeRuntimeHandler{{Name: "runc"}}}}}
	inventory, err = r.runtimes(ctx, nodes)
	if err != nil || ptr.Deref(inventory[0].ReportedNodes, -1) != 0 {
		t.Fatalf("observed nodes: %+v %v", inventory, err)
	}
	store, err := r.storage(ctx, nodes)
	if err != nil || !store.Classes[0].Default || ptr.Deref(store.Classes[0].RegisteredNodes, -1) != 0 {
		t.Fatalf("unregistered driver: %+v %v", store, err)
	}
	if err := client.Create(ctx, &storage.CSINode{ObjectMeta: metav1.ObjectMeta{Name: "a", OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: "a", UID: "current-a"}}}, Spec: storage.CSINodeSpec{Drivers: []storage.CSINodeDriver{{Name: "csi.example", NodeID: "a"}}}}); err != nil {
		t.Fatal(err)
	}
	store, err = r.storage(ctx, nodes)
	if err != nil || ptr.Deref(store.Classes[0].RegisteredNodes, -1) != 1 {
		t.Fatalf("registered driver: %+v %v", store, err)
	}
	nodes[0].UID = "replacement"
	store, err = r.storage(ctx, nodes)
	if err != nil || ptr.Deref(store.Classes[0].RegisteredNodes, -1) != 0 || len(store.NodeDrivers["a"]) != 0 {
		t.Fatal("replacement inherited stale CSI registration", store, err)
	}

}

func TestReleasingWriterWaitsForDeletionAndKeepsClaim(t *testing.T) {
	ctx := context.Background()
	check := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "workspace", UID: "check-uid", CreationTimestamp: metav1.Now()},
		Spec: api.CheckSpec{Type: "Storage", StorageClassName: "local"}, Status: api.CheckStatus{Phase: "Running", Stage: release, ClaimUID: "original", ProbeImage: "kubecan:test"}}
	writer := workload(check, "write")
	writer.UID = "writer-uid"
	writer.Finalizers = []string{"test.kubecan.io/hold"}
	pvc := volume(check)
	pvc.UID = check.Status.ClaimUID
	cl := testClient(t, check, writer, pvc)
	r := Check{Client: cl, Reader: cl, Image: check.Status.ProbeImage}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(check)}
	step := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	step()
	step()
	if err := cl.Get(ctx, client.ObjectKeyFromObject(workload(check, "read")), &core.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("reader started before writer deletion: %v", err)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(writer), writer); err != nil {
		t.Fatal(err)
	}
	writer.Finalizers = nil
	if err := cl.Update(ctx, writer); err != nil {
		t.Fatal(err)
	}
	step()
	if err := cl.Delete(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	pvc = volume(check)
	pvc.UID = types.UID("replacement")
	if err := cl.Create(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	step()
	if err := cl.Get(ctx, req.NamespacedName, check); err != nil {
		t.Fatal(err)
	}
	if check.Status.Phase != "Failed" || check.Status.Reason != "ClaimChanged" {
		t.Fatalf("accepted replaced PVC: %+v", check.Status)
	}
}

func TestCleanupLeavesForeignPod(t *testing.T) {
	check := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "test", UID: "check-uid"}}
	pod := workload(check, "runtime")
	pod.OwnerReferences = nil
	cl := testClient(t, pod)
	r := Check{Client: cl, Reader: cl}
	if _, err := r.remove(context.Background(), check, "runtime"); !errors.Is(err, errForeignResource) {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(pod), &core.Pod{}); err != nil {
		t.Fatal(err)
	}
}

func TestDeadlinePreservesClusterReason(t *testing.T) {
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "old", Namespace: "test", CreationTimestamp: metav1.NewTime(time.Now().Add(-10 * time.Minute))},
		Status: api.CheckStatus{Phase: "Running", Stage: execute, Reason: "Unschedulable", Message: "no matching nodes"}}
	cl := testClient(t, c)
	r := Check{Client: cl, Reader: cl}
	key := client.ObjectKeyFromObject(c)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), key, c); err != nil {
		t.Fatal(err)
	}
	if c.Status.Phase != "Failed" || c.Status.Message != "Timed out at RunProbe. Unschedulable no matching nodes" {
		t.Fatalf("missing reason: %+v", c.Status)
	}
}

func TestExpansionWaitsForPVAndPVCCapacityAndFilesystem(t *testing.T) {
	ctx := context.Background()
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "expand", UID: "check-uid"}, Spec: api.CheckSpec{Type: "Storage", StorageTest: "Expansion", StorageClassName: "expandable"}, Status: api.CheckStatus{Phase: "Running", Stage: "PlanExpansion", ClaimUID: "claim-uid", ProbeImage: "kubecan:test", FilesystemBytesBefore: 100}}
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	pvc.Spec.VolumeName = "pv"
	pvc.Spec.Resources.Requests[core.ResourceStorage] = resource.MustParse("4Gi")
	pvc.Status = core.PersistentVolumeClaimStatus{Phase: core.ClaimBound, Capacity: core.ResourceList{core.ResourceStorage: resource.MustParse("4Gi")}}
	pv := &core.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: core.PersistentVolumeSpec{Capacity: pvc.Status.Capacity.DeepCopy(), ClaimRef: &core.ObjectReference{UID: pvc.UID}}}
	cl := testClient(t, pvc, pv)
	r := Check{Client: cl, Reader: cl}

	step := func() {
		t.Helper()
		if err := r.advance(ctx, c, false); err != nil {
			t.Fatal(err)
		}
	}
	step()
	if c.Status.ExpansionTarget == nil || c.Status.ExpansionTarget.String() != "5Gi" {
		t.Fatal(c.Status)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(pvc), pvc); err != nil || pvc.Spec.Resources.Requests.Storage().String() != "4Gi" {
		t.Fatalf("changed claim before target was persisted: %v, %v", pvc.Spec.Resources.Requests, err)
	}
	step()
	step() // retry after PVC patch
	if c.Status.ExpansionTarget.String() != "5Gi" {
		t.Fatal("retry moved target")
	}
	if c.Status.Stage != "ExpandClaim" || c.Status.Reason != "Resizing" {
		t.Fatal(c.Status)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(pvc), pvc); err != nil {
		t.Fatal(err)
	}
	if got := pvc.Spec.Resources.Requests.Storage(); got.Cmp(resource.MustParse("5Gi")) != 0 {
		t.Fatalf("PVC resize request = %s, want 5Gi", got)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(pv), pv); err != nil {
		t.Fatal(err)
	}
	pv.Spec.Capacity[core.ResourceStorage] = resource.MustParse("5Gi")
	if err := cl.Update(ctx, pv); err != nil {
		t.Fatal(err)
	}
	step()
	if c.Status.Stage != readMarker {
		t.Fatal(c.Status)
	}

	reader := workload(c, "read")
	reader.Spec.NodeName = "worker"
	reader.Status = core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 0, Message: "200"}}}}}
	if err := cl.Create(ctx, reader); err != nil {
		t.Fatal(err)
	}
	step()
	if c.Status.Phase != "Running" || c.Status.CompletedAt != nil || c.Status.FilesystemBytesAfter != 200 {
		t.Fatal(c.Status)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(pvc), pvc); err != nil {
		t.Fatal(err)
	}
	pvc.Status.Capacity[core.ResourceStorage] = resource.MustParse("5Gi")
	if err := cl.Status().Update(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	step()
	if c.Status.Phase != "Succeeded" || c.Status.CompletedAt == nil {
		t.Fatal(c.Status)
	}
}

func TestExpansionRecoversLegacyTargetAndAccountsForOverprovisioning(t *testing.T) {
	for _, tc := range []struct {
		name, stage, request, volume, capacity, want string
		legacy                                       bool
	}{
		{"legacy-resizing", "ExpandClaim", "2Gi", "1Gi", "1Gi", "2Gi", true},
		{"legacy-after-patch", "ExpandClaim", "2Gi", "1Gi", "1Gi", "2Gi", false},
		{"new-admitted-2", "PlanExpansion", "2Gi", "2Gi", "2Gi", "3Gi", false},
		{"legacy-reader", readMarker, "2Gi", "2Gi", "2Gi", "2Gi", true},
		{"legacy-ambiguous", readMarker, "4Gi", "4Gi", "4Gi", "", true},
		{"rounded-PV", "ExpandClaim", "4Gi", "6Gi", "4Gi", "7Gi", false},
		{"larger-PVC-status", "ExpandClaim", "1Gi", "1Gi", "3Gi", "4Gi", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := storageCheck("Expansion")
			c.Status.Stage = tc.stage
			if tc.legacy && tc.stage == "ExpandClaim" {
				c.Status.Reason = "Resizing"
				c.Status.Message = "Waiting for PV capacity to reach 2Gi"
			}
			pvc := volume(c)
			pvc.UID = c.Status.ClaimUID
			pvc.Spec.VolumeName = "pv"
			pvc.Spec.Resources.Requests[core.ResourceStorage] = resource.MustParse(tc.request)
			pvc.Status = core.PersistentVolumeClaimStatus{Phase: core.ClaimBound, Capacity: core.ResourceList{core.ResourceStorage: resource.MustParse(tc.capacity)}}
			pv := &core.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: core.PersistentVolumeSpec{ClaimRef: &core.ObjectReference{UID: pvc.UID}, Capacity: core.ResourceList{core.ResourceStorage: resource.MustParse(tc.volume)}}}
			cl := testClient(t, pvc, pv)
			r := Check{Client: cl, Reader: cl}
			if err := r.advance(t.Context(), c, false); err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if c.Status.Phase != "Inconclusive" {
					t.Fatal(c.Status)
				}
				return
			}
			if c.Status.ExpansionTarget == nil || c.Status.ExpansionTarget.String() != tc.want {
				t.Fatal(c.Status)
			}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(pvc), pvc); err != nil || pvc.Spec.Resources.Requests.Storage().String() != tc.request {
				t.Fatal("unexpected PVC write", err)
			}
		})
	}
}

func TestRuntimeWorkloadUsesRequestedImageAndRuntime(t *testing.T) {
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "custom", Namespace: "team", UID: "attempt", CreationTimestamp: metav1.Now()}, Spec: api.CheckSpec{Type: "Runtime", RuntimeClassName: "sandbox", RuntimeProbe: &api.RuntimeProbe{ApplicationProbe: api.ApplicationProbe{Image: "workload:1", Command: []string{"tool", "verify"}}, Resources: &api.ProbeResources{Limits: core.ResourceList{core.ResourceMemory: resource.MustParse("512Mi")}}}}}
	rc := &node.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "sandbox", UID: "runtime-uid"}, Handler: "kata"}
	cl := testClient(t, c, rc, &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "node-uid", CreationTimestamp: metav1.Unix(1, 0)}})
	r := Check{Client: cl, Reader: cl, Image: "builtin"}
	ctx := t.Context()
	key := client.ObjectKeyFromObject(c)
	step := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	step()
	step()
	var pod core.Pod
	if err := cl.Get(ctx, client.ObjectKeyFromObject(workload(c, "runtime")), &pod); err != nil {
		t.Fatal(err)
	}
	ct := pod.Spec.Containers[0]
	if ct.Image != "workload:1" || !slices.Equal(ct.Command, []string{"tool", "verify"}) || len(ct.Args) != 0 || ptr.Deref(pod.Spec.RuntimeClassName, "") != "sandbox" || ct.Resources.Limits.Memory().String() != "512Mi" || pod.Spec.Volumes[0].EmptyDir == nil || ct.VolumeMounts[0].MountPath != "/tmp" {
		t.Fatal(pod.Spec)
	}
	pod.Spec.NodeName = "worker"
	if err := cl.Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions = []core.PodCondition{{Type: core.PodScheduled, Status: core.ConditionTrue, LastTransitionTime: metav1.Now()}}
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Reason: "Completed"}}}}
	if err := cl.Status().Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	step()
	if err := cl.Get(ctx, key, c); err != nil || c.Status.Phase != "Succeeded" || c.Status.RuntimeClassUID != "runtime-uid" || c.Status.ProbeImage != "workload:1" || len(c.Status.MountedNodes) != 0 || c.Status.ProbeNodes["workload"].UID != "node-uid" {
		t.Fatal(c.Status, err)
	}
}

func TestRuntimeCommandRequiresAdmittedExplicitResources(t *testing.T) {
	c := &api.CapabilityCheck{Spec: api.CheckSpec{Type: "Runtime", RuntimeClassName: "kata", RuntimeProbe: &api.RuntimeProbe{ApplicationProbe: api.ApplicationProbe{Image: "tenant", Command: []string{"check"}}, Resources: &api.ProbeResources{Limits: core.ResourceList{core.ResourceMemory: resource.MustParse("64Mi")}}}}}
	want := workload(c, "runtime")
	p := want.DeepCopy()
	p.Spec.Containers[0].Resources.Requests = core.ResourceList{core.ResourceCPU: resource.MustParse("10m")}
	if !matchesProbe(p, want, c.Spec.RuntimeProbe) {
		t.Fatal("namespace default rejected")
	}
	p.Spec.Containers[0].Resources.Limits[core.ResourceMemory] = resource.MustParse("1Gi")
	if matchesProbe(p, want, c.Spec.RuntimeProbe) {
		t.Fatal("admitted memory limit differs from workload")
	}
}

func TestDiscoveryQueuesOnlyReportChanges(t *testing.T) {
	events := checkReportEvents()
	running := storageCheck("Persistence")
	waiting := running.DeepCopy()
	waiting.Status.Reason = "WaitingForVolume"
	finished := waiting.DeepCopy()
	now := metav1.Now()
	finished.Status.CompletedAt = &now
	finished.Status.Phase = "Succeeded"
	removing := finished.DeepCopy()
	removing.DeletionTimestamp = &now
	oldObject := finished.DeepCopy()
	oldObject.Spec.Type = "ObjectStorage"
	cleanObject := oldObject.DeepCopy()
	cleanObject.Status.Message = "Object cleanup finished"
	replacement := oldObject.DeepCopy()
	replacement.UID = "new-check"
	for _, tc := range []struct {
		old, current *api.CapabilityCheck
		want         bool
	}{
		{running, waiting, false}, {waiting, finished, true}, {finished, removing, true}, {oldObject, cleanObject, false}, {finished, replacement, true},
	} {
		if got := events.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.current}); got != tc.want {
			t.Fatal(tc.old.Status, tc.current.Status, got)
		}
	}
	if events.Create(event.CreateEvent{Object: running}) || !events.Create(event.CreateEvent{Object: finished}) || !events.Delete(event.DeleteEvent{Object: finished}) || events.Delete(event.DeleteEvent{Object: running}) {
		t.Fatal("incorrect history membership on create/delete")
	}
}

func TestDiscoveryReadsNodeInventoryOnce(t *testing.T) {
	root := &api.CapabilityDiscovery{ObjectMeta: metav1.ObjectMeta{Name: reportName, UID: "root"}}
	cl := testClient(t, root)
	lists := 0
	cached := interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*core.NodeList); ok {
				lists++
			}
			return cl.List(ctx, list, opts...)
		},
	})
	r := Discovery{Client: cached, Reader: cl}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: reportName}}); err != nil || lists != 1 {
		t.Fatalf("node lists=%d err=%v", lists, err)
	}
}
