package controller

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"github.com/chizhang21/kubecan/internal/probe"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestObjectProbeLifecycleAndIdentity(t *testing.T) {
	for _, changed := range []bool{false, true} {
		c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "bucket", Namespace: "agent", UID: "uid", CreationTimestamp: metav1.Now()}, Spec: api.CheckSpec{Type: "ObjectStorage", ObjectStorage: &api.ObjectStorageCheck{Region: "us-east-1", Bucket: "bucket", ServiceAccountName: "tenant"}}}
		cl := testClient(t, c)
		r := Check{Client: cl, Reader: cl, Image: "probe"}
		key := client.ObjectKeyFromObject(c)
		step := func() {
			t.Helper()
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			if err := cl.Get(t.Context(), key, c); err != nil {
				t.Fatal(err)
			}
		}
		step()
		step()
		step()
		step()
		p := objectPod(c, "object")
		if err := cl.Get(t.Context(), client.ObjectKeyFromObject(p), p); err != nil {
			t.Fatal(err)
		}
		if !hasObjectFinalizer(c) || p.Spec.ServiceAccountName != "tenant" || *p.Spec.AutomountServiceAccountToken {
			t.Fatal(c, p.Spec)
		}
		if changed {
			p.Spec.ServiceAccountName = "other"
			if err := cl.Update(t.Context(), p); err != nil {
				t.Fatal(err)
			}
		}
		rec := api.ObjectStorageResult{Write: "Succeeded", Read: "Succeeded", Delete: "Succeeded", Key: "kubecan-uid", ETag: "etag"}
		data, _ := json.Marshal(rec)
		p.Status = core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: string(data)}}}}}
		if err := cl.Status().Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		step()
		if changed {
			if c.Status.Reason != "WorkloadIdentityChanged" {
				t.Fatal(c.Status)
			}
			continue
		}
		if c.Status.Phase != "Succeeded" || c.Status.ObjectStorage.Key != "kubecan-uid" {
			t.Fatal(c.Status)
		}
		step()
		if hasObjectFinalizer(c) {
			t.Fatal(c.Finalizers)
		}
	}
}

func TestLongKeyReceiptLifecycle(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "check", Namespace: "team", UID: "uid", CreationTimestamp: metav1.Now(), Finalizers: []string{objectFinalizer}},
			Spec:   api.CheckSpec{Type: "ObjectStorage", ObjectStorage: &api.ObjectStorageCheck{Bucket: "bucket", Prefix: strings.Repeat("&", 900), ServiceAccountName: "sa"}},
			Status: api.CheckStatus{Phase: "Running", Stage: objectStage, ObjectProbeUID: "writer", ProbeImage: "current"}}
		if legacy {
			c.Status.ProbeImage = "previous"
		}
		key := probe.ObjectKey(c.Spec.ObjectStorage.Prefix, string(c.UID))
		result := api.ObjectStorageResult{Key: key, Write: "Succeeded", Read: "Succeeded", Delete: "Succeeded", ETag: "etag"}
		message, err := probe.EncodeObjectReceipt(result)
		if err != nil {
			t.Fatal(err)
		}
		if legacy {
			old, err := json.Marshal(result)
			if err != nil || len(old) <= 4096 {
				t.Fatal("invalid fixture", err)
			}
			message = old[len(old)-4096:]
		}
		terminated := func(message []byte) core.PodStatus {
			return core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: string(message)}}}}}
		}
		writer := objectPod(c, "object")
		writer.UID = "writer"
		writer.Status = terminated(message)
		cl := testClient(t, c, writer)
		r := Check{Client: cl, Reader: cl, Image: "current"}
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
		step := func() {
			t.Helper()
			if _, err := r.Reconcile(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil {
				t.Fatal(err)
			}
		}
		step()
		if legacy {
			if c.Status.Reason != "MissingObjectReceipt" || !hasObjectFinalizer(c) {
				t.Fatal(c.Status)
			}
			old := objectPod(c, "object-cleanup")
			old.Status = terminated(message)
			if err := cl.Create(t.Context(), old); err != nil {
				t.Fatal(err)
			}
			step() // remove the old writer, never reissue its PUT
			step() // retire the unreadable old recovery Pod
			step() // create the current recovery Pod
			p := &core.Pod{}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(old), p); err != nil {
				t.Fatal(err)
			}
			if !hasObjectFinalizer(c) || p.Spec.Containers[0].Image != "current" || p.Spec.Containers[0].Args[1] != "object-cleanup" {
				t.Fatal(c.Status, p.Spec)
			}
			message, err = probe.EncodeObjectReceipt(api.ObjectStorageResult{Key: key, Delete: "Succeeded"})
			if err != nil {
				t.Fatal(err)
			}
			p.Status = terminated(message)
			if err := cl.Status().Update(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			step()
		} else if c.Status.Phase != "Succeeded" {
			t.Fatal(c.Status)
		}
		step()
		if hasObjectFinalizer(c) || c.Status.ObjectStorage == nil || c.Status.ObjectStorage.Key != key || c.Status.ObjectStorage.Delete != "Succeeded" {
			t.Fatal(c.Finalizers, c.Status)
		}
	}
}

func TestLostOriginalObjectWriterDoesNotStartAnotherWrite(t *testing.T) {
	ctx := t.Context()
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "bucket", Namespace: "agent", UID: "uid", CreationTimestamp: metav1.Now(), Finalizers: []string{objectFinalizer}}, Spec: api.CheckSpec{Type: "ObjectStorage", ObjectStorage: &api.ObjectStorageCheck{Region: "us-east-1", Bucket: "bucket", ServiceAccountName: "tenant"}}, Status: api.CheckStatus{Phase: "Running", Stage: objectStage, ProbeImage: "builtin", ObjectProbeUID: "original"}}
	cl := testClient(t, c)
	r := Check{Client: cl, Reader: cl}
	key := client.ObjectKeyFromObject(c)
	for i := 0; i < 2; i++ {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Get(ctx, key, c); err != nil || c.Status.Phase != "Inconclusive" || c.Status.Reason != "ObjectProbeChanged" || !hasObjectFinalizer(c) {
		t.Fatal(c.Status, err)
	}
	var list core.PodList
	if err := cl.List(ctx, &list); err != nil || len(list.Items) != 1 || list.Items[0].Name != childMeta(c, "object-cleanup").Name {
		t.Fatal(list, err)
	}
}

func TestUpgradeConsumesAcknowledgedCleanupFromPinnedImage(t *testing.T) {
	now := metav1.Now()
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "check", Namespace: "team", UID: "uid", Finalizers: []string{objectFinalizer}},
		Spec:   api.CheckSpec{Type: "ObjectStorage", ObjectStorage: &api.ObjectStorageCheck{Bucket: "bucket", ServiceAccountName: "sa"}},
		Status: api.CheckStatus{Stage: objectStage, Phase: "Inconclusive", CompletedAt: &now, ProbeImage: "previous"}}
	p := objectPod(c, "object-cleanup")
	p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: `{"key":"kubecan-uid","delete":"Succeeded"}`}}}}
	cl := testClient(t, c, p)
	r := Check{Client: cl, Reader: cl, Image: "current"}
	key := client.ObjectKeyFromObject(c)
	for range 2 {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(t.Context(), key, c); err != nil {
			t.Fatal(err)
		}
	}
	if hasObjectFinalizer(c) || c.Status.ObjectStorage == nil || c.Status.ObjectStorage.Delete != "Succeeded" {
		t.Fatal(c.Finalizers, c.Status)
	}
}

func TestInvalidBucketFinalizerWaitsForBackendConfirmation(t *testing.T) {
	now := metav1.Now()
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "team", UID: "uid", Finalizers: []string{objectFinalizer}}, Spec: api.CheckSpec{Type: "ObjectStorage", ObjectStorage: &api.ObjectStorageCheck{Bucket: "a-.b", ServiceAccountName: "app"}}, Status: api.CheckStatus{ProbeImage: "previous", Phase: "Inconclusive", Reason: "ObjectWriteUnconfirmed", Stage: objectStage, CompletedAt: &now, ObjectStorage: &api.ObjectStorageResult{Key: "kubecan-uid", Write: "Unknown", Delete: "Unknown"}}}
	old := objectPod(c, "object-cleanup")
	// A recovery attempt from an intermediate release may never have started.
	old.Spec.Containers[0].Image = "intermediate"
	old.Status = core.PodStatus{Phase: core.PodPending, ContainerStatuses: []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Waiting: &core.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}}
	cl := testClient(t, c, old)
	r := Check{Client: cl, Reader: cl, Image: "current"}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
	step := func() {
		t.Helper()
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil {
			t.Fatal(err)
		}
	}
	step()
	step()
	p := &core.Pod{}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(old), p); err != nil {
		t.Fatal(err)
	}
	if !hasObjectFinalizer(c) || p.Spec.Containers[0].Image != "current" {
		t.Fatal(c.Status, p.Spec)
	}
	p.Status.ContainerStatuses = []core.ContainerStatus{{Name: "probe", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: `{"key":"kubecan-uid","delete":"Succeeded"}`}}}}
	if err := cl.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	step()
	step()
	if hasObjectFinalizer(c) || c.Status.ObjectStorage.Write != "Unknown" || c.Status.ObjectStorage.Delete != "Succeeded" {
		t.Fatal(c.Status)
	}
}

func TestBlockedObjectCleanupReportsPodReason(t *testing.T) {
	now := metav1.Now()
	c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "team", UID: "uid", Finalizers: []string{objectFinalizer}}, Spec: api.CheckSpec{Type: "ObjectStorage", ObjectStorage: &api.ObjectStorageCheck{Bucket: "bucket"}}, Status: api.CheckStatus{Phase: "Failed", Stage: objectStage, CompletedAt: &now, ObjectStorage: &api.ObjectStorageResult{Key: "kubecan-uid", ETag: "original", Delete: "Unknown"}}}
	p := objectPod(c, "object-cleanup")
	p.Status = core.PodStatus{Phase: core.PodPending, Conditions: []core.PodCondition{{Type: core.PodScheduled, Status: core.ConditionFalse, Reason: "Unschedulable", Message: "insufficient memory"}}}
	cl := testClient(t, c, p)
	r := Check{Client: cl, Reader: cl}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil {
		t.Fatal(err)
	}
	res := c.Status.ObjectStorage
	if !hasObjectFinalizer(c) || res.ETag != "original" || res.Delete != "Unknown" || res.Reason != "Cleanup Pod: Unschedulable insufficient memory" {
		t.Fatal(c.Status)
	}
	p.Status.Phase = core.PodRunning
	p.Status.Conditions = nil
	p.Status.ContainerStatuses = []core.ContainerStatus{
		{Name: "sidecar", State: core.ContainerState{Running: &core.ContainerStateRunning{}}},
		{Name: "probe", State: core.ContainerState{Waiting: &core.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "registry unavailable"}}},
	}
	if err := cl.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil || c.Status.ObjectStorage.Reason != "Cleanup Pod: ImagePullBackOff registry unavailable" {
		t.Fatal(c.Status, err)
	}
}

func TestObjectCleanupReportsLostPodPermissions(t *testing.T) {
	for _, verb := range []string{"get", "delete"} {
		now := metav1.Now()
		c := &api.CapabilityCheck{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "team", UID: "uid", Finalizers: []string{objectFinalizer}}, Spec: api.CheckSpec{Type: "ObjectStorage", ObjectStorage: &api.ObjectStorageCheck{Bucket: "bucket"}}, Status: api.CheckStatus{Phase: "Failed", Stage: objectStage, CompletedAt: &now, ObjectProbeUID: "writer", ObjectStorage: &api.ObjectStorageResult{Key: "kubecan-uid", ETag: "receipt", Delete: "Unknown"}}}
		writer := objectPod(c, "object")
		writer.UID = "writer"
		cl := testClient(t, c, writer)
		failure := apierrors.NewForbidden(core.Resource("pods"), writer.Name, errors.New("permission revoked"))
		wrapped := interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, cc client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, pod := obj.(*core.Pod); pod && verb == "get" {
					return failure
				}
				return cc.Get(ctx, key, obj, opts...)
			},
			Delete: func(ctx context.Context, cc client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				return failure
			},
		})
		r := Check{Client: wrapped, Reader: wrapped}
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(t.Context(), req.NamespacedName, c); err != nil {
			t.Fatal(err)
		}
		why := c.Status.ObjectStorage.Reason
		if !strings.Contains(why, "writer Pod") || !strings.Contains(why, "permission revoked") || c.Status.ObjectStorage.ETag != "receipt" || !hasObjectFinalizer(c) {
			t.Fatal(c.Status)
		}
	}
}
