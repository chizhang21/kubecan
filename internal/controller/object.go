package controller

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"github.com/chizhang21/kubecan/internal/probe"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const objectFinalizer = "kubecan.io/object-marker"
const objectCreate = "CreateObjectProbe"
const objectStage = "CheckObjectStorage"
const recoveryImageAnnotation = "kubecan.io/recovery-image"

func objectPod(c *api.CapabilityCheck, role string) *core.Pod {
	p := workload(c, role)
	p.Spec.ServiceAccountName = c.Spec.ObjectStorage.ServiceAccountName
	s, _ := json.Marshal(c.Spec.ObjectStorage)
	args := []string{"object-probe", role, string(c.UID), "system:serviceaccount:" + c.Namespace + ":" + c.Spec.ObjectStorage.ServiceAccountName, string(s)}
	if role == "object-cleanup" && c.Status.ObjectStorage != nil {
		args = append(args, c.Status.ObjectStorage.ETag, c.Status.ObjectStorage.VersionID)
	}
	for i := range args {
		args[i] = strings.ReplaceAll(args[i], "$", "$$")
	}
	p.Spec.Containers[0].Args = args
	return p
}

func objectReceipt(c *api.CapabilityCheck, p, want *core.Pod) (api.ObjectStorageResult, bool) {
	var result api.ObjectStorageResult
	// A cleanup started without an object identity scans the exact key. Its
	// receipt can teach the controller the version to use on the next attempt.
	if want.Name == childMeta(c, "object-cleanup").Name {
		for _, ctr := range p.Spec.Containers {
			if ctr.Name == "probe" && (len(ctr.Args) == 5 || (len(ctr.Args) == 7 && ctr.Args[5] == "" && ctr.Args[6] == "")) {
				want = want.DeepCopy()
				want.Spec.Containers[0].Args = append(slices.Clone(want.Spec.Containers[0].Args[:5]), ctr.Args[5:]...)
			}
		}
	}
	_, term := probePhase(p)
	if term == nil || term.ExitCode != 0 || !metav1.IsControlledBy(p, c) || p.Spec.ServiceAccountName != want.Spec.ServiceAccountName ||
		!matchesProbe(p, want, nil) {
		return result, false
	}
	return probe.DecodeObjectReceipt(term.Message, probe.ObjectKey(c.Spec.ObjectStorage.Prefix, string(c.UID)), want.Name == childMeta(c, "object").Name)
}

// The UID is persisted before the scheduling gate is lifted. A replacement Pod
// never gets a second chance to write an external marker.
func (r *Check) prepareObjectPod(ctx context.Context, c *api.CapabilityCheck) error {
	want := objectPod(c, "object")
	want.Spec.SchedulingGates = []core.PodSchedulingGate{{Name: objectFinalizer}}
	p := &core.Pod{}
	if err := r.ensure(ctx, c, want, p); err != nil {
		if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) || apierrors.IsNotFound(err) {
			c.Status.ObjectStorage = &api.ObjectStorageResult{Key: probe.ObjectKey(c.Spec.ObjectStorage.Prefix, string(c.UID)), Delete: "NotNeeded"}
		}
		return err
	}
	c.Status.ObjectProbeUID = p.UID
	if !slices.Contains(p.Spec.SchedulingGates, core.PodSchedulingGate{Name: objectFinalizer}) {
		inconclusive(c, "ObjectGateMissing", "The admitted writer did not retain its scheduling gate")
		return nil
	}
	if p.Spec.ServiceAccountName != want.Spec.ServiceAccountName || !matchesProbe(p, want, nil) {
		c.Status.ObjectStorage = &api.ObjectStorageResult{Key: probe.ObjectKey(c.Spec.ObjectStorage.Prefix, string(c.UID)), Delete: "NotNeeded"}
		fail(c, "ProbeChanged", "Admitted object probe differs from the requested identity or command")
		return nil
	}
	next(c, objectStage)
	return nil
}

func (r *Check) objectStep(ctx context.Context, c *api.CapabilityCheck, deadline bool) error {
	want := objectPod(c, "object")
	p := &core.Pod{}
	err := r.Reader.Get(ctx, client.ObjectKeyFromObject(want), p)
	if apierrors.IsNotFound(err) || (err == nil && (p.UID != c.Status.ObjectProbeUID || !metav1.IsControlledBy(p, c))) {
		inconclusive(c, "ObjectProbeChanged", "The original object writer was removed or replaced")
		return nil
	}
	if err != nil {
		if deadline && apierrors.IsForbidden(err) {
			return nil
		}
		return err
	}
	if deadline {
		_, term := probePhase(p)
		if term == nil || term.FinishedAt.IsZero() || term.FinishedAt.After(c.CreationTimestamp.Add(probeDeadline)) {
			return nil
		}
	}
	if p.Spec.ServiceAccountName != want.Spec.ServiceAccountName {
		fail(c, "WorkloadIdentityChanged", "Admitted Pod uses a different service account")
		return nil
	}
	if c.Spec.NodeName != "" && p.Spec.NodeName != "" && p.Spec.NodeName != c.Spec.NodeName {
		fail(c, "PlacementMismatch", "Object probe ran outside the selected node")
		return nil
	}
	if ok, err := r.inspectProbe(ctx, c, "object", p, want); !ok {
		return err
	}
	gate := core.PodSchedulingGate{Name: objectFinalizer}
	if slices.Contains(p.Spec.SchedulingGates, gate) {
		before := p.DeepCopy()
		p.Spec.SchedulingGates = slices.DeleteFunc(p.Spec.SchedulingGates, func(g core.PodSchedulingGate) bool { return g == gate })
		return r.Patch(ctx, p, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	}
	c.Status.NodeName = p.Spec.NodeName
	phase, term := probePhase(p)
	if term != nil {
		report, ok := objectReceipt(c, p, want)
		if ok {
			c.Status.ObjectStorage = &report
			if phase == core.PodSucceeded {
				if report.Write == "Succeeded" && report.Read == "Succeeded" && report.Delete == "Succeeded" {
					complete(c, "Workload identity wrote, read and removed the object marker")
				} else if report.Write == "Unknown" {
					inconclusive(c, "ObjectWriteUnconfirmed", report.Reason)
				} else {
					fail(c, "ObjectAccessFailed", report.Reason)
				}
				return nil
			}
		}
		if phase == core.PodSucceeded {
			fail(c, "MissingObjectReceipt", "Object probe did not report its marker result")
			return nil
		}
	}
	if phase == core.PodFailed {
		why, detail := podProgress(p)
		fail(c, why, detail)
		return nil
	}
	c.Status.Reason, c.Status.Message = r.waitingProgress(ctx, c, p)
	return nil
}

func (r *Check) updateObjectFinalizer(ctx context.Context, c *api.CapabilityCheck, add bool) (ctrl.Result, error) {
	before := c.DeepCopy()
	if add {
		controllerutil.AddFinalizer(c, objectFinalizer)
	} else {
		controllerutil.RemoveFinalizer(c, objectFinalizer)
	}
	err := r.Patch(ctx, c, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	if add && apierrors.IsForbidden(err) {
		fail(c, "Forbidden", err.Error())
		return ctrl.Result{}, r.Status().Update(ctx, c)
	}
	return ctrl.Result{RequeueAfter: pollInterval}, err
}

func markerRemoved(s *api.ObjectStorageResult) bool {
	return s != nil && (s.Delete == "Succeeded" || s.Delete == "NotNeeded" || s.Delete == "Absent")
}

func (r *Check) saveObjectCleanup(ctx context.Context, c *api.CapabilityCheck, res api.ObjectStorageResult) error {
	if reflect.DeepEqual(c.Status.ObjectStorage, &res) {
		return nil
	}
	c.Status.ObjectStorage = &res
	return r.Status().Update(ctx, c)
}

// Stop the writer before recovering a marker. The same service account and UID-derived
// key are usable after controller restarts and while the parent is being deleted.
func (r *Check) settleObject(ctx context.Context, c *api.CapabilityCheck) (ctrl.Result, error) {
	retry := ctrl.Result{RequeueAfter: pollInterval}
	if markerRemoved(c.Status.ObjectStorage) {
		return r.updateObjectFinalizer(ctx, c, false)
	}
	key := probe.ObjectKey(c.Spec.ObjectStorage.Prefix, string(c.UID))
	res := api.ObjectStorageResult{Key: key}
	if c.Status.ObjectStorage != nil {
		res = *c.Status.ObjectStorage
	}
	cleanupError := func(step string, err error) (ctrl.Result, error) {
		if err == nil {
			return retry, nil
		}
		if apierrors.HasStatusCause(err, core.NamespaceTerminatingCause) {
			res.Delete, res.Reason = "Unknown", "NamespaceTerminating: verify the marker versions before removing the object-marker finalizer"
		} else if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			res.Delete, res.Reason = "Unknown", step+": "+err.Error()
		} else {
			return retry, err
		}
		return ctrl.Result{RequeueAfter: time.Minute}, r.saveObjectCleanup(ctx, c, res)
	}
	want := objectPod(c, "object")
	var writer core.Pod
	err := r.Reader.Get(ctx, client.ObjectKeyFromObject(want), &writer)
	if err == nil && metav1.IsControlledBy(&writer, c) {
		if (c.Status.ObjectProbeUID == "" || writer.UID == c.Status.ObjectProbeUID) && slices.Contains(writer.Spec.SchedulingGates, core.PodSchedulingGate{Name: objectFinalizer}) {
			return r.updateObjectFinalizer(ctx, c, false)
		}
		if receipt, ok := objectReceipt(c, &writer, want); writer.UID == c.Status.ObjectProbeUID && ok {
			if markerRemoved(&receipt) || c.Status.ObjectStorage == nil || receipt.ETag != res.ETag || receipt.VersionID != res.VersionID || receipt.Write != res.Write || receipt.Read != res.Read {
				return retry, r.saveObjectCleanup(ctx, c, receipt)
			}
		}
		_, err = r.remove(ctx, c, "object")
		return cleanupError("Remove writer Pod", err)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return cleanupError("Read writer Pod", err)
	}
	if c.Status.Stage == objectCreate && c.Status.ObjectProbeUID == "" && apierrors.IsNotFound(err) {
		return r.updateObjectFinalizer(ctx, c, false)
	}
	want = objectPod(c, "object-cleanup")
	if r.Image != "" {
		// Recover with this controller's receipt format, even if the writer
		// was pinned to an older image that produced a truncated receipt.
		want.Spec.Containers[0].Image = r.Image
		want.Annotations = map[string]string{recoveryImageAnnotation: r.Image}
	}
	var cleanup core.Pod
	if err := r.ensure(ctx, c, want, &cleanup); err != nil {
		return cleanupError("Prepare cleanup Pod", err)
	}
	if r.Image != "" && slices.ContainsFunc(cleanup.Spec.Containers, func(ctr core.Container) bool {
		return ctr.Name == "probe" && ctr.Image != r.Image
	}) {
		if cleanup.Annotations[recoveryImageAnnotation] == r.Image {
			res.Delete, res.Reason = "Unknown", "Admission changed the recovery probe image"
			return ctrl.Result{RequeueAfter: time.Minute}, r.saveObjectCleanup(ctx, c, res)
		}
		// Don't repeat an already acknowledged deletion just because an upgrade
		// changed images. Only trust a checked receipt from the pinned image;
		// older probes could not safely recover legacy bucket names.
		pinned := objectPod(c, "object-cleanup")
		receipt, ok := objectReceipt(c, &cleanup, pinned)
		if probe.LegacyObjectBucket(c.Spec.ObjectStorage.Bucket) || !ok || !markerRemoved(&receipt) {
			_, err := r.remove(ctx, c, "object-cleanup")
			return cleanupError("Replace outdated cleanup Pod", err)
		}
		want = pinned
	}
	phase, term := probePhase(&cleanup)
	if phase != core.PodFailed && term == nil {
		reason, message := r.waitingProgress(ctx, c, &cleanup)
		res.Delete, res.Reason = "Unknown", strings.TrimSpace("Cleanup Pod: "+reason+" "+message)
		return retry, r.saveObjectCleanup(ctx, c, res)
	}
	if receipt, ok := objectReceipt(c, &cleanup, want); ok {
		res.Delete = receipt.Delete
		if receipt.ETag != "" {
			res.ETag = receipt.ETag
		}
		if receipt.VersionID != "" {
			res.VersionID = receipt.VersionID
		}
		res.Reason = receipt.Reason
	} else {
		res.Delete = "Unknown"
		_, res.Reason = podProgress(&cleanup)
	}
	if err := r.saveObjectCleanup(ctx, c, res); err != nil {
		return retry, err
	}
	if markerRemoved(&res) {
		return retry, nil
	}
	// Keep the marker identity while a backend is unavailable. A later cleanup Pod
	// obtains fresh credentials from the workload service account.
	age := time.Since(cleanup.CreationTimestamp.Time)
	if term != nil && !term.FinishedAt.IsZero() {
		age = time.Since(term.FinishedAt.Time)
	}
	if age < time.Minute {
		return ctrl.Result{RequeueAfter: time.Minute - age}, nil
	}
	_, err = r.remove(ctx, c, "object-cleanup")
	return cleanupError("Remove cleanup Pod", err)
}

func hasObjectFinalizer(c *api.CapabilityCheck) bool {
	return slices.Contains(c.Finalizers, objectFinalizer)
}
