package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	node "k8s.io/api/node/v1"
	storage "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func profile(c *api.CapabilityCheck) string {
	if c.Spec.Type == "Runtime" {
		return "Runtime"
	}
	if c.Spec.StorageTest == "" {
		return "Persistence"
	}
	return c.Spec.StorageTest
}

func (r *Check) prepare(ctx context.Context, c *api.CapabilityCheck) error {
	var rc node.RuntimeClass
	if name := c.Spec.RuntimeClassName; name != "" {
		if err := r.Reader.Get(ctx, client.ObjectKey{Name: name}, &rc); err != nil {
			return err
		}
		c.Status.RuntimeClassUID = rc.UID
	}
	if c.Spec.Type == "ObjectStorage" {
		next(c, objectCreate)
		return nil
	}
	if c.Spec.Type == "Network" {
		if c.Spec.Network.Test == "Isolation" {
			next(c, "IsolationBaseline")
			return nil
		}
		next(c, "CheckConnectivity")
		return nil
	}
	if c.Spec.Type == "Runtime" {
		next(c, execute)
		return nil
	}
	sc := &storage.StorageClass{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: c.Spec.StorageClassName}, sc); err != nil {
		return err
	}
	c.Status.StorageClassUID = sc.UID
	switch profile(c) {
	case "Expansion":
		if !ptr.Deref(sc.AllowVolumeExpansion, false) {
			fail(c, "ExpansionDisabled", "StorageClass does not allow volume expansion")
			return nil
		}
	case "Snapshot":
		class := snapshotObject("VolumeSnapshotClass")
		err := r.Reader.Get(ctx, client.ObjectKey{Name: c.Spec.SnapshotClassName}, class)
		if meta.IsNoMatchError(err) {
			fail(c, "SnapshotAPIUnavailable", err.Error())
			return nil
		}
		if err != nil {
			return err
		}
		driver, _, _ := unstructured.NestedString(class.Object, "driver")
		if driver != sc.Provisioner {
			fail(c, "DriverMismatch", "Snapshot class driver does not match the storage provisioner")
			return nil
		}
	case "Migration", "SharedAccess":
		var list core.NodeList
		if err := r.List(ctx, &list); err != nil {
			return err
		}
		if !hasProbeNodePair(ctx, list.Items, c.Spec.NodeName, rc.Scheduling) {
			fail(c, "InsufficientNodes", "Two distinct ready Linux nodes must satisfy probe placement, including the selected writer node")
			c.Status.Phase = "Inconclusive"
			return nil
		}
	}
	next(c, provision)
	return nil
}

func hasProbeNodePair(ctx context.Context, nodes []core.Node, writer string, scheduling *node.Scheduling) bool {
	selector := labels.Everything()
	var tolerations []core.Toleration
	if scheduling != nil {
		selector = labels.SelectorFromSet(scheduling.NodeSelector)
		tolerations = scheduling.Tolerations
	}
	tolerated := func(taint core.Taint) bool {
		return slices.ContainsFunc(tolerations, func(t core.Toleration) bool {
			return t.ToleratesTaint(ctrl.LoggerFrom(ctx), &taint, true)
		})
	}
	writerEligible, count := writer == "", 0
	for _, n := range nodes {
		if n.DeletionTimestamp != nil || n.Labels[core.LabelOSStable] != "linux" || !selector.Matches(labels.Set(n.Labels)) {
			continue
		}
		if n.Spec.Unschedulable && !tolerated(core.Taint{Key: core.TaintNodeUnschedulable, Effect: core.TaintEffectNoSchedule}) {
			continue
		}
		blocked := slices.ContainsFunc(n.Spec.Taints, func(t core.Taint) bool {
			return (t.Effect == core.TaintEffectNoSchedule || t.Effect == core.TaintEffectNoExecute) && !tolerated(t)
		})
		ready := slices.ContainsFunc(n.Status.Conditions, func(cond core.NodeCondition) bool {
			return cond.Type == core.NodeReady && cond.Status == core.ConditionTrue
		})
		if blocked || !ready {
			continue
		}
		count++
		writerEligible = writerEligible || writer == n.Name
		if writerEligible && count >= 2 {
			return true
		}
	}
	return false
}

func checkAccessMode(c *api.CapabilityCheck, pvc *core.PersistentVolumeClaim) bool {
	if profile(c) == "SharedAccess" && !slices.Contains(pvc.Spec.AccessModes, core.ReadWriteMany) {
		inconclusive(c, "AccessModeMismatch", fmt.Sprintf("SharedAccess requires ReadWriteMany; admitted PVC accessModes: %v", pvc.Spec.AccessModes))
		return false
	}
	return true
}

func (r *Check) checkClaim(ctx context.Context, c *api.CapabilityCheck) (*core.PersistentVolumeClaim, error) {
	var pvc core.PersistentVolumeClaim
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(volume(c)), &pvc); err != nil {
		return nil, err
	}
	if pvc.UID != c.Status.ClaimUID || pvc.DeletionTimestamp != nil || !metav1.IsControlledBy(&pvc, c) {
		fail(c, "ClaimChanged", "The original temporary PVC was replaced or deleted")
		return nil, nil
	}
	if !checkAccessMode(c, &pvc) {
		return nil, nil
	}
	if pvc.Status.Phase == core.ClaimBound && pvc.Spec.VolumeName != "" && c.Status.VolumeName == "" {
		var pv core.PersistentVolume
		if err := r.Reader.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, &pv); err != nil {
			return nil, err
		}
		if pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.UID == pvc.UID {
			c.Status.VolumeName = pv.Name
			if !pv.CreationTimestamp.Before(&pvc.CreationTimestamp) {
				c.Status.ProvisionedBy = pv.Annotations["pv.kubernetes.io/provisioned-by"]
			}
		}
	}
	return &pvc, nil
}

func readerStage(c *api.CapabilityCheck) string {
	switch profile(c) {
	case "Snapshot":
		return "CreateSnapshot"
	case "Expansion":
		return "PlanExpansion"
	case "Application":
		return "RunApplication"
	}
	return readMarker
}

func (r *Check) snapshot(ctx context.Context, c *api.CapabilityCheck) error {
	desired := snapshotObject("VolumeSnapshot")
	m := childMeta(c, "snapshot")
	desired.SetName(m.Name)
	desired.SetNamespace(m.Namespace)
	desired.SetOwnerReferences(m.OwnerReferences)
	desired.Object["spec"] = map[string]any{"volumeSnapshotClassName": c.Spec.SnapshotClassName, "source": map[string]any{"persistentVolumeClaimName": volume(c).Name}}
	live := snapshotObject("VolumeSnapshot")
	if err := r.ensure(ctx, c, desired, live); err != nil {
		return err
	}
	source, _, _ := unstructured.NestedString(live.Object, "spec", "source", "persistentVolumeClaimName")
	class, _, _ := unstructured.NestedString(live.Object, "spec", "volumeSnapshotClassName")
	if live.GetDeletionTimestamp() != nil || source != volume(c).Name || class != c.Spec.SnapshotClassName || (c.Status.SnapshotUID != "" && c.Status.SnapshotUID != live.GetUID()) {
		fail(c, "SnapshotChanged", "Snapshot identity or source changed")
		return nil
	}
	c.Status.SnapshotUID = live.GetUID()
	if detail, _, _ := unstructured.NestedString(live.Object, "status", "error", "message"); detail != "" {
		c.Status.Reason, c.Status.Message = "SnapshotError", detail
		return nil
	}
	ready, _, _ := unstructured.NestedBool(live.Object, "status", "readyToUse")
	if !ready {
		c.Status.Message = "Waiting for snapshot readiness"
		return nil
	}
	next(c, "RestoreClaim")
	return nil
}

func restored(c *api.CapabilityCheck) *core.PersistentVolumeClaim {
	pvc := volume(c)
	pvc.ObjectMeta = childMeta(c, "restore")
	pvc.Spec.DataSource = &core.TypedLocalObjectReference{APIGroup: ptr.To(snapshotGroup), Kind: "VolumeSnapshot", Name: childMeta(c, "snapshot").Name}
	return pvc
}

func (r *Check) restore(ctx context.Context, c *api.CapabilityCheck) error {
	snap := snapshotObject("VolumeSnapshot")
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: childMeta(c, "snapshot").Name}, snap); err != nil {
		return err
	}
	if snap.GetUID() != c.Status.SnapshotUID {
		fail(c, "SnapshotChanged", "Snapshot UID changed before restore")
		return nil
	}
	desired := restored(c)
	size, found, err := unstructured.NestedFieldNoCopy(snap.Object, "status", "restoreSize")
	if err != nil {
		return err
	}
	if found && size != nil {
		minimum, err := resource.ParseQuantity(fmt.Sprint(size))
		if err != nil {
			fail(c, "InvalidRestoreSize", err.Error())
			return nil
		}
		if minimum.Cmp(*desired.Spec.Resources.Requests.Storage()) > 0 {
			desired.Spec.Resources.Requests[core.ResourceStorage] = minimum
		}
	}
	var pvc core.PersistentVolumeClaim
	if err := r.ensure(ctx, c, desired, &pvc); err != nil {
		return err
	}
	ds := pvc.Spec.DataSource
	if pvc.DeletionTimestamp != nil || ds == nil || ds.Kind != "VolumeSnapshot" || ds.Name != snap.GetName() || ptr.Deref(ds.APIGroup, "") != snapshotGroup || ptr.Deref(pvc.Spec.StorageClassName, "") != c.Spec.StorageClassName {
		fail(c, "RestoreChanged", "Restored claim source or storage class changed")
		return nil
	}
	if pvc.Spec.Resources.Requests.Storage().Cmp(*desired.Spec.Resources.Requests.Storage()) < 0 {
		fail(c, "RestoreTooSmall", "Restored PVC requests less than the minimum restore size")
		return nil
	}
	c.Status.RestoredClaimUID = pvc.UID
	next(c, readMarker)
	return nil
}

func (r *Check) storageStep(ctx context.Context, c *api.CapabilityCheck, deadline bool) error {
	pvc, err := r.checkClaim(ctx, c)
	if err != nil || pvc == nil {
		return err
	}
	if !restoreExpansionTarget(c, pvc) {
		return nil
	}
	switch c.Status.Stage {
	case writeMarker:
		if profile(c) == "Application" {
			// An older controller may already have created a writer.
			next(c, release)
			return nil
		}
		if profile(c) == "SharedAccess" {
			return r.shared(ctx, c, deadline)
		}
		return r.runPod(ctx, c, "write", false)
	case "CreateSnapshot":
		return r.snapshot(ctx, c)
	case "RestoreClaim":
		return r.restore(ctx, c)
	case "PlanExpansion", "ExpandClaim":
		var pv core.PersistentVolume
		if pvc.Spec.VolumeName == "" {
			c.Status.Message = "Waiting for a bound volume"
			return nil
		}
		if err := r.Reader.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, &pv); err != nil {
			return err
		}
		if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID {
			fail(c, "VolumeChanged", "PV is no longer bound to the original claim")
			return nil
		}
		size := c.Status.ExpansionTarget
		if size == nil {
			request := pvc.Spec.Resources.Requests.Storage().DeepCopy()
			for _, observed := range []*resource.Quantity{pv.Spec.Capacity.Storage(), pvc.Status.Capacity.Storage()} {
				if observed.Cmp(request) > 0 {
					request = observed.DeepCopy()
				}
			}
			request.Add(resource.MustParse("1Gi"))
			c.Status.ExpansionTarget = &request
			c.Status.Stage = "ExpandClaim"
			c.Status.Reason, c.Status.Message = "Resizing", "Selected expansion target "+request.String()
			return nil // Persist before the first PVC mutation so retries reuse this target.
		}
		if pvc.Spec.Resources.Requests.Storage().Cmp(*size) < 0 {
			base := pvc.DeepCopy()
			pvc.Spec.Resources.Requests[core.ResourceStorage] = size.DeepCopy()
			if err := r.Patch(ctx, pvc, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
				return err
			}
			if pvc.Spec.Resources.Requests.Storage().Cmp(*size) < 0 {
				fail(c, "ResizeRequestChanged", "Admitted PVC request is below "+size.String())
				return nil
			}
		}
		if pv.Spec.Capacity.Storage().Cmp(*size) < 0 {
			r.expansionProgress(ctx, c, "Waiting for PV capacity to reach "+size.String())
			return nil
		}
		next(c, readMarker)
		return nil
	default:
		return fmt.Errorf("unknown storage stage %s", c.Status.Stage)
	}
}

// The external resizer posts backend errors against the original PVC UID.
func (r *Check) expansionProgress(ctx context.Context, c *api.CapabilityCheck, waiting string) {
	pvc := volume(c)
	pvc.UID = c.Status.ClaimUID
	event := r.latestWarning(ctx, pvc, func(e *core.Event) bool {
		reason := strings.ToLower(e.Reason)
		return strings.Contains(reason, "resize") || strings.Contains(reason, "expand") ||
			strings.Contains(e.Source.Component, "resizer") || strings.Contains(e.ReportingController, "resizer")
	})
	if event != nil {
		c.Status.Reason, c.Status.Message = "ResizeWarning", event.Reason+": "+event.Message
		return
	}
	if c.Status.Reason != "ResizeWarning" {
		c.Status.Reason, c.Status.Message = "Resizing", waiting
	}
}

func restoreExpansionTarget(c *api.CapabilityCheck, pvc *core.PersistentVolumeClaim) bool {
	// Earlier controllers used a fixed 2Gi target. A persisted wait or reader stage
	// is evidence that its resize step already ran; avoid growing the claim again.
	if profile(c) == "Expansion" && c.Status.ExpansionTarget == nil &&
		(c.Status.Stage == readMarker || (c.Status.Stage == "ExpandClaim" && (c.Status.Reason == "Resizing" || pvc.Spec.Resources.Requests.Storage().Equal(resource.MustParse("2Gi"))))) {
		legacy := resource.MustParse("2Gi")
		if pvc.Spec.Resources.Requests.Storage().Cmp(legacy) != 0 {
			fail(c, "MissingExpansionTarget", "The original resize target cannot be established from this older check")
			c.Status.Phase = "Inconclusive"
			return false
		}
		c.Status.ExpansionTarget = &legacy
		if c.Status.Stage != readMarker {
			return false
		}
	}
	return true
}

func (r *Check) storageResult(ctx context.Context, c *api.CapabilityCheck, role string, deadline bool) error {
	want := workload(c, role)
	var pod *core.Pod
	var err error
	if deadline {
		pod, err = r.probePod(ctx, c, want, true)
		if err != nil || pod == nil || !finishedInTime(c, pod) {
			return err
		}
		// A successful writer still needs subsequent stages. Its failure is terminal.
		if phase, _ := probePhase(pod); role == "write" && phase != core.PodFailed {
			return nil
		}
	}
	pvc, err := r.checkClaim(ctx, c)
	if err != nil || pvc == nil || !restoreExpansionTarget(c, pvc) {
		return err
	}
	if role == "read" && profile(c) == "Snapshot" {
		var dest core.PersistentVolumeClaim
		if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(restored(c)), &dest); err != nil {
			return err
		}
		if dest.UID != c.Status.RestoredClaimUID || dest.DeletionTimestamp != nil {
			fail(c, "RestoreChanged", "Restored PVC identity changed")
			return nil
		}
	}
	if !deadline {
		pod, err = r.probePod(ctx, c, want, false)
		if err != nil {
			return err
		}
	}
	err = r.evaluatePod(ctx, c, role, want, pod)
	if err == nil && profile(c) == "Expansion" && c.Status.Phase == "Succeeded" && pvc.Status.Capacity.Storage().Cmp(*c.Status.ExpansionTarget) < 0 {
		c.Status.Phase, c.Status.CompletedAt = "Running", nil
		r.expansionProgress(ctx, c, "Waiting for PVC status capacity to reach "+c.Status.ExpansionTarget.String())
	}
	return err
}

func recordSize(c *api.CapabilityCheck, message string, before bool) bool {
	n, err := strconv.ParseInt(message, 10, 64)
	if err != nil || n <= 0 {
		fail(c, "MissingFilesystemSize", "Probe did not return filesystem capacity")
		return false
	}
	if before {
		c.Status.FilesystemBytesBefore = n
		return true
	}
	c.Status.FilesystemBytesAfter = n
	if n <= c.Status.FilesystemBytesBefore {
		fail(c, "FilesystemDidNotGrow", fmt.Sprintf("Filesystem remained at %d bytes (before %d)", n, c.Status.FilesystemBytesBefore))
		return false
	}
	return true
}

const sharedExchangeVerified = "RWXPeerExchangeVerified"

// Pin a participant at creation, before it starts or acquires mount evidence.
func (r *Check) sharedPod(ctx context.Context, c *api.CapabilityCheck, role string, want *core.Pod, readOnly bool) (*core.Pod, error) {
	previous := c.Status.SharedPods[role]
	if previous == "" {
		previous = c.Status.ProbeNodes[role].PodUID
	}
	// Older checks can have a pending Pod's admitted group.
	if previous == "" {
		previous = c.Status.AdmittedVolumeGroups[role].PodUID
	}
	p, err := r.probePod(ctx, c, want, readOnly || previous != "")
	if err != nil && !(previous != "" && errors.Is(err, errForeignResource)) {
		return nil, err
	}
	if (previous != "" && (p == nil || p.UID != previous)) || (p != nil && p.DeletionTimestamp != nil) {
		inconclusive(c, "SharedProbeChanged", role+" Pod was deleted or replaced during the exchange")
		return nil, nil
	}
	if p != nil && p.UID != "" && c.Status.SharedPods[role] == "" {
		if c.Status.SharedPods == nil {
			c.Status.SharedPods = map[string]types.UID{}
		}
		c.Status.SharedPods[role] = p.UID
	}
	return p, nil
}

// Start the peer while the writer still holds its mount.
func (r *Check) shared(ctx context.Context, c *api.CapabilityCheck, deadline bool) error {
	var pods []probeParticipant
	var phases []core.PodPhase
	for _, role := range []string{"host", "peer"} {
		want := workload(c, role)
		hostFailed := role == "peer" && phases[0] == core.PodFailed
		p, err := r.sharedPod(ctx, c, role, want, deadline || hostFailed)
		if err != nil || c.Status.CompletedAt != nil {
			return err
		}
		if p == nil {
			break
		}
		pods = append(pods, probeParticipant{role, p})
		if deadline && !finishedInTime(c, p) {
			phases = append(phases, core.PodRunning)
			continue // The other participant may already have a timely failure.
		}
		if ok, err := r.inspectProbe(ctx, c, role, p, want); err != nil || !ok {
			return err
		}
		phase, _ := probePhase(p)
		phases = append(phases, phase)
		if p.Spec.NodeName == "" {
			break
		}
		if role == "host" {
			if c.Spec.NodeName != "" && p.Spec.NodeName != c.Spec.NodeName {
				fail(c, "PlacementMismatch", "Writer ran outside the selected node")
				return nil
			}
			c.Status.WriterNode = p.Spec.NodeName
		} else {
			c.Status.ReaderNode = p.Spec.NodeName
			if c.Status.ReaderNode == c.Status.WriterNode {
				fail(c, "PlacementMismatch", "RWX probes ran on the same node")
				return nil
			}
		}
	}
	if len(pods) == 2 && phases[0] == core.PodSucceeded && phases[1] == core.PodSucceeded {
		host, peer := pods[0].pod, pods[1].pod
		_, hostResult := probePhase(host)
		_, peerResult := probePhase(peer)
		if host.UID == "" || peer.UID == "" || hostResult.Message != string(peer.UID) || peerResult.Message != string(host.UID) {
			inconclusive(c, "SharedExchangeUnconfirmed", "The two probes did not confirm each other's Pod UID")
			return nil
		}
		complete(c, "Both nodes exchanged markers while mounting the same RWX PVC")
		if c.Status.Phase == "Succeeded" {
			c.Status.Reason = sharedExchangeVerified
		}
		return nil
	}
	failed, reason, message := r.participantProgress(ctx, c, pods, deadline)
	if failed {
		fail(c, reason, message)
	} else {
		c.Status.Reason, c.Status.Message = reason, message
	}
	return nil
}

func complete(c *api.CapabilityCheck, message string) {
	if c.Spec.Type == "Storage" && !confirmedFSGroup(c, profile(c)) {
		fail(c, "MissingFSGroupEvidence", "A required probe completed before the admitted fsGroup was recorded")
		c.Status.Phase = "Inconclusive"
		return
	}
	now := metav1.Now()
	c.Status.Phase, c.Status.Reason, c.Status.CompletedAt, c.Status.Message = "Succeeded", "ProbeCompleted", &now, message
}
