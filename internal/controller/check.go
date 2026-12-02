package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	networking "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	resolve       = "ResolveClasses"
	provision     = "CreateClaim"
	execute       = "RunProbe"
	writeMarker   = "WriteMarker"
	release       = "RemoveWriter"
	readMarker    = "ReadMarker"
	probeDeadline = 5 * time.Minute
	pollInterval  = 2 * time.Second
)

type Check struct {
	client.Client
	Reader client.Reader // uncached reads of probe resources and their cluster identities
	Image  string
}

func (r *Check) Setup(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&api.CapabilityCheck{}).Complete(r)
}

func (r *Check) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var c api.CapabilityCheck
	if err := r.Get(ctx, req.NamespacedName, &c); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if c.Spec.ObjectStorage != nil && hasObjectFinalizer(&c) && (c.DeletionTimestamp != nil || c.Status.CompletedAt != nil) {
		return r.settleObject(ctx, &c)
	}
	if c.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	} // Owned children are garbage-collected.
	if c.Status.CompletedAt != nil {
		return r.cleanup(ctx, &c)
	}
	if c.Status.Stage == objectCreate && !hasObjectFinalizer(&c) && time.Since(c.CreationTimestamp.Time) < probeDeadline {
		return r.updateObjectFinalizer(ctx, &c, true)
	}
	before := c.DeepCopy()
	if c.Status.Phase == "" {
		c.Status.Phase, c.Status.Stage, c.Status.ProbeImage = "Running", resolve, r.Image
		if c.Spec.RuntimeProbe != nil {
			c.Status.ProbeImage = c.Spec.RuntimeProbe.Image
		}
	}
	cutoff := c.CreationTimestamp.Add(probeDeadline)
	deadline := !time.Now().Before(cutoff)
	stepCtx := ctx
	if !deadline {
		var cancel context.CancelFunc
		stepCtx, cancel = context.WithDeadline(ctx, cutoff)
		defer cancel()
	}
	err := r.advance(stepCtx, &c, deadline)
	if !deadline && !time.Now().Before(cutoff) {
		// Re-read results with the fixed cutoff, including any API call that crossed it.
		return ctrl.Result{RequeueAfter: time.Millisecond}, nil
	}
	if err != nil {
		switch {
		case deadline && c.Status.Stage == "VerifyIsolation" && apierrors.IsForbidden(err):
			inconclusive(&c, "Forbidden", err.Error())
		case meta.IsNoMatchError(err):
			fail(&c, "APIUnavailable", err.Error())
		case errors.Is(err, errForeignResource):
			fail(&c, "OwnershipConflict", err.Error())
		case apierrors.IsForbidden(err), apierrors.IsInvalid(err), apierrors.IsBadRequest(err), apierrors.IsNotFound(err):
			fail(&c, string(apierrors.ReasonForError(err)), err.Error())
		default:
			return ctrl.Result{}, err
		}
	}
	if deadline && c.Status.CompletedAt == nil {
		r.refreshDeadlineEvidence(ctx, &c)
		fail(&c, "DeadlineExceeded", fmt.Sprintf("Timed out at %s. %s %s", c.Status.Stage, c.Status.Reason, c.Status.Message))
	}
	if !reflect.DeepEqual(before.Status, c.Status) {
		if err := r.Status().Update(ctx, &c); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

func fail(c *api.CapabilityCheck, reason, message string) {
	now := metav1.Now()
	c.Status.Phase, c.Status.Reason, c.Status.Message, c.Status.CompletedAt = "Failed", reason, message, &now
}

func next(c *api.CapabilityCheck, stage string) {
	c.Status.Stage, c.Status.Reason, c.Status.Message = stage, "", ""
	c.Status.DiagnosticPodUID = ""
}

func (r *Check) advance(ctx context.Context, c *api.CapabilityCheck, deadline bool) error {
	// These stages can finish using only existing probe results after a restart.
	switch c.Status.Stage {
	case objectStage:
		return r.objectStep(ctx, c, deadline)
	case "VerifyIsolation":
		return r.isolation(ctx, c, deadline)
	case "CheckConnectivity":
		return r.runPod(ctx, c, "connectivity", deadline)
	case execute:
		return r.runPod(ctx, c, "runtime", deadline)
	case readMarker:
		return r.storageResult(ctx, c, "read", deadline)
	case "RunApplication":
		return r.storageResult(ctx, c, "application", deadline)
	case writeMarker:
		if deadline && profile(c) == "Application" {
			return nil // Legacy writers do not execute the application check.
		}
		if deadline && profile(c) != "SharedAccess" {
			return r.storageResult(ctx, c, "write", true)
		}
		return r.storageStep(ctx, c, deadline)
	}
	if deadline {
		return nil
	}
	switch c.Status.Stage {
	case resolve:
		return r.prepare(ctx, c)
	case provision:
		desired := volume(c)
		var pvc core.PersistentVolumeClaim
		if err := r.ensure(ctx, c, desired, &pvc); err != nil {
			return err
		}
		if pvc.DeletionTimestamp != nil || ptr.Deref(pvc.Spec.StorageClassName, "") != c.Spec.StorageClassName {
			fail(c, "ClaimChanged", "The admitted PVC is being deleted or uses a different StorageClass")
			return nil
		}
		c.Status.ClaimUID = pvc.UID
		if !checkAccessMode(c, &pvc) {
			return nil
		}
		if profile(c) == "Application" {
			next(c, "RunApplication")
			return nil
		}
		// A WaitForFirstConsumer class needs a writer before it can bind.
		next(c, writeMarker)
		return nil
	case release:
		gone, err := r.remove(ctx, c, "write")
		if err == nil && gone {
			next(c, readerStage(c))
		}
		return err
	case objectCreate:
		return r.prepareObjectPod(ctx, c)
	case "IsolationBaseline", "ApplyIsolation":
		return r.isolation(ctx, c, false)
	case "PlanExpansion", "CreateSnapshot", "RestoreClaim", "ExpandClaim":
		return r.storageStep(ctx, c, false)
	default:
		return fmt.Errorf("unknown check stage %q", c.Status.Stage)
	}
}

var errForeignResource = errors.New("resource belongs to a different owner")

func (r *Check) ensure(ctx context.Context, c *api.CapabilityCheck, desired, live client.Object) error {
	err := r.Reader.Get(ctx, client.ObjectKeyFromObject(desired), live)
	if apierrors.IsNotFound(err) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.Create(ctx, desired.DeepCopyObject().(client.Object)); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		err = r.Reader.Get(ctx, client.ObjectKeyFromObject(desired), live)
	}
	if err == nil && !metav1.IsControlledBy(live, c) {
		return fmt.Errorf("%w: %s", errForeignResource, live.GetName())
	}
	return err
}

// An observation after the deadline must never create a missing Pod.
func (r *Check) probePod(ctx context.Context, c *api.CapabilityCheck, desired *core.Pod, readOnly bool) (*core.Pod, error) {
	var pod core.Pod
	if readOnly {
		err := r.Reader.Get(ctx, client.ObjectKeyFromObject(desired), &pod)
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if !metav1.IsControlledBy(&pod, c) {
			return nil, fmt.Errorf("%w: %s", errForeignResource, pod.Name)
		}
	} else if err := r.ensure(ctx, c, desired, &pod); err != nil {
		return nil, err
	}
	return &pod, nil
}

func finishedInTime(c *api.CapabilityCheck, pod *core.Pod) bool {
	_, term := probePhase(pod)
	return term != nil && !term.FinishedAt.IsZero() && !term.FinishedAt.After(c.CreationTimestamp.Add(probeDeadline))
}

func (r *Check) runPod(ctx context.Context, c *api.CapabilityCheck, operation string, deadline bool) error {
	desired := workload(c, operation)
	pod, err := r.probePod(ctx, c, desired, deadline)
	if err != nil || pod == nil || (deadline && !finishedInTime(c, pod)) {
		return err
	}
	return r.evaluatePod(ctx, c, operation, desired, pod)
}

func (r *Check) evaluatePod(ctx context.Context, c *api.CapabilityCheck, operation string, desired, pod *core.Pod) error {
	if pod.Spec.NodeName != "" {
		c.Status.NodeName = pod.Spec.NodeName
	}
	if pod.Spec.NodeName != "" && c.Spec.NodeName != "" && !(operation == "read" && profile(c) == "Migration") && pod.Spec.NodeName != c.Spec.NodeName {
		fail(c, "PlacementMismatch", "Probe ran outside the selected node")
		return nil
	}
	if ok, err := r.inspectProbe(ctx, c, operation, pod, desired); err != nil || !ok {
		return err
	}
	phase, term := probePhase(pod)
	if operation == "connectivity" && term != nil {
		var report api.NetworkResult
		if err := json.Unmarshal([]byte(term.Message), &report); err != nil || !validNetworkResult(report, term.ExitCode) {
			if term.ExitCode != 0 || pod.Status.Phase == core.PodFailed {
				why, detail := podProgress(pod)
				fail(c, why, detail)
			} else {
				fail(c, "MissingProbeResult", "Network probe did not report its DNS, TCP and HTTP outcomes")
			}
		} else {
			c.Status.Network = &report
			if phase == core.PodSucceeded {
				complete(c, "HTTP endpoint reachable from the probe Pod")
			} else if pod.Status.Phase == core.PodFailed && pod.Status.Reason != "" {
				why, detail := podProgress(pod)
				fail(c, why, detail)
			} else {
				fail(c, "ConnectivityFailed", report.Message)
			}
		}
		return nil
	}
	switch phase {
	case core.PodSucceeded:
		if operation == "write" {
			c.Status.WriterNode = pod.Spec.NodeName
			if profile(c) == "Expansion" && !recordSize(c, term.Message, true) {
				return nil
			}
			next(c, release)
			return nil
		}
		if operation == "runtime" {
			message := "Non-root runtime probe exited successfully"
			if c.Spec.RuntimeProbe != nil {
				message = "Workload command succeeded under the selected RuntimeClass"
			}
			complete(c, message)
			return nil
		}
		c.Status.ReaderNode = pod.Spec.NodeName
		if profile(c) == "Migration" && c.Status.WriterNode == c.Status.ReaderNode {
			fail(c, "PlacementMismatch", "Writer and reader used the same node")
			return nil
		}
		if profile(c) == "Expansion" && !recordSize(c, term.Message, false) {
			return nil
		}
		complete(c, profile(c)+" probe completed using the selected storage class")
	case core.PodFailed:
		reason, message := podProgress(pod)
		fail(c, reason, message)
	default:
		c.Status.Reason, c.Status.Message = r.waitingProgress(ctx, c, pod)
		c.Status.DiagnosticPodUID = ""
		if !genericPodWait(c.Status.Reason) && c.Status.Reason != "Running" && c.Status.Reason != "" {
			c.Status.DiagnosticPodUID = pod.UID
		}
	}
	return nil
}

// A Pod carries only a node name. Bind the observation to the Node that
// already existed when this Pod was created or scheduled, never to a later replacement.
func (r *Check) recordProbeNode(ctx context.Context, c *api.CapabilityCheck, pod *core.Pod, role string) error {
	name := pod.Spec.NodeName
	if name == "" || !slices.ContainsFunc(pod.Status.ContainerStatuses, func(s core.ContainerStatus) bool {
		t := s.State.Terminated
		return s.Name == "probe" && (s.State.Running != nil || (t != nil && (!t.StartedAt.IsZero() || t.Reason == "Error" || t.Reason == "Completed" || t.ExitCode == 0)))
	}) {
		return nil
	}
	if c.Spec.Type == "Storage" && !slices.Contains(c.Status.MountedNodes, name) {
		c.Status.MountedNodes = append(c.Status.MountedNodes, name)
	}
	if previous := c.Status.ProbeNodes[role]; pod.UID != "" && previous.PodUID == pod.UID {
		return nil
	}
	var n core.Node
	err := r.Reader.Get(ctx, client.ObjectKey{Name: name}, &n)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if !currentPodNode(pod, &n) {
		delete(c.Status.ProbeNodes, role)
		return nil
	}
	if c.Status.ProbeNodes == nil {
		c.Status.ProbeNodes = make(map[string]api.ProbeNode)
	}
	c.Status.ProbeNodes[role] = api.ProbeNode{Name: name, UID: n.UID, PodUID: pod.UID}
	return nil
}

func podAssignmentTime(pod *core.Pod) metav1.Time {
	assigned := pod.CreationTimestamp
	for _, cond := range pod.Status.Conditions {
		if cond.Type == core.PodScheduled && cond.Status == core.ConditionTrue && cond.LastTransitionTime.After(assigned.Time) {
			assigned = cond.LastTransitionTime
		}
	}
	return assigned
}

func currentPodNode(pod *core.Pod, n *core.Node) bool {
	assigned := podAssignmentTime(pod)
	return n.UID != "" && n.DeletionTimestamp == nil && !n.CreationTimestamp.IsZero() && n.CreationTimestamp.Before(&assigned)
}

func genericPodWait(reason string) bool {
	switch reason {
	case "Pending", "ContainerCreating", "PodInitializing", "FailedScheduling", "Unschedulable":
		return true
	}
	return false
}

func volumeWait(reason string) bool {
	return genericPodWait(reason) || reason == "FailedMount" || reason == "FailedAttachVolume"
}

func (r *Check) waitingProgress(ctx context.Context, c *api.CapabilityCheck, pod *core.Pod) (string, string) {
	reason, message := podProgress(pod)
	if !volumeWait(reason) {
		return reason, message
	}
	podEvent := r.warning(ctx, pod)
	if podEvent != nil {
		reason, message = podEvent.Reason, podEvent.Message
	}
	if !volumeWait(reason) {
		return reason, message
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name != "workspace" || v.PersistentVolumeClaim == nil {
			continue
		}
		pvc := volume(c)
		uid := c.Status.ClaimUID
		if v.PersistentVolumeClaim.ClaimName == childMeta(c, "restore").Name {
			pvc = restored(c)
			uid = c.Status.RestoredClaimUID
		}
		if uid == "" || pvc.Name != v.PersistentVolumeClaim.ClaimName {
			break
		}
		if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(pvc), pvc); err != nil || pvc.UID != uid {
			break
		}
		e := r.warning(ctx, pvc)
		if e != nil && !(pvc.Status.Phase == core.ClaimBound && e.Reason == "ProvisioningFailed") &&
			(genericPodWait(reason) || (podEvent != nil && lastOccurrence(e).After(lastOccurrence(podEvent)))) {
			return e.Reason, e.Message
		}
		if genericPodWait(reason) && c.Status.DiagnosticPodUID != "" && c.Status.DiagnosticPodUID == pod.UID &&
			(c.Status.Reason != "ProvisioningFailed" || pvc.Status.Phase != core.ClaimBound) {
			return c.Status.Reason, c.Status.Message
		}
		break
	}
	return reason, message
}

// Probe completion is independent of other containers that admission may inject.
func probePhase(p *core.Pod) (core.PodPhase, *core.ContainerStateTerminated) {
	for _, status := range p.Status.ContainerStatuses {
		term := status.State.Terminated
		if status.Name != "probe" || term == nil {
			continue
		}
		if term.ExitCode != 0 || (p.Status.Phase == core.PodFailed && p.Status.Reason != "") {
			return core.PodFailed, term
		}
		return core.PodSucceeded, term
	}
	if p.Status.Phase == core.PodSucceeded {
		return core.PodFailed, nil
	}
	return p.Status.Phase, nil
}

func podProgress(pod *core.Pod) (string, string) {
	var probeReason, detail string
	for _, s := range pod.Status.ContainerStatuses {
		if s.Name != "probe" {
			continue
		}
		if t := s.State.Terminated; t != nil {
			probeReason = t.Reason
			if probeReason == "" {
				probeReason = "ProbeExited"
			}
			detail = fmt.Sprintf("probe exit %d: %s", t.ExitCode, t.Message)
		} else if w := s.State.Waiting; w != nil {
			probeReason, detail = w.Reason, w.Message
		}
		break
	}
	if pod.Status.Phase == core.PodFailed && pod.Status.Reason != "" {
		message := pod.Status.Message
		if detail != "" {
			if message != "" {
				message += "; "
			}
			message += detail
		}
		return pod.Status.Reason, message
	}
	if probeReason != "" {
		return probeReason, detail
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodScheduled && condition.Status == core.ConditionFalse {
			return condition.Reason, condition.Message
		}
	}
	if pod.Status.Reason != "" {
		return pod.Status.Reason, pod.Status.Message
	}
	if pod.Status.Phase == "" {
		return "Pending", "Waiting for the Pod to start"
	}
	if pod.Status.Phase == core.PodSucceeded {
		return "MissingProbeResult", "Completed Pod has no successful probe container exit"
	}
	return string(pod.Status.Phase), pod.Status.Message
}

type probeParticipant struct {
	role string
	pod  *core.Pod
}

func (r *Check) participantProgress(ctx context.Context, c *api.CapabilityCheck, pods []probeParticipant, deadline bool) (bool, string, string) {
	// Report each unfinished participant. Prefer a concrete blocker over ordinary waiting.
	var messages []string
	reason := "Running"
	bestPriority := 0
	failed := false
	for _, participant := range pods {
		p := participant.pod
		phase, term := probePhase(p)
		if phase == core.PodSucceeded {
			continue
		}
		why, detail := r.waitingProgress(ctx, c, p)
		messages = append(messages, fmt.Sprintf("%s: %s %s", participant.role, why, detail))
		if deadline && term != nil && !finishedInTime(c, p) {
			continue
		}
		failed = failed || (phase == core.PodFailed && (!deadline || term != nil))
		priority := 0
		switch {
		case (p.Status.Phase == core.PodPending || p.Status.Phase == "") && why != "Pending" && why != "ContainerCreating":
			// A blocked peer can cause the other participant to time out.
			priority = 3
		case phase == core.PodFailed:
			priority = 2
		case p.Status.Phase == core.PodPending || p.Status.Phase == "":
			priority = 1
		}
		if priority > bestPriority {
			reason, bestPriority = why, priority
		}
	}
	return failed, reason, strings.Join(messages, " | ")
}

// Refresh diagnostics at the deadline without creating or advancing any resources.
func (r *Check) refreshDeadlineEvidence(ctx context.Context, c *api.CapabilityCheck) {
	var roles []string
	switch c.Status.Stage {
	case "ExpandClaim":
		r.expansionProgress(ctx, c, "Waiting for the volume to expand")
		return
	case execute:
		roles = []string{"runtime"}
	case writeMarker:
		roles = []string{"write"}
		if profile(c) == "SharedAccess" {
			roles = []string{"host", "peer"}
		}
	case readMarker:
		roles = []string{"read"}
	case "IsolationBaseline", "ApplyIsolation", "VerifyIsolation":
		roles = []string{"server", "allowed", "restricted"}
	case objectStage:
		roles = []string{"object"}
	case "CheckConnectivity":
		roles = []string{"connectivity"}
	case "RunApplication":
		roles = []string{"application"}
	default:
		return
	}
	var participants []probeParticipant
	for _, role := range roles {
		var p core.Pod
		key := client.ObjectKey{Namespace: c.Namespace, Name: childMeta(c, role).Name}
		if err := r.Reader.Get(ctx, key, &p); err != nil || !metav1.IsControlledBy(&p, c) {
			continue
		}
		if len(roles) > 1 {
			participants = append(participants, probeParticipant{role, &p})
			continue
		}
		// A successful reader can still be waiting for PVC capacity confirmation.
		if phase, _ := probePhase(&p); phase == core.PodSucceeded && role == "read" && profile(c) == "Expansion" && (c.Status.Reason == "Resizing" || c.Status.Reason == "ResizeWarning") {
			continue
		}
		why, detail := r.waitingProgress(ctx, c, &p)
		if why != "" && why != "Running" && (!genericPodWait(why) || genericPodWait(c.Status.Reason) || c.Status.Reason == "" || c.Status.DiagnosticPodUID != p.UID) {
			c.Status.Reason, c.Status.Message = why, detail
			if p.Status.Phase == core.PodFailed {
				return
			}
		}
	}
	if len(participants) > 0 {
		_, why, detail := r.participantProgress(ctx, c, participants, true)
		if detail != "" {
			c.Status.Reason, c.Status.Message = why, detail
		}
	}
}

func (r *Check) warning(ctx context.Context, obj client.Object) *core.Event {
	return r.latestWarning(ctx, obj, nil)
}

func (r *Check) latestWarning(ctx context.Context, obj client.Object, relevant func(*core.Event) bool) *core.Event {
	if obj.GetUID() == "" {
		return nil
	}
	var events core.EventList
	if err := r.Reader.List(ctx, &events, client.InNamespace(obj.GetNamespace()), client.MatchingFields{"involvedObject.uid": string(obj.GetUID()), "type": "Warning"}); err != nil {
		return nil
	}
	var latest *core.Event
	for i := range events.Items {
		e := &events.Items[i]
		if relevant != nil && !relevant(e) {
			continue
		}
		if latest == nil || lastOccurrence(e).After(lastOccurrence(latest)) {
			latest = e
		}
	}
	return latest
}

func lastOccurrence(e *core.Event) time.Time {
	latest := e.CreationTimestamp.Time
	for _, t := range []time.Time{e.LastTimestamp.Time, e.EventTime.Time} {
		if t.After(latest) {
			latest = t
		}
	}
	if e.Series != nil && e.Series.LastObservedTime.After(latest) {
		latest = e.Series.LastObservedTime.Time
	}
	return latest
}

var errChildReadForbidden = errors.New("cannot read child resource")

func childObject(role string) client.Object {
	var obj client.Object = &core.Pod{}
	if role == "service" {
		obj = &core.Service{}
	}
	if role == "ingress" {
		obj = &networking.NetworkPolicy{}
	}
	if role == "snapshot" {
		obj = snapshotObject("VolumeSnapshot")
	}
	if role == "volume" || role == "restore" {
		obj = &core.PersistentVolumeClaim{}
	}
	return obj
}

// Delete only this check's object, including if the name is reused between GET and DELETE.
func (r *Check) remove(ctx context.Context, c *api.CapabilityCheck, role string) (bool, error) {
	obj := childObject(role)
	key := client.ObjectKey{Namespace: c.Namespace, Name: childMeta(c, role).Name}
	if err := r.Reader.Get(ctx, key, obj); err != nil {
		if apierrors.IsForbidden(err) {
			return false, errors.Join(err, errChildReadForbidden)
		}
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(obj, c) {
		return false, fmt.Errorf("%w: %s", errForeignResource, obj.GetName())
	}
	if obj.GetDeletionTimestamp() == nil {
		// Completed writer must disappear before starting a reader.
		err := r.Delete(ctx, obj, client.Preconditions{UID: ptr.To(obj.GetUID())})
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	return false, nil
}

func (r *Check) cleanup(ctx context.Context, c *api.CapabilityCheck) (ctrl.Result, error) {
	if c.Status.Stage == resolve || (c.Status.Stage == provision && c.Status.ClaimUID == "" && c.Status.Reason == "Forbidden") {
		return ctrl.Result{}, nil
	}
	children := []string{"runtime"}
	if c.Spec.ObjectStorage != nil {
		if c.Status.Stage == objectCreate && c.Status.Reason == "Forbidden" && c.Status.ObjectProbeUID == "" {
			return ctrl.Result{}, nil
		}
		children = []string{"object", "object-cleanup"}
	}
	if c.Spec.Type == "Network" {
		children = []string{"connectivity"}
		if c.Spec.Network.Test == "Isolation" {
			children = []string{"restricted", "allowed", "server", "service", "ingress"}
		}
	}
	if c.Spec.Type == "Storage" {
		children = []string{"write", "read"}
		switch profile(c) {
		case "Snapshot":
			children = append(children, "restore")
			if c.Status.SnapshotUID != "" || c.Status.Stage == "CreateSnapshot" {
				children = append(children, "snapshot")
			}
		case "Application":
			children = append(children, "application")
		case "SharedAccess":
			children = []string{"host", "peer"}
		}
		children = append(children, "volume")
	}
	var cleanupErr error
	var pending bool
	for _, child := range children {
		gone, err := r.remove(ctx, c, child)
		if apierrors.IsForbidden(err) && c.Spec.Network != nil && c.Spec.Network.Test == "Isolation" && (c.Status.Isolation == nil || c.Status.Isolation.Objects[child] == "") && errors.Is(err, errChildReadForbidden) {
			continue
		}
		if errors.Is(err, errForeignResource) || meta.IsNoMatchError(err) || (apierrors.IsForbidden(err) && c.Status.Reason == "Forbidden" && c.Status.Stage == execute) {
			continue
		}
		if err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
			continue
		}
		if !gone {
			pending = true
		}
	}
	if cleanupErr != nil {
		return ctrl.Result{}, cleanupErr
	}
	if pending {
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}
	return ctrl.Result{}, nil
}
