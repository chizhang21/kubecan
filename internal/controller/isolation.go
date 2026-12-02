package controller

import (
	"context"
	"encoding/json"
	"maps"
	"net"
	"slices"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	networking "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const isolationPhase = "kubecan.io/isolation-policy"

func isolationLabels(c *api.CapabilityCheck, role string) map[string]string {
	return map[string]string{"kubecan.io/network-check": string(c.UID), "kubecan.io/network-role": role}
}

func isolationService(c *api.CapabilityCheck) *core.Service {
	return &core.Service{ObjectMeta: childMeta(c, "service"), Spec: core.ServiceSpec{Type: core.ServiceTypeClusterIP,
		Selector: isolationLabels(c, "server"), Ports: []core.ServicePort{{Protocol: core.ProtocolTCP, Port: 8080, TargetPort: intstr.FromInt32(8080)}}}}
}

func isolationPolicy(c *api.CapabilityCheck) *networking.NetworkPolicy {
	port := intstr.FromInt32(8080)
	return &networking.NetworkPolicy{ObjectMeta: childMeta(c, "ingress"), Spec: networking.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{MatchLabels: isolationLabels(c, "server")}, PolicyTypes: []networking.PolicyType{networking.PolicyTypeIngress},
		Ingress: []networking.NetworkPolicyIngressRule{{Ports: []networking.NetworkPolicyPort{{Protocol: ptr.To(core.ProtocolTCP), Port: &port}},
			From: []networking.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: isolationLabels(c, "allowed")}}}}}}}
}

func isolationPod(c *api.CapabilityCheck, role, ip string) *core.Pod {
	p := workload(c, role)
	ctr := &p.Spec.Containers[0]
	p.Labels = isolationLabels(c, role)
	if role == "server" {
		ctr.Args = []string{"isolation-server", string(c.UID)}
		ctr.ReadinessProbe = &core.Probe{ProbeHandler: core.ProbeHandler{HTTPGet: &core.HTTPGetAction{Path: "/marker", Port: intstr.FromInt32(8080)}}, PeriodSeconds: 2}
		return p
	}
	applyNetworkIdentity(p, c.Spec.Network)
	if p.Labels == nil {
		p.Labels = map[string]string{}
	}
	maps.Copy(p.Labels, isolationLabels(c, role))
	ctr.Args = []string{"isolation-client", role, net.JoinHostPort(ip, "8080"), string(c.UID)}
	ctr.ReadinessProbe = &core.Probe{ProbeHandler: core.ProbeHandler{Exec: &core.ExecAction{Command: []string{"/kubecan", "isolation-ready"}}}, PeriodSeconds: 2, TimeoutSeconds: 3}
	ctr.VolumeMounts = []core.VolumeMount{{Name: "scratch", MountPath: "/tmp"}, {Name: "phase", MountPath: "/etc/kubecan", ReadOnly: true}}
	p.Spec.Volumes = []core.Volume{{Name: "scratch", VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{}}},
		{Name: "phase", VolumeSource: core.VolumeSource{DownwardAPI: &core.DownwardAPIVolumeSource{Items: []core.DownwardAPIVolumeFile{{Path: "policy", FieldRef: &core.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.annotations['" + isolationPhase + "']"}}}}}}}
	return p
}

func inconclusive(c *api.CapabilityCheck, reason, detail string) {
	fail(c, reason, detail)
	c.Status.Phase = "Inconclusive"
}

func (r *Check) isolationObject(ctx context.Context, c *api.CapabilityCheck, role string, want, live client.Object) (bool, error) {
	uid := c.Status.Isolation.Objects[role]
	if uid == "" {
		if err := r.ensure(ctx, c, want, live); err != nil {
			return false, err
		}
	} else {
		err := r.Reader.Get(ctx, client.ObjectKeyFromObject(want), live)
		if err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		if err != nil || live.GetUID() != uid || !metav1.IsControlledBy(live, c) {
			inconclusive(c, "IsolationObjectChanged", role+" was deleted or replaced during the check")
			return false, nil
		}
	}
	if live.GetDeletionTimestamp() != nil {
		inconclusive(c, "IsolationObjectChanged", role+" is being deleted")
		return false, nil
	}
	c.Status.Isolation.Objects[role] = live.GetUID()
	return true, nil
}

func (r *Check) isolation(ctx context.Context, c *api.CapabilityCheck, deadline bool) error {
	if deadline {
		if c.Status.Isolation == nil {
			return nil
		}
		for _, role := range []string{"server", "allowed", "restricted", "service", "ingress"} {
			if c.Status.Isolation.Objects[role] == "" {
				return nil
			}
		}
	}
	if c.Status.Isolation == nil {
		c.Status.Isolation = &api.IsolationStatus{Objects: map[string]types.UID{}}
	}
	s := c.Status.Isolation
	if s.Objects == nil {
		s.Objects = map[string]types.UID{}
	}
	wantSvc := isolationService(c)
	var svc core.Service
	if ok, err := r.isolationObject(ctx, c, "service", wantSvc, &svc); !ok {
		return err
	}
	if ptr.Deref(svc.Spec.InternalTrafficPolicy, core.ServiceInternalTrafficPolicyCluster) != core.ServiceInternalTrafficPolicyCluster || svc.Spec.Type != core.ServiceTypeClusterIP || !maps.Equal(svc.Spec.Selector, wantSvc.Spec.Selector) || len(svc.Spec.Ports) != 1 || !equality.Semantic.DeepEqual(svc.Spec.Ports, wantSvc.Spec.Ports) || svc.Spec.PublishNotReadyAddresses || net.ParseIP(svc.Spec.ClusterIP) == nil {
		inconclusive(c, "IsolationServiceChanged", "Service must route its cluster IP and TCP port to the check server")
		return nil
	}
	pods := map[string]*core.Pod{}
	for _, role := range []string{"server", "allowed", "restricted"} {
		want := isolationPod(c, role, svc.Spec.ClusterIP)
		p := &core.Pod{}
		if ok, err := r.isolationObject(ctx, c, role, want, p); !ok {
			return err
		}
		if ok, err := r.inspectProbe(ctx, c, role, p, want); !ok {
			return err
		}
		if c.Spec.NodeName != "" && p.Spec.NodeName != "" && p.Spec.NodeName != c.Spec.NodeName {
			inconclusive(c, "PlacementMismatch", role+" ran outside the requested node")
			return nil
		}
		phase, term := probePhase(p)
		if deadline && role != "server" && (term == nil || term.FinishedAt.IsZero() || term.FinishedAt.After(c.CreationTimestamp.Add(probeDeadline))) {
			return nil
		}
		// The clients independently attest the endpoint throughout their observation window.
		if !(role == "server" && deadline) && (phase == core.PodFailed || (role == "server" && term != nil)) {
			why, detail := podProgress(p)
			inconclusive(c, why, role+": "+detail)
			return nil
		}
		if role == "server" && !s.BaselineVerified && !slices.ContainsFunc(p.Status.Conditions, func(cond core.PodCondition) bool {
			return cond.Type == core.PodReady && cond.Status == core.ConditionTrue
		}) {
			c.Status.Reason, c.Status.Message = r.waitingProgress(ctx, c, p)
			return nil
		}
		pods[role] = p
	}
	if c.Status.Stage == "IsolationBaseline" {
		for _, role := range []string{"allowed", "restricted"} {
			p := pods[role]
			if _, term := probePhase(p); term != nil {
				var receipt api.IsolationResult
				_ = json.Unmarshal([]byte(term.Message), &receipt)
				inconclusive(c, "IsolationBaselineFailed", role+" could not establish the baseline: "+receipt.Message)
				return nil
			}
			if !slices.ContainsFunc(p.Status.ContainerStatuses, func(s core.ContainerStatus) bool { return s.Name == "probe" && s.Ready }) {
				c.Status.Reason, c.Status.Message = r.waitingProgress(ctx, c, p)
				return nil
			}
		}
		s.BaselineVerified = true
		next(c, "ApplyIsolation")
		return nil
	}
	if !s.BaselineVerified {
		inconclusive(c, "MissingIsolationBaseline", "Client baseline evidence is missing")
		return nil
	}
	want := isolationPolicy(c)
	var policy networking.NetworkPolicy
	if ok, err := r.isolationObject(ctx, c, "ingress", want, &policy); !ok {
		return err
	}
	if !equality.Semantic.DeepEqual(want.Spec, policy.Spec) {
		inconclusive(c, "IsolationPolicyChanged", "The admitted ingress rules or selectors differ from the probe")
		return nil
	}
	if c.Status.Stage == "ApplyIsolation" {
		next(c, "VerifyIsolation")
		return nil
	}
	for _, role := range []string{"restricted", "allowed"} {
		p := pods[role]
		_, term := probePhase(p)
		if term == nil {
			if p.Annotations[isolationPhase] != string(policy.UID) {
				before := p.DeepCopy()
				if p.Annotations == nil {
					p.Annotations = map[string]string{}
				}
				p.Annotations[isolationPhase] = string(policy.UID)
				return r.Patch(ctx, p, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
			}
			c.Status.Reason, c.Status.Message = "AwaitingIsolationResult", "Waiting for "+role+" client after applying the policy"
			return nil
		}
		var result api.IsolationResult
		decodeErr := json.Unmarshal([]byte(term.Message), &result)
		if decodeErr == nil && role == "allowed" && result.PolicyUID == string(policy.UID) && result.State == "ControlInterrupted" {
			s.Allowed = result.State
			inconclusive(c, "IsolationControlInterrupted", result.Message)
			return nil
		}
		if decodeErr != nil || (role == "allowed" && result.State == "Reachable" && !result.ContinuousControl) || result.PolicyUID != string(policy.UID) || (result.State != "Blocked" && result.State != "Reachable") {
			inconclusive(c, "MissingIsolationEvidence", role+" client returned no conclusive observation for this policy: "+result.Message)
			return nil
		}
		if role == "restricted" {
			s.Restricted = result.State
		} else {
			s.Allowed = result.State
		}
	}
	if s.Allowed != "Reachable" {
		inconclusive(c, "AllowedClientUnreachable", "The permitted client could not reach the same server after the policy")
	}
	if s.Allowed == "Reachable" && s.Restricted != "Blocked" {
		fail(c, "PolicyNotEnforced", "The restricted client continued to reach the server")
	}
	if s.Allowed == "Reachable" && s.Restricted == "Blocked" {
		complete(c, "Restricted client blocked and permitted client reached the same Service after ingress policy creation")
	}
	return nil
}
