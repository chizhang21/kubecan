package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"k8s.io/apimachinery/pkg/labels"
	"slices"
	"sort"
	"strings"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"github.com/chizhang21/kubecan/internal/nodeagent"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const snapshotGroup = "snapshot.storage.k8s.io"

func snapshotObject(kind string) *unstructured.Unstructured {
	o := &unstructured.Unstructured{}
	o.SetGroupVersionKind(schema.GroupVersionKind{Group: snapshotGroup, Version: "v1", Kind: kind})
	return o
}

func (r *Discovery) describe(ctx context.Context, status *api.DiscoveryStatus, nodes []core.Node, store storageInventory) error {
	facts := &status.Facts
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Name < nodes[j].Name })
	observations, agentErr := r.nodeReports(ctx, nodes, facts.RuntimeClasses)
	keys := map[string]bool{}
	for _, c := range facts.RuntimeClasses {
		if c.Scheduling != nil {
			for k := range c.Scheduling.NodeSelector {
				keys[k] = true
			}
		}
	}
	for _, c := range facts.StorageClasses {
		for _, term := range c.AllowedTopologies {
			for _, e := range term.MatchLabelExpressions {
				keys[e.Key] = true
			}
		}
	}
	for _, n := range nodes {
		f := api.NodeFact{Name: n.Name, UID: n.UID, AgentStatus: "Missing", CSIDrivers: store.NodeDrivers[n.Name]}
		if needsKVMProbe(&n, facts.RuntimeClasses) {
			f.KVMNestedParameter = "Unknown"
		}
		for k := range keys {
			if v, ok := n.Labels[k]; ok {
				if f.TopologyLabels == nil {
					f.TopologyLabels = map[string]string{}
				}
				f.TopologyLabels[k] = v
			}
		}
		for _, h := range n.Status.RuntimeHandlers {
			f.RuntimeHandlers = append(f.RuntimeHandlers, h.Name)
		}
		sort.Strings(f.RuntimeHandlers)
		if obs, ok := observations[n.Name]; ok {
			age := time.Since(obs.ObservedAt.Time)
			if age >= -time.Minute && age < nodeagent.Freshness {
				f.AgentStatus = "Fresh"
				f.KVMDevice = obs.KVMDevice
				if obs.Probe != nil {
					f.KVMNestedParameter = obs.Probe.Nested
				}
			} else {
				f.AgentStatus = "Stale"
			}
		}
		status.Nodes = append(status.Nodes, f)
	}
	facts.NodeCount = len(status.Nodes)
	classes := &unstructured.UnstructuredList{}
	classes.SetGroupVersionKind(schema.GroupVersionKind{Group: snapshotGroup, Version: "v1", Kind: "VolumeSnapshotClassList"})
	err := r.Reader.List(ctx, classes)
	switch {
	case meta.IsNoMatchError(err) || apierrors.IsNotFound(err):
		facts.SnapshotAPI = "Absent"
	case err != nil:
		facts.SnapshotAPI = "Unknown"
	default:
		facts.SnapshotAPI = "Present"
		for _, c := range classes.Items {
			driver, _, _ := unstructured.NestedString(c.Object, "driver")
			policy, _, _ := unstructured.NestedString(c.Object, "deletionPolicy")
			facts.SnapshotClasses = append(facts.SnapshotClasses, api.SnapshotClassFact{Name: c.GetName(), Driver: driver, DeletionPolicy: policy})
		}
		sort.Slice(facts.SnapshotClasses, func(i, j int) bool { return facts.SnapshotClasses[i].Name < facts.SnapshotClasses[j].Name })
	}
	var checks api.CapabilityCheckList
	if err := r.List(ctx, &checks); err != nil {
		return err
	}
	summarizeChecks(status, checks.Items)
	for i := range status.Capabilities {
		c := &status.Capabilities[i]
		if c.Name == "StorageDriver" {
			c.CostHint = store.CostHints[c.Resource]
		}
	}
	if facts.SnapshotAPI == "Unknown" {
		return errors.Join(agentErr, fmt.Errorf("list snapshot classes: %w", err))
	}
	return agentErr
}

func needsKVMProbe(n *core.Node, classes []api.RuntimeClassInfo) bool {
	if n.Labels[core.LabelOSStable] != "linux" {
		return false
	}
	if n.Labels["kubecan.io/probe-kvm"] == "true" {
		return true
	}
	for _, rc := range classes {
		if rc.Handler != "kata" && !strings.HasPrefix(rc.Handler, "kata-") {
			continue
		}
		if rc.Scheduling == nil || labels.SelectorFromSet(rc.Scheduling.NodeSelector).Matches(labels.Set(n.Labels)) {
			return true
		}
	}
	return false
}

func (r *Discovery) nodeReports(ctx context.Context, nodes []core.Node, classes []api.RuntimeClassInfo) (map[string]nodeagent.Observation, error) {
	result := map[string]nodeagent.Observation{}
	var ds apps.DaemonSet
	ns := r.Namespace
	if ns == "" {
		ns = "kubecan-system"
	}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: "kubecan-node"}, &ds); err != nil {
		return result, client.IgnoreNotFound(err)
	}
	var pods core.PodList
	if err := r.Reader.List(ctx, &pods, client.InNamespace(ns), client.MatchingLabels{"app": "kubecan-node"}); err != nil {
		return nil, err
	}
	var reports core.ConfigMapList
	if err := r.Reader.List(ctx, &reports, client.InNamespace(ns), client.MatchingLabels{nodeagent.Label: "true"}); err != nil {
		return nil, err
	}
	byNode := make(map[string]*core.Node, len(nodes))
	for i := range nodes {
		byNode[nodes[i].Name] = &nodes[i]
	}
	active := map[string]*core.Pod{}
	requests := map[string]string{}
	ambiguous := map[string]string{}
	for i := range pods.Items {
		p := &pods.Items[i]
		n := byNode[p.Spec.NodeName]
		if n == nil || p.DeletionTimestamp != nil || p.Status.Phase != core.PodRunning || !metav1.IsControlledBy(p, &ds) || n.UID == "" || n.DeletionTimestamp != nil || n.CreationTimestamp.IsZero() {
			continue
		}
		assigned := podAssignmentTime(p)
		if n.CreationTimestamp.After(assigned.Time) {
			continue
		}
		active[nodeagent.Prefix+string(p.UID)] = p
		request := ""
		if n.CreationTimestamp.Equal(&assigned) {
			// API timestamps have second precision. Ask the running agent to acknowledge this incarnation.
			ambiguous[p.Name] = string(n.UID)
			request = "baseline:" + string(n.UID)
		}
		if needsKVMProbe(n, classes) {
			request = nodeagent.ProbeName + ":" + string(n.UID)
		}
		requests[p.Name] = request
		if p.Annotations[nodeagent.ProbeAnnotation] == request {
			continue
		}
		base := p.DeepCopy()
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		if request == "" {
			delete(p.Annotations, nodeagent.ProbeAnnotation)
		} else {
			p.Annotations[nodeagent.ProbeAnnotation] = request
		}
		if err := r.Patch(ctx, p, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			log.FromContext(ctx).Error(err, "Update node probe request", "pod", p.Name, "node", n.Name)
		}
	}
	for _, cm := range reports.Items {
		p := active[cm.Name]
		if p == nil || len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].UID != p.UID || cm.OwnerReferences[0].Name != p.Name {
			continue
		}
		var o nodeagent.Observation
		if json.Unmarshal([]byte(cm.Data["observation"]), &o) != nil || o.ObservedAt.IsZero() {
			continue
		}
		if uid := ambiguous[p.Name]; uid != "" && o.NodeUID != uid {
			continue
		}
		if v := o.Probe; v != nil {
			age := time.Since(v.CheckedAt.Time)
			if requests[p.Name] == "" || v.Request != requests[p.Name] || age < -time.Minute || age >= nodeagent.Freshness {
				o.Probe = nil
			}
		}
		if prev, ok := result[p.Spec.NodeName]; !ok || o.ObservedAt.After(prev.ObservedAt.Time) {
			result[p.Spec.NodeName] = o
		}
	}
	return result, nil
}

func matchesTopology(nodeLabels map[string]string, terms []core.TopologySelectorTerm) bool {
	for _, term := range terms {
		matches := len(term.MatchLabelExpressions) > 0
		for _, rule := range term.MatchLabelExpressions {
			value, found := nodeLabels[rule.Key]
			if !found || !slices.Contains(rule.Values, value) {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}
	return len(terms) == 0
}
