package controller

import (
	"slices"
	"sort"
	"strings"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// Publish conclusions and a link to the latest check for each outcome.
// Execution details stay on the namespaced check.
func summarizeChecks(s *api.DiscoveryStatus, checks []api.CapabilityCheck) {
	byClass := map[types.UID][]*api.CapabilityCheck{}
	for i := range checks {
		c := &checks[i]
		if !retainedCheck(c) {
			continue
		}
		s.Facts.CompletedCheckCount++
		uid := c.Status.StorageClassUID
		if c.Spec.Type == "Runtime" {
			uid = c.Status.RuntimeClassUID
		}
		if uid != "" {
			byClass[uid] = append(byClass[uid], c)
		}
	}
	for _, group := range byClass {
		sort.Slice(group, func(i, j int) bool {
			a, b := group[i], group[j]
			if a.Status.CompletedAt.Equal(b.Status.CompletedAt) {
				return checkRef(a) < checkRef(b)
			}
			return a.Status.CompletedAt.After(b.Status.CompletedAt.Time)
		})
	}

	nodes := map[string]*api.NodeFact{}
	kvm := capability("KVMDevice", "", "Unknown")
	nested := capability("KVMNestedParameter", "", "Unknown")
	for i := range s.Nodes {
		n := &s.Nodes[i]
		nodes[n.Name] = n
		switch n.KVMNestedParameter {
		case "Enabled":
			nested.ObservedCount++
			nested.EligibleCount++
		case "Disabled":
			nested.EligibleCount++
		case "Unknown":
			nested.UnknownCount++
			nested.EligibleCount++
		}
		switch n.KVMDevice {
		case "Present":
			kvm.ObservedCount++
		case "Absent":
		default:
			kvm.UnknownCount++
		}
	}
	if kvm.ObservedCount > 0 {
		kvm.State = "Observed"
	} else if len(nodes) > 0 && kvm.UnknownCount == 0 {
		kvm.State = "Absent"
	}
	s.Capabilities = append(s.Capabilities, kvm)
	if nested.EligibleCount > 0 {
		if nested.ObservedCount > 0 {
			nested.State = "Observed"
		} else if nested.UnknownCount == 0 {
			nested.State = "Disabled"
		}
		s.Capabilities = append(s.Capabilities, nested)
	}
	for _, rc := range s.Facts.RuntimeClasses {
		c := capability("RuntimeExecution", rc.Name, "Configured")
		selector := labels.Everything()
		if rc.Scheduling != nil {
			selector = labels.SelectorFromSet(rc.Scheduling.NodeSelector)
		}
		for _, n := range nodes {
			if selector.Matches(labels.Set(n.TopologyLabels)) {
				c.EligibleCount++
				if len(n.RuntimeHandlers) == 0 {
					c.UnknownCount++
				} else if slices.Contains(n.RuntimeHandlers, rc.Handler) {
					c.ObservedCount++
				}
			}
		}
		if c.ObservedCount > 0 {
			c.State = "Observed"
		}
		for _, check := range byClass[rc.UID] {
			if check.Spec.RuntimeProbe != nil && check.Status.Phase != "Succeeded" {
				continue
			} // A workload command can fail independently of its class.
			role := "runtime"
			if check.Spec.RuntimeProbe != nil {
				role = "workload"
			}
			if check.Status.Phase == "Succeeded" {
				proof := check.Status.ProbeNodes[role]
				n := nodes[proof.Name]
				if n == nil || !selector.Matches(labels.Set(n.TopologyLabels)) || !verifyNode(&c, nodes, proof) {
					continue
				}
			}
			outcome(&c, check, check.Status.Phase)
		}
		s.Capabilities = append(s.Capabilities, c)
	}
	for _, name := range s.Facts.ClasslessCSIDrivers {
		p, _ := identify(name)
		c := capability("CSIDriverRegistration", name, "Observed")
		c.Provider, c.Product = p.provider, p.name
		c.CloudProvider = cloudProvider(p)
		c.StorageType, c.Protocol, c.Source = p.storageType, p.protocol, "CSIDriver.metadata.name"
		for _, n := range nodes {
			if slices.Contains(n.CSIDrivers, name) {
				c.ObservedCount++
			}
		}
		s.Capabilities = append(s.Capabilities, c)
	}
	for _, sc := range s.Facts.StorageClasses {
		driver := capability("StorageDriver", sc.Name, "Unknown")
		p, known := identify(sc.Provisioner)
		if known {
			driver.State, driver.Provider, driver.Product = "Identified", p.provider, p.name
			driver.CloudProvider = cloudProvider(p)
		}
		for _, n := range nodes {
			if matchesTopology(n.TopologyLabels, sc.AllowedTopologies) {
				driver.EligibleCount++
			}
			if slices.Contains(n.CSIDrivers, sc.Provisioner) {
				driver.ObservedCount++
			}
		}
		s.Capabilities = append(s.Capabilities, driver)
		s.Capabilities = append(s.Capabilities, storageProtocol(sc, p))
		s.Capabilities = append(s.Capabilities, storageResults(sc, s.Facts.SnapshotClasses, byClass[sc.UID], nodes)...)
	}
	for i := range s.Nodes {
		slices.SortFunc(s.Nodes[i].Verified, func(a, b api.CapabilityRef) int {
			if a.Resource != b.Resource {
				return strings.Compare(a.Resource, b.Resource)
			}
			return strings.Compare(a.Name, b.Name)
		})
	}
}

func capability(name, resource, state string) api.Capability {
	return api.Capability{CapabilityRef: api.CapabilityRef{Name: name, Resource: resource}, State: state}
}

func checkRef(c *api.CapabilityCheck) string { return c.Namespace + "/" + c.Name }

func outcome(c *api.Capability, check *api.CapabilityCheck, phase string) {
	if phase == "Succeeded" {
		if c.LastSuccess == "" {
			c.LastSuccess = checkRef(check)
		}
		c.State = "Verified"
	} else {
		if c.LastFailure == "" {
			c.LastFailure = checkRef(check)
		}
		if phase == "Failed" {
			c.State = "CheckFailed"
		} else if c.State != "CheckFailed" {
			c.State = "Inconclusive"
		}
	}
	if c.LastFailure != "" && c.LastSuccess != "" {
		c.State = "Mixed"
	}
}

func verifyNode(c *api.Capability, nodes map[string]*api.NodeFact, proof api.ProbeNode) bool {
	n := nodes[proof.Name]
	if n == nil || proof.UID == "" || n.UID != proof.UID {
		return false
	}
	if !slices.Contains(n.Verified, c.CapabilityRef) {
		n.Verified = append(n.Verified, c.CapabilityRef)
		c.VerifiedCount++
	}
	return true
}

func storageResults(sc api.StorageClassInfo, snapshots []api.SnapshotClassFact, checks []*api.CapabilityCheck, nodes map[string]*api.NodeFact) []api.Capability {
	results := map[string]*api.Capability{}
	get := func(name string) *api.Capability {
		if results[name] == nil {
			c := capability(name, sc.Name, "")
			results[name] = &c
		}
		return results[name]
	}
	if sc.AllowVolumeExpansion {
		get("Expansion").State = "Declared"
	}
	for _, snap := range snapshots {
		if snap.Driver == sc.Provisioner {
			get("Snapshot").State = "Declared"
			break
		}
	}
	for _, check := range checks {
		st := &check.Status
		if st.VolumeName != "" {
			outcome(get("Binding"), check, "Succeeded")
			if st.ProvisionedBy == sc.Provisioner {
				outcome(get("DynamicProvisioning"), check, "Succeeded")
			}
		}
		test := profile(check)
		c := get(test)
		phase := st.Phase
		legacyWriter := test == "Application" && (st.Stage == writeMarker || st.Stage == release)
		legacyExchange := test == "SharedAccess" && st.Reason != sharedExchangeVerified
		if legacyWriter || (phase == "Succeeded" && (legacyExchange || !confirmedFSGroup(check, test))) {
			phase = "Inconclusive"
			if c.State == "" {
				c.State = phase
			}
		} else {
			outcome(c, check, phase)
		}
		for role, proof := range st.ProbeNodes {
			// Every recorded storage probe started with the selected PVC mounted.
			if m := get("Mount"); verifyNode(m, nodes, proof) {
				outcome(m, check, "Succeeded")
			}
			if phase == "Succeeded" && performedTest(test, role) {
				verifyNode(c, nodes, proof)
			}
		}
	}
	var out []api.Capability
	for _, c := range results {
		if c.State != "" {
			out = append(out, *c)
		}
	}
	slices.SortFunc(out, func(a, b api.Capability) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func performedTest(test, role string) bool {
	switch test {
	case "FileSemantics":
		return role == "write"
	case "Snapshot", "Expansion":
		return role == "read"
	case "Application":
		return role == "application"
	case "SharedAccess":
		return role == "host" || role == "peer"
	default: // Persistence and Migration
		return role == "write" || role == "read"
	}
}

func confirmedFSGroup(check *api.CapabilityCheck, test string) bool {
	if check.Spec.FSGroup == nil {
		return true
	}
	roles := []string{"write", "read"}
	switch test {
	case "Application":
		roles = []string{"application"}
	case "SharedAccess":
		roles = []string{"host", "peer"}
	}
	for _, role := range roles {
		g := check.Status.AdmittedVolumeGroups[role]
		if g.FSGroup == nil || *g.FSGroup != *check.Spec.FSGroup {
			return false
		}
	}
	return true
}
