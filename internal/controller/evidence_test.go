package controller

import (
	"slices"
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	node "k8s.io/api/node/v1"
)

func TestCapabilitiesTraceBackToFacts(t *testing.T) {
	s := api.DiscoveryStatus{
		Nodes: []api.NodeFact{
			{Name: "east", UID: "east-node", RuntimeHandlers: []string{"kata"}, KVMDevice: "Present", TopologyLabels: map[string]string{"zone": "east"}},
			{Name: "west", UID: "west-node", CSIDrivers: []string{"csi.san.synology.com"}, AgentStatus: "Stale", TopologyLabels: map[string]string{"zone": "west"}},
		},
		Facts: api.DiscoveryFacts{
			RuntimeClasses: []api.RuntimeClassInfo{{Name: "sandbox", Handler: "kata", UID: "rc", Scheduling: &node.Scheduling{NodeSelector: map[string]string{"zone": "east"}}}},
			StorageClasses: []api.StorageClassInfo{
				{Name: "work", UID: "current", Provisioner: "csi.san.synology.com", Protocol: "nfs", AllowVolumeExpansion: true, AllowedTopologies: []core.TopologySelectorTerm{{MatchLabelExpressions: []core.TopologySelectorLabelRequirement{{Key: "zone", Values: []string{"west"}}}}}},
				{Name: "synology-fake", UID: "other", Provisioner: "unlisted.example"},
			},
		},
	}
	old := finishedCheck("old", "Expansion", "Succeeded", 1)
	old.Status.StorageClassUID = "deleted"
	good := finishedCheck("good", "Persistence", "Succeeded", 2)
	good.Status.StorageClassUID, good.Status.VolumeName, good.Status.ProvisionedBy = "current", "pv", "csi.san.synology.com"
	good.Status.ProbeNodes = map[string]api.ProbeNode{"write": {Name: "west", UID: "west-node"}}
	bad := finishedCheck("bad", "Persistence", "Failed", 3)
	bad.Status.StorageClassUID = "current"
	bad.Status.ProbeNodes = nil
	summarizeChecks(&s, []api.CapabilityCheck{old, good, bad})
	caps := s.Capabilities
	get := func(name, resource string) api.Capability {
		t.Helper()
		for _, c := range caps {
			if c.Name == name && c.Resource == resource {
				return c
			}
		}
		t.Fatalf("missing %s for %s", name, resource)
		return api.Capability{}
	}
	driver := get("StorageDriver", "work")
	if driver.Provider != "Synology" || driver.ObservedCount != 1 || driver.EligibleCount != 1 {
		t.Fatal(driver)
	}
	if c := get("StorageDriver", "synology-fake"); c.State != "Unknown" || c.Provider != "" {
		t.Fatal(c)
	}
	if c := get("StorageProtocol", "work"); c.Protocol != "nfs" {
		t.Fatal(c)
	}
	if c := get("KVMDevice", ""); c.UnknownCount != 1 {
		t.Fatal(c)
	}
	if c := get("RuntimeExecution", "sandbox"); c.State != "Observed" || c.ObservedCount != 1 || c.VerifiedCount != 0 {
		t.Fatal(c)
	}
	if c := get("Expansion", "work"); c.State != "Declared" || c.LastSuccess != "" {
		t.Fatal(c)
	}
	if c := get("Persistence", "work"); c.State != "Mixed" || c.LastFailure != "team/bad" || !slices.Equal(verifiedNames(s, c), []string{"west"}) {
		t.Fatal(c)
	}
	for _, stage := range []string{"DynamicProvisioning", "Binding", "Mount"} {
		if c := get(stage, "work"); c.State != "Verified" || c.LastSuccess != "team/good" {
			t.Fatal(c)
		}
	}
}

func TestDriverIdentityUsesPublishedProvisioner(t *testing.T) {
	for name, want := range map[string]string{"ebs.csi.aws.com": "AWS", "rook-ceph.rbd.csi.ceph.com": "Ceph", "nfs.csi.k8s.io": "Kubernetes SIG Storage", "fakerd.rbd.csi.ceph.com.invalid": "", "fakerbd.csi.ceph.com": ""} {
		got, ok := identify(name)
		if got.provider != want || ok != (want != "") {
			t.Errorf("%s: %+v %t", name, got, ok)
		}
	}
}

func TestFilesystemExpansionRequiresMeasuredGrowth(t *testing.T) {
	for _, tc := range []struct {
		after  string
		ok     bool
		reason string
	}{{"200", true, ""}, {"100", false, "FilesystemDidNotGrow"}, {"", false, "MissingFilesystemSize"}} {
		var c api.CapabilityCheck
		if !recordSize(&c, "100", true) || recordSize(&c, tc.after, false) != tc.ok || c.Status.Reason != tc.reason {
			t.Fatal(tc, c.Status)
		}
	}
}

func TestSelectorChangeRemovesHistoricalRuntimeCoverage(t *testing.T) {
	check := finishedCheck("runtime", "", "Succeeded", 2)
	check.Spec = api.CheckSpec{Type: "Runtime", RuntimeClassName: "sandbox"}
	check.Status.RuntimeClassUID = "rc"
	check.Status.ProbeNodes = map[string]api.ProbeNode{"runtime": {Name: "worker", UID: "same", PodUID: "old-pod"}}
	for _, zone := range []string{"east", "west"} {
		s := api.DiscoveryStatus{
			Facts: api.DiscoveryFacts{RuntimeClasses: []api.RuntimeClassInfo{{Name: "sandbox", UID: "rc", Scheduling: &node.Scheduling{NodeSelector: map[string]string{"zone": "east"}}}}},
			Nodes: []api.NodeFact{{Name: "worker", UID: "same", TopologyLabels: map[string]string{"zone": zone}}},
		}
		summarizeChecks(&s, []api.CapabilityCheck{check})
		got := findCapability(t, s.Capabilities, "RuntimeExecution")
		current := zone == "east"
		if (got.State == "Verified") != current || got.EligibleCount != got.VerifiedCount || (len(s.Nodes[0].Verified) > 0) != current || s.Facts.CompletedCheckCount != 1 {
			t.Fatal(zone, got, s.Nodes)
		}
	}
}

func TestLegacySharedSuccessKeepsOnlyMountEvidence(t *testing.T) {
	c := finishedCheck("old", "SharedAccess", "Succeeded", 1)
	c.Status.Reason = "ProbeCompleted"
	s := discoveryWithChecks(t, []api.CapabilityCheck{c})
	if got := findCapability(t, s.Capabilities, "SharedAccess"); got.State != "Inconclusive" || got.VerifiedCount != 0 {
		t.Fatal(got)
	}
	if got := findCapability(t, s.Capabilities, "Mount"); got.State != "Verified" || got.VerifiedCount != 2 {
		t.Fatal(got)
	}
}
