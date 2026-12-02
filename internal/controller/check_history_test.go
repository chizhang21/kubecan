package controller

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func finishedCheck(name, test, phase string, second int64) api.CapabilityCheck {
	when := metav1.Unix(second, 0)
	proofs := map[string]api.ProbeNode{"write": {Name: "a", UID: "uid-a"}, "read": {Name: "b", UID: "uid-b"}}
	reason := "ProbeCompleted"
	switch test {
	case "Application":
		proofs["application"] = proofs["read"]
		delete(proofs, "read")
	case "SharedAccess":
		reason = sharedExchangeVerified
		proofs = map[string]api.ProbeNode{"host": proofs["write"], "peer": proofs["read"]}
	}
	return api.CapabilityCheck{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name, UID: types.UID("check-" + name)},
		Spec:       api.CheckSpec{Type: "Storage", StorageClassName: "workspace", StorageTest: test},
		Status:     api.CheckStatus{StorageClassUID: "sc", WriterNode: "a", ReaderNode: "b", NodeName: "b", ProbeNodes: proofs, Phase: phase, Reason: reason, CompletedAt: &when},
	}
}

func discoveryWithChecks(t *testing.T, checks []api.CapabilityCheck) api.DiscoveryStatus {
	t.Helper()
	s := api.DiscoveryStatus{Nodes: []api.NodeFact{{Name: "a", UID: "uid-a"}, {Name: "b", UID: "uid-b"}}, Facts: api.DiscoveryFacts{
		RuntimeClasses: []api.RuntimeClassInfo{{Name: "sandbox", UID: "rc"}},
		StorageClasses: []api.StorageClassInfo{{Name: "workspace", UID: "sc", Provisioner: "test.csi"}},
	}}
	summarizeChecks(&s, checks)
	return s
}

func findCapability(t *testing.T, caps []api.Capability, name string) api.Capability {
	t.Helper()
	for _, c := range caps {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("missing capability %s", name)
	return api.Capability{}
}

func verifiedNames(s api.DiscoveryStatus, c api.Capability) []string {
	var names []string
	for _, n := range s.Nodes {
		if slices.Contains(n.Verified, c.CapabilityRef) {
			names = append(names, n.Name)
		}
	}
	return names
}

func TestVerifiedNodesFollowProbeRoles(t *testing.T) {
	for _, tc := range []struct {
		test string
		want []string
	}{
		{"Application", []string{"b"}}, {"FileSemantics", []string{"a"}}, {"Expansion", []string{"b"}}, {"Snapshot", []string{"b"}},
		{"Persistence", []string{"a", "b"}}, {"Migration", []string{"a", "b"}}, {"SharedAccess", []string{"a", "b"}},
	} {
		t.Run(tc.test, func(t *testing.T) {
			c := finishedCheck("run", tc.test, "Succeeded", 1)
			s := discoveryWithChecks(t, []api.CapabilityCheck{c})
			cap := findCapability(t, s.Capabilities, tc.test)
			if cap.VerifiedCount != len(tc.want) || !slices.Equal(verifiedNames(s, cap), tc.want) {
				t.Fatal(cap, s.Nodes)
			}
			if mount := findCapability(t, s.Capabilities, "Mount"); mount.VerifiedCount != 2 {
				t.Fatal(mount)
			}
		})
	}
}

func TestLegacyAndReplacedNodesCannotVerifyRuntime(t *testing.T) {
	for _, uid := range []types.UID{"", "old-uid", "uid-b"} {
		c := finishedCheck("run", "", "Succeeded", 1)
		c.Spec = api.CheckSpec{Type: "Runtime", RuntimeClassName: "sandbox"}
		c.Status.RuntimeClassUID = "rc"
		c.Status.ProbeNodes = nil
		if uid != "" {
			c.Status.ProbeNodes = map[string]api.ProbeNode{"runtime": {Name: "b", UID: uid}}
		}
		s := discoveryWithChecks(t, []api.CapabilityCheck{c})
		cap := findCapability(t, s.Capabilities, "RuntimeExecution")
		if uid == "uid-b" {
			if cap.State != "Verified" || !slices.Equal(verifiedNames(s, cap), []string{"b"}) {
				t.Fatal(cap)
			}
		} else if cap.State == "Verified" || cap.VerifiedCount != 0 || cap.LastSuccess != "" {
			t.Fatal(uid, cap)
		}
		if s.Facts.CompletedCheckCount != 1 {
			t.Fatal(s.Facts)
		}
	}
}

func TestStorageProofsFromTwoIncarnationsAreKeptSeparate(t *testing.T) {
	c := finishedCheck("run", "FileSemantics", "Succeeded", 1)
	c.Status.ProbeNodes = map[string]api.ProbeNode{"write": {Name: "a", UID: "retired"}, "read": {Name: "a", UID: "uid-a"}}
	s := discoveryWithChecks(t, []api.CapabilityCheck{c})
	if cap := findCapability(t, s.Capabilities, "FileSemantics"); cap.VerifiedCount != 0 {
		t.Fatal(cap)
	}
	if cap := findCapability(t, s.Capabilities, "Mount"); cap.VerifiedCount != 1 {
		t.Fatal(cap)
	}
}

func TestDiscoveryUsesAllRetainedChecksWithoutCopyingHistory(t *testing.T) {
	const count = 4000
	var checks []api.CapabilityCheck
	for i := range count {
		c := finishedCheck(fmt.Sprintf("run-%04d", i), "Persistence", "Succeeded", int64(i))
		if i > 0 {
			delete(c.Status.ProbeNodes, "read")
		}
		checks = append(checks, c)
	}
	checks[1].Status.Phase = "Failed"
	deleted := finishedCheck("deleted", "Persistence", "Failed", 9999)
	deleted.DeletionTimestamp = deleted.Status.CompletedAt
	pending := finishedCheck("pending", "Persistence", "Running", 9999)
	pending.Status.CompletedAt = nil
	checks = append(checks, deleted, pending)
	s := discoveryWithChecks(t, checks)
	c := findCapability(t, s.Capabilities, "Persistence")
	if s.Facts.CompletedCheckCount != count || c.State != "Mixed" || c.VerifiedCount != 2 || c.LastSuccess != "team/run-3999" || c.LastFailure != "team/run-0001" {
		t.Fatal(c, s.Facts)
	}
	data, err := json.Marshal(s)
	if err != nil || len(data) > 4096 {
		t.Fatalf("summary with 4000 checks: %d bytes (%v)", len(data), err)
	}
	slices.Reverse(checks)
	if again := discoveryWithChecks(t, checks); !reflect.DeepEqual(s, again) {
		t.Fatal("result depends on input order")
	}
}

func TestHistoricalApplicationWriterFailureDoesNotInvalidateApp(t *testing.T) {
	c := finishedCheck("old", "Application", "Failed", 10)
	c.Status.Stage = writeMarker
	good := finishedCheck("new", "Application", "Succeeded", 20)
	good.Status.Stage = "RunApplication"
	view := discoveryWithChecks(t, []api.CapabilityCheck{c, good})
	cap := findCapability(t, view.Capabilities, "Application")
	if cap.State != "Verified" || cap.LastFailure != "" || cap.LastSuccess != "team/new" {
		t.Fatal(cap)
	}
}
