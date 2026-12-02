package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Match the inventory that used to exceed the API server's 3 MiB request limit.
func largeReport() api.DiscoveryStatus {
	const driver = "ebs.csi.aws.com"
	var s api.DiscoveryStatus
	for i := range 1500 {
		name := fmt.Sprintf("ip-10-100-%d-%d.eu-west-1.compute.internal", i/200, i%200)
		s.Nodes = append(s.Nodes, api.NodeFact{Name: name, UID: types.UID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i)),
			RuntimeHandlers: []string{"runc"}, CSIDrivers: []string{driver}, AgentStatus: "Fresh", KVMDevice: "Absent"})
	}
	s.Facts.NodeCount = len(s.Nodes)
	for i := range 12 {
		name := fmt.Sprintf("storage-%02d", i)
		s.Facts.StorageClasses = append(s.Facts.StorageClasses, api.StorageClassInfo{Name: name, UID: types.UID(name), Provisioner: driver})
	}
	summarizeChecks(&s, nil)
	return s
}

type failPageCreate struct {
	client.Client
	remaining int
}

var errPageWrite = errors.New("interrupted discovery page write")

func (f *failPageCreate) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	f.remaining--
	if f.remaining == 0 {
		return errPageWrite
	}
	return f.Client.Create(ctx, obj, opts...)
}

func TestPublishKeepsCompleteSnapshotAcrossFailedRefresh(t *testing.T) {
	ctx := t.Context()
	root := &api.CapabilityDiscovery{ObjectMeta: metav1.ObjectMeta{Name: reportName, UID: "root"}}
	foreign := &api.CapabilityDiscovery{ObjectMeta: metav1.ObjectMeta{Name: "part-" + strings.Repeat("0", 32), Labels: map[string]string{reportLabel: reportName}}}
	cl := testClient(t, root, foreign)
	d := Discovery{Client: cl, Reader: cl}
	load := func(name string) *api.CapabilityDiscovery {
		t.Helper()
		var o api.CapabilityDiscovery
		if err := cl.Get(ctx, client.ObjectKey{Name: name}, &o); err != nil {
			t.Fatal(err)
		}
		return &o
	}
	publish := func(status api.DiscoveryStatus) error {
		prev := load(root.Name)
		next := prev.DeepCopy()
		next.Status = *status.DeepCopy()
		return d.publish(ctx, prev, next)
	}
	initial := api.DiscoveryStatus{Nodes: []api.NodeFact{{Name: "old", UID: "retired"}}}
	if err := publish(initial); err != nil {
		t.Fatal(err)
	}
	old := load(root.Name)
	s := largeReport()
	d.Client = &failPageCreate{Client: cl, remaining: 2}
	if err := publish(s); !errors.Is(err, errPageWrite) {
		t.Fatalf("expected staged page write to fail, got %v", err)
	}
	if load(root.Name).ResourceVersion != old.ResourceVersion || load(old.Status.Pages[0]).Status.Nodes[0].Name != "old" {
		t.Fatal("partial refresh changed the published snapshot")
	}
	d.Client = cl
	if err := publish(s); err != nil {
		t.Fatal(err)
	}
	fresh := load(root.Name)
	if len(fresh.Status.Pages) < 2 || len(fresh.Status.Facts.StorageClasses) != 12 || !reflect.DeepEqual(fresh.Status.Capabilities, s.Capabilities) {
		t.Fatal(fresh.Status)
	}
	var nodes []api.NodeFact
	versions := map[string]string{}
	for _, name := range fresh.Status.Pages {
		part := load(name)
		raw, err := json.Marshal(part.Status)
		if err != nil || len(raw) > pageBytes {
			t.Fatalf("%s: %d bytes, %v", name, len(raw), err)
		}
		versions[name] = part.ResourceVersion
		nodes = append(nodes, part.Status.Nodes...)
	}
	if !reflect.DeepEqual(nodes, s.Nodes) {
		t.Fatal("published pages did not reproduce the full node inventory")
	}
	var all api.CapabilityDiscoveryList
	if err := cl.List(ctx, &all); err != nil || len(all.Items) != len(versions)+2 {
		t.Fatalf("expected current pages, summary and foreign object, got %d: %v", len(all.Items), err)
	}
	load(foreign.Name)
	if err := publish(s); err != nil {
		t.Fatal(err)
	}
	if load(root.Name).ResourceVersion != fresh.ResourceVersion {
		t.Fatal("identical refresh rewrote the summary")
	}
	for name, version := range versions {
		if load(name).ResourceVersion != version {
			t.Fatalf("identical refresh rewrote %s", name)
		}
	}
}

func TestOversizedClassFactCanBeReadInFull(t *testing.T) {
	initial := api.StorageClassInfo{Name: "large", Protocol: strings.Repeat("值\"", pageBytes/4)}
	s := api.DiscoveryStatus{Facts: api.DiscoveryFacts{StorageClasses: []api.StorageClassInfo{initial}}}
	pages, err := pageReport(&s)
	if err != nil || len(s.Pages) != 1 || len(s.Facts.StorageClasses) != 0 {
		t.Fatalf("expected paged class inventory: %v, %v", s.Pages, err)
	}
	parts := map[string]api.DiscoveryStatus{}
	for _, p := range pages {
		raw, err := json.Marshal(p.status)
		if err != nil || len(raw) > pageBytes {
			t.Fatalf("%s: %d bytes, %v", p.name, len(raw), err)
		}
		parts[p.name] = p.status
	}
	var collect func(string) string
	collect = func(id string) string {
		p := parts[id]
		var b strings.Builder
		b.WriteString(p.Fragment)
		for _, child := range p.Fragments {
			b.WriteString(collect(child))
		}
		return b.String()
	}
	var restored api.DiscoveryStatus
	if err := json.Unmarshal([]byte(collect(s.Pages[0])), &restored); err != nil ||
		!reflect.DeepEqual(restored.Facts.StorageClasses, []api.StorageClassInfo{initial}) {
		t.Fatalf("fragmented class did not round trip: %v", err)
	}
}
