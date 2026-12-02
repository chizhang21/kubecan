package controller

import (
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestCloudStorageCostDiscovery(t *testing.T) {
	const driver = "ebs.csi.aws.com"
	worker := ec2CostNode("worker", "us-east-1", "us-east-1a")
	registration := &storage.CSINode{
		ObjectMeta: metav1.ObjectMeta{Name: worker.Name, OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "v1", Kind: "Node", Name: worker.Name, UID: worker.UID},
		}},
		Spec: storage.CSINodeSpec{Drivers: []storage.CSINodeDriver{{Name: driver}}},
	}
	gp3 := &storage.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "gp3"},
		Provisioner: driver, VolumeBindingMode: ptr.To(storage.VolumeBindingWaitForFirstConsumer),
		Parameters: map[string]string{"type": "gp3"},
	}
	report := &api.CapabilityDiscovery{ObjectMeta: metav1.ObjectMeta{Name: reportName, UID: "report-uid"}}
	cl := testClient(t, gp3, registration, &worker, report)
	if err := apps.AddToScheme(cl.Scheme()); err != nil {
		t.Fatal(err)
	}
	r := Discovery{Client: cl, Reader: cl}
	key := client.ObjectKey{Name: reportName}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), key, report); err != nil {
		t.Fatal(err)
	}
	c := findCapability(t, report.Status.Capabilities, "StorageDriver")
	if c.CloudProvider != "AWS" || c.Resource != gp3.Name {
		t.Fatal(c)
	}
	h := c.CostHint
	if h == nil || h.State != "Estimated" || h.Region != "us-east-1" || h.Currency != "USD" ||
		h.RatePerGiBMonth != "0.08" || h.ExampleAmount != "0.00000926" ||
		h.ExampleGiB != 1 || h.ExampleSeconds != 300 || h.Source == "" || h.PriceCheckedOn == "" {
		t.Fatalf("cost hint = %+v", h)
	}
}

func TestCloudStorageCostRequiresRateAndPlacement(t *testing.T) {
	const ebs = "ebs.csi.aws.com"
	east := ec2CostNode("east", "us-east-1", "us-east-1b")
	west := ec2CostNode("west", "us-west-2", "us-west-2a")
	local := ec2CostNode("local", "us-east-1", "us-east-1-bos-1a")
	baseline := map[string]string{"type": "gp3"}
	for _, tc := range []struct {
		name, driver, reason string
		params               map[string]string
		nodes                []core.Node
		immediate            bool
	}{
		{"no node evidence", ebs, "PlacementUnknown", baseline, nil, false},
		{"immediate class", ebs, "PlacementUnknown", baseline, []core.Node{east}, true},
		{"multiple regions", ebs, "PlacementUnknown", baseline, []core.Node{east, west}, false},
		{"local zone", ebs, "PlacementUnknown", baseline, []core.Node{local}, false},
		{"uncataloged region", ebs, "RateUnavailable", baseline, []core.Node{west}, false},
		{"paid performance", ebs, "RequiresExplicitBaselineGP3", map[string]string{"type": "gp3", "IOPS": "6000"}, []core.Node{east}, false},
		{"conflicting types", ebs, "RequiresExplicitBaselineGP3", map[string]string{"type": "gp3", "Type": "gp2"}, []core.Node{east}, false},
		{"azure", "disk.csi.azure.com", "RateUnavailable", nil, nil, false},
		{"generic S3", "ru.yandex.s3.csi", "BackendUnknown", nil, nil, false},
		{"generic NFS", "nfs.csi.k8s.io", "", nil, nil, false},
		{"lookalike", "ebs.example.com", "", nil, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding := storage.VolumeBindingWaitForFirstConsumer
			if tc.immediate {
				binding = storage.VolumeBindingImmediate
			}
			nodeDrivers := make(map[string][]string)
			for _, n := range tc.nodes {
				nodeDrivers[n.Name] = []string{tc.driver}
			}
			h := storageCostHint(storage.StorageClass{Provisioner: tc.driver, Parameters: tc.params}, binding, tc.nodes, nodeDrivers)
			if tc.reason == "" {
				if h != nil {
					t.Fatalf("unexpected hint: %+v", h)
				}
				return
			}
			if h == nil || h.State != "Unknown" || h.Reason != tc.reason || h.ExampleAmount != "" {
				t.Fatalf("cost hint = %+v, want %s", h, tc.reason)
			}
		})
	}
}

func ec2CostNode(name, region, zone string) core.Node {
	return core.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: "node-uid", Labels: map[string]string{
			core.LabelTopologyRegion: region, core.LabelTopologyZone: zone,
		}},
		Spec: core.NodeSpec{ProviderID: "aws:///" + zone + "/i-fixture"},
	}
}
