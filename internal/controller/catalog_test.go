package controller

import (
	"slices"
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestStorageClassBackendDiscovery(t *testing.T) {
	for _, tc := range []struct {
		driver                              string
		params                              map[string]string
		provider, backend, protocol, source string
	}{
		{"ebs.csi.aws.com", map[string]string{"csi.storage.k8s.io/fstype": "ext4"}, "AWS", "Block", "", "StorageClass.provisioner"},
		{"efs.csi.aws.com", nil, "AWS", "File", "nfs", "StorageClass.provisioner"},
		{"rook-ceph.rbd.csi.ceph.com", nil, "Ceph", "Block", "rbd", "StorageClass.provisioner"},
		{"rook-ceph.cephfs.csi.ceph.com", nil, "Ceph", "File", "cephfs", "StorageClass.provisioner"},
		{"nfs.csi.k8s.io", nil, "Kubernetes SIG Storage", "File", "nfs", "StorageClass.provisioner"},
		{"smb.csi.k8s.io", nil, "Kubernetes SIG Storage", "File", "smb", "StorageClass.provisioner"},
		{"csi.san.synology.com", nil, "Synology", "Block", "iscsi", "Synology default"},
		{"csi.san.synology.com", map[string]string{"protocol": "NVMe"}, "Synology", "Block", "nvme", "StorageClass.parameters.protocol"},
		{"csi.san.synology.com", map[string]string{"protocol": "smb"}, "Synology", "File", "smb", "StorageClass.parameters.protocol"},
		{"csi.san.synology.com", map[string]string{"protocol": "s3"}, "Synology", "", "", ""},
		{"file.csi.azure.com", nil, "Microsoft", "File", "smb", "Azure Files default"},
		{"file.csi.azure.com", map[string]string{"Protocol": "nfs"}, "Microsoft", "File", "nfs", "Azure Files protocol parameter"},
		{"file.csi.azure.com", map[string]string{"fsType": "nfs"}, "Microsoft", "File", "nfs", "Azure Files fsType parameter"},
		{"file.csi.azure.com", map[string]string{"protocol": "smb", "Protocol": "nfs"}, "Microsoft", "File", "", "StorageClass.provisioner"},
		{"csi.trident.netapp.io", map[string]string{"backendType": "ontap-san"}, "NetApp", "Block", "", "StorageClass.parameters.backendType"},
		{"csi.trident.netapp.io", map[string]string{"backendType": "ontap-nas"}, "NetApp", "File", "", "StorageClass.parameters.backendType"},
		{"csi.trident.netapp.io", nil, "NetApp", "", "", ""},
		{"csi-powerstore.dellemc.com", nil, "Dell", "", "", ""},
		{"csi-isilon.dellemc.com", nil, "Dell", "File", "nfs", "StorageClass.provisioner"},
		{"s3.csi.aws.com", nil, "AWS", "Object", "s3", "StorageClass.provisioner"},
		{"ru.yandex.s3.csi", nil, "Yandex Cloud", "Object", "s3", "StorageClass.provisioner"},
		{"gcsfuse.csi.storage.gke.io", nil, "Google Cloud", "Object", "gcs", "StorageClass.provisioner"},
		{"diskplugin.csi.alibabacloud.com", nil, "Alibaba Cloud", "Block", "", "StorageClass.provisioner"},
		{"nasplugin.csi.alibabacloud.com", nil, "Alibaba Cloud", "File", "", "StorageClass.provisioner"},
		{"ossplugin.csi.alibabacloud.com", nil, "Alibaba Cloud", "Object", "oss", "StorageClass.provisioner"},
		{"example.internal", map[string]string{"protocol": "nfs", "fsType": "ext4"}, "", "", "", ""},
	} {
		t.Run(tc.driver, func(t *testing.T) {
			sc := &storage.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "aws-s3-nfs"}, Provisioner: tc.driver, Parameters: tc.params}
			if sc.Parameters == nil {
				sc.Parameters = map[string]string{}
			}
			sc.Parameters["unrelated-secret-option"] = "private"
			cl := testClient(t, sc)
			d := Discovery{Client: cl, Reader: cl}
			inv, err := d.storage(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, published := inv.Classes[0].DriverParameters["unrelated-secret-option"]; published {
				t.Fatal("unrelated parameter published")
			}
			report := api.DiscoveryStatus{Facts: api.DiscoveryFacts{StorageClasses: inv.Classes}}
			summarizeChecks(&report, nil)
			driver := findCapability(t, report.Capabilities, "StorageDriver")
			c := findCapability(t, report.Capabilities, "StorageProtocol")
			if driver.Provider != tc.provider || c.StorageType != tc.backend || c.Protocol != tc.protocol || c.Source != tc.source || (c.State == "Declared") != (tc.backend != "") {
				t.Fatal(driver, c)
			}
		})
	}
}

func TestClasslessDriverRegistration(t *testing.T) {
	const driver = "s3.csi.aws.com"
	node := core.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "node-uid"}}
	reg := &storage.CSINode{ObjectMeta: metav1.ObjectMeta{Name: node.Name, OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: node.Name, UID: node.UID}}}, Spec: storage.CSINodeSpec{Drivers: []storage.CSINodeDriver{{Name: driver}}}}
	objects := []client.Object{&storage.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: driver}}, reg}
	cl := testClient(t, objects...)
	d := Discovery{Client: cl, Reader: cl}
	inv, err := d.storage(t.Context(), []core.Node{node})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(inv.ClasslessCSIDrivers, []string{driver}) || len(inv.Classes) != 0 {
		t.Fatal(inv)
	}
	s := api.DiscoveryStatus{Facts: api.DiscoveryFacts{ClasslessCSIDrivers: inv.ClasslessCSIDrivers}, Nodes: []api.NodeFact{{Name: node.Name, CSIDrivers: inv.NodeDrivers[node.Name]}}}
	summarizeChecks(&s, nil)
	r := findCapability(t, s.Capabilities, "CSIDriverRegistration")
	if r.Resource != driver || r.StorageType != "Object" || r.Protocol != "s3" || r.State != "Observed" || r.ObservedCount != 1 || r.CloudProvider != "AWS" {
		t.Fatal(r)
	}
}
