package controller

import (
	"strings"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
)

// Type describes the storage behind a class. A block backend may present a filesystem to a Pod.
type product struct{ provider, name, storageType, protocol string }

var storageProducts = map[string]product{
	"csi.san.synology.com":            {"Synology", "Synology CSI", "", ""},
	"ebs.csi.aws.com":                 {"AWS", "Elastic Block Store", "Block", ""},
	"ebs.csi.eks.amazonaws.com":       {"AWS", "EKS Auto Mode EBS", "Block", ""},
	"efs.csi.aws.com":                 {"AWS", "Elastic File System", "File", "nfs"},
	"s3.csi.aws.com":                  {"AWS", "Mountpoint for Amazon S3", "Object", "s3"},
	"disk.csi.azure.com":              {"Microsoft", "Azure Disk", "Block", ""},
	"file.csi.azure.com":              {"Microsoft", "Azure Files", "File", ""},
	"pd.csi.storage.gke.io":           {"Google Cloud", "Persistent Disk", "Block", ""},
	"filestore.csi.storage.gke.io":    {"Google Cloud", "Filestore", "File", "nfs"},
	"gcsfuse.csi.storage.gke.io":      {"Google Cloud", "Cloud Storage FUSE", "Object", "gcs"},
	"diskplugin.csi.alibabacloud.com": {"Alibaba Cloud", "Cloud Disk", "Block", ""},
	"nasplugin.csi.alibabacloud.com":  {"Alibaba Cloud", "NAS", "File", ""},
	"ossplugin.csi.alibabacloud.com":  {"Alibaba Cloud", "Object Storage Service", "Object", "oss"},
	"ru.yandex.s3.csi":                {"Yandex Cloud", "CSI S3", "Object", "s3"},
	"csi.trident.netapp.io":           {"NetApp", "Trident", "", ""},
	"csi.vsphere.vmware.com":          {"VMware", "vSphere CSI", "", ""},
	"csi-powerstore.dellemc.com":      {"Dell", "PowerStore", "", ""},
	"csi-powermax.dellemc.com":        {"Dell", "PowerMax", "", ""},
	"csi-isilon.dellemc.com":          {"Dell", "PowerScale", "File", "nfs"},
	"driver.longhorn.io":              {"Longhorn", "Longhorn", "Block", ""},
	"rancher.io/local-path":           {"Rancher", "Local Path Provisioner", "", ""},
	"rbd.csi.ceph.com":                {"Ceph", "Ceph CSI RBD", "Block", "rbd"},
	"cephfs.csi.ceph.com":             {"Ceph", "Ceph CSI CephFS", "File", "cephfs"},
	"nfs.csi.k8s.io":                  {"Kubernetes SIG Storage", "NFS CSI", "File", "nfs"},
	"smb.csi.k8s.io":                  {"Kubernetes SIG Storage", "SMB CSI", "File", "smb"},
	"hostpath.csi.k8s.io":             {"Kubernetes CSI", "Hostpath example driver", "", ""},
}

func identify(driver string) (product, bool) {
	if p, ok := storageProducts[driver]; ok {
		return p, true
	}
	for _, name := range []string{"rbd.csi.ceph.com", "cephfs.csi.ceph.com"} {
		if strings.HasSuffix(driver, "."+name) {
			return storageProducts[name], true
		}
	}
	return product{}, false
}

// Keep the selectors with their original spelling. Credentials and unrelated settings stay out of reports.
func storageSelectors(driver string, parameters map[string]string) map[string]string {
	var result map[string]string
	for k, v := range parameters {
		switch driver {
		case "file.csi.azure.com":
			if !strings.EqualFold(k, "protocol") && !strings.EqualFold(k, "fstype") {
				continue
			}
		case "csi.trident.netapp.io":
			if k != "backendType" {
				continue
			}
		default:
			return nil
		}
		if result == nil {
			result = make(map[string]string)
		}
		result[k] = v
	}
	return result
}

func azureFilesProtocol(params map[string]string) (protocol, source string) {
	// Azure Files folds parameter keys; conflicting spellings cannot identify a protocol.
	values := make(map[string]string, len(params))
	for k, v := range params {
		key := strings.ToLower(k)
		if old, ok := values[key]; ok && old != v {
			return "", "StorageClass.provisioner"
		}
		values[key] = v
	}
	p, fs := values["protocol"], values["fstype"]
	switch {
	case p != "" && p != "smb" && p != "nfs":
		return "", "StorageClass.provisioner"
	case fs == "nfs":
		return "nfs", "Azure Files fsType parameter"
	case p == "nfs" && fs != "":
		return "", "StorageClass.provisioner"
	case p != "":
		return p, "Azure Files protocol parameter"
	default:
		return "smb", "Azure Files default"
	}
}

func storageProtocol(sc api.StorageClassInfo, p product) api.Capability {
	c := capability("StorageProtocol", sc.Name, "Unknown")
	c.StorageType, c.Protocol, c.Source = p.storageType, p.protocol, "StorageClass.provisioner"
	switch sc.Provisioner {
	case "csi.san.synology.com":
		c.Protocol, c.Source = strings.ToLower(sc.Protocol), "StorageClass.parameters.protocol"
		if c.Protocol == "" {
			c.Protocol, c.Source = "iscsi", "Synology default"
		}
		switch c.Protocol {
		case "iscsi", "nvme":
			c.StorageType = "Block"
		case "nfs", "smb":
			c.StorageType = "File"
		default:
			c.Protocol = ""
		}
	case "file.csi.azure.com":
		c.Protocol, c.Source = azureFilesProtocol(sc.DriverParameters)
	case "csi.trident.netapp.io":
		c.Source = "StorageClass.parameters.backendType"
		switch sc.DriverParameters["backendType"] {
		case "ontap-san", "ontap-san-economy", "solidfire-san":
			c.StorageType = "Block"
		case "ontap-nas", "ontap-nas-economy", "ontap-nas-flexgroup", "azure-netapp-files":
			c.StorageType = "File"
		}
	}
	if c.StorageType != "" {
		c.State = "Declared"
	} else {
		c.Source = ""
	}
	return c
}
