package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'cluster' || self.metadata.name.matches('^part-[0-9a-f]{32}$')",message="expected cluster or a content-addressed report part"
type CapabilityDiscovery struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Status            DiscoveryStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type CapabilityDiscoveryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CapabilityDiscovery `json:"items"`
}

type DiscoveryStatus struct {
	Facts        DiscoveryFacts `json:"facts,omitempty"`
	Capabilities []Capability   `json:"capabilities,omitempty"`
	// Pages lists the immutable-by-content detail objects in this published report.
	Pages []string   `json:"pages,omitempty"`
	Nodes []NodeFact `json:"nodes,omitempty"`
	// Fragments preserve an individual fact larger than a page. Concatenate their JSON text in order.
	Fragments []string `json:"fragments,omitempty"`
	Fragment  string   `json:"fragment,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

type RuntimeClassInfo struct {
	Name       string             `json:"name"`
	Handler    string             `json:"handler"`
	Scheduling *nodev1.Scheduling `json:"scheduling,omitempty"`
	UID        types.UID          `json:"uid,omitempty"`
	// ReportedNodes is absent when no node published handler evidence.
	ReportedNodes *int32 `json:"reportedNodes,omitempty"`
}

type StorageClassInfo struct {
	Name              string                      `json:"name"`
	Provisioner       string                      `json:"provisioner"`
	Default           bool                        `json:"default"`
	VolumeBindingMode storagev1.VolumeBindingMode `json:"volumeBindingMode"`
	// Protocol and FSType are explicit StorageClass parameters.
	Protocol string `json:"protocol,omitempty"`
	// DriverParameters contains only the driver-specific selectors used for classification.
	DriverParameters     map[string]string             `json:"driverParameters,omitempty"`
	FSType               string                        `json:"fsType,omitempty"`
	AllowVolumeExpansion bool                          `json:"allowVolumeExpansion"`
	AllowedTopologies    []corev1.TopologySelectorTerm `json:"allowedTopologies,omitempty"`
	UID                  types.UID                     `json:"uid,omitempty"`
	RegisteredNodes      *int32                        `json:"registeredNodes,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=".spec.type"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Stage",type=string,JSONPath=".status.stage"
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=".status.nodeName"
type CapabilityCheck struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              CheckSpec   `json:"spec"`
	Status            CheckStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type CapabilityCheckList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CapabilityCheck `json:"items"`
}

// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="create a new check to change the inputs"
// +kubebuilder:validation:XValidation:rule="self.type != 'Runtime' || (has(self.runtimeClassName) && !has(self.storageClassName))",message="Runtime requires only runtimeClassName"
// +kubebuilder:validation:XValidation:rule="self.type != 'Storage' || has(self.storageClassName)",message="Storage requires storageClassName"
// +kubebuilder:validation:XValidation:rule="(self.type == 'ObjectStorage') == has(self.objectStorage)",message="ObjectStorage requires its bucket and workload settings"
// +kubebuilder:validation:XValidation:rule="(self.type == 'Network') == has(self.network)",message="Network checks require network settings"
// +kubebuilder:validation:XValidation:rule="self.type == 'Storage' || !has(self.storageClassName)",message="storageClassName requires Storage"
// +kubebuilder:validation:XValidation:rule="self.type == 'Runtime' || !has(self.runtimeProbe)",message="runtimeProbe requires a Runtime check"
// +kubebuilder:validation:XValidation:rule="self.type == 'Storage' || (!has(self.storageTest) && !has(self.application) && !has(self.snapshotClassName) && !has(self.fsGroup))",message="storage options require a Storage check"
// +kubebuilder:validation:XValidation:rule="(has(self.storageTest) && self.storageTest == 'Snapshot') == has(self.snapshotClassName)",message="Snapshot requires snapshotClassName"
// +kubebuilder:validation:XValidation:rule="(has(self.storageTest) && self.storageTest == 'Application') == has(self.application)",message="Application requires an application probe"
type CheckSpec struct {
	ObjectStorage *ObjectStorageCheck `json:"objectStorage,omitempty"`
	Network       *NetworkCheck       `json:"network,omitempty"`
	RuntimeProbe  *RuntimeProbe       `json:"runtimeProbe,omitempty"`
	// FSGroup selects the volume group used by the target workload.
	// +kubebuilder:validation:Minimum=0
	FSGroup *int64 `json:"fsGroup,omitempty"`
	// +kubebuilder:validation:Enum=Persistence;Migration;SharedAccess;Expansion;Snapshot;FileSemantics;Application
	StorageTest string `json:"storageTest,omitempty"`
	// +kubebuilder:validation:MinLength=1
	SnapshotClassName string            `json:"snapshotClassName,omitempty"`
	Application       *ApplicationProbe `json:"application,omitempty"`
	// NodeName selects the first node using scheduler affinity.
	NodeName string `json:"nodeName,omitempty"`
	// +kubebuilder:validation:Enum=Runtime;Storage;Network;ObjectStorage
	Type string `json:"type"`
	// +kubebuilder:validation:MinLength=1
	RuntimeClassName string `json:"runtimeClassName,omitempty"`
	// +kubebuilder:validation:MinLength=1
	StorageClassName string `json:"storageClassName,omitempty"`
}

// ObjectStorageCheck exercises an S3-compatible bucket using the Pod's federated identity.
type ObjectStorageCheck struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="!self.contains('..') && !self.contains('.-') && !self.contains('-.') && !self.matches('^([0-9]+[.]){3}[0-9]+$')",message="bucket name must use valid S3 labels and cannot be an IP address"
	Bucket string `json:"bucket"`
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9-]{0,62}$`
	Region string `json:"region"`
	// +kubebuilder:validation:MinLength=1
	ServiceAccountName string `json:"serviceAccountName"`
	// +kubebuilder:validation:MaxLength=900
	Prefix string `json:"prefix,omitempty"`
	// +kubebuilder:validation:Pattern=`^https://[^/@?#]+/?$`
	Endpoint string `json:"endpoint,omitempty"`
}

// ObjectStorageResult retains the exact marker identity to allow interrupted cleanup.
type ObjectStorageResult struct {
	Key       string `json:"key"`
	Write     string `json:"write,omitempty"`
	Read      string `json:"read,omitempty"`
	Delete    string `json:"delete,omitempty"`
	ETag      string `json:"etag,omitempty"`
	VersionID string `json:"versionID,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// NetworkCheck selects the workload network identity and test.
// +kubebuilder:validation:XValidation:rule="self.test != 'Isolation' || !has(self.podLabels) || (!('kubecan.io/network-check' in self.podLabels) && !('kubecan.io/network-role' in self.podLabels))",message="Isolation reserves its network-check and network-role labels"
// +kubebuilder:validation:XValidation:rule="(self.test == 'Connectivity') == has(self.url)",message="Connectivity requires a URL and Isolation selects its own target"
type NetworkCheck struct {
	// +kubebuilder:validation:Enum=ClusterFirst;Default;None
	DNSPolicy corev1.DNSPolicy     `json:"dnsPolicy,omitempty"`
	DNSConfig *corev1.PodDNSConfig `json:"dnsConfig,omitempty"`

	// +kubebuilder:validation:Enum=Connectivity;Isolation
	Test string `json:"test"`
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:Pattern=`^https?://.+`
	URL                string            `json:"url,omitempty"`
	PodLabels          map[string]string `json:"podLabels,omitempty"`
	ServiceAccountName string            `json:"serviceAccountName,omitempty"`
}

type IsolationResult struct {
	ContinuousControl bool   `json:"continuousControl,omitempty"`
	PolicyUID         string `json:"policyUID,omitempty"`
	State             string `json:"state"`
	Message           string `json:"message,omitempty"`
}

type IsolationStatus struct {
	Objects          map[string]types.UID `json:"objects,omitempty"`
	BaselineVerified bool                 `json:"baselineVerified,omitempty"`
	Allowed          string               `json:"allowed,omitempty"`
	Restricted       string               `json:"restricted,omitempty"`
}

type NetworkResult struct {
	DNS        string `json:"dns"`
	TCP        string `json:"tcp"`
	HTTP       string `json:"http"`
	HTTPStatus int    `json:"httpStatus,omitempty"`
	Message    string `json:"message,omitempty"`
}

type ProbeResources struct {
	Requests corev1.ResourceList `json:"requests,omitempty"`
	Limits   corev1.ResourceList `json:"limits,omitempty"`
}

type RuntimeProbe struct {
	ApplicationProbe `json:",inline"`
	Resources        *ProbeResources `json:"resources,omitempty"`
}

type ApplicationProbe struct {
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// +kubebuilder:validation:MinItems=1
	Command []string `json:"command"`
}

// ProbeNode identifies the Node incarnation on which a named probe ran.
type ProbeNode struct {
	PodUID types.UID `json:"podUID"`
	Name   string    `json:"name"`
	UID    types.UID `json:"uid"`
}

// AdmittedVolumeGroup is the Pod security context observed for one storage probe.
type AdmittedVolumeGroup struct {
	PodUID  types.UID `json:"podUID"`
	FSGroup *int64    `json:"fsGroup,omitempty"`
}

type CheckStatus struct {
	ObjectProbeUID types.UID            `json:"objectProbeUID,omitempty"`
	ObjectStorage  *ObjectStorageResult `json:"objectStorage,omitempty"`
	Isolation      *IsolationStatus     `json:"isolation,omitempty"`
	Network        *NetworkResult       `json:"network,omitempty"`
	// DiagnosticPodUID ties a retained waiting reason to the probe that observed it.
	DiagnosticPodUID     types.UID                      `json:"diagnosticPodUID,omitempty"`
	AdmittedVolumeGroups map[string]AdmittedVolumeGroup `json:"admittedVolumeGroups,omitempty"`

	// SharedPods pins the host and peer UID from their first observation, including pending Pods.
	SharedPods map[string]types.UID `json:"sharedPods,omitempty"`

	// ProbeNodes is keyed by the probe operation (e.g. write, read, host, or peer).
	ProbeNodes map[string]ProbeNode `json:"probeNodes,omitempty"`
	// MountedNodes records nodes where the probe container started with its requested PVC mounted.
	MountedNodes          []string           `json:"mountedNodes,omitempty"`
	WriterNode            string             `json:"writerNode,omitempty"`
	ReaderNode            string             `json:"readerNode,omitempty"`
	RuntimeClassUID       types.UID          `json:"runtimeClassUID,omitempty"`
	StorageClassUID       types.UID          `json:"storageClassUID,omitempty"`
	VolumeName            string             `json:"volumeName,omitempty"`
	ProvisionedBy         string             `json:"provisionedBy,omitempty"`
	ExpansionTarget       *resource.Quantity `json:"expansionTarget,omitempty"`
	FilesystemBytesBefore int64              `json:"filesystemBytesBefore,omitempty"`
	FilesystemBytesAfter  int64              `json:"filesystemBytesAfter,omitempty"`
	SnapshotUID           types.UID          `json:"snapshotUID,omitempty"`
	RestoredClaimUID      types.UID          `json:"restoredClaimUID,omitempty"`
	Phase                 string             `json:"phase,omitempty"`
	Stage                 string             `json:"stage,omitempty"`
	Reason                string             `json:"reason,omitempty"`
	Message               string             `json:"message,omitempty"`
	NodeName              string             `json:"nodeName,omitempty"`
	ClaimUID              types.UID          `json:"claimUID,omitempty"`
	ProbeImage            string             `json:"probeImage,omitempty"`
	CompletedAt           *metav1.Time       `json:"completedAt,omitempty"`
}

// DiscoveryFacts records source observations. Capabilities reference these facts.
type DiscoveryFacts struct {
	// ClasslessCSIDrivers lists installed CSIDriver objects not referenced by a StorageClass.
	ClasslessCSIDrivers []string            `json:"classlessCSIDrivers,omitempty"`
	RuntimeClasses      []RuntimeClassInfo  `json:"runtimeClasses,omitempty"`
	StorageClasses      []StorageClassInfo  `json:"storageClasses,omitempty"`
	NodeCount           int                 `json:"nodeCount,omitempty"`
	SnapshotAPI         string              `json:"snapshotAPI,omitempty"`
	SnapshotClasses     []SnapshotClassFact `json:"snapshotClasses,omitempty"`
	// CompletedCheckCount includes all retained, completed CapabilityChecks.
	CompletedCheckCount int `json:"completedCheckCount,omitempty"`
}

type NodeFact struct {
	TopologyLabels     map[string]string `json:"topologyLabels,omitempty"`
	Name               string            `json:"name"`
	RuntimeHandlers    []string          `json:"runtimeHandlers,omitempty"`
	AgentStatus        string            `json:"agentStatus"`
	UID                types.UID         `json:"uid"`
	CSIDrivers         []string          `json:"csiDrivers,omitempty"`
	Verified           []CapabilityRef   `json:"verified,omitempty"`
	KVMNestedParameter string            `json:"kvmNestedParameter,omitempty"`
	KVMDevice          string            `json:"kvmDevice,omitempty"`
}

type SnapshotClassFact struct {
	Name           string `json:"name"`
	Driver         string `json:"driver"`
	DeletionPolicy string `json:"deletionPolicy"`
}

// CapabilityRef identifies an operation on a runtime or storage class.
type CapabilityRef struct {
	Name     string `json:"name"`
	Resource string `json:"resource,omitempty"`
}

type Capability struct {
	CapabilityRef `json:",inline"`
	State         string    `json:"state"`
	Provider      string    `json:"provider,omitempty"`
	Product       string    `json:"product,omitempty"`
	CloudProvider string    `json:"cloudProvider,omitempty"`
	CostHint      *CostHint `json:"costHint,omitempty"`
	// StorageType identifies the declared backend as Block, File or Object.
	StorageType   string `json:"storageType,omitempty"`
	Protocol      string `json:"protocol,omitempty"`
	Source        string `json:"source,omitempty"`
	EligibleCount int    `json:"eligibleCount,omitempty"`
	ObservedCount int    `json:"observedCount,omitempty"`
	UnknownCount  int    `json:"unknownCount,omitempty"`
	VerifiedCount int    `json:"verifiedCount,omitempty"`
	LastSuccess   string `json:"lastSuccess,omitempty"`
	LastFailure   string `json:"lastFailure,omitempty"`
}

// CostHint describes the public list price for an illustrative probe resource.
type CostHint struct {
	State           string `json:"state"`
	Reason          string `json:"reason,omitempty"`
	Product         string `json:"product,omitempty"`
	Region          string `json:"region,omitempty"`
	Currency        string `json:"currency,omitempty"`
	RatePerGiBMonth string `json:"ratePerGiBMonth,omitempty"`
	ExampleAmount   string `json:"exampleAmount,omitempty"`
	ExampleGiB      int    `json:"exampleGiB,omitempty"`
	ExampleSeconds  int    `json:"exampleSeconds,omitempty"`
	PriceCheckedOn  string `json:"priceCheckedOn,omitempty"`
	Source          string `json:"source,omitempty"`
}
