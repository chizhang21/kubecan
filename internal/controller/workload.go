package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"github.com/chizhang21/kubecan/internal/probe"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func childMeta(check *api.CapabilityCheck, role string) metav1.ObjectMeta {
	owner := metav1.OwnerReference{APIVersion: api.GroupVersion.String(), Kind: "CapabilityCheck", Name: check.Name, UID: check.UID, Controller: ptr.To(true)}
	return metav1.ObjectMeta{Name: "kubecan-" + string(check.UID) + "-" + role, Namespace: check.Namespace, OwnerReferences: []metav1.OwnerReference{owner}}
}

const probeVolumeGiB = 1

func volume(check *api.CapabilityCheck) *core.PersistentVolumeClaim {
	mode := core.ReadWriteOnce
	if profile(check) == "SharedAccess" {
		mode = core.ReadWriteMany
	}
	return &core.PersistentVolumeClaim{ObjectMeta: childMeta(check, "volume"), Spec: core.PersistentVolumeClaimSpec{
		StorageClassName: &check.Spec.StorageClassName, VolumeMode: ptr.To(core.PersistentVolumeFilesystem),
		AccessModes: []core.PersistentVolumeAccessMode{mode},
		Resources:   core.VolumeResourceRequirements{Requests: core.ResourceList{core.ResourceStorage: *resource.NewQuantity(probeVolumeGiB<<30, resource.BinarySI)}},
	}}
}

func workload(check *api.CapabilityCheck, operation string) *core.Pod {
	container := core.Container{Name: "probe", Image: check.Status.ProbeImage, ImagePullPolicy: core.PullIfNotPresent,
		Command: []string{"/kubecan"}, Args: []string{"probe", operation, string(check.UID)},
		TerminationMessagePolicy: core.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          &core.SecurityContext{Capabilities: &core.Capabilities{Drop: []core.Capability{"ALL"}}, AllowPrivilegeEscalation: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true)},
		Resources: core.ResourceRequirements{
			Requests: core.ResourceList{core.ResourceCPU: resource.MustParse("10m"), core.ResourceMemory: resource.MustParse("16Mi")},
			Limits:   core.ResourceList{core.ResourceCPU: resource.MustParse("200m"), core.ResourceMemory: resource.MustParse("64Mi")},
		},
	}
	pod := &core.Pod{ObjectMeta: childMeta(check, operation), Spec: core.PodSpec{
		RestartPolicy: core.RestartPolicyNever, AutomountServiceAccountToken: ptr.To(false), ActiveDeadlineSeconds: ptr.To(int64(300)),
		NodeSelector:    map[string]string{core.LabelOSStable: "linux"},
		SecurityContext: &core.PodSecurityContext{RunAsNonRoot: ptr.To(true), SeccompProfile: &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault}},
	}}
	pod.Spec.SecurityContext.FSGroup = check.Spec.FSGroup
	if check.Spec.RuntimeClassName != "" {
		pod.Spec.RuntimeClassName = &check.Spec.RuntimeClassName
	}
	if target := check.Spec.NodeName; target != "" {
		pin(pod, core.NodeSelectorOpIn, target)
	}
	if (operation == "read" && profile(check) == "Migration") || operation == "peer" {
		pin(pod, core.NodeSelectorOpNotIn, check.Status.WriterNode)
	}
	switch {
	case operation == "host" || operation == "peer":
		container.Env = []core.EnvVar{{Name: probe.PodUIDEnv, ValueFrom: &core.EnvVarSource{FieldRef: &core.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.uid"}}}}
	case operation == "connectivity":
		container.Args = []string{"network-probe", strings.ReplaceAll(check.Spec.Network.URL, "$", "$$")}
		applyNetworkIdentity(pod, check.Spec.Network)
	case operation == "runtime" && check.Spec.RuntimeProbe != nil:
		custom := check.Spec.RuntimeProbe
		container.Image, container.Command, container.Args = custom.Image, custom.Command, nil
		if custom.Resources != nil {
			container.Resources = core.ResourceRequirements{Limits: custom.Resources.Limits.DeepCopy(), Requests: custom.Resources.Requests.DeepCopy()}
		}
		container.VolumeMounts = []core.VolumeMount{{Name: "scratch", MountPath: "/tmp"}}
		pod.Spec.Volumes = []core.Volume{{Name: "scratch", VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{}}}}
	case operation == "application":
		container.Image = check.Spec.Application.Image
		container.Command = check.Spec.Application.Command
		container.Args = nil
	case operation == "write" && profile(check) == "FileSemantics":
		container.Args[1] = "file-semantics"
	case operation == "write" && profile(check) == "Expansion":
		container.Args[1] = "size-before"
	case operation == "read" && profile(check) == "Expansion":
		container.Args[1] = "size-after"
		container.Env = []core.EnvVar{{Name: "FILESYSTEM_BYTES_BEFORE", Value: strconv.FormatInt(check.Status.FilesystemBytesBefore, 10)}}
	}
	if check.Spec.Type == "Storage" {
		readOnly := operation == "read" && profile(check) != "Expansion"
		claimName := childMeta(check, "volume").Name
		if operation == "read" && profile(check) == "Snapshot" {
			claimName = restored(check).Name
		}
		container.VolumeMounts = []core.VolumeMount{{Name: "workspace", MountPath: probe.MountPath, ReadOnly: readOnly}}
		pod.Spec.Volumes = []core.Volume{{Name: "workspace", VolumeSource: core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{
			ClaimName: claimName, ReadOnly: readOnly,
		}}}}
	}
	pod.Spec.Containers = []core.Container{container}
	return pod
}

func applyNetworkIdentity(pod *core.Pod, network *api.NetworkCheck) {
	pod.Spec.ReadinessGates = []core.PodReadinessGate{{ConditionType: "kubecan.io/probe-client"}}
	pod.Labels = maps.Clone(network.PodLabels)
	pod.Spec.ServiceAccountName = network.ServiceAccountName
	pod.Spec.DNSPolicy = network.DNSPolicy
	pod.Spec.DNSConfig = network.DNSConfig.DeepCopy()
}

func (r *Check) inspectProbe(ctx context.Context, check *api.CapabilityCheck, role string, pod, desired *core.Pod) (bool, error) {
	if check.Spec.Network != nil && !networkIdentityMatches(pod, desired) {
		fail(check, "NetworkIdentityChanged", "Admitted probe has different workload labels, service account or host network")
		return false, nil
	}
	if !matchesProbe(pod, desired, check.Spec.RuntimeProbe) {
		fail(check, "ProbeChanged", "Admitted Pod differs from the requested probe configuration")
		return false, nil
	}
	proofRole := role
	if role == "runtime" && check.Spec.RuntimeProbe != nil {
		proofRole = "workload"
		check.Status.ProbeImage = check.Spec.RuntimeProbe.Image
	}
	if err := r.recordProbeNode(ctx, check, pod, proofRole); err != nil {
		return false, err
	}
	return acceptVolumeGroup(check, role, pod), nil
}

func acceptVolumeGroup(check *api.CapabilityCheck, role string, pod *core.Pod) bool {
	if check.Spec.Type == "Storage" {
		var actual *int64
		if pod.Spec.SecurityContext != nil {
			actual = pod.Spec.SecurityContext.FSGroup
		}
		if actual != nil || check.Spec.FSGroup != nil {
			if check.Status.AdmittedVolumeGroups == nil {
				check.Status.AdmittedVolumeGroups = map[string]api.AdmittedVolumeGroup{}
			}
			check.Status.AdmittedVolumeGroups[role] = api.AdmittedVolumeGroup{PodUID: pod.UID, FSGroup: actual}
		} else {
			delete(check.Status.AdmittedVolumeGroups, role)
		}
		if want := check.Spec.FSGroup; want != nil && (actual == nil || *actual != *want) {
			value := "unset"
			if actual != nil {
				value = strconv.FormatInt(*actual, 10)
			}
			fail(check, "FSGroupMismatch", fmt.Sprintf("%s Pod requested fsGroup %d, admitted %s", role, *want, value))
			return false
		}
	}
	return true
}

func containsResources(actual, wanted core.ResourceList) bool {
	for k, q := range wanted {
		v, ok := actual[k]
		if !ok || v.Cmp(q) != 0 {
			return false
		}
	}
	return true
}

// Verify the admitted Pod executed our command against the requested class and mount.
func matchesProbe(pod, desired *core.Pod, custom *api.RuntimeProbe) bool {
	if desired.Spec.RuntimeClassName != nil && ptr.Deref(pod.Spec.RuntimeClassName, "") != *desired.Spec.RuntimeClassName {
		return false
	}
	expected := desired.Spec.Containers[0]
	index := slices.IndexFunc(pod.Spec.Containers, func(c core.Container) bool { return c.Name == expected.Name })
	if index < 0 {
		return false
	}
	c := pod.Spec.Containers[index]
	if c.Image != expected.Image || !slices.Equal(c.Command, expected.Command) || !slices.Equal(c.Args, expected.Args) {
		return false
	}
	if custom != nil && custom.Resources != nil && (!containsResources(c.Resources.Requests, custom.Resources.Requests) || !containsResources(c.Resources.Limits, custom.Resources.Limits)) {
		return false
	}
	if desired.Spec.SecurityContext != nil && ptr.Deref(desired.Spec.SecurityContext.RunAsNonRoot, false) {
		var uid *int64
		var nonRoot bool
		if sc := pod.Spec.SecurityContext; sc != nil {
			uid, nonRoot = sc.RunAsUser, ptr.Deref(sc.RunAsNonRoot, false)
		}
		if sc := c.SecurityContext; sc != nil {
			if sc.RunAsUser != nil {
				uid = sc.RunAsUser
			}
			if sc.RunAsNonRoot != nil {
				nonRoot = *sc.RunAsNonRoot
			}
		}
		if (uid != nil && *uid <= 0) || (uid == nil && !nonRoot) {
			return false
		}
	}
	if expected.ReadinessProbe != nil {
		if c.ReadinessProbe == nil {
			return false
		}
		if e := expected.ReadinessProbe.Exec; e != nil && (c.ReadinessProbe.Exec == nil || !slices.Equal(e.Command, c.ReadinessProbe.Exec.Command)) {
			return false
		}
		if e := expected.ReadinessProbe.HTTPGet; e != nil && (c.ReadinessProbe.HTTPGet == nil || c.ReadinessProbe.HTTPGet.Port != e.Port || c.ReadinessProbe.HTTPGet.Path != e.Path) {
			return false
		}
	}
	for _, mount := range expected.VolumeMounts {
		if !slices.ContainsFunc(c.VolumeMounts, func(m core.VolumeMount) bool {
			return m.Name == mount.Name && m.MountPath == mount.MountPath && m.SubPath == "" && m.SubPathExpr == "" && m.ReadOnly == mount.ReadOnly
		}) {
			return false
		}
	}
	for _, want := range desired.Spec.Volumes {
		if !slices.ContainsFunc(pod.Spec.Volumes, func(v core.Volume) bool {
			if v.Name != want.Name {
				return false
			}
			switch {
			case want.EmptyDir != nil:
				return v.EmptyDir != nil
			case want.DownwardAPI != nil:
				return v.DownwardAPI != nil && equality.Semantic.DeepEqual(v.DownwardAPI.Items, want.DownwardAPI.Items)
			default:
				return v.PersistentVolumeClaim != nil && want.PersistentVolumeClaim != nil && *v.PersistentVolumeClaim == *want.PersistentVolumeClaim
			}
		}) {
			return false
		}
	}
	return true
}

func pin(p *core.Pod, op core.NodeSelectorOperator, node string) {
	p.Spec.Affinity = &core.Affinity{NodeAffinity: &core.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &core.NodeSelector{NodeSelectorTerms: []core.NodeSelectorTerm{{MatchFields: []core.NodeSelectorRequirement{{Key: "metadata.name", Operator: op, Values: []string{node}}}}}}}}
}
