// Package preflight checks a proposed PodSpec against existing Kubernetes objects.
// It does not require kubecan CRDs, run admission, or predict scheduling or execution.
package preflight

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Getter is the read-only subset of a controller-runtime API reader used by Validate.
type Getter interface {
	Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error
}

// Problem describes a confirmed issue. Field is relative to the Pod (spec.*).
type Problem struct {
	Field   string
	Reason  string
	Message string
}

// Reasons returned in Problem.Reason.
const (
	RuntimeClassNotFound    = "RuntimeClassNotFound"
	RuntimeClassTerminating = "RuntimeClassTerminating"
	NodeSelectorConflict    = "NodeSelectorConflict"
	PVCNotFound             = "PVCNotFound"
	PVCTerminating          = "PVCTerminating"
	PVCLost                 = "PVCLost"
	VolumeModeMismatch      = "VolumeModeMismatch"
)

// Validate checks the named RuntimeClass, overlapping RuntimeClass and Pod node
// selectors, and direct PVC references in namespace. Use an uncached reader (e.g.
// manager.GetAPIReader()) for live results. Only named GETs are issued.
//
// Problems and an error can coexist: a failed read leaves that part inconclusive
// without discarding independent findings. No problems and a nil error mean only
// that these checks found no conflict. A Pending PVC is not an error: its binding
// may depend on scheduling. Inline and generic ephemeral volumes are not checked.
func Validate(ctx context.Context, reader Getter, namespace string, spec corev1.PodSpec) ([]Problem, error) {
	var problems []Problem
	var readErrors []error
	root := field.NewPath("spec")
	add := func(path *field.Path, reason, message string) {
		problems = append(problems, Problem{path.String(), reason, message})
	}
	readOK := func(path *field.Path, name, kind, notFound string, err error) bool {
		switch {
		case err == nil:
			return true
		case apierrors.IsNotFound(err) && !apierrors.IsUnexpectedServerError(err):
			// client-go synthesizes a named NotFound for unstructured 404s
			// (e.g. from a proxy). Only trust a named Kubernetes Status.
			var status apierrors.APIStatus
			if errors.As(err, &status) && status.Status().Details != nil && status.Status().Details.Name == name {
				add(path, notFound, fmt.Sprintf("%s %q does not exist", kind, name))
				return false
			}
		}
		readErrors = append(readErrors, fmt.Errorf("%s: get %s %q: %w", path, kind, name, err))
		return false
	}

	if spec.RuntimeClassName != nil {
		var rc nodev1.RuntimeClass
		path := root.Child("runtimeClassName")
		name := *spec.RuntimeClassName
		err := reader.Get(ctx, client.ObjectKey{Name: name}, &rc)
		if readOK(path, name, "RuntimeClass", RuntimeClassNotFound, err) {
			if rc.DeletionTimestamp != nil {
				add(path, RuntimeClassTerminating, fmt.Sprintf("RuntimeClass %q is terminating", rc.Name))
			}
			if rc.Scheduling != nil {
				for _, key := range slices.Sorted(maps.Keys(rc.Scheduling.NodeSelector)) {
					want := rc.Scheduling.NodeSelector[key]
					if value, ok := spec.NodeSelector[key]; ok && value != want {
						add(root.Child("nodeSelector").Key(key), NodeSelectorConflict, fmt.Sprintf("Pod selects %q; RuntimeClass %q selects %q", value, rc.Name, want))
					}
				}
			}
		}
	}

	type claimRead struct {
		pvc corev1.PersistentVolumeClaim
		err error
	}
	claims := make(map[string]*claimRead)
	modes := make(map[string]corev1.PersistentVolumeMode) // keyed by Pod volume name
	for i, v := range spec.Volumes {
		if v.PersistentVolumeClaim == nil {
			continue
		}
		name := v.PersistentVolumeClaim.ClaimName
		path := root.Child("volumes").Index(i).Child("persistentVolumeClaim", "claimName")
		if namespace == "" {
			readErrors = append(readErrors, fmt.Errorf("%s: namespace required to look up PVC %q", path, name))
			continue
		}
		read := claims[name]
		if read == nil {
			read = &claimRead{}
			read.err = reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &read.pvc)
			claims[name] = read
		}
		if !readOK(path, name, "PVC", PVCNotFound, read.err) {
			continue
		}
		pvc := &read.pvc
		switch {
		case pvc.DeletionTimestamp != nil:
			add(path, PVCTerminating, fmt.Sprintf("PVC %q is terminating", name))
		case pvc.Status.Phase == corev1.ClaimLost:
			add(path, PVCLost, fmt.Sprintf("PVC %q has lost its volume", name))
		}
		modes[v.Name] = ptr.Deref(pvc.Spec.VolumeMode, corev1.PersistentVolumeFilesystem)
	}

	checkUses := func(path *field.Path, mounts []corev1.VolumeMount, devices []corev1.VolumeDevice) {
		for i, mount := range mounts {
			if modes[mount.Name] == corev1.PersistentVolumeBlock {
				add(path.Child("volumeMounts").Index(i).Child("name"), VolumeModeMismatch, fmt.Sprintf("volume %q references a block PVC; use volumeDevices", mount.Name))
			}
		}
		for i, device := range devices {
			if modes[device.Name] == corev1.PersistentVolumeFilesystem {
				add(path.Child("volumeDevices").Index(i).Child("name"), VolumeModeMismatch, fmt.Sprintf("volume %q references a filesystem PVC; use volumeMounts", device.Name))
			}
		}
	}
	for i, c := range spec.InitContainers {
		checkUses(root.Child("initContainers").Index(i), c.VolumeMounts, c.VolumeDevices)
	}
	for i, c := range spec.Containers {
		checkUses(root.Child("containers").Index(i), c.VolumeMounts, c.VolumeDevices)
	}
	for i, c := range spec.EphemeralContainers {
		checkUses(root.Child("ephemeralContainers").Index(i), c.VolumeMounts, c.VolumeDevices)
	}
	return problems, errors.Join(readErrors...)
}
