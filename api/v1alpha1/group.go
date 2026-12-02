// Package v1alpha1 defines the kubecan API.
// +kubebuilder:object:generate=true
// +groupName=kubecan.io
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var GroupVersion = schema.GroupVersion{Group: "kubecan.io", Version: "v1alpha1"}

func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &CapabilityDiscovery{}, &CapabilityDiscoveryList{}, &CapabilityCheck{}, &CapabilityCheckList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
