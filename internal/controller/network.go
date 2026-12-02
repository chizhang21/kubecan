package controller

import (
	"slices"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
)

func networkIdentityMatches(pod, desired *core.Pod) bool {
	sa := desired.Spec.ServiceAccountName
	if sa == "" {
		sa = "default"
	}
	actual := pod.Spec.ServiceAccountName
	if actual == "" {
		actual = "default"
	}
	if len(desired.Spec.ReadinessGates) > 0 && !slices.Contains(pod.Spec.ReadinessGates, desired.Spec.ReadinessGates[0]) {
		return false
	}
	if pod.Spec.HostNetwork != desired.Spec.HostNetwork || actual != sa || (desired.Spec.DNSPolicy != "" && pod.Spec.DNSPolicy != desired.Spec.DNSPolicy) || (desired.Spec.DNSConfig != nil && !equality.Semantic.DeepEqual(desired.Spec.DNSConfig, pod.Spec.DNSConfig)) {
		return false
	}
	for k, v := range desired.Labels {
		if actual, ok := pod.Labels[k]; !ok || actual != v {
			return false
		}
	}
	return true
}

func validNetworkResult(r api.NetworkResult, exit int32) bool {
	if exit == 0 {
		return (r.DNS == "Succeeded" || r.DNS == "Skipped") && r.TCP == "Succeeded" && r.HTTP == "Succeeded" && r.HTTPStatus >= 200 && r.HTTPStatus < 300
	}
	if r.Message == "" {
		return false
	}
	if r.TCP == "Skipped" && r.HTTP == "Skipped" {
		return r.DNS == "Failed" || r.DNS == "Skipped"
	}
	if r.DNS != "Succeeded" && r.DNS != "Skipped" {
		return false
	}
	return (r.TCP == "Failed" && r.HTTP == "Skipped") || (r.TCP == "Succeeded" && r.HTTP == "Failed")
}
