package controller

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
)

func cloudProvider(p product) string {
	switch p.provider {
	case "AWS", "Google Cloud", "Alibaba Cloud":
		return p.provider
	case "Microsoft":
		return "Azure"
	default:
		return ""
	}
}

type volumeRate struct {
	usdPerGiBMonth float64
	checkedOn      string
	source         string
}

var gp3Rates = map[string]volumeRate{
	"us-east-1": {
		usdPerGiBMonth: 0.08,
		checkedOn:      "2026-11-30",
		source:         "https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-plan-storage-compare-volume-types.html",
	},
}

func storageCostHint(sc storage.StorageClass, binding storage.VolumeBindingMode, nodes []core.Node, nodeDrivers map[string][]string) *api.CostHint {
	p, _ := identify(sc.Provisioner)
	if sc.Provisioner == "ru.yandex.s3.csi" {
		return &api.CostHint{State: "Unknown", Reason: "BackendUnknown"}
	}
	if cloudProvider(p) == "" {
		return nil
	}
	hint := &api.CostHint{State: "Unknown", Reason: "RateUnavailable"}
	if sc.Provisioner != "ebs.csi.aws.com" {
		return hint
	}
	if !baselineGP3(sc.Parameters) {
		hint.Reason = "RequiresExplicitBaselineGP3"
		return hint
	}
	hint.Product = "EBS gp3 volume capacity"
	if binding != storage.VolumeBindingWaitForFirstConsumer {
		hint.Reason = "PlacementUnknown"
		return hint
	}
	hint.Region = ebsVolumeRegion(sc, nodes, nodeDrivers)
	if hint.Region == "" {
		hint.Reason = "PlacementUnknown"
		return hint
	}
	rate, found := gp3Rates[hint.Region]
	if !found {
		return hint
	}

	// Use a five-minute example and the 30-day month in AWS's public gp3 example.
	const exampleSeconds = 5 * 60
	const monthSeconds = 30 * 24 * 60 * 60
	hint.State, hint.Reason = "Estimated", ""
	hint.Currency = "USD"
	hint.RatePerGiBMonth = strconv.FormatFloat(rate.usdPerGiBMonth, 'f', -1, 64)
	hint.ExampleGiB, hint.ExampleSeconds = probeVolumeGiB, exampleSeconds
	hint.ExampleAmount = fmt.Sprintf("%.8f", rate.usdPerGiBMonth*probeVolumeGiB*exampleSeconds/monthSeconds)
	hint.PriceCheckedOn, hint.Source = rate.checkedOn, rate.source
	return hint
}

func baselineGP3(parameters map[string]string) bool {
	var volumeType string
	for key, value := range parameters {
		switch strings.ToLower(key) {
		case "type":
			if value != "gp3" {
				return false
			}
			volumeType = value
		case "iops", "throughput":
			limit := 3000
			if strings.EqualFold(key, "throughput") {
				limit = 125
			}
			n, err := strconv.Atoi(value)
			if err != nil || n <= 0 || n > limit {
				return false
			}
		case "iopspergb", "volumeinitializationrate", "initializationrate":
			return false
		}
	}
	return volumeType == "gp3"
}

func ebsVolumeRegion(sc storage.StorageClass, nodes []core.Node, nodeDrivers map[string][]string) string {
	var region string
	for _, n := range nodes {
		if !slices.Contains(nodeDrivers[n.Name], sc.Provisioner) || !matchesTopology(n.Labels, sc.AllowedTopologies) {
			continue
		}
		nodeRegion, zone := n.Labels[core.LabelTopologyRegion], n.Labels[core.LabelTopologyZone]
		suffix, matches := strings.CutPrefix(zone, nodeRegion)
		if nodeRegion == "" || !matches || len(suffix) != 1 || suffix[0] < 'a' || suffix[0] > 'z' ||
			!strings.HasPrefix(n.Spec.ProviderID, "aws:///"+zone+"/i-") || (region != "" && nodeRegion != region) {
			return ""
		}
		region = nodeRegion
	}
	return region
}
