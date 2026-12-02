package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	pageBytes   = 128 * 1024
	reportLabel = "kubecan.io/report"
)

type reportPage struct {
	name   string
	status api.DiscoveryStatus
}

type pageBuilder struct {
	pages []reportPage
	seen  sets.Set[string]
}

func (b *pageBuilder) add(status api.DiscoveryStatus, encoded []byte) string {
	digest := sha256.Sum256(encoded)
	name := "part-" + hex.EncodeToString(digest[:16])
	if !b.seen.Has(name) {
		b.seen.Insert(name)
		b.pages = append(b.pages, reportPage{name, status})
	}
	return name
}

// packRows measures the wire representation, splitting between records whenever possible.
func packRows[T any](b *pageBuilder, refs *[]string, rows []T, statusFor func([]T) api.DiscoveryStatus) error {
	if len(rows) == 0 {
		return nil
	}
	status := statusFor(rows)
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}
	if len(data) > pageBytes {
		if len(rows) > 1 {
			mid := len(rows) / 2
			if err := packRows(b, refs, rows[:mid], statusFor); err != nil {
				return err
			}
			return packRows(b, refs, rows[mid:], statusFor)
		}
		ref, err := b.fragment(data)
		if err != nil {
			return err
		}
		*refs = append(*refs, ref)
		return nil
	}
	*refs = append(*refs, b.add(status, data))
	return nil
}

// Preserve an indivisible oversized record, e.g. one node with many verified
// classes. Each leaf is valid UTF-8, and each internal index has two entries.
func (b *pageBuilder) fragment(data []byte) (string, error) {
	var part api.DiscoveryStatus
	if len(data) <= pageBytes/4 { // room for the enclosing JSON string's escapes
		part.Fragment = string(data)
	} else {
		mid := len(data) / 2
		for !utf8.RuneStart(data[mid]) {
			mid--
		}
		for _, half := range [][]byte{data[:mid], data[mid:]} {
			ref, err := b.fragment(half)
			if err != nil {
				return "", err
			}
			part.Fragments = append(part.Fragments, ref)
		}
	}
	raw, err := json.Marshal(part)
	if err != nil {
		return "", err
	}
	return b.add(part, raw), nil
}

func pageReport(root *api.DiscoveryStatus) ([]reportPage, error) {
	b := pageBuilder{seen: sets.New[string]()}
	if err := packRows(&b, &root.Pages, root.Nodes, func(v []api.NodeFact) api.DiscoveryStatus { return api.DiscoveryStatus{Nodes: v} }); err != nil {
		return nil, err
	}
	root.Nodes = nil
	encoded, err := json.Marshal(root)
	if err != nil || len(encoded) <= pageBytes {
		return b.pages, err
	}
	// The class summary usually fits inline. In clusters with many classes,
	// publish it using the same ordered pages as node detail.
	f := &root.Facts
	if err := packRows(&b, &root.Pages, f.ClasslessCSIDrivers, func(v []string) api.DiscoveryStatus {
		return api.DiscoveryStatus{Facts: api.DiscoveryFacts{ClasslessCSIDrivers: v}}
	}); err != nil {
		return nil, err
	}
	f.ClasslessCSIDrivers = nil
	if err := packRows(&b, &root.Pages, f.RuntimeClasses, func(v []api.RuntimeClassInfo) api.DiscoveryStatus {
		return api.DiscoveryStatus{Facts: api.DiscoveryFacts{RuntimeClasses: v}}
	}); err != nil {
		return nil, err
	}
	if err := packRows(&b, &root.Pages, f.StorageClasses, func(v []api.StorageClassInfo) api.DiscoveryStatus {
		return api.DiscoveryStatus{Facts: api.DiscoveryFacts{StorageClasses: v}}
	}); err != nil {
		return nil, err
	}
	if err := packRows(&b, &root.Pages, f.SnapshotClasses, func(v []api.SnapshotClassFact) api.DiscoveryStatus {
		return api.DiscoveryStatus{Facts: api.DiscoveryFacts{SnapshotClasses: v}}
	}); err != nil {
		return nil, err
	}
	if err := packRows(&b, &root.Pages, root.Capabilities, func(v []api.Capability) api.DiscoveryStatus { return api.DiscoveryStatus{Capabilities: v} }); err != nil {
		return nil, err
	}
	f.RuntimeClasses, f.StorageClasses, f.SnapshotClasses, root.Capabilities = nil, nil, nil, nil
	for {
		encoded, err = json.Marshal(root)
		if err != nil || len(encoded) <= pageBytes {
			return b.pages, err
		}
		// Bound the index itself when the report has thousands of pages.
		children := root.Pages
		root.Pages = nil
		if len(children) < 2 {
			return nil, fmt.Errorf("cluster conditions exceed %d bytes", pageBytes)
		}
		if err := packRows(&b, &root.Pages, children, func(v []string) api.DiscoveryStatus { return api.DiscoveryStatus{Pages: v} }); err != nil {
			return nil, err
		}
	}
}

func (r *Discovery) publish(ctx context.Context, previous, root *api.CapabilityDiscovery) error {
	pages, err := pageReport(&root.Status)
	if err != nil {
		return err
	}
	var existing api.CapabilityDiscoveryList
	if err := r.Reader.List(ctx, &existing, client.MatchingLabels{reportLabel: root.Name}); err != nil {
		return err
	}
	owned := make(map[string]*api.CapabilityDiscovery, len(existing.Items))
	for i := range existing.Items {
		page := &existing.Items[i]
		if metav1.IsControlledBy(page, root) {
			owned[page.Name] = page
		}
	}
	for _, desired := range pages {
		page := owned[desired.name]
		if page == nil {
			page = &api.CapabilityDiscovery{ObjectMeta: metav1.ObjectMeta{
				Name: desired.name, Labels: map[string]string{reportLabel: root.Name},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "CapabilityDiscovery", Name: root.Name, UID: root.UID, Controller: ptr.To(true)}},
			}}
			if err := r.Create(ctx, page); err != nil {
				return err
			}
		}
		if page.DeletionTimestamp != nil {
			return fmt.Errorf("waiting for discovery page %s to finish deletion", page.Name)
		}
		if !equality.Semantic.DeepEqual(page.Status, desired.status) {
			page.Status = desired.status
			if err := r.Status().Update(ctx, page); err != nil {
				return err
			}
		}
	}
	if !equality.Semantic.DeepEqual(previous.Status, root.Status) {
		if err := r.Status().Update(ctx, root); err != nil {
			return err
		}
	}
	// Reclaim superseded pages and abandoned staging writes only after publication.
	current := sets.New[string]()
	for _, page := range pages {
		current.Insert(page.name)
	}
	for name, page := range owned {
		if !current.Has(name) {
			err := r.Delete(ctx, page, client.Preconditions{UID: &page.UID, ResourceVersion: &page.ResourceVersion})
			if err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return nil
}
