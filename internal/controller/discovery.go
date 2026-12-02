package controller

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"

	core "k8s.io/api/core/v1"
	node "k8s.io/api/node/v1"
	storage "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

const reportName = "cluster"

type Discovery struct {
	client.Client
	Reader    client.Reader
	Namespace string
}

func (r *Discovery) Setup(mgr ctrl.Manager) error {
	report := &api.CapabilityDiscovery{ObjectMeta: metav1.ObjectMeta{Name: reportName}}
	initial := make(chan event.GenericEvent, 1)
	initial <- event.GenericEvent{Object: report}
	close(initial)
	enqueue := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []ctrl.Request {
		return []ctrl.Request{{NamespacedName: client.ObjectKey{Name: reportName}}}
	})
	handlerChanged := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		old, current := e.ObjectOld.(*core.Node), e.ObjectNew.(*core.Node)
		return old.UID != current.UID || !old.DeletionTimestamp.Equal(current.DeletionTimestamp) ||
			old.Spec.ProviderID != current.Spec.ProviderID ||
			!reflect.DeepEqual(old.Labels, current.Labels) || !reflect.DeepEqual(old.Status.RuntimeHandlers, current.Status.RuntimeHandlers)
	}}
	return ctrl.NewControllerManagedBy(mgr).
		For(report, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WatchesRawSource(source.Channel(initial, &handler.EnqueueRequestForObject{})).
		Watches(&node.RuntimeClass{}, enqueue).
		Watches(&core.Node{}, enqueue, builder.WithPredicates(handlerChanged)).
		Watches(&storage.StorageClass{}, enqueue).
		Watches(&storage.CSIDriver{}, enqueue).
		Watches(&storage.CSINode{}, enqueue).
		Watches(&api.CapabilityCheck{}, enqueue, builder.WithPredicates(checkReportEvents())).
		Complete(r)
}

func retainedCheck(c *api.CapabilityCheck) bool {
	return c.Status.CompletedAt != nil && c.DeletionTimestamp == nil
}

func checkReportEvents() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return retainedCheck(e.Object.(*api.CapabilityCheck)) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return retainedCheck(e.Object.(*api.CapabilityCheck)) },
		GenericFunc: func(e event.GenericEvent) bool { return retainedCheck(e.Object.(*api.CapabilityCheck)) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			old, current := e.ObjectOld.(*api.CapabilityCheck), e.ObjectNew.(*api.CapabilityCheck)
			if retainedCheck(old) != retainedCheck(current) {
				return true
			}
			if !retainedCheck(current) {
				return false
			}
			// An informer may deliver a same-name replacement as a single update.
			if old.UID != current.UID {
				return true
			}
			// Network and ObjectStorage contribute only to the completed check count.
			if current.Spec.Type != "Runtime" && current.Spec.Type != "Storage" {
				return false
			}
			return !reflect.DeepEqual(old.Status, current.Status) || !reflect.DeepEqual(old.Spec, current.Spec)
		},
	}
}

func (r *Discovery) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Name != reportName {
		return ctrl.Result{}, nil
	}
	var report api.CapabilityDiscovery
	err := r.Reader.Get(ctx, req.NamespacedName, &report)
	if apierrors.IsNotFound(err) {
		report.Name = reportName
		err = r.Create(ctx, &report)
		if apierrors.IsAlreadyExists(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
	}
	if err != nil || !report.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, err
	}

	previous := report.DeepCopy()
	report.Status = api.DiscoveryStatus{Conditions: report.Status.Conditions}
	now := metav1.Now()
	setObserved := func(section string, err error) {
		condition := metav1.Condition{Type: section + "Discovered", Status: metav1.ConditionTrue, Reason: "ResourcesObserved",
			Message: "Read Kubernetes configuration", ObservedGeneration: report.Generation, LastTransitionTime: now}
		if err != nil {
			condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, "ReadFailed", err.Error()
		}
		meta.SetStatusCondition(&report.Status.Conditions, condition)
	}
	var nodes core.NodeList
	var runtimeErr, storageErr, factsErr error
	if err := r.List(ctx, &nodes); err != nil {
		factsErr = fmt.Errorf("list Nodes: %w", err)
		runtimeErr, storageErr = factsErr, factsErr
	} else {
		var store storageInventory
		report.Status.Facts.RuntimeClasses, runtimeErr = r.runtimes(ctx, nodes.Items)
		store, storageErr = r.storage(ctx, nodes.Items)
		report.Status.Facts.StorageClasses = store.Classes
		report.Status.Facts.ClasslessCSIDrivers = store.ClasslessCSIDrivers
		factsErr = r.describe(ctx, &report.Status, nodes.Items, store)
	}
	setObserved("Evidence", factsErr)
	setObserved("Runtime", runtimeErr)
	setObserved("Storage", storageErr)
	if runtimeErr != nil || storageErr != nil || factsErr != nil {
		if !reflect.DeepEqual(previous.Status.Conditions, report.Status.Conditions) {
			previous.Status.Conditions = report.Status.Conditions
			if err := r.Status().Update(ctx, previous); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	if err := r.publish(ctx, previous, &report); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

func (r *Discovery) runtimes(ctx context.Context, nodes []core.Node) ([]api.RuntimeClassInfo, error) {
	var result []api.RuntimeClassInfo
	var classes node.RuntimeClassList
	if err := r.List(ctx, &classes); err != nil {
		return result, fmt.Errorf("list RuntimeClasses: %w", err)
	}
	reporting := false
	counts := map[string]int32{}
	for _, n := range nodes {
		if len(n.Status.RuntimeHandlers) != 0 {
			reporting = true
		}
		for _, h := range n.Status.RuntimeHandlers {
			counts[h.Name]++
		}
	}
	for _, c := range classes.Items {
		entry := api.RuntimeClassInfo{Name: c.Name, UID: c.UID, Handler: c.Handler, Scheduling: c.Scheduling}
		if reporting {
			entry.ReportedNodes = ptr.To(counts[c.Handler])
		}
		result = append(result, entry)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

type storageInventory struct {
	ClasslessCSIDrivers []string
	Classes             []api.StorageClassInfo
	NodeDrivers         map[string][]string
	CostHints           map[string]*api.CostHint
}

func (r *Discovery) storage(ctx context.Context, currentNodes []core.Node) (storageInventory, error) {
	var result storageInventory
	var classes storage.StorageClassList
	var drivers storage.CSIDriverList
	var nodes storage.CSINodeList
	if err := r.List(ctx, &classes); err != nil {
		return result, fmt.Errorf("list StorageClasses: %w", err)
	}
	if err := r.List(ctx, &drivers); err != nil {
		return result, fmt.Errorf("list CSIDrivers: %w", err)
	}
	if err := r.List(ctx, &nodes); err != nil {
		return result, fmt.Errorf("list CSINodes: %w", err)
	}
	counts := map[string]int32{}
	for _, d := range drivers.Items {
		counts[d.Name] = 0
	}
	used := make(map[string]bool)
	for _, sc := range classes.Items {
		used[sc.Provisioner] = true
	}
	for _, d := range drivers.Items {
		if !used[d.Name] {
			result.ClasslessCSIDrivers = append(result.ClasslessCSIDrivers, d.Name)
			used[d.Name] = true
		}
	}
	slices.Sort(result.ClasslessCSIDrivers)
	nodeUIDs := make(map[string]types.UID, len(currentNodes))
	for _, n := range currentNodes {
		if n.DeletionTimestamp == nil {
			nodeUIDs[n.Name] = n.UID
		}
	}
	result.NodeDrivers = make(map[string][]string)
	for _, n := range nodes.Items {
		uid := nodeUIDs[n.Name]
		if uid == "" || n.DeletionTimestamp != nil || !slices.ContainsFunc(n.OwnerReferences, func(ref metav1.OwnerReference) bool {
			return ref.APIVersion == "v1" && ref.Kind == "Node" && ref.Name == n.Name && ref.UID == uid
		}) {
			continue
		}
		for _, d := range n.Spec.Drivers {
			if used[d.Name] {
				result.NodeDrivers[n.Name] = append(result.NodeDrivers[n.Name], d.Name)
			}
			counts[d.Name]++
		}
		sort.Strings(result.NodeDrivers[n.Name])
	}
	result.CostHints = make(map[string]*api.CostHint)
	for _, c := range classes.Items {
		entry := api.StorageClassInfo{Name: c.Name, UID: c.UID, AllowedTopologies: c.AllowedTopologies, AllowVolumeExpansion: ptr.Deref(c.AllowVolumeExpansion, false), Provisioner: c.Provisioner,
			Default:           c.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" || c.Annotations["storageclass.beta.kubernetes.io/is-default-class"] == "true",
			VolumeBindingMode: ptr.Deref(c.VolumeBindingMode, storage.VolumeBindingImmediate)}
		entry.Protocol = c.Parameters["protocol"]
		entry.FSType = c.Parameters["csi.storage.k8s.io/fstype"]
		if entry.FSType == "" {
			entry.FSType = c.Parameters["fsType"]
		}
		entry.DriverParameters = storageSelectors(c.Provisioner, c.Parameters)
		if hint := storageCostHint(c, entry.VolumeBindingMode, currentNodes, result.NodeDrivers); hint != nil {
			result.CostHints[c.Name] = hint
		}
		if count, ok := counts[c.Provisioner]; ok {
			entry.RegisteredNodes = &count
		}
		result.Classes = append(result.Classes, entry)
	}
	sort.Slice(result.Classes, func(i, j int) bool { return result.Classes[i].Name < result.Classes[j].Name })
	return result, nil
}
