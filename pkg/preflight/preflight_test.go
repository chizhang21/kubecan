package preflight_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/chizhang21/kubecan/pkg/preflight"
	core "k8s.io/api/core/v1"
	node "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type getFunc func(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error

func (g getFunc) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return g(ctx, key, obj, opts...)
}

func volume(alias, claim string) core.Volume {
	return core.Volume{Name: alias, VolumeSource: core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: claim}}}
}

// Tests use only the built-in Kubernetes scheme, never kubecan CRDs.
func TestRuntimeClass(t *testing.T) {
	rc := &node.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: "kata"}, Scheduling: &node.Scheduling{NodeSelector: map[string]string{"team/os": "linux", "tier": "sandbox"}}}
	for _, tc := range []struct {
		name        string
		selector    map[string]string
		terminating bool
		want        map[string]string
	}{
		{"kata", map[string]string{"tier": "sandbox", "extra": "ok"}, false, nil},
		{"kata", map[string]string{"team/os": ""}, false, map[string]string{"spec.nodeSelector[team/os]": preflight.NodeSelectorConflict}},
		{"kata", nil, true, map[string]string{"spec.runtimeClassName": preflight.RuntimeClassTerminating}},
		{"absent", nil, false, map[string]string{"spec.runtimeClassName": preflight.RuntimeClassNotFound}},
	} {
		obj := rc.DeepCopy()
		if tc.terminating {
			obj.DeletionTimestamp = ptr.To(metav1.Now())
			obj.Finalizers = []string{"fixture"}
		}
		reader := fake.NewClientBuilder().WithObjects(obj).Build()
		got, err := preflight.Validate(t.Context(), reader, "team", core.PodSpec{RuntimeClassName: &tc.name, NodeSelector: tc.selector})
		if err != nil {
			t.Fatal(err)
		}
		assertProblems(t, got, tc.want)
	}
}

func assertProblems(t *testing.T, problems []preflight.Problem, want map[string]string) {
	t.Helper()
	if len(problems) != len(want) {
		t.Fatalf("got %+v; want %v", problems, want)
	}
	for _, p := range problems {
		if want[p.Field] != p.Reason || p.Message == "" {
			t.Errorf("unexpected problem %+v; want %v", p, want)
		}
	}
}

func TestClaimReadsAndModes(t *testing.T) {
	fs := &core.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "fs", Namespace: "team"}, Status: core.PersistentVolumeClaimStatus{Phase: core.ClaimPending}}
	block := fs.DeepCopy()
	block.Name = "block"
	block.Spec.VolumeMode = ptr.To(core.PersistentVolumeBlock)
	lost := fs.DeepCopy()
	lost.Name = "lost"
	lost.Status.Phase = core.ClaimLost
	terminating := fs.DeepCopy()
	terminating.Name = "deleting"
	terminating.Finalizers = []string{"fixture"}
	terminating.DeletionTimestamp = ptr.To(metav1.Now())
	other := fs.DeepCopy()
	other.Name, other.Namespace = "elsewhere", "other"
	cl := fake.NewClientBuilder().WithObjects(fs, block, lost, terminating, other).Build()
	reads := map[string]int{}
	reader := getFunc(func(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*core.PersistentVolumeClaim); !ok || key.Namespace != "team" {
			t.Fatalf("unexpected GET %T %s", obj, key)
		}
		reads[key.Name]++
		return cl.Get(ctx, key, obj, opts...)
	})
	spec := core.PodSpec{
		Volumes:             []core.Volume{volume("work", "fs"), volume("raw", "block"), volume("alias", "fs"), volume("gone", "lost"), volume("terminating", "deleting"), volume("missing", "elsewhere"), {Name: "secret", VolumeSource: core.VolumeSource{Secret: &core.SecretVolumeSource{SecretName: "ignore"}}}},
		InitContainers:      []core.Container{{VolumeMounts: []core.VolumeMount{{Name: "raw"}}}},
		Containers:          []core.Container{{VolumeMounts: []core.VolumeMount{{Name: "work"}}, VolumeDevices: []core.VolumeDevice{{Name: "raw"}, {Name: "alias"}}}},
		EphemeralContainers: []core.EphemeralContainer{{EphemeralContainerCommon: core.EphemeralContainerCommon{VolumeMounts: []core.VolumeMount{{Name: "raw"}}}}},
	}
	got, err := preflight.Validate(t.Context(), reader, "team", spec)
	if err != nil {
		t.Fatal(err)
	}
	assertProblems(t, got, map[string]string{
		"spec.volumes[3].persistentVolumeClaim.claimName":  preflight.PVCLost,
		"spec.volumes[4].persistentVolumeClaim.claimName":  preflight.PVCTerminating,
		"spec.volumes[5].persistentVolumeClaim.claimName":  preflight.PVCNotFound,
		"spec.initContainers[0].volumeMounts[0].name":      preflight.VolumeModeMismatch,
		"spec.containers[0].volumeDevices[1].name":         preflight.VolumeModeMismatch,
		"spec.ephemeralContainers[0].volumeMounts[0].name": preflight.VolumeModeMismatch,
	})
	if !reflect.DeepEqual(reads, map[string]int{"fs": 1, "block": 1, "lost": 1, "deleting": 1, "elsewhere": 1}) {
		t.Fatal(reads)
	}
}

func TestProxy404IsNotObjectNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "route not configured", http.StatusNotFound)
	}))
	defer server.Close()
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{node.SchemeGroupVersion, core.SchemeGroupVersion})
	mapper.Add(node.SchemeGroupVersion.WithKind("RuntimeClass"), meta.RESTScopeRoot)
	mapper.Add(core.SchemeGroupVersion.WithKind("PersistentVolumeClaim"), meta.RESTScopeNamespace)
	reader, err := client.New(&rest.Config{Host: server.URL}, client.Options{Mapper: mapper})
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range []core.PodSpec{{RuntimeClassName: ptr.To("kata")}, {Volumes: []core.Volume{volume("data", "work")}}} {
		problems, err := preflight.Validate(t.Context(), reader, "team", spec)
		if len(problems) != 0 || !apierrors.IsUnexpectedServerError(err) {
			t.Fatalf("expected inconclusive proxy read, got %+v, %v", problems, err)
		}
	}
}

func TestIncompleteReadsPreserveConfirmedProblems(t *testing.T) {
	for _, cause := range []error{context.DeadlineExceeded, apierrors.NewForbidden(node.Resource("runtimeclasses"), "kata", errors.New("denied")), &apierrors.StatusError{ErrStatus: metav1.Status{Reason: metav1.StatusReasonNotFound, Code: 404}}} {
		reader := getFunc(func(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			if _, ok := obj.(*node.RuntimeClass); ok {
				return cause
			}
			return apierrors.NewNotFound(core.Resource("persistentvolumeclaims"), "work")
		})
		got, err := preflight.Validate(t.Context(), reader, "team", core.PodSpec{RuntimeClassName: ptr.To("kata"), Volumes: []core.Volume{volume("work", "work")}})
		if !errors.Is(err, cause) {
			t.Fatalf("lost cause: %v", err)
		}
		assertProblems(t, got, map[string]string{"spec.volumes[0].persistentVolumeClaim.claimName": preflight.PVCNotFound})
	}
}

func TestUnreadableClaimDoesNotImplyModeMismatch(t *testing.T) {
	denied := apierrors.NewForbidden(core.Resource("persistentvolumeclaims"), "work", errors.New("denied"))
	reader := getFunc(func(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error { return denied })
	spec := core.PodSpec{
		Volumes:    []core.Volume{volume("data", "work")},
		Containers: []core.Container{{VolumeDevices: []core.VolumeDevice{{Name: "data"}}}},
	}
	got, err := preflight.Validate(t.Context(), reader, "team", spec)
	if len(got) != 0 || !errors.Is(err, denied) {
		t.Fatal(got, err)
	}
}

func TestNoReferences(t *testing.T) {
	reader := getFunc(func(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
		t.Fatal("unexpected GET")
		return nil
	})
	got, err := preflight.Validate(t.Context(), reader, "team", core.PodSpec{NodeSelector: map[string]string{"no-scheduling-predictions": "true"}})
	if len(got) != 0 || err != nil {
		t.Fatal(got, err)
	}
	got, err = preflight.Validate(t.Context(), reader, "", core.PodSpec{Volumes: []core.Volume{volume("a", "b")}})
	if len(got) != 0 || err == nil {
		t.Fatal(got, err)
	}
}
