package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"github.com/chizhang21/kubecan/internal/controller"
	"github.com/chizhang21/kubecan/internal/nodeagent"
	"github.com/chizhang21/kubecan/internal/probe"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func main() {
	if err := run(); err != nil {
		if errors.Is(err, probe.ErrLockHeld) {
			os.Exit(3)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) == 3 && os.Args[1] == "probe-lock" {
		return probe.LockAttempt(os.Args[2])
	}
	if len(os.Args) > 1 && os.Args[1] == "node-agent" {
		return nodeagent.Run(ctrl.SetupSignalHandler())
	}
	if (len(os.Args) == 6 || len(os.Args) == 8) && os.Args[1] == "object-probe" {
		var spec api.ObjectStorageCheck
		if err := json.Unmarshal([]byte(os.Args[5]), &spec); err != nil {
			return err
		}
		var evidence api.ObjectStorageResult
		if len(os.Args) == 8 {
			evidence.ETag, evidence.VersionID = os.Args[6], os.Args[7]
		}
		result := probe.ObjectProbe(ctrl.SetupSignalHandler(), spec, os.Args[3], os.Args[4], os.Args[2] == "object-cleanup", evidence)
		data, err := probe.EncodeObjectReceipt(result)
		if err != nil {
			return err
		}
		return os.WriteFile("/dev/termination-log", data, 0644)
	}
	if len(os.Args) == 2 && os.Args[1] == "isolation-ready" {
		_, err := os.Stat(probe.IsolationReady)
		return err
	}
	if len(os.Args) == 3 && os.Args[1] == "isolation-server" {
		return probe.IsolationServer(ctrl.SetupSignalHandler(), os.Args[2])
	}
	if len(os.Args) == 5 && os.Args[1] == "isolation-client" {
		r := probe.IsolationClient(ctrl.SetupSignalHandler(), os.Args[2], os.Args[3], os.Args[4])
		data, err := json.Marshal(r)
		if err != nil {
			return err
		}
		return os.WriteFile("/dev/termination-log", data, 0644)
	}
	if len(os.Args) == 3 && os.Args[1] == "network-probe" {
		result := probe.Connectivity(ctrl.SetupSignalHandler(), os.Args[2])
		data, err := json.Marshal(result)
		if err != nil {
			return err
		}
		if err := os.WriteFile("/dev/termination-log", data, 0644); err != nil {
			return err
		}
		if result.HTTP != "Succeeded" {
			return errors.New(result.Message)
		}
		return nil
	}
	if len(os.Args) > 1 && os.Args[1] == "probe" {
		if len(os.Args) != 4 {
			return fmt.Errorf("usage: kubecan probe OPERATION CHECK_UID")
		}
		return probe.Run(probe.MountPath, os.Args[2], os.Args[3])
	}
	image := flag.String("probe-image", os.Getenv("PROBE_IMAGE"), "kubecan image to run as the non-root probe")
	elect := flag.Bool("leader-elect", true, "acquire a Kubernetes Lease before reconciling")
	flag.Parse()
	if *image == "" {
		return fmt.Errorf("set --probe-image or PROBE_IMAGE to the kubecan image")
	}
	ctrl.SetLogger(zap.New())
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := api.AddToScheme(scheme); err != nil {
		return err
	}
	config, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(config, ctrl.Options{Scheme: scheme, LeaderElection: *elect, LeaderElectionID: "operator.kubecan.io",
		HealthProbeBindAddress: ":8081", Metrics: metrics.Options{BindAddress: "0"},
	})
	if err != nil {
		return err
	}
	if err := (&controller.Discovery{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), Namespace: os.Getenv("POD_NAMESPACE")}).Setup(mgr); err != nil {
		return err
	}
	if err := (&controller.Check{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), Image: *image}).Setup(mgr); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("health", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("ready", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctrl.SetupSignalHandler())
}
