package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"net/http/pprof"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/trace"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func initTracer() func() {
	exporter, err := stdouttrace.New()
	if err != nil {
		log.Fatal(err)
	}

	provider := trace.NewTracerProvider(
		trace.WithBatcher(exporter),
	)

	otel.SetTracerProvider(provider)

	return func() {
		_ = provider.Shutdown(context.Background())
	}
}

func main() {
	// Setup logging
	ctrl.SetLogger(zap.New())

	log.Println("Starting my first Kubernetes operator!")

	var metricsAddr string
	var probeAddr string
	var pprofAddr string
	var leaderNamespace string
	var maxWorkers int

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "metrics server address")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "health probe address")
	flag.StringVar(&pprofAddr, "pprof-bind-address", ":6060", "pprof address")
	flag.StringVar(&leaderNamespace, "leader-election-namespace", "default", "leader election namespace")
	flag.IntVar(&maxWorkers, "max-workers", 4, "max concurrent reconciles")

	flag.Parse()

	shutdownTracer := initTracer()
	defer shutdownTracer()

	// Get Kubernetes config
	cfg, err := config.GetConfig()
	if err != nil {
		log.Fatal("Could not get Kubernetes config:", err)
	}
	log.Println("Connected to Kubernetes cluster")

	// Create a scheme
	scheme := runtime.NewScheme()

	// Add Kubernetes built-in types
	err = clientgoscheme.AddToScheme(scheme)
	if err != nil {
		log.Fatal("Could not add Kubernetes types to scheme:", err)
	}
	log.Println("Kubernetes core types added to scheme")

	// Add our custom resource to the scheme
	scheme.AddKnownTypes(GroupVersion,
		&TenantEnvironment{},
		&TenantEnvironmentList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)
	log.Println("Custom resource registered to scheme")

	// Create a manager
	mgr, err := manager.New(cfg, manager.Options{
		Scheme: scheme,

		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
		},

		HealthProbeBindAddress:  probeAddr,
		LeaderElection:          true,
		LeaderElectionID:        "tenantenvironment-operator.example.com",
		LeaderElectionNamespace: leaderNamespace,
	})
	if err != nil {
		log.Fatal("Could not create manager:", err)
	}
	log.Println("Manager created")

	// Add liveness health check
	if err := mgr.AddHealthzCheck("healthz", func(req *http.Request) error {
		return nil
	}); err != nil {
		log.Fatal("Could not setup health check:", err)
	}

	// Start pprof debug server
	go func() {
		mux := http.NewServeMux()

		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

		log.Println("Starting pprof server on", pprofAddr)

		if err := http.ListenAndServe(":6060", mux); err != nil {
			log.Fatal("pprof server failed:", err)
		}
	}()

	// Add readiness health check
	if err := mgr.AddReadyzCheck("readyz", func(req *http.Request) error {
		return nil
	}); err != nil {
		log.Fatal("Could not setup readiness check:", err)
	}

	// Register custom Prometheus metrics
	metrics.Registry.MustRegister(
		reconcileSuccessCounter,
		reconcileFailureCounter,
		reconcileLatency,
	)

	// Create reconciler
	reconciler := &TenantEnvironmentReconciler{
		Client:   mgr.GetClient(),
		Recorder: mgr.GetEventRecorderFor("tenantenvironment-controller"),
	}
	log.Println("Reconciler created")

	// Register controller
	err = ctrl.NewControllerManagedBy(mgr).
		For(
			&TenantEnvironment{},
			builder.WithPredicates(predicate.GenerationChangedPredicate{}),
		).
		Watches(
			&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				labels := obj.GetLabels()

				parentName, ok1 := labels["tenant.example.com/name"]
				parentNamespace, ok2 := labels["tenant.example.com/namespace"]

				if !ok1 || !ok2 {
					return nil
				}

				return []reconcile.Request{
					{
						NamespacedName: types.NamespacedName{
							Name:      parentName,
							Namespace: parentNamespace,
						},
					},
				}
			}),
		).
		Watches(
			&corev1.ResourceQuota{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				labels := obj.GetLabels()

				parentName, ok1 := labels["tenant.example.com/name"]
				parentNamespace, ok2 := labels["tenant.example.com/namespace"]

				if !ok1 || !ok2 {
					return nil
				}

				return []reconcile.Request{
					{
						NamespacedName: types.NamespacedName{
							Name:      parentName,
							Namespace: parentNamespace,
						},
					},
				}
			}),
		).
		Watches(
			&networkingv1.NetworkPolicy{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				labels := obj.GetLabels()

				parentName, ok1 := labels["tenant.example.com/name"]
				parentNamespace, ok2 := labels["tenant.example.com/namespace"]

				if !ok1 || !ok2 {
					return nil
				}

				return []reconcile.Request{
					{
						NamespacedName: types.NamespacedName{
							Name:      parentName,
							Namespace: parentNamespace,
						},
					},
				}
			}),
		).
		Watches(
			&networkingv1.Ingress{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				labels := obj.GetLabels()

				parentName, ok1 := labels["tenant.example.com/name"]
				parentNamespace, ok2 := labels["tenant.example.com/namespace"]

				if !ok1 || !ok2 {
					return nil
				}

				return []reconcile.Request{
					{
						NamespacedName: types.NamespacedName{
							Name:      parentName,
							Namespace: parentNamespace,
						},
					},
				}
			}),
		).WithOptions(controller.Options{
		MaxConcurrentReconciles: maxWorkers,
		RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](
			1*time.Second,
			30*time.Second,
		),
	}).
		Complete(reconciler)
	if err != nil {
		log.Fatal("Could not setup controller:", err)
	}
	log.Println("Controller registered and watching for TenantEnvironment changes")

	// Start manager with graceful shutdown
	log.Println("Operator running! Press Ctrl+C to exit")
	log.Println("Watching for TenantEnvironment resources...")

	ctx := ctrl.SetupSignalHandler()

	if err := mgr.Start(ctx); err != nil {
		log.Fatal("Manager error:", err)
	}
}
