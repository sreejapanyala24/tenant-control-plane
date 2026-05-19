package main

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Prometheus metrics for operator visibility
var (
	// Counts successful reconciliations
	reconcileSuccessCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "tenant_reconcile_success_total",
			Help: "Total successful tenant reconciliations",
		},
	)

	// Counts failed reconciliations
	reconcileFailureCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "tenant_reconcile_failure_total",
			Help: "Total failed tenant reconciliations",
		},
	)

	// Measures how long reconciliation takes
	reconcileLatency = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "tenant_reconcile_duration_seconds",
			Help:    "Time taken for tenant reconciliation",
			Buckets: prometheus.DefBuckets,
		},
	)

	// Counts reconciliations that exceeded timeout.
	// Useful to detect stuck API calls, slow Kubernetes responses,
	// or controller logic that is taking too long under load.
	reconcileTimeoutCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "tenant_reconcile_timeout_total",
			Help: "Total number of reconcile timeouts",
		},
	)
)

const tenantEnvironmentFinalizer = "example.com/tenantenvironment-finalizer"

// TenantEnvironmentReconciler reconciles a TenantEnvironment object
type TenantEnvironmentReconciler struct {
	Client   client.Client
	Recorder record.EventRecorder
}

// Reconcile implements the reconciliation logic
func (r *TenantEnvironmentReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// If reconcile exceeded its deadline, record timeout metric.
	// Helps identify slow controller behavior under pressure.
	defer func() {
		if ctx.Err() == context.DeadlineExceeded {
			reconcileTimeoutCounter.Inc()
		}
	}()

	logger := ctrl.LoggerFrom(ctx).WithValues(
		"tenant", req.Name,
	)

	tracer := otel.Tracer("tenantenvironment-controller")

	ctx, span := tracer.Start(ctx, "TenantEnvironmentReconcile")
	defer span.End()

	start := time.Now()

	logger.Info("Reconciling TenantEnvironment")

	// Step 1: Fetch the TenantEnvironment
	tenantEnv := &TenantEnvironment{}
	err := r.Client.Get(ctx, req.NamespacedName, tenantEnv)
	if err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("TenantEnvironment not found")
			return reconcile.Result{}, nil
		}
		logger.Error(err, "Failed to fetch TenantEnvironment")
		reconcileFailureCounter.Inc()
		return reconcile.Result{}, err
	}

	logger.Info("TenantEnvironment found",
		"targetNamespace", tenantEnv.Spec.Namespace,
	)

	// Step 2: Handle deletion using finalizer
	if !tenantEnv.ObjectMeta.DeletionTimestamp.IsZero() {
		logger.Info("TenantEnvironment is being deleted")

		if containsString(tenantEnv.Finalizers, tenantEnvironmentFinalizer) {
			// Delete ResourceQuota
			quotaName := types.NamespacedName{
				Name:      tenantEnv.Name + "-quota",
				Namespace: tenantEnv.Spec.Namespace,
			}

			quota := &corev1.ResourceQuota{}
			err = r.Client.Get(ctx, quotaName, quota)
			if err == nil {
				logger.Info("Deleting ResourceQuota",
					"resourceQuota", quotaName.Name,
				)
				r.Recorder.Event(tenantEnv, "Normal", "ResourceQuotaDeleted", "ResourceQuota deleted successfully")

				err = r.Client.Delete(ctx, quota)
				if err != nil && !apierrors.IsNotFound(err) {
					logger.Error(err, "Failed to delete ResourceQuota")
					reconcileFailureCounter.Inc()
					return reconcile.Result{}, err
				}
			} else if !apierrors.IsNotFound(err) {
				logger.Error(err, "Failed to check ResourceQuota during deletion")
				reconcileFailureCounter.Inc()
				return reconcile.Result{}, err
			}

			// Delete Namespace
			namespace := &corev1.Namespace{}
			nsName := types.NamespacedName{Name: tenantEnv.Spec.Namespace}

			err = r.Client.Get(ctx, nsName, namespace)
			if err == nil {
				logger.Info("Deleting Namespace",
					"targetNamespace", tenantEnv.Spec.Namespace,
				)
				r.Recorder.Event(tenantEnv, "Normal", "NamespaceDeleted", "Namespace deleted successfully")

				err = r.Client.Delete(ctx, namespace)
				if err != nil && !apierrors.IsNotFound(err) {
					logger.Error(err, "Failed to delete Namespace")
					reconcileFailureCounter.Inc()
					return reconcile.Result{}, err
				}
			} else if !apierrors.IsNotFound(err) {
				logger.Error(err, "Failed to check Namespace during deletion")
				reconcileFailureCounter.Inc()
				return reconcile.Result{}, err
			}

			// Remove finalizer
			tenantEnv.Finalizers = removeString(tenantEnv.Finalizers, tenantEnvironmentFinalizer)
			err = r.Client.Update(ctx, tenantEnv)
			if err != nil {
				logger.Error(err, "Failed to remove finalizer")
				reconcileFailureCounter.Inc()
				return reconcile.Result{}, err
			}

			logger.Info("Finalizer removed")
		}

		return reconcile.Result{}, nil
	}

	// Validate user input before using it so bad CR values do not crash the operator.
	cpuQuota, err := resource.ParseQuantity(tenantEnv.Spec.CPUQuota)
	if err != nil {
		logger.Error(err, "Invalid CPU quota", "cpuQuota", tenantEnv.Spec.CPUQuota)

		tenantEnv.Status.Ready = false
		tenantEnv.Status.Phase = "Failed"
		tenantEnv.Status.Message = "Invalid CPU quota: " + tenantEnv.Spec.CPUQuota
		tenantEnv.Status.ObservedGeneration = tenantEnv.Generation

		if statusErr := r.Client.Status().Update(ctx, tenantEnv); statusErr != nil {
			logger.Error(statusErr, "Failed to update status for invalid CPU quota")
			return reconcile.Result{}, statusErr
		}
		r.Recorder.Event(tenantEnv, "Warning", "InvalidSpec", "Invalid CPU quota")
		return reconcile.Result{}, nil
	}

	// Step 3: Add finalizer if missing
	if !containsString(tenantEnv.Finalizers, tenantEnvironmentFinalizer) {
		logger.Info("Adding finalizer")

		tenantEnv.Finalizers = append(tenantEnv.Finalizers, tenantEnvironmentFinalizer)

		err = r.Client.Update(ctx, tenantEnv)
		if err != nil {
			logger.Error(err, "Failed to add finalizer")
			reconcileFailureCounter.Inc()
			return reconcile.Result{}, err
		}

		return reconcile.Result{RequeueAfter: 1 * time.Second}, nil
	}

	// Step 4: Check if Namespace exists
	namespace := &corev1.Namespace{}
	nsName := types.NamespacedName{Name: tenantEnv.Spec.Namespace}
	err = r.Client.Get(ctx, nsName, namespace)

	namespaceExists := err == nil

	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "Failed to check Namespace")
		reconcileFailureCounter.Inc()
		return reconcile.Result{}, err
	}

	// Step 5: Create namespace if it doesn't exist
	if !namespaceExists {
		logger.Info("Namespace does not exist, creating",
			"targetNamespace", tenantEnv.Spec.Namespace,
		)

		newNamespace := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: tenantEnv.Spec.Namespace,
				Labels: map[string]string{
					"tenant": tenantEnv.Name,
				},
			},
		}

		err = r.Client.Create(ctx, newNamespace)
		if err != nil {
			logger.Error(err, "Failed to create Namespace")
			reconcileFailureCounter.Inc()
			return reconcile.Result{}, err
		}

		logger.Info("Namespace created",
			"targetNamespace", tenantEnv.Spec.Namespace,
		)
		r.Recorder.Event(tenantEnv, "Normal", "NamespaceCreated", "Namespace created successfully")
	} else {
		logger.Info("Namespace already exists",
			"targetNamespace", tenantEnv.Spec.Namespace,
		)
	}

	// Step 6: Check if ResourceQuota exists
	quota := &corev1.ResourceQuota{}
	quotaName := types.NamespacedName{
		Name:      tenantEnv.Name + "-quota",
		Namespace: tenantEnv.Spec.Namespace,
	}

	err = r.Client.Get(ctx, quotaName, quota)

	quotaExists := err == nil

	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "Failed to check ResourceQuota")
		reconcileFailureCounter.Inc()
		return reconcile.Result{}, err
	}

	// Step 7: Create ResourceQuota if missing
	if !quotaExists {
		logger.Info("ResourceQuota does not exist, creating",
			"resourceQuota", quotaName.Name,
		)

		newQuota := &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{
				Name:      quotaName.Name,
				Namespace: tenantEnv.Spec.Namespace,
				Labels: map[string]string{
					"tenant.example.com/name":      tenantEnv.Name,
					"tenant.example.com/namespace": tenantEnv.Namespace,
				},
			},
			Spec: corev1.ResourceQuotaSpec{
				Hard: corev1.ResourceList{
					corev1.ResourceRequestsCPU: cpuQuota,
				},
			},
		}

		err = r.Client.Create(ctx, newQuota)
		if err != nil {
			logger.Error(err, "Failed to create ResourceQuota")
			reconcileFailureCounter.Inc()
			return reconcile.Result{}, err
		}

		logger.Info("ResourceQuota created",
			"resourceQuota", quotaName.Name,
		)
		r.Recorder.Event(tenantEnv, "Normal", "ResourceQuotaCreated", "ResourceQuota created successfully")

	} else {
		currentCPU := quota.Spec.Hard[corev1.ResourceRequestsCPU]
		desiredCPU := cpuQuota

		if currentCPU.Cmp(desiredCPU) != 0 {
			logger.Info("ResourceQuota exists but CPU changed, updating",
				"resourceQuota", quotaName.Name,
				"desiredCPU", tenantEnv.Spec.CPUQuota,
			)

			quota.Spec.Hard[corev1.ResourceRequestsCPU] = desiredCPU

			err = r.Client.Update(ctx, quota)
			if err != nil {
				logger.Error(err, "Failed to update ResourceQuota")
				reconcileFailureCounter.Inc()
				return reconcile.Result{}, err
			}

			logger.Info("ResourceQuota updated",
				"resourceQuota", quotaName.Name,
			)
			r.Recorder.Event(tenantEnv, "Normal", "ResourceQuotaUpdated", "ResourceQuota updated successfully")

		} else {
			logger.Info("ResourceQuota already exists and is up to date",
				"resourceQuota", quotaName.Name,
			)
		}
	}

	// Step 8: Check if NetworkPolicy exists
	networkPolicy := &networkingv1.NetworkPolicy{}
	networkPolicyName := types.NamespacedName{
		Name:      "default-deny",
		Namespace: tenantEnv.Spec.Namespace,
	}

	err = r.Client.Get(ctx, networkPolicyName, networkPolicy)

	networkPolicyExists := err == nil

	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "Failed to check NetworkPolicy")
		reconcileFailureCounter.Inc()
		return reconcile.Result{}, err
	}

	if !networkPolicyExists {
		logger.Info("NetworkPolicy does not exist, creating",
			"networkPolicy", networkPolicyName.Name,
		)

		newPolicy := &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name:      networkPolicyName.Name,
				Namespace: tenantEnv.Spec.Namespace,
				Labels: map[string]string{
					"tenant.example.com/name":      tenantEnv.Name,
					"tenant.example.com/namespace": tenantEnv.Namespace,
				},
			},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{},
				PolicyTypes: []networkingv1.PolicyType{
					networkingv1.PolicyTypeIngress,
				},
			},
		}

		err = r.Client.Create(ctx, newPolicy)
		if err != nil {
			logger.Error(err, "Failed to create NetworkPolicy")
			reconcileFailureCounter.Inc()
			return reconcile.Result{}, err
		}

		logger.Info("NetworkPolicy created",
			"networkPolicy", networkPolicyName.Name,
		)
		r.Recorder.Event(tenantEnv, "Normal", "NetworkPolicyCreated", "NetworkPolicy created successfully")

	} else {
		logger.Info("NetworkPolicy already exists",
			"networkPolicy", networkPolicyName.Name,
		)
	}

	// Step 9: Check if Secret exists
	secret := &corev1.Secret{}
	secretName := types.NamespacedName{
		Name:      "tenant-config",
		Namespace: tenantEnv.Spec.Namespace,
	}

	err = r.Client.Get(ctx, secretName, secret)

	secretExists := err == nil

	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "Failed to check Secret")
		reconcileFailureCounter.Inc()
		return reconcile.Result{}, err
	}

	if !secretExists {
		logger.Info("Secret does not exist, creating",
			"secret", secretName.Name,
		)

		newSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      secretName.Name,
				Namespace: tenantEnv.Spec.Namespace,
				Labels: map[string]string{
					"tenant.example.com/name":      tenantEnv.Name,
					"tenant.example.com/namespace": tenantEnv.Namespace,
				},
			},
			StringData: map[string]string{
				"API_KEY": "dummy-key",
				"ENV":     "production",
			},
			Type: corev1.SecretTypeOpaque,
		}

		err = r.Client.Create(ctx, newSecret)
		if err != nil {
			logger.Error(err, "Failed to create Secret")
			reconcileFailureCounter.Inc()
			return reconcile.Result{}, err
		}

		logger.Info("Secret created",
			"secret", secretName.Name,
		)
		r.Recorder.Event(tenantEnv, "Normal", "SecretCreated", "Secret created successfully")

	} else {
		logger.Info("Secret already exists",
			"secret", secretName.Name,
		)
	}

	// Step 10: Check if Ingress exists
	ingress := &networkingv1.Ingress{}
	ingressName := types.NamespacedName{
		Name:      "tenant-ingress",
		Namespace: tenantEnv.Spec.Namespace,
	}

	err = r.Client.Get(ctx, ingressName, ingress)

	ingressExists := err == nil

	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "Failed to check Ingress")
		reconcileFailureCounter.Inc()
		return reconcile.Result{}, err
	}

	if !ingressExists {
		logger.Info("Ingress does not exist, creating",
			"ingress", ingressName.Name,
		)

		pathType := networkingv1.PathTypePrefix

		newIngress := &networkingv1.Ingress{
			ObjectMeta: metav1.ObjectMeta{
				Name:      ingressName.Name,
				Namespace: tenantEnv.Spec.Namespace,
				Labels: map[string]string{
					"tenant.example.com/name":      tenantEnv.Name,
					"tenant.example.com/namespace": tenantEnv.Namespace,
				},
			},
			Spec: networkingv1.IngressSpec{
				Rules: []networkingv1.IngressRule{
					{
						Host: tenantEnv.Name + ".example.com",
						IngressRuleValue: networkingv1.IngressRuleValue{
							HTTP: &networkingv1.HTTPIngressRuleValue{
								Paths: []networkingv1.HTTPIngressPath{
									{
										Path:     "/",
										PathType: &pathType,
										Backend: networkingv1.IngressBackend{
											Service: &networkingv1.IngressServiceBackend{
												Name: "dummy-service",
												Port: networkingv1.ServiceBackendPort{
													Number: 80,
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		}

		err = r.Client.Create(ctx, newIngress)
		if err != nil {
			logger.Error(err, "Failed to create Ingress")
			reconcileFailureCounter.Inc()
			return reconcile.Result{}, err
		}

		logger.Info("Ingress created",
			"ingress", ingressName.Name,
		)
		r.Recorder.Event(tenantEnv, "Normal", "IngressCreated", "Ingress created successfully")

	} else {
		logger.Info("Ingress already exists",
			"ingress", ingressName.Name,
		)
	}

	// Step 11: Update status only if needed
	if tenantEnv.Status.Phase != "Active" ||
		tenantEnv.Status.Ready != true ||
		tenantEnv.Status.Message != "Namespace, ResourceQuota, NetworkPolicy, Secret, and Ingress are ready" ||
		tenantEnv.Status.ObservedGeneration != tenantEnv.Generation {

		tenantEnv.Status.Phase = "Active"
		tenantEnv.Status.Ready = true
		tenantEnv.Status.Message = "Namespace, ResourceQuota, NetworkPolicy, Secret, and Ingress are ready"
		tenantEnv.Status.ObservedGeneration = tenantEnv.Generation

		err = r.Client.Status().Update(ctx, tenantEnv)
		if err != nil {
			logger.Error(err, "Failed to update status")
		} else {
			logger.Info("Status updated")
		}
	}

	// Count successful reconciliation
	reconcileLatency.Observe(time.Since(start).Seconds())
	reconcileSuccessCounter.Inc()
	return reconcile.Result{RequeueAfter: 30 * time.Second}, nil
}

func containsString(items []string, item string) bool {
	for _, existingItem := range items {
		if existingItem == item {
			return true
		}
	}
	return false
}

func removeString(items []string, item string) []string {
	result := []string{}

	for _, existingItem := range items {
		if existingItem != item {
			result = append(result, existingItem)
		}
	}

	return result
}
