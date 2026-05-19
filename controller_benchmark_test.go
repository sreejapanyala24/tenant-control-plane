package main

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func BenchmarkReconcile(b *testing.B) {
	ctx := context.Background()

	scheme := runtime.NewScheme()

	_ = corev1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)

	scheme.AddKnownTypes(GroupVersion,
		&TenantEnvironment{},
		&TenantEnvironmentList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)

	tenant := &TenantEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-tenant",
			Namespace: "default",
		},
		Spec: TenantEnvironmentSpec{
			Namespace: "bench-ns",
			CPUQuota:  "100m",
		},
	}

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(tenant).
		Build()

	reconciler := &TenantEnvironmentReconciler{
		Client:   client,
		Recorder: record.NewFakeRecorder(100),
	}

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      "bench-tenant",
			Namespace: "default",
		},
	}

	// Warm-up reconcile. This handles first-time setup such as finalizer/resource creation.
	_, err := reconciler.Reconcile(ctx, req)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := reconciler.Reconcile(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
	}
}
