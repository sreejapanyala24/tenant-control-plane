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

func TestReconcile_Idempotent(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	if err := networkingv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	scheme.AddKnownTypes(GroupVersion,
		&TenantEnvironment{},
		&TenantEnvironmentList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)

	tenant := &TenantEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-tenant",
			Namespace: "default",
		},
		Spec: TenantEnvironmentSpec{
			Namespace: "tenant-a",
			CPUQuota:  "100m",
		},
	}

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(tenant).
		Build()

	reconciler := &TenantEnvironmentReconciler{
		Client:   client,
		Recorder: record.NewFakeRecorder(10),
	}

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      "test-tenant",
			Namespace: "default",
		},
	}

	_, err := reconciler.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}

	_, err = reconciler.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}

	ns := &corev1.Namespace{}
	err = client.Get(context.Background(),
		types.NamespacedName{Name: "tenant-a"},
		ns)
	if err != nil {
		t.Fatalf("namespace not created: %v", err)
	}
}
