package main

import (
	"context"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestReconcile_Envtest(t *testing.T) {
	ctx := context.Background()

	testEnv := &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join(".", "crd.yaml"),
		},
	}

	cfg, err := testEnv.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer testEnv.Stop()

	scheme := runtime.NewScheme()

	_ = corev1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)

	scheme.AddKnownTypes(GroupVersion,
		&TenantEnvironment{},
		&TenantEnvironmentList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)

	k8sClient, err := client.New(cfg, client.Options{
		Scheme: scheme,
	})
	if err != nil {
		t.Fatal(err)
	}

	defaultNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "default",
		},
	}

	_ = k8sClient.Create(ctx, defaultNS)

	tenant := &TenantEnvironment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "envtest-tenant",
			Namespace: "default",
		},
		Spec: TenantEnvironmentSpec{
			Namespace: "envtest-ns",
			CPUQuota:  "100m",
		},
	}

	err = k8sClient.Create(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}

	reconciler := &TenantEnvironmentReconciler{
		Client:   k8sClient,
		Recorder: record.NewFakeRecorder(10),
	}

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      "envtest-tenant",
			Namespace: "default",
		},
	}

	// First reconcile usually adds the finalizer and returns.
	_, err = reconciler.Reconcile(ctx, req)
	if err != nil {
		t.Fatal(err)
	}

	// Second reconcile creates the namespace and managed resources.
	_, err = reconciler.Reconcile(ctx, req)
	if err != nil {
		t.Fatal(err)
	}

	ns := &corev1.Namespace{}

	err = k8sClient.Get(
		ctx,
		types.NamespacedName{Name: "envtest-ns"},
		ns,
	)

	if err != nil {
		t.Fatalf("namespace was not created: %v", err)
	}
}
