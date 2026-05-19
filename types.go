package main

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	GroupVersion = schema.GroupVersion{Group: "example.com", Version: "v1"}
)

// TenantEnvironment is the custom resource
type TenantEnvironment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TenantEnvironmentSpec   `json:"spec,omitempty"`
	Status TenantEnvironmentStatus `json:"status,omitempty"`
}

// TenantEnvironmentSpec defines the DESIRED STATE
type TenantEnvironmentSpec struct {
	Namespace string `json:"namespace,omitempty"`
	// +kubebuilder:validation:Pattern=`^([0-9]+m?|[0-9]+)$`
	CPUQuota string `json:"cpuQuota,omitempty"`
}

// TenantEnvironmentStatus defines the ACTUAL STATE
type TenantEnvironmentStatus struct {
	Phase              string `json:"phase,omitempty"`
	Ready              bool   `json:"ready"`
	Message            string `json:"message,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
}

// TenantEnvironmentList is a list of TenantEnvironments
type TenantEnvironmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []TenantEnvironment `json:"items"`
}

func (in *TenantEnvironment) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}

	out := new(TenantEnvironment)
	*out = *in
	return out
}

func (in *TenantEnvironmentList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}

	out := new(TenantEnvironmentList)
	*out = *in
	return out
}
