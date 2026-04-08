/*
Copyright 2023 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package util

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
)

func TestWaitForGenericK8sObjects(t *testing.T) {

	tests := []struct {
		name            string
		timeout         time.Duration
		options         *WaitForGenericK8sObjectsOptions
		existingObjects []exampleObject
		wantErr         bool
	}{
		{
			name:    "one successful object",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Successful=True"},
				FailedConditions:      []string{},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":   "Successful",
						"status": "True",
					},
				}),
			},
		},
		{
			name:    "one failed object",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Successful=True"},
				FailedConditions:      []string{"Failed=True"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":   "Successful",
						"status": "False",
					},
					map[string]interface{}{
						"type":   "Failed",
						"status": "True",
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "one failed object, but one is acceptable",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Successful=True"},
				FailedConditions:      []string{"Failed=True"},
				MinDesiredObjectCount: 3,
				MaxFailedObjectCount:  1,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":   "Successful",
						"status": "False",
					},
					map[string]interface{}{
						"type":   "Failed",
						"status": "True",
					},
				}),
				newExampleObject("test-2", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":   "Successful",
						"status": "True",
					},
				}),
				newExampleObject("test-3", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":   "Successful",
						"status": "True",
					},
				}),
			},
		},
		{
			name:    "timeout due not enough objects",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Successful=True"},
				FailedConditions:      []string{"Failed=True"},
				MinDesiredObjectCount: 3,
				MaxFailedObjectCount:  1,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":   "Successful",
						"status": "False",
					},
					map[string]interface{}{
						"type":   "Failed",
						"status": "True",
					},
				}),
				newExampleObject("test-2", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":   "Successful",
						"status": "True",
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "custom field mapping: successful featureSummary",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Resources=Provisioned"},
				FailedConditions:      []string{"Resources=Failed"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				ConditionFieldMapping: ConditionFieldMapping{
					StatusPath:  "featureSummaries",
					TypeField:   "featureID",
					StatusField: "status",
				},
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "featureSummaries", []interface{}{
					map[string]interface{}{
						"featureID": "Resources",
						"status":    "Provisioned",
					},
					map[string]interface{}{
						"featureID": "Helm",
						"status":    "Provisioned",
					},
				}),
			},
		},
		{
			name:    "matchAll: all conditions present",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Resources=Provisioned", "Helm=Provisioned"},
				FailedConditions:      []string{},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				ConditionFieldMapping: ConditionFieldMapping{
					StatusPath:  "featureSummaries",
					TypeField:   "featureID",
					StatusField: "status",
				},
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "featureSummaries", []interface{}{
					map[string]interface{}{
						"featureID": "Resources",
						"status":    "Provisioned",
					},
					map[string]interface{}{
						"featureID": "Helm",
						"status":    "Provisioned",
					},
				}),
			},
		},
		{
			name:    "matchAll: partial match is not successful",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Resources=Provisioned", "Helm=Provisioned"},
				FailedConditions:      []string{},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				ConditionFieldMapping: ConditionFieldMapping{
					StatusPath:  "featureSummaries",
					TypeField:   "featureID",
					StatusField: "status",
				},
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "featureSummaries", []interface{}{
					map[string]interface{}{
						"featureID": "Resources",
						"status":    "Provisioned",
					},
					map[string]interface{}{
						"featureID": "Helm",
						"status":    "Provisioning",
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "matchAll: failed condition takes priority",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Resources=Provisioned", "Helm=Provisioned"},
				FailedConditions:      []string{"Helm=Failed"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				ConditionFieldMapping: ConditionFieldMapping{
					StatusPath:  "featureSummaries",
					TypeField:   "featureID",
					StatusField: "status",
				},
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "featureSummaries", []interface{}{
					map[string]interface{}{
						"featureID": "Resources",
						"status":    "Provisioned",
					},
					map[string]interface{}{
						"featureID": "Helm",
						"status":    "Failed",
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "per-condition field override: matchAll with @field syntax",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Ready=True", "ServicesInReadyState@message=3/3"},
				FailedConditions:      []string{"Failed=True"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":    "Ready",
						"status":  "True",
						"message": "cluster is ready",
					},
					map[string]interface{}{
						"type":    "ServicesInReadyState",
						"status":  "True",
						"message": "3/3",
					},
				}),
			},
		},
		{
			name:    "per-condition field override: @field value mismatch times out",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Ready=True", "ServicesInReadyState@message=3/3"},
				FailedConditions:      []string{"Failed=True"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":    "Ready",
						"status":  "True",
						"message": "cluster is ready",
					},
					map[string]interface{}{
						"type":    "ServicesInReadyState",
						"status":  "True",
						"message": "2/3",
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "per-condition field override: single condition without matchAll",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"ServicesInReadyState@message=3/3"},
				FailedConditions:      []string{"Failed=True"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "conditions", []interface{}{
					map[string]interface{}{
						"type":    "ServicesInReadyState",
						"status":  "True",
						"message": "3/3",
					},
				}),
			},
		},
		{
			name:    "custom field mapping: failed featureSummary",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Resources=Provisioned"},
				FailedConditions:      []string{"Resources=Failed"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				ConditionFieldMapping: ConditionFieldMapping{
					StatusPath:  "featureSummaries",
					TypeField:   "featureID",
					StatusField: "status",
				},
			},
			existingObjects: []exampleObject{
				newExampleObject("test-1", "namespace-1", "featureSummaries", []interface{}{
					map[string]interface{}{
						"featureID": "Resources",
						"status":    "Failed",
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "extended: conditions mode all match",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:     "featureSummaries",
						ConditionTypeField: "featureID",
						Conditions:         []string{"Resources=Provisioned", "Helm=Provisioned"},
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Provisioned"},
						map[string]interface{}{"featureID": "Helm", "status": "Provisioned"},
					},
				}),
			},
		},
		{
			name:    "extended: conditions mode partial match times out",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:     "featureSummaries",
						ConditionTypeField: "featureID",
						Conditions:         []string{"Resources=Provisioned", "Helm=Provisioned"},
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Provisioned"},
						map[string]interface{}{"featureID": "Helm", "status": "Provisioning"},
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "extended: conditionsCount matches expected",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 3,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-3", "status": "Managing"},
					},
				}),
			},
		},
		{
			name:    "extended: conditionsCount mismatch times out",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 3,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Provisioning"},
						map[string]interface{}{"releaseName": "nginx-3", "status": "Managing"},
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "extended: multiple groups with matchAll",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:     "featureSummaries",
						ConditionTypeField: "featureID",
						Conditions:         []string{"Resources=Provisioned", "Helm=Provisioned"},
					},
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 2,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Provisioned"},
						map[string]interface{}{"featureID": "Helm", "status": "Provisioned"},
					},
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Managing"},
					},
				}),
			},
		},
		{
			name:    "extended: multiple groups matchAll one group fails times out",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:     "featureSummaries",
						ConditionTypeField: "featureID",
						Conditions:         []string{"Resources=Provisioned", "Helm=Provisioned"},
					},
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 3,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Provisioned"},
						map[string]interface{}{"featureID": "Helm", "status": "Provisioned"},
					},
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Provisioning"},
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "extended: multiple groups matchAll=false any passing is enough",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              false,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:     "featureSummaries",
						ConditionTypeField: "featureID",
						Conditions:         []string{"Resources=Provisioned", "Helm=Provisioned"},
					},
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 2,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Provisioning"},
					},
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Managing"},
					},
				}),
			},
		},
		{
			name:    "extended: flat + extended combined both must pass",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Resources=Provisioned"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				ConditionFieldMapping: ConditionFieldMapping{
					StatusPath:  "featureSummaries",
					TypeField:   "featureID",
					StatusField: "status",
				},
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 2,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Provisioned"},
					},
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Managing"},
					},
				}),
			},
		},
		{
			name:    "extended: flat passes but extended fails times out",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				SuccessfulConditions:  []string{"Resources=Provisioned"},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				ConditionFieldMapping: ConditionFieldMapping{
					StatusPath:  "featureSummaries",
					TypeField:   "featureID",
					StatusField: "status",
				},
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 3,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Provisioned"},
					},
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Provisioning"},
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "extended: failed condition via extended group",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 2,
					},
				},
				FailedConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:     "featureSummaries",
						ConditionTypeField: "featureID",
						Conditions:         []string{"Resources=Failed"},
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"featureSummaries": []interface{}{
						map[string]interface{}{"featureID": "Resources", "status": "Failed"},
					},
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Managing"},
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "extended: keyValue mode integer match",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:             "workers",
						ConditionsKeyValueExpected: "availableReplicas=3",
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"workers": map[string]interface{}{
						"availableReplicas": int64(3),
						"desiredReplicas":   int64(3),
						"readyReplicas":     int64(3),
						"replicas":          int64(3),
					},
				}),
			},
		},
		{
			name:    "extended: keyValue mode integer mismatch times out",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:             "workers",
						ConditionsKeyValueExpected: "availableReplicas=3",
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"workers": map[string]interface{}{
						"availableReplicas": int64(1),
						"desiredReplicas":   int64(3),
					},
				}),
			},
			wantErr: true,
		},
		{
			name:    "extended: keyValue mode string match",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:             "initialization",
						ConditionsKeyValueExpected: "controlPlaneInitialized=true",
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"initialization": map[string]interface{}{
						"controlPlaneInitialized":   true,
						"infrastructureProvisioned": true,
					},
				}),
			},
		},
		{
			name:    "extended: keyValue combined with list modes matchAll",
			timeout: 1 * time.Second,
			options: &WaitForGenericK8sObjectsOptions{
				GroupVersionResource: schema.GroupVersionResource{
					Group:    "kuberentes.io",
					Version:  "v1alpha1",
					Resource: "Conditions",
				},
				Namespaces: NamespacesRange{
					Prefix: "namespace",
					Min:    1,
					Max:    1,
				},
				MinDesiredObjectCount: 1,
				MaxFailedObjectCount:  0,
				CallerName:            "test",
				WaitInterval:          100 * time.Millisecond,
				MatchAll:              true,
				SuccessfulConditionsExtended: []ExtendedConditionGroup{
					{
						ConditionsPath:             "workers",
						ConditionsKeyValueExpected: "availableReplicas=2",
					},
					{
						ConditionsPath:          "helmReleaseSummaries",
						ConditionsCount:         "status=Managing",
						ConditionsCountExpected: 2,
					},
				},
			},
			existingObjects: []exampleObject{
				newExampleObjectMultiPath("test-1", "namespace-1", map[string]interface{}{
					"workers": map[string]interface{}{
						"availableReplicas": int64(2),
					},
					"helmReleaseSummaries": []interface{}{
						map[string]interface{}{"releaseName": "nginx-1", "status": "Managing"},
						map[string]interface{}{"releaseName": "nginx-2", "status": "Managing"},
					},
				}),
			},
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), tt.timeout)
			defer cancel()
			dynamicClient := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
				tt.options.GroupVersionResource: "ConditionsList",
			})
			for _, o := range tt.existingObjects {
				c := dynamicClient.Resource(tt.options.GroupVersionResource).Namespace(o.Namespace)
				if _, err := c.Create(ctx, o.Unstructured, metav1.CreateOptions{}); err != nil {
					t.Fatalf("Failed to create an existing object %v, got error: %v", o, err)
				}
			}

			if err := WaitForGenericK8sObjects(ctx, dynamicClient, tt.options); (err != nil) != tt.wantErr {
				t.Errorf("WaitForGenericK8sObjects() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

type exampleObject struct {
	Namespace    string
	Unstructured *unstructured.Unstructured
}

func newExampleObject(name, namespace, conditionsPath string, conditions []interface{}) exampleObject {
	return exampleObject{
		Namespace: namespace,
		Unstructured: &unstructured.Unstructured{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{
					"name":      name,
					"namespace": namespace,
				},
				"status": map[string]interface{}{
					conditionsPath: conditions,
				},
			},
		},
	}
}

func newExampleObjectMultiPath(name, namespace string, statusFields map[string]interface{}) exampleObject {
	return exampleObject{
		Namespace: namespace,
		Unstructured: &unstructured.Unstructured{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{
					"name":      name,
					"namespace": namespace,
				},
				"status": statusFields,
			},
		},
	}
}
