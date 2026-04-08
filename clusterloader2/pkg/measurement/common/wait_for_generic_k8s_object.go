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

package common

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"
	"k8s.io/perf-tests/clusterloader2/pkg/errors"
	"k8s.io/perf-tests/clusterloader2/pkg/measurement"
	measurementutil "k8s.io/perf-tests/clusterloader2/pkg/measurement/util"
	"k8s.io/perf-tests/clusterloader2/pkg/util"
)

const (
	defaultWaitForGenericK8sObjectsTimeout  = 30 * time.Minute
	defaultWaitForGenericK8sObjectsInterval = 30 * time.Second
	waitForGenericK8sObjectsMeasurementName = "WaitForGenericK8sObjects"
)

func init() {
	if err := measurement.Register(waitForGenericK8sObjectsMeasurementName, createWaitForGenericK8sObjectsMeasurement); err != nil {
		klog.Fatalf("Cannot register %s: %v", waitForGenericK8sObjectsMeasurementName, err)
	}
}

func createWaitForGenericK8sObjectsMeasurement() measurement.Measurement {
	return &waitForGenericK8sObjectsMeasurement{}
}

type waitForGenericK8sObjectsMeasurement struct{}

// Execute waits until desired number of k8s objects reached given conditions.
// Conditions can denote either success or failure. The measurement assumes the
// k8s object has a status.conditions field, which contains a []metav1.Condition.
// More here: https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties
// Measurement will timeout if not enough objects have required conditions.
func (w *waitForGenericK8sObjectsMeasurement) Execute(config *measurement.Config) ([]measurement.Summary, error) {
	groupVersionResource, err := getGroupVersionResource(config.Params)
	if err != nil {
		return nil, err
	}
	namespaces, err := getNamespaces(config.ClusterFramework.GetAutomanagedNamespacePrefix(), config.Params)
	if err != nil {
		return nil, err
	}
	timeout, err := util.GetDurationOrDefault(config.Params, "timeout", defaultWaitForGenericK8sObjectsTimeout)
	if err != nil {
		return nil, err
	}
	refreshInterval, err := util.GetDurationOrDefault(config.Params, "refreshInterval", defaultWaitForGenericK8sObjectsInterval)
	if err != nil {
		return nil, err
	}
	successfulConditions, err := util.GetStringArray(config.Params, "successfulConditions")
	if err != nil {
		if !util.IsErrKeyNotFound(err) {
			return nil, err
		}
		successfulConditions = nil
	}
	optionalSuccessfulConditions, err := util.GetStringArray(config.Params, "optionalSuccessfulConditions")
	if err != nil {
		if !util.IsErrKeyNotFound(err) {
			return nil, err
		}
		optionalSuccessfulConditions = nil
	}
	failedConditions, err := util.GetStringArray(config.Params, "failedConditions")
	if err != nil {
		if !util.IsErrKeyNotFound(err) {
			return nil, err
		}
		failedConditions = nil
	}
	successfulConditionsExtended, err := parseExtendedConditionGroups(config.Params, "successfulConditionsExtended")
	if err != nil {
		return nil, err
	}
	failedConditionsExtended, err := parseExtendedConditionGroups(config.Params, "failedConditionsExtended")
	if err != nil {
		return nil, err
	}
	hasSuccessful := len(successfulConditions) > 0 || len(successfulConditionsExtended) > 0
	hasFailed := len(failedConditions) > 0 || len(failedConditionsExtended) > 0
	if !hasSuccessful {
		return nil, fmt.Errorf("at least one of successfulConditions or successfulConditionsExtended must be provided")
	}
	if !hasFailed {
		return nil, fmt.Errorf("at least one of failedConditions or failedConditionsExtended must be provided")
	}
	minDesiredObjectCount, err := util.GetInt(config.Params, "minDesiredObjectCount")
	if err != nil {
		return nil, err
	}
	maxFailedObjectCount, err := util.GetInt(config.Params, "maxFailedObjectCount")
	if err != nil {
		return nil, err
	}
	isFatal, err := util.GetBoolOrDefault(config.Params, "isFatal", false)
	if err != nil {
		return nil, err
	}
	matchAll, err := util.GetBoolOrDefault(config.Params, "matchAll", false)
	if err != nil {
		return nil, err
	}
	conditionsPath, err := util.GetStringOrDefault(config.Params, "conditionsPath", "")
	if err != nil {
		return nil, err
	}
	conditionTypeField, err := util.GetStringOrDefault(config.Params, "conditionTypeField", "")
	if err != nil {
		return nil, err
	}
	conditionStatusField, err := util.GetStringOrDefault(config.Params, "conditionStatusField", "")
	if err != nil {
		return nil, err
	}

	var fieldMapping measurementutil.ConditionFieldMapping
	if conditionsPath != "" || conditionTypeField != "" || conditionStatusField != "" {
		fm := measurementutil.DefaultConditionFieldMapping()
		if conditionsPath != "" {
			fm.StatusPath = conditionsPath
		}
		if conditionTypeField != "" {
			fm.TypeField = conditionTypeField
		}
		if conditionStatusField != "" {
			fm.StatusField = conditionStatusField
		}
		fieldMapping = fm
	}

	dynamicClient := config.ClusterFramework.GetDynamicClients().GetClient()
	ctx, cancel := context.WithTimeout(context.TODO(), timeout)
	defer cancel()

	options := &measurementutil.WaitForGenericK8sObjectsOptions{
		GroupVersionResource:         groupVersionResource,
		Namespaces:                   namespaces,
		SuccessfulConditions:         successfulConditions,
		OptionalSuccessfulConditions: optionalSuccessfulConditions,
		FailedConditions:             failedConditions,
		MinDesiredObjectCount:        minDesiredObjectCount,
		MaxFailedObjectCount:         maxFailedObjectCount,
		CallerName:                   fmt.Sprintf("%s(%s)", w.String(), config.Identifier),
		WaitInterval:                 refreshInterval,
		ConditionFieldMapping:        fieldMapping,
		MatchAll:                     matchAll,
		SuccessfulConditionsExtended: successfulConditionsExtended,
		FailedConditionsExtended:     failedConditionsExtended,
	}
	if err := measurementutil.WaitForGenericK8sObjects(ctx, dynamicClient, options); err != nil {
		if isFatal {
			return nil, errors.NewErrCritical(err)
		}
		return nil, err
	}
	return nil, nil
}

// Dispose cleans up after the measurement.
func (*waitForGenericK8sObjectsMeasurement) Dispose() {}

// String returns a string representation of the measurement.
func (*waitForGenericK8sObjectsMeasurement) String() string {
	return waitForGenericK8sObjectsMeasurementName
}

func getGroupVersionResource(params map[string]interface{}) (schema.GroupVersionResource, error) {
	group, err := util.GetString(params, "objectGroup")
	if err != nil {
		return schema.GroupVersionResource{}, err
	}
	version, err := util.GetString(params, "objectVersion")
	if err != nil {
		return schema.GroupVersionResource{}, err
	}
	resource, err := util.GetString(params, "objectResource")
	if err != nil {
		return schema.GroupVersionResource{}, err
	}

	return schema.GroupVersionResource{
		Group:    group,
		Version:  version,
		Resource: resource,
	}, nil
}

func parseExtendedConditionGroups(params map[string]interface{}, key string) ([]measurementutil.ExtendedConditionGroup, error) {
	rawGroups, err := util.GetMapArray(params, key)
	if err != nil {
		if util.IsErrKeyNotFound(err) {
			return nil, nil
		}
		return nil, err
	}

	groups := make([]measurementutil.ExtendedConditionGroup, 0, len(rawGroups))
	for _, raw := range rawGroups {
		conditionsPath, err := util.GetString(raw, "conditionsPath")
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		conditionTypeField, err := util.GetStringOrDefault(raw, "conditionTypeField", "")
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		conditionStatusField, err := util.GetStringOrDefault(raw, "conditionStatusField", "")
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}

		var conditions []string
		conds, err := util.GetStringArray(raw, "conditions")
		if err != nil {
			if !util.IsErrKeyNotFound(err) {
				return nil, fmt.Errorf("%s: %w", key, err)
			}
		} else {
			conditions = conds
		}

		conditionsCount, err := util.GetStringOrDefault(raw, "conditionsCount", "")
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}

		var conditionsCountExpected int
		if conditionsCount != "" {
			conditionsCountExpected, err = util.GetInt(raw, "conditionsCountExpected")
			if err != nil {
				return nil, fmt.Errorf("%s: conditionsCountExpected is required when conditionsCount is set: %w", key, err)
			}
		}

		conditionsKeyValueExpected, err := util.GetStringOrDefault(raw, "conditionsKeyValueExpected", "")
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}

		groups = append(groups, measurementutil.ExtendedConditionGroup{
			ConditionsPath:             conditionsPath,
			ConditionTypeField:         conditionTypeField,
			ConditionStatusField:       conditionStatusField,
			Conditions:                 conditions,
			ConditionsCount:            conditionsCount,
			ConditionsCountExpected:    conditionsCountExpected,
			ConditionsKeyValueExpected: conditionsKeyValueExpected,
		})
	}
	return groups, nil
}

func getNamespaces(namespacesPrefix string, params map[string]interface{}) (measurementutil.NamespacesRange, error) {
	namespaceRange, err := util.GetMap(params, "namespaceRange")
	if err != nil {
		if util.IsErrKeyNotFound(err) {
			// If not provided, assume waiting for cluster-scoped objects.
			return measurementutil.NamespacesRange{
				Prefix: "",
			}, nil
		}
		return measurementutil.NamespacesRange{}, err
	}
	minParam, err := util.GetInt(namespaceRange, "min")
	if err != nil {
		return measurementutil.NamespacesRange{}, err
	}
	maxParam, err := util.GetInt(namespaceRange, "max")
	if err != nil {
		return measurementutil.NamespacesRange{}, err
	}

	return measurementutil.NamespacesRange{
		Prefix: namespacesPrefix,
		Min:    minParam,
		Max:    maxParam,
	}, nil
}
