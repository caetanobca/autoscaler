/*
Copyright 2024 The Kubernetes Authors.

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

package reliability

import (
	"context"
	"fmt"
	"math"
	"os"
	"strconv"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	framework "k8s.io/kube-scheduler/framework"
	schedulerframework "k8s.io/kubernetes/pkg/scheduler/framework"
)

const (
	// Name is the name of the plugin used in the plugin registry and configurations.
	Name = "ReliabilityScheduler"

	// Annotations used by the reliability scheduler
	AnnotationMinAvailability = "reliability.scheduler/min-availability"

	// Epsilon for logarithmic transformation to avoid log(0)
	EPSILON = 1e-6

	// Environment variables for linear regression coefficients
	// Base coefficients (for big applications, >10 pods)
	EnvIntercept            = "RELIABILITY_SCHEDULER_INTERCEPT"
	EnvSpreadWeight         = "RELIABILITY_SCHEDULER_SPREAD_WEIGHT"
	EnvHourPerFailureWeight = "RELIABILITY_SCHEDULER_HOUR_PER_FAILURE_WEIGHT"
	EnvTotalNodesWeight     = "RELIABILITY_SCHEDULER_TOTAL_NODES_WEIGHT"

	// Adjustments for small applications (pods <= 10)
	EnvSpreadSmallApps    = "RELIABILITY_SCHEDULER_SPREAD_SMALL_APPS"
	EnvInterceptSmallApps = "RELIABILITY_SCHEDULER_INTERCEPT_SMALL_APPS"

	// Default coefficients (if not provided via env vars)
	DefaultIntercept            = 0.0
	DefaultSpreadWeight         = 1.0
	DefaultHourPerFailureWeight = 0.0
	DefaultTotalNodesWeight     = 0.0
	DefaultSpreadSmallApps      = 0.0
	DefaultInterceptSmallApps   = 0.0
)

// ReliabilityScheduler is a scheduler plugin that filters nodes based on reliability spread requirements.
type ReliabilityScheduler struct {
	handle          schedulerframework.Handle
	metricsProvider *MetricsProvider

	// Linear regression coefficients (base - for big apps)
	intercept            float64
	spreadWeight         float64
	hourPerFailureWeight float64
	totalNodesWeight     float64

	// Adjustments for small apps
	spreadSmallApps    float64
	interceptSmallApps float64
}

var _ schedulerframework.FilterPlugin = &ReliabilityScheduler{}

// Name returns name of the plugin.
func (r *ReliabilityScheduler) Name() string {
	return Name
}

// New initializes a new plugin and returns it.
func New(_ context.Context, obj runtime.Object, h schedulerframework.Handle) (schedulerframework.Plugin, error) {
	klog.V(4).InfoS("Creating new ReliabilityScheduler plugin")

	// Initialize metrics provider
	metricsProvider, err := NewMetricsProvider()
	if err != nil {
		klog.ErrorS(err, "Failed to create MetricsProvider, will use defaults")
		// Don't fail - create a simple provider with defaults
		metricsProvider = &MetricsProvider{
			cache:                 make(map[string]*CachedMetrics),
			cacheTTL:              DefaultCacheTTL,
			queryTimeout:          DefaultQueryTimeout,
			defaultHourPerFailure: DefaultHourPerFailureValue,
		}
	}

	// Load linear regression coefficients from environment
	rs := &ReliabilityScheduler{
		handle:              h,
		metricsProvider:     metricsProvider,
		intercept:           getEnvFloat(EnvIntercept, DefaultIntercept),
		spreadWeight:        getEnvFloat(EnvSpreadWeight, DefaultSpreadWeight),
		hourPerFailureWeight: getEnvFloat(EnvHourPerFailureWeight, DefaultHourPerFailureWeight),
		totalNodesWeight:    getEnvFloat(EnvTotalNodesWeight, DefaultTotalNodesWeight),
		spreadSmallApps:     getEnvFloat(EnvSpreadSmallApps, DefaultSpreadSmallApps),
		interceptSmallApps:  getEnvFloat(EnvInterceptSmallApps, DefaultInterceptSmallApps),
	}

	klog.V(4).InfoS("ReliabilityScheduler coefficients loaded",
		"intercept", rs.intercept,
		"spreadWeight", rs.spreadWeight,
		"hourPerFailureWeight", rs.hourPerFailureWeight,
		"totalNodesWeight", rs.totalNodesWeight,
		"spreadSmallApps", rs.spreadSmallApps,
		"interceptSmallApps", rs.interceptSmallApps)

	return rs, nil
}

// Filter checks if a pod can be scheduled on a node based on reliability spread requirements.
func (r *ReliabilityScheduler) Filter(ctx context.Context, state framework.CycleState, pod *apiv1.Pod, nodeInfo *schedulerframework.NodeInfo) *framework.Status {
	// Check if pod has reliability annotation
	minAvailStr, hasMinAvail := pod.Annotations[AnnotationMinAvailability]

	if !hasMinAvail {
		// Pod doesn't use reliability scheduler, allow it
		klog.V(6).InfoS("Pod does not have reliability annotations, allowing", "pod", pod.Name)
		return framework.NewStatus(framework.Success, "")
	}

	// Parse min-availability annotation
	minAvailability, err := strconv.ParseFloat(minAvailStr, 64)
	if err != nil {
		klog.V(4).InfoS("Failed to parse min-availability annotation", "pod", pod.Name, "error", err)
		return framework.NewStatus(framework.Success, "")
	}

	// Get hour-per-failure from Prometheus
	hourPerFailure := r.metricsProvider.GetHourPerFailure(ctx, pod)

	// Get app selector from pod labels
	appSelector := getAppSelector(pod)
	if appSelector == "" {
		klog.V(6).InfoS("Pod does not have app selector, allowing", "pod", pod.Name)
		return framework.NewStatus(framework.Success, "")
	}

	// Get all nodes and pods to calculate spread
	nodeInfos, err := r.handle.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		klog.ErrorS(err, "Failed to list nodes", "pod", pod.Name)
		return framework.NewStatus(framework.Error, fmt.Sprintf("failed to list nodes: %v", err))
	}

	totalNodes := len(nodeInfos)
	if totalNodes == 0 {
		return framework.NewStatus(framework.Unschedulable, "no nodes available")
	}

	// Count pods with same app selector and their distribution
	nodesWithAppPods := make(map[string]int)
	totalAppPods := 0

	for _, ni := range nodeInfos {
		podsOnNode := 0
		for _, podInfo := range ni.Pods {
			if podInfo.Pod.Namespace == pod.Namespace && getAppSelector(podInfo.Pod) == appSelector {
				podsOnNode++
				totalAppPods++
			}
		}
		if podsOnNode > 0 {
			nodesWithAppPods[ni.Node().Name] = podsOnNode
		}
	}

	// Include the current pod being scheduled in the count
	// This is important because the pod hasn't been assigned to a node yet
	totalAppPods++
	if totalAppPods == 0 {
		totalAppPods = 1
	}

	// Calculate target spread using logarithmic regression model
	targetSpread := r.calculateTargetSpread(minAvailability, hourPerFailure, totalNodes, totalAppPods)

	// Calculate current spread
	nodesWithPods := len(nodesWithAppPods)
	currentSpread := calculateCurrentSpread(nodesWithPods, totalAppPods)

	klog.V(5).InfoS("ReliabilityScheduler filtering",
		"pod", pod.Name,
		"node", nodeInfo.Node().Name,
		"appSelector", appSelector,
		"targetSpread", targetSpread,
		"currentSpread", currentSpread,
		"totalAppPods", totalAppPods,
		"nodesWithPods", nodesWithPods,
		"totalNodes", totalNodes)

	// Check if we should filter this node
	shouldFilter, reason := shouldFilterNode(
		targetSpread,
		currentSpread,
		totalAppPods,
		nodesWithAppPods,
		nodeInfo.Node().Name,
	)

	if shouldFilter {
		klog.V(4).InfoS("ReliabilityScheduler filtering node",
			"pod", pod.Name,
			"node", nodeInfo.Node().Name,
			"reason", reason)
		return framework.NewStatus(framework.Unschedulable, reason)
	}

	klog.V(6).InfoS("ReliabilityScheduler allowing node",
		"pod", pod.Name,
		"node", nodeInfo.Node().Name)
	return framework.NewStatus(framework.Success, "")
}

// getAppSelector extracts the app selector from pod labels
func getAppSelector(pod *apiv1.Pod) string {
	if app, ok := pod.Labels["app"]; ok {
		return app
	}
	if app, ok := pod.Labels["app.kubernetes.io/name"]; ok {
		return app
	}
	return ""
}

// getEnvFloat loads a float64 value from an environment variable with a default fallback
func getEnvFloat(key string, defaultValue float64) float64 {
	val := os.Getenv(key)
	if val == "" {
		return defaultValue
	}

	parsed, err := strconv.ParseFloat(val, 64)
	if err != nil {
		klog.ErrorS(err, "Failed to parse env var, using default", "key", key, "value", val, "default", defaultValue)
		return defaultValue
	}

	return parsed
}

// getIntercept returns the intercept adjusted for application size
func (r *ReliabilityScheduler) getIntercept(totalAppPods int) float64 {
	if totalAppPods <= 10 {
		// Small apps: base + small adjustment
		return r.intercept + r.interceptSmallApps
	}
	// Big apps: base only
	return r.intercept
}

// getSpreadWeight returns the spread weight adjusted for application size
func (r *ReliabilityScheduler) getSpreadWeight(totalAppPods int) float64 {
	if totalAppPods <= 10 {
		// Small apps: base + small adjustment
		return r.spreadWeight + r.spreadSmallApps
	}
	// Big apps: base only
	return r.spreadWeight
}

// calculateTargetSpread calculates the target spread using logarithmic regression model
// This matches the scheduler's model exactly:
// 1. Transform minAvailability using log((x+ε)/(1-x+ε))
// 2. Adjust coefficients based on app size (small/big)
// 3. Calculate: (minAvailApp - hpf*weight - nodes*weight - intercept) / spreadWeight
// 4. Clip result to [0, 1]
func (r *ReliabilityScheduler) calculateTargetSpread(minAvailability, hourPerFailure float64, totalNodes, totalAppPods int) float64 {
	// 1. Logarithmic transformation of minAvailability
	minAvailabilityApp := math.Log((minAvailability + EPSILON) / (1.0 - minAvailability + EPSILON))

	// 2. Get coefficients adjusted for app size
	interceptApp := r.getIntercept(totalAppPods)
	spreadWeightApp := r.getSpreadWeight(totalAppPods)

	// 3. Calculate target spread
	targetSpread := (minAvailabilityApp -
		hourPerFailure*r.hourPerFailureWeight -
		float64(totalNodes)*r.totalNodesWeight -
		interceptApp) / spreadWeightApp

	// 4. Clip to [0, 1] range
	if targetSpread < 0.0 {
		targetSpread = 0.0
	} else if targetSpread > 1.0 {
		targetSpread = 1.0
	}

	klog.V(5).InfoS("Calculated target spread using logarithmic regression",
		"minAvail", minAvailability,
		"minAvailApp", minAvailabilityApp,
		"hpf", hourPerFailure,
		"totalNodes", totalNodes,
		"totalAppPods", totalAppPods,
		"interceptApp", interceptApp,
		"spreadWeightApp", spreadWeightApp,
		"targetSpread", targetSpread)

	return targetSpread
}

// calculateCurrentSpread calculates the current spread of pods
// CurrentSpread = (nodes with >= 1 pod) / (total pods of app)
func calculateCurrentSpread(nodesWithPods, totalAppPods int) float64 {
	if totalAppPods == 0 {
		return 0.0
	}
	return float64(nodesWithPods) / float64(totalAppPods)
}

// shouldFilterNode determines if a node should be filtered based on spread requirements
func shouldFilterNode(targetSpread, currentSpread float64, totalAppPods int, nodesWithAppPods map[string]int, nodeName string) (bool, string) {
	// Get pod count on this node
	podCountOnNode := 0
	hasAppPods := false
	if count, exists := nodesWithAppPods[nodeName]; exists {
		podCountOnNode = count
		hasAppPods = count > 0
	}

	// If no pods exist yet, allow scheduling on any node
	if totalAppPods == 0 {
		klog.V(6).InfoS("Filter: no pods exist yet, allowing any node",
			"node", nodeName,
			"decision", "ALLOW")
		return false, ""
	}

	// If current spread >= target spread, allow scheduling on any node
	if currentSpread >= targetSpread {
		klog.V(5).InfoS("Filter: spread target met, allowing any node",
			"node", nodeName,
			"currentSpread", currentSpread,
			"targetSpread", targetSpread,
			"podsOnNode", podCountOnNode,
			"decision", "ALLOW")
		return false, ""
	}

	// Current spread < target spread
	// Only allow scheduling on nodes that DON'T have pods from this application
	if hasAppPods {
		reason := fmt.Sprintf("target spread not met, node already has pods from this application (current: %.4f, target: %.4f)",
			currentSpread,
			targetSpread)

		klog.V(4).InfoS("Filter: spread target not met, rejecting node with existing pods",
			"node", nodeName,
			"currentSpread", currentSpread,
			"targetSpread", targetSpread,
			"podsOnNode", podCountOnNode,
			"decision", "REJECT")

		return true, reason
	}

	// Node doesn't have pods from this application, allow scheduling
	klog.V(5).InfoS("Filter: spread target not met, allowing node without existing pods",
		"node", nodeName,
		"currentSpread", currentSpread,
		"targetSpread", targetSpread,
		"podsOnNode", podCountOnNode,
		"decision", "ALLOW")

	return false, ""
}
