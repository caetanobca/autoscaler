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
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/api"
	prometheus "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
)

const (
	// Environment variables
	EnvPrometheusURL         = "PROMETHEUS_URL"
	EnvDefaultHourPerFailure = "DEFAULT_HOUR_PER_FAILURE"
	EnvMetricsCacheTTL       = "METRICS_CACHE_TTL"
	EnvMetricsQueryTimeout   = "METRICS_QUERY_TIMEOUT"

	// Default values
	DefaultPrometheusURL       = "http://prometheus-k8s.monitoring.svc:9090"
	DefaultHourPerFailureValue = 1.1 // Default: 1 failure per year
	DefaultCacheTTL            = 5 * time.Minute
	DefaultQueryTimeout        = 100 * time.Millisecond
)

// CachedMetrics stores cached metrics for an application
type CachedMetrics struct {
	HourPerFailure float64
	LastUpdated    time.Time
}

// MetricsProvider is responsible for obtaining metrics from Prometheus with caching
type MetricsProvider struct {
	prometheusClient      prometheus.API
	cache                 map[string]*CachedMetrics
	cacheMutex            sync.RWMutex
	cacheTTL              time.Duration
	queryTimeout          time.Duration
	defaultHourPerFailure float64
}

// NewMetricsProvider creates a new metrics provider
func NewMetricsProvider() (*MetricsProvider, error) {
	// Read Prometheus URL
	prometheusURL := os.Getenv(EnvPrometheusURL)
	if prometheusURL == "" {
		prometheusURL = DefaultPrometheusURL
		klog.V(4).InfoS("Using default Prometheus URL", "url", prometheusURL)
	}

	// Read default hour-per-failure
	defaultHPF := DefaultHourPerFailureValue
	if hpfStr := os.Getenv(EnvDefaultHourPerFailure); hpfStr != "" {
		if parsed, err := strconv.ParseFloat(hpfStr, 64); err == nil {
			defaultHPF = parsed
		} else {
			klog.ErrorS(err, "Failed to parse DEFAULT_HOUR_PER_FAILURE, using default",
				"value", hpfStr,
				"default", defaultHPF)
		}
	}

	// Read Cache TTL
	cacheTTL := DefaultCacheTTL
	if ttlStr := os.Getenv(EnvMetricsCacheTTL); ttlStr != "" {
		if parsed, err := time.ParseDuration(ttlStr); err == nil {
			cacheTTL = parsed
		} else {
			klog.ErrorS(err, "Failed to parse METRICS_CACHE_TTL, using default",
				"value", ttlStr,
				"default", cacheTTL)
		}
	}

	// Read Query Timeout
	queryTimeout := DefaultQueryTimeout
	if timeoutStr := os.Getenv(EnvMetricsQueryTimeout); timeoutStr != "" {
		if parsed, err := time.ParseDuration(timeoutStr); err == nil {
			queryTimeout = parsed
		} else {
			klog.ErrorS(err, "Failed to parse METRICS_QUERY_TIMEOUT, using default",
				"value", timeoutStr,
				"default", queryTimeout)
		}
	}

	// Create Prometheus client
	client, err := api.NewClient(api.Config{
		Address: prometheusURL,
		RoundTripper: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 10,
			IdleConnTimeout:     90 * time.Second,
		},
	})
	if err != nil {
		klog.ErrorS(err, "Failed to create Prometheus client, will use defaults", "url", prometheusURL)
		// Don't fail - just use defaults
		return &MetricsProvider{
			cache:                 make(map[string]*CachedMetrics),
			cacheTTL:              cacheTTL,
			queryTimeout:          queryTimeout,
			defaultHourPerFailure: defaultHPF,
		}, nil
	}

	mp := &MetricsProvider{
		prometheusClient:      prometheus.NewAPI(client),
		cache:                 make(map[string]*CachedMetrics),
		cacheTTL:              cacheTTL,
		queryTimeout:          queryTimeout,
		defaultHourPerFailure: defaultHPF,
	}

	klog.V(4).InfoS("MetricsProvider initialized",
		"prometheusURL", prometheusURL,
		"cacheTTL", cacheTTL,
		"queryTimeout", queryTimeout,
		"defaultHourPerFailure", defaultHPF)

	return mp, nil
}

// GetHourPerFailure returns the hour-per-failure for an application
func (mp *MetricsProvider) GetHourPerFailure(ctx context.Context, pod *apiv1.Pod) float64 {
	appName := pod.Labels["app"]
	if appName == "" {
		klog.V(6).InfoS("Pod has no app label, using default",
			"pod", pod.Name,
			"default", mp.defaultHourPerFailure)
		return mp.defaultHourPerFailure
	}

	// Try valid cache first
	if cachedValue, valid := mp.getCached(appName); valid {
		klog.V(6).InfoS("Cache hit (valid)",
			"app", appName,
			"hourPerFailure", cachedValue)
		return cachedValue
	}

	// Cache miss - try Prometheus if client is available
	if mp.prometheusClient != nil {
		klog.V(6).InfoS("Cache miss, querying Prometheus", "app", appName)

		if value, err := mp.queryPrometheus(ctx, appName); err == nil {
			// Success! Update cache and return
			mp.updateCache(appName, value)
			klog.V(5).InfoS("Prometheus query succeeded",
				"app", appName,
				"hourPerFailure", value)
			return value
		} else {
			klog.V(5).InfoS("Prometheus query failed, using fallback",
				"app", appName,
				"error", err)
		}
	}

	// Prometheus failed or unavailable - try stale cache
	if staleValue, exists := mp.getStaleCache(appName); exists {
		klog.V(5).InfoS("Using stale cache value (Prometheus unavailable)",
			"app", appName,
			"hourPerFailure", staleValue)
		return staleValue
	}

	// Last resort: default value
	klog.V(5).InfoS("No cache available, using default",
		"app", appName,
		"default", mp.defaultHourPerFailure)
	return mp.defaultHourPerFailure
}

// getCached checks if there's a valid (not expired) value in cache
func (mp *MetricsProvider) getCached(appName string) (float64, bool) {
	mp.cacheMutex.RLock()
	defer mp.cacheMutex.RUnlock()

	cached, exists := mp.cache[appName]
	if !exists {
		return 0, false
	}

	// Check if expired
	if time.Since(cached.LastUpdated) > mp.cacheTTL {
		return 0, false
	}

	return cached.HourPerFailure, true
}

// getStaleCache returns cached value even if expired (fallback when Prometheus fails)
func (mp *MetricsProvider) getStaleCache(appName string) (float64, bool) {
	mp.cacheMutex.RLock()
	defer mp.cacheMutex.RUnlock()

	cached, exists := mp.cache[appName]
	if !exists {
		return 0, false
	}

	return cached.HourPerFailure, true
}

// updateCache updates cache with new value
func (mp *MetricsProvider) updateCache(appName string, hourPerFailure float64) {
	mp.cacheMutex.Lock()
	defer mp.cacheMutex.Unlock()

	mp.cache[appName] = &CachedMetrics{
		HourPerFailure: hourPerFailure,
		LastUpdated:    time.Now(),
	}
}

// queryPrometheus queries Prometheus for hour-per-failure
func (mp *MetricsProvider) queryPrometheus(ctx context.Context, appName string) (float64, error) {
	// Create context with timeout
	queryCtx, cancel := context.WithTimeout(ctx, mp.queryTimeout)
	defer cancel()

	// Query using recording rule
	// Expects Prometheus to have the recording rule:
	// app:reliability:hour_per_failure:1h
	query := fmt.Sprintf(`app:reliability:hour_per_failure:1h{app="%s"}`, appName)

	result, warnings, err := mp.prometheusClient.Query(queryCtx, query, time.Now())
	if err != nil {
		return 0, fmt.Errorf("prometheus query failed: %w", err)
	}

	if len(warnings) > 0 {
		klog.V(5).InfoS("Prometheus query warnings", "warnings", warnings)
	}

	// Parse result
	return parsePrometheusResult(result, appName)
}

// parsePrometheusResult extracts float64 value from Prometheus result
func parsePrometheusResult(result model.Value, appName string) (float64, error) {
	vector, ok := result.(model.Vector)
	if !ok {
		return 0, fmt.Errorf("unexpected result type: %T", result)
	}

	if len(vector) == 0 {
		// No results found - may be new app without history
		klog.V(5).InfoS("No metrics found in Prometheus (app may be new)",
			"app", appName)
		return 0.0, nil
	}

	// Get first result (should be only 1 per app)
	value := float64(vector[0].Value)

	// Validate value
	if value < 0 {
		klog.V(4).InfoS("Invalid negative value from Prometheus, using 0",
			"app", appName,
			"value", value)
		return 0.0, nil
	}

	return value, nil
}
