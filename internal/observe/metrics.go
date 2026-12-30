// ======================================================================
//   MM'"""""`MM            dP   MM'""""'YMM                dP
//   M' .mmm. `M            88   M' .mmm. `M                88
//   M  MMMMMMMM .d8888b. d8888P M  MMMMMooM .d8888b. .d888b88 .d8888b.
//   M  MMM   `M 88'  `88   88   M  MMMMMMMM 88'  `88 88'  `88 88ooood8
//   M. `MMM' .M 88.  .88   88   M. `MMM' .M 88.  .88 88.  .88 88.  ...
//   MM.     .MM `88888P'   dP   MM.     .dM `88888P' `88888P8 `88888P'
//   MMMMMMMMMMM                 MMMMMMMMMMM
// ======================================================================
// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 Justin Ovens
// Copyright (C) 2026 The GotCode Collective
// Copyright (C) 2026 GOTUNIX Networks
//
// See the LICENSE file in the project root for the full license details
// ======================================================================

package observe

import (
	"context"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	defaultStorageProbeTimeout  = time.Second
	defaultStorageProbeCacheTTL = time.Second
)

// StorageProbeFunc evaluates live storage health and schema version within ctx.
type StorageProbeFunc func(ctx context.Context) (healthy bool, schemaVersion int)

// Metrics owns an isolated Prometheus registry and core Cadence application metrics.
//
// Concurrency:
//
// All exported methods are safe for concurrent use across HTTP handlers and
// lifecycle goroutines.
type Metrics struct {
	registry         *prometheus.Registry
	buildInfo        *prometheus.GaugeVec
	httpRequests     *prometheus.CounterVec
	gatewayEvents    *prometheus.CounterVec
	voiceOperations  *prometheus.CounterVec
	voiceDisconnects *prometheus.CounterVec

	mu               sync.RWMutex
	appReadyVal      bool
	appReadyCheck    func() bool
	gatewayReadyFn   func() bool
	gatewayLatencyFn func() time.Duration
	voiceActiveCheck func() int
	storageEnabled   bool
	storageProbeFn   StorageProbeFunc
	storageProbeGen  uint64

	storageProbeTimeout  time.Duration
	storageProbeCacheTTL time.Duration
	storageProbeMu       sync.Mutex
	storageCachedGen     uint64
	storageCachedAt      time.Time
	storageCachedHealthy bool
	storageCachedSchema  int
}

// ======================================================================================
// NewMetrics
// ======================================================================================
// NewMetrics creates an isolated Prometheus registry with Go, process, and Cadence
// application metrics registered.
//
// Inputs:
//
//   - version: Application version label for cadence_build_info (defaults to "dev").
//
// Outputs:
//
//   - *Metrics: Initialized metrics collector ready for HTTP exposition.
func NewMetrics(version string) *Metrics {
	if version == "" {
		version = "dev"
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	buildInfo := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "cadence_build_info",
			Help: "Build metadata for the running Cadence process.",
		},
		[]string{"version", "go_version"},
	)
	httpRequests := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cadence_http_requests_total",
			Help: "Total number of HTTP observability requests served.",
		},
		[]string{"path", "status"},
	)
	gatewayEvents := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cadence_discord_gateway_events_total",
			Help: "Total number of Discord gateway lifecycle events observed.",
		},
		[]string{"event"},
	)
	voiceOperations := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cadence_voice_operations_total",
			Help: "Total number of Discord voice lifecycle operations by operation and result.",
		},
		[]string{"op", "result"},
	)
	voiceDisconnects := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cadence_voice_disconnects_total",
			Help: "Total number of Discord voice disconnects by reason.",
		},
		[]string{"reason"},
	)

	m := &Metrics{
		registry:             reg,
		buildInfo:            buildInfo,
		httpRequests:         httpRequests,
		gatewayEvents:        gatewayEvents,
		voiceOperations:      voiceOperations,
		voiceDisconnects:     voiceDisconnects,
		storageProbeTimeout:  defaultStorageProbeTimeout,
		storageProbeCacheTTL: defaultStorageProbeCacheTTL,
	}

	appReady := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "cadence_app_ready",
			Help: "Indicates whether the Cadence process is currently ready (1) or not ready (0).",
		},
		func() float64 {
			if m.isAppReady() {
				return 1
			}
			return 0
		},
	)
	gatewayReady := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "cadence_discord_gateway_ready",
			Help: "Indicates whether the Discord gateway connection is currently ready (1) or not ready (0).",
		},
		func() float64 {
			if m.isGatewayReady() {
				return 1
			}
			return 0
		},
	)
	gatewayLatency := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "cadence_discord_gateway_latency_seconds",
			Help: "Current Discord gateway heartbeat latency in seconds.",
		},
		m.gatewayLatencySeconds,
	)
	voiceSessionsActive := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "cadence_voice_sessions_active",
			Help: "Current number of active Discord voice guild sessions.",
		},
		func() float64 {
			return float64(m.activeVoiceSessions())
		},
	)
	storageEnabled := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "cadence_storage_enabled",
			Help: "Indicates whether persistent storage is enabled (1) or disabled (0).",
		},
		func() float64 {
			enabled, _, _ := m.probeStorage()
			if enabled {
				return 1
			}
			return 0
		},
	)
	storageHealthy := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "cadence_storage_healthy",
			Help: "Indicates whether enabled persistent storage is healthy (1) or unhealthy/disabled (0).",
		},
		func() float64 {
			enabled, healthy, _ := m.probeStorage()
			if enabled && healthy {
				return 1
			}
			return 0
		},
	)
	storageSchemaVersion := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "cadence_storage_schema_version",
			Help: "Current applied SQLite schema migration version (0 when disabled or unavailable).",
		},
		func() float64 {
			enabled, _, ver := m.probeStorage()
			if !enabled || ver <= 0 {
				return 0
			}
			return float64(ver)
		},
	)

	reg.MustRegister(
		buildInfo,
		appReady,
		httpRequests,
		gatewayReady,
		gatewayEvents,
		gatewayLatency,
		voiceSessionsActive,
		voiceOperations,
		voiceDisconnects,
		storageEnabled,
		storageHealthy,
		storageSchemaVersion,
	)
	buildInfo.WithLabelValues(version, runtime.Version()).Set(1)

	return m
}

func (m *Metrics) isAppReady() bool {
	m.mu.RLock()
	val := m.appReadyVal
	fn := m.appReadyCheck
	m.mu.RUnlock()
	if fn != nil {
		return fn()
	}
	return val
}

func (m *Metrics) isGatewayReady() bool {
	m.mu.RLock()
	fn := m.gatewayReadyFn
	m.mu.RUnlock()
	if fn != nil {
		return fn()
	}
	return false
}

func (m *Metrics) gatewayLatencySeconds() float64 {
	m.mu.RLock()
	fn := m.gatewayLatencyFn
	m.mu.RUnlock()
	if fn == nil {
		return 0
	}
	d := fn()
	if d < 0 {
		return 0
	}
	return d.Seconds()
}

// ======================================================================================
// Metrics.SetReady
// ======================================================================================
// SetReady updates the fallback cadence_app_ready state to ready.
func (m *Metrics) SetReady(ready bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.appReadyVal = ready
	m.mu.Unlock()
}

// ======================================================================================
// Metrics.SetReadyCheck
// ======================================================================================
// SetReadyCheck configures a scrape-time readiness callback for cadence_app_ready.
func (m *Metrics) SetReadyCheck(fn func() bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.appReadyCheck = fn
	m.mu.Unlock()
}

// ======================================================================================
// Metrics.SetGatewayStatusChecks
// ======================================================================================
// SetGatewayStatusChecks registers scrape-time callbacks for gateway readiness and latency.
func (m *Metrics) SetGatewayStatusChecks(readyFn func() bool, latencyFn func() time.Duration) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.gatewayReadyFn = readyFn
	m.gatewayLatencyFn = latencyFn
	m.mu.Unlock()
}

func (m *Metrics) activeVoiceSessions() int {
	m.mu.RLock()
	fn := m.voiceActiveCheck
	m.mu.RUnlock()
	if fn == nil {
		return 0
	}
	n := fn()
	if n < 0 {
		return 0
	}
	return n
}

// ======================================================================================
// Metrics.SetVoiceSessionsCheck
// ======================================================================================
// SetVoiceSessionsCheck registers a scrape-time callback for cadence_voice_sessions_active.
func (m *Metrics) SetVoiceSessionsCheck(fn func() int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.voiceActiveCheck = fn
	m.mu.Unlock()
}

// ======================================================================================
// Metrics.SetStorageCheck
// ======================================================================================
// SetStorageCheck configures storage enabled state and the scrape-time storage probe.
// Metrics.mu is never held while executing fn.
func (m *Metrics) SetStorageCheck(enabled bool, fn StorageProbeFunc) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.storageEnabled = enabled
	m.storageProbeFn = fn
	m.storageProbeGen++
	m.mu.Unlock()
}

func (m *Metrics) probeStorage() (enabled, healthy bool, schemaVersion int) {
	m.mu.RLock()
	enabled = m.storageEnabled
	fn := m.storageProbeFn
	gen := m.storageProbeGen
	timeout := m.storageProbeTimeout
	ttl := m.storageProbeCacheTTL
	m.mu.RUnlock()

	if !enabled || fn == nil {
		return enabled, false, 0
	}
	if timeout <= 0 {
		timeout = defaultStorageProbeTimeout
	}

	m.storageProbeMu.Lock()
	defer m.storageProbeMu.Unlock()

	if m.storageCachedGen == gen && !m.storageCachedAt.IsZero() && ttl > 0 && time.Since(m.storageCachedAt) < ttl {
		return true, m.storageCachedHealthy, m.storageCachedSchema
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	healthy, schemaVersion = fn(ctx)
	if schemaVersion < 0 {
		schemaVersion = 0
	}
	m.storageCachedGen = gen
	m.storageCachedAt = time.Now()
	m.storageCachedHealthy = healthy
	m.storageCachedSchema = schemaVersion
	return true, healthy, schemaVersion
}

// ======================================================================================
// Metrics.RecordVoiceOperation
// ======================================================================================
// RecordVoiceOperation increments cadence_voice_operations_total for bounded op and result labels.
func (m *Metrics) RecordVoiceOperation(op, result string) {
	if m == nil {
		return
	}
	m.voiceOperations.WithLabelValues(op, result).Inc()
}

// ======================================================================================
// Metrics.RecordVoiceDisconnect
// ======================================================================================
// RecordVoiceDisconnect increments cadence_voice_disconnects_total for a bounded reason label.
func (m *Metrics) RecordVoiceDisconnect(reason string) {
	if m == nil {
		return
	}
	m.voiceDisconnects.WithLabelValues(reason).Inc()
}

// ======================================================================================
// Metrics.RecordGatewayEvent
// ======================================================================================
// RecordGatewayEvent increments cadence_discord_gateway_events_total for a bounded event label.
func (m *Metrics) RecordGatewayEvent(event string) {
	if m == nil {
		return
	}
	m.gatewayEvents.WithLabelValues(event).Inc()
}

// ======================================================================================
// Metrics.RecordHTTPRequest
// ======================================================================================
// RecordHTTPRequest increments cadence_http_requests_total for path and status.
func (m *Metrics) RecordHTTPRequest(path, status string) {
	if m == nil {
		return
	}
	m.httpRequests.WithLabelValues(path, status).Inc()
}

// ======================================================================================
// Metrics.Handler
// ======================================================================================
// Handler returns an http.Handler serving Prometheus exposition format for this registry.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
