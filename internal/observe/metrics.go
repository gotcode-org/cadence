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
	"net/http"
	"runtime"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics owns an isolated Prometheus registry and core Cadence application metrics.
//
// Concurrency:
//
// All exported methods are safe for concurrent use across HTTP handlers and
// lifecycle goroutines.
type Metrics struct {
	registry     *prometheus.Registry
	buildInfo    *prometheus.GaugeVec
	appReady     prometheus.Gauge
	httpRequests *prometheus.CounterVec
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
	appReady := prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "cadence_app_ready",
			Help: "Indicates whether the Cadence process is currently ready (1) or not ready (0).",
		},
	)
	httpRequests := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "cadence_http_requests_total",
			Help: "Total number of HTTP observability requests served.",
		},
		[]string{"path", "status"},
	)

	reg.MustRegister(buildInfo, appReady, httpRequests)
	buildInfo.WithLabelValues(version, runtime.Version()).Set(1)
	appReady.Set(0)

	return &Metrics{
		registry:     reg,
		buildInfo:    buildInfo,
		appReady:     appReady,
		httpRequests: httpRequests,
	}
}

// ======================================================================================
// Metrics.SetReady
// ======================================================================================
// SetReady updates the cadence_app_ready gauge to 1 when ready or 0 otherwise.
func (m *Metrics) SetReady(ready bool) {
	if m == nil {
		return
	}
	if ready {
		m.appReady.Set(1)
		return
	}
	m.appReady.Set(0)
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
