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
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// ======================================================================================
// TestServerHealthReadyMetricsAndShutdown
// ======================================================================================
// TestServerHealthReadyMetricsAndShutdown verifies /healthz, /readyz state transitions,
// Prometheus /metrics exposition, synchronous bind failure, and bounded Shutdown.
func TestServerHealthReadyMetricsAndShutdown(t *testing.T) {
	metrics := NewMetrics("6.0.0-test")
	readiness := NewReadiness(metrics)
	logger := NewLogger(io.Discard, 0, "json")

	srv, err := NewServer(ServerConfig{
		ListenAddr:        "127.0.0.1:0",
		HealthPath:        "/healthz",
		ReadyPath:         "/readyz",
		MetricsPath:       "/metrics",
		ReadHeaderTimeout: 2 * time.Second,
	}, logger, metrics, readiness)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	baseURL := "http://" + srv.Addr().String()
	client := &http.Client{Timeout: 2 * time.Second}

	// /healthz returns 200 OK while alive.
	resp, err := client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", resp.StatusCode)
	}

	// /readyz starts 503 Service Unavailable, then transitions to 200 OK.
	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (initial): %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("initial /readyz status = %d, want 503", resp.StatusCode)
	}

	readiness.SetReady(true, "ready")
	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (ready): %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ready /readyz status = %d, want 200", resp.StatusCode)
	}

	// /metrics exposes Prometheus metrics from the isolated registry.
	resp, err = client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("ReadAll(/metrics): %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", resp.StatusCode)
	}
	text := string(body)
	for _, metric := range []string{
		`cadence_build_info{`,
		`cadence_app_ready 1`,
		`cadence_http_requests_total{`,
	} {
		if !strings.Contains(text, metric) {
			t.Fatalf("/metrics missing %q:\n%s", metric, text)
		}
	}

	// Synchronous bind failure when attempting to bind the same occupied port.
	dupSrv, err := NewServer(ServerConfig{ListenAddr: srv.Addr().String()}, logger, nil, nil)
	if err != nil {
		t.Fatalf("NewServer(dup): %v", err)
	}
	if err := dupSrv.Start(context.Background()); err == nil {
		t.Fatalf("expected bind error on occupied address %s", srv.Addr())
	}

	// Shutdown sets readiness false and closes listener cleanly.
	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if ready, _ := readiness.Snapshot(); ready {
		t.Fatalf("expected readiness == false after Shutdown")
	}
	if _, err := client.Get(baseURL + "/healthz"); err == nil {
		t.Fatalf("expected /healthz connection error after Shutdown")
	}
}
