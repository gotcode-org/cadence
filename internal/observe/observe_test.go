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
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	baseURL := "http://" + srv.Addr().String()
	tr := &http.Transport{DisableKeepAlives: true}
	t.Cleanup(tr.CloseIdleConnections)
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: tr,
	}

	// /healthz returns 200 OK while alive.
	resp, err := client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", resp.StatusCode)
	}

	// /readyz starts 503 Service Unavailable, then transitions to 200 OK.
	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (initial): %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("initial /readyz status = %d, want 503", resp.StatusCode)
	}

	readiness.SetReady(true, "ready")
	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (ready): %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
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

// ======================================================================================
// TestDynamicReadinessAndGatewayMetrics
// ======================================================================================
// TestDynamicReadinessAndGatewayMetrics verifies that /healthz stays 200 when
// dynamic readiness is false, /readyz and cadence_app_ready track dynamic transitions,
// and gateway metrics reflect live status, events, and latency at scrape time.
func TestDynamicReadinessAndGatewayMetrics(t *testing.T) {
	metrics := NewMetrics("6.0.1b-test")
	readiness := NewReadiness(metrics)
	logger := NewLogger(io.Discard, 0, "json")

	gwReady := false
	gwReason := "connecting to discord"
	gwLatency := 42 * time.Millisecond

	readiness.SetCheck(func() (bool, string) {
		return gwReady, gwReason
	})
	metrics.SetGatewayStatusChecks(
		func() bool { return gwReady },
		func() time.Duration { return gwLatency },
	)
	metrics.RecordGatewayEvent("ready")
	metrics.RecordGatewayEvent("resumed")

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
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	baseURL := "http://" + srv.Addr().String()
	tr := &http.Transport{DisableKeepAlives: true}
	t.Cleanup(tr.CloseIdleConnections)
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: tr,
	}

	readiness.SetReady(true, "ready")

	// Even when base ready is true, dynamic check false keeps /readyz 503 while /healthz is 200.
	resp, err := client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", resp.StatusCode)
	}

	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (down): %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "connecting to discord") {
		t.Fatalf("/readyz = (%d, %q), want 503 connecting to discord", resp.StatusCode, string(body))
	}

	// Transition dynamic check to ready without hitting /readyz first; /metrics must reflect it at scrape time.
	gwReady = true
	gwReason = "ready"
	resp, err = client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	mText := string(mBody)
	for _, want := range []string{
		`cadence_app_ready 1`,
		`cadence_discord_gateway_ready 1`,
		`cadence_discord_gateway_latency_seconds 0.042`,
		`cadence_discord_gateway_events_total{event="ready"} 1`,
		`cadence_discord_gateway_events_total{event="resumed"} 1`,
	} {
		if !strings.Contains(mText, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, mText)
		}
	}

	// Simulate transient disconnect; /metrics and /readyz both flip back to 0 / 503.
	gwReady = false
	gwReason = "gateway reconnecting"
	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (reconnecting): %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "gateway reconnecting") {
		t.Fatalf("/readyz = (%d, %q), want 503 gateway reconnecting", resp.StatusCode, string(body))
	}

	// Voice metrics expose active session gauge, operations, and disconnect reasons.
	metrics.SetVoiceSessionsCheck(func() int { return 2 })
	metrics.RecordVoiceOperation("join", "ok")
	metrics.RecordVoiceOperation("move", "error")
	metrics.RecordVoiceDisconnect("external")

	resp, err = client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics (voice): %v", err)
	}
	vBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	vText := string(vBody)
	for _, want := range []string{
		`cadence_voice_sessions_active 2`,
		`cadence_voice_operations_total{op="join",result="ok"} 1`,
		`cadence_voice_operations_total{op="move",result="error"} 1`,
		`cadence_voice_disconnects_total{reason="external"} 1`,
	} {
		if !strings.Contains(vText, want) {
			t.Fatalf("/metrics missing voice metric %q:\n%s", want, vText)
		}
	}
}

func scrapeMetrics(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func TestStorageMetricsStatesAndCallbackReplacement(t *testing.T) {
	m := NewMetrics("6.0.0-test")
	m.storageProbeCacheTTL = time.Minute

	// Disabled storage: enabled=0, healthy=0, schema_version=0.
	out := scrapeMetrics(t, m)
	for _, want := range []string{
		`cadence_storage_enabled 0`,
		`cadence_storage_healthy 0`,
		`cadence_storage_schema_version 0`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("disabled metrics missing %q:\n%s", want, out)
		}
	}

	// Enabled & healthy storage.
	m.SetStorageCheck(true, func(context.Context) (bool, int) {
		return true, 3
	})
	out = scrapeMetrics(t, m)
	for _, want := range []string{
		`cadence_storage_enabled 1`,
		`cadence_storage_healthy 1`,
		`cadence_storage_schema_version 3`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("healthy metrics missing %q:\n%s", want, out)
		}
	}

	// Callback replacement immediately invalidates cached probe.
	m.SetStorageCheck(true, func(context.Context) (bool, int) {
		return false, 0
	})
	out = scrapeMetrics(t, m)
	for _, want := range []string{
		`cadence_storage_enabled 1`,
		`cadence_storage_healthy 0`,
		`cadence_storage_schema_version 0`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("unhealthy metrics missing %q:\n%s", want, out)
		}
	}
}

func TestStorageMetricsConcurrencyCoalescingAndTimeout(t *testing.T) {
	m := NewMetrics("6.0.0-test")
	m.storageProbeTimeout = 50 * time.Millisecond
	m.storageProbeCacheTTL = time.Second

	// 1. Concurrent scrape storm coalesces onto 1 probe invocation.
	var calls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	m.SetStorageCheck(true, func(context.Context) (bool, int) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return true, 1
	})

	const scrapes = 16
	var wg sync.WaitGroup
	for range scrapes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out := scrapeMetrics(t, m)
			if !strings.Contains(out, `cadence_storage_healthy 1`) {
				t.Errorf("unexpected scrape output:\n%s", out)
			}
		}()
	}

	<-started
	// Metrics.mu must NOT be held during the blocked DB probe.
	doneNonBlocking := make(chan struct{})
	go func() {
		m.SetReady(true)
		m.RecordHTTPRequest("/healthz", "200")
		close(doneNonBlocking)
	}()
	select {
	case <-doneNonBlocking:
	case <-time.After(time.Second):
		t.Fatal("Metrics.mu blocked while storage probe was running")
	}

	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("probe calls during concurrent scrape storm = %d, want 1", got)
	}

	// 2. Hung probe honors bounded probe timeout and reports unhealthy.
	m.SetStorageCheck(true, func(ctx context.Context) (bool, int) {
		<-ctx.Done()
		return false, 0
	})
	start := time.Now()
	out := scrapeMetrics(t, m)
	elapsed := time.Since(start)
	if elapsed > time.Second {
		t.Fatalf("hung probe took %v, expected bounded timeout near 50ms", elapsed)
	}
	if !strings.Contains(out, `cadence_storage_enabled 1`) || !strings.Contains(out, `cadence_storage_healthy 0`) {
		t.Fatalf("timed-out probe output unexpected:\n%s", out)
	}
}
