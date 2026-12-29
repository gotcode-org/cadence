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

package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// ======================================================================================
// syncBuffer.Write
// ======================================================================================
// Write appends p safely across concurrent log writes and test assertions.
func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	n, err := b.buf.Write(p)
	b.mu.Unlock()
	return n, err
}

// ======================================================================================
// syncBuffer.String
// ======================================================================================
// String returns a snapshot of the buffered log output.
func (b *syncBuffer) String() string {
	b.mu.Lock()
	s := b.buf.String()
	b.mu.Unlock()
	return s
}

// ======================================================================================
// TestRunInvalidConfigFailsWithoutSecretLeak
// ======================================================================================
// TestRunInvalidConfigFailsWithoutSecretLeak verifies run exits 1 on invalid config
// without emitting any supplied secret literal.
func TestRunInvalidConfigFailsWithoutSecretLeak(t *testing.T) {
	var stderr syncBuffer
	secret := "cadence-test-secret-do-not-leak"
	env := map[string]string{
		"CADENCE_DISCORD_TOKEN": secret,
		"CADENCE_LOG_LEVEL":     "invalid-level",
	}

	code := run(context.Background(), nil, func(k string) string { return env[k] }, &stderr, nil)
	if code != 1 {
		t.Fatalf("run() exit code = %d, want 1", code)
	}
	if strings.Contains(stderr.String(), secret) {
		t.Fatalf("stderr leaked secret value: %s", stderr.String())
	}
}

// ======================================================================================
// TestRunLifecycleHealthMetricsAndBoundedShutdown
// ======================================================================================
// TestRunLifecycleHealthMetricsAndBoundedShutdown verifies startup, readiness,
// Prometheus /metrics serving, secret redaction in startup logs, and clean shutdown.
func TestRunLifecycleHealthMetricsAndBoundedShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secret := "cadence-integration-synthetic-secret"
	env := map[string]string{
		"CADENCE_DISCORD_TOKEN":    secret,
		"CADENCE_OBS_LISTEN_ADDR":  "127.0.0.1:0",
		"CADENCE_SHUTDOWN_TIMEOUT": "2s",
	}

	var stderr syncBuffer
	readyCh := make(chan string, 1)
	codeCh := make(chan int, 1)

	go func() {
		codeCh <- run(ctx, nil, func(k string) string { return env[k] }, &stderr, func(addr string) {
			readyCh <- addr
		})
	}()

	var addr string
	select {
	case addr = <-readyCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for cadence readiness; logs:\n%s", stderr.String())
	}

	client := &http.Client{Timeout: 2 * time.Second}
	for _, tc := range []struct {
		path string
		want string
	}{
		{path: "/healthz", want: `"status":"ok"`},
		{path: "/readyz", want: `"status":"ready"`},
		{path: "/metrics", want: `cadence_app_ready 1`},
	} {
		resp, err := client.Get("http://" + addr + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("ReadAll(%s): %v", tc.path, err)
		}
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), tc.want) {
			t.Fatalf("GET %s = (%d, %q), want 200 containing %q", tc.path, resp.StatusCode, string(body), tc.want)
		}
	}

	cancel()
	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("run() exit code = %d, want 0; logs:\n%s", code, stderr.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for clean shutdown; logs:\n%s", stderr.String())
	}

	logs := stderr.String()
	if strings.Contains(logs, secret) {
		t.Fatalf("startup/shutdown logs leaked secret:\n%s", logs)
	}
	if !strings.Contains(logs, "cadence started") || !strings.Contains(logs, "cadence stopped") {
		t.Fatalf("expected startup and stop log messages, got:\n%s", logs)
	}
}
