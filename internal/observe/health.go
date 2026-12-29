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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Readiness tracks whether the Cadence process is ready to serve traffic.
//
// Concurrency:
//
// All methods are safe for concurrent use.
type Readiness struct {
	mu      sync.RWMutex
	ready   bool
	reason  string
	check   func() (bool, string)
	metrics *Metrics
}

// ======================================================================================
// NewReadiness
// ======================================================================================
// NewReadiness creates an unready Readiness tracker optionally wired to metrics.
func NewReadiness(metrics *Metrics) *Readiness {
	r := &Readiness{
		reason:  "initializing",
		metrics: metrics,
	}
	if metrics != nil {
		metrics.SetReady(false)
		metrics.SetReadyCheck(func() bool {
			ready, _ := r.Snapshot()
			return ready
		})
	}
	return r
}

// ======================================================================================
// Readiness.SetReady
// ======================================================================================
// SetReady atomically updates readiness state, reason, and the associated Prometheus gauge.
func (r *Readiness) SetReady(ready bool, reason string) {
	r.mu.Lock()
	r.ready = ready
	r.reason = reason
	metrics := r.metrics
	r.mu.Unlock()
	if metrics != nil {
		metrics.SetReady(ready)
	}
}

// ======================================================================================
// Readiness.SetCheck
// ======================================================================================
// SetCheck registers a dynamic readiness check evaluated when the base ready flag is true.
func (r *Readiness) SetCheck(fn func() (bool, string)) {
	r.mu.Lock()
	r.check = fn
	r.mu.Unlock()
}

// ======================================================================================
// Readiness.Snapshot
// ======================================================================================
// Snapshot returns the current readiness flag and status reason.
func (r *Readiness) Snapshot() (bool, string) {
	r.mu.RLock()
	ready := r.ready
	reason := r.reason
	check := r.check
	r.mu.RUnlock()
	if !ready {
		return false, reason
	}
	if check != nil {
		return check()
	}
	return true, reason
}

// ServerConfig configures the HTTP observability server endpoints and timeouts.
type ServerConfig struct {
	ListenAddr        string
	HealthPath        string
	ReadyPath         string
	MetricsPath       string
	ReadHeaderTimeout time.Duration
}

// Server serves /healthz, /readyz, and /metrics over HTTP with bounded shutdown.
//
// Ownership and Lifecycle:
//
// Start binds the TCP listener synchronously before spawning the serve goroutine.
// Shutdown marks readiness false, drains active HTTP connections within ctx, and
// waits for the serve goroutine to exit.
type Server struct {
	cfg       ServerConfig
	logger    *slog.Logger
	metrics   *Metrics
	readiness *Readiness
	httpSrv   *http.Server

	mu       sync.Mutex
	started  bool
	closed   bool
	listener net.Listener
	doneCh   chan struct{}
}

// ======================================================================================
// NewServer
// ======================================================================================
// NewServer constructs an observability HTTP Server for health, readiness, and metrics.
func NewServer(cfg ServerConfig, logger *slog.Logger, metrics *Metrics, readiness *Readiness) (*Server, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if readiness == nil {
		readiness = NewReadiness(metrics)
	}
	if cfg.HealthPath == "" {
		cfg.HealthPath = "/healthz"
	}
	if cfg.ReadyPath == "" {
		cfg.ReadyPath = "/readyz"
	}
	if cfg.MetricsPath == "" {
		cfg.MetricsPath = "/metrics"
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = 5 * time.Second
	}

	s := &Server{
		cfg:       cfg,
		logger:    logger,
		metrics:   metrics,
		readiness: readiness,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+cfg.HealthPath, s.handleHealth)
	mux.HandleFunc("GET "+cfg.ReadyPath, s.handleReady)
	if metrics != nil {
		metricsHandler := metrics.Handler()
		mux.HandleFunc("GET "+cfg.MetricsPath, func(w http.ResponseWriter, r *http.Request) {
			metrics.RecordHTTPRequest(cfg.MetricsPath, "200")
			metricsHandler.ServeHTTP(w, r)
		})
	}

	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
	}
	return s, nil
}

// ======================================================================================
// Server.Start
// ======================================================================================
// Start binds the configured TCP address synchronously and starts serving requests.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("observability server is closed")
	}
	if s.started {
		s.mu.Unlock()
		return nil
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.cfg.ListenAddr)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("listen observability %q: %w", s.cfg.ListenAddr, err)
	}

	doneCh := make(chan struct{})
	s.listener = ln
	s.doneCh = doneCh
	s.started = true
	s.mu.Unlock()

	go func() {
		defer close(doneCh)
		if err := s.httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("observability server stopped unexpectedly", slog.Any("err", err))
		}
	}()
	return nil
}

// ======================================================================================
// Server.Addr
// ======================================================================================
// Addr returns the bound listener address, or nil if the server has not started.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	ln := s.listener
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	return ln.Addr()
}

// ======================================================================================
// Server.Shutdown
// ======================================================================================
// Shutdown marks readiness false, gracefully shuts down the HTTP server within ctx,
// and waits for the serve goroutine to exit.
func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.readiness.SetReady(false, "shutting down")

	s.mu.Lock()
	if s.closed || !s.started {
		s.closed = true
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	doneCh := s.doneCh
	s.mu.Unlock()

	err := s.httpSrv.Shutdown(ctx)
	if err != nil {
		_ = s.httpSrv.Close()
	}
	select {
	case <-doneCh:
	case <-ctx.Done():
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	s.writeStatusJSON(w, s.cfg.HealthPath, http.StatusOK, map[string]any{
		"status": "ok",
	})
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	ready, reason := s.readiness.Snapshot()
	code := http.StatusOK
	status := "ready"
	if !ready {
		code = http.StatusServiceUnavailable
		status = "not_ready"
	}
	s.writeStatusJSON(w, s.cfg.ReadyPath, code, map[string]any{
		"status": status,
		"reason": reason,
	})
}

func (s *Server) writeStatusJSON(w http.ResponseWriter, path string, code int, body map[string]any) {
	if s.metrics != nil {
		s.metrics.RecordHTTPRequest(path, strconv.Itoa(code))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
