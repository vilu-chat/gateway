// Package server is the gateway's HTTP side. The WebSocket endpoint is added to the same mux.
package server

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"
)

// Check reports whether a dependency is usable. A non-nil error makes /readyz answer 503.
type Check func(ctx context.Context) error

// Server wraps the HTTP server and the readiness checks.
type Server struct {
	http   *http.Server
	mux    *http.ServeMux
	checks map[string]Check
	log    *slog.Logger
	hooks  []func(ctx context.Context)
}

// New returns a server listening on addr (for example ":8003"). Nothing is served until Run.
func New(addr string, checks map[string]Check, log *slog.Logger) *Server {
	s := &Server{mux: http.NewServeMux(), checks: checks, log: log}
	s.mux.HandleFunc("GET /healthz", s.healthz)
	s.mux.HandleFunc("GET /readyz", s.readyz)
	s.http = &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 5 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	return s
}

// Handle registers another route, for example GET /ws. Call it before Run.
func (s *Server) Handle(pattern string, handler http.Handler) { s.mux.Handle(pattern, handler) }

// OnShutdown registers a function that runs when the server is asked to stop, before it stops accepting
// requests, in the order registered and within the shutdown timeout. WebSockets are hijacked connections that
// http.Server does not track, so the code that owns them closes them here.
func (s *Server) OnShutdown(f func(ctx context.Context)) { s.hooks = append(s.hooks, f) }

// Handler returns the root handler, for tests.
func (s *Server) Handler() http.Handler { return s.http.Handler }

// Run serves until ctx is cancelled, then runs the OnShutdown hooks, stops accepting connections and waits up
// to timeout in total for them and for requests in flight.
func (s *Server) Run(ctx context.Context, timeout time.Duration) error {
	failed := make(chan error, 1)
	go func() {
		s.log.Info("listening", "addr", s.http.Addr)
		if err := s.http.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			failed <- err
		}
	}()

	select {
	case err := <-failed:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	s.log.Info("shutting down", "timeout", timeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for _, hook := range s.hooks {
		hook(shutdownCtx)
	}
	if err := s.http.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("http shutdown: %w", err)
	}
	return nil
}

// healthz is liveness: the process is up and serving. It checks nothing else, so a Redis or RabbitMQ outage
// never gets the gateway restarted (that would drop every socket for no reason).
func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok\n"))
}

// readyz is readiness: every registered dependency answers.
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	var failing []string
	for name, check := range s.checks {
		if err := check(ctx); err != nil {
			s.log.Warn("readiness check failed", "check", name, "error", err)
			failing = append(failing, name)
		}
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if len(failing) > 0 {
		sort.Strings(failing)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not ready: " + strings.Join(failing, ", ") + "\n"))
		return
	}
	_, _ = w.Write([]byte("ok\n"))
}
