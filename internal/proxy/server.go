package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

// Run starts the interceptor HTTP server and blocks until a shutdown signal.
//
// Timeouts are tuned for long-lived token streams: ReadHeaderTimeout bounds
// the initial header read, but there is NO WriteTimeout — a streamed response
// may run far longer than any fixed deadline, and a WriteTimeout would sever
// it mid-stream. IdleTimeout bounds idle keep-alive connections.
func (s *Server) Run() error {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	return s.serve(stop)
}

// serve runs the proxy, metrics and org-host check listeners until one fails or stop fires.
func (s *Server) serve(stop <-chan os.Signal) error {
	srv := &http.Server{
		Addr:              s.settings.ListenAddr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       s.settings.IdleTimeout,
	}

	errCh := make(chan error, 3)
	go func() {
		s.log.Info.Printf("interceptor listening on %s", s.settings.ListenAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	// /metrics gets its own listener so it is never reachable through the
	// proxy port (metrics.go, POSTURE). A failure to bind it stops phoebe like
	// a failure to bind the proxy port: a silently missing metrics port would
	// look like an idle install.
	var metricsSrv *http.Server
	if s.metrics != nil {
		metricsSrv = newMetricsServer(s.settings.MetricsAddr, s.metrics.Handler())
		go func() {
			s.log.Info.Printf("metrics listening on %s", s.settings.MetricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	// The spoke org-host check relay (orghost_check.go) gets its own
	// listener, like /metrics, so it is never reachable through the proxy
	// port. A failure to build or bind it stops phoebe: a spoke whose relay is
	// missing would refuse every org-host request.
	var checkSrv *http.Server
	if s.settings.OrgHostCheck.Enabled() {
		relay, err := NewOrgHostCheckRelay(s.settings.OrgHostCheck.AtlasCheckURL, nil, s.log)
		if err != nil {
			return err
		}
		checkSrv = &http.Server{
			Addr:              s.settings.OrgHostCheck.Listen,
			Handler:           relay.Handler(),
			ReadHeaderTimeout: 10 * time.Second,
			WriteTimeout:      30 * time.Second,
		}
		go func() {
			s.log.Info.Printf("org-host check relay listening on %s", s.settings.OrgHostCheck.Listen)
			if err := checkSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	select {
	case err := <-errCh:
		return err
	case sig := <-stop:
		s.log.Info.Printf("received %s, shutting down", sig)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if metricsSrv != nil {
		defer func() { _ = metricsSrv.Shutdown(ctx) }()
	}
	if checkSrv != nil {
		defer func() { _ = checkSrv.Shutdown(ctx) }()
	}
	return srv.Shutdown(ctx)
}

// newMetricsServer builds the metrics listener's server. Its mux registers only
// /metrics, so nothing else (pprof, health checks) is reachable on this port.
func newMetricsServer(addr string, metricsHandler http.Handler) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metricsHandler)
	// QA ONLY (issue 66, never merge): where requests wait under load. No heap
	// profile, which could hold request tokens.
	runtime.SetBlockProfileRate(10000)   // one sample per 10 us blocked
	runtime.SetMutexProfileFraction(100) // one in 100 contended locks
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
	mux.Handle("/debug/pprof/block", pprof.Handler("block"))
	mux.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
}
