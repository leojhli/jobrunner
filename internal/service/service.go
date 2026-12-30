// Package service holds the startup code shared by the two server programs.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"jobrunner/internal/store"
)

// Env reads settings from environment variables and collects every mistake, so
// a bad deployment reports all of them at once.
type Env struct{ errs []error }

func (e *Env) String(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func (e *Env) Required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		e.errs = append(e.errs, fmt.Errorf("%s must be set", name))
	}
	return v
}

func (e *Env) Int(name string, def, lo, hi int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < lo || v > hi {
		e.errs = append(e.errs, fmt.Errorf("%s must be a number from %d to %d, got %q", name, lo, hi, raw))
	}
	return v
}

func (e *Env) Duration(name string, def, lo time.Duration) time.Duration {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	v, err := time.ParseDuration(raw)
	if err != nil || v < lo {
		e.errs = append(e.errs, fmt.Errorf("%s must be a duration of at least %s, got %q", name, lo, raw))
	}
	return v
}

func (e *Env) Err() error { return errors.Join(e.errs...) }

// Main runs f with a logger and a context that ends on SIGINT or SIGTERM.
func Main(f func(ctx context.Context, log *slog.Logger) error) {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := f(ctx, log)
	stop()
	if err != nil {
		log.Error("exiting", "error", err)
		os.Exit(1)
	}
}

// WaitForDatabase retries until connected, because the database may start later
// than we do. With migrate it also brings the schema up to date; without, it
// waits for someone else to.
func WaitForDatabase(ctx context.Context, log *slog.Logger, url string, conns int32, migrate bool) (*store.Store, error) {
	give := time.Now().Add(2 * time.Minute)
	for {
		st, err := store.Open(ctx, url, conns)
		if err == nil {
			if migrate {
				err = st.Migrate(ctx)
			} else {
				err = st.CheckSchema(ctx)
			}
			if err == nil {
				return st, nil
			}
			st.Close()
		}
		if ctx.Err() != nil || time.Now().After(give) {
			return nil, err
		}
		log.Warn("database is not ready", "error", err)
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
		}
	}
}

func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// ServeMetrics serves /metrics and /healthz on a port of their own, which is
// never exposed to users.
func ServeMetrics(log *slog.Logger, addr string, reg *prometheus.Registry) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil {
			log.Error("metrics server stopped", "error", err)
		}
	}()
}
