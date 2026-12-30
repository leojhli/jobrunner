// Command jobrunner-api serves the HTTP API and applies database migrations.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"jobrunner/internal/api"
	"jobrunner/internal/service"
)

func main() { service.Main(run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env service.Env
	dbURL := env.Required("JR_DATABASE_URL")
	addr := env.String("JR_ADDR", ":8080")
	metricsAddr := env.String("JR_METRICS_ADDR", ":9090")
	adminToken := env.String("JR_ADMIN_TOKEN", "")
	conns := env.Int("JR_DB_CONNS", 10, 1, 1000)
	if err := env.Err(); err != nil {
		return err
	}
	if adminToken != "" && len(adminToken) < 20 {
		return errors.New("JR_ADMIN_TOKEN must be at least 20 characters")
	}

	st, err := service.WaitForDatabase(ctx, log, dbURL, int32(conns), true)
	if err != nil {
		return err
	}
	defer st.Close()
	if adminToken != "" {
		if err := st.EnsureAdmin(ctx, "admin", adminToken); err != nil {
			return err
		}
	}

	reg := service.NewRegistry()
	server := api.New(st, log, reg)
	service.ServeMetrics(log, metricsAddr, reg)

	// Requests inherit this context, so followed logs end when we shut down.
	requests, endRequests := context.WithCancel(context.Background())
	defer endRequests()
	srv := &http.Server{
		Addr: addr, Handler: server.Handler(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute,
		BaseContext: func(net.Listener) context.Context { return requests },
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Info("API listening", "addr", addr)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	time.AfterFunc(5*time.Second, endRequests)
	end, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(end)
}
