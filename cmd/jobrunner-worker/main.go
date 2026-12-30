// Command jobrunner-worker claims jobs from the queue and runs them.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"jobrunner/internal/executor"
	"jobrunner/internal/service"
	"jobrunner/internal/worker"
)

func main() { service.Main(run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env service.Env
	host, _ := os.Hostname()
	dbURL := env.Required("JR_DATABASE_URL")
	metricsAddr := env.String("JR_METRICS_ADDR", ":9090")
	cfg := worker.Config{
		Hostname:  env.String("JR_WORKER_NAME", host),
		Slots:     env.Int("JR_SLOTS", 4, 1, 1000),
		Lease:     env.Duration("JR_LEASE", 10*time.Second, time.Second),
		Poll:      env.Duration("JR_POLL", 250*time.Millisecond, time.Millisecond),
		Reap:      env.Duration("JR_REAP", time.Second, 10*time.Millisecond),
		Sweep:     env.Duration("JR_SWEEP", 30*time.Second, 10*time.Millisecond),
		Drain:     env.Duration("JR_DRAIN", 30*time.Second, 0),
		Retention: env.Duration("JR_RETENTION", 7*24*time.Hour, 0),
	}
	kind := env.String("JR_EXECUTOR", "kubernetes")
	namespace := env.String("JR_NAMESPACE", "jobrunner-jobs")
	startTimeout := env.Duration("JR_START_TIMEOUT", 5*time.Minute, time.Second)
	if err := env.Err(); err != nil {
		return err
	}

	var ex executor.Executor
	switch kind {
	case "sim":
		log.Warn("using the sim executor: jobs are acted out, no containers are started")
		ex = executor.Sim{}
	case "kubernetes":
		// In a pod this finds the service account; elsewhere, KUBECONFIG.
		kube, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), nil).ClientConfig()
		if err != nil {
			return fmt.Errorf("load Kubernetes config: %w", err)
		}
		// The default limit of 5 requests a second would throttle job starts.
		kube.QPS, kube.Burst = float32(20+10*cfg.Slots), 40+20*cfg.Slots
		cs, err := kubernetes.NewForConfig(rest.AddUserAgent(kube, "jobrunner-worker"))
		if err != nil {
			return err
		}
		ex = executor.NewKubernetes(cs, namespace, startTimeout, log)
	default:
		return fmt.Errorf("JR_EXECUTOR must be kubernetes or sim, got %q", kind)
	}

	// Finishing jobs, heartbeats and log writes must not wait on each other.
	st, err := service.WaitForDatabase(ctx, log, dbURL, int32(min(4+cfg.Slots/4, 20)), false)
	if err != nil {
		return err
	}
	defer st.Close()

	reg := service.NewRegistry()
	w := worker.New(cfg, st, ex, log, reg)
	service.ServeMetrics(log, metricsAddr, reg)
	return w.Run(ctx)
}
