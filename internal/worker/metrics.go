package worker

import "github.com/prometheus/client_golang/prometheus"

type metrics struct {
	attempts        *prometheus.CounterVec
	duration        prometheus.Histogram
	queueWait       prometheus.Histogram
	reaped          prometheus.Counter
	swept           prometheus.Counter
	leasesLost      prometheus.Counter
	heartbeatErrors prometheus.Counter
}

func newMetrics(reg prometheus.Registerer, slots int, running func() float64) *metrics {
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: "jobrunner_" + name, Help: help})
		reg.MustRegister(c)
		return c
	}
	gauge := func(name, help string, f func() float64) {
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "jobrunner_" + name, Help: help}, f))
	}
	histogram := func(name, help string, buckets []float64) prometheus.Histogram {
		h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "jobrunner_" + name, Help: help, Buckets: buckets})
		reg.MustRegister(h)
		return h
	}
	gauge("worker_slots", "Jobs this worker can run at once.", func() float64 { return float64(slots) })
	gauge("worker_running", "Jobs this worker is running now.", running)
	m := &metrics{
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "jobrunner_attempts_total",
			Help: "Attempts ended on this worker, by outcome."}, []string{"outcome"}),
		duration:        histogram("attempt_duration_seconds", "Time from claim to result.", prometheus.ExponentialBuckets(0.1, 2.5, 12)),
		queueWait:       histogram("queue_wait_seconds", "Time a job was ready but not yet claimed.", prometheus.ExponentialBuckets(0.01, 3, 12)),
		reaped:          counter("reaped_total", "Jobs taken back from dead workers."),
		swept:           counter("swept_total", "Leftover containers removed."),
		leasesLost:      counter("leases_lost_total", "Jobs stopped because this worker lost contact with the database."),
		heartbeatErrors: counter("heartbeat_errors_total", "Heartbeats that failed."),
	}
	reg.MustRegister(m.attempts)
	return m
}
