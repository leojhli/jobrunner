package api

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"jobrunner/internal/store"
)

// queueCollector reads the queue's state from the database on every scrape, so
// all API replicas report the same numbers. Dashboards must use max, not sum.
type queueCollector struct {
	st  *store.Store
	log *slog.Logger
}

var (
	descQueued = prometheus.NewDesc("jobrunner_jobs_queued", "Jobs waiting, by user.", []string{"user"}, nil)
	descActive = prometheus.NewDesc("jobrunner_jobs_running", "Jobs running, by user.", []string{"user"}, nil)
	descOldest = prometheus.NewDesc("jobrunner_queue_oldest_seconds", "How long the longest-waiting ready job has waited, by user.", []string{"user"}, nil)
)

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- descQueued
	ch <- descActive
	ch <- descOldest
}

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stats, err := c.st.QueueStats(ctx)
	if err != nil {
		c.log.Error("reading queue metrics failed", "error", err)
		ch <- prometheus.NewInvalidMetric(descQueued, err) // fail the scrape rather than report zero
		return
	}
	for _, s := range stats {
		ch <- prometheus.MustNewConstMetric(descQueued, prometheus.GaugeValue, float64(s.Queued), s.User)
		ch <- prometheus.MustNewConstMetric(descActive, prometheus.GaugeValue, float64(s.Running), s.User)
		ch <- prometheus.MustNewConstMetric(descOldest, prometheus.GaugeValue, s.OldestAge, s.User)
	}
}
