// Package worker claims jobs, runs them, and cleans up after workers that died.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"jobrunner/internal/executor"
	"jobrunner/internal/job"
	"jobrunner/internal/store"
)

type Config struct {
	Hostname string
	Slots    int // jobs run at the same time
	// Lease is how long a job stays ours without a heartbeat. Heartbeats go out
	// every third of it, so two may fail before the job is lost.
	Lease     time.Duration
	Poll      time.Duration // how often to look for work when idle
	Reap      time.Duration // how often to look for expired leases
	Sweep     time.Duration // how often to look for leftover containers
	Drain     time.Duration // how long running jobs may continue after a shutdown request
	Retention time.Duration // how long finished jobs are kept; 0 keeps them forever
}

// Why a running job was stopped.
var (
	errCancelled = errors.New("job was cancelled")
	errLeaseLost = errors.New("lease was lost")
	errShutdown  = errors.New("worker is shutting down")
)

type task struct {
	cancel   context.CancelCauseFunc
	deadline time.Time // after this the job may belong to someone else
	lost     bool      // the deadline passed; the job is no longer ours
}

type Worker struct {
	id  string
	cfg Config
	st  *store.Store
	hb  *store.Heart
	ex  executor.Executor
	log *slog.Logger
	m   *metrics

	mu    sync.Mutex
	tasks map[store.Ref]*task
	wg    sync.WaitGroup
	freed chan struct{} // signalled when a slot opens up
}

func New(cfg Config, st *store.Store, ex executor.Executor, log *slog.Logger, reg prometheus.Registerer) *Worker {
	id := store.NewUUID()
	w := &Worker{
		id: id, cfg: cfg, st: st, ex: ex, log: log.With("worker", id),
		tasks: map[store.Ref]*task{}, freed: make(chan struct{}, 1),
	}
	w.m = newMetrics(reg, cfg.Slots, func() float64 { return float64(w.running()) })
	return w
}

func (w *Worker) running() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.tasks)
}

// Run works until ctx is cancelled, then shuts down in order: stop claiming, let
// running jobs finish for up to Drain, hand the rest back to the queue.
func (w *Worker) Run(ctx context.Context) error {
	var err error
	if w.hb, err = w.st.OpenHeart(ctx); err != nil {
		return fmt.Errorf("open heartbeat connection: %w", err)
	}
	defer w.hb.Close()
	if err := w.st.RegisterWorker(ctx, w.id, w.cfg.Hostname, w.cfg.Slots); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	w.log.Info("worker started", "slots", w.cfg.Slots, "lease", w.cfg.Lease)

	// Heartbeats must go on while jobs drain, so background loops get their own context.
	bg, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	var loops sync.WaitGroup
	every := func(d time.Duration, f func(context.Context)) {
		loops.Go(func() {
			tick := time.NewTicker(d)
			defer tick.Stop()
			for {
				select {
				case <-tick.C:
					f(bg)
				case <-bg.Done():
					return
				}
			}
		})
	}
	every(w.cfg.Lease/3, w.heartbeat)
	every(w.cfg.Lease/20, w.enforceDeadlines)
	every(w.cfg.Reap, w.reap)
	every(w.cfg.Sweep, w.sweep)
	if w.cfg.Retention > 0 {
		every(time.Minute, w.prune)
	}

	w.claimLoop(ctx)

	w.log.Info("shutting down", "running", w.running())
	drained := make(chan struct{})
	go func() { w.wg.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(w.cfg.Drain):
		w.log.Info("handing unfinished jobs back to the queue", "running", w.running())
		w.stopAll(errShutdown)
		<-drained
	}
	stopBackground()
	loops.Wait()
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := w.st.RemoveWorker(end, w.id); err != nil {
		w.log.Warn("could not unregister", "error", err)
	}
	return nil
}

func (w *Worker) claimLoop(ctx context.Context) {
	idle := time.NewTicker(w.cfg.Poll)
	defer idle.Stop()
	for ctx.Err() == nil {
		if free := w.cfg.Slots - w.running(); free > 0 {
			// The lease starts on the database's clock some time after this moment,
			// so counting from here can only make us stop early, never late.
			asked := time.Now()
			// A shutdown must not interrupt a claim: the database could commit it
			// without us learning which jobs we got.
			c, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.Lease/3)
			jobs, err := w.st.Claim(c, w.id, free, w.cfg.Lease)
			cancel()
			if err != nil {
				w.log.Error("claim failed", "error", err)
			}
			for _, j := range jobs {
				w.start(j, asked)
			}
			if len(jobs) == free {
				continue
			}
		}
		select {
		case <-ctx.Done():
		case <-w.freed:
		case <-idle.C:
		}
	}
}

// deadlineFrom is when a job must be stopped if no heartbeat succeeds after the
// one sent at t. The last fifth of the lease is left for stopping it.
func (w *Worker) deadlineFrom(t time.Time) time.Time { return t.Add(w.cfg.Lease * 4 / 5) }

func (w *Worker) start(j job.Job, asked time.Time) {
	ref := store.Ref{JobID: j.ID, Attempt: j.Attempt}
	ctx, cancel := context.WithCancelCause(context.Background())
	t := &task{cancel: cancel, deadline: w.deadlineFrom(asked)}
	w.mu.Lock()
	w.tasks[ref] = t
	w.mu.Unlock()
	if j.StartedAt != nil {
		w.m.queueWait.Observe(max(0, j.StartedAt.Sub(j.RunAfter).Seconds()))
	}
	w.wg.Go(func() {
		defer func() {
			cancel(nil)
			w.mu.Lock()
			delete(w.tasks, ref)
			w.mu.Unlock()
			select {
			case w.freed <- struct{}{}:
			default:
			}
		}()
		w.run(ctx, ref, j)
	})
}

func (w *Worker) run(ctx context.Context, ref store.Ref, j job.Job) {
	log := w.log.With("job", ref.JobID, "attempt", ref.Attempt)
	log.Info("job started", "user", j.User, "image", j.Image)
	began := time.Now()
	sink := newLogSink(func(c context.Context, seq int, data []byte) error {
		return w.st.AppendLog(c, ref, seq, data)
	})
	res := w.ex.Run(ctx, executor.Task{Ref: ref, Spec: j.Spec}, sink)

	// Logs go in before the result: once a job counts as finished, its output
	// is complete.
	c, cancel := context.WithTimeout(context.Background(), w.cfg.Lease/2)
	if err := sink.Close(c); err != nil {
		log.Warn("some output was not saved", "error", err)
	}
	cancel()

	if res.Outcome == executor.Interrupted {
		switch cause := context.Cause(ctx); cause {
		case errCancelled:
			res.Outcome, res.Reason = job.OutcomeCancelled, "cancelled while running"
		case errShutdown:
			res.Outcome, res.Reason = job.OutcomeReleased, cause.Error()
		default:
			log.Warn("job stopped without a result", "cause", cause)
			w.m.attempts.WithLabelValues("abandoned").Inc()
			return // it belongs to someone else now
		}
	}
	state, err := w.finish(ref, res)
	switch {
	case errors.Is(err, store.ErrStale):
		log.Warn("result ignored: the job was already reassigned", "outcome", res.Outcome)
		w.m.attempts.WithLabelValues("abandoned").Inc()
	case err != nil:
		log.Error("result not saved; the job will run again", "outcome", res.Outcome, "error", err)
		w.m.attempts.WithLabelValues("abandoned").Inc()
	default:
		log.Info("job ended", "outcome", res.Outcome, "state", state, "reason", res.Reason)
		w.m.attempts.WithLabelValues(string(res.Outcome)).Inc()
		w.m.duration.Observe(time.Since(began).Seconds())
	}
}

// finish keeps trying through short database outages for as long as the lease lasts.
func (w *Worker) finish(ref store.Ref, res executor.Result) (job.State, error) {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 2*time.Second) {
		ctx, cancel := context.WithTimeout(context.Background(), w.cfg.Lease/3)
		state, err := w.st.Finish(ctx, ref, res.Outcome, res.ExitCode, res.Reason)
		cancel()
		if err == nil || errors.Is(err, store.ErrStale) {
			return state, err
		}
		w.mu.Lock()
		lost := w.tasks[ref].lost
		w.mu.Unlock()
		if lost {
			return "", err
		}
		time.Sleep(delay)
	}
}

func (w *Worker) heartbeat(ctx context.Context) {
	w.mu.Lock()
	refs := make([]store.Ref, 0, len(w.tasks))
	for r := range w.tasks {
		refs = append(refs, r)
	}
	w.mu.Unlock()

	sent := time.Now()
	c, cancel := context.WithTimeout(ctx, w.cfg.Lease/3)
	defer cancel()
	held, err := w.hb.Beat(c, w.id, refs, w.cfg.Lease)
	if err != nil {
		if ctx.Err() == nil {
			w.m.heartbeatErrors.Inc()
			w.log.Error("heartbeat failed", "error", err)
		}
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, r := range refs {
		t := w.tasks[r]
		if t == nil {
			continue // finished in the meantime
		}
		cancelled, ok := held[r]
		switch {
		case !ok:
			// Harmless if the job is just being settled: its container is done.
			t.cancel(errLeaseLost)
		case cancelled:
			t.deadline = w.deadlineFrom(sent)
			t.cancel(errCancelled)
		default:
			t.deadline = w.deadlineFrom(sent)
		}
	}
}

// enforceDeadlines stops jobs whose lease may be about to run out, for instance
// when this worker is cut off from the database. Another worker will take over.
func (w *Worker) enforceDeadlines(context.Context) {
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	for r, t := range w.tasks {
		if !t.lost && now.After(t.deadline) {
			w.log.Warn("no contact with the database; stopping job", "job", r.JobID, "attempt", r.Attempt)
			w.m.leasesLost.Inc()
			t.lost = true
			t.cancel(errLeaseLost)
		}
	}
}

func (w *Worker) stopAll(cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, t := range w.tasks {
		t.cancel(cause)
	}
}

func (w *Worker) reap(ctx context.Context) {
	c, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	reaped, err := w.st.Reap(c, 100)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Error("reaping failed", "error", err)
		}
		return
	}
	for _, r := range reaped {
		w.m.reaped.Inc()
		w.log.Warn("took back a job from a dead worker", "job", r.JobID, "attempt", r.Attempt, "state", r.State)
	}
}

func (w *Worker) sweep(ctx context.Context) {
	c, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	n, err := w.ex.Sweep(c, w.st.Live)
	if err != nil && ctx.Err() == nil {
		w.log.Error("sweeping failed", "error", err)
	}
	if n > 0 {
		w.m.swept.Add(float64(n))
		w.log.Info("removed leftover containers", "count", n)
	}
}

func (w *Worker) prune(ctx context.Context) {
	c, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	n, err := w.st.Prune(c, w.cfg.Retention, 1000)
	if err != nil && ctx.Err() == nil {
		w.log.Error("pruning failed", "error", err)
	} else if n > 0 {
		w.log.Info("deleted old jobs", "count", n)
	}
}
