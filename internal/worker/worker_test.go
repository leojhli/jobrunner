package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"jobrunner/internal/executor"
	"jobrunner/internal/job"
	"jobrunner/internal/store"
	"jobrunner/internal/storetest"
)

var ctx = context.Background()

func testConfig() Config {
	return Config{Hostname: "test", Slots: 4, Lease: 3 * time.Second, Poll: 20 * time.Millisecond,
		Reap: 50 * time.Millisecond, Sweep: time.Second, Drain: 5 * time.Second}
}

// recorder wraps the sim executor and notes any job that runs twice at once.
type recorder struct {
	executor.Sim
	mu       sync.Mutex
	active   map[int64]int
	overlaps int
	runs     int
}

func (r *recorder) Run(ctx context.Context, t executor.Task, out io.Writer) executor.Result {
	r.mu.Lock()
	if r.active == nil {
		r.active = map[int64]int{}
	}
	r.active[t.JobID]++
	r.runs++
	if r.active[t.JobID] > 1 {
		r.overlaps++
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.active[t.JobID]--
		r.mu.Unlock()
	}()
	return r.Sim.Run(ctx, t, out)
}

func newUser(t *testing.T, st *store.Store) store.User {
	t.Helper()
	token := store.NewToken()
	if err := st.CreateUser(ctx, store.User{Name: "u", Weight: 1}, token); err != nil {
		t.Fatal(err)
	}
	u, err := st.UserByToken(ctx, token)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func submit(t *testing.T, st *store.Store, u store.User, retries int, steps ...string) int64 {
	t.Helper()
	spec := job.Spec{Image: "sim", Command: steps, MaxRetries: retries}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	id, _, err := st.Submit(ctx, u.ID, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// launch runs a worker until stop is called; stop waits for a clean exit.
func launch(t *testing.T, cfg Config, st *store.Store, ex executor.Executor) (w *Worker, stop func()) {
	t.Helper()
	w = New(cfg, st, ex, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	c, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(c) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return w, stop
}

func waitFor(t *testing.T, st *store.Store, id int64, ok func(job.Job) bool) job.Job {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		j, err := st.Get(ctx, store.User{Admin: true}, id)
		if err != nil {
			t.Fatal(err)
		}
		if ok(j) {
			return j
		}
		if time.Now().After(end) {
			t.Fatalf("timed out; job is %+v", j)
		}
	}
}

func finished(j job.Job) bool { return j.State.Terminal() }
func running(j job.Job) bool  { return j.State == job.Running }

func output(t *testing.T, st *store.Store, id int64) string {
	t.Helper()
	chunks, err := st.ReadLog(ctx, id, 0, -1, 1000, 1000)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, c := range chunks {
		b.Write(c.Data)
	}
	return b.String()
}

func TestOutcomes(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := newUser(t, st)
	launch(t, testConfig(), st, executor.Sim{})
	for _, tc := range []struct {
		steps []string
		state job.State
		code  int
	}{
		{[]string{"echo:one", "echo:two"}, job.Succeeded, 0},
		{[]string{"echo:bad", "exit:3"}, job.Failed, 3},
		{[]string{"oom"}, job.Failed, -1},
		{[]string{"nonsense"}, job.Failed, -1},
	} {
		j := waitFor(t, st, submit(t, st, u, 0, tc.steps...), finished)
		if j.State != tc.state {
			t.Errorf("%v: state %s, want %s", tc.steps, j.State, tc.state)
		}
		if tc.code >= 0 && (j.ExitCode == nil || *j.ExitCode != tc.code) {
			t.Errorf("%v: exit code %v, want %d", tc.steps, j.ExitCode, tc.code)
		}
	}
	id := submit(t, st, u, 1, "echo:hi", "exit:1")
	j := waitFor(t, st, id, finished)
	if j.State != job.Failed || j.Attempt != 2 {
		t.Errorf("job with one retry: %s after %d attempts", j.State, j.Attempt)
	}
	if got := output(t, st, id); got != "hi\nhi\n" {
		t.Errorf("output was %q", got)
	}
}

func TestTimeout(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := newUser(t, st)
	launch(t, testConfig(), st, executor.Sim{})
	spec := job.Spec{Image: "sim", Command: []string{"sleep:1m"}, TimeoutSeconds: 1}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	id, _, err := st.Submit(ctx, u.ID, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	if j := waitFor(t, st, id, finished); j.Attempts[0].Outcome != job.OutcomeTimedOut {
		t.Errorf("outcome %s", j.Attempts[0].Outcome)
	}
}

func TestCancelRunningJob(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := newUser(t, st)
	launch(t, testConfig(), st, executor.Sim{})
	id := submit(t, st, u, 5, "sleep:1m")
	waitFor(t, st, id, running)
	if _, err := st.Cancel(ctx, u, id); err != nil {
		t.Fatal(err)
	}
	if j := waitFor(t, st, id, finished); j.State != job.Cancelled || j.Attempt != 1 {
		t.Errorf("%s after %d attempts", j.State, j.Attempt)
	}
}

// Heartbeats must keep a job that runs for several leases with its worker.
func TestLongJobKeepsItsLease(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := newUser(t, st)
	launch(t, testConfig(), st, executor.Sim{})
	launch(t, testConfig(), st, executor.Sim{})
	j := waitFor(t, st, submit(t, st, u, 0, "sleep:7s"), finished)
	if j.State != job.Succeeded || j.Attempt != 1 {
		t.Errorf("%s after %d attempts, want succeeded after 1", j.State, j.Attempt)
	}
}

// Cut one worker off from the database mid-job. It has to stop the job itself
// before another worker starts it, so the two runs never overlap.
func TestPartitionedWorkerStopsBeforeTakeover(t *testing.T) {
	t.Parallel()
	st, url := storetest.New(t)
	u := newUser(t, st)
	rec := &recorder{}

	cut, err := store.Open(ctx, url, 5)
	if err != nil {
		t.Fatal(err)
	}
	w1 := New(testConfig(), cut, rec, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	c, cancel := context.WithCancel(ctx)
	defer cancel()
	go w1.Run(c)

	var ids []int64
	for range 4 {
		ids = append(ids, submit(t, st, u, 0, "sleep:3500ms"))
	}
	for _, id := range ids {
		waitFor(t, st, id, running)
	}
	launch(t, testConfig(), st, rec)
	// From here on, every query from the first worker fails.
	w1.running() // takes the worker's lock, so reading w1.hb below is not a data race
	cut.Close()
	w1.hb.Close()

	total := 0
	for _, id := range ids {
		j := waitFor(t, st, id, finished)
		total += j.Attempt
		if j.State != job.Succeeded || j.Attempt < 2 || j.Attempts[0].Outcome != job.OutcomeLost {
			t.Errorf("job %d: %s after %d attempts, first ended as %q", id, j.State, j.Attempt, j.Attempts[0].Outcome)
		}
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.overlaps != 0 {
		t.Errorf("%d runs overlapped", rec.overlaps)
	}
	if rec.runs != total {
		t.Errorf("%d runs, but the history lists %d attempts", rec.runs, total)
	}
}

func TestShutdownDrainsThenReleases(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := newUser(t, st)
	cfg := testConfig()
	cfg.Drain = 1200 * time.Millisecond
	_, stop := launch(t, cfg, st, executor.Sim{})
	short := submit(t, st, u, 0, "sleep:800ms")
	long := submit(t, st, u, 0, "sleep:1m")
	waitFor(t, st, short, running)
	waitFor(t, st, long, running)
	stop()
	if j := waitFor(t, st, short, finished); j.State != job.Succeeded || j.Attempt != 1 {
		t.Errorf("short job: %s after %d attempts", j.State, j.Attempt)
	}
	j := waitFor(t, st, long, func(j job.Job) bool { return j.State == job.Queued })
	if j.Attempts[0].Outcome != job.OutcomeReleased || j.Failures+j.InfraFailures != 0 {
		t.Errorf("long job was penalised: %+v", j)
	}
	if list, err := st.Workers(ctx); err != nil || len(list) != 0 {
		t.Errorf("worker did not unregister: %v %v", list, err)
	}
}

func TestManyWorkersManyJobs(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := newUser(t, st)
	rec := &recorder{}
	var ids []int64
	for i := range 200 {
		ids = append(ids, submit(t, st, u, 0, fmt.Sprintf("echo:%d", i), "sleep:5ms"))
	}
	for range 5 {
		launch(t, testConfig(), st, rec)
	}
	for i, id := range ids {
		if j := waitFor(t, st, id, finished); j.State != job.Succeeded {
			t.Errorf("job %d: %s", id, j.State)
		}
		if got, want := output(t, st, id), fmt.Sprintf("%d\n", i); got != want {
			t.Errorf("job %d: output %q, want %q", id, got, want)
		}
	}
	if rec.runs != 200 || rec.overlaps != 0 {
		t.Errorf("runs=%d overlaps=%d, want 200 and 0", rec.runs, rec.overlaps)
	}
}

// ---- log sink ----

type fakeLog struct {
	mu     sync.Mutex
	chunks map[int]string
	fail   int
	err    error
}

func (f *fakeLog) append(_ context.Context, seq int, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chunks[seq] = string(data) // stored even when the reply is an error, like a lost connection
	if f.fail > 0 {
		f.fail--
		return f.err
	}
	return nil
}

func (f *fakeLog) text() string {
	var b strings.Builder
	for i := range len(f.chunks) {
		b.WriteString(f.chunks[i])
	}
	return b.String()
}

func TestLogSinkRetriesWithoutLossOrDuplicates(t *testing.T) {
	f := &fakeLog{chunks: map[int]string{}, fail: 3, err: errors.New("database is away")}
	s := newLogSink(f.append)
	var want strings.Builder
	for i := range 20000 {
		line := fmt.Sprintf("line %d\n", i)
		want.WriteString(line)
		io.WriteString(s, line)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if f.text() != want.String() {
		t.Errorf("got %d bytes, want %d identical bytes", len(f.text()), want.Len())
	}
}

func TestLogSinkIsBounded(t *testing.T) {
	f := &fakeLog{chunks: map[int]string{}}
	s := newLogSink(f.append)
	s.Write(make([]byte, logBuffer+500))
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := f.text(); len(got) > logBuffer+200 || !strings.Contains(got, "500 bytes of output were dropped") {
		t.Errorf("kept %d bytes, ending in %q", len(got), got[max(0, len(got)-60):])
	}
}

func TestLogSinkStopsWhenStale(t *testing.T) {
	f := &fakeLog{chunks: map[int]string{}, fail: 1 << 30, err: store.ErrStale}
	s := newLogSink(f.append)
	io.WriteString(s, "x")
	if err := s.Close(ctx); err != nil {
		t.Errorf("Close on a stale attempt: %v", err)
	}
}

// Heavy log traffic can keep every pooled connection busy. That must not delay
// heartbeats, or healthy workers would lose their jobs.
func TestBusyPoolDoesNotStarveHeartbeats(t *testing.T) {
	t.Parallel()
	st, url := storetest.New(t)
	u := newUser(t, st)
	small, err := store.Open(ctx, url, 3)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(small.Close)
	launch(t, testConfig(), small, executor.Sim{})
	launch(t, testConfig(), st, executor.Sim{}) // reaps the first worker's jobs if it goes quiet
	var ids []int64
	for range 6 { // more than one worker's slots, so both get some
		ids = append(ids, submit(t, st, u, 0, "sleep:6s"))
	}
	for _, id := range ids {
		waitFor(t, st, id, running)
	}
	for range 3 {
		c, err := small.Pool().Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(5*time.Second, c.Release)
	}
	for _, id := range ids {
		if j := waitFor(t, st, id, finished); j.State != job.Succeeded || j.Attempt != 1 {
			t.Errorf("job %d: %s after %d attempts, want 1", id, j.State, j.Attempt)
		}
	}
}

// With the database gone for good, a worker must still be able to stop.
func TestShutdownWithoutDatabase(t *testing.T) {
	t.Parallel()
	st, url := storetest.New(t)
	u := newUser(t, st)
	cut, err := store.Open(ctx, url, 5)
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig()
	cfg.Drain = time.Second
	w := New(cfg, cut, executor.Sim{}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	c, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { w.Run(c); close(done) }()
	waitFor(t, st, submit(t, st, u, 0, "sleep:1s"), running)
	w.running() // takes the worker's lock, so reading w.hb below is not a data race
	cut.Close()
	w.hb.Close()
	cancel()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("worker is still trying to save a result it no longer owns")
	}
}
