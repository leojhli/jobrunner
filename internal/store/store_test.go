package store_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"jobrunner/internal/job"
	"jobrunner/internal/store"
	"jobrunner/internal/storetest"
)

const lease = 10 * time.Second

var ctx = context.Background()

func addUser(t testing.TB, st *store.Store, name string, weight int) store.User {
	t.Helper()
	token := store.NewToken()
	if err := st.CreateUser(ctx, store.User{Name: name, Weight: weight}, token); err != nil {
		t.Fatal(err)
	}
	u, err := st.UserByToken(ctx, token)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func submit(t testing.TB, st *store.Store, u store.User, edit func(*job.Spec)) int64 {
	t.Helper()
	spec := job.Spec{Image: "alpine"}
	if edit != nil {
		edit(&spec)
	}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	id, _, err := st.Submit(ctx, u.ID, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func addWorker(t testing.TB, st *store.Store) string {
	t.Helper()
	id := store.NewUUID()
	if err := st.RegisterWorker(ctx, id, "test", 10); err != nil {
		t.Fatal(err)
	}
	return id
}

func heart(t testing.TB, st *store.Store) *store.Heart {
	t.Helper()
	h, err := st.OpenHeart(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h
}

func claim(t testing.TB, st *store.Store, worker string, n int) []job.Job {
	t.Helper()
	jobs, err := st.Claim(ctx, worker, n, lease)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func get(t testing.TB, st *store.Store, id int64) job.Job {
	t.Helper()
	j, err := st.Get(ctx, store.User{Admin: true}, id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func exec(t testing.TB, st *store.Store, sql string, args ...any) {
	t.Helper()
	if _, err := st.Pool().Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

func ref(j job.Job) store.Ref { return store.Ref{JobID: j.ID, Attempt: j.Attempt} }

// Many workers race for the same queue: every job must be claimed exactly once.
func TestConcurrentClaimsNeverOverlap(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	users := []store.User{addUser(t, st, "a", 1), addUser(t, st, "b", 3), addUser(t, st, "c", 1)}
	const total = 600
	for i := range total {
		submit(t, st, users[i%3], nil)
	}
	var mu sync.Mutex
	seen := map[int64]int{}
	var wg sync.WaitGroup
	for w := range 16 {
		worker := addWorker(t, st)
		wg.Go(func() {
			for {
				jobs, err := st.Claim(ctx, worker, 1+w%4, lease)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					seen[j.ID]++
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != total {
		t.Errorf("claimed %d distinct jobs, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("job %d claimed %d times", id, n)
		}
	}
}

// Safety must come from row locks alone: with the advisory lock removed, claims
// become less fair but a job must still never be handed out twice.
func TestClaimIsSafeWithoutTheFairnessLock(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	exec(t, st, `DO $$ BEGIN EXECUTE replace(pg_get_functiondef('claim_jobs'::regproc),
		'PERFORM pg_advisory_xact_lock(hashtext(''jobrunner.claim''));', ''); END $$`)
	var src string
	if err := st.Pool().QueryRow(ctx, `SELECT prosrc FROM pg_proc WHERE oid = 'claim_jobs'::regproc`).Scan(&src); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(src, "PERFORM pg_advisory") {
		t.Fatal("the advisory lock is still there; this test proves nothing")
	}
	u := addUser(t, st, "a", 1)
	const total = 400
	for range total {
		submit(t, st, u, nil)
	}
	var wg sync.WaitGroup
	for range 12 {
		worker := addWorker(t, st)
		wg.Go(func() {
			for empty := 0; empty < 5; {
				jobs, err := st.Claim(ctx, worker, 2, lease)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					empty++
				}
			}
		})
	}
	wg.Wait()
	var claims, distinct, maxAttempt int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*), count(DISTINCT job_id), max(attempt) FROM job_attempts`).
		Scan(&claims, &distinct, &maxAttempt); err != nil {
		t.Fatal(err)
	}
	if claims != total || distinct != total || maxAttempt != 1 {
		t.Errorf("claims=%d distinct=%d maxAttempt=%d, want %d, %d, 1", claims, distinct, maxAttempt, total, total)
	}
}

func TestPriorityThenAgeWithinAUser(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := addUser(t, st, "a", 1)
	low := submit(t, st, u, func(s *job.Spec) { s.Priority = -5 })
	first := submit(t, st, u, nil)
	second := submit(t, st, u, nil)
	high := submit(t, st, u, func(s *job.Spec) { s.Priority = 50 })
	jobs := claim(t, st, addWorker(t, st), 10)
	want := []int64{high, first, second, low}
	if len(jobs) != len(want) {
		t.Fatalf("claimed %d jobs, want %d", len(jobs), len(want))
	}
	for i := range want {
		if jobs[i].ID != want[i] {
			t.Errorf("position %d: got job %d, want %d", i, jobs[i].ID, want[i])
		}
	}
}

func countByUser(jobs []job.Job) map[string]int {
	n := map[string]int{}
	for _, j := range jobs {
		n[j.User]++
	}
	return n
}

// One user floods the queue at top priority; the other must still get half.
func TestFairShareBeatsFloodAndPriority(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	hog, small := addUser(t, st, "hog", 1), addUser(t, st, "small", 1)
	for range 100 {
		submit(t, st, hog, func(s *job.Spec) { s.Priority = 100 })
	}
	for range 10 {
		submit(t, st, small, nil)
	}
	if n := countByUser(claim(t, st, addWorker(t, st), 20)); n["small"] != 10 || n["hog"] != 10 {
		t.Errorf("got %v, want 10 each", n)
	}
}

func TestWeightsWithManySlots(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	a, b := addUser(t, st, "a", 1), addUser(t, st, "b", 3)
	for range 50 {
		submit(t, st, a, nil)
		submit(t, st, b, nil)
	}
	if n := countByUser(claim(t, st, addWorker(t, st), 40)); n["a"] != 10 || n["b"] != 30 {
		t.Errorf("got %v, want a=10 b=30", n)
	}
}

// With one slot nothing else is ever running, so only virtual time can
// enforce the weights.
func TestWeightsWithOneSlot(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	a, b := addUser(t, st, "a", 1), addUser(t, st, "b", 3)
	for range 50 {
		submit(t, st, a, nil)
		submit(t, st, b, nil)
	}
	w := addWorker(t, st)
	n := map[string]int{}
	for range 40 {
		j := claim(t, st, w, 1)[0]
		n[j.User]++
		if _, err := st.Finish(ctx, ref(j), job.OutcomeSucceeded, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	if n["a"] < 9 || n["a"] > 11 {
		t.Errorf("got %v, want about a=10 b=30", n)
	}
}

// Someone who was idle must not bank credit and then take over the cluster.
func TestIdleUsersDoNotBankCredit(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	busy, idle := addUser(t, st, "busy", 1), addUser(t, st, "idle", 1)
	for range 60 {
		submit(t, st, busy, nil)
	}
	w := addWorker(t, st)
	runOne := func() string {
		j := claim(t, st, w, 1)[0]
		if _, err := st.Finish(ctx, ref(j), job.OutcomeSucceeded, nil, ""); err != nil {
			t.Fatal(err)
		}
		return j.User
	}
	for range 30 {
		runOne()
	}
	for range 30 {
		submit(t, st, idle, nil)
	}
	n := map[string]int{}
	for range 20 {
		n[runOne()]++
	}
	if n["idle"] < 9 || n["idle"] > 11 {
		t.Errorf("got %v, want about 10 each", n)
	}
}

func TestSettleRules(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := addUser(t, st, "a", 1)
	w := addWorker(t, st)
	for _, tc := range []struct {
		name            string
		retries         int
		outcome         job.Outcome
		cancel          bool
		want            job.State
		failures, infra int
	}{
		{"success", 0, job.OutcomeSucceeded, false, job.Succeeded, 0, 0},
		{"success beats a late cancel", 0, job.OutcomeSucceeded, true, job.Succeeded, 0, 0},
		{"failure without retries", 0, job.OutcomeFailed, false, job.Failed, 1, 0},
		{"failure with retries", 1, job.OutcomeFailed, false, job.Queued, 1, 0},
		{"timeout is retried", 1, job.OutcomeTimedOut, false, job.Queued, 1, 0},
		{"out of memory is retried", 1, job.OutcomeOOMKilled, false, job.Queued, 1, 0},
		{"bad image without retries", 0, job.OutcomeStartFailed, false, job.Failed, 1, 0},
		{"cancelled jobs are not retried", 5, job.OutcomeFailed, true, job.Cancelled, 0, 0},
		{"shutdown costs nothing", 0, job.OutcomeReleased, false, job.Queued, 0, 0},
		{"infra trouble spares max_retries", 0, job.OutcomeInfraError, false, job.Queued, 0, 1},
		{"lost worker spares max_retries", 0, job.OutcomeLost, false, job.Queued, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := submit(t, st, u, func(s *job.Spec) { s.MaxRetries = tc.retries })
			j := claim(t, st, w, 1)[0]
			if tc.cancel {
				if _, err := st.Cancel(ctx, u, id); err != nil {
					t.Fatal(err)
				}
			}
			state, err := st.Finish(ctx, ref(j), tc.outcome, nil, "why")
			if err != nil {
				t.Fatal(err)
			}
			got := get(t, st, id)
			if state != tc.want || got.State != tc.want || got.Failures != tc.failures || got.InfraFailures != tc.infra {
				t.Errorf("got state=%s/%s failures=%d infra=%d", state, got.State, got.Failures, got.InfraFailures)
			}
			if a := got.Attempts; len(a) != 1 || a[0].Outcome != tc.outcome || a[0].FinishedAt == nil {
				t.Errorf("attempt history is wrong: %+v", a)
			}
			if !got.State.Terminal() {
				exec(t, st, `DELETE FROM jobs WHERE id = $1`, id) // keep it away from the next case
			}
		})
	}
}

func TestRetriesBackOffAndThenStop(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := addUser(t, st, "a", 1)
	w := addWorker(t, st)
	id := submit(t, st, u, func(s *job.Spec) { s.MaxRetries = 3 })
	for n := 1; n <= 4; n++ {
		j := claim(t, st, w, 1)[0]
		before := time.Now()
		state, err := st.Finish(ctx, ref(j), job.OutcomeFailed, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		if n == 4 {
			if state != job.Failed {
				t.Fatalf("after 3 retries state is %s, want failed", state)
			}
			break
		}
		if state != job.Queued {
			t.Fatalf("attempt %d: state is %s, want queued", n, state)
		}
		full := time.Second << (n - 1)
		if d := get(t, st, id).RunAfter.Sub(before); d < full/2-50*time.Millisecond || d > full+time.Second {
			t.Errorf("attempt %d: backoff %v, want %v to %v", n, d, full/2, full)
		}
		if got := claim(t, st, w, 1); len(got) != 0 {
			t.Errorf("attempt %d: job was claimable during its backoff", n)
		}
		exec(t, st, `UPDATE jobs SET run_after = now() WHERE id = $1`, id)
	}
}

// A job that keeps killing its worker must not circulate forever.
func TestJobThatKillsWorkersIsStopped(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	id := submit(t, st, addUser(t, st, "a", 1), nil)
	w := addWorker(t, st)
	for n := 1; ; n++ {
		if len(claim(t, st, w, 1)) != 1 {
			t.Fatalf("round %d: job not claimable", n)
		}
		exec(t, st, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)
		if _, err := st.Reap(ctx, 10); err != nil {
			t.Fatal(err)
		}
		if s := get(t, st, id).State; s == job.Failed {
			if n != 6 {
				t.Errorf("failed after %d lost workers, want 6", n)
			}
			return
		}
		if n > 10 {
			t.Fatal("job is still being retried")
		}
	}
}

// The heart of recovery: after a job is reassigned, nothing the old worker does
// may touch it.
func TestStaleWorkerIsFencedOff(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	id := submit(t, st, addUser(t, st, "a", 1), nil)
	oldW, newW := addWorker(t, st), addWorker(t, st)
	old := claim(t, st, oldW, 1)[0]

	if r, err := st.Reap(ctx, 10); err != nil || len(r) != 0 {
		t.Fatalf("reaped a job with a valid lease: %v %v", r, err)
	}
	exec(t, st, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)
	reaped, err := st.Reap(ctx, 10)
	if err != nil || len(reaped) != 1 || reaped[0].Ref != ref(old) || reaped[0].State != job.Queued {
		t.Fatalf("reaped %+v, %v", reaped, err)
	}
	cur := claim(t, st, newW, 1)[0]
	if cur.ID != id || cur.Attempt != old.Attempt+1 {
		t.Fatalf("second claim: job %d attempt %d", cur.ID, cur.Attempt)
	}

	if _, err := st.Finish(ctx, ref(old), job.OutcomeSucceeded, nil, ""); !errors.Is(err, store.ErrStale) {
		t.Errorf("stale Finish returned %v, want ErrStale", err)
	}
	if err := st.AppendLog(ctx, ref(old), 0, []byte("x")); !errors.Is(err, store.ErrStale) {
		t.Errorf("stale AppendLog returned %v, want ErrStale", err)
	}
	held, err := heart(t, st).Beat(ctx, oldW, []store.Ref{ref(old)}, lease)
	if err != nil || len(held) != 0 {
		t.Errorf("stale Heartbeat kept %v, %v", held, err)
	}
	live, err := st.Live(ctx, []store.Ref{ref(old), ref(cur)})
	if err != nil || live[ref(old)] || !live[ref(cur)] {
		t.Errorf("Live = %v, %v", live, err)
	}
	if s, err := st.Finish(ctx, ref(cur), job.OutcomeSucceeded, nil, ""); err != nil || s != job.Succeeded {
		t.Errorf("current worker could not finish: %s %v", s, err)
	}
	if _, err := st.Finish(ctx, ref(cur), job.OutcomeFailed, nil, ""); !errors.Is(err, store.ErrStale) {
		t.Errorf("finishing twice returned %v, want ErrStale", err)
	}
}

func TestCancel(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	a, b := addUser(t, st, "a", 1), addUser(t, st, "b", 1)
	w := addWorker(t, st)

	queued := submit(t, st, a, nil)
	if _, err := st.Cancel(ctx, b, queued); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("cancelling another user's job returned %v", err)
	}
	for range 2 { // cancelling twice is fine
		if s, err := st.Cancel(ctx, a, queued); err != nil || s != job.Cancelled {
			t.Errorf("cancel queued: %s %v", s, err)
		}
	}
	if got := claim(t, st, w, 1); len(got) != 0 {
		t.Error("a cancelled job was claimed")
	}

	submit(t, st, a, nil)
	j := claim(t, st, w, 1)[0]
	if s, err := st.Cancel(ctx, a, j.ID); err != nil || s != job.Running {
		t.Errorf("cancel running: %s %v", s, err)
	}
	if held, err := heart(t, st).Beat(ctx, w, []store.Ref{ref(j)}, lease); err != nil || !held[ref(j)] {
		t.Errorf("heartbeat did not pass on the cancel: %v %v", held, err)
	}
	// If the worker dies before acting on it, the job must not be retried.
	exec(t, st, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, j.ID)
	if r, err := st.Reap(ctx, 1); err != nil || len(r) != 1 || r[0].State != job.Cancelled {
		t.Errorf("reap after cancel: %+v %v", r, err)
	}

	done := submit(t, st, a, nil)
	if _, err := st.Finish(ctx, ref(claim(t, st, w, 1)[0]), job.OutcomeSucceeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Cancel(ctx, a, done); !errors.Is(err, store.ErrFinished) {
		t.Errorf("cancelling a finished job returned %v", err)
	}
}

// Someone inspecting a row in psql must not be able to stall the queue.
func TestLockedRowDoesNotBlockTheQueue(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := addUser(t, st, "a", 1)
	stuck, free := submit(t, st, u, nil), submit(t, st, u, nil)
	tx, err := st.Pool().BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`, stuck); err != nil {
		t.Fatal(err)
	}
	c, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	jobs, err := st.Claim(c, addWorker(t, st), 5, lease)
	if err != nil || len(jobs) != 1 || jobs[0].ID != free {
		t.Errorf("got %v, %v; want only job %d", jobs, err, free)
	}
}

func TestIdempotencyKey(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	a, b := addUser(t, st, "a", 1), addUser(t, st, "b", 1)
	spec := job.Spec{Image: "alpine", Env: map[string]string{"B": "2", "A": "1"}}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	ids := map[int64]int{}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			id, _, err := st.Submit(ctx, a.ID, spec, "k")
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			ids[id]++
			mu.Unlock()
		})
	}
	wg.Wait()
	if len(ids) != 1 {
		t.Errorf("one key created %d jobs", len(ids))
	}
	if _, created, err := st.Submit(ctx, b.ID, spec, "k"); err != nil || !created {
		t.Errorf("another user's key collided: %v %v", created, err)
	}
	spec.Image = "busybox"
	if _, _, err := st.Submit(ctx, a.ID, spec, "k"); !errors.Is(err, store.ErrKeyReused) {
		t.Errorf("reusing a key for a different job returned %v", err)
	}
}

func TestPruneAndMigrateAgain(t *testing.T) {
	t.Parallel()
	st, _ := storetest.New(t)
	u := addUser(t, st, "a", 1)
	w := addWorker(t, st)
	oldJob := submit(t, st, u, nil)
	j := claim(t, st, w, 1)[0]
	if err := st.AppendLog(ctx, ref(j), 0, []byte("hi\x00\xff")); err != nil {
		t.Fatal(err)
	}
	if chunks, err := st.ReadLog(ctx, oldJob, 0, -1, 1, 10); err != nil || len(chunks) != 1 || string(chunks[0].Data) != "hi\x00\xff" {
		t.Errorf("binary log output did not survive: %v %v", chunks, err)
	}
	if _, err := st.Finish(ctx, ref(j), job.OutcomeSucceeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	exec(t, st, `UPDATE jobs SET finished_at = now() - interval '8 days' WHERE id = $1`, oldJob)
	waiting := submit(t, st, u, nil)
	if n, err := st.Prune(ctx, 7*24*time.Hour, 100); err != nil || n != 1 {
		t.Errorf("pruned %d, %v; want 1", n, err)
	}
	get(t, st, waiting)
	if err := st.Migrate(ctx); err != nil {
		t.Errorf("second Migrate: %v", err)
	}
	if err := st.CheckSchema(ctx); err != nil {
		t.Error(err)
	}
}
