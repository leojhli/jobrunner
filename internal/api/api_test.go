package api_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"jobrunner/internal/api"
	"jobrunner/internal/client"
	"jobrunner/internal/executor"
	"jobrunner/internal/job"
	"jobrunner/internal/store"
	"jobrunner/internal/storetest"
	"jobrunner/internal/worker"
)

var ctx = context.Background()

type env struct {
	st    *store.Store
	reg   *prometheus.Registry
	url   string
	admin *client.Client
	token string
}

func setup(t *testing.T, withWorker bool) env {
	t.Helper()
	st, _ := storetest.New(t)
	log := slog.New(slog.DiscardHandler)
	e := env{st: st, reg: prometheus.NewRegistry(), token: store.NewToken()}
	if err := st.EnsureAdmin(ctx, "admin", e.token); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(api.New(st, log, e.reg).Handler())
	t.Cleanup(srv.Close)
	e.url = srv.URL
	e.admin = client.New(srv.URL, e.token)
	if withWorker {
		w := worker.New(worker.Config{Slots: 4, Lease: 2 * time.Second, Poll: 20 * time.Millisecond, Reap: time.Second,
			Sweep: time.Minute, Drain: 0}, st, executor.Sim{}, log, prometheus.NewRegistry())
		c, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { w.Run(c); close(done) }()
		t.Cleanup(func() { cancel(); <-done })
	}
	return e
}

func (e env) user(t *testing.T, name string) *client.Client {
	t.Helper()
	token, err := e.admin.AddUser(ctx, name, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	return client.New(e.url, token)
}

func status(err error) int {
	var e *client.Error
	if errors.As(err, &e) {
		return e.Status
	}
	return 0
}

func sim(steps ...string) job.Spec { return job.Spec{Image: "sim", Command: steps} }

func TestSubmitFollowAndFinish(t *testing.T) {
	t.Parallel()
	e := setup(t, true)
	c := e.user(t, "ann")
	j, err := c.Submit(ctx, sim("echo:one", "sleep:700ms", "echo:two"), "")
	if err != nil || j.User != "ann" { // the state may already be running
		t.Fatalf("%+v, %v", j, err)
	}
	var out bytes.Buffer
	if err := c.Logs(ctx, j.ID, 0, true, &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "one\ntwo\n" {
		t.Errorf("followed output %q", out.String())
	}
	if j, err = c.Get(ctx, j.ID); err != nil || j.State != job.Succeeded || len(j.Attempts) != 1 {
		t.Errorf("%+v, %v", j, err)
	}
}

func TestFollowContinuesThroughRetries(t *testing.T) {
	t.Parallel()
	e := setup(t, true)
	spec := sim("echo:try", "exit:1")
	spec.MaxRetries = 1
	j, err := e.admin.Submit(ctx, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := e.admin.Logs(ctx, j.ID, 0, true, &out); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); strings.Count(got, "try\n") != 2 || !strings.Contains(got, "[jobrunner: attempt 2]") {
		t.Errorf("output %q", got)
	}
	out.Reset()
	if err := e.admin.Logs(ctx, j.ID, 1, true, &out); err != nil || out.String() != "try\n" {
		t.Errorf("attempt 1 only: %q, %v", out.String(), err)
	}
	if err := e.admin.Logs(ctx, j.ID, 9, false, io.Discard); status(err) != 404 {
		t.Errorf("missing attempt: %v", err)
	}
}

func TestUsersCannotTouchEachOther(t *testing.T) {
	t.Parallel()
	e := setup(t, false)
	ann, bob := e.user(t, "ann"), e.user(t, "bob")
	j, err := ann.Submit(ctx, sim("echo:secret"), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bob.Get(ctx, j.ID); status(err) != 404 {
		t.Errorf("get: %v", err)
	}
	if _, err := bob.Cancel(ctx, j.ID); status(err) != 404 {
		t.Errorf("cancel: %v", err)
	}
	if err := bob.Logs(ctx, j.ID, 0, false, io.Discard); status(err) != 404 {
		t.Errorf("logs: %v", err)
	}
	if list, err := bob.List(ctx, "", false, 10); err != nil || len(list) != 0 {
		t.Errorf("list: %v %v", list, err)
	}
	if _, err := bob.List(ctx, "", true, 10); status(err) != 403 {
		t.Errorf("list all: %v", err)
	}
	if _, err := bob.Workers(ctx); status(err) != 403 {
		t.Errorf("workers: %v", err)
	}
	if _, err := bob.AddUser(ctx, "eve", 1, true); status(err) != 403 {
		t.Errorf("add user: %v", err)
	}
	if list, err := e.admin.List(ctx, "queued", true, 10); err != nil || len(list) != 1 {
		t.Errorf("admin list: %v %v", list, err)
	}
}

func TestAuthAndValidation(t *testing.T) {
	t.Parallel()
	e := setup(t, false)
	for _, token := range []string{"", "nope"} {
		if _, err := client.New(e.url, token).List(ctx, "", false, 1); status(err) != 401 {
			t.Errorf("token %q: %v", token, err)
		}
	}
	for _, body := range []string{``, `{`, `{"image":""}`, `{"image":"a","tiemout":5}`, `{"image":"a"} {}`, `{"image":"a","cpu_millis":999999}`} {
		req, _ := http.NewRequest("POST", e.url+"/v1/jobs", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+e.token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Errorf("body %q: status %d, want 400", body, resp.StatusCode)
		}
	}
	if _, err := e.admin.List(ctx, "bogus", false, 10); status(err) != 400 {
		t.Errorf("bad state: %v", err)
	}
	if _, err := e.admin.List(ctx, "", false, 100000); status(err) != 400 {
		t.Errorf("bad limit: %v", err)
	}
	if _, err := e.admin.AddUser(ctx, "admin", 1, false); status(err) != 409 {
		t.Errorf("duplicate name: %v", err)
	}
	if _, err := e.admin.AddUser(ctx, "Bad Name", 1, false); status(err) != 400 {
		t.Errorf("bad name: %v", err)
	}
}

func TestIdempotencyAndCancel(t *testing.T) {
	t.Parallel()
	e := setup(t, false)
	a, err := e.admin.Submit(ctx, sim("echo:x"), "k1")
	if err != nil {
		t.Fatal(err)
	}
	b, err := e.admin.Submit(ctx, sim("echo:x"), "k1")
	if err != nil || a.ID != b.ID {
		t.Errorf("same key gave jobs %d and %d, %v", a.ID, b.ID, err)
	}
	if _, err := e.admin.Submit(ctx, sim("echo:y"), "k1"); status(err) != 409 {
		t.Errorf("reused key: %v", err)
	}
	if s, err := e.admin.Cancel(ctx, a.ID); err != nil || s != job.Cancelled {
		t.Errorf("cancel: %s %v", s, err)
	}
	if _, err := e.admin.Cancel(ctx, 999999); status(err) != 404 {
		t.Errorf("cancel missing job: %v", err)
	}
}

func TestQueueMetrics(t *testing.T) {
	t.Parallel()
	e := setup(t, false)
	for range 3 {
		if _, err := e.admin.Submit(ctx, sim("echo:x"), ""); err != nil {
			t.Fatal(err)
		}
	}
	want := `# HELP jobrunner_jobs_queued Jobs waiting, by user.
# TYPE jobrunner_jobs_queued gauge
jobrunner_jobs_queued{user="admin"} 3
`
	if err := testutil.GatherAndCompare(e.reg, strings.NewReader(want), "jobrunner_jobs_queued"); err != nil {
		t.Error(err)
	}
}
