//go:build e2e

// Package e2e tests a real deployment with real containers. Start one with
// scripts/local-up.sh, set JOBCTL_TOKEN, then: go test -tags e2e ./test/e2e
package e2e

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"jobrunner/internal/client"
	"jobrunner/internal/job"
)

const image = "busybox:1.37"

func setup(t *testing.T) (*client.Client, context.Context) {
	t.Helper()
	server, token := os.Getenv("JOBCTL_SERVER"), os.Getenv("JOBCTL_TOKEN")
	if server == "" {
		server = "http://localhost:8080"
	}
	if token == "" {
		t.Fatal("JOBCTL_TOKEN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return client.New(server, token), ctx
}

func sh(script string) job.Spec {
	return job.Spec{Image: image, Command: []string{"sh", "-c", script}, CPUMillis: 100, MemoryMB: 32, TimeoutSeconds: 60}
}

// run submits a job, waits for it, and returns it with its latest output.
func run(t *testing.T, c *client.Client, ctx context.Context, spec job.Spec) (job.Job, string) {
	t.Helper()
	j, err := c.Submit(ctx, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	if j, err = c.Wait(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := c.Logs(ctx, j.ID, 0, false, &out); err != nil {
		t.Fatal(err)
	}
	return j, out.String()
}

func outcomes(j job.Job) (list []job.Outcome) {
	for _, a := range j.Attempts {
		list = append(list, a.Outcome)
	}
	return list
}

func TestOutputAndEnvironment(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	spec := job.Spec{Image: image, Command: []string{"sh", "-c", `echo "$1|$GREETING|$JOBRUNNER_ATTEMPT"; echo oops >&2`, "x", "$(HOME) $$"},
		Env: map[string]string{"GREETING": "$(PATH) hi"}}
	j, out := run(t, c, ctx, spec)
	if j.State != job.Succeeded || !strings.Contains(out, "$(HOME) $$|$(PATH) hi|1\n") || !strings.Contains(out, "oops\n") {
		t.Errorf("%s, output %q", j.State, out)
	}
}

func TestLongOutputIsComplete(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	j, out := run(t, c, ctx, sh("seq 1 50000"))
	if lines := strings.Count(out, "\n"); j.State != job.Succeeded || lines != 50000 || !strings.HasSuffix(out, "\n50000\n") {
		t.Errorf("%s with %d lines, want 50000", j.State, lines)
	}
}

func TestFailureIsRetried(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	spec := sh("exit $((JOBRUNNER_ATTEMPT == 1 ? 7 : 0))")
	spec.MaxRetries = 2
	j, _ := run(t, c, ctx, spec)
	if j.State != job.Succeeded || len(j.Attempts) != 2 || j.Attempts[0].ExitCode == nil || *j.Attempts[0].ExitCode != 7 {
		t.Errorf("%s, attempts %+v", j.State, j.Attempts)
	}
}

func TestLimitsAreEnforced(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	if j, _ := run(t, c, ctx, sh("tail /dev/zero")); len(j.Attempts) != 1 || j.Attempts[0].Outcome != job.OutcomeOOMKilled {
		t.Errorf("memory hog ended as %v (%s)", outcomes(j), j.Reason)
	}
	if _, out := run(t, c, ctx, sh("cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max")); out != "10000 100000\n33554432\n" {
		t.Errorf("container limits are %q", out)
	}
}

func TestTimeout(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	spec := sh("echo started; sleep 600")
	spec.TimeoutSeconds = 3
	j, out := run(t, c, ctx, spec)
	if len(j.Attempts) != 1 || j.Attempts[0].Outcome != job.OutcomeTimedOut || out != "started\n" {
		t.Errorf("ended as %v, output %q", outcomes(j), out)
	}
}

func TestCancelRunning(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	j, err := c.Submit(ctx, sh("sleep 600"), "")
	if err != nil {
		t.Fatal(err)
	}
	for j.State != job.Running {
		time.Sleep(200 * time.Millisecond)
		if j, err = c.Get(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Cancel(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	if j, err = c.Wait(ctx, j.ID); err != nil || j.State != job.Cancelled {
		t.Errorf("%s, %v", j.State, err)
	}
}

func TestBadImageAndBadCommand(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	for _, spec := range []job.Spec{
		{Image: "localhost/does-not-exist:1"},
		{Image: image, Command: []string{"/no/such/program"}},
	} {
		if j, _ := run(t, c, ctx, spec); j.State != job.Failed || j.Attempts[0].Outcome != job.OutcomeStartFailed {
			t.Errorf("%s %v ended as %v (%s)", spec.Image, spec.Command, outcomes(j), j.Reason)
		}
	}
}

func TestJobsAreFencedIn(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t)
	spec := sh(`
		try() { if nc -w 3 "$1" "$2" </dev/null 2>/dev/null; then echo "$1 REACHABLE"; else echo "$1 blocked"; fi; }
		try postgres.jobrunner.svc.cluster.local 5432
		try api.jobrunner.svc.cluster.local 80
		try kubernetes.default.svc.cluster.local 443
		nslookup postgres.jobrunner.svc.cluster.local >/dev/null 2>&1 && echo "dns works"
		ls /var/run/secrets/kubernetes.io 2>/dev/null && echo "TOKEN MOUNTED"
		grep CapEff /proc/self/status`)
	_, out := run(t, c, ctx, spec)
	if strings.Contains(out, "REACHABLE") || strings.Contains(out, "TOKEN") || strings.Count(out, "blocked") != 3 {
		t.Errorf("a job can reach too much:\n%s", out)
	}
	// Without working DNS every address would look blocked and prove nothing.
	if !strings.Contains(out, "dns works") || !strings.Contains(out, "CapEff:\t0000000000000000") {
		t.Errorf("unexpected environment:\n%s", out)
	}
}

// Kill the worker mid-job with SIGKILL. Its container keeps running, so this
// also checks that the old container is stopped before the job starts again.
// Not parallel: it would take other tests' jobs down with it.
func TestWorkerCrash(t *testing.T) {
	c, ctx := setup(t)
	j, err := c.Submit(ctx, sh("sleep 12; echo done"), "")
	if err != nil {
		t.Fatal(err)
	}
	for j.State != job.Running {
		time.Sleep(100 * time.Millisecond)
		if j, err = c.Get(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(2 * time.Second)
	workers, err := c.Workers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range workers {
		if w.ID == j.Attempts[0].WorkerID {
			if out, err := exec.Command("bash", "../../scripts/kill-worker.sh", w.Hostname).CombinedOutput(); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
		}
	}
	if j, err = c.Wait(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	if j.State != job.Succeeded || len(j.Attempts) != 2 || j.Attempts[0].Outcome != job.OutcomeLost {
		t.Errorf("%s after %v", j.State, outcomes(j))
	}
}
