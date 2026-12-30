// Package executor runs one attempt of a job and reports how it ended.
package executor

import (
	"context"
	"io"
	"time"

	"jobrunner/internal/job"
	"jobrunner/internal/store"
)

type Task struct {
	store.Ref
	Spec job.Spec
}

func (t Task) timeout() time.Duration { return time.Duration(t.Spec.TimeoutSeconds) * time.Second }

// Interrupted is the outcome when Run stopped because its context was
// cancelled. The caller knows why it cancelled and decides what that means.
const Interrupted job.Outcome = ""

type Result struct {
	Outcome  job.Outcome
	ExitCode *int
	Reason   string
}

type Executor interface {
	// Run blocks until the attempt ends, enforcing the job's timeout and writing
	// its output to out. When ctx is cancelled it stops the job before returning.
	Run(ctx context.Context, t Task, out io.Writer) Result

	// Sweep removes leftovers of attempts that are no longer live, such as
	// containers whose worker died, and returns how many it removed.
	Sweep(ctx context.Context, live func(context.Context, []store.Ref) (map[store.Ref]bool, error)) (int, error)
}
