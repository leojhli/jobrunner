package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"jobrunner/internal/job"
	"jobrunner/internal/store"
)

// Sim runs nothing. It acts out the job's command, a list of steps such as
// "echo:hello", "sleep:200ms", "exit:3", "oom" or "infra", so that everything
// except containers can be tested and benchmarked on its own.
type Sim struct{}

var errTimeout = errors.New("timed out")

func (Sim) Run(ctx context.Context, t Task, out io.Writer) Result {
	ctx, cancel := context.WithTimeoutCause(ctx, t.timeout(), errTimeout)
	defer cancel()
	for _, step := range t.Spec.Command {
		verb, arg, _ := strings.Cut(step, ":")
		switch verb {
		case "echo":
			fmt.Fprintln(out, arg)
		case "sleep":
			d, err := time.ParseDuration(arg)
			if err != nil {
				return Result{Outcome: job.OutcomeStartFailed, Reason: err.Error()}
			}
			select {
			case <-time.After(d):
			case <-ctx.Done():
				if context.Cause(ctx) == errTimeout {
					return Result{Outcome: job.OutcomeTimedOut, Reason: timeoutReason(t)}
				}
				return Result{Outcome: Interrupted}
			}
		case "exit":
			code, err := strconv.Atoi(arg)
			if err != nil {
				return Result{Outcome: job.OutcomeStartFailed, Reason: err.Error()}
			}
			return exited(code)
		case "oom":
			return Result{Outcome: job.OutcomeOOMKilled, Reason: oomReason(t)}
		case "infra":
			return Result{Outcome: job.OutcomeInfraError, Reason: "simulated infrastructure error"}
		default:
			return Result{Outcome: job.OutcomeStartFailed, Reason: fmt.Sprintf("unknown step %q", step)}
		}
	}
	return exited(0)
}

func (Sim) Sweep(context.Context, func(context.Context, []store.Ref) (map[store.Ref]bool, error)) (int, error) {
	return 0, nil
}

func exited(code int) Result {
	if code == 0 {
		return Result{Outcome: job.OutcomeSucceeded, ExitCode: &code}
	}
	return Result{Outcome: job.OutcomeFailed, ExitCode: &code, Reason: fmt.Sprintf("exited with code %d", code)}
}

func timeoutReason(t Task) string { return fmt.Sprintf("ran longer than its %s timeout", t.timeout()) }
func oomReason(t Task) string {
	return fmt.Sprintf("used more than its %d MiB memory limit", t.Spec.MemoryMB)
}
