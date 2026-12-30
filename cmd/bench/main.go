// Command bench measures a running jobrunner deployment through its API.
//
//	bench throughput -jobs 2000              jobs per minute, end to end
//	bench chaos -jobs 60 -kills 6 ...        kill workers with SIGKILL, measure recovery
//
// It reads JOBCTL_SERVER and JOBCTL_TOKEN (an admin token), like jobctl.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"jobrunner/internal/client"
	"jobrunner/internal/job"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: bench throughput|chaos [flags] [-- job command]")
		os.Exit(2)
	}
	c := client.New(os.Getenv("JOBCTL_SERVER"), os.Getenv("JOBCTL_TOKEN"))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	var err error
	switch os.Args[1] {
	case "throughput":
		err = throughput(ctx, c, os.Args[2:])
	case "chaos":
		err = chaos(ctx, c, os.Args[2:])
	default:
		err = fmt.Errorf("unknown benchmark %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func jobFlags(fs *flag.FlagSet, jobs int) (n *int, spec *job.Spec) {
	spec = &job.Spec{Name: "bench"}
	fs.StringVar(&spec.Image, "image", "sim", "image for the jobs")
	fs.IntVar(&spec.CPUMillis, "cpu", 50, "CPU limit per job, in thousandths of a core")
	fs.IntVar(&spec.MemoryMB, "memory", 32, "memory limit per job, in MiB")
	return fs.Int("jobs", jobs, "number of jobs"), spec
}

// submitAll queues n copies of spec over 16 connections and returns their ids.
func submitAll(ctx context.Context, c *client.Client, n int, spec job.Spec) ([]int64, error) {
	ids := make([]int64, n)
	errs := make([]error, 16)
	next := make(chan int)
	var wg sync.WaitGroup
	for w := range errs {
		wg.Go(func() {
			for i := range next {
				j, err := c.Submit(ctx, spec, "")
				if err != nil {
					errs[w] = err
				}
				ids[i] = j.ID
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
	return ids, errors.Join(errs...)
}

// waitAll returns every job once all have finished.
func waitAll(ctx context.Context, c *client.Client, ids []int64) ([]job.Job, error) {
	jobs := make([]job.Job, len(ids))
	for i := len(ids) - 1; i >= 0; i-- { // the newest usually finish last, so this rarely polls
		j, err := c.Wait(ctx, ids[i])
		if err != nil {
			return nil, err
		}
		jobs[i] = j
	}
	return jobs, nil
}

func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	slices.Sort(d)
	return d[int(p*float64(len(d)-1)+0.5)].Round(time.Millisecond)
}

func throughput(ctx context.Context, c *client.Client, args []string) error {
	fs := flag.NewFlagSet("throughput", flag.ExitOnError)
	n, spec := jobFlags(fs, 2000)
	fs.Parse(args)
	spec.Command = fs.Args()

	began := time.Now()
	ids, err := submitAll(ctx, c, *n, *spec)
	if err != nil {
		return err
	}
	submitted := time.Since(began)
	jobs, err := waitAll(ctx, c, ids)
	if err != nil {
		return err
	}
	first, last := jobs[0].CreatedAt, jobs[0].CreatedAt
	states := map[job.State]int{}
	var ran []time.Duration
	attempts := 0
	for _, j := range jobs {
		states[j.State]++
		attempts += len(j.Attempts)
		if j.CreatedAt.Before(first) {
			first = j.CreatedAt
		}
		if j.FinishedAt.After(last) {
			last = *j.FinishedAt
		}
		ran = append(ran, j.FinishedAt.Sub(*j.StartedAt))
	}
	took := last.Sub(first)
	fmt.Printf("jobs                 %d %v, %d attempts\n", len(jobs), states, attempts)
	fmt.Printf("submit rate          %.0f jobs/s\n", float64(*n)/submitted.Seconds())
	fmt.Printf("first submit to last finish  %s\n", took.Round(time.Millisecond))
	fmt.Printf("throughput           %.0f jobs/min\n", float64(len(jobs))/took.Minutes())
	fmt.Printf("claim to result      p50 %s  p95 %s\n", percentile(ran, .5), percentile(ran, .95))
	if states[job.Succeeded] != len(jobs) {
		return errors.New("not every job succeeded")
	}
	return nil
}

// fleet starts and kills local worker processes.
type fleet struct {
	bin   string
	procs map[string]*exec.Cmd
	next  int
}

func (f *fleet) start() error {
	f.next++
	name := fmt.Sprintf("chaos-%d", f.next)
	cmd := exec.Command(f.bin)
	cmd.Env = append(os.Environ(), "JR_WORKER_NAME="+name, "JR_METRICS_ADDR=127.0.0.1:0")
	if err := cmd.Start(); err != nil {
		return err
	}
	f.procs[name] = cmd
	return nil
}

// kill ends the process at once: SIGKILL on Unix, TerminateProcess on Windows.
// Either way the worker gets no chance to clean up.
func (f *fleet) kill(name string) error {
	cmd := f.procs[name]
	if cmd == nil {
		return fmt.Errorf("no worker process %s", name)
	}
	delete(f.procs, name)
	err := cmd.Process.Kill()
	cmd.Wait()
	return err
}

func chaos(ctx context.Context, c *client.Client, args []string) error {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	n, spec := jobFlags(fs, 60)
	kills := fs.Int("kills", 5, "workers to kill")
	every := fs.Duration("every", 5*time.Second, "time between kills")
	workers := fs.Int("workers", 4, "local worker processes to start")
	bin := fs.String("worker-bin", "", "local worker program; it is started, killed and replaced")
	killCmd := fs.String("kill-cmd", "", "instead of -worker-bin: program that kills the worker named in its last argument")
	fs.Parse(args)
	spec.Command = fs.Args()
	if (*bin == "") == (*killCmd == "") {
		return errors.New("give either -worker-bin or -kill-cmd")
	}

	f := &fleet{bin: *bin, procs: map[string]*exec.Cmd{}}
	if *bin != "" {
		defer func() {
			for name := range f.procs {
				f.kill(name)
			}
		}()
		for range *workers {
			if err := f.start(); err != nil {
				return err
			}
		}
	}

	ids, err := submitAll(ctx, c, *n, *spec)
	if err != nil {
		return err
	}
	killedAt := map[string]time.Time{} // by worker id
	for len(killedAt) < *kills {
		time.Sleep(*every)
		w, err := pickBusy(ctx, c, killedAt)
		if err != nil {
			return err
		}
		if w == nil {
			break // the jobs ran out before the kills did
		}
		at := time.Now()
		if *bin != "" {
			err = errors.Join(f.kill(w.Hostname), f.start())
		} else {
			parts := append(strings.Fields(*killCmd), w.Hostname)
			var out []byte
			if out, err = exec.CommandContext(ctx, parts[0], parts[1:]...).CombinedOutput(); err != nil {
				err = fmt.Errorf("%w: %s", err, out)
			}
		}
		if err != nil {
			return fmt.Errorf("kill %s: %w", w.Hostname, err)
		}
		killedAt[w.ID] = at
		fmt.Printf("killed %s while it was running %d jobs\n", w.Hostname, w.Running)
	}

	jobs, err := waitAll(ctx, c, ids)
	if err != nil {
		return err
	}
	var recovery []time.Duration
	states := map[job.State]int{}
	overlaps, otherLost := 0, 0
	for _, j := range jobs {
		states[j.State]++
		for i, a := range j.Attempts {
			if i > 0 {
				prev := j.Attempts[i-1]
				if prev.FinishedAt == nil || a.StartedAt.Before(*prev.FinishedAt) {
					overlaps++
				}
			}
			if a.Outcome != job.OutcomeLost {
				continue
			}
			at, ok := killedAt[a.WorkerID]
			if !ok {
				otherLost++
			} else if i+1 < len(j.Attempts) {
				recovery = append(recovery, j.Attempts[i+1].StartedAt.Sub(at))
			}
		}
	}
	fmt.Printf("jobs                  %d %v\n", len(jobs), states)
	fmt.Printf("workers killed        %d\n", len(killedAt))
	fmt.Printf("jobs interrupted      %d (plus %d lost for other reasons)\n", len(recovery), otherLost)
	fmt.Printf("overlapping attempts  %d\n", overlaps)
	fmt.Printf("kill to running again p50 %s  p95 %s  max %s\n",
		percentile(recovery, .5), percentile(recovery, .95), percentile(recovery, 1))
	if states[job.Succeeded] != len(jobs) || overlaps > 0 {
		return errors.New("jobs were lost or attempts overlapped")
	}
	if len(recovery) == 0 {
		return errors.New("no job was interrupted, so nothing was measured")
	}
	return nil
}

// pickBusy returns a random live worker that is running something, waiting
// briefly for one. It returns nil once no job is left to interrupt.
func pickBusy(ctx context.Context, c *client.Client, dead map[string]time.Time) (*job.Worker, error) {
	for range 100 {
		list, err := c.Workers(ctx)
		if err != nil {
			return nil, err
		}
		list = slices.DeleteFunc(list, func(w job.Worker) bool {
			_, killed := dead[w.ID]
			return killed || w.Running == 0
		})
		if len(list) > 0 {
			return &list[rand.IntN(len(list))], nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil, nil
}
