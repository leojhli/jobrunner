// Command jobctl submits jobs and looks after them.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"jobrunner/internal/client"
	"jobrunner/internal/job"
	"jobrunner/internal/store"
)

const usage = `jobctl runs containers on a jobrunner cluster.

  jobctl submit [flags] IMAGE [-- COMMAND ARGS...]   queue a job
  jobctl list [--state S] [--all] [--limit N]        show recent jobs
  jobctl get ID                                      show one job and its attempts
  jobctl logs [-f] [--attempt N] ID                  print a job's output
  jobctl cancel ID...                                stop jobs
  jobctl workers                                     show workers (admin)
  jobctl user add NAME [--weight N] [--admin]        create a user (admin)

Run "jobctl COMMAND -h" for a command's flags.
Set JOBCTL_SERVER (default http://localhost:8080) and JOBCTL_TOKEN first.
`

// exitCode makes the program end with a specific status and no message.
type exitCode int

func (e exitCode) Error() string { return fmt.Sprintf("exit %d", int(e)) }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	err := run(ctx, os.Args[1:])
	var code exitCode
	switch {
	case err == nil:
	case errors.Is(err, flag.ErrHelp):
	case errors.As(err, &code):
		os.Exit(int(code))
	default:
		fmt.Fprintln(os.Stderr, "jobctl:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Print(usage)
		return nil
	}
	server := os.Getenv("JOBCTL_SERVER")
	if server == "" {
		server = "http://localhost:8080"
	}
	c := client.New(server, os.Getenv("JOBCTL_TOKEN"))
	commands := map[string]func(context.Context, *client.Client, []string) error{
		"submit": submit, "list": list, "get": get, "logs": logs, "cancel": cancel, "workers": workers, "user": user,
	}
	cmd, ok := commands[args[0]]
	if !ok {
		return fmt.Errorf("unknown command %q; run \"jobctl help\"", args[0])
	}
	err := cmd(ctx, c, args[1:])
	var apiErr *client.Error
	if errors.As(err, &apiErr) && apiErr.Status == 401 {
		return fmt.Errorf("%w (is JOBCTL_TOKEN set correctly?)", err)
	}
	return err
}

// parse allows flags before and after positional arguments. Everything after
// "--" is returned separately and never treated as a flag.
func parse(fs *flag.FlagSet, args []string) (positional, rest []string, err error) {
	for i, a := range args {
		if a == "--" {
			args, rest = args[:i], args[i+1:]
			break
		}
	}
	for {
		if err := fs.Parse(args); err != nil {
			return nil, nil, err
		}
		if fs.NArg() == 0 {
			return positional, rest, nil
		}
		positional = append(positional, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

type envFlag map[string]string

func (e envFlag) String() string { return "" }
func (e envFlag) Set(s string) error {
	k, v, ok := strings.Cut(s, "=")
	if !ok {
		return errors.New("want NAME=VALUE")
	}
	e[k] = v
	return nil
}

// parseCPU reads "500m", "0.5" or "2" as thousandths of a core.
func parseCPU(s string) (int, error) {
	mult := 1000.0
	num, milli := strings.CutSuffix(s, "m")
	if milli {
		mult = 1
	}
	v, err := strconv.ParseFloat(num, 64)
	if err != nil || !(v > 0 && v < 1e6) {
		return 0, fmt.Errorf("cannot read %q as CPU; try 500m or 0.5", s)
	}
	return max(1, int(v*mult+0.5)), nil
}

// parseMemory reads "256Mi", "1Gi" or a plain number of MiB.
func parseMemory(s string) (int, error) {
	mult := 1
	num, gi := strings.CutSuffix(s, "Gi")
	if gi {
		mult = 1024
	} else {
		num = strings.TrimSuffix(s, "Mi")
	}
	v, err := strconv.Atoi(num)
	if err != nil || v <= 0 || v > 1<<20 {
		return 0, fmt.Errorf("cannot read %q as memory; try 256Mi or 1Gi", s)
	}
	return v * mult, nil
}

func submit(ctx context.Context, c *client.Client, args []string) error {
	fs := flag.NewFlagSet("submit", flag.ContinueOnError)
	env := envFlag{}
	name := fs.String("name", "", "label for the job")
	cpu := fs.String("cpu", "", "CPU limit, such as 500m or 2 (default 250m)")
	memory := fs.String("memory", "", "memory limit, such as 256Mi or 1Gi (default 128Mi)")
	timeout := fs.Duration("timeout", 0, "stop each attempt after this long (default 10m)")
	retries := fs.Int("retries", 0, "times to try again after a failure")
	priority := fs.Int("priority", 0, "order among your own jobs, -100 to 100; higher runs first")
	key := fs.String("key", "", "idempotency key: the same key never queues a second job")
	wait := fs.Bool("wait", false, "wait for the job and exit with its exit code")
	follow := fs.Bool("follow", false, "print output as it appears, then act like --wait")
	fs.Var(env, "env", "environment variable NAME=VALUE; repeatable")
	pos, command, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("submit needs exactly one IMAGE; put the command after \"--\"")
	}
	spec := job.Spec{Name: *name, Image: pos[0], Command: command, Env: env, Priority: *priority, MaxRetries: *retries}
	if *cpu != "" {
		if spec.CPUMillis, err = parseCPU(*cpu); err != nil {
			return err
		}
	}
	if *memory != "" {
		if spec.MemoryMB, err = parseMemory(*memory); err != nil {
			return err
		}
	}
	if *timeout != 0 {
		if *timeout < time.Second {
			return errors.New("--timeout must be at least 1s")
		}
		spec.TimeoutSeconds = int(timeout.Round(time.Second).Seconds())
	}
	if *key == "" {
		*key = store.NewUUID()
	}
	j, err := submitWithRetry(ctx, c, spec, *key)
	if err != nil {
		return err
	}
	if !*wait && !*follow {
		fmt.Println(j.ID)
		return nil
	}
	fmt.Fprintf(os.Stderr, "job %d queued\n", j.ID)
	if *follow {
		if err := c.Logs(ctx, j.ID, 0, true, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "jobctl: %v; still waiting for job %d\n", err, j.ID)
		}
	}
	if j, err = c.Wait(ctx, j.ID); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "job %d %s%s\n", j.ID, j.State, detail(j))
	switch {
	case j.State == job.Succeeded:
		return nil
	case j.ExitCode != nil && *j.ExitCode > 0:
		return exitCode(*j.ExitCode)
	}
	return exitCode(1)
}

// submitWithRetry resends after connection trouble. The key makes that safe.
func submitWithRetry(ctx context.Context, c *client.Client, spec job.Spec, key string) (j job.Job, err error) {
	for try := range 4 {
		if try > 0 {
			select {
			case <-time.After(time.Second << (try - 1)):
			case <-ctx.Done():
				return j, ctx.Err()
			}
		}
		j, err = c.Submit(ctx, spec, key)
		var apiErr *client.Error
		if err == nil || errors.As(err, &apiErr) && apiErr.Status < 500 {
			return j, err
		}
	}
	return j, err
}

func detail(j job.Job) string {
	if j.Reason == "" {
		return ""
	}
	return ": " + j.Reason
}

func ago(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return time.Since(*t).Round(time.Second).String() + " ago"
}

func list(ctx context.Context, c *client.Client, args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	state := fs.String("state", "", "queued, running, succeeded, failed or cancelled")
	all := fs.Bool("all", false, "everyone's jobs (admin)")
	limit := fs.Int("limit", 20, "how many to show, newest first")
	asJSON := fs.Bool("json", false, "print JSON")
	if _, _, err := parse(fs, args); err != nil {
		return err
	}
	jobs, err := c.List(ctx, *state, *all, *limit)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(jobs)
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tUSER\tNAME\tIMAGE\tSTATE\tATTEMPT\tCREATED\tREASON")
	for _, j := range jobs {
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%d\t%s\t%s\n", j.ID, j.User, dash(j.Name), j.Image, j.State, j.Attempt, ago(&j.CreatedAt), clean(j.Reason))
	}
	return w.Flush()
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return clean(s)
}

// clean keeps text on one line and strips terminal control characters.
func clean(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < ' ' || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	if r := []rune(s); len(r) > 80 {
		s = string(r[:79]) + "…"
	}
	return s
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func oneID(pos []string) (int64, error) {
	if len(pos) != 1 {
		return 0, errors.New("want exactly one job ID")
	}
	return parseID(pos[0])
}

func parseID(s string) (int64, error) {
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("%q is not a job ID", s)
	}
	return id, nil
}

func get(ctx context.Context, c *client.Client, args []string) error {
	pos, _, err := parse(flag.NewFlagSet("get", flag.ContinueOnError), args)
	if err != nil {
		return err
	}
	id, err := oneID(pos)
	if err != nil {
		return err
	}
	j, err := c.Get(ctx, id)
	if err != nil {
		return err
	}
	return printJSON(j)
}

func logs(ctx context.Context, c *client.Client, args []string) error {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	follow := fs.Bool("f", false, "keep printing until the job finishes")
	attempt := fs.Int("attempt", 0, "which attempt (default: the latest)")
	pos, _, err := parse(fs, args)
	if err != nil {
		return err
	}
	id, err := oneID(pos)
	if err != nil {
		return err
	}
	return c.Logs(ctx, id, *attempt, *follow, os.Stdout)
}

func cancel(ctx context.Context, c *client.Client, args []string) error {
	pos, _, err := parse(flag.NewFlagSet("cancel", flag.ContinueOnError), args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return errors.New("which job? give at least one ID")
	}
	var errs []error
	for _, p := range pos {
		id, err := parseID(p)
		if err == nil {
			var state job.State
			if state, err = c.Cancel(ctx, id); err == nil {
				msg := "cancelled"
				if state == job.Running {
					msg = "stopping"
				}
				fmt.Printf("job %d %s\n", id, msg)
				continue
			}
		}
		errs = append(errs, fmt.Errorf("job %s: %w", p, err))
	}
	return errors.Join(errs...)
}

func workers(ctx context.Context, c *client.Client, _ []string) error {
	list, err := c.Workers(ctx)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tHOST\tRUNNING\tSLOTS\tLAST SEEN")
	for _, x := range list {
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%s\n", x.ID, x.Hostname, x.Running, x.Slots, ago(&x.LastSeen))
	}
	return w.Flush()
}

func user(ctx context.Context, c *client.Client, args []string) error {
	fs := flag.NewFlagSet("user add", flag.ContinueOnError)
	weight := fs.Int("weight", 1, "share of the cluster compared with other users")
	admin := fs.Bool("admin", false, "may see every job and create users")
	pos, _, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 || pos[0] != "add" {
		return errors.New("usage: jobctl user add NAME [--weight N] [--admin]")
	}
	token, err := c.AddUser(ctx, pos[1], *weight, *admin)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "created %s; this token is shown only once:\n", pos[1])
	fmt.Println(token)
	return nil
}
