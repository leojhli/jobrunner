// Package job holds the types and validation rules shared by the API, the
// worker and the command-line tool.
package job

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

type State string

const (
	Queued    State = "queued"
	Running   State = "running"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Cancelled State = "cancelled"
)

// Terminal reports whether the job will never run again.
func (s State) Terminal() bool { return s == Succeeded || s == Failed || s == Cancelled }

func (s State) Valid() bool { return s == Queued || s == Running || s.Terminal() }

// Outcome says how a single attempt ended. The retry rules for each one are in
// the settle_attempt database function.
type Outcome string

const (
	OutcomeSucceeded   Outcome = "succeeded"
	OutcomeFailed      Outcome = "failed"       // non-zero exit
	OutcomeTimedOut    Outcome = "timed_out"    // ran past its timeout
	OutcomeOOMKilled   Outcome = "oom_killed"   // went over its memory limit
	OutcomeStartFailed Outcome = "start_failed" // bad image or command
	OutcomeCancelled   Outcome = "cancelled"
	OutcomeInfraError  Outcome = "infra_error" // the platform's fault, not the job's
	OutcomeReleased    Outcome = "released"    // handed back by a worker shutting down
	OutcomeLost        Outcome = "lost"        // lease ran out; only the reaper sets this
)

// Spec is what a user submits.
type Spec struct {
	Name           string            `json:"name,omitempty"`
	Image          string            `json:"image"`
	Command        []string          `json:"command,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	CPUMillis      int               `json:"cpu_millis,omitempty"`
	MemoryMB       int               `json:"memory_mb,omitempty"`
	TimeoutSeconds int               `json:"timeout_seconds,omitempty"`
	Priority       int               `json:"priority,omitempty"`
	MaxRetries     int               `json:"max_retries,omitempty"`
}

type Job struct {
	ID   int64  `json:"id"`
	User string `json:"user"`
	Spec
	State           State      `json:"state"`
	Attempt         int        `json:"attempt"`
	Failures        int        `json:"failures"`
	InfraFailures   int        `json:"infra_failures"`
	CancelRequested bool       `json:"cancel_requested,omitempty"`
	ExitCode        *int       `json:"exit_code,omitempty"`
	Reason          string     `json:"reason,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	RunAfter        time.Time  `json:"run_after"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	Attempts        []Attempt  `json:"attempts,omitempty"`
}

type Attempt struct {
	Attempt    int        `json:"attempt"`
	WorkerID   string     `json:"worker_id"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Outcome    Outcome    `json:"outcome,omitempty"`
	ExitCode   *int       `json:"exit_code,omitempty"`
	Reason     string     `json:"reason,omitempty"`
}

type Worker struct {
	ID        string    `json:"id"`
	Hostname  string    `json:"hostname"`
	Slots     int       `json:"slots"`
	Running   int       `json:"running"`
	StartedAt time.Time `json:"started_at"`
	LastSeen  time.Time `json:"last_seen"`
}

// Limits a single job may ask for.
const (
	DefaultCPUMillis = 250
	DefaultMemoryMB  = 128
	DefaultTimeout   = 10 * 60

	MaxCPUMillis  = 8000
	MaxMemoryMB   = 16384
	MaxTimeout    = 24 * 60 * 60
	MaxRetries    = 10
	MaxPriority   = 100
	maxNameLen    = 100
	maxImageLen   = 512
	maxArgs       = 256
	maxCommandLen = 64 << 10
	maxEnvLen     = 64 << 10
)

var (
	imageRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/@-]*$`)
	envRE   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// Normalize fills in defaults and rejects anything outside the limits. The
// returned error lists every problem, not just the first.
func (s *Spec) Normalize() error {
	if s.CPUMillis == 0 {
		s.CPUMillis = DefaultCPUMillis
	}
	if s.MemoryMB == 0 {
		s.MemoryMB = DefaultMemoryMB
	}
	if s.TimeoutSeconds == 0 {
		s.TimeoutSeconds = DefaultTimeout
	}
	if s.Command == nil {
		s.Command = []string{}
	}
	if s.Env == nil {
		s.Env = map[string]string{}
	}

	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	between := func(what string, v, lo, hi int) {
		if v < lo || v > hi {
			bad("%s must be between %d and %d, got %d", what, lo, hi, v)
		}
	}
	text := func(what, v string) {
		if strings.ContainsRune(v, 0) || strings.ToValidUTF8(v, "") != v {
			bad("%s must be valid UTF-8 without NUL bytes", what)
		}
	}

	switch {
	case s.Image == "":
		bad("image is required")
	case len(s.Image) > maxImageLen || !imageRE.MatchString(s.Image):
		bad("image %.80q is not a valid image reference", s.Image)
	}
	if len(s.Name) > maxNameLen {
		bad("name is longer than %d bytes", maxNameLen)
	}
	text("name", s.Name)
	if len(s.Command) > maxArgs {
		bad("command has more than %d arguments", maxArgs)
	}
	size := 0
	for _, a := range s.Command {
		size += len(a)
		text("command", a)
	}
	if size > maxCommandLen {
		bad("command is longer than %d bytes", maxCommandLen)
	}
	size = 0
	for k, v := range s.Env {
		size += len(k) + len(v)
		if !envRE.MatchString(k) {
			bad("env name %.80q is not valid", k)
		}
		text("env "+k, v)
	}
	if size > maxEnvLen {
		bad("env is larger than %d bytes", maxEnvLen)
	}
	between("cpu_millis", s.CPUMillis, 10, MaxCPUMillis)
	between("memory_mb", s.MemoryMB, 8, MaxMemoryMB)
	between("timeout_seconds", s.TimeoutSeconds, 1, MaxTimeout)
	between("max_retries", s.MaxRetries, 0, MaxRetries)
	between("priority", s.Priority, -MaxPriority, MaxPriority)
	return errors.Join(errs...)
}
