// Package store is the only code that talks to PostgreSQL. The rules that must
// be atomic (claiming, settling, reaping) are SQL functions in migrations/.
package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"jobrunner/internal/job"
)

//go:embed migrations/*.sql
var migrations embed.FS

var (
	ErrNotFound    = errors.New("not found")
	ErrFinished    = errors.New("job has already finished")
	ErrKeyReused   = errors.New("idempotency key was already used for a different job")
	ErrNameTaken   = errors.New("user name is already taken")
	ErrStale       = errors.New("attempt is no longer current")
	ErrSchemaStale = errors.New("database schema is not up to date")
)

type Store struct{ pool *pgxpool.Pool }

// Open connects and pings. It does not create or change the schema.
func Open(ctx context.Context, url string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database URL: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to database: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Pool exposes the connection pool for benchmarks and tests.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func migrationFiles() ([]string, error) {
	files, err := fs.Glob(migrations, "migrations/*.sql")
	sort.Strings(files)
	return files, err
}

// Migrate applies any missing migrations in one transaction. The advisory lock
// makes it safe for several API replicas to start at the same time.
func (s *Store) Migrate(ctx context.Context) error {
	files, err := migrationFiles()
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('jobrunner.migrate'))`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
			name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		for _, f := range files {
			tag, err := tx.Exec(ctx, `INSERT INTO schema_migrations (name) VALUES ($1) ON CONFLICT DO NOTHING`, f)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			sql, err := migrations.ReadFile(f)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("apply %s: %w", f, err)
			}
		}
		return nil
	})
}

// CheckSchema reports ErrSchemaStale until every migration has been applied.
func (s *Store) CheckSchema(ctx context.Context) error {
	files, err := migrationFiles()
	if err != nil {
		return err
	}
	var n int
	err = s.pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations WHERE name = ANY($1)`, files).Scan(&n)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" { // undefined_table
		return ErrSchemaStale
	}
	if err != nil {
		return err
	}
	if n < len(files) {
		return ErrSchemaStale
	}
	return nil
}

// ---- users ----

type User struct {
	ID     int64  `json:"-"`
	Name   string `json:"name"`
	Weight int    `json:"weight"`
	Admin  bool   `json:"admin"`
}

func hashToken(token string) []byte {
	h := sha256.Sum256([]byte(token))
	return h[:]
}

// NewToken returns 256 random bits. Tokens this strong need no slow hash.
func NewToken() string {
	b := make([]byte, 32)
	rand.Read(b) // never fails (crypto/rand aborts the program instead)
	return "jr_" + hex.EncodeToString(b)
}

func (s *Store) CreateUser(ctx context.Context, u User, token string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO users (name, token_hash, is_admin, weight) VALUES ($1, $2, $3, $4)`,
		u.Name, hashToken(token), u.Admin, u.Weight)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
		return ErrNameTaken
	}
	return err
}

// EnsureAdmin makes sure the named admin exists and uses this token, so that
// changing the deployment's secret also changes the login.
func (s *Store) EnsureAdmin(ctx context.Context, name, token string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO users (name, token_hash, is_admin) VALUES ($1, $2, true)
		ON CONFLICT (name) DO UPDATE SET token_hash = excluded.token_hash, is_admin = true`, name, hashToken(token))
	return err
}

func (s *Store) UserByToken(ctx context.Context, token string) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx, `SELECT id, name, weight, is_admin FROM users WHERE token_hash = $1`,
		hashToken(token)).Scan(&u.ID, &u.Name, &u.Weight, &u.Admin)
	if errors.Is(err, pgx.ErrNoRows) {
		return u, ErrNotFound
	}
	return u, err
}

// ---- jobs, as users see them ----

const jobColumns = `j.id, u.name, j.name, j.image, j.command, j.env, j.cpu_millis, j.memory_mb,
	j.timeout_seconds, j.priority, j.max_retries, j.state, j.attempt, j.failures, j.infra_failures,
	j.cancel_requested, j.exit_code, j.reason, j.created_at, j.run_after, j.started_at, j.finished_at`

func scanJob(row pgx.CollectableRow) (job.Job, error) {
	var j job.Job
	err := row.Scan(&j.ID, &j.User, &j.Name, &j.Image, &j.Command, &j.Env, &j.CPUMillis, &j.MemoryMB,
		&j.TimeoutSeconds, &j.Priority, &j.MaxRetries, &j.State, &j.Attempt, &j.Failures, &j.InfraFailures,
		&j.CancelRequested, &j.ExitCode, &j.Reason, &j.CreatedAt, &j.RunAfter, &j.StartedAt, &j.FinishedAt)
	return j, err
}

// Submit stores a job. With a non-empty key, submitting the same job again
// returns the first one (created = false) instead of queuing a duplicate.
func (s *Store) Submit(ctx context.Context, userID int64, spec job.Spec, key string) (id int64, created bool, err error) {
	raw, err := json.Marshal(spec) // map keys are sorted, so equal specs hash equally
	if err != nil {
		return 0, false, err
	}
	hash := sha256.Sum256(raw)
	var keyArg *string
	if key != "" {
		keyArg = &key
	}
	err = s.pool.QueryRow(ctx, `
		INSERT INTO jobs (user_id, name, image, command, env, cpu_millis, memory_mb,
		                  timeout_seconds, priority, max_retries, idempotency_key, spec_hash)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING id`,
		userID, spec.Name, spec.Image, spec.Command, spec.Env, spec.CPUMillis, spec.MemoryMB,
		spec.TimeoutSeconds, spec.Priority, spec.MaxRetries, keyArg, hash[:]).Scan(&id)
	if err == nil {
		return id, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, false, err
	}
	var same bool
	err = s.pool.QueryRow(ctx, `SELECT id, spec_hash = $3 FROM jobs WHERE user_id = $1 AND idempotency_key = $2`,
		userID, key, hash[:]).Scan(&id, &same)
	if err != nil {
		return 0, false, err
	}
	if !same {
		return 0, false, ErrKeyReused
	}
	return id, false, nil
}

// Get returns a job with its attempts. Admins see every job; anyone else gets
// ErrNotFound for jobs that are not theirs.
func (s *Store) Get(ctx context.Context, u User, id int64) (job.Job, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs j JOIN users u ON u.id = j.user_id
		WHERE j.id = $1 AND (j.user_id = $2 OR $3)`, id, u.ID, u.Admin)
	if err != nil {
		return job.Job{}, err
	}
	j, err := pgx.CollectExactlyOneRow(rows, scanJob)
	if errors.Is(err, pgx.ErrNoRows) {
		return j, ErrNotFound
	}
	if err != nil {
		return j, err
	}
	rows, err = s.pool.Query(ctx, `SELECT attempt, worker_id::text, started_at, finished_at,
		coalesce(outcome, ''), exit_code, reason FROM job_attempts WHERE job_id = $1 ORDER BY attempt`, id)
	if err != nil {
		return j, err
	}
	j.Attempts, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (job.Attempt, error) {
		var a job.Attempt
		err := row.Scan(&a.Attempt, &a.WorkerID, &a.StartedAt, &a.FinishedAt, &a.Outcome, &a.ExitCode, &a.Reason)
		return a, err
	})
	return j, err
}

// Status is the cheap version of Get, for polling.
func (s *Store) Status(ctx context.Context, u User, id int64) (state job.State, attempt int, err error) {
	err = s.pool.QueryRow(ctx, `SELECT state, attempt FROM jobs WHERE id = $1 AND (user_id = $2 OR $3)`,
		id, u.ID, u.Admin).Scan(&state, &attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return state, attempt, err
}

type ListFilter struct {
	State    job.State // "" means any
	AllUsers bool      // honoured only for admins
	Before   int64     // return ids below this; 0 starts from the newest
	Limit    int
}

// List returns jobs newest first, without env (it may hold secrets) or attempts.
func (s *Store) List(ctx context.Context, u User, f ListFilter) ([]job.Job, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs j JOIN users u ON u.id = j.user_id
		WHERE (j.user_id = $1 OR $2) AND ($3 = '' OR j.state = $3) AND ($4 = 0 OR j.id < $4)
		ORDER BY j.id DESC LIMIT $5`, u.ID, u.Admin && f.AllUsers, string(f.State), f.Before, f.Limit)
	if err != nil {
		return nil, err
	}
	jobs, err := pgx.CollectRows(rows, scanJob)
	for i := range jobs {
		jobs[i].Env = nil
	}
	return jobs, err
}

// Cancel stops a queued job at once. For a running job it sets a flag that the
// worker picks up on its next heartbeat. The returned state says which it was.
func (s *Store) Cancel(ctx context.Context, u User, id int64) (job.State, error) {
	var state job.State
	err := s.pool.QueryRow(ctx, `UPDATE jobs SET cancel_requested = true,
			state       = CASE WHEN state = 'queued' THEN 'cancelled' ELSE state END,
			finished_at = CASE WHEN state = 'queued' THEN clock_timestamp() ELSE finished_at END,
			reason      = CASE WHEN state = 'queued' THEN 'cancelled before it started' ELSE reason END
		WHERE id = $1 AND (user_id = $2 OR $3) AND state IN ('queued', 'running')
		RETURNING state`, id, u.ID, u.Admin).Scan(&state)
	if !errors.Is(err, pgx.ErrNoRows) {
		return state, err
	}
	state, _, err = s.Status(ctx, u, id)
	if err != nil {
		return "", err
	}
	if state == job.Cancelled {
		return state, nil // cancelling twice is fine
	}
	return state, ErrFinished
}

// ---- jobs, as workers see them ----

// Ref names one attempt of one job.
type Ref struct {
	JobID   int64
	Attempt int
}

func splitRefs(refs []Ref) (ids []int64, attempts []int32) {
	ids, attempts = make([]int64, len(refs)), make([]int32, len(refs))
	for i, r := range refs {
		ids[i], attempts[i] = r.JobID, int32(r.Attempt)
	}
	return ids, attempts
}

func (s *Store) RegisterWorker(ctx context.Context, id, hostname string, slots int) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO workers (id, hostname, slots) VALUES ($1, $2, $3)`, id, hostname, slots)
	return err
}

func (s *Store) RemoveWorker(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, id)
	return err
}

// Claim leases up to max queued jobs to the worker.
func (s *Store) Claim(ctx context.Context, workerID string, max int, lease time.Duration) ([]job.Job, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+jobColumns+` FROM claim_jobs($1, $2, $3) j JOIN users u ON u.id = j.user_id`,
		workerID, max, lease)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanJob)
}

// Heart sends a worker's heartbeats over a connection of its own, so that claims
// and log writes using up the pool can never delay one.
type Heart struct{ pool *pgxpool.Pool }

func (s *Store) OpenHeart(ctx context.Context) (*Heart, error) {
	cfg := s.pool.Config()
	cfg.MaxConns, cfg.MinConns = 1, 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Heart{pool: pool}, nil
}

func (h *Heart) Close() { h.pool.Close() }

// Beat renews the leases on refs. The result maps each attempt the worker
// still holds to whether its job should be cancelled. Anything missing from the
// result belongs to someone else now and must be stopped.
func (h *Heart) Beat(ctx context.Context, workerID string, refs []Ref, lease time.Duration) (map[Ref]bool, error) {
	ids, attempts := splitRefs(refs)
	rows, err := h.pool.Query(ctx, `
		WITH seen AS (UPDATE workers SET last_seen = clock_timestamp() WHERE id = $1)
		UPDATE jobs j SET lease_expires_at = clock_timestamp() + $4
		  FROM unnest($2::bigint[], $3::int[]) AS held (id, attempt)
		 WHERE j.id = held.id AND j.attempt = held.attempt AND j.state = 'running'
		RETURNING j.id, j.attempt, j.cancel_requested`, workerID, ids, attempts, lease)
	if err != nil {
		return nil, err
	}
	held := make(map[Ref]bool, len(refs))
	var r Ref
	var cancel bool
	_, err = pgx.ForEachRow(rows, []any{&r.JobID, &r.Attempt, &cancel}, func() error {
		held[r] = cancel
		return nil
	})
	return held, err
}

// Finish records how an attempt ended and returns the job's new state, which is
// queued if it will be retried. ErrStale means the attempt was already replaced.
func (s *Store) Finish(ctx context.Context, r Ref, o job.Outcome, exit *int, reason string) (job.State, error) {
	var state *string
	err := s.pool.QueryRow(ctx, `SELECT settle_attempt($1, $2, $3, $4, $5)`,
		r.JobID, r.Attempt, string(o), exit, reason).Scan(&state)
	if err != nil {
		return "", err
	}
	if state == nil {
		return "", ErrStale
	}
	return job.State(*state), nil
}

type Reaped struct {
	Ref
	State job.State
}

// Reap takes back jobs whose lease has run out.
func (s *Store) Reap(ctx context.Context, limit int) ([]Reaped, error) {
	rows, err := s.pool.Query(ctx, `SELECT job_id, attempt, new_state FROM reap_expired($1)`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Reaped, error) {
		var r Reaped
		err := row.Scan(&r.JobID, &r.Attempt, &r.State)
		return r, err
	})
}

// Live returns the subset of refs that are still running according to the database.
func (s *Store) Live(ctx context.Context, refs []Ref) (map[Ref]bool, error) {
	ids, attempts := splitRefs(refs)
	rows, err := s.pool.Query(ctx, `SELECT j.id, j.attempt FROM jobs j
		JOIN unnest($1::bigint[], $2::int[]) AS r (id, attempt) ON j.id = r.id AND j.attempt = r.attempt
		WHERE j.state = 'running'`, ids, attempts)
	if err != nil {
		return nil, err
	}
	live := make(map[Ref]bool, len(refs))
	var r Ref
	_, err = pgx.ForEachRow(rows, []any{&r.JobID, &r.Attempt}, func() error {
		live[r] = true
		return nil
	})
	return live, err
}

// Prune deletes jobs that finished before the retention window, plus workers
// that have not been heard from in five minutes.
func (s *Store) Prune(ctx context.Context, keep time.Duration, limit int) (int64, error) {
	if _, err := s.pool.Exec(ctx, `DELETE FROM workers WHERE last_seen < now() - interval '5 minutes'`); err != nil {
		return 0, err
	}
	tag, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE id IN (
		SELECT id FROM jobs WHERE finished_at < now() - $1::interval ORDER BY finished_at LIMIT $2)`, keep, limit)
	return tag.RowsAffected(), err
}

func (s *Store) Workers(ctx context.Context) ([]job.Worker, error) {
	rows, err := s.pool.Query(ctx, `SELECT w.id::text, w.hostname, w.slots, w.started_at, w.last_seen,
		(SELECT count(*) FROM jobs j WHERE j.state = 'running' AND j.worker_id = w.id)
		FROM workers w ORDER BY w.started_at`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (job.Worker, error) {
		var w job.Worker
		err := row.Scan(&w.ID, &w.Hostname, &w.Slots, &w.StartedAt, &w.LastSeen, &w.Running)
		return w, err
	})
}

// ---- logs ----

type LogChunk struct {
	Attempt int
	Seq     int
	Data    []byte
}

// AppendLog stores output, but only while the attempt is still current.
func (s *Store) AppendLog(ctx context.Context, r Ref, seq int, data []byte) error {
	tag, err := s.pool.Exec(ctx, `INSERT INTO job_logs (job_id, attempt, seq, data)
		SELECT $1, $2, $3, $4 WHERE EXISTS (
			SELECT 1 FROM jobs WHERE id = $1 AND attempt = $2 AND state = 'running')
		ON CONFLICT (job_id, attempt, seq) DO UPDATE SET data = excluded.data`, r.JobID, r.Attempt, seq, data)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrStale
	}
	return err
}

// ReadLog returns the chunks after (attempt, seq), up to and including attempt last.
func (s *Store) ReadLog(ctx context.Context, jobID int64, attempt, seq, last, limit int) ([]LogChunk, error) {
	rows, err := s.pool.Query(ctx, `SELECT attempt, seq, data FROM job_logs
		WHERE job_id = $1 AND (attempt, seq) > ($2, $3) AND attempt <= $4
		ORDER BY attempt, seq LIMIT $5`, jobID, attempt, seq, last, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[LogChunk])
}

// ---- numbers for the dashboard ----

type QueueStats struct {
	User      string
	Queued    int64
	Running   int64
	OldestAge float64 // seconds the longest-waiting ready job has been waiting
}

func (s *Store) QueueStats(ctx context.Context) ([]QueueStats, error) {
	rows, err := s.pool.Query(ctx, `SELECT u.name, q.queued, r.running, q.oldest
		FROM users u
		CROSS JOIN LATERAL (SELECT count(*) AS queued,
			coalesce(extract(epoch FROM clock_timestamp() - min(run_after) FILTER (WHERE run_after <= clock_timestamp())), 0)::float8 AS oldest
			FROM jobs WHERE user_id = u.id AND state = 'queued') q
		CROSS JOIN LATERAL (SELECT count(*) AS running FROM jobs WHERE user_id = u.id AND state = 'running') r`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[QueueStats])
}

// NewUUID returns a random (version 4) UUID.
func NewUUID() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
