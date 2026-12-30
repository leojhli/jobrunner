-- Users own jobs. Only a hash of the API token is stored.
CREATE TABLE users (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       text NOT NULL UNIQUE,
    token_hash bytea NOT NULL UNIQUE,
    is_admin   boolean NOT NULL DEFAULT false,
    -- Share of the cluster relative to other users: weight 2 gets twice weight 1.
    weight     integer NOT NULL DEFAULT 1 CHECK (weight BETWEEN 1 AND 1000),
    -- Virtual finish time of this user's last claimed job (see claim_jobs).
    vtime      double precision NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now()
) WITH (fillfactor = 50);

-- The scheduler's virtual clock. Always exactly one row.
CREATE TABLE scheduler (
    only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    vclock   double precision NOT NULL DEFAULT 0
) WITH (fillfactor = 10);
INSERT INTO scheduler DEFAULT VALUES;

CREATE TABLE workers (
    id         uuid PRIMARY KEY,
    hostname   text NOT NULL,
    slots      integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    last_seen  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id          bigint NOT NULL REFERENCES users (id),
    name             text NOT NULL DEFAULT '',
    image            text NOT NULL,
    command          text[] NOT NULL DEFAULT '{}',
    env              jsonb NOT NULL DEFAULT '{}',
    cpu_millis       integer NOT NULL CHECK (cpu_millis > 0),
    memory_mb        integer NOT NULL CHECK (memory_mb > 0),
    timeout_seconds  integer NOT NULL CHECK (timeout_seconds > 0),
    priority         integer NOT NULL DEFAULT 0,
    max_retries      integer NOT NULL DEFAULT 0 CHECK (max_retries >= 0),
    idempotency_key  text,
    spec_hash        bytea,

    state            text NOT NULL DEFAULT 'queued'
                     CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    -- Goes up by one on every claim and never goes down, so it doubles as a
    -- fencing token: a write carrying an old attempt number is rejected.
    attempt          integer NOT NULL DEFAULT 0,
    failures         integer NOT NULL DEFAULT 0,  -- the job's own fault; limited by max_retries
    infra_failures   integer NOT NULL DEFAULT 0,  -- the platform's fault; limited separately
    run_after        timestamptz NOT NULL DEFAULT now(),
    worker_id        uuid,
    lease_expires_at timestamptz,
    cancel_requested boolean NOT NULL DEFAULT false,
    exit_code        integer,
    reason           text NOT NULL DEFAULT '',

    created_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    finished_at      timestamptz,
    CHECK ((state = 'running') = (worker_id IS NOT NULL AND lease_expires_at IS NOT NULL)),
    CHECK ((state IN ('succeeded', 'failed', 'cancelled')) = (finished_at IS NOT NULL))
);
CREATE INDEX jobs_ready_idx    ON jobs (user_id, priority DESC, id) WHERE state = 'queued';
CREATE INDEX jobs_running_idx  ON jobs (user_id) WHERE state = 'running';
CREATE INDEX jobs_lease_idx    ON jobs (lease_expires_at) WHERE state = 'running';
CREATE INDEX jobs_user_idx     ON jobs (user_id, id DESC);
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE finished_at IS NOT NULL;
CREATE UNIQUE INDEX jobs_idempotency_idx ON jobs (user_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- One row per claim: the full history of who ran what, when, and how it ended.
CREATE TABLE job_attempts (
    job_id      bigint NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt     integer NOT NULL,
    worker_id   uuid NOT NULL,
    started_at  timestamptz NOT NULL,
    finished_at timestamptz,
    outcome     text,
    exit_code   integer,
    reason      text NOT NULL DEFAULT '',
    PRIMARY KEY (job_id, attempt)
);

CREATE TABLE job_logs (
    job_id  bigint NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    seq     integer NOT NULL,
    data    bytea NOT NULL,
    PRIMARY KEY (job_id, attempt, seq)
);

-- claim_jobs hands up to p_max queued jobs to a worker.
--
-- Two separate mechanisms are at work:
--   * Safety (no job claimed twice) comes from FOR UPDATE SKIP LOCKED plus the
--     state = 'queued' check. It does not depend on the advisory lock.
--   * Fairness needs claims to see each other's effects, so they take turns
--     through the advisory lock. This is one server-side call, so a worker that
--     freezes mid-claim cannot keep holding the lock.
--
-- Which user goes next: fewest running jobs per unit of weight, then lowest
-- virtual time (start-time fair queuing), so the shares also hold when jobs are
-- short or there is a single slot. Within a user: priority, then oldest first.
-- Priority never jumps ahead of other users, or everyone would set it to max.
--
-- Handing out jobs one by one, always to the user who is furthest behind, gives
-- the same order as sorting: a user's k-th job has the key they would have after
-- receiving k jobs, and those keys only go up. So the whole batch is one query.
CREATE FUNCTION claim_jobs(p_worker uuid, p_max integer, p_lease interval)
RETURNS SETOF jobs LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
    v_now timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('jobrunner.claim'));
    v_now := clock_timestamp();
    RETURN QUERY
    WITH candidates AS (
        SELECT u.id AS user_id, u.weight::float8 AS weight, coalesce(r.n, 0) AS running,
               greatest(u.vtime, s.vclock) AS vstart, q.id AS job_id,
               row_number() OVER (PARTITION BY u.id ORDER BY q.priority DESC, q.id) - 1 AS k
          FROM users u
          CROSS JOIN scheduler s
          CROSS JOIN LATERAL (
              SELECT j.id, j.priority FROM jobs j
               WHERE j.user_id = u.id AND j.state = 'queued' AND j.run_after <= v_now
               ORDER BY j.priority DESC, j.id
               LIMIT p_max
                 FOR UPDATE SKIP LOCKED
          ) q
          LEFT JOIN (
              SELECT user_id, count(*) AS n FROM jobs WHERE state = 'running' GROUP BY user_id
          ) r ON r.user_id = u.id
    ), picked AS (
        SELECT job_id, user_id, vstart + k / weight AS vtime, 1 / weight AS cost,
               row_number() OVER (ORDER BY (running + k) / weight, vstart + k / weight, user_id) AS place
          FROM candidates
         ORDER BY place LIMIT p_max
    ), claimed AS (
        UPDATE jobs j SET state = 'running', attempt = j.attempt + 1, worker_id = p_worker,
               lease_expires_at = v_now + p_lease, started_at = v_now,
               exit_code = NULL, reason = ''
          FROM picked p WHERE j.id = p.job_id AND j.state = 'queued'
        RETURNING j.*
    ), history AS (
        INSERT INTO job_attempts (job_id, attempt, worker_id, started_at)
        SELECT id, attempt, p_worker, v_now FROM claimed
    ), charge AS (
        UPDATE users u SET vtime = c.vtime
          FROM (SELECT user_id, max(vtime + cost) AS vtime FROM picked GROUP BY user_id) c
         WHERE u.id = c.user_id
    ), tick AS (
        UPDATE scheduler SET vclock = c.vtime
          FROM (SELECT max(vtime) AS vtime FROM picked) c WHERE vclock < c.vtime
    )
    SELECT c.* FROM claimed c JOIN picked p ON p.job_id = c.id ORDER BY p.place;
END $$;

-- settle_attempt records how an attempt ended and decides what happens next.
-- Workers and the reaper both go through it, so the retry rules live in one place.
-- Returns the job's new state, or NULL if the attempt is no longer the current one.
CREATE FUNCTION settle_attempt(p_job bigint, p_attempt integer, p_outcome text,
                               p_exit integer, p_reason text)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    c_max_infra CONSTANT integer := 5;
    j       jobs;
    v_now   timestamptz;
    v_state text;
    v_delay double precision := 0;
    v_tries integer;
BEGIN
    SELECT * INTO j FROM jobs
     WHERE id = p_job AND attempt = p_attempt AND state = 'running' FOR UPDATE;
    IF NOT FOUND THEN RETURN NULL; END IF;
    v_now := clock_timestamp();

    IF p_outcome = 'succeeded' THEN
        v_state := 'succeeded';
    ELSIF j.cancel_requested OR p_outcome = 'cancelled' THEN
        v_state := 'cancelled';
    ELSIF p_outcome = 'released' THEN            -- worker shut down cleanly
        v_state := 'queued';
    ELSIF p_outcome IN ('lost', 'infra_error') THEN
        j.infra_failures := j.infra_failures + 1;
        v_state := CASE WHEN j.infra_failures > c_max_infra THEN 'failed' ELSE 'queued' END;
        -- A lost worker already cost a full lease of waiting; retry at once.
        v_tries := CASE WHEN p_outcome = 'lost' THEN 0 ELSE j.infra_failures END;
    ELSIF p_outcome IN ('failed', 'timed_out', 'oom_killed', 'start_failed') THEN
        j.failures := j.failures + 1;
        v_state := CASE WHEN j.failures > j.max_retries THEN 'failed' ELSE 'queued' END;
        v_tries := j.failures;
    ELSE
        RAISE EXCEPTION 'unknown outcome %', p_outcome;
    END IF;

    -- Exponential backoff: 1s, 2s, 4s ... up to 5 minutes, with 50-100% jitter.
    IF v_state = 'queued' AND coalesce(v_tries, 0) > 0 THEN
        v_delay := least(300, power(2, least(v_tries - 1, 10))) * (0.5 + random() / 2);
    END IF;

    UPDATE job_attempts SET finished_at = v_now, outcome = p_outcome,
           exit_code = p_exit, reason = p_reason
     WHERE job_id = p_job AND attempt = p_attempt;
    UPDATE jobs SET state = v_state, failures = j.failures, infra_failures = j.infra_failures,
           worker_id = NULL, lease_expires_at = NULL, exit_code = p_exit, reason = p_reason,
           run_after = v_now + make_interval(secs => v_delay),
           finished_at = CASE WHEN v_state = 'queued' THEN NULL ELSE v_now END
     WHERE id = p_job;
    RETURN v_state;
END $$;

-- reap_expired takes jobs back from workers that stopped renewing their lease.
-- Any number of workers may call it at once; SKIP LOCKED keeps them apart.
CREATE FUNCTION reap_expired(p_limit integer)
RETURNS TABLE (job_id bigint, attempt integer, new_state text) LANGUAGE plpgsql AS $$
DECLARE r record;
BEGIN
    FOR r IN
        SELECT j.id, j.attempt AS att FROM jobs j
         WHERE j.state = 'running' AND j.lease_expires_at < clock_timestamp()
         ORDER BY j.lease_expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    LOOP
        job_id := r.id;
        attempt := r.att;
        new_state := settle_attempt(r.id, r.att, 'lost', NULL, 'worker stopped responding');
        RETURN NEXT;
    END LOOP;
END $$;
