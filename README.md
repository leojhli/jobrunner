# jobrunner

[![ci](https://github.com/leojhli/jobrunner/actions/workflows/ci.yml/badge.svg)](https://github.com/leojhli/jobrunner/actions/workflows/ci.yml)

Submit a container, and jobrunner queues it, runs it on Kubernetes, retries it if it fails, and keeps its output. If a worker dies in the middle of a job, another one picks the job up about ten seconds later.

Written in Go on PostgreSQL and Kubernetes, with Prometheus and Grafana for monitoring and Terraform for AWS.

> **Status:** every push is tested on a real Kubernetes cluster (kind) with real containers. It has not been deployed to AWS yet.

```
$ jobctl submit --follow --retries 2 --memory 64Mi busybox:1.37 -- echo hello
job 1 queued
hello
job 1 succeeded
```

## How it works

```
jobctl ──HTTP──> API (2 replicas) ──> PostgreSQL <── workers (3 replicas) ──> one pod per job
                                      queue, leases,      claim, heartbeat,
                                      logs, history       recover, clean up
```

| Problem | Answer |
|---|---|
| Two workers must not run the same job | Claims use `FOR UPDATE SKIP LOCKED`. Every claim also gets a new attempt number, and writes with an old number are rejected. |
| A worker dies mid-job | Jobs are leased for 10 seconds and renewed by heartbeats. Any live worker takes back expired ones. |
| The dead worker's container is still running | Every attempt of a job uses the same pod name, so Kubernetes allows only one. The next attempt waits until the old pod is gone. |
| A worker loses the database but keeps running | It stops its own jobs before their lease runs out. |
| One user floods the queue | Slots are shared between users by weight. Priority only orders a user's own jobs. |
| Platform trouble uses up a job's retries | Job failures and platform failures are counted separately. |

[docs/design.md](docs/design.md) explains the reasoning and the limits. Jobs run **at least once**: after a crash a job starts again from the beginning, so it should be safe to repeat.

## Run it locally

You need Docker, [kind](https://kind.sigs.k8s.io), kubectl, Go 1.27 or newer, and bash (Git Bash works on Windows).

```bash
scripts/local-up.sh
export JOBCTL_TOKEN=$(cat .local/admin-token)
go install ./cmd/jobctl

jobctl submit --follow busybox:1.37 -- echo hello
jobctl submit --cpu 500m --memory 256Mi --timeout 5m --retries 3 --priority 10 python:3.13-alpine -- python -c 'print(2**64)'
jobctl list
jobctl logs -f 2
jobctl cancel 2
jobctl user add alice --weight 2     # prints alice's token once
```

Grafana is at http://localhost:3000. `scripts/local-down.sh` removes everything.

For AWS, read [docs/aws.md](docs/aws.md) first, because it costs money.

## Tests

```bash
export JR_TEST_DATABASE_URL='postgres://postgres@localhost:5432/postgres?sslmode=disable'
go test ./...                       # needs PostgreSQL; tests clean up after themselves
go test -tags e2e -v ./test/e2e     # needs the local cluster and JOBCTL_TOKEN
```

The first set covers racing claims, fairness, network partitions, stale workers, retries and permissions. The second uses real containers to check memory and CPU limits, network isolation, and a worker killed with SIGKILL. CI runs both on every push, the second on a fresh kind cluster.

## Benchmarks

Measured on 27 December 2026 on a desktop (Intel i5-10400F, 6 cores, 16 GB, Windows 11, NVMe) with PostgreSQL 17.7 at its default durability, everything on the one machine, and other programs open.

These use the `sim` executor, which **acts jobs out without starting containers**. They measure the queue, not container throughput.

| | Result |
|---|---|
| Queue throughput, 4 workers with 16 slots each, 10,000 jobs, median of 3 runs | 106,625 jobs/min |
| Claim speed on a 25,000-job queue, before and after making it one query, median of 3 | 807 → 2,049 jobs/s |
| Worker processes killed while busy | 5 |
| Jobs interrupted, lost, or run twice at once | 18, 0, 0 |
| Kill to running again, 10 s lease | median 9.2 s, worst 10.2 s |

**Not measured yet:** speed and recovery time with real containers. The cluster tests check that recovery works, not how long it takes. With the local cluster up:

```bash
go build -o bin/ ./cmd/bench
export JOBCTL_SERVER=http://localhost:8080 JOBCTL_TOKEN=$(cat .local/admin-token)
bin/bench throughput -image busybox:1.37 -jobs 200 -- true
bin/bench chaos -image busybox:1.37 -kill-cmd "bash scripts/kill-worker.sh" -jobs 60 -kills 5 -every 15s -- sleep 10
```

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `JR_DATABASE_URL` | required | PostgreSQL address (API and worker) |
| `JR_ADMIN_TOKEN` | none | Token for the `admin` user, at least 20 characters (API) |
| `JR_SLOTS` | 4 (8 in the Kubernetes files) | Jobs one worker runs at once |
| `JR_LEASE` | `10s` | Shorter recovers faster but tolerates shorter stalls |
| `JR_DRAIN` | `30s` | How long running jobs may continue when a worker is asked to stop |
| `JR_START_TIMEOUT` | `5m` | How long a pod may take to start, including the image download |
| `JR_RETENTION` | `168h` | How long finished jobs and their output are kept; `0` keeps them forever |
| `JR_EXECUTOR` | `kubernetes` | `sim` acts jobs out, for tests and benchmarks |

## Layout

```
cmd/              jobrunner-api, jobrunner-worker, jobctl, bench
internal/store    every database query; the core rules are SQL functions in migrations/
internal/worker   claiming, heartbeats, recovery, shutdown
internal/executor running a job as a pod, or acting it out
internal/api      HTTP API
deploy/k8s        base, local and AWS setups, Prometheus, Grafana
deploy/terraform  AWS
```
