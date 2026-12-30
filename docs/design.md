# Design

## The guarantee

At any moment at most one container is running for a job, and every accepted job reaches a final state as long as some worker is alive. Jobs run at least once, not exactly once: if a worker dies after a job did something but before that was recorded, the job runs again. No scheduler can avoid this for arbitrary containers. `JOBRUNNER_JOB_ID` stays the same across attempts, so a job can use it to notice repeats.

## Why PostgreSQL is the queue

Queue, state, history and logs change together, and one transaction keeps them consistent. A separate broker would add a second system that can disagree with the first. The cost is a ceiling on throughput, but starting a container takes far longer than claiming a job, so the queue is not the bottleneck.

## Life of a job

```
queued ──claim──> running ──> succeeded | failed | cancelled
   ^                 │
   └── retry / lost ─┘
```

`claim_jobs`, `settle_attempt` and `reap_expired` are SQL functions, so each step is one atomic statement and the retry rules exist in one place.

## Never two at once

There are three layers, because each covers a hole in the one before.

1. **The claim.** `FOR UPDATE SKIP LOCKED` plus a check of the state. A test removes the fairness lock and confirms that claims are still exclusive without it.
2. **The attempt number.** It rises with every claim. Results, logs and heartbeats carry it, and the database rejects old ones. A worker that froze and woke up cannot overwrite its successor.
3. **The pod name.** The first two protect the *database*, but a dead worker's container keeps running. All attempts of job 42 use the name `job-42`, so Kubernetes refuses a second one. A new attempt deletes an older pod and waits until it is really gone. A worker that finds a *newer* attempt's pod leaves it alone.

If a node vanishes, its pod stays in `Terminating` until the node returns or is removed from the cluster, and the job waits. That is deliberate: forcing it could start a second copy while the first still runs.

## Leases

A worker renews all its leases with one query every third of the lease, over a connection of its own. (An early version shared the pool, and a test showed that heavy log traffic could then cost a healthy worker its jobs.) After four fifths of the lease without a successful renewal, it stops its jobs itself. That is counted from *before* the last request was sent, so the worker always gives up before the database does. All lease times use the database's clock.

Every worker looks for expired leases once a second, so recovery does not depend on any particular process.

## Fair sharing

The next slot goes to the user with the fewest running jobs per unit of weight. Ties go to the lowest *virtual time*, which rises by 1/weight with each job. That keeps shares right even with one slot, where nothing else is ever running. A user returning from a break starts at the current virtual time, so idle time cannot be saved up.

Priority applies only within a user. Across users, everyone would simply set the highest.

## Retries

| How the attempt ended | Counts against | Wait |
|---|---|---|
| Non-zero exit, timeout, out of memory, bad image or command | `max_retries` | 1 s, 2 s, 4 s … up to 5 min, minus up to half at random |
| Worker died | 5 platform failures | none |
| Eviction, drained node, pod could not start in time | 5 platform failures | as above |
| Worker shut down cleanly | nothing | none |

The platform limit exists so that a job which keeps killing its worker cannot circulate forever.

## Security

Jobs are treated as hostile code. Their pods have no Kubernetes credentials, no Linux capabilities and no way to gain privileges, and they have CPU, memory and disk limits. A NetworkPolicy lets them reach the public internet but nothing private: not the database, the API, other jobs or cloud metadata. Workers may only manage pods, and only in the jobs namespace. API tokens are stored as hashes, and users see only their own jobs.

This is ordinary container isolation with a shared kernel. To run code from strangers, add gVisor or Kata.

## Known limits

- Fairness counts jobs, not CPU or memory.
- Output is capped at 10 MB per attempt and lives in PostgreSQL. Larger volumes belong in object storage.
- A worker that restarts, for example during a deployment, gives its jobs 30 seconds and then hands them back, and they start over.
- Environment variables are stored as plain text in the database. Do not pass long-lived secrets in them.
- The API speaks plain HTTP. Put TLS in front before exposing it.
