# Fleet health

What `orqestra fleet status` and `orqestra fleet metrics` report, what each figure and finding means, how to
alert on them and scrape them, and what they cannot see. The commands, their flags and their exit codes are in
[docs/usage.md](usage.md#fleet-health).

## What a read is

- **One snapshot.** Each run reads the database once, in one `REPEATABLE READ, READ ONLY` transaction, and measures
  every age against one instant taken in the database. Nothing it reports comes from a local clock, and no figure
  mixes two moments.
- **Aggregates only.** The read returns counts and ages. It never selects a payload, a result, shared data, an
  error message or a worker id: workers are counted, never named.
- **No service.** Orqestra runs no metrics endpoint and opens no port ([DEC-054](decisions.md), DEC-091). Every
  worker and every operator reads the same database, so any host that can reach it can report for the whole fleet,
  including when no worker is running.
- **Nothing is kept between runs.** A figure "in the window" is what the database holds for the last `--window`
  (15 minutes by default) at the moment of the read. It is a gauge, not a counter, so a scraper's `rate()` or
  `increase()` is wrong on it. Trends come from the scraper storing successive reads.

## The figures

Each figure is in the JSON of `fleet status` and in the text of `fleet metrics`; the two come from the same read.

| Figure | JSON (`fleet status`) | Metric (`fleet metrics`) |
| --- | --- | --- |
| Queued tasks, by kind | `queues[].queued` | `orqestra_tasks{kind,state="queued"}` |
| Queued tasks whose retry delay has passed | `queues[].eligible` | `orqestra_queue_eligible{kind}` |
| Queued tasks still waiting out a retry delay | `queues[].delayed` | (queued minus eligible) |
| Tasks of a staged job's later stages, waiting for the stage below | `queues[].blocked` | `orqestra_tasks{kind,state="blocked"}` |
| Age of the oldest eligible queued task | `queues[].oldest_eligible_age_seconds` | `orqestra_queue_oldest_age_seconds{kind}` |
| Whether the kind was claimed within the claim look-back | `queues[].claimed_in_window` | (JSON only) |
| Running attempts, by kind | `running[].running` | `orqestra_attempts_running{kind}` and `orqestra_tasks{kind,state="running"}` |
| Running attempts whose lease has ended, not yet revoked | `running[].expired_unrevoked` | `orqestra_attempts_expired_unrevoked{kind}` |
| Running attempts near their deadline | `running[].near_deadline` | `orqestra_attempts_near_deadline{kind}` |
| Running attempts with a cancellation requested | `running[].cancel_requested` | (JSON only) |
| Recovery lag: how long ago the oldest unrevoked lease ended | `recovery_lag_seconds` (`null` when none waits) | `orqestra_recovery_lag_seconds` (0 when none waits) |
| Attempts finished in the window, by kind and state | `finished_in_window` | `orqestra_attempts_finished_window{kind,state}` |
| Failed attempts in the window, by error class and failure kind | `failed_in_window` | `orqestra_attempts_failed_window{kind,error_type,failure_kind}` |
| Revoked attempts in the window, by reason | `revoked_in_window` | `orqestra_attempts_revoked_window{kind,reason}` |
| Distinct workers seen | `workers_seen_in_window` | `orqestra_workers_seen_window` |
| The findings | `findings` | `orqestra_finding{code,kind,severity}` (1 each) |
| No finding of severity error | `healthy` | `orqestra_fleet_healthy` (1 or 0) |
| How long the read took | `read_seconds` | `orqestra_fleet_read_seconds` |

What some of them mean exactly:

- **A queued task's age** runs from the later of when it was last updated and when its retry delay ended. A task
  requeued after a failure starts a new wait, so an old task retried a minute ago does not read as an hour old.
- **Near the deadline** means at most 10% of the attempt's own span (from its start to its execution deadline) is
  left. It is a share, so a short attempt and a long one are judged alike.
- **Recovery lag** is fleet-wide, not per kind: any live worker's sweep revokes any kind's expired attempts.
- **A worker is seen** when it holds a running attempt or finished one within the window. A worker that is running
  but has claimed nothing is not seen (see [What it cannot see](#what-it-cannot-see)).
- **Failure kinds** are `transient`, `permanent` and `unclassified`; **revocation reasons** are `lease_expired`,
  `deadline_exceeded` and `cancellation_grace_expired`.

## The findings

A finding is a closed code, a severity, the kind it is about (empty for a fleet-wide finding), the measured value
and the threshold it passed. The thresholds are fixed defaults; they are not flags yet.

| Code | Severity | Fires when | Look first at |
| --- | --- | --- | --- |
| `kind_unclaimed` | error | A kind has eligible work waiting more than 15 minutes, no attempt of it started within the claim look-back, and none is running. | Whether any worker registers the kind, and whether any worker is running at all. |
| `recovery_lagging` | error | The oldest lease that ended without a revocation ended more than 5 minutes ago (fleet-wide). | Whether any worker is running: only a live worker's sweep revokes. |
| `queue_aging` | warning | A kind's oldest eligible task has waited more than 30 minutes, and the kind is not unclaimed. | Whether there are enough workers for the kind, or one long attempt holds the only worker. |
| `deadline_pressure` | warning | More than half of a kind's running attempts are near their deadline. | Stuck handlers, a slow provider, or an execution timeout too short for the work. |
| `failures_rising` | warning | At least 20% of a kind's attempts finished in the window failed `permanent` or `unclassified`, over at least 10 finished. Transient failures are reported but never counted. | `failed_in_window` for the error class, then the job's own summary. |
| `revocations_rising` | warning | At least 10% of a kind's attempts finished in the window were revoked as `lease_expired` or `deadline_exceeded`, over at least 10 finished. A revocation at the end of a requested cancellation's grace is reported but never counted. | Workers dying or being killed, or stuck handlers. |

- **The claim look-back** is `max(--window, 15 minutes)`, so a short `--window` cannot make a kind look unclaimed.
- **A busy kind is never unclaimed.** A kind with a running attempt can only be `queue_aging`, however long the
  attempt runs.
- **`kind_unclaimed` and `queue_aging` exclude each other** for one kind: an unclaimed kind is reported once, as the
  error.

## Alerting on `--check`

`orqestra fleet status --check` exits:

| Exit | Meaning |
| --- | --- |
| 0 | No finding at or above `--severity` (default `error`). |
| 3 | At least one finding at or above `--severity`. |
| 1 | The read did not happen: no database URL, the database unreachable or timed out, or the schema not current. |
| 2 | The command line was refused (a bad duration, or `--severity` without `--check`). |

**Alert on every exit that is not 0.** Exit 1 means nobody knows the fleet's health; it is never reported as
healthy, and it is not a finding either. Two examples, with illustrative paths and intervals:

```bash
# cron, every five minutes: mail the JSON when the check fails or cannot run
*/5 * * * * orqestra fleet status --check > /tmp/orqestra-fleet.json || mail -s "orqestra fleet: exit $?" ops@example.com < /tmp/orqestra-fleet.json
```

```bash
# a container health probe that also fails on warnings
orqestra fleet status --check --severity warning
```

## Scraping the metrics

`orqestra fleet metrics --output PATH` replaces `PATH` with the metrics text atomically: it writes a temporary file
in the same directory and renames it over `PATH`, so a reader sees the old file or the new one, never part of one.
Two runs that overlap never interleave; the last to finish wins. A run that fails leaves `PATH` as it was. An
existing file keeps its permissions; a new one gets what the umask allows.

For Prometheus's node-exporter, point its textfile collector at a directory and write there from cron. The
collector reads only files ending in `.prom`; the temporary file's name ends in `.tmp`, so it is never read.

```bash
# node-exporter started with --collector.textfile.directory=/var/lib/node_exporter/textfile
* * * * * orqestra fleet metrics --output /var/lib/node_exporter/textfile/orqestra.prom
```

Two example alert rules (illustrative, not shipped):

```yaml
groups:
  - name: orqestra
    rules:
      - alert: OrqestraFleetUnhealthy
        expr: orqestra_fleet_healthy == 0
        for: 10m
      - alert: OrqestraFleetMetricsStale
        expr: time() - node_textfile_mtime_seconds{file=~".*orqestra.prom"} > 300
```

The second rule matters as much as the first: if the cron job stops or every read fails, the file simply stops
changing, and nothing in it says so.

## What a read costs

As an indication only: on one machine, against a local PostgreSQL 16 holding 1,000,000 tasks in the fleet shape
described in [benchmarks/results/fleet_read.md](../benchmarks/results/fleet_read.md), the whole read took 431 ms
cold and 285 ms warm (median). Each statement, its plan and the method are on that page; another machine, another
shape or a busier database will differ.
`--timeout` (5 seconds by default) bounds the connection and each statement, so a slow or unreachable database ends
the run with exit 1 rather than holding it.

## What it cannot see

- **Idle workers.** Workers are seen only through their attempts. A worker that is running but has claimed nothing
  in the window does not count, and an empty fleet reads the same as a stopped one.
- **Which kinds a worker supports.** The database records claims, not registrations. `kind_unclaimed` means "no
  claim seen and nothing running": no worker runs the kind, or none is running at all.
- **A stuck handler before its deadline.** Its heartbeat keeps its lease alive. `deadline_pressure` shows many
  attempts near their deadline at once, and `revocations_rising` shows them revoked afterwards, both in aggregate.
- **One job.** For a job's progress, result, summary or provider usage, use `orqestra job status`, `job summary`
  and `job usage` ([docs/usage.md](usage.md)).
- **History.** Each run is one snapshot. Nothing is stored, so a trend needs a scraper, and a problem that starts
  and ends between two runs is seen only through what finished in the window.
- **Anything while nobody runs it.** Nothing runs the read on a schedule; cron, a probe or a scraper has to.

## Which role runs it

The read needs `SELECT` only. It runs as `orqestra_app` from [docs/database-roles.md](database-roles.md), but a
monitoring host is better given the optional observer role,
[`orqestra_observer`](database-roles.md#an-optional-read-only-observer). The observer can read only the columns the
fleet commands read, and it can't write. Point the commands at it:

```sh
ORQESTRA_DATABASE_URL=postgresql://orqestra_observer@db.example.internal/orqestra orqestra fleet status --check
ORQESTRA_DATABASE_URL=postgresql://orqestra_observer@db.example.internal/orqestra \
    orqestra fleet metrics --output /var/lib/node_exporter/textfile/orqestra.prom
```

Keep its password out of the command line (a `~/.pgpass` file or `PGPASSWORD` in the job's environment). The
observer can run no other `orqestra` command: `job status`, `job summary`, `job usage` and `job routing` read
columns it isn't granted, and are refused with a permission error (exit 1). The observer can list which hosts ran
attempts (`attempts.worker_id`), although the fleet read itself only counts them.

<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->
