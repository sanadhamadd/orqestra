"""The cost of the fleet read at scale (PLAN-X1 R3, X1-4).

``read_fleet_snapshot`` runs a fixed set of aggregate statements in one
read-only transaction. This module measures each statement on its own, and the
whole read, over a database filled to a given number of tasks, so the cost of
the statements that scan ``attempts`` (it has no index on ``finished_at`` or
``started_at``) is known before anyone relies on the read.

**The fill.** For each size it fills a fresh, migrated schema with bulk SQL, not
``submit_job`` (a million submissions would take hours), through the schema's
own rules: tasks are inserted queued with ``attempt_count`` 0, claimed by moving
them ``queued -> running`` with ``+1``, a retried task goes round once more, and
only then do they reach their final state. Staged tasks stay queued or blocked,
so the stage barrier is never crossed. Of every size:

- 10% queued, a quarter of the plain ones waiting out a retry delay;
- 3% blocked, in staged jobs whose stage 0 is queued;
- 2% running, a tenth of them near their deadline and a tenth with an expired lease;
- 10% finished in the window: succeeded, failed (every failure kind), revoked
  (every reason) and cancelled; every seventh finished task took two attempts;
- the rest finished hours to days before the window, the history a real fleet keeps.

Payloads and results are ``{}``: the read never touches them. ``tasks`` and
``attempts`` are then rewritten with ``VACUUM (FULL, ANALYZE)``, so every size is
read over compact heaps of its own live rows.

**What is measured.** Each statement of ``persistence.fleet.STATEMENTS``, imported
so the measured text is the read's own, runs in the read's own transaction
(``REPEATABLE READ, READ ONLY``, the local timeout, the instant bound), and is
timed by the client (``time.perf_counter``); ``EXPLAIN (ANALYZE, BUFFERS, FORMAT
JSON)`` records its plan. The whole ``read_fleet_snapshot`` is timed the same way.

- *cold*: one run on a freshly started server, so ``shared_buffers`` is empty.
  It needs ``--container``, a dedicated ``orqestra-bench-*`` container that the
  tool restarts before each cold run. A restart does not empty the operating
  system's page cache: the plan's shared read blocks say how much PostgreSQL
  read from outside its own cache. Without a container, the cold figure is the
  first run after the fill, which is not a cold cache, and the record says so;
- *warm*: discarded warm-up runs, then ``--runs`` timed runs (p50, p99, max).

After measuring, one more read is checked against the figures the fill must
give (the fill's own arithmetic, not the read), so a fill that drifted out of the
window is caught rather than measured.

**The stop rule.** At 1,000,000 tasks or more, a statement whose cold run or warm
p50 is over one second is listed in ``over_budget``, its plan is printed, and the
tool exits 4. An index would be a migration: a separate task, with the owner's go.

The figures depend on the machine and the server; they are recorded, never
asserted. Run against the benchmark database (``benchmarks.database``)::

    uv run python -m benchmarks.fleet_read --out build/bench/fleet_read.json \\
        --markdown benchmarks/results/fleet_read.md [--container orqestra-bench-pg]
"""

import argparse
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import TupleRow

from benchmarks.database import (
    UnsafeBenchDatabaseError,
    connect_verified,
    create_run_schema,
    drop_run_schema,
    require_bench_database_url,
    run_schema_name,
    schema_url,
    unreachable_message,
)
from benchmarks.result import code_state, environment
from orqestra.aggregation.fleet import FleetSnapshot

# The read's own setup and statements, so the measured text cannot drift from it.
from orqestra.persistence.fleet import (
    _NOW,
    _SET_TIMEOUT,
    _SET_TRANSACTION,
    STATEMENTS,
    read_fleet_snapshot,
)
from orqestra.persistence.migrate import migrate

FORMAT = 1
RESULT_KIND = "fleet_read"
DEFAULT_SIZES = (10_000, 100_000, 1_000_000)
DEFAULT_RUNS = 30
DEFAULT_WARMUPS = 3
KINDS = tuple(f"bench.kind{index}" for index in range(8))
WORKERS = 50
# The read's arguments. The window is an hour, so a large size's fill does not
# drift out of it while it is measured; the recent work finished in the last 20 minutes.
WINDOW = timedelta(hours=1)
CLAIM_LOOKBACK = timedelta(minutes=15)
MARGIN_SHARE = 0.1
TIMEOUT = timedelta(minutes=5)
RECENT_SPREAD_S = 20 * 60
OLD_SPREAD_S = 70 * 3600
BUDGET_MS = 1000.0
STOP_SIZE = 1_000_000
CONTAINER_NAME = re.compile(r"orqestra-bench-[a-z0-9-]{1,40}")
COLD_SERVER = "server restart"
COLD_FIRST_RUN = "first run after the fill"
READ = "read"
EXIT_OVER_BUDGET = 4
# The same limit the shared test-lock scripts use: they start a heavy run only while the
# 1-minute load is below 8, so a size measured above it ran alongside other heavy work.
NOISY_LOAD = 8.0
"""A size whose 1-minute load average was above this before or after it is noisy: other
work shared the machine, so its figures may be contaminated."""
# Every tracked page ends with the repository's one line (tests/unit/test_copyright_line.py).
COPYRIGHT = "<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->"
FAILURE_KINDS = ("transient", "permanent", "unclassified")
REVOKED_REASONS = ("lease_expired", "deadline_exceeded", "cancellation_grace_expired")

Conn = psycopg.Connection[TupleRow]


# --- the shape --------------------------------------------------------------------


@dataclass(frozen=True)
class Shape:
    """How many tasks of each sort a fill of ``tasks`` tasks holds."""

    tasks: int
    staged_jobs: int  # each: one queued stage-0 task, then 2 and 1 blocked tasks
    queued: int  # plain and staged stage-0 tasks
    waiting: int  # plain queued tasks not yet eligible
    blocked: int
    running: int
    near_deadline: int
    expired: int
    recent: int  # finished in the window
    old: int  # finished before it

    @property
    def plain(self) -> int:
        return self.tasks - 4 * self.staged_jobs


def shape(tasks: int) -> Shape:
    """The shape of a fill of ``tasks`` tasks; every sort is present from 400 tasks up."""
    if isinstance(tasks, bool) or not isinstance(tasks, int) or tasks < 400:
        msg = "a size must be an integer of at least 400"
        raise ValueError(msg)
    staged_jobs = max(1, round(tasks * 0.03 / 3))
    queued = round(tasks * 0.10)
    running = round(tasks * 0.02)
    recent = round(tasks * 0.10)
    blocked = 3 * staged_jobs
    return Shape(
        tasks=tasks,
        staged_jobs=staged_jobs,
        queued=queued,
        waiting=(queued - staged_jobs) // 4,
        blocked=blocked,
        running=running,
        near_deadline=max(1, running // 10),
        expired=max(1, running // 10),
        recent=recent,
        old=tasks - queued - blocked - running - recent,
    )


def _final(local: int) -> tuple[str, int]:
    """A finished task's final attempt state, and the variant (failure kind or reason)."""
    slot = local % 20
    variant = (local // 20) % 3
    if slot < 14:
        return "succeeded", 0
    if slot < 17:
        return "failed", variant
    if slot < 19:
        return "revoked", variant
    return "cancelled", 0


def _retried(local: int) -> bool:
    return local % 7 == 3


def expected_figures(s: Shape) -> dict[str, Any]:
    """The fleet-wide figures a read of a fill of shape ``s`` must give.

    Written from the shape's rules in Python, independently of the fill's SQL
    and of the read.
    """
    finished = {"succeeded": 0, "failed": 0, "revoked": 0, "cancelled": 0}
    failed = dict.fromkeys(FAILURE_KINDS, 0)
    revoked = dict.fromkeys(REVOKED_REASONS, 0)
    workers = {f"bench-w{i % WORKERS}" for i in range(s.running)}
    for local in range(s.recent):
        state, variant = _final(local)
        finished[state] += 1
        if state == "failed":
            failed[FAILURE_KINDS[variant]] += 1
        elif state == "revoked":
            revoked[REVOKED_REASONS[variant]] += 1
        if _retried(local):
            finished["failed"] += 1
            failed["transient"] += 1
        workers.add(f"bench-w{local % WORKERS}")
    return {
        "queued": s.queued,
        "eligible": s.queued - s.waiting,
        "blocked": s.blocked,
        "running": s.running,
        "near_deadline": s.near_deadline,
        "expired": s.expired,
        "finished": finished,
        "failed": failed,
        "revoked": revoked,
        "claimed_kinds": len(KINDS),
        "workers_seen": len(workers),
    }


def observed_figures(snapshot: FleetSnapshot) -> dict[str, Any]:
    """The same fleet-wide figures, as a read gave them."""
    finished = {"succeeded": 0, "failed": 0, "revoked": 0, "cancelled": 0}
    for count in snapshot.finished:
        finished[count.state] += count.count
    failed = dict.fromkeys(FAILURE_KINDS, 0)
    for failure in snapshot.failed:
        failed[failure.failure_kind] += failure.count
    revoked = dict.fromkeys(REVOKED_REASONS, 0)
    for revocation in snapshot.revoked:
        revoked[revocation.reason] += revocation.count
    return {
        "queued": sum(q.queued for q in snapshot.queues),
        "eligible": sum(q.eligible for q in snapshot.queues),
        "blocked": sum(q.blocked for q in snapshot.queues),
        "running": sum(r.running for r in snapshot.running),
        "near_deadline": sum(r.near_deadline for r in snapshot.running),
        "expired": sum(r.expired_unrevoked for r in snapshot.running),
        "finished": finished,
        "failed": failed,
        "revoked": revoked,
        "claimed_kinds": len(snapshot.claimed_kinds),
        "workers_seen": snapshot.workers_seen,
    }


# --- the fill ---------------------------------------------------------------------

# One row per plain task: its category, its index within the category, and its kind.
_PLAN = """
CREATE TEMPORARY TABLE bench_plan ON COMMIT DROP AS
SELECT
    gen_random_uuid() AS id,
    i,
    CASE
        WHEN i < %(queued)s THEN 'queued'
        WHEN i < %(queued)s + %(running)s THEN 'running'
        WHEN i < %(queued)s + %(running)s + %(recent)s THEN 'recent'
        ELSE 'old'
    END AS category,
    CASE
        WHEN i < %(queued)s THEN i
        WHEN i < %(queued)s + %(running)s THEN i - %(queued)s
        WHEN i < %(queued)s + %(running)s + %(recent)s THEN i - %(queued)s - %(running)s
        ELSE i - %(queued)s - %(running)s - %(recent)s
    END AS local,
    i %% %(kinds)s AS kind
FROM generate_series(0, %(plain)s - 1) AS i
"""

_FINISHED_AT = """
CASE p.category
    WHEN 'recent' THEN %(t0)s - make_interval(secs => 1 + p.local %% %(recent_spread)s)
    ELSE %(t0)s - interval '1 hour' - make_interval(secs => 1 + p.local %% %(old_spread)s)
END
"""

# The final attempt's state: slots 0-13 of every 20 succeeded, 14-16 failed,
# 17-18 revoked, 19 cancelled (as _final).
_STATE = """
CASE WHEN p.local %% 20 < 14 THEN 'succeeded'
     WHEN p.local %% 20 < 17 THEN 'failed'
     WHEN p.local %% 20 < 19 THEN 'revoked'
     ELSE 'cancelled' END
"""

_FILL = (
    """
CREATE TEMPORARY TABLE bench_kinds ON COMMIT DROP AS
SELECT k, (%(kind_names)s::text[])[k + 1] AS kind, gen_random_uuid() AS job_id
FROM generate_series(0, %(kinds)s - 1) AS k;

INSERT INTO jobs (id, idempotency_key, kind, created_at)
SELECT job_id, 'bench-plain-' || k, kind, %(t0)s - interval '4 days' FROM bench_kinds;
"""
    + _PLAN
    + """;
INSERT INTO tasks (id, job_id, task_key, payload, max_attempts, created_at, updated_at,
                   available_at)
SELECT p.id, k.job_id, 'task-' || p.i, '{}',
       -- A finished task used every attempt it had, so a transient failure or a lost
       -- lease on its last one ended it (the lifecycle's own rule).
       CASE WHEN p.category IN ('queued', 'running') THEN 3
            WHEN p.local %% 7 = 3 THEN 2 ELSE 1 END,
       %(t0)s - interval '4 days',
       CASE WHEN p.category = 'queued' AND p.local < %(waiting)s
            THEN %(t0)s - interval '10 minutes'
            ELSE %(t0)s - make_interval(secs => p.local %% 600) END,
       CASE WHEN p.category = 'queued' AND p.local < %(waiting)s
            THEN %(t0)s + interval '1 day'
            ELSE %(t0)s - make_interval(secs => p.local %% 600) END
FROM bench_plan p JOIN bench_kinds k ON k.k = p.kind;

-- The claim: queued -> running, attempt_count + 1 (the fencing guard's rule).
UPDATE tasks t SET state = 'running', attempt_count = 1
FROM bench_plan p WHERE p.id = t.id AND p.category <> 'queued';

-- A retried task goes back to the queue and is claimed again.
UPDATE tasks t SET state = 'queued'
FROM bench_plan p
WHERE p.id = t.id AND p.category IN ('recent', 'old') AND p.local %% 7 = 3;
UPDATE tasks t SET state = 'running', attempt_count = 2
FROM bench_plan p
WHERE p.id = t.id AND p.category IN ('recent', 'old') AND p.local %% 7 = 3;

-- The retried task's first attempt failed transiently a minute before its last began.
INSERT INTO attempts (id, task_id, attempt_number, worker_id, state, failure_kind, error_type,
                      started_at, finished_at, lease_expires_at, deadline_at)
SELECT gen_random_uuid(), p.id, 1,
       CASE p.category WHEN 'recent' THEN 'bench-w' ELSE 'bench-old-w' END
           || (p.local %% %(workers)s),
       'failed', 'transient', 'bench.Retry',
       f - interval '3 minutes', f - interval '2 minutes',
       f - interval '1 minute', f + interval '57 minutes'
FROM (SELECT p.*, """
    + _FINISHED_AT
    + """ AS f FROM bench_plan p) p
WHERE p.category IN ('recent', 'old') AND p.local %% 7 = 3;

-- Running attempts: near the deadline, with an expired lease, or ordinary. Each
-- keeps its sort for about half an hour after the fill, longer than a size is measured.
INSERT INTO attempts (id, task_id, attempt_number, worker_id, state, started_at,
                      lease_expires_at, deadline_at)
SELECT gen_random_uuid(), p.id, 1, 'bench-w' || (p.local %% %(workers)s), 'running',
       CASE WHEN p.local < %(near)s THEN %(t0)s - interval '5 hours'
            WHEN p.local < %(near)s + %(expired)s THEN %(t0)s - interval '20 minutes'
            ELSE %(t0)s - interval '1 minute' END,
       CASE WHEN p.local < %(near)s THEN %(t0)s + interval '29 minutes'
            WHEN p.local < %(near)s + %(expired)s THEN %(t0)s - interval '2 minutes'
            ELSE %(t0)s + interval '50 minutes' END,
       CASE WHEN p.local < %(near)s THEN %(t0)s + interval '30 minutes'
            WHEN p.local < %(near)s + %(expired)s THEN %(t0)s + interval '40 minutes'
            ELSE %(t0)s + interval '1 hour' END
FROM bench_plan p WHERE p.category = 'running';

-- The final attempt of every finished task, started 30 s before it finished.
INSERT INTO attempts (id, task_id, attempt_number, worker_id, state, failure_kind, error_type,
                      revoked_reason, started_at, finished_at, lease_expires_at, deadline_at)
SELECT gen_random_uuid(), p.id, CASE WHEN p.local %% 7 = 3 THEN 2 ELSE 1 END,
       CASE p.category WHEN 'recent' THEN 'bench-w' ELSE 'bench-old-w' END
           || (p.local %% %(workers)s),
       p.state,
       CASE WHEN p.state = 'failed'
            THEN (%(failure_kinds)s::text[])[(p.local / 20) %% 3 + 1] END,
       CASE WHEN p.state = 'failed' THEN 'bench.Error' || (p.local %% 3) END,
       CASE WHEN p.state = 'revoked'
            THEN (%(revoked_reasons)s::text[])[(p.local / 20) %% 3 + 1] END,
       f - interval '30 seconds', f,
       CASE WHEN p.state = 'revoked' AND (p.local / 20) %% 3 = 1
            THEN f - interval '10 seconds'
            ELSE f - interval '15 seconds' END,
       CASE WHEN p.state = 'revoked' AND (p.local / 20) %% 3 = 1
            THEN f - interval '10 seconds'
            ELSE f + interval '1 hour' END
FROM (SELECT p.*, """
    + _STATE
    + """ AS state, """
    + _FINISHED_AT
    + """ AS f FROM bench_plan p) p
WHERE p.category IN ('recent', 'old');

-- Each finished task's final state follows its last attempt. An attempt revoked when
-- its cancellation grace ran out ends its task cancelled, requested while its lease held.
UPDATE tasks t SET
    state = CASE WHEN p.state = 'succeeded' THEN 'succeeded'
                 WHEN p.cancelled THEN 'cancelled' ELSE 'failed' END,
    result = CASE WHEN p.state = 'succeeded' THEN '{}'::jsonb END,
    cancel_requested_at = CASE WHEN p.cancelled THEN f - interval '20 seconds' END,
    finished_at = f,
    updated_at = f
FROM (SELECT p.*, """
    + _STATE
    + """ AS state, """
    + _FINISHED_AT
    + """ AS f, p.local %% 20 = 19 OR (p.local %% 20 IN (17, 18) AND (p.local / 20) %% 3 = 2)
        AS cancelled FROM bench_plan p) p
WHERE p.id = t.id AND p.category IN ('recent', 'old');

-- Staged jobs: stage 0 has one queued task, stages 1 and 2 wait, unreleased.
CREATE TEMPORARY TABLE bench_staged ON COMMIT DROP AS
SELECT j, gen_random_uuid() AS job_id, (%(kind_names)s::text[])[j %% %(kinds)s + 1] AS kind
FROM generate_series(0, %(staged_jobs)s - 1) AS j;

INSERT INTO jobs (id, idempotency_key, kind, created_at)
SELECT job_id, 'bench-staged-' || j, kind, %(t0)s - interval '1 hour' FROM bench_staged;
INSERT INTO staged_jobs (job_id, max_result_bytes, max_combine_input_bytes)
SELECT job_id, 1000, 4000 FROM bench_staged;
INSERT INTO job_stages (job_id, stage, task_count)
SELECT job_id, s.stage, s.task_count FROM bench_staged,
    (VALUES (0, 1), (1, 2), (2, 1)) AS s (stage, task_count);
INSERT INTO tasks (id, job_id, task_key, payload, max_attempts, stage, state, created_at,
                   updated_at, available_at)
SELECT gen_random_uuid(), job_id, 'stage-' || s.stage || '-' || s.n, '{}', 3, s.stage,
       CASE WHEN s.stage = 0 THEN 'queued' ELSE 'blocked' END,
       %(t0)s - interval '1 hour', %(t0)s - interval '1 hour', %(t0)s - interval '1 hour'
FROM bench_staged, (VALUES (0, 0), (1, 0), (1, 1), (2, 0)) AS s (stage, n);
"""
)


def fill(conn: Conn, s: Shape) -> datetime:
    """Fill the empty, migrated schema ``conn`` reaches to shape ``s``; return the fill's instant.

    ``conn`` must be in autocommit mode; the fill is one transaction, then the
    tables are rewritten and analysed. It binds its values on the client, as
    ``CREATE TABLE AS`` takes no server-side parameter.
    """
    with conn.transaction(), psycopg.ClientCursor(conn) as cur:
        row = cur.execute("SELECT statement_timestamp()").fetchone()
        assert row is not None
        t0: datetime = row[0]
        cur.execute(
            _FILL,
            {
                "t0": t0,
                "kinds": len(KINDS),
                "kind_names": list(KINDS),
                "plain": s.plain,
                "queued": s.queued - s.staged_jobs,
                "waiting": s.waiting,
                "running": s.running,
                "near": s.near_deadline,
                "expired": s.expired,
                "recent": s.recent,
                "recent_spread": RECENT_SPREAD_S,
                "old_spread": OLD_SPREAD_S,
                "workers": WORKERS,
                "staged_jobs": s.staged_jobs,
                "failure_kinds": list(FAILURE_KINDS),
                "revoked_reasons": list(REVOKED_REASONS),
            },
        )
    for table in ("tasks", "attempts"):
        conn.execute(f"VACUUM (FULL, ANALYZE) {table}")
    for table in ("jobs", "staged_jobs", "job_stages"):
        conn.execute(f"ANALYZE {table}")
    return t0


def table_sizes(conn: Conn) -> dict[str, dict[str, int]]:
    """Rows and total bytes (indexes included) of the tables the read scans."""
    sizes: dict[str, dict[str, int]] = {}
    for table in ("tasks", "attempts", "jobs", "job_stages"):
        row = conn.execute(
            f"SELECT count(*), pg_total_relation_size('{table}') FROM {table}"
        ).fetchone()
        assert row is not None
        sizes[table] = {"rows": int(row[0]), "bytes": int(row[1])}
    return sizes


# --- the measurement --------------------------------------------------------------


def distribution(values: Sequence[float]) -> dict[str, float | int]:
    """``n``, and the nearest-rank p50 and p99 and the maximum of ``values``."""
    ordered = sorted(values)
    if not ordered:
        msg = "a distribution needs at least one value"
        raise ValueError(msg)

    def rank(fraction: float) -> float:
        return ordered[max(math.ceil(fraction * len(ordered)), 1) - 1]

    return {"n": len(ordered), "p50": rank(0.5), "p99": rank(0.99), "max": ordered[-1]}


def statement_params(name: str, now: datetime) -> dict[str, Any] | None:
    """The parameters ``read_fleet_snapshot`` binds to statement ``name``."""
    lookback = max(WINDOW, CLAIM_LOOKBACK)
    params: dict[str, dict[str, Any] | None] = {
        "now": None,
        "queued": {"now": now},
        "blocked": None,
        "running": {"now": now, "margin_share": MARGIN_SHARE},
        "window": {"now": now, "window": WINDOW},
        "claims": {"now": now, "lookback": lookback},
        "workers": {"now": now, "window": WINDOW},
    }
    return params[name]


def _in_read_transaction(conn: Conn, body: Callable[[Any, datetime], Any]) -> Any:
    """Run ``body(cursor, now)`` inside a transaction set up exactly as the read's."""
    timeout_ms = str(math.ceil(TIMEOUT / timedelta(milliseconds=1)))
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(_SET_TRANSACTION)
        cur.execute(_SET_TIMEOUT, {"timeout_ms": timeout_ms})
        row = cur.execute(_NOW).fetchone()
        assert row is not None
        return body(cur, row[0])


def time_statement(conn: Conn, name: str) -> float:
    """Milliseconds the client waited for statement ``name``, alone in the read's transaction."""

    def body(cur: Any, now: datetime) -> float:
        started = time.perf_counter()
        cur.execute(STATEMENTS[name], statement_params(name, now))
        cur.fetchall()
        return (time.perf_counter() - started) * 1000

    return float(_in_read_transaction(conn, body))


def explain_statement(conn: Conn, name: str) -> dict[str, Any]:
    """``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` of ``name``, in the read's transaction."""

    def body(cur: Any, now: datetime) -> Any:
        cur.execute(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {STATEMENTS[name]}",
            statement_params(name, now),
        )
        row = cur.fetchone()
        assert row is not None
        return row[0]

    document = _in_read_transaction(conn, body)
    plan = (json.loads(document) if isinstance(document, str) else document)[0]
    top = plan["Plan"]
    return {
        "execution_ms": float(plan["Execution Time"]),
        "planning_ms": float(plan["Planning Time"]),
        "shared_hit_blocks": int(top.get("Shared Hit Blocks", 0)),
        "shared_read_blocks": int(top.get("Shared Read Blocks", 0)),
        "nodes": plan_nodes(top),
        "plan": plan,
    }


def plan_nodes(node: Mapping[str, Any]) -> list[str]:
    """The plan's node types in pre-order, with the relation and index where there are."""
    name = str(node["Node Type"])
    if "Index Name" in node:
        name = f"{name} using {node['Index Name']}"
    if "Relation Name" in node:
        name = f"{name} on {node['Relation Name']}"
    nodes = [name]
    for child in node.get("Plans", []):
        nodes.extend(plan_nodes(child))
    return nodes


def time_read(conn: Conn) -> tuple[float, FleetSnapshot]:
    """Milliseconds the client waited for one whole ``read_fleet_snapshot``, and its snapshot."""
    started = time.perf_counter()
    snapshot = read_fleet_snapshot(
        conn,
        window=WINDOW,
        claim_lookback=CLAIM_LOOKBACK,
        deadline_margin_share=MARGIN_SHARE,
        timeout=TIMEOUT,
    )
    return (time.perf_counter() - started) * 1000, snapshot


PLANNER_SETTINGS = (
    "shared_buffers",
    "effective_cache_size",
    "work_mem",
    "random_page_cost",
    "max_parallel_workers_per_gather",
    "jit",
)


def planner_settings(conn: Conn) -> dict[str, str]:
    """The server settings that shape the read's plans and its cache."""
    settings: dict[str, str] = {}
    for name in PLANNER_SETTINGS:
        row = conn.execute("SELECT current_setting(%s)", (name,)).fetchone()
        settings[name] = str(row[0]) if row else ""
    return settings


def require_free_disk(min_free_gb: float, path: Path | None = None) -> None:
    """Raise ``RuntimeError`` if the disk holding ``path`` has less than ``min_free_gb`` free."""
    free = shutil.disk_usage(Path.home() if path is None else path).free / 1024**3
    if free < min_free_gb:
        msg = f"only {free:.1f} GB of disk is free; a fill needs at least {min_free_gb:g} GB"
        raise RuntimeError(msg)


def load_average() -> list[float]:
    return [round(value, 2) for value in os.getloadavg()]


def noisy(load_before: Sequence[float], load_after: Sequence[float]) -> bool:
    """Whether the 1-minute load was above ``NOISY_LOAD`` before or after a size.

    It informs only: a noisy size is still measured, recorded and rendered.
    """
    return load_before[0] > NOISY_LOAD or load_after[0] > NOISY_LOAD


class Server:
    """How the tool reaches the measured schema, and how it empties the server's cache."""

    def __init__(self, url: str, container: str | None) -> None:
        if container is not None and CONTAINER_NAME.fullmatch(container) is None:
            msg = "the container must be named orqestra-bench-<name> (lowercase, digits, -)"
            raise ValueError(msg)
        self.url = url
        self.container = container

    @property
    def cold_method(self) -> str:
        return COLD_SERVER if self.container else COLD_FIRST_RUN

    def restart(self) -> None:
        """Restart the bench container and wait until the database answers again."""
        if self.container is None:
            return
        subprocess.run(  # a fixed command, on a name checked above
            ["docker", "restart", self.container],
            check=True,
            capture_output=True,
            timeout=120,
        )
        deadline = time.monotonic() + 120
        while True:
            try:
                connect_verified(self.url).close()
            except psycopg.OperationalError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)
            else:
                return


def over_budget(tasks: int, statements: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """The statements that break the stop rule: at ``STOP_SIZE`` tasks or more, a cold
    run or a warm p50 over ``BUDGET_MS``."""
    if tasks < STOP_SIZE:
        return []
    return sorted(
        name
        for name, figures in statements.items()
        if figures["cold"]["ms"] > BUDGET_MS or figures["warm_ms"]["p50"] > BUDGET_MS
    )


def measure_size(
    server: Server,
    target: str,
    s: Shape,
    *,
    runs: int,
    warmups: int,
    load: Callable[[], list[float]] = load_average,
) -> dict[str, Any]:
    """One size: fill the empty, migrated schema ``target`` names, then measure the read on it.

    ``load`` reads the load averages before and after; the size is ``noisy`` when either
    1-minute figure is above ``NOISY_LOAD``.
    """
    if isinstance(runs, bool) or not isinstance(runs, int) or runs < 1:
        msg = "runs must be a positive integer"
        raise ValueError(msg)
    if isinstance(warmups, bool) or not isinstance(warmups, int) or warmups < 0:
        msg = "warmups must be a non-negative integer"
        raise ValueError(msg)
    load_before = load()
    started = time.perf_counter()
    with psycopg.connect(target, autocommit=True) as conn:
        t0 = fill(conn, s)
        sizes = table_sizes(conn)
    fill_s = time.perf_counter() - started

    # Each cold figure follows its own restart: a statement timed after another would
    # find the pages they share already in shared_buffers. The client-timed run and the
    # EXPLAIN that shows where its pages came from each get a fresh server.
    cold: dict[str, dict[str, Any]] = {}
    for name in [*STATEMENTS, READ]:
        server.restart()
        with psycopg.connect(target, autocommit=True) as conn:
            cold[name] = {"ms": time_read(conn)[0] if name == READ else time_statement(conn, name)}
        if name == READ:
            continue
        server.restart()
        with psycopg.connect(target, autocommit=True) as conn:
            plan = explain_statement(conn, name)
        cold[name].update(
            explain_ms=plan["execution_ms"],
            shared_hit_blocks=plan["shared_hit_blocks"],
            shared_read_blocks=plan["shared_read_blocks"],
        )

    statements: dict[str, dict[str, Any]] = {}
    with psycopg.connect(target, autocommit=True) as conn:
        for name in STATEMENTS:
            for _ in range(warmups):
                time_statement(conn, name)
            warm = [time_statement(conn, name) for _ in range(runs)]
            statements[name] = {
                "cold": cold[name],
                "warm_ms": distribution(warm),
                "explain": explain_statement(conn, name),
            }
        for _ in range(warmups):
            time_read(conn)
        warm_read = [time_read(conn)[0] for _ in range(runs)]
        _, snapshot = time_read(conn)
    load_after = load()
    observed = observed_figures(snapshot)
    expected = expected_figures(s)
    if observed != expected:
        msg = f"the read did not give the fill's figures: {observed} != {expected}"
        raise RuntimeError(msg)
    return {
        "tasks": s.tasks,
        "shape": asdict(s),
        "filled_at": t0.astimezone(UTC).isoformat(),
        "fill_s": round(fill_s, 1),
        "tables": sizes,
        "load_before": load_before,
        "load_after": load_after,
        "noisy": noisy(load_before, load_after),
        "statements": statements,
        "read": {"cold": cold[READ], "warm_ms": distribution(warm_read)},
        "figures": observed,
        "over_budget": over_budget(s.tasks, statements),
    }


# --- the record -------------------------------------------------------------------


def build_record(
    measurements: list[dict[str, Any]],
    *,
    env: dict[str, Any],
    cold_method: str,
    runs: int,
    warmups: int,
) -> dict[str, Any]:
    return {
        "format": FORMAT,
        "kind": RESULT_KIND,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "environment": env,
        "settings": {
            "window_s": WINDOW.total_seconds(),
            "claim_lookback_s": CLAIM_LOOKBACK.total_seconds(),
            "deadline_margin_share": MARGIN_SHARE,
            "timeout_s": TIMEOUT.total_seconds(),
            "kinds": len(KINDS),
            "runs": runs,
            "warmups": warmups,
            "budget_ms": BUDGET_MS,
            "stop_size": STOP_SIZE,
            "cold_method": cold_method,
        },
        "measurements": measurements,
    }


def _fail(message: str) -> None:
    raise ValueError(message)


def _check_distribution(name: str, value: object, runs: int) -> None:
    if not isinstance(value, dict) or set(value) != {"n", "p50", "p99", "max"}:
        _fail(f"{name} must hold n, p50, p99 and max")
        return
    if value["n"] != runs:
        _fail(f"{name}.n must be {runs}")
    if not 0 <= value["p50"] <= value["p99"] <= value["max"]:
        _fail(f"{name} must be ordered and not negative")


def _check_cold(name: str, value: object) -> None:
    if not isinstance(value, dict) or not isinstance(value.get("ms"), int | float):
        _fail(f"{name}.cold must hold ms")
        return
    if value["ms"] < 0:
        _fail(f"{name}.cold.ms must not be negative")


def validate_record(record: object) -> None:
    """Raise ``ValueError`` unless ``record`` is a well-formed fleet-read result."""
    if not isinstance(record, dict):
        _fail("a result must be an object")
        return
    if record.get("format") != FORMAT or record.get("kind") != RESULT_KIND:
        _fail(f"a result must be format {FORMAT}, kind {RESULT_KIND!r}")
    settings = record.get("settings")
    if not isinstance(settings, dict) or settings.get("cold_method") not in (
        COLD_SERVER,
        COLD_FIRST_RUN,
    ):
        _fail("settings must name how the cold runs were made")
        return
    runs = settings.get("runs")
    if isinstance(runs, bool) or not isinstance(runs, int) or runs < 1:
        _fail("settings.runs must be a positive integer")
        return
    measurements = record.get("measurements")
    if not isinstance(measurements, list) or not measurements:
        _fail("a result must hold at least one measurement")
        return
    for measurement in measurements:
        if not isinstance(measurement, dict):
            _fail("a measurement must be an object")
            return
        tasks = measurement.get("tasks")
        if isinstance(tasks, bool) or not isinstance(tasks, int) or tasks < 1:
            _fail("a measurement's tasks must be a positive integer")
        statements = measurement.get("statements")
        if not isinstance(statements, dict) or set(statements) != set(STATEMENTS):
            _fail(f"a measurement must time every statement: {sorted(STATEMENTS)}")
            return
        for name, figures in statements.items():
            if not isinstance(figures, dict):
                _fail(f"{name} must be an object")
                return
            _check_cold(name, figures.get("cold"))
            _check_distribution(f"{name}.warm_ms", figures.get("warm_ms"), runs)
            explain = figures.get("explain")
            if not isinstance(explain, dict) or not explain.get("nodes"):
                _fail(f"{name} must hold its plan")
        read = measurement.get("read")
        if not isinstance(read, dict):
            _fail("a measurement must time the whole read")
            return
        _check_cold(READ, read.get("cold"))
        _check_distribution("read.warm_ms", read.get("warm_ms"), runs)
        for field in ("load_before", "load_after"):
            load = measurement.get(field)
            if not isinstance(load, list) or len(load) != 3:
                _fail(f"{field} must hold the three load averages")
                return
        # A record made before the flag existed has no "noisy": it is accepted, and shown
        # as not recorded. A present flag must agree with the loads it is derived from.
        if "noisy" in measurement:
            flag = measurement["noisy"]
            if not isinstance(flag, bool):
                _fail("noisy must be true or false")
            elif flag != noisy(measurement["load_before"], measurement["load_after"]):
                _fail("noisy must agree with the 1-minute load before and after")
        over = measurement.get("over_budget")
        if not isinstance(over, list) or not set(over) <= set(STATEMENTS):
            _fail("over_budget must list statement names")


def _ms(value: float) -> str:
    return f"{value:,.1f}"


def _mib(value: int) -> str:
    return f"{value / 1024 / 1024:,.1f} MiB"


def _docker(value: object) -> str:
    if not isinstance(value, dict):
        return "the local PostgreSQL, not a container"
    return (
        f"container `{value.get('container')}`, image `{value.get('image')}`, Docker VM "
        f"{value.get('vm_cpus')} CPUs and {value.get('vm_memory_bytes')} bytes of memory"
    )


def _figures_line(figures: Mapping[str, Any]) -> str:
    if not figures:
        return "not recorded"
    finished = figures.get("finished", {})
    return (
        f"queued {figures.get('queued')} ({figures.get('eligible')} eligible), "
        f"blocked {figures.get('blocked')}, running {figures.get('running')} "
        f"({figures.get('near_deadline')} near deadline, {figures.get('expired')} expired), "
        f"finished in the window {sum(finished.values())} "
        f"({', '.join(f'{state} {count}' for state, count in finished.items())})"
    )


def _noisy_line(measurement: Mapping[str, Any]) -> str:
    flag = measurement.get("noisy")
    if flag is None:
        return "- **Noisy:** not recorded (this run predates the flag)."
    if flag:
        return (
            f"- **Noisy: yes.** The 1-minute load was above {NOISY_LOAD:g} before or after this "
            "size, so other work shared the machine and these figures may be contaminated."
        )
    return f"- **Noisy:** no (1-minute load at most {NOISY_LOAD:g} before and after)."


def render_markdown(record: Mapping[str, Any]) -> str:
    """The record as the results page ``benchmarks/results/fleet_read.md``."""
    env = record["environment"]
    settings = record["settings"]
    postgres = env.get("postgres", {})
    lines = [
        "# The fleet read at scale (X1-4)",
        "",
        f"Recorded {record['recorded_at']} at commit `{str(env.get('git_sha', ''))[:12]}`"
        f"{' (dirty tree)' if env.get('git_dirty') else ''}, by `python -m benchmarks.fleet_read`.",
        "The figures depend on this machine and server: they are recorded, never asserted.",
        "",
        "## Where it ran",
        "",
        f"- **Machine:** {env.get('cpu_model')}, {env.get('cores')} cores, "
        f"{env.get('memory_bytes')} bytes of memory; {env.get('platform')}.",
        f"- **PostgreSQL:** {postgres.get('version', '')}.",
        "- **Settings:** "
        + ", ".join(f"{name} {value}" for name, value in env.get("planner", {}).items())
        + f", fsync {postgres.get('fsync')}.",
        f"- **Server:** {_docker(env.get('docker'))}.",
        "",
        "## How it was measured",
        "",
        "- Each statement of the read ran alone in the read's own transaction "
        "(REPEATABLE READ, READ ONLY, local timeout, one bound instant), timed by the client. "
        "The whole read is `read_fleet_snapshot`, timed the same way.",
        f"- **Warm:** warm-up runs discarded: {settings['warmups']}; then "
        f"{settings['runs']} timed runs: p50, p99 (nearest rank) and max.",
        f"- **Cold:** {settings['cold_method']}. "
        + (
            "The bench container was restarted before each cold run, which empties "
            "PostgreSQL's shared_buffers but not the operating system's page cache. Each "
            "statement's cold run is timed by the client; a second restart then gives its "
            "cold `EXPLAIN (ANALYZE, BUFFERS)`, whose shared read and hit blocks say how much "
            "PostgreSQL read from outside its own cache."
            if settings["cold_method"] == COLD_SERVER
            else "This is not a cold cache: the fill had just read and written the tables."
        ),
        f"- **The read's arguments:** window {settings['window_s']:.0f} s, claim look-back "
        f"{settings['claim_lookback_s']:.0f} s, deadline margin share "
        f"{settings['deadline_margin_share']}, statement timeout {settings['timeout_s']:.0f} s, "
        f"{settings['kinds']} kinds.",
        "- **The fill:** 10% queued (a quarter of the plain ones not yet eligible), 3% blocked "
        "in staged jobs, 2% running, 10% finished in the window, the rest finished 1 h to 71 h "
        "before; every seventh finished task took two attempts. After each read was measured, "
        "one more read was checked against the fill's own figures.",
        f"- **The stop rule:** at {settings['stop_size']:,} tasks or more, a statement whose cold "
        f"run or warm p50 is over {settings['budget_ms']:.0f} ms is over budget.",
        "",
    ]
    for measurement in record["measurements"]:
        tables = measurement["tables"]
        lines += [
            f"## {measurement['tasks']:,} tasks{' (noisy)' if measurement.get('noisy') else ''}",
            "",
            "- **Rows:** "
            + ", ".join(
                f"{name} {figures['rows']:,} ({_mib(figures['bytes'])})"
                for name, figures in tables.items()
            )
            + ".",
            f"- **Fill:** {measurement['fill_s']} s. **Load average** (1, 5, 15 min): "
            f"{measurement['load_before']} before, {measurement['load_after']} after.",
            _noisy_line(measurement),
            "- **The read's figures, checked against the fill:** "
            + _figures_line(measurement.get("figures", {}))
            + ".",
            "- **Over budget:** "
            + (", ".join(measurement["over_budget"]) if measurement["over_budget"] else "none")
            + ".",
            "",
            "| Statement | Cold ms | Cold EXPLAIN ms | Cold blocks read / hit | Warm p50 ms "
            "| Warm p99 ms | Warm max ms | Warm EXPLAIN ms |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        for name, figures in measurement["statements"].items():
            warm, cold = figures["warm_ms"], figures["cold"]
            explain_ms = cold.get("explain_ms")
            lines.append(
                f"| {name} | {_ms(cold['ms'])} "
                f"| {'' if explain_ms is None else _ms(explain_ms)} "
                f"| {cold.get('shared_read_blocks', '')} / {cold.get('shared_hit_blocks', '')} "
                f"| {_ms(warm['p50'])} | {_ms(warm['p99'])} | {_ms(warm['max'])} "
                f"| {_ms(figures['explain']['execution_ms'])} |"
            )
        read = measurement["read"]
        lines += [
            f"| **whole read** | {_ms(read['cold']['ms'])} |  |  | {_ms(read['warm_ms']['p50'])} "
            f"| {_ms(read['warm_ms']['p99'])} | {_ms(read['warm_ms']['max'])} |  |",
            "",
            "Plans (warm), node by node:",
            "",
        ]
        lines += [
            f"- **{name}:** {' → '.join(figures['explain']['nodes'])}"
            for name, figures in measurement["statements"].items()
        ]
        lines.append("")
        for name in measurement["over_budget"]:
            plan = measurement["statements"][name]["explain"]["plan"]
            lines += [
                f"**{name}'s plan** (over budget):",
                "",
                "```json",
                json.dumps(plan, indent=2),
                "```",
                "",
            ]
    lines += ["", COPYRIGHT]
    return "\n".join(lines).rstrip() + "\n"


# --- the command ------------------------------------------------------------------


def _sizes(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split(",") if part.strip())


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.fleet_read", description=__doc__)
    parser.add_argument("--sizes", type=_sizes, default=DEFAULT_SIZES)
    parser.add_argument("--runs", type=int, default=DEFAULT_RUNS)
    parser.add_argument("--warmups", type=int, default=DEFAULT_WARMUPS)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--markdown", type=Path)
    parser.add_argument("--container")
    parser.add_argument("--note", default="")
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--min-free-gb", type=float, default=5.0)
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    try:
        return _measure(args)
    except (ValueError, UnsafeBenchDatabaseError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    except psycopg.OperationalError as exc:
        print(f"refused: {unreachable_message(exc)}", file=sys.stderr)
        return 1
    except RuntimeError as exc:
        print(f"stopped: {exc}", file=sys.stderr)
        return 1


def _measure(args: argparse.Namespace) -> int:
    shapes = [shape(size) for size in args.sizes]
    url = require_bench_database_url(os.environ)
    server = Server(url, args.container)
    if code_state()["git_dirty"] and not args.allow_dirty:
        print("refused: the working tree has uncommitted changes", file=sys.stderr)
        return 1
    run_id = uuid.uuid4().hex[:12]
    measurements = []
    for s in shapes:
        require_free_disk(args.min_free_gb)
        schema = run_schema_name(run_id, f"n{s.tasks}")
        with connect_verified(url) as admin:
            create_run_schema(admin, schema)
            target = schema_url(admin, url, schema)
        try:
            migrate(target)
            measurements.append(
                measure_size(server, target, s, runs=args.runs, warmups=args.warmups)
            )
        finally:
            with connect_verified(url) as admin:
                drop_run_schema(admin, schema)
        print(f"measured {s.tasks:,} tasks", file=sys.stderr)
    with connect_verified(url) as admin:
        env = environment(admin, container=args.container, note=args.note)
        env["planner"] = planner_settings(admin)
    record = build_record(
        measurements,
        env=env,
        cold_method=server.cold_method,
        runs=args.runs,
        warmups=args.warmups,
    )
    validate_record(record)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(args.out)
    if args.markdown is not None:
        args.markdown.parent.mkdir(parents=True, exist_ok=True)
        args.markdown.write_text(render_markdown(record), encoding="utf-8")
        print(args.markdown)
    over = [(m["tasks"], name) for m in measurements for name in m["over_budget"]]
    if over:
        for tasks, name in over:
            print(f"over budget at {tasks:,} tasks: {name}", file=sys.stderr)
        return EXIT_OVER_BUDGET
    return 0


if __name__ == "__main__":
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
