"""One read-only snapshot of the fleet's aggregate figures, for fleet health.

``read_fleet_snapshot`` owns one ``REPEATABLE READ, READ ONLY`` transaction, as
``job_batch_snapshot`` does, and runs a fixed set of aggregate statements in it,
so every count sees the same committed state. It takes no row locks, so it never
blocks a worker, and its ``statement_timeout`` is set locally, so it cannot hold
back vacuum for long.

**One instant.** The first statement after the setup reads
``statement_timestamp()``; every later statement that measures time takes that
value as a bound parameter and calls no clock of its own (a second clock read
would put two instants in one snapshot). The setup's ``set_config`` is a
``SELECT``, so the snapshot is taken before the instant is read: every
``updated_at`` or ``lease_expires_at`` the read can see is earlier than it, and
no age is negative. The instant is returned in UTC (DEC-067).

**Where each figure comes from:**

- queued tasks, through migration 0006's partial index (``state = 'queued'``).
  A queued task's age runs from ``greatest(updated_at, available_at)``:
  submission, every requeue and a stage's release set ``updated_at``, and a retry
  delay moves ``available_at``, so a requeued task does not read as old;
- blocked tasks, from ``job_stages``: an unreleased later stage's
  ``task_count - finished``. Stage 0 is never released (its tasks are queued from
  the start), so it is left out;
- running attempts, through ``attempts_one_running_per_task``, joined to their
  task and job for the kind. A task runs exactly while one attempt does, so
  ``tasks`` is not scanned for running work;
- the window: attempts finished since ``now - window``, by state, the failed
  ones by ``error_type`` and ``failure_kind``, the revoked ones by reason;
- claims: the kinds of attempts started since ``now - max(window,
  claim_lookback)``;
- workers: how many distinct workers hold a running attempt or finished one in
  the window. Worker ids hold a host name, so they are counted, never returned.

No statement reads a payload, a result, shared data or an error message.
"""

import math
import time
from collections.abc import Mapping
from datetime import UTC, timedelta
from typing import Any

from orqestra.aggregation.fleet import (
    FAILED_STATE,
    REVOKED_STATE,
    FailedCount,
    FinishedCount,
    FleetSnapshot,
    KindQueue,
    KindRunning,
    RevokedCount,
)
from orqestra.persistence._shared import _CALLER_TRANSACTION, Conn, tuple_cursor

_SET_TRANSACTION = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
# SET takes no bound parameter; set_config(..., true) is SET LOCAL as a SELECT.
_SET_TIMEOUT = "SELECT set_config('statement_timeout', %(timeout_ms)s, true)"

_NOW = "SELECT statement_timestamp()"

_QUEUED = """
SELECT
    j.kind,
    count(*),
    count(*) FILTER (WHERE t.available_at <= %(now)s),
    extract(epoch FROM %(now)s - min(greatest(t.updated_at, t.available_at))
        FILTER (WHERE t.available_at <= %(now)s))
FROM tasks t
JOIN jobs j ON j.id = t.job_id
WHERE t.state = 'queued'
GROUP BY j.kind
"""

_BLOCKED = """
SELECT j.kind, sum(s.task_count - s.finished)
FROM job_stages s
JOIN jobs j ON j.id = s.job_id
WHERE s.stage > 0 AND s.released_at IS NULL
GROUP BY j.kind
HAVING sum(s.task_count - s.finished) > 0
"""

_RUNNING = """
SELECT
    j.kind,
    count(*),
    count(*) FILTER (WHERE a.lease_expires_at <= %(now)s),
    count(*) FILTER (
        WHERE a.deadline_at - %(now)s <= %(margin_share)s * (a.deadline_at - a.started_at)),
    count(*) FILTER (WHERE t.cancel_requested_at IS NOT NULL),
    extract(epoch FROM max(%(now)s - a.lease_expires_at)
        FILTER (WHERE a.lease_expires_at <= %(now)s))
FROM attempts a
JOIN tasks t ON t.id = a.task_id
JOIN jobs j ON j.id = t.job_id
WHERE a.state = 'running'
GROUP BY j.kind
"""

_WINDOW = """
SELECT j.kind, a.state, a.error_type, a.failure_kind, a.revoked_reason, count(*)
FROM attempts a
JOIN tasks t ON t.id = a.task_id
JOIN jobs j ON j.id = t.job_id
WHERE a.finished_at >= %(now)s - %(window)s
GROUP BY j.kind, a.state, a.error_type, a.failure_kind, a.revoked_reason
"""

_CLAIMS = """
SELECT DISTINCT j.kind
FROM attempts a
JOIN tasks t ON t.id = a.task_id
JOIN jobs j ON j.id = t.job_id
WHERE a.started_at >= %(now)s - %(lookback)s
"""

_WORKERS = """
SELECT count(DISTINCT a.worker_id)
FROM attempts a
WHERE a.state = 'running' OR a.finished_at >= %(now)s - %(window)s
"""

STATEMENTS: Mapping[str, str] = {
    "now": _NOW,
    "queued": _QUEUED,
    "blocked": _BLOCKED,
    "running": _RUNNING,
    "window": _WINDOW,
    "claims": _CLAIMS,
    "workers": _WORKERS,
}
"""The read's statements in the order they run, after the setup."""


def _positive(name: str, value: timedelta) -> None:
    if not isinstance(value, timedelta) or value <= timedelta(0):
        raise ValueError(f"{name} must be a positive timedelta")


def _seconds(value: Any) -> float | None:
    # extract(epoch ...) is numeric; a figure is a float of seconds.
    return None if value is None else float(value)


def read_fleet_snapshot(
    conn: Conn,
    *,
    window: timedelta,
    claim_lookback: timedelta,
    deadline_margin_share: float,
    timeout: timedelta,
) -> FleetSnapshot:
    """Read the fleet's aggregate figures in one read-only snapshot.

    ``window`` bounds the finished, failed and revoked counts and the workers
    seen; claims are looked back over ``max(window, claim_lookback)``, which the
    snapshot records as its ``claim_lookback_s``. An attempt is near its deadline
    when its remaining time is at most ``deadline_margin_share`` of its own span
    (``deadline_at - started_at``); an attempt already past it counts too.
    ``timeout`` is the statement timeout for each statement of the read.

    Raises ``ValueError`` for a non-positive duration or a share outside
    (0, 1], and ``RuntimeError`` if the caller already has a transaction open on
    ``conn``, both before anything is sent. A statement timeout, and any other
    database or connection error, propagates after the transaction has ended.
    The returned snapshot's constructor checks its invariants, so a read that
    broke one raises ``ValueError`` instead of returning.
    """
    _positive("window", window)
    _positive("claim_lookback", claim_lookback)
    _positive("timeout", timeout)
    if type(deadline_margin_share) not in (int, float) or not 0 < deadline_margin_share <= 1:
        raise ValueError("deadline_margin_share must be within (0, 1]")
    status = conn.info.transaction_status
    if status in _CALLER_TRANSACTION:
        msg = (
            "read_fleet_snapshot runs its own transaction; call it outside any open "
            f"transaction (connection status: {status.name})"
        )
        raise RuntimeError(msg)
    lookback = max(window, claim_lookback)
    timeout_ms = max(1, math.ceil(timeout / timedelta(milliseconds=1)))

    started = time.perf_counter()
    with conn.transaction(), tuple_cursor(conn) as cur:
        cur.execute(_SET_TRANSACTION)
        cur.execute(_SET_TIMEOUT, {"timeout_ms": str(timeout_ms)})
        row = cur.execute(_NOW).fetchone()
        assert row is not None
        now = row[0]
        queued = cur.execute(_QUEUED, {"now": now}).fetchall()
        blocked = cur.execute(_BLOCKED).fetchall()
        running = cur.execute(
            _RUNNING, {"now": now, "margin_share": float(deadline_margin_share)}
        ).fetchall()
        finished = cur.execute(_WINDOW, {"now": now, "window": window}).fetchall()
        claimed = cur.execute(_CLAIMS, {"now": now, "lookback": lookback}).fetchall()
        workers = cur.execute(_WORKERS, {"now": now, "window": window}).fetchone()
    read_seconds = time.perf_counter() - started
    return FleetSnapshot(
        read_at=now.astimezone(UTC),
        window_s=window.total_seconds(),
        claim_lookback_s=lookback.total_seconds(),
        deadline_margin_share=deadline_margin_share,
        queues=_queues(queued, blocked),
        running=tuple(
            KindRunning(kind, count, expired, near, cancel)
            for kind, count, expired, near, cancel, _lag in running
        ),
        recovery_lag_s=max((float(lag) for *_, lag in running if lag is not None), default=None),
        finished=_finished(finished),
        failed=tuple(
            FailedCount(kind, error_type, failure_kind, count)
            for kind, state, error_type, failure_kind, _reason, count in finished
            if state == FAILED_STATE
        ),
        revoked=tuple(
            RevokedCount(kind, reason, count)
            for kind, state, _error_type, _failure_kind, reason, count in finished
            if state == REVOKED_STATE
        ),
        claimed_kinds=frozenset(kind for (kind,) in claimed),
        workers_seen=0 if workers is None else workers[0],
        read_seconds=read_seconds,
    )


def _queues(queued: list[Any], blocked: list[Any]) -> tuple[KindQueue, ...]:
    """One ``KindQueue`` per kind: a kind may have queued tasks, blocked ones, or both."""
    figures: dict[str, tuple[int, int, float | None]] = {
        kind: (count, eligible, _seconds(age)) for kind, count, eligible, age in queued
    }
    waiting = {kind: int(count) for kind, count in blocked}
    return tuple(
        KindQueue(kind, *figures.get(kind, (0, 0, None)), blocked=waiting.get(kind, 0))
        for kind in sorted(figures.keys() | waiting.keys())
    )


def _finished(rows: list[Any]) -> tuple[FinishedCount, ...]:
    totals: dict[tuple[str, str], int] = {}
    for kind, state, *_split, count in rows:
        totals[kind, state] = totals.get((kind, state), 0) + count
    return tuple(
        FinishedCount(kind, state, count) for (kind, state), count in sorted(totals.items())
    )


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
