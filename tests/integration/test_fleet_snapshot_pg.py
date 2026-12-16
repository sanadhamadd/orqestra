"""The fleet read against real PostgreSQL.

Each figure is checked against the rows that make it, in a known state: the
recovery lag against the stored lease (R1), the revocations by reason, a
requeued task's age, the blocked count against ``job_stages``. The snapshot is
checked for consistency while completions commit (R2), for never blocking a
writer (R9) and for never carrying a private value (R5).
"""

import json
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.pq import TransactionStatus
from psycopg.rows import TupleRow

from orqestra.aggregation.fleet import FleetSnapshot, FleetThresholds, KindQueue, assess
from orqestra.aggregation.fleet_metrics import render_openmetrics
from orqestra.domain.jobs import AttemptFailed, AttemptSucceeded, JobSubmission, TaskSpec
from orqestra.domain.leases import LeasePolicy
from orqestra.domain.policy import FailureKind
from orqestra.persistence import fleet
from orqestra.persistence.fleet import read_fleet_snapshot
from orqestra.persistence.jobs import list_tasks, submit_job
from orqestra.persistence.lifecycle import (
    claim_next_attempt,
    request_cancellation,
    revoke_next_expired,
)
from tests.integration.test_attempt_lifecycle import (
    EXPIRING,
    KIND,
    POLICY,
    RETRY,
    SUCCESS,
    assert_invariants,
    complete,
    connect,
    new_tasks,
)
from tests.integration.test_stage_barrier import staged_job

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

OTHER = "report_generation"
PERMANENT = AttemptFailed(FailureKind.PERMANENT, "test.Broken", "no")
TRANSIENT = AttemptFailed(FailureKind.TRANSIENT, "test.Busy", "429")
DEADLINE_EXPIRING = LeasePolicy(
    lease=timedelta(microseconds=1), execution_timeout=timedelta(microseconds=1)
)
HOUR = timedelta(hours=1)


def read(db: Conn, **overrides: Any) -> FleetSnapshot:
    arguments: dict[str, Any] = {
        "window": HOUR,
        "claim_lookback": timedelta(minutes=15),
        "deadline_margin_share": 0.1,
        "timeout": timedelta(seconds=10),
        **overrides,
    }
    return read_fleet_snapshot(db, **arguments)


def claim(db: Conn, worker: str = "w", policy: LeasePolicy = POLICY, kind: str = KIND) -> Any:
    attempt = claim_next_attempt(db, worker, kinds=(kind,), policy=policy)
    assert attempt is not None
    return attempt


def queue_of(snapshot: FleetSnapshot, kind: str = KIND) -> KindQueue:
    (queue,) = (q for q in snapshot.queues if q.kind == kind)
    return queue


def finished_of(snapshot: FleetSnapshot, kind: str = KIND) -> dict[str, int]:
    return {f.state: f.count for f in snapshot.finished if f.kind == kind}


def blocked_rows(db: Conn) -> int:
    row = db.execute("SELECT count(*) FROM tasks WHERE state = 'blocked'").fetchone()
    assert row is not None
    return int(row[0])


def revoke_when_expired(db: Conn, attempt_id: Any) -> None:
    """Wait until the attempt's stored lease has ended, then sweep it."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        row = db.execute(
            "SELECT lease_expires_at <= statement_timestamp() FROM attempts WHERE id = %s",
            (attempt_id,),
        ).fetchone()
        if row == (True,):
            assert revoke_next_expired(db, retry_policy=RETRY) is not None
            return
        time.sleep(0.005)
    pytest.fail("the lease never ended")


@contextmanager
def after_the_instant(
    monkeypatch: pytest.MonkeyPatch, hook: Callable[[Any], None]
) -> Iterator[None]:
    """Run ``hook(cursor)`` once, inside the next read, right after it has read its instant."""
    fired: list[bool] = []
    real = fleet.tuple_cursor  # type: ignore[attr-defined]

    class Gate:
        def __init__(self, cur: Any) -> None:
            self._cur = cur

        def execute(self, query: str, params: Any = None) -> Any:
            result = self._cur.execute(query, params)
            if query == fleet._NOW and not fired:
                fired.append(True)
                hook(self._cur)
            return result

    @contextmanager
    def gated(conn: Conn) -> Iterator[Gate]:
        with real(conn) as cur:
            yield Gate(cur)

    monkeypatch.setattr(fleet, "tuple_cursor", gated)
    yield


@pytest.fixture
def checked(db: Conn) -> Iterator[Conn]:
    yield db
    assert_invariants(db)
    assert db.info.transaction_status == TransactionStatus.IDLE


# --- the figures --------------------------------------------------------------------


def test_an_empty_database_reads_as_an_empty_healthy_fleet(checked: Conn) -> None:
    snapshot = read(checked)
    assert (snapshot.queues, snapshot.running, snapshot.finished) == ((), (), ())
    assert snapshot.recovery_lag_s is None
    assert snapshot.workers_seen == 0
    assert snapshot.read_at.utcoffset() == timedelta(0)
    assert snapshot.read_seconds is not None
    assert assess(snapshot, FleetThresholds()).healthy


def test_recovery_lag_is_the_snapshot_instant_less_the_stored_lease(checked: Conn) -> None:
    """R1: measured against the read's own instant, whatever the local clock says."""
    new_tasks(checked, "a")
    attempt = claim(checked)
    row = checked.execute(
        "UPDATE attempts SET started_at = statement_timestamp() - interval '20 minutes', "
        "lease_expires_at = statement_timestamp() - interval '300 seconds' "
        "WHERE id = %s RETURNING lease_expires_at",
        (attempt.id,),
    ).fetchone()
    assert row is not None
    snapshot = read(checked)
    assert snapshot.recovery_lag_s == pytest.approx(
        (snapshot.read_at - row[0]).total_seconds(), abs=1e-6
    )
    assert snapshot.recovery_lag_s is not None
    assert snapshot.recovery_lag_s >= 300
    (running,) = snapshot.running
    assert (running.running, running.expired_unrevoked) == (1, 1)


def test_running_attempts_near_their_deadline_or_asked_to_cancel(checked: Conn) -> None:
    new_tasks(checked, "a", "b")
    first = claim(checked)
    claim(checked)
    request_cancellation(checked, first.task_id, grace=timedelta(minutes=1))
    # POLICY's attempts have about all of their hour left.
    (running,) = read(checked, deadline_margin_share=0.5).running
    assert (running.running, running.near_deadline, running.cancel_requested) == (2, 0, 1)
    assert running.expired_unrevoked == 0
    (running,) = read(checked, deadline_margin_share=1.0).running
    assert running.near_deadline == 2


def test_finished_attempts_by_state_failure_class_and_revocation_reason(checked: Conn) -> None:
    new_tasks(checked, "ok", "broken", "busy", "lease", "deadline", "grace")
    complete(checked, claim(checked), SUCCESS)
    complete(checked, claim(checked), PERMANENT)
    complete(checked, claim(checked), TRANSIENT)
    revoke_when_expired(checked, claim(checked, policy=EXPIRING).id)
    revoke_when_expired(checked, claim(checked, policy=DEADLINE_EXPIRING).id)
    cancelled = claim(checked)
    request_cancellation(checked, cancelled.task_id, grace=timedelta(microseconds=1))
    revoke_when_expired(checked, cancelled.id)

    snapshot = read(checked)
    assert finished_of(snapshot) == {"succeeded": 1, "failed": 2, "revoked": 3}
    assert {(f.error_type, f.failure_kind, f.count) for f in snapshot.failed} == {
        ("test.Broken", "permanent", 1),
        ("test.Busy", "transient", 1),
    }
    assert {(r.reason, r.count) for r in snapshot.revoked} == {
        ("lease_expired", 1),
        ("deadline_exceeded", 1),
        ("cancellation_grace_expired", 1),
    }


def test_the_window_bounds_finished_work_but_claims_look_back_further(checked: Conn) -> None:
    new_tasks(checked, "done", "running")
    complete(checked, claim(checked, worker="w-done"), SUCCESS)
    claim(checked, worker="w-running")
    time.sleep(0.01)
    snapshot = read(checked, window=timedelta(milliseconds=1))
    assert snapshot.finished == ()
    assert snapshot.workers_seen == 1  # only the running attempt's worker
    assert snapshot.claim_lookback_s == 15 * 60
    assert snapshot.claimed_kinds == {KIND}
    wide = read(checked)
    assert finished_of(wide) == {"succeeded": 1}
    assert wide.workers_seen == 2
    assert wide.claim_lookback_s == HOUR.total_seconds()  # max(window, claim_lookback)


def test_a_requeued_old_task_does_not_read_as_aging(checked: Conn) -> None:
    tasks = new_tasks(checked, "a", "b")
    checked.execute(
        "UPDATE tasks SET created_at = statement_timestamp() - interval '1 hour', "
        "updated_at = statement_timestamp() - interval '1 hour', "
        "available_at = statement_timestamp() - interval '1 hour'"
    )
    assert queue_of(read(checked)).oldest_eligible_age_s == pytest.approx(3600, abs=5)
    attempt = claim(checked)
    complete(checked, attempt, TRANSIENT)  # requeued, eligible again after 1 µs
    (untouched,) = (t for t in tasks if t.id != attempt.task_id)
    request_cancellation(checked, untouched.id, grace=timedelta(minutes=1))
    queue = queue_of(read(checked))
    assert (queue.queued, queue.eligible) == (1, 1)
    assert queue.oldest_eligible_age_s is not None
    assert queue.oldest_eligible_age_s < 60


def test_blocked_tasks_come_from_unreleased_later_stages(checked: Conn) -> None:
    stages = staged_job(checked)  # 10 parts, then 3 combine tasks, then 1
    (plain,) = new_tasks(checked, "plain")
    queue = queue_of(read(checked))
    assert (queue.queued, queue.blocked) == (11, 4)  # one entry for a kind with both
    assert queue.blocked == blocked_rows(checked)

    request_cancellation(checked, plain.id, grace=timedelta(minutes=1))
    attempts = [claim(checked) for _ in stages[0]]
    # Stage 0's tasks are all running, yet its own unreleased row never reads as blocked.
    snapshot = read(checked)
    assert queue_of(snapshot) == KindQueue(KIND, 0, 0, None, blocked=4)
    assert queue_of(snapshot).blocked == blocked_rows(checked)

    # A blocked task cancelled directly is counted out at once, with the stage above it,
    # which can no longer run.
    request_cancellation(checked, stages[1][0].id, grace=timedelta(minutes=1))
    assert blocked_rows(checked) == 2
    assert queue_of(read(checked)).blocked == 2

    # A failed stage cascades: the stages above are cancelled, and nothing reads as blocked.
    for attempt in attempts[:-1]:
        complete(checked, attempt, SUCCESS)
    complete(checked, attempts[-1], PERMANENT)
    assert blocked_rows(checked) == 0
    assert all(q.blocked == 0 for q in read(checked).queues)


def test_a_queued_task_not_yet_eligible_is_queued_but_has_no_age(checked: Conn) -> None:
    """A task waiting out a retry delay counts as queued, never as eligible or aging."""
    (waiting,) = new_tasks(checked, "waiting")
    checked.execute(
        "UPDATE tasks SET updated_at = statement_timestamp() - interval '10 hours', "
        "available_at = statement_timestamp() + interval '1 hour' WHERE id = %s",
        (waiting.id,),
    )
    queue = queue_of(read(checked))
    assert (queue.queued, queue.eligible, queue.oldest_eligible_age_s) == (1, 0, None)

    (ready,) = new_tasks(checked, "ready")
    checked.execute(
        "UPDATE tasks SET updated_at = statement_timestamp() - interval '3 hours', "
        "available_at = statement_timestamp() - interval '3 hours' WHERE id = %s",
        (ready.id,),
    )
    queue = queue_of(read(checked))
    assert (queue.queued, queue.eligible) == (2, 1)
    assert queue.oldest_eligible_age_s == pytest.approx(3 * 3600, abs=5)


def test_the_statement_timeout_does_not_outlive_the_read(checked: Conn) -> None:
    before = checked.execute("SHOW statement_timeout").fetchone()
    read(checked, timeout=timedelta(seconds=7))
    assert checked.execute("SHOW statement_timeout").fetchone() == before
    assert before != ("7s",)


def test_claims_are_counted_by_when_the_attempt_started(checked: Conn) -> None:
    """A kind whose only attempt is still running was claimed; one started long ago was not."""
    new_tasks(checked, "running")
    claim(checked)
    new_tasks(checked, "old", kind=OTHER)
    old = claim(checked, kind=OTHER)
    complete(checked, old, SUCCESS)
    checked.execute(
        "UPDATE attempts SET started_at = statement_timestamp() - interval '2 hours' WHERE id = %s",
        (old.id,),
    )
    snapshot = read(checked)  # looks back one hour
    assert snapshot.claimed_kinds == {KIND}
    assert finished_of(snapshot, OTHER) == {"succeeded": 1}


def test_the_recovery_lag_is_the_longest_across_kinds(checked: Conn) -> None:
    leases = []
    for kind, seconds in ((KIND, 300), (OTHER, 900)):
        new_tasks(checked, "a", kind=kind)
        attempt = claim(checked, kind=kind)
        row = checked.execute(
            "UPDATE attempts SET started_at = statement_timestamp() - interval '1 hour', "
            "lease_expires_at = statement_timestamp() - make_interval(secs => %s) "
            "WHERE id = %s RETURNING lease_expires_at",
            (seconds, attempt.id),
        ).fetchone()
        assert row is not None
        leases.append(row[0])
    snapshot = read(checked)
    assert snapshot.recovery_lag_s == pytest.approx(
        (snapshot.read_at - min(leases)).total_seconds(), abs=1e-6
    )
    assert snapshot.recovery_lag_s is not None
    assert snapshot.recovery_lag_s >= 900


def test_the_read_cannot_write(checked: Conn, monkeypatch: pytest.MonkeyPatch) -> None:
    new_tasks(checked, "a")
    with (
        after_the_instant(
            monkeypatch, lambda cur: cur.execute("UPDATE tasks SET updated_at = updated_at")
        ),
        pytest.raises(errors.ReadOnlySqlTransaction),
    ):
        read(checked)
    assert checked.info.transaction_status == TransactionStatus.IDLE


def test_an_attempt_exactly_at_the_margin_is_near_its_deadline(
    checked: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Remaining time equal to the share of the span counts; one microsecond more does not.

    The read's instant is pinned, so the boundary is exact to the microsecond.
    """
    new_tasks(checked, "a")
    attempt = claim(checked)
    row = checked.execute(
        "UPDATE attempts SET started_at = deadline_at - interval '2 hours' "
        "WHERE id = %s RETURNING deadline_at",
        (attempt.id,),
    ).fetchone()
    assert row is not None
    boundary = row[0] - HOUR  # half the two-hour span is left

    def near_at(instant: Any) -> int:
        monkeypatch.setattr(fleet, "_NOW", f"SELECT timestamptz '{instant.isoformat()}'")
        (running,) = read(checked, deadline_margin_share=0.5).running
        return running.near_deadline

    assert near_at(boundary) == 1
    assert near_at(boundary - timedelta(microseconds=1)) == 0


def test_a_kind_whose_later_stages_were_all_cancelled_has_no_queue_entry(checked: Conn) -> None:
    stages = staged_job(checked)
    for task in stages[0]:
        request_cancellation(checked, task.id, grace=timedelta(minutes=1))
    for task in stages[1]:
        if blocked_rows(checked):
            request_cancellation(checked, task.id, grace=timedelta(minutes=1))
    assert blocked_rows(checked) == 0
    assert read(checked).queues == ()


# --- consistency, locking and privacy -----------------------------------------------


def test_the_counts_agree_while_work_is_claimed_and_completed(
    checked: Conn, schema_url: str
) -> None:
    """R2: per kind, queued + running + finished in the window is every task seeded.

    Each task gets one attempt (no failures, no requeues), so a read that saw two
    commits' worth of state between its statements would count a task twice or not
    at all.
    """
    seeded = {KIND: 120, OTHER: 120}
    for kind, count in seeded.items():
        new_tasks(checked, *(f"{kind}-{n}" for n in range(count)), kind=kind)
    stop = threading.Event()

    def work(kind: str) -> None:
        conn = connect(schema_url)
        try:
            while not stop.is_set():
                attempt = claim_next_attempt(conn, f"w-{kind}", kinds=(kind,), policy=POLICY)
                if attempt is None:
                    return
                complete(conn, attempt, SUCCESS)
        finally:
            conn.close()

    threads = [threading.Thread(target=work, args=(kind,)) for kind in seeded for _ in range(2)]
    for thread in threads:
        thread.start()
    reads = 0
    try:
        while any(thread.is_alive() for thread in threads) or reads < 5:
            snapshot = read(checked)
            reads += 1
            for kind, count in seeded.items():
                queued = sum(q.queued for q in snapshot.queues if q.kind == kind)
                running = sum(r.running for r in snapshot.running if r.kind == kind)
                done = finished_of(snapshot, kind).get("succeeded", 0)
                assert queued + running + done == count, (kind, queued, running, done)
    finally:
        stop.set()
        for thread in threads:
            thread.join()
    assert reads >= 5


def test_a_completion_commits_while_the_read_holds_its_snapshot(
    checked: Conn, schema_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R9: the read takes no lock a writer waits for, and does not see the commit."""
    new_tasks(checked, "a")
    attempt = claim(checked)
    writer = connect(schema_url)
    writer.execute("SET lock_timeout = '200ms'")
    committed: list[bool] = []

    def complete_elsewhere(_cur: Any) -> None:
        complete(writer, attempt, SUCCESS)
        committed.append(True)

    try:
        with after_the_instant(monkeypatch, complete_elsewhere):
            snapshot = read(checked)
    finally:
        writer.close()
    assert committed == [True]
    (running,) = snapshot.running
    assert running.running == 1
    assert snapshot.finished == ()
    assert finished_of(read(checked)) == {"succeeded": 1}


def test_a_statement_timeout_ends_the_read_and_its_transaction(
    checked: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    with (
        after_the_instant(monkeypatch, lambda cur: cur.execute("SELECT pg_sleep(1)")),
        pytest.raises(errors.QueryCanceled),
    ):
        read(checked, timeout=timedelta(milliseconds=20))
    assert checked.info.transaction_status == TransactionStatus.IDLE


def test_no_private_value_reaches_the_snapshot_or_its_outputs(checked: Conn) -> None:
    """R5: payloads, results, error messages and worker ids never come out."""
    private = "SENTINEL-fleet-private-7c41"
    job = submit_job(
        checked,
        JobSubmission(
            KIND,
            (
                TaskSpec("a", {"token": private}, 3),
                TaskSpec("b", {"token": private}, 3),
                TaskSpec("c", {}, 3),
            ),
        ),
    ).job
    assert len(list_tasks(checked, job.id)) == 3
    complete(
        checked, claim(checked, worker=f"host-{private}:1:aa"), AttemptSucceeded({"token": private})
    )
    complete(
        checked,
        claim(checked, worker=f"host-{private}:2:bb"),
        AttemptFailed(FailureKind.PERMANENT, "test.Broken", f"key {private}"),
    )
    claim(checked, worker=f"host-{private}:3:cc")
    snapshot = read(checked)
    health = assess(snapshot, FleetThresholds())
    for text in (repr(snapshot), json.dumps(health.as_dict()), render_openmetrics(health)):
        assert private not in text
    assert snapshot.workers_seen == 3


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
