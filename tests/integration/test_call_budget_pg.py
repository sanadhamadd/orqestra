"""The call budget (DEC-065) against real PostgreSQL.

Attempts go through the real lifecycle and ledger facts through the real
recording functions, with the usage report tests' helpers. Raw SQL is used only
to commit a task row that ``submit_job`` would never add to an existing job, so
the snapshot test can show it stays unseen.
"""

import dataclasses
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime

import psycopg
import pytest
from psycopg.pq import TransactionStatus
from psycopg.rows import TupleRow, tuple_row
from psycopg.types.json import Jsonb

from orqestra.aggregation.budget import (
    BudgetVerdict,
    CallBudgetCheck,
    read_job_call_budget,
    read_job_route_budget,
)
from orqestra.aggregation.invoice import WrongJobKindError
from orqestra.aggregation.usage import (
    JobUsageReport,
    UsageFinality,
    read_job_usage,
    report_job_route_usage,
)
from orqestra.calls.route_policy import RoutingPolicy, parse_policy
from orqestra.persistence import snapshots
from orqestra.persistence.lifecycle import start_attempt
from orqestra.persistence.provider_usage import ClosedBy, record_usage_closure
from orqestra.persistence.routing_policies import insert_routing_policy
from orqestra.persistence.snapshots import job_batch_snapshot
from tests.integration.test_attempt_lifecycle import (
    EXPIRING,
    KIND,
    POLICY,
    SUCCESS,
    complete,
    connect,
    new_tasks,
    revoke,
    until_expired,
)
from tests.integration.test_job_usage_report_pg import answered, close, unresolved
from tests.integration.test_provider_usage_pg import incomplete

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

IDLE = TransactionStatus.IDLE
# The extraction workload's job kind (benchmarks/extract.py), which the budget never reads.
EXTRACTION_KIND = "invoice_extraction"


@pytest.fixture
def other(schema_url: str, db: Conn) -> Iterator[Conn]:
    """A second session on the same schema, for work done while a snapshot is open."""
    conn = connect(schema_url)
    yield conn
    conn.close()


def budget_of(conn: Conn, job_id: uuid.UUID, cap: int) -> tuple[JobUsageReport, CallBudgetCheck]:
    read = read_job_call_budget(conn, job_id, cap=cap)
    assert read is not None
    assert conn.info.transaction_status is IDLE
    return read


def closed_with_calls(db: Conn, calls: int, *, max_attempts: int) -> uuid.UUID:
    """A job of one task whose only attempt made ``calls`` calls, closed them and succeeded."""
    (task,) = new_tasks(db, "t-0", max_attempts=max_attempts)
    attempt = start_attempt(db, task.id, "w", policy=POLICY)
    for seq in range(calls):
        answered(db, attempt.id, seq)
    close(db, attempt.id, calls)
    complete(db, attempt, SUCCESS)
    return task.job_id


# --- one snapshot, no locks --------------------------------------------------------


def test_the_retry_limits_and_the_usage_come_from_one_snapshot_that_takes_no_lock(
    db: Conn, other: Conn
) -> None:
    first, _ = new_tasks(db, "a", "b", max_attempts=2)
    attempt = start_attempt(db, first.id, "w", policy=POLICY)
    answered(db, attempt.id, 0)
    job_id = first.job_id

    with job_batch_snapshot(db, job_id) as snapshot:
        assert snapshot is not None
        # Committed after the job read: a task submit_job would never add, and a new call.
        other.execute(
            "INSERT INTO tasks (id, job_id, task_key, payload, max_attempts) "
            "VALUES (%s, %s, 'late', %s, 5)",
            (uuid.uuid4(), job_id, Jsonb({"late": True})),
        )
        answered(other, attempt.id, 1)
        # The snapshot holds no row lock that a worker could wait on.
        with other.transaction():
            other.execute(
                "SELECT id FROM tasks WHERE job_id = %s FOR UPDATE NOWAIT", (job_id,)
            ).fetchall()
            other.execute(
                "SELECT a.id FROM attempts a JOIN tasks t ON t.id = a.task_id "
                "WHERE t.job_id = %s FOR UPDATE OF a NOWAIT",
                (job_id,),
            ).fetchall()
        builder = read_job_usage(snapshot)
        inside_total = snapshot.max_attempts_total()
    inside = builder.finish()

    assert (inside_total, inside.calls) == (4, 1)

    report, check = budget_of(db, job_id, cap=1)
    assert (check.max_attempts_total, report.calls) == (9, 2)


def test_the_snapshot_reads_nothing_more_once_it_has_ended(db: Conn) -> None:
    (task,) = new_tasks(db, "a")
    with job_batch_snapshot(db, task.job_id) as snapshot:
        assert snapshot is not None
        assert snapshot.max_attempts_total() == 3
    with pytest.raises(RuntimeError, match="has ended"):
        snapshot.max_attempts_total()


# --- verdicts from a real ledger ---------------------------------------------------


def test_a_closed_job_is_within_at_its_cap_and_exceeded_below_it(db: Conn) -> None:
    job_id = closed_with_calls(db, 3, max_attempts=1)

    report, within = budget_of(db, job_id, cap=3)
    assert report.finality is UsageFinality.CLOSED
    assert within == CallBudgetCheck(
        cap=3,
        max_attempts_total=1,
        bound=3,
        calls=3,
        finality=UsageFinality.CLOSED,
        verdict=BudgetVerdict.WITHIN,
        unknown_reason=None,
    )
    assert within.cap_source == "operator"

    _, exceeded = budget_of(db, job_id, cap=2)
    assert (exceeded.max_attempts_total, exceeded.bound, exceeded.calls) == (1, 2, 3)
    assert exceeded.verdict is BudgetVerdict.EXCEEDED


def test_the_bound_counts_every_attempt_a_task_may_start(db: Conn) -> None:
    job_id = closed_with_calls(db, 3, max_attempts=3)

    _, check = budget_of(db, job_id, cap=1)

    assert (check.max_attempts_total, check.bound, check.calls) == (3, 3, 3)
    assert check.verdict is BudgetVerdict.WITHIN


def test_a_job_with_no_attempt_yet_is_unknown_and_open(db: Conn) -> None:
    first, _ = new_tasks(db, "a", "b", max_attempts=2)

    report, check = budget_of(db, first.job_id, cap=4)

    assert (report.calls, check.max_attempts_total, check.bound) == (0, 4, 16)
    assert (check.verdict, check.unknown_reason) == (BudgetVerdict.UNKNOWN, UsageFinality.OPEN)


def test_a_running_attempt_is_unknown_and_open(db: Conn) -> None:
    (task,) = new_tasks(db, "a", max_attempts=2)
    attempt = start_attempt(db, task.id, "w", policy=POLICY)
    answered(db, attempt.id, 0)

    _, check = budget_of(db, task.job_id, cap=4)

    assert (check.calls, check.max_attempts_total, check.bound) == (1, 2, 8)
    assert (check.verdict, check.unknown_reason) == (BudgetVerdict.UNKNOWN, UsageFinality.OPEN)


def test_a_revoked_attempt_with_an_unresolved_call_is_unknown_and_a_lower_bound(
    db: Conn,
) -> None:
    (task,) = new_tasks(db, "a", max_attempts=1)
    attempt = start_attempt(db, task.id, "w", policy=EXPIRING)
    answered(db, attempt.id, 0)
    unresolved(db, attempt.id, 1)
    until_expired(db, attempt)
    assert revoke(db).attempt.id == attempt.id
    record_usage_closure(db, incomplete(attempt.id, closed_by=ClosedBy.RECOVERY))

    report, check = budget_of(db, task.job_id, cap=5)

    assert report.finality is UsageFinality.LOWER_BOUND
    assert (check.calls, check.max_attempts_total, check.bound) == (2, 1, 5)
    assert (check.verdict, check.unknown_reason) == (
        BudgetVerdict.UNKNOWN,
        UsageFinality.LOWER_BOUND,
    )


# --- refusals ----------------------------------------------------------------------


# Both readers share one body, so each refusal is shown through both names.
READERS = pytest.mark.parametrize("reader", [read_job_call_budget, read_job_route_budget])


@READERS
def test_a_missing_job_is_none(db: Conn, reader: Callable[..., object]) -> None:
    assert reader(db, uuid.uuid4(), cap=1) is None
    assert db.info.transaction_status is IDLE


@READERS
def test_another_kind_of_job_is_refused_before_any_ledger_row_or_task_is_read(
    db: Conn, monkeypatch: pytest.MonkeyPatch, reader: Callable[..., object]
) -> None:
    (task,) = new_tasks(db, "x", kind="diagnostic.echo")

    def never_read(self: object) -> None:
        pytest.fail("the ledger or the tasks were read for a job of another kind")

    for read in ("usage_totals", "attempt_usage", "tasks", "max_attempts_total"):
        monkeypatch.setattr(snapshots.JobBatchSnapshot, read, never_read)

    with pytest.raises(WrongJobKindError, match=r"diagnostic\.echo"):
        reader(db, task.job_id, cap=1)

    assert db.info.transaction_status is IDLE


def test_a_caller_open_transaction_is_refused(db: Conn) -> None:
    (task,) = new_tasks(db, "a")

    with db.transaction():
        with pytest.raises(RuntimeError, match="own transaction"):
            read_job_call_budget(db, task.job_id, cap=1)
        assert db.info.transaction_status is TransactionStatus.INTRANS

    assert db.info.transaction_status is IDLE


@READERS
def test_an_invalid_cap_is_refused_before_anything_is_read(
    db: Conn, monkeypatch: pytest.MonkeyPatch, reader: Callable[..., object]
) -> None:
    (task,) = new_tasks(db, "a")

    def never_opened(*args: object, **kwargs: object) -> None:
        pytest.fail("a snapshot was opened for an invalid cap")

    monkeypatch.setattr("orqestra.aggregation.budget.job_batch_snapshot", never_opened)

    with pytest.raises(ValueError, match="cap"):
        reader(db, task.job_id, cap=-1)


# --- a job with a stored routing policy (P2-4) -----------------------------------------

# Test values only: route-a capped at 2 calls an attempt, route-b bounded by the attempt's 3.
STORED = parse_policy(
    {
        "version": 1,
        "routes": [
            {"route_id": "route-a", "timeout_s": 20, "max_calls_per_attempt": 2},
            {"route_id": "route-b", "timeout_s": 20},
        ],
        "max_calls_per_attempt": 3,
        "retries_per_call": 0,
    }
)


def store_policy(db: Conn, job_id: uuid.UUID, policy: RoutingPolicy = STORED) -> None:
    with db.transaction(), db.cursor(row_factory=tuple_row) as cur:
        insert_routing_policy(cur, job_id, policy)


def one_closed_attempt(db: Conn, routes: list[str], *, kind: str = KIND) -> uuid.UUID:
    """A job of one task (one attempt allowed) whose attempt made one answered call per entry."""
    (task,) = new_tasks(db, "t-0", max_attempts=1, kind=kind)
    store_policy(db, task.job_id)
    attempt = start_attempt(db, task.id, "w", policy=POLICY)
    for seq, route in enumerate(routes):
        answered(db, attempt.id, seq, route_id=route)
    close(db, attempt.id, len(routes))
    complete(db, attempt, SUCCESS)
    return task.job_id


def route_figures(check: CallBudgetCheck) -> list[tuple[object, ...]]:
    return [
        (r.route_id, r.allowed, r.cap, r.bound, r.calls, r.verdict, r.over_bound)
        for r in check.routes
    ]


def test_a_policy_job_is_checked_against_its_stored_bounds_not_the_operator_cap(
    db: Conn,
) -> None:
    job_id = one_closed_attempt(db, ["route-a", "route-a", "route-b"])

    # The operator's cap (1) would make this job exceeded; the stored policy decides.
    _, check = budget_of(db, job_id, cap=1)

    assert check.cap_source == "job"
    assert (check.cap, check.max_attempts_total, check.bound, check.calls) == (3, 1, 3, 3)
    assert check.verdict is BudgetVerdict.WITHIN
    assert route_figures(check) == [
        ("route-a", True, 2, 2, 2, BudgetVerdict.WITHIN, False),
        ("route-b", True, 3, 3, 1, BudgetVerdict.WITHIN, False),
    ]


def test_an_old_workers_rows_over_a_stored_bound_are_reported_per_route(db: Conn) -> None:
    # Ledger rows as a worker that ignores the policy would write them: three calls on
    # route-a (cap 2) and one on route-c, which the policy does not allow (bound 0).
    job_id = one_closed_attempt(db, ["route-a", "route-a", "route-a", "route-c"])

    _, check = budget_of(db, job_id, cap=100)

    assert check.cap_source == "job"
    assert (check.bound, check.calls, check.verdict) == (3, 4, BudgetVerdict.EXCEEDED)
    assert route_figures(check) == [
        ("route-a", True, 2, 2, 3, BudgetVerdict.EXCEEDED, True),
        ("route-b", True, 3, 3, 0, BudgetVerdict.WITHIN, False),
        ("route-c", False, 0, 0, 1, BudgetVerdict.EXCEEDED, True),
    ]


def test_a_job_without_a_policy_is_still_checked_against_the_operator_cap(db: Conn) -> None:
    job_id = closed_with_calls(db, 3, max_attempts=1)

    _, check = budget_of(db, job_id, cap=2)

    assert (check.cap_source, check.routes) == ("operator", ())
    assert (check.cap, check.bound, check.calls, check.verdict) == (
        2,
        2,
        3,
        BudgetVerdict.EXCEEDED,
    )


def unstamped(report: JobUsageReport) -> JobUsageReport:
    """``report`` without its snapshot's time, to compare two reads of the same job."""
    return dataclasses.replace(report, observed_at=datetime.min.replace(tzinfo=UTC))


@pytest.mark.parametrize("policy_job", [True, False], ids=["policy job", "plain job"])
def test_the_route_budget_read_is_the_call_budget_read_with_its_routes(
    db: Conn, policy_job: bool
) -> None:
    """One body: the same report and check, and the routes of the same job."""
    if policy_job:
        job_id = one_closed_attempt(db, ["route-a", "route-a", "route-a", "route-c"])
    else:
        job_id = closed_with_calls(db, 3, max_attempts=1)

    read = read_job_route_budget(db, job_id, cap=2)
    assert read is not None
    assert db.info.transaction_status is IDLE
    report, routes, check = read

    # Each read is its own snapshot with its own observed_at; everything else is equal.
    again, again_check = budget_of(db, job_id, cap=2)
    assert (unstamped(report), check) == (unstamped(again), again_check)
    assert check.cap_source == ("job" if policy_job else "operator")
    route_read = report_job_route_usage(db, job_id)
    assert route_read is not None
    assert (unstamped(report), routes) == (unstamped(route_read[0]), route_read[1])


def test_the_routes_come_from_the_reports_own_snapshot(
    db: Conn, other: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A call committed while the read is open is in neither the report nor its routes."""
    (task,) = new_tasks(db, "t-0", max_attempts=1)
    store_policy(db, task.job_id)
    attempt = start_attempt(db, task.id, "w", policy=POLICY)
    answered(db, attempt.id, 0, route_id="route-a")
    summed = snapshots.JobBatchSnapshot.max_attempts_total

    def late_call_then_sum(snapshot: snapshots.JobBatchSnapshot) -> int:
        answered(other, attempt.id, 1, route_id="route-a")
        return summed(snapshot)

    monkeypatch.setattr(snapshots.JobBatchSnapshot, "max_attempts_total", late_call_then_sum)
    read = read_job_route_budget(db, task.job_id, cap=1)
    assert read is not None
    report, routes, check = read

    assert report.calls == check.calls == 1
    assert sum(route.calls for route in routes.by_route.values()) == 1


def test_an_extraction_job_is_refused_even_with_a_stored_policy(db: Conn) -> None:
    (task,) = new_tasks(db, "x", kind=EXTRACTION_KIND)
    store_policy(db, task.job_id)

    with pytest.raises(WrongJobKindError, match=EXTRACTION_KIND):
        read_job_call_budget(db, task.job_id, cap=1)

    assert db.info.transaction_status is IDLE


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
