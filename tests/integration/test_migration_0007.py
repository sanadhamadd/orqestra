"""Migration 0007 (staged jobs: the blocked state and the guard) against real PostgreSQL (DEC-078).

The upgrade starts from a genuine 0006 schema populated as the code of that time
populated it. It must keep every stored row as it was, with a NULL stage, and leave
plain work exactly as before; fail at once rather than wait while a session uses
``tasks``; and install the guard, which refuses a staged task's terminal write that
did not set ``orqestra.stage_barrier`` in its own transaction. The guard tests use
the very statements the code before 0007 runs (the sweep's recovery, a completion and
a direct cancellation), which this migration leaves unchanged.
"""

import threading
import time
import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.rows import TupleRow
from psycopg.types.json import Jsonb

from orqestra.domain.jobs import AttemptSucceeded, JobSubmission, TaskSpec
from orqestra.persistence.jobs import IdempotencyConflictError, submit_job
from orqestra.persistence.lifecycle import (
    _CANCEL_QUEUED_TASK,
    _FINISH_TASK,
    _RECOVER_TASK,
    claim_next_attempt,
    complete_attempt,
    request_cancellation,
    start_attempt,
)
from orqestra.persistence.migrate import MigrationError, load_migrations, migrate
from tests.integration import historical
from tests.integration.test_attempt_lifecycle import GRACE, POLICY, RETRY, assert_invariants

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

ALL = load_migrations()
UP_TO_0006 = list(ALL[:6])
STAGES = ALL[6]
UP_TO_0007 = list(ALL[:7])  # never a later migration: it has its own tests
KIND = "staged-upgrade"
BEFORE_0007 = historical.TASK_COLUMNS_BEFORE_0007


def connect(url: str, *, autocommit: bool = True) -> Conn:
    conn = psycopg.connect(url, autocommit=autocommit)
    conn.execute("SET statement_timeout = '20s'")  # a hang fails the test instead
    if not autocommit:
        conn.commit()
    return conn


@pytest.fixture
def at_0006(schema_url: str) -> Iterator[Conn]:
    migrate(schema_url, UP_TO_0006)
    with connect(schema_url) as conn:
        yield conn


@pytest.fixture
def current(schema_url: str) -> Iterator[Conn]:
    migrate(schema_url)
    with connect(schema_url) as conn:
        yield conn


def snapshot(conn: Conn) -> dict[str, list[tuple[Any, ...]]]:
    return {
        "tasks": conn.execute(f"SELECT {BEFORE_0007} FROM tasks ORDER BY id").fetchall(),
        "attempts": conn.execute("SELECT * FROM attempts ORDER BY id").fetchall(),
    }


def has_stage(conn: Conn) -> bool:
    row = conn.execute(
        "SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() "
        "AND table_name = 'tasks' AND column_name = 'stage'"
    ).fetchone()
    return row == (1,)


def versions(conn: Conn) -> list[int]:
    return [int(v) for (v,) in conn.execute("SELECT version FROM schema_migrations ORDER BY 1")]


def plain_tasks(conn: Conn, count: int) -> list[uuid.UUID]:
    specs = tuple(TaskSpec(f"t{n}", {}, 3) for n in range(count))
    job = submit_job(conn, JobSubmission(KIND, specs)).job
    return [
        tid
        for (tid,) in conn.execute(
            "SELECT id FROM tasks WHERE job_id = %s ORDER BY task_key", (job.id,)
        )
    ]


def staged_task(conn: Conn, *, stage: int, state: str = "queued") -> uuid.UUID:
    """A staged job's task, inserted as staged submission will store it."""
    job_id, task_id = uuid.uuid4(), uuid.uuid4()
    conn.execute("INSERT INTO jobs (id, kind) VALUES (%s, %s)", (job_id, KIND))
    conn.execute(
        "INSERT INTO tasks (id, job_id, task_key, payload, max_attempts, stage, state) "
        "VALUES (%s, %s, 'k', '{}', 3, %s, %s)",
        (task_id, job_id, stage, state),
    )
    return task_id


def row_of(conn: Conn, task_id: uuid.UUID) -> tuple[Any, ...]:
    row = conn.execute("SELECT * FROM tasks WHERE id = %s", (task_id,)).fetchone()
    assert row is not None
    return row


def guarded(conn: Conn, statement: str, params: tuple[Any, ...], task_id: uuid.UUID) -> None:
    """``statement`` must be refused by the guard, with the task row unchanged."""
    before = row_of(conn, task_id)
    with pytest.raises(errors.CheckViolation) as info:
        conn.execute(statement, params)
    assert info.value.diag.constraint_name == "tasks_stage_barrier"
    assert row_of(conn, task_id) == before


def now(conn: Conn) -> Any:
    row = conn.execute("SELECT statement_timestamp()").fetchone()
    assert row is not None
    return row[0]


# --- the upgrade ------------------------------------------------------------------


def test_upgrades_a_populated_0006_schema_keeping_rows_and_plain_work(
    schema_url: str, at_0006: Conn
) -> None:
    queued, running, cancelled, succeeded = plain_tasks(at_0006, 4)
    live = historical.start(at_0006, running, "w", policy=POLICY)
    historical.cancel_queued(at_0006, cancelled)
    historical.succeed(at_0006, historical.start(at_0006, succeeded, "w", policy=POLICY))
    before = snapshot(at_0006)

    assert [m.label for m in migrate(schema_url, UP_TO_0007)] == [STAGES.label]

    assert versions(at_0006) == [1, 2, 3, 4, 5, 6, 7]
    assert snapshot(at_0006) == before  # every task and attempt as it was
    assert at_0006.execute("SELECT count(*) FROM tasks WHERE stage IS NOT NULL").fetchone() == (0,)
    # Current code on the upgraded schema: plain work as before.
    attempt = claim_next_attempt(at_0006, "w", policy=POLICY, kinds=(KIND,))
    assert attempt is not None
    assert attempt.task_id == queued
    done = complete_attempt(
        at_0006, attempt.id, generation=1, outcome=AttemptSucceeded({"ok": 1}), retry_policy=RETRY
    )
    assert (done.task.state.value, done.task.stage) == ("succeeded", None)
    assert request_cancellation(at_0006, running, grace=GRACE).task.stage is None
    assert live.task_id == running
    assert_invariants(at_0006)


def test_a_plain_job_replays_and_conflicts_on_a_0006_schema(at_0006: Conn) -> None:
    """A plain job's replay sends nothing from 0007, as its insert does (P1-6, from P1-3)."""
    specs = tuple(TaskSpec(f"t{n}", {"n": n}, 3) for n in range(3))
    first = submit_job(at_0006, JobSubmission(KIND, specs, "replay-before-0007"))
    assert first.created
    again = submit_job(at_0006, JobSubmission(KIND, tuple(reversed(specs)), "replay-before-0007"))
    assert (again.created, again.job.id) == (False, first.job.id)
    other = (*specs[:2], TaskSpec("t2", {"n": 9}, 3))
    with pytest.raises(IdempotencyConflictError):
        submit_job(at_0006, JobSubmission(KIND, other, "replay-before-0007"))
    assert not has_stage(at_0006)
    assert at_0006.execute("SELECT count(*) FROM jobs").fetchone() == (1,)


def test_fails_at_once_while_a_session_holds_tasks_and_rolls_back(
    schema_url: str, at_0006: Conn
) -> None:
    plain_tasks(at_0006, 2)
    before = snapshot(at_0006)
    outcome: list[object] = []
    with connect(schema_url, autocommit=False) as reader:
        reader.execute("SELECT count(*) FROM tasks")  # left idle in its transaction

        def run() -> None:
            try:
                outcome.append(migrate(schema_url, UP_TO_0007))
            except Exception as exc:  # returned to the test thread
                outcome.append(exc)

        upgrading = threading.Thread(target=run, daemon=True)
        upgrading.start()
        upgrading.join(timeout=10)
        if upgrading.is_alive():
            pytest.fail("the upgrade waited for a lock instead of refusing at once")
        (refused,) = outcome
        assert isinstance(refused, MigrationError)
        assert refused.sqlstate == "55P03"
        assert "could not lock tasks" in str(refused)
        assert versions(at_0006) == [1, 2, 3, 4, 5, 6]  # no history row
        assert not has_stage(at_0006)  # no column
        assert snapshot(at_0006) == before
        reader.rollback()
    assert [m.label for m in migrate(schema_url, UP_TO_0007)] == [STAGES.label]  # the retry


def test_fails_at_once_while_a_session_writes_jobs_and_rolls_back(
    schema_url: str, at_0006: Conn
) -> None:
    # staged_jobs' foreign key needs SHARE ROW EXCLUSIVE on jobs: an uncommitted write there
    # (an idle session, or a submission in progress) must refuse the upgrade at once, not
    # leave it waiting while it holds tasks.
    plain_tasks(at_0006, 1)
    before = snapshot(at_0006)
    outcome: list[object] = []
    with connect(schema_url, autocommit=False) as writer:
        writer.execute("INSERT INTO jobs (id, kind) VALUES (%s, %s)", (uuid.uuid4(), KIND))

        def run() -> None:
            try:
                outcome.append(migrate(schema_url, UP_TO_0007))
            except Exception as exc:  # returned to the test thread
                outcome.append(exc)

        upgrading = threading.Thread(target=run, daemon=True)
        upgrading.start()
        upgrading.join(timeout=10)
        if upgrading.is_alive():
            pytest.fail("the upgrade waited for the jobs lock instead of refusing at once")
        (refused,) = outcome
        assert isinstance(refused, MigrationError)
        assert refused.sqlstate == "55P03"
        assert "could not lock jobs" in str(refused)
        assert versions(at_0006) == [1, 2, 3, 4, 5, 6]  # no history row
        assert not has_stage(at_0006)  # and nothing else
        assert snapshot(at_0006) == before
        writer.rollback()
    assert [m.label for m in migrate(schema_url, UP_TO_0007)] == [STAGES.label]  # the retry


# --- the guard, against the statements of code from before 0007 ---------------------


def test_the_sweep_s_recovery_of_a_staged_task_is_refused(current: Conn) -> None:
    task_id = staged_task(current, stage=1)
    start_attempt(current, task_id, "w", policy=POLICY)
    at = now(current)
    guarded(current, _RECOVER_TASK, ("failed", at, at, None, task_id), task_id)
    guarded(current, _RECOVER_TASK, ("cancelled", at, at, None, task_id), task_id)


def test_a_completion_of_a_staged_task_is_refused(current: Conn) -> None:
    task_id = staged_task(current, stage=0)
    start_attempt(current, task_id, "w", policy=POLICY)
    guarded(current, _FINISH_TASK, ("succeeded", Jsonb({"x": 1}), True, None, task_id), task_id)


def test_a_direct_cancellation_of_a_blocked_task_is_refused(current: Conn) -> None:
    task_id = staged_task(current, stage=2, state="blocked")
    guarded(current, _CANCEL_QUEUED_TASK, ("cancelled", task_id), task_id)
    # request_cancellation itself now passes through the stage barrier (DEC-080):
    # test_stage_barrier.py covers it, and old code still refused with it in place.


def test_a_variable_left_by_an_earlier_transaction_does_not_open_the_guard(
    schema_url: str, current: Conn
) -> None:
    task_id = staged_task(current, stage=1, state="blocked")
    with connect(schema_url, autocommit=False) as session:
        session.execute("SET LOCAL orqestra.stage_barrier = 'on'")
        session.commit()  # the variable now reads '' in this session, not NULL
        row = session.execute("SELECT current_setting('orqestra.stage_barrier', true)").fetchone()
        assert row == ("",)
        session.rollback()
        with pytest.raises(errors.CheckViolation):
            session.execute(_CANCEL_QUEUED_TASK, ("cancelled", task_id))
        session.rollback()
    assert row_of(current, task_id)[3] == "blocked"


def test_the_guard_opens_only_inside_a_transaction_that_sets_it(
    schema_url: str, current: Conn
) -> None:
    task_id = staged_task(current, stage=1, state="blocked")
    with connect(schema_url, autocommit=False) as session:
        session.execute("SET LOCAL orqestra.stage_barrier = 'on'")
        session.execute(_CANCEL_QUEUED_TASK, ("cancelled", task_id))
        session.commit()
    assert row_of(current, task_id)[3] == "cancelled"


@pytest.mark.parametrize("value", ["off", "true", "ON"])
def test_only_the_exact_value_opens_the_guard(schema_url: str, current: Conn, value: str) -> None:
    task_id = staged_task(current, stage=1, state="blocked")
    with connect(schema_url, autocommit=False) as session:
        session.execute(f"SET LOCAL orqestra.stage_barrier = '{value}'")
        with pytest.raises(errors.CheckViolation):
            session.execute(_CANCEL_QUEUED_TASK, ("cancelled", task_id))
        session.rollback()


def test_a_plain_task_finishes_without_the_variable(current: Conn) -> None:
    (task_id,) = plain_tasks(current, 1)
    start_attempt(current, task_id, "w", policy=POLICY)
    at = now(current)
    current.execute(_RECOVER_TASK, ("failed", at, at, None, task_id))  # no guard for plain tasks
    assert row_of(current, task_id)[3] == "failed"


def test_a_staged_task_s_requeue_and_release_pass_without_the_variable(current: Conn) -> None:
    running = staged_task(current, stage=0)
    start_attempt(current, running, "w", policy=POLICY)
    at = now(current)
    current.execute(_RECOVER_TASK, ("queued", at, None, at, running))  # a requeue: not terminal
    assert row_of(current, running)[3] == "queued"
    blocked = staged_task(current, stage=1, state="blocked")
    current.execute("UPDATE tasks SET state = 'queued' WHERE id = %s", (blocked,))  # a release
    assert row_of(current, blocked)[3] == "queued"


# --- the upgrade's duration on a large table (recorded, never asserted) --------------


@pytest.mark.performance
def test_the_upgrade_s_duration_on_a_million_tasks(schema_url: str, at_0006: Conn) -> None:
    at_0006.execute("SET statement_timeout = 0")  # filling a million rows outlasts the usual bound
    job_id = uuid.uuid4()
    at_0006.execute("INSERT INTO jobs (id, kind) VALUES (%s, %s)", (job_id, KIND))
    at_0006.execute(
        "INSERT INTO tasks (id, job_id, task_key, payload, max_attempts) "
        "SELECT gen_random_uuid(), %s, 't' || n, '{}', 3 FROM generate_series(1, 1000000) AS n",
        (job_id,),
    )
    at_0006.execute("ANALYZE tasks")
    started = time.monotonic()
    assert [m.label for m in migrate(schema_url, UP_TO_0007)] == [STAGES.label]
    took = time.monotonic() - started
    print(f"\nmigration 0007 on 1,000,000 tasks: {took:.2f} s")  # recorded in DEC-078


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
