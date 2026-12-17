"""The stage barrier against real PostgreSQL (DEC-080).

Every terminal write of a staged task (a completion, a revocation, a direct
cancellation) counts the task in its stage and, in the same transaction, releases
the next stage or cancels the stages above. Each test ends by checking the
lifecycle invariants, which include the stage rules. Races are forced in a known
order with test-only gate triggers, waiting in ``pg_locks`` for the competitor to
block before letting go; the repeated races then run free.
"""

import json
import secrets
import threading
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any

import psycopg
import pytest
from psycopg import errors, sql
from psycopg.rows import TupleRow
from psycopg.types.json import Jsonb

from orqestra.domain.errors import OrqestraError
from orqestra.domain.jobs import (
    Attempt,
    AttemptFailed,
    AttemptSucceeded,
    JobStatus,
    JobSubmission,
    JsonValue,
    Task,
)
from orqestra.domain.policy import FailureKind
from orqestra.domain.stages import plan_staged_job
from orqestra.persistence import lifecycle
from orqestra.persistence.jobs import get_job_progress, list_tasks, submit_job
from orqestra.persistence.lifecycle import (
    _CANCEL_QUEUED_TASK,
    _RECOVER_TASK,
    AttemptRevokedError,
    CancellationOutcome,
    TaskNotStartableError,
    claim_next_attempt,
    request_cancellation,
    revoke_next_expired,
    start_attempt,
)
from orqestra.persistence.stages import result_size
from tests.integration.pg_proxy import PgProxy
from tests.integration.test_attempt_lifecycle import (
    EXPIRING,
    GRACE,
    KIND,
    POLICY,
    RETRY,
    SUCCESS,
    assert_invariants,
    complete,
    connect,
    new_tasks,
    no_wait,
    task_now,
    until_expired,
    wait_for_lock,
)

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

PERMANENT = AttemptFailed(FailureKind.PERMANENT, "test.Broken", "no")
TRANSIENT = AttemptFailed(FailureKind.TRANSIENT, "test.Busy", "429")


# --- helpers --------------------------------------------------------------------------


@pytest.fixture
def checked(db: Conn) -> Iterator[Conn]:
    """The migrated test connection; the lifecycle and stage invariants hold at the end."""
    yield db
    assert_invariants(db)


@pytest.fixture
def worker(schema_url: str) -> Iterator[Callable[[], Conn]]:
    """Open extra connections, each a separate worker session; closed at teardown."""
    opened: list[Conn] = []

    def open_connection() -> Conn:
        conn = connect(schema_url)
        opened.append(conn)
        return conn

    yield open_connection
    for conn in opened:
        conn.close()


def staged_job(
    db: Conn,
    *,
    items: int = 20,
    batch_size: int = 2,
    fan_in: int = 4,
    max_attempts: int = 3,
    max_result_bytes: int = 1000,
) -> dict[int, list[Task]]:
    """Submit a staged job; return its tasks by stage, each stage in task_key order.

    At the defaults: 10 parts, then 3 combine tasks, then 1.
    """
    item_values: list[JsonValue] = [{"n": i} for i in range(items)]
    plan = plan_staged_job(
        item_values, batch_size=batch_size, fan_in=fan_in, max_attempts=max_attempts, params={}
    )
    job = submit_job(
        db,
        JobSubmission(
            KIND,
            plan,
            idempotency_key=f"staged-{secrets.token_hex(6)}",
            max_result_bytes=max_result_bytes,
            max_combine_input_bytes=fan_in * max_result_bytes,
        ),
    ).job
    stages: dict[int, list[Task]] = {}
    for task in sorted(list_tasks(db, job.id), key=lambda t: t.task_key):
        assert task.stage is not None
        stages.setdefault(task.stage, []).append(task)
    return stages


def job_of(stages: dict[int, list[Task]]) -> uuid.UUID:
    return stages[0][0].job_id


def counters(db: Conn, job_id: uuid.UUID) -> list[tuple[int, int, int, int, bool]]:
    """(stage, task_count, succeeded, finished, released) per stage."""
    rows = db.execute(
        "SELECT stage, task_count, succeeded, finished, released_at IS NOT NULL "
        "FROM job_stages WHERE job_id = %s ORDER BY stage",
        (job_id,),
    ).fetchall()
    return [tuple(row) for row in rows]


def counter(db: Conn, job_id: uuid.UUID, stage: int) -> tuple[int, int, int, bool]:
    (row,) = [c for c in counters(db, job_id) if c[0] == stage]
    return row[1:]


def states(db: Conn, tasks: list[Task]) -> list[str]:
    return [task_now(db, t.id).state.value for t in tasks]


def run(db: Conn, task: Task, outcome: Any = SUCCESS) -> Attempt:
    """Start ``task`` and complete it with ``outcome``; return the attempt."""
    attempt = start_attempt(db, task.id, "w", policy=POLICY)
    complete(db, attempt, outcome)
    return attempt


def run_stage(db: Conn, tasks: list[Task]) -> None:
    for task in tasks:
        run(db, task)


def job_status(db: Conn, job_id: uuid.UUID) -> JobStatus:
    progress = get_job_progress(db, job_id)
    assert progress is not None
    return progress.status


def attempts_of(db: Conn, tasks: list[Task]) -> int:
    row = db.execute(
        "SELECT count(*) FROM attempts WHERE task_id = ANY(%s)", ([t.id for t in tasks],)
    ).fetchone()
    assert row is not None
    return int(row[0])


def cancelled_like_a_request(db: Conn, tasks: list[Task]) -> None:
    """Each task is cancelled with the columns a direct cancellation writes."""
    rows = db.execute(
        "SELECT state, cancel_requested_at IS NOT NULL, finished_at IS NOT NULL, "
        "finished_at = cancel_requested_at, updated_at = finished_at FROM tasks "
        "WHERE id = ANY(%s)",
        ([t.id for t in tasks],),
    ).fetchall()
    assert rows == [("cancelled", True, True, True, True)] * len(tasks)


RowGate = Callable[[str, str], Callable[[], None]]


def one_row(task: Task) -> str:
    return f"NEW.id = '{task.id}'"


@pytest.fixture
def row_gate(checked: Conn) -> Iterator[Callable[[str, str], Callable[[], None]]]:
    """``row_gate(table, condition)`` holds updates of the rows matching it until released.

    ``condition`` is a trigger ``WHEN`` clause over ``NEW``.

    A test-only row trigger takes a shared advisory lock this fixture holds, so the
    updating transaction stops after it has locked the row, keeping every lock it
    already holds; updates of other rows pass.
    """
    held: list[int] = []

    def close(table: str, condition: str) -> Callable[[], None]:
        key = secrets.randbits(62)
        name = sql.Identifier(f"row_gate_{len(held)}")
        checked.execute(
            sql.SQL("""
                CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN PERFORM pg_advisory_xact_lock_shared({key}); RETURN NEW; END $$;
                CREATE TRIGGER {name} BEFORE UPDATE ON {table} FOR EACH ROW
                    WHEN ({condition}) EXECUTE FUNCTION {name}();
            """).format(
                name=name,
                key=sql.Literal(key),
                table=sql.Identifier(table),
                condition=sql.SQL(condition),
            )
        )
        checked.execute("SELECT pg_advisory_lock(%s)", (key,))
        held.append(key)

        def release() -> None:
            if key in held:
                checked.execute("SELECT pg_advisory_unlock(%s)", (key,))
                held.remove(key)

        return release

    yield close
    for key in list(held):
        checked.execute("SELECT pg_advisory_unlock(%s)", (key,))


def in_thread(call: Callable[[], Any]) -> tuple[threading.Thread, list[Any]]:
    """Run ``call`` in a thread; its result or exception lands in the returned list."""
    out: list[Any] = []

    def target() -> None:
        try:
            out.append(call())
        except Exception as exc:  # reported by the test
            out.append(exc)

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    return thread, out


def joined(thread: threading.Thread, out: list[Any]) -> Any:
    thread.join(20)
    assert not thread.is_alive(), "the transaction never ended"
    (result,) = out
    if isinstance(result, Exception):
        raise result
    return result


def race(url: str, calls: list[Callable[[Conn], Any]]) -> list[Any]:
    """Run every call at once, each on its own connection; return results or errors."""
    barrier = threading.Barrier(len(calls))

    def go(call: Callable[[Conn], Any]) -> Any:
        with connect(url) as conn:
            conn.execute("SET lock_timeout = '10s'")
            barrier.wait()
            try:
                return call(conn)
            except (OrqestraError, psycopg.Error) as exc:
                return exc

    with ThreadPoolExecutor(len(calls)) as pool:
        return list(pool.map(go, calls))


# --- counting --------------------------------------------------------------------------


def test_each_terminal_write_counts_once_and_a_requeue_never(checked: Conn) -> None:
    db = checked
    stages = staged_job(db)
    job = job_of(stages)
    first, second, third = stages[0][:3]

    complete(db, start_attempt(db, first.id, "w", policy=POLICY), TRANSIENT)  # requeued
    assert counter(db, job, 0) == (10, 0, 0, False)
    lost = start_attempt(db, second.id, "w", policy=EXPIRING)
    until_expired(db, lost)
    assert revoke_next_expired(db, retry_policy=RETRY) is not None  # requeued
    assert start_attempt(db, second.id, "w", policy=POLICY).attempt_number == 2
    assert counter(db, job, 0) == (10, 0, 0, False)

    run(db, third)
    assert counter(db, job, 0) == (10, 1, 1, False)
    with pytest.raises(lifecycle.AttemptFinishedError):  # a duplicate completion
        complete(db, lifecycle.list_attempts(db, third.id)[0], SUCCESS)
    assert counter(db, job, 0) == (10, 1, 1, False)


def test_the_last_part_releases_the_next_stage_and_the_job_runs_to_the_top(
    checked: Conn,
) -> None:
    db = checked
    stages = staged_job(db)
    job = job_of(stages)
    run_stage(db, stages[0][:-1])
    assert states(db, stages[1]) == ["blocked"] * 3
    run(db, stages[0][-1])
    assert states(db, stages[1]) == ["queued"] * 3
    assert states(db, stages[2]) == ["blocked"]
    assert counters(db, job) == [(0, 10, 10, 10, False), (1, 3, 0, 0, True), (2, 1, 0, 0, False)]
    released = db.execute(
        "SELECT bool_and(t.available_at = g.released_at AND t.updated_at = g.released_at) "
        "FROM tasks t JOIN job_stages g ON g.job_id = t.job_id AND g.stage = t.stage "
        "WHERE t.job_id = %s AND t.stage = 1",
        (job,),
    ).fetchone()
    assert released == (True,)

    run_stage(db, stages[1])
    run_stage(db, stages[2])
    assert [c[1:] for c in counters(db, job)] == [
        (10, 10, 10, False),
        (3, 3, 3, True),
        (1, 1, 1, True),
    ]
    assert job_status(db, job) is JobStatus.SUCCEEDED


def test_a_blocked_task_cannot_be_started(checked: Conn) -> None:
    stages = staged_job(checked)
    with pytest.raises(TaskNotStartableError):
        start_attempt(checked, stages[1][0].id, "w", policy=POLICY)
    assert states(checked, stages[1]) == ["blocked"] * 3


# --- R1, R2, R3 ---------------------------------------------------------------------------


# The free-running races run a few dozen times in every suite and at full count in
# the performance lane; the choreographed races prove each order every time.
RUNS = 20
STRESS_RUNS = {"r1": 200, "r6": 500}


def last_parts_at_once(db: Conn, url: str, caplog: pytest.LogCaptureFixture, runs: int) -> None:
    caplog.set_level("INFO", logger="orqestra.persistence.stages")
    for _ in range(runs):
        stages = staged_job(db, items=4, batch_size=1, fan_in=4)
        attempts = [start_attempt(db, t.id, "w", policy=POLICY) for t in stages[0]]
        results = race(
            url,
            [(partial(complete, attempt=a, outcome=SUCCESS)) for a in attempts],
        )
        assert all(not isinstance(r, Exception) for r in results), results
        assert counters(db, job_of(stages)) == [(0, 4, 4, 4, False), (1, 1, 0, 0, True)]
        assert states(db, stages[1]) == ["queued"]
    assert sum(r.getMessage() == "stage released" for r in caplog.records) == runs


def test_r1_the_last_parts_completing_at_once_release_the_next_stage_once(
    checked: Conn, schema_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    last_parts_at_once(checked, schema_url, caplog, RUNS)


@pytest.mark.performance
def test_r1_stress(checked: Conn, schema_url: str, caplog: pytest.LogCaptureFixture) -> None:
    last_parts_at_once(checked, schema_url, caplog, STRESS_RUNS["r1"])


def test_r1_a_completion_paused_holding_the_counter_loses_no_count(
    checked: Conn, row_gate: RowGate, worker: Callable[[], Conn]
) -> None:
    db = checked
    stages = staged_job(db, items=4, batch_size=1, fan_in=4)
    first, second = (start_attempt(db, t.id, "w", policy=POLICY) for t in stages[0][:2])
    release = row_gate("job_stages", "NEW.stage = 0")
    a, b = worker(), worker()
    held = in_thread(lambda: complete(a, first, SUCCESS))
    wait_for_lock(db, a, "advisory")  # paused inside its counter update
    other = in_thread(lambda: complete(b, second, SUCCESS))
    wait_for_lock(db, b, "transactionid")  # waits for the counter row
    release()
    joined(*held)
    joined(*other)
    assert counter(db, job_of(stages), 0) == (4, 2, 2, False)


def test_r2_a_committed_completion_whose_answer_was_lost_has_released_the_next_stage(
    checked: Conn, schema_url: str
) -> None:
    db = checked
    stages = staged_job(db, items=4, batch_size=1, fan_in=4)
    run_stage(db, stages[0][:-1])
    last = start_attempt(db, stages[0][-1].id, "w", policy=POLICY)
    with PgProxy(schema_url) as proxy:
        proxy.drop_completion(committed=True)
        with (
            psycopg.connect(proxy.url(schema_url), autocommit=True) as conn,
            pytest.raises(psycopg.OperationalError),
        ):
            complete(conn, last, SUCCESS)
    assert states(db, stages[1]) == ["queued"]
    assert counters(db, job_of(stages)) == [(0, 4, 4, 4, False), (1, 1, 0, 0, True)]
    with pytest.raises(lifecycle.AttemptFinishedError):  # the rewrite is a duplicate
        complete(db, last, SUCCESS)
    assert counters(db, job_of(stages)) == [(0, 4, 4, 4, False), (1, 1, 0, 0, True)]


def test_r3_a_revoked_attempt_completing_late_leaves_the_counter_unchanged(
    checked: Conn,
) -> None:
    db = checked
    stages = staged_job(db)
    late = start_attempt(db, stages[0][0].id, "w", policy=EXPIRING)
    until_expired(db, late)
    assert revoke_next_expired(db, retry_policy=RETRY) is not None
    with pytest.raises(AttemptRevokedError):
        complete(db, late, SUCCESS)
    current = start_attempt(db, stages[0][0].id, "w2", policy=POLICY)
    assert current.attempt_number == 2
    with pytest.raises(lifecycle.StaleAttemptError):
        complete(db, late, PERMANENT)
    assert counter(db, job_of(stages), 0) == (10, 0, 0, False)


# --- R4, R5, R6b: failures and cancellations -------------------------------------------------


def test_r4_a_part_failing_for_good_cancels_every_blocked_stage_above(checked: Conn) -> None:
    db = checked
    stages = staged_job(db)
    job = job_of(stages)
    run(db, stages[0][0], PERMANENT)
    cancelled_like_a_request(db, stages[1] + stages[2])
    assert counters(db, job) == [
        (0, 10, 0, 1, False),
        (1, 3, 0, 3, False),
        (2, 1, 0, 1, False),
    ]
    # The siblings are untouched, and still run.
    assert states(db, stages[0][1:]) == ["queued"] * 9
    assert job_status(db, job) is JobStatus.RUNNING
    run_stage(db, stages[0][1:])
    assert counter(db, job, 0) == (10, 9, 10, False)
    assert job_status(db, job) is JobStatus.FAILED


def test_r4_a_part_exhausting_its_attempts_by_revocation_cancels_the_stages_above(
    checked: Conn,
) -> None:
    db = checked
    stages = staged_job(db, max_attempts=1)
    job = job_of(stages)
    lost = start_attempt(db, stages[0][0].id, "w", policy=EXPIRING)
    until_expired(db, lost)
    revocation = revoke_next_expired(db, retry_policy=RETRY)
    assert revocation is not None
    assert revocation.task.state.value == "failed"
    cancelled_like_a_request(db, stages[1] + stages[2])
    assert counters(db, job) == [
        (0, 10, 0, 1, False),
        (1, 3, 0, 3, False),
        (2, 1, 0, 1, False),
    ]


def test_r5_a_blocked_task_cancelled_by_request_cancels_the_stages_above(checked: Conn) -> None:
    db = checked
    stages = staged_job(db)
    job = job_of(stages)
    result = request_cancellation(db, stages[1][1].id, grace=GRACE)
    assert result.outcome is CancellationOutcome.CANCELLED
    assert states(db, stages[1]) == ["blocked", "cancelled", "blocked"]
    assert states(db, stages[2]) == ["cancelled"]
    assert counters(db, job)[1:] == [(1, 3, 0, 1, False), (2, 1, 0, 1, False)]
    again = request_cancellation(db, stages[1][1].id, grace=GRACE)
    assert again.outcome is CancellationOutcome.ALREADY_FINISHED
    assert counters(db, job)[1:] == [(1, 3, 0, 1, False), (2, 1, 0, 1, False)]


def test_r6b_a_stage_with_a_cancelled_task_is_cancelled_not_released(checked: Conn) -> None:
    db = checked
    stages = staged_job(db)
    job = job_of(stages)
    request_cancellation(db, stages[1][0].id, grace=GRACE)
    run_stage(db, stages[0])
    assert states(db, stages[1]) == ["cancelled"] * 3
    cancelled_like_a_request(db, stages[1][1:])
    assert counters(db, job) == [
        (0, 10, 10, 10, False),
        (1, 3, 0, 3, False),
        (2, 1, 0, 1, False),
    ]
    assert attempts_of(db, stages[1] + stages[2]) == 0
    assert claim_next_attempt(db, "w", policy=POLICY, kinds=(KIND,)) is None
    assert job_status(db, job) is JobStatus.CANCELLED


# --- R6: no lock cycle -----------------------------------------------------------------------


def test_r6_a_cancel_holding_a_blocked_task_against_the_release_of_its_stage(
    checked: Conn, row_gate: RowGate, worker: Callable[[], Conn]
) -> None:
    db = checked
    stages = staged_job(db)
    run_stage(db, stages[0][:-1])
    last = start_attempt(db, stages[0][-1].id, "w", policy=POLICY)
    k = stages[1][1]
    release = row_gate("tasks", one_row(k))
    canceller, completer = worker(), worker()
    cancel = in_thread(lambda: request_cancellation(canceller, k.id, grace=GRACE))
    wait_for_lock(db, canceller, "advisory")  # holds k, paused before its counter
    finish = in_thread(lambda: complete(completer, last, SUCCESS))
    wait_for_lock(db, completer, "transactionid")  # holds stage 0's counter, waits for k
    release()
    assert joined(*cancel).outcome is CancellationOutcome.CANCELLED
    joined(*finish)
    assert states(db, stages[1]) == ["cancelled"] * 3  # release-or-cancel
    assert states(db, stages[2]) == ["cancelled"]
    assert counters(db, job_of(stages))[1:] == [(1, 3, 0, 3, False), (2, 1, 0, 1, False)]


# A cancellation of k (stage 1 of 4 parts, then 2, then 1) against the last part's
# completion ends in one of the two serial orders, and nothing else.
# Cancel first: the release finds stage 1 with a cancelled task and cancels it all.
# Release first: k is queued when the cancellation locks it; the cascade cancels
# stage 2, and k's sibling, no longer blocked, is left to finish (DEC-080).
CANCEL_FIRST = (["cancelled", "cancelled", "cancelled"], [(1, 2, 0, 2, False), (2, 1, 0, 1, False)])
RELEASE_FIRST = (["queued", "cancelled", "cancelled"], [(1, 2, 0, 1, True), (2, 1, 0, 1, False)])


def serial_outcome(db: Conn, stages: dict[int, list[Task]]) -> str:
    """Which serial order the end state of a cancel-against-release equals; fail if neither."""
    job = job_of(stages)
    end = (states(db, stages[1] + stages[2]), counters(db, job)[1:])
    assert counters(db, job)[0] == (0, 4, 4, 4, False)
    if end == CANCEL_FIRST:
        return "cancel_first"
    assert end == RELEASE_FIRST, end
    finished, released = finished_and_released(db, stages[1][1])
    assert finished >= released, (
        f"k finished at {finished}, before its stage's release at {released}"
    )
    return "release_first"


def finished_and_released(db: Conn, k: Task) -> tuple[Any, Any]:
    """k's ``finished_at`` and its stage's ``released_at``, read in one statement.

    In a release-first race k cannot finish before the release, so a cancel-first race
    followed by a wrong release (one that releases a stage with a cancelled task) no
    longer matches RELEASE_FIRST. This cannot flake: the release sets ``released_at =
    statement_timestamp()`` and makes k queued in one transaction; ``request_cancellation``
    first locks k (``_LOCK_TASK``, which waits for that commit) and only then runs
    ``_CANCEL_QUEUED_TASK``, a separate statement setting ``finished_at =
    statement_timestamp()``, so it starts after the release's statement. The two may
    share a microsecond, hence at or after.
    """
    row = db.execute(
        "SELECT t.finished_at, g.released_at FROM tasks t JOIN job_stages g "
        "ON g.job_id = t.job_id AND g.stage = t.stage WHERE t.id = %s",
        (k.id,),
    ).fetchone()
    assert row is not None
    assert None not in row, row
    return row[0], row[1]


def test_r6_a_release_holding_a_blocked_task_against_its_cancel(
    checked: Conn, row_gate: RowGate, worker: Callable[[], Conn]
) -> None:
    db = checked
    stages = staged_job(db, items=4, batch_size=1, fan_in=2)  # 4 parts, 2, 1
    job = job_of(stages)
    run_stage(db, stages[0][:-1])
    last = start_attempt(db, stages[0][-1].id, "w", policy=POLICY)
    sibling, k = stages[1]
    release = row_gate("job_stages", f"NEW.job_id = '{job}' AND NEW.stage = 1")
    completer, canceller = worker(), worker()
    finish = in_thread(lambda: complete(completer, last, SUCCESS))
    wait_for_lock(
        db, completer, "advisory"
    )  # holds both stage 1 tasks (FOR UPDATE), paused in the release
    cancel = in_thread(lambda: request_cancellation(canceller, k.id, grace=GRACE))
    wait_for_lock(db, canceller, "transactionid")  # waits for k
    release()
    joined(*finish)
    assert joined(*cancel).outcome is CancellationOutcome.CANCELLED
    assert serial_outcome(db, stages) == "release_first"
    # The sibling is left to finish; stage 2 stays cancelled and the job ends cancelled.
    claimed = claim_next_attempt(db, "w", policy=POLICY, kinds=(KIND,))
    assert claimed is not None
    assert claimed.task_id == sibling.id
    complete(db, claimed, SUCCESS)
    assert counters(db, job)[1:] == [(1, 2, 1, 2, True), (2, 1, 0, 1, False)]
    assert states(db, stages[2]) == ["cancelled"]
    assert attempts_of(db, stages[2]) == 0
    assert job_status(db, job) is JobStatus.CANCELLED


def test_r6_a_failure_cascade_against_a_cancel_holding_a_blocked_task(
    checked: Conn, row_gate: RowGate, worker: Callable[[], Conn]
) -> None:
    db = checked
    stages = staged_job(db)
    failing = start_attempt(db, stages[0][0].id, "w", policy=POLICY)
    k = stages[1][2]
    release = row_gate("tasks", one_row(k))
    canceller, completer = worker(), worker()
    cancel = in_thread(lambda: request_cancellation(canceller, k.id, grace=GRACE))
    wait_for_lock(db, canceller, "advisory")
    fail = in_thread(lambda: complete(completer, failing, PERMANENT))
    wait_for_lock(db, completer, "transactionid")
    release()
    joined(*cancel)
    joined(*fail)
    assert states(db, stages[1]) == ["cancelled"] * 3
    assert states(db, stages[2]) == ["cancelled"]
    assert counters(db, job_of(stages))[1:] == [(1, 3, 0, 3, False), (2, 1, 0, 1, False)]


def test_r6_two_cancels_at_different_stages(
    checked: Conn, row_gate: RowGate, worker: Callable[[], Conn]
) -> None:
    db = checked
    stages = staged_job(db, fan_in=2)  # 10 parts, then 5, 3, 2 and 1
    lower, upper = stages[1][0], stages[2][1]
    release = row_gate("tasks", one_row(upper))
    first, second = worker(), worker()
    high = in_thread(lambda: request_cancellation(first, upper.id, grace=GRACE))
    wait_for_lock(db, first, "advisory")  # holds a stage 2 task
    low = in_thread(lambda: request_cancellation(second, lower.id, grace=GRACE))
    wait_for_lock(db, second, "transactionid")  # holds stage 1's counter, waits for it
    release()
    joined(*high)
    joined(*low)
    assert states(db, stages[1]) == ["cancelled", "blocked", "blocked", "blocked", "blocked"]
    for stage in (2, 3, 4):
        assert set(states(db, stages[stage])) == {"cancelled"}
    assert [c[3] for c in counters(db, job_of(stages))] == [0, 1, 3, 2, 1]


def no_deadlock(results: list[Any]) -> None:
    assert not [r for r in results if isinstance(r, Exception)], results


def free_cancel_against_release(db: Conn, schema_url: str, runs: int) -> None:
    seen: Counter[str] = Counter()
    for _ in range(runs):
        stages = staged_job(db, items=4, batch_size=1, fan_in=2)  # 4 parts, 2, 1
        run_stage(db, stages[0][:-1])
        last = start_attempt(db, stages[0][-1].id, "w", policy=POLICY)
        k = stages[1][1]
        results = race(
            schema_url,
            [
                partial(complete, attempt=last, outcome=SUCCESS),
                partial(request_cancellation, task_id=k.id, grace=GRACE),
            ],
        )
        no_deadlock(results)
        assert results[1].outcome is CancellationOutcome.CANCELLED
        seen[serial_outcome(db, stages)] += 1
    print(f"free_cancel_against_release: {dict(seen)}")  # information only, no minimum


def free_cascade_against_cancel(db: Conn, schema_url: str, runs: int) -> None:
    for _ in range(runs):
        stages = staged_job(db, items=4, batch_size=1, fan_in=2)
        failing = start_attempt(db, stages[0][0].id, "w", policy=POLICY)
        k = stages[1][1]
        no_deadlock(
            race(
                schema_url,
                [
                    partial(complete, attempt=failing, outcome=PERMANENT),
                    partial(request_cancellation, task_id=k.id, grace=GRACE),
                ],
            )
        )
        assert set(states(db, stages[1] + stages[2])) == {"cancelled"}
        assert [c[3] for c in counters(db, job_of(stages))] == [1, 2, 1]


def free_cancels_at_different_stages(db: Conn, schema_url: str, runs: int) -> None:
    for _ in range(runs):
        stages = staged_job(db, items=8, batch_size=1, fan_in=2)  # 8 parts, 4, 2, 1
        lower, upper = stages[1][0], stages[2][1]
        no_deadlock(
            race(
                schema_url,
                [
                    partial(request_cancellation, task_id=lower.id, grace=GRACE),
                    partial(request_cancellation, task_id=upper.id, grace=GRACE),
                ],
            )
        )
        assert states(db, stages[1]) == ["cancelled", "blocked", "blocked", "blocked"]
        assert set(states(db, stages[2] + stages[3])) == {"cancelled"}
        assert [c[3] for c in counters(db, job_of(stages))] == [0, 1, 2, 1]


@pytest.mark.parametrize(
    "free",
    [free_cancel_against_release, free_cascade_against_cancel, free_cancels_at_different_stages],
)
def test_r6_free_running(checked: Conn, schema_url: str, free: Callable[..., None]) -> None:
    free(checked, schema_url, RUNS * 2)


@pytest.mark.performance
@pytest.mark.parametrize(
    "free",
    [free_cancel_against_release, free_cascade_against_cancel, free_cancels_at_different_stages],
)
def test_r6_stress(checked: Conn, schema_url: str, free: Callable[..., None]) -> None:
    free(checked, schema_url, STRESS_RUNS["r6"])


# --- R11: code from before 0007 ------------------------------------------------------------


def test_r11_old_code_is_still_refused_and_a_current_sweep_recovers_through_the_barrier(
    checked: Conn,
) -> None:
    db = checked
    stages = staged_job(db, max_attempts=1)
    lost = start_attempt(db, stages[0][0].id, "w", policy=EXPIRING)
    until_expired(db, lost)
    at = db.execute("SELECT statement_timestamp()").fetchone()
    assert at is not None
    before = counters(db, job_of(stages))
    for statement, params in (
        (_RECOVER_TASK, ("failed", at[0], at[0], None, stages[0][0].id)),
        (_CANCEL_QUEUED_TASK, ("cancelled", stages[1][0].id)),
    ):
        with pytest.raises(errors.CheckViolation) as info:
            db.execute(statement, params)
        assert info.value.diag.constraint_name == "tasks_stage_barrier"
    assert counters(db, job_of(stages)) == before
    assert states(db, stages[0][:1] + stages[1][:1]) == ["running", "blocked"]

    revocation = revoke_next_expired(db, retry_policy=RETRY)
    assert revocation is not None
    assert revocation.task.state.value == "failed"
    assert set(states(db, stages[1] + stages[2])) == {"cancelled"}


# --- R15: a frozen holder of the counter -------------------------------------------------------


def test_r15_a_held_counter_makes_siblings_retry_and_nothing_is_lost(
    checked: Conn, worker: Callable[[], Conn]
) -> None:
    db = checked
    # Completions in one job; a revocation that ends its task (no attempt left) in another.
    released = staged_job(db, items=4, batch_size=1, fan_in=4)
    failing = staged_job(db, items=4, batch_size=1, fan_in=4, max_attempts=1)
    done = start_attempt(db, released[0][0].id, "w", policy=POLICY)
    expired = start_attempt(db, failing[0][0].id, "w", policy=EXPIRING)
    until_expired(db, expired)
    holder = worker()  # a frozen worker, holding both jobs' stage 0 counters
    holder.execute("BEGIN")
    holder.execute(
        "SELECT 1 FROM job_stages WHERE job_id = ANY(%s) AND stage = 0 FOR UPDATE",
        ([job_of(released), job_of(failing)],),
    )
    sibling = no_wait(worker())
    with pytest.raises(errors.LockNotAvailable):
        complete(sibling, done, SUCCESS)
    with pytest.raises(errors.LockNotAvailable):
        revoke_next_expired(sibling, retry_policy=RETRY)
    assert counter(db, job_of(released), 0) == (4, 0, 0, False)
    assert counter(db, job_of(failing), 0) == (4, 0, 0, False)
    assert states(db, [released[0][0], failing[0][0]]) == ["running", "running"]

    holder.execute("COMMIT")
    complete(sibling, done, SUCCESS)  # retried whole
    revocation = revoke_next_expired(sibling, retry_policy=RETRY)
    assert revocation is not None
    assert revocation.task.state.value == "failed"
    run_stage(db, released[0][1:])
    assert counters(db, job_of(released)) == [(0, 4, 4, 4, False), (1, 1, 0, 0, True)]
    assert states(db, released[1]) == ["queued"]
    assert counters(db, job_of(failing)) == [(0, 4, 0, 1, False), (1, 1, 0, 1, False)]


# --- the size backstop ----------------------------------------------------------------------


def sized(size: int) -> JsonValue:
    """A result whose jsonb text is ``size`` bytes.

    Its keys are out of jsonb's order, and Python's compact JSON of it is shorter,
    so only the database's normalised text measures it right:
    ``{"r": "xx…", "zz": 1}`` is 18 + n bytes.
    """
    return {"zz": 1, "r": "x" * (size - 18)}


def test_a_staged_result_over_its_bound_is_refused_with_nothing_changed(checked: Conn) -> None:
    db = checked
    stages = staged_job(db, max_result_bytes=40)
    first, second = stages[0][:2]
    exact = start_attempt(db, first.id, "w", policy=POLICY)
    measure = f"SELECT {result_size('%s')}"
    assert db.execute(measure, (Jsonb(sized(40)),)).fetchone() == (40,)
    assert len(json.dumps(sized(40), separators=(",", ":"))) < 40
    complete(db, exact, AttemptSucceeded(sized(40)))
    stored = f"SELECT {result_size('result')} FROM tasks WHERE id = %s"
    assert db.execute(stored, (first.id,)).fetchone() == (40,)  # the parameter's measure
    over = start_attempt(db, second.id, "w", policy=POLICY)
    task_before = task_now(db, second.id)
    with pytest.raises(ValueError, match="max_result_bytes"):
        complete(db, over, AttemptSucceeded(sized(41)))
    assert task_now(db, second.id) == task_before
    after = lifecycle.get_attempt(db, over.id)  # still running, its lease unchanged
    assert after == over
    assert after is not None
    assert (after.state.value, after.lease_expires_at) == ("running", over.lease_expires_at)
    assert counter(db, job_of(stages), 0) == (10, 1, 1, False)


RENDERED: list[JsonValue] = [
    {"one": 1.0, "tenth": 0.10, "neg": -0.0},  # trailing zeros and a negative zero
    {"hundred": 1e2, "tiny": 1e-7, "huge": 1e20},  # exponents
    {"big": 10**30, "negative": -(10**25)},  # integers past int64
    {"text": 'é😀\n"\\\u0001', "é": "key"},  # escapes, non-ASCII and a control character
    [1, "z", None, True, {"b": 2, "a": 1}],  # not an object, keys out of order
]


def test_the_parameter_and_the_stored_result_measure_the_same(checked: Conn) -> None:
    # AUDIT (C on the P1-4 plan): the backstop measures the stored result, and the size of
    # a value as sent must agree with it, on numbers and strings as well as key order.
    db = checked
    tasks = staged_job(db, max_result_bytes=1000)[0][: len(RENDERED)]
    measure = f"SELECT {result_size('%s')}"
    stored = f"SELECT {result_size('result')} FROM tasks WHERE id = %s"
    for task, value in zip(tasks, RENDERED, strict=True):
        sent = db.execute(measure, (Jsonb(value),)).fetchone()
        complete(db, start_attempt(db, task.id, "w", policy=POLICY), AttemptSucceeded(value))
        assert db.execute(stored, (task.id,)).fetchone() == sent, value


def test_a_plain_task_never_enters_the_barrier(
    checked: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = checked

    def refuse(*args: Any) -> None:
        raise AssertionError("a plain task entered the stage barrier")

    monkeypatch.setattr(lifecycle, "open_barrier", refuse)
    monkeypatch.setattr(lifecycle, "finish_in_stage", refuse)
    done, failed, queued, lost = new_tasks(db, "a", "b", "c", "d", max_attempts=1)
    complete(db, start_attempt(db, done.id, "w", policy=POLICY), AttemptSucceeded(sized(5000)))
    complete(db, start_attempt(db, failed.id, "w", policy=POLICY), PERMANENT)
    assert request_cancellation(db, queued.id, grace=GRACE).outcome is CancellationOutcome.CANCELLED
    expired = start_attempt(db, lost.id, "w", policy=EXPIRING)
    until_expired(db, expired)
    assert revoke_next_expired(db, retry_policy=RETRY) is not None
    assert states(db, [done, failed, queued, lost]) == [
        "succeeded",
        "failed",
        "cancelled",
        "failed",
    ]
    # A staged task's requeue is not terminal either: no barrier, no count.
    stages = staged_job(db)
    retried, revoked = stages[0][:2]
    complete(db, start_attempt(db, retried.id, "w", policy=POLICY), TRANSIENT)
    expiring = start_attempt(db, revoked.id, "w", policy=EXPIRING)
    until_expired(db, expiring)
    assert revoke_next_expired(db, retry_policy=RETRY) is not None
    assert states(db, [retried, revoked]) == ["queued", "queued"]
    assert counter(db, job_of(stages), 0) == (10, 0, 0, False)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
