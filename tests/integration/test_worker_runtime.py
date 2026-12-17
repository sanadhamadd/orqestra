"""The single-slot worker runtime against PostgreSQL, run in this process (DEC-045).

Each worker runs on a thread with a recording watchdog and a ``terminate`` that
raises instead of ending the process; the process-level tests in
``test_worker_process.py`` show the real exits. Handlers wait on events the
test sets, and the test waits for PostgreSQL to show each state (bounded), so
no assertion depends on timing luck.
"""

import functools
import itertools
import json
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, NoReturn

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.domain.errors import PermanentError, TransientError
from orqestra.domain.jobs import AttemptSucceeded, JobSubmission, JsonValue, Task, TaskSpec
from orqestra.domain.leases import LeasePolicy
from orqestra.domain.retry import retry_delay
from orqestra.domain.stages import plan_staged_job
from orqestra.persistence import stages as stored
from orqestra.persistence.jobs import list_tasks, submit_job
from orqestra.persistence.lifecycle import (
    request_cancellation,
    revoke_next_expired,
    start_attempt,
)
from orqestra.persistence.provider_usage import (
    AttemptCapture,
    CaptureState,
    CaptureTier,
    ClosedBy,
    capture_of,
)
from orqestra.worker import runtime
from orqestra.worker.fence import ExitCode, Expiry, Guard, Watchdog
from orqestra.worker.handlers import (
    HandlerCancelled,
    HandlerRegistry,
    Registered,
    StagedHandlers,
    TaskContext,
)
from orqestra.worker.runtime import Worker, connect_supervisor
from orqestra.worker.settings import WorkerSettings, server_milliseconds
from orqestra.worker.usage import UsageSink
from tests.integration.pg_proxy import PgProxy
from tests.integration.test_attempt_lifecycle import POLICY, RETRY, assert_invariants, complete

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

# Test values only (DEC-034). Generous database bounds keep a loaded machine from
# tripping the recording watchdog; the process tests use tighter ones. Measured on this
# file under generated load (1-minute load average 20): the slowest supervisor call that
# returned, outside the tests that stall a call on purpose, took 0.77 s, so a 0.9 s bound
# left too little room. A 2.5 s bound is over 3 times that. It is not a whole number of
# seconds on purpose: the connect timeout is the bound rounded up to whole seconds
# (supervisor_conninfo), so here 3 s, and a connect to a frozen server must outlast the
# bound for the idle abort to fire first and count the stall (DEC-074). At a whole 2 s the
# two expire together, and a connect timeout that wins is a sweep failure, not a stall.
# The heartbeat must be longer than the bound (3 s), and the lease keeps room for one
# missed heartbeat: a heartbeat lock-timed at 3 s, even if retried only at the next
# interval (6 s), is confirmed by 6 + 2.5 = 8.5 s, before the fence at 10 - 1 = 9 s.
# WorkerSettings' rules hold: 3 + 2.5 + 1 < 10, and 10 >= 3 x 2.5 + 1 since 3 s is
# shorter than 2 x 2.5 s.
SETTINGS = WorkerSettings(
    _env_file=None,
    lease=timedelta(seconds=10),
    execution_timeout=timedelta(minutes=5),
    heartbeat_interval=timedelta(seconds=3),
    db_operation_timeout=timedelta(milliseconds=2500),
    lock_timeout=timedelta(milliseconds=300),
    fence_margin=timedelta(seconds=1),
    poll_interval=timedelta(milliseconds=100),
    recovery_interval=timedelta(milliseconds=300),
    recovery_batch_limit=5,
    shutdown_timeout=timedelta(seconds=5),
    retry_base_delay=timedelta(milliseconds=50),
    retry_max_delay=timedelta(milliseconds=200),
)
WAIT = 20.0  # the bound on every wait for a state to appear


@pytest.fixture
def checked(db: Conn) -> Iterator[Conn]:
    """The migrated test connection; the lifecycle invariants must hold when the test ends."""
    yield db
    assert_invariants(db)


def eventually[T](check: Callable[[], T | None], what: str, timeout: float = WAIT) -> T:
    """Poll ``check`` until it returns something truthy; fail after ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.02)
    pytest.fail(f"timed out waiting for {what}")


class Terminated(Exception):  # noqa: N818
    pass


@dataclass
class Gate:
    """Handlers wait on ``release``; ``runs`` records the attempts that ran."""

    release: threading.Event = field(default_factory=threading.Event)
    runs: list[uuid.UUID] = field(default_factory=list)

    def handler(self, ctx: TaskContext, payload: JsonValue) -> JsonValue:
        self.runs.append(ctx.attempt_id)
        assert self.release.wait(60)
        return {"ran": str(ctx.attempt_id)}


@dataclass
class Probe:
    worker: Worker
    expiries: list[Expiry]
    terminations: list[tuple[ExitCode, str]]
    thread: threading.Thread
    failures: list[BaseException]

    def ownership_deadline(self) -> float | None:
        return self.worker._watchdog.deadline(Guard.OWNERSHIP)


@contextmanager
def running_worker(
    url: str,
    handlers: Mapping[str, Registered],
    settings: WorkerSettings = SETTINGS,
    usage: UsageSink | None = None,
    route_timeouts: Mapping[str, timedelta] | None = None,
    worker_id: str | None = None,
) -> Iterator[Probe]:
    expiries: list[Expiry] = []
    terminations: list[tuple[ExitCode, str]] = []

    def terminate(code: ExitCode, event: str, message: str, context: Any) -> NoReturn:
        terminations.append((code, event))
        raise Terminated(event)

    worker = Worker(
        registry=HandlerRegistry(handlers),
        settings=settings,
        connect=functools.partial(connect_supervisor, url, settings),
        watchdog=Watchdog(terminate=expiries.append),
        terminate=terminate,
        usage=usage,
        route_timeouts=route_timeouts,
        worker_id=worker_id,
    )
    failures: list[BaseException] = []

    def run() -> None:
        try:
            worker.run()
        except Terminated:
            pass
        except BaseException as exc:  # reported by the test
            failures.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    probe = Probe(worker, expiries, terminations, thread, failures)
    try:
        yield probe
    finally:
        worker.request_stop()
        thread.join(WAIT)
        assert not thread.is_alive(), "the worker did not stop"
        assert failures == []


def submit(db: Conn, kind: str, *payloads: JsonValue, max_attempts: int = 3) -> list[Task]:
    specs = tuple(TaskSpec(f"t{i}", payload, max_attempts) for i, payload in enumerate(payloads))
    job = submit_job(db, JobSubmission(kind, specs)).job
    return sorted(list_tasks(db, job.id), key=lambda task: task.task_key)


def rows(db: Conn, query: str, *params: object) -> list[tuple[Any, ...]]:
    return db.execute(query, params).fetchall()


def task_states(db: Conn, tasks: list[Task]) -> list[tuple[str, int]]:
    return rows(
        db,
        "SELECT state, attempt_count FROM tasks WHERE id = ANY(%s) ORDER BY task_key",
        [t.id for t in tasks],
    )


def attempts_of(db: Conn, task: Task) -> list[tuple[Any, ...]]:
    return rows(
        db,
        "SELECT attempt_number, state, failure_kind, error_type, worker_id, revoked_reason "
        "FROM attempts WHERE task_id = %s ORDER BY attempt_number",
        task.id,
    )


def running_attempt(db: Conn, task: Task) -> tuple[Any, ...] | None:
    found = rows(
        db,
        "SELECT id, lease_expires_at, started_at FROM attempts "
        "WHERE task_id = %s AND state = 'running'",
        task.id,
    )
    return found[0] if found else None


def echo(ctx: TaskContext, payload: JsonValue) -> JsonValue:
    return payload


# --- claiming and completing ------------------------------------------------------


def test_supported_tasks_are_completed_and_others_stay_queued(
    schema_url: str, checked: Conn
) -> None:
    supported = submit(checked, "echo", {"n": 1}, None, [1, 2])
    unsupported = submit(checked, "other", {"n": 2}, {"n": 3})
    with running_worker(schema_url, {"echo": echo}) as probe:
        eventually(
            lambda: task_states(checked, supported) == [("succeeded", 1)] * 3, "the supported tasks"
        )
    results = rows(
        checked,
        "SELECT result FROM tasks WHERE id = ANY(%s) ORDER BY task_key",
        [t.id for t in supported],
    )
    assert [r[0] for r in results] == [{"n": 1}, None, [1, 2]]  # None is JSON null (DEC-030)
    assert task_states(checked, unsupported) == [("queued", 0)] * 2
    assert rows(
        checked,
        "SELECT count(*) FROM attempts WHERE task_id = ANY(%s)",
        [t.id for t in unsupported],
    ) == [(0,)]
    assert {a[4] for t in supported for a in attempts_of(checked, t)} == {probe.worker.worker_id}
    assert probe.expiries == []
    assert probe.terminations == []


def test_concurrent_workers_never_share_a_generation_or_hold_two_tasks(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    payloads: list[JsonValue] = [{"i": i} for i in range(6)]
    tasks = submit(checked, "gated", *payloads)
    with (
        running_worker(schema_url, {"gated": gate.handler}) as first,
        running_worker(schema_url, {"gated": gate.handler}) as second,
        running_worker(schema_url, {"gated": gate.handler}) as third,
    ):
        per_worker = eventually(
            lambda: (
                rows(
                    checked,
                    "SELECT worker_id, count(*) FROM attempts "
                    "WHERE state = 'running' GROUP BY worker_id",
                )
                if len(gate.runs) == 3
                else None
            ),
            "three handlers to run",
        )
        # Each worker holds exactly one task; the other three are untouched.
        assert sorted(per_worker) == sorted((w.worker.worker_id, 1) for w in (first, second, third))
        assert sorted(task_states(checked, tasks)) == [("queued", 0)] * 3 + [("running", 1)] * 3
        gate.release.set()
        eventually(lambda: task_states(checked, tasks) == [("succeeded", 1)] * 6, "every task")
    assert len(gate.runs) == len(set(gate.runs)) == 6
    for task in tasks:
        ((number, state, *_),) = attempts_of(checked, task)  # exactly one attempt each
        assert (number, state) == (1, "succeeded")
    assert all(not w.expiries and not w.terminations for w in (first, second, third))


def test_no_second_task_is_claimed_while_a_handler_runs(schema_url: str, checked: Conn) -> None:
    gate = Gate()
    first, second = submit(checked, "gated", {"i": 1}, {"i": 2})
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        leases: set[object] = set()

        def renewed_twice() -> bool:
            found = running_attempt(checked, first) or running_attempt(checked, second)
            if found is not None:
                leases.add(found[1])
            return len(leases) >= 3

        eventually(renewed_twice, "two renewals of the first task")
        assert sorted(task_states(checked, [first, second])) == [("queued", 0), ("running", 1)]
        gate.release.set()
        eventually(
            lambda: task_states(checked, [first, second]) == [("succeeded", 1)] * 2, "both tasks"
        )
    (earlier_end, later_start) = rows(
        checked,
        "SELECT min(finished_at), max(started_at) FROM attempts WHERE task_id = ANY(%s)",
        [first.id, second.id],
    )[0]
    assert later_start >= earlier_end  # one at a time
    assert probe.expiries == []


# --- heartbeats and recovery ---------------------------------------------------------


def test_heartbeats_keep_a_slow_handler_alive(schema_url: str, checked: Conn) -> None:
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        leases: list[datetime] = []

        def renewals() -> bool:
            found = running_attempt(checked, task)
            if found is not None and (not leases or found[1] != leases[-1]):
                leases.append(found[1])
            return len(leases) >= 4

        eventually(renewals, "three renewals")
        assert leases == sorted(leases)  # the lease only ever moves later
        deadline = probe.ownership_deadline()
        assert deadline is not None
        assert deadline > time.monotonic()  # confirmed renewals moved it
        gate.release.set()
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the task")
    ((number, state, _, _, _, revoked),) = attempts_of(checked, task)
    assert (number, state, revoked) == (1, "succeeded", None)
    assert probe.expiries == []


def test_a_busy_worker_recovers_another_workers_expired_attempt(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    (own,) = submit(checked, "gated", {})
    (orphan,) = submit(checked, "orphaned", {})  # a kind this worker does not run
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        eventually(lambda: len(gate.runs) == 1, "the own handler")
        # Started only now, so its lease can only expire while this worker is busy.
        dead = start_attempt(
            checked,
            orphan.id,
            "dead-worker",
            policy=LeasePolicy(
                lease=timedelta(milliseconds=300), execution_timeout=timedelta(minutes=1)
            ),
        )
        both = eventually(
            lambda: rows(
                checked,
                "SELECT d.state, d.revoked_reason, o.state, d.finished_at > o.started_at "
                "FROM attempts d, attempts o "
                "WHERE d.id = %s AND o.task_id = %s AND d.state = 'revoked'",
                dead.id,
                own.id,
            ),
            "the expired attempt to be revoked",
        )
        # Revoked by this worker after its own handler started, while it still ran.
        assert both == [("revoked", "lease_expired", "running", True)]
        assert len(gate.runs) == 1
        assert task_states(checked, [orphan]) == [("queued", 1)]
        gate.release.set()
        eventually(lambda: task_states(checked, [own]) == [("succeeded", 1)], "the own task")
    assert probe.expiries == []


# --- handler outcomes and database errors ---------------------------------------------


def failing(ctx: TaskContext, payload: JsonValue) -> JsonValue:
    assert isinstance(payload, dict)
    match payload["mode"]:
        case "transient":
            raise TransientError("later")
        case "permanent":
            raise PermanentError("never")
        case "bug":
            raise KeyError("missing")
        case "cancelled":
            raise HandlerCancelled  # without a request
        case _:
            return float("nan")


def test_handler_failures_follow_the_existing_classification(
    schema_url: str, checked: Conn
) -> None:
    modes = ["transient", "permanent", "bug", "cancelled", "invalid"]
    payloads: list[JsonValue] = [{"mode": m} for m in modes]
    tasks = submit(checked, "failing", *payloads, max_attempts=1)
    with running_worker(schema_url, {"failing": failing}) as probe:
        eventually(lambda: task_states(checked, tasks) == [("failed", 1)] * 5, "every failure")
    recorded = [attempts_of(checked, t)[0][2:4] for t in tasks]
    assert recorded == [
        ("transient", "orqestra.domain.errors.TransientError"),
        ("permanent", "orqestra.domain.errors.PermanentError"),
        ("unclassified", "builtins.KeyError"),
        ("unclassified", "orqestra.worker.handlers.HandlerCancelled"),
        ("unclassified", "orqestra.worker.handlers.InvalidHandlerResult"),
    ]
    assert probe.terminations == []
    assert_invariants(checked)


def test_a_transient_failure_is_retried_no_earlier_than_its_stored_time(
    schema_url: str, checked: Conn
) -> None:
    # Delays well above the poll interval, so an early claim would be seen (DEC-053).
    settings = SETTINGS.model_copy(
        update={
            "retry_base_delay": timedelta(milliseconds=400),
            "retry_max_delay": timedelta(milliseconds=800),
        }
    )
    (task,) = submit(checked, "failing", {"mode": "transient"}, max_attempts=3)
    with running_worker(schema_url, {"failing": failing}, settings) as probe:
        eventually(lambda: task_states(checked, [task]) == [("failed", 3)], "every attempt")
    history = rows(
        checked,
        "SELECT attempt_number, started_at, finished_at FROM attempts "
        "WHERE task_id = %s ORDER BY attempt_number",
        task.id,
    )
    for (n, _, finished), (_, started, _) in itertools.pairwise(history):
        # The requeue's clock is at or after the attempt's end; the claim at or after it.
        assert started >= finished + retry_delay(settings.retry_policy, task.id, n)
    # The exhausted third failure scheduled nothing: the stored time is the second retry's.
    ((available,),) = rows(checked, "SELECT available_at FROM tasks WHERE id = %s", task.id)
    assert history[1][2] + retry_delay(settings.retry_policy, task.id, 2) <= available
    assert available <= history[2][1]
    assert probe.terminations == []
    assert_invariants(checked)


def test_a_lost_supervisor_connection_is_not_a_handler_failure(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        # The claim's row alone is no proof: the worker still reads the task and its job
        # on this connection before the handler starts. Wait for the handler and its fence.
        eventually(lambda: len(gate.runs) == 1, "the handler")
        eventually(probe.ownership_deadline, "the fence")
        first = eventually(lambda: running_attempt(checked, task), "the task to run")
        conn = probe.worker._conn
        assert conn is not None
        killed = conn.info.backend_pid
        assert rows(checked, "SELECT pg_terminate_backend(%s)", killed) == [(True,)]
        # The next heartbeat fails unconfirmed; the worker reconnects and renews again.
        eventually(
            lambda: (
                (found := running_attempt(checked, task)) is not None
                and found[1] > first[1]
                and probe.worker._conn is not None
                and probe.worker._conn.info.backend_pid != killed
            ),
            "a renewal on a new connection",
        )
        gate.release.set()
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the task")
    ((_, state, failure_kind, *_),) = attempts_of(checked, task)
    assert (state, failure_kind) == ("succeeded", None)
    assert probe.expiries == []
    assert probe.terminations == []


def test_a_rejected_valid_outcome_ends_the_worker_without_a_failure(
    schema_url: str, checked: Conn
) -> None:
    checked.execute("""
        CREATE FUNCTION reject_success() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'rejected for the test' USING ERRCODE = 'check_violation'; END $$;
        CREATE TRIGGER reject_success BEFORE UPDATE ON attempts FOR EACH ROW
            WHEN (NEW.state = 'succeeded') EXECUTE FUNCTION reject_success();
    """)
    (task,) = submit(checked, "echo", {"x": 1})
    with running_worker(schema_url, {"echo": echo}) as probe:
        eventually(lambda: probe.terminations, "the worker to end")
    assert probe.terminations == [(ExitCode.DEFECT, "completion_rejected")]
    ((_, state, failure_kind, *_),) = attempts_of(checked, task)
    assert (state, failure_kind) == ("running", None)  # nothing recorded as a handler failure
    checked.execute("DROP TRIGGER reject_success ON attempts")


def test_a_retryable_completion_error_is_retried_without_rerunning_the_handler(
    schema_url: str, checked: Conn
) -> None:
    # A sequence survives the rollback of the transaction it fails, so only the
    # first completion is rejected.
    checked.execute("""
        CREATE SEQUENCE completions;
        CREATE FUNCTION deadlock_once() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('completions') = 1 THEN
                RAISE EXCEPTION 'deadlock for the test' USING ERRCODE = 'deadlock_detected';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER deadlock_once BEFORE UPDATE ON attempts FOR EACH ROW
            WHEN (NEW.state = 'succeeded') EXECUTE FUNCTION deadlock_once();
    """)
    gate = Gate()
    gate.release.set()
    (task,) = submit(checked, "gated", {})
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the task")
    assert len(gate.runs) == 1
    assert rows(checked, "SELECT last_value FROM completions") == [(2,)]  # rejected once
    assert probe.terminations == []
    assert probe.expiries == []
    checked.execute("DROP TRIGGER deadlock_once ON attempts")


def test_unconfirmed_heartbeats_never_extend_the_fence(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        eventually(lambda: running_attempt(checked, task), "the task to run")
        armed = eventually(probe.ownership_deadline, "the fence")
        refused = events(caplog).count("heartbeat_unconfirmed")
        # From now on every renewal is rejected by the server: no heartbeat is confirmed.
        checked.execute("""
            CREATE FUNCTION refuse_renewal() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'renewal refused for the test'; END $$;
            CREATE TRIGGER refuse_renewal BEFORE UPDATE ON attempts FOR EACH ROW
                WHEN (NEW.lease_expires_at > OLD.lease_expires_at)
                EXECUTE FUNCTION refuse_renewal();
        """)
        # A renewal that committed before the trigger moves the fence only once its answer
        # arrives. Heartbeats run one at a time, so once one is refused, that has happened.
        eventually(
            lambda: events(caplog).count("heartbeat_unconfirmed") > refused, "a refused heartbeat"
        )
        frozen = probe.ownership_deadline()
        assert frozen is not None
        assert frozen >= armed
        expiry = eventually(
            lambda: probe.expiries,
            "the fence to expire",
            timeout=SETTINGS.lease.total_seconds() + WAIT,
        )
        ((_, lease_end, _),) = [running_attempt(checked, task) or (None, None, None)]
        # It expired at the last confirmed deadline, never moved by the refused heartbeats.
        assert expiry[0].guard is Guard.OWNERSHIP
        assert expiry[0].deadline == frozen
        assert lease_end is not None
        assert rows(checked, "SELECT clock_timestamp() < %s", lease_end) == [(True,)]
        checked.execute("DROP TRIGGER refuse_renewal ON attempts")
        gate.release.set()


# --- stalls and ambiguous completions (through a proxy) -------------------------------------


# The supervisor calls a busy worker makes; which one meets the stall depends on the schedule.
BUSY_CALLS = {"renew_lease", "revoke_next_expired"}


def test_a_stalled_supervisor_call_is_ended_by_the_operation_guard(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    submit(checked, "gated", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"gated": gate.handler}) as probe,
    ):
        try:
            eventually(lambda: len(gate.runs) == 1, "the handler to start")
            proxy.stall()
            (expiry,) = eventually(lambda: probe.expiries, "the operation guard")
            assert expiry.guard is Guard.OPERATION
            assert expiry.context["operation"] in BUSY_CALLS
            assert expiry.context["worker_id"] == probe.worker.worker_id
        finally:
            proxy.resume()  # never leave the worker stuck, whatever the assertions found
            gate.release.set()


# --- reconciling a lost completion answer (DEC-047) ------------------------------------------

# Only the completion evidence read joins the attempt to its task like this.
EVIDENCE_READ = b"JOIN tasks t ON t.id = a.task_id"


@dataclass
class Returning:
    """A gated handler that returns ``value`` and records each attempt it ran for."""

    value: JsonValue
    gate: Gate = field(default_factory=Gate)

    def handler(self, ctx: TaskContext, payload: JsonValue) -> JsonValue:
        self.gate.handler(ctx, payload)
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


def events(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [str(getattr(r, "event", "")) for r in caplog.records if r.name == "orqestra.worker"]


def attempt_rows(db: Conn, task: Task) -> list[tuple[Any, ...]]:
    return rows(
        db,
        "SELECT attempt_number, state, failure_kind, revoked_reason FROM attempts "
        "WHERE task_id = %s ORDER BY attempt_number",
        task.id,
    )


@pytest.mark.parametrize(
    ("value", "task_state", "attempt_state", "failure_kind"),
    [
        ({"total": 3}, "succeeded", "succeeded", None),
        (None, "succeeded", "succeeded", None),  # JSON null is a result
        (1e308, "succeeded", "succeeded", None),  # jsonb stores 309 digits
        (PermanentError("bad invoice"), "failed", "failed", "permanent"),
        (TransientError("later"), "failed", "failed", "transient"),  # max_attempts=1
    ],
    ids=["object", "json-null", "1e308", "permanent", "transient"],
)
def test_a_committed_completion_whose_answer_was_lost_is_reconciled(
    schema_url: str,
    checked: Conn,
    caplog: pytest.LogCaptureFixture,
    value: Any,
    task_state: str,
    attempt_state: str,
    failure_kind: str | None,
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    returning = Returning(value)
    first, second = submit(checked, "returning", {"i": 1}, {"i": 2}, max_attempts=1)
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the first handler")
        proxy.drop_completion(committed=True)
        returning.gate.release.set()
        # Reconciled, the worker carries on and runs the next task: no exit.
        eventually(
            lambda: sorted(task_states(checked, [first, second])) == [(task_state, 1)] * 2,
            "both tasks",
        )
    assert probe.terminations == []
    assert proxy.drop_count == 1
    assert len(returning.gate.runs) == 2  # once per task, never again for the first
    assert attempt_rows(checked, first) == [(1, attempt_state, failure_kind, None)]
    assert "completion_reconciled" in events(caplog)


def test_an_uncommitted_completion_whose_answer_was_lost_is_written_again(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    returning = Returning({"ok": True})
    (task,) = submit(checked, "returning", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=False)
        returning.gate.release.set()
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the task")
    assert probe.terminations == []
    assert len(returning.gate.runs) == 1
    assert rows(checked, "SELECT result FROM tasks WHERE id = %s", task.id) == [({"ok": True},)]
    recorded = events(caplog)
    assert recorded.index("completion_ambiguous") < recorded.index("attempt_completed")
    assert "completion_reconciled" not in recorded  # it had not committed: written again


def test_repeated_lost_answers_are_reconciled_without_rerunning(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    returning = Returning({"ok": True})
    (task,) = submit(checked, "returning", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=False)  # the first write rolls back
        proxy.drop_completion(committed=True)  # the second commits, its answer lost too
        returning.gate.release.set()
        eventually(lambda: "completion_reconciled" in events(caplog), "reconciliation")
    assert proxy.drop_count == 2
    assert probe.terminations == []
    assert len(returning.gate.runs) == 1
    assert task_states(checked, [task]) == [("succeeded", 1)]
    assert attempt_rows(checked, task) == [(1, "succeeded", None, None)]


def test_recovery_that_revoked_first_wins_and_the_outcome_is_discarded(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    returning = Returning({"ok": True})
    (task,) = submit(checked, "returning", {}, max_attempts=1)
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=False, then_refuse=True)  # no reconnection yet
        returning.gate.release.set()
        assert proxy.dropped.wait(WAIT)
        # No heartbeats while completing: the lease runs out and recovery revokes it.
        eventually(
            lambda: revoke_next_expired(checked, retry_policy=SETTINGS.retry_policy),
            "the lease to expire and be revoked",
        )
        proxy.accept()
        eventually(lambda: "outcome_discarded" in events(caplog), "the outcome to be discarded")
    assert probe.terminations == []
    assert len(returning.gate.runs) == 1  # never rerun
    assert attempt_rows(checked, task) == [(1, "revoked", None, "lease_expired")]
    assert task_states(checked, [task]) == [("failed", 1)]  # its only attempt was revoked


@pytest.mark.parametrize(
    "claimed_again", [False, True], ids=["revoked", "revoked-and-claimed-again"]
)
def test_recovery_that_wins_between_the_evidence_and_the_rewrite_is_respected(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture, claimed_again: bool
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    returning = Returning({"ok": True})
    # With no attempt left after the revocation, this worker cannot claim the task
    # again; with one left, another worker claims it first.
    (task,) = submit(checked, "returning", {}, max_attempts=2 if claimed_again else 1)
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=False, then_refuse=True)
        returning.gate.release.set()
        assert proxy.dropped.wait(WAIT)
        # Let the worker reconnect and read "still running", then hold its rewrite.
        proxy.hold_on(b"BEGIN")
        proxy.accept()
        assert proxy.held.wait(WAIT)
        eventually(
            # A 1 µs retry delay here: another worker claims the next generation at once.
            lambda: revoke_next_expired(checked, retry_policy=RETRY),
            "the lease to expire and be revoked",
        )
        if claimed_again:
            start_attempt(
                checked,
                task.id,
                "another-worker",
                policy=LeasePolicy(timedelta(minutes=5), timedelta(minutes=5)),
            )
        proxy.resume()  # the rewrite is now refused; the evidence decides
        eventually(lambda: "outcome_discarded" in events(caplog), "the outcome to be discarded")
    assert probe.terminations == []
    assert len(returning.gate.runs) == 1  # the first attempt's handler, once
    first = attempt_rows(checked, task)[0]
    assert first == (1, "revoked", None, "lease_expired")
    expected = [("running", 2)] if claimed_again else [("failed", 1)]
    assert task_states(checked, [task]) == expected


def test_a_success_reconciled_after_a_cancellation_request_still_stands(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    returning = Returning({"ok": True})
    (task,) = submit(checked, "returning", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=False, then_refuse=True)
        returning.gate.release.set()
        assert proxy.dropped.wait(WAIT)
        # A request commits while the worker cannot reach the database.
        request_cancellation(checked, task.id, grace=timedelta(minutes=5))
        proxy.accept()
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the task")
    # The evidence showed it still running; the rewrite of the success won (DEC-020).
    assert probe.terminations == []
    assert len(returning.gate.runs) == 1
    assert rows(
        checked, "SELECT cancel_requested_at IS NOT NULL FROM tasks WHERE id = %s", task.id
    ) == [(True,)]


def test_a_lost_connection_while_reading_the_evidence_is_retried(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    returning = Returning({"ok": True})
    (task,) = submit(checked, "returning", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=True)
        proxy.cut_on(EVIDENCE_READ)  # the first evidence read loses its connection
        returning.gate.release.set()
        eventually(lambda: "completion_reconciled" in events(caplog), "reconciliation")
    assert proxy.cut.is_set()
    assert "evidence_unread" in events(caplog)
    assert probe.terminations == []
    assert len(returning.gate.runs) == 1
    assert task_states(checked, [task]) == [("succeeded", 1)]


def test_a_conflicting_recorded_result_is_a_defect(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    returning = Returning(True)
    (task,) = submit(checked, "returning", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=True, then_refuse=True)
        returning.gate.release.set()
        assert proxy.dropped.wait(WAIT)
        # The stored true becomes 1 behind the worker's back: equal in Python, not in jsonb.
        checked.execute("UPDATE tasks SET result = '1'::jsonb WHERE id = %s", (task.id,))
        proxy.accept()
        eventually(lambda: probe.terminations, "the worker to end")
    assert probe.terminations == [(ExitCode.DEFECT, "completion_conflicts")]
    assert len(returning.gate.runs) == 1


def test_an_unresolved_reconciliation_ends_at_the_attempts_deadline(
    schema_url: str, checked: Conn
) -> None:
    short = WorkerSettings(
        _env_file=None, **{**SETTINGS.model_dump(), "execution_timeout": SETTINGS.lease}
    )
    returning = Returning({"ok": True})
    first, second = submit(checked, "returning", {"i": 1}, {"i": 2})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"returning": returning.handler}, short) as probe,
    ):
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        proxy.drop_completion(committed=False, then_refuse=True)  # never reachable again
        returning.gate.release.set()
        eventually(lambda: probe.terminations, "the worker to end", timeout=WAIT + 10)
    assert probe.terminations == [(ExitCode.AMBIGUOUS, "reconciliation_unresolved")]
    assert len(returning.gate.runs) == 1  # never rerun
    assert sorted(task_states(checked, [first, second])) == [("queued", 0), ("running", 1)]


# --- cooperative cancellation (DEC-048) --------------------------------------------------


@dataclass
class Cooperative:
    """Waits for its cancellation signal, then does ``then``; records what it saw.

    With ``hold`` set, it waits for ``proceed`` after seeing the signal, so a test
    can act while the request is known and the handler has not ended yet.
    """

    then: str = "cancel"  # cancel | succeed | transient | permanent
    hold: bool = False
    runs: list[uuid.UUID] = field(default_factory=list)
    observed: threading.Event = field(default_factory=threading.Event)
    proceed: threading.Event = field(default_factory=threading.Event)

    def handler(self, ctx: TaskContext, payload: JsonValue) -> JsonValue:
        self.runs.append(ctx.attempt_id)
        if not ctx.cancellation.wait(60):
            return {"never": "told"}
        self.observed.set()
        if self.hold:
            assert self.proceed.wait(60)
        match self.then:
            case "cancel":
                raise HandlerCancelled
            case "transient":
                raise TransientError("stopping")
            case "permanent":
                raise PermanentError("stopping")
            case _:
                return {"finished": "anyway"}


GRACE = timedelta(seconds=30)  # test value: far longer than a heartbeat interval


def lease_of(db: Conn, task: Task) -> Any:
    return rows(db, "SELECT lease_expires_at FROM attempts WHERE task_id = %s", task.id)[0][0]


@pytest.mark.parametrize(
    ("then", "attempt_state", "failure_kind", "task_state"),
    [
        ("cancel", "cancelled", None, "cancelled"),
        ("succeed", "succeeded", None, "succeeded"),  # a success may still win (DEC-020)
        ("transient", "failed", "transient", "cancelled"),  # a request cancels, never requeues
        ("permanent", "failed", "permanent", "failed"),  # the failure policy is unchanged
    ],
    ids=["cancelled", "success-stands", "transient-cancels", "permanent-fails"],
)
def test_a_handler_told_of_a_committed_request_ends_by_the_existing_policy(
    schema_url: str,
    checked: Conn,
    caplog: pytest.LogCaptureFixture,
    then: str,
    attempt_state: str,
    failure_kind: str | None,
    task_state: str,
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    cooperative = Cooperative(then)
    (task,) = submit(checked, "cooperative", {})
    with running_worker(schema_url, {"cooperative": cooperative.handler}) as probe:
        eventually(lambda: len(cooperative.runs) == 1, "the handler")
        request_cancellation(checked, task.id, grace=GRACE)
        assert cooperative.observed.wait(WAIT)  # told at the next heartbeat
        eventually(lambda: task_states(checked, [task]) == [(task_state, 1)], "the outcome")
    assert attempt_rows(checked, task) == [(1, attempt_state, failure_kind, None)]  # not revoked
    assert probe.terminations == []  # the worker carries on
    assert probe.expiries == []
    assert len(cooperative.runs) == 1
    assert "cancellation_requested" in events(caplog)


def test_a_request_after_the_completion_committed_changes_nothing(
    schema_url: str, checked: Conn
) -> None:
    returning = Returning({"ok": True})
    returning.gate.release.set()
    (task,) = submit(checked, "returning", {})
    with running_worker(schema_url, {"returning": returning.handler}):
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the success")
        result = request_cancellation(checked, task.id, grace=GRACE)
    assert result.outcome.value == "already_finished"
    assert task_states(checked, [task]) == [("succeeded", 1)]
    assert attempt_rows(checked, task) == [(1, "succeeded", None, None)]


def test_a_success_after_a_committed_request_still_stands(schema_url: str, checked: Conn) -> None:
    # The request commits first; the handler (which ignores the signal) then succeeds.
    returning = Returning({"ok": True})
    (task,) = submit(checked, "returning", {})
    with running_worker(schema_url, {"returning": returning.handler}) as probe:
        eventually(lambda: len(returning.gate.runs) == 1, "the handler")
        assert request_cancellation(checked, task.id, grace=GRACE).outcome.value == "requested"
        returning.gate.release.set()
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the success")
    assert rows(
        checked, "SELECT cancel_requested_at IS NOT NULL FROM tasks WHERE id = %s", task.id
    ) == [(True,)]
    assert probe.terminations == []


def test_a_grace_that_ends_before_the_next_heartbeat_fences_without_notice(
    schema_url: str, checked: Conn
) -> None:
    cooperative = Cooperative()
    (task,) = submit(checked, "cooperative", {})
    with running_worker(schema_url, {"cooperative": cooperative.handler}) as probe:
        eventually(lambda: len(cooperative.runs) == 1, "the handler")
        # A 1 µs grace has ended before any heartbeat can see the request.
        request_cancellation(checked, task.id, grace=timedelta(microseconds=1))
        eventually(lambda: probe.terminations, "the worker to fence itself")
    assert probe.terminations[0] == (ExitCode.FENCED, "ownership_lost")
    assert not cooperative.observed.is_set()  # no notice: it was never guaranteed
    # The worker records no outcome. Recovery then cancels the attempt (DEC-040), and it
    # may come first: the grace has ended, so the worker's own sweep can revoke it before
    # the fence ends the process. Either order leaves the same rows.
    if attempt_rows(checked, task) == [(1, "running", None, None)]:
        assert revoke_next_expired(checked, retry_policy=SETTINGS.retry_policy) is not None
    assert attempt_rows(checked, task) == [(1, "revoked", None, "cancellation_grace_expired")]
    assert task_states(checked, [task]) == [("cancelled", 1)]


def test_a_repeated_request_neither_extends_the_grace_nor_runs_the_handler_again(
    schema_url: str, checked: Conn
) -> None:
    cooperative = Cooperative(hold=True)
    (task,) = submit(checked, "cooperative", {})
    with running_worker(schema_url, {"cooperative": cooperative.handler}) as probe:
        eventually(lambda: len(cooperative.runs) == 1, "the handler")
        request_cancellation(checked, task.id, grace=GRACE)
        assert cooperative.observed.wait(WAIT)
        first_lease = lease_of(checked, task)
        again = request_cancellation(checked, task.id, grace=timedelta(hours=1))
        assert again.outcome.value == "already_requested"
        assert lease_of(checked, task) == first_lease  # not extended
        cooperative.proceed.set()
        eventually(lambda: task_states(checked, [task]) == [("cancelled", 1)], "the task")
    assert len(cooperative.runs) == 1
    assert probe.terminations == []


@pytest.mark.parametrize(
    ("then", "state"),
    [("cancel", "cancelled"), ("succeed", "succeeded")],  # a success may still win (DEC-020)
    ids=["cancelled", "success-stands"],
)
def test_a_grace_longer_than_the_lease_lets_a_cooperative_handler_wind_down(
    schema_url: str, checked: Conn, then: str, state: str
) -> None:
    """The grace (30 s) outlasts the 10 s lease: the fence moves to its end (DEC-068)."""
    cooperative = Cooperative(then, hold=True)
    (task,) = submit(checked, "cooperative", {})
    lease = SETTINGS.lease.total_seconds()
    with running_worker(schema_url, {"cooperative": cooperative.handler}) as probe:
        eventually(lambda: len(cooperative.runs) == 1, "the handler")
        sent = time.monotonic()
        request_cancellation(checked, task.id, grace=GRACE)
        assert cooperative.observed.wait(WAIT)  # told at the next heartbeat
        # A fence restricted to the lease would end by sent + lease - margin.
        deadline = probe.ownership_deadline()
        assert deadline is not None
        assert deadline > sent + lease
        eventually(lambda: time.monotonic() > sent + lease + 0.5, "the old lease to pass")
        assert probe.expiries == []
        cooperative.proceed.set()
        eventually(lambda: task_states(checked, [task]) == [(state, 1)], "the outcome")
    assert attempt_rows(checked, task) == [(1, state, None, None)]  # not revoked
    assert probe.terminations == []
    assert probe.expiries == []


def test_a_cancelled_outcome_whose_answer_was_lost_is_reconciled(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    cooperative = Cooperative()
    (task,) = submit(checked, "cooperative", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"cooperative": cooperative.handler}) as probe,
    ):
        eventually(lambda: len(cooperative.runs) == 1, "the handler")
        proxy.drop_completion(committed=True)  # the cancelled completion commits, unheard
        request_cancellation(checked, task.id, grace=GRACE)
        eventually(lambda: "completion_reconciled" in events(caplog), "reconciliation")
    assert proxy.drop_count == 1
    assert task_states(checked, [task]) == [("cancelled", 1)]
    assert attempt_rows(checked, task) == [(1, "cancelled", None, None)]
    assert len(cooperative.runs) == 1
    assert probe.terminations == []


# --- graceful shutdown (DEC-049) ---------------------------------------------------------


def stopped(probe: Probe) -> bool:
    return not probe.thread.is_alive()


def draining(probe: Probe) -> bool:
    return probe.worker._watchdog.deadline(Guard.DRAIN) is not None


def untouched(db: Conn, task: Task) -> bool:
    """Shutdown fabricated nothing: no cancellation request and no recorded failure."""
    return rows(
        db,
        "SELECT t.cancel_requested_at IS NULL AND bool_and(a.failure_kind IS NULL) "
        "FROM tasks t JOIN attempts a ON a.task_id = t.id WHERE t.id = %s "
        "GROUP BY t.cancel_requested_at",
        task.id,
    ) == [(True,)]


def test_a_draining_worker_renews_records_and_claims_nothing_more(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    first, second = submit(checked, "gated", {"i": 1}, {"i": 2})
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(seconds=30)})
    with running_worker(schema_url, {"gated": gate.handler}, settings) as probe:
        eventually(lambda: len(gate.runs) == 1, "the first handler")
        probe.worker.request_stop()
        eventually(lambda: draining(probe), "the drain")
        # Same job, same created_at: which task is claimed first depends on its random id.
        (claimed,) = [t for t in (first, second) if running_attempt(checked, t)]
        lease = lease_of(checked, claimed)
        eventually(lambda: lease_of(checked, claimed) > lease, "a renewal while draining")
        gate.release.set()
        eventually(lambda: stopped(probe), "the worker to stop")
    assert probe.worker.finished
    assert sorted(task_states(checked, [first, second])) == [("queued", 0), ("succeeded", 1)]
    assert len(gate.runs) == 1
    assert probe.expiries == []
    assert probe.terminations == []


@pytest.mark.parametrize(("max_attempts", "after"), [(3, ("queued", 1)), (1, ("failed", 1))])
def test_a_drain_that_runs_out_leaves_the_attempt_to_recovery(
    schema_url: str, checked: Conn, max_attempts: int, after: tuple[str, int]
) -> None:
    gate = Gate()
    (task,) = submit(checked, "gated", {}, max_attempts=max_attempts)
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(seconds=1)})
    with running_worker(schema_url, {"gated": gate.handler}, settings) as probe:
        eventually(lambda: len(gate.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: stopped(probe), "the drain to run out")
        assert probe.terminations[0] == (ExitCode.SHUTDOWN, "drain_deadline_passed")
        assert all(expiry.guard is Guard.DRAIN for expiry in probe.expiries)
        assert task_states(checked, [task]) == [("running", 1)]
        assert untouched(checked, task)
        gate.release.set()  # too late: nothing supervises it any more
    # Recovery revokes it once its lease ends; it used one attempt (DEC-038).
    revocation = eventually(
        lambda: revoke_next_expired(checked, retry_policy=SETTINGS.retry_policy), "the lease to end"
    )
    assert revocation.attempt.revoked_reason is not None
    assert revocation.attempt.revoked_reason.value == "lease_expired"
    assert task_states(checked, [task]) == [after]
    assert untouched(checked, task)
    assert len(gate.runs) == 1


def test_a_lost_completion_answer_while_draining_is_reconciled(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"gated": gate.handler}) as probe,
    ):
        eventually(lambda: len(gate.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: draining(probe), "the drain")
        proxy.drop_completion(committed=True)
        gate.release.set()
        eventually(lambda: stopped(probe), "the worker to stop")
    assert probe.worker.finished
    assert proxy.drop_count == 1
    assert task_states(checked, [task]) == [("succeeded", 1)]
    assert len(gate.runs) == 1
    assert probe.terminations == []


def test_an_outage_while_draining_ends_at_the_drain_deadline(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(seconds=2)})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"gated": gate.handler}, settings) as probe,
    ):
        eventually(lambda: len(gate.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: draining(probe), "the drain")
        proxy.drop_completion(committed=False, then_refuse=True)  # unreachable from now on
        gate.release.set()
        eventually(lambda: stopped(probe), "the drain to run out")
    # Long before the attempt's 5-minute deadline would have ended reconciliation.
    assert probe.terminations[0] == (ExitCode.SHUTDOWN, "drain_deadline_passed")
    assert task_states(checked, [task]) == [("running", 1)]  # nothing committed
    assert untouched(checked, task)


def test_a_supervisor_blocked_while_draining_is_ended_by_the_drain_guard(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    submit(checked, "gated", {})
    # The drain ends 0.5 s after the latch; any call started after it, 2.5 s after its start.
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(milliseconds=500)})
    with (
        PgProxy(schema_url) as proxy,
        running_worker(proxy.url(schema_url), {"gated": gate.handler}, settings) as probe,
    ):
        eventually(lambda: len(gate.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: draining(probe), "the drain")
        proxy.stall()  # the next supervisor call never gets an answer
        gate.release.set()
        eventually(lambda: probe.expiries, "the watchdog")
        assert probe.expiries[0].guard is Guard.DRAIN
        proxy.resume()
        eventually(lambda: stopped(probe), "the worker to end")


def test_a_cooperative_cancellation_while_draining_ends_cancelled(
    schema_url: str, checked: Conn
) -> None:
    cooperative = Cooperative()
    (task,) = submit(checked, "cooperative", {})
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(seconds=30)})
    with running_worker(schema_url, {"cooperative": cooperative.handler}, settings) as probe:
        eventually(lambda: len(cooperative.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: draining(probe), "the drain")
        assert not cooperative.observed.is_set()  # shutdown alone never tells it
        request_cancellation(checked, task.id, grace=GRACE)
        eventually(lambda: stopped(probe), "the worker to stop")
    assert cooperative.observed.is_set()
    assert task_states(checked, [task]) == [("cancelled", 1)]
    assert attempt_rows(checked, task) == [(1, "cancelled", None, None)]
    assert probe.terminations == []


def test_a_cancellation_grace_shorter_than_the_drain_fences_first(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()  # ignores the request
    (task,) = submit(checked, "gated", {})
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(seconds=30)})
    with running_worker(schema_url, {"gated": gate.handler}, settings) as probe:
        eventually(lambda: len(gate.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: draining(probe), "the drain")
        # Two heartbeats: one sees the request well before the grace ends, so the fence
        # moves to the grace's end, far ahead of the 30 s drain.
        request_cancellation(checked, task.id, grace=2 * SETTINGS.heartbeat_interval)
        eventually(lambda: probe.expiries, "the fence")
        assert probe.expiries[0].guard is Guard.OWNERSHIP  # the grace, not the drain
        revocation = eventually(
            lambda: revoke_next_expired(checked, retry_policy=SETTINGS.retry_policy),
            "the grace to run out",
        )
        assert revocation.attempt.revoked_reason is not None
        assert revocation.attempt.revoked_reason.value == "cancellation_grace_expired"
        gate.release.set()  # its outcome is discarded: recovery already decided
        eventually(lambda: stopped(probe), "the worker to stop")
    assert task_states(checked, [task]) == [("cancelled", 1)]


def test_a_stop_during_an_in_flight_claim_leaves_the_attempt_to_recovery(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    with PgProxy(schema_url) as proxy:
        proxy.hold_on(b"INSERT INTO attempts")  # the claim, before it commits
        with running_worker(proxy.url(schema_url), {"gated": gate.handler}) as probe:
            assert proxy.held.wait(WAIT)
            probe.worker.request_stop()
            proxy.resume()  # the claim commits
            eventually(lambda: stopped(probe), "the worker to stop")
    assert probe.worker.finished
    assert gate.runs == []  # the claimed task's handler never started
    assert probe.terminations == []
    unstarted = running_attempt(checked, task)  # still running, never started
    assert unstarted is not None
    attempt_id = unstarted[0]
    warnings = [
        r for r in caplog.records if getattr(r, "event", "") == "stopped_with_unstarted_claim"
    ]
    assert [getattr(r, "attempt_id", None) for r in warnings] == [str(attempt_id)]
    revocation = eventually(
        lambda: revoke_next_expired(checked, retry_policy=SETTINGS.retry_policy), "the lease to end"
    )
    assert revocation.attempt.revoked_reason is not None
    assert revocation.attempt.revoked_reason.value == "lease_expired"
    assert task_states(checked, [task]) == [("queued", 1)]


def test_a_zero_shutdown_timeout_abandons_a_running_task_at_once(
    schema_url: str, checked: Conn
) -> None:
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(0)})
    with running_worker(schema_url, {"gated": gate.handler}, settings) as probe:
        eventually(lambda: len(gate.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: stopped(probe), "the worker to end")
        assert probe.terminations[0] == (ExitCode.SHUTDOWN, "drain_deadline_passed")
        gate.release.set()
    assert task_states(checked, [task]) == [("running", 1)]
    assert untouched(checked, task)


def test_shutdown_never_tells_the_handler_or_records_anything(
    schema_url: str, checked: Conn
) -> None:
    cooperative = Cooperative()
    (task,) = submit(checked, "cooperative", {})
    settings = SETTINGS.model_copy(update={"shutdown_timeout": timedelta(seconds=1)})
    with running_worker(schema_url, {"cooperative": cooperative.handler}, settings) as probe:
        eventually(lambda: len(cooperative.runs) == 1, "the handler")
        probe.worker.request_stop()
        eventually(lambda: stopped(probe), "the drain to run out")
    assert not cooperative.observed.is_set()
    assert probe.terminations[0] == (ExitCode.SHUTDOWN, "drain_deadline_passed")
    assert task_states(checked, [task]) == [("running", 1)]
    assert untouched(checked, task)


# --- lock waits and abandoned transactions (DEC-050) --------------------------------------


def row_locked(db: Conn, table: str, row_id: uuid.UUID) -> bool:
    """Whether another session holds ``row_id``'s row lock (a ``NOWAIT`` probe, rolled back)."""
    query = f"SELECT 1 FROM {table} WHERE id = %s FOR UPDATE NOWAIT"  # fixed table names only
    try:
        with db.transaction():
            db.execute(query, (row_id,))
    except psycopg.errors.LockNotAvailable:
        return True
    return False


def backend_alive(db: Conn, pid: int) -> bool:
    return rows(db, "SELECT count(*) FROM pg_stat_activity WHERE pid = %s", pid) == [(1,)]


def failures(caplog: pytest.LogCaptureFixture, event: str) -> list[str]:
    return [r.getMessage() for r in caplog.records if getattr(r, "event", "") == event]


def test_an_abandoned_supervisor_transaction_is_ended_and_its_lock_released(
    schema_url: str, checked: Conn
) -> None:
    (task,) = submit(checked, "orphaned", {})
    policy = LeasePolicy(lease=timedelta(minutes=1), execution_timeout=timedelta(minutes=5))
    attempt = start_attempt(checked, task.id, "frozen-worker", policy=policy)
    bound = SETTINGS.db_operation_timeout.total_seconds()  # 2.5 s
    conn = connect_supervisor(schema_url, SETTINGS)  # exactly a worker's session options
    try:
        ms = server_milliseconds(SETTINGS.db_operation_timeout)
        shown = f"{ms // 1000}s" if ms % 1000 == 0 else f"{ms}ms"  # how PostgreSQL prints it
        assert conn.execute("SHOW idle_in_transaction_session_timeout").fetchone() == (shown,)
        assert conn.execute("SHOW lock_timeout").fetchone() == ("300ms",)
        pid = conn.info.backend_pid
        conn.execute("BEGIN")
        conn.execute("SELECT id FROM attempts WHERE id = %s FOR UPDATE", (attempt.id,))
        time.sleep(bound / 2)  # idle, but well inside the bound: the session survives
        conn.execute("SELECT 1")
        # Now abandoned, as a frozen worker would leave it: the server's idle timer starts
        # when this answer is sent, so the clock is read here, not after the check below.
        idle_from = time.monotonic()
        assert row_locked(checked, "attempts", attempt.id)
        eventually(lambda: not backend_alive(checked, pid), "the session to be ended", 10)
        ended_after = time.monotonic() - idle_from
        assert bound * 0.9 <= ended_after < bound + 3.0
        assert not row_locked(checked, "attempts", attempt.id)  # released by the rollback
        with pytest.raises(psycopg.Error) as info:
            conn.execute("SELECT 1")  # what a resumed worker meets
        assert info.value.sqlstate == "25P03"  # idle_in_transaction_session_timeout
        # Closed, so the worker treats it as a lost answer, never as a rejection.
        assert conn.closed
    finally:
        conn.close()
    assert attempts_of(checked, task)[0][1] == "running"  # nothing was committed


def test_a_recovery_blocked_by_a_held_lock_retries_instead_of_dying(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    (task,) = submit(checked, "echo", {"n": 1})
    policy = LeasePolicy(lease=timedelta(milliseconds=300), execution_timeout=timedelta(minutes=1))
    dead = start_attempt(checked, task.id, "frozen-worker", policy=policy)
    eventually(
        lambda: (
            rows(checked, "SELECT lease_expires_at < now() FROM attempts WHERE id = %s", dead.id)
            == [(True,)]
        ),
        "the lease to end",
    )
    holder = psycopg.connect(checked.info.dsn)  # an open transaction holding the attempt row
    try:
        holder.execute("SELECT id FROM attempts WHERE id = %s FOR UPDATE", (dead.id,))
        with running_worker(schema_url, {"echo": echo}) as probe:
            eventually(lambda: len(failures(caplog, "sweep_failed")) >= 2, "two failed sweeps")
            assert all("LockNotAvailable" in m for m in failures(caplog, "sweep_failed"))
            assert probe.expiries == []  # the operation guard never fired
            assert probe.terminations == []
            assert probe.thread.is_alive()
            assert attempts_of(checked, task)[0][1] == "running"  # not revoked, not touched
            holder.rollback()  # the lock is released
            eventually(
                lambda: task_states(checked, [task]) == [("succeeded", 2)], "recovery and a rerun"
            )
    finally:
        holder.close()
    assert [(a[0], a[1], a[5]) for a in attempts_of(checked, task)] == [
        (1, "revoked", "lease_expired"),
        (2, "succeeded", None),
    ]
    assert probe.expiries == []
    assert probe.terminations == []


def test_a_heartbeat_that_waits_on_a_held_lock_is_unconfirmed_and_retried(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        eventually(lambda: len(gate.runs) == 1, "the handler")
        found = running_attempt(checked, task)
        assert found is not None
        holder = psycopg.connect(checked.info.dsn)
        try:
            holder.execute("SELECT id FROM attempts WHERE id = %s FOR UPDATE", (found[0],))
            eventually(lambda: failures(caplog, "heartbeat_unconfirmed"), "a lock-timed heartbeat")
            assert all("LockNotAvailable" in m for m in failures(caplog, "heartbeat_unconfirmed"))
            lease = lease_of(checked, task)
            holder.rollback()
        finally:
            holder.close()
        eventually(lambda: lease_of(checked, task) > lease, "a renewal after the release")
        gate.release.set()
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the task")
    assert probe.expiries == []
    assert probe.terminations == []
    assert len(gate.runs) == 1


def test_a_completion_that_waits_on_a_held_lock_is_retried_and_recorded_once(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    gate = Gate()
    (task,) = submit(checked, "gated", {})
    with running_worker(schema_url, {"gated": gate.handler}) as probe:
        eventually(lambda: len(gate.runs) == 1, "the handler")
        holder = psycopg.connect(checked.info.dsn)
        try:
            holder.execute("SELECT id FROM tasks WHERE id = %s FOR UPDATE", (task.id,))
            gate.release.set()  # the completion now waits on the task's lock
            eventually(lambda: failures(caplog, "completion_retry"), "a lock-timed completion")
            assert all("LockNotAvailable" in m for m in failures(caplog, "completion_retry"))
            assert task_states(checked, [task]) == [("running", 1)]  # nothing partial
            holder.rollback()
        finally:
            holder.close()
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the task")
    assert [(a[0], a[1]) for a in attempts_of(checked, task)] == [(1, "succeeded")]
    assert probe.expiries == []
    assert probe.terminations == []
    assert len(gate.runs) == 1


# --- staged tasks: combine inputs and the result bound (DEC-083) ---------------------------

TOO_LARGE = "orqestra.worker.handlers.ResultTooLarge"
MISSING = "orqestra.worker.handlers.StageHandlerMissing"
# A combine task's input load is the only statement that reads this column with a join.
INPUT_READ = b"s.max_combine_input_bytes"


def submit_staged(
    db: Conn,
    kind: str,
    *,
    items: int = 8,
    batch_size: int = 2,
    fan_in: int = 2,
    max_attempts: int = 3,
    max_result_bytes: int = 1000,
) -> dict[int, list[Task]]:
    """Submit a staged job of ``items`` numbers; its tasks by stage, in task_key order."""
    plan = plan_staged_job(
        [{"n": i} for i in range(items)],
        batch_size=batch_size,
        fan_in=fan_in,
        max_attempts=max_attempts,
        params={},
    )
    job = submit_job(
        db,
        JobSubmission(
            kind,
            plan,
            idempotency_key=f"staged-{uuid.uuid4().hex}",
            max_result_bytes=max_result_bytes,
            max_combine_input_bytes=fan_in * max_result_bytes,
        ),
    ).job
    stages: dict[int, list[Task]] = {}
    for task in sorted(list_tasks(db, job.id), key=lambda t: t.task_key):
        assert task.stage is not None
        stages.setdefault(task.stage, []).append(task)
    return stages


def everything(stages: dict[int, list[Task]]) -> list[Task]:
    return [task for stage in sorted(stages) for task in stages[stage]]


def result_of(db: Conn, task: Task) -> JsonValue:
    (row,) = rows(db, "SELECT result FROM tasks WHERE id = %s AND state = 'succeeded'", task.id)
    result: JsonValue = row[0]
    return result


def summing_part(ctx: TaskContext, payload: JsonValue) -> JsonValue:
    assert isinstance(payload, dict)
    assert ctx.stage == 0
    assert ctx.inputs is None
    items = payload["items"]
    assert isinstance(items, list)
    total = 0
    for item in items:
        assert isinstance(item, dict)
        value = item["n"]
        assert isinstance(value, int)
        total += value
    return {"keys": [], "sum": total}


def summing_combine(ctx: TaskContext, payload: JsonValue) -> JsonValue:
    assert ctx.stage is not None
    assert ctx.stage > 0
    assert ctx.inputs is not None
    total = 0
    for _, result in ctx.inputs:
        assert isinstance(result, dict)
        value = result["sum"]
        assert isinstance(value, int)
        total += value
    return {"keys": [key for key, _ in ctx.inputs], "sum": total}


SUMMING = StagedHandlers(summing_part, summing_combine)


def test_a_staged_job_runs_to_the_top_with_each_combine_s_inputs_in_order(
    schema_url: str, checked: Conn
) -> None:
    stages = submit_staged(checked, "summing")  # 4 parts, then 2 combine tasks, then 1
    assert [len(stages[stage]) for stage in sorted(stages)] == [4, 2, 1]
    tasks = everything(stages)
    with running_worker(schema_url, {"summing": SUMMING}) as probe:
        eventually(
            lambda: all(state == "succeeded" for state, _ in task_states(checked, tasks)),
            "the whole job",
        )
    assert probe.terminations == []
    for task in stages[1] + stages[2]:
        assert isinstance(task.payload, dict)
        result = result_of(checked, task)
        assert isinstance(result, dict)
        assert result["keys"] == task.payload["inputs"]  # the payload's order, not the table's
    (top,) = stages[2]
    assert result_of(checked, top) == {"keys": [t.task_key for t in stages[1]], "sum": 28}


def test_an_oversized_part_fails_for_good_and_cancels_the_stages_above(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    def oversized(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        return {"pad": "x" * 2000}

    stages = submit_staged(checked, "oversized", max_result_bytes=1000)
    tasks = everything(stages)
    with running_worker(
        schema_url, {"oversized": StagedHandlers(oversized, summing_combine)}
    ) as probe:
        eventually(
            lambda: (
                all(state != "running" for state, _ in task_states(checked, tasks))
                and all(state == "failed" for state, _ in task_states(checked, stages[0]))
            ),
            "every part to fail",
        )
    assert probe.terminations == []
    for task in stages[0]:
        ((_, state, kind, error_type, _, _),) = attempts_of(checked, task)
        assert (state, kind, error_type) == ("failed", "permanent", TOO_LARGE)
    above = stages[1] + stages[2]
    assert [state for state, _ in task_states(checked, above)] == ["cancelled"] * len(above)
    assert "result_too_large" in events(caplog)


@pytest.mark.parametrize("staged", [True, False])
def test_a_task_the_registered_handler_does_not_fit_is_refused_and_the_worker_goes_on(
    schema_url: str, checked: Conn, staged: bool
) -> None:
    if staged:  # a plain handler for a staged job
        handlers: dict[str, Registered] = {"mismatched": echo, "echo": echo}
        refused = everything(submit_staged(checked, "mismatched", items=2, batch_size=1))[:2]
    else:  # staged handlers for a plain job
        handlers = {"mismatched": SUMMING, "echo": echo}
        refused = submit(checked, "mismatched", {}, {})
    (later,) = submit(checked, "echo", {"after": True})
    with running_worker(schema_url, handlers) as probe:
        eventually(lambda: task_states(checked, [later]) == [("succeeded", 1)], "the next job")
        eventually(
            lambda: [state for state, _ in task_states(checked, refused)] == ["failed"] * 2,
            "the refusals",
        )
    assert probe.terminations == []
    for task in refused:
        ((_, state, kind, error_type, _, _),) = attempts_of(checked, task)
        assert (state, kind, error_type) == ("failed", "permanent", MISSING)


@pytest.mark.parametrize("broken", ["missing", "over_the_bound"])
def test_a_broken_combine_input_ends_the_worker_and_recovery_counts_the_attempt(
    schema_url: str, checked: Conn, broken: str
) -> None:
    # B-C3: a broken input can only come from a defect, so it is made here behind the
    # barrier's back: the parts are completed directly, then one input is broken.
    stages = submit_staged(checked, "summing", items=2, batch_size=1, max_attempts=1)
    for task in stages[0]:
        attempt = start_attempt(checked, task.id, "direct", policy=POLICY)
        complete(checked, attempt, AttemptSucceeded({"keys": [], "sum": 1}))
    (combine,) = stages[1]
    if broken == "missing":
        checked.execute(
            "UPDATE tasks SET payload = jsonb_set(payload, '{inputs,1}', '\"nope\"') WHERE id = %s",
            (combine.id,),
        )
    else:  # 2 x 1000 bytes is the bound; this input alone is over it
        checked.execute(
            "UPDATE tasks SET result = jsonb_build_object('sum', 1, 'pad', repeat('x', 2100)) "
            "WHERE id = %s",
            (stages[0][0].id,),
        )
    with running_worker(schema_url, {"summing": SUMMING}) as probe:
        eventually(lambda: probe.terminations, "the worker to end")
    assert probe.terminations == [(ExitCode.DEFECT, "combine_inputs_invalid")]
    assert running_attempt(checked, combine) is not None  # left to recovery, never started
    revoked = eventually(
        lambda: revoke_next_expired(checked, retry_policy=RETRY), "recovery", timeout=WAIT
    )
    assert revoked is not None
    # The attempt counts against max_attempts: with one allowed, the task fails.
    assert task_states(checked, [combine]) == [("failed", 1)]
    ((_, state, _, _, _, reason),) = attempts_of(checked, combine)
    assert state == "revoked"
    assert reason is not None


def test_r8_a_stalled_input_load_is_ended_by_the_operation_guard(
    schema_url: str, checked: Conn
) -> None:
    stages = submit_staged(checked, "summing", items=2, batch_size=1)
    with PgProxy(schema_url) as proxy:
        proxy.hold_on(INPUT_READ)
        with running_worker(proxy.url(schema_url), {"summing": SUMMING}) as probe:
            try:
                assert proxy.held.wait(WAIT)
                (expiry,) = eventually(lambda: probe.expiries, "the operation guard")
                assert expiry.guard is Guard.OPERATION
                assert expiry.context["operation"] == "read_inputs"
            finally:
                proxy.resume()
    assert [state for state, _ in task_states(checked, stages[0])] == ["succeeded"] * 2


def test_r8_a_failed_input_load_holds_the_attempt_and_the_job_still_finishes(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    stages = submit_staged(checked, "summing", items=2, batch_size=1)
    tasks = everything(stages)
    (combine,) = stages[1]
    with PgProxy(schema_url) as proxy:
        proxy.cut_on(INPUT_READ)  # the first load loses its connection
        with running_worker(proxy.url(schema_url), {"summing": SUMMING}) as probe:
            eventually(
                lambda: all(state == "succeeded" for state, _ in task_states(checked, tasks)),
                "the job, once recovery requeued the held attempt",
                timeout=2 * WAIT,  # the held attempt waits out its lease first
            )
    assert proxy.cut.is_set()
    assert probe.terminations == []
    first, second = attempts_of(checked, combine)
    assert first[1] == "revoked"  # held unstarted until its lease ended
    assert second[1] == "succeeded"
    assert result_of(checked, combine) == {"keys": [t.task_key for t in stages[0]], "sum": 1}


@dataclass
class StagedReads:
    """Counts the worker's input loads and result measures, each still run for real."""

    loads: list[uuid.UUID] = field(default_factory=list)  # job ids
    measures: list[JsonValue] = field(default_factory=list)  # results measured

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        load, measure = stored.read_combine_inputs, stored.measure_result

        def counted_load(conn: Any, job_id: uuid.UUID, keys: Any) -> Any:
            self.loads.append(job_id)
            return load(conn, job_id, keys)

        def counted_measure(conn: Any, job_id: uuid.UUID, result: JsonValue) -> Any:
            self.measures.append(result)
            return measure(conn, job_id, result)

        monkeypatch.setattr(runtime, "read_combine_inputs", counted_load)
        monkeypatch.setattr(runtime, "measure_result", counted_measure)


def test_a_combine_attempt_cancelled_while_it_runs_ends_like_any_cancelled_attempt(
    schema_url: str,
    checked: Conn,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    stages = submit_staged(checked, "summing", items=4, batch_size=1)  # 4 parts, 2, then 1
    target, sibling = stages[1]
    (top,) = stages[2]
    cooperative = Cooperative("cancel")

    def combine(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        if ctx.task_id == target.id:
            return cooperative.handler(ctx, payload)
        return summing_combine(ctx, payload)

    reads = StagedReads()
    reads.install(monkeypatch)
    with running_worker(schema_url, {"summing": StagedHandlers(summing_part, combine)}) as probe:
        eventually(lambda: len(cooperative.runs) == 1, "the combine handler")
        request_cancellation(checked, target.id, grace=GRACE)
        assert cooperative.observed.wait(WAIT)  # told at the next heartbeat
        eventually(
            lambda: (
                task_states(checked, [target, sibling, top])
                == [("cancelled", 1), ("succeeded", 1), ("cancelled", 0)]
            ),
            "the cancellation and its cascade",
        )
    assert probe.terminations == []
    assert probe.expiries == []
    assert attempt_rows(checked, target) == [(1, "cancelled", None, None)]  # not revoked
    assert len(cooperative.runs) == 1
    # One load per combine attempt started, none after the request; the top never ran.
    assert reads.loads == [target.job_id, target.job_id]
    # Only successes are measured: the four parts and the sibling, never the cancellation.
    assert len(reads.measures) == 5
    assert "cancellation_requested" in events(caplog)


@pytest.mark.parametrize(("pad", "outcome"), [(0, "succeeded"), (2000, "failed")])
def test_a_combine_attempt_records_its_calls_and_closure_as_a_plain_attempt_does(
    schema_url: str, checked: Conn, pad: int, outcome: str
) -> None:
    # Imported here: that module imports this one.
    from tests.integration import test_worker_usage_pg as usage

    kind = "summing_metered"
    sink = UsageSink([kind], {usage.ROUTE: usage.PROVIDER}, prompt_version=usage.PROMPT)
    metered = usage.Metered(schema_url, sink=sink)

    def combine(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        made = metered.handler(ctx, {"calls": 2})
        assert isinstance(made, dict)
        return {"calls": made["calls"], "pad": "x" * pad}

    stages = submit_staged(checked, kind, items=2, batch_size=1, max_result_bytes=1000)
    (combine_task,) = stages[1]
    with running_worker(
        schema_url,
        {kind: StagedHandlers(summing_part, combine)},
        settings=usage.SETTINGS,
        usage=sink,
    ) as probe:
        eventually(
            lambda: task_states(checked, [combine_task]) == [(outcome, 1)], "the combine task"
        )
    assert probe.terminations == []
    assert metered.made() == 2
    if outcome == "failed":
        ((_, state, kind_, error_type, _, _),) = attempts_of(checked, combine_task)
        assert (state, kind_, error_type) == ("failed", "permanent", TOO_LARGE)
    recorded = usage.usage_of(checked, combine_task)
    assert [call.call.intent.call_seq for call in recorded.calls] == [0, 1]
    assert all(call.result is not None for call in recorded.calls)
    assert usage.closure(recorded) == (
        CaptureState.COMPLETE,
        2,
        ClosedBy.WORKER,
        CaptureTier.T3,
    )
    assert capture_of(recorded) is AttemptCapture.CLOSED
    for part in stages[0]:  # the parts made no call and closed empty, as a plain attempt does
        assert usage.closure(usage.usage_of(checked, part)) == (
            CaptureState.COMPLETE,
            0,
            ClosedBy.WORKER,
            CaptureTier.T3,
        )


def sized(octets: int) -> dict[str, JsonValue]:
    """A result whose stored jsonb text is exactly ``octets`` bytes.

    Its keys come out of order and it holds a two-byte character, so neither Python's
    key order, its compact spacing nor a count of characters gives that size: jsonb
    stores it as ``{"a": [1, 2], "zz": "é<x...>"}``, 25 bytes before the padding.
    """
    return {"zz": "é" + "x" * (octets - 25), "a": [1, 2]}


def test_a_result_measured_by_postgresql_passes_at_the_bound_and_fails_one_byte_over(
    schema_url: str, checked: Conn
) -> None:
    stages = submit_staged(checked, "bounded", items=2, batch_size=1, max_result_bytes=1000)
    at_bound, over = stages[0]
    assert stored.measure_result(checked, at_bound.job_id, sized(1000)) == (1000, 1000)
    assert stored.measure_result(checked, at_bound.job_id, sized(1001)) == (1001, 1000)
    # What Python would measure: compact spacing, or characters rather than bytes.
    compact = json.dumps(sized(1000), separators=(",", ":"), ensure_ascii=False)
    assert len(compact.encode()) == 996
    assert len(json.dumps(sized(1000), ensure_ascii=False)) == 999

    def part(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        return sized(1000 if ctx.task_id == at_bound.id else 1001)

    with running_worker(schema_url, {"bounded": StagedHandlers(part, summing_combine)}) as probe:
        eventually(
            lambda: (
                [state for state, _ in task_states(checked, [at_bound, over])]
                == ["succeeded", "failed"]
            ),
            "both parts",
        )
    assert probe.terminations == []
    assert rows(
        checked, f"SELECT {stored.result_size('result')} FROM tasks WHERE id = %s", at_bound.id
    ) == [(1000,)]
    ((_, state, kind, error_type, _, _),) = attempts_of(checked, over)
    assert (state, kind, error_type) == ("failed", "permanent", TOO_LARGE)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
