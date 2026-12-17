import contextlib
import json
import logging
import re
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta, tzinfo
from types import SimpleNamespace
from typing import Any, NoReturn
from zoneinfo import ZoneInfo

import psycopg
import pytest
from psycopg import errors, pq
from psycopg.conninfo import conninfo_to_dict

from orqestra.calls.route_policy import RoutePolicy, RoutingPolicy
from orqestra.domain.errors import TransientError
from orqestra.domain.jobs import (
    Attempt,
    AttemptCancelled,
    AttemptFailed,
    AttemptSucceeded,
    JsonValue,
)
from orqestra.domain.leases import RevocationReason
from orqestra.domain.policy import FailureKind
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.domain.states import AttemptState
from orqestra.persistence.lifecycle import (
    AttemptFinishedError,
    AttemptRevokedError,
    CancellationRequestedError,
    CompletionEvidence,
    LeaseExpiredError,
    LeaseRenewal,
    NotFoundError,
    StaleAttemptError,
)
from orqestra.persistence.migrate import MigrationError, load_migrations, verify_current
from orqestra.persistence.stages import (
    CombineInputRow,
    CombineInputsInvalid,
    combine_input_keys,
    combine_inputs,
)
from orqestra.worker import runtime
from orqestra.worker.fence import ExitCode, Expiry, Guard, Watchdog
from orqestra.worker.handlers import (
    ControlPlaneSignal,
    HandlerCancelled,
    HandlerRegistry,
    StagedHandlers,
    TaskContext,
)
from orqestra.worker.runtime import (
    CompletionError,
    ConnectionUnavailable,
    Step,
    Timing,
    Worker,
    classify_completion_error,
    new_worker_id,
    next_step,
    supervisor_connect_timeout,
    supervisor_conninfo,
)
from orqestra.worker.settings import WorkerSettings
from orqestra.worker.shared_cache import ENTRY_OVERHEAD_BYTES
from orqestra.worker.usage import UsageSink

pytestmark = pytest.mark.unit

# Test values only (DEC-034): margin 3 s, database bound 2 s, heartbeat every 5 s, lease 30 s.
SETTINGS = WorkerSettings(
    _env_file=None,
    lease=timedelta(seconds=30),
    execution_timeout=timedelta(minutes=10),
    heartbeat_interval=timedelta(seconds=5),
    db_operation_timeout=timedelta(seconds=2),
    lock_timeout=timedelta(seconds=1),
    fence_margin=timedelta(seconds=3),
    poll_interval=timedelta(seconds=1),
    recovery_interval=timedelta(seconds=10),
    recovery_batch_limit=3,
    shutdown_timeout=timedelta(seconds=30),
    retry_base_delay=timedelta(seconds=1),
    retry_max_delay=timedelta(seconds=60),
)
T0 = datetime(2026, 10, 26, 12, 0, tzinfo=UTC)


# --- scheduling ------------------------------------------------------------------------


def timing(**changes: Any) -> Timing:
    base: dict[str, Any] = {
        "now": 100.0,
        "running": False,
        "completing": False,
        "stopping": False,
        "drain_due": None,
        "heartbeat_due": None,
        "completion_due": 0.0,
        "sweep_due": 200.0,
        "claim_due": 200.0,
        "sweep_reserve": 2.0,
    }
    return Timing(**{**base, **changes})


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        # idle
        ({}, (Step.WAIT, 100.0)),
        ({"claim_due": 100.0}, (Step.CLAIM, 0.0)),
        ({"claim_due": 150.0}, (Step.WAIT, 50.0)),
        ({"sweep_due": 100.0, "claim_due": 100.0}, (Step.SWEEP, 0.0)),  # a sweep comes first
        ({"stopping": True, "claim_due": 0.0, "sweep_due": 0.0}, (Step.STOP, 0.0)),
        # running: never a claim, never a stop
        (
            {"running": True, "heartbeat_due": 105.0, "claim_due": 0.0, "stopping": True},
            (Step.WAIT, 5.0),
        ),
        ({"running": True, "heartbeat_due": 100.0, "sweep_due": 0.0}, (Step.HEARTBEAT, 0.0)),
        ({"running": True, "heartbeat_due": 102.0, "sweep_due": 100.0}, (Step.SWEEP, 0.0)),
        # a sweep that might not end before the heartbeat waits for it
        ({"running": True, "heartbeat_due": 101.9, "sweep_due": 100.0}, (Step.WAIT, 1.9)),
        ({"running": True, "heartbeat_due": 130.0, "sweep_due": 110.0}, (Step.WAIT, 10.0)),
        # no more renewals (after a cancellation request): sweeps are never held back
        ({"running": True, "heartbeat_due": None, "sweep_due": 100.0}, (Step.SWEEP, 0.0)),
        ({"running": True, "heartbeat_due": None, "sweep_due": 140.0}, (Step.WAIT, 40.0)),
        # completing: the outcome first, retries spaced
        ({"completing": True, "completion_due": 100.0, "sweep_due": 0.0}, (Step.COMPLETE, 0.0)),
        ({"completing": True, "completion_due": 101.5}, (Step.WAIT, 1.5)),
        # draining (DEC-049): heartbeats and the completion go on, sweeps do not
        (
            {"running": True, "stopping": True, "drain_due": 130.0, "heartbeat_due": 100.0},
            (Step.HEARTBEAT, 0.0),
        ),
        (
            {
                "running": True,
                "stopping": True,
                "drain_due": 130.0,
                "heartbeat_due": 105.0,
                "sweep_due": 100.0,
            },
            (Step.WAIT, 5.0),
        ),
        (  # no more renewals: wait for the handler, or the drain deadline at the latest
            {
                "running": True,
                "stopping": True,
                "drain_due": 130.0,
                "heartbeat_due": None,
                "sweep_due": 100.0,
            },
            (Step.WAIT, 30.0),
        ),
        (
            {"completing": True, "stopping": True, "drain_due": 130.0, "completion_due": 100.0},
            (Step.COMPLETE, 0.0),
        ),
        (
            {"completing": True, "stopping": True, "drain_due": 101.0, "completion_due": 105.0},
            (Step.WAIT, 1.0),
        ),
        # the drain deadline passed: abandon, before anything else
        (
            {"running": True, "stopping": True, "drain_due": 100.0, "heartbeat_due": 100.0},
            (Step.ABANDON, 0.0),
        ),
        (
            {"completing": True, "stopping": True, "drain_due": 99.0, "completion_due": 90.0},
            (Step.ABANDON, 0.0),
        ),
    ],
)
def test_next_step(changes: dict[str, Any], expected: tuple[Step, float]) -> None:
    step, seconds = next_step(timing(**changes))
    assert (step, seconds) == pytest.approx(expected)


@pytest.mark.parametrize("stopping", [False, True])
@pytest.mark.parametrize("state", ["idle", "running", "completing"])
@pytest.mark.parametrize("heartbeat_due", [None, 99.0, 100.0, 101.0, 150.0])
@pytest.mark.parametrize("sweep_due", [50.0, 100.0, 101.0, 300.0])
def test_every_wait_is_finite_and_positive(
    stopping: bool, state: str, heartbeat_due: float | None, sweep_due: float
) -> None:
    busy = state != "idle"
    step, seconds = next_step(
        timing(
            running=state == "running",
            completing=state == "completing",
            stopping=stopping,
            # A stopping worker holds a task only with a drain deadline (DEC-049).
            drain_due=160.0 if stopping and busy else None,
            heartbeat_due=heartbeat_due if busy else None,
            completion_due=120.0,
            sweep_due=sweep_due,
        )
    )
    if step is Step.WAIT:
        assert 0.0 < seconds < float("inf")
    if stopping:
        assert step not in {Step.SWEEP, Step.CLAIM}


def test_sweeps_never_delay_a_heartbeat_and_always_progress() -> None:
    # A busy worker, an endless backlog of expired attempts, and every database
    # call taking its full bound: each heartbeat still runs exactly when due,
    # and at least one revocation happens between consecutive heartbeats.
    interval, reserve = 5.0, 2.0
    now, heartbeat_due, sweep_due = 0.0, 5.0, 0.0
    lateness: list[float] = []
    sweeps_between: list[int] = []
    sweeps = 0
    while now < 1_000.0:
        step, seconds = next_step(
            timing(
                now=now,
                running=True,
                heartbeat_due=heartbeat_due,
                sweep_due=sweep_due,
                sweep_reserve=reserve,
            )
        )
        if step is Step.HEARTBEAT:
            lateness.append(now - heartbeat_due)
            sweeps_between.append(sweeps)
            sweeps = 0
            heartbeat_due = now + interval
            now += reserve
        elif step is Step.SWEEP:
            sweeps += 1
            now += reserve
            sweep_due = now  # the backlog never empties
        else:
            assert step is Step.WAIT
            assert 0.0 < seconds < float("inf")
            now += seconds
    assert len(lateness) > 100
    assert max(lateness) == 0.0
    assert min(sweeps_between[1:]) >= 1


def test_records_still_progress_when_each_heartbeat_takes_its_whole_bound() -> None:
    # DEC-070. A 4 s interval is shorter than 2 x the 3 s bound, so after a heartbeat that
    # takes its full 3 s only 1 s is left before the next one: no step fits there. The
    # 10 s lease and 1 s margin leave room for a step and a heartbeat after it before the
    # fence. Every heartbeat takes its full bound, and the handler posts its next usage
    # record as soon as the last one is written.
    interval, reserve, lease, margin = 4.0, 3.0, 10.0, 1.0
    now, heartbeat_due, usage_due = 0.0, interval, 0.0
    fence = lease - margin  # armed from the claim at 0.0
    ended: float | None = None
    usages_between: list[int] = []
    usages = 0
    while now < 1_000.0:
        step, seconds = next_step(
            timing(
                now=now,
                running=True,
                heartbeat_due=heartbeat_due,
                sweep_due=10_000.0,
                sweep_reserve=reserve,
                usage_due=usage_due,
                fence_due=fence,
                heartbeat_ended=ended,
            )
        )
        if step is Step.HEARTBEAT:
            sent = now
            now += reserve
            assert now <= fence  # confirmed before the fence, however late it was sent
            ended = now
            usages_between.append(usages)
            usages = 0
            heartbeat_due = sent + interval
            fence = sent + lease - margin  # the lease it renewed, from no later than its send
        elif step is Step.USAGE:
            usages += 1
            now += reserve
            usage_due = now  # the next record
        else:
            assert step is Step.WAIT
            assert 0.0 < seconds < float("inf")
            now += seconds
    assert len(usages_between) > 50
    assert min(usages_between[1:]) >= 1  # before DEC-070: none after the first heartbeat


def test_only_a_step_due_before_the_last_heartbeat_ended_uses_the_fence_window() -> None:
    # One second to the next heartbeat, less than the 2 s a step may take; the last
    # heartbeat ended at 99.0.
    held = {
        "now": 100.0,
        "running": True,
        "heartbeat_due": 101.0,
        "sweep_reserve": 2.0,
        "heartbeat_ended": 99.0,
    }
    # Due before it ended, and it and a heartbeat fit before the fence: start now.
    assert next_step(timing(**held, usage_due=98.0, fence_due=104.0)) == (Step.USAGE, 0.0)
    assert next_step(timing(**held, sweep_due=99.0, fence_due=104.0)) == (Step.SWEEP, 0.0)
    # Otherwise wait for the heartbeat, as before DEC-070.
    assert next_step(timing(**held, usage_due=99.5, fence_due=104.0)) == (Step.WAIT, 1.0)
    assert next_step(timing(**held, usage_due=98.0, fence_due=103.9)) == (Step.WAIT, 1.0)
    assert next_step(timing(**held, usage_due=98.0, fence_due=None)) == (Step.WAIT, 1.0)
    no_heartbeat_yet = {**held, "heartbeat_ended": None}
    assert next_step(timing(**no_heartbeat_yet, usage_due=98.0, fence_due=104.0)) == (
        Step.WAIT,
        1.0,
    )


# --- the wake pipe's wait ----------------------------------------------------------------


class RecordingPoll:
    """Stands in for ``select.poll``: records each timeout and reports nothing ready."""

    def __init__(self) -> None:
        self.timeouts: list[int] = []

    def poll(self, timeout: int) -> list[tuple[int, int]]:
        self.timeouts.append(timeout)
        return []


@pytest.mark.parametrize(
    ("seconds", "timeout"),
    [
        (0.0001, 1),  # rounded up to whole milliseconds
        (1.5, 1500),
        (2_147_483.0, 2_147_483_000),  # just under the limit: unchanged
        (2_147_484.0, 2**31 - 1),  # just over: clamped
        (30 * 24 * 3600.0, 2**31 - 1),
        (timedelta.max.total_seconds(), 2**31 - 1),
        (-0.0001, 0),  # a negative timeout would make poll wait forever
        (-1.0, 0),
    ],
)
def test_a_wait_always_passes_poll_a_timeout_it_accepts(
    monkeypatch: pytest.MonkeyPatch, seconds: float, timeout: int
) -> None:
    wake = runtime._Wake()
    recorder = RecordingPoll()
    monkeypatch.setattr(wake, "_poll", recorder)
    wake.wait(seconds)
    assert recorder.timeouts == [timeout]


def test_a_wait_longer_than_poll_accepts_still_ends_when_woken() -> None:
    wake = runtime._Wake()
    raised: list[BaseException] = []

    def wait() -> None:
        try:
            wake.wait(30 * 24 * 3600.0)  # 2,592,000,000 ms: more than poll accepts
        except BaseException as exc:  # reported to the test
            raised.append(exc)

    thread = threading.Thread(target=wait, daemon=True)
    thread.start()
    wake.notify()
    thread.join(10)
    assert not thread.is_alive(), "the wait did not end when woken"
    assert raised == []  # before the clamp: OverflowError from the real poll


# --- errors and connection settings ---------------------------------------------------------


@pytest.mark.parametrize(
    ("exc", "closed", "expected"),
    [
        (ConnectionUnavailable("refused"), True, CompletionError.RETRY),
        (psycopg.OperationalError("server closed the connection"), True, CompletionError.AMBIGUOUS),
        (psycopg.InterfaceError("the connection is closed"), False, CompletionError.AMBIGUOUS),
        (
            errors.DeadlockDetected(),
            True,
            CompletionError.AMBIGUOUS,
        ),  # an answer, but no connection
        (errors.DeadlockDetected(), False, CompletionError.RETRY),
        (errors.SerializationFailure(), False, CompletionError.RETRY),
        (errors.LockNotAvailable(), False, CompletionError.RETRY),
        (errors.QueryCanceled(), False, CompletionError.RETRY),
        (errors.CheckViolation(), False, CompletionError.REJECTED),
        (errors.InvalidTextRepresentation(), False, CompletionError.REJECTED),
        (errors.DataError(), False, CompletionError.AMBIGUOUS),  # no SQLSTATE: no answer
    ],
)
def test_completion_errors_are_classified_without_blaming_the_handler(
    exc: psycopg.Error | ConnectionUnavailable, closed: bool, expected: CompletionError
) -> None:
    assert classify_completion_error(exc, connection_closed=closed) is expected


def settings_with(db_timeout: timedelta) -> WorkerSettings:
    return WorkerSettings(
        _env_file=None,
        **{**SETTINGS.model_dump(), "db_operation_timeout": db_timeout},
    )


def test_the_supervisor_connection_keeps_options_and_adds_its_bounds() -> None:
    url = "postgresql://localhost/orqestra_test?options=-c%20search_path%3Dmy_schema"
    params = conninfo_to_dict(supervisor_conninfo(url, SETTINGS))
    assert params["options"] == (
        "-c search_path=my_schema -c statement_timeout=2000 -c lock_timeout=1000 "
        "-c idle_in_transaction_session_timeout=2000"
    )
    assert params["connect_timeout"] == "3"  # a 2 s bound: a second above it
    assert params["application_name"] == "orqestra-worker"
    assert params["dbname"] == "orqestra_test"


@pytest.mark.parametrize(
    ("db_timeout", "lock_timeout", "statement", "lock", "connect"),
    [
        # rounded up to whole milliseconds
        (timedelta(microseconds=1_500), timedelta(milliseconds=1), "2", "1", "2"),
        (timedelta(milliseconds=500), timedelta(microseconds=1_001), "500", "2", "2"),  # libpq: 2 s
        (timedelta(milliseconds=900), timedelta(milliseconds=500), "900", "500", "2"),
        (timedelta(seconds=1), timedelta(milliseconds=500), "1000", "500", "2"),
        (timedelta(seconds=2), timedelta(seconds=1), "2000", "1000", "3"),
        (timedelta(seconds=2.5), timedelta(seconds=1), "2500", "1000", "4"),
        (timedelta(milliseconds=2_999), timedelta(seconds=1), "2999", "1000", "4"),
        (timedelta(seconds=3), timedelta(seconds=1), "3000", "1000", "4"),
        # exact: floating point would make 2007 ms 2008
        (timedelta(milliseconds=2_007), timedelta(milliseconds=2_006), "2007", "2006", "4"),
    ],
)
def test_bounds_are_rounded_up(
    db_timeout: timedelta, lock_timeout: timedelta, statement: str, lock: str, connect: str
) -> None:
    settings = WorkerSettings(
        _env_file=None,
        **{
            **SETTINGS.model_dump(),
            "db_operation_timeout": db_timeout,
            "lock_timeout": lock_timeout,
            "heartbeat_interval": timedelta(seconds=5),
        },
    )
    params = conninfo_to_dict(supervisor_conninfo("postgresql:///orqestra_test", settings))
    assert params["options"] == (
        f"-c statement_timeout={statement} -c lock_timeout={lock} "
        f"-c idle_in_transaction_session_timeout={statement}"
    )
    assert params["connect_timeout"] == connect
    assert int(connect) == supervisor_connect_timeout(settings)  # the one source
    bound = db_timeout.total_seconds()
    if bound >= 1:
        assert int(connect) >= bound + 1  # never a tie with the idle abort (T5)


def test_worker_ids_are_unique_per_start() -> None:
    first, second = new_worker_id(), new_worker_id()
    assert first != second
    assert re.fullmatch(r".+:\d+:[0-9a-f]{8}", first)


# --- the worker against injected lifecycle operations -------------------------------------------


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class Terminated(Exception):  # noqa: N818
    def __init__(self, code: ExitCode, event: str) -> None:
        super().__init__(event)
        self.code, self.event = code, event


def terminate(code: ExitCode, event: str, message: str, context: Any) -> NoReturn:
    raise Terminated(code, event)


BACKEND_START = datetime(2026, 1, 1, tzinfo=UTC)


class FakeRows:
    def __init__(self, row: tuple[Any, ...] | None) -> None:
        self.row = row

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.row


class FakeConn:
    """A connection the injected lifecycle operations ignore. Through
    ``owned_transaction`` it answers the worker's own queries: its backend's identity,
    and a termination that finds that backend gone."""

    def __init__(self, pid: int = 4242) -> None:
        self.closed = False
        self.pid = pid
        self.queries: list[str] = []
        self.info = SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE)

    def close(self) -> None:
        self.closed = True

    def fileno(self) -> int:
        return -1  # not a socket: an abort's shutdown fails quietly, as the backstop allows

    def transaction(self) -> contextlib.AbstractContextManager[None]:
        return contextlib.nullcontext()

    def cursor(self, **kwargs: Any) -> contextlib.AbstractContextManager["FakeConn"]:
        return contextlib.nullcontext(self)

    def execute(self, query: str, params: Any = None) -> FakeRows:
        self.queries.append(query)
        if query == runtime._BACKEND:
            return FakeRows((self.pid, BACKEND_START))
        return FakeRows(None)  # SET statements, and _TERMINATE: not listed, so gone


def attempt(
    lease_seconds: float = 30.0,
    worker: str = "worker-1",
    *,
    start: datetime = T0,
    zone: tzinfo = UTC,
) -> Attempt:
    """A running attempt claimed at ``start``, its instants decoded in ``zone``.

    Each instant is computed in UTC and only then converted: adding a timedelta to
    a datetime in a zone with daylight saving would itself be wall-time arithmetic.
    """
    return Attempt(
        uuid.UUID(int=1),
        uuid.UUID(int=2),
        1,
        worker,
        AttemptState.RUNNING,
        None,
        None,
        None,
        start.astimezone(zone),
        None,
        (start + timedelta(seconds=lease_seconds)).astimezone(zone),
        (start + timedelta(minutes=10)).astimezone(zone),
        None,
    )


class Harness:
    """A worker whose handler waits on ``gate``, with a fake clock, connection and watchdog."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.clock = FakeClock()
        self.expiries: list[Expiry] = []
        self.watchdog = Watchdog(clock=self.clock, terminate=self.expiries.append)
        self.gate = threading.Event()
        self.conn = FakeConn()
        self.connects = 0
        self.monkeypatch = monkeypatch
        self.contexts: list[TaskContext] = []  # what each started handler was given

        def handler(ctx: TaskContext, payload: JsonValue) -> JsonValue:
            self.contexts.append(ctx)
            assert self.gate.wait(10)
            return {"ok": True}

        def connect() -> Any:
            self.connects += 1
            return self.conn

        self.worker = Worker(
            registry=HandlerRegistry({"k": handler}),
            settings=SETTINGS,
            connect=connect,
            worker_id="worker-1",
            clock=self.clock,
            watchdog=self.watchdog,
            terminate=terminate,
        )

    def start(self) -> runtime._Running:
        # The claim was sent at local 100.0; its lease ends 30 s after the claim instant.
        self.worker._start(attempt(), 100.0, {"worker_id": "worker-1"}, {}, "k")
        running = self.worker._schedule.running
        assert running is not None
        return running

    def renew(self, result: Callable[..., Attempt], *, step: float = 0.0) -> None:
        """Answer each heartbeat with ``result``. The database's ``now`` is read before it
        runs: the claim's instant plus the local time since the claim (a clock in step
        with the local one), plus ``step`` seconds (a database clock that jumped)."""

        def renewal(*args: Any, **kwargs: Any) -> LeaseRenewal:
            now = T0 + timedelta(seconds=self.clock.now - 100.0 + step)
            return LeaseRenewal(result(*args, **kwargs), now)

        self.monkeypatch.setattr(runtime, "renew_lease_at", renewal)

    def finish_handler(self, running: runtime._Running) -> None:
        self.gate.set()
        assert running.done.wait(10)
        running.thread.join(10)

    def deadline(self) -> float | None:
        return self.watchdog.deadline(Guard.OWNERSHIP)


def running_of(worker: Worker) -> runtime._Running:
    running = worker._schedule.running
    assert running is not None
    return running


def raising(exc: BaseException) -> Callable[..., Any]:
    def call(*args: Any, **kwargs: Any) -> Any:
        raise exc

    return call


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> Iterator[Harness]:
    h = Harness(monkeypatch)
    yield h
    h.gate.set()


def test_the_fence_is_armed_from_the_claim_and_moves_only_on_a_confirmed_renewal(
    harness: Harness,
) -> None:
    running = harness.start()
    assert harness.deadline() == 100.0 + 30.0 - 3.0  # lease from the claim, less the margin
    assert running.heartbeat_due == 105.0

    for failure in (
        psycopg.OperationalError("lost"),
        errors.DeadlockDetected(),
        errors.QueryCanceled(),
    ):
        harness.clock.now += 1.0
        harness.renew(raising(failure))
        harness.worker._heartbeat(running)
        assert harness.deadline() == 127.0  # an unconfirmed heartbeat never extends it
        assert running.heartbeat_due == harness.clock.now + 2.0  # retried after the bound

    harness.clock.now = 110.0
    harness.renew(lambda *a, **k: attempt(lease_seconds=40.0))  # confirmed: lease to T0 + 40 s
    harness.worker._heartbeat(running)
    assert harness.deadline() == 100.0 + 40.0 - 3.0
    assert running.heartbeat_due == 115.0
    assert harness.expiries == []


def test_a_heartbeat_confirmed_after_the_old_deadline_keeps_the_worker(harness: Harness) -> None:
    running = harness.start()
    harness.clock.now = 128.0  # past the old fence (127.0); the watchdog has not checked yet
    harness.renew(lambda *a, **k: attempt(lease_seconds=40.0))  # a valid, confirmed renewal
    harness.worker._heartbeat(running)
    assert harness.deadline() == 100.0 + 40.0 - 3.0
    assert harness.watchdog.check() is None  # not expired by the superseded deadline
    assert harness.expiries == []


def test_a_failed_connect_is_an_unconfirmed_heartbeat(harness: Harness) -> None:
    running = harness.start()

    def refuse() -> Any:
        raise psycopg.OperationalError("connection refused")

    harness.worker._connect = refuse
    harness.worker._conn = None
    harness.worker._heartbeat(running)
    assert harness.deadline() == 127.0
    assert running.heartbeat_due == 102.0


def test_a_renewed_fence_no_longer_carries_the_claims_latency(harness: Harness) -> None:
    # Settings the check accepts, at its edge (DEC-044 note): heartbeat 5 s + database
    # 2 s + margin 3 s = 10 s, under a 10.5 s lease.
    tight = WorkerSettings(
        _env_file=None, **{**SETTINGS.model_dump(), "lease": timedelta(seconds=10.5)}
    )
    harness.worker._settings = tight
    # The claim was sent at local 100.0 and reached the database 1 s later: its
    # instant T0 is really local 101.0, but the claim's fence is mapped from 100.0.
    harness.worker._start(
        attempt(lease_seconds=10.5), 100.0, {"worker_id": "worker-1"}, {}, "k", None
    )
    running = running_of(harness.worker)
    assert harness.deadline() == 100.0 + 10.5 - 3.0
    assert running.heartbeat_due == 105.0  # same clock read as the fence: the latency cancels

    # Sent at 105.0 and answered at once: the database's now is T0 + 4 s (local 105.0),
    # lease to T0 + 14.5 s. Mapped from this renewal (DEC-075), not the claim, the fence
    # is the real lease end less the margin: the claim's 1 s is gone.
    harness.clock.now = 105.0
    harness.renew(lambda *a, **k: attempt(lease_seconds=14.5), step=-1.0)
    harness.worker._heartbeat(running)
    assert running.heartbeat_due == 110.0
    assert harness.deadline() == 105.0 + 10.5 - 3.0  # 112.5, from the renewal's own mapping

    # The next heartbeat, sent on time at 110.0 and taking its full 2 s, is confirmed at
    # 112.0: inside the real lease and now before the fence too.
    harness.clock.now = 111.5
    assert harness.watchdog.check() is None
    assert harness.expiries == []


def test_the_handler_thread_disarms_and_a_later_renewal_cannot_rearm(harness: Harness) -> None:
    running = harness.start()
    harness.finish_handler(running)
    assert harness.deadline() is None  # disarmed by the handler thread itself
    harness.renew(lambda *a, **k: attempt(lease_seconds=60.0))
    harness.worker._heartbeat(running)
    assert harness.deadline() is None  # the obsolete token changes nothing
    harness.clock.now = 10_000.0
    assert harness.watchdog.check() is None
    assert harness.expiries == []


@pytest.mark.parametrize(
    "exc",
    [
        LeaseExpiredError(uuid.UUID(int=1), RevocationReason.LEASE_EXPIRED, T0, T0),
        AttemptRevokedError(uuid.UUID(int=1), RevocationReason.LEASE_EXPIRED),
        StaleAttemptError(uuid.UUID(int=1), 1, 2),
        AttemptFinishedError(uuid.UUID(int=1), AttemptState.SUCCEEDED),
        NotFoundError("attempt", uuid.UUID(int=1)),
    ],
    ids=["lease-expired", "revoked", "stale", "finished", "not-found"],
)
def test_lost_ownership_ends_the_process_while_the_handler_runs(
    harness: Harness, exc: Exception
) -> None:
    running = harness.start()
    harness.renew(raising(exc))
    with pytest.raises(Terminated) as info:
        harness.worker._heartbeat(running)
    assert (info.value.code, info.value.event) == (ExitCode.FENCED, "ownership_lost")


def test_lost_ownership_after_the_handler_ended_leaves_it_to_the_completion(
    harness: Harness,
) -> None:
    running = harness.start()
    harness.finish_handler(running)
    harness.renew(raising(AttemptRevokedError(uuid.UUID(int=1), RevocationReason.LEASE_EXPIRED)))
    harness.worker._heartbeat(running)  # no termination
    assert running.heartbeat_due is None


# The claim was sent at local 100.0 with a 30 s lease, so the fence starts at 127.0. A
# grace end at T0 + L maps to 100.0 + L - 3.0, earlier or later than that (DEC-068);
# the attempt's deadline (T0 + 10 min) caps the grace, so 600 s is the latest.
GRACE_ENDS = pytest.mark.parametrize(
    ("grace_seconds", "fence"),
    [(12.0, 109.0), (60.0, 157.0), (600.0, 697.0)],
    ids=["grace-shortens", "grace-lengthens", "grace-capped-at-deadline"],
)


@GRACE_ENDS
def test_a_cancellation_request_stops_renewals_and_fences_at_the_grace_end(
    harness: Harness, grace_seconds: float, fence: float
) -> None:
    running = harness.start()
    grace_end = T0 + timedelta(seconds=grace_seconds)
    harness.renew(raising(CancellationRequestedError(uuid.UUID(int=1), T0, grace_end)))
    harness.worker._heartbeat(running)
    assert running.heartbeat_due is None
    assert harness.deadline() == fence  # the grace end, less the margin, earlier or later
    if fence > 127.0:
        harness.clock.now = 130.0  # past the lease the claim confirmed
        assert harness.watchdog.check() is None
    harness.clock.now = fence
    expiry = harness.watchdog.check()
    assert expiry is not None
    assert expiry.guard is Guard.OWNERSHIP


def test_a_request_confirmed_after_the_old_deadline_but_before_the_check_keeps_the_worker(
    harness: Harness,
) -> None:
    running = harness.start()
    harness.clock.now = 128.0  # past the old fence (127.0); the watchdog has not checked yet
    grace_end = T0 + timedelta(seconds=60)
    harness.renew(raising(CancellationRequestedError(uuid.UUID(int=1), T0, grace_end)))
    harness.worker._heartbeat(running)
    assert harness.deadline() == 157.0
    assert harness.watchdog.check() is None  # not expired by the superseded deadline
    assert harness.expiries == []


def completed(
    harness: Harness, outcome_check: Callable[[Any], None] | None = None
) -> Callable[..., Any]:
    calls: list[Any] = []

    def complete(
        conn: Any, attempt_id: uuid.UUID, *, generation: int, outcome: Any, retry_policy: Any
    ) -> Any:
        assert retry_policy == SETTINGS.retry_policy  # the worker's own policy (DEC-053)
        calls.append(outcome)
        if outcome_check is not None:
            outcome_check(outcome)

        class Completion:
            class attempt:  # noqa: N801
                state = AttemptState.SUCCEEDED

            class task:  # noqa: N801
                state = AttemptState.SUCCEEDED

        return Completion

    complete.calls = calls  # type: ignore[attr-defined]
    return complete


def test_a_successful_completion_settles_the_task_and_claims_again(harness: Harness) -> None:
    running = harness.start()
    harness.finish_handler(running)
    complete = completed(harness)
    harness.monkeypatch.setattr(runtime, "complete_attempt", complete)
    harness.clock.now = 120.0
    harness.worker._complete(running)
    assert complete.calls == [AttemptSucceeded({"ok": True})]  # type: ignore[attr-defined]
    assert harness.worker._schedule.running is None
    assert harness.worker._schedule.claim_due == 120.0


@pytest.mark.parametrize(
    "exc",
    [
        AttemptRevokedError(uuid.UUID(int=1), RevocationReason.LEASE_EXPIRED),
        StaleAttemptError(uuid.UUID(int=1), 1, 2),
    ],
    ids=["revoked", "stale"],
)
def test_an_outcome_after_lost_ownership_is_discarded(harness: Harness, exc: Exception) -> None:
    running = harness.start()
    harness.finish_handler(running)
    harness.monkeypatch.setattr(runtime, "complete_attempt", raising(exc))
    harness.worker._complete(running)
    assert harness.worker._schedule.running is None


@pytest.mark.parametrize(
    ("exc", "closed", "code", "event"),
    [
        (errors.CheckViolation(), False, ExitCode.DEFECT, "completion_rejected"),
        (
            AttemptFinishedError(uuid.UUID(int=1), AttemptState.SUCCEEDED),
            False,
            ExitCode.DEFECT,
            "completion_refused",
        ),
        (NotFoundError("attempt", uuid.UUID(int=1)), False, ExitCode.DEFECT, "completion_refused"),
        (ValueError("policy"), False, ExitCode.DEFECT, "completion_refused"),
    ],
    ids=["rejected", "finished", "not-found", "policy"],
)
def test_completion_failures_end_the_process_without_a_handler_failure(
    harness: Harness, exc: Exception, closed: bool, code: ExitCode, event: str
) -> None:
    running = harness.start()
    harness.finish_handler(running)

    def fail(*args: Any, **kwargs: Any) -> Any:
        harness.conn.closed = closed
        raise exc

    harness.monkeypatch.setattr(runtime, "complete_attempt", fail)
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (code, event)


def test_a_retryable_completion_is_retried_until_the_attempts_deadline(harness: Harness) -> None:
    running = harness.start()
    harness.finish_handler(running)
    harness.monkeypatch.setattr(runtime, "complete_attempt", raising(errors.DeadlockDetected()))
    harness.clock.now = 120.0
    harness.worker._complete(running)
    assert running.completion_due == 122.0  # retried after the database bound
    assert harness.worker._schedule.running is running
    harness.clock.now = 100.0 + 600.0  # the attempt's deadline, mapped to the local clock
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (ExitCode.UNRECORDED, "completion_unrecorded")


def test_a_failed_connect_before_completion_is_retried(harness: Harness) -> None:
    running = harness.start()
    harness.finish_handler(running)

    def refuse() -> Any:
        raise psycopg.OperationalError("connection refused")

    harness.worker._connect = refuse
    harness.worker._conn = None
    harness.clock.now = 120.0
    harness.worker._complete(running)
    assert running.completion_due == 122.0


def test_a_control_plane_signal_is_never_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = Harness(monkeypatch)
    running = harness.start()
    harness.finish_handler(running)
    running.outcome[0] = ControlPlaneSignal("builtins.SystemExit")
    complete = completed(harness)
    monkeypatch.setattr(runtime, "complete_attempt", complete)
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert info.value.code is ExitCode.HANDLER_ABORTED
    assert complete.calls == []  # type: ignore[attr-defined]


def test_a_handler_thread_without_an_outcome_is_a_defect(harness: Harness) -> None:
    running = harness.start()
    harness.finish_handler(running)
    running.outcome.clear()
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (ExitCode.DEFECT, "handler_thread_unsettled")


def test_a_lease_too_short_to_run_is_never_started(harness: Harness) -> None:
    assert not harness.worker._start(attempt(lease_seconds=3.0), 100.0, {}, {}, "k")
    assert harness.worker._schedule.running is None
    assert harness.deadline() is None


def test_handler_failures_are_classified_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = Harness(monkeypatch)
    running = harness.start()
    harness.finish_handler(running)
    assert running.outcome == [AttemptSucceeded({"ok": True})]

    def transient(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        raise TransientError("later")

    worker = harness.worker
    worker._registry = HandlerRegistry({"k": transient})
    worker._schedule.running = None
    worker._start(attempt(), 100.0, {}, {}, "k")
    second = running_of(worker)
    assert second.done.wait(10)
    (failure,) = second.outcome
    assert isinstance(failure, AttemptFailed)
    assert failure.kind is FailureKind.TRANSIENT


@pytest.mark.parametrize(
    ("registered", "stage", "seen"),
    [("plain", 2, None), ("staged", None, None), ("staged", 0, "part"), ("staged", 3, "combine")],
)
def test_the_handler_is_chosen_by_the_claimed_task_s_stage(
    monkeypatch: pytest.MonkeyPatch, registered: str, stage: int | None, seen: str | None
) -> None:
    harness = Harness(monkeypatch)
    worker = harness.worker
    stages: list[int | None] = []

    def handler(name: str) -> Callable[[TaskContext, JsonValue], JsonValue]:
        def run(ctx: TaskContext, payload: JsonValue) -> JsonValue:
            stages.append(ctx.stage)
            return name

        return run

    worker._registry = HandlerRegistry(
        {"k": handler("plain")}
        if registered == "plain"
        else {"k": StagedHandlers(handler("part"), handler("combine"))}
    )
    worker._start(attempt(), 100.0, {}, {}, "k", stage)
    running = running_of(worker)
    assert running.done.wait(10)
    (outcome,) = running.outcome
    if seen is None:
        # The registry cannot serve this stage: the task fails permanently, and the
        # worker's own handlers never run.
        assert isinstance(outcome, AttemptFailed)
        assert outcome.kind is FailureKind.PERMANENT
        assert outcome.error_type == "orqestra.worker.handlers.StageHandlerMissing"
        assert stages == []
    else:
        assert outcome == AttemptSucceeded(seen)
        assert stages == [stage]


# --- claims, sweeps and a failing supervisor --------------------------------------------


def logged(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The worker events logged so far: the names operators read."""
    return [getattr(record, "event", "") for record in caplog.records]


def test_a_failed_claim_is_retried_after_the_poll_interval(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", raising(errors.QueryCanceled()))
    harness.worker._claim()
    assert harness.worker._schedule.running is None
    assert harness.worker._schedule.claim_due == 101.0
    assert logged(caplog) == ["claim_failed"]


def test_an_ambiguous_claim_holds_further_claims_for_a_full_lease(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    def lost(*args: Any, **kwargs: Any) -> Any:
        harness.conn.closed = True  # the connection broke: the claim may have committed
        raise psycopg.OperationalError("lost")

    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lost)
    harness.worker._claim()
    assert harness.worker._schedule.running is None
    assert harness.worker._schedule.claim_due == 130.0  # now + the 30 s lease
    assert logged(caplog) == ["claim_uncertain"]


def test_a_claim_whose_task_cannot_be_read_is_held_until_its_lease_ends(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: attempt())
    harness.monkeypatch.setattr(runtime, "get_task", raising(psycopg.OperationalError("lost")))
    harness.worker._claim()
    assert harness.worker._schedule.running is None
    assert harness.deadline() is None  # no handler, so no fence
    # No other claim until the unstarted attempt's lease has certainly ended.
    assert harness.worker._schedule.claim_due == 100.0 + 30.0


class ClaimedTask:
    payload: JsonValue = None
    job_id = uuid.UUID(int=3)
    stage: int | None = None


class ClaimedJob:
    kind = "k"


def answered_late(harness: Harness) -> Callable[..., Attempt]:
    """A claim committed at once whose answer arrives 2 s after it was sent at 100.0."""

    def claim(*args: Any, **kwargs: Any) -> Attempt:
        harness.clock.now = 102.0
        return attempt()

    return claim


def test_the_fence_is_armed_from_the_clock_read_before_the_claim(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", answered_late(harness))
    harness.monkeypatch.setattr(runtime, "get_task", lambda *a, **k: ClaimedTask)
    harness.monkeypatch.setattr(runtime, "read_job_for_attempt", lambda *a, **k: (ClaimedJob, None))
    harness.worker._claim()
    assert harness.worker._schedule.running is not None
    # Never later than the real lease end: from 100.0, not from the answer at 102.0.
    assert harness.deadline() == 100.0 + 30.0 - 3.0


def test_an_unstarted_claim_is_held_from_the_clock_read_after_its_answer(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", answered_late(harness))
    harness.monkeypatch.setattr(runtime, "get_task", raising(psycopg.OperationalError("lost")))
    harness.worker._claim()
    assert harness.worker._schedule.running is None
    # At least until the real lease end: from the answer at 102.0, not from 100.0.
    assert harness.worker._schedule.claim_due == 102.0 + 30.0


NEW_YORK = ZoneInfo("America/New_York")
# 15 s before a clock change, so a 30 s lease ends after it (DEC-067).
AUTUMN = datetime(2026, 11, 1, 5, 59, 45, tzinfo=UTC)  # 01:59:45 EDT; +30 s is 01:00:15 EST
SPRING = datetime(2026, 3, 8, 6, 59, 45, tzinfo=UTC)  # 01:59:45 EST; +30 s is 03:00:15 EDT
TRANSITIONS = pytest.mark.parametrize("claimed", [AUTUMN, SPRING], ids=["autumn", "spring"])


@TRANSITIONS
def test_a_held_claim_waits_one_real_lease_across_a_transition(
    harness: Harness, claimed: datetime
) -> None:
    zoned = attempt(start=claimed, zone=NEW_YORK)
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: zoned)
    harness.monkeypatch.setattr(runtime, "get_task", raising(psycopg.OperationalError("lost")))
    harness.worker._claim()
    assert harness.worker._schedule.running is None
    assert harness.worker._schedule.claim_due == 130.0  # 30 s of real time, not wall time


@TRANSITIONS
def test_the_fence_is_armed_at_the_real_lease_end_across_a_transition(
    harness: Harness, claimed: datetime
) -> None:
    zoned = attempt(start=claimed, zone=NEW_YORK)
    harness.worker._start(zoned, 100.0, {"worker_id": "worker-1"}, {}, "k")
    assert harness.worker._schedule.running is not None
    assert harness.deadline() == 127.0  # the 30 s lease, less the 3 s margin


def test_a_claimed_lease_too_short_to_run_is_held_until_it_ends(harness: Harness) -> None:
    short = attempt(lease_seconds=3.0)  # a 3 s lease and a 3 s margin
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: short)

    class Task:
        payload: JsonValue = None
        job_id = uuid.UUID(int=3)
        stage: int | None = None

    class Job:
        kind = "k"

    harness.monkeypatch.setattr(runtime, "get_task", lambda *a, **k: Task)
    harness.monkeypatch.setattr(runtime, "read_job_for_attempt", lambda *a, **k: (Job, None))
    harness.worker._claim()
    assert harness.worker._schedule.running is None
    assert harness.deadline() is None
    assert harness.worker._schedule.claim_due == 103.0


def test_a_claimed_task_without_its_job_is_a_defect(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: attempt())
    harness.monkeypatch.setattr(runtime, "get_task", lambda *a, **k: None)
    with pytest.raises(Terminated) as info:
        harness.worker._claim()
    assert (info.value.code, info.value.event) == (ExitCode.DEFECT, "claimed_task_unreadable")


def test_a_sweep_revokes_up_to_its_batch_limit_then_waits_for_the_interval(
    harness: Harness,
) -> None:
    revoked = attempt(worker="dead")

    class Revocation:
        attempt = revoked

    policies: list[Any] = []

    def revoke(conn: Any, *, retry_policy: Any) -> Any:
        policies.append(retry_policy)
        return Revocation

    harness.monkeypatch.setattr(runtime, "revoke_next_expired", revoke)
    sweep = harness.worker._schedule.sweep
    for left, after in ((2, 102.0), (1, 104.0)):  # the batch limit is 3
        harness.worker._sweep()
        assert (sweep.left, sweep.due) == (left, harness.clock.now)  # continues at once
        harness.clock.now = after  # each step takes time
    harness.worker._sweep()
    # The next sweep is one interval after this batch's first step (100.0), not its last.
    assert (sweep.left, sweep.due) == (0, 110.0)
    assert policies == [SETTINGS.retry_policy] * 3  # every recovery requeues by this policy


def test_a_failed_sweep_ends_until_the_next_interval(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", raising(errors.QueryCanceled()))
    harness.worker._sweep()
    sweep = harness.worker._schedule.sweep
    assert (sweep.left, sweep.due) == (0, 110.0)


def test_a_sweep_failing_midway_ends_one_interval_after_its_first_step(harness: Harness) -> None:
    class Revocation:
        attempt = attempt(worker="dead")

    answers: list[Any] = [Revocation, errors.QueryCanceled()]

    def revoke(conn: Any, *, retry_policy: Any) -> Any:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    harness.monkeypatch.setattr(runtime, "revoke_next_expired", revoke)
    sweep = harness.worker._schedule.sweep
    harness.worker._sweep()  # the batch's first step, at 100.0
    assert (sweep.left, sweep.due) == (2, 100.0)
    harness.clock.now = 103.0
    harness.worker._sweep()  # fails: the batch ends
    assert (sweep.left, sweep.due) == (0, 110.0)


def test_a_retry_time_recovery_cannot_represent_ends_the_process_as_a_defect(
    harness: Harness,
) -> None:
    # revoke_next_expired raises ValueError, its transaction rolled back, when the
    # requeued task's retry time is not a representable timestamp.
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", raising(ValueError("too late")))
    with pytest.raises(Terminated) as info:
        harness.worker._sweep()
    assert (info.value.code, info.value.event) == (ExitCode.DEFECT, "sweep_refused")
    assert harness.watchdog.deadline(Guard.OPERATION) is None  # the call's guard was disarmed


def test_a_supervisor_failing_while_a_handler_runs_ends_the_process(harness: Harness) -> None:
    harness.start()
    harness.clock.now = 106.0  # the first heartbeat is due
    harness.monkeypatch.setattr(runtime, "renew_lease_at", raising(KeyError("unexpected")))
    with pytest.raises(Terminated) as info:
        harness.worker.run()
    assert (info.value.code, info.value.event) == (ExitCode.FENCED, "supervisor_failed")
    assert isinstance(info.value.__context__, KeyError)
    assert harness.deadline() is None  # the watchdog was stopped on the way out


def test_a_supervisor_failing_while_idle_just_raises(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", raising(KeyError("unexpected")))
    with pytest.raises(KeyError):
        harness.worker.run()


# --- reconciling a lost completion answer (DEC-047) ------------------------------------------


def current(worker: Worker) -> runtime._Running | None:
    """The worker's task, read without letting the type checker narrow it."""
    return worker._schedule.running


class Script:
    """Fake ``complete_attempt`` and ``read_completion_evidence`` that play scripted answers."""

    def __init__(self, harness: Harness, completions: list[Any], evidence: list[Any]) -> None:
        self.harness = harness
        self.completions, self.evidence = list(completions), list(evidence)
        self.completed: list[Any] = []
        self.read: list[Any] = []
        harness.monkeypatch.setattr(runtime, "complete_attempt", self.complete)
        harness.monkeypatch.setattr(runtime, "read_completion_evidence", self.read_evidence)

    def complete(
        self,
        conn: Any,
        attempt_id: uuid.UUID,
        *,
        generation: int,
        outcome: Any,
        retry_policy: Any,
    ) -> Any:
        self.completed.append(outcome)
        return self._play(self.completions.pop(0))

    def read_evidence(
        self, conn: Any, attempt_id: uuid.UUID, *, generation: int, outcome: Any
    ) -> Any:
        self.read.append(outcome)
        return self._play(self.evidence.pop(0))

    def _play(self, answer: Any) -> Any:
        if answer == "lost":  # the connection broke mid-call: the answer is lost
            self.harness.conn.closed = True
            raise psycopg.OperationalError("server closed the connection")
        if isinstance(answer, BaseException):
            raise answer
        if answer == "done":
            return completed(self.harness)(
                None,
                uuid.UUID(int=1),
                generation=1,
                outcome=None,
                retry_policy=SETTINGS.retry_policy,
            )
        return answer


def finished(harness: Harness) -> runtime._Running:
    running = harness.start()
    harness.finish_handler(running)
    harness.clock.now = 120.0
    return running


def steps(harness: Harness, running: runtime._Running, count: int) -> None:
    for _ in range(count):
        if current(harness.worker) is None:
            return
        harness.clock.now = max(harness.clock.now, running.completion_due)
        harness.worker._complete(running)


def test_a_lost_answer_keeps_the_outcome_and_reads_the_evidence_at_once(harness: Harness) -> None:
    running = finished(harness)
    script = Script(harness, ["lost"], [CompletionEvidence.MATCHES])
    harness.worker._complete(running)
    assert running.uncertain
    assert harness.worker._conn is None  # a fresh connection for the evidence
    assert running.completion_due == 120.0  # read at once
    assert current(harness.worker) is running  # not settled, and nothing ended
    steps(harness, running, 1)
    assert script.read == [AttemptSucceeded({"ok": True})]
    assert current(harness.worker) is None  # settled: it had committed
    assert script.completed == [AttemptSucceeded({"ok": True})]  # written once, never again


def test_still_running_evidence_writes_the_identical_outcome_again(harness: Harness) -> None:
    running = finished(harness)
    script = Script(harness, ["lost", "done"], [CompletionEvidence.RUNNING])
    steps(harness, running, 2)
    assert current(harness.worker) is None
    first, second = script.completed
    assert first is second is running.outcome[0]  # the very outcome the handler produced
    assert not running.thread.is_alive()  # the handler was never started again


def test_revoked_evidence_discards_the_outcome(harness: Harness) -> None:
    running = finished(harness)
    script = Script(harness, ["lost"], [CompletionEvidence.REVOKED])
    steps(harness, running, 2)
    assert current(harness.worker) is None
    assert len(script.completed) == 1


@pytest.mark.parametrize(
    "evidence", [CompletionEvidence.CONFLICTS, CompletionEvidence.INCONSISTENT]
)
def test_contradicting_evidence_is_a_defect(harness: Harness, evidence: CompletionEvidence) -> None:
    running = finished(harness)
    Script(harness, ["lost"], [evidence])
    harness.worker._complete(running)
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (ExitCode.DEFECT, "completion_conflicts")


@pytest.mark.parametrize(
    "rejection",
    [
        AttemptRevokedError(uuid.UUID(int=1), RevocationReason.LEASE_EXPIRED),
        StaleAttemptError(uuid.UUID(int=1), 1, 2),
        AttemptFinishedError(uuid.UUID(int=1), AttemptState.SUCCEEDED),
        NotFoundError("attempt", uuid.UUID(int=1)),
    ],
    ids=["revoked", "stale", "finished", "not-found"],
)
def test_a_rejected_rewrite_is_decided_by_the_evidence_not_the_error(
    harness: Harness, rejection: Exception
) -> None:
    running = finished(harness)
    # Lost, still running, the rewrite is refused, and the evidence then shows
    # the first write had committed after all (or anything else): it decides.
    script = Script(
        harness,
        ["lost", rejection],
        [CompletionEvidence.RUNNING, CompletionEvidence.MATCHES],
    )
    steps(harness, running, 3)
    assert current(harness.worker) is None
    assert len(script.read) == 2
    assert len(script.completed) == 2


def test_failed_evidence_reads_are_spaced_and_end_at_the_deadline(harness: Harness) -> None:
    running = finished(harness)
    script = Script(harness, ["lost"], ["lost", "lost", "lost"])
    harness.worker._complete(running)  # lost: read at once
    harness.worker._complete(running)  # the read fails: retried after the database bound
    assert running.completion_due == 122.0
    harness.clock.now = 100.0 + 600.0  # the attempt's deadline on the local clock
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (ExitCode.AMBIGUOUS, "reconciliation_unresolved")
    assert len(script.completed) == 1  # never written again blind


def test_the_first_evidence_read_happens_even_past_the_deadline(harness: Harness) -> None:
    running = finished(harness)
    harness.clock.now = 100.0 + 700.0
    script = Script(harness, ["lost"], [CompletionEvidence.MATCHES])
    harness.worker._complete(running)
    harness.worker._complete(running)
    assert script.read == [AttemptSucceeded({"ok": True})]
    assert current(harness.worker) is None


def test_a_second_lost_answer_is_retried_after_the_database_bound(harness: Harness) -> None:
    running = finished(harness)
    Script(
        harness, ["lost", "lost", "done"], [CompletionEvidence.RUNNING, CompletionEvidence.RUNNING]
    )
    harness.worker._complete(running)  # lost: read at once
    harness.worker._complete(running)  # running; the rewrite's answer is lost again
    assert running.completion_due == 122.0  # spaced, not a tight reconnect loop
    steps(harness, running, 2)
    assert current(harness.worker) is None


def test_a_retryable_rewrite_reads_the_evidence_before_writing_again(harness: Harness) -> None:
    running = finished(harness)
    script = Script(
        harness,
        ["lost", errors.DeadlockDetected(), "done"],
        [CompletionEvidence.RUNNING, CompletionEvidence.RUNNING],
    )
    steps(harness, running, 4)
    assert current(harness.worker) is None
    assert len(script.read) == 2  # read again before the third write
    assert len(script.completed) == 3


def test_without_a_lost_answer_a_retryable_error_ends_as_unrecorded(harness: Harness) -> None:
    running = finished(harness)
    Script(harness, [errors.DeadlockDetected()], [])
    harness.worker._complete(running)
    assert not running.uncertain
    harness.clock.now = 100.0 + 600.0
    harness.monkeypatch.setattr(runtime, "complete_attempt", raising(errors.DeadlockDetected()))
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (ExitCode.UNRECORDED, "completion_unrecorded")


# --- cooperative cancellation (DEC-048) ------------------------------------------------


def started(harness: Harness, count: int) -> TaskContext:
    """The context the ``count``-th started handler was given (it records it first)."""
    deadline = time.monotonic() + 10
    while len(harness.contexts) < count and time.monotonic() < deadline:
        time.sleep(0.001)
    assert len(harness.contexts) >= count
    return harness.contexts[count - 1]


def request(lease_seconds: float = 12.0) -> CancellationRequestedError:
    return CancellationRequestedError(uuid.UUID(int=1), T0, T0 + timedelta(seconds=lease_seconds))


def test_a_handler_starts_with_an_unset_signal_over_its_attempts_own_event(
    harness: Harness,
) -> None:
    running = harness.start()
    ctx = started(harness, 1)
    assert not ctx.cancellation.is_set()
    assert not running.cancel.is_set()
    running.cancel.set()  # the worker's event is the one the handler's view reads
    assert ctx.cancellation.is_set()
    assert not hasattr(ctx.cancellation, "set")  # the handler can only read it


@GRACE_ENDS
def test_a_confirmed_request_fences_first_then_tells_the_handler(
    harness: Harness, grace_seconds: float, fence: float
) -> None:
    running = harness.start()
    ctx = started(harness, 1)
    harness.renew(raising(request(grace_seconds)))
    harness.worker._heartbeat(running)
    assert ctx.cancellation.is_set()
    assert running.heartbeat_due is None  # no more renewals, so no repeated notice
    assert harness.deadline() == fence  # the grace end, less the margin


@pytest.mark.parametrize(
    ("grace_seconds", "fence"),
    [(12.0, 109.0), (60.0, 157.0)],
    ids=["grace-shortens", "grace-lengthens"],
)
def test_the_fence_is_moved_even_if_telling_the_handler_fails(
    harness: Harness, grace_seconds: float, fence: float
) -> None:
    running = harness.start()

    class Broken:
        def set(self) -> None:
            raise RuntimeError("cannot set")

    running.cancel = Broken()  # type: ignore[assignment]
    harness.renew(raising(request(grace_seconds)))
    with pytest.raises(RuntimeError, match="cannot set"):
        harness.worker._heartbeat(running)
    assert harness.deadline() == fence  # fencing already holds
    assert running.heartbeat_due is None


@pytest.mark.parametrize(
    "failure",
    [
        psycopg.OperationalError("lost"),
        errors.DeadlockDetected(),
        errors.QueryCanceled(),
        ConnectionUnavailable("refused"),
    ],
    ids=["connection-lost", "deadlock", "statement-timeout", "connect-refused"],
)
def test_an_unconfirmed_heartbeat_never_signals_cancellation(
    harness: Harness, failure: Exception
) -> None:
    running = harness.start()
    ctx = started(harness, 1)
    harness.renew(raising(failure))
    harness.worker._heartbeat(running)
    assert not ctx.cancellation.is_set()
    assert running.heartbeat_due is not None  # still renewing


@pytest.mark.parametrize(
    "lost",
    [
        LeaseExpiredError(uuid.UUID(int=1), RevocationReason.CANCELLATION_GRACE_EXPIRED, T0, T0),
        AttemptRevokedError(uuid.UUID(int=1), RevocationReason.CANCELLATION_GRACE_EXPIRED),
        StaleAttemptError(uuid.UUID(int=1), 1, 2),
    ],
    ids=["grace-expired", "revoked", "stale"],
)
def test_lost_ownership_never_signals_cancellation(harness: Harness, lost: Exception) -> None:
    running = harness.start()
    ctx = started(harness, 1)
    harness.renew(raising(lost))
    with pytest.raises(Terminated) as info:
        harness.worker._heartbeat(running)
    assert info.value.code is ExitCode.FENCED
    assert not ctx.cancellation.is_set()


def test_every_attempt_gets_a_fresh_unset_event(harness: Harness) -> None:
    first = harness.start()
    first_ctx = started(harness, 1)
    harness.renew(raising(request()))
    harness.worker._heartbeat(first)
    harness.finish_handler(first)
    assert first_ctx.cancellation.is_set()
    harness.worker._schedule.running = None  # settled
    harness.gate.clear()
    second = harness.start()
    second_ctx = started(harness, 2)
    assert second.cancel is not first.cancel
    assert not second_ctx.cancellation.is_set()  # the earlier request does not carry over
    assert not second.cancel.is_set()
    harness.gate.set()


def test_a_request_seen_after_the_handler_finished_changes_nothing_recorded(
    harness: Harness,
) -> None:
    running = harness.start()
    harness.finish_handler(running)
    assert running.outcome == [AttemptSucceeded({"ok": True})]
    harness.renew(raising(request()))
    harness.worker._heartbeat(running)  # a late heartbeat answer
    assert running.outcome == [AttemptSucceeded({"ok": True})]  # not converted afterwards


def test_an_unobserved_handler_cancelled_is_a_failure_not_a_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(monkeypatch)

    def gives_up(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        raise HandlerCancelled

    harness.worker._registry = HandlerRegistry({"k": gives_up})
    harness.worker._start(attempt(), 100.0, {}, {}, "k")
    running = running_of(harness.worker)
    assert running.done.wait(10)
    (outcome,) = running.outcome
    assert isinstance(outcome, AttemptFailed)
    assert (outcome.kind, outcome.error_type) == (
        FailureKind.UNCLASSIFIED,
        "orqestra.worker.handlers.HandlerCancelled",
    )


def test_a_cooperative_handler_that_saw_the_request_ends_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = Harness(monkeypatch)

    def cooperative(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        assert ctx.cancellation.wait(10)
        raise HandlerCancelled

    harness.worker._registry = HandlerRegistry({"k": cooperative})
    harness.worker._start(attempt(), 100.0, {}, {}, "k")
    running = running_of(harness.worker)
    harness.renew(raising(request()))
    harness.worker._heartbeat(running)
    assert running.done.wait(10)
    assert running.outcome == [AttemptCancelled()]


# --- an idle call past its bound is abandoned, not fatal (DEC-074) -----------------------

BOUND = SETTINGS.db_operation_timeout.total_seconds()  # 2 s


def stalls_then(harness: Harness, outcome: Callable[[], Any]) -> Callable[..., Any]:
    """A lifecycle call that outlives its bound (the watchdog checks past it), then ends
    with ``outcome()``: a value it returns, or an exception it raises."""

    def call(*args: Any, **kwargs: Any) -> Any:
        harness.clock.now += BOUND + 0.5
        harness.watchdog.check()
        return outcome()

    return call


def broken() -> Any:
    raise psycopg.OperationalError("server closed the connection unexpectedly")


def with_limit(harness: Harness, limit: int) -> None:
    harness.worker._settings = SETTINGS.model_copy(update={"idle_stall_limit": limit})


def test_an_idle_claim_past_its_bound_is_abandoned_and_retried_after_a_back_off(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", stalls_then(harness, broken))
    harness.worker._claim()
    assert harness.expiries == []  # the process was not ended
    assert harness.worker._abandoned == runtime.Backend(4242, BACKEND_START)
    assert harness.conn.closed  # the aborted connection is discarded
    assert harness.worker._conn is None
    assert harness.worker._idle_stalls == 1
    now = harness.clock.now
    assert now + BOUND / 2 <= harness.worker._schedule.claim_due <= now + BOUND
    assert harness.worker._schedule.sweep.due == harness.worker._schedule.claim_due
    assert "idle_operation_abandoned" in [r.message.split(":")[0] for r in caplog.records]


def test_no_claim_is_sent_until_the_abandoned_claim_s_backend_is_gone_then_one_lease(
    harness: Harness,
) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", stalls_then(harness, broken))
    harness.worker._claim()
    fresh = FakeConn(pid=99)
    harness.conn = fresh  # the next connection
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", raising(AssertionError("sent")))
    harness.worker._claim()  # this step only settles the abandoned claim
    assert runtime._TERMINATE in fresh.queries
    assert harness.worker._abandoned is None
    assert harness.worker._idle_stalls == 0
    held = harness.worker._held
    assert held is not None
    assert held.attempt is None
    assert held.until == harness.clock.now + 30.0  # the lost-claim hold: one lease
    assert harness.worker._schedule.claim_due == held.until


def test_a_backend_still_running_is_another_idle_stall_and_still_no_claim(
    harness: Harness,
) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", stalls_then(harness, broken))
    harness.worker._claim()

    class StillRunning(FakeConn):
        def execute(self, query: str, params: Any = None) -> FakeRows:
            if query == runtime._TERMINATE:
                return FakeRows((False,))  # the terminate's wait ran out
            return super().execute(query, params)

    harness.conn = StillRunning()
    harness.worker._claim()
    assert harness.worker._abandoned is not None  # still unconfirmed: still no claim
    assert harness.worker._idle_stalls == 2
    assert harness.worker._held is None


def test_a_claim_that_returns_after_its_abort_is_honoured(harness: Harness) -> None:
    # The abort fires, but the claim's answer arrived: it is a valid claim.
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", stalls_then(harness, attempt))
    harness.monkeypatch.setattr(runtime, "get_task", lambda *a, **k: ClaimedTask())
    harness.monkeypatch.setattr(
        runtime, "read_job_for_attempt", lambda *a, **k: (ClaimedJob(), None)
    )
    first = harness.conn
    harness.conn = FakeConn(pid=99)  # what the next call connects to
    harness.worker._conn = first  # type: ignore[assignment]
    harness.worker._backend = runtime.Backend(4242, BACKEND_START)
    harness.worker._claim()
    assert harness.worker._abandoned is None  # nothing to settle
    assert first.closed  # the aborted call's connection was still discarded
    assert harness.worker._schedule.running is not None  # claimed and started
    assert harness.connects == 1  # the reads opened a fresh connection
    assert harness.worker._idle_stalls == 0


def test_a_claim_aborted_before_it_was_sent_leaves_nothing_to_settle(harness: Harness) -> None:
    def connect_slowly() -> Any:
        harness.connects += 1
        harness.clock.now += BOUND + 0.5
        harness.watchdog.check()  # the abort fires while connecting: no socket yet
        return harness.conn

    harness.worker._connect = connect_slowly
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", raising(AssertionError("sent")))
    harness.worker._claim()
    assert harness.worker._abandoned is None
    assert harness.worker._idle_stalls == 1
    assert harness.conn.closed


def test_a_read_of_a_claimed_task_past_its_bound_still_ends_the_process(
    harness: Harness,
) -> None:
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: attempt())
    harness.monkeypatch.setattr(runtime, "get_task", stalls_then(harness, ClaimedTask))
    harness.monkeypatch.setattr(
        runtime, "read_job_for_attempt", lambda *a, **k: (ClaimedJob(), None)
    )
    harness.worker._claim()
    (expiry,) = harness.expiries  # not an idle call: DEC-045's fail-fast, as before
    assert expiry.context["operation"] == "read_task"


def test_an_idle_sweep_past_its_bound_ends_the_sweep_and_backs_off(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", stalls_then(harness, broken))
    harness.worker._sweep()
    assert harness.expiries == []
    sweep = harness.worker._schedule.sweep
    assert sweep.left == 0
    assert harness.clock.now + BOUND / 2 <= sweep.due <= harness.clock.now + BOUND
    assert harness.worker._abandoned is None  # a late revocation is any worker's to make


def test_a_sweep_while_a_handler_runs_still_ends_the_process(harness: Harness) -> None:
    harness.start()
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", stalls_then(harness, lambda: None))
    harness.worker._sweep()
    (expiry,) = harness.expiries
    assert expiry.guard is Guard.OPERATION  # owning: DEC-045's fail-fast, unchanged
    assert expiry.context["operation"] == "revoke_next_expired"


def test_the_idle_stall_limit_ends_the_process_and_a_completed_call_resets_it(
    harness: Harness,
) -> None:
    with_limit(harness, 2)
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", stalls_then(harness, broken))
    harness.worker._sweep()
    assert harness.worker._idle_stalls == 1
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", lambda *a, **k: None)
    harness.worker._sweep()
    assert harness.worker._idle_stalls == 0  # the database answered
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", stalls_then(harness, broken))
    harness.worker._sweep()
    with pytest.raises(Terminated) as ended:
        harness.worker._sweep()
    assert (ended.value.code, ended.value.event) == (ExitCode.STALLED, "idle_stall_limit_reached")


def test_a_limit_of_zero_ends_the_process_at_the_first_idle_stall_as_before(
    harness: Harness,
) -> None:
    with_limit(harness, 0)
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", stalls_then(harness, lambda: None))
    harness.worker._claim()
    (expiry,) = harness.expiries
    assert expiry.guard is Guard.OPERATION
    assert expiry.context["operation"] == "claim"
    assert runtime._BACKEND not in harness.conn.queries  # no identity read at all


def test_the_idle_back_off_doubles_to_eight_bounds_with_stable_jitter(harness: Harness) -> None:
    for stalls in range(1, 12):
        capped = BOUND * min(8, 2 ** (stalls - 1))
        wait = harness.worker._idle_backoff(stalls)
        assert capped / 2 <= wait <= capped
        assert wait == harness.worker._idle_backoff(stalls)


def test_only_the_idle_operations_are_abortable() -> None:
    assert {"claim", "revoke_next_expired", "settle_abandoned"} == runtime.IDLE_OPERATIONS


def test_only_a_claim_reads_its_connection_s_backend_and_only_once(harness: Harness) -> None:
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", lambda *a, **k: None)
    harness.worker._sweep()  # idle, but not a claim: nothing to identify
    assert runtime._BACKEND not in harness.conn.queries
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: None)
    harness.worker._claim()
    harness.worker._claim()
    assert harness.conn.queries.count(runtime._BACKEND) == 1  # once per connection
    assert harness.worker._backend == runtime.Backend(4242, BACKEND_START)


def test_an_owning_call_on_a_new_connection_never_reads_the_backend(harness: Harness) -> None:
    harness.start()
    harness.worker._call("renew_lease", lambda conn: None, {})  # a heartbeat's reconnect
    assert runtime._BACKEND not in harness.conn.queries
    assert harness.worker._backend is None


def test_a_connect_that_outlives_an_idle_bound_is_an_idle_stall(harness: Harness) -> None:
    def frozen() -> Any:
        harness.clock.now += BOUND + 0.5
        harness.watchdog.check()  # the abort fires while the connect still waits
        raise psycopg.OperationalError("timeout expired")

    harness.worker._conn = None
    harness.worker._connect = frozen
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", raising(AssertionError("sent")))
    harness.worker._sweep()
    assert harness.worker._idle_stalls == 1  # counted toward the limit, unlike a refusal
    assert harness.expiries == []


@pytest.mark.parametrize(
    ("bound", "backstop"),
    [(0.9, 2.0), (1.0, 2.0), (2.0, 3.0), (2.5, 4.0), (2.999, 4.0), (3.0, 4.0)],
)
def test_the_idle_backstop_is_a_bound_and_never_shorter_than_the_connect_timeout(
    harness: Harness, bound: float, backstop: float
) -> None:
    harness.worker._settings = SETTINGS.model_copy(
        update={"db_operation_timeout": timedelta(seconds=bound)}
    )
    assert harness.worker._idle_backstop() == backstop
    assert backstop == supervisor_connect_timeout(harness.worker._settings)
    assert backstop >= bound
    if bound >= 1:
        assert backstop >= bound + 1


def connect_failing_at(harness: Harness, elapsed: float) -> Callable[[], Any]:
    """A connect that fails ``elapsed`` seconds after the call began, the watchdog not yet run."""

    def connect() -> Any:
        harness.clock.now += elapsed  # the connect timeout and the abort race: the abort lost
        raise psycopg.OperationalError("timeout expired")

    return connect


@pytest.mark.parametrize("operation", ["sweep", "claim"])
def test_a_connect_failing_at_its_deadline_is_an_idle_stall_before_the_abort_fires(
    harness: Harness, caplog: pytest.LogCaptureFixture, operation: str
) -> None:
    harness.worker._conn = None
    harness.worker._connect = connect_failing_at(harness, BOUND)  # exactly at the deadline
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", raising(AssertionError("sent")))
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", raising(AssertionError("sent")))
    harness.worker._sweep() if operation == "sweep" else harness.worker._claim()
    assert harness.worker._idle_stalls == 1  # counted toward the limit (T5)
    assert "sweep_failed" not in logged(caplog)
    assert "claim_failed" not in logged(caplog)
    assert harness.expiries == []


def test_a_connect_failing_before_its_deadline_is_still_unavailable(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    harness.worker._conn = None
    harness.worker._connect = connect_failing_at(harness, BOUND - 0.001)
    harness.monkeypatch.setattr(runtime, "revoke_next_expired", raising(AssertionError("sent")))
    harness.worker._sweep()
    assert harness.worker._idle_stalls == 0  # a refusal, not a stall
    assert "sweep_failed" in logged(caplog)


def test_a_claim_s_backend_read_failing_past_its_deadline_is_a_stall_and_drops_the_connection(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    def slow_identify(conn: Any) -> Any:
        harness.clock.now += BOUND + 0.1
        raise psycopg.OperationalError("server closed the connection unexpectedly")

    harness.worker._backend = None
    harness.monkeypatch.setattr(runtime, "_identify", slow_identify)
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", raising(AssertionError("sent")))
    harness.worker._claim()
    assert harness.worker._idle_stalls == 1
    assert "claim_failed" not in logged(caplog)
    assert harness.worker._conn is None  # given up on by time: never reused


# --- the fence is mapped from each renewal, not from the claim (DEC-075) ------------------


def renewed_to(lease_seconds: float) -> Callable[..., Attempt]:
    """A confirmed renewal whose lease ends ``lease_seconds`` after the claim's instant T0."""
    return lambda *a, **k: attempt(lease_seconds=lease_seconds)


def test_a_database_clock_step_forward_after_the_claim_never_moves_the_fence_later(
    harness: Harness,
) -> None:
    running = harness.start()
    # Sent at local 110.0 (T0 + 10 s in step). The database's clock has jumped 60 s
    # ahead: it answers now = T0 + 70 s and a lease to now + 30 s = T0 + 100 s.
    harness.clock.now = 110.0
    harness.renew(renewed_to(100.0), step=60.0)
    harness.worker._heartbeat(running)
    # The lease really ends 30 s after this renewal: local 140.0. The claim's mapping
    # would have put it at 200.0, 60 s too late.
    assert harness.deadline() == 110.0 + 30.0 - 3.0
    assert running.local(T0 + timedelta(seconds=100)) == 140.0


def test_a_database_clock_step_back_maps_the_lease_end_from_the_renewal(
    harness: Harness,
) -> None:
    running = harness.start()
    # Sent at 110.0; the database's clock went 20 s back: now = T0 - 10 s. The lease
    # never shortens, so it still ends at T0 + 30 s, 40 s of database time away.
    harness.clock.now = 110.0
    harness.renew(renewed_to(30.0), step=-20.0)
    harness.worker._heartbeat(running)
    assert harness.deadline() == 110.0 + 40.0 - 3.0  # when the database will reach it


def test_without_a_clock_step_the_fence_is_the_claims_mapping(harness: Harness) -> None:
    running = harness.start()
    harness.clock.now = 110.0
    harness.renew(renewed_to(40.0))
    harness.worker._heartbeat(running)
    assert harness.deadline() == 100.0 + 40.0 - 3.0  # as before DEC-075, on a sane clock


def test_a_renewal_moves_the_fence_earlier_when_a_step_makes_the_deadline_cap_bite(
    harness: Harness,
) -> None:
    running = harness.start()
    harness.clock.now = 110.0
    harness.renew(renewed_to(40.0))
    harness.worker._heartbeat(running)
    assert harness.deadline() == 137.0
    # The database's clock then jumps 9.5 minutes ahead: its now is T0 + 585 s, so the
    # attempt's deadline (T0 + 10 min) is 15 s away and caps the lease there.
    harness.clock.now = 115.0
    harness.renew(renewed_to(600.0), step=570.0)
    harness.worker._heartbeat(running)
    assert harness.deadline() == 115.0 + 15.0 - 3.0  # earlier than the 137.0 armed before


def test_an_unconfirmed_heartbeat_keeps_the_last_mapping(harness: Harness) -> None:
    running = harness.start()
    harness.clock.now = 110.0
    harness.renew(renewed_to(100.0), step=60.0)
    harness.worker._heartbeat(running)
    mapped = running.reference
    harness.clock.now = 115.0
    harness.renew(raising(psycopg.OperationalError("lost")))
    harness.worker._heartbeat(running)
    assert running.reference == mapped
    assert harness.deadline() == 137.0


def test_a_cancellation_s_grace_end_is_mapped_from_its_own_answer(harness: Harness) -> None:
    running = harness.start()
    harness.clock.now = 110.0
    now = T0 + timedelta(seconds=70)  # the database's clock jumped 60 s ahead
    grace_end = now + timedelta(seconds=12)
    harness.renew(raising(CancellationRequestedError(uuid.UUID(int=1), T0, grace_end, now=now)))
    harness.worker._heartbeat(running)
    assert harness.deadline() == 110.0 + 12.0 - 3.0
    assert running.cancel.is_set()


def test_the_deadline_give_up_follows_the_latest_mapping(harness: Harness) -> None:
    running = harness.start()
    harness.clock.now = 110.0
    harness.renew(renewed_to(100.0), step=60.0)
    harness.worker._heartbeat(running)
    _, deadline_at = runtime._lease(running.attempt)  # T0 + 10 min, in database time
    # 600 s after T0 is 530 s after this renewal's now (T0 + 70 s): local 640.0, not 700.0.
    assert running.local(deadline_at) == 110.0 + 530.0


def test_a_sent_claim_abandoned_with_no_known_backend_takes_the_lost_claim_hold(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    class Anonymous(FakeConn):
        def execute(self, query: str, params: Any = None) -> FakeRows:
            if query == runtime._BACKEND:
                self.queries.append(query)
                return FakeRows(None)  # the identity read found no row
            return super().execute(query, params)

    harness.conn = Anonymous()
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", stalls_then(harness, broken))
    harness.worker._claim()
    assert harness.worker._abandoned is None  # nothing it could end
    held = harness.worker._held
    assert held is not None
    assert held.attempt is None
    assert held.until == harness.worker._schedule.claim_due  # no claim for one lease
    assert held.until >= harness.clock.now + 30.0 - 0.001
    assert "claim_uncertain" in logged(caplog)


# --- staged tasks: the combine inputs and the outcome fixed before the first write ------

TOO_LARGE = "orqestra.worker.handlers.ResultTooLarge"
STAGED_JOB = uuid.UUID(int=3)


def input_row(key: str | None, state: str | None = "succeeded", size: int | None = 10) -> Any:
    result: JsonValue = None if key is None else {"secret": key}
    return CombineInputRow(100, key, state, result, size)


def staged_claim(harness: Harness, payload: JsonValue, stage: int = 1) -> list[Any]:
    """A claim of a staged task of kind "k", which this worker runs as StagedHandlers."""
    reads: list[Any] = []

    class Task:
        job_id = STAGED_JOB

    Task.payload = payload  # type: ignore[attr-defined]
    Task.stage = stage  # type: ignore[attr-defined]

    def part(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        harness.contexts.append(ctx)
        return 0

    def combine(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        harness.contexts.append(ctx)
        return 1

    harness.worker._registry = HandlerRegistry({"k": StagedHandlers(part, combine)})
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: attempt())
    harness.monkeypatch.setattr(runtime, "get_task", lambda *a, **k: Task)
    harness.monkeypatch.setattr(runtime, "read_job_for_attempt", lambda *a, **k: (ClaimedJob, None))
    return reads


def test_a_combine_task_gets_its_inputs_in_the_payload_s_order(harness: Harness) -> None:
    reads = staged_claim(harness, {"inputs": ["b", "a", "c"]})

    def read(conn: Any, job_id: uuid.UUID, keys: Any) -> Any:
        reads.append((job_id, list(keys)))
        return (input_row("a"), input_row("c"), input_row("b"))  # rows come in no order

    harness.monkeypatch.setattr(runtime, "read_combine_inputs", read)
    harness.worker._claim()
    running = running_of(harness.worker)
    assert running.done.wait(10)
    assert reads == [(STAGED_JOB, ["b", "a", "c"])]
    (ctx,) = harness.contexts
    assert ctx.stage == 1
    assert ctx.inputs == (("b", {"secret": "b"}), ("a", {"secret": "a"}), ("c", {"secret": "c"}))
    assert (running.stage, running.job_id) == (1, STAGED_JOB)


def test_a_part_loads_no_inputs(harness: Harness) -> None:
    staged_claim(harness, {"offset": 0, "items": []}, stage=0)
    harness.monkeypatch.setattr(runtime, "read_combine_inputs", raising(AssertionError("read")))
    harness.worker._claim()
    assert running_of(harness.worker).done.wait(10)
    (ctx,) = harness.contexts
    assert (ctx.stage, ctx.inputs) == (0, None)


def test_the_refusing_handler_loads_no_inputs(harness: Harness) -> None:
    staged_claim(harness, {"inputs": ["a"]})
    harness.worker._registry = HandlerRegistry({"k": lambda ctx, payload: payload})  # plain here
    harness.monkeypatch.setattr(runtime, "read_combine_inputs", raising(AssertionError("read")))
    harness.worker._claim()
    running = running_of(harness.worker)
    assert running.done.wait(10)
    (outcome,) = running.outcome
    assert isinstance(outcome, AttemptFailed)
    assert outcome.error_type == "orqestra.worker.handlers.StageHandlerMissing"


@pytest.mark.parametrize(
    ("rows", "detail"),
    [
        ((input_row("a"),), "'b' is missing"),
        ((input_row(None),), "'a' is missing"),
        ((input_row("a"), input_row("b", state="failed", size=None)), "'b' is failed"),
        ((input_row("a", size=60), input_row("b", size=41)), "101 bytes, over"),
        ((), "no staged_jobs row"),
    ],
)
def test_a_broken_input_ends_the_worker_as_a_defect_before_the_handler(
    harness: Harness, rows: Any, detail: str, caplog: pytest.LogCaptureFixture
) -> None:
    staged_claim(harness, {"inputs": ["a", "b"]})
    harness.monkeypatch.setattr(runtime, "read_combine_inputs", lambda *a, **k: rows)
    messages: list[str] = []

    def record(code: ExitCode, event: str, message: str, context: Any) -> NoReturn:
        messages.append(message)
        raise Terminated(code, event)

    harness.worker._terminate = record
    with pytest.raises(Terminated) as info:
        harness.worker._claim()
    assert (info.value.code, info.value.event) == (ExitCode.DEFECT, "combine_inputs_invalid")
    (message,) = messages
    assert detail in message
    assert "secret" not in message  # names keys and states, never results
    assert harness.contexts == []
    assert harness.worker._schedule.running is None


@pytest.mark.parametrize("payload", [None, {"inputs": []}, {"inputs": "a"}, {"inputs": [1]}])
def test_a_combine_payload_without_input_keys_is_a_defect(
    harness: Harness, payload: JsonValue
) -> None:
    staged_claim(harness, payload)
    harness.monkeypatch.setattr(runtime, "read_combine_inputs", raising(AssertionError("read")))
    with pytest.raises(Terminated) as info:
        harness.worker._claim()
    assert info.value.code is ExitCode.DEFECT


def test_a_failed_input_load_holds_the_attempt_until_its_lease_ends(harness: Harness) -> None:
    staged_claim(harness, {"inputs": ["a"]})
    harness.monkeypatch.setattr(
        runtime, "read_combine_inputs", raising(psycopg.OperationalError("lost"))
    )
    harness.worker._claim()
    assert harness.worker._schedule.running is None
    assert harness.contexts == []
    assert harness.worker._schedule.claim_due == 100.0 + 30.0


def staged_finished(harness: Harness, measures: list[Any]) -> tuple[runtime._Running, list[Any]]:
    """A finished staged success, its result measured by playing ``measures`` in order."""
    running = finished(harness)
    running.stage, running.job_id = 0, STAGED_JOB
    calls: list[Any] = []

    def measure(conn: Any, job_id: uuid.UUID, result: Any) -> Any:
        calls.append((job_id, result))
        answer = measures.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    harness.monkeypatch.setattr(runtime, "measure_result", measure)
    return running, calls


def test_a_result_within_its_bound_is_recorded_as_it_is(harness: Harness) -> None:
    running, calls = staged_finished(harness, [(100, 100)])  # exactly the bound passes
    script = Script(harness, ["done"], [])
    harness.worker._complete(running)
    assert calls == [(STAGED_JOB, {"ok": True})]
    assert script.completed == [AttemptSucceeded({"ok": True})]


def test_an_oversized_result_is_fixed_once_as_result_too_large_across_a_lost_answer(
    harness: Harness,
) -> None:
    running, calls = staged_finished(harness, [(101, 100)])
    script = Script(harness, ["lost", "done"], [CompletionEvidence.RUNNING])
    harness.worker._complete(running)  # measured, then the first write's answer is lost
    assert running.uncertain
    steps(harness, running, 3)
    assert current(harness.worker) is None
    assert len(calls) == 1  # never measured again, so never changed after a write
    first, second = script.completed
    assert first == second == running.fixed
    assert isinstance(first, AttemptFailed)
    assert (first.kind, first.error_type) == (FailureKind.PERMANENT, TOO_LARGE)
    assert first.error_message == "the result is 101 bytes, over the job's max_result_bytes of 100"
    assert script.read == [first]  # the evidence is read against the fixed outcome


def test_a_failed_measure_writes_nothing_and_is_tried_again(harness: Harness) -> None:
    running, calls = staged_finished(harness, [errors.DeadlockDetected(), (5, 100)])
    script = Script(harness, ["done"], [])
    harness.worker._complete(running)
    assert script.completed == []
    assert running.fixed is None
    assert running.completion_due == 122.0
    steps(harness, running, 1)
    assert len(calls) == 2
    assert script.completed == [AttemptSucceeded({"ok": True})]


def test_a_too_large_result_that_does_not_map_to_a_failure_is_a_defect(harness: Harness) -> None:
    # An explicit check, not an assert, so it holds under python -O too.
    running, _ = staged_finished(harness, [(101, 100)])
    harness.monkeypatch.setattr(
        runtime, "outcome_of_exception", lambda *a, **k: ControlPlaneSignal("x")
    )
    script = Script(harness, [], [])
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (ExitCode.DEFECT, "result_unmeasurable")
    assert script.completed == []


@pytest.mark.parametrize(
    "error", [errors.InvalidTextRepresentation(), errors.UndefinedTable(), None]
)
def test_a_measure_the_database_refuses_is_a_defect(
    harness: Harness, error: BaseException | None
) -> None:
    # A class-22 data error, a rejection, or a job without its staged_jobs row.
    running, _ = staged_finished(harness, [error])
    script = Script(harness, [], [])
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert (info.value.code, info.value.event) == (ExitCode.DEFECT, "result_unmeasurable")
    assert script.completed == []


@pytest.mark.parametrize("stage", [None, 0])
def test_only_a_staged_success_is_measured(harness: Harness, stage: int | None) -> None:
    def failing(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        raise TransientError("later")

    if stage is not None:
        harness.worker._registry = HandlerRegistry({"k": StagedHandlers(failing, failing)})
    else:
        harness.worker._registry = HandlerRegistry({"k": failing})
    harness.monkeypatch.setattr(runtime, "measure_result", raising(AssertionError("measured")))
    harness.worker._start(attempt(), 100.0, {}, {}, "k", stage, job_id=STAGED_JOB)
    running = running_of(harness.worker)
    assert running.done.wait(10)
    harness.clock.now = 120.0
    script = Script(harness, ["done"], [])
    harness.worker._complete(running)
    (outcome,) = script.completed
    assert isinstance(outcome, AttemptFailed)
    assert outcome.kind is FailureKind.TRANSIENT


def test_an_aborted_staged_handler_is_never_measured(harness: Harness) -> None:
    def abort(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        raise KeyboardInterrupt

    harness.worker._registry = HandlerRegistry({"k": StagedHandlers(abort, abort)})
    harness.monkeypatch.setattr(runtime, "measure_result", raising(AssertionError("measured")))
    harness.worker._start(attempt(), 100.0, {}, {}, "k", 0, job_id=STAGED_JOB)
    running = running_of(harness.worker)
    assert running.done.wait(10)
    with pytest.raises(Terminated) as info:
        harness.worker._complete(running)
    assert info.value.code is ExitCode.HANDLER_ABORTED


def test_inputs_summing_to_exactly_the_bound_are_accepted() -> None:
    rows = (input_row("a", size=60), input_row("b", size=40))
    assert combine_inputs(["b", "a"], rows) == (("b", {"secret": "b"}), ("a", {"secret": "a"}))


def test_a_succeeded_input_without_a_measured_size_is_refused() -> None:
    with pytest.raises(CombineInputsInvalid, match="'a' succeeded without a result"):
        combine_inputs(["a"], (input_row("a", size=None),))


def test_combine_input_keys_keeps_the_payload_s_order() -> None:
    assert combine_input_keys({"inputs": ["s0-2", "s0-0", "s0-1"], "x": 1}) == (
        "s0-2",
        "s0-0",
        "s0-1",
    )


# --- the claim-time routing policy check (DEC-090) -------------------------------------

READER = RoutePolicy("reader", 20, max_calls_per_attempt=4)
FITTING = RoutingPolicy((READER,), 6, 0)
TIMEOUTS = {"reader": timedelta(seconds=20)}


def sink(kinds: tuple[str, ...] = ("k",)) -> UsageSink:
    return UsageSink(kinds, {"reader": "provider-a"}, {"reader": "model-a"}, "prompt-v1")


def with_sink(
    harness: Harness,
    usage: UsageSink | None,
    route_timeouts: dict[str, timedelta] | None = None,
) -> Worker:
    """Rebuild the harness's worker with ``usage`` and ``route_timeouts``; kind ``j`` runs
    the same handler as ``k``."""
    handler = harness.worker._registry["k"]
    harness.worker = Worker(
        registry=HandlerRegistry({"k": handler, "j": handler}),
        settings=SETTINGS,
        connect=harness.worker._connect,
        worker_id="worker-1",
        clock=harness.clock,
        watchdog=harness.watchdog,
        terminate=terminate,
        usage=usage,
        route_timeouts=route_timeouts,
    )
    return harness.worker


def claimed(harness: Harness, policy: Callable[..., Any]) -> list[Any]:
    """Claim one task of kind ``k`` whose policy read is ``policy``; the reads it made."""
    reads: list[Any] = []

    def read(conn: Any, job_id: uuid.UUID) -> Any:
        reads.append(job_id)
        return policy(conn, job_id)

    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: attempt())
    harness.monkeypatch.setattr(runtime, "get_task", lambda *a, **k: ClaimedTask())
    harness.monkeypatch.setattr(
        runtime, "read_job_for_attempt", lambda *a, **k: (ClaimedJob(), None)
    )
    harness.monkeypatch.setattr(runtime, "read_routing_policy", read)
    harness.worker._claim()
    return reads


def started_context(harness: Harness) -> TaskContext:
    running = running_of(harness.worker)
    harness.gate.set()
    assert running.done.wait(10)
    (ctx,) = harness.contexts
    return ctx


@pytest.mark.parametrize(
    ("route_timeouts", "usage", "error", "words"),
    [
        (TIMEOUTS, None, ValueError, "needs a usage sink"),
        ({"writer": timedelta(seconds=5)}, sink(), ValueError, "does not map"),
        ({"reader": timedelta(0)}, sink(), ValueError, "route call timeout"),
        ({"reader": 20}, sink(), TypeError, "route call timeout"),
        ([("reader", timedelta(seconds=5))], sink(), TypeError, "must map route ids"),
    ],
)
def test_route_timeouts_are_checked_when_the_worker_is_built(
    harness: Harness, route_timeouts: Any, usage: UsageSink | None, error: type, words: str
) -> None:
    with pytest.raises(error, match=words) as raised:
        with_sink(harness, usage, route_timeouts)
    assert "writer" not in str(raised.value)  # no message quotes a route id


def test_route_timeouts_are_copied_read_only(harness: Harness) -> None:
    given = dict(TIMEOUTS)
    worker = with_sink(harness, sink(), given)
    given["reader"] = timedelta(hours=1)
    assert worker._route_timeouts == TIMEOUTS
    with pytest.raises(TypeError):
        worker._route_timeouts["reader"] = timedelta(seconds=1)  # type: ignore[index]


@pytest.mark.parametrize("usage", [None, "other kind"])
def test_a_worker_without_a_sink_for_the_kind_reads_no_policy(
    harness: Harness, usage: str | None
) -> None:
    if usage is not None:
        with_sink(harness, sink(kinds=("j",)))  # a sink that covers another kind only
    reads = claimed(harness, raising(AssertionError("read")))
    assert reads == []
    assert started_context(harness).routing_policy is None


def test_a_policy_that_fits_reaches_the_handler(harness: Harness) -> None:
    with_sink(harness, sink(), TIMEOUTS)
    reads = claimed(harness, lambda *a: FITTING)
    assert reads == [ClaimedTask.job_id]
    assert started_context(harness).routing_policy == FITTING


def test_a_sink_job_without_a_policy_runs_as_before(harness: Harness) -> None:
    with_sink(harness, sink(), TIMEOUTS)
    assert claimed(harness, lambda *a: None) == [ClaimedTask.job_id]
    assert started_context(harness).routing_policy is None


@pytest.mark.parametrize(
    ("timeouts", "policy", "error_type", "route"),
    [
        (None, FITTING, "RouteUnavailable", "reader"),  # no timeout for the route here
        ({"reader": timedelta(seconds=21)}, FITTING, "RoutingPolicyExceedsTiming", "reader"),
        (
            TIMEOUTS,
            RoutingPolicy((RoutePolicy("reader", 20),), 200, 0),  # 200 x 20 s > 10 min
            "RoutingPolicyExceedsTiming",
            None,
        ),
    ],
)
def test_a_policy_the_worker_cannot_serve_runs_the_refusing_handler(
    harness: Harness,
    timeouts: dict[str, timedelta] | None,
    policy: RoutingPolicy,
    error_type: str,
    route: str | None,
) -> None:
    with_sink(harness, sink(), timeouts)
    claimed(harness, lambda *a: policy)
    running = running_of(harness.worker)
    assert running.done.wait(10)
    assert harness.contexts == []  # the registered handler never ran
    (outcome,) = running.outcome
    assert isinstance(outcome, AttemptFailed)
    assert outcome.kind is FailureKind.PERMANENT
    assert outcome.error_type == f"orqestra.worker.handlers.{error_type}"
    message = outcome.error_message or ""
    assert "worker-1" in message
    assert ("route 'reader'" in message) is (route is not None)
    assert "20" not in message  # no policy value


def test_a_stop_latched_after_the_policy_read_holds_the_attempt_unstarted(
    harness: Harness,
) -> None:
    with_sink(harness, sink(), TIMEOUTS)

    def read_then_stop(*args: Any) -> RoutingPolicy:
        harness.worker.request_stop()  # requested while the read runs
        return FITTING

    claimed(harness, read_then_stop)
    assert harness.worker._schedule.running is None  # the handler never started
    assert harness.contexts == []
    assert harness.deadline() is None
    assert harness.worker._schedule.claim_due == 100.0 + 30.0  # held until its lease ends


def test_a_failed_policy_read_holds_the_attempt(harness: Harness) -> None:
    with_sink(harness, sink(), TIMEOUTS)
    claimed(harness, raising(psycopg.OperationalError("lost")))
    assert harness.worker._schedule.running is None
    assert harness.deadline() is None
    assert harness.worker._schedule.claim_due == 100.0 + 30.0


def test_a_policy_read_past_its_bound_ends_the_process(harness: Harness) -> None:
    with_sink(harness, sink(), TIMEOUTS)
    claimed(harness, stalls_then(harness, lambda: FITTING))
    (expiry,) = harness.expiries
    assert expiry.guard is Guard.OPERATION
    assert expiry.context["operation"] == "read_policy"


def test_a_stored_policy_that_does_not_check_is_a_defect(harness: Harness) -> None:
    with_sink(harness, sink(), TIMEOUTS)
    with pytest.raises(Terminated) as ended:
        claimed(harness, raising(ValueError("label")))
    assert (ended.value.code, ended.value.event) == (ExitCode.DEFECT, "routing_policy_unreadable")


# --- shared data on the claim path (PLAN-P1b 2.3, R1) -------------------------------------

CANARY = "sk-test-SHARED-CANARY"  # secret-shaped: must reach no log line or message
SHARED: dict[str, JsonValue] = {"key": CANARY, "rows": [1, 2, {"n": 1.5}]}
SHARED_TEXT = json.dumps(SHARED)
SHARED_SIZE = len(SHARED_TEXT.encode())


def shared_worker(
    harness: Harness,
    *,
    accepts: bool = True,
    staged: bool = False,
    usage: UsageSink | None = None,
    route_timeouts: dict[str, timedelta] | None = None,
    cache_bytes: int | None = None,
) -> Worker:
    """Rebuild the harness's worker; kind ``k`` accepts shared data when ``accepts``."""
    handler = harness.worker._registry["k"]
    if staged:

        def part(ctx: TaskContext, payload: JsonValue) -> JsonValue:
            harness.contexts.append(ctx)
            return 0

        def combine(ctx: TaskContext, payload: JsonValue) -> JsonValue:
            harness.contexts.append(ctx)
            return 1

        handler = StagedHandlers(part, combine)
    settings = SETTINGS
    if cache_bytes is not None:
        settings = SETTINGS.model_copy(update={"shared_cache_bytes": cache_bytes})
    harness.worker = Worker(
        registry=HandlerRegistry({"k": handler}, uses_shared=("k",) if accepts else ()),
        settings=settings,
        connect=harness.worker._connect,
        worker_id="worker-1",
        clock=harness.clock,
        watchdog=harness.watchdog,
        terminate=terminate,
        usage=usage,
        route_timeouts=route_timeouts,
    )
    return harness.worker


def operations(harness: Harness, worker: Worker) -> list[str]:
    """The names of the database operations ``worker`` sends from now on, in order."""
    sent: list[str] = []
    call = worker._call

    def recorded(operation: str, fn: Callable[[Any], Any], context: Any) -> Any:
        sent.append(operation)
        return call(operation, fn, context)

    harness.monkeypatch.setattr(worker, "_call", recorded)
    return sent


def shared_claim(
    harness: Harness,
    size: int | None,
    *,
    text: Callable[..., Any] = lambda *a: SHARED_TEXT,
    stage: int | None = None,
    payload: JsonValue = None,
    policy: RoutingPolicy | None = None,
) -> list[str]:
    """Claim one task of kind ``k`` whose job has shared data of ``size`` bytes (``None``:
    none) and whose text read is ``text``; the database operations the claim sent."""

    class Task:
        job_id = ClaimedTask.job_id

    Task.payload = payload  # type: ignore[attr-defined]
    Task.stage = stage  # type: ignore[attr-defined]
    harness.monkeypatch.setattr(runtime, "claim_next_attempt", lambda *a, **k: attempt())
    harness.monkeypatch.setattr(runtime, "get_task", lambda *a, **k: Task)
    harness.monkeypatch.setattr(runtime, "read_job_for_attempt", lambda *a, **k: (ClaimedJob, size))
    harness.monkeypatch.setattr(runtime, "read_shared_text", text)
    harness.monkeypatch.setattr(runtime, "read_routing_policy", lambda *a: policy)
    harness.monkeypatch.setattr(
        runtime, "read_combine_inputs", lambda *a: (input_row("a"), input_row("b"))
    )
    sent = operations(harness, harness.worker)
    harness.worker._claim()
    return [operation for operation in sent if operation.startswith("read_")]


def refused(harness: Harness) -> AttemptFailed:
    """The permanent failure of the attempt just claimed; its registered handler never ran."""
    running = running_of(harness.worker)
    assert running.done.wait(10)
    assert harness.contexts == []
    (outcome,) = running.outcome
    assert isinstance(outcome, AttemptFailed)
    assert outcome.kind is FailureKind.PERMANENT
    return outcome


NOT_ACCEPTED = "orqestra.worker.handlers.SharedDataNotAccepted"


def test_a_kind_that_accepts_shared_data_gets_it_once(harness: Harness) -> None:
    shared_worker(harness)
    assert shared_claim(harness, SHARED_SIZE) == ["read_task", "read_job", "read_shared"]
    ctx = started_context(harness)
    assert ctx.shared == SHARED
    assert ClaimedTask.job_id in harness.worker._shared_cache


def test_a_kind_that_accepts_shared_data_gets_none_for_a_job_without_any(
    harness: Harness,
) -> None:
    shared_worker(harness)
    sent = shared_claim(harness, None, text=raising(AssertionError("read")))
    assert sent == ["read_task", "read_job"]
    assert started_context(harness).shared is None


def test_a_job_with_shared_data_its_kind_does_not_accept_fails_without_reading_it(
    harness: Harness,
) -> None:
    shared_worker(harness, accepts=False)
    sent = shared_claim(harness, SHARED_SIZE, text=raising(AssertionError("read")))
    assert sent == ["read_task", "read_job"]  # neither its policy, its inputs nor its data
    outcome = refused(harness)
    assert outcome.error_type == NOT_ACCEPTED
    message = outcome.error_message or ""
    assert "'k'" in message
    assert CANARY not in message
    assert str(SHARED_SIZE) not in message
    assert len(harness.worker._shared_cache) == 0


def test_a_plain_job_on_a_kind_without_shared_data_reads_as_before(harness: Harness) -> None:
    shared_worker(harness, accepts=False)
    sent = shared_claim(harness, None, text=raising(AssertionError("read")))
    assert sent == ["read_task", "read_job"]
    assert started_context(harness).shared is None


def test_the_claim_reads_in_order_task_job_policy_inputs_shared(harness: Harness) -> None:
    shared_worker(harness, staged=True, usage=sink(), route_timeouts=TIMEOUTS)
    sent = shared_claim(
        harness, SHARED_SIZE, stage=1, payload={"inputs": ["a", "b"]}, policy=FITTING
    )
    assert sent == ["read_task", "read_job", "read_policy", "read_inputs", "read_shared"]
    assert running_of(harness.worker).done.wait(10)
    (ctx,) = harness.contexts
    assert ctx.routing_policy == FITTING
    assert ctx.inputs == (("a", {"secret": "a"}), ("b", {"secret": "b"}))
    assert ctx.shared == SHARED


def test_shared_data_refusal_comes_before_the_routing_refusal(harness: Harness) -> None:
    shared_worker(harness, accepts=False, usage=sink())  # no route timeouts: unservable
    assert shared_claim(harness, SHARED_SIZE, policy=FITTING) == ["read_task", "read_job"]
    assert refused(harness).error_type == NOT_ACCEPTED


def test_shared_data_refusal_comes_before_a_missing_stage(harness: Harness) -> None:
    shared_worker(harness, accepts=False)  # a plain kind, given a stage-1 task
    shared_claim(harness, SHARED_SIZE, stage=1, payload={"inputs": ["a"]})
    assert refused(harness).error_type == NOT_ACCEPTED


def test_the_routing_refusal_comes_before_a_missing_stage(harness: Harness) -> None:
    shared_worker(harness, usage=sink())  # a plain kind, no route timeouts
    shared_claim(harness, None, stage=1, payload={"inputs": ["a"]}, policy=FITTING)
    assert refused(harness).error_type == "orqestra.worker.handlers.RouteUnavailable"


def test_a_second_attempt_of_the_job_reads_no_shared_text(harness: Harness) -> None:
    worker = shared_worker(harness)
    reads: list[uuid.UUID] = []

    def read(conn: Any, job_id: uuid.UUID) -> str:
        reads.append(job_id)
        return SHARED_TEXT

    harness.monkeypatch.setattr(runtime, "read_shared_text", read)
    job = ClaimedTask.job_id
    assert worker._load_shared(job, {}) == SHARED
    assert worker._load_shared(job, {}) == SHARED
    assert reads == [job]


def test_an_evicted_job_is_read_again(harness: Harness) -> None:
    worker = shared_worker(harness, cache_bytes=SHARED_SIZE + ENTRY_OVERHEAD_BYTES)
    reads: list[uuid.UUID] = []

    def read(conn: Any, job_id: uuid.UUID) -> str:
        reads.append(job_id)
        return SHARED_TEXT

    harness.monkeypatch.setattr(runtime, "read_shared_text", read)
    first, second = uuid.UUID(int=11), uuid.UUID(int=12)
    for job in (first, second, first):
        worker._load_shared(job, {})
    assert reads == [first, second, first]  # the one-entry cache evicted ``first``


def test_each_attempt_gets_its_own_copy_of_the_shared_data(harness: Harness) -> None:
    worker = shared_worker(harness)
    harness.monkeypatch.setattr(runtime, "read_shared_text", lambda *a: SHARED_TEXT)
    job = ClaimedTask.job_id
    mine = worker._load_shared(job, {})
    assert isinstance(mine, dict)
    mine["added"] = True
    rows = mine["rows"]
    assert isinstance(rows, list)
    rows.append("changed")
    assert (
        worker._load_shared(job, {}) == SHARED
    )  # the next attempt, or a retry, sees the stored data


def test_a_failed_shared_read_holds_the_attempt_and_caches_nothing(harness: Harness) -> None:
    shared_worker(harness)
    shared_claim(harness, SHARED_SIZE, text=raising(psycopg.OperationalError("lost")))
    assert harness.worker._schedule.running is None
    assert harness.deadline() is None
    assert harness.worker._schedule.claim_due == 100.0 + 30.0
    assert len(harness.worker._shared_cache) == 0  # the next claim reads it again (S9)


def test_a_shared_read_past_its_bound_ends_the_process(harness: Harness) -> None:
    shared_worker(harness)
    shared_claim(harness, SHARED_SIZE, text=stalls_then(harness, lambda: SHARED_TEXT))
    (expiry,) = harness.expiries
    assert expiry.guard is Guard.OPERATION
    assert expiry.context["operation"] == "read_shared"


def capture_terminations(harness: Harness) -> list[str]:
    """The messages the worker ends the process with, from now on."""
    messages: list[str] = []

    def ended(code: ExitCode, event: str, message: str, context: Any) -> NoReturn:
        messages.append(message)
        raise Terminated(code, event)

    harness.worker._terminate = ended
    return messages


@pytest.mark.parametrize(
    ("size", "text"),
    [
        (MAX_SHARED_DATA_BYTES + 1, SHARED_TEXT),  # over the schema's bound
        (SHARED_SIZE, None),  # the job read saw it, the text read did not
    ],
)
def test_shared_data_the_schema_cannot_hold_is_a_defect(
    harness: Harness, size: int, text: str | None, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    shared_worker(harness)
    messages = capture_terminations(harness)
    with pytest.raises(Terminated) as ended:
        shared_claim(harness, size, text=lambda *a: text)
    assert (ended.value.code, ended.value.event) == (ExitCode.DEFECT, "shared_data_invalid")
    (message,) = messages
    assert str(ClaimedTask.job_id) in message
    assert CANARY not in message
    assert CANARY not in caplog.text


def test_shared_data_reaches_no_log_line(
    harness: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    shared_worker(harness)
    shared_claim(harness, SHARED_SIZE)
    started_context(harness)
    harness.contexts.clear()
    shared_worker(harness, accepts=False)
    shared_claim(harness, SHARED_SIZE)
    refused(harness)
    assert caplog.records  # the claims did log
    assert CANARY not in caplog.text


def test_the_worker_needs_the_shared_data_migration() -> None:
    """N3: ``worker run`` checks the history with ``verify_current`` (pinned in test_cli),
    and a history through 0008 is behind, naming 0009 as pending."""
    migrations = load_migrations()
    labels = [migration.label for migration in migrations]
    assert "0009_job_shared_data" in labels
    through_0008 = [(m.version, m.name, m.checksum) for m in migrations if m.version <= 8]

    class Result:
        def __init__(self, rows: list[tuple[Any, ...]]) -> None:
            self.rows = rows

        def fetchone(self) -> tuple[Any, ...] | None:
            return self.rows[0] if self.rows else None

        def fetchall(self) -> list[tuple[Any, ...]]:
            return self.rows

    class Conn:
        def transaction(self) -> contextlib.AbstractContextManager[None]:
            return contextlib.nullcontext()

        def execute(self, query: Any, params: Any = None) -> Result:
            text = str(query)
            if "current_schema" in text:
                return Result([("orq",)])
            if "EXISTS" in text:
                return Result([(True,)])
            if "SET TRANSACTION" in text:
                return Result([])
            return Result(through_0008)

    with pytest.raises(MigrationError, match="pending migrations: 0009_job_shared_data"):
        verify_current(Conn(), migrations)  # type: ignore[arg-type]


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
