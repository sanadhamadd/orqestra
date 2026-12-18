"""A job's shared data on the worker's claim path, against PostgreSQL (PLAN-P1b 2.3).

A real ``Worker`` reads a task's job and its shared data's size in one statement, as
``get_job`` read the job alone. A kind the registry lists in ``uses_shared`` gets the
data, read once per job into the worker's cache and parsed afresh for every attempt; a
kind that does not accept it fails the task permanently with ``SharedDataNotAccepted``
and the worker goes on. A plain job's claim sends nothing new. As in
``test_worker_runtime.py``, the watchdog only records and ``terminate`` raises, so the
operation guard's expiry stands for exit 4.
"""

import contextlib
import functools
import json
import logging
import threading
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, NoReturn

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.domain.jobs import JobSubmission, JsonValue, Task, TaskSpec
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.domain.stages import plan_staged_job
from orqestra.persistence import shared_data
from orqestra.persistence.jobs import list_tasks, submit_job
from orqestra.persistence.lifecycle import start_attempt
from orqestra.worker import runtime
from orqestra.worker.fence import ExitCode, Expiry, Guard, Watchdog
from orqestra.worker.handlers import (
    HandlerRegistry,
    Registered,
    StagedHandlers,
    TaskContext,
)
from orqestra.worker.runtime import Worker, connect_supervisor
from orqestra.worker.settings import MIN_SHARED_CACHE_BYTES, WorkerSettings
from orqestra.worker.usage import UsageSink
from tests.integration.pg_proxy import PgProxy
from tests.integration.test_attempt_lifecycle import POLICY, SUCCESS, assert_invariants, complete
from tests.integration.test_shared_data_pg import sized
from tests.integration.test_worker_runtime import (
    SETTINGS,
    WAIT,
    Probe,
    Terminated,
    eventually,
    rows,
    task_states,
)

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

ACCEPTS = "with-shared"  # a kind whose handler accepts shared data
PLAIN = "plain"  # a kind whose handler does not
STAGED = "staged-with-shared"
CANARY = "sk-test-SHARED-CANARY"  # secret-shaped: must reach no log line
SHARED: dict[str, JsonValue] = {"key": CANARY, "rates": [1, 2, {"n": 1.5}]}
NOT_ACCEPTED = "orqestra.worker.handlers.SharedDataNotAccepted"
TEXT_READ = b"SELECT data::text FROM job_shared_data"


@pytest.fixture
def checked(db: Conn) -> Iterator[Conn]:
    """The migrated test connection; the invariants must hold when the test ends."""
    yield db
    assert_invariants(db)


@contextlib.contextmanager
def shared_worker(
    url: str,
    handlers: Mapping[str, Registered],
    uses_shared: Iterable[str] = (),
    settings: WorkerSettings = SETTINGS,
    usage: UsageSink | None = None,
    route_timeouts: Mapping[str, timedelta] | None = None,
) -> Iterator[Probe]:
    """A running worker whose registry lists ``uses_shared``; as ``running_worker``."""
    expiries: list[Expiry] = []
    terminations: list[tuple[ExitCode, str]] = []

    def terminate(code: ExitCode, event: str, message: str, context: Any) -> NoReturn:
        terminations.append((code, event))
        raise Terminated(event)

    worker = Worker(
        registry=HandlerRegistry(handlers, uses_shared=uses_shared),
        settings=settings,
        connect=functools.partial(connect_supervisor, url, settings),
        watchdog=Watchdog(terminate=expiries.append),
        terminate=terminate,
        usage=usage,
        route_timeouts=route_timeouts,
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


@dataclass
class Seen:
    """Handlers that record what shared data each attempt was given, then change it."""

    shared: dict[str, list[JsonValue]] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record(self, ctx: TaskContext) -> None:
        with self.lock:
            self.shared.setdefault(ctx.kind, []).append(json.loads(json.dumps(ctx.shared)))
        if isinstance(ctx.shared, dict):
            # S1: no change reaches another attempt or task of the job.
            ctx.shared["changed"] = True
            rates = ctx.shared["rates"]
            if isinstance(rates, list):
                rates.append("changed")

    def handler(self, ctx: TaskContext, payload: JsonValue) -> JsonValue:
        self.record(ctx)
        return {"ran": True}

    def part(self, ctx: TaskContext, payload: JsonValue) -> JsonValue:
        self.record(ctx)
        return {"part": payload is not None}

    def combine(self, ctx: TaskContext, payload: JsonValue) -> JsonValue:
        self.record(ctx)
        assert ctx.inputs is not None
        return {"inputs": [key for key, _ in ctx.inputs]}


def submit(db: Conn, kind: str, count: int, shared: Mapping[str, JsonValue] | None) -> list[Task]:
    specs = tuple(TaskSpec(f"t{i}", {"i": i}, 3) for i in range(count))
    job = submit_job(db, JobSubmission(kind, specs, shared=shared)).job
    return sorted(list_tasks(db, job.id), key=lambda task: task.task_key)


def failures_of(db: Conn, tasks: list[Task]) -> list[tuple[Any, ...]]:
    return rows(
        db,
        "SELECT a.error_type, a.error_message FROM attempts a JOIN tasks t ON t.id = a.task_id "
        "WHERE t.id = ANY(%s) ORDER BY t.task_key",
        [task.id for task in tasks],
    )


def done(db: Conn, tasks: list[Task]) -> bool:
    return all(state in {"succeeded", "failed"} for state, _ in task_states(db, tasks))


class Recording:
    """A cursor that records the text of every statement it runs."""

    def __init__(self, cur: Any, sent: list[str]) -> None:
        self._cur = cur
        self._sent = sent

    def execute(self, query: Any, params: Any = None) -> Any:
        self._sent.append(str(query))
        return self._cur.execute(query, params)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cur, name)


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every statement the shared data reads send (the job read and the text read)."""
    statements: list[str] = []
    real = shared_data.tuple_cursor  # type: ignore[attr-defined]

    @contextlib.contextmanager
    def recording(conn: Conn) -> Iterator[Any]:
        with real(conn) as cur:
            yield Recording(cur, statements)

    monkeypatch.setattr(shared_data, "tuple_cursor", recording)
    return statements


# --- the four cases (PLAN-P1b 2.3's table) ---------------------------------------------


def test_each_kind_gets_the_shared_data_it_accepts_and_refuses_the_rest(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    seen = Seen()
    with_data = submit(checked, ACCEPTS, 2, SHARED)
    without_data = submit(checked, ACCEPTS, 2, None)
    refused = submit(checked, PLAIN, 2, SHARED)
    plain = submit(checked, PLAIN, 2, None)
    everything = with_data + without_data + refused + plain
    handlers = {ACCEPTS: seen.handler, PLAIN: seen.handler}
    with shared_worker(schema_url, handlers, uses_shared=[ACCEPTS]) as probe:
        eventually(lambda: done(checked, everything) or None, "every task")
    assert probe.terminations == []
    assert task_states(checked, with_data + without_data + plain) == [("succeeded", 1)] * 6
    assert task_states(checked, refused) == [("failed", 1)] * 2  # permanent: no retry
    for error_type, message in failures_of(checked, refused):
        assert error_type == NOT_ACCEPTED
        assert f"{PLAIN!r}" in message
        assert CANARY not in message
    # Every attempt of the accepting kind saw the stored data, unchanged by the others.
    assert sorted(seen.shared[ACCEPTS], key=lambda shared: shared is None) == [
        SHARED,
        SHARED,
        None,
        None,
    ]
    assert seen.shared[PLAIN] == [None, None]  # the refused tasks' handler never ran
    assert CANARY not in caplog.text


def test_every_task_of_a_staged_job_sees_its_shared_data(schema_url: str, checked: Conn) -> None:
    seen = Seen()
    plan = plan_staged_job(
        [{"n": i} for i in range(4)], batch_size=2, fan_in=2, max_attempts=3, params={}
    )
    job = submit_job(
        checked,
        JobSubmission(
            STAGED, plan, max_result_bytes=1000, max_combine_input_bytes=2000, shared=SHARED
        ),
    ).job
    tasks = list(list_tasks(checked, job.id))
    assert len(tasks) == 3  # two parts and their combine
    staged = {STAGED: StagedHandlers(seen.part, seen.combine)}
    with shared_worker(schema_url, staged, uses_shared=[STAGED]) as probe:
        eventually(lambda: done(checked, tasks) or None, "the staged job")
    assert probe.terminations == []
    assert task_states(checked, tasks) == [("succeeded", 1)] * 3
    assert seen.shared[STAGED] == [SHARED] * 3  # the combine got its inputs too


def recorded(monkeypatch: pytest.MonkeyPatch, name: str) -> list[Any]:
    """Every call of ``runtime.<name>``, recorded, then passed to the real function."""
    calls: list[Any] = []
    real = getattr(runtime, name)

    def recording(*args: Any, **kwargs: Any) -> Any:
        calls.append(args[1:])
        return real(*args, **kwargs)

    monkeypatch.setattr(runtime, name, recording)
    return calls


def test_shared_data_at_exactly_the_bound_reaches_the_handler(
    schema_url: str, checked: Conn
) -> None:
    data = sized(MAX_SHARED_DATA_BYTES)
    (task,) = submit(checked, ACCEPTS, 1, data)
    # At the bound as stored: the row's generated size and the job read's size.
    assert rows(
        checked, "SELECT size_bytes FROM job_shared_data WHERE job_id = %s", task.job_id
    ) == [(MAX_SHARED_DATA_BYTES,)]
    read = shared_data.read_job_for_attempt(checked, task.job_id)
    assert read is not None
    assert read[1] == MAX_SHARED_DATA_BYTES
    seen: list[JsonValue] = []

    def handler(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        seen.append(ctx.shared)
        return None

    # The smallest cache: exactly one entry of the largest shared data.
    settings = SETTINGS.model_copy(update={"shared_cache_bytes": MIN_SHARED_CACHE_BYTES})
    with shared_worker(
        schema_url, {ACCEPTS: handler}, uses_shared=[ACCEPTS], settings=settings
    ) as probe:
        eventually(lambda: done(checked, [task]) or None, "the task")
    assert probe.terminations == []
    assert task_states(checked, [task]) == [("succeeded", 1)]
    assert seen == [data]


def test_a_refused_combine_task_reads_neither_its_policy_its_inputs_nor_the_shared_data(
    schema_url: str, checked: Conn, sent: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    seen = Seen()
    plan = plan_staged_job(
        [{"n": i} for i in range(4)], batch_size=2, fan_in=2, max_attempts=3, params={}
    )
    job = submit_job(
        checked,
        JobSubmission(
            STAGED, plan, max_result_bytes=1000, max_combine_input_bytes=2000, shared=SHARED
        ),
    ).job
    tasks = sorted(list_tasks(checked, job.id), key=lambda task: (task.stage or 0, task.task_key))
    *parts, combine = tasks
    assert [task.stage for task in tasks] == [0, 0, 1]
    for part in parts:  # finished here, so the combine is released to the worker below
        complete(checked, start_attempt(checked, part.id, "w", policy=POLICY), SUCCESS)
    assert task_states(checked, [combine]) == [("queued", 0)]
    policy_reads = recorded(monkeypatch, "read_routing_policy")
    input_reads = recorded(monkeypatch, "read_combine_inputs")
    # A sink covering the kind: without the refusal, its claim would read the policy.
    sink = UsageSink([STAGED], {"r1": "mock"}, prompt_version="test-v1")
    staged = {STAGED: StagedHandlers(seen.part, seen.combine)}
    with shared_worker(
        schema_url, staged, usage=sink, route_timeouts={"r1": timedelta(seconds=5)}
    ) as probe:
        eventually(lambda: done(checked, [combine]) or None, "the combine")
    assert probe.terminations == []
    assert task_states(checked, [combine]) == [("failed", 1)]
    ((error_type, message),) = failures_of(checked, [combine])
    assert error_type == NOT_ACCEPTED
    assert f"{STAGED!r}" in message
    assert CANARY not in message
    assert sent == [shared_data._READ_JOB]  # the job read only: no shared data read
    assert policy_reads == []
    assert input_reads == []
    assert seen.shared == {}  # no handler ran


# --- N2: the worker's parse is the payload's ----------------------------------------------


def typed(value: Any) -> Any:
    """``value`` with every scalar's type beside it, so ``1.0`` and ``1`` differ."""
    if isinstance(value, dict):
        return {key: typed(item) for key, item in value.items()}
    if isinstance(value, list):
        return [typed(item) for item in value]
    return (type(value).__name__, value)


def test_the_worker_parses_shared_data_as_psycopg_parses_jsonb(
    schema_url: str, checked: Conn
) -> None:
    (task,) = submit(checked, ACCEPTS, 1, None)
    # Written as a defect-free submission cannot write it: number forms JSON allows.
    checked.execute(
        "INSERT INTO job_shared_data (job_id, data) VALUES (%s, %s::jsonb)",
        (
            task.job_id,
            '{"f": 1.0, "e": 1e2, "big": 9223372036854775809, "neg": -0,'
            ' "s": "é", "astral": "\\ud83d\\ude00", "nested": [[1, 2.50], {"x": null}]}',
        ),
    )
    text = shared_data.read_shared_text(checked, task.job_id)
    assert text == (
        '{"e": 100, "f": 1.0, "s": "é", "big": 9223372036854775809, "neg": 0,'
        ' "astral": "😀", "nested": [[1, 2.50], {"x": null}]}'
    )
    ((stored,),) = rows(checked, "SELECT data FROM job_shared_data WHERE job_id = %s", task.job_id)
    assert typed(json.loads(text)) == typed(stored)
    seen: list[JsonValue] = []

    def handler(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        seen.append(ctx.shared)
        return None

    with shared_worker(schema_url, {ACCEPTS: handler}, uses_shared=[ACCEPTS]):
        eventually(lambda: done(checked, [task]) or None, "the task")
    (shared,) = seen
    assert typed(shared) == typed(stored)


# --- the reads: one statement for the job, one per job for the data ----------------------------


def test_a_plain_job_s_claim_sends_only_the_job_read(
    schema_url: str, checked: Conn, sent: list[str]
) -> None:
    tasks = submit(checked, ACCEPTS, 2, None)
    with shared_worker(schema_url, {ACCEPTS: Seen().handler}, uses_shared=[ACCEPTS]):
        eventually(lambda: done(checked, tasks) or None, "the job")
    assert sent == [shared_data._READ_JOB] * 2


def test_a_job_s_shared_data_is_read_once_for_all_its_tasks(
    schema_url: str, checked: Conn, sent: list[str]
) -> None:
    tasks = submit(checked, ACCEPTS, 3, SHARED)
    with shared_worker(schema_url, {ACCEPTS: Seen().handler}, uses_shared=[ACCEPTS]):
        eventually(lambda: done(checked, tasks) or None, "the job")
    assert task_states(checked, tasks) == [("succeeded", 1)] * 3
    assert sent == [shared_data._READ_JOB, shared_data._READ] + [shared_data._READ_JOB] * 2


def test_a_stalled_shared_read_is_ended_by_the_operation_guard_and_caches_nothing(
    schema_url: str, checked: Conn
) -> None:
    (task,) = submit(checked, ACCEPTS, 1, SHARED)
    seen = Seen()
    with PgProxy(schema_url) as proxy:
        proxy.hold_on(TEXT_READ)
        with shared_worker(
            proxy.url(schema_url), {ACCEPTS: seen.handler}, uses_shared=[ACCEPTS]
        ) as probe:
            try:
                assert proxy.held.wait(WAIT)
                (expiry,) = eventually(lambda: probe.expiries, "the operation guard")
                # In a real process this guard ends it with exit 4 (DEC-045).
                assert expiry.guard is Guard.OPERATION
                assert expiry.context["operation"] == "read_shared"
                assert len(probe.worker._shared_cache) == 0
            finally:
                proxy.resume()
    assert seen.shared == {} or seen.shared[ACCEPTS] == [SHARED]
    assert task_states(checked, [task])[0][0] in {"running", "succeeded"}


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
