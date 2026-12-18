"""The claim-time routing policy check and the policy's caps, against PostgreSQL (DEC-090).

A real ``Worker`` with a usage sink runs the real invoice handler on the offline mock
provider (marked non-billable, so no provider is ever reached and nothing is paid).
The job's policy is read before the handler starts, as ``read_task`` and ``read_job``
are: a failed read holds the attempt, and a read past its bound is ended by the
operation guard, which in a real process is exit 4. A policy this worker cannot
serve fails the task permanently through the fixed refusing handler, and the worker
goes on. A policy it can serve reaches the handler, which spends the smaller of its
own caps and the policy's. As in ``test_worker_runtime.py``, the watchdog only records
and ``terminate`` raises.
"""

import uuid
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.calls.mock import MockProvider
from orqestra.calls.route_policy import (
    RoutePolicy,
    RoutingPolicy,
    canonical_policy_text,
)
from orqestra.calls.routing import RouteOption
from orqestra.domain.jobs import JobSubmission, JsonValue, Task
from orqestra.domain.partitioning import partition
from orqestra.persistence import routing_policies
from orqestra.persistence.jobs import list_tasks, submit_job
from orqestra.persistence.lifecycle import revoke_next_expired
from orqestra.worker import runtime
from orqestra.worker.fence import ExitCode, Guard
from orqestra.worker.handlers import Handler, TaskContext
from orqestra.worker.usage import UsageSink
from orqestra.workloads.invoice.handler import JOB_KIND, invoice_verification_handler
from orqestra.workloads.invoice.verify import REQUIRED_CAPABILITY
from tests.integration.pg_proxy import PgProxy
from tests.integration.test_attempt_lifecycle import RETRY, assert_invariants
from tests.integration.test_worker_runtime import (
    WAIT,
    attempts_of,
    eventually,
    rows,
    running_worker,
    submit,
    task_states,
)
from tests.unit.test_invoice_verify import ROUTE, TIMEOUT, ambiguous_unit

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

WORKER = "routing-worker-1"
R2 = RouteOption("r2", frozenset({REQUIRED_CAPABILITY}), 9)  # dearer than r1 (3)
TIMEOUTS = {"r1": TIMEOUT, "r2": TIMEOUT}  # the worker's own call timeout per route: 5 s
# A route's worst case here is its cap x (5 s + 2 x 7.5 s of usage handoff): 20 s a call,
# against 299 s of execution time (5 min less the 1 s margin). Test values only (DEC-034).
FITTING = RoutingPolicy((RoutePolicy("r1", 5, max_calls_per_attempt=1),), 4, 0)
POLICY_READ = b"SELECT policy, policy_sha256 FROM job_routing_policies"
UNAVAILABLE = "orqestra.worker.handlers.RouteUnavailable"
EXCEEDS = "orqestra.worker.handlers.RoutingPolicyExceedsTiming"
PLAIN = "plain"


def sink() -> UsageSink:
    """The worker's sink: the invoice kind, over routes r1 and r2 (the mock's)."""
    return UsageSink([JOB_KIND], {"r1": "mock", "r2": "mock"}, prompt_version="test-v1")


def invoices(
    mock: MockProvider,
    routes: tuple[RouteOption, ...] = (ROUTE,),
    cap: int = 4,
    usage: UsageSink | None = None,
) -> Handler:
    """The invoice handler on the offline mock for every route, with an attempt cap of ``cap``.

    With ``usage``, every call is recorded through that sink's recorder, so the ledger
    shows each intent, as on a billable route.
    """
    return invoice_verification_handler(
        {route.route_id: mock for route in routes},
        list(routes),
        TIMEOUT,
        max_provider_calls_per_attempt=cap,
        non_billable_routes=frozenset(route.route_id for route in routes),
        recorder=None if usage is None else usage.recorder,
    )


def plain(ctx: TaskContext, payload: JsonValue) -> JsonValue:
    return {"ran": True}


def submit_invoices(
    db: Conn, count: int, policy: RoutingPolicy | None, *, max_attempts: int = 3
) -> Task:
    """One batch task of ``count`` invoices, each needing one provider call."""
    (spec,) = partition(
        [ambiguous_unit() for _ in range(count)],
        batch_size=count,
        max_attempts=max_attempts,
        key_prefix="invoices",
    )
    job = submit_job(db, JobSubmission(JOB_KIND, (spec,), routing_policy=policy)).job
    (task,) = list_tasks(db, job.id)
    return task


def result_of(db: Conn, task: Task) -> Any:
    ((result,),) = rows(db, "SELECT result FROM tasks WHERE id = %s", task.id)
    return result


def statuses(db: Conn, task: Task) -> list[tuple[str, str | None]]:
    return [(r["status"], r["reason"]) for r in result_of(db, task)["results"]]


def refusal_of(db: Conn, task: Task) -> tuple[str, str]:
    ((error_type, message),) = rows(
        db,
        "SELECT error_type, error_message FROM attempts WHERE task_id = %s",
        task.id,
    )
    return error_type, message


def calls_of(db: Conn, task: Task) -> list[tuple[Any, ...]]:
    """The task's ledger rows as (generation, route, call_seq), in order."""
    return rows(
        db,
        "SELECT a.attempt_number, c.route_id, c.call_seq FROM provider_calls c "
        "JOIN attempts a ON a.id = c.attempt_id WHERE a.task_id = %s ORDER BY 1, 3",
        task.id,
    )


def ledger_rows(db: Conn, task: Task) -> int:
    ((count,),) = rows(
        db,
        "SELECT count(*) FROM provider_calls c JOIN attempts a ON a.id = c.attempt_id "
        "WHERE a.task_id = %s",
        task.id,
    )
    return int(count)


@pytest.fixture
def checked(db: Conn) -> Iterator[Conn]:
    yield db
    assert_invariants(db)


# --- refusals: the fixed refusing handler -------------------------------------------------


@pytest.mark.parametrize(
    ("route_timeouts", "policy", "error_type", "route"),
    [
        # A worker with no call timeout for r1 cannot serve it.
        (None, FITTING, UNAVAILABLE, "r1"),
        # The policy names r3, which this worker's sink does not map.
        (TIMEOUTS, RoutingPolicy((RoutePolicy("r3", 5),), 4, 0), UNAVAILABLE, "r3"),
        # The worker waits 5 s on r1; the policy allows 4.
        (TIMEOUTS, RoutingPolicy((RoutePolicy("r1", 4),), 4, 0), EXCEEDS, "r1"),
        # 20 calls x 20 s is past 299 s: the attempt's calls as a whole do not fit.
        (TIMEOUTS, RoutingPolicy((RoutePolicy("r1", 5),), 20, 0), EXCEEDS, None),
    ],
)
def test_a_policy_the_worker_cannot_serve_fails_the_task_and_the_worker_goes_on(
    schema_url: str,
    checked: Conn,
    route_timeouts: dict[str, timedelta] | None,
    policy: RoutingPolicy,
    error_type: str,
    route: str | None,
) -> None:
    mock = MockProvider(["5"] * 4)
    usage = sink()
    refused = submit_invoices(checked, 2, policy)
    (later,) = submit(checked, PLAIN, {"after": True})
    with running_worker(
        schema_url,
        {JOB_KIND: invoices(mock, usage=usage), PLAIN: plain},
        usage=usage,
        route_timeouts=route_timeouts,
        worker_id=WORKER,
    ) as probe:
        eventually(lambda: task_states(checked, [later]) == [("succeeded", 1)], "the next job")
        eventually(lambda: task_states(checked, [refused]) == [("failed", 1)], "the refusal")
    assert probe.terminations == []
    ((_, state, kind, stored_type, _, _),) = attempts_of(checked, refused)
    assert (state, kind, stored_type) == ("failed", "permanent", error_type)
    _, message = refusal_of(checked, refused)
    assert WORKER in message
    if route is None:
        assert "the attempt's calls" in message
    else:
        assert f"route {route!r}" in message
    for value in ("timeout", "20", " 4", " 5"):  # no value of the policy
        assert value not in message.replace(WORKER, "")
    assert mock.requests == ()  # no provider call
    assert ledger_rows(checked, refused) == 0  # and no intent


def test_a_worker_without_a_sink_reads_no_policy_and_runs_the_job(
    schema_url: str, checked: Conn
) -> None:
    mock = MockProvider(["5"] * 2)
    refusing = RoutingPolicy((RoutePolicy("r3", 5),), 4, 0)  # a sink worker would refuse it
    task = submit_invoices(checked, 2, refusing)
    with PgProxy(schema_url) as proxy:
        proxy.cut_on(POLICY_READ)  # a policy read would be seen, and cut
        with running_worker(proxy.url(schema_url), {JOB_KIND: invoices(mock)}) as probe:
            eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the job")
    assert not proxy.cut.is_set()
    assert probe.terminations == []
    assert statuses(checked, task) == [("verified", None)] * 2


def test_a_sink_on_another_kind_reads_no_policy(schema_url: str, checked: Conn) -> None:
    other = UsageSink([PLAIN], {"r1": "mock"}, prompt_version="test-v1")
    mock = MockProvider(["5"])
    task = submit_invoices(checked, 1, RoutingPolicy((RoutePolicy("r3", 5),), 4, 0))
    with PgProxy(schema_url) as proxy:
        proxy.cut_on(POLICY_READ)
        with running_worker(
            proxy.url(schema_url), {JOB_KIND: invoices(mock), PLAIN: plain}, usage=other
        ) as probe:
            eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the job")
    assert not proxy.cut.is_set()
    assert probe.terminations == []


# --- the read: a pre-start read --------------------------------------------------------------


def test_a_failed_policy_read_holds_the_attempt_and_the_job_still_finishes(
    schema_url: str, checked: Conn
) -> None:
    mock = MockProvider(["5"])
    usage = sink()
    task = submit_invoices(checked, 1, FITTING)
    with PgProxy(schema_url) as proxy:
        proxy.cut_on(POLICY_READ)  # the first read loses its connection
        with running_worker(
            proxy.url(schema_url),
            {JOB_KIND: invoices(mock, usage=usage)},
            usage=usage,
            route_timeouts=TIMEOUTS,
        ) as probe:
            eventually(
                lambda: task_states(checked, [task]) == [("succeeded", 2)],
                "the job, once recovery requeued the held attempt",
                timeout=2 * WAIT,  # the held attempt waits out its lease first
            )
    assert proxy.cut.is_set()
    assert probe.terminations == []
    first, second = attempts_of(checked, task)
    assert first[1] == "revoked"  # held unstarted until its lease ended
    assert second[1] == "succeeded"
    assert len(mock.requests) == 1  # only the second attempt ran the handler


def test_a_stalled_policy_read_is_ended_by_the_operation_guard(
    schema_url: str, checked: Conn
) -> None:
    mock = MockProvider(["5"])
    usage = sink()
    task = submit_invoices(checked, 1, FITTING)
    with PgProxy(schema_url) as proxy:
        proxy.hold_on(POLICY_READ)
        with running_worker(
            proxy.url(schema_url),
            {JOB_KIND: invoices(mock, usage=usage)},
            usage=usage,
            route_timeouts=TIMEOUTS,
        ) as probe:
            try:
                assert proxy.held.wait(WAIT)
                (expiry,) = eventually(lambda: probe.expiries, "the operation guard")
                # In a real process this guard ends it with exit 4 (DEC-045).
                assert expiry.guard is Guard.OPERATION
                assert expiry.context["operation"] == "read_policy"
            finally:
                proxy.resume()
    assert mock.requests == ()  # the handler never started on the stalled read
    assert task_states(checked, [task])[0][0] in {"running", "succeeded"}


def test_a_stored_policy_that_does_not_check_ends_the_worker_as_a_defect(
    schema_url: str, checked: Conn
) -> None:
    # Only a defect can store this: the label is not the policy's hash.
    task = submit_invoices(checked, 1, None, max_attempts=1)
    checked.execute(
        "INSERT INTO job_routing_policies (job_id, policy, policy_sha256)"
        " VALUES (%s, %s::jsonb, %s)",
        (task.job_id, canonical_policy_text(FITTING), "0" * 64),
    )
    mock = MockProvider(["5"])
    usage = sink()
    with running_worker(
        schema_url, {JOB_KIND: invoices(mock, usage=usage)}, usage=usage, route_timeouts=TIMEOUTS
    ) as probe:
        eventually(lambda: probe.terminations, "the worker to end")
    assert probe.terminations == [(ExitCode.DEFECT, "routing_policy_unreadable")]
    assert mock.requests == ()
    revoked = eventually(
        lambda: revoke_next_expired(checked, retry_policy=RETRY), "recovery", timeout=WAIT
    )
    assert revoked is not None
    assert task_states(checked, [task]) == [("failed", 1)]  # the attempt counted


# --- the caps: the smaller of the handler's and the policy's ------------------------------


# --- the prompt version (PV-1, DEC-090 amended) -------------------------------------------


def versioned_policy(version: str) -> RoutingPolicy:
    return RoutingPolicy(
        (RoutePolicy("r1", 5, max_calls_per_attempt=1, prompt_version=version),), 4, 0
    )


def ledger_versions(db: Conn, task: Task) -> list[tuple[str, str | None]]:
    """The task's ledger rows as (route, prompt_version), in call order."""
    return rows(
        db,
        "SELECT c.route_id, c.prompt_version FROM provider_calls c "
        "JOIN attempts a ON a.id = c.attempt_id WHERE a.task_id = %s ORDER BY a.attempt_number, "
        "c.call_seq",
        task.id,
    )


def test_a_prompt_version_the_worker_does_not_record_is_refused_and_the_worker_goes_on(
    schema_url: str, checked: Conn
) -> None:
    mock = MockProvider(["5"] * 2)
    usage = sink()  # records test-v1 on every route
    refused = submit_invoices(checked, 1, versioned_policy("test-v2"))
    (later,) = submit(checked, PLAIN, {"after": True})
    with running_worker(
        schema_url,
        {JOB_KIND: invoices(mock, usage=usage), PLAIN: plain},
        usage=usage,
        route_timeouts=TIMEOUTS,
        worker_id=WORKER,
    ) as probe:
        eventually(lambda: task_states(checked, [later]) == [("succeeded", 1)], "the next job")
        eventually(lambda: task_states(checked, [refused]) == [("failed", 1)], "the refusal")
    assert probe.terminations == []
    ((_, state, kind, stored_type, _, _),) = attempts_of(checked, refused)
    assert (state, kind, stored_type) == ("failed", "permanent", UNAVAILABLE)
    _, message = refusal_of(checked, refused)
    assert message == (
        "worker 'routing-worker-1' cannot serve route 'r1' of the job's routing policy: "
        "the prompt version differs"
    )
    assert "test-v1" not in message  # the worker's version
    assert "test-v2" not in message  # the policy's version
    assert mock.requests == ()
    assert ledger_rows(checked, refused) == 0


@pytest.mark.parametrize(
    ("recorded", "policy_version"),
    [
        ("test-v1", "test-v1"),  # one version for every route
        ({"r1": "pv-a", "r2": "pv-b"}, "pv-a"),  # the route map's entry for r1
    ],
)
def test_a_prompt_version_the_worker_records_is_served_and_the_ledger_shows_it(
    schema_url: str, checked: Conn, recorded: str | dict[str, str], policy_version: str
) -> None:
    mock = MockProvider(["5"])
    usage = UsageSink([JOB_KIND], {"r1": "mock", "r2": "mock"}, prompt_version=recorded)
    task = submit_invoices(checked, 1, versioned_policy(policy_version))
    with running_worker(
        schema_url, {JOB_KIND: invoices(mock, usage=usage)}, usage=usage, route_timeouts=TIMEOUTS
    ) as probe:
        eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the job")
    assert probe.terminations == []
    assert statuses(checked, task) == [("verified", None)]
    assert len(mock.requests) == 1
    assert ledger_versions(checked, task) == [("r1", policy_version)]


def run_one(
    schema_url: str,
    db: Conn,
    task: Task,
    mock: MockProvider,
    routes: tuple[RouteOption, ...] = (ROUTE,),
    cap: int = 4,
) -> list[tuple[str, str | None]]:
    """Run ``task`` on a sink worker whose invoice handler records through its sink."""
    usage = sink()
    handler = invoices(mock, routes, cap, usage)
    with running_worker(
        schema_url, {JOB_KIND: handler}, usage=usage, route_timeouts=TIMEOUTS
    ) as probe:
        eventually(lambda: task_states(db, [task]) == [("succeeded", 1)], "the job")
    assert probe.terminations == []
    return statuses(db, task)


def test_the_policy_s_route_cap_binds_below_the_handler_s(schema_url: str, checked: Conn) -> None:
    mock = MockProvider(["5"] * 3)
    task = submit_invoices(checked, 3, FITTING)  # r1: 1 call; the handler allows 4
    found = run_one(schema_url, checked, task, mock)
    assert found == [
        ("verified", None),
        ("needs_review", "provider_call_cap_reached"),
        ("needs_review", "provider_call_cap_reached"),
    ]
    assert len(mock.requests) == 1


def test_the_policy_s_attempt_cap_binds_below_the_handler_s(schema_url: str, checked: Conn) -> None:
    mock = MockProvider(["5"] * 3)
    policy = RoutingPolicy((RoutePolicy("r1", 5),), 2, 0)  # 2 calls; the handler allows 4
    task = submit_invoices(checked, 3, policy)
    found = run_one(schema_url, checked, task, mock)
    assert [status for status, _ in found] == ["verified", "verified", "needs_review"]
    assert len(mock.requests) == 2


def test_the_handler_s_cap_binds_below_the_policy_s(schema_url: str, checked: Conn) -> None:
    mock = MockProvider(["5"] * 3)
    policy = RoutingPolicy((RoutePolicy("r1", 5),), 4, 0)
    task = submit_invoices(checked, 3, policy)
    found = run_one(schema_url, checked, task, mock, cap=1)
    assert [status for status, _ in found] == ["verified", "needs_review", "needs_review"]
    assert len(mock.requests) == 1


def test_a_route_the_policy_leaves_out_gets_no_call_and_no_other_route(
    schema_url: str, checked: Conn
) -> None:
    # The handler routes to r1 (its cheapest); the policy allows only r2. No failover.
    mock = MockProvider(["5"] * 2)
    policy = RoutingPolicy((RoutePolicy("r2", 5),), 4, 0)
    task = submit_invoices(checked, 2, policy)
    found = run_one(schema_url, checked, task, mock, routes=(ROUTE, R2))
    assert found == [("needs_review", "provider_call_cap_reached")] * 2
    # The audit names r1, the route chosen; r2 is never tried in its place.
    assert [r["routing"] for r in result_of(checked, task)["results"]] == [{"route_id": "r1"}] * 2
    assert mock.requests == ()  # no call
    assert ledger_rows(checked, task) == 0  # and no intent


def test_a_policy_equal_to_the_handler_s_caps_gives_the_same_results(
    schema_url: str, checked: Conn
) -> None:
    equal = RoutingPolicy((RoutePolicy("r1", 5),), 4, 0)  # the handler's cap is 4
    with_policy = submit_invoices(checked, 5, equal)
    without = submit_invoices(checked, 5, None)
    mock = MockProvider(["5"] * 10)
    usage = sink()
    with running_worker(
        schema_url, {JOB_KIND: invoices(mock, usage=usage)}, usage=usage, route_timeouts=TIMEOUTS
    ) as probe:
        eventually(
            lambda: task_states(checked, [with_policy, without]) == [("succeeded", 1)] * 2,
            "both jobs",
        )
    assert probe.terminations == []
    assert result_of(checked, with_policy) == result_of(checked, without)
    assert calls_of(checked, with_policy) == calls_of(checked, without)
    assert len(calls_of(checked, without)) == 4
    assert [s for s, _ in statuses(checked, without)] == ["verified"] * 4 + ["needs_review"]


def test_a_policy_job_s_context_carries_the_stored_policy(schema_url: str, checked: Conn) -> None:
    seen: list[RoutingPolicy | None] = []

    def recording(ctx: TaskContext, payload: JsonValue) -> JsonValue:
        seen.append(ctx.routing_policy)
        return {"offset": 0, "results": []}

    with_policy = submit_invoices(checked, 1, FITTING)
    without = submit_invoices(checked, 1, None)
    with running_worker(
        schema_url, {JOB_KIND: recording}, usage=sink(), route_timeouts=TIMEOUTS
    ) as probe:
        eventually(
            lambda: task_states(checked, [with_policy, without]) == [("succeeded", 1)] * 2,
            "both jobs",
        )
    assert probe.terminations == []
    assert sorted(seen, key=lambda p: p is None) == [FITTING, None]


def test_the_policy_is_read_once_per_claimed_attempt(
    schema_url: str, checked: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    # One primary-key read in the claim's step, never in the handler.
    task = submit_invoices(checked, 1, FITTING)
    reads: list[uuid.UUID] = []
    mock = MockProvider(["5"])
    real = routing_policies.read_routing_policy

    def counted(conn: Any, job_id: uuid.UUID) -> RoutingPolicy | None:
        reads.append(job_id)
        return real(conn, job_id)

    monkeypatch.setattr(runtime, "read_routing_policy", counted)
    run_one(schema_url, checked, task, mock)
    assert reads == [task.job_id]


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
