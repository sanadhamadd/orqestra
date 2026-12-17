import ast
import dataclasses
import importlib
import itertools
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest

from orqestra.calls.route_policy import (
    RoutePolicy,
    RoutingPolicy,
    canonical_policy_text,
    policy_document,
)
from orqestra.domain.errors import OrqestraError, PermanentError, TransientError, is_retryable
from orqestra.domain.jobs import (
    Attempt,
    AttemptCancelled,
    AttemptFailed,
    AttemptSucceeded,
    Job,
    JobProgress,
    JobStatus,
    JobSubmission,
    JsonValue,
    Task,
    TaskSpec,
    derive_job_status,
)
from orqestra.domain.leases import LeasePolicy, RevocationReason
from orqestra.domain.policy import FailureKind
from orqestra.domain.stages import plan_staged_job
from orqestra.domain.states import TERMINAL_TASK_STATES, AttemptState, TaskState
from orqestra.persistence import jobs as persistence_jobs
from orqestra.persistence.jobs import IdempotencyConflictError, SubmissionResult
from orqestra.persistence.lifecycle import (
    AttemptCompletion,
    AttemptFinishedError,
    AttemptRevocation,
    AttemptRevokedError,
    CancellationOutcome,
    CancellationRequestedError,
    CancellationResult,
    LeaseExpiredError,
    NotFoundError,
    StaleAttemptError,
    TaskNotStartableError,
    WorkerMismatchError,
)

pytestmark = pytest.mark.unit

NOW = datetime(2026, 10, 25, tzinfo=UTC)


def spec(key: str = "invoice-1") -> TaskSpec:
    return TaskSpec(task_key=key, payload={"invoice": key}, max_attempts=3)


def test_a_task_spec_is_plain_unless_the_planner_gives_it_a_stage() -> None:
    plain = spec("a")
    assert plain.stage is None
    assert plain == TaskSpec("a", {"invoice": "a"}, 3)  # the positional form is unchanged
    assert TaskSpec("a", {"invoice": "a"}, 3, stage=0) != plain  # the stage is part of equality


def test_submission_defaults_to_no_idempotency_key() -> None:
    submission = JobSubmission(kind="invoice_verification", tasks=(spec("a"), spec("b")))
    assert submission.idempotency_key is None
    assert [task.task_key for task in submission.tasks] == ["a", "b"]


def test_submission_needs_at_least_one_task() -> None:
    with pytest.raises(ValueError, match="at least one task"):
        JobSubmission(kind="k", tasks=())


def test_submission_rejects_repeated_task_keys() -> None:
    tasks = (spec("b"), spec("a"), spec("b"), spec("c"), spec("a"))
    with pytest.raises(ValueError, match=r"repeated: \['a', 'b'\]"):
        JobSubmission(kind="k", tasks=tasks)


# --- staged plans (DEC-079) --------------------------------------------------------------

# 20 items in batches of 2 with fan_in 4: 10 parts, then 3 combine tasks, then 1.
PLAN = plan_staged_job(list(range(20)), batch_size=2, fan_in=4, max_attempts=3, params=None)
BOUNDS = {"max_result_bytes": 10, "max_combine_input_bytes": 40}  # 4 inputs fit exactly


def staged(tasks: tuple[TaskSpec, ...] = PLAN, **bounds: int | None) -> JobSubmission:
    return JobSubmission("k", tasks, **({**BOUNDS, **bounds}))  # type: ignore[arg-type]


def replaced(tasks: tuple[TaskSpec, ...], key: str, **changes: Any) -> tuple[TaskSpec, ...]:
    return tuple(dataclasses.replace(t, **changes) if t.task_key == key else t for t in tasks)


def with_inputs(tasks: tuple[TaskSpec, ...], key: str, inputs: Any) -> tuple[TaskSpec, ...]:
    return replaced(tasks, key, payload={"inputs": inputs, "params": None})


def inputs_of(key: str) -> list[str]:
    (task,) = [t for t in PLAN if t.task_key == key]
    assert isinstance(task.payload, dict)
    inputs = task.payload["inputs"]
    assert isinstance(inputs, list)
    return [str(k) for k in inputs]


def chain(stages: int) -> tuple[TaskSpec, ...]:
    """One part and a combine task on each stage above it, each the input of the next."""
    keys = ["part"] + [f"c{s:02d}" for s in range(1, stages + 1)]
    part = TaskSpec("part", {"offset": 0, "items": [1], "params": None}, 3, stage=0)
    links = (
        TaskSpec(key, {"inputs": [below], "params": None}, 3, stage=s)
        for s, (below, key) in enumerate(itertools.pairwise(keys), start=1)
    )
    return (part, *links)


def test_a_planned_job_with_its_bounds_is_a_valid_submission() -> None:
    submission = staged()
    assert [sum(t.stage == s for t in submission.tasks) for s in range(3)] == [10, 3, 1]
    assert (submission.max_result_bytes, submission.max_combine_input_bytes) == (10, 40)
    staged(chain(15))  # the deepest plan the schema holds
    plain = JobSubmission("k", (spec("a"),))
    assert (plain.max_result_bytes, plain.max_combine_input_bytes) == (None, None)


TOP = "combine-02-0"
FIRST = "combine-01-0"
SECOND = "combine-01-1"
PART = "batch-0"
WIDE = {"max_combine_input_bytes": 50}  # room for a fifth input, so only the rule refuses


@pytest.mark.parametrize(
    ("tasks", "bounds", "refusal"),
    [
        ((spec("a"),), {"max_combine_input_bytes": None}, "are for a staged job"),
        ((spec("a"),), {"max_result_bytes": None}, "are for a staged job"),
        (replaced(PLAN, PART, stage=None), {}, f"{PART!r} has no stage"),
        (PLAN, {"max_result_bytes": None}, "needs both"),
        (PLAN, {"max_combine_input_bytes": None}, "needs both"),
        (PLAN, {"max_result_bytes": 0, "max_combine_input_bytes": 0}, "at least 1"),
        (PLAN, {"max_result_bytes": 10, "max_combine_input_bytes": 9}, "at least max_result"),
        (replaced(PLAN, TOP, stage=3), {}, r"without a gap; got \[0, 1, 3\]"),
        (chain(16), {}, "at most 15 without a gap"),
        (tuple(t for t in PLAN if t.task_key != TOP), {}, "stage 1 holds"),
        (tuple(t for t in PLAN if t.stage == 0), {}, "stage 1 or higher; stage 0"),
        (with_inputs(PLAN, TOP, "combine-01-0"), {}, "list of task keys"),
        (with_inputs(PLAN, TOP, []), {}, "list of task keys"),
        (with_inputs(PLAN, TOP, [FIRST, 7]), {}, "list of task keys"),
        (replaced(PLAN, TOP, payload=[FIRST]), {}, "list of task keys"),
        (with_inputs(PLAN, TOP, [*inputs_of(TOP), "nowhere"]), {}, "'nowhere', which is not"),
        (
            with_inputs(PLAN, TOP, [*inputs_of(TOP), PART]),
            {},
            "of stage 0; its inputs are of stage 1",
        ),
        (with_inputs(PLAN, SECOND, [*inputs_of(SECOND), PART]), WIDE, f"{PART!r} is an input of 2"),
        (with_inputs(PLAN, FIRST, inputs_of(FIRST)[1:]), {}, f"{PART!r} is an input of 0"),
        (with_inputs(PLAN, FIRST, [PART, *inputs_of(FIRST)]), WIDE, f"{PART!r} is an input of 2"),
        (PLAN, {"max_combine_input_bytes": 39}, "4 inputs of up to 10 bytes each"),
    ],
    ids=[
        "bounds-on-a-plain-job",
        "one-bound-on-a-plain-job",
        "a-task-without-a-stage",
        "no-result-bound",
        "no-combine-input-bound",
        "a-zero-result-bound",
        "bounds-in-the-wrong-order",
        "a-stage-gap",
        "sixteen-combine-stages",
        "two-top-tasks",
        "no-combine-stage",
        "inputs-not-a-list",
        "no-inputs",
        "an-input-not-a-key",
        "a-payload-not-an-object",
        "an-input-not-in-the-job",
        "an-input-two-stages-down",
        "a-part-used-twice",
        "an-orphaned-part",
        "a-repeated-input",
        "combine-input-bound-one-byte-short",
    ],
)
def test_a_broken_staged_plan_cannot_be_built(
    tasks: tuple[TaskSpec, ...], bounds: dict[str, int | None], refusal: str
) -> None:
    with pytest.raises(ValueError, match=refusal):
        staged(tasks, **bounds)


NOT_INT4 = [
    pytest.param(1.5, TypeError, "must be an integer, not float", id="a-float"),
    pytest.param(True, TypeError, "must be an integer, not bool", id="a-bool"),
    pytest.param("10", TypeError, "must be an integer, not str", id="a-string"),
    pytest.param(2**40, ValueError, "must be from 0 to 2147483647", id="past-int4"),
    pytest.param(-1, ValueError, "must be from 0 to 2147483647", id="negative"),
]


@pytest.mark.parametrize("bound", ["max_result_bytes", "max_combine_input_bytes"])
@pytest.mark.parametrize(("value", "error", "refusal"), NOT_INT4)
def test_a_size_bound_must_be_an_int4_integer(
    bound: str, value: object, error: type[Exception], refusal: str
) -> None:
    with pytest.raises(error, match=f"^{bound} {refusal}") as raised:
        staged(**{bound: value})  # type: ignore[arg-type]
    assert repr(value) not in str(raised.value).replace("2147483647", "")


@pytest.mark.parametrize(("value", "error", "refusal"), NOT_INT4)
def test_a_task_stage_must_be_an_int4_integer(
    value: object, error: type[Exception], refusal: str
) -> None:
    with pytest.raises(error, match=f"^task 'combine-01-0'.s stage {refusal}"):
        replaced(PLAN, "combine-01-0", stage=value)


def test_a_true_stage_is_not_taken_for_stage_1() -> None:
    # bool is an int subclass and True == 1, so a bool would pass the plan's own rules.
    with pytest.raises(TypeError, match="must be an integer, not bool"):
        TaskSpec("t", {}, 1, stage=True)


def test_records_are_frozen_and_slotted() -> None:
    task_id, job_id = uuid.uuid4(), uuid.uuid4()
    task = Task(task_id, job_id, "k", TaskState.QUEUED, {}, None, 3, 0, None, NOW, NOW, None)
    attempt = Attempt(
        uuid.uuid4(),
        task_id,
        1,
        "w",
        AttemptState.RUNNING,
        None,
        None,
        None,
        NOW,
        None,
        NOW + timedelta(minutes=5),
        NOW + timedelta(hours=1),
        None,
    )
    records: list[Any] = [
        spec(),
        JobSubmission(kind="k", tasks=(spec(),)),
        Job(job_id, "k", None, NOW),
        task,
        SubmissionResult(Job(job_id, "k", None, NOW), created=True),
        attempt,
        AttemptSucceeded(None),
        AttemptFailed(FailureKind.PERMANENT, "E"),
        AttemptCompletion(attempt, task),
        AttemptRevocation(attempt, task),
        LeasePolicy(timedelta(seconds=1), timedelta(seconds=2)),
        CancellationResult(CancellationOutcome.CANCELLED, task),
        JobProgress(job_id, JobStatus.QUEUED, MappingProxyType({TaskState.QUEUED: 1})),
    ]
    for record in records:
        assert not hasattr(record, "__dict__")
        field = dataclasses.fields(record)[0].name
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(record, field, None)


def test_idempotency_conflict_error_identifies_the_job_but_not_the_key() -> None:
    job_id = uuid.uuid4()
    exc = IdempotencyConflictError("client-batch-7", job_id)
    assert isinstance(exc, OrqestraError)
    assert not is_retryable(exc)
    assert (exc.idempotency_key, exc.job_id) == ("client-batch-7", job_id)
    assert str(job_id) in str(exc)
    assert "client-batch-7" not in str(exc)


# --- attempt outcomes --------------------------------------------------------


def test_each_outcome_names_its_attempt_state_without_storing_it() -> None:
    assert AttemptSucceeded.state is AttemptState.SUCCEEDED
    assert AttemptFailed.state is AttemptState.FAILED
    assert AttemptCancelled.state is AttemptState.CANCELLED
    assert [f.name for f in dataclasses.fields(AttemptSucceeded)] == ["result"]
    assert [f.name for f in dataclasses.fields(AttemptCancelled)] == []
    assert not hasattr(AttemptCancelled(), "__dict__")


class RateLimitedError(TransientError):
    pass


@pytest.mark.parametrize(
    ("exc", "kind", "error_type", "message"),
    [
        (RateLimitedError("429"), FailureKind.TRANSIENT, f"{__name__}.RateLimitedError", "429"),
        (
            PermanentError("no total"),
            FailureKind.PERMANENT,
            "orqestra.domain.errors.PermanentError",
            "no total",
        ),
        (KeyError("total"), FailureKind.UNCLASSIFIED, "builtins.KeyError", "'total'"),
        # Infrastructure errors raised by a handler are never permanent (DEC-009).
        (
            ConnectionResetError("reset"),
            FailureKind.UNCLASSIFIED,
            "builtins.ConnectionResetError",
            "reset",
        ),
        (TimeoutError(), FailureKind.UNCLASSIFIED, "builtins.TimeoutError", None),
    ],
)
def test_a_handler_exception_becomes_a_classified_failure(
    exc: Exception, kind: FailureKind, error_type: str, message: str | None
) -> None:
    assert AttemptFailed.from_exception(exc) == AttemptFailed(kind, error_type, message)


@pytest.mark.parametrize("signal", [KeyboardInterrupt(), SystemExit(1)])
def test_control_plane_signals_are_not_recorded_as_failures(signal: BaseException) -> None:
    with pytest.raises(TypeError, match="not a handler failure"):
        AttemptFailed.from_exception(signal)


# --- derived job status ------------------------------------------------------


def expected_status(counts: dict[TaskState, int]) -> JobStatus:
    """The rules restated independently, case by case."""
    total = sum(counts.values())
    not_started = counts[TaskState.QUEUED] + counts[TaskState.BLOCKED]  # DEC-078
    if not_started == total:
        return JobStatus.QUEUED
    if not_started or counts[TaskState.RUNNING]:
        return JobStatus.RUNNING
    if counts[TaskState.FAILED]:
        return JobStatus.FAILED
    if counts[TaskState.CANCELLED]:
        return JobStatus.CANCELLED
    assert counts[TaskState.SUCCEEDED] == total
    return JobStatus.SUCCEEDED


ALL_COUNTS = [
    dict(zip(TaskState, combo, strict=True))
    for combo in itertools.product([0, 1, 2], repeat=len(TaskState))
    if sum(combo)
]


@pytest.mark.parametrize("counts", ALL_COUNTS, ids=lambda c: "-".join(str(n) for n in c.values()))
def test_job_status_decision_table(counts: dict[TaskState, int]) -> None:
    status = derive_job_status(counts)
    assert status is expected_status(counts)
    finished = all(counts[s] == 0 for s in TaskState if s not in TERMINAL_TASK_STATES)
    # A job is finished exactly when every task is terminal, and then its
    # status is a terminal task state.
    assert (status.value in {s.value for s in TERMINAL_TASK_STATES}) == finished


@pytest.mark.parametrize(
    ("counts", "expected"),
    [
        ({TaskState.QUEUED: 3}, JobStatus.QUEUED),
        ({TaskState.QUEUED: 2, TaskState.SUCCEEDED: 1}, JobStatus.RUNNING),
        ({TaskState.QUEUED: 4, TaskState.BLOCKED: 2}, JobStatus.QUEUED),  # nothing started
        ({TaskState.SUCCEEDED: 4, TaskState.BLOCKED: 1}, JobStatus.RUNNING),
        ({TaskState.FAILED: 1, TaskState.BLOCKED: 1}, JobStatus.RUNNING),  # not finished
        ({TaskState.RUNNING: 1}, JobStatus.RUNNING),
        ({TaskState.SUCCEEDED: 4}, JobStatus.SUCCEEDED),
        ({TaskState.SUCCEEDED: 3, TaskState.FAILED: 1}, JobStatus.FAILED),
        ({TaskState.FAILED: 1, TaskState.CANCELLED: 5}, JobStatus.FAILED),
        ({TaskState.SUCCEEDED: 3, TaskState.CANCELLED: 1}, JobStatus.CANCELLED),
    ],
)
def test_job_status_examples_with_missing_states_counted_as_zero(
    counts: dict[TaskState, int], expected: JobStatus
) -> None:
    assert derive_job_status(counts) is expected


@pytest.mark.parametrize(
    ("counts", "message"),
    [({}, "at least one task"), ({TaskState.QUEUED: 0}, "at least one task")],
)
def test_a_job_without_tasks_has_no_status(counts: dict[TaskState, int], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        derive_job_status(counts)


def test_a_plain_replay_names_nothing_from_migration_0007() -> None:
    """It must run on a schema from before 0007; the stage is read only through to_jsonb(t)."""
    plain = persistence_jobs._FIND_PLAIN_BY_KEY
    assert "staged_jobs" not in plain
    assert "job_stages" not in plain
    assert "t.stage" not in plain
    assert "%(stages)s" not in plain
    assert "to_jsonb(t) -> 'stage'" in plain
    assert "staged_jobs" in persistence_jobs._FIND_BY_KEY


def test_negative_counts_are_rejected() -> None:
    with pytest.raises(ValueError, match="negative"):
        derive_job_status({TaskState.QUEUED: 2, TaskState.FAILED: -1})


def test_job_status_values_are_stable() -> None:
    assert [s.value for s in JobStatus] == [
        "queued",
        "running",
        "succeeded",
        "failed",
        "cancelled",
    ]


# --- lifecycle errors --------------------------------------------------------


def test_lifecycle_errors_carry_their_identifiers() -> None:
    record, attempt_id = uuid.uuid4(), uuid.uuid4()
    not_found = NotFoundError("task", record)
    assert isinstance(not_found, LookupError)
    assert (not_found.kind, not_found.record_id) == ("task", record)
    not_startable = TaskNotStartableError(record, TaskState.RUNNING)
    assert (not_startable.task_id, not_startable.state) == (record, TaskState.RUNNING)
    assert "'running'" in str(not_startable)
    stale = StaleAttemptError(attempt_id, 1, 2)
    assert (stale.attempt_id, stale.generation, stale.current_generation) == (attempt_id, 1, 2)
    finished = AttemptFinishedError(attempt_id, AttemptState.FAILED)
    assert (finished.attempt_id, finished.state) == (attempt_id, AttemptState.FAILED)
    revoked = AttemptRevokedError(attempt_id, RevocationReason.DEADLINE_EXCEEDED)
    assert isinstance(revoked, AttemptFinishedError)  # handled wherever "finished" is
    assert (revoked.attempt_id, revoked.state, revoked.reason) == (
        attempt_id,
        AttemptState.REVOKED,
        RevocationReason.DEADLINE_EXCEEDED,
    )
    assert "revoked (deadline_exceeded)" in str(revoked)
    assert "finished as" not in str(revoked)  # it does not claim an outcome was recorded
    expired = LeaseExpiredError(attempt_id, RevocationReason.LEASE_EXPIRED, NOW, NOW)
    assert (expired.attempt_id, expired.reason) == (attempt_id, RevocationReason.LEASE_EXPIRED)
    assert (expired.lease_expires_at, expired.deadline_at) == (NOW, NOW)
    assert NOW.isoformat() in str(expired)
    mismatch = WorkerMismatchError(attempt_id, "intruder", "owner")
    assert (mismatch.worker_id, mismatch.owner) == ("intruder", "owner")
    later = NOW + timedelta(minutes=1)
    requested = CancellationRequestedError(attempt_id, NOW, later)
    assert (requested.attempt_id, requested.cancel_requested_at, requested.lease_expires_at) == (
        attempt_id,
        NOW,
        later,
    )
    assert later.isoformat() in str(requested)
    for exc in (not_found, not_startable, stale, finished, revoked, expired, mismatch, requested):
        assert isinstance(exc, OrqestraError)
        assert not is_retryable(exc)


# --- a submission's routing policy (DEC-085) ------------------------------------------------

ROUTING = RoutingPolicy((RoutePolicy("reader", 20),), 20, 1)


def test_a_submission_has_no_routing_policy_unless_given_one() -> None:
    assert JobSubmission("k", (spec("a"),)).routing_policy is None
    carried = JobSubmission("k", (spec("a"),), routing_policy=ROUTING)
    assert carried.routing_policy is ROUTING
    assert carried == JobSubmission("k", (spec("a"),), routing_policy=ROUTING)
    assert carried != JobSubmission("k", (spec("a"),))


@pytest.mark.parametrize(
    "policy",
    [policy_document(ROUTING), canonical_policy_text(ROUTING), True, 1],
    ids=["document", "canonical-text", "bool", "int"],
)
def test_a_routing_policy_must_be_a_checked_policy(policy: object) -> None:
    with pytest.raises(TypeError, match="routing_policy must be a RoutingPolicy") as refused:
        JobSubmission("k", (spec("a"),), routing_policy=policy)  # type: ignore[arg-type]
    assert "reader" not in str(refused.value)


def test_a_staged_plan_may_carry_a_routing_policy() -> None:
    plan = plan_staged_job(
        [{"n": i} for i in range(4)], batch_size=2, fan_in=2, max_attempts=3, params={}
    )
    staged = JobSubmission("k", plan, routing_policy=ROUTING, **BOUNDS)  # type: ignore[arg-type]
    assert staged.routing_policy is ROUTING


def outside_imports(source: str) -> set[str]:
    """The ``orqestra`` modules outside ``orqestra.domain`` that ``source`` imports."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            found.add(node.module)
    return {m for m in found if m.startswith("orqestra.") and not m.startswith("orqestra.domain")}


def test_the_domain_imports_only_the_routing_policy_from_outside_it() -> None:
    """``domain.jobs`` carries a ``RoutingPolicy`` (DEC-085): the one import out of the domain.

    ``orqestra.calls.route_policy`` is pure and imports no ``domain.jobs``, so there is
    no cycle. Any further import out of the domain changes this set.
    """
    domain_init = importlib.import_module("orqestra.domain").__file__
    assert domain_init is not None
    modules = sorted(Path(domain_init).parent.rglob("*.py"))
    assert modules
    imported = {m: outside_imports(m.read_text()) for m in modules}
    assert set().union(*imported.values()) == {"orqestra.calls.route_policy"}
    assert {m.name for m, names in imported.items() if names} == {"jobs.py"}


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import orqestra.persistence.jobs", {"orqestra.persistence.jobs"}),
        ("from orqestra.calls import routing", {"orqestra.calls"}),
        ("from orqestra.domain.states import TaskState", set()),
        ("from . import states", set()),
    ],
)
def test_the_domain_import_scan_catches_what_it_is_meant_to(
    source: str, expected: set[str]
) -> None:
    assert outside_imports(source) == expected


# --- shared data (P1b-3) -----------------------------------------------------------------


def test_a_submission_has_no_shared_data_unless_given_some() -> None:
    assert JobSubmission("k", (spec("a"),)).shared is None
    data: dict[str, JsonValue] = {"rates": {"EUR": 1}}
    carried = JobSubmission("k", (spec("a"),), shared=data)
    assert carried.shared is data
    assert carried == JobSubmission("k", (spec("a"),), shared={"rates": {"EUR": 1}})
    assert carried != JobSubmission("k", (spec("a"),))


def nested(depth: int) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for _ in range(depth - 1):
        value = {"k": value}
    return value


@pytest.mark.parametrize(
    ("shared", "error"),
    [
        pytest.param(["SECRET"], TypeError, id="not-an-object"),
        pytest.param({1: "SECRET"}, TypeError, id="key-not-str"),
        pytest.param({"n": float("nan")}, ValueError, id="nan"),
        pytest.param({"n": float("inf")}, ValueError, id="infinity"),
        pytest.param({"s": "SECRET\x00"}, ValueError, id="nul"),
        pytest.param({"s": "SECRET\ud800"}, ValueError, id="lone-surrogate"),
        pytest.param(nested(65), ValueError, id="too-deep"),
    ],
)
def test_shared_data_is_checked_by_check_shared_data_and_never_quoted(
    shared: object, error: type[Exception]
) -> None:
    with pytest.raises(error) as raised:
        JobSubmission("k", (spec("a"),), shared=shared)  # type: ignore[arg-type]
    assert "SECRET" not in str(raised.value)


def test_shared_data_at_the_depth_limit_is_accepted() -> None:
    JobSubmission("k", (spec("a"),), shared=nested(64))


def test_shared_data_combines_with_stages_and_a_policy() -> None:
    plan = plan_staged_job([{"n": 1}, {"n": 2}], batch_size=1, fan_in=2, max_attempts=3, params={})
    submission = JobSubmission(
        "k",
        plan,
        max_result_bytes=10,
        max_combine_input_bytes=20,
        routing_policy=ROUTING,
        shared={"a": 1},
    )
    assert submission.shared == {"a": 1}


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
