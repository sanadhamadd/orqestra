"""Job, task and attempt records, the requests that change them, and job status.

Plain immutable data and pure rules: no I/O. ``JobSubmission`` checks the rules that only
make sense for a whole request; value rules (non-blank text, the retry-limit
range) are enforced by the database's named constraints, so they are not
restated here.

Frozen dataclasses do not freeze what they hold: a ``payload`` dict can still
be mutated in place, so callers should treat payloads as read-only.
"""

import uuid
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import ClassVar

from orqestra.calls.route_policy import RoutingPolicy
from orqestra.domain.leases import RevocationReason
from orqestra.domain.policy import FailureKind, classify_failure
from orqestra.domain.states import AttemptState, TaskState

type JsonValue = bool | int | float | str | list[JsonValue] | dict[str, JsonValue] | None


@dataclass(frozen=True, slots=True)
class TaskSpec:
    """One task of a submission. ``task_key`` identifies it within its job.

    ``stage`` is ``None`` for a plain task. Only the stage planner
    (``orqestra.domain.stages``) sets it: 0 for a part, 1 or more for a combine task.
    """

    task_key: str
    payload: JsonValue
    max_attempts: int
    stage: int | None = None

    def __post_init__(self) -> None:
        if self.stage is not None:
            _check_int4(f"task {self.task_key!r}'s stage", self.stage)


@dataclass(frozen=True, slots=True)
class JobSubmission:
    """A request to create a job and all of its tasks at once.

    Submissions that share an ``idempotency_key`` must be logically identical:
    the same ``kind`` and the same tasks by ``task_key``, each with an equal
    payload, retry limit and stage, and the same size bounds. Task order is not
    part of a submission's identity.

    A staged job (its tasks carry stages, from ``orqestra.domain.stages``) needs both
    size bounds, and a plain job takes neither. A staged plan is checked whole here,
    so no submission with a broken plan can exist (DEC-079).

    ``routing_policy`` is the job's optional routing policy (routing policy, caps and
    reporting, DEC-085), already checked when it was built. It is stored with the job
    and is part of the submission's identity under its key, compared as stored
    (``jsonb`` equality). It is independent of stages: a staged job may carry one.

    ``shared`` is the job's optional shared data: one JSON object every task of the job
    can read (shared job data, PLAN-P1b). It is checked here by ``check_shared_data``;
    its size is measured only by the database, as stored. Like the policy, it is part of
    the submission's identity under its key, compared as stored (``jsonb`` equality),
    and it combines with stages and a policy.
    """

    kind: str
    tasks: tuple[TaskSpec, ...]
    idempotency_key: str | None = None
    max_result_bytes: int | None = None
    max_combine_input_bytes: int | None = None
    routing_policy: RoutingPolicy | None = None
    shared: Mapping[str, JsonValue] | None = None

    def __post_init__(self) -> None:
        if not self.tasks:
            msg = "a job submission needs at least one task"
            raise ValueError(msg)
        duplicates = sorted(
            key for key, n in Counter(t.task_key for t in self.tasks).items() if n > 1
        )
        if duplicates:
            msg = f"task keys must be unique within a job; repeated: {duplicates}"
            raise ValueError(msg)
        for name in ("max_result_bytes", "max_combine_input_bytes"):
            value = getattr(self, name)
            if value is not None:
                _check_int4(name, value)
        _check_staged_plan(self)
        policy: object = self.routing_policy  # checked at run time, whatever the caller typed
        if policy is not None and not isinstance(policy, RoutingPolicy):
            msg = f"routing_policy must be a RoutingPolicy or None, not {type(policy).__name__}"
            raise TypeError(msg)
        if self.shared is not None:
            # orqestra.domain.shared imports JsonValue from this module, so it is
            # imported here, once this module has finished loading.
            from orqestra.domain.shared import check_shared_data

            check_shared_data(self.shared)


INT4_MAX = 2**31 - 1


def _check_int4(name: str, value: object) -> None:
    """Refuse ``value`` unless it is an ``int`` (not a ``bool``) from 0 to ``INT4_MAX``.

    A stage and a size bound are stored as PostgreSQL integers; a ``bool``, a float such
    as 1.5 or an integer past ``int4`` would otherwise reach the database, or compare
    equal to a valid one. The message names the field, never the value.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{name} must be an integer, not {type(value).__name__}"
        raise TypeError(msg)
    if not 0 <= value <= INT4_MAX:
        msg = f"{name} must be from 0 to {INT4_MAX}"
        raise ValueError(msg)


def _check_staged_plan(submission: JobSubmission) -> None:
    """Refuse a staged plan that breaks a rule, or size bounds on a plain job (DEC-079).

    The rules: every task has a stage or none has; a staged job has both bounds, the
    result bound at least 1 and the combine-input bound at least the result bound;
    stages run from 0 to at most ``MAX_STAGE`` without a gap, with a single task at a
    top of 1 or more; each combine task's payload is an object whose ``inputs`` is a
    non-empty list of task keys of the stage directly below; every task below the top
    is an input of exactly one task; and ``len(inputs) * max_result_bytes`` is at
    most ``max_combine_input_bytes`` for every combine task.
    """
    from orqestra.domain.stages import MAX_STAGE  # stages imports this module

    tasks = submission.tasks
    result_bytes, input_bytes = submission.max_result_bytes, submission.max_combine_input_bytes
    stage_of = {t.task_key: t.stage for t in tasks if t.stage is not None}
    if not stage_of:
        if result_bytes is not None or input_bytes is not None:
            msg = (
                "max_result_bytes and max_combine_input_bytes are for a staged job; "
                "no task has a stage"
            )
            raise ValueError(msg)
        return
    if len(stage_of) != len(tasks):
        plain = next(t.task_key for t in tasks if t.stage is None)
        msg = f"task {plain!r} has no stage: in a staged job every task has one"
        raise ValueError(msg)
    if result_bytes is None or input_bytes is None:
        msg = "a staged job needs both max_result_bytes and max_combine_input_bytes"
        raise ValueError(msg)
    if result_bytes < 1 or input_bytes < result_bytes:
        msg = (
            "max_result_bytes must be at least 1 and max_combine_input_bytes at least "
            f"max_result_bytes; got {result_bytes} and {input_bytes}"
        )
        raise ValueError(msg)
    stages = sorted(set(stage_of.values()))
    top = stages[-1]
    if stages != list(range(top + 1)) or top > MAX_STAGE:
        msg = f"stages must run from 0 to at most {MAX_STAGE} without a gap; got {stages}"
        raise ValueError(msg)
    tops = sorted(key for key, stage in stage_of.items() if stage == top)
    if top < 1 or len(tops) != 1:
        msg = f"a staged job ends in one task at stage 1 or higher; stage {top} holds {tops}"
        raise ValueError(msg)
    used: Counter[str] = Counter()
    for task in tasks:
        stage = stage_of[task.task_key]
        if stage == 0:
            continue
        inputs = task.payload.get("inputs") if isinstance(task.payload, dict) else None
        if (
            not isinstance(inputs, list)
            or not inputs
            or not all(isinstance(k, str) for k in inputs)
        ):
            msg = (
                f"combine task {task.task_key!r} needs a payload whose inputs is a list "
                "of task keys"
            )
            raise ValueError(msg)
        for key in inputs:
            assert isinstance(key, str)  # checked above; narrows for mypy
            if key not in stage_of:
                msg = f"combine task {task.task_key!r} names input {key!r}, which is not in the job"
                raise ValueError(msg)
            if stage_of[key] != stage - 1:
                msg = (
                    f"combine task {task.task_key!r} at stage {stage} names input {key!r} "
                    f"of stage {stage_of[key]}; its inputs are of stage {stage - 1}"
                )
                raise ValueError(msg)
            used[key] += 1
        if len(inputs) * result_bytes > input_bytes:
            msg = (
                f"combine task {task.task_key!r} has {len(inputs)} inputs of up to "
                f"{result_bytes} bytes each, more than max_combine_input_bytes {input_bytes}"
            )
            raise ValueError(msg)
    for key, stage in stage_of.items():
        if stage < top and used[key] != 1:
            msg = (
                f"task {key!r} is an input of {used[key]} combine tasks; every task below the "
                "top is an input of exactly one"
            )
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Job:
    """A stored job. Its status is derived from its tasks, not stored (DEC-022)."""

    id: uuid.UUID
    kind: str
    idempotency_key: str | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class Task:
    """A stored task. ``attempt_count`` is its ownership generation (ADR-0003).

    ``result`` is meaningful only when ``state`` is ``SUCCEEDED``. A succeeded
    task's result may itself be JSON ``null``, which reads as ``None``; every
    other task has no result and also reads as ``None`` (DEC-030).
    """

    id: uuid.UUID
    job_id: uuid.UUID
    task_key: str
    state: TaskState
    payload: JsonValue
    result: JsonValue
    max_attempts: int
    attempt_count: int
    cancel_requested_at: datetime | None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None
    stage: int | None = None  # None for a plain job's task; 0 to 15 for a staged job's


@dataclass(frozen=True, slots=True)
class Attempt:
    """One execution of a task by one worker.

    ``attempt_number`` is the generation the attempt holds: attempt N was
    started when the task's ``attempt_count`` became N, and only it may write
    the task's outcome while that is still the current generation (ADR-0003).

    ``lease_expires_at`` and ``deadline_at`` are set for every attempt claimed
    since migration 0002, and only for those; ``revoked_reason`` is set exactly
    when ``state`` is ``REVOKED``.
    """

    id: uuid.UUID
    task_id: uuid.UUID
    attempt_number: int
    worker_id: str
    state: AttemptState
    failure_kind: FailureKind | None
    error_type: str | None
    error_message: str | None
    started_at: datetime
    finished_at: datetime | None
    lease_expires_at: datetime | None
    deadline_at: datetime | None
    revoked_reason: RevocationReason | None


@dataclass(frozen=True, slots=True)
class AttemptSucceeded:
    """The attempt finished its work; ``result`` becomes the task's result."""

    state: ClassVar[AttemptState] = AttemptState.SUCCEEDED
    result: JsonValue


@dataclass(frozen=True, slots=True)
class AttemptFailed:
    """The task handler raised; ``kind`` decides whether the task may retry (DEC-009)."""

    state: ClassVar[AttemptState] = AttemptState.FAILED
    kind: FailureKind
    error_type: str
    error_message: str | None = None

    @classmethod
    def from_exception(cls, exc: BaseException) -> "AttemptFailed":
        """Describe a handler exception, classified by ``classify_failure``.

        Shutdown and cancellation signals are not handler failures and raise
        ``TypeError``; unrecognised exceptions are ``UNCLASSIFIED``, never
        ``PERMANENT``.
        """
        error_type = f"{type(exc).__module__}.{type(exc).__qualname__}"
        return cls(classify_failure(exc), error_type, str(exc) or None)


@dataclass(frozen=True, slots=True)
class AttemptCancelled:
    """The worker stopped because cancellation was requested (DEC-020)."""

    state: ClassVar[AttemptState] = AttemptState.CANCELLED


type AttemptOutcome = AttemptSucceeded | AttemptFailed | AttemptCancelled


class JobStatus(StrEnum):
    """A job's status, derived from its tasks' states (DEC-022, DEC-031)."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


def derive_job_status(task_counts: Mapping[TaskState, int]) -> JobStatus:
    """Roll the number of tasks in each state up into the job's status.

    - ``QUEUED``: every task is queued (including tasks requeued for a retry) or
      blocked (a staged job's later stage, not started; DEC-078).
    - ``RUNNING``: some task is queued, blocked or running, and not every task is
      queued or blocked.
    - ``SUCCEEDED``: every task succeeded.
    - ``FAILED``: every task has finished and at least one failed.
    - ``CANCELLED``: every task has finished, none failed and at least one was cancelled.

    Missing states count as zero. Raises ``ValueError`` for a negative count or
    a job without tasks.
    """
    if any(n < 0 for n in task_counts.values()):
        msg = f"task counts must not be negative: {dict(task_counts)}"
        raise ValueError(msg)
    total = sum(task_counts.values())
    if total == 0:
        msg = "a job has at least one task"
        raise ValueError(msg)
    waiting = task_counts.get(TaskState.QUEUED, 0) + task_counts.get(TaskState.BLOCKED, 0)
    if waiting == total:
        return JobStatus.QUEUED
    if waiting or task_counts.get(TaskState.RUNNING, 0):
        return JobStatus.RUNNING
    if task_counts.get(TaskState.FAILED, 0):
        return JobStatus.FAILED
    if task_counts.get(TaskState.CANCELLED, 0):
        return JobStatus.CANCELLED
    return JobStatus.SUCCEEDED


@dataclass(frozen=True, slots=True)
class JobProgress:
    """A job's derived status and how many of its tasks are in each state."""

    job_id: uuid.UUID
    status: JobStatus
    task_counts: Mapping[TaskState, int]


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
