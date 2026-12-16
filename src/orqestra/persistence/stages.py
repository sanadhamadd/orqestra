"""The stage barrier: how a staged task's terminal write moves its job's stages (DEC-080).

A staged job's tasks are counted, per stage, in ``job_stages``. Every transaction that
moves a staged task to a terminal state (a completion, a revocation or a direct
cancellation) calls ``open_barrier`` before that write and ``finish_in_stage`` last.
``finish_in_stage`` counts the task, then:

- when the task succeeded and its stage is now complete, all succeeded, it releases
  the next stage's blocked tasks to ``queued``; unless a task of that stage was already
  cancelled, in which case that stage can never complete, so its blocked tasks are
  cancelled instead (release-or-cancel);
- when the task failed or was cancelled, it cancels the blocked tasks of every stage
  above, stage by stage. The task's siblings in its own stage are left to finish.

The lock order. Rows of a job rank by stage; within a stage its task rows come first,
by ``task_key``, and its counter row last. Every transaction takes its locks in
increasing rank: the finishing task (and its attempt) first, then its stage's counter,
then the next stage's blocked tasks and counter, and so on upward. A direct
cancellation of blocked task k holds k before its counter, so a release of k's stage,
which locks the stage's tasks before its counter, waits for k rather than closing a
cycle. Only blocked tasks are locked in bulk, and a stage holds blocked tasks or
released ones, never both, so a bulk lock never meets a running task's completion.

The counter is locked as late as the caller allows (after the attempt update and the
usage closure), to keep this hot row's hold short. A wait for it past the session's
``lock_timeout`` fails the whole transaction with ``55P03``, which every supervisor path
retries (DEC-050), so nothing is counted twice.
"""

import logging
import uuid

from orqestra.domain.jobs import Task
from orqestra.domain.states import TERMINAL_TASK_STATES, TaskState
from orqestra.persistence._shared import Cursor

logger = logging.getLogger(__name__)

# The guard trigger of migration 0007 lets a staged task reach a terminal state only
# in a transaction that set this; SET LOCAL ends with the transaction.
_OPEN_BARRIER = "SET LOCAL orqestra.stage_barrier = 'on'"
# Takes the counter's row lock and counts in one statement.
_COUNT = (
    "UPDATE job_stages SET finished = finished + %s, succeeded = succeeded + %s "
    "WHERE job_id = %s AND stage = %s RETURNING task_count, succeeded, finished"
)
# With ORDER BY, rows are locked in task_key order; a row cancelled while this
# statement waited for it is re-checked and dropped.
_LOCK_BLOCKED = (
    "SELECT id FROM tasks WHERE job_id = %s AND stage = %s AND state = 'blocked' "
    "ORDER BY task_key FOR UPDATE"
)
_LOCK_COUNTER = "SELECT finished FROM job_stages WHERE job_id = %s AND stage = %s FOR UPDATE"
# One statement, so the tasks' available_at and the stage's released_at are one instant.
_RELEASE = (
    "WITH released AS (UPDATE tasks SET state = 'queued', available_at = statement_timestamp(), "
    "updated_at = statement_timestamp() WHERE id = ANY(%s) RETURNING id) "
    "UPDATE job_stages SET released_at = statement_timestamp() "
    "WHERE job_id = %s AND stage = %s"
)
# Exactly the columns a direct cancellation of a queued task writes (lifecycle's
# _CANCEL_QUEUED_TASK): the engine itself requests a cascade's cancellations.
_CANCEL_TASKS = (
    "UPDATE tasks SET state = 'cancelled', cancel_requested_at = statement_timestamp(), "
    "finished_at = statement_timestamp(), updated_at = statement_timestamp() "
    "WHERE id = ANY(%s)"
)
_TOP_STAGE = "SELECT max(stage) FROM job_stages WHERE job_id = %s"


def result_size(value: str) -> str:
    """The SQL for a result's size in bytes, the one measure ``max_result_bytes`` bounds.

    ``value`` is a SQL expression: a stored ``tasks.result`` or a ``%s`` parameter. Both
    are measured as their ``jsonb`` text, which PostgreSQL normalises (key order,
    spacing), so a result measured before it is written and the same result stored
    always agree.
    """
    return f"octet_length(({value})::jsonb::text)"


def needs_barrier(task: Task, new_state: TaskState) -> bool:
    """Whether ``task``'s move to ``new_state`` must pass through the barrier."""
    return task.stage is not None and new_state in TERMINAL_TASK_STATES


def open_barrier(cur: Cursor) -> None:
    """Let this transaction move staged tasks to terminal states; call before the write."""
    cur.execute(_OPEN_BARRIER)


def finish_in_stage(cur: Cursor, task: Task, new_state: TaskState) -> None:
    """Count ``task``'s terminal move in its stage, then release or cancel the stages above.

    Call last in the transaction that wrote ``new_state``, after ``open_barrier``.
    """
    stage = task.stage
    if stage is None or new_state not in TERMINAL_TASK_STATES:  # pragma: no cover - callers
        msg = f"task {task.id} moving to {new_state.value!r} does not pass the stage barrier"
        raise ValueError(msg)
    succeeded = new_state is TaskState.SUCCEEDED
    task_count, done, finished = _count(cur, task.job_id, stage, 1, 1 if succeeded else 0)
    top = _top_stage(cur, task.job_id)
    if not succeeded:
        _cascade(cur, task.job_id, stage, top)
    elif finished == task_count == done and stage < top:
        _release_or_cancel(cur, task.job_id, stage + 1, top)


def _count(
    cur: Cursor, job_id: uuid.UUID, stage: int, finished: int, succeeded: int
) -> tuple[int, int, int]:
    row = cur.execute(_COUNT, (finished, succeeded, job_id, stage)).fetchone()
    if row is None:
        msg = f"invariant violated: job {job_id} has no counter for stage {stage}"
        raise RuntimeError(msg)
    task_count, done, total = row
    return int(task_count), int(done), int(total)


def _top_stage(cur: Cursor, job_id: uuid.UUID) -> int:
    row = cur.execute(_TOP_STAGE, (job_id,)).fetchone()
    if row is None or row[0] is None:
        msg = f"invariant violated: staged job {job_id} has no stage counters"
        raise RuntimeError(msg)
    return int(row[0])


def _lock_blocked(cur: Cursor, job_id: uuid.UUID, stage: int) -> list[uuid.UUID]:
    return [row[0] for row in cur.execute(_LOCK_BLOCKED, (job_id, stage)).fetchall()]


def _release_or_cancel(cur: Cursor, job_id: uuid.UUID, stage: int, top: int) -> None:
    """Release ``stage``'s blocked tasks, or cancel them if one of its tasks was cancelled."""
    blocked = _lock_blocked(cur, job_id, stage)
    row = cur.execute(_LOCK_COUNTER, (job_id, stage)).fetchone()
    if row is None:
        msg = f"invariant violated: job {job_id} has no counter for stage {stage}"
        raise RuntimeError(msg)
    if row[0] == 0:
        cur.execute(_RELEASE, (blocked, job_id, stage))
        logger.info(
            "stage released",
            extra={"job_id": str(job_id), "stage": stage, "tasks": len(blocked)},
        )
        return
    _cancel(cur, job_id, stage, blocked)
    _cascade(cur, job_id, stage, top)


def _cascade(cur: Cursor, job_id: uuid.UUID, stage: int, top: int) -> None:
    """Cancel the blocked tasks of every stage above ``stage``, in increasing order."""
    # Every stage up to the top, even past one with nothing left blocked: a direct
    # cancellation may have emptied one stage and not yet reached those above it.
    for higher in range(stage + 1, top + 1):
        _cancel(cur, job_id, higher, _lock_blocked(cur, job_id, higher))


def _cancel(cur: Cursor, job_id: uuid.UUID, stage: int, blocked: list[uuid.UUID]) -> None:
    if not blocked:
        return
    cancelled = cur.execute(_CANCEL_TASKS, (blocked,)).rowcount  # what was written
    _count(cur, job_id, stage, cancelled, 0)
    logger.warning(
        "stage cancelled",
        extra={"job_id": str(job_id), "stage": stage, "tasks": cancelled},
    )


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
