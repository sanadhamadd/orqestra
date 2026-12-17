"""Transactional job submission, job and task reads, and derived job progress.

``submit_job`` inserts a job and all of its tasks in one short READ COMMITTED
transaction that it owns: either everything is stored or nothing is. A staged job's
transaction also writes its ``staged_jobs`` row and one ``job_stages`` row per stage;
its stage 0 tasks are queued and its later stages blocked (DEC-078, DEC-079). It
refuses to run inside a transaction the caller already opened, because its
atomicity and idempotency depend on committing on its own. A closed or broken
connection is left to psycopg, which reports it as a connection error.

Idempotency (DEC-025): ``jobs.idempotency_key`` is unique. The job insert uses
``ON CONFLICT ... DO NOTHING``, so a concurrent submission with the same key
waits for the first to commit or roll back instead of creating a second job.
When the key is taken, the stored job and tasks are compared with the request
in SQL, using PostgreSQL ``jsonb`` equality for payloads and comparing each task's
stage and the job's size bounds: an identical request
returns the existing job unchanged, a different one raises
``IdempotencyConflictError``. Submission columns are never updated, so the
stored rows are the original request.

Reads are single statements, except ``get_job_stages`` and ``get_job_result``: each
reads the job, its task counts, its stages and (for the result) its top task in one
REPEATABLE READ, READ ONLY transaction of its own, so the figures are one state of the
job. On a connection that is not in autocommit mode,
psycopg opens an implicit transaction for them that the caller must end; until
then ``submit_job`` refuses that connection.

Every function reads rows through its own tuple-row cursor, so the
connection's row factory does not matter.

Job progress is derived from task states in one statement; no job state is
stored (DEC-022, DEC-031).
"""

import logging
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from orqestra.domain.errors import OrqestraError
from orqestra.domain.jobs import (
    Job,
    JobProgress,
    JobStatus,
    JobSubmission,
    JsonValue,
    Task,
    derive_job_status,
)
from orqestra.domain.states import TaskState
from orqestra.persistence._shared import (
    TASK_COLUMNS,
    Conn,
    Cursor,
    owned_transaction,
    task_from_row,
    tuple_cursor,
)
from orqestra.persistence.routing_policies import insert_routing_policy, same_stored_policy

logger = logging.getLogger(__name__)

_INSERT_JOB = """
INSERT INTO jobs (id, kind, idempotency_key) VALUES (%s, %s, %s)
ON CONFLICT ON CONSTRAINT jobs_idempotency_key_unique DO NOTHING
RETURNING created_at
"""

# A plain job sends the statement it sent before 0007, so its tasks take the column
# defaults (a NULL stage, 'queued') and it still runs on a schema from before 0007.
_INSERT_PLAIN_TASKS = """
INSERT INTO tasks (id, job_id, task_key, payload, max_attempts)
SELECT t.id, %s, t.task_key, t.payload, t.max_attempts
FROM unnest(%s::uuid[], %s::text[], %s::jsonb[], %s::integer[])
    AS t (id, task_key, payload, max_attempts)
"""

# A staged job's tasks carry their stage; those above stage 0 start 'blocked'.
_INSERT_STAGED_TASKS = """
INSERT INTO tasks (id, job_id, task_key, payload, max_attempts, stage, state)
SELECT t.id, %s, t.task_key, t.payload, t.max_attempts, t.stage,
       CASE WHEN t.stage > 0 THEN 'blocked' ELSE 'queued' END
FROM unnest(%s::uuid[], %s::text[], %s::jsonb[], %s::integer[], %s::smallint[])
    AS t (id, task_key, payload, max_attempts, stage)
"""

_INSERT_STAGED_JOB = """
INSERT INTO staged_jobs (job_id, max_result_bytes, max_combine_input_bytes) VALUES (%s, %s, %s)
"""

_INSERT_JOB_STAGES = """
INSERT INTO job_stages (job_id, stage, task_count)
SELECT %s, s.stage, s.task_count FROM unnest(%s::smallint[], %s::integer[]) AS s (stage, task_count)
"""

# A plain job's replay sends a statement with nothing from 0007 in it, so a plain job
# still replays on a schema from before 0007, as its insert does. A stored task's stage
# is read through to_jsonb(t), which has no 'stage' key before 0007 and a JSON null for
# a plain task after it: a stored job with any staged task is a different job, so a plain
# request never replays a staged job. Task keys are unique, so the equal counts make every
# stored task one of the requested ones.
_FIND_PLAIN_BY_KEY = """
SELECT j.id, j.kind, j.idempotency_key, j.created_at,
       j.kind = %(kind)s
       AND (SELECT count(*) FROM tasks WHERE job_id = j.id) = %(task_count)s
       AND NOT EXISTS (
           SELECT FROM unnest(%(task_keys)s::text[], %(payloads)s::jsonb[],
                              %(max_attempts)s::integer[]) AS r (task_key, payload, max_attempts)
           LEFT JOIN tasks t ON t.job_id = j.id AND t.task_key = r.task_key
           WHERE t.id IS NULL OR t.payload <> r.payload OR t.max_attempts <> r.max_attempts
                 OR coalesce(jsonb_typeof(to_jsonb(t) -> 'stage'), 'null') <> 'null'
       )
FROM jobs j
WHERE j.idempotency_key = %(key)s
"""

# The existing job for a key, and whether its stored content equals the
# request. Task keys are unique on both sides, so equal counts plus a match for
# every requested key make the two task sets identical.
_FIND_BY_KEY = """
SELECT j.id, j.kind, j.idempotency_key, j.created_at,
       j.kind = %(kind)s
       AND s.max_result_bytes IS NOT DISTINCT FROM %(max_result_bytes)s::integer
       AND s.max_combine_input_bytes IS NOT DISTINCT FROM %(max_combine_input_bytes)s::integer
       AND (SELECT count(*) FROM tasks WHERE job_id = j.id) = %(task_count)s
       AND NOT EXISTS (
           SELECT FROM unnest(%(task_keys)s::text[], %(payloads)s::jsonb[],
                              %(max_attempts)s::integer[], %(stages)s::smallint[])
               AS r (task_key, payload, max_attempts, stage)
           LEFT JOIN tasks t ON t.job_id = j.id AND t.task_key = r.task_key
           WHERE t.id IS NULL OR t.payload <> r.payload OR t.max_attempts <> r.max_attempts
                 OR t.stage IS DISTINCT FROM r.stage
       )
FROM jobs j LEFT JOIN staged_jobs s ON s.job_id = j.id
WHERE j.idempotency_key = %(key)s
"""

_JOB_COLUMNS = "id, kind, idempotency_key, created_at"

# One row per task state present; a job without tasks yields one row with a
# NULL state and a zero count, and a missing job yields no rows.
_TASK_COUNTS = """
SELECT t.state, count(t.id)
FROM jobs j LEFT JOIN tasks t ON t.job_id = j.id
WHERE j.id = %s
GROUP BY t.state
"""


class IdempotencyConflictError(OrqestraError):
    """An idempotency key was reused for a submission with different content."""

    def __init__(self, idempotency_key: str, job_id: uuid.UUID) -> None:
        super().__init__(f"idempotency key is already used by job {job_id} with different content")
        self.idempotency_key = idempotency_key
        self.job_id = job_id


@dataclass(frozen=True, slots=True)
class SubmissionResult:
    """The submitted job; ``created`` is false when an earlier identical one was returned."""

    job: Job
    created: bool


def submit_job(conn: Conn, submission: JobSubmission) -> SubmissionResult:
    """Store a job and all of its tasks atomically, or return the identical earlier job.

    Raises ``IdempotencyConflictError`` when the key belongs to a job with
    different content, and ``RuntimeError`` when ``conn`` is already inside a
    transaction. Database and connection errors, including the schema's named constraint
    violations, propagate after the whole submission has been rolled back.

    A staged job's plan was checked when its ``JobSubmission`` was built (DEC-079); the
    schema's constraints check it again here, in the same transaction.

    A routing policy is stored with ``insert_routing_policy`` in the same transaction,
    so a job never exists without the policy it was submitted with (DEC-085). A job
    without one sends exactly the statements it sent before migration 0008, and no
    statement names ``job_routing_policies``. A replay compares the policies by
    ``jsonb`` equality (``same_stored_policy``) once the rest of the content is equal:
    a different policy, or a policy on one side only, is ``IdempotencyConflictError``.
    That comparison runs only when the key is already taken. A replay with a policy
    needs the 0008 schema. A replay without one first asks whether
    ``job_routing_policies`` exists (``to_regclass``, which names no relation the
    parser must find): a schema from before 0008 can hold no stored policy, so a
    plain replay still works there, as the old-schema tests require.

    Shared data follows the same rules (PLAN-P1b 2.2). It is stored with
    ``insert_shared_data`` in the job's transaction; above the schema's size bound that
    raises ``SharedDataTooLargeError`` (``orqestra.persistence.shared_data``) and the
    whole submission is rolled back. A job without shared data sends no statement
    naming ``job_shared_data`` on its insert path. A replay compares shared data by
    ``jsonb`` equality (``same_shared_data``) after the policy: a different object, or
    shared data on one side only, is ``IdempotencyConflictError``. A replay with shared
    data needs the 0009 schema; one without it learns from the same table check whether
    ``job_shared_data`` exists.
    """
    job_id = uuid.uuid4()
    key = submission.idempotency_key
    task_keys = [task.task_key for task in submission.tasks]
    payloads = [Jsonb(task.payload) for task in submission.tasks]
    max_attempts = [task.max_attempts for task in submission.tasks]
    stages = [task.stage for task in submission.tasks]
    widths = Counter(stage for stage in stages if stage is not None)
    with owned_transaction(conn, "submit_job") as cur:
        inserted = cur.execute(_INSERT_JOB, (job_id, submission.kind, key)).fetchone()
        if inserted is not None:
            task_ids = [uuid.uuid4() for _ in task_keys]
            if not widths:
                cur.execute(
                    _INSERT_PLAIN_TASKS, (job_id, task_ids, task_keys, payloads, max_attempts)
                )
            else:
                cur.execute(
                    _INSERT_STAGED_TASKS,
                    (job_id, task_ids, task_keys, payloads, max_attempts, stages),
                )
                cur.execute(
                    _INSERT_STAGED_JOB,
                    (job_id, submission.max_result_bytes, submission.max_combine_input_bytes),
                )
                ordered = sorted(widths)
                cur.execute(_INSERT_JOB_STAGES, (job_id, ordered, [widths[s] for s in ordered]))
            if submission.routing_policy is not None:
                insert_routing_policy(cur, job_id, submission.routing_policy)
            if submission.shared is not None:
                # Imported here: orqestra.persistence.shared_data builds its job read from
                # this module's _JOB_COLUMNS, so a module-level import would be circular.
                from orqestra.persistence.shared_data import insert_shared_data

                insert_shared_data(cur, job_id, submission.shared)
            result = SubmissionResult(Job(job_id, submission.kind, key, inserted[0]), True)
        else:
            params: dict[str, object] = {
                "key": key,
                "kind": submission.kind,
                "task_count": len(task_keys),
                "task_keys": task_keys,
                "payloads": payloads,
                "max_attempts": max_attempts,
            }
            if widths:
                params["stages"] = stages
                params["max_result_bytes"] = submission.max_result_bytes
                params["max_combine_input_bytes"] = submission.max_combine_input_bytes
            row = cur.execute(_FIND_BY_KEY if widths else _FIND_PLAIN_BY_KEY, params).fetchone()
            # A conflict means a committed job holds the key, and jobs with
            # tasks cannot be deleted, so READ COMMITTED always sees it here.
            if row is None or key is None:  # pragma: no cover - see above
                msg = "idempotency key conflict reported, but no job holds the key"
                raise RuntimeError(msg)
            *columns, same_content = row
            existing = Job(*columns)
            if not same_content or not _same_extras(cur, existing.id, submission):
                raise IdempotencyConflictError(key, existing.id)
            result = SubmissionResult(existing, False)
    logger.info(
        "job submitted" if result.created else "job submission replayed",
        extra={"job_id": str(result.job.id)},
    )
    return result


# The tables' existence, by name only: a schema from before 0008 has neither, and one
# at 0008 has no job_shared_data. to_regclass names no relation the parser must find.
_HAS_EXTRA_TABLES = (
    "SELECT to_regclass('job_routing_policies') IS NOT NULL,"
    " to_regclass('job_shared_data') IS NOT NULL"
)


def _same_extras(cur: Cursor, job_id: uuid.UUID, submission: JobSubmission) -> bool:
    """Whether a replay's policy and shared data equal the stored ones (``jsonb`` equality).

    A side the request lacks is compared only if its table exists: without the table,
    nothing of that kind can be stored, so the two agree. The table check is one
    statement, sent whenever the request lacks either (a replay with a policy but no
    shared data must not name ``job_shared_data`` on a schema at 0008).
    """
    policy, shared = submission.routing_policy, submission.shared
    has_policies = has_shared = True
    if policy is None or shared is None:
        row = cur.execute(_HAS_EXTRA_TABLES).fetchone()
        has_policies, has_shared = (False, False) if row is None else (bool(row[0]), bool(row[1]))
    if (policy is not None or has_policies) and not same_stored_policy(cur, job_id, policy):
        return False
    if shared is None and not has_shared:
        return True
    from orqestra.persistence.shared_data import same_shared_data  # circular at module level

    return same_shared_data(cur, job_id, shared)


def get_job(conn: Conn, job_id: uuid.UUID) -> Job | None:
    """Return the job with ``job_id``, or ``None``."""
    with tuple_cursor(conn) as cur:
        row = cur.execute(f"SELECT {_JOB_COLUMNS} FROM jobs WHERE id = %s", (job_id,)).fetchone()
    return None if row is None else Job(*row)


def get_task(conn: Conn, task_id: uuid.UUID) -> Task | None:
    """Return the task with ``task_id``, or ``None``."""
    with tuple_cursor(conn) as cur:
        row = cur.execute(f"SELECT {TASK_COLUMNS} FROM tasks WHERE id = %s", (task_id,)).fetchone()
    return None if row is None else task_from_row(row)


def list_tasks(conn: Conn, job_id: uuid.UUID) -> tuple[Task, ...]:
    """Return a job's tasks ordered by ``task_key``; empty if the job does not exist.

    Keys are compared by code point (``COLLATE "C"``), the same order as
    Python's ``sorted``, so the order does not depend on the database locale.
    """
    with tuple_cursor(conn) as cur:
        rows = cur.execute(
            f'SELECT {TASK_COLUMNS} FROM tasks WHERE job_id = %s ORDER BY task_key COLLATE "C"',
            (job_id,),
        ).fetchall()
    return tuple(task_from_row(row) for row in rows)


def get_job_progress(conn: Conn, job_id: uuid.UUID) -> JobProgress | None:
    """Return the job's derived status and task counts per state, or ``None``.

    The counts come from one statement, so they are a consistent snapshot.
    Raises ``ValueError`` for a job without tasks, which ``submit_job`` never
    creates.
    """
    with tuple_cursor(conn) as cur:
        rows = cur.execute(_TASK_COUNTS, (job_id,)).fetchall()
    if not rows:
        return None
    counts = dict.fromkeys(TaskState, 0)
    for state, count in rows:
        if state is not None:
            counts[TaskState(state)] = int(count)
    return JobProgress(job_id, derive_job_status(counts), MappingProxyType(counts))


_SET_SNAPSHOT = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
_JOB_AND_CLOCK = f"SELECT {_JOB_COLUMNS}, statement_timestamp() FROM jobs WHERE id = %s"
_STAGES = """
SELECT stage, task_count, succeeded, finished, released_at
FROM job_stages WHERE job_id = %s ORDER BY stage
"""
# A staged job's top stage holds a single task, so this names it (DEC-079).
_TOP_RESULT = """
SELECT result FROM tasks
WHERE job_id = %s AND stage = (SELECT max(stage) FROM job_stages WHERE job_id = %s)
"""


@dataclass(frozen=True, slots=True)
class StageProgress:
    """One stage of a staged job: its tasks, how many succeeded and finished, its release.

    ``released_at`` is ``None`` while a combine stage waits for the stage below;
    stage 0 is never released, since its tasks are queued at submission (DEC-079).
    """

    stage: int
    task_count: int
    succeeded: int
    finished: int
    released_at: datetime | None


@dataclass(frozen=True, slots=True)
class JobRead:
    """A job, its progress and its stages, read in one snapshot at ``observed_at``.

    ``stages`` is empty for a plain job. ``result`` is the top task's result, read only
    by ``get_job_result`` and only once the job has succeeded; ``None`` otherwise.
    """

    job: Job
    observed_at: datetime
    progress: JobProgress
    stages: tuple[StageProgress, ...]
    result: JsonValue | None = None

    @property
    def staged(self) -> bool:
        return bool(self.stages)


def get_job_stages(conn: Conn, job_id: uuid.UUID) -> JobRead | None:
    """The job, its task counts and its stages from one snapshot, or ``None``.

    Raises ``ValueError`` for a job without tasks and ``RuntimeError`` if ``conn``
    is already inside a transaction.
    """
    return _read_job(conn, job_id, with_result=False)


def get_job_result(conn: Conn, job_id: uuid.UUID) -> JobRead | None:
    """As ``get_job_stages``, with the top task's result once a staged job has succeeded.

    The result is read in the same snapshot as the status, so a job reported as
    succeeded always comes with its answer.
    """
    return _read_job(conn, job_id, with_result=True)


def _read_job(conn: Conn, job_id: uuid.UUID, *, with_result: bool) -> JobRead | None:
    status = conn.info.transaction_status
    if status is not TransactionStatus.IDLE:
        msg = (
            "a job read runs its own transaction; call it outside any open "
            f"transaction (connection status: {status.name})"
        )
        raise RuntimeError(msg)
    with conn.transaction(), tuple_cursor(conn) as cur:
        cur.execute(_SET_SNAPSHOT)
        row = cur.execute(_JOB_AND_CLOCK, (job_id,)).fetchone()
        if row is None:
            return None
        *columns, observed_at = row
        job = Job(*columns)
        progress = _progress(cur, job_id)
        stages = tuple(
            StageProgress(int(stage), int(count), int(succeeded), int(finished), released)
            for stage, count, succeeded, finished, released in cur.execute(
                _STAGES, (job_id,)
            ).fetchall()
        )
        result: JsonValue | None = None
        if with_result and stages and progress.status is JobStatus.SUCCEEDED:
            (result,) = cur.execute(_TOP_RESULT, (job_id, job_id)).fetchone() or (None,)
    return JobRead(job, observed_at, progress, stages, result)


def _progress(cur: Cursor, job_id: uuid.UUID) -> JobProgress:
    counts = dict.fromkeys(TaskState, 0)
    for state, count in cur.execute(_TASK_COUNTS, (job_id,)).fetchall():
        if state is not None:
            counts[TaskState(state)] = int(count)
    if not any(counts.values()):
        msg = f"job {job_id} has no tasks"
        raise ValueError(msg)
    return JobProgress(job_id, derive_job_status(counts), MappingProxyType(counts))


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
