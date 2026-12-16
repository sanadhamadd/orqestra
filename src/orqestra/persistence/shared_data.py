"""A job's shared data (migration 0009), stored once with the job and never changed.

Part of shared job data (PLAN-P1b part A, P1b-2). ``job_shared_data`` holds at
most one JSON object per job, append-only. Its size is PostgreSQL's measure,
the stage barrier's ``orqestra.persistence.stages.result_size("data")``, kept in
the generated column ``size_bytes`` and bounded by the schema's CHECK at
``MAX_SHARED_DATA_BYTES``. Nothing here measures it again in Python.

- ``insert_shared_data`` writes on the caller's cursor and opens no transaction,
  so ``submit_job`` can write the data in the job's own transaction. It is called
  only for a job that has shared data: a job without any sends no statement that
  names the table, so plain submissions send exactly what they sent before
  (AUDIT-P1b R3). Over the bound it raises ``SharedDataTooLargeError`` and the
  caller's transaction is left failed, so it rolls back and nothing is stored.
  A second row for a job is a unique violation, and a row without its job a
  foreign-key violation, raised as PostgreSQL raises them.
- ``same_shared_data`` compares by ``jsonb`` equality on the caller's cursor, for
  an idempotent resubmission (DEC-025). Key order and whitespace do not matter,
  and a missing object on one side is a difference. It is meant for the replay
  path only, which runs when the key is already taken, and it needs a schema
  with this migration, as the replay already does for ``staged_jobs``.
- ``read_job_for_attempt`` is the job read a worker makes at a claim: ``get_job``'s
  statement with a ``LEFT JOIN`` for ``size_bytes``, so it gives the job and its
  shared data's size, or ``None`` for none, in one statement, and a plain job costs
  no extra round trip (AUDIT-P1b R1). ``get_job`` itself is unchanged.
- ``read_shared_text`` reads one job's text, or ``None``, in one statement. The
  worker parses the text afresh for every attempt. The text is ``data::text``,
  which psycopg's own ``jsonb`` loader also parses, so a value reads back the
  same through either path.

Nothing here logs, and no error quotes the data.
"""

import json
import uuid
from collections.abc import Mapping

from psycopg import errors

from orqestra.domain.errors import PermanentError
from orqestra.domain.jobs import Job, JsonValue
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES, check_shared_data
from orqestra.persistence._shared import Conn, Cursor, tuple_cursor
from orqestra.persistence.jobs import _JOB_COLUMNS

SIZE_CONSTRAINT = "job_shared_data_size"

_INSERT = "INSERT INTO job_shared_data (job_id, data) VALUES (%s, %s::jsonb)"
_SAME = "SELECT data = %s::jsonb FROM job_shared_data WHERE job_id = %s"
_READ = "SELECT data::text FROM job_shared_data WHERE job_id = %s"
# get_job's statement, with the shared data's size beside it (AUDIT-P1b R1).
_READ_JOB = (
    f"SELECT {_JOB_COLUMNS}, s.size_bytes FROM jobs "
    "LEFT JOIN job_shared_data s ON s.job_id = jobs.id WHERE jobs.id = %s"
)


class SharedDataTooLargeError(PermanentError, ValueError):
    """A job's shared data is larger than the schema's bound; nothing was stored."""

    def __init__(self, size_limit: int = MAX_SHARED_DATA_BYTES) -> None:
        super().__init__(
            f"shared data is larger than {size_limit} bytes, measured as PostgreSQL "
            "renders the stored jsonb"
        )
        self.size_limit = size_limit


def _text(data: Mapping[str, JsonValue]) -> str:
    checked = check_shared_data(data)
    return json.dumps(checked, ensure_ascii=False, allow_nan=False)


def insert_shared_data(cur: Cursor, job_id: uuid.UUID, data: Mapping[str, JsonValue]) -> None:
    """Store ``data`` for ``job_id`` on ``cur``, inside the caller's transaction."""
    text = _text(data)
    try:
        cur.execute(_INSERT, (job_id, text))
    except errors.CheckViolation as exc:
        if exc.diag.constraint_name == SIZE_CONSTRAINT:
            raise SharedDataTooLargeError from exc
        raise


def same_shared_data(cur: Cursor, job_id: uuid.UUID, data: Mapping[str, JsonValue] | None) -> bool:
    """Whether ``job_id``'s stored data equals ``data`` as ``jsonb``; ``None`` means none.

    True when both are absent, or both present and equal; false otherwise. ``jsonb``
    equality ignores key order and numeric form, so ``1`` and ``1.0`` are the same. On a
    replay that matches, the stored value stands and ``data`` is not written.
    """
    text = None if data is None else _text(data)
    row = cur.execute(_SAME, (text, job_id)).fetchone()
    if row is None:
        return data is None
    return data is not None and row[0] is True


def read_job_for_attempt(conn: Conn, job_id: uuid.UUID) -> tuple[Job, int | None] | None:
    """The job with ``job_id`` and its shared data's size in bytes, or ``None`` for no job.

    The size is ``None`` when the job has no shared data. One statement, so a plain
    job costs what ``get_job`` costs.
    """
    with tuple_cursor(conn) as cur:
        row = cur.execute(_READ_JOB, (job_id,)).fetchone()
    if row is None:
        return None
    *job, size = row
    return Job(*job), None if size is None else int(size)


def read_shared_text(conn: Conn, job_id: uuid.UUID) -> str | None:
    """``job_id``'s shared data as its stored ``jsonb`` text, or ``None`` if it has none."""
    with tuple_cursor(conn) as cur:
        row = cur.execute(_READ, (job_id,)).fetchone()
    return None if row is None else str(row[0])


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
