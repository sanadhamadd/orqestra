"""A job's shared data in PostgreSQL: the size bound, append-only rows, replay, the reads."""

import json
import uuid
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.rows import TupleRow

from orqestra.domain.jobs import JobSubmission, JsonValue, TaskSpec
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.persistence.jobs import get_job, submit_job
from orqestra.persistence.shared_data import (
    SIZE_CONSTRAINT,
    SharedDataTooLargeError,
    insert_shared_data,
    read_job_for_attempt,
    read_shared_text,
    same_shared_data,
)
from orqestra.persistence.stages import result_size

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]
KIND = "shared-data"
# '{"s": "' and '"}' around the string, as jsonb renders an object of one string.
ENVELOPE = len('{"s": ""}')


def new_job(db: Conn) -> uuid.UUID:
    return submit_job(db, JobSubmission(KIND, (TaskSpec("t", {}, 3),))).job.id


@pytest.fixture
def job(db: Conn) -> uuid.UUID:
    return new_job(db)


def insert(db: Conn, job_id: uuid.UUID, data: Any) -> None:
    with db.transaction(), db.cursor() as cur:
        insert_shared_data(cur, job_id, data)


def same(db: Conn, job_id: uuid.UUID, data: Any) -> bool:
    with db.transaction(), db.cursor() as cur:
        return same_shared_data(cur, job_id, data)


def rows(db: Conn) -> int:
    row = db.execute("SELECT count(*) FROM job_shared_data").fetchone()
    assert row is not None
    return int(row[0])


def size_of(db: Conn, job_id: uuid.UUID) -> int | None:
    """The size the worker's job read gives: ``read_job_for_attempt``'s second value."""
    read = read_job_for_attempt(db, job_id)
    assert read is not None
    return read[1]


def sized(total: int) -> dict[str, JsonValue]:
    """An object whose jsonb rendering is exactly ``total`` bytes."""
    return {"s": "x" * (total - ENVELOPE)}


# --- the bound, measured as PostgreSQL renders the stored jsonb ---


def test_exactly_the_bound_is_stored_and_one_byte_more_is_refused(db: Conn) -> None:
    at, over = new_job(db), new_job(db)
    insert(db, at, sized(MAX_SHARED_DATA_BYTES))
    stored = read_shared_text(db, at)
    assert stored is not None
    assert size_of(db, at) == MAX_SHARED_DATA_BYTES == len(stored.encode())
    with pytest.raises(SharedDataTooLargeError) as raised:
        insert(db, over, sized(MAX_SHARED_DATA_BYTES + 1))
    assert raised.value.size_limit == MAX_SHARED_DATA_BYTES
    cause = raised.value.__cause__
    assert isinstance(cause, errors.CheckViolation)
    assert cause.diag.constraint_name == SIZE_CONSTRAINT
    assert read_shared_text(db, over) is None
    assert rows(db) == 1


def test_the_bound_counts_utf8_bytes_not_characters(db: Conn) -> None:
    # "é" is two bytes: half as many of them fill the bound.
    job_id = new_job(db)
    with pytest.raises(SharedDataTooLargeError):
        insert(db, job_id, {"s": "é" * ((MAX_SHARED_DATA_BYTES - ENVELOPE) // 2 + 1)})
    insert(db, job_id, {"s": "é" * ((MAX_SHARED_DATA_BYTES - ENVELOPE) // 2)})


def test_the_too_large_error_quotes_no_data(db: Conn, job: uuid.UUID) -> None:
    secret = "SECRET-" + "y" * MAX_SHARED_DATA_BYTES
    with pytest.raises(SharedDataTooLargeError) as raised:
        insert(db, job, {"s": secret})
    assert "SECRET" not in str(raised.value)


# --- the row's shape and its immutability ---


def test_only_an_object_is_stored(db: Conn, job: uuid.UUID) -> None:
    with pytest.raises(TypeError):
        insert(db, job, [1, 2])  # refused before any statement
    with pytest.raises(errors.CheckViolation) as raised, db.transaction():
        db.execute("INSERT INTO job_shared_data (job_id, data) VALUES (%s, '[1]'::jsonb)", (job,))
    assert raised.value.diag.constraint_name == "job_shared_data_is_object"


def test_null_data_and_a_null_time_are_refused(db: Conn, job: uuid.UUID) -> None:
    # A NULL passes both CHECKs, and the job read would then report the job as having no
    # shared data: only NOT NULL keeps a row from meaning "absent".
    with pytest.raises(errors.NotNullViolation) as raised, db.transaction():
        db.execute("INSERT INTO job_shared_data (job_id, data) VALUES (%s, NULL)", (job,))
    assert raised.value.diag.column_name == "data"
    with pytest.raises(errors.NotNullViolation) as raised, db.transaction():
        db.execute(
            "INSERT INTO job_shared_data (job_id, data, recorded_at) VALUES (%s, '{}', NULL)",
            (job,),
        )
    assert raised.value.diag.column_name == "recorded_at"
    assert rows(db) == 0


def test_one_row_per_job_and_only_for_a_job_that_exists(db: Conn, job: uuid.UUID) -> None:
    insert(db, job, {"a": 1})
    with pytest.raises(errors.UniqueViolation):
        insert(db, job, {"a": 1})
    with pytest.raises(errors.ForeignKeyViolation):
        insert(db, uuid.uuid4(), {"a": 1})
    assert rows(db) == 1


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE job_shared_data SET data = '{}'::jsonb",
        "DELETE FROM job_shared_data",
        "TRUNCATE job_shared_data",
    ],
)
def test_a_stored_row_never_changes(db: Conn, job: uuid.UUID, statement: str) -> None:
    insert(db, job, {"a": 1})
    with pytest.raises(errors.CheckViolation) as raised, db.transaction():
        db.execute(statement)
    assert raised.value.diag.constraint_name == "job_shared_data_immutable"
    assert same(db, job, {"a": 1})


def test_a_job_with_shared_data_cannot_be_deleted(db: Conn, job: uuid.UUID) -> None:
    insert(db, job, {"a": 1})
    with pytest.raises(errors.IntegrityError), db.transaction():
        db.execute("DELETE FROM jobs WHERE id = %s", (job,))


# --- replay: jsonb equality ---


def test_replay_compares_by_jsonb_equality(db: Conn) -> None:
    stored, absent = new_job(db), new_job(db)
    insert(db, stored, {"b": [1, {"y": 2, "x": 1}], "a": None})
    assert same(db, stored, {"a": None, "b": [1, {"x": 1, "y": 2}]})  # another key order
    assert not same(db, stored, {"a": None, "b": [1, {"x": 1, "y": 3}]})
    assert not same(db, stored, {"a": None})
    assert not same(db, stored, None)  # present against absent
    assert same(db, absent, None)  # both absent
    assert not same(db, absent, {"a": None})  # absent against present


def test_numbers_compare_as_jsonb_numbers(db: Conn, job: uuid.UUID) -> None:
    insert(db, job, {"n": 1.0, "m": 100})
    assert same(db, job, {"n": 1, "m": 1e2})  # jsonb numeric equality: 1.0 = 1, 100 = 1e2


# --- the reads ---


def test_read_shared_text_gives_the_stored_text(db: Conn, job: uuid.UUID) -> None:
    data: dict[str, JsonValue] = {"rates": {"EUR": 1.0, "USD": 1.08}, "note": "café"}
    insert(db, job, data)
    text = read_shared_text(db, job)
    assert text is not None
    assert json.loads(text) == data
    row = db.execute(
        f"SELECT {result_size('data')} FROM job_shared_data WHERE job_id = %s", (job,)
    ).fetchone()
    assert row == (size_of(db, job),) == (len(text.encode()),)


def test_read_shared_text_of_a_job_without_any_is_none(db: Conn, job: uuid.UUID) -> None:
    assert read_shared_text(db, job) is None
    assert read_shared_text(db, uuid.uuid4()) is None


def typed(value: Any) -> Any:
    """``value`` with every scalar paired with its type, so 1 and 1.0 differ."""
    if isinstance(value, dict):
        return {key: typed(child) for key, child in value.items()}
    if isinstance(value, list):
        return [typed(child) for child in value]
    return (type(value).__name__, value)


def test_the_worker_parse_gives_what_the_payload_loader_gives(db: Conn, job: uuid.UUID) -> None:
    # AUDIT-P1b N2: a handler must see the same Python values in shared data as in a
    # payload, which psycopg's jsonb loader parses.
    data = json.loads(
        '{"one": 1.0, "hundred": 1e2, "tenth": 0.10, "big": 123456789012345678901234567890,'
        ' "neg": -0.0, "text": "\\u00e9\\ud83d\\ude00\\n", "list": [1, 1.5, true, null]}'
    )
    insert(db, job, data)
    stored = read_shared_text(db, job)
    assert stored is not None
    row = db.execute("SELECT data FROM job_shared_data WHERE job_id = %s", (job,)).fetchone()
    assert row is not None
    assert typed(json.loads(stored)) == typed(row[0])


def test_the_job_read_gives_the_job_and_the_size_in_one_statement(db: Conn) -> None:
    # AUDIT-P1b R1: the claim's job read learns the size, or None, with the job itself.
    with_data, without = new_job(db), new_job(db)
    insert(db, with_data, sized(1000))
    assert read_job_for_attempt(db, with_data) == (get_job(db, with_data), 1000)
    assert read_job_for_attempt(db, without) == (get_job(db, without), None)
    assert read_job_for_attempt(db, uuid.uuid4()) is None


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
