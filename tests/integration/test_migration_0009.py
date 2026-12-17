"""Migration 0009 (shared job data) against real PostgreSQL.

The upgrade starts from a populated schema at the migration before it. It must keep
every stored row, add one append-only table, take no lock on ``tasks``, let a plain or
row-locking reader of ``jobs`` pass, and fail at once, changing nothing, while another session
writes ``jobs``. The migration is found by name, so these tests hold whatever number
it has when its batch is initialised.
"""

import re
import threading
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import TupleRow

from orqestra.domain.jobs import JobSubmission, TaskSpec
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.persistence.jobs import submit_job
from orqestra.persistence.migrate import Migration, MigrationError, load_migrations, migrate
from orqestra.persistence.stages import result_size

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

ALL = load_migrations()
SHARED = next(m for m in ALL if m.name == "job_shared_data")
BEFORE = [m for m in ALL if m.version < SHARED.version]
THROUGH = [m for m in ALL if m.version <= SHARED.version]  # never a later one: it has its own
KIND = "shared-upgrade"
WAIT = 10  # seconds a test waits for the upgrade thread before calling it stuck


def connect(url: str, *, autocommit: bool = True) -> Conn:
    conn = psycopg.connect(url, autocommit=autocommit)
    conn.execute("SET statement_timeout = '20s'")  # a hang fails the test instead
    if not autocommit:
        conn.commit()
    return conn


def impatient(url: str) -> str:
    """``url`` with a short ``lock_timeout``: a lock wait fails at once instead of hanging."""
    options = conninfo_to_dict(url).get("options") or ""
    return make_conninfo(url, options=f"{options} -c lock_timeout=2s".strip())


@pytest.fixture
def at_previous(schema_url: str) -> Iterator[Conn]:
    migrate(schema_url, BEFORE)
    with connect(schema_url) as conn:
        yield conn


def snapshot(conn: Conn) -> dict[str, list[tuple[Any, ...]]]:
    return {
        table: conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
        for table in ("jobs", "tasks", "attempts")
    }


def has_table(conn: Conn) -> bool:
    row = conn.execute("SELECT to_regclass('job_shared_data') IS NOT NULL").fetchone()
    return row == (True,)


def versions(conn: Conn) -> list[int]:
    return [int(v) for (v,) in conn.execute("SELECT version FROM schema_migrations ORDER BY 1")]


def some_jobs(conn: Conn, count: int) -> None:
    for n in range(count):
        submit_job(conn, JobSubmission(KIND, (TaskSpec(f"t{n}", {"n": n}, 3),)))


def upgrade_in_thread(schema_url: str) -> Callable[[], object]:
    """Start the upgrade; the returned call waits for it and gives its result or error."""
    outcome: list[object] = []

    def run() -> None:
        try:
            outcome.append(migrate(schema_url, THROUGH))
        except Exception as exc:  # returned to the test thread
            outcome.append(exc)

    upgrading = threading.Thread(target=run, daemon=True)
    upgrading.start()

    def result() -> object:
        upgrading.join(timeout=WAIT)
        if upgrading.is_alive():
            pytest.fail("the upgrade waited for a lock instead of finishing or refusing at once")
        (only,) = outcome
        return only

    return result


def labels(applied: object) -> list[str]:
    assert isinstance(applied, tuple)
    return [m.label for m in applied if isinstance(m, Migration)]


def test_upgrades_a_populated_schema_keeping_every_row(schema_url: str, at_previous: Conn) -> None:
    some_jobs(at_previous, 3)
    before = snapshot(at_previous)
    assert labels(migrate(schema_url, THROUGH)) == [SHARED.label]
    assert versions(at_previous) == [m.version for m in THROUGH]
    assert has_table(at_previous)
    assert snapshot(at_previous) == before
    assert at_previous.execute("SELECT count(*) FROM job_shared_data").fetchone() == (0,)
    assert migrate(schema_url, THROUGH) == ()  # a second run applies nothing


def test_fails_at_once_while_a_session_writes_jobs_and_rolls_back(
    schema_url: str, at_previous: Conn
) -> None:
    some_jobs(at_previous, 1)
    before = snapshot(at_previous)
    with connect(schema_url, autocommit=False) as writer:
        writer.execute("INSERT INTO jobs (id, kind) VALUES (%s, %s)", (uuid.uuid4(), KIND))
        refused = upgrade_in_thread(schema_url)()
        assert isinstance(refused, MigrationError)
        assert refused.sqlstate == errors.LockNotAvailable.sqlstate == "55P03"
        assert (
            f"migration {SHARED.version:04d} could not lock jobs because another session is "
            "writing it; stop application processes and end open transactions, then retry"
        ) in str(refused)
        assert versions(at_previous) == [m.version for m in BEFORE]  # no history row
        assert not has_table(at_previous)  # and nothing else
        assert snapshot(at_previous) == before
        writer.rollback()
    assert labels(migrate(schema_url, THROUGH)) == [SHARED.label]  # the retry


@pytest.mark.parametrize(
    "hold",
    [
        # It takes no lock on tasks (DEC-036), not even behind the strongest one.
        "LOCK TABLE tasks IN ACCESS EXCLUSIVE MODE",
        # A plain reader of jobs holds ACCESS SHARE, which SHARE ROW EXCLUSIVE allows.
        "SELECT count(*) FROM jobs",
        # A row-locking reader holds ROW SHARE, which SHARE ROW EXCLUSIVE allows and
        # EXCLUSIVE does not: these two cases are the ones that pin the lock's mode.
        "SELECT id FROM jobs FOR SHARE",
        "SELECT id FROM jobs FOR KEY SHARE",
    ],
    ids=["tasks-access-exclusive", "jobs-reader", "jobs-for-share", "jobs-for-key-share"],
)
def test_a_session_that_does_not_write_jobs_does_not_stop_the_upgrade(
    schema_url: str, at_previous: Conn, hold: str
) -> None:
    some_jobs(at_previous, 1)
    with connect(schema_url, autocommit=False) as other:
        other.execute(hold)  # held, idle in its transaction, for the whole upgrade
        # A short lock_timeout on the upgrade: a regression fails at once, not after WAIT.
        applied = upgrade_in_thread(impatient(schema_url))()
        assert not isinstance(applied, Exception), applied
        assert labels(applied) == [SHARED.label]
        other.rollback()


def test_no_trigger_on_the_new_table_reads_tasks(schema_url: str) -> None:
    migrate(schema_url, THROUGH)
    with connect(schema_url) as conn:
        functions = conn.execute(
            "SELECT DISTINCT p.proname, p.prosrc FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_proc p ON p.oid = t.tgfoid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relname = 'job_shared_data' AND n.nspname = current_schema() "
            "AND NOT t.tgisinternal"
        ).fetchall()
    assert [name for name, _ in functions] == ["provider_usage_refuse_change"]
    assert all("tasks" not in source for _, source in functions)


def test_the_schema_bound_is_the_library_constant(schema_url: str) -> None:
    migrate(schema_url, THROUGH)
    with connect(schema_url) as conn:
        row = conn.execute(
            "SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c "
            "JOIN pg_class t ON t.oid = c.conrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE c.conname = 'job_shared_data_size' AND n.nspname = current_schema()"
        ).fetchone()
    assert row is not None
    (literal,) = re.findall(r"<= (\d+)", row[0])
    assert int(literal) == MAX_SHARED_DATA_BYTES


def test_both_size_expressions_are_the_stage_barriers_result_size() -> None:
    # One measure, written out in the migration (it is checksummed) and pinned here to the
    # function the code imports (PLAN-P1b N4): never repeated by hand in Python.
    measure = result_size("data")
    assert f"GENERATED ALWAYS AS ({measure}) STORED" in SHARED.sql
    assert f"CHECK ({measure} <= {MAX_SHARED_DATA_BYTES})" in SHARED.sql


def test_the_generated_size_is_the_rendered_size(schema_url: str) -> None:
    migrate(schema_url, THROUGH)
    with connect(schema_url) as conn:
        job_id = uuid.uuid4()
        conn.execute("INSERT INTO jobs (id, kind) VALUES (%s, %s)", (job_id, KIND))
        conn.execute(
            "INSERT INTO job_shared_data (job_id, data) VALUES (%s, %s::jsonb)",
            (job_id, '{"b": "é", "a": [1, 2.50, 1e2]}'),
        )
        row = conn.execute(
            f"SELECT size_bytes, {result_size('data')} FROM job_shared_data WHERE job_id = %s",
            (job_id,),
        ).fetchone()
    assert row is not None
    assert row[0] == row[1]


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
