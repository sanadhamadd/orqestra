"""Migration 0008 (the stored routing policy) against real PostgreSQL.

The upgrade starts from a populated 0007 schema. It must keep every stored row, add
one append-only table, take no lock on ``tasks``, and fail at once, changing
nothing, while another session writes ``jobs``.
"""

import threading
import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import TupleRow

from orqestra.domain.jobs import JobSubmission, TaskSpec
from orqestra.persistence.jobs import submit_job
from orqestra.persistence.migrate import MigrationError, load_migrations, migrate

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

ALL = load_migrations()
UP_TO_0007 = list(ALL[:7])
UP_TO_0008 = list(ALL[:8])  # never a later migration: it has its own tests
ROUTING = ALL[7]
KIND = "routing-upgrade"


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
def at_0007(schema_url: str) -> Iterator[Conn]:
    migrate(schema_url, UP_TO_0007)
    with connect(schema_url) as conn:
        yield conn


def snapshot(conn: Conn) -> dict[str, list[tuple[Any, ...]]]:
    return {
        table: conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
        for table in ("jobs", "tasks", "attempts")
    }


def has_table(conn: Conn) -> bool:
    row = conn.execute("SELECT to_regclass('job_routing_policies') IS NOT NULL").fetchone()
    return row == (True,)


def versions(conn: Conn) -> list[int]:
    return [int(v) for (v,) in conn.execute("SELECT version FROM schema_migrations ORDER BY 1")]


def some_jobs(conn: Conn, count: int) -> None:
    for n in range(count):
        submit_job(conn, JobSubmission(KIND, (TaskSpec(f"t{n}", {"n": n}, 3),)))


def test_upgrades_a_populated_0007_schema_keeping_every_row(schema_url: str, at_0007: Conn) -> None:
    some_jobs(at_0007, 3)
    before = snapshot(at_0007)
    assert [m.label for m in migrate(schema_url, UP_TO_0008)] == [ROUTING.label]
    assert versions(at_0007) == [1, 2, 3, 4, 5, 6, 7, 8]
    assert has_table(at_0007)
    assert snapshot(at_0007) == before
    assert at_0007.execute("SELECT count(*) FROM job_routing_policies").fetchone() == (0,)
    assert migrate(schema_url, UP_TO_0008) == ()  # a second run applies nothing


def test_fails_at_once_while_a_session_writes_jobs_and_rolls_back(
    schema_url: str, at_0007: Conn
) -> None:
    some_jobs(at_0007, 1)
    before = snapshot(at_0007)
    outcome: list[object] = []
    with connect(schema_url, autocommit=False) as writer:
        writer.execute("INSERT INTO jobs (id, kind) VALUES (%s, %s)", (uuid.uuid4(), KIND))

        def run() -> None:
            try:
                outcome.append(migrate(schema_url, UP_TO_0008))
            except Exception as exc:  # returned to the test thread
                outcome.append(exc)

        upgrading = threading.Thread(target=run, daemon=True)
        upgrading.start()
        upgrading.join(timeout=10)
        if upgrading.is_alive():
            pytest.fail("the upgrade waited for the jobs lock instead of refusing at once")
        (refused,) = outcome
        assert isinstance(refused, MigrationError)
        assert refused.sqlstate == errors.LockNotAvailable.sqlstate == "55P03"
        assert "migration 0008 could not lock jobs because another session is writing it" in str(
            refused
        )
        assert versions(at_0007) == [1, 2, 3, 4, 5, 6, 7]  # no history row
        assert not has_table(at_0007)  # and nothing else
        assert snapshot(at_0007) == before
        writer.rollback()
    assert [m.label for m in migrate(schema_url, UP_TO_0008)] == [ROUTING.label]  # the retry


@pytest.mark.parametrize(
    "hold",
    [
        # It takes no lock on tasks (DEC-036), not even behind the strongest one.
        "LOCK TABLE tasks IN ACCESS EXCLUSIVE MODE",
        # A plain reader of jobs holds ACCESS SHARE, which SHARE ROW EXCLUSIVE allows.
        "SELECT count(*) FROM jobs",
    ],
    ids=["tasks-access-exclusive", "jobs-reader"],
)
def test_a_session_that_does_not_write_jobs_does_not_stop_the_upgrade(
    schema_url: str, at_0007: Conn, hold: str
) -> None:
    some_jobs(at_0007, 1)
    with connect(schema_url, autocommit=False) as other:
        other.execute(hold)  # held, idle in its transaction, for the whole upgrade
        outcome: list[object] = []

        def run() -> None:
            try:
                outcome.append(migrate(impatient(schema_url), UP_TO_0008))
            except Exception as exc:  # returned to the test thread
                outcome.append(exc)

        upgrading = threading.Thread(target=run, daemon=True)
        upgrading.start()
        upgrading.join(timeout=10)
        assert not upgrading.is_alive()
        (applied,) = outcome
        assert not isinstance(applied, Exception), applied
        assert [m.label for m in applied] == [ROUTING.label]  # type: ignore[attr-defined]
        other.rollback()


def test_no_trigger_on_the_new_table_reads_tasks(schema_url: str) -> None:
    migrate(schema_url, UP_TO_0008)
    with connect(schema_url) as conn:
        functions = conn.execute(
            "SELECT DISTINCT p.proname, p.prosrc FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_proc p ON p.oid = t.tgfoid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relname = 'job_routing_policies' AND n.nspname = current_schema() "
            "AND NOT t.tgisinternal"
        ).fetchall()
    assert [name for name, _ in functions] == ["provider_usage_refuse_change"]
    assert all("tasks" not in source for _, source in functions)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
