"""Migration 0010 (the rung and escalation of each provider call) against real PostgreSQL.

The upgrade starts from a populated schema at the migration before it. It must keep every
stored row, reading NULL in the three new columns, never rewrite provider_calls, leave every
new constraint validated, keep the ledger append-only, and fail at once, changing nothing,
while another session uses provider_calls. A call without a rung records on the schema
before it, since it sends the insert from before it; its replay compares the new columns,
so it needs the migration. The migration is found by name, so these tests hold whatever
number it has.
"""

import threading
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import psycopg
import pytest
from psycopg import errors, sql
from psycopg.rows import TupleRow

from orqestra.calls.escalation import Signal
from orqestra.calls.provider import FieldKind
from orqestra.persistence.lifecycle import start_attempt
from orqestra.persistence.migrate import Migration, MigrationError, load_migrations, migrate
from orqestra.persistence.provider_usage import CallIntent, record_call_intent
from tests.integration.test_attempt_lifecycle import POLICY, new_task

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

ALL = load_migrations()
RUNGS = next(m for m in ALL if m.name == "call_rungs")
BEFORE = [m for m in ALL if m.version < RUNGS.version]
THROUGH = [m for m in ALL if m.version <= RUNGS.version]  # never a later one: it has its own
WAIT = 10  # seconds a test waits for the upgrade thread before calling it stuck
NEW_COLUMNS = ("rung", "escalated_from_seq", "escalation_trigger")
CONSTRAINTS = {
    "provider_calls_rung_range",
    "provider_calls_escalation_paired",
    "provider_calls_escalation_rung",
    "provider_calls_escalated_from_earlier",
    "provider_calls_escalation_trigger_valid",
    "provider_calls_escalated_from_fk",
}


def connect(url: str, *, autocommit: bool = True) -> Conn:
    conn = psycopg.connect(url, autocommit=autocommit)
    conn.execute("SET statement_timeout = '20s'")  # a hang fails the test instead
    if not autocommit:
        conn.commit()
    return conn


@pytest.fixture
def at_previous(schema_url: str) -> Iterator[Conn]:
    migrate(schema_url, BEFORE)
    with connect(schema_url) as conn:
        yield conn


def an_intent(attempt_id: uuid.UUID, call_seq: int = 0, **changes: Any) -> CallIntent:
    fields: dict[str, Any] = {
        "attempt_id": attempt_id,
        "call_seq": call_seq,
        "provider": "mock",
        "route_id": "route-a",
        "capability": "amount.parse",
        "prompt_version": "v1",
        "model": "model-1",
        "field_kind": FieldKind.TOTAL,
        "item_index": 0,
        "estimated_cost_units": 3,
    }
    fields.update(changes)
    return CallIntent(**fields)


def some_calls(conn: Conn, count: int) -> uuid.UUID:
    """``count`` calls without a rung, recorded by today's code; returns their attempt."""
    attempt = start_attempt(conn, new_task(conn).id, "w", policy=POLICY)
    for seq in range(count):
        record_call_intent(conn, an_intent(attempt.id, seq))
    return attempt.id


def calls(conn: Conn) -> list[tuple[Any, ...]]:
    return conn.execute("SELECT * FROM provider_calls ORDER BY attempt_id, call_seq").fetchall()


def columns(conn: Conn) -> list[str]:
    return [
        name
        for (name,) in conn.execute(
            "SELECT column_name::text FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = 'provider_calls' "
            "ORDER BY ordinal_position"
        )
    ]


def relfilenode(conn: Conn) -> int:
    row = conn.execute("SELECT relfilenode FROM pg_class WHERE oid = 'provider_calls'::regclass")
    (node,) = row.fetchone() or (None,)
    assert isinstance(node, int)
    return node


def versions(conn: Conn) -> list[int]:
    return [int(v) for (v,) in conn.execute("SELECT version FROM schema_migrations ORDER BY 1")]


def labels(applied: object) -> list[str]:
    assert isinstance(applied, tuple)
    return [m.label for m in applied if isinstance(m, Migration)]


def upgrade_in_thread(schema_url: str) -> Callable[[], object]:
    """Start the upgrade in another thread; the returned call joins it, bounded."""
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


# --- the upgrade ---------------------------------------------------------------------------


def test_upgrades_a_populated_schema_without_a_rewrite(schema_url: str, at_previous: Conn) -> None:
    some_calls(at_previous, 3)
    before = calls(at_previous)
    node = relfilenode(at_previous)
    assert labels(migrate(schema_url, THROUGH)) == [RUNGS.label]
    assert versions(at_previous) == [m.version for m in THROUGH]
    assert relfilenode(at_previous) == node  # catalogue-only: the table was not rewritten
    assert columns(at_previous)[-3:] == list(NEW_COLUMNS)
    assert calls(at_previous) == [(*row, None, None, None) for row in before]
    assert migrate(schema_url, THROUGH) == ()  # a second run applies nothing


def test_every_new_constraint_is_validated(schema_url: str, at_previous: Conn) -> None:
    some_calls(at_previous, 1)
    migrate(schema_url, THROUGH)
    validated = at_previous.execute(
        "SELECT conname::text, convalidated FROM pg_constraint "
        "WHERE conrelid = 'provider_calls'::regclass AND conname::text = ANY(%s)",
        (sorted(CONSTRAINTS),),
    ).fetchall()
    assert dict(validated) == dict.fromkeys(CONSTRAINTS, True)


def test_fails_at_once_while_a_session_reads_provider_calls(
    schema_url: str, at_previous: Conn
) -> None:
    some_calls(at_previous, 1)
    before = calls(at_previous)
    with connect(schema_url, autocommit=False) as reader:
        reader.execute("SELECT count(*) FROM provider_calls")  # ACCESS SHARE, held
        refused = upgrade_in_thread(schema_url)()
        assert isinstance(refused, MigrationError)
        assert refused.sqlstate == errors.LockNotAvailable.sqlstate == "55P03"
        assert (
            f"migration {RUNGS.version:04d} could not lock provider_calls because another "
            "session is using it; stop application processes and end open transactions, "
            "then retry"
        ) in str(refused)
        assert versions(at_previous) == [m.version for m in BEFORE]  # 0010 not recorded
        assert not set(NEW_COLUMNS) & set(columns(at_previous))  # and nothing else
        assert calls(at_previous) == before
        reader.rollback()
    assert labels(migrate(schema_url, THROUGH)) == [RUNGS.label]  # the retry


def test_a_call_without_a_rung_records_before_the_migration_and_replays_after_it(
    schema_url: str, at_previous: Conn
) -> None:
    attempt = some_calls(at_previous, 1)  # the insert runs without 0010's columns
    with pytest.raises(errors.UndefinedColumn):  # a replay compares them, so it needs 0010
        record_call_intent(at_previous, an_intent(attempt))
    migrate(schema_url, THROUGH)
    assert record_call_intent(at_previous, an_intent(attempt)).created is False


# --- what the constraints refuse -----------------------------------------------------------


@pytest.fixture
def migrated(schema_url: str, at_previous: Conn) -> tuple[Conn, uuid.UUID]:
    attempt = some_calls(at_previous, 1)  # call 0, without a rung
    migrate(schema_url, THROUGH)
    return at_previous, attempt


def insert_call(conn: Conn, attempt: uuid.UUID, seq: int, **values: Any) -> None:
    """Insert call ``seq`` as a copy of call 0 with the new columns set, bypassing the code."""
    conn.execute(
        "INSERT INTO provider_calls SELECT attempt_id, %s, job_id, task_id, provider, route_id, "
        "prompt_version, capability, model, field_kind, item_index, estimated_cost_units, "
        "attempt_state_at_record, recorded_at, %s, %s, %s "
        "FROM provider_calls WHERE attempt_id = %s AND call_seq = 0",
        (
            seq,
            values.get("rung"),
            values.get("escalated_from_seq"),
            values.get("escalation_trigger"),
            attempt,
        ),
    )


@pytest.mark.parametrize(
    ("values", "constraint"),
    [
        (
            {"rung": 3, "escalated_from_seq": 0, "escalation_trigger": "reply_unusable"},
            "provider_calls_rung_range",
        ),
        ({"rung": -1}, "provider_calls_rung_range"),
        ({"rung": 1, "escalated_from_seq": 0}, "provider_calls_escalation_paired"),
        ({"rung": 1, "escalation_trigger": "reply_unusable"}, "provider_calls_escalation_paired"),
        (
            {"rung": 0, "escalated_from_seq": 0, "escalation_trigger": "reply_unusable"},
            "provider_calls_escalation_rung",
        ),
        (
            {"escalated_from_seq": 0, "escalation_trigger": "reply_unusable"},
            "provider_calls_escalation_rung",
        ),
        ({"rung": 1}, "provider_calls_escalation_rung"),
        (
            {"rung": 1, "escalated_from_seq": 1, "escalation_trigger": "reply_unusable"},
            "provider_calls_escalated_from_earlier",
        ),
        (
            {"rung": 1, "escalated_from_seq": 0, "escalation_trigger": "transient_exhausted"},
            "provider_calls_escalation_trigger_valid",
        ),
        (
            {"rung": 1, "escalated_from_seq": 0, "escalation_trigger": "unknown"},
            "provider_calls_escalation_trigger_valid",
        ),
    ],
    ids=[
        "rung-3",
        "rung-negative",
        "seq-without-trigger",
        "trigger-without-seq",
        "escalated-at-rung-0",
        "escalated-without-rung",
        "rung-1-not-escalated",
        "from-itself",
        "transient-exhausted",
        "unknown-trigger",
    ],
)
def test_the_database_refuses_a_wrong_rung_or_escalation(
    migrated: tuple[Conn, uuid.UUID], values: dict[str, Any], constraint: str
) -> None:
    conn, attempt = migrated
    before = calls(conn)
    with pytest.raises(errors.CheckViolation) as refused:
        insert_call(conn, attempt, 1, **values)
    assert refused.value.diag.constraint_name == constraint
    assert calls(conn) == before


@pytest.mark.parametrize("trigger", ["field_missing", "rule_failed", "doubtful_value"])
def test_the_database_accepts_a_ladder_call_and_each_trigger(
    migrated: tuple[Conn, uuid.UUID], trigger: str
) -> None:
    conn, attempt = migrated
    insert_call(conn, attempt, 1, rung=0)
    insert_call(conn, attempt, 2, rung=1, escalated_from_seq=1, escalation_trigger=trigger)
    insert_call(conn, attempt, 3, rung=2, escalated_from_seq=2, escalation_trigger=trigger)
    assert len(calls(conn)) == 4


def test_an_escalation_must_name_a_call_that_exists(migrated: tuple[Conn, uuid.UUID]) -> None:
    conn, attempt = migrated
    with pytest.raises(errors.ForeignKeyViolation) as refused:
        insert_call(
            conn, attempt, 5, rung=1, escalated_from_seq=4, escalation_trigger="rule_failed"
        )
    assert refused.value.diag.constraint_name == "provider_calls_escalated_from_fk"


def test_the_ledger_stays_append_only_with_a_rung(migrated: tuple[Conn, uuid.UUID]) -> None:
    conn, attempt = migrated
    record_call_intent(
        conn,
        an_intent(
            attempt,
            1,
            rung=1,
            escalated_from_seq=0,
            escalation_trigger=Signal.REPLY_UNUSABLE,
        ),
    )
    before = calls(conn)
    for statement in (
        sql.SQL("UPDATE provider_calls SET rung = 2 WHERE call_seq = 1"),
        sql.SQL("UPDATE provider_calls SET rung = 0 WHERE call_seq = 0"),
        sql.SQL("DELETE FROM provider_calls WHERE call_seq = 1"),
        sql.SQL("TRUNCATE provider_calls CASCADE"),
    ):
        with pytest.raises(errors.CheckViolation) as refused:
            conn.execute(statement)
        assert refused.value.diag.constraint_name == "provider_calls_immutable"
    assert calls(conn) == before


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
