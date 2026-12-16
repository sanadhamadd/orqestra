"""The fleet-read measurement at 400 tasks: a valid fill, real plans, no lasting effect.

These tests check that the tool fills what it says, through every constraint and
trigger of the schema, and measures the read's own statements. They assert no
timing.
"""

from typing import Any

import psycopg
import pytest
from psycopg.pq import TransactionStatus
from psycopg.rows import TupleRow

from benchmarks.fleet_read import (
    CLAIM_LOOKBACK,
    COLD_FIRST_RUN,
    MARGIN_SHARE,
    READ,
    TIMEOUT,
    WINDOW,
    Server,
    build_record,
    expected_figures,
    explain_statement,
    fill,
    measure_size,
    observed_figures,
    render_markdown,
    shape,
    time_statement,
    validate_record,
)
from orqestra.persistence.fleet import STATEMENTS, read_fleet_snapshot
from tests.integration.test_attempt_lifecycle import assert_invariants

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]
SIZE = 400


def scalar(conn: Conn, query: str) -> Any:
    row = conn.execute(query).fetchone()
    assert row is not None
    return row[0]


def test_the_fill_passes_the_schema_and_gives_its_shapes_figures(db: Conn) -> None:
    s = shape(SIZE)
    fill(db, s)
    assert_invariants(db)
    assert scalar(db, "SELECT count(*) FROM tasks") == SIZE
    states: dict[str, int] = dict(
        db.execute("SELECT state, count(*) FROM tasks GROUP BY state").fetchall()
    )
    assert states["queued"] == s.queued
    assert states["blocked"] == s.blocked
    assert states["running"] == s.running
    assert sum(states.get(state, 0) for state in ("succeeded", "failed", "cancelled")) == (
        s.recent + s.old
    )
    retried = sum(1 for local in range(s.recent) if local % 7 == 3) + sum(
        1 for local in range(s.old) if local % 7 == 3
    )
    assert scalar(db, "SELECT count(*) FROM attempts") == s.running + s.recent + s.old + retried
    snapshot = read_fleet_snapshot(
        db,
        window=WINDOW,
        claim_lookback=CLAIM_LOOKBACK,
        deadline_margin_share=MARGIN_SHARE,
        timeout=TIMEOUT,
    )
    assert observed_figures(snapshot) == expected_figures(s)


def test_each_statement_runs_and_explains_in_the_reads_own_transaction(db: Conn) -> None:
    fill(db, shape(SIZE))
    for name in STATEMENTS:
        assert time_statement(db, name) >= 0
        plan = explain_statement(db, name)
        assert plan["nodes"]
        assert plan["execution_ms"] >= 0
        assert db.info.transaction_status == TransactionStatus.IDLE
    assert "attempts" in " ".join(explain_statement(db, "window")["nodes"])


def test_a_measurement_records_every_statement_and_leaves_nothing_open(
    db: Conn, schema_url: str
) -> None:
    measurement = measure_size(Server(schema_url, None), schema_url, shape(SIZE), runs=3, warmups=1)
    assert set(measurement["statements"]) == set(STATEMENTS)
    assert measurement["over_budget"] == []  # below the stop rule's size
    assert measurement["read"]["warm_ms"]["n"] == 3
    assert measurement["tables"]["tasks"]["rows"] == SIZE
    record = build_record(
        [measurement],
        env={"git_sha": "0" * 40, "git_dirty": False, "postgres": {}},
        cold_method=COLD_FIRST_RUN,
        runs=3,
        warmups=1,
    )
    validate_record(record)
    page = render_markdown(record)
    assert "not a cold cache" in page
    assert measurement[READ]["cold"]["ms"] >= 0
    assert "whole read" in page
    assert db.info.transaction_status == TransactionStatus.IDLE


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
