"""The shared-load measurement against real PostgreSQL: exact sizes, the real write and read.

These tests check that the tool stores what it says, at the size the schema
measures, through ``submit_job``, and that one small run makes a record the
validator accepts. They assert no timing.
"""

import json

import psycopg
import pytest
from psycopg.rows import TupleRow

from benchmarks.fleet_read import COLD_FIRST_RUN, Server
from benchmarks.shared_load import (
    SIZES,
    build_record,
    fit_to_size,
    measure_combine_rss,
    measure_size,
    render_markdown,
    store_shared,
    stored_sizes,
    validate_record,
)
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.persistence.shared_data import read_shared_text

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]


@pytest.mark.parametrize("size", [1_024, MAX_SHARED_DATA_BYTES])
def test_the_data_is_stored_at_exactly_its_size(db: Conn, size: int) -> None:
    data = fit_to_size(db, size, 7)
    job_id = store_shared(db, data)
    size_bytes, stored_bytes = stored_sizes(db, job_id)
    assert size_bytes == size
    assert stored_bytes > 0  # compressed on disk; recorded, never asserted
    text = read_shared_text(db, job_id)
    assert text is not None
    assert json.loads(text) == data


def test_one_small_run_makes_a_record_the_validator_accepts(db: Conn, schema_url: str) -> None:
    server = Server(schema_url, None)
    measurements = [
        measure_size(server, schema_url, size, runs=2, warmups=0, cold_restarts=3) for size in SIZES
    ]
    assert [m["size_bytes"] for m in measurements] == list(SIZES)
    assert all(len(m["cold_ms"]) == 1 for m in measurements)  # no container: one first read
    combine = measure_combine_rss(schema_url, 10 * 65_536)
    assert combine["input_bytes"] == 10 * 65_536
    assert combine["shared_bytes"] == MAX_SHARED_DATA_BYTES
    assert combine["peak_bytes"] >= combine["baseline_bytes"]
    record = build_record(
        measurements,
        combine,
        env={"git_sha": "0" * 40, "git_dirty": False, "postgres": {}},
        cold_method=COLD_FIRST_RUN,
        runs=2,
        warmups=0,
        cold_restarts=3,
    )
    validate_record(record)
    page = render_markdown(record)
    assert "| 1 MiB" in page
    assert "cold: first run after the fill" in page


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
