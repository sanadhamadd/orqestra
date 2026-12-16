"""The fleet read's SQL text: one instant, no private column, worker ids only counted.

These pin what a PostgreSQL test cannot see: a second clock call would put two
instants into one snapshot, but only by microseconds, and a selected payload
would leak only if a test happened to look for it.
"""

import re
from datetime import timedelta
from types import SimpleNamespace

import pytest
from psycopg.pq import TransactionStatus

from orqestra.aggregation.fleet import KindQueue
from orqestra.persistence import fleet
from orqestra.persistence.fleet import STATEMENTS, _queues, read_fleet_snapshot

pytestmark = pytest.mark.unit

SETUP = (fleet._SET_TRANSACTION, fleet._SET_TIMEOUT)
CLOCK = re.compile(
    r"\b(now|statement_timestamp|transaction_timestamp|clock_timestamp|timeofday)\s*\("
    r"|\b(current_timestamp|current_date|current_time|localtimestamp|localtime)\b",
    re.IGNORECASE,
)
# Columns whose comparison or arithmetic measures time. released_at is only ever
# tested for NULL, which measures nothing.
TIMESTAMPS = re.compile(
    r"\b(created_at|updated_at|available_at|started_at|finished_at|lease_expires_at|"
    r"deadline_at|cancel_requested_at)\b"
)
FORBIDDEN = re.compile(
    r"\b(payload|result|error_message|max_result_bytes|max_combine_input_bytes)\b|shared"
    r"|\.\*|select\s+\*",
    re.IGNORECASE,
)
READ = {
    "window": timedelta(minutes=15),
    "claim_lookback": timedelta(minutes=15),
    "deadline_margin_share": 0.1,
    "timeout": timedelta(seconds=5),
}


def test_the_instant_is_read_first_and_no_other_statement_calls_a_clock() -> None:
    names = list(STATEMENTS)
    assert names[0] == "now"
    assert CLOCK.search(STATEMENTS["now"])
    for name, text in [*((n, STATEMENTS[n]) for n in names[1:]), *(("setup", s) for s in SETUP)]:
        assert not CLOCK.search(text), f"{name} calls a clock of its own"


def test_every_statement_that_measures_time_binds_the_instant() -> None:
    measuring = {name for name, text in STATEMENTS.items() if TIMESTAMPS.search(text)}
    assert measuring == {"queued", "running", "window", "claims", "workers"}
    for name in measuring:
        assert "%(now)s" in STATEMENTS[name], name
    assert "released_at IS NULL" in STATEMENTS["blocked"]
    assert not TIMESTAMPS.search(STATEMENTS["blocked"])


def test_no_statement_reads_a_private_column() -> None:
    for name, text in [*STATEMENTS.items(), *(("setup", s) for s in SETUP)]:
        assert not FORBIDDEN.search(text), f"{name} reads a private column"


def test_worker_ids_are_only_counted() -> None:
    texts = "\n".join(STATEMENTS.values())
    assert texts.count("worker_id") == texts.count("count(DISTINCT a.worker_id)") == 1


def test_blocked_counts_only_unreleased_later_stages() -> None:
    # Stage 0's row is never released, yet its tasks are queued or running.
    assert "s.stage > 0 AND s.released_at IS NULL" in STATEMENTS["blocked"]


def test_queued_age_runs_from_the_later_of_the_last_update_and_availability() -> None:
    assert "greatest(t.updated_at, t.available_at)" in STATEMENTS["queued"]
    assert "created_at" not in STATEMENTS["queued"]


def test_queued_and_blocked_rows_become_one_queue_per_kind() -> None:
    queues = _queues([("both", 3, 2, 12.5), ("queued", 1, 0, None)], [("both", 4), ("held", 6)])
    assert queues == (
        KindQueue("both", queued=3, eligible=2, oldest_eligible_age_s=12.5, blocked=4),
        KindQueue("held", queued=0, eligible=0, oldest_eligible_age_s=None, blocked=6),
        KindQueue("queued", queued=1, eligible=0, oldest_eligible_age_s=None, blocked=0),
    )


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("window", timedelta(0)),
        ("claim_lookback", -timedelta(seconds=1)),
        ("timeout", timedelta(0)),
        ("window", 900),
        ("deadline_margin_share", 0),
        ("deadline_margin_share", 1.5),
        ("deadline_margin_share", "0.1"),
        ("deadline_margin_share", float("nan")),
    ],
)
def test_bad_arguments_are_refused_before_the_database_is_touched(name: str, value: object) -> None:
    with pytest.raises(ValueError, match=name) as refused:
        read_fleet_snapshot(object(), **{**READ, name: value})  # type: ignore[arg-type]
    # A fixed message: the refused value is never quoted.
    assert str(refused.value) in {
        f"{name} must be a positive timedelta",
        "deadline_margin_share must be within (0, 1]",
    }


def test_an_open_caller_transaction_is_refused() -> None:
    conn = SimpleNamespace(info=SimpleNamespace(transaction_status=TransactionStatus.INTRANS))
    with pytest.raises(RuntimeError, match="its own transaction"):
        read_fleet_snapshot(conn, **READ)  # type: ignore[arg-type]


def test_the_read_is_repeatable_read_read_only_with_a_local_timeout() -> None:
    """READ ONLY keeps a bug from writing; ``set_config(..., true)`` is SET LOCAL.

    A session-wide timeout would outlive the read on the caller's connection.
    """
    assert fleet._SET_TRANSACTION == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    assert fleet._SET_TIMEOUT == "SELECT set_config('statement_timeout', %(timeout_ms)s, true)"


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
