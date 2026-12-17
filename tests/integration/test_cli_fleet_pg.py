"""The `orqestra fleet` commands against real PostgreSQL (PLAN-X1).

The commands run in-process through ``main`` with ``ORQESTRA_DATABASE_URL``
pointing at a test schema, so these tests see what an operator or a cron job
would: one JSON line, or the metrics text, and an exit code.
"""

import json
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.cli import EXIT_FINDINGS, main
from orqestra.persistence.lifecycle import claim_next_attempt
from tests.integration.test_attempt_lifecycle import KIND, POLICY, SUCCESS, complete, new_tasks
from tests.integration.test_stage_barrier import staged_job

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

OTHER = "report_generation"
SAMPLE = re.compile(r"(?P<name>[a-z_]+)(?:\{(?P<labels>[^}]*)\})? (?P<value>\S+)")
LABEL = re.compile(r'([a-z_]+)="((?:[^"\\]|\\.)*)"')


@pytest.fixture
def cli_env(monkeypatch: pytest.MonkeyPatch, schema_url: str, db: Conn) -> Conn:
    """The CLI's database is the migrated test schema ``db`` is connected to."""
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", schema_url)
    return db


def status(capsys: pytest.CaptureFixture[str], *arguments: str, code: int = 0) -> Any:
    assert main(["fleet", "status", *arguments]) == code
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 1
    return json.loads(lines[0])


def samples(text: str) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    """The metrics text's samples, by name and labels; the text must end with ``# EOF``."""
    assert text.endswith("# EOF\n")
    found: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        match = SAMPLE.fullmatch(line)
        assert match is not None, line
        labels = tuple(sorted(LABEL.findall(match["labels"] or "")))
        found[match["name"], labels] = float(match["value"])
    return found


def age_queue(db: Conn, kind: str, minutes: int) -> None:
    db.execute(
        "UPDATE tasks t SET updated_at = statement_timestamp() - make_interval(mins => %s), "
        "available_at = statement_timestamp() - make_interval(mins => %s) "
        "FROM jobs j WHERE j.id = t.job_id AND j.kind = %s AND t.state = 'queued'",
        (minutes, minutes, kind),
    )


def test_an_empty_fleet_is_healthy_and_passes_the_check(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    out = status(capsys, "--check")
    assert out["status"] == "ok"
    assert out["healthy"] is True
    assert (out["findings"], out["queues"], out["running"]) == ([], [], [])
    assert out["claim_lookback_seconds"] == 15 * 60
    assert out["read_at"].endswith("+00:00")


def test_an_unclaimed_kind_fails_the_check(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    new_tasks(cli_env, "a", "b")
    age_queue(cli_env, KIND, 20)
    out = status(capsys, "--check", code=EXIT_FINDINGS)
    assert out["healthy"] is False
    assert [(f["code"], f["kind"]) for f in out["findings"]] == [("kind_unclaimed", KIND)]
    again = status(capsys)  # without --check, exit 0 whatever the findings
    assert [(f["code"], f["kind"]) for f in again["findings"]] == [("kind_unclaimed", KIND)]


def test_a_short_window_still_sees_a_claim_within_the_unclaimed_threshold(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    """The look-back is max(--window, unclaimed_after): a claim 10 minutes ago counts."""
    new_tasks(cli_env, "done", "waiting")
    attempt = claim_next_attempt(cli_env, "w", kinds=(KIND,), policy=POLICY)
    assert attempt is not None
    complete(cli_env, attempt, SUCCESS)
    cli_env.execute(
        "UPDATE attempts SET started_at = statement_timestamp() - interval '10 minutes' "
        "WHERE id = %s",
        (attempt.id,),
    )
    age_queue(cli_env, KIND, 20)
    out = status(capsys, "--window", "PT1M", "--check")
    assert out["findings"] == []
    assert out["window_seconds"] == 60
    assert out["claim_lookback_seconds"] == 15 * 60
    (queue,) = out["queues"]
    assert queue["claimed_in_window"] is True


def test_status_and_metrics_give_the_same_figures_for_two_kinds(
    cli_env: Conn, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    staged_job(cli_env)  # KIND: 10 queued stage-0 tasks, 4 blocked in later stages
    claim_next_attempt(cli_env, "w1", kinds=(KIND,), policy=POLICY)
    new_tasks(cli_env, "x", "y", "z", kind=OTHER)
    cli_env.execute(
        "UPDATE tasks t SET available_at = statement_timestamp() + interval '1 hour' "
        "FROM jobs j WHERE j.id = t.job_id AND j.kind = %s AND t.state = 'queued' "
        "AND t.task_key = 'z'",
        (OTHER,),
    )
    # Claimed after z waits out a delay, so the claim takes x or y.
    claim_next_attempt(cli_env, "w2", kinds=(OTHER,), policy=POLICY)
    out = status(capsys)
    assert main(["fleet", "metrics"]) == 0
    printed = samples(capsys.readouterr().out)
    target = tmp_path / "orqestra.prom"
    assert main(["fleet", "metrics", "--output", str(target)]) == 0
    written = samples(target.read_text(encoding="utf-8"))
    for figures in (printed, written):
        for queue in out["queues"]:
            kind = queue["kind"]
            assert (
                figures["orqestra_tasks", (("kind", kind), ("state", "queued"))] == queue["queued"]
            )
            assert (
                figures["orqestra_tasks", (("kind", kind), ("state", "blocked"))]
                == queue["blocked"]
            )
            assert figures["orqestra_queue_eligible", (("kind", kind),)] == queue["eligible"]
        for running in out["running"]:
            kind = running["kind"]
            assert (
                figures["orqestra_tasks", (("kind", kind), ("state", "running"))]
                == running["running"]
            )
            assert figures["orqestra_attempts_running", (("kind", kind),)] == running["running"]
    by_kind = {q["kind"]: q for q in out["queues"]}
    assert (by_kind[KIND]["queued"], by_kind[KIND]["eligible"], by_kind[KIND]["blocked"]) == (
        9,
        9,
        4,
    )
    assert (by_kind[OTHER]["queued"], by_kind[OTHER]["eligible"]) == (2, 1)
    assert {r["kind"]: r["running"] for r in out["running"]} == {KIND: 1, OTHER: 1}


def test_an_unreachable_database_fails_the_check_quickly_and_names_no_secret(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """R8: a read that could not happen exits 1, never 0 or 3."""
    monkeypatch.setenv(
        "ORQESTRA_DATABASE_URL", "postgresql://fleet:s3cret-fleet@127.0.0.1:1/orqestra_test"
    )
    started = time.monotonic()
    assert main(["fleet", "status", "--check", "--timeout", "PT2S"]) == 1
    assert time.monotonic() - started < 10
    out = capsys.readouterr()
    assert "s3cret-fleet" not in out.out + out.err
    refused = json.loads(out.out)
    assert refused["status"] == "error"
    assert refused["error"].startswith("the database request failed (OperationalError")


def test_a_schema_without_migrations_is_refused(
    monkeypatch: pytest.MonkeyPatch,
    schema_factory: Callable[[], str],
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", schema_factory())
    refused = status(capsys, "--check", code=1)
    assert refused["error"].startswith("the database schema is not current: ")
    target = tmp_path / "orqestra.prom"
    assert main(["fleet", "metrics", "--output", str(target)]) == 1
    assert not target.exists()
    assert [p.name for p in tmp_path.iterdir()] == []


def test_a_statement_timeout_is_a_refusal_not_a_finding(
    cli_env: Conn, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from orqestra.persistence import fleet

    monkeypatch.setattr(fleet, "_QUEUED", "SELECT 'k', 0, 0, NULL::numeric FROM pg_sleep(1)")
    started = time.monotonic()
    refused = status(capsys, "--check", "--timeout", "PT0.1S", code=1)
    assert time.monotonic() - started < 5
    assert refused["error"] == "the database request failed (QueryCanceled, SQLSTATE 57014)"


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
