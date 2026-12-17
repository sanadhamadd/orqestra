"""The fleet-read measurement's arithmetic, record and refusals, without a database."""

import copy
import inspect
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from benchmarks import fleet_read
from benchmarks.database import BENCH_DATABASE_URL_ENV
from benchmarks.fleet_read import (
    BUDGET_MS,
    COLD_SERVER,
    STOP_SIZE,
    Server,
    build_record,
    distribution,
    expected_figures,
    over_budget,
    render_markdown,
    shape,
    statement_params,
    validate_record,
)
from orqestra.persistence.fleet import STATEMENTS

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

SECRET = "s3cr"
RUNS = 3


def test_distribution_is_nearest_rank() -> None:
    figures = distribution([float(v) for v in range(100, 0, -1)])
    assert figures == {"n": 100, "p50": 50.0, "p99": 99.0, "max": 100.0}
    assert distribution([7.0]) == {"n": 1, "p50": 7.0, "p99": 7.0, "max": 7.0}
    # With 30 runs, p99 is the largest: nearest rank of 29.7 is the 30th.
    assert distribution([float(v) for v in range(30)])["p99"] == 29.0
    with pytest.raises(ValueError, match="at least one value"):
        distribution([])


@pytest.mark.parametrize("tasks", [400, 10_000, 100_000, 1_000_000])
def test_a_shape_adds_up_to_its_size_and_holds_every_sort(tasks: int) -> None:
    s = shape(tasks)
    assert s.queued + s.blocked + s.running + s.recent + s.old == tasks
    assert s.plain + 4 * s.staged_jobs == tasks
    assert s.blocked == 3 * s.staged_jobs
    assert s.near_deadline + s.expired < s.running
    for value in (s.staged_jobs, s.waiting, s.near_deadline, s.expired, s.recent, s.old):
        assert value > 0
    assert s.recent == round(tasks * 0.10)  # the acceptance's 10% finished in the window


@pytest.mark.parametrize("tasks", [399, 0, -1, True, 400.0, "400"])
def test_a_shape_refuses_a_size_too_small_to_hold_every_sort(tasks: Any) -> None:
    with pytest.raises(ValueError, match="at least 400"):
        shape(tasks)


def test_the_expected_figures_cover_every_state_failure_kind_and_reason() -> None:
    s = shape(10_000)
    figures = expected_figures(s)
    retried = sum(1 for local in range(s.recent) if local % 7 == 3)
    assert sum(figures["finished"].values()) == s.recent + retried
    assert all(count > 0 for count in figures["finished"].values())
    assert all(count > 0 for count in figures["failed"].values())
    assert all(count > 0 for count in figures["revoked"].values())
    assert sum(figures["failed"].values()) == figures["finished"]["failed"]
    assert sum(figures["revoked"].values()) == figures["finished"]["revoked"]
    assert figures["eligible"] == s.queued - s.waiting
    assert figures["workers_seen"] == fleet_read.WORKERS
    assert figures["claimed_kinds"] == len(fleet_read.KINDS)


def test_every_statement_is_bound_exactly_as_its_text_asks() -> None:
    now = datetime(2026, 12, 16, tzinfo=UTC)
    for name, text in STATEMENTS.items():
        placeholders = set(re.findall(r"%\((\w+)\)s", text))
        params = statement_params(name, now)
        assert set(params or {}) == placeholders, name


def _figures(cold: float, p50: float) -> dict[str, Any]:
    return {"cold": {"ms": cold}, "warm_ms": {"n": 1, "p50": p50, "p99": p50, "max": p50}}


def test_the_stop_rule_lists_a_statement_over_a_second_at_a_million_tasks() -> None:
    statements = {
        "queued": _figures(10.0, 5.0),
        "window": _figures(10.0, BUDGET_MS + 0.1),
        "claims": _figures(BUDGET_MS + 0.1, 5.0),
        "workers": _figures(BUDGET_MS, BUDGET_MS),  # exactly at the budget is within it
    }
    assert over_budget(STOP_SIZE, statements) == ["claims", "window"]
    assert over_budget(STOP_SIZE - 1, statements) == []


def _record() -> dict[str, Any]:
    statement = {
        "cold": {"ms": 12.0, "explain_ms": 11.0, "shared_hit_blocks": 1, "shared_read_blocks": 9},
        "warm_ms": {"n": RUNS, "p50": 1.0, "p99": 2.0, "max": 2.0},
        "explain": {
            "execution_ms": 0.9,
            "nodes": ["Aggregate", "Seq Scan on attempts"],
            "plan": {"Plan": {}},
        },
    }
    measurement = {
        "tasks": 10_000,
        "tables": {"tasks": {"rows": 10_000, "bytes": 3 * 1024 * 1024}},
        "fill_s": 1.5,
        "load_before": [1.0, 1.0, 1.0],
        "load_after": [1.2, 1.0, 1.0],
        "statements": {name: copy.deepcopy(statement) for name in STATEMENTS},
        "read": {"cold": {"ms": 30.0}, "warm_ms": {"n": RUNS, "p50": 5.0, "p99": 6.0, "max": 6.0}},
        "over_budget": [],
    }
    env = {
        "git_sha": "0" * 40,
        "git_dirty": False,
        "cpu_model": "test cpu",
        "cores": 8,
        "memory_bytes": 1,
        "platform": "test",
        "postgres": {
            "version": "PostgreSQL 16",
            "shared_buffers": "128MB",
            "work_mem": "4MB",
            "fsync": "on",
        },
        "docker": {
            "container": "orqestra-bench-pg",
            "image": "postgres:16",
            "vm_cpus": 8,
            "vm_memory_bytes": 1,
        },
    }
    return build_record([measurement], env=env, cold_method=COLD_SERVER, runs=RUNS, warmups=1)


def test_a_well_formed_record_is_accepted_and_renders_every_figure() -> None:
    record = _record()
    validate_record(record)
    page = render_markdown(record)
    assert "None" not in page
    for name in STATEMENTS:
        assert f"| {name} |" in page
    assert "whole read" in page
    assert "not the operating system's page cache" in page
    assert "Over budget:** none" in page
    assert page.endswith(f"\n{fleet_read.COPYRIGHT}\n")


def test_an_over_budget_statement_renders_with_its_plan() -> None:
    record = _record()
    record["measurements"][0]["over_budget"] = ["window"]
    validate_record(record)
    page = render_markdown(record)
    assert "Over budget:** window" in page
    assert "**window's plan** (over budget):" in page


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda r: r["measurements"][0]["statements"].pop("claims"), "every statement"),
        (
            lambda r: r["measurements"][0]["statements"]["queued"]["warm_ms"].update(p50=9.0),
            "ordered",
        ),
        (lambda r: r["measurements"][0]["read"]["warm_ms"].update(n=2), "n must be 3"),
        (
            lambda r: r["measurements"][0]["statements"]["now"]["cold"].update(ms=-1.0),
            "not be negative",
        ),
        (
            lambda r: r["measurements"][0]["statements"]["now"]["explain"].update(nodes=[]),
            "its plan",
        ),
        (lambda r: r["measurements"][0].update(over_budget=["payload"]), "statement names"),
        (lambda r: r["measurements"][0].update(load_after=[1.0]), "three load averages"),
        (lambda r: r["settings"].update(cold_method="guess"), "how the cold runs"),
        (lambda r: r["settings"].update(runs=0), "runs must be"),
        (lambda r: r.update(measurements=[]), "at least one measurement"),
        (lambda r: r.update(kind="claim_cost"), "kind"),
    ],
)
def test_a_malformed_record_is_refused(change: Any, message: str) -> None:
    record = _record()
    change(record)
    with pytest.raises(ValueError, match=message):
        validate_record(record)


# --- the noisy flag (A-X1-4-review note 2) ----------------------------------------


@pytest.mark.parametrize(
    ("before", "after", "expected"),
    [
        ([1.0, 1.0, 1.0], [1.0, 1.0, 1.0], False),
        ([8.0, 1.0, 1.0], [8.0, 1.0, 1.0], False),  # exactly the limit is not above it
        ([8.01, 1.0, 1.0], [1.0, 1.0, 1.0], True),
        ([1.0, 1.0, 1.0], [8.01, 1.0, 1.0], True),
        ([1.0, 9.0, 9.0], [1.0, 9.0, 9.0], False),  # only the 1-minute figure counts
    ],
)
def test_a_size_is_noisy_when_the_one_minute_load_is_above_eight(
    before: list[float], after: list[float], expected: bool
) -> None:
    assert fleet_read.NOISY_LOAD == 8.0
    assert fleet_read.noisy(before, after) is expected


def test_the_load_is_read_from_the_operating_system_and_rounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(os, "getloadavg", lambda: (8.0149, 2.5, 1.0))
    assert fleet_read.load_average() == [8.01, 2.5, 1.0]


def test_measure_size_reads_the_load_through_an_injectable_function() -> None:
    load = inspect.signature(fleet_read.measure_size).parameters["load"]
    assert load.kind is inspect.Parameter.KEYWORD_ONLY
    assert load.default is fleet_read.load_average


class _NoServer:
    def restart(self) -> None:
        pass


class _NoConnection:
    def __enter__(self) -> "_NoConnection":
        return self

    def __exit__(self, *exc: object) -> None:
        pass


def test_both_loads_go_through_the_reader_and_decide_the_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reader that is quiet before and loud after: the size records both, and is noisy."""
    monkeypatch.setattr(psycopg, "connect", lambda *a, **k: _NoConnection())
    monkeypatch.setattr(fleet_read, "fill", lambda conn, s: datetime(2026, 12, 17, tzinfo=UTC))
    monkeypatch.setattr(fleet_read, "table_sizes", lambda conn: {})
    monkeypatch.setattr(fleet_read, "time_statement", lambda conn, name: 1.0)
    monkeypatch.setattr(
        fleet_read,
        "explain_statement",
        lambda conn, name: {
            "execution_ms": 1.0,
            "shared_hit_blocks": 0,
            "shared_read_blocks": 0,
            "nodes": ["Result"],
            "plan": {},
        },
    )
    monkeypatch.setattr(fleet_read, "time_read", lambda conn: (1.0, None))
    monkeypatch.setattr(fleet_read, "observed_figures", lambda snapshot: {})
    monkeypatch.setattr(fleet_read, "expected_figures", lambda s: {})
    readings = iter([[1.0, 1.0, 1.0], [9.5, 2.0, 1.0]])
    measurement = fleet_read.measure_size(
        _NoServer(),  # type: ignore[arg-type]
        "postgresql://unused",
        fleet_read.shape(400),
        runs=1,
        warmups=0,
        load=lambda: next(readings),
    )
    assert measurement["load_before"] == [1.0, 1.0, 1.0]
    assert measurement["load_after"] == [9.5, 2.0, 1.0]
    assert measurement["noisy"] is True
    assert next(readings, None) is None  # read exactly twice


def _with_loads(before: list[float], after: list[float], flag: object) -> dict[str, Any]:
    record = _record()
    record["measurements"][0].update(load_before=before, load_after=after, noisy=flag)
    return record


def test_a_record_from_before_the_flag_is_accepted_and_shown_as_not_recorded() -> None:
    record = _record()
    assert "noisy" not in record["measurements"][0]
    validate_record(record)
    page = render_markdown(record)
    assert "**Noisy:** not recorded" in page
    assert "(noisy)" not in page


@pytest.mark.parametrize(
    ("before", "after", "flag", "message"),
    [
        ([1.0, 1.0, 1.0], [1.0, 1.0, 1.0], "yes", "true or false"),
        ([1.0, 1.0, 1.0], [1.0, 1.0, 1.0], 1, "true or false"),
        ([1.0, 1.0, 1.0], [9.0, 1.0, 1.0], False, "agree with the 1-minute load"),
        ([1.0, 1.0, 1.0], [1.0, 1.0, 1.0], True, "agree with the 1-minute load"),
    ],
)
def test_a_noisy_flag_that_is_not_a_boolean_or_disagrees_is_refused(
    before: list[float], after: list[float], flag: object, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        validate_record(_with_loads(before, after, flag))


def test_only_the_noisy_size_is_marked() -> None:
    record = _with_loads([1.0, 1.0, 1.0], [1.0, 1.0, 1.0], False)
    loud = copy.deepcopy(record["measurements"][0])
    loud.update(tasks=100_000, load_before=[1.0, 1.0, 1.0], load_after=[9.5, 3.0, 2.0], noisy=True)
    record["measurements"].append(loud)
    validate_record(record)
    page = render_markdown(record)
    assert "## 10,000 tasks\n" in page
    assert "## 100,000 tasks (noisy)\n" in page
    quiet_part, loud_part = page.split("## 100,000 tasks (noisy)")
    assert "**Noisy:** no" in quiet_part
    assert "Noisy: yes." not in quiet_part
    assert "**Noisy: yes.** The 1-minute load was above 8" in loud_part


@pytest.mark.parametrize("name", ["postgres", "other-pg-1", "orqestra-bench-", "orqestra-bench-PG"])
def test_only_a_bench_container_may_be_restarted(name: str) -> None:
    with pytest.raises(ValueError, match="orqestra-bench-"):
        Server("postgresql:///orqestra_bench", name)
    assert Server("postgresql:///orqestra_bench", "orqestra-bench-pg").cold_method == COLD_SERVER


def _refused_once(capsys: pytest.CaptureFixture[str]) -> str:
    captured = capsys.readouterr()
    shown = captured.out + captured.err
    assert "Traceback" not in shown
    assert SECRET not in shown
    lines = captured.err.splitlines()
    assert len(lines) == 1
    assert lines[0].startswith("refused: ")
    return lines[0]


def test_no_bench_database_is_refused_in_one_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.delenv(BENCH_DATABASE_URL_ENV, raising=False)
    assert fleet_read.main(["--out", str(tmp_path / "r.json")]) == 1
    assert "is not set" in _refused_once(capsys)


def test_a_malformed_url_is_refused_without_echoing_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    url = f"postgresql://bench:{SECRET}%zzet@localhost:5433/orqestra_bench"
    monkeypatch.setenv(BENCH_DATABASE_URL_ENV, url)
    assert fleet_read.main(["--out", str(tmp_path / "r.json")]) == 1
    assert "not a valid PostgreSQL connection string" in _refused_once(capsys)


def test_a_size_too_small_is_refused_before_any_connection(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.delenv(BENCH_DATABASE_URL_ENV, raising=False)
    assert fleet_read.main(["--sizes", "100", "--out", str(tmp_path / "r.json")]) == 1
    assert "at least 400" in _refused_once(capsys)


def test_a_container_not_named_for_the_bench_is_refused(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.setenv(BENCH_DATABASE_URL_ENV, "postgresql:///orqestra_bench")
    arguments = ["--container", "postgres", "--out", str(tmp_path / "r.json")]
    assert fleet_read.main(arguments) == 1
    assert "orqestra-bench-" in _refused_once(capsys)


def test_a_fill_is_refused_when_the_disk_is_short(tmp_path: Path) -> None:
    fleet_read.require_free_disk(0.0, tmp_path)
    with pytest.raises(RuntimeError, match="needs at least"):
        fleet_read.require_free_disk(1e9, tmp_path)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
