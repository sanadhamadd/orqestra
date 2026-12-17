"""A cell's supervised fleet and its live-cell settings, end to end on real workers and
PostgreSQL. Offline: the double, or OpenRouter as a dry run on the canned transport.

The last tests run a routing policy's job (DEC-085) on benchmark workers given their
routes by flag (P2-8): end to end, under the kill drill at a call boundary (DEC-076), and
on a worker started with no route flag at all.
"""

import dataclasses
import os
import signal
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.rows import TupleRow

from benchmarks import extract
from benchmarks.drills import Drill, KillDrill, run_drill, standard_workload
from benchmarks.generate import build_tasks, expected_outcome, generate_invoices
from benchmarks.live import ProviderChoice, ProviderName
from benchmarks.result import Status, WaitEnded
from benchmarks.run import (
    LIVE_MAX_ATTEMPTS,
    RATE_LIMIT_FILE_NAME,
    Cell,
    Profile,
    Running,
    extract_cap,
    run_cell,
    worker_command,
)
from benchmarks.worker import DEFAULT_CAP
from orqestra.aggregation.usage import calls_by_route, read_job_usage
from orqestra.calls.route_policy import RoutingPolicy, parse_policy, route_bound
from orqestra.persistence.snapshots import job_batch_snapshot
from orqestra.worker.fence import ExitCode
from tests.integration.test_bench_smoke_pg import DRILL_SETTINGS
from tests.integration.test_worker_process import ENVIRONMENT

pytestmark = pytest.mark.integration

STOP = 180.0
MODEL = "vendor/model-a"
# 20 tasks of 100 on the double: the job outlasts several polls.
CELL = Cell(Profile.INVOICE, size=2_000, batch=100, workers=2)
EXTRACT_CELL = Cell(Profile.EXTRACT, size=40, batch=10, workers=2)
DRY = ProviderChoice(
    name=ProviderName.OPENROUTER, model=MODEL, max_provider_calls=400, dry_run=True
)


def test_a_worker_killed_mid_cell_is_recorded_and_replaced_and_the_job_finishes(
    db: psycopg.Connection[TupleRow], schema_url: str, tmp_path: Path
) -> None:
    killed: list[int] = []

    def kill_the_first_worker_once(running: Running) -> None:
        handle = running.fleet.workers[0]
        if killed or handle.exited is not None:
            return
        os.kill(handle.process.pid, signal.SIGKILL)
        killed.append(handle.process.pid)

    record = run_cell(
        schema_url,
        CELL,
        worker_settings=ENVIRONMENT,
        raw_dir=tmp_path / "raw",
        stop_after=STOP,
        idle_window=0.5,
        hook=kill_the_first_worker_once,
    )

    assert killed
    # The fleet was refilled, so the job finished: its lost attempt came back through
    # lease expiry and recovery.
    assert record["timing"]["wait_ended"] == WaitEnded.FINISHED
    failures = record["failures"]
    (died,) = failures["exits_while_running"]
    assert (died["worker"], died["pid"], died["replaced"]) == (1, killed[0], True)
    assert died["exit_code"] not in (0, ExitCode.STALLED)
    assert died["replacement_at_s"] == died["at_s"]  # not a stall: replaced at once
    assert failures["replacements"] == 1
    assert len(failures["worker_exit_codes"]) == CELL.workers + 1
    gate = {check["name"]: check for check in record["gate"]}
    # A kill is not the watchdog's designed fail-fast, so it still fails the cell; the
    # stopped workers, the replacement included, all exited 0.
    assert not gate["worker_exits"]["passed"]
    assert gate["worker_exits"]["detail"] == {
        "exit_codes": [0, 0],
        "exits_while_running": [died["exit_code"]],
    }
    assert [name for name, check in gate.items() if not check["passed"]] == ["worker_exits"]
    assert record["status"] == Status.FAILED_CORRECTNESS
    assert (tmp_path / "raw" / "worker-3.log").is_file()


def test_an_openrouter_cell_writes_its_max_attempts_into_the_task_file(
    db: psycopg.Connection[TupleRow], schema_url: str, tmp_path: Path
) -> None:
    record = run_cell(
        schema_url,
        EXTRACT_CELL,
        worker_settings=ENVIRONMENT,
        raw_dir=tmp_path / "raw",
        stop_after=STOP,
        idle_window=0.5,
        provider=DRY,
        call_timeout="PT1S",
        prices=extract.CANNED_PRICES,
    )
    assert record["status"] == Status.COMPLETE
    attempts = db.execute("SELECT DISTINCT max_attempts FROM tasks").fetchall()
    assert attempts == [(LIVE_MAX_ATTEMPTS,)]
    provider: dict[str, Any] = record["provider"]
    assert (provider["cap"], provider["max_attempts"]) == (extract_cap(10), LIVE_MAX_ATTEMPTS)
    assert provider["rate_limit_per_s"] is None
    assert record["failures"]["exits_while_running"] == []
    assert record["failures"]["replacements"] == 0


def test_the_pacing_flags_reach_every_worker_of_a_dry_extract_cell(
    db: psycopg.Connection[TupleRow], schema_url: str, tmp_path: Path
) -> None:
    raw_dir = tmp_path / "raw"
    record = run_cell(
        schema_url,
        EXTRACT_CELL,
        worker_settings=ENVIRONMENT,
        raw_dir=raw_dir,
        stop_after=STOP,
        idle_window=0.5,
        provider=DRY,
        call_timeout="PT1S",
        prices=extract.CANNED_PRICES,
        rate_limit_per_s=Decimal(200),
    )
    assert record["status"] == Status.COMPLETE
    assert record["provider"]["rate_limit_per_s"] == "200"
    assert (raw_dir / RATE_LIMIT_FILE_NAME).is_file()  # created by the workers


# --- a routing policy's job on workers given their routes by flag (P2-8) -----------------

ROUTE_A_CAP = 2  # binds: a batch of 100 needs more provider calls than this
POLICY_CELL = Cell(Profile.INVOICE, size=1_000, batch=100, workers=2)
POLICY_INVOICES = generate_invoices(POLICY_CELL.size)
TWO_ROUTES = [
    *worker_command(Profile.INVOICE),
    "--route", "route-a", "--route", "route-b", "--route-cap", f"route-a={ROUTE_A_CAP}",
]  # fmt: skip


def _policy(*routes: dict[str, Any]) -> RoutingPolicy:
    return parse_policy(
        {
            "version": 1,
            "max_calls_per_attempt": DEFAULT_CAP,
            "retries_per_call": 0,
            "routes": list(routes),
        }
    )


TWO_ROUTE_POLICY = _policy(
    {"route_id": "route-a", "timeout_s": 1, "max_calls_per_attempt": ROUTE_A_CAP,
     "prompt_version": "bench-v1"},
    {"route_id": "route-b", "timeout_s": 1, "prompt_version": "bench-v1"},
)  # fmt: skip


def _capped_workload(policy: RoutingPolicy, cap: int) -> Any:
    """The policy's job, its oracle the invoice mix's with ``cap`` calls per attempt."""
    tasks = build_tasks(POLICY_INVOICES, POLICY_CELL.batch or 0, 3)
    expected = expected_outcome(POLICY_INVOICES, POLICY_CELL.batch or 0, cap)
    return dataclasses.replace(
        standard_workload(POLICY_INVOICES, POLICY_CELL.batch or 0),
        tasks=tasks,
        expected=expected,
        routing_policy=policy,
    )


def _route_usage(url: str, policy: RoutingPolicy) -> dict[str, int]:
    """The job's calls by route, read as ``orqestra job usage`` reads them, checked against
    its totals and its stored policy's bound for each route."""
    with psycopg.connect(url, autocommit=True) as conn:
        ((job_id,),) = conn.execute("SELECT id FROM jobs").fetchall()
        row = conn.execute("SELECT sum(max_attempts), count(*) FROM tasks").fetchone()
        assert row is not None
        attempts_total = int(row[0])
        calls_row = conn.execute("SELECT count(*) FROM provider_calls").fetchone()
        assert calls_row is not None
        with job_batch_snapshot(conn, job_id) as snapshot:
            assert snapshot is not None
            builder = read_job_usage(snapshot, read_policy=True)
    builder.finish()  # refuses a by_route that does not add up to the job's totals
    assert builder.stored_policy == policy
    by_route = dict(calls_by_route(builder.route_report().by_route))
    assert sum(by_route.values()) == calls_row[0]
    for route, calls in by_route.items():
        assert calls <= route_bound(policy, route, attempts_total), route
    return by_route


def _passes(record: dict[str, Any], drill: str) -> None:
    """Every gate check passed; a run with no drill (``none``) fails only ``injected``,
    which only an injection can pass, so its record is not complete for that alone."""
    failed = [check["name"] for check in record["gate"] if not check["passed"]]
    if drill == "none":
        assert failed == ["injected"]
        assert record["status"] == Status.FAILED_CORRECTNESS
    else:
        assert failed == []
        assert record["status"] == Status.COMPLETE
    assert record["drill"]["name"] == drill


def _refused(db: psycopg.Connection[TupleRow]) -> list[tuple[Any, ...]]:
    """Attempts failed by the routing refusal (DEC-090): RouteUnavailable or
    RoutingPolicyExceedsTiming."""
    return db.execute(
        "SELECT error_type FROM attempts WHERE error_type LIKE '%RouteUnavailable' "
        "OR error_type LIKE '%RoutingPolicyExceedsTiming'"
    ).fetchall()


def test_a_policy_job_is_served_end_to_end_by_two_route_workers(
    db: psycopg.Connection[TupleRow], schema_url: str, tmp_path: Path
) -> None:
    record = run_drill(
        schema_url,
        POLICY_CELL,
        Drill(),
        _capped_workload(TWO_ROUTE_POLICY, ROUTE_A_CAP),
        command=TWO_ROUTES,
        worker_settings=DRILL_SETTINGS,
        raw_dir=tmp_path / "raw",
        stop_after=STOP,
    )

    # The oracle is the mix's at route-a's cap: route-a's cap binds, and its invoices past
    # it go to needs_review (provider_call_cap_reached). No call moves to route-b: routing
    # is unchanged (choose_route picks the cheapest route) and nothing fails over (DEC-088).
    _passes(record, "none")
    assert _refused(db) == []
    by_route = _route_usage(schema_url, TWO_ROUTE_POLICY)
    assert set(by_route) == {"route-a"}
    cap_reached = db.execute(
        "SELECT count(*) FROM tasks t, jsonb_array_elements(t.result -> 'results') r "
        "WHERE r ->> 'reason' = 'provider_call_cap_reached'"
    ).fetchone()
    assert cap_reached is not None
    assert cap_reached[0] > 0


def test_the_kill_drill_at_a_call_boundary_keeps_a_policy_job_within_its_bounds(
    db: psycopg.Connection[TupleRow], schema_url: str, tmp_path: Path
) -> None:
    record = run_drill(
        schema_url,
        POLICY_CELL,
        KillDrill(1, at_call_boundary=True),
        _capped_workload(TWO_ROUTE_POLICY, ROUTE_A_CAP),
        command=TWO_ROUTES,
        worker_settings=DRILL_SETTINGS,
        raw_dir=tmp_path / "raw",
        stop_after=STOP,
    )

    _passes(record, "d1")
    assert record["drill"]["injected"] is True
    assert len(record["drill"]["injections"]) == 1
    assert _refused(db) == []
    by_route = _route_usage(schema_url, TWO_ROUTE_POLICY)
    assert set(by_route) == {"route-a"}
    duplicates = db.execute(
        "SELECT count(*) FROM (SELECT attempt_id, call_seq FROM provider_calls "
        "GROUP BY attempt_id, call_seq HAVING count(*) > 1) d"
    ).fetchone()
    assert duplicates == (0,)


def test_a_worker_started_without_route_flags_serves_a_one_route_policy(
    db: psycopg.Connection[TupleRow], schema_url: str, tmp_path: Path
) -> None:
    # Before P2-8 this worker passed no route_timeouts, so every policy job was refused as
    # route_unavailable. Its argv is unchanged: the default route, route-a, serves it.
    policy = _policy({"route_id": "route-a", "timeout_s": 1})
    cell = Cell(Profile.INVOICE, size=200, batch=100, workers=1)
    invoices = generate_invoices(cell.size)
    workload = dataclasses.replace(standard_workload(invoices, 100), routing_policy=policy)
    record = run_drill(
        schema_url,
        cell,
        Drill(),
        workload,
        command=worker_command(Profile.INVOICE),
        worker_settings=DRILL_SETTINGS,
        raw_dir=tmp_path / "raw",
        stop_after=STOP,
    )

    _passes(record, "none")
    assert _refused(db) == []
    assert set(_route_usage(schema_url, policy)) == {"route-a"}


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
