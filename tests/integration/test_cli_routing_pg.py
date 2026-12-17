"""``orqestra job submit --routing-policy``, ``job routing`` and ``job usage --by-route``
against real PostgreSQL (routing policy, caps and reporting, DEC-085 to DEC-089).

The commands run in-process through ``main``, as in ``test_cli_jobs_pg``. Every refusal is
checked to have stored nothing: no job, no task and no policy row.
"""

import json
import uuid
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.aggregation.usage import report_job_route_usage, report_job_usage
from orqestra.calls.route_policy import parse_policy, policy_sha256
from orqestra.cli import by_route_document, main, usage_document
from orqestra.persistence.routing_policies import read_routing_policy
from tests.integration.test_attempt_lifecycle import new_tasks
from tests.integration.test_call_budget_pg import STORED, one_closed_attempt
from tests.unit.test_cli import BIG_TASKS, FLEET, POLICY, POLICY_TASKS, PRICES

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

INVOICE_KIND = "invoice_verification"


@pytest.fixture
def cli_env(monkeypatch: pytest.MonkeyPatch, schema_url: str, db: Conn) -> Conn:
    """The CLI's database is the migrated test schema ``db`` is connected to."""
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", schema_url)
    return db


def run(capsys: pytest.CaptureFixture[str], *argv: str, code: int = 0) -> dict[str, Any]:
    assert main(list(argv)) == code
    payload: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert payload["status"] == ("ok" if code == 0 else "error")
    return payload


def write(tmp_path: Path, content: object) -> str:
    path = tmp_path / f"{uuid.uuid4().hex}.json"
    path.write_text(json.dumps(content), "utf-8")
    return str(path)


def submit(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    *options: str,
    policy: object = POLICY,
    fleet: object = FLEET,
    tasks: object = POLICY_TASKS,
    kind: str = INVOICE_KIND,
    code: int = 0,
) -> dict[str, Any]:
    return run(
        capsys,
        "job",
        "submit",
        "--kind",
        kind,
        "--routing-policy",
        write(tmp_path, policy),
        "--routes",
        write(tmp_path, fleet),
        *options,
        write(tmp_path, tasks),
        code=code,
    )


def stored_rows(db: Conn) -> tuple[int, int, int]:
    row = db.execute(
        "SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM tasks),"
        " (SELECT count(*) FROM job_routing_policies)"
    ).fetchone()
    assert row is not None
    return int(row[0]), int(row[1]), int(row[2])


def test_an_accepted_policy_is_stored_with_its_job_and_read_back_by_job_routing(
    cli_env: Conn, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = submit(capsys, tmp_path, "--estimate-prices", write(tmp_path, PRICES))
    job_id = uuid.UUID(out["job_id"])
    assert stored_rows(cli_env) == (1, 2, 1)
    assert read_routing_policy(cli_env, job_id) == parse_policy(POLICY)
    assert out["routing"]["worst_case_calls"]["attempt"] == 4
    assert out["routing"]["estimate"]["total"] == "0.0680"

    shown = run(capsys, "job", "routing", str(job_id))
    assert shown == {
        "status": "ok",
        "job_id": str(job_id),
        "policy_sha256": policy_sha256(parse_policy(POLICY)),
        "policy": POLICY,
    }


def test_nothing_about_the_estimate_is_stored(
    cli_env: Conn, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = submit(capsys, tmp_path, "--estimate-prices", write(tmp_path, PRICES))
    row = cli_env.execute(
        "SELECT policy::text FROM job_routing_policies WHERE job_id = %s", (out["job_id"],)
    ).fetchone()
    assert row is not None
    assert "0.0004" not in row[0]
    assert "estimate" not in row[0]


def test_a_replay_with_the_same_policy_returns_the_job_and_another_policy_conflicts(
    cli_env: Conn, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    key = ("--idempotency-key", "k-1")
    first = submit(capsys, tmp_path, *key)
    again = submit(capsys, tmp_path, *key)
    assert (again["job_id"], again["created"]) == (first["job_id"], False)
    other = POLICY | {"retries_per_call": 0}
    refused = submit(capsys, tmp_path, *key, policy=other, code=1)
    assert "different content" in refused["error"] or "conflict" in refused["error"]
    assert stored_rows(cli_env) == (1, 2, 1)


@pytest.mark.parametrize(
    ("change", "options"),
    [
        pytest.param(
            {"fleet": FLEET | {"routes": {"cheap": FLEET["routes"]["cheap"]}}}, (), id="missing"
        ),
        pytest.param({"tasks": BIG_TASKS}, (), id="caps"),
        pytest.param({"fleet": FLEET | {"execution_timeout_ms": 300_000}}, (), id="timing"),
        pytest.param({"kind": "supplier_totals"}, (), id="kind"),
        pytest.param(
            {"tasks": [{"task_key": "t", "payload": {"x": 1}, "max_attempts": 1}]},
            (),
            id="not-a-batch",
        ),
        pytest.param({}, ("--max-estimated-spend", "0.01"), id="spend"),
    ],
)
def test_each_refusal_stores_nothing(
    cli_env: Conn,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    change: dict[str, Any],
    options: tuple[str, ...],
) -> None:
    if options:
        options = ("--estimate-prices", write(tmp_path, PRICES), *options)
    submit(capsys, tmp_path, *options, code=1, **change)
    assert stored_rows(cli_env) == (0, 0, 0)


def test_job_routing_exits_1_for_a_job_without_a_policy_and_for_no_job(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    (task,) = new_tasks(cli_env, "t-0")
    out = run(capsys, "job", "routing", str(task.job_id), code=1)
    assert out["error"] == f"job {task.job_id} has no routing policy"
    unknown = uuid.uuid4()
    assert (
        run(capsys, "job", "routing", str(unknown), code=1)["error"] == f"job {unknown} not found"
    )


def untimed(document: dict[str, Any]) -> dict[str, Any]:
    """A document without its read time and the command's status line."""
    return {key: value for key, value in document.items() if key not in {"observed_at", "status"}}


def test_usage_by_route_adds_the_routes_of_the_same_snapshot(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    job_id = one_closed_attempt(cli_env, ["route-a", "route-a", "route-b"])
    plain = run(capsys, "job", "usage", str(job_id))
    out = run(capsys, "job", "usage", str(job_id), "--by-route")

    read = report_job_route_usage(cli_env, job_id)
    assert read is not None
    report, routes = read
    assert untimed(out) == untimed(usage_document(report)) | {"by_route": by_route_document(routes)}
    assert [(r["route_id"], r["calls"]) for r in out["by_route"]] == [
        ("route-a", 2),
        ("route-b", 1),
    ]
    assert sum(r["calls"] for r in out["by_route"]) == out["calls"]
    # Without --by-route the output is the report alone, as before.
    assert "by_route" not in plain
    plain_report = report_job_usage(cli_env, job_id)
    assert plain_report is not None
    assert untimed(plain) == untimed(usage_document(plain_report))


def test_usage_with_a_cap_checks_a_policy_job_against_its_stored_caps(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    # Rows as a worker that ignores the policy would write them: three calls on route-a
    # (cap 2) and one on route-c, which the policy does not allow.
    job_id = one_closed_attempt(cli_env, ["route-a", "route-a", "route-a", "route-c"])
    argv = ("job", "usage", str(job_id), "--by-route", "--max-provider-calls-per-attempt", "99")
    budget = run(capsys, *argv)["budget"]

    assert (budget["cap_source"], budget["cap"], budget["bound"]) == (
        "job",
        STORED.max_calls_per_attempt,
        3,
    )
    assert budget["cap_enforcement"] == "stored, and enforced by every worker at this version"
    assert [
        (r["route_id"], r["allowed"], r["bound"], r["calls"], r["over_bound"])
        for r in budget["routes"]
    ] == [
        ("route-a", True, 2, 3, True),
        ("route-b", True, 3, 0, False),
        ("route-c", False, 0, 1, True),
    ]
    # The same check without --by-route.
    assert run(capsys, *argv[:3], *argv[4:])["budget"] == budget


def test_usage_with_a_cap_for_a_job_without_a_policy_is_unchanged(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    (task,) = new_tasks(cli_env, "t-0")
    argv = ("job", "usage", str(task.job_id), "--max-provider-calls-per-attempt", "2")
    with_routes = run(capsys, *argv, "--by-route")
    without = run(capsys, *argv)
    assert with_routes["budget"] == without["budget"]
    assert set(without["budget"]) == {
        "cap", "cap_source", "max_attempts_total", "bound", "calls", "finality", "verdict",
        "unknown_reason",
    }  # fmt: skip
    assert with_routes["by_route"] == []


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
