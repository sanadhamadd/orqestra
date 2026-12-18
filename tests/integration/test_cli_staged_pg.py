"""A staged job through the `orqestra job` commands, against real PostgreSQL (P1-6).

The operator's path end to end: ``job submit`` with a stages form plans the job with
``plan_staged_job``; a worker running the built-in ``supplier_totals`` kind runs it to
its top task; ``job status`` prints one line per stage; and ``job result`` prints the
answer once the job has succeeded, which must equal a flat fold over every item. A part
that fails for good fails the job: its siblings still finish, and the waiting stages
are cancelled. A combine task whose merged result passes ``max_result_bytes`` fails the
job late (FINAL-AUDIT-P1 N1). The last test does the same as the least-privilege
application role of docs/database-roles.md, which proves its grants on ``staged_jobs``
and ``job_stages``.
"""

import json
import os
import re
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.cli import main
from orqestra.persistence.jobs import get_job_result, get_job_stages
from orqestra.worker import builtin
from orqestra.workloads.supplier_totals.totals import (
    fold,
    item_totals,
    part_totals,
    result_bytes,
    to_result,
)
from tests.integration.test_database_roles_pg import (
    ROOT,
    WAIT,
    as_role,
    cli,
    renamed,
    roles,
    sql_block,
)
from tests.integration.test_worker_process import ENVIRONMENT
from tests.integration.test_worker_runtime import (
    SETTINGS,
    TOO_LARGE,
    checked,
    eventually,
    running_worker,
)

pytestmark = pytest.mark.integration

__all__ = ["checked", "roles"]  # fixtures, imported for pytest

Conn = psycopg.Connection[TupleRow]
KIND = builtin.SUPPLIER_TOTALS
SUPPLIERS = ("Acme", "Globex", "Initech")


def items(count: int) -> list[dict[str, str]]:
    """``count`` invoices over three suppliers and two currencies, with mixed scales."""
    return [
        {
            "supplier": SUPPLIERS[i % 3],
            "currency": "EUR" if i % 2 else "USD",
            "total": f"{i}.{i % 10}" if i % 4 else f"{i * 3}.25",
        }
        for i in range(count)
    ]


def staged(count: int, **change: Any) -> dict[str, Any]:
    return {
        "items": items(count),
        "batch_size": 3,
        "fan_in": 2,
        "params": {},
        "max_result_bytes": 4096,
        "max_combine_input_bytes": 8192,
    } | change


@pytest.fixture
def cli_env(monkeypatch: pytest.MonkeyPatch, schema_url: str, checked: Conn) -> Conn:
    """The CLI's database is the migrated test schema ``checked`` is connected to."""
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", schema_url)
    return checked


@pytest.fixture
def write(tmp_path: Path) -> Callable[[object], str]:
    def write(content: object) -> str:
        path = tmp_path / f"{time.monotonic_ns()}.json"
        path.write_text(json.dumps(content), "utf-8")
        return str(path)

    return write


def run(capsys: pytest.CaptureFixture[str], *argv: str, code: int = 0) -> dict[str, Any]:
    assert main(list(argv)) == code
    payload: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert payload["status"] == ("ok" if code == 0 else "error")
    return payload


def submit(capsys: pytest.CaptureFixture[str], path: str, *options: str) -> str:
    argv = ("job", "submit", "--kind", KIND, "--max-attempts", "2", *options, path)
    job_id: str = run(capsys, *argv)["job_id"]
    return job_id


def flat(document: dict[str, Any]) -> Any:
    """The answer computed without the tree: one fold over every item."""
    return to_result(fold([item_totals(document["items"])]))


def test_a_staged_job_runs_through_the_cli_to_the_flat_fold(
    cli_env: Conn,
    schema_url: str,
    write: Callable[[object], str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    document = staged(10)  # 4 parts, then 2 combine tasks, then 1
    job_id = submit(capsys, write(document))

    before = run(capsys, "job", "status", job_id)
    assert before["job_status"] == "queued"
    assert before["stages"] == [
        {"stage": 0, "tasks": 4, "succeeded": 0, "finished": 0, "released": True},
        {"stage": 1, "tasks": 2, "succeeded": 0, "finished": 0, "released": False},
        {"stage": 2, "tasks": 1, "succeeded": 0, "finished": 0, "released": False},
    ]
    waiting = run(capsys, "job", "result", job_id, code=1)
    assert waiting["error"] == f"job {job_id} has not succeeded"
    assert waiting["stages"] == before["stages"]
    assert "result" not in waiting

    with running_worker(schema_url, builtin.handlers(SETTINGS)) as probe:
        eventually(
            lambda: run(capsys, "job", "status", job_id)["job_status"] == "succeeded",
            "the staged job",
        )
    assert probe.terminations == []

    done = run(capsys, "job", "result", job_id)
    assert done["result"] == flat(document)
    assert [line["succeeded"] for line in done["stages"]] == [4, 2, 1]
    assert all(line["released"] and line["finished"] == line["tasks"] for line in done["stages"])

    # The same snapshot read, through the library: the answer comes with its status.
    read = get_job_result(cli_env, uuid.UUID(job_id))
    assert read is not None
    assert read.result == done["result"]


def test_the_same_key_and_form_return_the_job_already_submitted(
    cli_env: Conn, write: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    # 5 items in batches of 3: two parts and one combine task whatever fan_in is
    # (from 2 up), so another fan_in would replay. Another bound is another job.
    path = write(staged(5))
    first = submit(capsys, path, "--idempotency-key", "staged-1")
    assert submit(capsys, path, "--idempotency-key", "staged-1") == first
    refused = run(
        capsys,
        "job",
        "submit",
        "--kind",
        KIND,
        "--max-attempts",
        "2",
        "--idempotency-key",
        "staged-1",
        write(staged(5, max_result_bytes=2048)),
        code=1,
    )
    assert "idempotency key" in refused["error"]
    (count,) = cli_env.execute("SELECT count(*) FROM jobs").fetchone() or (0,)
    assert count == 1


# Any UUID in its canonical text form, as the CLI prints job and task ids.
_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def _echoes(value: str, output: object) -> bool:
    """Whether ``value`` appears in ``output``'s JSON once every id is taken out."""
    return value in _UUID.sub("<id>", json.dumps(output))


def test_an_id_that_happens_to_hold_the_value_is_not_an_echo() -> None:
    job_id = "12345678-1e31-4abc-8def-0123456789ab"
    output = {"job_id": job_id, "error": f"job {job_id} has not succeeded"}
    assert not _echoes("1e3", output)
    assert _echoes("1e3", {**output, "stages": [{"total": "1e3"}]})


def settled(capsys: pytest.CaptureFixture[str], job_id: str) -> bool:
    counts = run(capsys, "job", "status", job_id)["task_counts"]
    return all(counts[state] == 0 for state in ("queued", "blocked", "running"))


def test_a_part_that_fails_for_good_fails_the_job_and_cancels_the_stages_above(
    cli_env: Conn,
    schema_url: str,
    write: Callable[[object], str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    document = staged(10)
    document["items"][4] = {"supplier": "Acme", "currency": "EUR", "total": "1e3"}  # part 1
    job_id = submit(capsys, write(document))
    with running_worker(schema_url, builtin.handlers(SETTINGS)) as probe:
        eventually(lambda: settled(capsys, job_id), "every task to settle")
    assert probe.terminations == []
    output = run(capsys, "job", "result", job_id, code=1)
    assert output["job_status"] == "failed"
    assert output["error"] == f"job {job_id} has not succeeded"
    parts, *above = output["stages"]
    assert (parts["tasks"], parts["finished"], parts["succeeded"]) == (4, 4, 3)  # siblings ran
    # The cascade's cancellations are counted as finished in their stages (DEC-080).
    assert above == [
        {"stage": 1, "tasks": 2, "succeeded": 0, "finished": 2, "released": False},
        {"stage": 2, "tasks": 1, "succeeded": 0, "finished": 1, "released": False},
    ]
    counts = output["task_counts"]
    assert (counts["succeeded"], counts["failed"], counts["cancelled"]) == (3, 1, 3)
    # The refused value is never echoed, anywhere in the output. Ids are taken out first:
    # a random UUID holds "1e3" about one time in two hundred, which is not an echo.
    assert not _echoes("1e3", output)


def test_a_combine_result_past_the_bound_fails_the_job_late(
    cli_env: Conn,
    schema_url: str,
    write: Callable[[object], str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """FINAL-AUDIT-P1 N1: both parts fit ``max_result_bytes``, and their merge does not.

    Two parts of 10 distinct suppliers each share no group, so the combine task's
    result holds all 20 groups and is larger than either part. The bound is the larger
    part's size as PostgreSQL renders it, so the parts succeed and the combine attempt
    fails for good with ``ResultTooLarge``, after every part has run.
    """
    document: dict[str, Any] = {
        "items": [
            {"supplier": f"Supplier {i:02d}", "currency": "EUR", "total": f"{i}.50"}
            for i in range(20)
        ],
        "batch_size": 10,
        "fan_in": 2,
        "params": {},
    }
    halves = (document["items"][:10], document["items"][10:])
    bound = max(
        result_bytes(part_totals({"offset": 10 * n, "items": half, "params": {}}))
        for n, half in enumerate(halves)
    )
    assert result_bytes(flat(document)) > bound  # the merge outgrows the bound its inputs fit
    document |= {"max_result_bytes": bound, "max_combine_input_bytes": 2 * bound}
    job_id = submit(capsys, write(document))

    with running_worker(schema_url, builtin.handlers(SETTINGS)) as probe:
        eventually(lambda: settled(capsys, job_id), "every task to settle")
    assert probe.terminations == []

    output = run(capsys, "job", "result", job_id, code=1)
    assert output["job_status"] == "failed"
    assert output["error"] == f"job {job_id} has not succeeded"
    assert output["stages"] == [
        {"stage": 0, "tasks": 2, "succeeded": 2, "finished": 2, "released": True},
        {"stage": 1, "tasks": 1, "succeeded": 0, "finished": 1, "released": True},
    ]
    attempts = cli_env.execute(
        "SELECT t.stage, a.attempt_number, a.state, a.failure_kind, a.error_type "
        "FROM attempts a JOIN tasks t ON t.id = a.task_id WHERE t.job_id = %s "
        "ORDER BY t.stage, t.task_key, a.attempt_number",
        (uuid.UUID(job_id),),
    ).fetchall()
    assert attempts == [
        (0, 1, "succeeded", None, None),
        (0, 1, "succeeded", None, None),
        (1, 1, "failed", "permanent", TOO_LARGE),  # one attempt: not retried
    ]


def test_a_plain_job_keeps_its_status_and_has_no_result(
    cli_env: Conn, write: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write([{"task_key": "a", "payload": {"n": 1}}])
    job_id = run(capsys, "job", "submit", "--kind", "plain", "--max-attempts", "1", path)["job_id"]
    status = run(capsys, "job", "status", job_id)
    assert "stages" not in status
    read = get_job_stages(cli_env, uuid.UUID(job_id))
    assert read is not None
    assert read.stages == ()
    output = run(capsys, "job", "result", job_id, code=1)
    assert output["error"].startswith(f"job {job_id} is not a staged job")


def test_the_application_role_submits_and_runs_a_staged_job(
    database_url: str, roles: tuple[str, str, str], tmp_path: Path
) -> None:
    owner, app, schema = roles
    owner_url, app_url = as_role(database_url, owner), as_role(database_url, app)
    assert cli(owner_url, "migrate")["status"] == "ok"
    with psycopg.connect(owner_url, autocommit=True) as conn:
        conn.execute(renamed(sql_block("after migrate"), owner, app, schema))

    document = staged(7)
    path = tmp_path / "staged.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    submitted = cli(app_url, "job", "submit", "--kind", KIND, "--max-attempts", "2", str(path))
    job_id = submitted["job_id"]
    env = {k: v for k, v in os.environ.items() if not k.startswith("ORQESTRA_")}
    env |= ENVIRONMENT | {"ORQESTRA_DATABASE_URL": app_url}
    worker = subprocess.Popen(  # a fixed command
        [sys.executable, "-m", "orqestra.cli", "worker", "run", "--kind", KIND],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + WAIT
        status: dict[str, Any] = {}
        while time.monotonic() < deadline:
            status = cli(app_url, "job", "status", job_id)
            if status.get("job_status") in {"succeeded", "failed", "cancelled"}:
                break
            assert worker.poll() is None, worker.communicate(timeout=5)
            time.sleep(0.2)
        assert status.get("job_status") == "succeeded", status
    finally:
        if worker.poll() is None:
            worker.send_signal(signal.SIGTERM)
        _, stderr = worker.communicate(timeout=WAIT)
    assert worker.returncode == 0, stderr[-2000:]
    assert cli(app_url, "job", "result", job_id)["result"] == flat(document)


def test_a_staged_job_with_shared_data_stores_it_and_status_shows_only_its_size(
    cli_env: Conn, write: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    shared = {"fx": {"EUR": "1.08"}, "secret_note": "SECRET-CONTENT"}
    job_id = submit(capsys, write(staged(4, shared=shared)))
    row = cli_env.execute(
        "SELECT data::text, size_bytes FROM job_shared_data WHERE job_id = %s", (job_id,)
    ).fetchone()
    assert row is not None
    assert json.loads(row[0]) == shared
    out = run(capsys, "job", "status", job_id)
    assert out["shared_data_bytes"] == row[1]
    assert "SECRET-CONTENT" not in json.dumps(out)
    assert [stage["stage"] for stage in out["stages"]] == [0, 1]


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
