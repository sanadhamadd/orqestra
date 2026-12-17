"""The `orqestra job` commands against real PostgreSQL (DEC-064, DEC-066).

The commands run in-process through ``main`` with ``ORQESTRA_DATABASE_URL`` pointing at a
test schema, so these tests see exactly what an operator would: one JSON line and an exit
code, with the rows the command wrote checked directly.
"""

import json
import os
import subprocess
import sys
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.aggregation.budget import read_job_call_budget
from orqestra.aggregation.invoice import summarize_invoice_job
from orqestra.aggregation.usage import report_job_usage
from orqestra.cli import main, summary_document, usage_document
from orqestra.domain.jobs import AttemptSucceeded
from orqestra.domain.leases import LeasePolicy
from orqestra.domain.retry import RetryPolicy
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.domain.states import TaskState
from orqestra.persistence.jobs import list_tasks
from orqestra.persistence.lifecycle import claim_next_attempt, complete_attempt
from tests.integration.test_attempt_lifecycle import SUCCESS, complete
from tests.integration.test_invoice_summary_pg import (
    make_handler,
    put_in_state,
    run_task,
    submit_items,
)
from tests.integration.test_job_usage_report_pg import answered, close, one_attempt, retried
from tests.unit.test_invoice_verify import ambiguous_unit, known

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

KIND = "cli.test"
# Test values only (DEC-034), never recommendations.
POLICY = LeasePolicy(lease=timedelta(minutes=5), execution_timeout=timedelta(hours=1))
RETRY = RetryPolicy(base_delay=timedelta(hours=1), max_delay=timedelta(hours=8))
TASKS: list[dict[str, Any]] = [
    {"task_key": "b", "payload": {"invoice_id": "INV-2", "lines": [1, 2.5, None]}},
    {"task_key": "a", "payload": "plain text", "max_attempts": 2},
]


@pytest.fixture
def cli_env(monkeypatch: pytest.MonkeyPatch, schema_url: str, db: Conn) -> Conn:
    """The CLI's database is the migrated test schema ``db`` is connected to."""
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", schema_url)
    return db


@pytest.fixture
def write_tasks(tmp_path: Path) -> Callable[[object], str]:
    def write(content: object) -> str:
        path = tmp_path / f"{uuid.uuid4().hex}.json"
        path.write_text(json.dumps(content), "utf-8")
        return str(path)

    return write


def run(capsys: pytest.CaptureFixture[str], *argv: str, code: int = 0) -> dict[str, Any]:
    assert main(list(argv)) == code
    payload: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert payload["status"] == ("ok" if code == 0 else "error")
    return payload


def submit(
    capsys: pytest.CaptureFixture[str], path: str, *options: str, code: int = 0
) -> dict[str, Any]:
    return run(capsys, "job", "submit", "--kind", KIND, *options, path, code=code)


def job_count(db: Conn) -> int:
    row = db.execute("SELECT count(*) FROM jobs").fetchone()
    return int(row[0]) if row else 0


def test_submit_stores_the_file_and_status_reads_it_back(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    out = submit(capsys, write_tasks(TASKS), "--max-attempts", "3", "--idempotency-key", "k-1")
    assert (out["kind"], out["idempotency_key"], out["created"]) == (KIND, "k-1", True)
    job_id = uuid.UUID(out["job_id"])
    stored = [(t.task_key, t.payload, t.max_attempts, t.state) for t in list_tasks(cli_env, job_id)]
    assert stored == [
        ("a", "plain text", 2, TaskState.QUEUED),
        ("b", {"invoice_id": "INV-2", "lines": [1, 2.5, None]}, 3, TaskState.QUEUED),
    ]
    status = run(capsys, "job", "status", str(job_id))
    assert status == {
        "status": "ok",
        "job_id": str(job_id),
        "kind": KIND,
        "idempotency_key": "k-1",
        "created_at": out["created_at"],
        "job_status": "queued",
        "task_counts": {
            "queued": 2,
            "blocked": 0,
            "running": 0,
            "succeeded": 0,
            "failed": 0,
            "cancelled": 0,
        },
    }


def test_a_resubmission_with_the_same_key_returns_the_original_job(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    first = submit(capsys, write_tasks(TASKS), "--max-attempts", "3", "--idempotency-key", "k")
    # The same tasks in another order are the same submission (DEC-025).
    again = submit(
        capsys, write_tasks(TASKS[::-1]), "--max-attempts", "3", "--idempotency-key", "k"
    )
    assert (again["job_id"], again["created"]) == (first["job_id"], False)
    assert again["created_at"] == first["created_at"]
    assert job_count(cli_env) == 1


def test_the_same_key_with_different_content_is_refused_and_stores_nothing(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    first = submit(capsys, write_tasks(TASKS), "--max-attempts", "3", "--idempotency-key", "k")
    refused = submit(
        capsys, write_tasks(TASKS), "--max-attempts", "4", "--idempotency-key", "k", code=1
    )
    assert refused["error"] == (
        f"idempotency key is already used by job {first['job_id']} with different content"
    )
    assert job_count(cli_env) == 1


def test_submissions_without_a_key_always_create_a_job(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    path = write_tasks(TASKS)
    first = submit(capsys, path, "--max-attempts", "3")
    second = submit(capsys, path, "--max-attempts", "3")
    assert first["created"]
    assert second["created"]
    assert first["job_id"] != second["job_id"]
    assert (first["idempotency_key"], second["idempotency_key"]) == (None, None)
    assert job_count(cli_env) == 2


def test_status_follows_the_tasks_through_claim_and_completion(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    out = submit(capsys, write_tasks(TASKS[1:]))
    attempt = claim_next_attempt(cli_env, "worker-1", kinds=[KIND], policy=POLICY)
    assert attempt is not None
    running = run(capsys, "job", "status", out["job_id"])
    assert running["job_status"] == "running"
    assert running["task_counts"]["running"] == 1
    complete_attempt(
        cli_env,
        attempt.id,
        generation=attempt.attempt_number,
        outcome=AttemptSucceeded({"ok": True}),
        retry_policy=RETRY,
    )
    done = run(capsys, "job", "status", out["job_id"])
    assert (done["job_status"], done["task_counts"]["succeeded"]) == ("succeeded", 1)


def test_status_of_an_unknown_job_is_refused(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    job_id = uuid.uuid4()
    assert run(capsys, "job", "status", str(job_id), code=1)["error"] == f"job {job_id} not found"


def test_a_retry_limit_out_of_range_names_the_constraint_and_stores_nothing(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    refused = submit(capsys, write_tasks(TASKS[:1]), "--max-attempts", "101", code=1)
    assert refused["error"] == (
        "the database request failed "
        "(CheckViolation, SQLSTATE 23514, constraint tasks_max_attempts_range)"
    )
    assert job_count(cli_env) == 0


def test_a_payload_the_database_rejects_is_reported_without_its_value(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    tasks = [{"task_key": "a", "payload": {"note": "secret-value\u0000"}, "max_attempts": 1}]
    assert main(["job", "submit", "--kind", KIND, write_tasks(tasks)]) == 1
    captured = capsys.readouterr()
    assert "secret-value" not in captured.out + captured.err
    assert json.loads(captured.out)["error"] == (
        "the database request failed (UntranslatableCharacter, SQLSTATE 22P05)"
    )
    assert job_count(cli_env) == 0


def test_a_kind_no_worker_runs_is_accepted_and_stays_queued(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    out = run(capsys, "job", "submit", "--kind", "unregistered.kind", write_tasks(TASKS[1:]))
    assert run(capsys, "job", "status", out["job_id"])["job_status"] == "queued"


def test_a_schema_without_migrations_is_refused_before_any_write(
    monkeypatch: pytest.MonkeyPatch,
    schema_factory: Callable[[], str],
    write_tasks: Callable[[object], str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    url = schema_factory()
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", url)
    refused = submit(capsys, write_tasks(TASKS[1:]), code=1)
    assert refused["error"].startswith("the database schema is not current: ")
    with psycopg.connect(url, autocommit=True) as conn:
        row = conn.execute("SELECT count(*) FROM pg_tables WHERE schemaname = current_schema()")
        assert row.fetchone() == (0,)


@pytest.mark.parametrize(
    ("content", "error"),
    [
        (
            '[{"task_key": "\\ud800", "payload": 1, "max_attempts": 1}]',
            "task 0: task_key cannot be encoded as UTF-8",
        ),
        (
            '[{"task_key": "a", "payload": {"k\\udfff": ["\\ud800"]}, "max_attempts": 1}]',
            "task 0: payload holds a string or key that cannot be encoded as UTF-8",
        ),
        (
            '[{"task_key": "a", "payload": [1e400], "max_attempts": 1}]',
            "TASKS_FILE is not valid JSON: "
            "a number that is not finite (NaN, Infinity or out of range) is not valid JSON",
        ),
    ],
)
def test_a_value_postgresql_cannot_take_is_refused_before_the_database(
    cli_env: Conn,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    content: str,
    error: str,
) -> None:
    path = tmp_path / "tasks.json"
    path.write_text(content, "utf-8")
    assert submit(capsys, str(path), code=1)["error"] == error
    assert job_count(cli_env) == 0


def test_a_command_line_byte_that_is_not_utf8_never_reaches_the_database(
    cli_env: Conn, schema_url: str, write_tasks: Callable[[object], str]
) -> None:
    # A real process, so the byte goes through the interpreter's own argv decoding.
    env = {**os.environ, "ORQESTRA_DATABASE_URL": schema_url}
    argv: list[str | bytes] = [sys.executable, "-m", "orqestra.cli", "job", "submit"]
    argv += [b"--kind", b"k\xff", b"--max-attempts", b"1", write_tasks(TASKS).encode()]
    done = subprocess.run(argv, env=env, capture_output=True, timeout=60, check=False)
    assert done.returncode == 1
    assert b"Traceback" not in done.stderr
    assert json.loads(done.stdout) == {
        "status": "error",
        "error": "--kind cannot be encoded as UTF-8",
    }
    assert job_count(cli_env) == 0


@pytest.mark.parametrize(
    ("options", "error"),
    [
        (["--idempotency-key", "nul\x00"], "the database request failed (DataError)"),
        (
            ["--max-attempts", str(2**70)],
            "the database request failed (NumericValueOutOfRange, SQLSTATE 22003)",
        ),
    ],
)
def test_arguments_the_database_refuses_are_reported_without_their_values(
    cli_env: Conn,
    write_tasks: Callable[[object], str],
    capsys: pytest.CaptureFixture[str],
    options: list[str],
    error: str,
) -> None:
    tasks = [{"task_key": "a", "payload": 1}]
    opts = options if "--max-attempts" in options else [*options, "--max-attempts", "1"]
    assert submit(capsys, write_tasks(tasks), *opts, code=1)["error"] == error
    assert job_count(cli_env) == 0


# --- job summary / job usage (DEC-066) ------------------------------------------------------


def untimed(document: dict[str, Any]) -> dict[str, Any]:
    """A command's output or a library document without ``status`` and ``observed_at``."""
    return {k: v for k, v in document.items() if k not in {"status", "observed_at"}}


def run_untimed(capsys: pytest.CaptureFixture[str], *argv: str) -> dict[str, Any]:
    out = run(capsys, *argv)
    datetime.fromisoformat(out["observed_at"])
    return untimed(out)


def test_summary_prints_what_summarize_invoice_job_reads(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    rejected = known()
    rejected["total"] = 14
    job = submit_items(cli_env, [known(), rejected, ambiguous_unit()], batch_size=2)
    handler = make_handler()
    for task in list_tasks(cli_env, job.id):
        run_task(cli_env, task, handler)

    out = run_untimed(capsys, "job", "summary", str(job.id))

    summary = summarize_invoice_job(cli_env, job.id)
    assert summary is not None
    assert out == untimed(summary_document(summary))
    assert (out["job_status"], out["expected_items"], out["complete"]) == ("succeeded", 3, True)
    assert (out["verified"], out["rejected"], out["provider_assisted_items"]) == (2, 1, 1)
    # Counts and identifiers only: no invoice value from any payload or result.
    assert not {"INV-1", "L1", "L2"} & set(json.dumps(out).replace('"', " ").split())


def test_summary_counts_unfinished_and_failed_tasks_as_the_library_does(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    job = submit_items(cli_env, [known(), known(), known()], batch_size=1)
    first, second, third = list_tasks(cli_env, job.id)
    run_task(cli_env, first, make_handler())
    put_in_state(cli_env, second, "failed")
    put_in_state(cli_env, third, "running")

    out = run_untimed(capsys, "job", "summary", str(job.id))

    summary = summarize_invoice_job(cli_env, job.id)
    assert summary is not None
    assert out == untimed(summary_document(summary))
    assert out["task_counts"] == {
        "queued": 0,
        "blocked": 0,
        "running": 1,
        "succeeded": 1,
        "failed": 1,
        "cancelled": 0,
    }
    assert (out["job_status"], out["unprocessed_items"], out["complete"]) == ("running", 2, False)


def test_usage_prints_what_report_job_usage_reads(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    task, *_ = retried(cli_env)

    out = run_untimed(capsys, "job", "usage", str(task.job_id))

    report = report_job_usage(cli_env, task.job_id)
    assert report is not None
    assert out == untimed(usage_document(report))
    assert "budget" not in out
    assert (out["finality"], out["calls"], out["unresolved"]) == ("lower_bound", 4, 1)
    assert out["reported_totals"] == {"credits": {"amount": "2.00", "calls": 3}}
    assert out["estimated_exposure_units"] == 5


@pytest.mark.parametrize(
    ("cap", "bound", "verdict", "reason"),
    [
        pytest.param(1, 3, "exceeded", None, id="exceeded"),
        pytest.param(2, 6, "unknown", "lower_bound", id="unknown"),
    ],
)
def test_usage_with_a_cap_adds_the_budget_check_of_read_job_call_budget(
    cli_env: Conn,
    capsys: pytest.CaptureFixture[str],
    cap: int,
    bound: int,
    verdict: str,
    reason: str | None,
) -> None:
    task, *_ = retried(cli_env)  # one task, max_attempts 3, four calls

    out = run_untimed(
        capsys, "job", "usage", str(task.job_id), "--max-provider-calls-per-attempt", str(cap)
    )

    read = read_job_call_budget(cli_env, task.job_id, cap=cap)
    assert read is not None
    assert out == untimed(usage_document(*read))
    assert out["budget"] == {
        "cap": cap,
        "cap_source": "operator",
        "max_attempts_total": 3,
        "bound": bound,
        "calls": 4,
        "finality": "lower_bound",
        "verdict": verdict,
        "unknown_reason": reason,
    }


def test_usage_with_a_cap_reads_within_for_a_closed_job(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    task, attempt = one_attempt(cli_env)
    answered(cli_env, attempt.id, 0)
    answered(cli_env, attempt.id, 1)
    close(cli_env, attempt.id, 2)
    complete(cli_env, attempt, SUCCESS)

    out = run(capsys, "job", "usage", str(task.job_id), "--max-provider-calls-per-attempt", "1")

    assert out["finality"] == "closed"
    assert (out["budget"]["bound"], out["budget"]["calls"]) == (3, 2)
    assert (out["budget"]["verdict"], out["budget"]["unknown_reason"]) == ("within", None)


@pytest.mark.parametrize(
    "command",
    [["summary"], ["usage"], ["usage", "--max-provider-calls-per-attempt", "4"]],
)
def test_summary_and_usage_refuse_an_unknown_job(
    cli_env: Conn, capsys: pytest.CaptureFixture[str], command: list[str]
) -> None:
    job_id = uuid.uuid4()
    out = run(capsys, "job", command[0], str(job_id), *command[1:], code=1)
    assert out["error"] == f"job {job_id} not found"


@pytest.mark.parametrize(
    "command",
    [["summary"], ["usage"], ["usage", "--max-provider-calls-per-attempt", "4"]],
)
def test_summary_and_usage_refuse_another_kind_without_naming_it(
    cli_env: Conn,
    write_tasks: Callable[[object], str],
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    job_id = submit(capsys, write_tasks(TASKS), "--max-attempts", "1")["job_id"]

    out = run(capsys, "job", command[0], job_id, *command[1:], code=1)

    assert out["error"] == f"job {job_id} is not an invoice_verification job"
    assert KIND not in json.dumps(out)


@pytest.mark.parametrize(
    "command",
    [["summary"], ["usage"], ["usage", "--max-provider-calls-per-attempt", "4"]],
)
def test_summary_and_usage_refuse_a_schema_without_migrations(
    monkeypatch: pytest.MonkeyPatch,
    schema_factory: Callable[[], str],
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", schema_factory())
    out = run(capsys, "job", command[0], str(uuid.uuid4()), *command[1:], code=1)
    assert out["error"].startswith("the database schema is not current: ")


def test_a_database_error_during_a_read_is_reported_without_its_message(
    cli_env: Conn, capsys: pytest.CaptureFixture[str]
) -> None:
    task, _ = one_attempt(cli_env)
    # A ledger table that is gone: the schema check passes (it reads the migration
    # record), and the usage read then fails inside its snapshot.
    cli_env.execute("ALTER TABLE attempt_usage_closures RENAME TO closures_gone")

    out = run(capsys, "job", "usage", str(task.job_id), code=1)

    assert out["error"] == "the database request failed (UndefinedTable, SQLSTATE 42P01)"


# --- shared data (P1b-3) -------------------------------------------------------------------


def shared_size(db: Conn, job_id: str) -> int | None:
    row = db.execute(
        "SELECT size_bytes FROM job_shared_data WHERE job_id = %s", (job_id,)
    ).fetchone()
    return None if row is None else int(row[0])


def test_the_task_list_form_stores_shared_data_and_status_shows_its_size(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    shared = {"rates": {"EUR": 1}, "note": "SECRET-CONTENT"}
    out = submit(capsys, write_tasks({"tasks": TASKS, "shared": shared}), "--max-attempts", "3")
    size = shared_size(cli_env, out["job_id"])
    assert size is not None
    status = run(capsys, "job", "status", out["job_id"])
    assert status["shared_data_bytes"] == size
    assert "SECRET-CONTENT" not in json.dumps(status)


def test_status_of_a_job_without_shared_data_is_unchanged(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    out = submit(capsys, write_tasks(TASKS), "--max-attempts", "3")
    status = run(capsys, "job", "status", out["job_id"])
    assert "shared_data_bytes" not in status
    assert shared_size(cli_env, out["job_id"]) is None


def test_shared_data_over_the_bound_is_refused_and_stores_nothing(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    shared = {"s": "SECRET" + "x" * MAX_SHARED_DATA_BYTES}
    path = write_tasks({"tasks": TASKS, "shared": shared})
    out = submit(capsys, path, "--max-attempts", "3", code=1)
    assert out["error"] == f"shared data is larger than {MAX_SHARED_DATA_BYTES} bytes as stored"
    assert job_count(cli_env) == 0


def test_a_replay_with_other_shared_data_is_refused_through_the_cli(
    cli_env: Conn, write_tasks: Callable[[object], str], capsys: pytest.CaptureFixture[str]
) -> None:
    options = ("--max-attempts", "3", "--idempotency-key", "shared-k")
    first = submit(capsys, write_tasks({"tasks": TASKS, "shared": {"a": 1}}), *options)
    again = submit(capsys, write_tasks({"tasks": TASKS, "shared": {"a": 1.0}}), *options)
    assert (again["job_id"], again["created"]) == (first["job_id"], False)
    refused = submit(capsys, write_tasks(TASKS), *options, code=1)
    assert refused["error"] == (
        f"idempotency key is already used by job {first['job_id']} with different content"
    )
    assert job_count(cli_env) == 1


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
