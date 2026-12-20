import argparse
import dataclasses
import errno
import io
import json
import os
import stat
import sys
import uuid
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Any, NoReturn

import psycopg
import pytest
from psycopg import errors
from pydantic import SecretStr

import orqestra
from orqestra import cli
from orqestra.aggregation.budget import (
    CallBudgetCheck,
    check_call_budget,
    check_policy_call_budget,
)
from orqestra.aggregation.fleet import (
    FleetHealth,
    FleetSnapshot,
    FleetThresholds,
    KindQueue,
    assess,
)
from orqestra.aggregation.fleet_metrics import render_openmetrics
from orqestra.aggregation.invoice import WrongJobKindError
from orqestra.aggregation.usage import (
    AttemptCapture,
    JobUsageReport,
    ProvenanceUsage,
    RouteUsage,
    RouteUsageReport,
    RungUsage,
    TokenTotal,
    UnitTotal,
    UsageAnomaly,
    UsageAnomalyCode,
    UsageFinality,
)
from orqestra.calls.recording import MAX_CALL_SEQ
from orqestra.calls.route_policy import (
    ESTIMATE_LABEL,
    cap_shortfalls,
    parse_policy,
    policy_sha256,
)
from orqestra.cli import main
from orqestra.config import Settings
from orqestra.domain.jobs import Job, JobProgress, JobStatus, JobSubmission, JsonValue
from orqestra.domain.stages import plan_staged_job
from orqestra.domain.states import AttemptState, TaskState
from orqestra.persistence.jobs import (
    IdempotencyConflictError,
    JobRead,
    StageProgress,
    SubmissionResult,
)
from orqestra.persistence.migrate import MigrationError
from orqestra.persistence.shared_data import SharedDataTooLargeError
from orqestra.worker.runtime import connect_supervisor
from orqestra.workloads.invoice.summary import Anomaly, AnomalyCode, InvoiceJobSummary

pytestmark = pytest.mark.unit


def test_version_command(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version"]) == 0
    assert capsys.readouterr().out.strip() == orqestra.__version__


def test_health_command_reports_ok(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["health"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["version"] == orqestra.__version__
    assert set(payload["settings"]) == {
        "environment",
        "log_level",
        "database_url",
        "openrouter_api_key",
    }


def test_health_never_prints_secrets(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", "postgresql://u:s3cret@db/orq")
    assert main(["health"]) == 0
    out = capsys.readouterr().out
    assert "s3cret" not in out
    assert json.loads(out)["settings"]["database_url"] == "***"


def test_health_never_prints_the_openrouter_api_key(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ORQESTRA_OPENROUTER_API_KEY", "sk-or-v1-synthetic-s3cret")
    assert main(["health"]) == 0
    out = capsys.readouterr().out
    assert "s3cret" not in out
    assert json.loads(out)["settings"]["openrouter_api_key"] == "***"


def test_health_reports_no_openrouter_api_key_by_default(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["health"]) == 0
    assert json.loads(capsys.readouterr().out)["settings"]["openrouter_api_key"] is None


def test_health_reports_invalid_configuration(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ORQESTRA_LOG_LEVEL", "LOUD")
    assert main(["health"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "error"
    assert payload["errors"]


def test_migrate_requires_database_url(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["migrate"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload == {"status": "error", "error": "ORQESTRA_DATABASE_URL is not set"}


BLANK = ["", "   ", "\t\n"]


@pytest.mark.parametrize("blank", BLANK)
def test_migrate_treats_a_blank_database_url_as_unset(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], blank: str
) -> None:
    def no_migration(dsn: str) -> NoReturn:
        pytest.fail("migrate reached a database although the URL was blank")

    monkeypatch.setattr(cli, "migrate", no_migration)
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", blank)
    assert main(["migrate"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload == {"status": "error", "error": "ORQESTRA_DATABASE_URL is not set"}


@pytest.mark.parametrize("blank", BLANK)
def test_health_reports_a_blank_secret_as_unset(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], blank: str
) -> None:
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", blank)
    monkeypatch.setenv("ORQESTRA_OPENROUTER_API_KEY", blank)
    assert main(["health"]) == 0
    settings = json.loads(capsys.readouterr().out)["settings"]
    assert settings["database_url"] is None
    assert settings["openrouter_api_key"] is None


def test_the_connection_string_refuses_a_blank_url_that_reaches_it() -> None:
    # A backstop for settings built without validation.
    settings = Settings.model_construct(database_url=SecretStr("  "))
    with pytest.raises(cli._Refused, match="ORQESTRA_DATABASE_URL is not set"):
        cli._connection_string(settings)


def test_migrate_reports_invalid_configuration(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ORQESTRA_LOG_LEVEL", "LOUD")
    assert main(["migrate"]) == 1
    assert json.loads(capsys.readouterr().out)["status"] == "error"


def test_migrate_never_echoes_a_malformed_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # libpq's own parse error would quote this token, password included.
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", "postgresql://u:s3%zzcret@127.0.0.1:1/orq")
    assert main(["migrate"]) == 1
    out = capsys.readouterr().out
    assert "s3" not in out
    assert json.loads(out)["error"] == (
        "ORQESTRA_DATABASE_URL is not a valid PostgreSQL connection string"
    )


def test_migrate_reports_unreachable_database_without_secrets(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", "postgresql://u:s3cret@127.0.0.1:1/orq")
    assert main(["migrate"]) == 1
    out = capsys.readouterr().out
    assert "s3cret" not in out
    assert json.loads(out) == {"status": "error", "error": MIGRATE_DRIVER_ERROR}


MIGRATE_DRIVER_ERROR = "the database could not be reached or migrated (OperationalError)"


@pytest.mark.parametrize("command", ["health", "migrate"])
def test_health_and_migrate_never_echo_an_invalid_setting(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], command: str
) -> None:
    # A .env line missing its newline: the log level swallows the next assignment.
    monkeypatch.setenv(
        "ORQESTRA_LOG_LEVEL", f"INFO ORQESTRA_DATABASE_URL=postgresql://u:{SECRET}@db/orq"
    )
    assert main([command]) == 1
    captured = capsys.readouterr()
    assert SECRET not in captured.out + captured.err
    errors = json.loads(captured.out)["errors"]
    assert [tuple(error["loc"]) for error in errors] == [("log_level",)]
    assert all(set(error) == {"type", "loc", "msg"} for error in errors)


@pytest.mark.parametrize(
    ("dsn", "driver_message"),
    [
        # libpq ends the user info at the first '@': host 'ss@127.0.0.1', password 'pa'.
        ("postgresql://u:pa@ss@127.0.0.1:1/orq", "failed to resolve host 'ss@127.0.0.1'"),
        # ... and the authority at the first '/': host 'app', port 'ab'.
        (
            "postgresql://app:ab/cd@127.0.0.1:5432/orq",
            'invalid integer value "ab" for connection option "port"',
        ),
    ],
)
def test_migrate_reports_a_driver_error_by_type_only(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    dsn: str,
    driver_message: str,
) -> None:
    def failing(url: str) -> NoReturn:
        raise psycopg.OperationalError(driver_message)

    monkeypatch.setattr(cli, "migrate", failing)
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", dsn)
    assert main(["migrate"]) == 1
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {"status": "error", "error": MIGRATE_DRIVER_ERROR}
    assert captured.err == ""


def test_migrate_reports_a_migration_error_in_its_own_words(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def failing(url: str) -> NoReturn:
        msg = "migration 0002_attempt_leases was edited after it was applied"
        raise MigrationError(msg)

    monkeypatch.setattr(cli, "migrate", failing)
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", URL)
    assert main(["migrate"]) == 1
    assert json.loads(capsys.readouterr().out)["error"] == (
        "migration 0002_attempt_leases was edited after it was applied"
    )


def test_unknown_command_exits_with_usage_error() -> None:
    with pytest.raises(SystemExit) as exc:
        main(["frobnicate"])
    assert exc.value.code == 2


# --- worker run (DEC-051) -----------------------------------------------------------------

# Test values only (DEC-034), never recommendations.
WORKER_ENV = {
    "ORQESTRA_WORKER_LEASE": "PT30S",
    "ORQESTRA_WORKER_EXECUTION_TIMEOUT": "PT10M",
    "ORQESTRA_WORKER_HEARTBEAT_INTERVAL": "PT5S",
    "ORQESTRA_WORKER_DB_OPERATION_TIMEOUT": "PT2S",
    "ORQESTRA_WORKER_LOCK_TIMEOUT": "PT1S",
    "ORQESTRA_WORKER_FENCE_MARGIN": "PT3S",
    "ORQESTRA_WORKER_POLL_INTERVAL": "PT1S",
    "ORQESTRA_WORKER_RECOVERY_INTERVAL": "PT10S",
    "ORQESTRA_WORKER_RECOVERY_BATCH_LIMIT": "3",
    "ORQESTRA_WORKER_SHUTDOWN_TIMEOUT": "PT30S",
    "ORQESTRA_WORKER_RETRY_BASE_DELAY": "PT1S",
    "ORQESTRA_WORKER_RETRY_MAX_DELAY": "PT1M",
}
SECRET = "s3cret-pw"
URL = f"postgresql://u:{SECRET}@127.0.0.1:1/orq"


class Started:
    """Stands in for the runtime: records what would have run, or fails if anything did."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, allowed: bool) -> None:
        self.workers: list[Any] = []
        self.allowed = allowed
        monkeypatch.setattr(cli, "Worker", self._worker)
        monkeypatch.setattr(cli, "run_until_signalled", self._run)

    def _worker(self, **kwargs: Any) -> Any:
        assert self.allowed, "a worker was created after a refused startup"
        self.workers.append(kwargs)
        return kwargs

    def _run(self, worker: Any) -> None:
        assert self.allowed, "a worker ran after a refused startup"


@pytest.fixture
def worker_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name, value in WORKER_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", URL)
    return monkeypatch


def _no_connection(*args: object, **kwargs: object) -> NoReturn:
    pytest.fail("a database was reached although the URL was refused")


def refused(capsys: pytest.CaptureFixture[str], *argv: str) -> dict[str, Any]:
    assert main(["worker", "run", *argv]) == 1
    captured = capsys.readouterr()
    assert SECRET not in captured.out + captured.err
    assert "127.0.0.1:1" not in captured.out + captured.err  # no part of the DSN
    payload: dict[str, Any] = json.loads(captured.out)
    assert payload["status"] == "error"
    return payload


def test_worker_run_requires_a_kind() -> None:
    with pytest.raises(SystemExit) as exc:
        main(["worker", "run"])
    assert exc.value.code == 2
    with pytest.raises(SystemExit) as exc:
        main(["worker"])
    assert exc.value.code == 2


def test_worker_run_needs_every_worker_setting(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(monkeypatch, allowed=False)
    payload = refused(capsys, "--kind", "diagnostic.echo")
    missing = {tuple(error["loc"]) for error in payload["errors"]}
    assert missing == {(name.removeprefix("ORQESTRA_WORKER_").lower(),) for name in WORKER_ENV}
    assert all(set(error) == {"type", "loc", "msg"} for error in payload["errors"])


def test_worker_run_never_echoes_an_invalid_setting(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(worker_env, allowed=False)
    worker_env.setenv("ORQESTRA_WORKER_LEASE", f"P{SECRET}")
    payload = refused(capsys, "--kind", "diagnostic.echo")
    assert [tuple(error["loc"]) for error in payload["errors"]] == [("lease",)]
    assert "input" not in payload["errors"][0]


def test_worker_run_refuses_settings_that_break_their_relationships(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(worker_env, allowed=False)
    worker_env.setenv("ORQESTRA_WORKER_DB_OPERATION_TIMEOUT", "PT5S")  # = heartbeat interval
    payload = refused(capsys, "--kind", "diagnostic.echo")
    assert "heartbeat_interval" in payload["errors"][0]["msg"]


@pytest.mark.parametrize("lock", ["PT2S", "PT1.9995S", "PT3S"])
def test_worker_run_refuses_a_lock_wait_that_is_not_shorter_than_a_database_call(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], lock: str
) -> None:
    Started(worker_env, allowed=False)
    worker_env.setenv("ORQESTRA_WORKER_LOCK_TIMEOUT", lock)  # 2 s database bound (DEC-050)
    (error,) = refused(capsys, "--kind", "diagnostic.echo")["errors"]
    assert "must be shorter than db_operation_timeout" in error["msg"]


@pytest.mark.parametrize(
    ("kinds", "reason"),
    [
        (["invoice.parse"], "unsupported job kinds ['invoice.parse']"),
        (["diagnostic.echo", "Diagnostic.Echo"], "unsupported job kinds ['Diagnostic.Echo']"),
        ([" "], "invalid --kind: a kind must not be blank"),
    ],
)
def test_worker_run_refuses_kinds_it_cannot_run(
    worker_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    kinds: list[str],
    reason: str,
) -> None:
    Started(worker_env, allowed=False)
    argv = [arg for kind in kinds for arg in ("--kind", kind)]
    assert reason in refused(capsys, *argv)["error"]


def test_worker_run_refuses_diagnostic_handlers_in_production(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(worker_env, allowed=False)
    worker_env.setenv("ORQESTRA_ENVIRONMENT", "production")
    payload = refused(capsys, "--kind", "diagnostic.echo", "--kind", "diagnostic.wait")
    assert payload["error"] == (
        "diagnostic handlers are refused in production: ['diagnostic.echo', 'diagnostic.wait']"
    )


def test_worker_run_requires_a_database_url(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(worker_env, allowed=False)
    worker_env.delenv("ORQESTRA_DATABASE_URL")
    assert refused(capsys, "--kind", "diagnostic.echo")["error"] == (
        "ORQESTRA_DATABASE_URL is not set"
    )


@pytest.mark.parametrize("blank", BLANK)
def test_worker_run_treats_a_blank_database_url_as_unset(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], blank: str
) -> None:
    Started(worker_env, allowed=False)
    worker_env.setattr(psycopg, "connect", _no_connection)
    worker_env.setenv("ORQESTRA_DATABASE_URL", blank)
    assert refused(capsys, "--kind", "diagnostic.echo")["error"] == (
        "ORQESTRA_DATABASE_URL is not set"
    )


def test_worker_run_never_echoes_a_malformed_url(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(worker_env, allowed=False)
    worker_env.setenv("ORQESTRA_DATABASE_URL", f"postgresql://u:{SECRET}%zz@127.0.0.1:1/orq")
    assert refused(capsys, "--kind", "diagnostic.echo")["error"] == (
        "ORQESTRA_DATABASE_URL is not a valid PostgreSQL connection string"
    )


def test_worker_run_refuses_an_unreachable_database_without_secrets(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(worker_env, allowed=False)
    payload = refused(capsys, "--kind", "diagnostic.echo")  # nothing listens on port 1
    assert payload["error"] == "the database could not be reached or read (OperationalError)"


def test_worker_run_refuses_a_schema_that_is_not_current(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Started(worker_env, allowed=False)

    class Conn:
        def __enter__(self) -> "Conn":
            return self

        def __exit__(self, *exc: object) -> None:
            pass

    def behind(conn: object) -> None:
        msg = "schema 'public' is behind; pending migrations: 0003_cancellation_grace"
        raise MigrationError(msg)

    worker_env.setattr(cli, "connect_supervisor", lambda dsn, settings: Conn())
    worker_env.setattr(cli, "verify_current", behind)
    assert refused(capsys, "--kind", "diagnostic.echo")["error"] == (
        "the database schema is not current: "
        "schema 'public' is behind; pending migrations: 0003_cancellation_grace"
    )


def test_worker_run_starts_the_requested_kinds_after_a_current_preflight(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    started = Started(worker_env, allowed=True)
    checked: list[object] = []

    class Conn:
        def __enter__(self) -> "Conn":
            return self

        def __exit__(self, *exc: object) -> None:
            pass

    worker_env.setattr(cli, "connect_supervisor", lambda dsn, settings: Conn())
    worker_env.setattr(cli, "verify_current", checked.append)
    assert main(["worker", "run", "--kind", "diagnostic.wait", "--kind", "diagnostic.wait"]) == 0
    assert len(checked) == 1  # the preflight ran first
    ((worker,),) = [tuple(started.workers)]
    assert worker["registry"].kinds == ("diagnostic.wait",)  # exact, deduplicated
    assert worker["settings"].lease == timedelta(seconds=30)
    # The worker connects as the preflight did (stood in for here), with the same settings.
    assert worker["connect"].func is vars(cli)["connect_supervisor"]
    assert worker["connect"].args == (URL, worker["settings"])
    assert capsys.readouterr().out == ""


def test_the_cli_connects_with_the_supervisors_bounds() -> None:
    # Unpatched, that is the runtime's own: statement, lock and idle bounds (DEC-050).
    assert vars(cli)["connect_supervisor"] is connect_supervisor


# --- job submit / job status (DEC-064) ------------------------------------------------------

JOB_ID = uuid.UUID("0b9f3c52-6a4e-4d4b-9a51-2f1f0e9c7d10")
CREATED_AT = datetime(2026, 11, 6, 16, 0, tzinfo=UTC)
NOT_FINITE = (
    "TASKS_FILE is not valid JSON: "
    "a number that is not finite (NaN, Infinity or out of range) is not valid JSON"
)
TASKS: list[dict[str, Any]] = [
    {"task_key": "invoice-1", "payload": {"invoice_id": "INV-1"}, "max_attempts": 3},
    {"task_key": "invoice-2", "payload": {"invoice_id": "INV-2"}},
]


class Database:
    """Stands in for PostgreSQL: records what the job commands did, or fails if they connected."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, allowed: bool = True) -> None:
        self.allowed = allowed
        self.submissions: list[JobSubmission] = []
        self.verified = 0
        self.result = SubmissionResult(Job(JOB_ID, "invoice_verification", "k-1", CREATED_AT), True)
        self.progress: JobProgress | None = None
        self.stages: tuple[StageProgress, ...] = ()
        self.top_result: JsonValue | None = None
        self.shared_bytes: int | None = None
        monkeypatch.setattr(psycopg, "connect", self._connect)
        monkeypatch.setattr(cli, "read_job_for_attempt", self._read_job_for_attempt)
        monkeypatch.setattr(cli, "verify_current", self._verify)
        monkeypatch.setattr(cli, "submit_job", self._submit)
        monkeypatch.setattr(cli, "get_job_stages", self._get_job_stages)
        monkeypatch.setattr(cli, "get_job_result", self._get_job_result)

    def _connect(self, dsn: str, *, autocommit: bool) -> "Database":
        assert self.allowed, "the database was reached after a refusal"
        assert (dsn, autocommit) == (URL, True)
        return self

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def _verify(self, conn: object) -> None:
        self.verified += 1

    def _submit(self, conn: object, submission: JobSubmission) -> SubmissionResult:
        assert self.verified == 1, "submitted before the schema check"
        self.submissions.append(submission)
        return self.result

    def _get_job_stages(self, conn: object, job_id: uuid.UUID) -> JobRead | None:
        assert self.verified == 1, "read before the schema check"
        if self.progress is None:
            return None
        return JobRead(self.result.job, CREATED_AT, self.progress, self.stages)

    def _read_job_for_attempt(
        self, conn: object, job_id: uuid.UUID
    ) -> tuple[Job, int | None] | None:
        assert self.verified == 1, "read before the schema check"
        return None if self.progress is None else (self.result.job, self.shared_bytes)

    def _get_job_result(self, conn: object, job_id: uuid.UUID) -> JobRead | None:
        read = self._get_job_stages(conn, job_id)
        if read is None or not read.stages or read.progress.status is not JobStatus.SUCCEEDED:
            return read
        return dataclasses.replace(read, result=self.top_result)


@pytest.fixture
def job_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", URL)
    return monkeypatch


ALL_JOB_COMMANDS = [
    ["submit"],
    ["status", str(JOB_ID)],
    ["summary", str(JOB_ID)],
    ["usage", str(JOB_ID)],
    ["usage", str(JOB_ID), "--max-provider-calls-per-attempt", "4"],
]


def tasks_file(tmp_path: Path, content: object) -> str:
    path = tmp_path / "tasks.json"
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content if isinstance(content, str) else json.dumps(content), "utf-8")
    return str(path)


def job_output(capsys: pytest.CaptureFixture[str], argv: list[str], code: int) -> dict[str, Any]:
    assert main(argv) == code
    captured = capsys.readouterr()
    assert SECRET not in captured.out + captured.err
    assert "127.0.0.1:1" not in captured.out + captured.err  # no part of the DSN
    payload: dict[str, Any] = json.loads(captured.out)
    assert payload["status"] == ("ok" if code == 0 else "error")
    return payload


def job_argv(tmp_path: Path, command: list[str]) -> list[str]:
    """``job submit`` with a valid tasks file and retry limit, or ``job status``."""
    if command[0] == "submit":
        return ["job", "submit", "--kind", "k", "--max-attempts", "1", tasks_file(tmp_path, TASKS)]
    return ["job", *command]


def submit_refused(
    capsys: pytest.CaptureFixture[str], path: str, *options: str, kind: str = "invoice_verification"
) -> str:
    error: str = job_output(capsys, ["job", "submit", "--kind", kind, *options, path], 1)["error"]
    return error


@pytest.mark.parametrize(
    "argv",
    [
        ["job"],
        ["job", "submit", "tasks.json"],
        ["job", "submit", "--kind", "k"],
        ["job", "submit", "--kind", "k", "--max-attempts", "3.5", "tasks.json"],
        ["job", "status"],
        ["job", "status", "not-a-uuid"],
        ["job", "summary"],
        ["job", "summary", "not-a-uuid"],
        ["job", "usage"],
        ["job", "usage", str(JOB_ID), "--max-provider-calls-per-attempt", "1.5"],
        ["job", "usage", str(JOB_ID), "--max-provider-calls-per-attempt"],
    ],
)
def test_job_commands_report_usage_errors_through_argparse(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2


def test_job_submit_submits_the_file_through_submit_job(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    argv = ["job", "submit", "--kind", "invoice_verification", "--idempotency-key", "k-1"]
    payload = job_output(capsys, [*argv, "--max-attempts", "5", tasks_file(tmp_path, TASKS)], 0)
    assert payload == {
        "status": "ok",
        "job_id": str(JOB_ID),
        "kind": "invoice_verification",
        "idempotency_key": "k-1",
        "created": True,
        "created_at": "2026-11-06T16:00:00+00:00",
    }
    ((submission,),) = [tuple(db.submissions)]
    assert submission.kind == "invoice_verification"
    assert submission.idempotency_key == "k-1"
    # A task's own retry limit wins over --max-attempts.
    assert [(t.task_key, t.payload, t.max_attempts) for t in submission.tasks] == [
        ("invoice-1", {"invoice_id": "INV-1"}, 3),
        ("invoice-2", {"invoice_id": "INV-2"}, 5),
    ]


def test_job_submit_reports_a_replayed_submission(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    db.result = SubmissionResult(db.result.job, False)
    argv = ["job", "submit", "--kind", "invoice_verification", "--idempotency-key", "k-1"]
    payload = job_output(capsys, [*argv, "--max-attempts", "3", tasks_file(tmp_path, TASKS)], 0)
    assert (payload["job_id"], payload["created"]) == (str(JOB_ID), False)


def test_job_submit_reads_standard_input_for_a_dash(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    stdin = io.TextIOWrapper(io.BytesIO(json.dumps(TASKS[:1]).encode()), encoding="utf-8")
    job_env.setattr(sys, "stdin", stdin)
    job_output(capsys, ["job", "submit", "--kind", "k", "-"], 0)
    assert [t.task_key for t in db.submissions[0].tasks] == ["invoice-1"]
    assert db.submissions[0].idempotency_key is None


@pytest.mark.parametrize(
    ("content", "error"),
    [
        (b"\xff[]", "TASKS_FILE is not UTF-8"),
        ("[{", "TASKS_FILE is not valid JSON: Expecting property name enclosed in double quotes"),
        ('[{"task_key": "a", "payload": NaN, "max_attempts": 1}]', NOT_FINITE),
        ('[{"task_key": "a", "payload": Infinity, "max_attempts": 1}]', NOT_FINITE),
        ('[{"task_key": "a", "payload": -Infinity, "max_attempts": 1}]', NOT_FINITE),
        # Overflowing literals parse to infinity, which PostgreSQL would refuse.
        ('[{"task_key": "a", "payload": [1, 1e400], "max_attempts": 1}]', NOT_FINITE),
        ('[{"task_key": "a", "payload": {"x": -1e400}, "max_attempts": 1}]', NOT_FINITE),
        ('[{"task_key": "a", "payload": 1.5E+309, "max_attempts": 1}]', NOT_FINITE),
        # A lone surrogate is valid JSON but has no UTF-8 encoding for the database.
        (
            '[{"task_key": "\\ud800", "payload": 1, "max_attempts": 1}]',
            "task 0: task_key cannot be encoded as UTF-8",
        ),
        (
            '[{"task_key": "a", "payload": {"x": [{"y": "ok \\udfff"}]}, "max_attempts": 1}]',
            "task 0: payload holds a string or key that cannot be encoded as UTF-8",
        ),
        (
            '[{"task_key": "a", "payload": {"x": {"\\udc80": 1}}, "max_attempts": 1}]',
            "task 0: payload holds a string or key that cannot be encoded as UTF-8",
        ),
        (
            '[{"task_key": "a", "payload": "\\ud800", "max_attempts": 1}]',
            "task 0: payload holds a string or key that cannot be encoded as UTF-8",
        ),
        (
            '[{"task_key": "a", "payload": {"x": 1, "x": 2}, "max_attempts": 1}]',
            "TASKS_FILE is not valid JSON: an object repeats a key",
        ),
        ("[" * 100_000 + "]" * 100_000, "TASKS_FILE is nested too deeply"),
        (
            {"tasks": TASKS, "items": []},
            "the task list has unknown fields ['items']; allowed: ['shared', 'tasks']",
        ),
        ({"tasks": {"SECRET": 1}}, "tasks must be a JSON array"),
        ({"tasks": TASKS, "shared": ["SECRET"]}, "shared must be a JSON object"),
        (7, "TASKS_FILE must hold a JSON array of tasks, or a staged job's JSON object"),
        ([], "a job submission needs at least one task"),
        (["a"], "task 0 must be a JSON object"),
        (
            [TASKS[0], {**TASKS[0], "task_key": "b", "maxattempts": 2}],
            "task 1 has unknown fields ['maxattempts']; "
            "allowed: ['max_attempts', 'payload', 'task_key']",
        ),
        ([{"payload": {}, "max_attempts": 1}], "task 0 is missing ['task_key']"),
        ([{"task_key": "a"}], "task 0 is missing ['payload']"),
        ([{"task_key": 1, "payload": {}, "max_attempts": 1}], "task 0: task_key must be a string"),
        (
            [{"task_key": "a", "payload": {}, "max_attempts": True}],
            "max_attempts must be an integer",
        ),
        (
            [{"task_key": "a", "payload": {}, "max_attempts": 3.0}],
            "max_attempts must be an integer",
        ),
        (
            [{"task_key": "a", "payload": {}, "max_attempts": "3"}],
            "max_attempts must be an integer",
        ),
        (
            [{"task_key": "a", "payload": {}}],
            "task 0 sets no max_attempts and --max-attempts was not given",
        ),
        (
            [TASKS[0], TASKS[0]],
            "task keys must be unique within a job; repeated: ['invoice-1']",
        ),
    ],
)
def test_job_submit_refuses_a_bad_file_before_reaching_the_database(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    content: object,
    error: str,
) -> None:
    Database(job_env, allowed=False)
    assert error in submit_refused(capsys, tasks_file(tmp_path, content))


def test_job_submit_never_echoes_the_file_content(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    content = '[{"task_key": "a", "payload": {"card": "4111-secret"}, "max_attempts": 1} oops'
    error = submit_refused(capsys, tasks_file(tmp_path, content))
    assert error.startswith("TASKS_FILE is not valid JSON")
    assert "4111" not in error


def test_job_submit_refuses_a_missing_file(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    error = submit_refused(capsys, str(tmp_path / "absent.json"))
    assert error == "cannot read TASKS_FILE: No such file or directory"


@pytest.mark.parametrize(("kind", "error"), [("  ", "a kind must not be blank"), ("a\x00", "NUL")])
def test_job_submit_refuses_an_invalid_kind(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    kind: str,
    error: str,
) -> None:
    Database(job_env, allowed=False)
    message = submit_refused(capsys, tasks_file(tmp_path, TASKS), "--max-attempts", "1", kind=kind)
    assert message.startswith("invalid --kind: ")
    assert error in message


@pytest.mark.parametrize("command", ALL_JOB_COMMANDS)
def test_job_commands_refuse_missing_or_invalid_settings(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    Database(job_env, allowed=False)
    argv = job_argv(tmp_path, command)
    job_env.setenv("ORQESTRA_LOG_LEVEL", "LOUD")
    assert job_output(capsys, argv, 1)["errors"]
    job_env.delenv("ORQESTRA_LOG_LEVEL")
    job_env.delenv("ORQESTRA_DATABASE_URL")
    assert job_output(capsys, argv, 1)["error"] == "ORQESTRA_DATABASE_URL is not set"
    job_env.setenv("ORQESTRA_DATABASE_URL", f"postgresql://u:{SECRET}%zz@127.0.0.1:1/orq")
    assert job_output(capsys, argv, 1)["error"] == (
        "ORQESTRA_DATABASE_URL is not a valid PostgreSQL connection string"
    )


@pytest.mark.parametrize("command", ALL_JOB_COMMANDS)
def test_job_commands_report_an_unreachable_database_without_secrets(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    argv = job_argv(tmp_path, command)
    # Nothing listens on port 1; the driver's own message would name the host.
    payload = job_output(capsys, argv, 1)
    assert payload["error"] == "the database request failed (OperationalError)"


def test_job_commands_refuse_a_schema_that_is_not_current(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)

    def behind(conn: object) -> None:
        msg = "schema 'public' is behind; pending migrations: 0005_provider_usage"
        raise MigrationError(msg)

    job_env.setattr(cli, "verify_current", behind)
    assert job_output(capsys, ["job", "status", str(JOB_ID)], 1)["error"] == (
        "the database schema is not current: "
        "schema 'public' is behind; pending migrations: 0005_provider_usage"
    )


def test_job_submit_reports_an_idempotency_conflict(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)

    def conflict(conn: object, submission: JobSubmission) -> SubmissionResult:
        raise IdempotencyConflictError("k-1", JOB_ID)

    job_env.setattr(cli, "submit_job", conflict)
    error = submit_refused(capsys, tasks_file(tmp_path, TASKS), "--max-attempts", "1")
    assert error == f"idempotency key is already used by job {JOB_ID} with different content"


def test_job_submit_reports_a_constraint_by_name_and_never_its_values(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)

    class Violation(errors.CheckViolation):
        sqlstate = "23514"

        @property
        def diag(self) -> Any:
            return type("Diag", (), {"constraint_name": "tasks_max_attempts_range"})()

    def violate(conn: object, submission: JobSubmission) -> SubmissionResult:
        msg = "new row violates check constraint; Failing row contains (secret-value)"
        raise Violation(msg)

    job_env.setattr(cli, "submit_job", violate)
    error = submit_refused(capsys, tasks_file(tmp_path, TASKS), "--max-attempts", "101")
    assert error == (
        "the database request failed "
        "(Violation, SQLSTATE 23514, constraint tasks_max_attempts_range)"
    )


def test_job_submit_reports_other_database_errors_by_type_and_sqlstate(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)

    def untranslatable(conn: object, submission: JobSubmission) -> SubmissionResult:
        msg = "unsupported Unicode escape sequence near secret-value"
        raise errors.UntranslatableCharacter(msg)

    job_env.setattr(cli, "submit_job", untranslatable)
    error = submit_refused(capsys, tasks_file(tmp_path, TASKS), "--max-attempts", "1")
    assert error == "the database request failed (UntranslatableCharacter, SQLSTATE 22P05)"
    assert "secret-value" not in error


def test_job_status_prints_the_derived_status_and_every_count(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    counts = dict.fromkeys(TaskState, 0) | {TaskState.QUEUED: 1, TaskState.RUNNING: 2}
    db.progress = JobProgress(JOB_ID, JobStatus.RUNNING, MappingProxyType(counts))
    assert job_output(capsys, ["job", "status", str(JOB_ID)], 0) == {
        "status": "ok",
        "job_id": str(JOB_ID),
        "kind": "invoice_verification",
        "idempotency_key": "k-1",
        "created_at": "2026-11-06T16:00:00+00:00",
        "job_status": "running",
        "task_counts": {
            "queued": 1,
            "blocked": 0,
            "running": 2,
            "succeeded": 0,
            "failed": 0,
            "cancelled": 0,
        },
    }
    assert db.submissions == []


def test_job_submit_accepts_valid_surrogate_pairs_and_large_finite_numbers(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    # A surrogate pair is one character; only a lone surrogate is refused.
    content = (
        '[{"task_key": "\\ud83d\\ude00", "payload": {"\\u00e9": [1.7e308, -1e-400, 10]},'
        ' "max_attempts": 1}]'
    )
    job_output(capsys, ["job", "submit", "--kind", "k", tasks_file(tmp_path, content)], 0)
    (task,) = db.submissions[0].tasks
    assert task.task_key == "\N{GRINNING FACE}"
    assert task.payload == {"\u00e9": [1.7e308, -0.0, 10]}


def test_job_submit_checks_a_deeply_nested_payload_without_recursion(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    depth = 500
    payload = "[" * depth + '"\\ud800"' + "]" * depth
    content = f'[{{"task_key": "a", "payload": {payload}, "max_attempts": 1}}]'
    assert submit_refused(capsys, tasks_file(tmp_path, content)) == (
        "task 0: payload holds a string or key that cannot be encoded as UTF-8"
    )


def test_job_submit_reports_a_payload_too_deep_to_encode_in_one_line(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # psycopg re-encodes the payload on a deeper stack than the parser used.
    Database(job_env)

    def too_deep(conn: object, submission: JobSubmission) -> SubmissionResult:
        msg = "maximum recursion depth exceeded while encoding a JSON object"
        raise RecursionError(msg)

    job_env.setattr(cli, "submit_job", too_deep)
    argv = ["job", "submit", "--kind", "k", "--max-attempts", "1", tasks_file(tmp_path, TASKS)]
    assert main(argv) == 1
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {
        "status": "error",
        "error": "a value is nested too deeply to send to the database",
    }
    assert captured.err == ""


@pytest.mark.parametrize("option", ["--kind", "--idempotency-key"])
def test_job_submit_refuses_an_argument_that_is_not_utf8(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str], option: str
) -> None:
    Database(job_env, allowed=False)
    # A byte that is not UTF-8 on the command line, such as $'\xff', arrives as a surrogate.
    argv = ["job", "submit", "--kind", "k", "--max-attempts", "1", tasks_file(tmp_path, TASKS)]
    if option == "--kind":
        argv[3] = "k\udcff"
    else:
        argv[2:2] = [option, "key-\udcff"]
    payload = job_output(capsys, argv, 1)
    assert payload["error"] == f"{option} cannot be encoded as UTF-8"


def test_job_submit_maps_an_encoding_failure_at_the_database_to_an_error_line(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)

    def unencodable(conn: object, submission: JobSubmission) -> SubmissionResult:
        raise UnicodeEncodeError("utf-8", "\ud800", 0, 1, "surrogates not allowed")

    job_env.setattr(cli, "submit_job", unencodable)
    error = submit_refused(capsys, tasks_file(tmp_path, TASKS), "--max-attempts", "1")
    assert error == "a value cannot be encoded as UTF-8 for the database"


@pytest.mark.parametrize(
    "argv",
    [["job", "status", str(JOB_ID)], ["migrate"], ["worker", "run", "--kind", "diagnostic.echo"]],
)
def test_a_database_url_that_is_not_utf8_is_reported_as_invalid(
    worker_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    Started(worker_env, allowed=False)
    Database(worker_env, allowed=False)
    # A byte that is not UTF-8 in the environment arrives as a lone surrogate.
    worker_env.setenv("ORQESTRA_DATABASE_URL", f"postgresql://u:{SECRET}\udcff@127.0.0.1:1/orq")
    assert main(argv) == 1
    out = capsys.readouterr().out
    assert SECRET not in out
    assert json.loads(out) == {
        "status": "error",
        "error": "ORQESTRA_DATABASE_URL is not a valid PostgreSQL connection string",
    }


@pytest.mark.parametrize("command", ALL_JOB_COMMANDS)
@pytest.mark.parametrize("blank", BLANK)
def test_job_commands_treat_a_blank_database_url_as_unset(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
    blank: str,
) -> None:
    Database(job_env, allowed=False)
    job_env.setenv("ORQESTRA_DATABASE_URL", blank)
    argv = job_argv(tmp_path, command)
    assert job_output(capsys, argv, 1)["error"] == "ORQESTRA_DATABASE_URL is not set"


def test_job_status_refuses_a_job_without_tasks(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    db.progress = JobProgress(JOB_ID, JobStatus.QUEUED, MappingProxyType({}))  # the job exists

    def no_tasks(conn: object, job_id: uuid.UUID) -> NoReturn:
        msg = "a job has at least one task"  # as derive_job_status raises it
        raise ValueError(msg)

    job_env.setattr(cli, "get_job_stages", no_tasks)
    assert main(["job", "status", str(JOB_ID)]) == 1
    captured = capsys.readouterr()
    assert captured.err == ""
    [line] = captured.out.splitlines()
    assert json.loads(line) == {"status": "error", "error": f"job {JOB_ID} has no tasks"}


def test_job_status_refuses_an_unknown_job(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)
    assert job_output(capsys, ["job", "status", str(JOB_ID)], 1)["error"] == (
        f"job {JOB_ID} not found"
    )


# --- job summary / job usage (DEC-066) ------------------------------------------------------

INVOICE_JOB = Job(JOB_ID, "invoice_verification", "k-1", CREATED_AT)
OBSERVED_AT = datetime(2026, 11, 7, 9, 30, tzinfo=UTC)
TASK_COUNTS = dict.fromkeys(TaskState, 0) | {TaskState.SUCCEEDED: 2, TaskState.FAILED: 1}
SUMMARY = InvoiceJobSummary(
    job=INVOICE_JOB,
    observed_at=OBSERVED_AT,
    job_status=JobStatus.FAILED,
    task_counts=MappingProxyType(TASK_COUNTS),
    expected_items=9,
    verified=3,
    rejected=1,
    needs_review=1,
    malformed=0,
    provider_assisted_items=2,
    unprocessed_items=3,
    missing_items=0,
    invalid_items=1,
    anomalies=MappingProxyType(dict.fromkeys(AnomalyCode, 0) | {AnomalyCode.ITEM_INVALID: 1}),
    anomaly_samples=(Anomaly(AnomalyCode.ITEM_INVALID, "invoices-0002", 7),),
)
NO_UNITS: MappingProxyType[str, UnitTotal] = MappingProxyType({})
TOTALS = MappingProxyType(
    {"credits": UnitTotal(Decimal("1.75"), 2), "tiny": UnitTotal(Decimal("1E-7"), 1)}
)


def provenance(attempts: int = 0, calls: int = 0, **totals: UnitTotal) -> ProvenanceUsage:
    return ProvenanceUsage(attempts, calls, calls, 0, 0, MappingProxyType(totals))


REPORT = JobUsageReport(
    job=INVOICE_JOB,
    observed_at=OBSERVED_AT,
    job_status=JobStatus.SUCCEEDED,
    finality=UsageFinality.LOWER_BOUND,
    attempts_by_capture=MappingProxyType(
        dict.fromkeys(AttemptCapture, 0) | {AttemptCapture.CLOSED: 2, AttemptCapture.LOWER_BOUND: 1}
    ),
    unclosed_attempts=1,
    calls=4,
    answered=3,
    failed=0,
    unresolved=1,
    settled_without_reported_usage=0,
    reported_totals=TOTALS,
    by_attempt_state=MappingProxyType(
        {state: provenance() for state in AttemptState}
        | {AttemptState.SUCCEEDED: provenance(3, 3, **TOTALS)}
    ),
    late_intents=0,
    late_results=1,
    estimated_exposure_units=5,
    unresolved_without_estimate=0,
    assisted_items=2,
    assisted_checked_tasks=1,
    assisted_unchecked_tasks=1,
    anomalies=MappingProxyType(
        dict.fromkeys(UsageAnomalyCode, 0) | {UsageAnomalyCode.CLOSURE_CONTRADICTED: 1}
    ),
    anomaly_samples=(UsageAnomaly(UsageAnomalyCode.CLOSURE_CONTRADICTED, "invoices-0001", 2),),
)
EXPECTED_SUMMARY = {
    "status": "ok",
    "job_id": str(JOB_ID),
    "kind": "invoice_verification",
    "observed_at": "2026-11-07T09:30:00+00:00",
    "job_status": "failed",
    "task_counts": {
        "queued": 0,
        "blocked": 0,
        "running": 0,
        "succeeded": 2,
        "failed": 1,
        "cancelled": 0,
    },
    "expected_items": 9,
    "processed_items": 5,
    "verified": 3,
    "rejected": 1,
    "needs_review": 1,
    "malformed": 0,
    "provider_assisted_items": 2,
    "unprocessed_items": 3,
    "missing_items": 0,
    "invalid_items": 1,
    "finished": True,
    "integrity_ok": False,
    "complete": False,
    "anomalies": {code.value: int(code is AnomalyCode.ITEM_INVALID) for code in AnomalyCode},
    "anomaly_samples": [{"code": "item_invalid", "task_key": "invoices-0002", "index": 7}],
}
EMPTY_STATE = {
    "attempts": 0,
    "calls": 0,
    "answered": 0,
    "failed": 0,
    "unresolved": 0,
    "reported_totals": {},
}
EXPECTED_TOTALS = {
    "credits": {"amount": "1.75", "calls": 2},
    "tiny": {"amount": "0.0000001", "calls": 1},
}
EXPECTED_USAGE = {
    "status": "ok",
    "job_id": str(JOB_ID),
    "kind": "invoice_verification",
    "observed_at": "2026-11-07T09:30:00+00:00",
    "job_status": "succeeded",
    "finished": True,
    "finality": "lower_bound",
    "attempts_by_capture": {"open": 0, "closed": 2, "lower_bound": 1, "not_captured": 0},
    "unclosed_attempts": 1,
    "calls": 4,
    "answered": 3,
    "failed": 0,
    "unresolved": 1,
    "settled_without_reported_usage": 0,
    "reported_totals": EXPECTED_TOTALS,
    "by_attempt_state": {state.value: EMPTY_STATE for state in AttemptState}
    | {
        "succeeded": EMPTY_STATE
        | {"attempts": 3, "calls": 3, "answered": 3, "reported_totals": EXPECTED_TOTALS}
    },
    "late_intents": 0,
    "late_results": 1,
    "estimated_exposure_units": 5,
    "unresolved_without_estimate": 0,
    "assisted_items": 2,
    "assisted_checked_tasks": 1,
    "assisted_unchecked_tasks": 1,
    "anomalies": {"closure_contradicted": 1, "assisted_exceeds_answered": 0},
    "anomaly_samples": [
        {"code": "closure_contradicted", "task_key": "invoices-0001", "attempt_number": 2}
    ],
}


class Reports:
    """Stands in for the summary, usage and budget reads; each must follow the schema check."""

    def __init__(self, db: Database, monkeypatch: pytest.MonkeyPatch) -> None:
        self.db = db
        self.found = True
        self.calls: list[tuple[str, uuid.UUID, int | None]] = []
        monkeypatch.setattr(cli, "summarize_invoice_job", self._summary)
        monkeypatch.setattr(cli, "report_job_usage", self._usage)
        monkeypatch.setattr(cli, "read_job_call_budget", self._budget)

    def _read(self, name: str, job_id: uuid.UUID, cap: int | None = None) -> None:
        assert self.db.verified == 1, "read before the schema check"
        self.calls.append((name, job_id, cap))

    def _summary(self, conn: object, job_id: uuid.UUID) -> InvoiceJobSummary | None:
        self._read("summary", job_id)
        return SUMMARY if self.found else None

    def _usage(self, conn: object, job_id: uuid.UUID) -> JobUsageReport | None:
        self._read("usage", job_id)
        return REPORT if self.found else None

    def _budget(
        self, conn: object, job_id: uuid.UUID, *, cap: int
    ) -> tuple[JobUsageReport, CallBudgetCheck] | None:
        self._read("budget", job_id, cap)
        if not self.found:
            return None
        return REPORT, check_call_budget(REPORT, max_attempts_total=3, cap=cap)


@pytest.fixture
def reports(job_env: pytest.MonkeyPatch) -> Reports:
    return Reports(Database(job_env), job_env)


def test_job_summary_prints_every_count_of_summarize_invoice_job(
    reports: Reports, capsys: pytest.CaptureFixture[str]
) -> None:
    assert job_output(capsys, ["job", "summary", str(JOB_ID)], 0) == EXPECTED_SUMMARY
    assert reports.calls == [("summary", JOB_ID, None)]


def test_the_summary_document_holds_every_field_and_property() -> None:
    fields = {field.name for field in dataclasses.fields(InvoiceJobSummary)}
    properties = {"processed_items", "finished", "integrity_ok", "complete"}
    expected = (fields - {"job"}) | properties | {"job_id", "kind"}
    assert set(cli.summary_document(SUMMARY)) == expected


def test_job_usage_prints_every_figure_of_report_job_usage(
    reports: Reports, capsys: pytest.CaptureFixture[str]
) -> None:
    assert job_output(capsys, ["job", "usage", str(JOB_ID)], 0) == EXPECTED_USAGE
    assert reports.calls == [("usage", JOB_ID, None)]


def test_the_usage_document_holds_every_field() -> None:
    fields = {field.name for field in dataclasses.fields(JobUsageReport)}
    expected = (fields - {"job"}) | {"finished", "job_id", "kind"}
    assert set(cli.usage_document(REPORT)) == expected
    provenance_fields = {field.name for field in dataclasses.fields(ProvenanceUsage)}
    for state in cli.usage_document(REPORT)["by_attempt_state"].values():  # type: ignore[attr-defined]
        assert set(state) == provenance_fields


@pytest.mark.parametrize(
    ("cap", "budget"),
    [
        pytest.param(
            "1",
            {"bound": 3, "verdict": "exceeded", "unknown_reason": None},
            id="exceeded",
        ),
        pytest.param(
            "2",
            {"bound": 6, "verdict": "unknown", "unknown_reason": "lower_bound"},
            id="unknown",
        ),
    ],
)
def test_job_usage_adds_the_call_budget_check_from_one_snapshot(
    reports: Reports, capsys: pytest.CaptureFixture[str], cap: str, budget: dict[str, Any]
) -> None:
    argv = ["job", "usage", str(JOB_ID), "--max-provider-calls-per-attempt", cap]
    out = job_output(capsys, argv, 0)
    assert out == EXPECTED_USAGE | {
        "budget": {
            "cap": int(cap),
            "cap_source": "operator",
            "max_attempts_total": 3,
            "calls": 4,
            "finality": "lower_bound",
        }
        | budget
    }
    # The report and the check come from read_job_call_budget alone, never a second read.
    assert reports.calls == [("budget", JOB_ID, int(cap))]


def test_a_within_verdict_has_no_unknown_reason() -> None:
    report = dataclasses.replace(REPORT, finality=UsageFinality.CLOSED)
    check = check_call_budget(report, max_attempts_total=3, cap=2)
    assert cli.budget_document(check) == {
        "cap": 2,
        "cap_source": "operator",
        "max_attempts_total": 3,
        "bound": 6,
        "calls": 4,
        "finality": "closed",
        "verdict": "within",
        "unknown_reason": None,
    }


@pytest.mark.parametrize(
    ("cap", "error"),
    [
        ("-7", "--max-provider-calls-per-attempt must be between 0 and"),
        (str(MAX_CALL_SEQ + 1), "--max-provider-calls-per-attempt must be between 0 and"),
    ],
)
def test_job_usage_refuses_an_invalid_cap_before_reaching_the_database(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], cap: str, error: str
) -> None:
    Database(job_env, allowed=False)
    argv = ["job", "usage", str(JOB_ID), "--max-provider-calls-per-attempt", cap]
    message = job_output(capsys, argv, 1)["error"]
    assert message.startswith(error)
    assert cap not in message


@pytest.mark.parametrize("cap", [0, MAX_CALL_SEQ])
def test_job_usage_accepts_a_cap_of_zero_and_the_largest_cap(
    reports: Reports, capsys: pytest.CaptureFixture[str], cap: int
) -> None:
    argv = ["job", "usage", str(JOB_ID), "--max-provider-calls-per-attempt", str(cap)]
    assert job_output(capsys, argv, 0)["budget"]["cap"] == cap
    assert reports.calls == [("budget", JOB_ID, cap)]


READ_COMMANDS = ALL_JOB_COMMANDS[2:]


@pytest.mark.parametrize("command", READ_COMMANDS)
def test_summary_and_usage_refuse_an_unknown_job(
    reports: Reports, capsys: pytest.CaptureFixture[str], command: list[str]
) -> None:
    reports.found = False
    assert job_output(capsys, ["job", *command], 1)["error"] == f"job {JOB_ID} not found"


@pytest.mark.parametrize("command", READ_COMMANDS)
def test_summary_and_usage_refuse_another_kind_without_naming_it(
    reports: Reports,
    job_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    def wrong_kind(conn: object, job_id: uuid.UUID, **kwargs: object) -> None:
        raise WrongJobKindError(job_id, "secret-kind")

    for name in ("summarize_invoice_job", "report_job_usage", "read_job_call_budget"):
        job_env.setattr(cli, name, wrong_kind)
    out = job_output(capsys, ["job", *command], 1)
    assert out["error"] == f"job {JOB_ID} is not an invoice_verification job"
    assert "secret-kind" not in json.dumps(out)


@pytest.mark.parametrize("command", READ_COMMANDS)
def test_summary_and_usage_refuse_a_job_without_tasks(
    reports: Reports,
    job_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    def no_tasks(conn: object, job_id: uuid.UUID, **kwargs: object) -> None:
        msg = f"job {job_id} has no tasks to summarize"
        raise ValueError(msg)

    for name in ("summarize_invoice_job", "report_job_usage", "read_job_call_budget"):
        job_env.setattr(cli, name, no_tasks)
    assert job_output(capsys, ["job", *command], 1)["error"] == f"job {JOB_ID} has no tasks"


@pytest.mark.parametrize("command", READ_COMMANDS)
def test_summary_and_usage_refuse_a_schema_that_is_not_current(
    reports: Reports,
    job_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    def behind(conn: object) -> None:
        msg = "schema 'public' is behind; pending migrations: 0005_provider_usage"
        raise MigrationError(msg)

    job_env.setattr(cli, "verify_current", behind)
    assert job_output(capsys, ["job", *command], 1)["error"] == (
        "the database schema is not current: "
        "schema 'public' is behind; pending migrations: 0005_provider_usage"
    )
    assert reports.calls == []


@pytest.mark.parametrize("command", READ_COMMANDS)
def test_summary_and_usage_report_database_errors_by_type_and_sqlstate(
    reports: Reports,
    job_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
) -> None:
    def broken(conn: object, job_id: uuid.UUID, **kwargs: object) -> None:
        msg = 'relation "usage_closures" does not exist near secret-value'
        raise errors.UndefinedTable(msg)

    for name in ("summarize_invoice_job", "report_job_usage", "read_job_call_budget"):
        job_env.setattr(cli, name, broken)
    error = job_output(capsys, ["job", *command], 1)["error"]
    assert error == "the database request failed (UndefinedTable, SQLSTATE 42P01)"


# --- every printed timestamp in UTC ------------------------------------------------------------

PARIS_WINTER = timezone(timedelta(hours=1))
NEW_YORK_WINTER = timezone(timedelta(hours=-5))


@pytest.mark.parametrize(
    "instant",
    [
        datetime(2026, 11, 7, 10, 30, tzinfo=PARIS_WINTER),
        datetime(2026, 11, 7, 4, 30, tzinfo=NEW_YORK_WINTER),
        datetime(2026, 11, 7, 9, 30, tzinfo=UTC),
    ],
)
def test_a_timestamp_is_printed_as_the_same_instant_at_utc(instant: datetime) -> None:
    assert cli.utc_text(instant) == "2026-11-07T09:30:00+00:00"


def test_a_utc_timestamp_prints_as_isoformat_does_and_keeps_its_microseconds() -> None:
    instant = datetime(2026, 11, 7, 9, 30, 1, 250_000, tzinfo=UTC)
    assert cli.utc_text(instant) == instant.isoformat() == "2026-11-07T09:30:01.250000+00:00"


def test_a_naive_timestamp_is_refused_rather_than_read_as_local_time() -> None:
    with pytest.raises(TypeError, match="timezone-aware"):
        cli.utc_text(datetime(2026, 11, 7, 9, 30))  # naive: the case refused


def test_summary_and_usage_print_observed_at_in_utc_whatever_the_session_zone() -> None:
    paris = OBSERVED_AT.astimezone(PARIS_WINTER)
    assert paris.isoformat() == "2026-11-07T10:30:00+01:00"  # what the session gave
    summary = cli.summary_document(dataclasses.replace(SUMMARY, observed_at=paris))
    usage = cli.usage_document(dataclasses.replace(REPORT, observed_at=paris))
    assert summary["observed_at"] == usage["observed_at"] == "2026-11-07T09:30:00+00:00"


# --- staged jobs: submit's stages form, status per stage, job result (P1-6) -------------

STAGED: dict[str, Any] = {
    "items": [{"supplier": "Acme", "currency": "EUR", "total": str(n)} for n in range(5)],
    "batch_size": 2,
    "fan_in": 2,
    "params": {},
    "max_result_bytes": 4096,
    "max_combine_input_bytes": 8192,
}


def test_a_staged_form_is_planned_with_plan_staged_job(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    argv = ["job", "submit", "--kind", "supplier_totals", "--max-attempts", "2"]
    job_output(capsys, [*argv, tasks_file(tmp_path, STAGED)], 0)
    [submission] = db.submissions
    expected = plan_staged_job(STAGED["items"], batch_size=2, fan_in=2, max_attempts=2, params={})
    assert submission.tasks == expected
    assert (submission.max_result_bytes, submission.max_combine_input_bytes) == (4096, 8192)
    # Three parts, then combine stages of two and one: every task has a stage.
    assert [task.stage for task in submission.tasks] == [0, 0, 0, 1, 1, 2]


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"fan_in": None}, "the staged job is missing ['fan_in']"),
        ({"extra": 1}, "the staged job has unknown fields ['extra']"),
        ({"items": {"a": 1}}, "items must be a JSON array"),
        ({"batch_size": True}, "batch_size must be an integer"),
        ({"fan_in": 2.0}, "fan_in must be an integer"),
        ({"max_result_bytes": "4096"}, "max_result_bytes must be an integer"),
        ({"fan_in": 1}, "fan_in"),
        ({"max_combine_input_bytes": 4095}, "max_combine_input_bytes"),
    ],
)
def test_a_bad_staged_form_is_refused_before_reaching_the_database(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    change: dict[str, Any],
    error: str,
) -> None:
    Database(job_env, allowed=False)
    document = {k: v for k, v in (STAGED | change).items() if v is not None}
    found = submit_refused(capsys, tasks_file(tmp_path, document), "--max-attempts", "1")
    assert error in found
    assert "Acme" not in found


def test_a_staged_form_needs_max_attempts(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    error = submit_refused(capsys, tasks_file(tmp_path, STAGED))
    assert error == "a staged job needs --max-attempts, the retry limit of each of its tasks"


def staged_db(job_env: pytest.MonkeyPatch, status: JobStatus) -> Database:
    db = Database(job_env)
    counts = dict.fromkeys(TaskState, 0) | {TaskState.SUCCEEDED: 3, TaskState.BLOCKED: 3}
    db.progress = JobProgress(JOB_ID, status, MappingProxyType(counts))
    db.stages = (
        StageProgress(0, 3, 3, 3, None),
        StageProgress(1, 2, 0, 0, CREATED_AT),
        StageProgress(2, 1, 0, 0, None),
    )
    return db


STAGE_LINES = [
    {"stage": 0, "tasks": 3, "succeeded": 3, "finished": 3, "released": True},
    {"stage": 1, "tasks": 2, "succeeded": 0, "finished": 0, "released": True},
    {"stage": 2, "tasks": 1, "succeeded": 0, "finished": 0, "released": False},
]


def test_job_status_prints_one_line_per_stage_for_a_staged_job(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    staged_db(job_env, JobStatus.RUNNING)
    output = job_output(capsys, ["job", "status", str(JOB_ID)], 0)
    assert output["stages"] == STAGE_LINES
    assert output["job_status"] == "running"


def test_job_status_of_a_plain_job_has_no_stages(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    db.progress = JobProgress(
        JOB_ID, JobStatus.QUEUED, MappingProxyType(dict.fromkeys(TaskState, 0))
    )
    assert "stages" not in job_output(capsys, ["job", "status", str(JOB_ID)], 0)


def test_job_result_prints_the_top_tasks_result_once_the_job_has_succeeded(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = staged_db(job_env, JobStatus.SUCCEEDED)
    db.top_result = {"totals": {"Acme": {"EUR": {"invoices": 5, "total": "10"}}}}
    output = job_output(capsys, ["job", "result", str(JOB_ID)], 0)
    assert output["result"] == db.top_result
    assert (output["job_status"], output["stages"]) == ("succeeded", STAGE_LINES)


@pytest.mark.parametrize("status", [JobStatus.RUNNING, JobStatus.FAILED, JobStatus.CANCELLED])
def test_job_result_exits_1_and_prints_the_status_until_the_job_has_succeeded(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], status: JobStatus
) -> None:
    staged_db(job_env, status)
    output = job_output(capsys, ["job", "result", str(JOB_ID)], 1)
    assert output["error"] == f"job {JOB_ID} has not succeeded"
    assert (output["job_status"], output["stages"]) == (status.value, STAGE_LINES)
    assert "result" not in output


def test_job_result_refuses_a_plain_job(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    db.progress = JobProgress(
        JOB_ID, JobStatus.SUCCEEDED, MappingProxyType(dict.fromkeys(TaskState, 0))
    )
    output = job_output(capsys, ["job", "result", str(JOB_ID)], 1)
    assert output["error"].startswith(f"job {JOB_ID} is not a staged job")
    assert "result" not in output


def test_job_result_refuses_an_unknown_job(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)
    output = job_output(capsys, ["job", "result", str(JOB_ID)], 1)
    assert output == {"status": "error", "error": f"job {JOB_ID} not found"}


# --- routing policy, caps and reporting (P2-6) ------------------------------------------

POLICY: dict[str, Any] = {
    "version": 1,
    "routes": [
        {"route_id": "cheap", "timeout_s": 20, "max_calls_per_attempt": 4},
        {"route_id": "strong", "timeout_s": 30},
    ],
    "max_calls_per_attempt": 6,
    "retries_per_call": 1,
}
FLEET: dict[str, Any] = {
    "version": 1,
    "routes": {
        "cheap": {"provider": "openrouter", "model": "vendor/a", "timeout_ms": 20_000},
        "strong": {"provider": "openrouter", "model": "vendor/b", "timeout_ms": 30_000},
    },
    "execution_timeout_ms": 600_000,
    "fence_margin_ms": 5_000,
    "usage_handoff_bound_ms": 15_000,
    "db_operation_timeout_ms": 5_000,
}
PRICES: dict[str, Any] = {
    "version": 1,
    "per_call_ceiling_usd": {"cheap": "0.0004", "strong": "0.002"},
}
# Two ambiguous amounts ("two" and "ten"): two calls, before retries.
INVOICE: dict[str, Any] = {
    "invoice_id": "INV-1",
    "lines": [{"line_id": "L1", "quantity": "two", "unit_amount": 5}],
    "total": "ten",
}
# The largest task makes 2 calls (a malformed item makes none): 2 x (1 + 1 retry) = 4.
POLICY_TASKS: list[dict[str, Any]] = [
    {"task_key": "b0", "payload": {"offset": 0, "items": [INVOICE]}, "max_attempts": 3},
    {"task_key": "b1", "payload": {"offset": 1, "items": [INVOICE, "x"]}, "max_attempts": 2},
]


def json_file(tmp_path: Path, name: str, content: object) -> str:
    path = tmp_path / name
    path.write_text(content if isinstance(content, str) else json.dumps(content), "utf-8")
    return str(path)


def policy_argv(
    tmp_path: Path,
    *options: str,
    policy: object = POLICY,
    fleet: object = FLEET,
    tasks: object = POLICY_TASKS,
    kind: str = "invoice_verification",
) -> list[str]:
    return [
        "job",
        "submit",
        "--kind",
        kind,
        "--routing-policy",
        json_file(tmp_path, "policy.json", policy),
        "--routes",
        json_file(tmp_path, "fleet.json", fleet),
        *options,
        tasks_file(tmp_path, tasks),
    ]


def test_a_routing_policy_is_checked_then_stored_with_the_job(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    out = job_output(capsys, policy_argv(tmp_path), 0)
    assert out["routing"] == {
        "policy_sha256": policy_sha256(parse_policy(POLICY)),
        "worst_case_calls": {"attempt": 4, "routes": {"cheap": 4, "strong": 4}},
        "estimate": None,
    }
    assert set(out) - {"routing"} == {
        "status",
        "job_id",
        "kind",
        "idempotency_key",
        "created",
        "created_at",
    }
    ((submission,),) = [tuple(db.submissions)]
    assert submission.routing_policy == parse_policy(POLICY)


# A version 2 policy (P2c-5): a ladder from cheap to strong, with a second read at rung 0.
# The largest task makes 2 calls per read with 1 retry: cheap at rung 0 reads twice, so
# 2 x 2 x 2 = 8; strong at rung 1 reads once, so 2 x 1 x 2 = 4. An item climbing both
# makes 8 + 4 = 12 in one attempt, more than either route alone.
LADDER_POLICY: dict[str, Any] = {
    "version": 2,
    "routes": [
        {"route_id": "cheap", "timeout_s": 20, "max_calls_per_attempt": 8},
        {"route_id": "strong", "timeout_s": 30, "max_calls_per_attempt": 4},
    ],
    "ladder": ["cheap", "strong"],
    "escalate_on": ["reads_disagree", "reply_unusable"],
    "agreement_triggers": [],
    "second_read_on_rung0": True,
    "max_calls_per_attempt": 12,
    "retries_per_call": 1,
}
# The ladder's 12 calls need a longer execution timeout than the version 1 fleet's.
LADDER_FLEET: dict[str, Any] = {**FLEET, "execution_timeout_ms": 1_200_000}


def test_a_version_2_policy_is_stored_with_each_routes_worst_case_and_the_climbs(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    out = job_output(capsys, policy_argv(tmp_path, policy=LADDER_POLICY, fleet=LADDER_FLEET), 0)
    policy = parse_policy(LADDER_POLICY, ladders=True)
    assert out["routing"] == {
        "policy_sha256": policy_sha256(policy),
        "worst_case_calls": {"attempt": 12, "routes": {"cheap": 8, "strong": 4}},
        "estimate": None,
    }
    ((submission,),) = [tuple(db.submissions)]
    assert submission.routing_policy == policy
    # The attempt's figure is the one the cap check needs: below it, the cap falls short.
    capped = [{**route, "max_calls_per_attempt": 1} for route in LADDER_POLICY["routes"]]
    short = parse_policy(
        {**LADDER_POLICY, "routes": capped, "max_calls_per_attempt": 1}, ladders=True
    )
    (attempt, *_) = cap_shortfalls(short, largest_batch=1, calls_per_item=2)
    assert (attempt.route_id, attempt.needed) == (None, 12)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"ladder": ["cheap", "SECRET-ROUTE"]}, "ladder[1]: ladder_route_unknown"),
        # A second read at rung 0 is only for reads_disagree (P2c-1).
        ({"escalate_on": ["reply_unusable"]}, "ladder: invalid_ladder"),
        ({"version": 3, "note": "SECRET-ROUTE"}, "version: unsupported_version"),
    ],
)
def test_an_invalid_version_2_policy_is_refused_naming_no_value(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    change: dict[str, Any],
    reason: str,
) -> None:
    db = Database(job_env)
    policy = {**LADDER_POLICY, **change}
    out = job_output(capsys, policy_argv(tmp_path, policy=policy, fleet=LADDER_FLEET), 1)
    assert out == {"status": "error", "error": f"--routing-policy is refused: refused at {reason}"}
    assert "SECRET-ROUTE" not in json.dumps(out)
    assert db.submissions == []


def test_a_submission_without_a_policy_prints_and_sends_exactly_what_it_did(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    out = job_output(capsys, job_argv(tmp_path, ["submit"]), 0)
    assert "routing" not in out
    assert db.submissions[0].routing_policy is None


def test_the_estimate_is_printed_labelled_and_never_sent(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    prices = json_file(tmp_path, "prices.json", PRICES)
    argv = policy_argv(tmp_path, "--estimate-prices", prices, "--max-estimated-spend", "0.068")
    out = job_output(capsys, argv, 0)
    # Bounds: cheap 4 x 5 attempts = 20, strong (the attempt cap) 6 x 5 = 30.
    assert out["routing"]["estimate"] == {
        "label": ESTIMATE_LABEL,
        "per_route": {"cheap": "0.0080", "strong": "0.060"},
        "total": "0.0680",
    }
    assert ESTIMATE_LABEL == "estimate, not a charge"
    # The submission carries the policy only: nothing about prices reaches submit_job.
    assert dataclasses.replace(db.submissions[0], routing_policy=None) == JobSubmission(
        "invoice_verification", db.submissions[0].tasks
    )


def test_an_estimate_above_the_spend_limit_is_refused_without_echoing_the_limit(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    prices = json_file(tmp_path, "prices.json", PRICES)
    argv = policy_argv(tmp_path, "--estimate-prices", prices, "--max-estimated-spend", "0.0679")
    error = job_output(capsys, argv, 1)["error"]
    assert error == "the estimate, not a charge is 0.0680 USD, above --max-estimated-spend"
    assert "0.0679" not in error


def test_a_price_file_without_a_route_of_the_policy_is_refused(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    prices = json_file(
        tmp_path, "prices.json", {"version": 1, "per_call_ceiling_usd": {"cheap": "0.0004"}}
    )
    error = job_output(capsys, policy_argv(tmp_path, "--estimate-prices", prices), 1)["error"]
    assert (
        error
        == "--estimate-prices is refused for this policy: refused at routes[1]: missing_ceiling"
    )


@pytest.mark.parametrize(
    ("options", "error"),
    [
        (["--routes", "f"], "--routes needs --routing-policy"),
        (["--estimate-prices", "f"], "--estimate-prices needs --routing-policy"),
        (["--max-estimated-spend", "1"], "--max-estimated-spend needs --routing-policy"),
        (
            ["--routing-policy", "f"],
            "--routing-policy needs --routes, the fleet's routes and timing",
        ),
        (
            ["--routing-policy", "f", "--routes", "f", "--max-estimated-spend", "1"],
            "--max-estimated-spend needs --estimate-prices",
        ),
    ],
)
def test_incomplete_routing_options_are_refused_before_any_file_is_read(
    job_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    options: list[str],
    error: str,
) -> None:
    Database(job_env, allowed=False)
    argv = ["job", "submit", "--kind", "invoice_verification", *options, "/nonexistent/tasks"]
    assert job_output(capsys, argv, 1)["error"] == error


@pytest.mark.parametrize("spend", ["NaN", "inf", "-1", "1e3", "1.", ".5", " 1", "1,5", "", "+2"])
def test_a_spend_limit_that_is_not_plain_decimal_text_is_refused_without_echo(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], spend: str
) -> None:
    Database(job_env, allowed=False)
    argv = [
        "job", "submit", "--kind", "invoice_verification", "--routing-policy", "f",
        "--routes", "f", "--estimate-prices", "f", "--max-estimated-spend", spend,
        "/nonexistent/tasks",
    ]  # fmt: skip
    error = job_output(capsys, argv, 1)["error"]
    assert error == "--max-estimated-spend must be plain decimal text, such as 2.50"


def test_a_routing_policy_is_refused_for_another_kind(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    error = job_output(capsys, policy_argv(tmp_path, kind="supplier_totals"), 1)["error"]
    assert error == "a routing policy is accepted only for invoice_verification jobs"


def without_route(fleet: dict[str, Any], route_id: str) -> dict[str, Any]:
    routes = {key: value for key, value in fleet["routes"].items() if key != route_id}
    return fleet | {"routes": routes}


def slower(fleet: dict[str, Any], route_id: str, timeout_ms: int) -> dict[str, Any]:
    route = fleet["routes"][route_id] | {"timeout_ms": timeout_ms}
    return fleet | {"routes": fleet["routes"] | {route_id: route}}


# Three invoices of two calls each: 6 calls, 12 with the retry.
BIG_TASKS = [{"task_key": "b", "payload": {"offset": 0, "items": [INVOICE] * 3}, "max_attempts": 1}]


@pytest.mark.parametrize(
    ("fleet", "tasks", "reasons"),
    [
        pytest.param(
            without_route(FLEET, "strong"),
            POLICY_TASKS,
            "route_missing (route strong)",
            id="missing",
        ),
        pytest.param(
            slower(FLEET, "cheap", 20_001),
            POLICY_TASKS,
            "route_timeout_above_policy (route cheap)",
            id="slow-route",
        ),
        pytest.param(
            FLEET,
            BIG_TASKS,
            "cap_below_worst_case (the attempt cap, needs 12); "
            "cap_below_worst_case (route cheap, needs 12)",
            id="caps",
        ),
        # Slowest first: 6 calls on strong at 30 s + 2 x 15 s = 360 s, over 300 - 5.
        pytest.param(
            FLEET | {"execution_timeout_ms": 300_000},
            POLICY_TASKS,
            "routing_policy_exceeds_timing",
            id="timing",
        ),
        pytest.param(
            without_route(FLEET, "strong") | {"execution_timeout_ms": 1},
            BIG_TASKS,
            "route_missing (route strong); cap_below_worst_case (the attempt cap, needs 12); "
            "cap_below_worst_case (route cheap, needs 12)",
            id="every-reason-no-timing-without-a-route",
        ),
    ],
)
def test_each_reason_the_fleet_cannot_serve_the_policy_is_refused_before_the_database(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    fleet: dict[str, Any],
    tasks: object,
    reasons: str,
) -> None:
    Database(job_env, allowed=False)
    error = job_output(capsys, policy_argv(tmp_path, fleet=fleet, tasks=tasks), 1)["error"]
    assert error == f"the fleet in --routes cannot serve the routing policy: {reasons}"


@pytest.mark.parametrize(("execution_ms", "code"), [(365_000, 0), (364_999, 1)])
def test_the_timing_check_is_exact_at_its_boundary(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    execution_ms: int,
    code: int,
) -> None:
    Database(job_env, allowed=code == 0)
    fleet = FLEET | {"execution_timeout_ms": execution_ms}
    job_output(capsys, policy_argv(tmp_path, fleet=fleet), code)


# One ambiguous amount ("two"): one call, before retries.
ONE_CALL: dict[str, Any] = INVOICE | {"total": 10}


def test_the_largest_task_sizes_the_fleet_not_the_smallest(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A small task (1 call, worst case 2) and a large one (3 calls, worst case 6).

    Route cheap's cap of 4 lies between the two worst cases and the attempt cap of
    6 fits the large one, so only cheap is short. Sizing by the smallest task would
    accept this submission.
    """
    Database(job_env, allowed=False)
    tasks = [
        {"task_key": "small", "payload": {"offset": 0, "items": [ONE_CALL]}, "max_attempts": 1},
        {
            "task_key": "large",
            "payload": {"offset": 1, "items": [INVOICE, ONE_CALL]},
            "max_attempts": 1,
        },
    ]
    error = job_output(capsys, policy_argv(tmp_path, tasks=tasks), 1)["error"]
    assert error == (
        "the fleet in --routes cannot serve the routing policy: "
        "cap_below_worst_case (route cheap, needs 6)"
    )


def test_the_timing_check_uses_the_fleet_files_timeouts_not_the_policys(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The policy allows strong 40 s; the fleet runs it at 30 s, which the policy accepts.

    With the fleet's timeouts the attempt takes 6 x (30 s + 2 x 15 s) = 360 s, which fits
    365 s - 5 s = 360 s exactly. With the policy's it would take 6 x (40 s + 2 x 15 s) =
    420 s, which does not. The submission is accepted and the job stored.
    """
    db = Database(job_env)
    policy = POLICY | {
        "routes": [
            {"route_id": "cheap", "timeout_s": 20, "max_calls_per_attempt": 4},
            {"route_id": "strong", "timeout_s": 40},
        ]
    }
    fleet = FLEET | {"execution_timeout_ms": 365_000}
    out = job_output(capsys, policy_argv(tmp_path, policy=policy, fleet=fleet), 0)
    assert out["routing"]["policy_sha256"] == policy_sha256(parse_policy(policy))
    (stored,) = db.submissions
    assert stored.kind == "invoice_verification"


def test_a_task_with_no_ambiguous_amount_needs_no_calls(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)
    plain = INVOICE | {"lines": [{"line_id": "L1", "quantity": 2, "unit_amount": 5}], "total": 10}
    tasks = [{"task_key": "b", "payload": {"offset": 0, "items": [plain]}, "max_attempts": 1}]
    out = job_output(capsys, policy_argv(tmp_path, tasks=tasks), 0)
    assert out["routing"]["worst_case_calls"]["attempt"] == 0


@pytest.mark.parametrize(
    "payload",
    [
        {"items": [INVOICE]},
        {"offset": -1, "items": []},
        {"offset": True, "items": []},
        {"offset": 0, "items": {"secret-key": "SECRET-ITEM"}},
        ["SECRET-ITEM"],
    ],
)
def test_a_task_that_is_not_an_invoice_batch_is_refused_without_quoting_it(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    payload: object,
) -> None:
    Database(job_env, allowed=False)
    tasks = [POLICY_TASKS[0], {"task_key": "b", "payload": payload, "max_attempts": 1}]
    error = job_output(capsys, policy_argv(tmp_path, tasks=tasks), 1)["error"]
    assert error == "task 1: a routing policy needs an invoice batch payload, {offset, items}"


def test_a_staged_job_with_a_routing_policy_is_refused(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    staged = {
        "items": [INVOICE], "batch_size": 1, "fan_in": 2, "params": {},
        "max_result_bytes": 1024, "max_combine_input_bytes": 4096,
    }  # fmt: skip
    argv = policy_argv(tmp_path, "--max-attempts", "1", tasks=staged)
    assert (
        job_output(capsys, argv, 1)["error"] == "a routing policy is not accepted for a staged job"
    )


@pytest.mark.parametrize(
    ("which", "content", "error"),
    [
        (
            "policy",
            "{SECRET-POLICY",
            "--routing-policy is refused: refused at document: invalid_json",
        ),
        (
            "policy",
            POLICY | {"escalate_on": ["SECRET-POLICY"]},
            "--routing-policy is refused: refused at policy: unknown_key",
        ),
        ("fleet", "[SECRET-FLEET", "--routes is refused: refused at document: invalid_json"),
    ],
)
def test_a_bad_policy_or_fleet_file_is_refused_by_code_and_never_quoted(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    which: str,
    content: object,
    error: str,
) -> None:
    Database(job_env, allowed=False)
    argv = (
        policy_argv(tmp_path, policy=content)
        if which == "policy"
        else policy_argv(tmp_path, fleet=content)
    )
    assert job_output(capsys, argv, 1)["error"] == error


def test_an_unreadable_policy_file_is_named_by_its_option(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env, allowed=False)
    argv = policy_argv(tmp_path)
    argv[argv.index("--routing-policy") + 1] = str(tmp_path / "absent.json")
    assert job_output(capsys, argv, 1)["error"] == (
        "cannot read --routing-policy: No such file or directory"
    )


# --- job routing ---


class Policies:
    def __init__(self, db: Database, monkeypatch: pytest.MonkeyPatch) -> None:
        self.db = db
        self.policy: object = parse_policy(POLICY)
        self.job: Job | None = INVOICE_JOB
        monkeypatch.setattr(cli, "read_routing_policy", self._read)
        monkeypatch.setattr(cli, "get_job", self._job)

    def _read(self, conn: object, job_id: uuid.UUID) -> object:
        assert self.db.verified == 1, "read before the schema check"
        if isinstance(self.policy, Exception):
            raise self.policy
        return self.policy

    def _job(self, conn: object, job_id: uuid.UUID) -> Job | None:
        return self.job


@pytest.fixture
def policies(job_env: pytest.MonkeyPatch) -> Policies:
    return Policies(Database(job_env), job_env)


def test_job_routing_prints_the_stored_policy(
    policies: Policies, capsys: pytest.CaptureFixture[str]
) -> None:
    assert job_output(capsys, ["job", "routing", str(JOB_ID)], 0) == {
        "status": "ok",
        "job_id": str(JOB_ID),
        "policy_sha256": policy_sha256(parse_policy(POLICY)),
        "policy": POLICY,
    }


def test_job_routing_exits_1_for_a_job_without_a_policy(
    policies: Policies, capsys: pytest.CaptureFixture[str]
) -> None:
    policies.policy = None
    assert job_output(capsys, ["job", "routing", str(JOB_ID)], 1)["error"] == (
        f"job {JOB_ID} has no routing policy"
    )


def test_job_routing_exits_1_for_an_unknown_job(
    policies: Policies, capsys: pytest.CaptureFixture[str]
) -> None:
    policies.policy, policies.job = None, None
    assert job_output(capsys, ["job", "routing", str(JOB_ID)], 1)["error"] == (
        f"job {JOB_ID} not found"
    )


def test_job_routing_reports_a_label_that_does_not_match(
    policies: Policies, capsys: pytest.CaptureFixture[str]
) -> None:
    message = f"the stored routing policy of job {JOB_ID} does not match its hash"
    policies.policy = ValueError(message)
    assert job_output(capsys, ["job", "routing", str(JOB_ID)], 1)["error"] == message


# --- job usage --by-route and the stored caps' budget ---


def route_usage(
    route_id: str, model: str | None, calls: int, answered: int, unresolved: int, missing: int
) -> RouteUsage:
    return RouteUsage(
        route_id=route_id,
        model=model,
        calls=calls,
        answered=answered,
        failed=0,
        unresolved=unresolved,
        input_tokens=TokenTotal(120, missing),
        output_tokens=TokenTotal(30, missing),
        answered_without_tokens=missing,
        reported_totals=MappingProxyType({"credits": UnitTotal(Decimal("1.75"), 2)})
        if route_id == "cheap"
        else NO_UNITS,
    )


# REPORT's 4 calls: 3 answered on cheap (one without token counts), 1 unresolved on strong.
ROUTES = RouteUsageReport(
    MappingProxyType(
        {
            ("cheap", "vendor/a"): route_usage("cheap", "vendor/a", 3, 3, 0, 1),
            ("strong", None): route_usage("strong", None, 1, 0, 1, 0),
        }
    )
)
EXPECTED_BY_ROUTE = [
    {
        "route_id": "cheap",
        "model": "vendor/a",
        "calls": 3,
        "answered": 3,
        "failed": 0,
        "unresolved": 0,
        "input_tokens": {"total": 120, "missing": 1, "complete": False},
        "output_tokens": {"total": 30, "missing": 1, "complete": False},
        "answered_without_tokens": 1,
        "tokens_partial": True,
        "reported_totals": {"credits": {"amount": "1.75", "calls": 2}},
    },
    {
        "route_id": "strong",
        "model": None,
        "calls": 1,
        "answered": 0,
        "failed": 0,
        "unresolved": 1,
        "input_tokens": {"total": 120, "missing": 0, "complete": True},
        "output_tokens": {"total": 30, "missing": 0, "complete": True},
        "answered_without_tokens": 0,
        "tokens_partial": False,
        "reported_totals": {},
    },
]
# The policy at 3 attempts: job bound 6 x 3 = 18; cheap 4 x 3 = 12; strong 18.
POLICY_CHECK = check_policy_call_budget(
    REPORT, ROUTES, max_attempts_total=3, policy=parse_policy(POLICY)
)


def test_job_usage_by_route_adds_every_route_and_model(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    reads: list[uuid.UUID] = []

    def read(conn: object, job_id: uuid.UUID) -> tuple[JobUsageReport, RouteUsageReport]:
        assert db.verified == 1
        reads.append(job_id)
        return REPORT, ROUTES

    job_env.setattr(cli, "report_job_route_usage", read)
    out = job_output(capsys, ["job", "usage", str(JOB_ID), "--by-route"], 0)
    assert out == EXPECTED_USAGE | {"by_route": EXPECTED_BY_ROUTE}
    assert reads == [JOB_ID]


def test_job_usage_by_route_adds_rungs_and_climbs_for_a_ladder_job(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)
    ladder = dataclasses.replace(
        ROUTES,
        by_rung={0: RungUsage(0, 2, 1, 0, 1), 1: RungUsage(1, 1, 0, 1, 0)},
        escalations={"reply_unusable": 1},
    )
    job_env.setattr(cli, "report_job_route_usage", lambda conn, job_id: (REPORT, ladder))
    out = job_output(capsys, ["job", "usage", str(JOB_ID), "--by-route"], 0)
    assert out == EXPECTED_USAGE | {
        "by_route": EXPECTED_BY_ROUTE,
        "by_rung": [
            {"rung": 0, "calls": 2, "answered": 1, "failed": 0, "unresolved": 1},
            {"rung": 1, "calls": 1, "answered": 0, "failed": 1, "unresolved": 0},
        ],
        "escalations": {"reply_unusable": 1},
    }
    assert list(out) == [*EXPECTED_USAGE, "by_route", "by_rung", "escalations"]


def test_job_usage_by_route_with_a_cap_reads_report_routes_and_check_together(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    Database(job_env)
    reads: list[tuple[uuid.UUID, int]] = []

    def read(
        conn: object, job_id: uuid.UUID, *, cap: int
    ) -> tuple[JobUsageReport, RouteUsageReport, CallBudgetCheck]:
        reads.append((job_id, cap))
        return REPORT, ROUTES, POLICY_CHECK

    job_env.setattr(cli, "read_job_route_budget", read)
    argv = ["job", "usage", str(JOB_ID), "--by-route", "--max-provider-calls-per-attempt", "9"]
    out = job_output(capsys, argv, 0)
    assert out == EXPECTED_USAGE | {
        "budget": cli.budget_document(POLICY_CHECK),
        "by_route": EXPECTED_BY_ROUTE,
    }
    assert reads == [(JOB_ID, 9)]


def test_a_budget_from_the_stored_policy_says_how_its_caps_are_enforced() -> None:
    assert cli.budget_document(POLICY_CHECK) == {
        "cap": 6,
        "cap_source": "job",
        "max_attempts_total": 3,
        "bound": 18,
        "calls": 4,
        "finality": "lower_bound",
        "verdict": "unknown",
        "unknown_reason": "lower_bound",
        "cap_enforcement": "stored, and enforced by every worker at this version",
        "routes": [
            {
                "route_id": "cheap",
                "allowed": True,
                "cap": 4,
                "bound": 12,
                "calls": 3,
                "over_bound": False,
                "verdict": "unknown",
                "unknown_reason": "lower_bound",
            },
            {
                "route_id": "strong",
                "allowed": True,
                "cap": 6,
                "bound": 18,
                "calls": 1,
                "over_bound": False,
                "verdict": "unknown",
                "unknown_reason": "lower_bound",
            },
        ],
    }


def test_a_route_over_its_stored_bound_is_shown_as_over_bound() -> None:
    over = RouteUsageReport(
        MappingProxyType({("rogue", None): route_usage("rogue", None, 4, 3, 1, 0)})
    )
    check = check_policy_call_budget(
        REPORT, over, max_attempts_total=3, policy=parse_policy(POLICY)
    )
    routes = cli.budget_document(check)["routes"]
    assert isinstance(routes, list)
    assert routes[-1] | {"verdict": None, "unknown_reason": None} == {
        "route_id": "rogue",
        "allowed": False,
        "cap": 0,
        "bound": 0,
        "calls": 4,
        "over_bound": True,
        "verdict": None,
        "unknown_reason": None,
    }


def test_job_usage_help_says_the_cap_does_not_override_stored_caps(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit):
        main(["job", "usage", "--help"])
    help_text = " ".join(capsys.readouterr().out.split())
    assert "the stored caps are checked instead, and this value is unused" in help_text


# --- shared data (P1b-3) -------------------------------------------------------------------

SHARED_DATA: dict[str, Any] = {"rates": {"EUR": 1}, "note": "for every task"}


def test_the_task_list_form_carries_shared_data_to_submit_job(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    document = {"tasks": TASKS, "shared": SHARED_DATA}
    argv = ["job", "submit", "--kind", "k", "--max-attempts", "5", tasks_file(tmp_path, document)]
    out = job_output(capsys, argv, 0)
    assert "shared" not in json.dumps(out)
    [submission] = db.submissions
    assert submission.shared == SHARED_DATA
    assert [t.task_key for t in submission.tasks] == ["invoice-1", "invoice-2"]


def test_the_task_list_object_form_without_shared_data_is_the_array_form(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    for document in ({"tasks": TASKS}, TASKS):
        db.verified = 0  # one schema check per command
        argv = ["job", "submit", "--kind", "k", "--max-attempts", "5"]
        job_output(capsys, [*argv, tasks_file(tmp_path, document)], 0)
    first, second = db.submissions
    assert first == second
    assert first.shared is None


def test_the_staged_form_carries_shared_data_to_submit_job(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    argv = ["job", "submit", "--kind", "supplier_totals", "--max-attempts", "2"]
    job_output(capsys, [*argv, tasks_file(tmp_path, STAGED | {"shared": SHARED_DATA})], 0)
    [submission] = db.submissions
    assert submission.shared == SHARED_DATA
    assert submission.max_result_bytes == 4096


def deep(depth: int) -> dict[str, Any]:
    value: dict[str, Any] = {"SECRET": 1}
    for _ in range(depth - 1):
        value = {"k": value}
    return value


@pytest.mark.parametrize(
    ("document", "error"),
    [
        ({"tasks": TASKS, "shared": "SECRET"}, "shared must be a JSON object"),
        (STAGED | {"shared": ["SECRET"]}, "shared must be a JSON object"),
        ({"tasks": TASKS, "shared": deep(65)}, "shared data is nested deeper than 64 levels"),
        ({"tasks": TASKS, "shared": {"s": "SECRET\u0000"}}, None),
    ],
)
def test_bad_shared_data_is_refused_before_the_database_and_never_quoted(
    job_env: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    document: object,
    error: str | None,
) -> None:
    Database(job_env, allowed=False)
    argv = ["job", "submit", "--kind", "supplier_totals", "--max-attempts", "2"]
    message = job_output(capsys, [*argv, tasks_file(tmp_path, document)], 1)["error"]
    assert "SECRET" not in message
    if error is not None:
        assert message == error


def test_shared_data_too_large_as_stored_is_one_fixed_line(
    job_env: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)

    def too_large(conn: object, submission: JobSubmission) -> SubmissionResult:
        db.submissions.append(submission)
        raise SharedDataTooLargeError

    job_env.setattr(cli, "submit_job", too_large)
    document = {"tasks": TASKS, "shared": {"s": "SECRET"}}
    argv = ["job", "submit", "--kind", "k", "--max-attempts", "5", tasks_file(tmp_path, document)]
    assert job_output(capsys, argv, 1)["error"] == (
        "shared data is larger than 1048576 bytes as stored"
    )


def test_job_status_prints_the_shared_data_size_only_when_there_is_some(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db = Database(job_env)
    counts = dict.fromkeys(TaskState, 0) | {TaskState.QUEUED: 1}
    db.progress = JobProgress(JOB_ID, JobStatus.QUEUED, MappingProxyType(counts))
    plain = job_output(capsys, ["job", "status", str(JOB_ID)], 0)
    assert "shared_data_bytes" not in plain
    db.shared_bytes = 42
    db.verified = 0  # one schema check per command
    shared = job_output(capsys, ["job", "status", str(JOB_ID)], 0)
    assert shared == plain | {"shared_data_bytes": 42}


# --- fleet status / fleet metrics (PLAN-X1) ------------------------------------------------

FLEET_NOW = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)
FLEET_KIND = "invoice_verification"


def fleet_snapshot(shape: str, window: timedelta, claim_lookback: timedelta) -> FleetSnapshot:
    """A snapshot as the read would give it: healthy, with a warning only, or with an error."""
    queues: tuple[KindQueue, ...] = ()
    claimed: frozenset[str] = frozenset()
    if shape == "warning":  # claimed, but its oldest eligible task waits past queue_age_s
        queues, claimed = (KindQueue(FLEET_KIND, 1, 1, 2000.0),), frozenset({FLEET_KIND})
    elif shape == "error":  # nothing claimed it within the look-back: kind_unclaimed
        queues = (KindQueue(FLEET_KIND, 1, 1, 2000.0),)
    return FleetSnapshot(
        read_at=FLEET_NOW,
        window_s=window.total_seconds(),
        claim_lookback_s=max(window, claim_lookback).total_seconds(),
        deadline_margin_share=0.1,
        queues=queues,
        claimed_kinds=claimed,
    )


class Fleet:
    """Stands in for PostgreSQL and the read: records how the fleet commands connected and read."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, shape: str = "healthy") -> None:
        self.shape = shape
        self.connects: list[dict[str, Any]] = []
        self.reads: list[dict[str, Any]] = []
        self.fail: Exception | None = None
        monkeypatch.setattr(psycopg, "connect", self._connect)
        monkeypatch.setattr(cli, "verify_current", lambda conn: None)
        monkeypatch.setattr(cli, "read_fleet_snapshot", self._read)

    def _connect(self, dsn: str, **kwargs: Any) -> "Fleet":
        self.connects.append({"dsn": dsn, **kwargs})
        return self

    def __enter__(self) -> "Fleet":
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def _read(self, conn: object, **kwargs: Any) -> FleetSnapshot:
        self.reads.append(kwargs)
        if self.fail is not None:
            raise self.fail
        return fleet_snapshot(self.shape, kwargs["window"], kwargs["claim_lookback"])

    def health(self) -> FleetHealth:
        return assess(fleet_snapshot(self.shape, cli.FLEET_WINDOW, timedelta(minutes=15)))


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("PT15M", timedelta(minutes=15)),
        ("PT1H30M", timedelta(hours=1, minutes=30)),
        ("PT5S", timedelta(seconds=5)),
        ("PT0.5S", timedelta(milliseconds=500)),
        ("PT2H", timedelta(hours=2)),
        ("PT1H0M0S", timedelta(hours=1)),
    ],
)
def test_a_fleet_duration_is_an_iso_8601_time(text: str, expected: timedelta) -> None:
    assert cli.iso_duration(text) == expected


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("", "ISO 8601"),
        ("PT", "ISO 8601"),
        ("P1D", "ISO 8601"),
        ("P1DT1H", "ISO 8601"),
        ("900", "ISO 8601"),
        ("pt15m", "ISO 8601"),
        ("PT1.5M", "ISO 8601"),
        ("PT-5S", "ISO 8601"),
        ("PT15M ", "ISO 8601"),
        ("PT0S", "longer than zero"),
        ("PT0M0S", "longer than zero"),
        ("PT" + "9" * 30 + "H", "too long"),
        ("PT" + "9" * 400 + "S", "too long"),
    ],
)
def test_a_fleet_duration_is_refused_without_repeating_it(text: str, message: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError, match=message) as refused:
        cli.iso_duration(text)
    # The fixed examples in the message are not an echo: only a longer text could be.
    assert len(text) <= 3 or text not in str(refused.value)


@pytest.mark.parametrize(
    ("shape", "arguments", "code"),
    [
        ("healthy", [], 0),
        ("healthy", ["--check"], 0),
        ("warning", [], 0),
        ("warning", ["--check"], 0),  # --severity defaults to error
        ("warning", ["--check", "--severity", "error"], 0),
        ("warning", ["--check", "--severity", "warning"], cli.EXIT_FINDINGS),
        ("error", [], 0),  # without --check, findings never change the exit code
        ("error", ["--check"], cli.EXIT_FINDINGS),
        ("error", ["--check", "--severity", "warning"], cli.EXIT_FINDINGS),
    ],
)
def test_fleet_status_prints_the_health_and_exits_by_the_check(
    job_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    shape: str,
    arguments: list[str],
    code: int,
) -> None:
    fleet = Fleet(job_env, shape)
    assert main(["fleet", "status", *arguments]) == code
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0]) == {
        "status": "ok",
        **json.loads(json.dumps(fleet.health().as_dict())),
    }


def test_fleet_status_refuses_a_severity_without_check(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fleet = Fleet(job_env)
    with pytest.raises(SystemExit) as exc:
        main(["fleet", "status", "--severity", "warning"])
    assert exc.value.code == 2
    assert "--severity applies only with --check" in capsys.readouterr().err
    assert fleet.connects == []


@pytest.mark.parametrize(("command"), [["status"], ["metrics"]])
def test_the_claim_lookback_is_never_shorter_than_the_unclaimed_threshold(
    job_env: pytest.MonkeyPatch, command: list[str]
) -> None:
    fleet = Fleet(job_env)
    assert main(["fleet", *command, "--window", "PT1M", "--timeout", "PT7S"]) == 0
    assert main(["fleet", *command, "--window", "PT1H"]) == 0
    short, long = fleet.reads
    assert short == {
        "window": timedelta(minutes=1),
        "claim_lookback": timedelta(seconds=FleetThresholds().unclaimed_after_s),
        "deadline_margin_share": cli.FLEET_DEADLINE_MARGIN_SHARE,
        "timeout": timedelta(seconds=7),
    }
    assert short["deadline_margin_share"] == 0.1  # the documented share, not only the constant
    assert (long["window"], long["timeout"]) == (timedelta(hours=1), cli.FLEET_TIMEOUT)


@pytest.mark.parametrize(
    ("url", "arguments", "connect_timeout"),
    [
        (URL, [], 5),
        (URL, ["--timeout", "PT0.2S"], 1),
        (URL, ["--timeout", "PT2.5S"], 3),
        (f"{URL}?connect_timeout=30", [], None),  # the URL's own setting wins
    ],
)
def test_the_fleet_connection_is_bounded_by_the_timeout(
    monkeypatch: pytest.MonkeyPatch, url: str, arguments: list[str], connect_timeout: int | None
) -> None:
    monkeypatch.delenv("PGCONNECT_TIMEOUT", raising=False)
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", url)
    fleet = Fleet(monkeypatch)
    assert main(["fleet", "status", *arguments]) == 0
    (connected,) = fleet.connects
    assert connected.get("connect_timeout") == connect_timeout
    assert connected["autocommit"] is True


@pytest.mark.parametrize(
    ("pgconnect_timeout", "connect_timeout"),
    [
        (None, 5),  # unset: derived from --timeout
        ("30", None),  # set: the operator's own setting wins
        ("0", None),  # libpq's "wait forever" is the operator's choice too
        ("", 5),  # empty counts as unset, as libpq treats it
    ],
)
def test_pgconnect_timeout_set_and_non_empty_turns_the_derived_connect_timeout_off(
    job_env: pytest.MonkeyPatch, pgconnect_timeout: str | None, connect_timeout: int | None
) -> None:
    if pgconnect_timeout is None:
        job_env.delenv("PGCONNECT_TIMEOUT", raising=False)
    else:
        job_env.setenv("PGCONNECT_TIMEOUT", pgconnect_timeout)
    fleet = Fleet(job_env)
    assert main(["fleet", "status"]) == 0
    (connected,) = fleet.connects
    assert connected.get("connect_timeout") == connect_timeout


@pytest.mark.parametrize("command", [["status"], ["metrics"]])
def test_the_timeout_help_names_both_connect_settings_and_wait_forever(
    capsys: pytest.CaptureFixture[str], command: list[str]
) -> None:
    with pytest.raises(SystemExit):
        main(["fleet", *command, "--help"])
    help_text = " ".join(capsys.readouterr().out.split())
    assert (
        "each statement's timeout, and the connect timeout too unless ORQESTRA_DATABASE_URL "
        "sets connect_timeout or PGCONNECT_TIMEOUT is set; PGCONNECT_TIMEOUT=0 (libpq: wait "
        "forever) leaves the connection unbounded while --timeout still bounds each statement "
        "(default PT5S)"
    ) in help_text


@pytest.mark.parametrize("command", [["status", "--check"], ["metrics"]])
def test_a_fleet_command_without_a_database_url_is_refused(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], command: list[str]
) -> None:
    monkeypatch.delenv("ORQESTRA_DATABASE_URL", raising=False)
    fleet = Fleet(monkeypatch)
    assert main(["fleet", *command]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "error",
        "error": "ORQESTRA_DATABASE_URL is not set",
    }
    assert fleet.connects == []


def test_an_unreachable_database_fails_the_check_and_names_no_secret(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """R8: a read that failed is never reported as healthy, nor as a finding."""
    fleet = Fleet(job_env)
    fleet.fail = psycopg.OperationalError(f"connection to {URL} failed")
    assert main(["fleet", "status", "--check"]) == 1
    out = capsys.readouterr().out
    assert SECRET not in out
    assert json.loads(out) == {
        "status": "error",
        "error": "the database request failed (OperationalError)",
    }


def test_an_inconsistent_snapshot_is_refused_without_quoting_a_kind(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fleet = Fleet(job_env)
    fleet.fail = ValueError(f"{FLEET_KIND} lists a key twice")
    assert main(["fleet", "status", "--check"]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "error",
        "error": "the fleet read gave an inconsistent snapshot",
    }


def test_fleet_metrics_prints_openmetrics_text(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fleet = Fleet(job_env, "error")
    assert main(["fleet", "metrics"]) == 0  # metrics has no check: findings are figures
    out = capsys.readouterr().out
    assert out == render_openmetrics(fleet.health())
    assert out.endswith("# EOF\n")


def _leftovers(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir() if p.name.endswith(".tmp"))


@pytest.mark.parametrize(("umask", "mode"), [(0o022, 0o644), (0o077, 0o600), (0o002, 0o664)])
def test_fleet_metrics_writes_a_new_file_with_the_mode_the_umask_allows(
    job_env: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    umask: int,
    mode: int,
) -> None:
    fleet = Fleet(job_env)
    target = tmp_path / "orqestra.prom"
    previous = os.umask(umask)
    try:
        assert main(["fleet", "metrics", "--output", str(target)]) == 0
    finally:
        os.umask(previous)
    assert capsys.readouterr().out == ""
    assert target.read_text(encoding="utf-8") == render_openmetrics(fleet.health())
    assert stat.S_IMODE(target.stat().st_mode) == mode
    assert _leftovers(tmp_path) == []


def test_fleet_metrics_keeps_an_existing_files_mode(
    job_env: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fleet = Fleet(job_env)
    target = tmp_path / "orqestra.prom"
    target.write_text("old\n", encoding="utf-8")
    target.chmod(0o600)
    assert main(["fleet", "metrics", "--output", str(target)]) == 0
    assert target.read_text(encoding="utf-8") == render_openmetrics(fleet.health())
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    assert _leftovers(tmp_path) == []


def test_a_failed_write_leaves_the_file_as_it_was_and_no_temporary_file(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    Fleet(job_env)
    target = tmp_path / "orqestra.prom"
    target.write_text("old\n", encoding="utf-8")
    written: list[str] = []

    def refuse(source: Any, destination: Any) -> NoReturn:
        written.append(Path(source).name)
        raise PermissionError(13, "Permission denied")

    job_env.setattr(os, "replace", refuse)
    assert main(["fleet", "metrics", "--output", str(target)]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "error",
        "error": "cannot write --output: Permission denied",
    }
    assert target.read_text(encoding="utf-8") == "old\n"
    (temporary,) = written
    assert temporary.startswith(".orqestra.prom.")
    assert temporary.endswith(".tmp")  # never *.prom, which a textfile collector would read
    assert _leftovers(tmp_path) == []


def test_a_refused_read_leaves_the_output_file_untouched(
    job_env: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fleet = Fleet(job_env)
    fleet.fail = psycopg.OperationalError("down")
    target = tmp_path / "orqestra.prom"
    target.write_text("old\n", encoding="utf-8")
    assert main(["fleet", "metrics", "--output", str(target)]) == 1
    assert target.read_text(encoding="utf-8") == "old\n"
    assert _leftovers(tmp_path) == []


def test_a_failed_fsync_keeps_the_old_file_and_leaves_no_temporary_file(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    Fleet(job_env)
    target = tmp_path / "orqestra.prom"
    target.write_text("old\n", encoding="utf-8")

    def failing_fsync(fd: int) -> None:
        raise OSError(errno.EIO, "Input/output error")

    job_env.setattr(os, "fsync", failing_fsync)
    assert main(["fleet", "metrics", "--output", str(target)]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "error",
        "error": "cannot write --output: Input/output error",
    }
    assert target.read_text(encoding="utf-8") == "old\n"
    assert _leftovers(tmp_path) == []


def test_a_missing_output_directory_is_refused(
    job_env: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    Fleet(job_env)
    assert main(["fleet", "metrics", "--output", str(tmp_path / "absent" / "x.prom")]) == 1
    assert json.loads(capsys.readouterr().out)["error"].startswith("cannot write --output:")


def test_the_fleet_help_names_the_commands_and_the_prom_suffix(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit):
        main(["fleet", "metrics", "--help"])
    assert "*.prom" in " ".join(capsys.readouterr().out.split())
    with pytest.raises(SystemExit):
        main(["--help"])
    assert "fleet" in capsys.readouterr().out


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
