"""Command-line entry point.

Intentionally small: ``version`` and ``health`` prove the package installs,
configuration loads and logging works; ``migrate`` applies the database
schema; ``worker run`` runs one single-slot worker until SIGTERM or SIGINT
(DEC-051); ``job submit`` and ``job status`` submit a job from a JSON file of
tasks, or a staged job from a JSON object its plan is built from, through
``submit_job``, and read its derived status, per stage for a staged job (DEC-064);
``job result`` prints a staged job's answer once it has succeeded; ``job
summary`` and ``job usage`` print an invoice job's outcome summary and provider
usage report, with the call budget check on request (DEC-066). With a routing
policy, ``job submit`` checks it against the operator's fleet file and prints its
worst case and, on request, a price estimate before anything is stored; ``job
routing`` prints a job's stored policy, and ``job usage --by-route`` its usage per
route (routing policy, caps and reporting, DEC-085 to DEC-089). ``fleet status``
prints the fleet's health from one read-only snapshot, and with ``--check`` exits
3 on a finding; ``fleet metrics`` prints the same figures as OpenMetrics text, or
replaces a file with them atomically (PLAN-X1).
"""

import argparse
import dataclasses
import functools
import json
import math
import os
import re
import stat
import sys
import tempfile
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, NoReturn, cast

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import TupleRow
from pydantic import ValidationError

from orqestra import __version__
from orqestra.aggregation.budget import (
    CallBudgetCheck,
    RouteBudgetCheck,
    read_job_call_budget,
    read_job_route_budget,
)
from orqestra.aggregation.fleet import FleetHealth, FleetThresholds, Severity, assess
from orqestra.aggregation.fleet_metrics import render_openmetrics
from orqestra.aggregation.invoice import WrongJobKindError, summarize_invoice_job
from orqestra.aggregation.usage import (
    JobUsageReport,
    RouteUsageReport,
    TokenTotal,
    UnitTotal,
    report_job_route_usage,
    report_job_usage,
)
from orqestra.calls.route_policy import (
    Estimate,
    Fleet,
    FleetProblem,
    PolicyError,
    RoutingPolicy,
    estimate,
    fleet_problems,
    parse_fleet_text,
    parse_policy_text,
    parse_prices_text,
    policy_document,
    policy_sha256,
    worst_case_call_time,
    worst_case_calls,
)
from orqestra.config import Settings
from orqestra.domain.jobs import Job, JobStatus, JobSubmission, TaskSpec
from orqestra.domain.kinds import check_job_kinds
from orqestra.domain.stages import plan_staged_job
from orqestra.domain.states import TaskState
from orqestra.logging import configure_logging
from orqestra.persistence.fleet import read_fleet_snapshot
from orqestra.persistence.jobs import (
    IdempotencyConflictError,
    JobRead,
    get_job,
    get_job_result,
    get_job_stages,
    submit_job,
)
from orqestra.persistence.migrate import MigrationError, migrate, verify_current
from orqestra.persistence.routing_policies import read_routing_policy
from orqestra.persistence.shared_data import SharedDataTooLargeError, read_job_for_attempt
from orqestra.worker import builtin
from orqestra.worker.handlers import HandlerRegistry
from orqestra.worker.runtime import Worker, connect_supervisor
from orqestra.worker.settings import WorkerSettings
from orqestra.worker.shutdown import run_until_signalled
from orqestra.workloads.invoice.handler import JOB_KIND as INVOICE_JOB_KIND
from orqestra.workloads.invoice.model import Malformed, ambiguous_fields, normalize_invoice
from orqestra.workloads.invoice.summary import InvoiceJobSummary
from orqestra.workloads.invoice.verify import check_call_cap


class _Refused(Exception):  # noqa: N818 - a refusal to start, with a message safe to print
    """Startup refused; the message names no secret."""


EXIT_FINDINGS = 3
"""``fleet status --check``: a finding at or above the chosen severity."""
FLEET_WINDOW = timedelta(minutes=15)
FLEET_TIMEOUT = timedelta(seconds=5)
# Two different shares, easy to confuse. This one is the read's: an attempt is near
# its deadline when its remaining time is at most 10% of its own span (PLAN-X1 §10,
# row 7). FleetThresholds.deadline_share (50%) is assess's: a kind is under deadline
# pressure when more than half of its running attempts are near their deadline.
FLEET_DEADLINE_MARGIN_SHARE = 0.1

_DURATION = re.compile(r"PT(?=\d)(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?")


def iso_duration(text: str) -> timedelta:
    """A positive ISO 8601 time duration, such as ``PT15M``, ``PT1H30M`` or ``PT0.5S``.

    Only the time part (hours, minutes, seconds) is accepted: a day is not always
    24 hours, and a window or a timeout needs no more. The refusal never repeats
    the text given.
    """
    match = _DURATION.fullmatch(text)
    if match is None or not any(match.groups()):
        msg = "must be an ISO 8601 duration such as PT15M, PT1H30M or PT5S"
        raise argparse.ArgumentTypeError(msg)
    hours, minutes, seconds = match.groups()
    try:
        value = timedelta(
            hours=int(hours or 0), minutes=int(minutes or 0), seconds=float(seconds or 0)
        )
    except (OverflowError, ValueError):
        msg = "is too long"
        raise argparse.ArgumentTypeError(msg) from None
    if value <= timedelta(0):
        msg = "must be longer than zero"
        raise argparse.ArgumentTypeError(msg)
    return value


def _fleet_read_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--window",
        type=iso_duration,
        default=FLEET_WINDOW,
        metavar="DURATION",
        help=(
            "how far back finished work, failures and workers are counted (default PT15M); "
            "claims are looked back over at least the unclaimed threshold, 15 minutes"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=iso_duration,
        default=FLEET_TIMEOUT,
        metavar="DURATION",
        help=(
            "each statement's timeout, and the connect timeout too unless ORQESTRA_DATABASE_URL"
            " sets connect_timeout or PGCONNECT_TIMEOUT is set; PGCONNECT_TIMEOUT=0 (libpq: wait"
            " forever) leaves the connection unbounded while --timeout still bounds each"
            " statement (default PT5S)"
        ),
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="orqestra", description="Orqestra control CLI")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("version", help="print the installed version")
    sub.add_parser("health", help="load configuration and report process health as JSON")
    sub.add_parser("migrate", help="apply pending migrations to ORQESTRA_DATABASE_URL")
    worker = sub.add_parser("worker", help="run a worker")
    actions = worker.add_subparsers(dest="worker_command", required=True)
    run = actions.add_parser("run", help="run one single-slot worker until SIGTERM or SIGINT")
    run.add_argument(
        "--kind",
        action="append",
        required=True,
        dest="kinds",
        metavar="KIND",
        help=f"a job kind to run, one of: {', '.join(builtin.KINDS)}; repeat for more",
    )
    job = sub.add_parser("job", help="submit a job, or read its status, summary or usage")
    job_actions = job.add_subparsers(dest="job_command", required=True)
    submit = job_actions.add_parser(
        "submit", help="submit a job from a JSON file of tasks, or a staged job's plan"
    )
    submit.add_argument("--kind", required=True, help="the job's kind")
    submit.add_argument(
        "--idempotency-key",
        metavar="KEY",
        help="return the earlier job instead of creating another if this key was used",
    )
    submit.add_argument(
        "--max-attempts",
        type=int,
        metavar="N",
        help="the retry limit of every task that does not set its own",
    )
    submit.add_argument(
        "--routing-policy",
        metavar="FILE",
        help=(
            "store this routing policy with the job (invoice_verification only); "
            "needs --routes, and is checked against it before anything is stored"
        ),
    )
    submit.add_argument(
        "--routes",
        metavar="FILE",
        help=(
            "the fleet's routes and timing, as the operator states them; checked "
            "against the routing policy, not against the running workers"
        ),
    )
    submit.add_argument(
        "--estimate-prices",
        metavar="FILE",
        help="per-call price ceilings per route, to print an estimate, not a charge",
    )
    submit.add_argument(
        "--max-estimated-spend",
        metavar="USD",
        help="refuse the job if the estimate is above this many dollars (plain decimal text)",
    )
    submit.add_argument(
        "tasks_file",
        metavar="TASKS_FILE",
        help=(
            "a JSON array of tasks, or a JSON object with items, batch_size, fan_in, "
            "params, max_result_bytes and max_combine_input_bytes for a staged job; "
            "- reads it from standard input"
        ),
    )
    status = job_actions.add_parser(
        "status", help="print a job's derived status as JSON, per stage for a staged job"
    )
    status.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID")
    result = job_actions.add_parser(
        "result", help="print a staged job's result as JSON once the job has succeeded"
    )
    result.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID")
    routing = job_actions.add_parser(
        "routing", help="print the routing policy stored with a job as JSON"
    )
    routing.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID")
    summary = job_actions.add_parser(
        "summary", help="print an invoice job's outcome summary as JSON"
    )
    summary.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID")
    usage = job_actions.add_parser(
        "usage", help="print an invoice job's provider usage report as JSON"
    )
    usage.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID")
    usage.add_argument(
        "--max-provider-calls-per-attempt",
        type=int,
        dest="cap",
        metavar="N",
        help=(
            "the per-attempt call cap the job's workers ran with, as you assume it "
            "(it is not stored); adds the call budget check. For a job with a stored "
            "routing policy the stored caps are checked instead, and this value is unused"
        ),
    )
    usage.add_argument(
        "--by-route",
        action="store_true",
        help="add the usage per route and model, from the same snapshot",
    )
    fleet = sub.add_parser("fleet", help="read the fleet's health or its metrics")
    fleet_actions = fleet.add_subparsers(dest="fleet_command", required=True)
    fleet_status = fleet_actions.add_parser(
        "status", help="print the fleet's health as JSON from one read-only snapshot"
    )
    _fleet_read_arguments(fleet_status)
    fleet_status.add_argument(
        "--check",
        action="store_true",
        help=f"exit {EXIT_FINDINGS} if a finding is at or above --severity",
    )
    fleet_status.add_argument(
        "--severity",
        choices=[Severity.ERROR.value, Severity.WARNING.value],
        help="with --check: the least serious finding that fails the check (default error)",
    )
    fleet_metrics = fleet_actions.add_parser(
        "metrics", help="print the fleet's figures as OpenMetrics text"
    )
    _fleet_read_arguments(fleet_metrics)
    fleet_metrics.add_argument(
        "--output",
        type=Path,
        metavar="PATH",
        help=(
            "replace PATH with the text atomically instead of printing it; a refused "
            "run leaves PATH as it was. Node-exporter's textfile collector reads only "
            "*.prom files"
        ),
    )
    return parser


def _error(message: str) -> int:
    print(json.dumps({"status": "error", "error": message}))
    return 1


def _connection_string(settings: Settings) -> tuple[str, str | None]:
    """The DSN and its password, if any; ``_Refused`` if there is none, or it is malformed."""
    dsn = None if settings.database_url is None else settings.database_url.get_secret_value()
    if dsn is None or not dsn.strip():  # libpq reads a blank DSN as its default server
        msg = "ORQESTRA_DATABASE_URL is not set"
        raise _Refused(msg)
    # libpq parse errors can echo fragments of the URL, password included, so
    # they are reported generically. A byte that is not UTF-8 in the environment
    # arrives as a lone surrogate, which cannot be encoded for libpq at all.
    try:
        password = conninfo_to_dict(dsn).get("password")
    except (psycopg.ProgrammingError, UnicodeError):
        msg = "ORQESTRA_DATABASE_URL is not a valid PostgreSQL connection string"
        raise _Refused(msg) from None
    return dsn, None if password is None else str(password)


def _settings_errors(exc: ValidationError) -> list[Any]:
    """Each invalid setting's type, location and message, never its input (DEC-051).

    A value can hold a secret even where the field is not one: a ``.env`` line
    missing its newline gives one setting the text of the next.
    """
    return list(exc.errors(include_url=False, include_context=False, include_input=False))


def _driver_detail(exc: psycopg.Error) -> str:
    """A driver error's type and SQLSTATE: its message can carry connection details."""
    code = f", SQLSTATE {exc.sqlstate}" if exc.sqlstate else ""
    return f"{type(exc).__name__}{code}"


def _health() -> int:
    try:
        settings = Settings()
    except ValidationError as exc:
        print(json.dumps({"status": "error", "errors": _settings_errors(exc)}, default=str))
        return 1
    configure_logging(settings.log_level)
    print(json.dumps({"status": "ok", "version": __version__, "settings": settings.redacted()}))
    return 0


def _migrate() -> int:
    try:
        settings = Settings()
    except ValidationError as exc:
        print(json.dumps({"status": "error", "errors": _settings_errors(exc)}, default=str))
        return 1
    configure_logging(settings.log_level)
    try:
        dsn, _ = _connection_string(settings)
    except _Refused as exc:
        return _error(str(exc))
    # A migration error's text is written by the runner. A driver's message can quote
    # parts of a URL libpq parsed differently from what was meant, password included.
    try:
        applied = migrate(dsn)
    except MigrationError as exc:
        return _error(str(exc))
    except psycopg.Error as exc:
        return _error(f"the database could not be reached or migrated ({_driver_detail(exc)})")
    print(json.dumps({"status": "ok", "applied": [migration.label for migration in applied]}))
    return 0


def _registry(
    kinds: Sequence[str], settings: Settings, worker_settings: WorkerSettings
) -> HandlerRegistry:
    """The built-in handlers for exactly ``kinds``; ``_Refused`` for anything else."""
    try:
        requested = check_job_kinds(kinds)
    except (TypeError, ValueError) as exc:
        msg = f"invalid --kind: {exc}"
        raise _Refused(msg) from None
    available = builtin.handlers(worker_settings)
    unknown = [kind for kind in requested if kind not in available]
    if unknown:
        msg = f"unsupported job kinds {unknown}; this worker can run {list(builtin.KINDS)}"
        raise _Refused(msg)
    diagnostic = [kind for kind in requested if kind.startswith(builtin.DIAGNOSTIC_PREFIX)]
    if diagnostic and settings.environment == "production":
        msg = f"diagnostic handlers are refused in production: {diagnostic}"
        raise _Refused(msg)
    return HandlerRegistry({kind: available[kind] for kind in requested})


def _preflight(dsn: str, worker_settings: WorkerSettings) -> None:
    """Reach the database and check, read-only, that its schema is current; or ``_Refused``.

    Driver messages can carry connection details, so only the error's type and
    SQLSTATE are reported.
    """
    try:
        with connect_supervisor(dsn, worker_settings) as conn:
            verify_current(conn)
    except MigrationError as exc:
        msg = f"the database schema is not current: {exc}"
        raise _Refused(msg) from None
    except psycopg.Error as exc:
        msg = f"the database could not be reached or read ({_driver_detail(exc)})"
        raise _Refused(msg) from None


def _worker_run(kinds: Sequence[str]) -> int:
    """Validate everything, then run a worker until a signal stops it (DEC-051).

    Every refusal comes before a worker exists, so nothing is claimed. Once
    running, the worker's own exits apply: 0 after a controlled stop, 3 to 9
    from the worker, and nonzero for anything unexpected.
    """
    try:
        settings = Settings()
        worker_settings = WorkerSettings()
    except ValidationError as exc:
        print(json.dumps({"status": "error", "errors": _settings_errors(exc)}, default=str))
        return 1
    configure_logging(settings.log_level)
    try:
        registry = _registry(kinds, settings, worker_settings)
        dsn, _ = _connection_string(settings)
        _preflight(dsn, worker_settings)
    except _Refused as exc:
        return _error(str(exc))
    worker = Worker(
        registry=registry,
        settings=worker_settings,
        connect=functools.partial(connect_supervisor, dsn, worker_settings),
    )
    run_until_signalled(worker)
    return 0


# --- job submit / job status (DEC-064) ------------------------------------------------------


def utc_text(instant: datetime) -> str:
    """``instant`` in ISO 8601 at ``+00:00``: every timestamp the CLI prints, whatever the
    server's or the session's TimeZone, so the same row reads the same from every command.

    A database ``timestamptz`` always decodes with its offset; a naive value would be read
    as local time, so it is refused rather than guessed (as ``local_deadline`` does, DEC-067).
    """
    if instant.utcoffset() is None:
        msg = "a timestamp to print must be timezone-aware"
        raise TypeError(msg)
    return instant.astimezone(UTC).isoformat()


_TASK_FIELDS = frozenset({"task_key", "payload", "max_attempts"})
_STAGED_FIELDS = frozenset(
    {"items", "batch_size", "fan_in", "params", "max_result_bytes", "max_combine_input_bytes"}
)
# Optional in either object form: the job's shared data (PLAN-P1b 2.2).
_SHARED_FIELD = "shared"
_TASK_LIST_FIELDS = frozenset({"tasks", _SHARED_FIELD})


_NOT_FINITE = "a number that is not finite (NaN, Infinity or out of range) is not valid JSON"


def _refuse_constant(name: str) -> NoReturn:
    raise ValueError(_NOT_FINITE)


def _finite_float(literal: str) -> float:
    """A JSON number with a fraction or exponent, refused if it overflows to infinity."""
    value = float(literal)
    if not math.isfinite(value):
        raise ValueError(_NOT_FINITE)
    return value


def _encodable(text: str) -> bool:
    """Whether ``text`` can be sent to PostgreSQL: a lone surrogate has no UTF-8 encoding."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _all_encodable(value: object) -> bool:
    """Whether every string and object key inside a parsed JSON value is encodable.

    Iterative, so a value nested as deeply as the parser allows cannot exhaust the stack.
    """
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            if not _encodable(item):
                return False
        elif isinstance(item, list):
            pending.extend(item)
        elif isinstance(item, dict):
            if not all(_encodable(key) for key in item):
                return False
            pending.extend(item.values())
    return True


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """A JSON object, refused if it repeats a key: ``json`` would keep only the last."""
    obj = dict(pairs)
    if len(obj) != len(pairs):
        msg = "an object repeats a key"
        raise ValueError(msg)
    return obj


def _read_tasks_file(path: str) -> Any:
    """The parsed JSON document in ``path``, or standard input for ``-``.

    Messages name the file and the position of a syntax error, never its content.
    """
    try:
        raw = sys.stdin.buffer.read() if path == "-" else Path(path).read_bytes()
    except OSError as exc:
        msg = f"cannot read TASKS_FILE: {exc.strerror or type(exc).__name__}"
        raise _Refused(msg) from None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        msg = "TASKS_FILE is not UTF-8"
        raise _Refused(msg) from None
    try:
        return json.loads(
            text,
            parse_constant=_refuse_constant,
            parse_float=_finite_float,
            object_pairs_hook=_unique_keys,
        )
    except RecursionError:
        msg = "TASKS_FILE is nested too deeply"
        raise _Refused(msg) from None
    except ValueError as exc:
        msg = f"TASKS_FILE is not valid JSON: {exc}"
        raise _Refused(msg) from None


def _task(index: int, item: object, default_max_attempts: int | None) -> TaskSpec:
    """One task object of the file; messages name the task's index and field, not its values."""
    where = f"task {index}"
    if not isinstance(item, dict):
        msg = f"{where} must be a JSON object"
        raise _Refused(msg)
    unknown = sorted(set(item) - _TASK_FIELDS)
    if unknown:
        msg = f"{where} has unknown fields {unknown}; allowed: {sorted(_TASK_FIELDS)}"
        raise _Refused(msg)
    missing = [field for field in ("task_key", "payload") if field not in item]
    if missing:
        msg = f"{where} is missing {missing}"
        raise _Refused(msg)
    if not isinstance(item["task_key"], str):
        msg = f"{where}: task_key must be a string"
        raise _Refused(msg)
    if not _encodable(item["task_key"]):
        msg = f"{where}: task_key cannot be encoded as UTF-8"
        raise _Refused(msg)
    if not _all_encodable(item["payload"]):
        msg = f"{where}: payload holds a string or key that cannot be encoded as UTF-8"
        raise _Refused(msg)
    if "max_attempts" in item:
        max_attempts = item["max_attempts"]
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int):
            msg = f"{where}: max_attempts must be an integer"
            raise _Refused(msg)
    elif default_max_attempts is None:
        msg = f"{where} sets no max_attempts and --max-attempts was not given"
        raise _Refused(msg)
    else:
        max_attempts = default_max_attempts
    return TaskSpec(item["task_key"], item["payload"], max_attempts)


def _submission(args: argparse.Namespace) -> JobSubmission:
    """The submission ``job submit`` describes; ``_Refused`` before any database access."""
    # Arguments that are not UTF-8 on the command line arrive as lone surrogates.
    for option, value in (("--kind", args.kind), ("--idempotency-key", args.idempotency_key)):
        if value is not None and not _encodable(value):
            msg = f"{option} cannot be encoded as UTF-8"
            raise _Refused(msg)
    try:
        check_job_kinds([args.kind])
    except (TypeError, ValueError) as exc:
        msg = f"invalid --kind: {exc}"
        raise _Refused(msg) from None
    document = _read_tasks_file(args.tasks_file)
    shared = None
    if isinstance(document, dict) and "tasks" in document:
        # The task-list form with shared data: {"tasks": [...], "shared": {...}}.
        unknown = sorted(set(document) - _TASK_LIST_FIELDS)
        if unknown:
            msg = (
                f"the task list has unknown fields {unknown}; allowed: {sorted(_TASK_LIST_FIELDS)}"
            )
            raise _Refused(msg)
        shared = _shared(document)
        document = document["tasks"]
        if not isinstance(document, list):
            msg = "tasks must be a JSON array"
            raise _Refused(msg)
    elif isinstance(document, dict):
        return _staged_submission(args, document)
    if not isinstance(document, list):
        msg = "TASKS_FILE must hold a JSON array of tasks, or a staged job's JSON object"
        raise _Refused(msg)
    tasks = tuple(_task(i, item, args.max_attempts) for i, item in enumerate(document))
    try:
        return JobSubmission(args.kind, tasks, args.idempotency_key, shared=shared)
    except (TypeError, ValueError) as exc:
        raise _Refused(str(exc)) from None


def _shared(document: dict[str, Any]) -> dict[str, Any] | None:
    """The document's ``shared`` object, or ``None``; refusals name the field, not its value.

    Its full check (``check_shared_data``) runs when the submission is built.
    """
    if _SHARED_FIELD not in document:
        return None
    shared = document[_SHARED_FIELD]
    if not isinstance(shared, dict):
        msg = "shared must be a JSON object"
        raise _Refused(msg)
    if not _all_encodable(shared):
        msg = "shared holds a string or key that cannot be encoded as UTF-8"
        raise _Refused(msg)
    return shared


def _whole_number(document: dict[str, Any], field: str) -> int:
    value = document[field]
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{field} must be an integer"
        raise _Refused(msg)
    return value


def _staged_submission(args: argparse.Namespace, document: dict[str, Any]) -> JobSubmission:
    """A staged job's submission, its tasks planned by ``plan_staged_job`` (DEC-079).

    Messages name a field, never its value. Every task's retry limit is
    ``--max-attempts``, which a staged job requires.
    """
    unknown = sorted(set(document) - _STAGED_FIELDS - {_SHARED_FIELD})
    if unknown:
        allowed = sorted(_STAGED_FIELDS | {_SHARED_FIELD})
        msg = f"the staged job has unknown fields {unknown}; allowed: {allowed}"
        raise _Refused(msg)
    missing = sorted(_STAGED_FIELDS - set(document))
    if missing:
        msg = f"the staged job is missing {missing}"
        raise _Refused(msg)
    if args.max_attempts is None:
        msg = "a staged job needs --max-attempts, the retry limit of each of its tasks"
        raise _Refused(msg)
    items = document["items"]
    if not isinstance(items, list):
        msg = "items must be a JSON array"
        raise _Refused(msg)
    if not _all_encodable(items) or not _all_encodable(document["params"]):
        msg = "items or params hold a string or key that cannot be encoded as UTF-8"
        raise _Refused(msg)
    batch_size, fan_in = _whole_number(document, "batch_size"), _whole_number(document, "fan_in")
    result_bytes = _whole_number(document, "max_result_bytes")
    input_bytes = _whole_number(document, "max_combine_input_bytes")
    shared = _shared(document)
    try:
        tasks = plan_staged_job(
            items,
            batch_size=batch_size,
            fan_in=fan_in,
            max_attempts=args.max_attempts,
            params=document["params"],
        )
        return JobSubmission(
            args.kind,
            tasks,
            args.idempotency_key,
            max_result_bytes=result_bytes,
            max_combine_input_bytes=input_bytes,
            shared=shared,
        )
    except (TypeError, ValueError) as exc:
        raise _Refused(str(exc)) from None


# --- A routing policy at submission (G4, G5) ---------------------------------------------

_ROUTING_OPTIONS = (
    ("--routes", "routes"),
    ("--estimate-prices", "estimate_prices"),
    ("--max-estimated-spend", "max_estimated_spend"),
)
# Plain decimal text, as the price file's ceilings: no sign, exponent, space, NaN or Infinity.
_USD_TEXT = re.compile(r"[0-9]{1,32}(?:\.[0-9]{1,32})?", re.ASCII)
_MICROSECOND = timedelta(microseconds=1)
EXCEEDS_TIMING = "routing_policy_exceeds_timing"


@dataclasses.dataclass(frozen=True, slots=True)
class RoutingCheck:
    """A routing policy that passed the fleet check, and what ``job submit`` prints for it.

    ``worst_case_calls`` is the most calls one attempt of the largest task can make,
    and ``route_worst_case_calls`` the most on each route. Without a ladder any route
    may serve every item, so every route's figure is the attempt's. With one, each
    route counts its rung's reads, and the attempt the larger of the largest route's
    figure and the sum over every reachable rung (``cap_shortfalls``'s rule). The
    estimate is printed and compared, never stored (DEC-062).
    """

    policy: RoutingPolicy
    worst_case_calls: int
    estimate: Estimate | None
    route_worst_case_calls: Mapping[str, int]


def _check_routing_arguments(args: argparse.Namespace) -> None:
    """Refuse an incomplete set of routing options before any file is read."""
    if args.routing_policy is None:
        for option, name in _ROUTING_OPTIONS:
            if getattr(args, name) is not None:
                msg = f"{option} needs --routing-policy"
                raise _Refused(msg)
        return
    if args.routes is None:
        msg = "--routing-policy needs --routes, the fleet's routes and timing"
        raise _Refused(msg)
    if args.max_estimated_spend is not None and args.estimate_prices is None:
        msg = "--max-estimated-spend needs --estimate-prices"
        raise _Refused(msg)
    if args.max_estimated_spend is not None:
        _max_spend(args.max_estimated_spend)
    if args.kind != INVOICE_JOB_KIND:
        # The fleet check sizes the worst case by the workload's calls per item, and only
        # invoice verification has that rule (FINAL-AUDIT-P2 G4). A library caller of
        # submit_job may still store a policy on any kind; a worker ignores it there (G2).
        msg = f"a routing policy is accepted only for {INVOICE_JOB_KIND} jobs"
        raise _Refused(msg)


def _read_document[T](option: str, path: str, parse: Callable[[bytes], T]) -> T:
    """``parse`` of the file ``option`` names; messages give the option and a code, no content."""
    try:
        raw = Path(path).read_bytes()
    except OSError as exc:
        msg = f"cannot read {option}: {exc.strerror or type(exc).__name__}"
        raise _Refused(msg) from None
    try:
        return parse(raw)
    except PolicyError as exc:
        msg = f"{option} is refused: {exc}"
        raise _Refused(msg) from None


def _max_spend(text: str) -> Decimal:
    if _USD_TEXT.fullmatch(text) is None:
        msg = "--max-estimated-spend must be plain decimal text, such as 2.50"
        raise _Refused(msg)
    return Decimal(text)


def _task_calls(index: int, payload: object) -> int:
    """The most provider calls one attempt of an invoice batch task can make, retries apart.

    The verify handler calls its route once per ambiguous amount of an invoice
    (``ambiguous_fields``) and never for a malformed one. Messages name the task's
    index only, never a value.
    """
    if (
        not isinstance(payload, dict)
        or set(payload) != {"offset", "items"}
        or isinstance(payload["offset"], bool)
        or not isinstance(payload["offset"], int)
        or payload["offset"] < 0
        or not isinstance(payload["items"], list)
    ):
        msg = f"task {index}: a routing policy needs an invoice batch payload, {{offset, items}}"
        raise _Refused(msg)
    calls = 0
    for item in payload["items"]:
        invoice = normalize_invoice(item)
        if not isinstance(invoice, Malformed):
            calls += len(ambiguous_fields(invoice))
    return calls


def _problem_text(problem: FleetProblem) -> str:
    where = "the attempt cap" if problem.route_id is None else f"route {problem.route_id}"
    needed = "" if problem.needed is None else f", needs {problem.needed}"
    return f"{problem.code.value} ({where}{needed})"


def _fleet_refusals(policy: RoutingPolicy, fleet: Fleet, calls_per_task: int) -> list[str]:
    """Every reason ``fleet`` cannot serve ``policy``: P2-1's codes, then the timing rule."""
    # worst_case_calls is items x calls_per_item x (1 + retries), linear in both, so one
    # "item" carrying the largest task's own count is that task's exact worst case.
    problems = fleet_problems(policy, fleet, largest_batch=1, calls_per_item=calls_per_task)
    reasons = [_problem_text(problem) for problem in problems]
    if all(route.route_id in fleet.routes for route in policy.routes):
        # check_route_budget's rule with the fleet file's values, in whole microseconds.
        timeouts = {route_id: route.timeout for route_id, route in fleet.routes.items()}
        needed = worst_case_call_time(policy, timeouts, fleet.usage_handoff_bound)
        available = (fleet.execution_timeout - fleet.fence_margin) // _MICROSECOND
        if needed > available:
            reasons.append(EXCEEDS_TIMING)
    return reasons


def check_routing(args: argparse.Namespace, submission: JobSubmission) -> RoutingCheck:
    """The routing policy ``job submit`` was given, checked; ``_Refused`` otherwise.

    Runs before any database access, so a refusal stores nothing. The check is
    against the operator's ``--routes`` file, never the running workers; a worker
    checks itself again at claim (FINAL-AUDIT-P2 G4).
    """
    if submission.max_result_bytes is not None:
        msg = "a routing policy is not accepted for a staged job"
        raise _Refused(msg)
    policy = _read_document(
        "--routing-policy", args.routing_policy, functools.partial(parse_policy_text, ladders=True)
    )
    fleet = _read_document("--routes", args.routes, parse_fleet_text)
    calls_per_task = max(
        _task_calls(index, task.payload) for index, task in enumerate(submission.tasks)
    )
    reasons = _fleet_refusals(policy, fleet, calls_per_task)
    if reasons:
        msg = f"the fleet in --routes cannot serve the routing policy: {'; '.join(reasons)}"
        raise _Refused(msg)
    figure: Estimate | None = None
    if args.estimate_prices is not None:
        prices = _read_document("--estimate-prices", args.estimate_prices, parse_prices_text)
        max_attempts_total = sum(task.max_attempts for task in submission.tasks)
        try:
            figure = estimate(policy, prices, max_attempts_total)
        except PolicyError as exc:
            msg = f"--estimate-prices is refused for this policy: {exc}"
            raise _Refused(msg) from None
        limit = None if args.max_estimated_spend is None else _max_spend(args.max_estimated_spend)
        if limit is not None and figure.exceeds(limit):
            msg = f"the {figure.label} is {_usd(figure.total)} USD, above --max-estimated-spend"
            raise _Refused(msg)
    per_route = {
        route.route_id: worst_case_calls(
            policy, route.route_id, items=1, calls_per_item=calls_per_task
        )
        for route in policy.routes
    }
    worst = max(per_route.values())
    if policy.ladder is not None:  # climbing reads every reachable rung in one attempt
        ladder = policy.ladder
        climb = sum(per_route[ladder.ladder[rung]] for rung in ladder.reachable_rungs())
        worst = max(worst, climb)
    return RoutingCheck(policy, worst, figure, MappingProxyType(per_route))


def _usd(amount: Decimal) -> str:
    """An exact dollar figure as plain decimal text, never in exponent form."""
    return format(amount, "f")


def routing_document(check: RoutingCheck) -> dict[str, object]:
    """What ``job submit`` prints about an accepted routing policy; nothing of it is stored."""
    figure = check.estimate
    return {
        "policy_sha256": policy_sha256(check.policy),
        "worst_case_calls": {
            "attempt": check.worst_case_calls,
            "routes": {
                route.route_id: check.route_worst_case_calls[route.route_id]
                for route in check.policy.routes
            },
        },
        "estimate": None
        if figure is None
        else {
            "label": figure.label,
            "per_route": {route_id: _usd(v) for route_id, v in figure.per_route.items()},
            "total": _usd(figure.total),
        },
    }


def _database_error(exc: psycopg.Error) -> str:
    """A database failure described by its type, SQLSTATE and constraint only.

    Driver messages can quote the connection string or the submitted values.
    """
    detail = f", SQLSTATE {exc.sqlstate}" if exc.sqlstate else ""
    if isinstance(exc, psycopg.errors.IntegrityError) and exc.diag.constraint_name:
        detail += f", constraint {exc.diag.constraint_name}"
    return f"the database request failed ({type(exc).__name__}{detail})"


def _submit(
    conn: psycopg.Connection[TupleRow],
    submission: JobSubmission,
    routing: RoutingCheck | None = None,
) -> dict[str, object]:
    try:
        result = submit_job(conn, submission)
    except IdempotencyConflictError as exc:
        raise _Refused(str(exc)) from None
    except SharedDataTooLargeError as exc:
        # The size is the database's measure; neither it nor the data is printed.
        msg = f"shared data is larger than {exc.size_limit} bytes as stored"
        raise _Refused(msg) from None
    document: dict[str, object] = {
        "job_id": str(result.job.id),
        "kind": result.job.kind,
        "idempotency_key": result.job.idempotency_key,
        "created": result.created,
        "created_at": utc_text(result.job.created_at),
    }
    if routing is not None:
        document["routing"] = routing_document(routing)
    return document


def _read_job(job_id: uuid.UUID, read: Callable[[], JobRead | None]) -> JobRead:
    """``read()``, refusing an unknown job and a job without tasks."""
    try:
        found = read()
    except ValueError:
        # submit_job never creates a job without tasks; only a manual edit can.
        msg = f"job {job_id} has no tasks"
        raise _Refused(msg) from None
    if found is None:
        msg = f"job {job_id} not found"
        raise _Refused(msg)
    return found


def _status_document(read: JobRead) -> dict[str, object]:
    """A job's status; a staged job's also lists every stage, from the same snapshot.

    A stage is ``released`` once its tasks may be claimed: stage 0 from submission,
    a combine stage when the stage below has succeeded (DEC-079).
    """
    job, progress = read.job, read.progress
    document: dict[str, object] = {
        "job_id": str(job.id),
        "kind": job.kind,
        "idempotency_key": job.idempotency_key,
        "created_at": utc_text(job.created_at),
        "job_status": progress.status.value,
        "task_counts": {state.value: progress.task_counts[state] for state in TaskState},
    }
    if read.staged:
        document["stages"] = [
            {
                "stage": stage.stage,
                "tasks": stage.task_count,
                "succeeded": stage.succeeded,
                "finished": stage.finished,
                "released": stage.stage == 0 or stage.released_at is not None,
            }
            for stage in read.stages
        ]
    return document


def _status(conn: psycopg.Connection[TupleRow], job_id: uuid.UUID) -> dict[str, object]:
    document = _status_document(_read_job(job_id, lambda: get_job_stages(conn, job_id)))
    # Shared data is written with its job and never changes (append-only, and the job
    # cannot be deleted under it), so this second read agrees with the first. Only its
    # size is printed, never its content.
    read = read_job_for_attempt(conn, job_id)
    if read is not None and read[1] is not None:
        document["shared_data_bytes"] = read[1]
    return document


class _NotSucceeded(_Refused):
    """``job result`` for a job without an answer yet; the status is printed with the error."""

    def __init__(self, message: str, status: dict[str, object]) -> None:
        super().__init__(message)
        self.status = status


def _result(conn: psycopg.Connection[TupleRow], job_id: uuid.UUID) -> dict[str, object]:
    read = _read_job(job_id, lambda: get_job_result(conn, job_id))
    status = _status_document(read)
    if not read.staged:
        msg = f"job {job_id} is not a staged job; job result prints a staged job's answer"
        raise _NotSucceeded(msg, status)
    if read.progress.status is not JobStatus.SUCCEEDED:
        msg = f"job {job_id} has not succeeded"
        raise _NotSucceeded(msg, status)
    return {**status, "result": read.result}


# --- job summary / job usage (DEC-066) ------------------------------------------------------


def _by_value[K: StrEnum](counts: Mapping[K, int]) -> dict[str, int]:
    """A count per enum member, keyed by its stable value."""
    return {key.value: count for key, count in counts.items()}


def _unit_totals(totals: Mapping[str, UnitTotal]) -> dict[str, dict[str, object]]:
    """Exact amounts per unit, as plain decimal strings so no digit is lost to a float."""
    return {
        unit: {"amount": format(total.amount, "f"), "calls": total.calls}
        for unit, total in totals.items()
    }


def _job_head(job: Job, observed_at: datetime, job_status: JobStatus) -> dict[str, object]:
    return {
        "job_id": str(job.id),
        "kind": job.kind,
        "observed_at": utc_text(observed_at),
        "job_status": job_status.value,
    }


def summary_document(summary: InvoiceJobSummary) -> dict[str, object]:
    """Every field and property of ``summary`` as JSON values: identifiers and counts only."""
    return {
        **_job_head(summary.job, summary.observed_at, summary.job_status),
        "task_counts": _by_value(summary.task_counts),
        "expected_items": summary.expected_items,
        "processed_items": summary.processed_items,
        "verified": summary.verified,
        "rejected": summary.rejected,
        "needs_review": summary.needs_review,
        "malformed": summary.malformed,
        "provider_assisted_items": summary.provider_assisted_items,
        "unprocessed_items": summary.unprocessed_items,
        "missing_items": summary.missing_items,
        "invalid_items": summary.invalid_items,
        "finished": summary.finished,
        "integrity_ok": summary.integrity_ok,
        "complete": summary.complete,
        "anomalies": _by_value(summary.anomalies),
        "anomaly_samples": [
            {"code": sample.code.value, "task_key": sample.task_key, "index": sample.index}
            for sample in summary.anomaly_samples
        ],
    }


# FINAL-AUDIT-P2 H1: the stored caps bind only workers that read them.
CAP_ENFORCEMENT = "stored, and enforced by every worker at this version"


def _route_budget(check: RouteBudgetCheck) -> dict[str, object]:
    return {
        "route_id": check.route_id,
        "allowed": check.allowed,
        "cap": check.cap,
        "bound": check.bound,
        "calls": check.calls,
        "over_bound": check.over_bound,
        "verdict": check.verdict.value,
        "unknown_reason": None if check.unknown_reason is None else check.unknown_reason.value,
    }


def budget_document(check: CallBudgetCheck) -> dict[str, object]:
    """``check`` as JSON values; ``unknown_reason`` is ``null`` unless the verdict is unknown.

    A check against the operator's cap prints exactly as before. A check against a
    stored routing policy (``cap_source = "job"``) adds how the caps are enforced
    and one entry per route.
    """
    document: dict[str, object] = {
        "cap": check.cap,
        "cap_source": check.cap_source,
        "max_attempts_total": check.max_attempts_total,
        "bound": check.bound,
        "calls": check.calls,
        "finality": check.finality.value,
        "verdict": check.verdict.value,
        "unknown_reason": None if check.unknown_reason is None else check.unknown_reason.value,
    }
    if check.cap_source == "job":
        document["cap_enforcement"] = CAP_ENFORCEMENT
        document["routes"] = [_route_budget(route) for route in check.routes]
    return document


def _tokens(total: TokenTotal) -> dict[str, object]:
    # A missing count is never read as zero: "total" is a lower bound while "missing" > 0.
    return {"total": total.total, "missing": total.missing, "complete": total.complete}


def by_rung_document(routes: RouteUsageReport) -> list[dict[str, object]]:
    """``routes.by_rung`` as JSON values, in rung order; a call without a rung is rung 0."""
    return [
        {
            "rung": usage.rung,
            "calls": usage.calls,
            "answered": usage.answered,
            "failed": usage.failed,
            "unresolved": usage.unresolved,
        }
        for usage in (routes.by_rung or {}).values()
    ]


def by_route_document(routes: RouteUsageReport) -> list[dict[str, object]]:
    """``routes.by_route`` as JSON values, in route order (FINAL-AUDIT-P2 G6)."""
    return [
        {
            "route_id": usage.route_id,
            "model": usage.model,
            "calls": usage.calls,
            "answered": usage.answered,
            "failed": usage.failed,
            "unresolved": usage.unresolved,
            "input_tokens": _tokens(usage.input_tokens),
            "output_tokens": _tokens(usage.output_tokens),
            "answered_without_tokens": usage.answered_without_tokens,
            "tokens_partial": usage.tokens_partial,
            "reported_totals": _unit_totals(usage.reported_totals),
        }
        for usage in routes.by_route.values()
    ]


def usage_document(
    report: JobUsageReport, check: CallBudgetCheck | None = None
) -> dict[str, object]:
    """Every field of ``report`` as JSON values, and ``budget`` when ``check`` is given."""
    document: dict[str, object] = {
        **_job_head(report.job, report.observed_at, report.job_status),
        "finished": report.finished,
        "finality": report.finality.value,
        "attempts_by_capture": _by_value(report.attempts_by_capture),
        "unclosed_attempts": report.unclosed_attempts,
        "calls": report.calls,
        "answered": report.answered,
        "failed": report.failed,
        "unresolved": report.unresolved,
        "settled_without_reported_usage": report.settled_without_reported_usage,
        "reported_totals": _unit_totals(report.reported_totals),
        "by_attempt_state": {
            state.value: {
                "attempts": usage.attempts,
                "calls": usage.calls,
                "answered": usage.answered,
                "failed": usage.failed,
                "unresolved": usage.unresolved,
                "reported_totals": _unit_totals(usage.reported_totals),
            }
            for state, usage in report.by_attempt_state.items()
        },
        "late_intents": report.late_intents,
        "late_results": report.late_results,
        "estimated_exposure_units": report.estimated_exposure_units,
        "unresolved_without_estimate": report.unresolved_without_estimate,
        "assisted_items": report.assisted_items,
        "assisted_checked_tasks": report.assisted_checked_tasks,
        "assisted_unchecked_tasks": report.assisted_unchecked_tasks,
        "anomalies": _by_value(report.anomalies),
        "anomaly_samples": [
            {
                "code": sample.code.value,
                "task_key": sample.task_key,
                "attempt_number": sample.attempt_number,
            }
            for sample in report.anomaly_samples
        ],
    }
    if check is not None:
        document["budget"] = budget_document(check)
    return document


def _not_found(job_id: uuid.UUID) -> NoReturn:
    msg = f"job {job_id} not found"
    raise _Refused(msg)


def _read_invoice_job[T](job_id: uuid.UUID, read: Callable[[], T | None]) -> T:
    """``read()``, refusing an unknown job, another kind and a job without tasks.

    The refusals name the job id only, never the stored kind or any task value.
    """
    try:
        result = read()
    except WrongJobKindError:
        msg = f"job {job_id} is not an {INVOICE_JOB_KIND} job"
        raise _Refused(msg) from None
    except ValueError:
        # submit_job never creates a job without tasks; only a manual edit can.
        msg = f"job {job_id} has no tasks"
        raise _Refused(msg) from None
    if result is None:
        _not_found(job_id)
    return result


def _summary(conn: psycopg.Connection[TupleRow], job_id: uuid.UUID) -> dict[str, object]:
    summary = _read_invoice_job(job_id, lambda: summarize_invoice_job(conn, job_id))
    return summary_document(summary)


def _usage(
    conn: psycopg.Connection[TupleRow], job_id: uuid.UUID, cap: int | None, by_route: bool = False
) -> dict[str, object]:
    if by_route:
        return _usage_by_route(conn, job_id, cap)
    if cap is None:
        report = _read_invoice_job(job_id, lambda: report_job_usage(conn, job_id))
        return usage_document(report)
    report, check = _read_invoice_job(job_id, lambda: read_job_call_budget(conn, job_id, cap=cap))
    return usage_document(report, check)


def _usage_by_route(
    conn: psycopg.Connection[TupleRow], job_id: uuid.UUID, cap: int | None
) -> dict[str, object]:
    if cap is None:
        report, routes = _read_invoice_job(job_id, lambda: report_job_route_usage(conn, job_id))
        document = {**usage_document(report), "by_route": by_route_document(routes)}
        if routes.by_rung is not None:  # only a job whose stored policy has a ladder
            document["by_rung"] = by_rung_document(routes)
            document["escalations"] = dict(routes.escalations or {})
        return document
    report, routes, check = _read_invoice_job(
        job_id, lambda: read_job_route_budget(conn, job_id, cap=cap)
    )
    return {**usage_document(report, check), "by_route": by_route_document(routes)}


def _routing(conn: psycopg.Connection[TupleRow], job_id: uuid.UUID) -> dict[str, object]:
    """The policy stored with any kind of job; ``_Refused`` for no job or no policy."""
    try:
        policy = read_routing_policy(conn, job_id)
    except ValueError as exc:  # a stored label that does not match: names the job only
        raise _Refused(str(exc)) from None
    if policy is None:
        # A policy is written with its job and the job cannot be deleted after it, so
        # a second read cannot miss a policy the first one would have found.
        if get_job(conn, job_id) is None:
            _not_found(job_id)
        msg = f"job {job_id} has no routing policy"
        raise _Refused(msg)
    return {
        "job_id": str(job_id),
        "policy_sha256": policy_sha256(policy),
        "policy": policy_document(policy),
    }


def _checked_cap(cap: int | None) -> int | None:
    """The ``--max-provider-calls-per-attempt`` value, or ``_Refused`` without echoing it."""
    if cap is None:
        return None
    try:
        return check_call_cap("--max-provider-calls-per-attempt", cap)
    except (TypeError, ValueError) as exc:
        raise _Refused(str(exc)) from None


def _on_current_schema(
    dsn: str,
    action: Callable[[psycopg.Connection[TupleRow]], dict[str, object]],
    *,
    connect_timeout: int | None = None,
) -> dict[str, object]:
    """Run ``action`` on an autocommit connection once the schema is checked to be current.

    ``connect_timeout``, when given, bounds the connection attempt in seconds.
    """
    options: dict[str, Any] = (
        {} if connect_timeout is None else {"connect_timeout": connect_timeout}
    )
    try:
        with psycopg.connect(dsn, autocommit=True, **options) as conn:
            try:
                verify_current(conn)
            except MigrationError as exc:
                msg = f"the database schema is not current: {exc}"
                raise _Refused(msg) from None
            return action(conn)
    except psycopg.Error as exc:
        raise _Refused(_database_error(exc)) from None
    except UnicodeError:
        # A backstop: every string is checked before this point.
        msg = "a value cannot be encoded as UTF-8 for the database"
        raise _Refused(msg) from None
    except RecursionError:
        # The parser's depth limit is the only one, and psycopg encodes the payload
        # again on a deeper stack, so a payload just inside that limit can fail here.
        # Nothing was stored: the submission's one transaction never reached the server.
        msg = "a value is nested too deeply to send to the database"
        raise _Refused(msg) from None


def _job(args: argparse.Namespace) -> int:
    """Any ``job`` command: one JSON line on stdout, exit 0 or 1 (DEC-064, DEC-066)."""
    try:
        settings = Settings()
    except ValidationError as exc:
        print(json.dumps({"status": "error", "errors": _settings_errors(exc)}, default=str))
        return 1
    configure_logging(settings.log_level)
    try:
        action: Callable[[psycopg.Connection[TupleRow]], dict[str, object]]
        if args.job_command == "submit":
            _check_routing_arguments(args)
            submission = _submission(args)
            routing = None
            if args.routing_policy is not None:
                routing = check_routing(args, submission)
                submission = dataclasses.replace(submission, routing_policy=routing.policy)
            action = functools.partial(_submit, submission=submission, routing=routing)
        elif args.job_command == "summary":
            action = functools.partial(_summary, job_id=args.job_id)
        elif args.job_command == "usage":
            cap = _checked_cap(args.cap)
            action = functools.partial(_usage, job_id=args.job_id, cap=cap, by_route=args.by_route)
        elif args.job_command == "routing":
            action = functools.partial(_routing, job_id=args.job_id)
        elif args.job_command == "result":
            action = functools.partial(_result, job_id=args.job_id)
        else:
            action = functools.partial(_status, job_id=args.job_id)
        dsn, _ = _connection_string(settings)
        output = _on_current_schema(dsn, action)
    except _NotSucceeded as exc:
        print(json.dumps({"status": "error", "error": str(exc), **exc.status}))
        return 1
    except _Refused as exc:
        return _error(str(exc))
    print(json.dumps({"status": "ok", **output}))
    return 0


def _fleet_connect_timeout(dsn: str, timeout: timedelta) -> int | None:
    """``--timeout`` in whole seconds (at least 1), unless the operator set their own.

    Without one, a host that drops packets would hold the command at connect,
    before any statement timeout applies. The URL's ``connect_timeout`` or a
    non-empty ``PGCONNECT_TIMEOUT`` is the operator's own setting, and wins, even
    0, which libpq reads as wait forever. An empty ``PGCONNECT_TIMEOUT`` is unset.
    """
    if conninfo_to_dict(dsn).get("connect_timeout") or os.environ.get("PGCONNECT_TIMEOUT"):
        return None
    return max(1, math.ceil(timeout.total_seconds()))


def _fleet_health(conn: psycopg.Connection[TupleRow], args: argparse.Namespace) -> FleetHealth:
    thresholds = FleetThresholds()
    try:
        snapshot = read_fleet_snapshot(
            conn,
            window=args.window,
            # The read looks back over max(window, claim_lookback): never shorter
            # than the unclaimed threshold, so a short --window cannot misfire.
            claim_lookback=timedelta(seconds=thresholds.unclaimed_after_s),
            deadline_margin_share=FLEET_DEADLINE_MARGIN_SHARE,
            timeout=args.timeout,
        )
        return assess(snapshot, thresholds)
    except ValueError:
        # A snapshot or an assessment that breaks its own invariants; the message
        # could quote a kind, so it is not repeated.
        msg = "the fleet read gave an inconsistent snapshot"
        raise _Refused(msg) from None


def write_atomically(path: Path, text: str) -> None:
    """Replace ``path`` with ``text``, so a reader sees the old file or the new, never part.

    The text goes to a unique temporary file in ``path``'s directory, named so a
    collector that reads ``*.prom`` never reads it, and then replaces ``path``. Two
    overlapping writers never interleave: the last to finish wins. ``path`` keeps
    its mode; a new file gets the mode the umask allows (0644 under umask 022). On
    any failure the temporary file is removed and ``path`` is left as it was.
    """
    try:
        mode = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        umask = os.umask(0)
        os.umask(umask)
        mode = 0o666 & ~umask
    with tempfile.NamedTemporaryFile(
        "w",
        encoding="utf-8",
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
        delete=False,
    ) as handle:
        temporary = Path(handle.name)
        try:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.chmod(mode)
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _fleet(args: argparse.Namespace) -> int:
    """``fleet status`` or ``fleet metrics``: exit 0, 1 on a refusal, 3 on a failed check."""
    try:
        settings = Settings()
    except ValidationError as exc:
        print(json.dumps({"status": "error", "errors": _settings_errors(exc)}, default=str))
        return 1
    configure_logging(settings.log_level)
    try:
        dsn, _ = _connection_string(settings)
        output = _on_current_schema(
            dsn,
            lambda conn: {"health": _fleet_health(conn, args)},
            connect_timeout=_fleet_connect_timeout(dsn, args.timeout),
        )
        health = cast(FleetHealth, output["health"])
        if args.fleet_command == "metrics":
            text = render_openmetrics(health)
            if args.output is None:
                sys.stdout.write(text)
                return 0
            try:
                write_atomically(args.output, text)
            except OSError as exc:
                msg = f"cannot write --output: {exc.strerror or type(exc).__name__}"
                raise _Refused(msg) from None
            return 0
    except _Refused as exc:
        return _error(str(exc))
    print(json.dumps({"status": "ok", **health.as_dict()}))
    severity = Severity(args.severity or Severity.ERROR.value)
    if args.check and health.has_findings_at(severity):
        return EXIT_FINDINGS
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI; returns the process exit code."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    fleet_status = args.command == "fleet" and args.fleet_command == "status"
    if fleet_status and args.severity is not None and not args.check:
        parser.error("--severity applies only with --check")
    if args.command == "version":
        print(__version__)
        return 0
    if args.command == "health":
        return _health()
    if args.command == "migrate":
        return _migrate()
    if args.command == "worker":
        return _worker_run(args.kinds)
    if args.command == "job":
        return _job(args)
    if args.command == "fleet":
        return _fleet(args)
    return 2  # pragma: no cover - argparse rejects unknown commands first


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
