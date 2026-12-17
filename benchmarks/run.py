"""One benchmark cell: start workers, submit, wait, collect, gate, and build the result.

``run_cell(schema_url, cell, ...)`` takes a ready, migrated schema, so the CI
smoke test can hand it a schema of the integration suite's ``orqestra_test``
database and neither database guard is weakened. ``python -m benchmarks.run``
creates and drops a run schema in the ``orqestra_bench`` database itself
(``benchmarks.database``) and writes the result file.

A cell runs one profile:

=========  ==============================================  ======================
profile    worker process                                  task payload
=========  ==============================================  ======================
``echo``   ``orqestra worker run --kind diagnostic.echo``  ``{"n": <index>}``
``wait``   ``orqestra worker run --kind diagnostic.wait``  ``{"seconds": 0.05}``
``invoice`` ``python -m benchmarks.worker``                a DEC-052 invoice batch
``extract`` ``python -m benchmarks.worker --workload extract`` a batch of document texts
=========  ==============================================  ======================

The ``extract`` profile (``benchmarks.extract``) sends every generated document
(``benchmarks.documents``) to the model and needs ``--provider openrouter``. Its
workers get their own settings (``cell_worker_settings``): an execution timeout
that fits one call per document of a batch. Its gate adds ``extraction_complete``
and ``extraction_usage`` to the engine checks, and its record adds an
``extraction`` block (latency, time split, accuracy, tokens and cost, retries and
errors by code). A live run needs the model's price per million tokens
(``--price-in-per-mtok``, ``--price-out-per-mtok``); a dry run uses synthetic ones.

The job is submitted through ``orqestra job submit`` from a task file, every
task with ``max_attempts`` 3 (8 with OpenRouter, below). Workers start first and
are waited for until each has logged ``worker_started`` (its signal handlers are
installed by then), so a SIGTERM at the end always finds a worker that can stop
gracefully.

**Supervision.** A worker that exits while the job still has queued or running
tasks is recorded in ``failures.exits_while_running`` and replaced with the same
command, up to ``replacement_limit(workers)`` (4 x workers) replacements a cell, so
one death does not end the cell. A worker that stopped itself for a stalled
database call (exit 4) is replaced ``STALL_REPLACEMENT_DELAY`` (1 s) later, so its
replacement does not walk into the same slowdown; any other exit is replaced at
once. A long pause (the campaign saw a 58 s checkpoint) can still use up the bound,
because a replacement can stall again every few seconds: the engine riding out an
idle stall is what keeps a fleet whole, and this is the backstop that keeps the
cell going and records it. The work a dead worker held comes back through lease
expiry and recovery. Before the fleet is stopped, every running worker,
replacements included, is waited for until it has logged ``worker_started``.

**Checkpoints.** The harness reads the server's checkpoint counters while it waits
(``CheckpointWatch``) and records each checkpoint that ended during the cell in
``database_stats.checkpoints``, so a slowdown can be set beside them.

**The correctness gate** decides whether the cell counts. A cell
that fails any check is ``failed_correctness`` and reports no throughput:

1. ``terminal``: every task is terminal and the job has the expected status;
2. ``one_succeeded_attempt``, ``no_double_running``, ``nothing_running`` and
   ``failed_tasks``: the SQL invariants of the attempt history;
3. ``worker_exits``: every worker stopped at the end exits 0 after SIGTERM, and
   every worker that exited mid-cell exited 4 (``STALLED``: the watchdog's
   designed fail-fast for a database call past its bound, DEC-045); any other
   mid-cell exit fails the check, although the worker was replaced;
4. ``results_exact`` (``echo``, ``wait``): every stored result is the handler's
   exact answer, checked in SQL;
5. ``summary`` (``invoice``): ``summarize_invoice_job`` against the oracle;
6. ``usage`` (``invoice``): ``report_job_usage`` and the call budget check
   against the oracle.

The summary and usage reads raise ``WrongJobKindError`` for any other kind of
job, so their checks refuse a non-invoice profile before reading anything.

**The provider** (DEC-071) is the offline double unless ``--provider openrouter``
is given, which only this command and the crash drill ``benchmarks.drills d1``
accept (the other drills refuse it; ``benchmarks.ladder`` has no provider flag). It
needs ``--model``, ``--max-provider-calls`` and either ``--dry-run`` (canned
responses, no network, no cost) or ``--allow-live-calls`` (real, billable calls: they
need an explicit opt-in and a key with a dollar limit set on it). The cell's call
maximum is a counter file in the cell's raw directory, created before any worker
starts; ``ORQESTRA_OPENROUTER_API_KEY`` is passed to the workers only for a live
run. With OpenRouter the usage check compares the calls with the oracle, and the
credits only for a dry run, whose canned usage is known.

**OpenRouter cells** (live and dry run alike, so a dry run rehearses a live one)
run with ``LIVE_WORKER_SETTINGS``: database bounds with room for a hiccup of a few
seconds and a retry budget that outlasts a provider's throttling, with
``max_attempts`` ``LIVE_MAX_ATTEMPTS`` in the task file. An extract cell's
per-attempt call cap is ``extract_cap(batch)``, a little above the batch, so a
throttled document can be retried inside its attempt. ``--rate-limit-per-s``
(extract only) paces the cell's calls across its workers through one limiter file
in the cell's raw directory, which the workers create. The double keeps
``BENCH_WORKER_SETTINGS`` and ``max_attempts`` 3.
"""

import argparse
import itertools
import json
import math
import os
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import timedelta
from decimal import Decimal
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import IO, Any, cast

import psycopg

from benchmarks import extract, metrics, ratelimit
from benchmarks.database import (
    UnsafeBenchDatabaseError,
    connect_verified,
    create_run_schema,
    drop_run_schema,
    require_bench_database_url,
    run_schema_name,
    schema_url,
    unreachable_message,
)
from benchmarks.documents import Document, document_texts, generate_documents
from benchmarks.generate import (
    DEFAULT_SEED,
    Expected,
    build_tasks,
    encode_tasks,
    expected_outcome,
    generate_invoices,
)
from benchmarks.live import (
    API_KEY_ENV,
    BUDGET_FILE_NAME,
    DOUBLE,
    DRY_RUN_LABEL,
    ProviderCallBudgetFileInvalid,
    ProviderChoice,
    ProviderName,
    canned_requests,
    create_budget_file,
    credential_from,
    expected_usage,
    provider_block,
    read_budget_file,
)
from benchmarks.result import (
    RAW_DIR,
    RESULTS_DIR,
    ROOT,
    DirtyTreeError,
    Status,
    WaitEnded,
    code_state,
    environment,
    now,
    validate_result,
    write_result,
)
from benchmarks.sysload import SysloadSampler
from benchmarks.worker import DEFAULT_CALL_TIMEOUT, DEFAULT_CAP, parse_duration
from orqestra.aggregation.budget import BudgetVerdict, read_job_call_budget
from orqestra.aggregation.invoice import summarize_invoice_job
from orqestra.aggregation.usage import UsageFinality
from orqestra.domain.jobs import (
    AttemptFailed,
    AttemptOutcome,
    AttemptSucceeded,
    JobStatus,
    JobSubmission,
    JsonValue,
    TaskSpec,
)
from orqestra.domain.leases import LeasePolicy
from orqestra.domain.policy import FailureKind
from orqestra.domain.retry import RetryPolicy
from orqestra.domain.stages import plan_staged_job
from orqestra.domain.states import TERMINAL_TASK_STATES, AttemptState, TaskState
from orqestra.persistence.jobs import get_job_progress, submit_job
from orqestra.persistence.lifecycle import complete_attempt, start_attempt
from orqestra.persistence.migrate import migrate
from orqestra.persistence.stages import (
    _LOCK_BLOCKED,  # private on purpose: timing the release's own statement, it cannot drift
    read_combine_inputs,
)
from orqestra.worker.builtin import ECHO, WAIT
from orqestra.worker.fence import ExitCode
from orqestra.worker.settings import WorkerSettings
from orqestra.worker.usage import check_provider_call_budget, usage_handoff_bound
from orqestra.workloads.invoice.handler import JOB_KIND
from orqestra.workloads.supplier_totals.totals import JOB_KIND as SUPPLIER_TOTALS_KIND

# Queued, blocked or running: a job is finished when none of its tasks is (DEC-078).
UNFINISHED = tuple(state for state in TaskState if state not in TERMINAL_TASK_STATES)

MAX_ATTEMPTS = 3
WAIT_SECONDS = 0.05
ORQESTRA = Path(sys.executable).with_name("orqestra")  # the installed console script
STARTUP_TIMEOUT = 60.0
POLL = 0.2
# A backend publishes its statistics at most once a second, so the counters are read this
# long after the job ended (metrics module docstring).
STATS_SETTLE = 2.0
TOKENS = "tokens"

# The measurement timing: test values recorded in every result, not
# recommendations (DEC-034). They pass WorkerSettings' relationships: 1 s < 2 s;
# 2 + 1 + 2 = 5 s < 10 s; 500 ms < 1,000 ms.
BENCH_WORKER_SETTINGS: Mapping[str, str] = {
    "ORQESTRA_WORKER_LEASE": "PT10S",
    "ORQESTRA_WORKER_EXECUTION_TIMEOUT": "PT2M",
    "ORQESTRA_WORKER_HEARTBEAT_INTERVAL": "PT2S",
    "ORQESTRA_WORKER_DB_OPERATION_TIMEOUT": "PT1S",
    "ORQESTRA_WORKER_LOCK_TIMEOUT": "PT0.5S",
    "ORQESTRA_WORKER_FENCE_MARGIN": "PT2S",
    "ORQESTRA_WORKER_POLL_INTERVAL": "PT0.05S",
    "ORQESTRA_WORKER_RECOVERY_INTERVAL": "PT2S",
    "ORQESTRA_WORKER_RECOVERY_BATCH_LIMIT": "10",
    "ORQESTRA_WORKER_SHUTDOWN_TIMEOUT": "PT5S",
    "ORQESTRA_WORKER_RETRY_BASE_DELAY": "PT0.5S",
    "ORQESTRA_WORKER_RETRY_MAX_DELAY": "PT5S",
}


# OpenRouter cells: roomier database bounds and a longer retry budget, so a database
# call of a few seconds no longer stops a worker and a throttling episode of tens of
# seconds no longer exhausts a task. They pass WorkerSettings' relationships and
# DEC-070's: 6 s >= 2 x 3 s (and 20 s >= 3 x 3 s + 2 s); 6 + 3 + 2 = 11 s < 20 s;
# 1.5 s < 3 s. With 8 attempts the backoff after attempts 1 to 7 totals 91 to 182 s.
LIVE_WORKER_SETTINGS: Mapping[str, str] = {
    **BENCH_WORKER_SETTINGS,
    "ORQESTRA_WORKER_LEASE": "PT20S",
    "ORQESTRA_WORKER_HEARTBEAT_INTERVAL": "PT6S",
    "ORQESTRA_WORKER_DB_OPERATION_TIMEOUT": "PT3S",
    "ORQESTRA_WORKER_LOCK_TIMEOUT": "PT1.5S",
    "ORQESTRA_WORKER_RETRY_BASE_DELAY": "PT2S",
    "ORQESTRA_WORKER_RETRY_MAX_DELAY": "PT60S",
}
LIVE_MAX_ATTEMPTS = 8
RATE_LIMIT_FILE_NAME = "provider-rate-limit"


def extract_cap(batch: int) -> int:
    """An extract attempt's call cap: its batch plus room to retry throttled documents."""
    return batch + max(5, batch // 5)


def max_attempts_for(provider: ProviderChoice) -> int:
    return LIVE_MAX_ATTEMPTS if provider.openrouter else MAX_ATTEMPTS


def replacement_limit(workers: int) -> int:
    """How many dead workers a cell replaces before it lets its fleet run down."""
    return 4 * workers


# How long after a stalled worker's exit its replacement starts.
STALL_REPLACEMENT_DELAY = 1.0


class Profile(StrEnum):
    ECHO = "echo"
    WAIT = "wait"
    INVOICE = "invoice"
    EXTRACT = "extract"
    # A staged supplier_totals job: only drill d5 and ``staged-figures`` run it, never a cell.
    STAGED = "supplier_totals"


KIND_OF = {
    Profile.ECHO: ECHO,
    Profile.WAIT: WAIT,
    Profile.INVOICE: JOB_KIND,
    Profile.EXTRACT: extract.JOB_KIND,
    Profile.STAGED: SUPPLIER_TOTALS_KIND,
}
BATCHED = frozenset({Profile.INVOICE, Profile.EXTRACT})
# The profiles whose Cell has a batch size: STAGED's is the stages form's batch_size. It
# is not in BATCHED, so the OpenRouter gates, which accept only BATCHED, refuse it.
WITH_BATCH = BATCHED | {Profile.STAGED}
CELL_PROFILES = [profile for profile in Profile if profile is not Profile.STAGED]
STAGED_REFUSAL = "the supplier_totals profile runs only through drill d5 and staged-figures"


def refuse_staged(profile: Profile) -> None:
    """Raise ``ValueError`` for STAGED: the generic cell path submits plain tasks."""
    if profile is Profile.STAGED:
        raise ValueError(STAGED_REFUSAL)


# Each extraction call's timeout unless --call-timeout says otherwise.
DEFAULT_EXTRACT_CALL_TIMEOUT = "PT30S"


@dataclass(frozen=True, slots=True)
class Cell:
    """One point of a ladder. ``batch`` is ``None`` for the profiles that do not batch."""

    profile: Profile
    size: int
    batch: int | None
    workers: int
    repetition: int = 1
    seed: int = DEFAULT_SEED

    def __post_init__(self) -> None:
        for name in ("size", "workers", "repetition"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                msg = f"{name} must be a positive integer"
                raise ValueError(msg)
        if (self.profile in WITH_BATCH) != (self.batch is not None):
            msg = (
                "only the invoice, extract and supplier_totals profiles have a batch size, "
                "and they need one"
            )
            raise ValueError(msg)

    @property
    def name(self) -> str:
        """A short identifier, usable in a schema name: ``inv1000b100w4r1``."""
        return (
            f"{self.profile.value[:3]}{self.size}b{self.batch or 0}"
            f"w{self.workers}r{self.repetition}"
        )


@dataclass(frozen=True, slots=True)
class Workload:
    """What a cell submits, and what a correct run must report about it."""

    tasks: list[dict[str, JsonValue]]
    items: int
    expected: Expected | None
    documents: list[Document] | None = None


def build_workload(cell: Cell, max_attempts: int = MAX_ATTEMPTS) -> Workload:
    refuse_staged(cell.profile)
    if cell.profile is Profile.EXTRACT:
        assert cell.batch is not None
        documents = generate_documents(cell.size, cell.seed)
        tasks = build_tasks(document_texts(documents), cell.batch, max_attempts)
        return Workload(tasks, cell.size, None, documents)
    if cell.profile is Profile.INVOICE:
        assert cell.batch is not None
        invoices = generate_invoices(cell.size, cell.seed)
        tasks = build_tasks(invoices, cell.batch, max_attempts)
        expected = expected_outcome(invoices, cell.batch, DEFAULT_CAP)
        return Workload(tasks, cell.size, expected)
    payload: Callable[[int], JsonValue] = (
        (lambda index: {"n": index})
        if cell.profile is Profile.ECHO
        else (lambda _: {"seconds": WAIT_SECONDS})
    )
    tasks = [
        {"task_key": f"task-{index:07d}", "payload": payload(index), "max_attempts": max_attempts}
        for index in range(cell.size)
    ]
    return Workload(tasks, cell.size, None)


# --- worker processes --------------------------------------------------------------------


def worker_command(
    profile: Profile,
    provider: ProviderChoice = DOUBLE,
    budget_file: Path | None = None,
    call_timeout: str = DEFAULT_CALL_TIMEOUT,
    *,
    cap: int = DEFAULT_CAP,
    extra: Sequence[str] = (),
) -> list[str]:
    """A worker's argv. It never holds a credential: the key travels only in the environment.

    For ``extract``, ``cap`` is the batch size and ``extra`` the dry run's document flags.
    """
    if profile is Profile.EXTRACT:
        if not provider.openrouter:
            msg = "the extract profile needs --provider openrouter"
            raise ValueError(msg)
        return [
            sys.executable,
            "-m",
            "benchmarks.worker",
            "--workload",
            "extract",
            "--cap",
            str(cap),
            "--call-timeout",
            call_timeout,
            *provider.worker_arguments(budget_file),
            *extra,
        ]
    if profile is Profile.INVOICE:
        return [
            sys.executable,
            "-m",
            "benchmarks.worker",
            "--cap",
            str(DEFAULT_CAP),
            "--call-timeout",
            call_timeout,
            *provider.worker_arguments(budget_file),
        ]
    if provider.openrouter:
        msg = "--provider openrouter runs only the invoice profile"
        raise ValueError(msg)
    return [str(ORQESTRA), "worker", "run", "--kind", KIND_OF[profile]]


def process_environment(
    url: str, worker_settings: Mapping[str, str], provider: ProviderChoice = DOUBLE
) -> dict[str, str]:
    """This process's environment without any ``ORQESTRA_*`` value, plus the cell's own.

    For a live OpenRouter run only, the key is passed on from this process's
    environment (never from ``.env``); a dry run and the double never get it.
    """
    env = {key: value for key, value in os.environ.items() if not key.startswith("ORQESTRA_")}
    env = env | dict(worker_settings) | {"ORQESTRA_DATABASE_URL": url}
    if provider.live:
        credential = credential_from(os.environ)
        if credential is None:
            msg = f"{API_KEY_ENV} is not set"
            raise ValueError(msg)
        env[API_KEY_ENV] = credential.get_secret_value()
    return env


@dataclass(slots=True)
class WorkerHandle:
    process: subprocess.Popen[bytes]
    log_path: Path
    log: IO[bytes]
    number: int = 0  # 1-based, in start order: its log is worker-<number>.log
    exited: dict[str, Any] | None = None  # its accounting, once it has been reaped
    died: bool = False  # it exited while the cell's job still had work

    def running(self) -> bool:
        """Whether the worker still runs; reaps it, keeping its accounting, once it has exited."""
        if self.exited is None:
            self.exited = metrics.poll_exit(self.process)
        return self.exited is None


@dataclass(slots=True)
class Fleet:
    """The cell's worker processes. Each logs to its own file, so no pipe can fill."""

    profile: Profile
    env: dict[str, str]
    log_dir: Path
    workers: list[WorkerHandle] = field(default_factory=list)
    started: int = 0
    provider: ProviderChoice = DOUBLE
    budget_file: Path | None = None
    call_timeout: str = DEFAULT_CALL_TIMEOUT
    cap: int = DEFAULT_CAP
    extra: tuple[str, ...] = ()
    replaced: int = 0  # workers started in place of one that died
    scheduled: int = 0  # replacements granted, started or still due
    # Replacements not started yet: (due, in seconds of the wait, the dead worker's record).
    pending: list[tuple[float, dict[str, Any]]] = field(default_factory=list)

    def start(self) -> WorkerHandle:
        """Start one more worker. Every worker runs from ``ROOT``, where the harness lives."""
        self.started += 1
        path = self.log_dir / f"worker-{self.started}.log"
        log = path.open("wb")
        process = subprocess.Popen(  # a fixed command
            worker_command(
                self.profile,
                self.provider,
                self.budget_file,
                self.call_timeout,
                cap=self.cap,
                extra=self.extra,
            ),
            cwd=ROOT,
            env=self.env,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
        )
        handle = WorkerHandle(process, path, log, self.started)
        self.workers.append(handle)
        return handle

    def supervise(
        self, elapsed: float, limit: int, delay: float = STALL_REPLACEMENT_DELAY
    ) -> list[dict[str, Any]]:
        """Record every worker that has exited since the last call, grant it a replacement
        while fewer than ``limit`` have been granted, and start every replacement that is
        due: ``delay`` after a ``STALLED`` exit, at once after any other. ``elapsed`` is the
        time into the wait; the new records, in start order."""
        found = []
        for handle in list(self.workers):
            if handle.died or handle.running():
                continue
            assert handle.exited is not None
            handle.died = True
            code = handle.exited["exit_code"]
            record: dict[str, Any] = {
                "worker": handle.number,
                "pid": handle.process.pid,
                "exit_code": code,
                "at_s": round(elapsed, 3),
                "replaced": False,
                "replacement_at_s": None,
            }
            if self.scheduled < limit:
                self.scheduled += 1
                wait = delay if code == ExitCode.STALLED else 0.0
                self.pending.append((elapsed + wait, record))
            found.append(record)
        self._start_due(elapsed)
        return found

    def _start_due(self, elapsed: float) -> None:
        still = []
        for due, record in self.pending:
            if due > elapsed:
                still.append((due, record))
                continue
            self.start()
            self.replaced += 1
            record["replaced"] = True
            record["replacement_at_s"] = round(elapsed, 3)
        self.pending = still

    def settle(self, timeout: float = STARTUP_TIMEOUT) -> None:
        """Wait, at most ``timeout``, until every worker still running has logged
        ``worker_started``, so a SIGTERM finds its handlers installed. Never raises."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            pending = [
                handle
                for handle in self.workers
                if handle.running() and not _logged(handle.log_path, "worker_started")
            ]
            if not pending:
                return
            time.sleep(0.05)

    def wait_started(self, timeout: float = STARTUP_TIMEOUT) -> None:
        """Wait until every running worker has logged ``worker_started``; raise otherwise."""
        deadline = time.monotonic() + timeout
        pending = list(self.workers)
        while pending:
            for handle in list(pending):
                if _logged(handle.log_path, "worker_started"):
                    pending.remove(handle)
                elif not handle.running():
                    msg = f"a worker exited before it started; see {handle.log_path}"
                    raise RuntimeError(msg)
            if pending and time.monotonic() >= deadline:
                msg = "a worker did not start in time"
                raise RuntimeError(msg)
            time.sleep(0.05)

    def alive(self) -> int:
        return sum(1 for handle in self.workers if handle.running())

    def stop(self, timeout: float) -> list[dict[str, Any]]:
        """SIGTERM every worker still running, then reap each one; their accounting, in order."""
        for handle in self.workers:
            if handle.running():
                # never Popen.send_signal: it polls first (see metrics.poll_exit)
                os.kill(handle.process.pid, signal.SIGTERM)
        for handle in self.workers:
            if handle.exited is None:
                handle.exited = metrics.reap(handle.process, timeout)
            handle.log.close()
        return [handle.exited for handle in self.workers if handle.exited is not None]


def _logged(path: Path, event: str) -> bool:
    for line in path.read_bytes().splitlines():
        if line.startswith(b"{"):
            try:
                if json.loads(line).get("event") == event:
                    return True
            except ValueError:
                continue
    return False


def submit(
    url: str, kind: str, tasks: Sequence[JsonValue], directory: Path
) -> tuple[uuid.UUID, dict[str, Any]]:
    """Submit ``tasks`` through ``orqestra job submit``; the job id and the submission figures."""
    data = encode_tasks(tasks)
    path = directory / "tasks.json"
    path.write_bytes(data)
    began = time.monotonic()
    completed = subprocess.run(  # a fixed command
        [str(ORQESTRA), "job", "submit", "--kind", kind, str(path)],
        cwd=directory,
        env=process_environment(url, {}),
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    seconds = time.monotonic() - began
    (directory / "submit.log").write_text(completed.stderr)
    output = json.loads(completed.stdout) if completed.stdout.strip() else {}
    if completed.returncode != 0 or output.get("status") != "ok":
        msg = f"orqestra job submit failed with exit {completed.returncode}: {output}"
        raise RuntimeError(msg)
    figures = {"seconds": seconds, "tasks": len(tasks), "file_bytes": len(data)}
    return uuid.UUID(output["job_id"]), figures


@dataclass(frozen=True, slots=True)
class StagedForm:
    """A staged ``supplier_totals`` job as ``orqestra job submit`` takes it (the stages form).

    ``max_combine_input_bytes`` is ``fan_in * max_result_bytes``, the least a submission
    accepts, so a combine task's inputs are bounded only by the result bound.
    """

    items: list[JsonValue]
    batch_size: int
    fan_in: int
    max_result_bytes: int
    max_attempts: int = MAX_ATTEMPTS

    def document(self) -> dict[str, JsonValue]:
        return {
            "items": self.items,
            "batch_size": self.batch_size,
            "fan_in": self.fan_in,
            "params": None,
            "max_result_bytes": self.max_result_bytes,
            "max_combine_input_bytes": self.fan_in * self.max_result_bytes,
        }


def submit_staged(url: str, form: StagedForm, directory: Path) -> tuple[uuid.UUID, dict[str, Any]]:
    """Submit ``form`` through ``orqestra job submit``; the job id and the submission figures."""
    data = json.dumps(form.document(), separators=(",", ":")).encode()
    path = directory / "staged.json"
    path.write_bytes(data)
    began = time.monotonic()
    completed = subprocess.run(  # a fixed command
        [
            str(ORQESTRA),
            "job",
            "submit",
            "--kind",
            KIND_OF[Profile.STAGED],
            "--max-attempts",
            str(form.max_attempts),
            str(path),
        ],
        cwd=directory,
        env=process_environment(url, {}),
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    seconds = time.monotonic() - began
    (directory / "submit.log").write_text(completed.stderr)
    output = json.loads(completed.stdout) if completed.stdout.strip() else {}
    if completed.returncode != 0 or output.get("status") != "ok":
        msg = f"orqestra job submit failed with exit {completed.returncode}: {output}"
        raise RuntimeError(msg)
    figures = {"seconds": seconds, "items": len(form.items), "file_bytes": len(data)}
    return uuid.UUID(output["job_id"]), figures


# --- the correctness gate ----------------------------------------------------------------


def _check(name: str, passed: bool, detail: Any = None) -> dict[str, Any]:
    return {"name": name, "passed": passed, "detail": detail}


_ONE_SUCCEEDED_ATTEMPT = """
SELECT count(*) FROM tasks t WHERE t.job_id = %s AND t.state = 'succeeded' AND (
    (SELECT count(*) FROM attempts a WHERE a.task_id = t.id AND a.state = 'succeeded') <> 1
    OR NOT EXISTS (SELECT FROM attempts a WHERE a.task_id = t.id AND a.state = 'succeeded'
                   AND a.attempt_number = t.attempt_count))
"""
_DOUBLE_RUNNING = """
SELECT count(*) FROM (SELECT a.task_id FROM attempts a JOIN tasks t ON t.id = a.task_id
  WHERE t.job_id = %s AND a.state = 'running' GROUP BY a.task_id HAVING count(*) > 1) s
"""
_RUNNING = """
SELECT (SELECT count(*) FROM tasks WHERE job_id = %s AND state = 'running')
     + (SELECT count(*) FROM attempts a JOIN tasks t ON t.id = a.task_id
          WHERE t.job_id = %s AND a.state = 'running')
"""
_FAILED_KEYS = "SELECT task_key FROM tasks WHERE job_id = %s AND state = 'failed' ORDER BY 1"
_RESULT_MISMATCH = {
    Profile.ECHO: (
        "SELECT count(*) FROM tasks WHERE job_id = %s AND state = 'succeeded' "
        "AND result IS DISTINCT FROM payload"
    ),
    Profile.WAIT: (
        "SELECT count(*) FROM tasks WHERE job_id = %s AND state = 'succeeded' "
        "AND result IS DISTINCT FROM jsonb_build_object('waited_seconds', payload -> 'seconds')"
    ),
}


def _count(conn: metrics.Conn, query: str, *params: object) -> int:
    row = conn.execute(query, params).fetchone()
    return int(row[0]) if row else 0


def _require_invoice(profile: Profile) -> None:
    if profile is not Profile.INVOICE:
        msg = f"summary and usage checks apply only to the invoice profile, not {profile.value}"
        raise ValueError(msg)


def summary_check(
    conn: metrics.Conn, job_id: uuid.UUID, profile: Profile, expected: Expected
) -> dict[str, Any]:
    """Gate item 5: the job's invoice summary against the oracle."""
    _require_invoice(profile)
    summary = summarize_invoice_job(conn, job_id)
    if summary is None:
        return _check("summary", False, "no such job")
    outcome = {
        "verified": summary.verified,
        "rejected": summary.rejected,
        "needs_review": summary.needs_review,
        "malformed": summary.malformed,
        "provider_assisted_items": summary.provider_assisted_items,
    }
    oracle = {
        "verified": expected.verified,
        "rejected": expected.rejected,
        "needs_review": expected.needs_review,
        "malformed": expected.malformed,
        "provider_assisted_items": expected.provider_assisted,
    }
    anomalies = {code.value: count for code, count in summary.anomalies.items() if count}
    detail: dict[str, Any] = {"outcome": outcome, "oracle": oracle, "anomalies": anomalies}
    passed = outcome == oracle
    if expected.invalid_payload_tasks:
        passed = passed and summary.expected_items is None
        passed = passed and anomalies == {"payload_invalid": expected.invalid_payload_tasks}
    elif expected.failed_batch_items:
        unaccounted = summary.unprocessed_items + summary.missing_items + summary.invalid_items
        detail["unaccounted_items"] = unaccounted
        passed = passed and summary.job_status is JobStatus.FAILED and not summary.complete
        passed = passed and summary.integrity_ok and unaccounted == expected.failed_batch_items
    else:
        detail["complete"] = summary.complete
        passed = passed and summary.complete and summary.integrity_ok
    return _check("summary", passed, detail)


def usage_check(
    conn: metrics.Conn,
    job_id: uuid.UUID,
    profile: Profile,
    expected: Expected,
    *,
    clean: bool,
    provider: ProviderChoice = DOUBLE,
) -> dict[str, Any]:
    """Gate item 6: the usage report and call budget against the oracle.

    The succeeded attempts' calls and tokens are exact in every run. ``clean``
    means no task needed a second attempt, so the job totals must equal them
    too, with ``CLOSED`` finality and a ``within`` budget verdict. With
    OpenRouter the amounts are credits, compared only when known (a dry run).
    """
    _require_invoice(profile)
    read = read_job_call_budget(conn, job_id, cap=expected.cap)
    if read is None:
        return _check("usage", False, "no such job")
    report, budget = read
    succeeded = report.by_attempt_state[AttemptState.SUCCEEDED]
    if provider.openrouter:
        credits_passed, credits_detail = _credits_usage(
            report, budget, succeeded, expected, provider, clean
        )
        return _check("usage", credits_passed, credits_detail)
    succeeded_tokens = _tokens(succeeded.reported_totals)
    detail: dict[str, Any] = {
        "succeeded_calls": succeeded.calls,
        "succeeded_tokens": str(succeeded_tokens),
        "oracle_calls": expected.calls,
        "oracle_tokens": expected.tokens,
        "calls": report.calls,
        "tokens": str(_tokens(report.reported_totals)),
        "finality": report.finality.value,
        "budget_verdict": budget.verdict.value,
        "budget_bound": budget.bound,
    }
    passed = succeeded.calls == expected.calls and succeeded_tokens == expected.tokens
    if clean:
        passed = (
            passed
            and report.calls == expected.calls
            and _tokens(report.reported_totals) == expected.tokens
            and report.finality is UsageFinality.CLOSED
            and budget.verdict is BudgetVerdict.WITHIN
        )
    return _check("usage", passed, detail)


def _tokens(totals: Mapping[str, Any]) -> Decimal:
    return _amount(totals, TOKENS)


def _amount(totals: Mapping[str, Any], unit: str) -> Decimal:
    total = totals.get(unit)
    return Decimal(0) if total is None else Decimal(total.amount)


def _credits_usage(
    report: Any,
    budget: Any,
    succeeded: Any,
    expected: Expected,
    provider: ProviderChoice,
    clean: bool,
) -> tuple[bool, dict[str, Any]]:
    """The usage check for OpenRouter: calls against the oracle, credits when known."""
    unit, oracle_amount = expected_usage(provider, expected.calls)
    succeeded_amount = _amount(succeeded.reported_totals, unit)
    amount = _amount(report.reported_totals, unit)
    detail: dict[str, Any] = {
        "unit": unit,
        "succeeded_calls": succeeded.calls,
        "succeeded_amount": str(succeeded_amount),
        "oracle_calls": expected.calls,
        "oracle_amount": None if oracle_amount is None else str(oracle_amount),
        "calls": report.calls,
        "amount": str(amount),
        "finality": report.finality.value,
        "budget_verdict": budget.verdict.value,
        "budget_bound": budget.bound,
    }
    passed = succeeded.calls == expected.calls and (
        oracle_amount is None or succeeded_amount == oracle_amount
    )
    if clean:
        passed = (
            passed
            and report.calls == expected.calls
            and (oracle_amount is None or amount == oracle_amount)
            and report.finality is UsageFinality.CLOSED
            and budget.verdict is BudgetVerdict.WITHIN
        )
    return passed, detail


def run_gate(
    conn: metrics.Conn,
    job_id: uuid.UUID,
    profile: Profile,
    expected: Expected | None,
    exit_codes: Sequence[int],
    *,
    expected_status: JobStatus = JobStatus.SUCCEEDED,
    expected_failed: Sequence[str] = (),
    expected_exit_codes: Sequence[int] | None = None,
    provider: ProviderChoice = DOUBLE,
    documents: int | None = None,
    exits_while_running: Sequence[int] = (),
) -> list[dict[str, Any]]:
    """Every gate check that applies to ``profile``, in order.

    For ``extract``, ``documents`` is the cell's document count. ``exit_codes`` are the
    workers stopped at the end; ``exits_while_running`` the codes of the ones that
    exited mid-cell and were replaced, each of which must be ``STALLED``.
    """
    progress = get_job_progress(conn, job_id)
    checks: list[dict[str, Any]] = []
    if progress is None:
        return [_check("terminal", False, "no such job")]
    unfinished = sum(progress.task_counts[state] for state in UNFINISHED)
    checks.append(
        _check(
            "terminal",
            unfinished == 0 and progress.status is expected_status,
            {"job_status": progress.status.value, "unfinished_tasks": unfinished},
        )
    )
    bad = _count(conn, _ONE_SUCCEEDED_ATTEMPT, job_id)
    checks.append(_check("one_succeeded_attempt", bad == 0, {"violations": bad}))
    double = _count(conn, _DOUBLE_RUNNING, job_id)
    checks.append(_check("no_double_running", double == 0, {"violations": double}))
    running = _count(conn, _RUNNING, job_id, job_id)
    checks.append(_check("nothing_running", running == 0, {"running": running}))
    failed = [str(row[0]) for row in conn.execute(_FAILED_KEYS, (job_id,))]
    checks.append(
        _check("failed_tasks", failed == sorted(expected_failed), {"failed": failed[:20]})
    )
    checks.append(worker_exits_check(exit_codes, expected_exit_codes, exits_while_running))
    if profile is Profile.EXTRACT:
        assert documents is not None
        attempts = _count(
            conn,
            "SELECT count(*) FROM attempts a JOIN tasks t ON t.id = a.task_id WHERE t.job_id = %s",
            job_id,
        )
        clean = attempts == sum(progress.task_counts.values()) and not failed
        checks.extend(extract.extraction_gate(conn, job_id, documents, clean=clean))
    elif profile is Profile.INVOICE:
        assert expected is not None
        attempts = _count(
            conn,
            "SELECT count(*) FROM attempts a JOIN tasks t ON t.id = a.task_id WHERE t.job_id = %s",
            job_id,
        )
        tasks = sum(progress.task_counts.values())
        clean = attempts == tasks and not failed
        checks.append(summary_check(conn, job_id, profile, expected))
        checks.append(usage_check(conn, job_id, profile, expected, clean=clean, provider=provider))
    elif profile is Profile.STAGED:
        pass  # the answer and the stage counters are drill d5's own checks
    else:
        wrong = _count(conn, _RESULT_MISMATCH[profile], job_id)
        checks.append(_check("results_exact", wrong == 0, {"mismatches": wrong}))
    return checks


def worker_exits_check(
    exit_codes: Sequence[int],
    expected_exit_codes: Sequence[int] | None,
    exits_while_running: Sequence[int],
) -> dict[str, Any]:
    """``worker_exits``: the stopped workers' codes are the expected ones (0 each unless
    given), and every worker that exited mid-cell stopped itself for a stalled database
    call (``STALLED``), the watchdog's designed fail-fast; any other code fails."""
    wanted = [0] * len(exit_codes) if expected_exit_codes is None else list(expected_exit_codes)
    stalled = all(code == ExitCode.STALLED for code in exits_while_running)
    detail: dict[str, Any] = {"exit_codes": list(exit_codes)}
    if exits_while_running:
        detail["exits_while_running"] = list(exits_while_running)
    return _check("worker_exits", list(exit_codes) == wanted and stalled, detail)


# --- failures and usage figures ----------------------------------------------------------


def failure_figures(
    conn: metrics.Conn, job_id: uuid.UUID, exit_codes: Sequence[int]
) -> dict[str, Any]:
    attempts: dict[str, int] = {}
    for state, reason, count in conn.execute(
        "SELECT a.state, coalesce(a.revoked_reason, ''), count(*) FROM attempts a "
        "JOIN tasks t ON t.id = a.task_id WHERE t.job_id = %s GROUP BY 1, 2",
        (job_id,),
    ):
        attempts[f"{state}/{reason}" if reason else str(state)] = int(count)
    tasks = _count(conn, "SELECT count(*) FROM tasks WHERE job_id = %s", job_id)
    failed = _count(
        conn, "SELECT count(*) FROM tasks WHERE job_id = %s AND state = 'failed'", job_id
    )
    total = sum(attempts.values())
    return {
        "attempts_by_state": attempts,
        "extra_attempts_per_task": metrics.rate(total - tasks, tasks),
        "failed_tasks": failed,
        "worker_exit_codes": list(exit_codes),
    }


def usage_figures(conn: metrics.Conn, job_id: uuid.UUID, cap: int) -> dict[str, Any] | None:
    read = read_job_call_budget(conn, job_id, cap=cap)
    if read is None:
        return None
    report, budget = read
    return {
        "finality": report.finality.value,
        "calls": report.calls,
        "reported_totals": {
            unit: {"amount": str(total.amount), "calls": total.calls}
            for unit, total in report.reported_totals.items()
        },
        "by_attempt_state": {
            state.value: {
                "attempts": usage.attempts,
                "calls": usage.calls,
                "answered": usage.answered,
                "failed": usage.failed,
                "unresolved": usage.unresolved,
            }
            for state, usage in report.by_attempt_state.items()
        },
        "call_budget": {
            "cap": budget.cap,
            "cap_source": budget.cap_source,
            "bound": budget.bound,
            "verdict": budget.verdict.value,
        },
    }


# --- one cell ----------------------------------------------------------------------------


# --- checkpoints during a cell ------------------------------------------------------------

# The server's cumulative checkpoint counters: (view, timed, requested, write ms, sync ms).
# PostgreSQL 17 moved them from pg_stat_bgwriter to pg_stat_checkpointer.
_CHECKPOINT_SOURCES = (
    ("pg_stat_checkpointer", "num_timed", "num_requested", "write_time", "sync_time"),
    (
        "pg_stat_bgwriter",
        "checkpoints_timed",
        "checkpoints_req",
        "checkpoint_write_time",
        "checkpoint_sync_time",
    ),
)
CHECKPOINT_SAMPLE_INTERVAL = 1.0

# One reading: (seconds into the wait, timed, requested, write ms, sync ms).
CheckpointSample = tuple[float, float, float, float, float]


def checkpoint_source(conn: metrics.Conn) -> tuple[str, ...] | None:
    """The view this server keeps its checkpoint counters in, or ``None``. Asked with
    ``to_regclass``, so no query on a missing view is ever sent."""
    for source in _CHECKPOINT_SOURCES:
        row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (f"pg_catalog.{source[0]}",))
        found = row.fetchone()
        if found is not None and found[0]:
            return source
    return None


class CheckpointWatch:
    """Reads the server's checkpoint counters while a cell waits, each reading in its own
    read-only transaction (so a fresh statistics snapshot, and never the job-progress
    read's). A reading that fails is counted and skipped: it never ends a cell."""

    def __init__(self, conn: metrics.Conn) -> None:
        self._conn = conn
        self.samples: list[CheckpointSample] = []
        self.lost = 0
        self.last: float | None = None
        try:
            self.source = metrics.read_only(conn, checkpoint_source)
        except Exception:  # an unreadable catalog: not measured, never a failed cell
            self.source = None

    def sample(self, at: float) -> None:
        self.last = at
        if self.source is None:
            return
        view, *columns = self.source
        query = f"SELECT {', '.join(f'{c}::float8' for c in columns)} FROM pg_catalog.{view}"
        try:
            row = metrics.read_only(self._conn, lambda conn: conn.execute(query).fetchone())
        except Exception:  # a lost reading, never a failed cell
            self.lost += 1
            return
        if row is not None:
            timed, requested, write, sync = (float(value) for value in row)
            self.samples.append((at, timed, requested, write, sync))

    def due(self, at: float) -> bool:
        return self.last is None or at - self.last >= CHECKPOINT_SAMPLE_INTERVAL

    def summary(self) -> dict[str, Any] | str:
        source = None if self.source is None else self.source[0]
        return summarize_checkpoints(source, self.samples, self.lost)


def summarize_checkpoints(
    source: str | None, samples: Sequence[CheckpointSample], lost: int = 0
) -> dict[str, Any] | str:
    """The checkpoints that ended between the first and the last reading.

    PostgreSQL publishes a checkpoint's counts and times when it ends, so a reading whose
    count rose marks the checkpoints that ended since the one before: an event, with the
    seconds into the wait at which it was first seen (``ended_by_s``) and their write and
    sync time. ``longest_ms`` is the largest write + sync of an event of exactly one
    checkpoint (two ending within one interval are counted together). A checkpoint still
    running at the last reading is not seen. A counter that falls (a statistics reset)
    starts a new baseline. ``not_measured`` without a view or two readings.
    """
    if source is None or len(samples) < 2:
        return metrics.NOT_MEASURED
    events: list[dict[str, Any]] = []
    timed = requested = 0
    write = sync = 0.0
    for previous, current in itertools.pairwise(samples):
        deltas = [now - before for now, before in zip(current[1:], previous[1:], strict=True)]
        if any(delta < 0 for delta in deltas):
            continue  # reset: this reading is the new baseline
        more_timed, more_requested, more_write, more_sync = deltas
        ended = int(more_timed + more_requested)
        if not ended:
            continue
        timed += int(more_timed)
        requested += int(more_requested)
        write += more_write
        sync += more_sync
        events.append(
            {
                "ended_by_s": round(current[0], 3),
                "checkpoints": ended,
                "write_ms": round(more_write, 3),
                "sync_ms": round(more_sync, 3),
            }
        )
    single = [event["write_ms"] + event["sync_ms"] for event in events if event["checkpoints"] == 1]
    return {
        "source": source,
        "count": timed + requested,
        "timed": timed,
        "requested": requested,
        "write_ms": round(write, 3),
        "sync_ms": round(sync, 3),
        "longest_ms": round(max(single), 3) if single else None,
        "events": events,
        "samples": len(samples),
        "lost_samples": lost,
    }


@dataclass(slots=True)
class Running:
    """What a hook sees while the cell waits for its job: called every poll."""

    conn: metrics.Conn
    job_id: uuid.UUID
    fleet: Fleet
    elapsed: float
    task_counts: Mapping[TaskState, int]


def cell_status(wait_ended: WaitEnded, gate: Sequence[Mapping[str, Any]]) -> Status:
    """A cell's status from how its wait ended and its gate.

    Only the time limit makes a cell ``incomplete``. A fleet that exited before
    its job ended leaves the job unfinished, so the gate's ``terminal`` check
    fails and the cell is ``failed_correctness``, not a timeout.
    """
    if wait_ended is WaitEnded.STOP_AFTER:
        return Status.INCOMPLETE
    passed = all(check["passed"] for check in gate)
    return Status.COMPLETE if passed else Status.FAILED_CORRECTNESS


def run_cell(
    url: str,
    cell: Cell,
    *,
    worker_settings: Mapping[str, str] = BENCH_WORKER_SETTINGS,
    raw_dir: Path,
    stop_after: float,
    run_id: str | None = None,
    ladder: str = "single",
    idle_window: float = 2.0,
    container: str | None = None,
    note: str = "",
    hook: Callable[[Running], None] | None = None,
    provider: ProviderChoice = DOUBLE,
    call_timeout: str = DEFAULT_CALL_TIMEOUT,
    prices: extract.Prices | None = None,
    rate_limit_per_s: Decimal | None = None,
) -> dict[str, Any]:
    """Run ``cell`` against the migrated schema ``url`` and return its result record.

    ``stop_after`` bounds the wait for the job in seconds; a job not finished by
    then makes the cell ``incomplete``. The wait also ends once every worker has
    exited; ``timing`` records which ended it and how long it lasted
    (``cell_status``). Raw files go to ``raw_dir``. ``hook``, if given, is called
    on every poll while the job runs (drills use it). ``provider`` is the double
    unless ``benchmarks.run`` was given ``--provider openrouter`` (DEC-071); then
    the cell's call counter is created in ``raw_dir`` before any worker starts. An
    ``extract`` cell needs OpenRouter and ``prices`` (``CANNED_PRICES`` for a dry run);
    its per-attempt cap is ``extract_cap(batch)``. Its tasks get ``max_attempts_for``
    the provider. ``rate_limit_per_s`` (extract only) is passed to every worker with
    the cell's limiter file. A worker that exits mid-cell is replaced (module docstring).
    """
    refuse_staged(cell.profile)
    run = _CellRun(
        url=url,
        cell=cell,
        worker_settings=worker_settings,
        raw_dir=raw_dir,
        stop_after=stop_after,
        run_id=run_id or uuid.uuid4().hex[:12],
        ladder=ladder,
        idle_window=idle_window,
        container=container,
        hook=hook,
        provider=provider,
        call_timeout=call_timeout,
        prices=prices,
        rate_limit_per_s=rate_limit_per_s,
    )
    # Validated once, before any worker starts: every value read below comes from here.
    validated = bench_settings(worker_settings)
    _refuse_cell(run)
    raw_dir.mkdir(parents=True, exist_ok=True)
    setup = _cell_setup(run)
    with (
        psycopg.connect(url, autocommit=True) as conn,
        psycopg.connect(url, autocommit=True) as sampling,
    ):
        record_environment = environment(conn, container=container, note=note)
        harness_start = metrics.harness_usage()
        own = [conn.info.backend_pid]  # the harness's polling backend, left out of contention
        samplers = _cell_samplers(url, setup.fleet)
        try:
            wait = _measure_job(run, conn, sampling, setup, samplers, own)
        finally:
            reaped = _stop_cell(samplers, setup.fleet, validated)
        outcome = _cell_outcome(run, conn, setup, wait, reaped, harness_start, samplers)
    record = _cell_record(run, setup, wait, outcome, validated, record_environment, samplers.load)
    # Whether a dirty tree's record may be written is the writer's decision; its shape is
    # checked here either way.
    validate_result({**record, "environment": {**record_environment, "dirty_allowed": True}})
    return record


@dataclass(frozen=True, slots=True)
class _CellRun:
    """``run_cell``'s arguments, as its helpers read them."""

    url: str
    cell: Cell
    worker_settings: Mapping[str, str]
    raw_dir: Path
    stop_after: float
    run_id: str
    ladder: str
    idle_window: float
    container: str | None
    hook: Callable[[Running], None] | None
    provider: ProviderChoice
    call_timeout: str
    prices: extract.Prices | None
    rate_limit_per_s: Decimal | None


def _refuse_cell(run: _CellRun) -> None:
    """Raise ``ValueError`` if ``run_cell`` cannot run its cell as given."""
    cell, provider, prices, rate_limit_per_s = (
        run.cell,
        run.provider,
        run.prices,
        run.rate_limit_per_s,
    )
    refusal = provider.refusal(os.environ)
    if refusal is not None:
        raise ValueError(refusal)
    if provider.openrouter and cell.profile not in BATCHED:
        msg = "--provider openrouter runs only the invoice profile or the extract profile"
        raise ValueError(msg)
    extracting = cell.profile is Profile.EXTRACT
    if extracting and (not provider.openrouter or prices is None):
        msg = "the extract profile needs --provider openrouter and the model's prices"
        raise ValueError(msg)
    if rate_limit_per_s is not None and not extracting:
        msg = "--rate-limit-per-s applies only to the extract profile"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class _CellSetup:
    """What ``run_cell`` builds before any worker starts."""

    max_attempts: int
    workload: Workload
    cap: int
    fleet: Fleet


def _cell_setup(run: _CellRun) -> _CellSetup:
    """The workload, the call counter (OpenRouter only), the cap and the fleet."""
    cell, provider, raw_dir = run.cell, run.provider, run.raw_dir
    max_attempts = max_attempts_for(provider)
    workload = build_workload(cell, max_attempts)
    env = process_environment(run.url, run.worker_settings, provider)
    budget_file = create_budget_file(raw_dir / BUDGET_FILE_NAME) if provider.openrouter else None
    cap = cell_cap(cell)
    extra = extract_worker_extra(cell, provider, raw_dir, run.rate_limit_per_s)
    fleet = Fleet(
        cell.profile,
        env,
        raw_dir,
        provider=provider,
        budget_file=budget_file,
        call_timeout=run.call_timeout,
        cap=cap,
        extra=extra,
    )
    return _CellSetup(max_attempts, workload, cap, fleet)


@dataclass(slots=True)
class _CellSamplers:
    """The cell's samplers, so that ``_stop_cell`` stops whichever of them started."""

    sysload: SysloadSampler
    sysload_backends: list[int]
    contention: metrics.Sampler | None = None
    docker: metrics.Sampler | None = None
    load: dict[str, Any] | None = None


def _cell_samplers(url: str, fleet: Fleet) -> _CellSamplers:
    """The machine-load sampler, not started; the job's samplers start with the job."""
    # Machine load from the submission to the end of the wait, on its own connection,
    # whose backend is left out of contention like the harness's own (``own``).
    sysload_backends: list[int] = []

    def sysload_connect() -> metrics.Conn:
        connection = psycopg.connect(url, autocommit=True)
        sysload_backends.append(connection.info.backend_pid)
        return connection

    sysload = SysloadSampler(
        lambda: [h.process.pid for h in fleet.workers if h.exited is None], sysload_connect
    )
    return _CellSamplers(sysload, sysload_backends)


@dataclass(frozen=True, slots=True)
class _CellWait:
    """What the measured wait for the job produced."""

    job_id: uuid.UUID
    submission: dict[str, Any]
    wait_ended: WaitEnded
    waited: float
    exits_while_running: list[dict[str, Any]]
    before: dict[str, Any]
    after: dict[str, Any]
    before_job: float
    after_job: float
    checkpoints: CheckpointWatch
    contention_samples: list[Any]
    contention_window: float
    docker_samples: list[Any] | None
    docker_window: float
    idle_rate: dict[str, Any] | None


def _measure_job(
    run: _CellRun,
    conn: psycopg.Connection[Any],
    sampling: psycopg.Connection[Any],
    setup: _CellSetup,
    samplers: _CellSamplers,
    own: list[int],
) -> _CellWait:
    """Start the workers, submit the job and wait for it, sampling from the submission on."""
    cell, fleet, container = run.cell, setup.fleet, run.container
    for _ in range(cell.workers):
        fleet.start()
    fleet.wait_started()
    before = metrics.read_only(conn, metrics.database_counters)
    checkpoints = CheckpointWatch(conn)
    counted = time.monotonic()
    job_id, submission = submit(run.url, KIND_OF[cell.profile], setup.workload.tasks, run.raw_dir)
    # The samplers cover the job alone: from the submission to the end of the wait.
    contention = metrics.Sampler(
        lambda: metrics.read_only(
            sampling,
            partial(metrics.contention_sample, exclude=[*own, *samplers.sysload_backends]),
        )
    ).start()
    samplers.contention = contention
    docker: metrics.Sampler | None = None
    if container:
        docker = metrics.Sampler(lambda: metrics.docker_stats_sample(container)).start()
        samplers.docker = docker
    samplers.sysload.start()
    began = time.monotonic()
    checkpoints.sample(0.0)
    before_job = began - counted
    wait_ended, exits_while_running = _poll_job(run, conn, job_id, fleet, checkpoints, began)
    ended = time.monotonic()
    waited = ended - began
    samplers.load = samplers.sysload.stop()
    contention_samples = contention.stop()
    contention_window = time.monotonic() - began
    # A docker stats reading takes about a second, so its window is its own.
    docker_samples = docker.stop() if docker else None
    docker_window = time.monotonic() - began
    time.sleep(STATS_SETTLE)
    after = metrics.read_only(conn, metrics.database_counters)
    checkpoints.sample(time.monotonic() - began)
    after_job = time.monotonic() - ended
    idle_rate: dict[str, Any] | None = None
    if wait_ended is WaitEnded.FINISHED:  # otherwise work may still be running
        idle_rate = _idle_claim_rate(conn, after, run.idle_window)
    return _CellWait(
        job_id,
        submission,
        wait_ended,
        waited,
        exits_while_running,
        before,
        after,
        before_job,
        after_job,
        checkpoints,
        contention_samples,
        contention_window,
        docker_samples,
        docker_window,
        idle_rate,
    )


def _poll_job(
    run: _CellRun,
    conn: psycopg.Connection[Any],
    job_id: uuid.UUID,
    fleet: Fleet,
    checkpoints: CheckpointWatch,
    began: float,
) -> tuple[WaitEnded, list[dict[str, Any]]]:
    """Poll until the job is finished, no worker is left or ``stop_after`` has passed."""
    cell, stop_after, hook = run.cell, run.stop_after, run.hook
    exits_while_running: list[dict[str, Any]] = []
    wait_ended = WaitEnded.STOP_AFTER
    while time.monotonic() - began < stop_after:
        if checkpoints.due(time.monotonic() - began):
            checkpoints.sample(time.monotonic() - began)
        progress = metrics.read_only(conn, partial(get_job_progress, job_id=job_id))
        assert progress is not None
        counts = progress.task_counts
        if sum(counts[state] for state in UNFINISHED) == 0:
            wait_ended = WaitEnded.FINISHED
            break
        if hook is not None:
            hook(Running(conn, job_id, fleet, time.monotonic() - began, counts))
        exits_while_running += fleet.supervise(
            time.monotonic() - began, replacement_limit(cell.workers)
        )
        if fleet.alive() == 0 and not fleet.pending:
            wait_ended = WaitEnded.NO_WORKERS
            break
        time.sleep(POLL)
    return wait_ended, exits_while_running


def _idle_claim_rate(
    conn: psycopg.Connection[Any], after: Mapping[str, Any], idle_window: float
) -> dict[str, Any]:
    """The commits of an idle window after the finished job (``idle_claim_rate``)."""
    idle_began = time.monotonic()
    time.sleep(idle_window)
    idle_after = metrics.read_only(conn, metrics.database_counters)
    idle_seconds = time.monotonic() - idle_began
    idle_commits = idle_after["database"]["xact_commit"] - after["database"]["xact_commit"]
    return {
        "commits": idle_commits,
        "window_s": idle_seconds,
        "per_s": metrics.rate(idle_commits, idle_seconds),
        "formula": (
            "pg_stat_database xact_commit delta over an idle window after the "
            "finished job; the harness's reads roll back and never commit"
        ),
    }


def _stop_cell(
    samplers: _CellSamplers, fleet: Fleet, validated: WorkerSettings
) -> list[dict[str, Any]]:
    """Stop the samplers and the fleet, whether the wait ended or raised; the reaped workers."""
    if samplers.load is None:
        samplers.load = (
            samplers.sysload.stop()
        )  # idempotent; only an exception reaches here running
    shutdown = validated.shutdown_timeout.total_seconds()
    fleet.settle()  # a replacement still starting would die of the SIGTERM
    reaped = fleet.stop(timeout=shutdown + 10.0)
    for sampler in (samplers.contention, samplers.docker):
        if sampler is not None:
            sampler.stop()  # idempotent; only an exception reaches here running
    return reaped


@dataclass(frozen=True, slots=True)
class _CellOutcome:
    """What the cell's database says once its workers have stopped."""

    harness: dict[str, Any]
    contention_errors: int
    reaped: list[dict[str, Any]]
    figures: dict[str, Any]
    gate: list[dict[str, Any]]
    failures: dict[str, Any]
    usage: dict[str, Any] | None
    extraction: dict[str, Any] | None


def _cell_outcome(
    run: _CellRun,
    conn: psycopg.Connection[Any],
    setup: _CellSetup,
    wait: _CellWait,
    reaped: list[dict[str, Any]],
    harness_start: Mapping[str, Any],
    samplers: _CellSamplers,
) -> _CellOutcome:
    """The harness's own usage, the timing figures, the gate, failures, usage and extraction."""
    cell, provider, prices = run.cell, run.provider, run.prices
    extracting = cell.profile is Profile.EXTRACT
    workload, fleet, job_id = setup.workload, setup.fleet, wait.job_id
    harness = metrics.harness_delta(harness_start, metrics.harness_usage())
    assert samplers.contention is not None  # the wait ran, so its sampler did
    contention_errors = samplers.contention.errors
    exit_codes = [worker["exit_code"] for worker in reaped]
    stopped_codes = [
        handle.exited["exit_code"]
        for handle in fleet.workers
        if not handle.died and handle.exited is not None
    ]
    times = metrics.read_stored_times(conn, job_id)
    figures = metrics.timing_figures(times)
    gate = run_gate(
        conn,
        job_id,
        cell.profile,
        workload.expected,
        stopped_codes,
        provider=provider,
        documents=workload.items if extracting else None,
        exits_while_running=[died["exit_code"] for died in wait.exits_while_running],
    )
    failures = failure_figures(conn, job_id, exit_codes)
    failures["exits_while_running"] = wait.exits_while_running
    failures["replacements"] = fleet.replaced
    usage = usage_figures(conn, job_id, DEFAULT_CAP) if cell.profile is Profile.INVOICE else None
    extraction: dict[str, Any] | None = None
    if extracting:
        assert workload.documents is not None
        assert prices is not None
        extraction = extract.extraction_block(
            conn,
            job_id,
            [document.expected for document in workload.documents],
            [document.expected_status for document in workload.documents],
            prices,
        )
    return _CellOutcome(
        harness, contention_errors, reaped, figures, gate, failures, usage, extraction
    )


def _cell_record(
    run: _CellRun,
    setup: _CellSetup,
    wait: _CellWait,
    outcome: _CellOutcome,
    validated: WorkerSettings,
    record_environment: dict[str, Any],
    load: dict[str, Any] | None,
) -> dict[str, Any]:
    """The cell's format 1 result record."""
    cell = run.cell
    status = cell_status(wait.wait_ended, outcome.gate)
    tasks = len(setup.workload.tasks)
    figures = outcome.figures
    record: dict[str, Any] = {
        "format": 1,
        "run_id": run.run_id,
        "ladder": run.ladder,
        "status": status.value,
        "recorded_at": now(),
        "cell": {**asdict(cell), "profile": cell.profile.value},
        "environment": record_environment,
        "worker_settings": dict(run.worker_settings),
        "provider": _cell_provider(run, setup, outcome),
        "timing": {
            **figures["timing"],
            "submission": wait.submission,
            "tasks": tasks,
            "items": setup.workload.items,
            "stop_after_s": run.stop_after,
            "wait_ended": wait.wait_ended.value,
            "waited_s": wait.waited,
        },
        "throughput": figures["throughput"] if status is Status.COMPLETE else None,
        "latency": figures["latency"],
        "claim_gap": figures["claim_gap"],
        "idle_claim_rate": wait.idle_rate,
        "resources": _cell_resources(wait, outcome, load, figures["timing"]["makespan_s"]),
        "database_stats": _cell_database_stats(cell, wait, validated, tasks),
        "contention": {
            **metrics.summarize_contention(wait.contention_samples, wait.contention_window),
            "sample_errors": outcome.contention_errors,
        },
        "failures": outcome.failures,
        "usage": outcome.usage,
        "gate": outcome.gate,
        "drill": None,
    }
    if outcome.extraction is not None:
        record["extraction"] = outcome.extraction
    return record


def _cell_provider(
    run: _CellRun, setup: _CellSetup, outcome: _CellOutcome
) -> dict[str, Any] | None:
    """The record's ``provider`` block: ``None`` for a profile that makes no provider call."""
    provider, extraction, usage = run.provider, outcome.extraction, outcome.usage
    return (
        provider_block(
            provider,
            call_timeout=run.call_timeout,
            cap=setup.cap,
            route="route-a",
            calls_made=(
                extraction["calls"]["total"]
                if extraction is not None
                else None
                if usage is None
                else usage["calls"]
            ),
        )
        | (
            {"max_attempts": setup.max_attempts, "rate_limit_per_s": _text(run.rate_limit_per_s)}
            if provider.openrouter
            else {}  # the double's block is unchanged
        )
        if run.cell.profile in BATCHED
        else None
    )


def _cell_resources(
    wait: _CellWait, outcome: _CellOutcome, load: dict[str, Any] | None, makespan: Any
) -> dict[str, Any]:
    """The record's ``resources`` block: the workers, the harness, the machine and the server."""
    return {
        "workers": [
            {
                **worker,
                "cpu_utilization": metrics.rate(worker["user_s"] + worker["sys_s"], makespan),
            }
            for worker in outcome.reaped
        ],
        "harness": outcome.harness,
        "sysload": load,
        "database": (
            metrics.summarize_docker(wait.docker_samples, wait.docker_window)
            if wait.docker_samples is not None
            else metrics.NOT_MEASURED
        ),
    }


def _cell_database_stats(
    cell: Cell, wait: _CellWait, validated: WorkerSettings, tasks: int
) -> dict[str, Any]:
    """The record's ``database_stats``: the counter delta, the job's commits and checkpoints."""
    idle_rate = wait.idle_rate
    database_stats = metrics.delta(wait.before, wait.after)
    commits = metrics.job_commits(
        database_stats["database"]["xact_commit"],
        None if idle_rate is None else idle_rate["per_s"],
        wait.before_job + wait.after_job,
        None if idle_rate is None else idle_rate["window_s"],
        implied_idle_rate(cell.workers, validated),
    )
    database_stats["commits"] = commits
    database_stats["checkpoints"] = wait.checkpoints.summary()
    database_stats["commits_per_task"] = (
        None if commits["job_commits"] is None else metrics.rate(commits["job_commits"], tasks)
    )
    return database_stats


def _text(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def implied_idle_rate(workers: int, settings: WorkerSettings) -> float:
    """The idle commits a second the settings imply: each idle worker claims once per
    poll interval and runs one recovery sweep step per recovery interval, each its own
    transaction. An upper estimate, not a floor: each call takes time, so the real
    rate runs a little lower (metrics.job_commits uses the larger of the two)."""
    poll = settings.poll_interval.total_seconds()
    sweep = settings.recovery_interval.total_seconds()
    return workers * (1 / poll + 1 / sweep)


# --- the command -------------------------------------------------------------------------


def run_in_bench_database(
    cell: Cell,
    *,
    run_id: str,
    ladder: str,
    stop_after: float,
    out_dir: Path,
    keep_schema: bool = False,
    allow_dirty: bool = False,
    container: str | None = None,
    note: str = "",
    provider: ProviderChoice = DOUBLE,
    call_timeout: str = DEFAULT_CALL_TIMEOUT,
    prices: extract.Prices | None = None,
    rate_limit_per_s: Decimal | None = None,
) -> tuple[dict[str, Any], Path]:
    """Run ``cell`` in a fresh run schema of the benchmark database; write its result file.

    An OpenRouter cell runs with ``cell_worker_settings``; the double with the bench's own.
    """
    worker_settings = cell_worker_settings(cell, provider, call_timeout, rate_limit_per_s)
    url = require_bench_database_url(os.environ)
    with connect_verified(url) as admin:
        schema = run_schema_name(run_id, cell.name)
        create_run_schema(admin, schema)
        try:
            target = schema_url(admin, url, schema)
            migrate(target)
            record = run_cell(
                target,
                cell,
                worker_settings=worker_settings,
                raw_dir=RAW_DIR / run_id / cell.name,
                stop_after=stop_after,
                run_id=run_id,
                ladder=ladder,
                container=container,
                note=note,
                provider=provider,
                call_timeout=call_timeout,
                prices=prices,
                rate_limit_per_s=rate_limit_per_s,
            )
            path = write_result(record, out_dir, allow_dirty=allow_dirty)
        finally:
            if not keep_schema:
                drop_run_schema(admin, schema)
    return record, path


def add_common_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--out-dir", type=Path, default=RESULTS_DIR)
    parser.add_argument("--keep-schema", action="store_true")
    parser.add_argument(
        "--allow-dirty",
        action="store_true",
        help="run on a tree with uncommitted changes; the result is marked and never committed",
    )
    parser.add_argument("--db-container", help="the server's container, for docker stats")
    parser.add_argument("--note", default="", help="free text recorded with the environment")


def refuse_dirty(allow_dirty: bool) -> None:
    if code_state()["git_dirty"] and not allow_dirty:
        msg = "refusing to run: the working tree has uncommitted changes (see --allow-dirty)"
        raise DirtyTreeError(msg)


def add_provider_arguments(parser: argparse.ArgumentParser) -> None:
    """The provider flags; only this command has them (DEC-071)."""
    parser.add_argument(
        "--provider",
        type=ProviderName,
        choices=list(ProviderName),
        default=ProviderName.DOUBLE,
        help="what answers the invoice calls: the offline double (default) or openrouter",
    )
    parser.add_argument("--model", help="openrouter: the model slug")
    parser.add_argument(
        "--max-provider-calls", type=int, help="openrouter: the most calls the whole cell makes"
    )
    parser.add_argument(
        "--allow-live-calls",
        action="store_true",
        help="openrouter: real, billable calls (explicit opt-in; use a spend-limited key, DEC-071)",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="openrouter: canned responses, no network, no cost"
    )
    parser.add_argument(
        "--call-timeout",
        help=(
            f"openrouter: each call's timeout, ISO 8601 (default {DEFAULT_CALL_TIMEOUT}; "
            f"{DEFAULT_EXTRACT_CALL_TIMEOUT} for the extract profile)"
        ),
    )
    parser.add_argument(
        "--price-in-per-mtok",
        type=Decimal,
        help="extract, live: the model's price per million input tokens, from its price list",
    )
    parser.add_argument(
        "--price-out-per-mtok",
        type=Decimal,
        help="extract, live: the model's price per million output tokens, from its price list",
    )
    parser.add_argument(
        "--rate-limit-per-s",
        type=Decimal,
        help="extract: pace the cell's model calls across its workers to this many a second",
    )


def provider_refusal(
    choice: ProviderChoice, cell: Cell, call_timeout: str | None, environ: Mapping[str, str]
) -> str | None:
    """Why this command may not run ``cell`` with ``choice``, or ``None``."""
    refusal = choice.refusal(environ)
    if refusal is not None:
        return refusal
    if cell.profile is Profile.EXTRACT and not choice.openrouter:
        return "the extract profile needs --provider openrouter: the double reads amounts only"
    if not choice.openrouter:
        return "--call-timeout applies only to --provider openrouter" if call_timeout else None
    if cell.profile not in BATCHED:
        return "--provider openrouter runs only the invoice profile or the extract profile"
    assert choice.max_provider_calls is not None
    if cell.workers > choice.max_provider_calls:
        return (
            "--workers is above --max-provider-calls: more workers than calls is almost "
            "certainly a typo"
        )
    if call_timeout is not None:
        try:
            parse_duration(call_timeout)
        except argparse.ArgumentTypeError as exc:
            return f"--call-timeout: {exc}"
    return None


def rate_limit_refusal(cell: Cell, rate: Decimal | None) -> str | None:
    """Why ``--rate-limit-per-s`` may not be used for ``cell``, or ``None``."""
    if rate is None:
        return None
    if cell.profile is not Profile.EXTRACT:
        return "--rate-limit-per-s applies only to the extract profile"
    try:
        ratelimit.check_rate(float(rate))  # the workers' own rule, so it is refused up front
    except ValueError as exc:
        return f"--rate-limit-per-s: {exc}"
    return None


def prices_of(
    cell: Cell,
    choice: ProviderChoice,
    price_in: Decimal | None,
    price_out: Decimal | None,
) -> extract.Prices | None:
    """The prices an extract cell is costed at; ``ValueError`` when they are wrong or missing.

    A live run must be given both, from the model's price list: nothing is assumed. A
    dry run uses ``CANNED_PRICES`` and refuses given ones, so a dry run's cost is never
    mistaken for a real one.
    """
    given = price_in is not None or price_out is not None
    if cell.profile is not Profile.EXTRACT:
        if given:
            msg = "--price-in-per-mtok and --price-out-per-mtok apply only to the extract profile"
            raise ValueError(msg)
        return None
    if choice.dry_run:
        if given:
            msg = "a dry run uses synthetic prices: leave out --price-in/out-per-mtok"
            raise ValueError(msg)
        return extract.CANNED_PRICES
    if price_in is None or price_out is None:
        msg = "a live extract run needs --price-in-per-mtok and --price-out-per-mtok"
        raise ValueError(msg)
    return extract.Prices(price_in, price_out)


def provider_worker_settings(
    worker_settings: Mapping[str, str],
    cap: int,
    call_timeout: str,
    *,
    pacing_wait: timedelta = timedelta(0),
) -> dict[str, str]:
    """``worker_settings`` with an execution timeout that fits ``cap`` calls: the one rule
    every OpenRouter cell and drill uses.

    The rule is ``check_provider_call_budget``'s: ``cap * (call_timeout + 2 * handoff
    bound) <= execution_timeout - fence_margin``, rounded up to whole seconds. Settings
    that already fit keep their own text. Only the execution timeout changes; the copy is
    validated as the workers will read it, and ``ValueError`` says why it cannot fit.
    """
    settings = dict(worker_settings)
    base = bench_settings(settings)
    # A paced call may first wait up to ``pacing_wait`` for the cell's limiter.
    per_call = parse_duration(call_timeout) + 2 * usage_handoff_bound(base) + pacing_wait
    needed = (cap * per_call + base.fence_margin).total_seconds()
    if needed > base.execution_timeout.total_seconds():  # else the bench's own text stays
        settings["ORQESTRA_WORKER_EXECUTION_TIMEOUT"] = f"PT{math.ceil(needed)}S"
    check_provider_call_budget(
        bench_settings(settings),
        max_provider_calls_per_attempt=cap,
        provider_call_timeout=parse_duration(call_timeout),
    )
    return settings


def extract_worker_extra(
    cell: Cell, provider: ProviderChoice, raw_dir: Path, rate_limit_per_s: Decimal | None
) -> tuple[str, ...]:
    """An extract worker's flags beyond the provider's: a dry run's documents, and the
    cell's pacing with its limiter file, which the workers create in ``raw_dir``."""
    if cell.profile is not Profile.EXTRACT:
        return ()
    extra: tuple[str, ...] = ()
    if provider.dry_run:
        extra = ("--documents", str(cell.size), "--seed", str(cell.seed))
    if rate_limit_per_s is not None:
        limiter = raw_dir / RATE_LIMIT_FILE_NAME
        extra += ("--rate-limit-per-s", str(rate_limit_per_s), "--rate-limit-file", str(limiter))
    return extra


def cell_cap(cell: Cell) -> int:
    """A cell's per-attempt call cap: ``extract_cap`` of its batch, or the invoice cap."""
    if cell.profile is Profile.EXTRACT and cell.batch:
        return extract_cap(cell.batch)
    return DEFAULT_CAP


def limiter_max_wait() -> timedelta:
    """The longest one call may wait for a pacing token: the workers' limiter's own bound,
    so this command never states a bound of its own."""
    return timedelta(seconds=ratelimit.LIMITER_MAX_WAIT)


def cell_worker_settings(
    cell: Cell,
    provider: ProviderChoice,
    call_timeout: str,
    rate_limit_per_s: Decimal | None = None,
    *,
    pacing_wait: timedelta | None = None,
) -> dict[str, str]:
    """The settings a cell's workers run with: the bench's own for the double, and for
    OpenRouter ``provider_worker_settings`` of ``LIVE_WORKER_SETTINGS`` at the cell's cap.

    A paced cell's execution timeout also gives every call of its cap the limiter's
    longest wait (``limiter_max_wait``, or ``pacing_wait`` when given), so a busy
    limiter delays an attempt rather than failing it.
    """
    if not provider.openrouter:
        return dict(BENCH_WORKER_SETTINGS)
    wait = timedelta(0)
    if rate_limit_per_s is not None and cell.profile is Profile.EXTRACT:
        wait = pacing_wait if pacing_wait is not None else limiter_max_wait()
    return provider_worker_settings(
        LIVE_WORKER_SETTINGS, cell_cap(cell), call_timeout, pacing_wait=wait
    )


def bench_settings(worker_settings: Mapping[str, str]) -> WorkerSettings:
    """``worker_settings`` as the worker will read them, without touching the environment."""
    fields = {
        key.removeprefix("ORQESTRA_WORKER_").lower(): value
        for key, value in worker_settings.items()
    }
    return WorkerSettings.model_validate(fields)  # no settings source is read


def dry_run_preview(
    cell: Cell, choice: ProviderChoice, call_timeout: str, rate_limit_per_s: Decimal | None = None
) -> list[str]:
    """What a dry run prints before its cell: the oracle's calls and the hard bounds."""
    if cell.profile is Profile.EXTRACT:
        return _extract_preview(cell, choice, call_timeout, rate_limit_per_s)
    attempts = max_attempts_for(choice)
    workload = build_workload(cell, attempts)
    assert workload.expected is not None
    assert choice.max_provider_calls is not None
    calls = workload.expected.calls
    bound = DEFAULT_CAP * attempts * len(workload.tasks)
    execution = "?"
    try:
        settings = cell_worker_settings(cell, choice, call_timeout)
        execution = settings["ORQESTRA_WORKER_EXECUTION_TIMEOUT"]
        verdict = "fits"
    except (TypeError, ValueError) as exc:
        verdict = f"refused: {exc}"
    lines = [
        f"expected provider calls (oracle): {calls}",
        f"cell call maximum (--max-provider-calls): {choice.max_provider_calls}",
        f"call budget bound (DEC-065, cap x sum of max_attempts): {bound}",
        f"per-attempt call budget (cap {DEFAULT_CAP}, call timeout {call_timeout}, "
        f"execution timeout {execution}): {verdict}",
    ]
    if calls > choice.max_provider_calls:
        lines.append("the call maximum would stop this run before every invoice is verified")
    return [f"{DRY_RUN_LABEL}: {line}" for line in lines]


def _extract_preview(
    cell: Cell, choice: ProviderChoice, call_timeout: str, rate_limit_per_s: Decimal | None
) -> list[str]:
    assert cell.batch is not None
    assert choice.max_provider_calls is not None
    tasks = math.ceil(cell.size / cell.batch)
    cap = cell_cap(cell)
    attempts = max_attempts_for(choice)
    settings = cell_worker_settings(cell, choice, call_timeout, rate_limit_per_s)
    lines = [
        f"expected provider calls (one per document): {cell.size}",
        f"cell call maximum (--max-provider-calls): {choice.max_provider_calls}",
        f"call budget bound (cap {cap} x max_attempts {attempts} x tasks): "
        f"{cap * attempts * tasks}",
        f"execution timeout for a cap of {cap} at {call_timeout} a call: "
        f"{settings['ORQESTRA_WORKER_EXECUTION_TIMEOUT']}",
    ]
    if cell.size > choice.max_provider_calls:
        lines.append("the call maximum would stop this run before every document is read")
    return [f"{DRY_RUN_LABEL}: {line}" for line in lines]


def _counted(path: Path) -> int | str:
    """The counter's count, or ``not measured`` when it cannot be read: never a crash."""
    try:
        return read_budget_file(path)
    except (ProviderCallBudgetFileInvalid, OSError):
        return metrics.NOT_MEASURED.replace("_", " ")


def dry_run_summary(record: Mapping[str, Any], raw_dir: Path) -> list[str]:
    """What a dry run prints after its cell: the requests sent and the counts kept."""
    lines = [
        f"requests answered by the canned transport: {canned_requests(raw_dir)}",
        f"calls in the usage ledger: {record['provider']['calls_made']}",
        f"calls counted against the maximum: {_counted(raw_dir / BUDGET_FILE_NAME)}",
    ]
    return [f"{DRY_RUN_LABEL}: {line}" for line in lines]


# --- staged-figures: the staged job's measurements (P1-7) --------------------------------

STAGED_FIGURES_KIND = "staged_figures"
STAGED_DIR = "staged"
STAGED_JOB_KIND = "bench.staged"  # the in-process jobs' kind: no worker ever claims it
STAGED_FAN_IN = 10  # 10,000 parts make a stage 1 of 1,000, MAX_STAGE_WIDTH
STAGED_PARTS = (100, 1_000, 10_000)
STAGED_REPETITIONS = 3
BARRIER_WIDTHS = (100, 500, 1_000)
BARRIER_FAN_IN = 2  # the widest stage 0 for a stage 1 of a given width, as DEC-080 measured
LOOKUP_PARTS = (1_000, 10_000)
INPUT_SIZES = (1_024, 16_384, 262_144, 1_048_576)  # bytes of each input's result
TIMED_REPETITIONS = 5
MEASUREMENTS = ("throughput", "barrier", "lookup", "inputs")
STAGED_LEASE = LeasePolicy(lease=timedelta(minutes=10), execution_timeout=timedelta(minutes=10))
STAGED_RETRY = RetryPolicy(base_delay=timedelta(seconds=1), max_delay=timedelta(seconds=1))
LOCK_RETRY = "LockNotAvailable"  # 55P03, as runtime logs a retried completion's exception
_STAGE0_ATTEMPTS = (
    "SELECT a.started_at, a.finished_at FROM attempts a JOIN tasks t ON t.id = a.task_id "
    "WHERE t.job_id = %s AND t.stage IS NOT DISTINCT FROM %s AND a.state = 'succeeded'"
)
_STAGE0_DONE = "SELECT finished = task_count FROM job_stages WHERE job_id = %s AND stage = 0"
_EXPLAIN_BLOCKED = f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {_LOCK_BLOCKED}"


def _parts_plan(
    parts: int, fan_in: int, max_attempts: int = 1, items: Sequence[JsonValue] | None = None
) -> tuple[TaskSpec, ...]:
    """A staged plan of ``parts`` one-item parts; the items are their index unless given."""
    if items is None:
        items = list(range(parts))
    return plan_staged_job(
        items, batch_size=1, fan_in=fan_in, max_attempts=max_attempts, params=None
    )


def lock_retries(log_dir: Path) -> int:
    """Completions the workers retried after ``lock_timeout`` (55P03), from their logs.

    The runtime logs each retried completion as ``completion_retry`` with the
    exception's class name; a run whose workers retried none counts 0.
    """
    count = 0
    for path in sorted(log_dir.glob("worker-*.log")):
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if "completion_retry" in line and LOCK_RETRY in line:
                count += 1
    return count


def _attempt_figures(conn: metrics.Conn, job_id: uuid.UUID, stage: int | None) -> dict[str, Any]:
    rows = conn.execute(_STAGE0_ATTEMPTS, (job_id, stage)).fetchall()
    if not rows:
        return {"completions": 0, "completions_per_s": None, "attempt_ms": None}
    span = (max(r[1] for r in rows) - min(r[0] for r in rows)).total_seconds()
    times = sorted((r[1] - r[0]).total_seconds() * 1000 for r in rows)
    return {
        "completions": len(rows),
        "completions_per_s": len(rows) / span if span > 0 else None,
        "attempt_ms": {"p50": times[len(times) // 2], "min": times[0], "max": times[-1]},
    }


def throughput_run(
    url: str, job: str, parts: int, workers: int, raw_dir: Path, stop_after: float
) -> dict[str, Any]:
    """One run: a plain echo job of ``parts`` tasks, or a staged job of ``parts`` parts.

    ``job`` is ``plain``, ``staged`` or ``staged+snapshot``; the last holds a REPEATABLE
    READ snapshot open on another connection from before the first worker starts until
    stage 0 has finished (N2). The figures are stage 0's: the parts, or the plain tasks.
    """
    raw_dir.mkdir(parents=True, exist_ok=True)
    staged = job != "plain"
    profile = Profile.STAGED if staged else Profile.ECHO
    items = throughput_items(parts)
    plan = _parts_plan(parts, STAGED_FAN_IN, MAX_ATTEMPTS, items)
    stage0 = [spec for spec in plan if spec.stage == 0]
    if staged:
        form = StagedForm(items, 1, STAGED_FAN_IN, THROUGHPUT_RESULT_BYTES)
        job_id, _ = submit_staged(url, form, raw_dir)
    else:
        tasks = [
            {"task_key": spec.task_key, "payload": spec.payload, "max_attempts": MAX_ATTEMPTS}
            for spec in stage0
        ]
        job_id, _ = submit(url, KIND_OF[profile], tasks, raw_dir)
    fleet = Fleet(profile, process_environment(url, BENCH_WORKER_SETTINGS), raw_dir)
    settings = bench_settings(BENCH_WORKER_SETTINGS)
    with psycopg.connect(url, autocommit=True) as conn:
        snapshot = None
        if job == "staged+snapshot":
            snapshot = psycopg.connect(url)
            snapshot.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            snapshot.execute("SELECT count(*) FROM job_stages").fetchone()  # the snapshot
        held_s: float | None = None
        began = time.monotonic()
        finished = False
        try:
            for _ in range(workers):
                fleet.start()
            fleet.wait_started()
            while time.monotonic() - began < stop_after:
                if snapshot is not None:
                    row = conn.execute(_STAGE0_DONE, (job_id,)).fetchone()
                    if row is not None and row[0]:
                        snapshot.commit()
                        snapshot.close()
                        snapshot, held_s = None, time.monotonic() - began
                progress = get_job_progress(conn, job_id)
                assert progress is not None
                if sum(progress.task_counts[state] for state in UNFINISHED) == 0:
                    finished = True
                    break
                time.sleep(POLL)
        finally:
            if snapshot is not None:
                snapshot.close()
            fleet.stop(timeout=settings.shutdown_timeout.total_seconds() + 10.0)
        progress = get_job_progress(conn, job_id)
        assert progress is not None
        figures = _attempt_figures(conn, job_id, 0 if staged else None)
    return {
        "job": job,
        "parts": parts,
        "workers": workers,
        "finished": finished,
        "job_status": progress.status.value,
        "seconds": time.monotonic() - began,
        "snapshot_held_s": held_s,
        "lock_timeout_retries": lock_retries(raw_dir),
        **figures,
    }


THROUGHPUT_SUPPLIERS = 50
THROUGHPUT_RESULT_BYTES = 100_000  # far above 50 suppliers' totals: never the bound


def throughput_items(parts: int) -> list[JsonValue]:
    """One supplier_totals item per part, over ``THROUGHPUT_SUPPLIERS`` suppliers.

    The plain echo job gets the same part payloads, so both sides store payloads of the
    same size; their results differ (echo returns the payload, a part its totals).
    """
    return [
        {
            "supplier": f"supplier-{index % THROUGHPUT_SUPPLIERS:02d}",
            "currency": "EUR",
            "total": "1.00",
        }
        for index in range(parts)
    ]


def _submit_plan(
    conn: metrics.Conn, plan: tuple[TaskSpec, ...], fan_in: int, result_bytes: int
) -> dict[int, list[uuid.UUID]]:
    """Submit ``plan`` in-process; its task ids by stage, in task-key order."""
    job = submit_job(
        cast(psycopg.Connection[Any], conn),
        JobSubmission(
            STAGED_JOB_KIND,
            plan,
            idempotency_key=f"staged-{uuid.uuid4().hex}",
            max_result_bytes=result_bytes,
            max_combine_input_bytes=fan_in * result_bytes,
        ),
    ).job
    stages: dict[int, list[uuid.UUID]] = {}
    for task_id, stage in conn.execute(
        "SELECT id, stage FROM tasks WHERE job_id = %s ORDER BY task_key", (job.id,)
    ):
        stages.setdefault(int(stage), []).append(task_id)
    return stages


def _finish(conn: metrics.Conn, task_id: uuid.UUID, outcome: AttemptOutcome) -> float:
    """Start and complete ``task_id``'s attempt in-process; the completion's seconds."""
    db = cast(psycopg.Connection[Any], conn)
    attempt = start_attempt(db, task_id, "bench-staged", policy=STAGED_LEASE)
    began = time.perf_counter()
    complete_attempt(
        db,
        attempt.id,
        generation=attempt.attempt_number,
        outcome=outcome,
        retry_policy=STAGED_RETRY,
    )
    return time.perf_counter() - began


_PART_DONE = AttemptSucceeded({"n": 1})
_PART_FAILED = AttemptFailed(FailureKind.PERMANENT, "bench.Failed", "a part failed for good")


def barrier_timing(conn: metrics.Conn, width: int) -> dict[str, Any]:
    """One release of a stage of ``width`` tasks, and one cascade over the same plan (R16).

    The plan is ``2 * width`` one-item parts at fan_in 2, built by ``plan_staged_job``,
    so a width of MAX_STAGE_WIDTH is the widest the planner accepts. The release is
    the completion of the last part; the cascade, in a second job, the permanent
    failure of the first part, which cancels every blocked task above it.
    """
    plan = _parts_plan(BARRIER_FAN_IN * width, BARRIER_FAN_IN)
    stages = _submit_plan(conn, plan, BARRIER_FAN_IN, 100)
    for task_id in stages[0][:-1]:
        _finish(conn, task_id, _PART_DONE)
    release = _finish(conn, stages[0][-1], _PART_DONE)
    released = conn.execute(
        "SELECT count(*) FROM tasks WHERE id = ANY(%s) AND state = 'queued'", (stages[1],)
    ).fetchone()
    assert released == (width,), released
    failing = _submit_plan(conn, plan, BARRIER_FAN_IN, 100)
    cascade = _finish(conn, failing[0][0], _PART_FAILED)
    above = sum(len(ids) for stage, ids in failing.items() if stage > 0)
    cancelled = conn.execute(
        "SELECT count(*) FROM tasks WHERE id = ANY(%s) AND state = 'cancelled'",
        ([task for stage, ids in failing.items() if stage > 0 for task in ids],),
    ).fetchone()
    assert cancelled == (above,), cancelled
    return {
        "width": width,
        "fan_in": BARRIER_FAN_IN,
        "job_tasks": len(plan),
        "release_s": release,
        "cascade_s": cascade,
        "cancelled": above,
    }


def blocked_lookup(conn: metrics.Conn, parts: int) -> dict[str, Any]:
    """The time to find a job's blocked tasks of stage 1, and the plan (N8).

    The same statement the release runs (``_LOCK_BLOCKED``), on a just-submitted job, each
    run in its own transaction, rolled back so the locks it takes are dropped.
    """
    plan = _parts_plan(parts, STAGED_FAN_IN)
    stages = _submit_plan(conn, plan, STAGED_FAN_IN, 100)
    job_id = conn.execute("SELECT job_id FROM tasks WHERE id = %s", (stages[0][0],)).fetchone()
    assert job_id is not None
    db = cast(psycopg.Connection[Any], conn)
    timings = []
    for _ in range(TIMED_REPETITIONS):
        with db.transaction(force_rollback=True):
            began = time.perf_counter()
            found = conn.execute(_LOCK_BLOCKED, (job_id[0], 1)).fetchall()
            timings.append(time.perf_counter() - began)
        assert len(found) == len(stages[1])
    with db.transaction(force_rollback=True):
        explained = conn.execute(_EXPLAIN_BLOCKED, (job_id[0], 1)).fetchone()
    assert explained is not None
    top = explained[0][0]
    return {
        "parts": parts,
        "job_tasks": len(plan),
        "blocked": len(stages[1]),
        "seconds": timings,
        "plan_nodes": _plan_nodes(top["Plan"]),
        "execution_ms": top.get("Execution Time"),
        "shared_buffers": _buffers(top["Plan"]),
    }


def _plan_nodes(node: Mapping[str, Any]) -> list[str]:
    name = str(node.get("Node Type"))
    if "Index Name" in node:
        name += f" ({node['Index Name']})"
    return [name, *(n for child in node.get("Plans", []) for n in _plan_nodes(child))]


def _buffers(node: Mapping[str, Any]) -> int:
    return int(node.get("Shared Hit Blocks", 0)) + int(node.get("Shared Read Blocks", 0))


def input_load(conn: metrics.Conn, size: int) -> dict[str, Any]:
    """The time to load a combine task's ``STAGED_FAN_IN`` inputs of ``size`` bytes each."""
    plan = _parts_plan(STAGED_FAN_IN, STAGED_FAN_IN)
    stages = _submit_plan(conn, plan, STAGED_FAN_IN, size + 64)
    for task_id in stages[0]:
        _finish(conn, task_id, AttemptSucceeded({"pad": "x" * (size - 11)}))
    keys = [
        str(row[0])
        for row in conn.execute(
            "SELECT task_key FROM tasks WHERE id = ANY(%s) ORDER BY task_key", (stages[0],)
        )
    ]
    job_id = conn.execute("SELECT job_id FROM tasks WHERE id = %s", (stages[0][0],)).fetchone()
    assert job_id is not None
    db = cast(psycopg.Connection[Any], conn)
    timings, total = [], 0
    for _ in range(TIMED_REPETITIONS):
        began = time.perf_counter()
        rows = read_combine_inputs(db, job_id[0], keys)
        timings.append(time.perf_counter() - began)
        total = sum(row.size or 0 for row in rows)
    return {"inputs": len(keys), "input_bytes": total, "seconds": timings}


def staged_figures(
    url: str,
    measurements: Sequence[str],
    *,
    run_id: str,
    parts: Sequence[int] = STAGED_PARTS,
    repetitions: int = STAGED_REPETITIONS,
    workers: int = 4,
    stop_after: float = 3600.0,
    note: str = "",
) -> dict[str, Any]:
    """Every measurement asked for, each in fresh run schemas; the result record."""
    record: dict[str, Any] = {
        "format": 1,
        "kind": STAGED_FIGURES_KIND,
        "run_id": run_id,
        "settings": {
            "fan_in": STAGED_FAN_IN,
            "barrier_fan_in": BARRIER_FAN_IN,
            "workers": workers,
            "worker_settings": dict(BENCH_WORKER_SETTINGS),
        },
        "throughput": [],
        "barrier": [],
        "lookup": [],
        "inputs": [],
    }
    with connect_verified(url) as admin:
        record["environment"] = environment(admin, note=note)
        record["load_at_start"] = os.getloadavg()
    runs: list[tuple[str, Callable[[str, Path], Any]]] = []
    if "throughput" in measurements:
        for repetition in range(1, repetitions + 1):
            for size in parts:
                for job in ("plain", "staged", "staged+snapshot"):
                    runs.append(
                        (
                            "throughput",
                            partial(_throughput_entry, job, size, workers, stop_after, repetition),
                        )
                    )
    timed: list[tuple[str, Callable[[metrics.Conn, int], dict[str, Any]], Sequence[int]]] = [
        ("barrier", barrier_timing, BARRIER_WIDTHS),
        ("lookup", blocked_lookup, LOOKUP_PARTS),
        ("inputs", input_load, INPUT_SIZES),
    ]
    for name, measure, values in timed:
        if name not in measurements:
            continue
        for value in values:
            reps = TIMED_REPETITIONS if name == "barrier" else 1
            for _ in range(reps):
                runs.append((name, partial(_in_process, measure, value)))
    for number, (name, run) in enumerate(runs):
        schema = run_schema_name(run_id, f"st{number}")
        with connect_verified(url) as admin:
            create_run_schema(admin, schema)
            target = schema_url(admin, url, schema)
        try:
            migrate(target)
            record[name].append(run(target, RAW_DIR / run_id / f"{name}-{number}"))
        finally:
            with connect_verified(url) as admin:
                drop_run_schema(admin, schema)
    record["load_at_end"] = os.getloadavg()
    record["recorded_at"] = now()
    validate_staged_figures(record)
    return record


def _throughput_entry(
    job: str, size: int, workers: int, stop_after: float, repetition: int, url: str, raw: Path
) -> dict[str, Any]:
    return {"repetition": repetition, **throughput_run(url, job, size, workers, raw, stop_after)}


def _in_process(
    measure: Callable[[metrics.Conn, int], dict[str, Any]],
    value: int,
    url: str,
    raw: Path,
) -> dict[str, Any]:
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("SET statement_timeout = 0")
        return measure(conn, value)


def validate_staged_figures(record: object) -> None:
    """Raise ``ValueError`` unless ``record`` is a well-formed staged-figures result."""
    if not isinstance(record, dict):
        msg = "a result must be an object"
        raise ValueError(msg)
    if record.get("format") != 1 or record.get("kind") != STAGED_FIGURES_KIND:
        msg = f"a result must have format 1 and kind {STAGED_FIGURES_KIND!r}"
        raise ValueError(msg)
    environment_ = record.get("environment")
    if not isinstance(environment_, dict) or not {"git_sha", "git_dirty", "postgres"} <= set(
        environment_
    ):
        msg = "the environment must name the commit, its state and the server"
        raise ValueError(msg)
    if not any(record.get(name) for name in MEASUREMENTS):
        msg = "a result must hold at least one measurement"
        raise ValueError(msg)
    for entry in record.get("throughput", []):
        retries = entry.get("lock_timeout_retries")
        if entry.get("job") not in {"plain", "staged", "staged+snapshot"} or not (
            isinstance(retries, int) and retries >= 0
        ):
            msg = "each throughput run must name its job and count its retries"
            raise ValueError(msg)


def write_staged_figures(
    record: dict[str, Any], directory: Path, *, allow_dirty: bool = False
) -> Path:
    """Write ``record`` to a new file under ``directory``; refuse a dirty tree's unless allowed."""
    if record["environment"]["git_dirty"]:
        if not allow_dirty:
            msg = "refusing to write a result from a working tree with uncommitted changes"
            raise DirtyTreeError(msg)
        record["environment"]["dirty_allowed"] = True
    validate_staged_figures(record)
    directory.mkdir(parents=True, exist_ok=True)
    sha = str(record["environment"]["git_sha"])[:7]
    path = directory / f"{record['recorded_at']}-{sha}-staged-figures.json"
    with path.open("x", encoding="utf-8") as handle:  # never overwrites
        handle.write(json.dumps(record, indent=2, sort_keys=True, default=str) + "\n")
    return path


def staged_main(argv: Sequence[str]) -> int:
    """``python -m benchmarks.run staged-figures``: the staged measurements (P1-7)."""
    parser = argparse.ArgumentParser(prog="python -m benchmarks.run staged-figures")
    parser.add_argument(
        "measurements", nargs="*", choices=MEASUREMENTS, help="default: every measurement"
    )
    parser.add_argument("--parts", type=int, nargs="+", default=list(STAGED_PARTS))
    parser.add_argument("--repetitions", type=int, default=STAGED_REPETITIONS)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--stop-after-minutes", type=float, default=60.0)
    parser.add_argument("--out-dir", type=Path, default=RESULTS_DIR / STAGED_DIR)
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--note", default="")
    args = parser.parse_args(argv)
    try:
        refuse_dirty(args.allow_dirty)
        url = require_bench_database_url(os.environ)
        record = staged_figures(
            url,
            args.measurements or MEASUREMENTS,
            run_id=uuid.uuid4().hex[:12],
            parts=args.parts,
            repetitions=args.repetitions,
            workers=args.workers,
            stop_after=args.stop_after_minutes * 60,
            note=args.note,
        )
        path = write_staged_figures(record, args.out_dir, allow_dirty=args.allow_dirty)
    except (ValueError, DirtyTreeError, UnsafeBenchDatabaseError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    print(path)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments[:1] == ["staged-figures"]:
        return staged_main(arguments[1:])
    parser = argparse.ArgumentParser(prog="python -m benchmarks.run", description=__doc__)
    parser.add_argument("--profile", type=Profile, choices=CELL_PROFILES, required=True)
    parser.add_argument("--size", type=int, required=True)
    parser.add_argument("--batch", type=int)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--repetition", type=int, default=1)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--stop-after-minutes", type=float, default=60.0)
    add_common_arguments(parser)
    add_provider_arguments(parser)
    args = parser.parse_args(arguments)
    choice = ProviderChoice(
        name=args.provider,
        model=args.model,
        max_provider_calls=args.max_provider_calls,
        allow_live_calls=args.allow_live_calls,
        dry_run=args.dry_run,
    )
    default_timeout = (
        DEFAULT_EXTRACT_CALL_TIMEOUT if args.profile is Profile.EXTRACT else DEFAULT_CALL_TIMEOUT
    )
    call_timeout = args.call_timeout or default_timeout
    run_id = uuid.uuid4().hex[:12]
    try:
        cell = Cell(args.profile, args.size, args.batch, args.workers, args.repetition, args.seed)
        refusal = provider_refusal(
            choice, cell, args.call_timeout, os.environ
        ) or rate_limit_refusal(cell, args.rate_limit_per_s)
        if refusal is not None:
            raise ValueError(refusal)
        prices = prices_of(cell, choice, args.price_in_per_mtok, args.price_out_per_mtok)
        refuse_dirty(args.allow_dirty)
        if choice.dry_run:
            print("\n".join(dry_run_preview(cell, choice, call_timeout, args.rate_limit_per_s)))
        record, path = run_in_bench_database(
            cell,
            run_id=run_id,
            ladder="single",
            stop_after=args.stop_after_minutes * 60,
            out_dir=args.out_dir,
            keep_schema=args.keep_schema,
            allow_dirty=args.allow_dirty,
            container=args.db_container,
            note=args.note,
            provider=choice,
            call_timeout=call_timeout,
            prices=prices,
            rate_limit_per_s=args.rate_limit_per_s,
        )
    except (ValueError, DirtyTreeError, UnsafeBenchDatabaseError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    except psycopg.OperationalError as exc:
        print(f"refused: {unreachable_message(exc)}", file=sys.stderr)
        return 1
    if choice.dry_run:
        print("\n".join(dry_run_summary(record, RAW_DIR / run_id / cell.name)))
    print(f"{record['status']} {path}")
    return 0 if record["status"] == Status.COMPLETE else 1


if __name__ == "__main__":
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
