"""Failure drills: ``python -m benchmarks.drills <drill>``.

Each drill runs the ``invoice`` profile (by default 2,000 invoices, batch 100,
4 workers, ``benchmarks.run.BENCH_WORKER_SETTINGS``) in a fresh run schema of
the benchmark database, injects one failure, and then applies the profile's
correctness gate with the drill-adjusted oracle, plus the drill's
own checks. A drill result is a format 1 record with ``ladder: "drill"`` and
no throughput; it is written under ``benchmarks/results/drills/``, which no
ladder or performance table reads.

The harness acts as the supervisor Orqestra does not have (DEC-054): a worker
that exits while the job runs is recorded (its exit code and accounting) and
replaced after ``RESTART_DELAY``.

========  =========================================================================
drill     injection, once the succeeded tasks reach 30 %
========  =========================================================================
``d1``    SIGKILL workers that each hold a running attempt (2 by default)
``d2``    SIGSTOP one such worker for the lease plus 2 s, then SIGCONT
``d3a``   the workers reach PostgreSQL through ``PgProxy``, which cuts every
          connection and refuses new ones for 5 s; the harness connects directly
``d3b``   ``docker compose -p orqestra-bench restart postgres``; refused unless
          ``--allow-db-restart`` is given, ``COMPOSE_PROJECT_NAME`` is
          ``orqestra-bench``, and that project's container is the server the
          URL reaches (the same ``system_identifier``); injected only if the
          server's ``pg_postmaster_start_time()`` moved forward; never run by tests
``d4``    two jobs on workers with ``benchmarks.faults``: a payload job with one
          extra non-batch task, and a retry job with an always-failing and a
          fail-once provider answer
``d5``    a staged ``supplier_totals`` job: SIGKILL one worker running a part
          (stage 0 at 30 %), then one running a combine step of a released
          stage, each chosen at random among the running attempts (``--seed``);
          the answer must equal an uninterrupted run's byte for byte (R7)
``d6``    a version 2 policy's ladder on workers with ``benchmarks.faults``: marked
          totals climb from rung 0 on an unusable reply, and the job's first rung-1
          call holds; SIGKILL its worker between the rung-1 intent and its result
          (not at 30 %, and not at a call boundary), then release the hold
========  =========================================================================

The job is submitted before any worker starts, and the harness polls every
10 ms until the injection, because a job of this size can pass 30 % within one
ordinary poll. A victim is chosen without racing its own completion: the
harness stops every live worker, waits until each shows as stopped and until
no worker connection of the database is still running a statement (one a worker
sent before it stopped could otherwise still commit), and only then reads
which attempts are running and which PID (from ``worker_id``) owns each. Those
owners are the candidates; every worker not chosen is continued. No worker stays
stopped longer than half its ``db_operation_timeout`` from the first SIGSTOP
(``freeze_window``): a freeze that cannot finish by then continues everyone and is
tried again once the workers have run at least as long as they were stopped
(DEC-076). Before the
workers are stopped at the end, the harness waits until every running worker,
replacements included, has logged ``worker_started``, so each one stops under
its own signal handlers.

Nothing here predicts a duration. Delays are measured from stored PostgreSQL
timestamps and recorded; the checks assert outcomes and the order of stored
timestamps only.

**Machine load.** Every drill samples the workers' CPU and memory, the
machine's memory and load, and the database's connections while it runs
(``benchmarks.sysload``), and records the summary as ``resources.sysload``.

**A live provider (d1 only).** ``d1`` accepts the provider flags of
``benchmarks.run`` (DEC-071): the offline double stays the default, and
``--provider openrouter`` needs ``--model``, ``--max-provider-calls`` and
``--dry-run`` or ``--allow-live-calls``. The drill's call counter is created in
its raw directory before any worker starts, and every worker, the replacements
of killed ones included, shares it, so the maximum covers the whole drill. The
workers' execution timeout is raised just enough to fit the call cap at the
chosen ``--call-timeout`` (``run.provider_worker_settings``). An OpenRouter drill's
workers start from ``run.LIVE_WORKER_SETTINGS``, the rule every OpenRouter cell follows
(``run.cell_worker_settings``), dry runs included: a database call of a few seconds
on a loaded machine must not stop a worker (exit 4) and fail the drill's gate
(``drill_worker_settings``). ``d1`` then also records
the delay from each kill to the next attempt, the tasks that did not succeed
(``no_lost_tasks``: none may), the calls beyond the oracle's in the attempts
that succeeded (``no_duplicate_calls``: none may) and the calls the killed
attempts made for tasks that later succeeded, which is the documented price of
at-least-once execution (ADR-0005), recorded, not gated. The ledger holds no
request identity (DEC-057), so calls are counted per invoice: in this workload
each ambiguous invoice is asked about exactly once.
"""

import argparse
import contextlib
import copy
import dataclasses
import itertools
import json
import math
import os
import random
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, cast

import psycopg

from benchmarks import extract, metrics
from benchmarks.database import (
    BENCH_DATABASE_URL_ENV,
    UnsafeBenchDatabaseError,
    connect_verified,
    create_run_schema,
    drop_run_schema,
    require_bench_database_url,
    run_schema_name,
    schema_url,
)
from benchmarks.documents import Document, generate_documents
from benchmarks.faults import (
    FAULT_TABLE,
    HOLD_KEY,
    Fault,
    create_fault_table,
    poison_total,
    release_hold,
)
from benchmarks.generate import (
    DEFAULT_SEED,
    POISON_KEY_PREFIX,
    Expected,
    Kind,
    build_tasks,
    expected_outcome,
    generate_invoices,
    kind_of,
)
from benchmarks.live import (
    BUDGET_FILE_NAME,
    DOUBLE,
    ProviderChoice,
    create_budget_file,
    provider_block,
)
from benchmarks.result import (
    RAW_DIR,
    RESULTS_DIR,
    ROOT,
    DirtyTreeError,
    Status,
    environment,
    now,
    validate_result,
    write_result,
)
from benchmarks.run import (
    BENCH_WORKER_SETTINGS,
    DEFAULT_EXTRACT_CALL_TIMEOUT,
    KIND_OF,
    LIVE_WORKER_SETTINGS,
    MAX_ATTEMPTS,
    POLL,
    STARTUP_TIMEOUT,
    UNFINISHED,
    Cell,
    Fleet,
    Profile,
    StagedForm,
    WorkerHandle,
    add_common_arguments,
    add_provider_arguments,
    bench_settings,
    build_workload,
    failure_figures,
    prices_of,
    process_environment,
    provider_refusal,
    provider_worker_settings,
    refuse_dirty,
    run_gate,
    submit,
    submit_staged,
    usage_figures,
    worker_command,
)
from benchmarks.sysload import SysloadSampler
from benchmarks.worker import DEFAULT_CALL_TIMEOUT, DEFAULT_CAP
from orqestra.aggregation.budget import BudgetVerdict, CallBudgetCheck, read_job_route_budget
from orqestra.aggregation.usage import AttemptCapture, attempt_capture
from orqestra.calls.route_policy import RoutingPolicy, parse_policy
from orqestra.domain.jobs import JobProgress, JobStatus, JobSubmission, JsonValue, TaskSpec
from orqestra.domain.retry import RetryPolicy, retry_delay
from orqestra.domain.stages import stage_widths
from orqestra.domain.states import TaskState
from orqestra.persistence.jobs import get_job_progress, submit_job
from orqestra.persistence.migrate import migrate
from orqestra.persistence.snapshots import job_batch_snapshot
from orqestra.worker.fence import ExitCode
from orqestra.worker.settings import WorkerSettings
from orqestra.workloads.invoice.handler import BATCH_PAYLOAD_INVALID
from orqestra.workloads.supplier_totals.totals import (
    format_amount,
    item_totals,
    jsonb_text,
    to_result,
)
from tests.integration.pg_proxy import PgProxy

DRILLS_DIR = RESULTS_DIR / "drills"
TRIGGER_SHARE = 0.3
INJECTION_POLL = 0.01  # until the injection: a job can pass 30 % within one ordinary poll
RESTART_DELAY = 5.0
OUTAGE_SECONDS = 5.0
FREEZE_EXTRA = 2.0
STOP_BOUND = 10.0  # how long a signalled process may take to show as stopped or exited
RECONNECT_BOUND = 300.0
BENCH_PROJECT = "orqestra-bench"
RESTART_COMMAND = ("docker", "compose", "-p", BENCH_PROJECT, "restart", "postgres")
IDENTITY_COMMAND = (
    *("docker", "compose", "-p", BENCH_PROJECT, "exec", "-T", "-u", "postgres", "postgres"),
    "pg_controldata",
)
FAULTS_COMMAND = (
    sys.executable,
    "-m",
    "benchmarks.faults",
    "--cap",
    str(DEFAULT_CAP),
    "--call-timeout",
    DEFAULT_CALL_TIMEOUT,
)

Conn = psycopg.Connection[Any]
Check = dict[str, Any]


def _check(name: str, passed: bool, detail: Any = None) -> Check:
    return {"name": name, "passed": passed, "detail": detail}


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


def _seconds(delta: timedelta | None) -> float | None:
    return None if delta is None else delta.total_seconds()


# --- the harness -------------------------------------------------------------------------


@dataclass(slots=True)
class DrillFleet(Fleet):
    """A ``Fleet`` whose workers run ``command``: the benchmark worker, or the faulting one."""

    command: list[str] = field(default_factory=list)

    def start(self) -> WorkerHandle:
        self.started += 1
        path = self.log_dir / f"worker-{self.started}.log"
        log = path.open("wb")
        process = subprocess.Popen(  # a fixed command
            self.command,
            cwd=ROOT,
            env=self.env,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
        )
        handle = WorkerHandle(process, path, log)
        self.workers.append(handle)
        return handle

    def handle(self, pid: int) -> WorkerHandle | None:
        return next((h for h in self.workers if h.process.pid == pid), None)


class Harness:
    """The harness's own connection, straight to the run schema; it can reconnect."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.conn: Conn = psycopg.connect(url, autocommit=True)

    def reconnect(self, bound: float = RECONNECT_BOUND) -> float:
        """Connect again, retrying until ``bound`` seconds; the seconds it took."""
        began = time.monotonic()
        self.conn.close()
        while True:
            try:
                self.conn = psycopg.connect(self.url, autocommit=True, connect_timeout=5)
                return time.monotonic() - began
            except psycopg.OperationalError:
                if time.monotonic() - began >= bound:
                    raise
                time.sleep(POLL)

    def progress(self, job_id: uuid.UUID) -> JobProgress:
        try:
            progress = get_job_progress(self.conn, job_id)
        except psycopg.OperationalError:
            self.reconnect()
            progress = get_job_progress(self.conn, job_id)
        assert progress is not None
        return progress

    def clock(self) -> datetime:
        row = self.conn.execute("SELECT clock_timestamp()").fetchone()
        assert row is not None
        return cast(datetime, row[0])

    def server_started(self) -> datetime:
        """When the server this connection reached last started: it moves only on a restart."""
        row = self.conn.execute("SELECT pg_postmaster_start_time()").fetchone()
        assert row is not None
        return cast(datetime, row[0])

    def close(self) -> None:
        self.conn.close()


FREEZE_SHARE = 0.5  # of db_operation_timeout: the longest a freeze keeps any worker stopped
FREEZE_REST = 0.02  # the shortest time the workers run between two freezes
WORKER_APPLICATION = "orqestra-worker"  # every worker connection's application_name


def freeze_window(operation: timedelta) -> float:
    """The longest ``freeze_victims`` keeps any worker stopped, from the first SIGSTOP (DEC-076).

    Half the workers' ``db_operation_timeout``. The other half is the margin for the
    part of a guarded call that ran before its SIGSTOP, and for the reads and SIGCONTs
    that end the freeze: a worker frozen more than half way into a slow call can still
    pass its bound before it is continued.
    """
    return FREEZE_SHARE * operation.total_seconds()


@dataclass(slots=True)
class Poll:
    """What a drill sees on each poll while the job runs."""

    harness: Harness
    job_id: uuid.UUID
    fleet: DrillFleet
    tasks: int
    succeeded: int
    quiet_bound: float  # the longest a freeze keeps any worker stopped (``freeze_window``)

    @property
    def conn(self) -> Conn:
        return self.harness.conn

    def reached(self, share: float = TRIGGER_SHARE) -> bool:
        return self.succeeded >= math.ceil(share * self.tasks)


@dataclass(slots=True)
class Freezes:
    """A drill's freezes: when the next may start, the open freeze's deadline, and a log.

    Kept in memory; the count of freezes that did not reach a quiet database is
    reported in the drill's ``injected`` check.
    """

    not_before: float = 0.0
    started: float = 0.0
    deadline: float = 0.0
    log: list[dict[str, Any]] = field(default_factory=list)

    @property
    def not_quiet(self) -> int:
        return sum(1 for entry in self.log if not entry["quiet"])

    def continued(self, now: float) -> None:
        """A worker chosen in the last freeze was continued at ``now``, not killed.

        Its stopped time is logged, and the next freeze waits at least that long, as
        after every freeze (``freeze_victims``).
        """
        stopped = now - self.started
        if self.log:
            self.log[-1]["stopped_s"] = max(self.log[-1]["stopped_s"], stopped)
        self.not_before = max(self.not_before, now + max(stopped, FREEZE_REST))


def worker_pid(worker_id: str) -> int | None:
    """The PID in a worker id ``host:pid:hex`` (``runtime.new_worker_id``)."""
    parts = worker_id.rsplit(":", 2)
    return int(parts[1]) if len(parts) == 3 and parts[1].isdigit() else None


def _process_state(pid: int) -> str:
    return subprocess.run(  # a fixed command
        ["ps", "-o", "stat=", "-p", str(pid)],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    ).stdout.strip()


def _stopped(pids: Sequence[int]) -> set[int]:
    """The ``pids`` that show as stopped (``ps`` state ``T``), read with one ``ps``.

    A pid missing from the output has exited, so it is not stopped.
    """
    listing = subprocess.run(  # a fixed command
        ["ps", "-o", "pid=,stat=", "-p", ",".join(str(pid) for pid in pids)],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    ).stdout
    found: set[int] = set()
    for line in listing.splitlines():
        pid, _, state = line.strip().partition(" ")
        if pid.isdigit() and state.strip().startswith("T"):
            found.add(int(pid))
    return found


def _wait_stopped(handles: Sequence[WorkerHandle], deadline: float) -> set[int] | None:
    """The PIDs of ``handles`` that are stopped, once every one of them is stopped or
    has exited; None if ``deadline`` passes first."""
    pids = [handle.process.pid for handle in handles]
    while True:
        stopped = _stopped(pids) if pids else set()
        if all(h.process.pid in stopped or not h.running() for h in handles):
            return stopped
        if time.monotonic() >= deadline:
            return None
        time.sleep(0.01)


_RUNNING_ATTEMPTS = (
    "SELECT a.id, a.worker_id, t.stage, t.task_key FROM attempts a "
    "JOIN tasks t ON t.id = a.task_id "
    "WHERE t.job_id = %s AND a.state = 'running' ORDER BY a.started_at, a.id"
)


@dataclass(frozen=True, slots=True)
class Victim:
    pid: int
    attempt_id: uuid.UUID
    stage: int | None = None
    task_key: str = ""


# Reorders or filters the running attempts ``freeze_victims`` reads (attempt id, worker
# id, stage, task key), oldest first, before the victims are taken from the front.
type Choose = Callable[[list[tuple[Any, ...]]], list[tuple[Any, ...]]]


# A backend waiting on its stopped client does not count (DEC-076). Every worker
# write that can end an attempt or record a call runs inside an explicit
# transaction (``owned_transaction`` in ``orqestra.persistence.lifecycle`` and
# ``provider_usage``), and psycopg, used without a pipeline, sends COMMIT only
# after it has read the statement's result. So a statement waiting to send its
# result (``ClientWrite``) or for more input (``ClientRead``) cannot commit until
# that worker runs again, and rolls back if it is killed. That holds only while
# both stay true: no such write outside an explicit transaction, and no driver
# that pipelines COMMIT.
_ACTIVE_WORKER_STATEMENTS = (
    "SELECT coalesce(wait_event_type, '') || ':' || coalesce(wait_event, '') "
    "FROM pg_stat_activity WHERE datname = current_database() "
    "AND backend_type = 'client backend' AND state = 'active' "
    "AND application_name = %s AND pid <> pg_backend_pid() "
    "AND wait_event IS DISTINCT FROM 'ClientRead' "
    "AND wait_event IS DISTINCT FROM 'ClientWrite' ORDER BY 1"
)


def _await_quiet(poll: Poll, deadline: float) -> list[str]:
    """Wait until no worker connection of this database runs a statement.

    A stopped worker cannot send anything new, but a statement it had already
    sent (a completion, a heartbeat) still runs on the server and may commit.
    Once no worker backend is active, nothing a stopped worker sent is still
    running. Only worker connections count (``application_name``): no other
    client can end this job's attempts, and a shared database stays busy. Bounded
    by ``deadline``; returns the wait events of the worker statements still
    active then, empty if it became quiet.

    A backend waiting on its stopped client does not count: one sending a result
    (a completion's ``UPDATE ... RETURNING`` with a whole batch's result, the task
    lock before it) or reading more input cannot commit until that worker runs
    again (``_ACTIVE_WORKER_STATEMENTS``). Without that, a worker stopped
    mid-transfer would keep the database busy until it was continued.
    """
    while True:
        waits = [
            row[0] for row in poll.conn.execute(_ACTIVE_WORKER_STATEMENTS, (WORKER_APPLICATION,))
        ]
        if not waits or time.monotonic() >= deadline:
            return waits
        time.sleep(0.01)


def freeze_victims(
    poll: Poll,
    count: int,
    taken: set[int],
    *,
    freezes: Freezes | None = None,
    choose: Choose | None = None,
) -> list[Victim]:
    """Stop up to ``count`` workers, each owning an attempt still running once it is stopped.

    Every live worker not in ``taken`` is stopped first, and the owners are read
    only once no statement a stopped worker sent is still running on the server
    (``_await_quiet``), so no attempt can end while they are read. The workers
    that are not chosen are always continued, also when reading fails.

    No worker stays stopped longer than ``poll.quiet_bound`` (``freeze_window``),
    fixed at the first SIGSTOP: if the workers have not all stopped, the database
    is not quiet, or the owners are not read by then, everyone is continued and
    ``[]`` returned, to be tried again on a later poll (DEC-076). With ``freezes``,
    a freeze is logged and the next one waits until the workers have run at least
    as long as they were stopped (``FREEZE_REST`` at least): they are never stopped
    more than half the time, and a call whose answer arrived while it was stopped
    is read before the next freeze. Without ``choose`` the oldest running attempts are
    taken (d1); d5 passes one that keeps a stage's attempts and shuffles them, seeded.
    """
    if freezes is not None and time.monotonic() < freezes.not_before:
        return []
    live = [h for h in poll.fleet.workers if h.process.pid not in taken and h.running()]
    victims: list[Victim] = []
    entry: dict[str, Any] = {"quiet": False, "workers": len(live), "stopped_s": 0.0, "waits": []}
    started = time.monotonic()
    deadline = started + poll.quiet_bound
    if freezes is not None:
        freezes.started, freezes.deadline = started, deadline
    try:
        for handle in live:
            os.kill(handle.process.pid, signal.SIGSTOP)
        stopped = _wait_stopped(live, deadline)
        if stopped is None:
            return []  # tried again on a later poll
        entry["waits"] = _await_quiet(poll, deadline)
        if entry["waits"]:
            return []  # tried again on a later poll
        owners = [tuple(row) for row in poll.conn.execute(_RUNNING_ATTEMPTS, (poll.job_id,))]
        if time.monotonic() >= deadline:
            return []  # tried again on a later poll
        entry["quiet"] = True
        for attempt_id, worker_id, *task in owners if choose is None else choose(owners):
            pid = worker_pid(worker_id)
            chosen = {victim.pid for victim in victims}
            if pid in stopped and pid not in chosen and len(victims) < count:
                victims.append(Victim(pid, attempt_id, *task))
    except BaseException:
        victims = []
        raise
    finally:
        chosen = {victim.pid for victim in victims}
        for handle in live:
            if handle.process.pid not in chosen:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(handle.process.pid, signal.SIGCONT)
        ended = time.monotonic()
        entry["stopped_s"] = ended - started
        if freezes is not None:
            freezes.log.append(entry)
            freezes.not_before = ended + max(ended - started, FREEZE_REST)
    return victims


# --- drills ------------------------------------------------------------------------------


class Drill:
    """No injection; the base of every drill."""

    name = "none"

    def __init__(self) -> None:
        self.injected = False
        self.injections: list[dict[str, Any]] = []
        self.killed: set[int] = set()  # expected to exit by SIGKILL
        self.recorded: set[int] = set()  # their exit codes are recorded, not predicted
        self.freezes = Freezes()  # the freezes ``freeze_victims`` made for this drill

    def worker_url(self, url: str) -> str:
        return url

    def step(self, poll: Poll) -> None:
        """Called on every poll while the job runs; never blocks for long."""

    def pending(self) -> bool:
        """Whether an injection is still in force that the drill itself must undo.

        While it is, the wait does not end on a finished job (``wait_over``).
        """
        return False

    def release(self) -> None:
        """Undo any injection still in force, before the workers are stopped."""

    def close(self) -> None:
        """Release what the drill holds, after the workers are stopped."""

    def expected_exit(self, pid: int, code: int) -> int:
        if pid in self.recorded:
            return code
        if pid in self.killed:
            return -signal.SIGKILL
        return 0

    def checks(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> list[Check]:
        detail = {"injections": len(self.injections), "freezes_not_quiet": self.freezes.not_quiet}
        return [_check("injected", self.injected, detail)]

    def measured(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> dict[str, Any]:
        return {}


_VICTIM_ATTEMPT = (
    "SELECT a.state, a.revoked_reason, a.lease_expires_at, a.finished_at, a.task_id, "
    "a.attempt_number, (SELECT count(*) FROM provider_calls c WHERE c.attempt_id = a.id) "
    "FROM attempts a WHERE a.id = %s"
)
_NEXT_START = "SELECT started_at FROM attempts WHERE task_id = %s AND attempt_number = %s"
_CLOSURE = "SELECT closed_by, capture_tier FROM attempt_usage_closures WHERE attempt_id = %s"
_UNRESOLVED = (
    "SELECT count(*) FROM provider_calls c WHERE c.attempt_id = %s AND NOT EXISTS "
    "(SELECT 1 FROM provider_call_results r "
    "WHERE r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq)"
)
_LEDGER_ROWS = "SELECT count(*) FROM provider_calls WHERE attempt_id = %s"


def _captures(conn: Conn, job_id: uuid.UUID) -> dict[uuid.UUID, AttemptCapture]:
    """Each attempt's capture state, read as the usage report reads it."""
    with job_batch_snapshot(conn, job_id) as snapshot:
        assert snapshot is not None
        return {row.attempt_id: attempt_capture(row) for row in snapshot.attempt_usage()}


def _one(conn: Conn, query: str, *params: object) -> tuple[Any, ...]:
    row = conn.execute(query, params).fetchone()
    assert row is not None
    return tuple(row)


class KillDrill(Drill):
    """D1: SIGKILL ``victims`` workers, each holding a running attempt.

    With ``at_call_boundary``, a victim whose attempt has a provider call between
    its intent and its result is continued and chosen again on a later poll, so
    the kill never leaves an unanswered intent: recovery then closes the attempt
    ``complete`` and the usage report can read ``closed``. The count is read
    after ``freeze_victims`` has stopped every worker and waited for the server
    to go quiet, so it is final. Drill d1 keeps the default and kills mid-call too.
    """

    name = "d1"

    def __init__(
        self,
        victims: int,
        *,
        at_call_boundary: bool = False,
        expected_calls: Mapping[int, int] | None = None,
    ) -> None:
        """``expected_calls`` is the oracle's calls per invoice index
        (``expected_calls_by_item``). With it, the drill also checks that no task was
        lost and no call was duplicated; ``python -m benchmarks.drills d1`` passes it."""
        super().__init__()
        if victims < 1:
            msg = "d1 needs at least one victim"
            raise ValueError(msg)
        self.victims = victims
        self.at_call_boundary = at_call_boundary
        self.expected_calls = expected_calls

    def step(self, poll: Poll) -> None:
        if self.injected or not poll.reached():
            return
        taken = {entry["pid"] for entry in self.injections}
        wanted = self.victims - len(self.injections)
        for victim in freeze_victims(poll, wanted, taken, freezes=self.freezes):
            if self.at_call_boundary:
                if time.monotonic() >= self.freezes.deadline:  # no read past the freeze window
                    os.kill(victim.pid, signal.SIGCONT)
                    self.freezes.continued(time.monotonic())
                    continue
                try:
                    in_flight = _one(poll.conn, _UNRESOLVED, victim.attempt_id)[0]
                except BaseException:
                    with contextlib.suppress(ProcessLookupError):
                        os.kill(victim.pid, signal.SIGCONT)
                    raise
                if in_flight:  # a call is between its intent and its result: try again later
                    os.kill(victim.pid, signal.SIGCONT)
                    self.freezes.continued(time.monotonic())
                    continue
            os.kill(victim.pid, signal.SIGKILL)
            self.killed.add(victim.pid)
            handle = poll.fleet.handle(victim.pid)
            assert handle is not None
            deadline = time.monotonic() + STOP_BOUND
            while handle.running() and time.monotonic() < deadline:  # reaped: no write follows
                time.sleep(0.01)
            ledger_rows = _one(poll.conn, _LEDGER_ROWS, victim.attempt_id)[0]
            self.injections.append(
                {
                    "pid": victim.pid,
                    "attempt_id": str(victim.attempt_id),
                    "killed_at": _iso(poll.harness.clock()),
                    "ledger_rows_at_kill": ledger_rows,
                }
            )
        if len(self.injections) < self.victims:
            return  # the rest on a later poll
        self.injected = True

    def _victims(self, conn: Conn) -> list[dict[str, Any]]:
        found = []
        for entry in self.injections:
            attempt_id = uuid.UUID(entry["attempt_id"])
            state, reason, lease_end, finished, task_id, number, rows = _one(
                conn, _VICTIM_ATTEMPT, attempt_id
            )
            following = conn.execute(_NEXT_START, (task_id, number + 1)).fetchone()
            closure = conn.execute(_CLOSURE, (attempt_id,)).fetchone()
            unresolved = _one(conn, _UNRESOLVED, attempt_id)[0]
            found.append(
                {
                    **entry,
                    "state": state,
                    "revoked_reason": reason,
                    "lease_expires_at": lease_end,
                    "finished_at": finished,
                    "next_started_at": None if following is None else following[0],
                    "ledger_rows": rows,
                    "unresolved_calls": unresolved,
                    "closure": None if closure is None else tuple(closure),
                }
            )
        return found

    def checks(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> list[Check]:
        victims = self._victims(conn)
        captures = _captures(conn, job_id)
        revoked = [(v["state"], v["revoked_reason"]) for v in victims]
        closures = [v["closure"] for v in victims]
        read = [captures.get(uuid.UUID(v["attempt_id"])) for v in victims]
        wanted = [
            AttemptCapture.LOWER_BOUND if v["unresolved_calls"] else AttemptCapture.CLOSED
            for v in victims
        ]
        kept = [(v["ledger_rows_at_kill"], v["ledger_rows"]) for v in victims]
        return [
            *super().checks(conn, job_id, fleet),
            _check(
                "victims_revoked_lease_expired",
                bool(victims) and all(pair == ("revoked", "lease_expired") for pair in revoked),
                {"victims": revoked},
            ),
            _check(
                "victims_closed_by_recovery_t3",
                bool(victims) and all(c == ("recovery", "t3") for c in closures),
                {"closures": closures},
            ),
            _check(
                "victims_capture",
                read == wanted,
                {"read": [str(c) for c in read], "expected": [str(c) for c in wanted]},
            ),
            _check("victims_ledger_kept", all(a == b for a, b in kept), {"rows": kept}),
            *self._outcome_checks(conn, job_id),
        ]

    def _outcome_checks(self, conn: Conn, job_id: uuid.UUID) -> list[Check]:
        if self.expected_calls is None:
            return []
        lost = lost_tasks(conn, job_id)
        duplicates = duplicate_calls(_succeeded_calls(conn, job_id), self.expected_calls)
        return [
            _check("no_lost_tasks", lost == 0, {"lost_tasks": lost}),
            _check("no_duplicate_calls", duplicates == 0, {"duplicate_calls": duplicates}),
        ]

    def measured(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> dict[str, Any]:
        victims = self._victims(conn)
        revocation = [
            _seconds(v["finished_at"] - v["lease_expires_at"])
            for v in victims
            if v["state"] == "revoked"
        ]
        recovery = [
            _seconds(v["next_started_at"] - v["lease_expires_at"])
            for v in victims
            if v["next_started_at"] is not None
        ]
        from_kill = [
            _seconds(v["next_started_at"] - datetime.fromisoformat(v["killed_at"]))
            for v in victims
            if v["next_started_at"] is not None and v["killed_at"] is not None
        ]
        return {
            "victims": [
                {
                    "attempt_id": v["attempt_id"],
                    "killed_at": v["killed_at"],
                    "lease_expires_at": _iso(v["lease_expires_at"]),
                    "revoked_at": _iso(v["finished_at"]),
                    "next_started_at": _iso(v["next_started_at"]),
                    "unresolved_calls": v["unresolved_calls"],
                }
                for v in victims
            ],
            "revocation_after_lease_s": metrics.percentiles(
                [s for s in revocation if s is not None]
            ),
            "recovery_delay_s": metrics.percentiles([s for s in recovery if s is not None]),
            "recovery_delay_formula": (
                "next attempt's started_at - revoked attempt's lease_expires_at"
            ),
            "recovery_from_kill_s": metrics.percentiles([s for s in from_kill if s is not None]),
            "recovery_from_kill_formula": (
                "next attempt's started_at - the kill (clock_timestamp() read just before it)"
            ),
            "lost_tasks": lost_tasks(conn, job_id),
            "duplicate_calls": (
                None
                if self.expected_calls is None
                else duplicate_calls(_succeeded_calls(conn, job_id), self.expected_calls)
            ),
            "repeated_calls_after_recovery": _count_one(conn, _REPEATED_CALLS, job_id),
            "calls_formula": (
                "duplicate: calls beyond the oracle's per invoice in succeeded attempts; "
                "repeated: calls of attempts that did not succeed, in tasks that succeeded"
            ),
        }


_LOST_TASKS = "SELECT count(*) FROM tasks WHERE job_id = %s AND state <> 'succeeded'"
_SUCCEEDED_CALLS = (
    "SELECT c.item_index, count(*) FROM provider_calls c JOIN attempts a ON a.id = c.attempt_id "
    "WHERE c.job_id = %s AND a.state = 'succeeded' AND c.item_index IS NOT NULL GROUP BY 1"
)
_REPEATED_CALLS = (
    "SELECT count(*) FROM provider_calls c JOIN attempts a ON a.id = c.attempt_id "
    "JOIN tasks t ON t.id = a.task_id "
    "WHERE c.job_id = %s AND a.state <> 'succeeded' AND t.state = 'succeeded'"
)


def _count_one(conn: Conn, query: str, *params: object) -> int:
    return int(_one(conn, query, *params)[0])


def lost_tasks(conn: Conn, job_id: uuid.UUID) -> int:
    """Tasks of the job that did not succeed (d1 expects every task to)."""
    return _count_one(conn, _LOST_TASKS, job_id)


def _succeeded_calls(conn: Conn, job_id: uuid.UUID) -> list[tuple[int, int]]:
    return [(int(index), int(count)) for index, count in conn.execute(_SUCCEEDED_CALLS, (job_id,))]


def duplicate_calls(calls: Sequence[tuple[int, int]], expected: Mapping[int, int]) -> int:
    """Calls beyond the oracle's, summed over invoices: ``(item_index, calls)`` rows of the
    attempts that succeeded against ``item_index -> expected calls``."""
    return sum(max(count - expected.get(index, 0), 0) for index, count in calls)


def expected_calls_by_item(count: int, batch_size: int, cap: int) -> dict[int, int]:
    """The oracle's provider calls per invoice index, by ``expected_outcome``'s rule: one
    for each ambiguous invoice, while its batch's per-attempt cap leaves a call."""
    calls: dict[int, int] = {}
    for start in range(0, count, batch_size):
        remaining = cap
        for index in range(start, min(start + batch_size, count)):
            if kind_of(index) is Kind.AMBIGUOUS and remaining >= 1:
                remaining -= 1
                calls[index] = 1
    return calls


# d6: the running attempts holding an unresolved rung-1 intent (migration 0010).
_HELD_RUNG1 = (
    "SELECT a.id, a.worker_id FROM provider_calls c "
    "JOIN attempts a ON a.id = c.attempt_id JOIN tasks t ON t.id = a.task_id "
    "WHERE t.job_id = %s AND a.state = 'running' AND c.rung = 1 AND NOT EXISTS "
    "(SELECT 1 FROM provider_call_results r "
    "WHERE r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq) "
    "ORDER BY c.recorded_at, a.id"
)
_UNRESOLVED_CALLS = (
    "SELECT c.rung, c.escalation_trigger, c.escalated_from_seq, c.item_index "
    "FROM provider_calls c WHERE c.attempt_id = %s AND NOT EXISTS "
    "(SELECT 1 FROM provider_call_results r "
    "WHERE r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq) ORDER BY c.call_seq"
)
_ITEM_CALLS = (
    "SELECT c.rung, r.outcome FROM attempts a "
    "JOIN provider_calls c ON c.attempt_id = a.id "
    "LEFT JOIN provider_call_results r ON r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq "
    "WHERE a.task_id = %s AND a.attempt_number = %s AND c.item_index = %s ORDER BY c.call_seq"
)
_NEXT_STATE = "SELECT state FROM attempts WHERE task_id = %s AND attempt_number = %s"
# Whether the job's hold was claimed inside the victim's unresolved rung-1 call: after its
# intent was recorded (the claim is made in the call, after the intent commits).
_HOLD_IN_VICTIM_CALL = (
    f"SELECT f.faulted_at >= c.recorded_at FROM {FAULT_TABLE} f, provider_calls c "
    "WHERE f.raw = %s AND c.attempt_id = %s AND c.rung = 1 AND NOT EXISTS "
    "(SELECT 1 FROM provider_call_results r "
    "WHERE r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq)"
)
RELEASE_DEADLINE = 30.0  # seconds without a held call before d6 releases and gives up
CLIMB_CALL_TIMEOUT = "PT60S"  # far above any hold: the held call never times out first


def exceeded_routes(budget: CallBudgetCheck) -> list[str | None]:
    """The routes of a policy budget check over their bound; ``None`` is the whole job."""
    over: list[str | None] = [
        r.route_id for r in budget.routes if r.verdict is BudgetVerdict.EXCEEDED
    ]
    if budget.verdict is BudgetVerdict.EXCEEDED:
        over.append(None)
    return over


class RungKillDrill(KillDrill):
    """d6: SIGKILL the worker whose attempt holds the job's one rung-1 call in flight.

    The fault worker holds the job's first rung-1 call (``benchmarks.faults``) until
    the release row exists, so the intent is recorded and its result is not when the
    worker dies. The drill writes the release row after the kill and the reaping, at
    ``deadline`` if no held call has appeared (then ``injected`` fails), and in
    ``release`` before the workers stop. ``climbs`` is the number of marked items.
    """

    name = "d6"

    def __init__(
        self,
        url: str,
        climbs: int,
        *,
        expected_calls: Mapping[int, int],
        deadline: float = RELEASE_DEADLINE,
    ) -> None:
        super().__init__(1, expected_calls=expected_calls)
        self.url = url
        self.climbs = climbs
        self.deadline = deadline
        self.began: float | None = None
        self.gave_up = False

    def step(self, poll: Poll) -> None:
        if self.injected or self.gave_up:
            return
        now = time.monotonic()
        if self.began is None:
            self.began = now
        held = poll.conn.execute(_HELD_RUNG1, (poll.job_id,)).fetchone()
        pid = None if held is None else worker_pid(str(held[1]))
        handle = None if pid is None else poll.fleet.handle(pid)
        if handle is None or held is None:
            if now - self.began >= self.deadline:  # no held call: fail on injected, no hang
                self.gave_up = True
                release_hold(poll.conn)
            return
        os.kill(handle.process.pid, signal.SIGKILL)
        self.killed.add(handle.process.pid)
        bound = time.monotonic() + STOP_BOUND
        while handle.running() and time.monotonic() < bound:  # reaped: no write follows
            time.sleep(0.01)
        attempt_id = held[0]
        self.injections.append(
            {
                "pid": handle.process.pid,
                "attempt_id": str(attempt_id),
                "killed_at": _iso(poll.harness.clock()),
                "ledger_rows_at_kill": _one(poll.conn, _LEDGER_ROWS, attempt_id)[0],
            }
        )
        self.injected = True
        release_hold(poll.conn)

    def release(self) -> None:
        with psycopg.connect(self.url, autocommit=True, connect_timeout=5) as conn:
            release_hold(conn)

    def checks(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> list[Check]:
        return [*super().checks(conn, job_id, fleet), *self._rung_checks(conn, job_id)]

    def _rung_checks(self, conn: Conn, job_id: uuid.UUID) -> list[Check]:
        victims = self._victims(conn)
        if len(victims) != 1:
            return [_check("victim_one_unresolved_rung1", False, {"victims": len(victims)})]
        attempt_id = uuid.UUID(victims[0]["attempt_id"])
        unresolved = [tuple(row) for row in conn.execute(_UNRESOLVED_CALLS, (attempt_id,))]
        one_rung1 = (
            len(unresolved) == 1
            and unresolved[0][:2] == (1, "reply_unusable")
            and unresolved[0][2] is not None
        )
        captures = _captures(conn, job_id)
        task_id, number = _one(conn, _VICTIM_ATTEMPT, attempt_id)[4:6]
        item = unresolved[0][3] if unresolved else None
        reread = [tuple(row) for row in conn.execute(_ITEM_CALLS, (task_id, number + 1, item))]
        following = conn.execute(_NEXT_STATE, (task_id, number + 1)).fetchone()
        in_call = [row[0] for row in conn.execute(_HOLD_IN_VICTIM_CALL, (HOLD_KEY, attempt_id))]
        read = read_job_route_budget(conn, job_id, cap=DEFAULT_CAP)
        assert read is not None
        _, routes, budget = read
        over = exceeded_routes(budget)
        by_rung = dict(routes.by_rung or {})
        escalations = dict(routes.escalations or {})
        return [
            _check("victim_one_unresolved_rung1", one_rung1, {"unresolved": unresolved}),
            # Killed in the held call, not by chance in another rung-1 call's flight.
            _check("victim_held_the_hold", in_call == [True], {"hold_in_call": in_call}),
            _check(
                "victim_lower_bound",
                captures.get(attempt_id) is AttemptCapture.LOWER_BOUND,
                {"capture": str(captures.get(attempt_id))},
            ),
            _check(
                "retry_rereads",
                reread == [(None, "answered"), (1, "answered")]
                and following is not None
                and following[0] == "succeeded",
                {"calls": reread, "state": None if following is None else following[0]},
            ),
            _check(
                "routes_within_bound",
                not over,
                {"exceeded": over},
            ),
            _check(
                "report_counts_climbs",
                escalations == {"reply_unusable": self.climbs + 1}
                and 1 in by_rung
                and by_rung[1].unresolved == 1,
                {
                    "escalations": escalations,
                    "rung1_unresolved": by_rung[1].unresolved if 1 in by_rung else None,
                },
            ),
        ]


class FreezeDrill(Drill):
    """D2: SIGSTOP one busy worker for ``seconds``, then SIGCONT it."""

    name = "d2"

    def __init__(self, seconds: float) -> None:
        super().__init__()
        self.seconds = seconds
        self.victim: Victim | None = None
        self.frozen_at = 0.0
        self.thaw_at = 0.0
        self.thawed = False

    def step(self, poll: Poll) -> None:
        if self.victim is None:
            if poll.reached():
                victims = freeze_victims(poll, 1, set(), freezes=self.freezes)
                self.victim = victims[0] if victims else None
                if self.victim is not None:
                    self.recorded.add(self.victim.pid)
                    self.frozen_at = time.monotonic()
                    self.thaw_at = self.frozen_at + self.seconds
                    self.injections.append(
                        {
                            "pid": self.victim.pid,
                            "attempt_id": str(self.victim.attempt_id),
                            "frozen_at": _iso(poll.harness.clock()),
                            "seconds": self.seconds,
                        }
                    )
        elif not self.thawed and time.monotonic() >= self.thaw_at:
            self._thaw("drill")
            self.injections[-1]["thawed_at"] = _iso(poll.harness.clock())
            self.injected = True  # frozen for the planned time, and thawed by the drill

    def pending(self) -> bool:
        return self.victim is not None and not self.thawed

    def release(self) -> None:
        """Continue a victim still frozen. A thaw here is cleanup: the drill is not injected."""
        if self.victim is not None and not self.thawed:
            self._thaw("cleanup")
            self.injections[-1]["thawed_at"] = None  # the database clock is not read here

    def _thaw(self, by: str) -> None:
        assert self.victim is not None
        os.kill(self.victim.pid, signal.SIGCONT)
        self.thawed = True
        self.injections[-1] |= {
            "frozen_s": time.monotonic() - self.frozen_at,
            "thawed_by": by,
        }

    def _attempt(self, conn: Conn) -> tuple[Any, ...] | None:
        if self.victim is None:
            return None
        return _one(conn, _VICTIM_ATTEMPT, self.victim.attempt_id)

    def checks(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> list[Check]:
        checks = super().checks(conn, job_id, fleet)
        attempt = self._attempt(conn)
        if attempt is None:
            return [*checks, _check("stale_completion_not_recorded", False, "no victim")]
        state, _, _, _, task_id, number, _ = attempt
        succeeded = conn.execute(
            "SELECT attempt_number FROM attempts WHERE task_id = %s AND state = 'succeeded'",
            (task_id,),
        ).fetchall()
        numbers = [row[0] for row in succeeded]
        passed = state == "succeeded" or (
            state == "revoked" and len(numbers) == 1 and numbers[0] > number
        )
        detail = {"state": state, "attempt_number": number, "succeeded_attempts": numbers}
        return [*checks, _check("stale_completion_not_recorded", passed, detail)]

    def measured(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> dict[str, Any]:
        attempt = self._attempt(conn)
        if attempt is None or self.victim is None:
            return {}
        state, reason, lease_end, finished, _, _, _ = attempt
        handle = fleet.handle(self.victim.pid)
        code = None if handle is None or handle.exited is None else handle.exited["exit_code"]
        known = {int(member) for member in ExitCode}
        return {
            "outcome": state,
            "revoked_reason": reason,
            "revocation_after_lease_s": (
                _seconds(finished - lease_end) if state == "revoked" else None
            ),
            "victim_exit_code": code,
            "victim_exit": ExitCode(code).name if code in known else None,
        }


class OutageDrill(Drill):
    """D3a: the workers' connections go through a proxy that refuses everything for a while."""

    name = "d3a"

    def __init__(self, url: str, seconds: float = OUTAGE_SECONDS) -> None:
        super().__init__()
        self.proxy = PgProxy(url)
        self.seconds = seconds
        self.until: float | None = None
        self.started_at: datetime | None = None
        self.ended_at: datetime | None = None

    def worker_url(self, url: str) -> str:
        return self.proxy.url(url)

    def step(self, poll: Poll) -> None:
        if self.until is None:
            if poll.reached():
                self.started_at = poll.harness.clock()
                self.proxy.refuse()
                self.until = time.monotonic() + self.seconds
        elif not self.injected and time.monotonic() >= self.until:
            self.proxy.accept()
            self.ended_at = poll.harness.clock()
            self.injected = True
            self.injections.append(
                {"started_at": _iso(self.started_at), "ended_at": _iso(self.ended_at)}
            )

    def release(self) -> None:
        self.proxy.accept()

    def close(self) -> None:
        self.proxy.close()

    def expected_exit(self, pid: int, code: int) -> int:
        return code  # recorded, not predicted

    def measured(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> dict[str, Any]:
        return {"next_completion_after_outage_s": _next_completion(conn, job_id, self.ended_at)}


def _next_completion(conn: Conn, job_id: uuid.UUID, after: datetime | None) -> float | None:
    if after is None:
        return None
    row = conn.execute(
        "SELECT min(a.finished_at) FROM attempts a JOIN tasks t ON t.id = a.task_id "
        "WHERE t.job_id = %s AND a.state = 'succeeded' AND a.finished_at >= %s",
        (job_id, after),
    ).fetchone()
    return None if row is None or row[0] is None else _seconds(row[0] - after)


class RestartRefusedError(RuntimeError):
    """D3b was not explicitly allowed on the dedicated project."""


def check_restart_allowed(allow: bool, environ: Mapping[str, str]) -> None:
    """Refuse D3b unless ``--allow-db-restart`` and ``COMPOSE_PROJECT_NAME=orqestra-bench``."""
    if not allow:
        msg = "d3b restarts the database server; it needs --allow-db-restart"
        raise RestartRefusedError(msg)
    if environ.get("COMPOSE_PROJECT_NAME") != BENCH_PROJECT:
        msg = (
            f"d3b runs only on the dedicated Compose project: COMPOSE_PROJECT_NAME={BENCH_PROJECT}"
        )
        raise RestartRefusedError(msg)


_IDENTITY_LINE = "Database system identifier:"


def check_restart_target(conn: Conn) -> None:
    """Refuse D3b unless the ``orqestra-bench`` container is the server ``conn`` reached.

    Both sides report the cluster's ``system_identifier``: the server through
    ``pg_control_system()``, the container through ``pg_controldata``. Called
    before any run schema is created, so nothing is restarted on a mismatch.
    """
    row = conn.execute("SELECT system_identifier FROM pg_control_system()").fetchone()
    reached = "" if row is None else str(row[0])
    try:
        shown = subprocess.run(  # a fixed command
            IDENTITY_COMMAND, cwd=ROOT, capture_output=True, text=True, check=True, timeout=60
        ).stdout
    except (OSError, subprocess.SubprocessError):
        msg = f"d3b could not read the identity of the {BENCH_PROJECT} container"
        raise RestartRefusedError(msg) from None
    container = next(
        (
            line.removeprefix(_IDENTITY_LINE).strip()
            for line in shown.splitlines()
            if line.startswith(_IDENTITY_LINE)
        ),
        "",
    )
    if not container or container != reached:
        msg = (
            f"d3b restarts only the {BENCH_PROJECT} container, which is not the server "
            f"{BENCH_DATABASE_URL_ENV} reaches"
        )
        raise RestartRefusedError(msg)


class RestartDrill(Drill):
    """D3b: restart the dedicated project's server once, if ``check_restart_allowed`` passed.

    The restart counts as injected only if the server's ``pg_postmaster_start_time()``
    moved forward across it; a command that restarted nothing, or restarted another
    server, leaves the drill uninjected, so its record is not complete.
    """

    name = "d3b"

    def __init__(self, command: Sequence[str] = RESTART_COMMAND) -> None:
        super().__init__()
        self.command = tuple(command)
        self.attempted = False
        self.ended_at: datetime | None = None

    def step(self, poll: Poll) -> None:
        if self.attempted or not poll.reached():
            return
        self.attempted = True
        started_at = poll.harness.clock()
        server_before = poll.harness.server_started()
        began = time.monotonic()
        subprocess.run(self.command, cwd=ROOT, check=True, timeout=300)  # fixed, or a test stub
        poll.harness.reconnect()
        downtime = time.monotonic() - began
        server_after = poll.harness.server_started()
        self.ended_at = poll.harness.clock()
        restarted = server_after > server_before
        self.injected = restarted
        self.injections.append(
            {
                "started_at": _iso(started_at),
                "ended_at": _iso(self.ended_at),
                "restart_to_reconnect_s": downtime,
                "server_started_before": _iso(server_before),
                "server_started_after": _iso(server_after),
                "restarted": restarted,
            }
        )

    def expected_exit(self, pid: int, code: int) -> int:
        return code  # recorded, not predicted

    def measured(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> dict[str, Any]:
        return {"next_completion_after_restart_s": _next_completion(conn, job_id, self.ended_at)}


_ATTEMPTS_OF = (
    "SELECT a.attempt_number, a.state, a.failure_kind, a.error_message, a.started_at, "
    "a.finished_at, a.id FROM attempts a JOIN tasks t ON t.id = a.task_id "
    "WHERE t.job_id = %s AND t.task_key = %s ORDER BY a.attempt_number"
)
_TASK_OF = "SELECT id, available_at FROM tasks WHERE job_id = %s AND task_key = %s"


def _attempts(conn: Conn, job_id: uuid.UUID, key: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in conn.execute(_ATTEMPTS_OF, (job_id, key))]


class PayloadDrill(Drill):
    """D4, payload job: one extra task whose payload is not a batch."""

    name = "d4-payload"

    def __init__(self, expected: Expected) -> None:
        super().__init__()
        self.expected = expected
        self.injected = True  # the poison is in the submission itself

    def checks(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> list[Check]:
        attempts = _attempts(conn, job_id, f"{POISON_KEY_PREFIX}-0")
        seen = [(row[1], row[2], row[3]) for row in attempts]
        return [
            *super().checks(conn, job_id, fleet),
            _check(
                "poison_payload_fails_once",
                seen == [("failed", "permanent", BATCH_PAYLOAD_INVALID)],
                {"attempts": seen},
            ),
            _check("malformed_items_present", self.expected.malformed > 0, self.expected.malformed),
        ]


@dataclass(frozen=True, slots=True)
class Poison:
    always_key: str
    always_raw: str
    once_key: str
    once_raw: str
    once_calls: int  # the oracle's calls for the fail-once batch


class RetryDrill(Drill):
    """D4, retry job: an always-failing and a fail-once provider answer in two batches."""

    name = "d4-retry"

    def __init__(self, expected: Expected, poison: Poison, policy: RetryPolicy) -> None:
        super().__init__()
        self.expected = expected
        self.poison = poison
        self.policy = policy
        self.injected = True

    def _ordering(self, conn: Conn, job_id: uuid.UUID, key: str) -> dict[str, Any]:
        """Each retry's start against stored values: the earlier end plus its delay, and
        the task's stored ``available_at`` for the last attempt (a failure keeps it)."""
        task_id, available_at = _one(conn, _TASK_OF, job_id, key)
        attempts = _attempts(conn, job_id, key)
        violations = []
        for earlier, later in itertools.pairwise(attempts):
            floor = earlier[5] + retry_delay(self.policy, task_id, earlier[0])
            if later[4] < floor:
                violations.append({"attempt": later[0], "started_at": _iso(later[4])})
        last_ok = len(attempts) < 2 or attempts[-1][4] >= available_at
        return {
            "violations": violations,
            "last_after_available_at": last_ok,
            "starts_after_available_at_s": (
                _seconds(attempts[-1][4] - available_at) if len(attempts) >= 2 else None
            ),
        }

    def checks(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> list[Check]:
        poison = self.poison
        always = _attempts(conn, job_id, poison.always_key)
        once = _attempts(conn, job_id, poison.once_key)
        faults = conn.execute("SELECT raw FROM bench_provider_faults").fetchall()
        once_calls = (
            _one(conn, _LEDGER_ROWS, once[-1][6])[0]
            if once and once[-1][1] == "succeeded"
            else None
        )
        orders = {
            key: self._ordering(conn, job_id, key) for key in (poison.always_key, poison.once_key)
        }
        return [
            *super().checks(conn, job_id, fleet),
            _check(
                "always_fails_after_max_attempts",
                [(row[1], row[2]) for row in always] == [("failed", "transient")] * MAX_ATTEMPTS,
                {"attempts": [(row[1], row[2]) for row in always]},
            ),
            _check(
                "once_succeeds_on_second_attempt",
                [(row[1], row[2]) for row in once]
                == [("failed", "transient"), ("succeeded", None)],
                {"attempts": [(row[1], row[2]) for row in once]},
            ),
            _check(
                "once_faults_once_across_processes",
                [row[0] for row in faults] == [poison.once_raw],
                {"fault_rows": len(faults)},
            ),
            _check(
                "once_succeeded_attempt_calls",
                once_calls == poison.once_calls,
                {"calls": once_calls, "oracle": poison.once_calls},
            ),
            _check(
                "no_attempt_before_available_at",
                all(not o["violations"] and o["last_after_available_at"] for o in orders.values()),
                orders,
            ),
            _check("malformed_items_present", self.expected.malformed > 0, self.expected.malformed),
        ]

    def measured(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> dict[str, Any]:
        return {
            key: {
                "attempts": len(_attempts(conn, job_id, key)),
                **self._ordering(conn, job_id, key),
            }
            for key in (self.poison.always_key, self.poison.once_key)
        }


# --- workloads ---------------------------------------------------------------------------


def _submit_with_policy(
    url: str, kind: str, tasks: list[dict[str, JsonValue]], policy: RoutingPolicy
) -> tuple[uuid.UUID, dict[str, Any]]:
    """Submit ``tasks`` with ``policy`` through ``submit_job``; the job id and the figures.

    Each task carries its ``task_key``, ``payload`` and ``max_attempts``, as the task file
    ``submit`` writes does.
    """
    specs = tuple(
        TaskSpec(str(task["task_key"]), task["payload"], cast(int, task["max_attempts"]))
        for task in tasks
    )
    began = time.monotonic()
    with psycopg.connect(url, autocommit=True) as conn:
        job = submit_job(conn, JobSubmission(kind, specs, routing_policy=policy)).job
    figures = {"seconds": time.monotonic() - began, "tasks": len(tasks), "file_bytes": 0}
    return job.id, figures


@dataclass(frozen=True, slots=True)
class DrillWorkload:
    """What a drill submits. ``expected`` is the invoice mix's oracle; an extract drill
    (``d1 --workload extract``) has ``documents`` instead."""

    tasks: list[dict[str, JsonValue]]
    expected: Expected | None
    status: JobStatus = JobStatus.SUCCEEDED
    failed: tuple[str, ...] = ()
    documents: list[Document] | None = None
    staged: StagedForm | None = None  # d5: submitted in the stages form; ``tasks`` is empty
    # Submitted with this routing policy (DEC-085), through submit_job: the CLI needs the
    # operator's fleet file for a policy (G4), which describes no drill's workers.
    routing_policy: RoutingPolicy | None = None

    @property
    def widths(self) -> tuple[int, ...]:
        """A staged workload's planned task count of every stage, stage 0 first."""
        if self.staged is None:
            msg = "only a staged workload has stages"
            raise ValueError(msg)
        parts = math.ceil(len(self.staged.items) / self.staged.batch_size)
        return planned_widths(parts, self.staged.fan_in)

    @property
    def task_count(self) -> int:
        return len(self.tasks) if self.staged is None else sum(self.widths)

    @property
    def oracle(self) -> Expected:
        """The invoice mix's oracle; only a mix workload has one."""
        if self.expected is None:
            msg = "an extract workload has no invoice oracle"
            raise ValueError(msg)
        return self.expected

    @property
    def items(self) -> int:
        if self.staged is not None:
            return len(self.staged.items)
        return len(self.documents) if self.documents is not None else self.oracle.invoices


def extract_workload(cell: Cell) -> DrillWorkload:
    """The extraction workload's tasks for ``cell``: the extraction documents, one call each."""
    built = build_workload(cell)
    assert built.documents is not None
    return DrillWorkload(built.tasks, None, documents=built.documents)


def standard_workload(invoices: Sequence[JsonValue], batch: int) -> DrillWorkload:
    return DrillWorkload(
        build_tasks(invoices, batch, MAX_ATTEMPTS), expected_outcome(invoices, batch, DEFAULT_CAP)
    )


def payload_workload(invoices: Sequence[JsonValue], batch: int) -> DrillWorkload:
    """The whole partition plus ``poison-0``, whose payload is not a batch."""
    tasks = build_tasks(invoices, batch, MAX_ATTEMPTS, invalid_payload_tasks=1)
    expected = expected_outcome(invoices, batch, DEFAULT_CAP, invalid_payload_tasks=1)
    return DrillWorkload(tasks, expected, JobStatus.FAILED, (f"{POISON_KEY_PREFIX}-0",))


def _first_ambiguous(batch_index: int, batch: int, count: int) -> int:
    for index in range(batch_index * batch, min((batch_index + 1) * batch, count)):
        if kind_of(index) is Kind.AMBIGUOUS:
            return index
    msg = f"batch {batch_index} has no ambiguous invoice; use a batch size of at least 20"
    raise ValueError(msg)


def _line_total(invoice: JsonValue) -> int:
    assert isinstance(invoice, dict)
    assert isinstance(invoice["lines"], list)
    total = 0
    for line in invoice["lines"]:
        assert isinstance(line, dict)
        total += cast(int, line["quantity"]) * cast(int, line["unit_amount"])
    return total


def retry_workload(invoices: Sequence[JsonValue], batch: int) -> tuple[DrillWorkload, Poison]:
    """Batch 1 holds an always-failing total and batch 2 a fail-once total."""
    if -(-len(invoices) // batch) < 3:
        msg = "the retry job needs at least three batches"
        raise ValueError(msg)
    poisoned = copy.deepcopy(list(invoices))
    raws = {}
    for batch_index, fault in ((1, Fault.ALWAYS), (2, Fault.ONCE)):
        index = _first_ambiguous(batch_index, batch, len(poisoned))
        invoice = poisoned[index]
        assert isinstance(invoice, dict)
        invoice["total"] = raws[fault] = poison_total(_line_total(invoice), fault)
    tasks = build_tasks(poisoned, batch, MAX_ATTEMPTS)
    expected = expected_outcome(poisoned, batch, DEFAULT_CAP, failed_batches=frozenset({1}))
    start = 2 * batch
    ambiguous = sum(
        kind_of(index) is Kind.AMBIGUOUS
        for index in range(start, min(start + batch, len(poisoned)))
    )
    poison = Poison(
        always_key=str(tasks[1]["task_key"]),
        always_raw=raws[Fault.ALWAYS],
        once_key=str(tasks[2]["task_key"]),
        once_raw=raws[Fault.ONCE],
        once_calls=min(ambiguous, DEFAULT_CAP),
    )
    workload = DrillWorkload(tasks, expected, JobStatus.FAILED, (poison.always_key,))
    return workload, poison


CLIMB_ROUTES = ("route-a", "route-b")
CLIMB_POLICY = parse_policy(
    {
        "version": 2,
        "routes": [
            {"route_id": route, "timeout_s": 60, "max_calls_per_attempt": DEFAULT_CAP}
            for route in CLIMB_ROUTES
        ],
        "ladder": list(CLIMB_ROUTES),
        "escalate_on": ["reply_unusable"],
        "agreement_triggers": [],
        "second_read_on_rung0": False,
        "max_calls_per_attempt": DEFAULT_CAP,
        "retries_per_call": 0,
    },
    ladders=True,
)
CLIMB_COMMAND = (
    sys.executable,
    "-m",
    "benchmarks.faults",
    "--cap",
    str(DEFAULT_CAP),
    "--call-timeout",
    CLIMB_CALL_TIMEOUT,
    *(flag for route in CLIMB_ROUTES for flag in ("--route", route)),
)


def climb_workload(
    invoices: Sequence[JsonValue], batch: int, climbs: int = 2
) -> tuple[DrillWorkload, dict[int, int]]:
    """d6's job: the first ambiguous total of the first ``climbs`` batches climb-marked.

    Each marked item's succeeded attempt reads it twice, rung 0 then rung 1, with one
    token per character of the raw string each time; the oracle and the expected calls
    per item count both. Submitted with ``CLIMB_POLICY``.
    """
    if climbs < 1 or -(-len(invoices) // batch) < climbs + 1:
        msg = "d6 needs a climb and one more batch than it marks"
        raise ValueError(msg)
    marked = copy.deepcopy(list(invoices))
    indexes = [_first_ambiguous(batch_index, batch, len(marked)) for batch_index in range(climbs)]
    raws = []
    for index in indexes:
        invoice = marked[index]
        assert isinstance(invoice, dict)
        invoice["total"] = poison_total(_line_total(invoice), Fault.CLIMB)
        raws.append(str(invoice["total"]))
    expected = expected_outcome(marked, batch, DEFAULT_CAP)
    expected = dataclasses.replace(
        expected,
        calls=expected.calls + climbs,
        tokens=expected.tokens + sum(len(raw) for raw in raws),
    )
    calls = expected_calls_by_item(len(marked), batch, DEFAULT_CAP)
    for index in indexes:
        calls[index] = calls.get(index, 0) + 1
    tasks = build_tasks(marked, batch, MAX_ATTEMPTS)
    return DrillWorkload(tasks, expected, routing_policy=CLIMB_POLICY), calls


def climb_worker_settings() -> Mapping[str, str]:
    """``BENCH_WORKER_SETTINGS`` with an execution timeout that fits d6's long call timeout."""
    return provider_worker_settings(BENCH_WORKER_SETTINGS, DEFAULT_CAP, CLIMB_CALL_TIMEOUT)


def retry_policy(worker_settings: Mapping[str, str]) -> RetryPolicy:
    """The retry policy the workers record requeues with: their validated settings' own."""
    return bench_settings(worker_settings).retry_policy


# --- one drill run -----------------------------------------------------------------------


def _started(handle: WorkerHandle) -> bool:
    for line in handle.log_path.read_bytes().splitlines():
        if line.startswith(b"{"):
            try:
                if json.loads(line).get("event") == "worker_started":
                    return True
            except ValueError:
                continue
    return False


def _await_started(fleet: DrillFleet, bound: float = STARTUP_TIMEOUT) -> None:
    """Wait, up to ``bound`` seconds, until every running worker has logged ``worker_started``.

    A worker stopped before it has installed its signal handlers dies by the
    signal's default action (exit -15), not by a controlled stop (exit 0); a
    replacement started near the end of a job would otherwise be stopped so.
    """
    deadline = time.monotonic() + bound
    while time.monotonic() < deadline:
        if all(_started(handle) for handle in fleet.workers if handle.running()):
            return
        time.sleep(0.05)


def _supervise(fleet: DrillFleet, seen: set[int], due: list[float], exits: list[Any]) -> None:
    """Record each worker that exited and replace it ``RESTART_DELAY`` seconds later."""
    for handle in list(fleet.workers):
        pid = handle.process.pid
        if pid not in seen and not handle.running():
            seen.add(pid)
            assert handle.exited is not None
            exits.append({"pid": pid, "exit_code": handle.exited["exit_code"]})
            due.append(time.monotonic() + RESTART_DELAY)
    current = time.monotonic()
    for when in [when for when in due if when <= current]:
        due.remove(when)
        fleet.start()


def wait_over(counts: Mapping[TaskState, int], drill: Drill) -> bool:
    """Whether the drill's wait ends: the job has finished and no injection is pending.

    A drill's own step must undo its injection (D2 thaws its victim), so a job that
    finishes first does not end the wait while the drill is still pending.
    """
    return sum(counts[state] for state in UNFINISHED) == 0 and not drill.pending()


def run_drill(
    url: str,
    cell: Cell,
    drill: Drill,
    workload: DrillWorkload,
    *,
    command: Sequence[str] | None = None,
    worker_settings: Mapping[str, str] = BENCH_WORKER_SETTINGS,
    raw_dir: Path,
    stop_after: float,
    run_id: str | None = None,
    note: str = "",
    provider: ProviderChoice = DOUBLE,
    call_timeout: str = DEFAULT_CALL_TIMEOUT,
    prices: extract.Prices | None = None,
) -> dict[str, Any]:
    """Run ``drill`` against the migrated schema ``url``; its format 1 result record.

    ``provider`` is the double unless ``d1`` was given ``--provider openrouter``:
    then the drill's call counter is created in ``raw_dir`` before any worker
    starts, and the workers' execution timeout fits ``call_timeout``
    (``run.provider_worker_settings``). An ``extract`` cell (``d1`` only, on
    OpenRouter, with ``prices``) runs the extraction workload: its per-attempt cap is
    its batch, its gate adds the extraction checks and its record the ``extraction``
    block.
    """
    _refuse_drill(cell, drill, workload, command, provider, prices, call_timeout)
    run_id = run_id or uuid.uuid4().hex[:12]
    setup = _drill_setup(
        url, cell, drill, command, worker_settings, raw_dir, provider, call_timeout
    )
    run = _run_drill_fleet(url, cell, drill, workload, setup, raw_dir, stop_after, note)
    try:
        outcome = _drill_outcome(run.harness.conn, cell, drill, workload, setup, run, prices)
    finally:
        run.harness.close()
    record = _drill_record(
        run_id, cell, drill, workload, setup, run, outcome, stop_after, call_timeout
    )
    validate_result({**record, "environment": {**run.record_environment, "dirty_allowed": True}})
    return record


def _refuse_drill(
    cell: Cell,
    drill: Drill,
    workload: DrillWorkload,
    command: Sequence[str] | None,
    provider: ProviderChoice,
    prices: extract.Prices | None,
    call_timeout: str,
) -> None:
    """Raise ``ValueError`` if ``run_drill`` cannot run ``drill`` on ``cell`` as given."""
    extracting = cell.profile is Profile.EXTRACT
    staged = cell.profile is Profile.STAGED
    if cell.profile not in {Profile.INVOICE, Profile.EXTRACT, Profile.STAGED}:
        msg = "drills run the invoice, the extract or the supplier_totals profile"
        raise ValueError(msg)
    if staged != (drill.name == "d5") or staged != (workload.staged is not None):
        msg = "the supplier_totals profile runs only with d5 and a staged workload"
        raise ValueError(msg)
    if extracting and (
        drill.name != "d1"
        or not provider.openrouter
        or prices is None
        or workload.documents is None
    ):
        msg = "the extract workload runs only with d1, on --provider openrouter, with prices"
        raise ValueError(msg)
    if provider.openrouter and (drill.name != "d1" or command is not None or staged):
        msg = "--provider openrouter runs only with d1"
        raise ValueError(msg)
    refusal = provider_refusal(
        provider, cell, call_timeout if provider.openrouter else None, os.environ
    )
    if refusal is not None:
        raise ValueError(refusal)


@dataclass(frozen=True, slots=True)
class _DrillSetup:
    """What ``run_drill`` builds before any worker starts."""

    provider: ProviderChoice
    worker_settings: Mapping[str, str]
    validated: WorkerSettings
    cap: int
    fleet: DrillFleet


def _drill_setup(
    url: str,
    cell: Cell,
    drill: Drill,
    command: Sequence[str] | None,
    worker_settings: Mapping[str, str],
    raw_dir: Path,
    provider: ProviderChoice,
    call_timeout: str,
) -> _DrillSetup:
    """The workers' settings, the call counter (OpenRouter only), the cap and the fleet."""
    extracting = cell.profile is Profile.EXTRACT
    budget_file: Path | None = None
    cap = cell.batch if extracting and cell.batch else DEFAULT_CAP
    if provider.openrouter:
        worker_settings = provider_worker_settings(worker_settings, cap, call_timeout)
    # Validated once, before any worker starts: every value read below comes from here.
    validated = bench_settings(worker_settings)
    raw_dir.mkdir(parents=True, exist_ok=True)
    env = process_environment(drill.worker_url(url), worker_settings, provider)
    if provider.openrouter:
        budget_file = create_budget_file(raw_dir / BUDGET_FILE_NAME)
    extra: tuple[str, ...] = ()
    if extracting and provider.dry_run:
        extra = ("--documents", str(cell.size), "--seed", str(cell.seed))
    fleet = DrillFleet(
        cell.profile,
        env,
        raw_dir,
        command=list(
            command
            or worker_command(
                cell.profile, provider, budget_file, call_timeout, cap=cap, extra=extra
            )
        ),
    )
    return _DrillSetup(provider, worker_settings, validated, cap, fleet)


@dataclass(frozen=True, slots=True)
class _DrillRun:
    """The drill's run: the open harness, the job, how the wait ended and the reaped workers."""

    harness: Harness
    harness_start: dict[str, Any]
    record_environment: dict[str, Any]
    job_id: uuid.UUID
    submission: dict[str, Any]
    finished: bool
    exits: list[dict[str, Any]]
    load: dict[str, Any] | None
    reaped: list[dict[str, Any]]


def _run_drill_fleet(
    url: str,
    cell: Cell,
    drill: Drill,
    workload: DrillWorkload,
    setup: _DrillSetup,
    raw_dir: Path,
    stop_after: float,
    note: str,
) -> _DrillRun:
    """Submit the job, start the workers and run the drill until the wait ends.

    On any exception the harness is closed. Each stopping step runs even if an earlier
    one raised; otherwise the harness stays open for the read-back.
    """
    fleet, validated = setup.fleet, setup.validated
    harness = Harness(url)
    sysload = SysloadSampler(
        lambda: [h.process.pid for h in fleet.workers if h.exited is None],
        partial(psycopg.connect, url, autocommit=True),
    )
    operation = validated.db_operation_timeout
    quiet = freeze_window(operation)  # no worker stays stopped past half its bound (DEC-076)
    exits: list[dict[str, Any]] = []
    finished = False
    harness_start = metrics.harness_usage()
    try:
        record_environment = environment(harness.conn, note=note)
        # Submitted before any worker starts, so polling begins before the job does.
        if workload.staged is not None:
            job_id, submission = submit_staged(url, workload.staged, raw_dir)
        elif workload.routing_policy is not None:
            job_id, submission = _submit_with_policy(
                url, KIND_OF[cell.profile], workload.tasks, workload.routing_policy
            )
        else:
            job_id, submission = submit(url, KIND_OF[cell.profile], workload.tasks, raw_dir)
        for _ in range(cell.workers):
            fleet.start()
        sysload.start()
        finished = _drill_wait(harness, job_id, drill, workload, fleet, quiet, stop_after, exits)
    except BaseException:
        harness.close()
        raise
    finally:
        load = sysload.stop()  # before the workers stop: it covers the drill, not the shutdown
        # Each step runs even if an earlier one raised: a frozen worker is continued,
        # every worker is stopped and reaped, and the proxy is closed.
        try:
            drill.release()
        finally:
            try:
                _await_started(fleet)
                reaped = fleet.stop(timeout=validated.shutdown_timeout.total_seconds() + 10.0)
            finally:
                drill.close()
    return _DrillRun(
        harness,
        harness_start,
        record_environment,
        job_id,
        submission,
        finished,
        exits,
        load,
        reaped,
    )


def _drill_wait(
    harness: Harness,
    job_id: uuid.UUID,
    drill: Drill,
    workload: DrillWorkload,
    fleet: DrillFleet,
    quiet: float,
    stop_after: float,
    exits: list[dict[str, Any]],
) -> bool:
    """Poll, letting the drill step and supervising the fleet, until the wait is over or
    ``stop_after`` has passed; whether it was over. Exits seen are added to ``exits``."""
    seen: set[int] = set()
    due: list[float] = []
    began = time.monotonic()
    while time.monotonic() - began < stop_after:
        counts = harness.progress(job_id).task_counts
        if wait_over(counts, drill):
            return True
        poll = Poll(harness, job_id, fleet, workload.task_count, counts[TaskState.SUCCEEDED], quiet)
        drill.step(poll)
        _supervise(fleet, seen, due, exits)
        time.sleep(POLL if drill.injected else INJECTION_POLL)
    return False


@dataclass(frozen=True, slots=True)
class _DrillOutcome:
    """What the drill's database says once its workers have stopped."""

    gate: list[dict[str, Any]]
    figures: dict[str, Any]
    failures: dict[str, Any]
    usage: dict[str, Any] | None
    extraction: dict[str, Any] | None
    measured: dict[str, Any]


def _drill_outcome(
    conn: Conn,
    cell: Cell,
    drill: Drill,
    workload: DrillWorkload,
    setup: _DrillSetup,
    run: _DrillRun,
    prices: extract.Prices | None,
) -> _DrillOutcome:
    """The gate with the drill's checks, the timing figures, failures, usage and extraction."""
    extracting = cell.profile is Profile.EXTRACT
    job_id, fleet = run.job_id, setup.fleet
    codes = [worker["exit_code"] for worker in run.reaped]
    wanted = [drill.expected_exit(w["pid"], w["exit_code"]) for w in run.reaped]
    gate = run_gate(
        conn,
        job_id,
        cell.profile,
        workload.expected,
        codes,
        expected_status=workload.status,
        expected_failed=workload.failed,
        expected_exit_codes=wanted,
        provider=setup.provider,
        documents=workload.items if extracting else None,
    )
    gate += drill.checks(conn, job_id, fleet)
    figures = metrics.timing_figures(metrics.read_stored_times(conn, job_id))
    failures = failure_figures(conn, job_id, codes)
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
    measured = drill.measured(conn, job_id, fleet)
    return _DrillOutcome(gate, figures, failures, usage, extraction, measured)


def _drill_record(
    run_id: str,
    cell: Cell,
    drill: Drill,
    workload: DrillWorkload,
    setup: _DrillSetup,
    run: _DrillRun,
    outcome: _DrillOutcome,
    stop_after: float,
    call_timeout: str,
) -> dict[str, Any]:
    """The drill's format 1 result record."""
    status = Status.INCOMPLETE
    if run.finished:
        passed = all(check["passed"] for check in outcome.gate)
        status = Status.COMPLETE if passed else Status.FAILED_CORRECTNESS
    figures, extraction, usage = outcome.figures, outcome.extraction, outcome.usage
    record: dict[str, Any] = {
        "format": 1,
        "run_id": run_id,
        "ladder": "drill",
        "status": status.value,
        "recorded_at": now(),
        "cell": {**asdict(cell), "profile": cell.profile.value},
        "environment": run.record_environment,
        "worker_settings": dict(setup.worker_settings),
        "provider": (
            provider_block(
                setup.provider,
                call_timeout=call_timeout,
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
            if setup.provider.openrouter
            else {"call_timeout": DEFAULT_CALL_TIMEOUT, "cap": DEFAULT_CAP, "route": "route-a"}
        ),
        "timing": {
            **figures["timing"],
            "submission": run.submission,
            "tasks": workload.task_count,
            "items": workload.items,
            "stop_after_s": stop_after,
        },
        "throughput": None,  # a drill is not a performance cell
        "latency": figures["latency"],
        "claim_gap": figures["claim_gap"],
        "idle_claim_rate": None,
        "resources": {
            "workers": run.reaped,
            "harness": metrics.harness_delta(run.harness_start, metrics.harness_usage()),
            "sysload": run.load,
        },
        "database_stats": None,
        "contention": None,
        "failures": outcome.failures,
        "usage": usage,
        "gate": outcome.gate,
        "drill": {
            "name": drill.name,
            "injected": drill.injected,
            "injections": drill.injections,
            "exits_while_running": run.exits,
            "restarts": len(setup.fleet.workers) - cell.workers,
            "measured": outcome.measured,
        },
    }
    if extraction is not None:
        record["extraction"] = extraction
    return record


# --- the command -------------------------------------------------------------------------

# --- d5: a staged job's answer and counters (pure checks; the run itself needs the barrier) ---

D5_PARTS = "parts"  # injected once stage 0 has finished TRIGGER_SHARE of its tasks
D5_COMBINE = "combine"  # injected once stage 1 is released and not yet finished


def staged_items(documents: Sequence[Document]) -> list[JsonValue]:
    """The supplier totals items for ``documents``: each one's oracle vendor, currency and total.

    Every currency in ``benchmarks.documents`` has two decimals, so a total in minor
    units is written with two: 123450 is ``1234.50``. Every document counts, including
    those the invoice workload would reject (``wrong_total``): d5 is about the engine,
    not about invoice semantics.
    """
    return [
        {
            "supplier": document.expected.vendor_name,
            "currency": document.expected.currency,
            "total": format_amount(document.expected.total, 2),
        }
        for document in documents
    ]


def expected_staged_text(items: Sequence[JsonValue]) -> str:
    """The job's answer with no tree at all, as PostgreSQL renders the stored ``jsonb``.

    The Python oracle for ``d5_answer_check``: the gate compares with the stored text
    of an uninterrupted run, and this is recorded beside it, so a renderer bug alone
    cannot fail the drill.
    """
    return jsonb_text(to_result(item_totals(items)))


def planned_widths(parts: int, fan_in: int) -> tuple[int, ...]:
    """The task count of every stage, stage 0 (the parts) first, as the planner builds them."""
    return (parts, *stage_widths(parts, fan_in))


@dataclass(frozen=True, slots=True)
class StageRow:
    """One ``job_stages`` counter row, with whether the stage was released."""

    stage: int
    task_count: int
    succeeded: int
    finished: int
    released: bool


_STAGE_ROWS = (
    "SELECT stage, task_count, succeeded, finished, released_at IS NOT NULL "
    "FROM job_stages WHERE job_id = %s ORDER BY stage"
)
_TOP_RESULT = (
    "SELECT result::text FROM tasks WHERE job_id = %s AND state = 'succeeded' "
    "AND stage = (SELECT max(stage) FROM job_stages WHERE job_id = %s)"
)


def stage_rows(conn: Conn, job_id: uuid.UUID) -> list[StageRow]:
    """The job's counter rows, by stage."""
    return [StageRow(*row) for row in conn.execute(_STAGE_ROWS, (job_id,)).fetchall()]


def top_result_text(conn: Conn, job_id: uuid.UUID) -> str | None:
    """The top task's stored result as ``result::text``; ``None`` unless it succeeded."""
    rows = conn.execute(_TOP_RESULT, (job_id, job_id)).fetchall()
    return str(rows[0][0]) if len(rows) == 1 else None


def d5_injection_due(rows: Sequence[StageRow], done: frozenset[str]) -> str | None:
    """The d5 injection due now, given the counters and the injections ``done``; else ``None``.

    The parts' injection comes first, once stage 0 has finished ``TRIGGER_SHARE`` of its
    tasks; the combine injection once stage 1 is released and still has a task to
    finish, so a combine attempt can be running. Each is due once.
    """
    by_stage = {row.stage: row for row in rows}
    parts, first = by_stage.get(0), by_stage.get(1)
    if D5_PARTS not in done:
        if parts is not None and parts.finished >= TRIGGER_SHARE * parts.task_count:
            return D5_PARTS
        return None
    if (
        D5_COMBINE not in done
        and first is not None
        and first.released
        and first.finished < first.task_count
    ):
        return D5_COMBINE
    return None


def stage_count_checks(rows: Sequence[StageRow], widths: Sequence[int]) -> list[Check]:
    """R7's counter checks for a job that ran to the end.

    - ``stages``: one row per planned stage, numbered from 0, each with its planned
      task count;
    - ``stage_counts``: every stage's ``finished`` and ``succeeded`` equal its task count,
      so no task was lost or counted twice;
    - ``stages_released``: every stage above 0 was released, and stage 0 was not:
      it is queued at submission and keeps ``released_at`` NULL.

    A failing check's detail names the stages, never a value from the job.
    """
    planned = [(stage, width) for stage, width in enumerate(widths)]
    found = [(row.stage, row.task_count) for row in rows]
    miscounted = [row.stage for row in rows if not row.finished == row.succeeded == row.task_count]
    unreleased = [row.stage for row in rows if row.released != (row.stage > 0)]
    return [
        _check(
            "stages",
            found == planned,
            None if found == planned else {"planned": planned, "found": found},
        ),
        _check("stage_counts", not miscounted, miscounted or None),
        _check("stages_released", not unreleased, unreleased or None),
    ]


def d5_answer_check(got: str | None, baseline: str | None, oracle: str) -> Check:
    """d5's ``answer`` gate: ``got`` equals the uninterrupted run's stored ``result::text``.

    The database's own text is the reference, so the gate never depends on the Python
    renderer. The detail records whether ``got`` also equals ``oracle``
    (``expected_staged_text``), as a figure: a disagreement there alone points at the
    renderer and does not fail the drill. A failing gate's detail locates the first
    difference only, never a value.
    """
    if baseline is None:
        return _check("answer", False, {"baseline": None, "oracle_agrees": got == oracle})
    gate = result_equality_check("answer", got, baseline)
    detail = dict(gate["detail"] or {})
    detail["oracle_agrees"] = got == oracle
    return _check("answer", gate["passed"], detail)


def result_equality_check(name: str, got: str | None, expected: str) -> Check:
    """Whether ``got`` equals ``expected`` byte for byte. The detail locates a difference only."""
    if got == expected:
        return _check(name, True)
    if got is None:
        return _check(name, False, {"got": None, "expected_bytes": len(expected.encode())})
    left, right = got.encode(), expected.encode()
    first = next(
        (index for index, (a, b) in enumerate(zip(left, right, strict=False)) if a != b),
        min(len(left), len(right)),
    )
    return _check(
        name,
        False,
        {"got_bytes": len(left), "expected_bytes": len(right), "first_difference": first},
    )


class StagedDrill(KillDrill):
    """D5: a staged ``supplier_totals`` job, killed during a part and during a combine step.

    With ``kill`` false it is the uninterrupted run: no injection, and its stored answer
    (``answer``) becomes the killed run's ``baseline``. Each victim is chosen at random,
    with ``random.Random(seed)``, among the attempts running at that stage (stage 0, then
    a stage above it), and recorded with its stage and task key. The kind makes no
    provider call, so d1's usage-closure and ledger checks do not apply; the victims'
    revocation, the counters, the lost tasks and the answer do.
    """

    name = "d5"

    def __init__(
        self, widths: Sequence[int], oracle: str, *, seed: int, kill: bool, baseline: str | None
    ) -> None:
        super().__init__(1)
        self.widths = tuple(widths)
        self.oracle = oracle
        self.seed = seed
        self.kill = kill
        self.baseline = baseline
        self.random = random.Random(seed)
        self.done: set[str] = set()
        self.answer: str | None = None

    def _choose(self, point: str) -> Choose:
        def choose(owners: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
            wanted = [row for row in owners if (row[2] == 0) == (point == D5_PARTS)]
            self.random.shuffle(wanted)
            return wanted

        return choose

    def step(self, poll: Poll) -> None:
        if not self.kill or self.injected:
            return
        point = d5_injection_due(stage_rows(poll.conn, poll.job_id), frozenset(self.done))
        if point is None:
            return
        taken = {entry["pid"] for entry in self.injections}
        for victim in freeze_victims(
            poll, 1, taken, freezes=self.freezes, choose=self._choose(point)
        ):
            os.kill(victim.pid, signal.SIGKILL)
            self.killed.add(victim.pid)
            handle = poll.fleet.handle(victim.pid)
            assert handle is not None
            deadline = time.monotonic() + STOP_BOUND
            while handle.running() and time.monotonic() < deadline:  # reaped: no write follows
                time.sleep(0.01)
            self.injections.append(
                {
                    "pid": victim.pid,
                    "attempt_id": str(victim.attempt_id),
                    "killed_at": _iso(poll.harness.clock()),
                    "ledger_rows_at_kill": 0,
                    "point": point,
                    "stage": victim.stage,
                    "task_key": victim.task_key,
                }
            )
            self.done.add(point)
        self.injected = self.done == {D5_PARTS, D5_COMBINE}

    def checks(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> list[Check]:
        self.answer = top_result_text(conn, job_id)
        lost = lost_tasks(conn, job_id)
        counters = stage_count_checks(stage_rows(conn, job_id), self.widths)
        if not self.kill:
            return [
                *counters,
                _check("no_lost_tasks", lost == 0, {"lost_tasks": lost}),
                _check("answer_stored", self.answer is not None),
            ]
        revoked = [(v["state"], v["revoked_reason"]) for v in self._victims(conn)]
        return [
            *Drill.checks(self, conn, job_id, fleet),
            _check(
                "victims_revoked_lease_expired",
                bool(revoked) and all(pair == ("revoked", "lease_expired") for pair in revoked),
                {"victims": revoked},
            ),
            *counters,
            _check("no_lost_tasks", lost == 0, {"lost_tasks": lost}),
            d5_answer_check(self.answer, self.baseline, self.oracle),
        ]

    def measured(self, conn: Conn, job_id: uuid.UUID, fleet: DrillFleet) -> dict[str, Any]:
        rows = stage_rows(conn, job_id)
        answer = top_result_text(conn, job_id)
        figures: dict[str, Any] = {
            "seed": self.seed,
            "uninterrupted": not self.kill,
            "stages": [asdict(row) for row in rows],
            "answer_bytes": None if answer is None else len(answer.encode()),
            "oracle_agrees": answer == self.oracle,
            "lost_tasks": lost_tasks(conn, job_id),
        }
        if not self.kill:
            return figures
        killed = super().measured(conn, job_id, fleet)
        points = {entry["attempt_id"]: entry for entry in self.injections}
        for victim in killed["victims"]:
            entry = points[victim["attempt_id"]]
            victim.update(point=entry["point"], stage=entry["stage"], task_key=entry["task_key"])
        figures.update(
            {
                key: killed[key]
                for key in (
                    "victims",
                    "revocation_after_lease_s",
                    "recovery_delay_s",
                    "recovery_delay_formula",
                    "recovery_from_kill_s",
                    "recovery_from_kill_formula",
                )
            }
        )
        return figures


D5_FAN_IN = 4
D5_DELAY = 0.05  # seconds per item of a part and per input of a combine step, killed run only
# Far above any answer of this workload: d5 is about recovery, not the result bound (N1).
D5_MAX_RESULT_BYTES = 1_000_000


def staged_workload(
    documents: Sequence[Document], batch_size: int, fan_in: int = D5_FAN_IN
) -> DrillWorkload:
    """d5's staged supplier totals job over ``documents``."""
    form = StagedForm(staged_items(documents), batch_size, fan_in, D5_MAX_RESULT_BYTES)
    return DrillWorkload([], None, staged=form)


def staged_worker_command(delay: float) -> list[str]:
    """A d5 worker: ``benchmarks.worker`` serving only ``supplier_totals``, slowed by
    ``delay`` seconds per item and per input (0: not slowed)."""
    return [
        sys.executable,
        "-m",
        "benchmarks.worker",
        "--workload",
        "supplier_totals",
        "--invoice-delay",
        f"{delay:g}",
    ]


def run_d5(
    baseline_url: str,
    url: str,
    cell: Cell,
    workload: DrillWorkload,
    *,
    seed: int,
    delay: float = D5_DELAY,
    worker_settings: Mapping[str, str] = BENCH_WORKER_SETTINGS,
    raw_dir: Path,
    stop_after: float,
    run_id: str | None = None,
    note: str = "",
) -> list[dict[str, Any]]:
    """d5's two records: the uninterrupted run on ``baseline_url``, then the killed run on
    ``url``, whose answer is gated on the first's stored text. The two may be one schema."""
    oracle = expected_staged_text(workload.staged.items if workload.staged else [])
    records = []
    baseline: str | None = None
    for kill, delayed in ((False, 0.0), (True, delay)):
        drill = StagedDrill(workload.widths, oracle, seed=seed, kill=kill, baseline=baseline)
        records.append(
            run_drill(
                url if kill else baseline_url,
                cell,
                drill,
                workload,
                command=staged_worker_command(delayed),
                worker_settings=worker_settings,
                raw_dir=raw_dir / ("killed" if kill else "uninterrupted"),
                stop_after=stop_after,
                run_id=run_id,
                note=note,
            )
        )
        baseline = drill.answer
    return records


DRILLS = ("d1", "d2", "d3a", "d3b", "d4", "d5", "d6")


def _jobs(
    name: str, args: argparse.Namespace, url_for_proxy: str
) -> list[tuple[Drill, DrillWorkload, Sequence[str] | None]]:
    invoices = generate_invoices(args.invoices)
    if name == "d4":
        retry, poison = retry_workload(invoices, args.batch)
        payload = payload_workload(invoices, args.batch)
        policy = retry_policy(BENCH_WORKER_SETTINGS)
        return [
            (PayloadDrill(payload.oracle), payload, FAULTS_COMMAND),
            (RetryDrill(retry.oracle, poison, policy), retry, FAULTS_COMMAND),
        ]
    drill: Drill
    if name == "d6":
        climb, calls = climb_workload(invoices, args.batch)
        return [(RungKillDrill(url_for_proxy, 2, expected_calls=calls), climb, CLIMB_COMMAND)]
    if name == "d1" and args.workload == EXTRACT_WORKLOAD:
        workload = extract_workload(drill_cell(args))
        # The extraction workload asks about every document exactly once.
        drill = KillDrill(args.victims, expected_calls=dict.fromkeys(range(workload.items), 1))
        return [(drill, workload, None)]
    workload = standard_workload(invoices, args.batch)
    if name == "d1":
        drill = KillDrill(
            args.victims,
            expected_calls=expected_calls_by_item(args.invoices, args.batch, DEFAULT_CAP),
        )
    elif name == "d2":
        lease = bench_settings(BENCH_WORKER_SETTINGS).lease
        drill = FreezeDrill(lease.total_seconds() + FREEZE_EXTRA)
    elif name == "d3a":
        drill = OutageDrill(url_for_proxy)
    else:
        drill = RestartDrill()
    return [(drill, workload, None)]


EXTRACT_WORKLOAD = "extract"
MIX_WORKLOAD = "mix"


def drill_cell(args: argparse.Namespace) -> Cell:
    """The drill's cell: the invoice mix, or the extraction workload for ``d1 --workload
    extract``."""
    if getattr(args, "drill", None) == "d5":
        return Cell(Profile.STAGED, args.invoices, args.batch, args.workers, seed=args.seed)
    profile = Profile.EXTRACT if args.workload == EXTRACT_WORKLOAD else Profile.INVOICE
    return Cell(profile, args.invoices, args.batch, args.workers)


def drill_call_timeout(args: argparse.Namespace) -> str:
    if args.call_timeout:
        return str(args.call_timeout)
    return (
        DEFAULT_EXTRACT_CALL_TIMEOUT if args.workload == EXTRACT_WORKLOAD else DEFAULT_CALL_TIMEOUT
    )


def run_named(name: str, args: argparse.Namespace, url: str) -> list[tuple[dict[str, Any], Path]]:
    """Run drill ``name`` in fresh run schemas of the benchmark database; write each result."""
    run_id = uuid.uuid4().hex[:12]
    cell = drill_cell(args)
    prices = prices_of(cell, choice_of(args), args.price_in_per_mtok, args.price_out_per_mtok)
    written = []
    if name == "d3b":
        with connect_verified(url) as admin:
            check_restart_target(admin)
    if name == "d5":
        return _run_d5_named(args, url, run_id, cell)
    for number in range(2 if name == "d4" else 1):
        schema = run_schema_name(run_id, f"{name.replace('-', '')}j{number}")
        with connect_verified(url) as admin:
            create_run_schema(admin, schema)
            target = schema_url(admin, url, schema)
        try:
            migrate(target)
            drill, workload, command = _jobs(name, args, target)[number]
            if name in {"d4", "d6"}:
                with psycopg.connect(target, autocommit=True) as conn:
                    create_fault_table(conn)
            record = run_drill(
                target,
                cell,
                drill,
                workload,
                command=command,
                raw_dir=RAW_DIR / run_id / drill.name,
                stop_after=args.stop_after,
                run_id=run_id,
                note=args.note,
                provider=choice_of(args),
                call_timeout=drill_call_timeout(args),
                prices=prices,
                worker_settings=(
                    climb_worker_settings()
                    if name == "d6"
                    else drill_worker_settings(choice_of(args))
                ),
            )
            written.append(
                (record, write_result(record, args.out_dir, allow_dirty=args.allow_dirty))
            )
        finally:
            if not args.keep_schema:
                with connect_verified(url) as admin:
                    drop_run_schema(admin, schema)
    return written


def _run_d5_named(
    args: argparse.Namespace, url: str, run_id: str, cell: Cell
) -> list[tuple[dict[str, Any], Path]]:
    """d5 in two fresh run schemas: the uninterrupted run's, then the killed run's."""
    schemas = [run_schema_name(run_id, f"d5j{number}") for number in range(2)]
    targets = []
    try:
        for schema in schemas:
            with connect_verified(url) as admin:
                create_run_schema(admin, schema)
                targets.append(schema_url(admin, url, schema))
            migrate(targets[-1])
        workload = staged_workload(generate_documents(cell.size, cell.seed), args.batch)
        records = run_d5(
            targets[0],
            targets[1],
            cell,
            workload,
            seed=args.seed,
            delay=args.delay,
            raw_dir=RAW_DIR / run_id / "d5",
            stop_after=args.stop_after,
            run_id=run_id,
            note=args.note,
        )
        return [
            (record, write_result(record, args.out_dir, allow_dirty=args.allow_dirty))
            for record in records
        ]
    finally:
        if not args.keep_schema:
            for schema in schemas:
                with connect_verified(url) as admin:
                    drop_run_schema(admin, schema)


def drill_worker_settings(choice: ProviderChoice) -> Mapping[str, str]:
    """The settings a drill's workers start from: the double's ``BENCH_WORKER_SETTINGS``,
    or for OpenRouter (live or dry run) ``LIVE_WORKER_SETTINGS``, as every OpenRouter cell
    of ``benchmarks.run`` uses. ``run_drill`` then fits the execution timeout to the cap."""
    return LIVE_WORKER_SETTINGS if choice.openrouter else BENCH_WORKER_SETTINGS


def choice_of(args: argparse.Namespace) -> ProviderChoice:
    """The provider the command line chose; the double unless ``--provider openrouter``."""
    return ProviderChoice(
        name=args.provider,
        model=args.model,
        max_provider_calls=args.max_provider_calls,
        allow_live_calls=args.allow_live_calls,
        dry_run=args.dry_run,
    )


def drill_provider_refusal(args: argparse.Namespace, environ: Mapping[str, str]) -> str | None:
    """Why the provider flags may not run this drill, or ``None``; nothing is touched."""
    choice = choice_of(args)
    if choice.openrouter and args.drill != "d1":
        return "--provider openrouter runs only with d1"
    d5_flags = (getattr(args, "seed", DEFAULT_SEED), getattr(args, "delay", D5_DELAY))
    if args.drill != "d5" and d5_flags != (DEFAULT_SEED, D5_DELAY):
        return "--seed and --delay apply only to d5"
    if args.workload == EXTRACT_WORKLOAD and args.drill != "d1":
        return "--workload extract runs only with d1"
    try:
        cell = drill_cell(args)
    except ValueError as exc:
        return str(exc)
    refusal = provider_refusal(choice, cell, args.call_timeout, environ)
    if refusal is not None:
        return refusal
    try:
        prices_of(cell, choice, args.price_in_per_mtok, args.price_out_per_mtok)
    except ValueError as exc:
        return str(exc)
    if not choice.openrouter:
        return None
    cap = cell.batch if cell.profile is Profile.EXTRACT and cell.batch else DEFAULT_CAP
    try:
        provider_worker_settings(drill_worker_settings(choice), cap, drill_call_timeout(args))
    except (TypeError, ValueError) as exc:
        return f"--call-timeout does not fit the worker settings: {exc}"
    return None


def _first_line(exc: BaseException) -> str:
    """The first non-empty line of ``exc``: a libpq error can span several lines."""
    return next(
        (line.strip() for line in str(exc).splitlines() if line.strip()), type(exc).__name__
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.drills", description=__doc__)
    parser.add_argument("drill", choices=DRILLS)
    parser.add_argument("--invoices", type=int, default=2_000)
    parser.add_argument("--batch", type=int, default=100)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--victims", type=int, default=2, help="d1: workers killed")
    parser.add_argument(
        "--workload",
        choices=(MIX_WORKLOAD, EXTRACT_WORKLOAD),
        default=MIX_WORKLOAD,
        help="d1: the invoice mix (default) or the extraction workload (needs openrouter)",
    )
    parser.add_argument("--stop-after", type=float, default=1800.0, help="a bound, in seconds")
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help="d5: the documents' seed and the victims' choice",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=D5_DELAY,
        help="d5: seconds per item of a part and per input of a combine step (killed run)",
    )
    parser.add_argument(
        "--allow-db-restart",
        action="store_true",
        help="d3b only: allow restarting the orqestra-bench project's server",
    )
    add_common_arguments(parser)
    add_provider_arguments(parser)
    parser.set_defaults(out_dir=DRILLS_DIR)
    args = parser.parse_args(argv)
    try:
        refusal = drill_provider_refusal(args, os.environ)
        if refusal is not None:
            raise ValueError(refusal)
        if args.drill == "d3b":
            check_restart_allowed(args.allow_db_restart, os.environ)
        if args.drill == "d1" and args.victims > args.workers:
            msg = "--victims cannot exceed --workers"
            raise ValueError(msg)
        refuse_dirty(args.allow_dirty)
        url = require_bench_database_url(os.environ)
        written = run_named(args.drill, args, url)
    except (RestartRefusedError, ValueError, DirtyTreeError, UnsafeBenchDatabaseError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    except psycopg.OperationalError as exc:
        print(
            f"refused: could not reach the benchmark database: {_first_line(exc)}", file=sys.stderr
        )
        return 1
    for record, path in written:
        print(f"{record['status']} {record['drill']['name']} {path}")
    return 0 if all(record["status"] == Status.COMPLETE for record, _ in written) else 1


if __name__ == "__main__":
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
