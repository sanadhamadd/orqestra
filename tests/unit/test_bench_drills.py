"""The drills' D3b checks and command-line refusals, without a database or Docker."""

import argparse
import contextlib
import json
import signal
import subprocess
import threading
import time
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn, cast

import psycopg
import pytest

import benchmarks.drills
import benchmarks.faults
import benchmarks.run
import benchmarks.worker
from benchmarks.database import BENCH_DATABASE_URL_ENV, UnsafeBenchDatabaseError
from benchmarks.documents import generate_documents
from benchmarks.drills import (
    CLIMB_COMMAND,
    CLIMB_POLICY,
    D5_COMBINE,
    D5_PARTS,
    DRILLS,
    IDENTITY_COMMAND,
    RESTART_COMMAND,
    Drill,
    DrillFleet,
    FreezeDrill,
    Freezes,
    Harness,
    KillDrill,
    Poll,
    RestartDrill,
    RestartRefusedError,
    RungKillDrill,
    StagedDrill,
    StageRow,
    Victim,
    _process_state,
    check_restart_target,
    climb_workload,
    d5_answer_check,
    d5_injection_due,
    exceeded_routes,
    expected_staged_text,
    freeze_victims,
    freeze_window,
    planned_widths,
    result_equality_check,
    stage_count_checks,
    staged_items,
    staged_worker_command,
    staged_workload,
    standard_workload,
    wait_over,
)
from benchmarks.faults import Fault, fault_of, poison_total
from benchmarks.generate import generate_invoices
from benchmarks.live import BUDGET_FILE_NAME, DOUBLE, ProviderChoice, ProviderName
from benchmarks.provider import SeparatorReader
from benchmarks.result import DirtyTreeError
from benchmarks.run import (
    BATCHED,
    BENCH_WORKER_SETTINGS,
    CELL_PROFILES,
    LIVE_WORKER_SETTINGS,
    Cell,
    Profile,
    StagedForm,
    bench_settings,
    build_workload,
    provider_refusal,
    run_cell,
    run_gate,
)
from benchmarks.worker import (
    WorkloadName,
    build_worker,
    parse_duration,
    staged_slowed,
    workload_refusal,
)
from orqestra.aggregation.budget import BudgetVerdict
from orqestra.calls.provider import FieldKind, ProviderRequest, ProviderTransientError
from orqestra.domain.jobs import JobProgress, JobStatus, JsonValue
from orqestra.domain.retry import RetryPolicy
from orqestra.domain.stages import MAX_STAGE_WIDTH, plan_staged_job
from orqestra.domain.states import TaskState
from orqestra.worker.handlers import CancellationSignal, StagedHandlers, TaskContext
from orqestra.worker.runtime import Worker
from orqestra.workloads.supplier_totals.totals import (
    combine_totals,
    jsonb_text,
    part_totals,
)
from tests.integration.test_worker_process import ENVIRONMENT

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

BOOT = datetime(2026, 11, 8, 12, 0, tzinfo=UTC)
NO_OP = ("true",)


class FakeHarness:
    """A harness whose server reports ``starts`` in turn as its start time."""

    def __init__(self, *starts: datetime) -> None:
        self.starts = list(starts)
        self.reconnects = 0

    def clock(self) -> datetime:
        return BOOT + timedelta(hours=1)

    def server_started(self) -> datetime:
        return self.starts.pop(0)

    def reconnect(self) -> float:
        self.reconnects += 1
        return 0.0


def _poll(harness: FakeHarness) -> Poll:
    """A poll past the injection point: every task has succeeded."""
    return Poll(
        cast(Harness, harness), uuid.uuid4(), cast(DrillFleet, None), 10, 10, quiet_bound=1.0
    )


@pytest.fixture
def commands(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    """Each command ``subprocess.run`` is given; none is run."""
    ran: list[tuple[str, ...]] = []

    def run(command: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        ran.append(tuple(command))
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(subprocess, "run", run)
    return ran


# --- D3b counts only a restart the server shows -------------------------------------------


def test_a_restart_that_did_nothing_is_not_injected(commands: list[tuple[str, ...]]) -> None:
    drill = RestartDrill(command=NO_OP)
    harness = FakeHarness(BOOT, BOOT)

    drill.step(_poll(harness))
    drill.step(_poll(harness))  # attempted once only

    assert commands == [NO_OP]
    assert harness.reconnects == 1
    assert drill.injected is False
    [injection] = drill.injections
    assert injection["restarted"] is False
    assert injection["server_started_before"] == injection["server_started_after"]
    [check] = drill.checks(cast(Any, None), uuid.uuid4(), cast(DrillFleet, None))
    assert check["name"] == "injected"
    assert check["passed"] is False


def test_a_restart_the_server_shows_is_injected(commands: list[tuple[str, ...]]) -> None:
    drill = RestartDrill(command=NO_OP)

    drill.step(_poll(FakeHarness(BOOT, BOOT + timedelta(seconds=3))))

    assert commands == [NO_OP]
    assert drill.injected is True
    assert drill.injections[0]["restarted"] is True


def test_the_default_command_restarts_the_bench_project() -> None:
    assert RestartDrill().command == RESTART_COMMAND
    assert RESTART_COMMAND[:4] == ("docker", "compose", "-p", "orqestra-bench")


# --- D3b restarts only the server the URL reaches -----------------------------------------

SYSTEM = 7705849931930558508


class FakeConn:
    def __init__(self, identifier: int) -> None:
        self.identifier = identifier

    def execute(self, query: str) -> "FakeConn":
        assert "pg_control_system()" in query
        return self

    def fetchone(self) -> tuple[int]:
        return (self.identifier,)


def _controldata(monkeypatch: pytest.MonkeyPatch, stdout: str) -> list[tuple[str, ...]]:
    ran: list[tuple[str, ...]] = []

    def run(command: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        ran.append(tuple(command))
        return subprocess.CompletedProcess(command, 0, stdout, "")

    monkeypatch.setattr(subprocess, "run", run)
    return ran


def _shown(identifier: int) -> str:
    return (
        "pg_control version number:            1300\n"
        f"Database system identifier:           {identifier}\n"
        "Database cluster state:               in production\n"
    )


def test_the_container_that_is_the_reached_server_is_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ran = _controldata(monkeypatch, _shown(SYSTEM))

    check_restart_target(cast(Any, FakeConn(SYSTEM)))

    assert ran == [IDENTITY_COMMAND]


@pytest.mark.parametrize("stdout", [_shown(SYSTEM + 1), "", "pg_controldata: no data\n"])
def test_a_container_that_is_another_server_is_refused(
    monkeypatch: pytest.MonkeyPatch, stdout: str
) -> None:
    _controldata(monkeypatch, stdout)

    with pytest.raises(RestartRefusedError, match="not the server"):
        check_restart_target(cast(Any, FakeConn(SYSTEM)))


@pytest.mark.parametrize(
    "error",
    [
        subprocess.CalledProcessError(1, IDENTITY_COMMAND),
        subprocess.TimeoutExpired(IDENTITY_COMMAND, 60),
        FileNotFoundError("docker"),
    ],
)
def test_a_container_whose_identity_cannot_be_read_is_refused(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    def run(command: Sequence[str], **kwargs: Any) -> NoReturn:
        raise error

    monkeypatch.setattr(subprocess, "run", run)

    with pytest.raises(RestartRefusedError, match="could not read the identity") as raised:
        check_restart_target(cast(Any, FakeConn(SYSTEM)))
    assert raised.value.__cause__ is None


# --- the command line ---------------------------------------------------------------------


@pytest.fixture
def named(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Each drill ``main`` would run; nothing is run, and the tree counts as clean."""
    ran: list[str] = []

    def run_named(name: str, args: object, url: str) -> list[object]:
        ran.append(name)
        return []

    monkeypatch.setattr(benchmarks.drills, "run_named", run_named)
    monkeypatch.setattr(benchmarks.drills, "refuse_dirty", lambda allow: None)
    monkeypatch.setenv(BENCH_DATABASE_URL_ENV, "postgresql://bench@localhost:5433/orqestra_bench")
    return ran


@pytest.mark.parametrize("drill", ["d2", "d3a", "d4"])
def test_one_worker_is_enough_for_a_drill_without_victims(named: list[str], drill: str) -> None:
    assert benchmarks.drills.main([drill, "--workers", "1"]) == 0
    assert named == [drill]


def test_d1_still_needs_a_worker_for_each_victim(
    named: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert benchmarks.drills.main(["d1", "--workers", "1"]) == 1
    assert capsys.readouterr().err == "refused: --victims cannot exceed --workers\n"
    assert named == []


UNREACHABLE = (
    'connection to server at "127.0.0.1", port 5433 failed: Connection refused\n'
    "\tIs the server running on that host and accepting TCP/IP connections?\n"
)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            UnsafeBenchDatabaseError("refusing to use database 'other'"),
            "refused: refusing to use database 'other'",
        ),
        (
            psycopg.OperationalError(UNREACHABLE),
            "refused: could not reach the benchmark database: "
            'connection to server at "127.0.0.1", port 5433 failed: Connection refused',
        ),
    ],
)
def test_a_database_error_is_one_refused_line(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    named: list[str],
    error: Exception,
    expected: str,
) -> None:
    def run_named(name: str, args: object, url: str) -> NoReturn:
        raise error

    monkeypatch.setattr(benchmarks.drills, "run_named", run_named)

    assert benchmarks.drills.main(["d2"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    [line] = captured.err.splitlines()
    assert line == expected
    assert "Traceback" not in captured.err


def test_d3b_on_another_server_is_refused_before_any_schema_or_restart(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def no_schema(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("d3b created a run schema although it was refused")

    ran = _controldata(monkeypatch, _shown(SYSTEM + 1))
    monkeypatch.setattr(benchmarks.drills, "connect_verified", lambda url: FakeAdmin(SYSTEM))
    monkeypatch.setattr(benchmarks.drills, "create_run_schema", no_schema)
    monkeypatch.setattr(benchmarks.drills, "refuse_dirty", lambda allow: None)
    monkeypatch.setenv(BENCH_DATABASE_URL_ENV, "postgresql://bench@localhost:5433/orqestra_bench")
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "orqestra-bench")

    assert benchmarks.drills.main(["d3b", "--allow-db-restart"]) == 1
    assert capsys.readouterr().err.startswith("refused: d3b restarts only the orqestra-bench")
    assert ran == [IDENTITY_COMMAND]  # the identity was read; nothing was restarted


class FakeAdmin(FakeConn):
    """A verified admin connection, used as a context manager."""

    def __enter__(self) -> "FakeAdmin":
        return self

    def __exit__(self, *exc: object) -> None:
        return None


# --- D2: the freeze ends in the drill's own step, and says how long it lasted ----------------


@pytest.fixture
def signals(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, int]]:
    """Each signal the drills would send; none is sent."""
    sent: list[tuple[int, int]] = []
    monkeypatch.setattr("benchmarks.drills.os.kill", lambda pid, sig: sent.append((pid, sig)))
    return sent


def _frozen(seconds: float, frozen_for: float) -> FreezeDrill:
    """A D2 drill whose victim was frozen ``frozen_for`` seconds ago."""
    drill = FreezeDrill(seconds)
    drill.victim = Victim(4242, uuid.uuid4())
    drill.frozen_at = time.monotonic() - frozen_for
    drill.thaw_at = drill.frozen_at + seconds
    drill.injections.append({"pid": 4242, "frozen_at": "t0", "seconds": seconds})
    return drill


def test_a_freeze_is_pending_until_the_drill_thaws_it(signals: list[tuple[int, int]]) -> None:
    drill = _frozen(seconds=12.0, frozen_for=12.5)
    assert drill.pending()

    drill.step(_poll(FakeHarness()))

    assert not drill.pending()
    assert drill.injected is True
    [injection] = drill.injections
    assert injection["thawed_by"] == "drill"
    assert injection["frozen_s"] >= 12.5
    assert injection["thawed_at"] == (BOOT + timedelta(hours=1)).isoformat()
    assert signals == [(4242, signal.SIGCONT)]


def test_a_thaw_by_cleanup_is_not_an_injection(signals: list[tuple[int, int]]) -> None:
    drill = _frozen(seconds=12.0, frozen_for=9.0)  # the job ended first

    drill.release()

    assert drill.injected is False
    [injection] = drill.injections
    assert injection["thawed_by"] == "cleanup"
    assert 9.0 <= injection["frozen_s"] < 12.0  # the real time, not the planned 12 s
    assert injection["thawed_at"] is None
    assert signals == [(4242, signal.SIGCONT)]
    [check] = Drill.checks(drill, cast(Any, None), uuid.uuid4(), cast(DrillFleet, None))
    assert (check["name"], check["passed"]) == ("injected", False)


FINISHED = dict.fromkeys(TaskState, 0) | {TaskState.SUCCEEDED: 20}
RUNNING = FINISHED | {TaskState.RUNNING: 1}


def test_the_wait_outlasts_a_finished_job_while_a_freeze_is_pending(
    signals: list[tuple[int, int]],
) -> None:
    assert wait_over(FINISHED, Drill())
    assert not wait_over(RUNNING, Drill())
    frozen = _frozen(seconds=12.0, frozen_for=1.0)
    assert not wait_over(FINISHED, frozen)
    frozen.release()
    assert wait_over(FINISHED, frozen)


# --- D1 at a call boundary: the demo never kills between a call's intent and result ---------


class ConnOnly:
    """A harness with a connection that is never used: ``_one`` is replaced."""

    conn = None


def _freezing(victim: Victim, window: float) -> Any:
    """A ``freeze_victims`` that returns ``victim``, its freeze ending ``window`` s from now."""

    def freeze(poll: Poll, count: int, taken: set[int], *, freezes: Freezes) -> list[Victim]:
        freezes.started = time.monotonic()
        freezes.deadline = freezes.started + window
        return [victim]

    return freeze


@pytest.fixture
def one_victim(monkeypatch: pytest.MonkeyPatch) -> Victim:
    victim = Victim(4242, uuid.uuid4())
    monkeypatch.setattr(benchmarks.drills, "freeze_victims", _freezing(victim, 60.0))
    return victim


def test_a_victim_with_a_call_in_flight_is_continued_not_killed(
    signals: list[tuple[int, int]], one_victim: Victim, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(benchmarks.drills, "_one", lambda conn, query, *params: (1,))
    drill = KillDrill(1, at_call_boundary=True)

    drill.step(_poll(cast(FakeHarness, ConnOnly())))

    assert signals == [(4242, signal.SIGCONT)]
    assert drill.injected is False
    assert drill.killed == set()
    assert drill.injections == []


def test_a_failed_in_flight_read_continues_the_victim_and_raises(
    signals: list[tuple[int, int]], one_victim: Victim, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(conn: object, query: str, *params: object) -> NoReturn:
        raise psycopg.OperationalError("the connection was lost")

    monkeypatch.setattr(benchmarks.drills, "_one", broken)
    drill = KillDrill(1, at_call_boundary=True)

    with pytest.raises(psycopg.OperationalError):
        drill.step(_poll(cast(FakeHarness, ConnOnly())))

    assert signals == [(4242, signal.SIGCONT)]
    assert drill.killed == set()


def test_a_victim_past_the_freeze_window_is_continued_without_a_read(
    signals: list[tuple[int, int]], monkeypatch: pytest.MonkeyPatch
) -> None:
    def unread(conn: object, query: str, *params: object) -> NoReturn:
        raise AssertionError("read after the freeze window")

    monkeypatch.setattr(
        benchmarks.drills, "freeze_victims", _freezing(Victim(4242, uuid.uuid4()), -1.0)
    )
    monkeypatch.setattr(benchmarks.drills, "_one", unread)
    drill = KillDrill(1, at_call_boundary=True)

    drill.step(_poll(cast(FakeHarness, ConnOnly())))

    assert signals == [(4242, signal.SIGCONT)]
    assert drill.killed == set()
    # The workers run at least as long as the victim was stopped before the next try.
    assert drill.freezes.not_before > drill.freezes.started


# --- the freeze window (DEC-076): real stopped processes, a fake database ----------------

WINDOW = 0.3  # seconds; a fake database answers at once
SLACK = 0.5  # the stop and quiet checks poll; a bound on scheduling, not an expectation


class _Rows(list[tuple[Any, ...]]):
    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self)


class ActivityConn:
    """Reports ``waits`` as active worker statements and ``owners`` as running attempts."""

    def __init__(self, waits: Sequence[str] = (), owners: Sequence[tuple[Any, ...]] = ()) -> None:
        self.waits = list(waits)
        self.owners = list(owners)
        self.owner_read = 0.0  # seconds the owner read takes
        self.queries = 0

    def execute(self, query: str, params: Sequence[object]) -> _Rows:
        self.queries += 1
        if "pg_stat_activity" in query:
            return _Rows((wait,) for wait in self.waits)
        time.sleep(self.owner_read)
        return _Rows(self.owners)


class _Handle:
    def __init__(self) -> None:
        self.process = subprocess.Popen(["sleep", "30"])

    def running(self) -> bool:
        return self.process.poll() is None


class _Fleet:
    def __init__(self, workers: int) -> None:
        self.workers = [_Handle() for _ in range(workers)]


class _Harness:
    def __init__(self, conn: ActivityConn) -> None:
        self.conn = conn


@pytest.fixture
def fleet() -> Any:
    workers = _Fleet(2)
    yield workers
    for handle in workers.workers:
        handle.process.kill()
        handle.process.wait()


def _freeze_poll(conn: ActivityConn, workers: _Fleet) -> Poll:
    return Poll(
        cast(Harness, _Harness(conn)),
        uuid.uuid4(),
        cast(DrillFleet, workers),
        10,
        10,
        quiet_bound=WINDOW,
    )


def _stopped(workers: _Fleet) -> list[bool]:
    return [_process_state(h.process.pid).startswith("T") for h in workers.workers]


def test_the_freeze_window_is_half_the_operation_bound() -> None:
    assert freeze_window(timedelta(seconds=3)) == 1.5
    assert freeze_window(timedelta(milliseconds=800)) == 0.4


def test_a_database_that_is_never_quiet_ends_the_freeze_within_the_window(fleet: Any) -> None:
    conn = ActivityConn(waits=["Timeout:PgSleep"])
    freezes = Freezes()

    began = time.monotonic()
    victims = freeze_victims(_freeze_poll(conn, fleet), 1, set(), freezes=freezes)
    took = time.monotonic() - began

    assert victims == []
    assert took < WINDOW + SLACK
    assert _stopped(fleet) == [False, False]  # every worker continued
    [entry] = freezes.log
    assert entry["quiet"] is False
    assert entry["waits"] == ["Timeout:PgSleep"]
    assert entry["stopped_s"] < WINDOW + SLACK
    assert freezes.not_quiet == 1
    # The workers then run at least as long as they were stopped before the next freeze.
    assert freezes.not_before >= began + 2 * entry["stopped_s"]

    queried = conn.queries
    assert freeze_victims(_freeze_poll(conn, fleet), 1, set(), freezes=freezes) == []
    assert conn.queries == queried  # inside the cooldown: nobody stopped, nothing read
    assert len(freezes.log) == 1


def test_a_quiet_database_gives_the_owner_and_continues_the_others(fleet: Any) -> None:
    owner = fleet.workers[0].process.pid
    attempt = uuid.uuid4()
    conn = ActivityConn(owners=[(attempt, f"host:{owner}:abc")])
    freezes = Freezes()

    victims = freeze_victims(_freeze_poll(conn, fleet), 1, set(), freezes=freezes)

    try:
        assert victims == [Victim(owner, attempt)]
        assert _stopped(fleet) == [True, False]  # the victim stays stopped for the drill
    finally:
        fleet.workers[0].process.send_signal(signal.SIGCONT)
    [entry] = freezes.log
    assert entry["quiet"] is True
    assert entry["stopped_s"] < WINDOW + SLACK
    assert freezes.not_quiet == 0


def test_an_owner_read_that_ends_past_the_window_continues_everyone(fleet: Any) -> None:
    owner = fleet.workers[0].process.pid
    conn = ActivityConn(owners=[(uuid.uuid4(), f"host:{owner}:abc")])
    conn.owner_read = WINDOW + 0.1
    freezes = Freezes()

    assert freeze_victims(_freeze_poll(conn, fleet), 1, set(), freezes=freezes) == []

    assert _stopped(fleet) == [False, False]
    assert freezes.log[-1]["quiet"] is False


# --- the crash drill with a live provider (DEC-071) ------------------------------------

MODEL = "vendor/model-a"
SENTINEL = "sk-or-v1-SENTINEL-not-a-real-key-0123456789abcdef"
DRY = ["--provider", "openrouter", "--model", MODEL, "--max-provider-calls", "50", "--dry-run"]


def test_d1_accepts_the_provider_flags(named: list[str]) -> None:
    assert benchmarks.drills.main(["d1", *DRY]) == 0
    assert named == ["d1"]


def test_the_double_stays_the_default(monkeypatch: pytest.MonkeyPatch, named: list[str]) -> None:
    chosen: list[ProviderChoice] = []

    def run_named(name: str, args: Any, url: str) -> list[object]:
        chosen.append(benchmarks.drills.choice_of(args))
        return []

    monkeypatch.setattr(benchmarks.drills, "run_named", run_named)
    assert benchmarks.drills.main(["d1"]) == 0
    assert chosen == [DOUBLE]


@pytest.mark.parametrize("drill", ["d2", "d3a", "d3b", "d4"])
def test_every_other_drill_refuses_the_provider(
    named: list[str], capsys: pytest.CaptureFixture[str], drill: str
) -> None:
    assert benchmarks.drills.main([drill, *DRY]) == 1
    assert capsys.readouterr().err == "refused: --provider openrouter runs only with d1\n"
    assert named == []


@pytest.mark.parametrize(
    ("arguments", "fragment"),
    [
        (["--provider", "openrouter", "--model", MODEL, "--max-provider-calls", "5"], "--dry-run"),
        (["--provider", "openrouter", "--max-provider-calls", "5", "--dry-run"], "needs --model"),
        (["--provider", "openrouter", "--model", MODEL, "--dry-run"], "--max-provider-calls"),
        ([*DRY[:5], "2", "--dry-run", "--workers", "4", "--victims", "1"], "--workers is above"),
        (["--call-timeout", "PT1S"], "--call-timeout applies only"),
        ([*DRY, "--allow-live-calls"], "contradict"),
    ],
)
def test_the_l1_refusals_reach_the_drill_before_any_database(
    named: list[str],
    capsys: pytest.CaptureFixture[str],
    arguments: list[str],
    fragment: str,
) -> None:
    assert benchmarks.drills.main(["d1", *arguments]) == 1
    assert fragment in capsys.readouterr().err
    assert named == []


def test_a_live_drill_without_the_key_is_refused(
    named: list[str], capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ORQESTRA_OPENROUTER_API_KEY", raising=False)
    live = [*DRY[:-1], "--allow-live-calls", "--call-timeout", "PT30S"]
    assert benchmarks.drills.main(["d1", *live]) == 1
    assert "ORQESTRA_OPENROUTER_API_KEY is not set" in capsys.readouterr().err
    assert named == []


def test_a_live_timeout_raises_only_the_execution_timeout() -> None:
    settings = benchmarks.run.provider_worker_settings(BENCH_WORKER_SETTINGS, 16, "PT30S")
    # 16 x (30 s + 2 x 3 s hand-off) + 2 s fence margin = 578 s.
    assert settings == {**BENCH_WORKER_SETTINGS, "ORQESTRA_WORKER_EXECUTION_TIMEOUT": "PT578S"}
    unchanged = benchmarks.run.provider_worker_settings(BENCH_WORKER_SETTINGS, 16, "PT0.1S")
    assert unchanged == dict(BENCH_WORKER_SETTINGS)


def test_expected_calls_per_item_match_the_oracle() -> None:
    from benchmarks.generate import expected_outcome

    for count, batch, cap in [(2_000, 100, 16), (1_000, 25, 16), (997, 40, 1), (300, 300, 3)]:
        by_item = benchmarks.drills.expected_calls_by_item(count, batch, cap)
        expected = expected_outcome(generate_invoices(count), batch, cap)
        assert sum(by_item.values()) == expected.calls, (count, batch, cap)
        assert set(by_item.values()) <= {1}


def test_duplicate_calls_count_only_calls_beyond_the_oracle() -> None:
    expected = {7: 1, 27: 1}
    assert benchmarks.drills.duplicate_calls([(7, 1), (27, 1)], expected) == 0
    assert benchmarks.drills.duplicate_calls([(7, 2), (27, 1)], expected) == 1
    assert benchmarks.drills.duplicate_calls([(7, 1), (8, 3)], expected) == 3  # 8 expects none
    assert benchmarks.drills.duplicate_calls([], expected) == 0


class _Stop(Exception):  # noqa: N818 - ends run_drill once its workers' setup is known
    pass


def test_a_live_drill_passes_the_key_only_in_the_workers_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    monkeypatch.setenv("ORQESTRA_OPENROUTER_API_KEY", SENTINEL)
    seen: dict[str, Any] = {}

    def fleet(profile: object, env: dict[str, str], raw_dir: object, *, command: list[str]) -> None:
        seen["env"], seen["command"] = env, command

    def harness(url: str) -> NoReturn:
        raise _Stop

    monkeypatch.setattr(benchmarks.drills, "DrillFleet", fleet)
    monkeypatch.setattr(benchmarks.drills, "Harness", harness)
    choice = ProviderChoice(
        name=ProviderName.OPENROUTER, model=MODEL, max_provider_calls=50, allow_live_calls=True
    )
    with pytest.raises(_Stop):
        benchmarks.drills.run_drill(
            "postgresql:///never-connected",
            Cell(Profile.INVOICE, 200, 100, 2),
            KillDrill(1),
            benchmarks.drills.standard_workload(generate_invoices(200), 100),
            raw_dir=tmp_path,
            stop_after=1.0,
            provider=choice,
            call_timeout="PT30S",
        )
    command, env = seen["command"], seen["env"]
    assert "--allow-live-calls" in command
    assert command[command.index("--budget-file") + 1] == str(tmp_path / BUDGET_FILE_NAME)
    assert (tmp_path / BUDGET_FILE_NAME).read_text(encoding="ascii") == "0\n"
    assert not [part for part in command if SENTINEL in part]
    assert [key for key, value in env.items() if SENTINEL in value] == [
        "ORQESTRA_OPENROUTER_API_KEY"
    ]
    assert env["ORQESTRA_WORKER_EXECUTION_TIMEOUT"] == "PT578S"


@pytest.mark.parametrize(
    ("arguments", "operation", "lock"),
    [
        (["d1", "--workload", "mix"], "PT1S", "PT0.5S"),
        (
            [
                "d1",
                "--workload",
                "extract",
                "--provider",
                "openrouter",
                "--model",
                "vendor/model-a",
                "--max-provider-calls",
                "500",
                "--dry-run",
                "--batch",
                "25",
            ],
            "PT3S",
            "PT1.5S",
        ),
    ],
    ids=["double", "openrouter-dry-run"],
)
def test_an_openrouter_drill_runs_on_the_live_cells_database_bounds(
    monkeypatch: pytest.MonkeyPatch, arguments: list[str], operation: str, lock: str
) -> None:
    # benchmarks.run runs every OpenRouter cell, dry runs included, on LIVE_WORKER_SETTINGS
    # (a 3 s database bound): a drill must too, or a database call of a little over 1 s on
    # a loaded machine ends a worker with exit 4 and fails the drill's worker_exits gate.
    seen: dict[str, Any] = {}

    def run_drill(*args: object, **kwargs: Any) -> NoReturn:
        seen.update(kwargs)
        raise _Stop

    @contextlib.contextmanager
    def connect(url: str) -> Iterator[object]:
        yield object()

    monkeypatch.setattr(benchmarks.drills, "run_drill", run_drill)
    monkeypatch.setattr(benchmarks.drills, "connect_verified", connect)
    monkeypatch.setattr(benchmarks.drills, "create_run_schema", lambda admin, schema: None)
    monkeypatch.setattr(benchmarks.drills, "drop_run_schema", lambda admin, schema: None)
    monkeypatch.setattr(benchmarks.drills, "schema_url", lambda admin, url, schema: url)
    monkeypatch.setattr(benchmarks.drills, "migrate", lambda url: None)
    monkeypatch.setattr(benchmarks.drills, "refuse_dirty", lambda allow: None)
    monkeypatch.setenv(BENCH_DATABASE_URL_ENV, "postgresql://bench@localhost:5433/orqestra_bench")
    with pytest.raises(_Stop):
        benchmarks.drills.main(arguments)
    settings = seen["worker_settings"]
    assert settings["ORQESTRA_WORKER_DB_OPERATION_TIMEOUT"] == operation
    assert settings["ORQESTRA_WORKER_LOCK_TIMEOUT"] == lock
    expected = LIVE_WORKER_SETTINGS if seen["provider"].openrouter else BENCH_WORKER_SETTINGS
    assert settings is expected


def test_the_provider_is_refused_with_a_drill_other_than_d1() -> None:
    with pytest.raises(ValueError, match="only with d1"):
        benchmarks.drills.run_drill(
            "postgresql:///never-connected",
            Cell(Profile.INVOICE, 200, 100, 2),
            benchmarks.drills.FreezeDrill(1.0),
            benchmarks.drills.standard_workload(generate_invoices(200), 100),
            raw_dir=Path("/nonexistent"),
            stop_after=1.0,
            provider=ProviderChoice(
                name=ProviderName.OPENROUTER, model=MODEL, max_provider_calls=5, dry_run=True
            ),
        )


# --- d1 on the extraction workload ------------------------------------------------------

EXTRACT_DRY = [
    "--workload",
    "extract",
    "--provider",
    "openrouter",
    "--model",
    "vendor/model-a",
    "--max-provider-calls",
    "500",
    "--dry-run",
    "--batch",
    "25",
]


def test_d1_accepts_the_extract_workload_on_a_dry_run(named: list[str]) -> None:
    assert benchmarks.drills.main(["d1", *EXTRACT_DRY]) == 0
    assert named == ["d1"]


@pytest.mark.parametrize(
    ("arguments", "fragment"),
    [
        (["d2", *EXTRACT_DRY], "only with d1"),
        (["d1", "--workload", "extract", "--batch", "25"], "needs --provider openrouter"),
        (["d1", *EXTRACT_DRY, "--price-in-per-mtok", "2.5"], "synthetic prices"),
        (["d1", "--price-out-per-mtok", "7"], "apply only to the extract profile"),
    ],
)
def test_the_extract_drill_refuses_inconsistent_flags(
    arguments: list[str],
    fragment: str,
    named: list[str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert benchmarks.drills.main(arguments) == 1
    assert fragment in capsys.readouterr().err
    assert named == []


def test_a_live_extract_drill_needs_both_prices(
    named: list[str], capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ORQESTRA_OPENROUTER_API_KEY", "sk-SENTINEL")
    live = [*EXTRACT_DRY[:-3], "--allow-live-calls", "--batch", "25"]
    assert benchmarks.drills.main(["d1", *live]) == 1
    error = capsys.readouterr().err
    assert "price" in error
    assert "SENTINEL" not in error
    assert named == []


def test_the_extract_drill_cell_and_its_call_timeout() -> None:
    import argparse

    args = argparse.Namespace(
        workload="extract", invoices=40, batch=10, workers=2, call_timeout=None
    )
    assert benchmarks.drills.drill_cell(args) == Cell(Profile.EXTRACT, 40, 10, 2)
    assert benchmarks.drills.drill_call_timeout(args) == "PT30S"
    mix = argparse.Namespace(workload="mix", invoices=40, batch=10, workers=2, call_timeout=None)
    assert benchmarks.drills.drill_cell(mix) == Cell(Profile.INVOICE, 40, 10, 2)
    assert benchmarks.drills.drill_call_timeout(mix) == "PT0.1S"
    workload = benchmarks.drills.extract_workload(Cell(Profile.EXTRACT, 40, 10, 2))
    assert workload.items == 40
    assert len(workload.tasks) == 4
    assert workload.expected is None
    with pytest.raises(ValueError, match="no invoice oracle"):
        _ = workload.oracle


# --- settings read once, through bench_settings ---------------------------------------------


@pytest.mark.parametrize(
    "settings", [BENCH_WORKER_SETTINGS, ENVIRONMENT], ids=["bench", "test-profile"]
)
def test_the_drills_retry_policy_is_the_validated_settings_own(settings: dict[str, str]) -> None:
    policy = benchmarks.drills.retry_policy(settings)
    assert policy == RetryPolicy(
        parse_duration(settings["ORQESTRA_WORKER_RETRY_BASE_DELAY"]),
        parse_duration(settings["ORQESTRA_WORKER_RETRY_MAX_DELAY"]),
    )
    assert policy == bench_settings(settings).retry_policy


def test_the_freeze_drill_holds_a_worker_past_the_benchs_own_lease() -> None:
    lease = bench_settings(BENCH_WORKER_SETTINGS).lease
    assert (
        lease
        == parse_duration(BENCH_WORKER_SETTINGS["ORQESTRA_WORKER_LEASE"])
        == timedelta(seconds=10)
    )
    assert lease.total_seconds() + benchmarks.drills.FREEZE_EXTRA == 12.0


# --- d5: the staged job's pure checks -----------------------------------------------------------


def test_staged_items_carry_each_documents_oracle_with_two_decimals() -> None:
    documents = generate_documents(60)
    items = staged_items(documents)
    assert len(items) == 60
    for document, item in zip(documents, items, strict=True):
        assert isinstance(item, dict)
        assert item["supplier"] == document.expected.vendor_name
        assert item["currency"] == document.expected.currency
        total = item["total"]
        assert isinstance(total, str)
        whole, cents = total.split(".")
        assert int(whole) * 100 + int(cents) == document.expected.total
        assert len(cents) == 2
    assert part_totals({"offset": 0, "items": items, "params": None})  # the workload accepts them


def run_plan_text(items: list[Any], batch: int, fan_in: int) -> str:
    """The top task's answer for a plan run in order, rendered as the database would."""
    results: dict[str, Any] = {}
    plan = plan_staged_job(items, batch_size=batch, fan_in=fan_in, max_attempts=1, params=None)
    for task in plan:
        payload = cast(dict[str, Any], task.payload)
        if task.stage == 0:
            results[task.task_key] = part_totals(payload)
        else:
            inputs = [(key, results[key]) for key in payload["inputs"]]
            results[task.task_key] = combine_totals(payload, inputs)
    return jsonb_text(results[plan[-1].task_key])


@pytest.mark.parametrize(("batch", "fan_in"), [(7, 2), (25, 3), (100, 4), (500, 9)])
def test_the_expected_text_is_any_planned_trees_answer(batch: int, fan_in: int) -> None:
    items = staged_items(generate_documents(300))
    assert run_plan_text(items, batch, fan_in) == expected_staged_text(items)


def test_planned_widths_start_with_the_parts() -> None:
    assert planned_widths(1, 2) == (1, 1)
    assert planned_widths(10, 3) == (10, 4, 2, 1)
    assert planned_widths(100, 10) == (100, 10, 1)


def done_rows(widths: Sequence[int]) -> list[StageRow]:
    return [StageRow(stage, width, width, width, stage > 0) for stage, width in enumerate(widths)]


def test_stage_count_checks_pass_for_a_finished_job() -> None:
    checks = stage_count_checks(done_rows((10, 4, 2, 1)), (10, 4, 2, 1))
    assert [(check["name"], check["passed"]) for check in checks] == [
        ("stages", True),
        ("stage_counts", True),
        ("stages_released", True),
    ]


@pytest.mark.parametrize(
    ("rows", "failed", "detail"),
    [
        (done_rows((10, 4, 2)), "stages", None),
        (done_rows((10, 5, 2, 1)), "stages", None),
        (
            [
                StageRow(0, 10, 10, 10, False),
                StageRow(1, 4, 3, 4, True),
                *done_rows((10, 4, 2, 1))[2:],
            ],
            "stage_counts",
            [1],
        ),
        (
            [StageRow(0, 10, 9, 9, False), *done_rows((10, 4, 2, 1))[1:]],
            "stage_counts",
            [0],
        ),
        (
            [*done_rows((10, 4, 2))[:2], StageRow(2, 2, 2, 2, False), StageRow(3, 1, 1, 1, True)],
            "stages_released",
            [2],
        ),
    ],
)
def test_stage_count_checks_name_the_stage_that_fails(
    rows: list[StageRow], failed: str, detail: Any
) -> None:
    checks = {check["name"]: check for check in stage_count_checks(rows, (10, 4, 2, 1))}
    assert [name for name, check in checks.items() if not check["passed"]] == [failed]
    if detail is not None:
        assert checks[failed]["detail"] == detail


def test_stage_zero_is_never_released() -> None:
    rows = [StageRow(0, 3, 3, 3, False), StageRow(1, 1, 1, 1, True)]
    assert all(check["passed"] for check in stage_count_checks(rows, (3, 1)))
    released = [StageRow(0, 3, 3, 3, True), StageRow(1, 1, 1, 1, True)]
    checks = {check["name"]: check for check in stage_count_checks(released, (3, 1))}
    assert not checks["stages_released"]["passed"]
    assert checks["stages_released"]["detail"] == [0]


def test_the_d5_answer_gate_compares_with_the_stored_baseline() -> None:
    stored, oracle = '{"a": 1}', '{"a": 1}'
    assert d5_answer_check(stored, stored, oracle) == {
        "name": "answer",
        "passed": True,
        "detail": {"oracle_agrees": True},
    }
    # A renderer bug alone (the oracle disagrees) does not fail the gate.
    assert d5_answer_check(stored, stored, '{"a":1}') == {
        "name": "answer",
        "passed": True,
        "detail": {"oracle_agrees": False},
    }
    # The gate fails on the database's own text, even where the oracle would agree.
    check = d5_answer_check('{"a": 2}', '{"a": 1}', '{"a": 2}')
    assert not check["passed"]
    assert check["detail"] == {
        "got_bytes": 8,
        "expected_bytes": 8,
        "first_difference": 6,
        "oracle_agrees": True,
    }
    assert d5_answer_check(stored, None, oracle) == {
        "name": "answer",
        "passed": False,
        "detail": {"baseline": None, "oracle_agrees": True},
    }


def test_result_equality_is_byte_for_byte_and_locates_a_difference() -> None:
    assert result_equality_check("answer", '{"a": 1}', '{"a": 1}') == {
        "name": "answer",
        "passed": True,
        "detail": None,
    }
    check = result_equality_check("answer", '{"a": 2}', '{"a": 1}')
    assert not check["passed"]
    assert check["detail"] == {"got_bytes": 8, "expected_bytes": 8, "first_difference": 6}
    assert result_equality_check("answer", '{"a": 1}x', '{"a": 1}')["detail"] == {
        "got_bytes": 9,
        "expected_bytes": 8,
        "first_difference": 8,
    }
    assert result_equality_check("answer", None, "é")["detail"] == {
        "got": None,
        "expected_bytes": 2,
    }


def stages(parts: tuple[int, int], first: tuple[int, int, bool]) -> list[StageRow]:
    return [
        StageRow(0, parts[1], parts[0], parts[0], False),
        StageRow(1, first[1], first[0], first[0], first[2]),
    ]


def test_d5_injects_into_the_parts_then_into_a_combine_stage() -> None:
    assert d5_injection_due(stages((2, 10), (0, 3, False)), frozenset()) is None
    assert d5_injection_due(stages((3, 10), (0, 3, False)), frozenset()) == D5_PARTS
    assert d5_injection_due(stages((3, 10), (0, 3, False)), frozenset({D5_PARTS})) is None
    assert d5_injection_due(stages((10, 10), (0, 3, True)), frozenset({D5_PARTS})) == D5_COMBINE
    assert d5_injection_due(stages((10, 10), (2, 3, True)), frozenset({D5_PARTS})) == D5_COMBINE
    assert d5_injection_due(stages((10, 10), (3, 3, True)), frozenset({D5_PARTS})) is None
    both = frozenset({D5_PARTS, D5_COMBINE})
    assert d5_injection_due(stages((10, 10), (0, 3, True)), both) is None


def test_d5_waits_for_the_parts_injection_and_for_counters() -> None:
    assert d5_injection_due([], frozenset()) is None
    assert d5_injection_due(stages((10, 10), (0, 3, True)), frozenset()) == D5_PARTS


# --- d5: the staged profile, its worker and the drill ---------------------------------------


def test_the_staged_profile_is_not_a_cell_profile(capsys: pytest.CaptureFixture[str]) -> None:
    assert Profile.STAGED not in CELL_PROFILES
    with pytest.raises(SystemExit):
        benchmarks.run.main(["--profile", "supplier_totals", "--size", "10", "--workers", "1"])
    assert "invalid choice" in capsys.readouterr().err


def test_the_generic_cell_path_refuses_the_staged_profile(tmp_path: Path) -> None:
    cell = Cell(Profile.STAGED, 10, 5, 1)
    with pytest.raises(ValueError, match="only through drill d5"):
        build_workload(cell)
    with pytest.raises(ValueError, match="only through drill d5"):
        run_cell("postgresql://unused", cell, raw_dir=tmp_path / "raw", stop_after=1.0)
    # A raw_dir that does not exist yet shows the refusal comes before run_cell creates it.
    assert not (tmp_path / "raw").exists()
    assert list(tmp_path.iterdir()) == []


def test_a_staged_cell_needs_a_batch_size_and_no_provider() -> None:
    with pytest.raises(ValueError, match="batch size"):
        Cell(Profile.STAGED, 10, None, 1)
    assert Profile.STAGED not in BATCHED
    choice = ProviderChoice(
        name=ProviderName.OPENROUTER, model="vendor/model-a", max_provider_calls=5, dry_run=True
    )
    refusal = provider_refusal(choice, Cell(Profile.STAGED, 10, 5, 1), None, {})
    assert refusal == "--provider openrouter runs only the invoice profile or the extract profile"


class _GateConn:
    """Answers run_gate's counts with 0 and its failed-keys read with no rows."""

    def execute(self, query: str, params: object = None) -> "_GateConn":
        self.rows: list[tuple[object, ...]] = [] if "task_key" in query else [(0,)]
        return self

    def fetchone(self) -> tuple[object, ...] | None:
        return self.rows[0] if self.rows else None

    def __iter__(self) -> Iterator[tuple[object, ...]]:
        return iter(self.rows)


def test_the_staged_gate_is_the_shared_checks_only(monkeypatch: pytest.MonkeyPatch) -> None:
    job_id = uuid.uuid4()
    counts = dict.fromkeys(TaskState, 0) | {TaskState.SUCCEEDED: 9}
    progress = JobProgress(job_id, JobStatus.SUCCEEDED, counts)
    monkeypatch.setattr(benchmarks.run, "get_job_progress", lambda conn, job: progress)
    checks = run_gate(cast(Any, _GateConn()), job_id, Profile.STAGED, None, [0, 0])
    assert [check["name"] for check in checks] == [
        "terminal",
        "one_succeeded_attempt",
        "no_double_running",
        "nothing_running",
        "failed_tasks",
        "worker_exits",
    ]
    assert all(check["passed"] for check in checks)


def test_the_stages_form_bounds_a_combine_by_its_fan_in() -> None:
    form = StagedForm([{"supplier": "a", "currency": "EUR", "total": "1.00"}], 5, 3, 1000)
    assert form.document() == {
        "items": form.items,
        "batch_size": 5,
        "fan_in": 3,
        "params": None,
        "max_result_bytes": 1000,
        "max_combine_input_bytes": 3000,
    }


def test_a_staged_workload_counts_every_planned_task() -> None:
    workload = staged_workload(generate_documents(240, 7), 10)
    assert workload.items == 240
    assert workload.widths == (24, 6, 2, 1)
    assert workload.task_count == 33
    assert workload.tasks == []
    with pytest.raises(ValueError, match="only a staged workload"):
        _ = standard_workload(generate_invoices(20), 10).widths


def test_the_staged_worker_serves_only_supplier_totals() -> None:
    settings = bench_settings(BENCH_WORKER_SETTINGS)
    worker = build_worker(
        "postgresql://unused",
        settings,
        cap=1,
        call_timeout=timedelta(seconds=1),
        workload=WorkloadName.SUPPLIER_TOTALS,
    )
    assert type(worker) is Worker
    slowed = build_worker(
        "postgresql://unused",
        settings,
        cap=1,
        call_timeout=timedelta(seconds=1),
        workload=WorkloadName.SUPPLIER_TOTALS,
        invoice_delay=0.01,
    )
    assert isinstance(slowed, benchmarks.worker._SlowMotionWorker)
    choice = ProviderChoice(
        name=ProviderName.OPENROUTER, model="vendor/model-a", max_provider_calls=5, dry_run=True
    )
    assert "no provider call" in (
        workload_refusal(WorkloadName.SUPPLIER_TOTALS, choice, None, None) or ""
    )
    assert workload_refusal(WorkloadName.SUPPLIER_TOTALS, DOUBLE, None, None) is None


def test_the_staged_slow_motion_waits_per_item_and_per_input() -> None:
    seen: list[str] = []

    def part(context: TaskContext, payload: JsonValue) -> JsonValue:
        seen.append("part")
        return {"totals": {}}

    def combine(context: TaskContext, payload: JsonValue) -> JsonValue:
        seen.append("combine")
        return {"totals": {}}

    handlers = StagedHandlers(part=part, combine=combine)
    slowed = staged_slowed(handlers, 0.05, benchmarks.worker.StopFlag())
    context = TaskContext(
        uuid.uuid4(), uuid.uuid4(), 1, "supplier_totals", CancellationSignal(threading.Event())
    )
    began = time.monotonic()
    slowed.part(context, {"offset": 0, "items": [{}, {}], "params": None})
    part_seconds = time.monotonic() - began
    began = time.monotonic()
    slowed.combine(context, {"inputs": ["a", "b", "c"], "params": None})
    combine_seconds = time.monotonic() - began
    assert seen == ["part", "combine"]
    assert part_seconds >= 0.1
    assert combine_seconds >= 0.15


def _staged_drill(*, kill: bool, baseline: str | None = None, seed: int = 3) -> StagedDrill:
    return StagedDrill((4, 2, 1), "oracle", seed=seed, kill=kill, baseline=baseline)


def test_d5_chooses_a_victim_of_the_point_s_stage_seeded() -> None:
    owners: list[tuple[Any, ...]] = [
        (uuid.uuid4(), f"w-{index}", 0 if index < 4 else 1, f"k{index}") for index in range(7)
    ]
    first = _staged_drill(kill=True)._choose(D5_PARTS)(list(owners))
    again = _staged_drill(kill=True)._choose(D5_PARTS)(list(owners))
    other = _staged_drill(kill=True, seed=4)._choose(D5_PARTS)(list(owners))
    assert first == again
    assert {row[2] for row in first} == {0}
    assert sorted(first) == sorted(owners[:4])
    assert sorted(other) == sorted(first)
    combine = _staged_drill(kill=True)._choose(D5_COMBINE)(list(owners))
    assert sorted(combine) == sorted(owners[4:])


def test_d5_s_victim_order_is_shuffled_by_the_seed() -> None:
    """The victims come in a seeded random order, not oldest first (P1-7 review, nit 1)."""
    owners: list[tuple[Any, ...]] = [
        (uuid.uuid4(), f"w-{index}", 0 if index < 4 else 1, f"k{index}") for index in range(7)
    ]
    in_order = [row for row in owners if row[2] == 0]
    # Four candidates, so an order that differs from the input order is possible.
    assert len(in_order) == 4

    def order(seed: int) -> list[tuple[Any, ...]]:
        return _staged_drill(kill=True, seed=seed)._choose(D5_PARTS)(list(owners))

    assert order(3) == order(3)
    assert sorted(order(3)) == sorted(in_order)
    orders = [order(seed) for seed in range(20)]
    assert any(chosen != in_order for chosen in orders), "the victims came oldest first"
    assert len({tuple(chosen) for chosen in orders}) > 1, "every seed gave one fixed order"


_DONE_ROWS = [StageRow(0, 4, 4, 4, False), StageRow(1, 2, 2, 2, True), StageRow(2, 1, 1, 1, True)]


def _canned(monkeypatch: pytest.MonkeyPatch, answer: str | None, lost: int = 0) -> None:
    monkeypatch.setattr(benchmarks.drills, "stage_rows", lambda conn, job: _DONE_ROWS)
    monkeypatch.setattr(benchmarks.drills, "top_result_text", lambda conn, job: answer)
    monkeypatch.setattr(benchmarks.drills, "lost_tasks", lambda conn, job: lost)


def test_d5_s_uninterrupted_run_keeps_its_answer_as_the_baseline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _canned(monkeypatch, "the text")
    drill = _staged_drill(kill=False)
    checks = drill.checks(cast(Any, None), uuid.uuid4(), cast(DrillFleet, None))
    assert [c["name"] for c in checks] == [
        "stages",
        "stage_counts",
        "stages_released",
        "no_lost_tasks",
        "answer_stored",
    ]
    assert all(c["passed"] for c in checks)
    assert drill.answer == "the text"


@pytest.mark.parametrize(
    ("answer", "lost", "failing"),
    [
        ("the text", 0, []),
        ("the texT", 0, ["answer"]),
        ("the text", 1, ["no_lost_tasks"]),
    ],
)
def test_d5_s_killed_run_gates_on_the_baseline_and_the_counters(
    monkeypatch: pytest.MonkeyPatch, answer: str, lost: int, failing: list[str]
) -> None:
    _canned(monkeypatch, answer, lost)
    drill = _staged_drill(kill=True, baseline="the text")
    drill.injected = True
    monkeypatch.setattr(
        StagedDrill,
        "_victims",
        lambda self, conn: [{"state": "revoked", "revoked_reason": "lease_expired"}] * 2,
    )
    checks = drill.checks(cast(Any, None), uuid.uuid4(), cast(DrillFleet, None))
    assert [c["name"] for c in checks] == [
        "injected",
        "victims_revoked_lease_expired",
        "stages",
        "stage_counts",
        "stages_released",
        "no_lost_tasks",
        "answer",
    ]
    assert [c["name"] for c in checks if not c["passed"]] == failing


def test_d5_s_answer_gate_never_falls_back_to_the_oracle(monkeypatch: pytest.MonkeyPatch) -> None:
    _canned(monkeypatch, "oracle")
    drill = _staged_drill(kill=True, baseline="the stored text")
    drill.injected = True
    monkeypatch.setattr(StagedDrill, "_victims", lambda self, conn: [])
    checks = {c["name"]: c for c in drill.checks(cast(Any, None), uuid.uuid4(), None)}  # type: ignore[arg-type]
    assert checks["answer"]["passed"] is False
    assert checks["answer"]["detail"]["oracle_agrees"] is True
    assert checks["victims_revoked_lease_expired"]["passed"] is False


def test_only_d5_runs_the_staged_profile() -> None:
    workload = staged_workload(generate_documents(20, 7), 10)
    cell = Cell(Profile.STAGED, 20, 10, 1)
    with pytest.raises(ValueError, match="only with d5"):
        benchmarks.drills._refuse_drill(cell, KillDrill(1), workload, None, DOUBLE, None, "PT0.1S")
    with pytest.raises(ValueError, match="only with d5"):
        benchmarks.drills._refuse_drill(
            Cell(Profile.INVOICE, 20, 10, 1),
            _staged_drill(kill=True),
            workload,
            None,
            DOUBLE,
            None,
            "PT0.1S",
        )
    benchmarks.drills._refuse_drill(
        cell, _staged_drill(kill=True), workload, ["true"], DOUBLE, None, "PT0.1S"
    )


def test_d5_s_flags_belong_to_d5(named: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    assert benchmarks.drills.main(["d1", "--seed", "5"]) == 1
    assert "--seed and --delay apply only to d5" in capsys.readouterr().err
    assert benchmarks.drills.main(["d5", "--seed", "5", "--delay", "0.01"]) == 0
    assert named == ["d5"]


def test_d5_s_worker_is_the_bench_worker_for_supplier_totals() -> None:
    assert staged_worker_command(0.05)[-4:] == [
        "--workload",
        "supplier_totals",
        "--invoice-delay",
        "0.05",
    ]
    assert "d5" in benchmarks.drills.DRILLS


# --- staged-figures: the parts the database is not needed for --------------------------------


def test_lock_retries_count_only_lock_timeouts_and_zero_is_zero(tmp_path: Path) -> None:
    assert benchmarks.run.lock_retries(tmp_path) == 0
    (tmp_path / "worker-1.log").write_text(
        '{"event": "completion_retry", "message": "completion_retry: LockNotAvailable"}\n'
        '{"event": "completion_retry", "message": "completion_retry: QueryCanceled"}\n'
        '{"event": "task_succeeded"}\n',
        encoding="utf-8",
    )
    (tmp_path / "worker-2.log").write_text(
        '{"event": "completion_retry", "message": "completion_retry: LockNotAvailable"}\n',
        encoding="utf-8",
    )
    assert benchmarks.run.lock_retries(tmp_path) == 2


def test_the_throughput_items_are_valid_supplier_totals_items() -> None:
    items = benchmarks.run.throughput_items(120)
    assert len(items) == 120
    totals = part_totals({"offset": 0, "items": items, "params": None})
    assert isinstance(totals, dict)
    assert len(cast(dict[str, Any], totals["totals"])) == benchmarks.run.THROUGHPUT_SUPPLIERS


def test_a_widest_barrier_plan_is_one_the_planner_accepts() -> None:
    plan = benchmarks.run._parts_plan(
        benchmarks.run.BARRIER_FAN_IN * max(benchmarks.run.BARRIER_WIDTHS),
        benchmarks.run.BARRIER_FAN_IN,
    )
    assert sum(1 for spec in plan if spec.stage == 1) == MAX_STAGE_WIDTH
    plan = benchmarks.run._parts_plan(
        max(benchmarks.run.STAGED_PARTS), benchmarks.run.STAGED_FAN_IN
    )
    assert sum(1 for spec in plan if spec.stage == 1) == MAX_STAGE_WIDTH


def _figures(dirty: bool) -> dict[str, Any]:
    return {
        "format": 1,
        "kind": benchmarks.run.STAGED_FIGURES_KIND,
        "recorded_at": "20261216T120000Z",
        "environment": {"git_sha": "abcdef1234", "git_dirty": dirty, "postgres": {}},
        "throughput": [{"job": "plain", "lock_timeout_retries": 0}],
    }


def test_staged_figures_from_a_dirty_tree_are_refused_unless_allowed(tmp_path: Path) -> None:
    with pytest.raises(DirtyTreeError):
        benchmarks.run.write_staged_figures(_figures(True), tmp_path)
    path = benchmarks.run.write_staged_figures(_figures(True), tmp_path, allow_dirty=True)
    assert path.name == "20261216T120000Z-abcdef1-staged-figures.json"
    assert json.loads(path.read_text(encoding="utf-8"))["environment"]["dirty_allowed"] is True
    with pytest.raises(FileExistsError):
        benchmarks.run.write_staged_figures(_figures(False), tmp_path)


def test_staged_figures_is_its_own_command(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def dirty(allow: bool) -> None:
        raise DirtyTreeError("refusing: dirty")

    monkeypatch.setattr(benchmarks.run, "refuse_dirty", dirty)
    assert benchmarks.run.main(["staged-figures", "barrier"]) == 1
    assert "refused: refusing: dirty" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        benchmarks.run.main(["staged-figures", "everything"])
    assert benchmarks.run.main(["staged-figures"]) == 1  # no measurement named: all of them
    assert "refused: refusing: dirty" in capsys.readouterr().err


# --- d6: a kill between the rung-1 intent and its result (P2c-6) --------------------------


class _Table:
    """The fault table of one job, shared by readers as PostgreSQL's would be."""

    def __init__(self) -> None:
        self.rows: set[str] = set()


HOLD_DEADLINE = 2.0  # seconds a unit test lets a call hold before it fails


def _bounded_wait() -> Any:
    """A wait that fails the test once a hold has lasted ``HOLD_DEADLINE``: never a hang."""
    waited = [0.0]

    def wait(seconds: float) -> None:
        waited[0] += seconds
        if waited[0] > HOLD_DEADLINE:
            pytest.fail("a call held with no release row")
        time.sleep(seconds)

    return wait


class _TableReader(benchmarks.faults.FaultingReader):
    """A ``FaultingReader`` whose fault table is ``table``, with no database."""

    def __init__(self, table: _Table, rung: int, wait: Any = None) -> None:
        super().__init__("unused", rung, wait or _bounded_wait())
        self.table = table

    def _first(self, raw: str) -> bool:
        created = raw not in self.table.rows
        self.table.rows.add(raw)
        return created

    def _released(self) -> bool:
        return benchmarks.faults.RELEASE_KEY in self.table.rows


def _request(raw: str) -> Any:
    return ProviderRequest(
        request_id="r",
        route_id="route-a",
        capability="amount.parse",
        field_kind=FieldKind.TOTAL,
        raw=raw,
        timeout=timedelta(seconds=1),
    )


def test_a_climb_mark_reads_to_its_digits_and_is_no_other_fault() -> None:
    raw = poison_total(1234, Fault.CLIMB)
    assert raw == "1,2,3,4"
    assert fault_of(raw) is Fault.CLIMB
    assert fault_of("1,234") is None  # the generator's grouping is never a mark
    assert {fault_of(poison_total(56, f)) for f in Fault} == set(Fault)
    with pytest.raises(ValueError, match="two digits"):
        poison_total(7, Fault.CLIMB)
    assert SeparatorReader().interpret(_request(raw)).value == "1234"


def test_rung_0_answers_a_climb_mark_with_an_unusable_reply_and_the_rest_as_today() -> None:
    table = _Table()
    reader = _TableReader(table, rung=0)
    unusable = reader.interpret(_request("1,2,3,4"))
    assert unusable.value == benchmarks.faults.UNUSABLE_REPLY
    assert unusable.usage is not None
    assert unusable.usage.amount == "7"  # one token per character, as every read
    assert reader.interpret(_request("1,234")).value == "1234"
    assert table.rows == set()  # a rung-0 call never claims the job's hold


def test_exactly_one_rung_1_call_per_job_holds_until_the_release_row() -> None:
    table = _Table()
    waits: list[float] = []

    def wait(seconds: float) -> None:  # the drill releases on the third look
        waits.append(seconds)
        if len(waits) == 3:
            table.rows.add(benchmarks.faults.RELEASE_KEY)

    held = _TableReader(table, rung=1, wait=wait)
    assert held.interpret(_request("1,2,3,4")).value == "1234"
    assert len(waits) == 3
    assert {row for row in table.rows if row.startswith("climb-hold")} == {"climb-hold"}
    # A second marked item, on another process's reader, and the retry: never held.
    other = _TableReader(table, rung=1, wait=lambda seconds: pytest.fail("held twice"))
    assert other.interpret(_request("5,6,7,8")).value == "5678"
    assert held.interpret(_request("1,2,3,4")).value == "1234"
    # One job-wide claim, never one per item: a second item claims nothing new.
    assert {row for row in table.rows if row.startswith("climb-hold")} == {"climb-hold"}


def test_an_unmarked_item_on_a_later_route_never_holds_or_claims_the_hold() -> None:
    """Only a climb mark holds: a worker with two routes and no marks never blocks."""
    table = _Table()
    reader = _TableReader(table, rung=1, wait=lambda seconds: pytest.fail("held"))
    for raw in ("1,234", "5_6", "7 8", "4,321"):  # unmarked, always, once and unmarked again
        with contextlib.suppress(ProviderTransientError):
            reader.interpret(_request(raw))
    assert benchmarks.faults.HOLD_KEY not in table.rows


def test_d6_releases_at_its_deadline_without_a_held_call_and_is_not_injected() -> None:
    released: list[object] = []

    class Conn:
        def execute(self, query: str, params: object = None) -> Any:
            if "climb" not in str(params):
                return type("Rows", (), {"fetchone": staticmethod(lambda: None)})()
            released.append(params)
            return type("Rows", (), {"fetchone": staticmethod(lambda: None)})()

    harness = type("H", (), {"conn": Conn()})()
    poll = cast(Poll, type("P", (), {"conn": Conn(), "job_id": uuid.uuid4(), "harness": harness})())
    drill = RungKillDrill("unused", 2, expected_calls={}, deadline=0.0)
    drill.step(poll)
    assert (drill.injected, drill.gave_up) == (False, True)
    assert released == [(benchmarks.faults.RELEASE_KEY,)]
    drill.step(poll)  # given up: nothing more
    assert len(released) == 1


def test_d6_is_a_named_drill_with_a_ladder_job_and_the_climbs_in_its_oracle() -> None:
    assert "d6" in DRILLS
    invoices = generate_invoices(300)
    workload, calls = climb_workload(invoices, 50)
    standard = standard_workload(invoices, 50)
    items: list[dict[str, Any]] = []
    for task in workload.tasks:
        items += cast(dict[str, Any], task["payload"])["items"]
    marked = [i for i, item in enumerate(items) if fault_of(str(item["total"])) is Fault.CLIMB]
    assert len(marked) == 2
    assert workload.routing_policy is CLIMB_POLICY
    assert CLIMB_POLICY.ladder is not None
    assert workload.oracle.calls == standard.oracle.calls + 2
    assert all(calls[index] == 2 for index in marked)
    args = argparse.Namespace(invoices=300, batch=50)
    ((drill, job, given),) = benchmarks.drills._jobs("d6", args, "postgresql:///x")
    assert isinstance(drill, RungKillDrill)
    command = list(given or ())
    assert (drill.climbs, job.routing_policy, command) == (2, CLIMB_POLICY, list(CLIMB_COMMAND))
    assert command[command.index("--call-timeout") + 1] == "PT60S"
    assert [command[i + 1] for i, part in enumerate(command) if part == "--route"] == [
        "route-a",
        "route-b",
    ]


def test_the_boundary_kill_counts_every_unresolved_intent_rung_1_included() -> None:
    """DEC-076's boundary kill skips a victim with any call in flight, a held rung-1 one too."""
    assert "rung" not in benchmarks.drills._UNRESOLVED
    assert "NOT EXISTS" in benchmarks.drills._UNRESOLVED


def test_d6_names_every_route_over_its_bound_and_the_job() -> None:
    def route(route_id: str | None, verdict: BudgetVerdict) -> Any:
        return type("R", (), {"route_id": route_id, "verdict": verdict})()

    def budget(verdict: BudgetVerdict, *routes: Any) -> Any:
        return type("B", (), {"verdict": verdict, "routes": routes})()

    within, over, unknown = BudgetVerdict.WITHIN, BudgetVerdict.EXCEEDED, BudgetVerdict.UNKNOWN
    assert (
        exceeded_routes(budget(within, route("route-a", within), route("route-b", unknown))) == []
    )
    assert exceeded_routes(budget(within, route("route-a", within), route("route-b", over))) == [
        "route-b"
    ]
    assert exceeded_routes(budget(over, route("route-a", within))) == [None]


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
