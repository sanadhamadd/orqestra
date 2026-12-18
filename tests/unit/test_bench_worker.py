"""The benchmark worker's provider flags (DEC-071): refused before anything is built,
and wired to the canned transport for a dry run. No test makes a live call."""

import argparse
import json
import re
import threading
import time
import uuid
from pathlib import Path
from typing import Any, NoReturn

import pytest

import benchmarks.extract
import benchmarks.faults
import benchmarks.ratelimit
import benchmarks.worker
from benchmarks.generate import build_tasks, generate_invoices
from benchmarks.live import (
    API_KEY_ENV,
    CannedTransport,
    OpenRouterWiring,
    ProviderChoice,
    ProviderName,
    create_budget_file,
)
from benchmarks.provider import SeparatorReader
from benchmarks.run import BENCH_WORKER_SETTINGS
from orqestra.calls.recording import InMemoryCallRecorder
from orqestra.calls.route_policy import RoutingPolicy, parse_policy
from orqestra.calls.routing import RouteOption
from orqestra.domain.jobs import JsonValue
from orqestra.providers import stdlib_transport
from orqestra.worker.handlers import CancellationSignal, TaskContext
from orqestra.worker.runtime import Worker
from orqestra.worker.settings import WorkerSettings
from orqestra.worker.usage import UsageSink
from orqestra.workloads.invoice.handler import JOB_KIND, invoice_verification_handler
from orqestra.workloads.invoice.verify import REQUIRED_CAPABILITY

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

SENTINEL = "sk-or-v1-SENTINEL-not-a-real-key-0123456789abcdef"
MODEL = "vendor/model-a"


@pytest.fixture(autouse=True)
def no_real_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("the real HttpsTransport was constructed")

    monkeypatch.setattr(stdlib_transport, "HttpsTransport", refuse)


@pytest.fixture
def bench_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    for key, value in BENCH_WORKER_SETTINGS.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("ORQESTRA_DATABASE_URL", raising=False)


def _error(capsys: pytest.CaptureFixture[str]) -> str:
    output: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert output["status"] == "error"
    return str(output["error"])


def _openrouter(budget: Path | None, *extra: str) -> list[str]:
    arguments = ["--provider", "openrouter", "--model", MODEL, "--max-provider-calls", "5"]
    if budget is not None:
        arguments += ["--budget-file", str(budget)]
    return [*arguments, *extra]


@pytest.mark.usefixtures("bench_settings")
def test_openrouter_without_an_opt_in_is_refused(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    budget = create_budget_file(tmp_path / "budget")
    assert benchmarks.worker.main(_openrouter(budget)) == 1
    assert "--allow-live-calls" in _error(capsys)


@pytest.mark.usefixtures("bench_settings")
def test_a_missing_budget_file_is_refused(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    assert benchmarks.worker.main(_openrouter(tmp_path / "typo", "--dry-run")) == 1
    assert "must already exist" in _error(capsys)
    assert not (tmp_path / "typo").exists()  # never created, so never a fresh count
    assert benchmarks.worker.main(_openrouter(None, "--dry-run")) == 1
    assert "must already exist" in _error(capsys)


@pytest.mark.usefixtures("bench_settings")
def test_a_live_worker_without_the_key_is_refused(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv(API_KEY_ENV, raising=False)
    budget = create_budget_file(tmp_path / "budget")
    assert benchmarks.worker.main(_openrouter(budget, "--allow-live-calls")) == 1
    assert _error(capsys) == f"{API_KEY_ENV} is not set"


@pytest.mark.usefixtures("bench_settings")
def test_a_budget_file_with_the_double_is_refused(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    budget = create_budget_file(tmp_path / "budget")
    assert benchmarks.worker.main(["--budget-file", str(budget)]) == 1
    assert "only to --provider openrouter" in _error(capsys)


@pytest.mark.usefixtures("bench_settings")
def test_a_valid_dry_run_gets_as_far_as_the_database_url(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(API_KEY_ENV, SENTINEL)
    budget = create_budget_file(tmp_path / "budget")
    assert benchmarks.worker.main(_openrouter(budget, "--dry-run")) == 1
    error = _error(capsys)
    assert error == "ORQESTRA_DATABASE_URL is not set"


@pytest.mark.usefixtures("bench_settings")
def test_a_dry_run_worker_is_wired_to_the_canned_transport(tmp_path: Path) -> None:
    budget = create_budget_file(tmp_path / "budget")
    choice = ProviderChoice(
        name=ProviderName.OPENROUTER, model=MODEL, max_provider_calls=5, dry_run=True
    )
    wiring: list[OpenRouterWiring] = []
    benchmarks.worker.build_worker(
        "postgresql:///never-connected",
        WorkerSettings(_env_file=None),
        cap=16,
        call_timeout=benchmarks.worker.parse_duration("PT0.1S"),
        choice=choice,
        budget_file=budget,
        environ={},
        wiring=wiring,
    )
    (wired,) = wiring
    assert isinstance(wired.canned, CannedTransport)
    assert wired.provider_name == "openrouter"
    assert wired.model == MODEL
    assert wired.canned.requests == 0


@pytest.mark.usefixtures("bench_settings")
def test_the_double_is_still_the_default(tmp_path: Path) -> None:
    wiring: list[OpenRouterWiring] = []
    benchmarks.worker.build_worker(
        "postgresql:///never-connected",
        WorkerSettings(_env_file=None),
        cap=16,
        call_timeout=benchmarks.worker.parse_duration("PT0.1S"),
        wiring=wiring,
    )
    assert wiring == []


# --- the per-document retry and the shared pace (DEC-073) ----------------------------------


def _extract_dry(budget: Path, *extra: str) -> list[str]:
    return _openrouter(
        budget, "--dry-run", "--workload", "extract", "--documents", "10", "--seed", "7", *extra
    )


@pytest.mark.usefixtures("bench_settings")
@pytest.mark.parametrize(
    ("flags", "refusal"),
    [
        (["--rate-limit-per-s", "10"], "go together"),
        (["--rate-limit-file", "{dir}/pace"], "go together"),
        (["--rate-limit-per-s", "0", "--rate-limit-file", "{dir}/pace"], "--rate-limit-per-s:"),
        (["--rate-limit-per-s", "nan", "--rate-limit-file", "{dir}/pace"], "--rate-limit-per-s:"),
        (["--rate-limit-per-s", "5000", "--rate-limit-file", "{dir}/pace"], "--rate-limit-per-s:"),
        (["--rate-limit-per-s", "10", "--rate-limit-file", "{dir}/no/pace"], "existing directory"),
    ],
)
def test_the_pace_flags_are_refused_before_anything_is_built(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, flags: list[str], refusal: str
) -> None:
    budget = create_budget_file(tmp_path / "budget")
    given = [flag.format(dir=tmp_path) for flag in flags]
    assert benchmarks.worker.main(_extract_dry(budget, *given)) == 1
    assert refusal in _error(capsys)
    assert not (tmp_path / "pace").exists()


@pytest.mark.usefixtures("bench_settings")
def test_the_pace_applies_to_the_extract_workload_only(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    budget = create_budget_file(tmp_path / "budget")
    pace = ["--rate-limit-per-s", "10", "--rate-limit-file", str(tmp_path / "pace")]
    assert benchmarks.worker.main(_openrouter(budget, "--dry-run", *pace)) == 1
    assert "only to --workload extract" in _error(capsys)
    assert benchmarks.worker.main(_extract_dry(budget, *pace)) == 1
    assert _error(capsys) == "ORQESTRA_DATABASE_URL is not set"  # valid: as far as the URL
    assert not (tmp_path / "pace").exists()  # created on the first slot, not before


def _captured_extract_handler(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, pace: Any
) -> dict[str, Any]:
    tmp_path.mkdir()
    seen: dict[str, Any] = {}
    real = benchmarks.extract.extraction_handler

    def capture(*args: Any, **kwargs: Any) -> Any:
        seen.update(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(benchmarks.extract, "extraction_handler", capture)
    choice = ProviderChoice(
        name=ProviderName.OPENROUTER, model=MODEL, max_provider_calls=50, dry_run=True
    )
    benchmarks.worker.build_worker(
        "postgresql:///never-connected",
        WorkerSettings(_env_file=None),
        cap=12,
        call_timeout=benchmarks.worker.parse_duration("PT30S"),
        choice=choice,
        budget_file=create_budget_file(tmp_path / "budget"),
        environ={},
        workload=benchmarks.worker.WorkloadName.EXTRACT,
        documents=10,
        seed=7,
        pace=pace,
    )
    return seen


@pytest.mark.usefixtures("bench_settings")
def test_the_extract_handler_gets_the_retry_the_attempt_time_and_the_pace(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = WorkerSettings(_env_file=None)
    handoff = 3 * settings.db_operation_timeout
    unpaced = _captured_extract_handler(monkeypatch, tmp_path / "a", None)
    assert unpaced["retry"] == benchmarks.extract.DocumentRetry()
    assert unpaced["pace"] is None
    assert unpaced["attempt_time"] == benchmarks.extract.AttemptTime(
        budget=settings.execution_timeout - settings.fence_margin - handoff,
        per_call=benchmarks.worker.parse_duration("PT30S") + 2 * handoff,
    )
    pace = benchmarks.ratelimit.RateLimiter(tmp_path / "pace", 10.0)
    assert _captured_extract_handler(monkeypatch, tmp_path / "b", pace)["pace"] is pace


@pytest.mark.usefixtures("bench_settings")
def test_the_mix_workload_is_never_paced(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="only the extract workload"):
        benchmarks.worker.build_worker(
            "postgresql:///never-connected",
            WorkerSettings(_env_file=None),
            cap=16,
            call_timeout=benchmarks.worker.parse_duration("PT0.1S"),
            pace=benchmarks.ratelimit.RateLimiter(tmp_path / "pace", 10.0),
        )


# --- the dashboard's slow motion: --invoice-delay --------------------------------------------


@pytest.mark.usefixtures("bench_settings")
@pytest.mark.parametrize("delay", ["-0.1", "nan", "inf", "1.5"])
def test_an_invoice_delay_out_of_range_is_refused(
    capsys: pytest.CaptureFixture[str], delay: str
) -> None:
    assert benchmarks.worker.main(["--invoice-delay", delay]) == 1
    assert "--invoice-delay must be between 0 and 1" in _error(capsys)


@pytest.mark.usefixtures("bench_settings")
def test_an_invoice_delay_applies_to_the_mix_only(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    budget = create_budget_file(tmp_path / "budget")
    assert benchmarks.worker.main(_extract_dry(budget, "--invoice-delay", "0.2")) == 1
    assert "applies only to --workload mix" in _error(capsys)


@pytest.mark.usefixtures("bench_settings")
@pytest.mark.parametrize("delay", ["0", "0.2", "1"])
def test_an_invoice_delay_in_range_gets_as_far_as_the_database_url(
    capsys: pytest.CaptureFixture[str], delay: str
) -> None:
    assert benchmarks.worker.main(["--invoice-delay", delay]) == 1
    assert "ORQESTRA_DATABASE_URL is not set" in _error(capsys)


def _built(delay: float) -> Worker:
    return benchmarks.worker.build_worker(
        "postgresql:///never-connected",
        WorkerSettings(_env_file=None),
        cap=16,
        call_timeout=benchmarks.worker.parse_duration("PT0.1S"),
        invoice_delay=delay,
    )


def _handler_name(worker: Worker) -> str:
    return str(worker._registry.handler_for(JOB_KIND, None).__qualname__)


@pytest.mark.usefixtures("bench_settings")
def test_no_invoice_delay_builds_the_plain_worker_and_handler() -> None:
    worker = _built(0.0)
    assert type(worker) is Worker  # not the slow-motion subclass
    assert _handler_name(worker).startswith("invoice_verification_handler.")


@pytest.mark.usefixtures("bench_settings")
def test_an_invoice_delay_slows_the_handler_and_its_stop_ends_the_wait() -> None:
    worker = _built(0.2)
    assert isinstance(worker, benchmarks.worker._SlowMotionWorker)
    assert _handler_name(worker) == "slowed.<locals>.run"
    assert worker._stopping.requested is False
    worker.request_stop()
    assert worker._stopping.requested is True


@pytest.mark.usefixtures("bench_settings")
def test_the_extract_workload_is_never_slowed() -> None:
    with pytest.raises(ValueError, match="only the mix workload"):
        benchmarks.worker.build_worker(
            "postgresql:///never-connected",
            WorkerSettings(_env_file=None),
            cap=16,
            call_timeout=benchmarks.worker.parse_duration("PT0.1S"),
            workload=benchmarks.worker.WorkloadName.EXTRACT,
            invoice_delay=0.2,
        )


class _Inner:
    """A handler that records when it was called and whether cancellation was set."""

    def __init__(self) -> None:
        self.calls: list[tuple[float, bool]] = []

    def __call__(self, context: TaskContext, payload: JsonValue) -> JsonValue:
        self.calls.append((time.monotonic(), context.cancellation.is_set()))
        return payload


def _context(event: threading.Event) -> TaskContext:
    return TaskContext(uuid.uuid4(), uuid.uuid4(), 1, JOB_KIND, CancellationSignal(event))


def _batch(items: int) -> JsonValue:
    return {"offset": 0, "items": [{"n": n} for n in range(items)]}


def _timed(handler: Any, context: TaskContext, payload: JsonValue) -> float:
    began = time.monotonic()
    handler(context, payload)
    return time.monotonic() - began


def test_slowed_waits_its_delay_per_invoice_then_calls_the_handler() -> None:
    inner = _Inner()
    slowed = benchmarks.worker.slowed(inner, 0.01, benchmarks.worker.StopFlag())
    took = _timed(slowed, _context(threading.Event()), _batch(20))
    assert took >= 0.2
    assert took < 2.0  # a bound on scheduling, not an expectation
    assert len(inner.calls) == 1


def test_slowed_ends_its_wait_at_once_on_cancellation() -> None:
    inner = _Inner()
    cancelled = threading.Event()
    stopping = benchmarks.worker.StopFlag()
    slowed = benchmarks.worker.slowed(inner, 1.0, stopping)  # 20 s if not interrupted
    threading.Timer(0.1, cancelled.set).start()
    took = _timed(slowed, _context(cancelled), _batch(20))
    assert took < 0.1 + 0.5
    assert inner.calls[0][1] is True  # the handler sees the cancellation and handles it


def test_slowed_ends_its_wait_at_once_on_a_stop() -> None:
    inner = _Inner()
    stopping = benchmarks.worker.StopFlag()
    slowed = benchmarks.worker.slowed(inner, 1.0, stopping)

    def stop() -> None:
        stopping.requested = True

    threading.Timer(0.1, stop).start()
    took = _timed(slowed, _context(threading.Event()), _batch(20))
    assert took < 0.1 + 0.5
    assert inner.calls[0][1] is False  # not cancelled: the task finishes at full speed


def test_slowed_passes_a_payload_that_is_not_a_batch_straight_through() -> None:
    inner = _Inner()
    slowed = benchmarks.worker.slowed(inner, 1.0, benchmarks.worker.StopFlag())
    assert _timed(slowed, _context(threading.Event()), {"message": "not a batch"}) < 0.5
    assert len(inner.calls) == 1


@pytest.mark.usefixtures("bench_settings")
@pytest.mark.parametrize(("delay", "labelled"), [("0", False), ("0.2", True)])
def test_a_slowed_worker_says_so_in_its_log(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    delay: str,
    labelled: bool,
) -> None:
    monkeypatch.setenv("ORQESTRA_DATABASE_URL", "postgresql:///never-connected")
    monkeypatch.setattr(benchmarks.worker, "run_until_signalled", lambda worker: None)
    assert benchmarks.worker.main(["--invoice-delay", delay]) == 0
    assert ('"event": "slow_motion"' in capsys.readouterr().err) is labelled


@pytest.mark.usefixtures("bench_settings")
def test_a_stop_request_sets_a_lock_free_flag_and_ends_a_running_wait_within_a_step() -> None:
    # request_stop runs inside the signal handler, which must take no lock (DEC-049). The
    # flag is one plain slot: no Event, no Condition, nothing that can block.
    worker = _built(1.0)
    assert isinstance(worker, benchmarks.worker._SlowMotionWorker)
    stopping = worker._stopping
    assert type(stopping) is benchmarks.worker.StopFlag
    assert benchmarks.worker.StopFlag.__slots__ == ("requested",)
    inner = _Inner()
    slowed = benchmarks.worker.slowed(inner, 1.0, stopping)  # 20 s if not interrupted
    threading.Timer(0.1, worker.request_stop).start()
    took = _timed(slowed, _context(threading.Event()), _batch(20))
    assert stopping.requested is True
    assert took < 0.1 + benchmarks.worker.DELAY_STEP + 0.3  # within a step of the stop
    assert inner.calls[0][1] is False  # not cancelled: the task finishes at full speed


# --- the route map: routes, caps and prompt versions per route (P2-8) ---------------------

CAP_RANGE = "--route-cap for 'route-a' must be a whole number from 0 to --cap (16)"
TWICE = "--route-cap names route 'route-a' twice"
TIMEOUT = benchmarks.worker.parse_duration("PT0.1S")
NEVER = "postgresql:///never-connected"
REAL_HANDLER = invoice_verification_handler
# 100 invoices in one batch: five need the provider (the generator's mix at its seed).
PAYLOAD: JsonValue = build_tasks(generate_invoices(100), batch_size=100, max_attempts=3)[0][
    "payload"
]
NEED_THE_PROVIDER = 5


def _wired(monkeypatch: pytest.MonkeyPatch, **options: Any) -> tuple[Worker, dict[str, Any]]:
    """A mix worker on the double, and the arguments its invoice handler was built with."""
    seen: dict[str, Any] = {}

    def capture(*args: Any, **kwargs: Any) -> Any:
        seen.update(args=args, kwargs=kwargs)
        return REAL_HANDLER(*args, **kwargs)

    monkeypatch.setattr(benchmarks.worker, "invoice_verification_handler", capture)
    worker = benchmarks.worker.build_worker(
        NEVER, WorkerSettings(_env_file=None), cap=16, call_timeout=TIMEOUT, **options
    )
    return worker, seen


def _run(
    sink: UsageSink | None,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    policy: RoutingPolicy | None = None,
) -> tuple[list[Any], dict[str, int]]:
    """The ledger's intents and the invoices' outcomes of one run of the handler on
    ``PAYLOAD``, its calls recorded in memory and turned into ledger rows by ``sink``."""
    recorder = InMemoryCallRecorder()
    handler = REAL_HANDLER(*args, **(kwargs | {"recorder": recorder}))
    context = TaskContext(
        uuid.UUID(int=1),
        uuid.UUID(int=2),
        1,
        JOB_KIND,
        CancellationSignal(threading.Event()),
        routing_policy=policy,
    )
    result = handler(context, PAYLOAD)
    assert isinstance(result, dict)
    assert isinstance(result["results"], list)
    outcomes: dict[str, int] = {}
    for invoice in result["results"]:
        assert isinstance(invoice, dict)
        key = f"{invoice['status']}:{invoice['reason']}"
        outcomes[key] = outcomes.get(key, 0) + 1
    assert sink is not None
    return [sink.ledger_intent(intent) for intent in recorder.intents], outcomes


def _routes(*flags: str, cap: int = 16) -> benchmarks.worker.RouteMap:
    """The ``RouteMap`` of a worker's route flags, parsed as ``main`` parses them."""
    parser = argparse.ArgumentParser()
    benchmarks.worker.add_route_arguments(parser)
    args = parser.parse_args(list(flags))
    return benchmarks.worker.route_map(args.route, args.route_cap, args.prompt_version, cap=cap)


@pytest.mark.usefixtures("bench_settings")
def test_without_route_flags_the_worker_is_wired_and_records_exactly_as_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker, seen = _wired(monkeypatch)
    assert type(worker) is Worker
    sink = worker._usage
    assert sink is not None
    # The single string, not a one-route map: every route records bench-v1, as before.
    assert sink._prompt_version == "bench-v1"
    assert sink._prompt_versions is None
    assert sink.routes == frozenset({"route-a"})
    assert sink.kinds == (JOB_KIND,)
    assert dict(worker._route_timeouts) == {"route-a": TIMEOUT}
    # Today's construction, written out as it was before the route flags.
    today = UsageSink([JOB_KIND], {"route-a": "bench-double"}, prompt_version="bench-v1")
    today_args = (
        {"route-a": SeparatorReader()},
        [RouteOption("route-a", frozenset({REQUIRED_CAPABILITY}), estimated_cost_units=1)],
        TIMEOUT,
    )
    today_kwargs: dict[str, Any] = {"max_provider_calls_per_attempt": 16}
    assert seen["kwargs"]["route_caps"] is None
    assert seen["args"][1:] == today_args[1:]
    assert _run(sink, seen["args"], seen["kwargs"]) == _run(today, today_args, today_kwargs)
    intents, _ = _run(sink, seen["args"], seen["kwargs"])
    assert len(intents) == NEED_THE_PROVIDER
    assert {(i.route_id, i.provider, i.prompt_version) for i in intents} == {
        ("route-a", "bench-double", "bench-v1")
    }


@pytest.mark.usefixtures("bench_settings")
def test_routes_caps_and_versions_reach_the_sink_the_handler_and_the_route_timeouts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routes = _routes(
        "--route", "route-a", "--route", "route-b",
        "--route-cap", "route-a=1", "--prompt-version", "route-a=v-a",
    )  # fmt: skip
    worker, seen = _wired(monkeypatch, routes=routes)
    sink = worker._usage
    assert sink is not None
    assert sink.routes == frozenset({"route-a", "route-b"})
    assert sink._prompt_versions == {"route-a": "v-a", "route-b": "bench-v1"}
    assert dict(worker._route_timeouts) == {"route-a": TIMEOUT, "route-b": TIMEOUT}
    options = seen["args"][1]
    assert [(o.route_id, o.estimated_cost_units) for o in options] == [
        ("route-a", 1),
        ("route-b", 2),
    ]
    assert dict(seen["kwargs"]["route_caps"]) == {"route-a": 1}
    intents, outcomes = _run(sink, seen["args"], seen["kwargs"])
    # The cap binds on route-a: one call, then the rest go to review. No call moves to
    # route-b (DEC-088, no failover): choose_route still picks the cheapest route.
    assert [(i.route_id, i.prompt_version) for i in intents] == [("route-a", "v-a")]
    assert outcomes["needs_review:provider_call_cap_reached"] == NEED_THE_PROVIDER - 1


@pytest.mark.usefixtures("bench_settings")
def test_a_route_cap_of_0_sends_its_invoices_to_review_with_no_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker, seen = _wired(monkeypatch, routes=_routes("--route-cap", "route-a=0"))
    intents, outcomes = _run(worker._usage, seen["args"], seen["kwargs"])
    assert intents == []
    assert outcomes["needs_review:provider_call_cap_reached"] == NEED_THE_PROVIDER


@pytest.mark.usefixtures("bench_settings")
def test_a_route_the_policy_leaves_out_is_never_called_on_a_two_route_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # route-b is this worker's cheapest route, so choose_route picks it; the policy names
    # only route-a, so route-b's cap is 0 under it (policy_caps) and nothing is called.
    worker, seen = _wired(monkeypatch, routes=_routes("--route", "route-b", "--route", "route-a"))
    policy = parse_policy(
        {
            "version": 1,
            "max_calls_per_attempt": 16,
            "retries_per_call": 0,
            "routes": [{"route_id": "route-a", "timeout_s": 1}],
        }
    )
    intents, outcomes = _run(worker._usage, seen["args"], seen["kwargs"], policy)
    assert intents == []
    assert outcomes["needs_review:provider_call_cap_reached"] == NEED_THE_PROVIDER
    unpoliced, _ = _run(worker._usage, seen["args"], seen["kwargs"])
    assert {i.route_id for i in unpoliced} == {"route-b"}  # without the policy, it is called


@pytest.mark.parametrize(
    ("flags", "refusal"),
    [
        (["--route", "route a"], "--route 'route a' is not a valid route id"),
        (["--route", "route-a", "--route", "route-a"], "--route names a route twice"),
        (["--route-cap", "route-b=1"], "--route-cap names a route that --route does not give"),
        (["--route-cap", "route-a"], "--route-cap takes ID=VALUE"),
        (["--route-cap", "route-a="], "--route-cap takes ID=VALUE"),
        (["--route-cap", "route-a=1", "--route-cap", "route-a=2"], TWICE),
        (["--route-cap", "route-a=17"], CAP_RANGE),
        (["--route-cap", "route-a=-1"], CAP_RANGE),
        (["--route-cap", "route-a=1.5"], CAP_RANGE),
        (["--prompt-version", "route-b=v"], "--prompt-version names a route that --route"),
    ],
)
def test_bad_route_flags_are_refused_naming_the_flag(flags: list[str], refusal: str) -> None:
    with pytest.raises(ValueError, match="^" + re.escape(refusal)):
        _routes(*flags)


def test_the_route_flags_keep_their_order_and_default_to_route_a() -> None:
    assert _routes() == benchmarks.worker.DEFAULT_ROUTES
    assert _routes().default
    given = _routes("--route", "z", "--route", "a", "--route-cap", "a=0")
    assert given.routes == ("z", "a")
    assert dict(given.caps) == {"a": 0}
    assert not given.default


@pytest.mark.usefixtures("bench_settings")
@pytest.mark.parametrize(
    "workload",
    [
        ["--workload", "supplier_totals"],
        ["--provider", "openrouter", "--model", MODEL, "--max-provider-calls", "5", "--dry-run"],
    ],
)
def test_the_route_flags_apply_only_to_the_mix_on_the_double(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workload: list[str],
) -> None:
    monkeypatch.setenv(API_KEY_ENV, SENTINEL)
    budget = ["--budget-file", str(create_budget_file(tmp_path / "budget"))]
    extra = budget if "openrouter" in workload else []
    assert benchmarks.worker.main([*workload, *extra, "--route", "route-b"]) == 1
    assert _error(capsys) == (
        "--route, --route-cap and --prompt-version apply only to the mix workload on the double"
    )


@pytest.mark.usefixtures("bench_settings")
def test_the_route_flags_are_refused_with_the_extract_workload(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    budget = create_budget_file(tmp_path / "budget")
    assert benchmarks.worker.main([*_extract_dry(budget), "--route-cap", "route-a=1"]) == 1
    assert _error(capsys).startswith("--route, --route-cap and --prompt-version apply only")


@pytest.mark.usefixtures("bench_settings")
def test_valid_route_flags_get_as_far_as_the_database_url(
    capsys: pytest.CaptureFixture[str],
) -> None:
    flags = ["--route", "route-a", "--route", "route-b", "--route-cap", "route-b=2"]
    assert benchmarks.worker.main(flags) == 1
    assert _error(capsys) == "ORQESTRA_DATABASE_URL is not set"


@pytest.mark.usefixtures("bench_settings")
def test_build_worker_refuses_routes_outside_the_mix_on_the_double() -> None:
    with pytest.raises(ValueError, match="only the mix workload on the double"):
        benchmarks.worker.build_worker(
            NEVER,
            WorkerSettings(_env_file=None),
            cap=16,
            call_timeout=TIMEOUT,
            workload=benchmarks.worker.WorkloadName.SUPPLIER_TOTALS,
            routes=_routes("--route", "route-b"),
        )


@pytest.mark.usefixtures("bench_settings")
def test_the_openrouter_mix_worker_passes_its_route_timeout(tmp_path: Path) -> None:
    # No network and no key: a dry run on the canned transport, environ empty.
    choice = ProviderChoice(
        name=ProviderName.OPENROUTER, model=MODEL, max_provider_calls=5, dry_run=True
    )
    worker = benchmarks.worker.build_worker(
        NEVER,
        WorkerSettings(_env_file=None),
        cap=16,
        call_timeout=TIMEOUT,
        choice=choice,
        budget_file=create_budget_file(tmp_path / "budget"),
        environ={},
    )
    assert dict(worker._route_timeouts) == {"route-a": TIMEOUT}


@pytest.mark.usefixtures("bench_settings")
def test_the_extract_worker_passes_no_route_timeouts(tmp_path: Path) -> None:
    # Its handler does not apply a policy's caps, so it serves no policy job.
    choice = ProviderChoice(
        name=ProviderName.OPENROUTER, model=MODEL, max_provider_calls=50, dry_run=True
    )
    worker = benchmarks.worker.build_worker(
        NEVER,
        WorkerSettings(_env_file=None),
        cap=12,
        call_timeout=TIMEOUT,
        choice=choice,
        budget_file=create_budget_file(tmp_path / "budget"),
        environ={},
        workload=benchmarks.worker.WorkloadName.EXTRACT,
        documents=10,
        seed=7,
    )
    assert worker._usage is not None
    assert dict(worker._route_timeouts) == {}


@pytest.mark.usefixtures("bench_settings")
def test_the_supplier_totals_worker_is_unchanged() -> None:
    worker = benchmarks.worker.build_worker(
        NEVER,
        WorkerSettings(_env_file=None),
        cap=16,
        call_timeout=TIMEOUT,
        workload=benchmarks.worker.WorkloadName.SUPPLIER_TOTALS,
    )
    assert worker._usage is None
    assert dict(worker._route_timeouts) == {}


@pytest.mark.usefixtures("bench_settings")
def test_a_slowed_mix_worker_passes_its_route_timeouts() -> None:
    worker = _built(0.2)
    assert isinstance(worker, benchmarks.worker._SlowMotionWorker)
    assert dict(worker._route_timeouts) == {"route-a": TIMEOUT}


@pytest.mark.usefixtures("bench_settings")
def test_the_fault_worker_shares_the_wiring_and_takes_the_route_flags() -> None:
    plain = benchmarks.faults.build_worker(
        NEVER, WorkerSettings(_env_file=None), cap=16, call_timeout=TIMEOUT
    )
    assert plain._usage is not None
    assert plain._usage._prompt_version == "bench-v1"
    assert plain._usage._prompt_versions is None
    assert dict(plain._route_timeouts) == {"route-a": TIMEOUT}
    routed = benchmarks.faults.build_worker(
        NEVER,
        WorkerSettings(_env_file=None),
        cap=16,
        call_timeout=TIMEOUT,
        routes=_routes("--route", "route-a", "--route", "route-b", "--prompt-version", "route-b=v"),
    )
    assert routed._usage is not None
    assert routed._usage.routes == frozenset({"route-a", "route-b"})
    assert routed._usage._prompt_versions == {"route-a": "bench-v1", "route-b": "v"}
    assert dict(routed._route_timeouts) == {"route-a": TIMEOUT, "route-b": TIMEOUT}


@pytest.mark.usefixtures("bench_settings")
def test_the_fault_worker_refuses_bad_route_flags_before_anything_else(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert benchmarks.faults.main(["--route-cap", "route-b=1"]) == 1
    assert _error(capsys).startswith("--route-cap names a route that --route does not give")


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
