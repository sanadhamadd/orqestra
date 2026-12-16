"""The benchmark worker for the ``invoice`` profile: ``python -m benchmarks.worker``.

Not packaged, and registered nowhere: ``orqestra worker run`` still runs only
the diagnostics (DEC-062). It is built like the process-level test worker
(``tests/integration/worker_process.py``): a real ``Worker`` under
``run_until_signalled``, so SIGTERM and SIGINT stop it gracefully (DEC-049),
with its timing from the ``ORQESTRA_WORKER_*`` variables and its database from
``ORQESTRA_DATABASE_URL``, exactly as the shipped command reads them.

It runs ``invoice_verification_handler`` on one route, ``route-a``, answered by
``SeparatorReader``. That double is billable, so every call goes through the
worker's ``UsageSink`` into the usage ledger at tier T3 (DEC-057 to DEC-059),
as a real provider's would. It answers at once and never touches a network,
so nothing measured with it says anything about a real provider's latency,
cost or reliability.

With ``--provider openrouter`` the route is answered by the OpenRouter adapter
instead (DEC-071, ``benchmarks.live``): only with ``--dry-run`` (canned responses,
no network, no cost) or ``--allow-live-calls`` (real, billable calls, an explicit
opt-in that needs a spend-limited key), always with ``--model``, ``--max-provider-calls`` and a
``--budget-file`` the harness has already created. Every call then reserves one of
the cell's calls before its intent is recorded; with none left the attempt fails
closed (``ProviderCallBudgetExhausted``). A dry run never reads the key; a live run
reads ``ORQESTRA_OPENROUTER_API_KEY`` from the environment, never from ``.env``.

With ``--workload extract`` it runs the document extraction workload instead
(``benchmarks.extract``, job kind ``invoice_extraction``): every document goes to the
OpenRouter adapter's ``extract`` call, so the extract workload accepts only
``--provider openrouter``. Its calls go through the same sink, budget and cap, and the
ledger records the extraction prompt's version. A dry run is given the cell's
``--documents`` and ``--seed``, regenerates the same documents and answers each with
its oracle reply (``live.perfect_replies``). The default workload, ``mix``, is the
invoice verification above, unchanged.

The extract workload calls a document again inside the attempt after a throttled
try (``extract.DocumentRetry``, DEC-073), within the attempt's cap and its time, which
the worker derives from its settings (``attempt_time``). With ``--rate-limit-per-s``
and ``--rate-limit-file`` (always together, extract only) every try first takes a slot
of the cell's shared pace (``benchmarks.ratelimit``); the file is created on first use.
Without them nothing is paced.

Before it connects, it checks the provider flags, then with
``check_provider_call_budget`` that the call cap, each call's timeout and the
usage handoffs fit in the execution timeout, and exits 1 if they do not.
"""

import argparse
import functools
import json
import logging
import math
import os
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter, ValidationError

from benchmarks import extract, ratelimit
from benchmarks.live import (
    DOUBLE,
    BudgetedRecorder,
    CallBudget,
    OpenRouterWiring,
    ProviderChoice,
    ProviderName,
    canned_requests_line,
    openrouter_wiring,
    perfect_replies,
)
from benchmarks.provider import SeparatorReader
from orqestra.calls.provider import Provider
from orqestra.calls.recording import ProviderCallRecorder
from orqestra.calls.routing import RouteOption
from orqestra.domain.jobs import JsonValue
from orqestra.logging import configure_logging
from orqestra.worker.builtin import SUPPLIER_TOTALS_HANDLERS
from orqestra.worker.handlers import Handler, HandlerRegistry, StagedHandlers, TaskContext
from orqestra.worker.runtime import Worker, connect_supervisor
from orqestra.worker.settings import WorkerSettings
from orqestra.worker.shutdown import run_until_signalled
from orqestra.worker.usage import UsageSink, check_provider_call_budget, usage_handoff_bound
from orqestra.workloads.invoice.handler import JOB_KIND, invoice_verification_handler
from orqestra.workloads.invoice.verify import REQUIRED_CAPABILITY
from orqestra.workloads.supplier_totals.totals import JOB_KIND as SUPPLIER_TOTALS_KIND

DATABASE_URL_ENV = "ORQESTRA_DATABASE_URL"
ROUTE = "route-a"
PROVIDER = "bench-double"
PROMPT_VERSION = "bench-v1"
DEFAULT_CAP = 16
DEFAULT_CALL_TIMEOUT = "PT0.1S"
INVOICE_DELAY_MAX = 1.0  # seconds per invoice: the dashboard uses 0.2
DELAY_STEP = 0.1  # the slow-motion wait checks cancellation and stopping this often
logger = logging.getLogger("benchmarks.worker")


class WorkloadName(StrEnum):
    MIX = "mix"
    EXTRACT = "extract"
    SUPPLIER_TOTALS = "supplier_totals"  # the built-in staged kind, for drill d5


_DURATION = TypeAdapter(timedelta)


def parse_duration(text: str) -> timedelta:
    """An ISO 8601 duration such as ``PT0.1S``, parsed as the worker settings parse theirs."""
    try:
        return _DURATION.validate_python(text)
    except ValidationError:
        msg = f"not an ISO 8601 duration: {text!r}"
        raise argparse.ArgumentTypeError(msg) from None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.worker", description=__doc__)
    parser.add_argument(
        "--cap", type=int, default=DEFAULT_CAP, help="provider calls allowed per attempt"
    )
    parser.add_argument(
        "--call-timeout",
        type=parse_duration,
        default=parse_duration(DEFAULT_CALL_TIMEOUT),
        help="each provider call's timeout, as an ISO 8601 duration",
    )
    parser.add_argument(
        "--provider",
        type=ProviderName,
        choices=list(ProviderName),
        default=ProviderName.DOUBLE,
        help="what answers the calls: the offline double (default) or openrouter (DEC-071)",
    )
    parser.add_argument("--model", help="openrouter: the model slug")
    parser.add_argument(
        "--max-provider-calls", type=int, help="openrouter: the most calls the whole cell makes"
    )
    parser.add_argument(
        "--budget-file",
        type=Path,
        help="openrouter: the cell's call counter, created by the harness",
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
        "--workload",
        type=WorkloadName,
        choices=list(WorkloadName),
        default=WorkloadName.MIX,
        help="mix: invoice verification (default); extract: the model reads every document; "
        "supplier_totals: the built-in staged kind, no provider (drill d5)",
    )
    parser.add_argument("--documents", type=int, help="extract dry run: the cell's document count")
    parser.add_argument("--seed", type=int, help="extract dry run: the cell's document seed")
    parser.add_argument(
        "--rate-limit-per-s",
        type=float,
        help="extract: the most calls a second the whole cell starts (absent: no pace)",
    )
    parser.add_argument(
        "--rate-limit-file",
        type=Path,
        help="extract: the cell's shared pace file, created on first use",
    )
    parser.add_argument(
        "--invoice-delay",
        type=float,
        default=0.0,
        help="mix: seconds each invoice waits before it is verified, for the dashboard's slow "
        "motion; supplier_totals: seconds per item of a part and per input of a combine step "
        f"(0 to {INVOICE_DELAY_MAX:g}; default 0, no wait)",
    )
    return parser


def choice_of(args: argparse.Namespace) -> ProviderChoice:
    return ProviderChoice(
        name=args.provider,
        model=args.model,
        max_provider_calls=args.max_provider_calls,
        allow_live_calls=args.allow_live_calls,
        dry_run=args.dry_run,
    )


def provider_refusal(
    choice: ProviderChoice, budget_file: Path | None, environ: Mapping[str, str]
) -> str | None:
    """Why the provider flags may not run, or ``None``; checked before anything is built."""
    refusal = choice.refusal(environ)
    if refusal is not None:
        return refusal
    if choice.openrouter and (budget_file is None or not budget_file.is_file()):
        return "the call budget file must already exist; the harness creates it (--budget-file)"
    if not choice.openrouter and budget_file is not None:
        return "--budget-file applies only to --provider openrouter"
    return None


def workload_refusal(
    workload: WorkloadName, choice: ProviderChoice, documents: int | None, seed: int | None
) -> str | None:
    """Why the workload flags may not run, or ``None``."""
    if workload is not WorkloadName.EXTRACT:
        if documents is not None or seed is not None:
            return "--documents and --seed apply only to --workload extract"
        if workload is WorkloadName.SUPPLIER_TOTALS and choice.openrouter:
            return "--workload supplier_totals makes no provider call: it runs on the double only"
        return None
    if not choice.openrouter:
        return "--workload extract needs --provider openrouter: the double reads amounts only"
    given = documents is not None and seed is not None
    if choice.dry_run and (not given or documents is None or documents < 1):
        return "an extract dry run needs --documents (a positive count) and --seed"
    if not choice.dry_run and (documents is not None or seed is not None):
        return "--documents and --seed apply only to an extract dry run"
    return None


def rate_limit_refusal(
    workload: WorkloadName, per_s: float | None, path: Path | None
) -> str | None:
    """Why the pace flags may not run, or ``None``."""
    if per_s is None and path is None:
        return None
    if per_s is None or path is None:
        return "--rate-limit-per-s and --rate-limit-file go together"
    if workload is not WorkloadName.EXTRACT:
        return "--rate-limit-per-s applies only to --workload extract"
    try:
        ratelimit.check_rate(per_s)
    except ValueError as exc:
        return f"--rate-limit-per-s: {exc}"
    if not path.parent.is_dir():
        return "--rate-limit-file must be in an existing directory"
    return None


def invoice_delay_refusal(workload: WorkloadName, delay: float) -> str | None:
    """Why ``--invoice-delay`` may not run, or ``None``."""
    if not math.isfinite(delay) or not 0 <= delay <= INVOICE_DELAY_MAX:
        return f"--invoice-delay must be between 0 and {INVOICE_DELAY_MAX:g} seconds"
    if delay > 0 and workload is WorkloadName.EXTRACT:
        return "--invoice-delay applies only to --workload mix or supplier_totals"
    return None


class StopFlag:
    """A stop request the slow-motion wait reads, set without taking any lock.

    ``request_stop`` runs inside the signal handler, which must take no lock (DEC-049,
    ``orqestra.worker.shutdown``): a ``threading.Event`` would take its condition's lock
    when set. One attribute assignment takes none, and the wait reads the flag at least
    every ``DELAY_STEP`` seconds.
    """

    __slots__ = ("requested",)

    def __init__(self) -> None:
        self.requested = False


def slowed(handler: Handler, delay: float, stopping: StopFlag) -> Handler:
    """``handler``, after a wait of ``delay`` seconds per invoice of a batch payload.

    The dashboard's slow motion: the wait runs on the handler thread, inside the attempt,
    while the supervisor keeps renewing the lease. It is checked every ``DELAY_STEP``
    seconds and ends at once when the task's cancellation is observed (the unchanged
    handler then raises ``HandlerCancelled``) or the worker is asked to stop (the task
    then finishes at full speed within the drain, DEC-049). A payload that is not a batch
    is passed straight through, so the handler still judges it.
    """

    def run(context: TaskContext, payload: JsonValue) -> JsonValue:
        _slow_motion(context, payload, "items", delay, stopping)
        return handler(context, payload)

    return run


def _slow_motion(
    context: TaskContext, payload: JsonValue, field: str, delay: float, stopping: StopFlag
) -> None:
    """``slowed``'s wait: ``delay`` seconds per element of ``payload[field]``, if a list."""
    elements = payload.get(field) if isinstance(payload, dict) else None
    if isinstance(elements, list):
        deadline = time.monotonic() + delay * len(elements)
        while not stopping.requested:
            left = deadline - time.monotonic()
            if left <= 0 or context.cancellation.wait(min(DELAY_STEP, left)):
                break


def _staged_slowed_by(handler: Handler, field: str, delay: float, stopping: StopFlag) -> Handler:
    def run(context: TaskContext, payload: JsonValue) -> JsonValue:
        _slow_motion(context, payload, field, delay, stopping)
        return handler(context, payload)

    return run


def staged_slowed(handlers: StagedHandlers, delay: float, stopping: StopFlag) -> StagedHandlers:
    """``handlers`` with ``slowed``'s wait: per item of a part, per input of a combine step.

    Drill d5 kills workers during a part and during a combine step; without the wait the
    pure supplier totals finish both in microseconds and no kill finds a running attempt.
    """
    return StagedHandlers(
        part=_staged_slowed_by(handlers.part, "items", delay, stopping),
        combine=_staged_slowed_by(handlers.combine, "inputs", delay, stopping),
    )


class _SlowMotionWorker(Worker):
    """A worker whose stop request also ends its handler's slow-motion wait.

    Handlers are not told about shutdown (DEC-049), so this is how ``slowed`` learns of
    one: ``stop_on_signal`` calls ``request_stop``, which sets ``stopping`` first. Like
    ``Worker.request_stop`` it takes no lock: it only assigns the flag.
    """

    def __init__(self, *, stopping: StopFlag, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._stopping = stopping

    def request_stop(self) -> None:
        self._stopping.requested = True
        super().request_stop()


def attempt_time(settings: WorkerSettings, call_timeout: timedelta) -> extract.AttemptTime:
    """What one attempt's calls may use: the execution timeout less the fence margin and
    one handoff bound (the claim), each call its timeout and two handoffs (DEC-073)."""
    handoff = usage_handoff_bound(settings)
    return extract.AttemptTime(
        budget=max(settings.execution_timeout - settings.fence_margin - handoff, timedelta(0)),
        per_call=call_timeout + 2 * handoff,
    )


def build_worker(
    url: str,
    settings: WorkerSettings,
    *,
    cap: int,
    call_timeout: timedelta,
    choice: ProviderChoice = DOUBLE,
    budget_file: Path | None = None,
    environ: Mapping[str, str] = os.environ,
    wiring: list[OpenRouterWiring] | None = None,
    workload: WorkloadName = WorkloadName.MIX,
    documents: int | None = None,
    seed: int | None = None,
    pace: ratelimit.RateLimiter | None = None,
    invoice_delay: float = 0.0,
) -> Worker:
    """A worker running one job kind, its provider behind a ``UsageSink``.

    The ``mix`` workload runs only ``invoice_verification``, on the double by default.
    For OpenRouter the sink's recorder is wrapped in a ``BudgetedRecorder`` on
    ``budget_file``; the wiring is appended to ``wiring`` when given, so the caller
    can read a dry run's request count. The ``extract`` workload runs only
    ``invoice_extraction`` on OpenRouter (``workload_refusal`` has been checked), with
    the per-document retry and, given ``pace``, the cell's shared pace. With an
    ``invoice_delay`` above 0 (the mix only), the handler is ``slowed`` and the worker can
    end that wait on a stop; at 0, the default, both are exactly as without the option.
    """
    if invoice_delay and workload is WorkloadName.EXTRACT:
        msg = "only the mix workload and the supplier_totals workload are slowed"
        raise ValueError(msg)
    if workload is WorkloadName.SUPPLIER_TOTALS:
        if choice.openrouter or pace is not None:
            msg = "the supplier_totals workload makes no provider call and is not paced"
            raise ValueError(msg)
        return _staged_worker(url, settings, invoice_delay)
    if workload is WorkloadName.EXTRACT:
        return _extract_worker(
            url,
            settings,
            cap=cap,
            call_timeout=call_timeout,
            choice=choice,
            budget_file=budget_file,
            environ=environ,
            wiring=wiring,
            documents=documents,
            seed=seed,
            pace=pace,
        )
    if pace is not None:
        msg = "only the extract workload is paced"
        raise ValueError(msg)
    provider: Provider
    recorder: ProviderCallRecorder
    if choice.openrouter:
        assert budget_file is not None
        assert choice.max_provider_calls is not None
        wired = openrouter_wiring(choice, ROUTE, environ)
        if wiring is not None:
            wiring.append(wired)
        provider = wired.provider
        sink = UsageSink(
            [JOB_KIND],
            {ROUTE: wired.provider_name},
            {ROUTE: wired.model},
            prompt_version=wired.prompt_version,
        )
        recorder = BudgetedRecorder(
            sink.recorder, CallBudget(budget_file, choice.max_provider_calls)
        )
    else:
        provider = SeparatorReader()
        sink = UsageSink([JOB_KIND], {ROUTE: PROVIDER}, prompt_version=PROMPT_VERSION)
        recorder = sink.recorder
    handler = invoice_verification_handler(
        {ROUTE: provider},
        [RouteOption(ROUTE, frozenset({REQUIRED_CAPABILITY}), estimated_cost_units=1)],
        call_timeout,
        max_provider_calls_per_attempt=cap,
        recorder=recorder,
    )
    connect = functools.partial(connect_supervisor, url, settings)
    if invoice_delay <= 0:
        return Worker(
            registry=HandlerRegistry({JOB_KIND: handler}),
            settings=settings,
            connect=connect,
            usage=sink,
        )
    stopping = StopFlag()
    return _SlowMotionWorker(
        stopping=stopping,
        registry=HandlerRegistry({JOB_KIND: slowed(handler, invoice_delay, stopping)}),
        settings=settings,
        connect=connect,
        usage=sink,
    )


def _staged_worker(url: str, settings: WorkerSettings, delay: float) -> Worker:
    """A worker for the built-in ``supplier_totals`` kind only: no provider, no usage sink."""
    connect = functools.partial(connect_supervisor, url, settings)
    if delay <= 0:
        return Worker(
            registry=HandlerRegistry({SUPPLIER_TOTALS_KIND: SUPPLIER_TOTALS_HANDLERS}),
            settings=settings,
            connect=connect,
        )
    stopping = StopFlag()
    return _SlowMotionWorker(
        stopping=stopping,
        registry=HandlerRegistry(
            {SUPPLIER_TOTALS_KIND: staged_slowed(SUPPLIER_TOTALS_HANDLERS, delay, stopping)}
        ),
        settings=settings,
        connect=connect,
    )


def _extract_worker(
    url: str,
    settings: WorkerSettings,
    *,
    cap: int,
    call_timeout: timedelta,
    choice: ProviderChoice,
    budget_file: Path | None,
    environ: Mapping[str, str],
    wiring: list[OpenRouterWiring] | None,
    documents: int | None,
    seed: int | None,
    pace: ratelimit.RateLimiter | None,
) -> Worker:
    assert choice.openrouter
    assert budget_file is not None
    assert choice.max_provider_calls is not None
    replies = None
    if choice.dry_run:
        assert documents is not None
        assert seed is not None
        replies = perfect_replies(documents, seed)
    wired = openrouter_wiring(
        choice, ROUTE, environ, prompt_version=extract.PROMPT_VERSION, replies=replies
    )
    if wiring is not None:
        wiring.append(wired)
    sink = UsageSink(
        [extract.JOB_KIND],
        {ROUTE: wired.provider_name},
        {ROUTE: wired.model},
        prompt_version=wired.prompt_version,
    )
    recorder = BudgetedRecorder(sink.recorder, CallBudget(budget_file, choice.max_provider_calls))
    handler: Handler = extract.extraction_handler(
        wired.provider,
        ROUTE,
        call_timeout,
        max_provider_calls_per_attempt=cap,
        recorder=recorder,
        retry=extract.DocumentRetry(),
        pace=pace,
        attempt_time=attempt_time(settings, call_timeout),
    )
    return Worker(
        registry=HandlerRegistry({extract.JOB_KIND: handler}),
        settings=settings,
        connect=functools.partial(connect_supervisor, url, settings),
        usage=sink,
    )


def _refuse(message: str) -> int:
    print(json.dumps({"status": "error", "error": message}))
    return 1


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    choice = choice_of(args)
    refusal = (
        provider_refusal(choice, args.budget_file, os.environ)
        or workload_refusal(args.workload, choice, args.documents, args.seed)
        or rate_limit_refusal(args.workload, args.rate_limit_per_s, args.rate_limit_file)
        or invoice_delay_refusal(args.workload, args.invoice_delay)
    )
    if refusal is not None:
        return _refuse(refusal)
    try:
        settings = WorkerSettings(_env_file=None)
    except ValidationError as exc:
        fields = sorted({".".join(map(str, error["loc"])) for error in exc.errors()})
        return _refuse(f"invalid ORQESTRA_WORKER_* settings: {', '.join(fields)}")
    try:
        check_provider_call_budget(
            settings,
            max_provider_calls_per_attempt=args.cap,
            provider_call_timeout=args.call_timeout,
        )
    except (TypeError, ValueError) as exc:
        return _refuse(f"refused: {exc}")
    url = os.environ.get(DATABASE_URL_ENV, "").strip()
    if not url:
        return _refuse(f"{DATABASE_URL_ENV} is not set")
    configure_logging("INFO")
    wiring: list[OpenRouterWiring] = []
    worker = build_worker(
        url,
        settings,
        cap=args.cap,
        call_timeout=args.call_timeout,
        choice=choice,
        budget_file=args.budget_file,
        wiring=wiring,
        workload=args.workload,
        documents=args.documents,
        seed=args.seed,
        pace=None
        if args.rate_limit_file is None
        else ratelimit.RateLimiter(args.rate_limit_file, args.rate_limit_per_s),
        invoice_delay=args.invoice_delay,
    )
    if args.invoice_delay > 0:
        logger.info(
            f"slow_motion: each invoice waits {args.invoice_delay:g} s before it is verified",
            extra={"event": "slow_motion"},
        )
    run_until_signalled(worker)  # until a signal stops it, or the process ends
    for wired in wiring:
        line = canned_requests_line(wired.canned)
        if line is not None:
            print(line, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
