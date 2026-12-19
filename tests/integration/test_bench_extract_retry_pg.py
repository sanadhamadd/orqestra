"""The per-document retry against PostgreSQL (DEC-073): a provider that throttles for a window.

The last test climbs the escalation ladder (P2c-3b): a real worker with a usage sink over
two routes runs a job whose stored policy has a ladder, and the ledger and the usage
report see each rung and the climb.

Two in-process workers run the extraction handler on the real adapter, behind a transport
that wraps ``CannedTransport`` and answers HTTP 429 to a window of requests. As in
``test_worker_usage_pg.py``, the watchdog only records and ``terminate`` raises. No live
call is made and no socket is opened.
"""

import functools
import threading
from datetime import timedelta
from pathlib import Path
from typing import Any, NoReturn

import psycopg
import pytest
from psycopg.rows import TupleRow
from pydantic import SecretStr

from benchmarks import extract, worker
from benchmarks.documents import DEFAULT_SEED, document_texts, generate_documents
from benchmarks.generate import build_tasks
from benchmarks.live import (
    DRY_RUN_CREDENTIAL,
    OPENROUTER,
    BudgetedRecorder,
    CallBudget,
    CannedTransport,
    create_budget_file,
    document_key,
    read_budget_file,
)
from benchmarks.run import submit
from orqestra.aggregation.usage import RungUsage, fold_escalations, fold_rung_usage
from orqestra.calls.provider import ProviderTransientError, ProviderUsage, TransientCode
from orqestra.calls.route_policy import parse_policy
from orqestra.domain.jobs import JobSubmission, TaskSpec
from orqestra.persistence.jobs import submit_job
from orqestra.persistence.snapshots import job_batch_snapshot
from orqestra.providers.openrouter import (
    ExtractionReport,
    ExtractionRequest,
    OpenRouterConfig,
    OpenRouterProvider,
)
from orqestra.worker.fence import ExitCode, Watchdog
from orqestra.worker.handlers import HandlerRegistry
from orqestra.worker.runtime import Worker, connect_supervisor
from orqestra.worker.settings import WorkerSettings
from orqestra.worker.usage import UsageSink
from tests.integration.test_worker_process import ENVIRONMENT
from tests.integration.test_worker_runtime import Terminated, eventually

pytestmark = pytest.mark.integration

MODEL = "vendor/model-a"
THROTTLED_DOCUMENTS = generate_documents(20, DEFAULT_SEED)
THROTTLED_BATCH = 5
# The 4th to the 8th request are refused with HTTP 429: at most five in one attempt, so
# every throttled try fits the cap's spare slots and a document's tries.
REFUSED = range(3, 8)


class Refused:
    """An HTTP 429 with an empty body, as a throttling provider answers."""

    status = 429

    def read(self, max_bytes: int, deadline: Any) -> bytes:
        return b""

    def close(self) -> None:
        return None


class Throttling:
    """``CannedTransport`` behind a window of 429s, counted over every request."""

    def __init__(self, inner: CannedTransport) -> None:
        self.inner = inner
        self.lock = threading.Lock()
        self.seen = 0
        self.refused = 0

    def post(self, **request: Any) -> Any:
        with self.lock:
            number = self.seen
            self.seen += 1
            if number in REFUSED:
                self.refused += 1
                return Refused()
        return self.inner.post(**request)


def throttled_worker(
    url: str, settings: WorkerSettings, transport: Throttling, budget: Path
) -> tuple[Worker, list[BaseException]]:
    """A worker as ``benchmarks.worker`` builds the extract one, on ``transport``, in this
    process: its watchdog only records, and ``terminate`` raises."""
    config = OpenRouterConfig(
        credential=SecretStr(DRY_RUN_CREDENTIAL), route_models={worker.ROUTE: MODEL}
    )
    sink = UsageSink(
        [extract.JOB_KIND],
        {worker.ROUTE: OPENROUTER},
        {worker.ROUTE: MODEL},
        prompt_version=extract.PROMPT_VERSION,
    )
    call_timeout = timedelta(seconds=1)
    handler = extract.extraction_handler(
        OpenRouterProvider(config, transport),
        worker.ROUTE,
        call_timeout,
        max_provider_calls_per_attempt=THROTTLED_BATCH + 5,
        recorder=BudgetedRecorder(sink.recorder, CallBudget(budget, 200)),
        retry=extract.DocumentRetry(
            base=timedelta(milliseconds=50), maximum=timedelta(milliseconds=200)
        ),
        attempt_time=worker.attempt_time(settings, call_timeout),
    )

    def terminate(code: ExitCode, event: str, message: str, context: Any) -> NoReturn:
        raise Terminated(event)

    failures: list[BaseException] = []
    built = Worker(
        registry=HandlerRegistry({extract.JOB_KIND: handler}),
        settings=settings,
        connect=functools.partial(connect_supervisor, url, settings),
        watchdog=Watchdog(terminate=lambda expiry: None),
        terminate=terminate,
        usage=sink,
    )
    return built, failures


def test_a_throttled_window_is_retried_per_document_and_the_cell_completes(
    db: psycopg.Connection[TupleRow],
    schema_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key, value in ENVIRONMENT.items():
        monkeypatch.setenv(key, value)
    settings = WorkerSettings(_env_file=None)
    tasks = build_tasks(document_texts(THROTTLED_DOCUMENTS), THROTTLED_BATCH, 3)
    job_id, _ = submit(schema_url, extract.JOB_KIND, tasks, tmp_path)
    replies = {
        document_key(document.text): extract.canonical_reply(document.expected)
        for document in THROTTLED_DOCUMENTS
    }
    transport = Throttling(CannedTransport(replies))
    budget = create_budget_file(tmp_path / "budget")
    fleet = [throttled_worker(schema_url, settings, transport, budget) for _ in range(2)]
    threads = []
    for built, failures in fleet:

        def run(built: Worker = built, failures: list[BaseException] = failures) -> None:
            try:
                built.run()
            except BaseException as exc:  # reported below
                failures.append(exc)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        threads.append(thread)
    try:
        eventually(
            lambda: db.execute(
                "SELECT count(*) = 0 FROM tasks WHERE job_id = %s AND state <> 'succeeded'",
                (job_id,),
            ).fetchone()[0],  # type: ignore[index]
            "every task succeeded",
            timeout=60,
        )
    finally:
        for built, _ in fleet:
            built.request_stop()
        for thread in threads:
            thread.join(20)
    assert not any(thread.is_alive() for thread in threads)
    assert [failures for _, failures in fleet] == [[], []]

    documents = len(THROTTLED_DOCUMENTS)
    assert transport.refused == len(REFUSED)
    # No engine retry: one attempt per task, and no answered document was called again.
    attempts = db.execute(
        "SELECT count(*), count(DISTINCT a.task_id) FROM attempts a "
        "JOIN tasks t ON t.id = a.task_id WHERE t.job_id = %s",
        (job_id,),
    ).fetchone()
    assert attempts == (len(tasks), len(tasks))
    assert transport.inner.requests == documents
    answered = db.execute(
        "SELECT c.item_index, count(*) FROM provider_calls c JOIN provider_call_results r "
        "ON r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq "
        "WHERE c.job_id = %s AND r.outcome = 'answered' GROUP BY c.item_index",
        (job_id,),
    ).fetchall()
    assert sorted(answered) == [(index, 1) for index in range(documents)]
    # Every throttled try is a failed, charged ledger call in the same, succeeded attempt.
    failed = db.execute(
        "SELECT r.failure_code, a.state FROM provider_calls c "
        "JOIN provider_call_results r ON r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq "
        "JOIN attempts a ON a.id = c.attempt_id WHERE c.job_id = %s AND r.outcome = 'failed'",
        (job_id,),
    ).fetchall()
    assert failed == [("rate_limited", "succeeded")] * len(REFUSED)
    assert read_budget_file(budget) == documents + len(REFUSED)

    gate = extract.extraction_gate(db, job_id, documents, clean=True)
    assert [check for check in gate if not check["passed"]] == []
    usage = next(check for check in gate if check["name"] == "extraction_usage")
    assert usage["detail"]["succeeded_retried"] == len(REFUSED)
    block = extract.extraction_block(
        db,
        job_id,
        [document.expected for document in THROTTLED_DOCUMENTS],
        [document.expected_status for document in THROTTLED_DOCUMENTS],
        extract.CANNED_PRICES,
    )
    assert block["documents_processed"] == documents
    assert block["accuracy"]["overall"] == 1.0
    assert block["retries"] == 0
    assert block["calls"]["retried_in_attempt"] == len(REFUSED)
    assert block["transient_errors"]["rate_limited"] == len(REFUSED)
    assert block["calls"]["answered"] == documents


# --- the ladder (P2c-3b) ---------------------------------------------------------------------

LADDER_DOCUMENTS = generate_documents(2, DEFAULT_SEED)
RUNG_1 = "route-b"
LADDER_POLICY = parse_policy(
    {
        "version": 2,
        "routes": [
            {"route_id": worker.ROUTE, "max_calls_per_attempt": 4, "timeout_s": 30},
            {"route_id": RUNG_1, "max_calls_per_attempt": 4, "timeout_s": 30},
        ],
        "ladder": [worker.ROUTE, RUNG_1],
        "escalate_on": ["reply_unusable"],
        "agreement_triggers": [],
        "second_read_on_rung0": False,
        "max_calls_per_attempt": 8,
        "retries_per_call": 1,
    },
    ladders=True,
)


class ByDocument:
    """An extractor answering each document from its own script: a step is a reply's text
    (``None``: no text), ``"perfect"`` (the document's canonical reply) or an exception."""

    def __init__(self, steps: dict[str, list[object]]) -> None:
        self.steps = steps
        self.lock = threading.Lock()

    def extract(self, request: ExtractionRequest) -> ExtractionReport:
        with self.lock:
            step = self.steps[request.document].pop(0)
        if isinstance(step, BaseException):
            raise step
        if step == "perfect":
            document = next(d for d in LADDER_DOCUMENTS if d.text == request.document)
            step = extract.canonical_reply(document.expected)
        return ExtractionReport(
            content=step,  # type: ignore[arg-type]
            usage=ProviderUsage("0.0002", "openrouter_credits"),
            model_served=MODEL,
            generation_id="gen-1",
            input_tokens=300,
            output_tokens=90,
            latency_ms=800,
        )


def test_a_document_climbs_the_ladder_with_a_retried_rung_1_call(
    db: psycopg.Connection[TupleRow], schema_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Document 0's rung-0 reply is cut off, so it climbs; rung 1 is throttled once, then
    answers. Document 1 is answered at rung 0. Calls: 0 (rung 0), 1 and 2 (rung 1, both
    from call 0), 3 (rung 0)."""
    for key, value in ENVIRONMENT.items():
        monkeypatch.setenv(key, value)
    settings = WorkerSettings(_env_file=None)
    first, second = (document.text for document in LADDER_DOCUMENTS)
    rung0 = ByDocument({first: [None], second: ["perfect"]})
    rung1 = ByDocument(
        {first: [ProviderTransientError(TransientCode.RATE_LIMITED), "perfect"], second: []}
    )
    spec = TaskSpec("batch-0", {"offset": 0, "items": [first, second]}, 3)
    job_id = submit_job(
        db, JobSubmission(extract.JOB_KIND, (spec,), routing_policy=LADDER_POLICY)
    ).job.id
    sink = UsageSink(
        [extract.JOB_KIND],
        {worker.ROUTE: OPENROUTER, RUNG_1: OPENROUTER},
        prompt_version=extract.PROMPT_VERSION,
    )
    call_timeout = timedelta(seconds=1)
    handler = extract.extraction_handler(
        rung0,
        worker.ROUTE,
        call_timeout,
        max_provider_calls_per_attempt=8,
        recorder=sink.recorder,
        retry=extract.DocumentRetry(
            base=timedelta(milliseconds=50), maximum=timedelta(milliseconds=200)
        ),
        attempt_time=worker.attempt_time(settings, call_timeout),
        extractors={RUNG_1: rung1},
    )

    def terminate(code: ExitCode, event: str, message: str, context: Any) -> NoReturn:
        raise Terminated(event)

    built = Worker(
        registry=HandlerRegistry({extract.JOB_KIND: handler}),
        settings=settings,
        connect=functools.partial(connect_supervisor, schema_url, settings),
        watchdog=Watchdog(terminate=lambda expiry: None),
        terminate=terminate,
        usage=sink,
        route_timeouts={worker.ROUTE: call_timeout, RUNG_1: call_timeout},
    )
    failures: list[BaseException] = []

    def run() -> None:
        try:
            built.run()
        except BaseException as exc:  # reported below
            failures.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        eventually(
            lambda: db.execute(
                "SELECT count(*) = 0 FROM tasks WHERE job_id = %s AND state <> 'succeeded'",
                (job_id,),
            ).fetchone()[0],  # type: ignore[index]
            "the task succeeded",
            timeout=60,
        )
    finally:
        built.request_stop()
        thread.join(20)
    assert not thread.is_alive()
    assert failures == []

    calls = db.execute(
        "SELECT c.call_seq, c.item_index, c.route_id, c.rung, c.escalated_from_seq, "
        "c.escalation_trigger, r.outcome FROM provider_calls c JOIN provider_call_results r "
        "ON r.attempt_id = c.attempt_id AND r.call_seq = c.call_seq "
        "WHERE c.job_id = %s ORDER BY c.call_seq",
        (job_id,),
    ).fetchall()
    assert calls == [
        (0, 0, worker.ROUTE, None, None, None, "answered"),
        (1, 0, RUNG_1, 1, 0, "reply_unusable", "failed"),
        (2, 0, RUNG_1, 1, 0, "reply_unusable", "answered"),
        (3, 1, worker.ROUTE, None, None, None, "answered"),
    ]
    ((result,),) = db.execute(
        "SELECT result FROM tasks WHERE job_id = %s",
        (job_id,),
    ).fetchall()
    one, two = result["results"]
    assert (one["status"], one["rung"]) == (LADDER_DOCUMENTS[0].expected_status.value, 1)
    assert "rung" not in two
    # P2c-5's reads (its report takes verification jobs only) count rung 0's rung-less
    # calls as rung 0, and the retried climb once.
    with job_batch_snapshot(db, job_id) as snapshot:
        assert snapshot is not None
        read = snapshot.route_usage(read_policy=True)
    assert fold_rung_usage(read.rungs) == {
        0: RungUsage(0, 2, 2, 0, 0),
        1: RungUsage(1, 2, 1, 1, 0),
    }
    assert fold_escalations(read.escalations) == {"reply_unusable": 1}


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
