"""Strict reply parsing, judging and scoring of the extraction workload (``benchmarks.extract``)."""

import json
import threading
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from typing import Any, cast

import pytest

from benchmarks import extract
from benchmarks.documents import Kind, generate_documents
from benchmarks.extract import (
    CANNED_PRICES,
    JOB_KIND,
    KEYS,
    SCORED_FIELDS,
    TOTAL_RULE,
    AttemptTime,
    DocumentRetry,
    Reading,
    Reason,
    Score,
    Unusable,
    canonical_reply,
    extraction_block,
    extraction_gate,
    extraction_handler,
    fixed_point_text,
    judge,
    parse_reply,
    request_text,
    score,
    score_all,
)
from benchmarks.ratelimit import LIMITER_MAX_WAIT
from orqestra.calls.escalation import Signal
from orqestra.calls.provider import (
    PermanentCode,
    ProviderPermanentError,
    ProviderTransientError,
    ProviderUsage,
    TransientCode,
)
from orqestra.calls.recording import CallOutcome, InMemoryCallRecorder
from orqestra.calls.route_policy import RoutingPolicy, parse_policy
from orqestra.domain.errors import PermanentError
from orqestra.domain.jobs import JsonValue
from orqestra.providers.openrouter import ExtractionReport, ExtractionRequest
from orqestra.worker.handlers import CancellationSignal, HandlerCancelled, TaskContext
from orqestra.workloads.invoice.verify import Status

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

DOCUMENTS = generate_documents(400)
CLEAN = next(d for d in DOCUMENTS if d.kind is Kind.CLEAN)


def reply(**changes: Any) -> str:
    """The clean document's perfect reply with ``changes`` applied (JSON values)."""
    value = json.loads(canonical_reply(CLEAN.expected))
    value.update(changes)
    return json.dumps(value)


def line(**changes: Any) -> dict[str, Any]:
    value = {"description": "Compact LED panels", "quantity": 2, "unit_price": "10.00"}
    value.update(changes)
    return value


def reason_of(content: str | None) -> Reason | None:
    return judge(parse_reply(content)).reason


# --- a perfect reader -----------------------------------------------------------------------


def test_a_perfect_reply_reaches_the_oracle_status_and_scores_one() -> None:
    total = Score()
    for document in DOCUMENTS:
        read = parse_reply(canonical_reply(document.expected))
        assert isinstance(read, Reading)
        assert judge(read).status is document.expected_status
        total.add(score(document.expected, read.as_json()))
    assert total.overall() == 1.0
    assert total.exact_documents == total.documents == len(DOCUMENTS)


def test_one_surrounding_code_fence_is_the_only_wrapper_allowed() -> None:
    plain = parse_reply(reply())
    assert parse_reply(f"```json\n{reply()}\n```") == plain
    assert parse_reply(f"```\n{reply()}\n```") == plain
    assert parse_reply(f"\n  {reply()}  \n") == plain
    assert reason_of(f"Here is the JSON:\n{reply()}") is Reason.REPLY_NOT_JSON
    assert reason_of(f"{reply()}\nHope this helps.") is Reason.REPLY_NOT_JSON
    assert reason_of(f"```json\n{reply()}\n```\nDone.") is Reason.REPLY_NOT_JSON
    assert reason_of(f"```json\n```json\n{reply()}\n```\n```") is Reason.REPLY_NOT_JSON


# --- needs review, never a guess ------------------------------------------------------------


def test_no_reply_is_incomplete() -> None:
    assert reason_of(None) is Reason.REPLY_INCOMPLETE


@pytest.mark.parametrize(
    "content",
    [
        "",
        "not json",
        '{"total": "1.00"',
        reply()[:-1],
        '{"vendor_name": NaN}',
        reply().replace('"vendor_name"', '"total": "1.00", "vendor_name"', 1),  # duplicate key
    ],
)
def test_what_is_not_json_needs_review(content: str) -> None:
    assert reason_of(content) is Reason.REPLY_NOT_JSON


@pytest.mark.parametrize(
    "content",
    [
        "[]",
        '"text"',
        "12",
        json.dumps({key: None for key in KEYS - {"tax"}}),
        json.dumps({**{key: None for key in KEYS}, "notes": None}),
        reply(subtotal=1234.5),
        reply(subtotal=1234),
        reply(subtotal="1,234.50"),
        reply(subtotal="1234.5"),
        reply(subtotal="1234"),
        reply(subtotal="-1.00"),
        reply(subtotal="01.00"),
        reply(subtotal="1e3"),
        reply(subtotal=""),
        reply(issue_date="16/11/2026"),
        reply(issue_date="2026-02-30"),
        reply(issue_date="2026-1-5"),
        reply(due_date=20261116),
        reply(currency="usd"),
        reply(currency="US$"),
        reply(currency="EURO"),
        reply(vendor_name=""),
        reply(vendor_name="   "),
        reply(vendor_name="x" * 201),
        reply(invoice_number=42),
        reply(line_items=[]),
        reply(line_items="none"),
        reply(line_items=[line()] * 51),
        reply(line_items=[line(extra=1)]),
        reply(line_items=[{"description": "x", "quantity": 1}]),
        reply(line_items=[line(quantity=True)]),
        reply(line_items=[line(quantity=1.0)]),
        reply(line_items=[line(quantity="2")]),
        reply(line_items=[line(quantity=-1)]),
        reply(line_items=[line(quantity=10**6 + 1)]),
        reply(line_items=[line(unit_price=10)]),
        reply(line_items=["Compact LED panels"]),
    ],
)
def test_what_has_the_wrong_shape_needs_review(content: str) -> None:
    assert reason_of(content) is Reason.REPLY_SCHEMA_INVALID


@pytest.mark.parametrize(
    "content",
    [
        reply(invoice_number=None),
        reply(due_date=None),
        reply(vendor_name=None),
        reply(total=None),
        reply(line_items=None),
        reply(line_items=[line(quantity=None)]),
        reply(line_items=[line(), line(unit_price=None)]),
    ],
)
def test_a_null_field_needs_review(content: str) -> None:
    judgement = judge(parse_reply(content))
    assert judgement.status is Status.NEEDS_REVIEW
    assert judgement.reason is Reason.FIELD_MISSING


def test_every_needs_review_reason_is_a_closed_code() -> None:
    assert {reason.value for reason in Reason} == {
        "reply_incomplete",
        "reply_not_json",
        "reply_schema_invalid",
        "field_missing",
        "provider_call_cap_reached",
        # A ladder's (P2c-3b): only a handler that climbs one uses them.
        "reads_disagree",
        "reads_disagree_after_escalation",
        "no_eligible_route",
    }


# --- the rules ------------------------------------------------------------------------------


def amounts(lines: list[dict[str, Any]], subtotal: str, tax: str, total: str) -> str:
    return reply(line_items=lines, subtotal=subtotal, tax=tax, total=total)


def test_consistent_amounts_are_verified() -> None:
    content = amounts([line(), line(quantity=1, unit_price="5.50")], "25.50", "2.55", "28.05")
    assert judge(parse_reply(content)).status is Status.VERIFIED


def test_a_zero_quantity_is_rejected_by_the_existing_rule() -> None:
    judgement = judge(parse_reply(amounts([line(quantity=0)], "0.00", "0.00", "0.00")))
    assert judgement.status is Status.REJECTED
    assert judgement.failed_rules == ("quantity_positive",)


def test_lines_that_do_not_sum_to_the_subtotal_are_rejected() -> None:
    judgement = judge(parse_reply(amounts([line()], "21.00", "0.00", "21.00")))
    assert judgement.status is Status.REJECTED
    assert judgement.failed_rules == ("total_matches_lines",)


def test_a_total_that_is_not_subtotal_plus_tax_is_rejected() -> None:
    judgement = judge(parse_reply(amounts([line()], "20.00", "2.00", "22.01")))
    assert judgement.status is Status.REJECTED
    assert judgement.failed_rules == (TOTAL_RULE,)


def test_amounts_are_read_as_minor_units() -> None:
    read = parse_reply(amounts([line(unit_price="0.05")], "0.10", "0.00", "0.10"))
    assert isinstance(read, Reading)
    assert read.line_items is not None
    assert read.line_items[0].unit_price == 5
    assert (read.subtotal, read.total) == (10, 10)


# --- scoring --------------------------------------------------------------------------------


def stored(content: str) -> dict[str, Any] | None:
    read = parse_reply(content)
    return read.as_json() if isinstance(read, Reading) else None


def test_nothing_read_scores_nothing() -> None:
    result = score(CLEAN.expected, None)
    assert result.overall() == 0.0
    assert result.exact_documents == 0
    assert sum(result.expected.values()) == 8 + 3 * len(CLEAN.expected.lines)


def test_text_fields_ignore_case_and_spacing() -> None:
    name = CLEAN.expected.vendor_name
    result = score(
        CLEAN.expected, stored(reply(vendor_name="  " + name.upper().replace(" ", "  ")))
    )
    assert result.overall() == 1.0


def test_one_wrong_amount_costs_one_field() -> None:
    wrong = f"{CLEAN.expected.tax // 100 + 1}.{CLEAN.expected.tax % 100:02d}"
    result = score(CLEAN.expected, stored(reply(tax=wrong)))
    assert result.per_field()["tax"] == 0.0
    assert result.matched["total"] == 1
    assert result.exact_documents == 0
    expected = sum(result.expected.values())
    assert result.overall() == pytest.approx((expected - 1) / expected)


def test_a_null_for_a_field_the_document_leaves_out_is_correct() -> None:
    missing = next(d for d in DOCUMENTS if d.kind is Kind.MISSING_FIELD)
    result = score(missing.expected, stored(canonical_reply(missing.expected)))
    assert result.overall() == 1.0
    assert judge(parse_reply(canonical_reply(missing.expected))).reason is Reason.FIELD_MISSING


def test_extra_or_missing_lines_do_not_count_as_matches() -> None:
    value = json.loads(canonical_reply(CLEAN.expected))
    extra = value["line_items"] + [line()]
    with_extra = score(CLEAN.expected, stored(reply(line_items=extra)))
    assert with_extra.overall() == 1.0
    assert with_extra.exact_documents == 0
    fewer = score(CLEAN.expected, stored(reply(line_items=value["line_items"][:1])))
    if len(CLEAN.expected.lines) > 1:
        assert fewer.per_field()["line_items.description"] == pytest.approx(
            1 / len(CLEAN.expected.lines)
        )


def test_scores_add_up_over_documents() -> None:
    expected = [d.expected for d in DOCUMENTS[:10]]
    readings = [stored(canonical_reply(f)) for f in expected[:5]] + [None] * 5
    total = score_all(expected, readings)
    assert total.documents == 10
    assert total.exact_documents == 5
    assert set(total.per_field()) == set(SCORED_FIELDS)
    with pytest.raises(ValueError, match="one reading per document"):
        score_all(expected, readings[:9])


def test_an_unusable_reply_is_its_reason() -> None:
    assert parse_reply(None) == Unusable(Reason.REPLY_INCOMPLETE)


# --- fixed-point text, the request text, the largest call ---------------------------


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (Decimal("3E-7"), "0.0000003"),
        (Decimal("0.000001") * 40, "0.000040"),
        (Decimal("1E+2"), "100"),
        (Decimal("12.50"), "12.50"),
    ],
)
def test_fixed_point_text_is_never_in_exponent_form(value: Decimal, text: str) -> None:
    assert fixed_point_text(value) == text
    assert "E" not in fixed_point_text(value).upper()


def test_the_request_text_is_exactly_what_the_adapter_sends() -> None:
    from orqestra.providers.openrouter import ExtractionRequest
    from tests.unit.test_openrouter_amount import FakeExchange, FakeTransport, provider_for
    from tests.unit.test_openrouter_extract import replied

    document = DOCUMENTS[3].text + "\\u00e9 é"  # escapes and a non-ASCII character
    transport = FakeTransport(FakeExchange(200, [replied()]))
    provider_for(transport).extract(
        ExtractionRequest(route_id="route-a", document=document, timeout=timedelta(seconds=5))
    )
    (post,) = transport.posts
    sent = json.loads(post["body"])["messages"][-1]["content"]
    assert sent == request_text(document)


def _call(state: str, outcome: str | None, tokens: tuple[int | None, int | None]) -> Any:
    from benchmarks.extract import _Call

    return _Call(state, outcome, None, tokens[0], tokens[1], 10, None, None)


def test_the_largest_call_is_over_every_answered_call_of_every_attempt() -> None:
    from benchmarks.extract import _max_per_call

    answered = [
        _call("succeeded", "answered", (300, 90)),
        _call("revoked", "answered", (420, 60)),
        _call("succeeded", "answered", (310, 130)),
    ]
    assert _max_per_call(answered, 0) == {"input": 420, "output": 130}
    assert _max_per_call([], 0) == {"input": None, "output": None}
    assert _max_per_call(answered, 1) == {"input": None, "output": None}


# --- the per-document retry and the pace (DEC-073) -----------------------------------------

ROUTE = "route-a"
ATTEMPT = uuid.UUID(int=7)
CALL_TIMEOUT = timedelta(seconds=30)
ROOMY = AttemptTime(budget=timedelta(hours=1), per_call=timedelta(seconds=1))
THROTTLED = ProviderTransientError(TransientCode.RATE_LIMITED)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


class Waits(threading.Event):
    """A cancellation event that records each wait and moves ``clock`` on, without sleeping."""

    def __init__(self, clock: Clock, cancel_on_wait: bool = False) -> None:
        super().__init__()
        self.clock = clock
        self.cancel_on_wait = cancel_on_wait
        self.waits: list[float] = []

    def wait(self, timeout: float | None = None) -> bool:
        assert timeout is not None
        self.waits.append(timeout)
        self.clock.now += timeout
        if self.cancel_on_wait:
            self.set()
        return self.is_set()


class Scripted:
    """Answers from a script, one step per request: a report, an exception, or ``perfect``."""

    def __init__(self, *steps: object) -> None:
        self.steps = list(steps)
        self.requests: list[ExtractionRequest] = []

    def extract(self, request: ExtractionRequest) -> ExtractionReport:
        self.requests.append(request)
        step = self.steps.pop(0)
        if isinstance(step, BaseException):
            raise step
        assert step == "perfect"
        document = next(d for d in DOCUMENTS if d.text == request.document)
        return ExtractionReport(
            content=canonical_reply(document.expected),
            usage=ProviderUsage("0.0002", "openrouter_credits"),
            model_served="vendor/model-a",
            generation_id="gen-1",
            input_tokens=300,
            output_tokens=90,
            latency_ms=800,
        )


class Pace:
    def __init__(self, *answers: object) -> None:
        self.answers = list(answers)
        self.asked: list[float] = []

    def reserve(self, max_wait: float) -> float | None:
        self.asked.append(max_wait)
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer  # type: ignore[return-value]


def run_batch(
    extractor: Scripted,
    count: int,
    *,
    cap: int = 100,
    retry: DocumentRetry | None = None,
    pace: Pace | None = None,
    attempt_time: AttemptTime | None = ROOMY,
    cancel_on_wait: bool = False,
    recorder: InMemoryCallRecorder | None = None,
    event: Waits | None = None,
    route_caps: Mapping[str, int] | None = None,
) -> tuple[Any, InMemoryCallRecorder, Waits]:
    """Run one batch of the first ``count`` documents; the result (or the exception raised)."""
    event = event or Waits(Clock(), cancel_on_wait)
    clock = event.clock
    recorder = recorder or InMemoryCallRecorder()
    handle = extraction_handler(
        extractor,
        ROUTE,
        CALL_TIMEOUT,
        max_provider_calls_per_attempt=cap,
        recorder=recorder,
        retry=retry,
        pace=pace,
        attempt_time=attempt_time,
        clock=clock,
        route_caps=route_caps,
    )
    context = TaskContext(uuid.UUID(int=1), ATTEMPT, 1, JOB_KIND, CancellationSignal(event))
    payload: JsonValue = {"offset": 0, "items": [d.text for d in DOCUMENTS[:count]]}
    try:
        outcome: Any = handle(context, payload)
    except BaseException as exc:  # the test inspects it
        outcome = exc
    return outcome, recorder, event


def test_a_throttled_document_is_called_again_and_no_answered_one_is() -> None:
    extractor = Scripted("perfect", THROTTLED, THROTTLED, "perfect", "perfect")
    result, recorder, event = run_batch(extractor, 3, cap=5, retry=DocumentRetry())
    assert [item["status"] for item in result["results"]] == [
        d.expected_status.value for d in DOCUMENTS[:3]
    ]
    called = [r.document for r in extractor.requests]
    assert called == [DOCUMENTS[i].text for i in (0, 1, 1, 1, 2)]
    assert [(i.call_seq, i.item_index) for i in recorder.intents] == [
        (0, 0),
        (1, 1),
        (2, 1),
        (3, 1),
        (4, 2),
    ]
    assert [(r.outcome, r.failure_code) for r in recorder.results] == [
        (CallOutcome.ANSWERED, None),
        (CallOutcome.FAILED, TransientCode.RATE_LIMITED),
        (CallOutcome.FAILED, TransientCode.RATE_LIMITED),
        (CallOutcome.ANSWERED, None),
        (CallOutcome.ANSWERED, None),
    ]
    first, second = event.waits  # DEC-053's shape: [capped / 2, capped], 1 s then 2 s
    assert 0.5 <= first <= 1.0
    assert 1.0 <= second <= 2.0


def test_an_unavailable_provider_is_retried_too() -> None:
    extractor = Scripted(ProviderTransientError(TransientCode.UNAVAILABLE), "perfect")
    result, recorder, _ = run_batch(extractor, 1, cap=2, retry=DocumentRetry())
    assert result["results"][0]["status"] == DOCUMENTS[0].expected_status.value
    assert len(recorder.intents) == 2


@pytest.mark.parametrize(
    ("error", "raised"),
    [
        (ProviderTransientError(TransientCode.TIMEOUT), ProviderTransientError),
        (ProviderPermanentError(PermanentCode.REJECTED), ProviderPermanentError),
        (ValueError("anything else"), PermanentError),
    ],
)
def test_other_failures_end_the_attempt_as_before(
    error: Exception, raised: type[Exception]
) -> None:
    extractor = Scripted(error, "perfect")
    outcome, recorder, event = run_batch(extractor, 1, cap=5, retry=DocumentRetry())
    assert type(outcome) is raised
    assert len(recorder.intents) == 1
    assert event.waits == []


def test_without_a_retry_a_throttle_ends_the_attempt_as_before() -> None:
    outcome, recorder, _ = run_batch(Scripted(THROTTLED), 2, cap=5, retry=None)
    assert isinstance(outcome, ProviderTransientError)
    assert outcome.code is TransientCode.RATE_LIMITED
    assert len(recorder.intents) == 1


def test_a_retry_never_takes_the_slot_a_later_document_needs() -> None:
    # Three documents, cap 4: one spare slot. The first retry fits; the second would
    # leave a later document without a call, so the throttle ends the attempt instead.
    extractor = Scripted(THROTTLED, THROTTLED, "perfect")
    outcome, recorder, _ = run_batch(extractor, 3, cap=4, retry=DocumentRetry())
    assert isinstance(outcome, ProviderTransientError)
    assert len(recorder.intents) == 2
    # With the cap at the batch size there is no spare slot at all: no retry.
    outcome, recorder, _ = run_batch(Scripted(THROTTLED), 3, cap=3, retry=DocumentRetry())
    assert isinstance(outcome, ProviderTransientError)
    assert len(recorder.intents) == 1


def test_a_document_is_tried_at_most_the_retry_s_tries() -> None:
    extractor = Scripted(THROTTLED, THROTTLED, THROTTLED)
    outcome, recorder, event = run_batch(extractor, 1, cap=10, retry=DocumentRetry(tries=2))
    assert isinstance(outcome, ProviderTransientError)
    assert len(recorder.intents) == 2
    assert len(event.waits) == 1


def test_a_wait_that_would_not_leave_time_for_the_later_documents_is_not_taken() -> None:
    # 2 s of budget, 1 s per call: two documents fill it, so no backoff fits.
    tight = AttemptTime(budget=timedelta(seconds=2), per_call=timedelta(seconds=1))
    extractor = Scripted(THROTTLED, "perfect", "perfect")
    outcome, _, event = run_batch(extractor, 2, cap=10, retry=DocumentRetry(), attempt_time=tight)
    assert isinstance(outcome, ProviderTransientError)
    assert event.waits == []
    # And with no attempt time given, a retry never happens at all.
    outcome, _, event = run_batch(
        Scripted(THROTTLED), 1, cap=10, retry=DocumentRetry(), attempt_time=None
    )
    assert isinstance(outcome, ProviderTransientError)
    assert event.waits == []


def test_a_cancellation_during_the_backoff_stops_at_once() -> None:
    extractor = Scripted(THROTTLED, "perfect")
    outcome, recorder, _ = run_batch(
        extractor, 1, cap=5, retry=DocumentRetry(), cancel_on_wait=True
    )
    assert isinstance(outcome, HandlerCancelled)
    assert len(recorder.intents) == 1


def test_the_backoff_doubles_up_to_its_maximum_within_the_jitter() -> None:
    retry = DocumentRetry()
    for index in range(20):
        for tries in range(1, 9):
            capped = min(16.0, 2.0 ** (tries - 1))
            assert capped / 2 <= retry.wait(ATTEMPT, index, tries) <= capped
    assert retry.wait(ATTEMPT, 3, 2) == retry.wait(ATTEMPT, 3, 2)  # deterministic
    with pytest.raises(ValueError, match="tries"):
        DocumentRetry(tries=0)
    with pytest.raises(ValueError):  # noqa: PT011 - RetryPolicy's own message
        DocumentRetry(base=timedelta(seconds=5), maximum=timedelta(seconds=1))


class Logged(InMemoryCallRecorder):
    """Records into ``log`` too, beside the waits, so their order is visible."""

    def __init__(self, log: list[str]) -> None:
        super().__init__()
        self.log = log

    def record_intent(self, intent: Any) -> None:
        self.log.append("intent")
        super().record_intent(intent)


class LoggedWaits(Waits):
    def __init__(self, log: list[str]) -> None:
        super().__init__(Clock())
        self.log = log

    def wait(self, timeout: float | None = None) -> bool:
        self.log.append(f"wait {timeout}")
        return super().wait(timeout)


def test_a_paced_try_waits_for_its_slot_before_the_intent() -> None:
    # The order is pinned: the slot is waited first, then the intent (which reserves one
    # call from the cell's counter), then the call.
    log: list[str] = []
    pace = Pace(0.25, 0.0)
    result, recorder, _ = run_batch(
        Scripted("perfect", "perfect"),
        2,
        cap=5,
        retry=DocumentRetry(),
        pace=pace,
        recorder=Logged(log),
        event=LoggedWaits(log),
    )
    assert len(result["results"]) == 2
    assert log == ["wait 0.25", "intent", "intent"]  # a zero delay is not waited
    assert pace.asked == [LIMITER_MAX_WAIT, LIMITER_MAX_WAIT]
    assert len(recorder.intents) == 2


def test_no_slot_in_time_is_a_429_with_no_intent_and_no_call() -> None:
    pace = Pace(None, RuntimeError("the pace file is gone"), 0.0)
    extractor = Scripted("perfect")
    result, recorder, event = run_batch(extractor, 1, cap=5, retry=DocumentRetry(), pace=pace)
    assert result["results"][0]["status"] == DOCUMENTS[0].expected_status.value
    assert len(extractor.requests) == len(recorder.intents) == 1
    assert len(event.waits) == 2  # two backoffs, after the two missing slots
    # With no retry left, a missing slot ends the attempt as a 429 would.
    outcome, recorder, _ = run_batch(Scripted(), 1, cap=5, retry=None, pace=Pace(None))
    assert isinstance(outcome, ProviderTransientError)
    assert outcome.code is TransientCode.RATE_LIMITED
    assert recorder.intents == ()


def test_pacing_waits_inside_its_own_allowance_and_never_fails_the_attempt() -> None:
    # The execution time is sized as the harness sizes a paced cell: a call per cap slot
    # (no spare slot here) plus LIMITER_MAX_WAIT per document. Each slot is 9.5 s away.
    sized = AttemptTime(
        budget=timedelta(seconds=3 * 1 + 3 * LIMITER_MAX_WAIT), per_call=timedelta(seconds=1)
    )
    pace = Pace(9.5, 9.5, 9.5)
    result, recorder, event = run_batch(
        Scripted("perfect", "perfect", "perfect"),
        3,
        cap=3,
        retry=DocumentRetry(),
        pace=pace,
        attempt_time=sized,
    )
    assert [item["status"] for item in result["results"]] == [
        d.expected_status.value for d in DOCUMENTS[:3]
    ]
    assert event.waits == [9.5, 9.5, 9.5]
    assert all(asked >= 9.5 for asked in pace.asked)
    assert len(recorder.intents) == 3


def test_the_pace_s_wait_is_bounded_by_the_attempt_s_time() -> None:
    tight = AttemptTime(budget=timedelta(seconds=5), per_call=timedelta(seconds=1))
    pace = Pace(0.0, 0.0)
    run_batch(Scripted("perfect", "perfect"), 2, pace=pace, attempt_time=tight)
    # The first document's slot may use only what is left after two calls and the later
    # document's own allowance: nothing. The last keeps 5 s less its call.
    assert pace.asked == [0.0, 4.0]
    with pytest.raises(ValueError, match="attempt_time"):
        extraction_handler(
            Scripted(),
            ROUTE,
            CALL_TIMEOUT,
            max_provider_calls_per_attempt=5,
            recorder=InMemoryCallRecorder(),
            pace=pace,
        )


# --- the gate and the block, in partial and retried cells -----------------------------------


class Rows:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows

    def __iter__(self) -> Any:
        return iter(self.rows)

    def fetchone(self) -> tuple[Any, ...]:
        return self.rows[0]


class FakeConn:
    """Answers the block's and the gate's queries from fixed rows."""

    def __init__(
        self,
        items: list[dict[str, Any]],
        calls: list[tuple[Any, ...]],
        attempts: int,
        tasks_attempted: int,
    ) -> None:
        self.answers = {
            extract._ITEM_RESULTS: [({"offset": 0, "results": items},)],
            extract._CALLS: calls,
            extract._ATTEMPTS: [(attempts, 10.0)],
            extract._TASKS_ATTEMPTED: [(tasks_attempted,)],
            extract._OPEN_CLOSURES: [(0,)],
        }

    def execute(self, query: str, params: Any = None) -> Rows:
        return Rows(self.answers[query])


def call(
    state: str, outcome: str | None, code: str | None = None, *, again: bool = False
) -> tuple[Any, ...]:
    tokens = (300, 90) if outcome == "answered" else (None, None)
    return (state, outcome, code, *tokens, 800 if outcome else None, None, None, again)


def item(index: int, fields: Any = None, status: str | None = None) -> dict[str, Any]:
    document = DOCUMENTS[index]
    return {
        "index": index,
        "status": status or document.expected_status.value,
        "reason": None,
        "failed_rules": [],
        "fields": fields if fields is not None else stored(canonical_reply(document.expected)),
    }


def test_a_partial_cell_is_measured_per_processed_document() -> None:
    expected = [d.expected for d in DOCUMENTS[:4]]
    statuses = [d.expected_status for d in DOCUMENTS[:4]]
    # Two of four documents ran, in one task of two; one call was a retried 429.
    calls = [
        call("succeeded", "answered"),
        call("succeeded", "failed", "rate_limited", again=True),
        call("succeeded", "answered"),
    ]
    conn = FakeConn([item(0), item(1)], calls, attempts=1, tasks_attempted=1)
    block = extraction_block(conn, uuid.UUID(int=3), expected, statuses, CANNED_PRICES)
    assert block["documents"] == 4
    assert block["documents_processed"] == 2
    assert block["accuracy"]["overall"] == 1.0
    assert block["accuracy"]["exact_documents"] == 2
    assert block["retries"] == 0  # never negative: the unclaimed task is not counted
    assert block["calls"]["retried_in_attempt"] == 1
    cost = Decimal(block["cost"]["total"])
    assert Decimal(block["cost"]["per_1000_invoices"]) == cost * 1000 / 2


def test_a_cell_with_nothing_processed_shows_its_spend_over_every_document() -> None:
    expected = [d.expected for d in DOCUMENTS[:4]]
    statuses = [d.expected_status for d in DOCUMENTS[:4]]
    conn = FakeConn([], [call("revoked", "answered")], attempts=1, tasks_attempted=1)
    block = extraction_block(conn, uuid.UUID(int=3), expected, statuses, CANNED_PRICES)
    assert block["documents_processed"] == 0
    assert block["accuracy"]["overall"] is None
    cost = Decimal(block["cost"]["total"])
    assert Decimal(block["cost"]["per_1000_invoices"]) == cost * 1000 / 4


def gate_of(calls: list[tuple[Any, ...]]) -> dict[str, Any]:
    conn = FakeConn([item(0), item(1)], calls, attempts=1, tasks_attempted=1)
    checks = extraction_gate(conn, uuid.UUID(int=3), 2, clean=False)
    return next(check for check in checks if check["name"] == "extraction_usage")


def test_the_gate_accepts_retried_throttles_and_nothing_else() -> None:
    retried = call("succeeded", "failed", "rate_limited", again=True)
    passed = gate_of([call("succeeded", "answered"), retried, call("succeeded", "answered")])
    assert passed["passed"]
    assert passed["detail"]["succeeded_retried"] == 1
    for other in (
        call("succeeded", "failed", "timeout", again=True),  # never retried
        call("succeeded", "failed", "rate_limited"),  # not followed by another try
        call("succeeded", None),  # unresolved
    ):
        check = gate_of([call("succeeded", "answered"), other, call("succeeded", "answered")])
        assert not check["passed"]


# --- per-route caps (P2-3) ----------------------------------------------------------------------


def test_retries_draw_from_the_routes_cap_as_from_the_attempts() -> None:
    # The attempt's cap has room; the route's cap of 4 leaves one spare slot, as
    # test_a_retry_never_takes_the_slot_a_later_document_needs does with cap 4.
    extractor = Scripted(THROTTLED, THROTTLED, "perfect")
    outcome, recorder, _ = run_batch(
        extractor, 3, cap=10, retry=DocumentRetry(), route_caps={ROUTE: 4}
    )
    assert isinstance(outcome, ProviderTransientError)
    assert len(recorder.intents) == 2


def test_a_route_cap_equal_to_the_attempt_cap_changes_nothing() -> None:
    script = (THROTTLED, "perfect", "perfect", "perfect")
    plain, plain_recorder, plain_event = run_batch(
        Scripted(*script), 3, cap=5, retry=DocumentRetry()
    )
    capped, capped_recorder, capped_event = run_batch(
        Scripted(*script), 3, cap=5, retry=DocumentRetry(), route_caps={ROUTE: 5}
    )
    assert capped == plain
    assert capped_recorder.intents == plain_recorder.intents
    assert capped_event.waits == plain_event.waits


def test_a_batch_beyond_the_routes_cap_ends_as_under_that_attempt_cap() -> None:
    script = ("perfect", "perfect", "perfect")
    by_route, route_recorder, _ = run_batch(Scripted(*script), 3, cap=10, route_caps={ROUTE: 2})
    by_attempt, attempt_recorder, _ = run_batch(Scripted(*script), 3, cap=2)
    assert by_route == by_attempt
    assert route_recorder.intents == attempt_recorder.intents


def test_a_document_beyond_the_routes_cap_needs_review_without_a_call() -> None:
    extractor = Scripted("perfect", "perfect")
    result, recorder, _ = run_batch(extractor, 3, cap=10, route_caps={ROUTE: 2})
    assert [(item["status"], item["reason"]) for item in result["results"]][2] == (
        "needs_review",
        "provider_call_cap_reached",
    )
    assert len(recorder.intents) == 2
    assert len(extractor.requests) == 2


def test_a_route_cap_at_the_attempt_cap_changes_nothing() -> None:
    runs = []
    for route_caps in (None, {ROUTE: 5}):
        extractor = Scripted("perfect", THROTTLED, THROTTLED, "perfect", "perfect")
        result, recorder, event = run_batch(
            extractor, 3, cap=5, retry=DocumentRetry(), route_caps=route_caps
        )
        runs.append((result, recorder.events, event.waits))
    assert runs[0] == runs[1]


@pytest.mark.parametrize(
    ("route_caps", "error", "match"),
    [
        ({ROUTE: 6}, ValueError, "above the attempt's cap"),
        ({"another-route": 1}, ValueError, "route_caps names a route"),
        ({ROUTE: True}, TypeError, "route_caps"),
    ],
)
def test_the_extraction_handler_refuses_bad_route_caps(
    route_caps: object, error: type[Exception], match: str
) -> None:
    with pytest.raises(error, match=match):
        extraction_handler(
            Scripted(),
            ROUTE,
            CALL_TIMEOUT,
            max_provider_calls_per_attempt=5,
            recorder=InMemoryCallRecorder(),
            route_caps=route_caps,  # type: ignore[arg-type]
        )


# --- the ladder (P2c-3b) ---------------------------------------------------------------------

OTHER = "route-b"  # the ladder's rung 1


@dataclass(frozen=True)
class Content:
    """A reply's text as the extractor returns it (``None``: no text at all)."""

    text: str | None


class Replies:
    """Answers from a script, whatever the document: a ``Content``, ``"perfect"`` (the clean
    document's reply), an exception, or a callable run first (which gives one of those)."""

    def __init__(self, *steps: object) -> None:
        self.steps = list(steps)
        self.requests: list[ExtractionRequest] = []

    def extract(self, request: ExtractionRequest) -> ExtractionReport:
        self.requests.append(request)
        step = self.steps.pop(0)
        if callable(step):
            step = step()
        if isinstance(step, BaseException):
            raise step
        text = canonical_reply(CLEAN.expected) if step == "perfect" else cast(Content, step).text
        return ExtractionReport(
            content=text,
            usage=ProviderUsage("0.0002", "openrouter_credits"),
            model_served="vendor/model-a",
            generation_id="gen-1",
            input_tokens=300,
            output_tokens=90,
            latency_ms=800,
        )


CUT = Content(None)  # reply_incomplete
NOT_JSON = Content("not json")
WRONG_SHAPE = Content('{"vendor_name": "x"}')
MISSING = Content(reply(vendor_name=None))  # field_missing
OFF_TOTAL = Content(amounts([line()], "20.00", "2.00", "22.01"))  # rejected
CONSISTENT = Content(amounts([line()], "20.00", "2.00", "22.00"))  # verified


def ladder_policy(
    *,
    ladder: tuple[str, ...] = (ROUTE, OTHER),
    caps: Mapping[str, int] | None = None,
    attempt: int = 100,
    retries: int = 0,
    escalate_on: tuple[str, ...] = ("reply_unusable",),
    agreement: tuple[str, ...] = (),
    second: bool = False,
) -> RoutingPolicy:
    route_caps = caps if caps is not None else {route: 50 for route in ladder}
    return parse_policy(
        {
            "version": 2,
            "routes": [
                {"route_id": route, "max_calls_per_attempt": cap, "timeout_s": 30}
                for route, cap in route_caps.items()
            ],
            "ladder": list(ladder),
            "escalate_on": list(escalate_on),
            "agreement_triggers": list(agreement),
            "second_read_on_rung0": second,
            "max_calls_per_attempt": attempt,
            "retries_per_call": retries,
        },
        ladders=True,
    )


def run_ladder(
    policy: RoutingPolicy | None,
    rung0: Replies,
    rung1: Replies | None = None,
    count: int = 1,
    *,
    cap: int = 100,
    retry: DocumentRetry | None = None,
    event: Waits | None = None,
) -> tuple[Any, InMemoryCallRecorder]:
    """Run one batch of ``count`` documents under ``policy``; the result (or the exception)."""
    event = event or Waits(Clock())
    recorder = InMemoryCallRecorder()
    handle = extraction_handler(
        rung0,
        ROUTE,
        CALL_TIMEOUT,
        max_provider_calls_per_attempt=cap,
        recorder=recorder,
        retry=retry,
        attempt_time=ROOMY,
        clock=event.clock,
        extractors=None if rung1 is None else {OTHER: rung1},
    )
    context = TaskContext(
        uuid.UUID(int=1),
        ATTEMPT,
        1,
        JOB_KIND,
        CancellationSignal(event),
        routing_policy=policy,
    )
    payload: JsonValue = {"offset": 0, "items": [d.text for d in DOCUMENTS[:count]]}
    try:
        outcome: Any = handle(context, payload)
    except BaseException as exc:  # the test inspects it
        outcome = exc
    return outcome, recorder


def climbs(recorder: InMemoryCallRecorder) -> list[tuple[Any, ...]]:
    return [
        (i.call_seq, i.route_id, i.rung, i.escalated_from_seq, i.escalation_trigger)
        for i in recorder.intents
    ]


def test_a_version_1_policy_changes_nothing() -> None:
    # Its caps (1 call) would bind if applied; without a ladder they are not.
    policy = parse_policy(
        {
            "version": 1,
            "routes": [{"route_id": ROUTE, "max_calls_per_attempt": 1, "timeout_s": 30}],
            "max_calls_per_attempt": 1,
            "retries_per_call": 0,
        }
    )
    script = ("perfect", "perfect", "perfect")
    with_policy, recorded = run_ladder(policy, Replies(*script), count=3, cap=5)
    without, plain = run_ladder(None, Replies(*script), count=3, cap=5)
    assert with_policy == without
    assert recorded.intents == plain.intents
    assert len(recorded.intents) == 3


def test_a_one_route_ladder_is_today_byte_for_byte() -> None:
    # Every unusable reason, a missing field, a 429 retried then answered, and the cap
    # exactly at today's need (6 documents, one retry): rung 0 reserves only its reads.
    script = (CUT, NOT_JSON, WRONG_SHAPE, MISSING, THROTTLED, "perfect", "perfect")
    policy = ladder_policy(ladder=(ROUTE,), caps={ROUTE: 7}, attempt=7, retries=1)
    laddered, recorded = run_ladder(
        policy, Replies(*script), count=6, cap=7, retry=DocumentRetry(tries=2)
    )
    today, plain = run_ladder(None, Replies(*script), count=6, cap=7, retry=DocumentRetry(tries=2))
    assert laddered == today  # no "rung" key: rung 0 is never reported
    assert [item["reason"] for item in today["results"]] == [
        "reply_incomplete",
        "reply_not_json",
        "reply_schema_invalid",
        "field_missing",
        None,
        None,
    ]
    assert recorded.intents == plain.intents  # rung 0 recorded rung-less
    assert recorded.results == plain.results
    assert len(plain.intents) == 7


def test_an_unusable_reply_climbs_from_the_rung_s_last_call() -> None:
    policy = ladder_policy(retries=1)
    rung0 = Replies(THROTTLED, CUT)
    rung1 = Replies("perfect")
    result, recorder = run_ladder(policy, rung0, rung1, retry=DocumentRetry())
    (item,) = result["results"]
    assert (item["status"], item["reason"], item["rung"]) == ("verified", None, 1)
    assert item["fields"] is not None
    # The origin is call 1, the rung's last call after its retry, not call 0.
    assert climbs(recorder) == [
        (0, ROUTE, None, None, None),
        (1, ROUTE, None, None, None),
        (2, OTHER, 1, 1, Signal.REPLY_UNUSABLE),
    ]


def test_a_retried_call_at_rung_1_keeps_its_rung_and_origin() -> None:
    policy = ladder_policy(retries=1)
    result, recorder = run_ladder(
        policy, Replies(CUT), Replies(THROTTLED, "perfect"), retry=DocumentRetry()
    )
    assert result["results"][0]["rung"] == 1
    assert climbs(recorder) == [
        (0, ROUTE, None, None, None),
        (1, OTHER, 1, 0, Signal.REPLY_UNUSABLE),
        (2, OTHER, 1, 0, Signal.REPLY_UNUSABLE),
    ]


def test_running_out_of_tries_ends_the_attempt_and_never_climbs() -> None:
    rung1 = Replies("perfect")
    outcome, recorder = run_ladder(
        ladder_policy(retries=1), Replies(THROTTLED, THROTTLED), rung1, retry=DocumentRetry()
    )
    assert isinstance(outcome, ProviderTransientError)  # transient_exhausted: no failover
    assert rung1.requests == []
    assert [i.route_id for i in recorder.intents] == [ROUTE, ROUTE]


def test_tries_at_a_rung_are_the_smaller_of_the_retry_s_and_the_reservation_s() -> None:
    # More tries than reserved are cut to the reservation: 1 + 1 retry, not 6.
    outcome, recorder = run_ladder(
        ladder_policy(retries=1),
        Replies(CUT),
        Replies(THROTTLED, THROTTLED, "perfect"),
        retry=DocumentRetry(),
    )
    assert isinstance(outcome, ProviderTransientError)
    assert [i.route_id for i in recorder.intents] == [ROUTE, OTHER, OTHER]
    # Fewer tries than reserved stay fewer: 2 tries, though 1 + 3 are reserved.
    outcome, recorder = run_ladder(
        ladder_policy(retries=3),
        Replies(CUT),
        Replies(THROTTLED, THROTTLED, "perfect"),
        retry=DocumentRetry(tries=2),
    )
    assert isinstance(outcome, ProviderTransientError)
    assert [i.route_id for i in recorder.intents] == [ROUTE, OTHER, OTHER]


def test_a_rung_is_entered_only_when_its_route_can_pay_every_retry() -> None:
    # Rung 1's worst case is 1 read x (1 + 2 retries) = 3 calls; its route has 2.
    rung1 = Replies("perfect")
    policy = ladder_policy(caps={ROUTE: 50, OTHER: 2}, retries=2)
    result, recorder = run_ladder(policy, Replies(CUT), rung1, retry=DocumentRetry())
    (item,) = result["results"]
    assert (item["status"], item["reason"]) == ("needs_review", "provider_call_cap_reached")
    assert "rung" not in item
    assert rung1.requests == []
    assert [i.route_id for i in recorder.intents] == [ROUTE]


def test_a_climb_never_takes_the_slot_a_later_document_needs() -> None:
    # The attempt has 2 calls for 2 documents: a climb on the first would take the second's.
    rung1 = Replies("perfect")
    policy = ladder_policy(caps={ROUTE: 2, OTHER: 2}, attempt=2)
    result, recorder = run_ladder(policy, Replies(CUT, "perfect"), rung1, count=2, cap=2)
    first, second = result["results"]
    assert first["reason"] == "provider_call_cap_reached"
    assert second["status"] == DOCUMENTS[1].expected_status.value
    assert rung1.requests == []
    # With a third call the climb fits, and the second document still gets its call.
    policy = ladder_policy(caps={ROUTE: 2, OTHER: 2}, attempt=3)
    result, recorder = run_ladder(
        policy, Replies(CUT, "perfect"), Replies("perfect"), count=2, cap=3
    )
    assert [item.get("rung") for item in result["results"]] == [1, None]
    assert [i.route_id for i in recorder.intents] == [ROUTE, OTHER, ROUTE]


def test_a_rung_0_retry_never_takes_a_later_document_s_slot_on_its_route() -> None:
    # The attempt has room; rung 0's route has exactly 1 + 1 later call: no retry.
    policy = ladder_policy(caps={ROUTE: 2, OTHER: 10}, attempt=10, retries=1)
    outcome, recorder = run_ladder(
        policy, Replies(THROTTLED, "perfect"), count=2, cap=10, retry=DocumentRetry()
    )
    assert isinstance(outcome, ProviderTransientError)
    assert [i.route_id for i in recorder.intents] == [ROUTE]
    # One more call on the route: the retry fits, and the later document still gets its call.
    policy = ladder_policy(caps={ROUTE: 3, OTHER: 10}, attempt=10, retries=1)
    result, recorder = run_ladder(
        policy, Replies(THROTTLED, "perfect", "perfect"), count=2, cap=10, retry=DocumentRetry()
    )
    assert [item["status"] for item in result["results"]] == [
        d.expected_status.value for d in DOCUMENTS[:2]
    ]
    assert [i.route_id for i in recorder.intents] == [ROUTE, ROUTE, ROUTE]


def test_a_ladder_route_without_an_extractor_is_never_entered() -> None:
    result, recorder = run_ladder(ladder_policy(), Replies(CUT))  # no rung-1 extractor
    (item,) = result["results"]
    assert (item["status"], item["reason"]) == ("needs_review", "no_eligible_route")
    assert [i.route_id for i in recorder.intents] == [ROUTE]
    # A ladder whose rung 0 is not served makes no call at all.
    result, recorder = run_ladder(ladder_policy(ladder=(OTHER, ROUTE)), Replies())
    assert result["results"][0]["reason"] == "no_eligible_route"
    assert recorder.intents == ()


def test_an_agreeing_stronger_read_decides_and_a_disagreeing_one_goes_to_review() -> None:
    policy = ladder_policy(escalate_on=(), agreement=("rule_failed",))
    result, recorder = run_ladder(policy, Replies(OFF_TOTAL), Replies(OFF_TOTAL))
    (item,) = result["results"]
    assert (item["status"], item["rung"]) == ("rejected", 1)
    assert climbs(recorder)[1] == (1, OTHER, 1, 0, Signal.RULE_FAILED)
    # A stronger read never turns a rejected invoice into a verified one.
    result, _ = run_ladder(policy, Replies(OFF_TOTAL), Replies(CONSISTENT))
    (item,) = result["results"]
    assert (item["status"], item["reason"], item["rung"]) == (
        "needs_review",
        "reads_disagree_after_escalation",
        1,
    )


def test_a_missing_field_climbs_only_when_opted_in() -> None:
    result, recorder = run_ladder(ladder_policy(), Replies(MISSING), Replies("perfect"))
    assert result["results"][0]["reason"] == "field_missing"
    assert len(recorder.intents) == 1
    policy = ladder_policy(agreement=("field_missing",))
    result, recorder = run_ladder(policy, Replies(MISSING), Replies(MISSING))
    assert (result["results"][0]["reason"], result["results"][0]["rung"]) == ("field_missing", 1)
    assert climbs(recorder)[1][4] is Signal.FIELD_MISSING


def test_two_reads_at_rung_0_that_disagree_climb_or_go_to_review() -> None:
    policy = ladder_policy(escalate_on=("reads_disagree",), second=True)
    result, recorder = run_ladder(policy, Replies(CONSISTENT, OFF_TOTAL), Replies(CONSISTENT))
    assert (result["results"][0]["status"], result["results"][0]["rung"]) == ("verified", 1)
    # The origin is the second read's call.
    assert climbs(recorder)[2] == (2, OTHER, 1, 1, Signal.READS_DISAGREE)
    # At the top rung there is nowhere to climb: review.
    top = ladder_policy(ladder=(ROUTE,), escalate_on=("reads_disagree",), second=True)
    result, _ = run_ladder(top, Replies(CONSISTENT, OFF_TOTAL))
    assert result["results"][0]["reason"] == "reads_disagree"
    assert "rung" not in result["results"][0]


def test_a_cancellation_during_rung_0_s_call_records_no_rung_1_intent() -> None:
    event = Waits(Clock())

    def cancel_then_cut() -> Content:
        event.set()
        return CUT

    rung1 = Replies("perfect")
    outcome, recorder = run_ladder(ladder_policy(), Replies(cancel_then_cut), rung1, event=event)
    assert isinstance(outcome, HandlerCancelled)
    assert [i.route_id for i in recorder.intents] == [ROUTE]
    assert rung1.requests == []


@pytest.mark.parametrize(
    ("extractors", "error"),
    [
        ({ROUTE: Replies()}, ValueError),  # the handler's own route
        ({"no spaces": Replies()}, ValueError),
        ({1: Replies()}, TypeError),
        ({OTHER: object()}, TypeError),
        ([OTHER], TypeError),
    ],
)
def test_extractors_are_checked_when_the_handler_is_built(extractors: Any, error: type) -> None:
    with pytest.raises(error) as raised:
        extraction_handler(
            Replies(),
            ROUTE,
            CALL_TIMEOUT,
            max_provider_calls_per_attempt=5,
            recorder=InMemoryCallRecorder(),
            extractors=extractors,
        )
    assert "no spaces" not in str(raised.value)


def test_route_caps_may_name_a_route_of_extractors_and_no_other() -> None:
    def build(caps: Mapping[str, int]) -> Any:
        return extraction_handler(
            Replies(),
            ROUTE,
            CALL_TIMEOUT,
            max_provider_calls_per_attempt=5,
            recorder=InMemoryCallRecorder(),
            route_caps=caps,
            extractors={OTHER: Replies()},
        )

    build({OTHER: 2})
    with pytest.raises(ValueError, match="not the handler's route"):
        build({"route-c": 2})


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
