"""Verify one invoice: deterministic checks first, a provider only for ambiguous amounts.

The decision order is fixed:

1. Normalize. A value that does not fit the schema is ``malformed``; the
   provider is not called.
2. Run the checks. Any ``FAIL`` is ``rejected``; the provider is not called. All
   ``PASS`` is ``verified``.
3. Otherwise some amount is an ambiguous raw string. Choose one route for the
   invoice (``choose_route``). With none eligible the status is ``needs_review``
   (``no_eligible_route``) and the provider is not called.
4. If the invoice needs more calls than the attempt has left for the chosen route
   (``ProviderCalls.remaining_for``: under the attempt's cap and, with route caps,
   under the route's own), the status is ``needs_review``
   (``provider_call_cap_reached``) and the provider is not called. No other route
   is tried: an exhausted route is never a reason to fail over (DEC-055). The check
   is per invoice: a later invoice that needs fewer calls may still be called.
5. Call the chosen route's provider once per ambiguous amount, in document order,
   asking only to interpret that string. A reply must be a canonical digit string
   (``[0-9]{1,64}``) and a valid ``reported_cost_units``; the first invalid reply
   ends the invoice as ``needs_review`` (``provider_response_invalid``).
6. With every reply valid, substitute the values and run the same checks again.
   Only those checks decide the status, and the result is marked
   ``provider_assisted``. A provider never states a verdict.

A provider could still return a plausible number that makes the arithmetic hold;
``provider_assisted`` marks every such result.

**With a ladder** (P2c-3a, a version 2 routing policy's ``LadderPolicy``), steps 3 to
6 become a climb driven by ``escalation.next_step``. Rung ``k`` reads every
ambiguous amount on the ladder's route ``k``, which must be eligible as in step 3
(otherwise ``no_eligible_route``). A read is judged only by this module's checks: an
invalid reply makes it ``reply_unusable`` (the read stops there), and a usable read
whose substituted invoice fails a check raises ``rule_failed``. Rung 0 is entered
under step 4's check; a higher rung only when its route, and the attempt, can pay its
worst case (``LadderPolicy.calls_for`` for every amount), and otherwise the item is
``needs_review`` (``provider_call_cap_reached``), never another route (DEC-055).
``cancelled()`` is checked before every call, so before each rung's first intent:
a cancellation committed after one rung's result records no intent at the next. A
ladder of one route, or with nothing to trigger a climb, gives today's results and
records today's calls.

Every call goes through the attempt's ``ProviderCalls``, which numbers it and, with
a recorder, records it: ``cancelled()``, then ``record_intent``, then the call, then
``record_result``, then the reply is judged. A ``ProviderResponse``, valid or not,
is recorded as ``answered`` with its ``usage``; a provider error as ``failed`` with
its code. Anything else leaves the call without a result (unresolved). Whatever a
recorder raises propagates unchanged; if ``record_intent`` raises, or the intent
itself is out of the recordable range, no call is made.

Provider failures are not item results; they end the call by raising:

- ``ProviderTransientError`` and ``ProviderPermanentError`` are raised again as
  fresh errors with the same code (the original text is never kept);
- any other exception, or a return that is not a ``ProviderResponse``, becomes
  ``PermanentError("provider_protocol_violation")``, fixed text.

This module logs nothing and never puts a raw string, identifier or provider text
into an outcome or a record. ``VerificationOutcome.routing`` and
``reported_cost_units`` stay in memory; the handler decides what is stored.
"""

import re
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import cast

from orqestra.calls import escalation
from orqestra.calls.escalation import Accept, LadderPolicy, Read, Review, Signal
from orqestra.calls.provider import (
    PermanentCode,
    Provider,
    ProviderPermanentError,
    ProviderRequest,
    ProviderResponse,
    ProviderTransientError,
    ProviderUsage,
    TransientCode,
    make_request,
)
from orqestra.calls.recording import (
    MAX_CALL_SEQ,
    CallOutcome,
    ProviderCallIntent,
    ProviderCallRecorder,
    ProviderCallResult,
)
from orqestra.calls.routing import RouteOption, check_routes, check_units, choose_route
from orqestra.domain.errors import PermanentError
from orqestra.domain.leases import check_duration
from orqestra.workloads.invoice.checks import Finding, Verdict, run_checks
from orqestra.workloads.invoice.model import (
    Invoice,
    Issue,
    Malformed,
    ambiguous_fields,
    normalize_invoice,
    parse_canonical,
    substitute,
)

REQUIRED_CAPABILITY = "interpret_amount"
PROTOCOL_VIOLATION = "provider_protocol_violation"


class Status(StrEnum):
    """The outcome for one invoice. Values are stable identifiers for storage."""

    VERIFIED = "verified"
    REJECTED = "rejected"
    NEEDS_REVIEW = "needs_review"
    MALFORMED = "malformed"


class Reason(StrEnum):
    """Why an invoice needs review."""

    NO_ELIGIBLE_ROUTE = "no_eligible_route"
    PROVIDER_RESPONSE_INVALID = "provider_response_invalid"
    PROVIDER_CALL_CAP_REACHED = "provider_call_cap_reached"
    # The ladder's engine reasons (escalation.ReviewReason), only with a ladder.
    READS_DISAGREE = "reads_disagree"
    DOUBTFUL_VALUE = "doubtful_value"
    READS_DISAGREE_AFTER_ESCALATION = "reads_disagree_after_escalation"


class VerificationCancelled(Exception):  # noqa: N818 - it reports a stop, not an error
    """``cancelled()`` was true before a provider call.

    It is raised so this module need not import the worker; the handler turns it
    into ``HandlerCancelled``.
    """


@dataclass(frozen=True, slots=True)
class RoutingAudit:
    """Which route was chosen and, in memory only, what was estimated and called.

    Only ``route_id`` is ever stored. ``provider_calls`` counts this invoice's
    ``interpret`` invocations, including repeats a mock answers from its cache;
    it is 0 when the cap stopped the invoice. Each invocation is also numbered and,
    with a recorder, recorded by ``ProviderCalls``.
    """

    route_id: str
    estimated_cost_units: int
    provider_calls: int


@dataclass(frozen=True, slots=True)
class VerificationOutcome:
    status: Status
    provider_assisted: bool
    findings: tuple[Finding, ...]
    issues: tuple[Issue, ...]
    reason: Reason | None
    routing: RoutingAudit | None
    # The sum of the provider's own usage reports, or None if it reported none. In memory
    # only: never stored, and never used to decide anything.
    reported_cost_units: int | None = None
    # With a ladder, the rung above 0 whose read decided (or, for a review, the last rung
    # read). None otherwise: without a ladder, without a call, or at rung 0, so a run that
    # never climbs gives today's outcome exactly.
    rung: int | None = None


def _never() -> bool:
    return False


def check_call_cap(name: str, value: object) -> int:
    """Return ``value`` if it is an ``int`` (not a ``bool``) from 0 to ``MAX_CALL_SEQ``."""
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{name} must be an integer, got {type(value).__name__}"
        raise TypeError(msg)
    if not 0 <= value <= MAX_CALL_SEQ:
        msg = f"{name} must be between 0 and {MAX_CALL_SEQ}"
        raise ValueError(msg)
    return value


# The ledger's identifier rule, as calls/routing.py has it.
# TODO(P2): import one exported name once calls/routing.py exports one (outside P2-3's paths).
_ROUTE_ID = re.compile(r"[A-Za-z0-9._-]{1,64}", re.ASCII)


def check_route_caps(name: str, value: object, attempt_cap: int) -> Mapping[str, int] | None:
    """A read-only copy of ``value``, route id to cap, each from 0 to ``attempt_cap``.

    ``None`` stays ``None``: no route has a cap of its own. A route id must fit the
    ledger's identifier rule. ``TypeError`` or ``ValueError`` otherwise; no message
    quotes a route id or a cap.
    """
    if value is None:
        return None
    if not isinstance(value, Mapping):
        msg = f"{name} must map route ids to caps, got {type(value).__name__}"
        raise TypeError(msg)
    caps: dict[str, int] = {}
    for route_id, cap in value.items():
        if not isinstance(route_id, str):
            msg = f"{name} must have str route ids"
            raise TypeError(msg)
        if _ROUTE_ID.fullmatch(route_id) is None:
            msg = f"{name} has a route id that is not 1 to 64 letters, digits, '.', '_' or '-'"
            raise ValueError(msg)
        checked = check_call_cap(name, cap)
        if checked > attempt_cap:
            msg = f"{name} has a cap above the attempt's cap"
            raise ValueError(msg)
        caps[route_id] = checked
    return MappingProxyType(caps)


def check_recorder(value: object) -> ProviderCallRecorder | None:
    """Return ``value`` if it is ``None`` or a ``ProviderCallRecorder``; else ``TypeError``."""
    if value is None or isinstance(value, ProviderCallRecorder):
        return value
    msg = f"recorder must be a ProviderCallRecorder, got {type(value).__name__}"
    raise TypeError(msg)


def _check_instance[T](name: str, value: object, kind: type[T]) -> T:
    if not isinstance(value, kind):
        msg = f"{name} must be a {kind.__name__}, got {type(value).__name__}"
        raise TypeError(msg)
    return value


class ProviderCalls:
    """One attempt's provider calls: the only source of its ``call_seq`` and its cap.

    ``cap`` is the most calls the attempt may make, 0 to ``MAX_CALL_SEQ``.
    ``route_caps``, if given, maps a route id to the most calls the attempt may
    make on that route, each at most ``cap``; a route it does not name is bounded
    by ``cap`` alone. Without ``route_caps`` every route shares ``cap``, as before
    per-route caps existed. With a ``recorder``, every call is recorded; with
    ``None``, calls are only numbered and counted. ``made`` (and ``made_on``, per
    route) counts the calls whose intent was recorded (or, without a recorder,
    that were made), so a call whose intent could not be recorded is not counted
    and was not made. It takes no lock: an attempt has a single writer.
    """

    def __init__(
        self,
        *,
        attempt_id: uuid.UUID,
        cap: int,
        recorder: ProviderCallRecorder | None,
        route_caps: Mapping[str, int] | None = None,
    ) -> None:
        self._attempt_id = _check_instance("attempt_id", attempt_id, uuid.UUID)
        self._cap = check_call_cap("cap", cap)
        self._route_caps = check_route_caps("route_caps", route_caps, self._cap)
        self._recorder = check_recorder(recorder)
        self._made = 0
        self._made_on: dict[str, int] = {}

    @property
    def made(self) -> int:
        return self._made

    @property
    def remaining(self) -> int:
        """Calls left under the attempt's cap, on every route together."""
        return self._cap - self._made

    def made_on(self, route_id: str) -> int:
        """Calls made on ``route_id`` in this attempt."""
        return self._made_on.get(route_id, 0)

    def remaining_for(self, route_id: str) -> int:
        """Calls left for ``route_id``: under the attempt's cap and the route's own, if any."""
        if self._route_caps is None or route_id not in self._route_caps:
            return self.remaining
        return min(self.remaining, self._route_caps[route_id] - self.made_on(route_id))

    def call(
        self,
        provider: Provider,
        request: ProviderRequest,
        *,
        item_index: int,
        estimated_cost_units: int,
        rung: int | None = None,
        escalated_from_seq: int | None = None,
        escalation_trigger: Signal | None = None,
    ) -> ProviderResponse:
        """Record the intent, make the call, record how it ended; return the reply.

        ``rung``, ``escalated_from_seq`` and ``escalation_trigger`` are recorded with
        the intent (migration 0010). A ``None`` rung means a call at rung 0 of a
        ladder, or a call without one: rung 0 is recorded as today, rung-less, so a
        run that never climbs records exactly today's calls. A call above rung 0,
        each retry included, names the call whose signal moved the item to its
        rung, and that signal.

        Raises ``RuntimeError`` if the caps leave no call on the request's route. A
        provider error is raised again as a fresh error with the same code, and
        anything else the provider does wrong as
        ``PermanentError("provider_protocol_violation")``. Whatever the recorder
        raises propagates unchanged, and an intent outside the recordable range
        raises ``ValueError``; in both cases before the call.
        """
        if self.remaining_for(request.route_id) <= 0:
            msg = "the attempt has no provider call left on this route under its caps"
            raise RuntimeError(msg)
        call_seq = self._made
        if self._recorder is not None:
            self._recorder.record_intent(
                ProviderCallIntent(
                    attempt_id=self._attempt_id,
                    call_seq=call_seq,
                    item_index=item_index,
                    route_id=request.route_id,
                    capability=request.capability,
                    field_kind=request.field_kind,
                    estimated_cost_units=estimated_cost_units,
                    rung=rung,
                    escalated_from_seq=escalated_from_seq,
                    escalation_trigger=escalation_trigger,
                )
            )
        self._made += 1
        self._made_on[request.route_id] = self.made_on(request.route_id) + 1
        reply = _ask(provider, request)  # a BaseException passes through: no result
        if isinstance(reply, ProviderResponse):
            self._record_result(call_seq, CallOutcome.ANSWERED, None, reply.usage)
            return reply
        if isinstance(reply, ProviderTransientError | ProviderPermanentError):
            self._record_result(call_seq, CallOutcome.FAILED, reply.code, None)
        raise reply from None

    def _record_result(
        self,
        call_seq: int,
        outcome: CallOutcome,
        failure_code: TransientCode | PermanentCode | None,
        usage: ProviderUsage | None,
    ) -> None:
        if self._recorder is None:
            return
        result = ProviderCallResult(
            attempt_id=self._attempt_id,
            call_seq=call_seq,
            outcome=outcome,
            failure_code=failure_code,
            usage=usage,
        )
        self._recorder.record_result(result)


def check_wiring(
    routes: Sequence[RouteOption], providers: Mapping[str, Provider], timeout: timedelta
) -> None:
    """Raise unless every route has a provider and ``timeout`` is a positive duration."""
    check_duration("timeout", timeout)
    for route in check_routes(routes):
        if route.route_id not in providers:
            msg = f"route {route.route_id!r} has no provider"
            raise ValueError(msg)


def verify_invoice(
    raw: object,
    *,
    routes: Sequence[RouteOption],
    providers: Mapping[str, Provider],
    timeout: timedelta,
    calls: ProviderCalls,
    item_index: int,
    max_cost_units: int | None = None,
    cancelled: Callable[[], bool] = _never,
    ladder: LadderPolicy | None = None,
) -> VerificationOutcome:
    """Verify one invoice value; see the module docstring for the order of decisions.

    ``calls`` is the attempt's ``ProviderCalls`` and ``item_index`` the invoice's
    absolute index, which every recorded intent carries. ``ladder``, if given, is
    climbed instead of one chosen route.
    """
    check_wiring(routes, providers, timeout)
    if ladder is not None:
        _check_instance("ladder", ladder, LadderPolicy)
    _check_instance("calls", calls, ProviderCalls)
    check_units("item_index", item_index)
    if max_cost_units is not None:
        check_units("max_cost_units", max_cost_units)
    normalized = normalize_invoice(raw)
    if isinstance(normalized, Malformed):
        return VerificationOutcome(Status.MALFORMED, False, (), normalized.issues, None, None)
    invoice = normalized
    findings = run_checks(invoice)
    verdicts = {finding.verdict for finding in findings}
    if Verdict.FAIL in verdicts:
        return VerificationOutcome(Status.REJECTED, False, findings, (), None, None)
    if Verdict.INDETERMINATE not in verdicts:
        return VerificationOutcome(Status.VERIFIED, False, findings, (), None, None)
    if ladder is not None:
        climb = _Climb(invoice, findings, routes, providers, timeout, calls, item_index)
        return climb.run(ladder, max_cost_units, cancelled)

    decision = choose_route(routes, capability=REQUIRED_CAPABILITY, max_cost_units=max_cost_units)
    route = decision.chosen
    if route is None:
        return VerificationOutcome(
            Status.NEEDS_REVIEW, False, findings, (), Reason.NO_ELIGIBLE_ROUTE, None
        )
    estimate = cast(int, route.estimated_cost_units)  # an eligible route has an estimate
    fields = ambiguous_fields(invoice)
    if calls.remaining_for(route.route_id) < len(fields):
        # Spending part of the cap would still leave the invoice undecided.
        audit = RoutingAudit(route.route_id, estimate, 0)
        return VerificationOutcome(
            Status.NEEDS_REVIEW, False, findings, (), Reason.PROVIDER_CALL_CAP_REACHED, audit
        )
    provider = providers[route.route_id]
    values: dict[str, int] = {}
    asked = 0
    reported: int | None = None
    for field in fields:
        if cancelled():
            raise VerificationCancelled
        request = make_request(
            capability=REQUIRED_CAPABILITY,
            route_id=route.route_id,
            field_kind=field.kind,
            raw=field.raw,
            timeout=timeout,
        )
        response = calls.call(
            provider, request, item_index=item_index, estimated_cost_units=estimate
        )
        asked += 1
        value = _valid_value(response)
        if value is None:
            audit = RoutingAudit(route.route_id, estimate, asked)
            return VerificationOutcome(
                Status.NEEDS_REVIEW,
                False,
                findings,
                (),
                Reason.PROVIDER_RESPONSE_INVALID,
                audit,
                reported,
            )
        values[field.path] = value
        if response.reported_cost_units is not None:
            reported = (reported or 0) + response.reported_cost_units
    audit = RoutingAudit(route.route_id, estimate, asked)
    return _decided_with_provider(substitute(invoice, values), audit, reported)


def _above_zero(rung: int | None) -> int | None:
    """``rung`` if it is above 0, else ``None``: rung 0 is reported as today, rung-less."""
    return rung if rung else None


_STATUS = {
    escalation.Status.VERIFIED: Status.VERIFIED,
    escalation.Status.REJECTED: Status.REJECTED,
    escalation.Status.NEEDS_REVIEW: Status.NEEDS_REVIEW,
}


@dataclass(frozen=True, slots=True)
class _RungRead:
    """One read of the invoice at one rung: the ladder's view and today's outcome for it."""

    read: Read
    outcome: VerificationOutcome
    asked: int


class _Climb:
    """One invoice climbing a ladder; ``run`` drives ``escalation.next_step``."""

    def __init__(
        self,
        invoice: Invoice,
        findings: tuple[Finding, ...],
        routes: Sequence[RouteOption],
        providers: Mapping[str, Provider],
        timeout: timedelta,
        calls: ProviderCalls,
        item_index: int,
    ) -> None:
        self._invoice = invoice
        self._findings = findings
        self._routes = routes
        self._providers = providers
        self._timeout = timeout
        self._calls = calls
        self._item_index = item_index
        self._fields = ambiguous_fields(invoice)
        self._asked = 0
        self._reported: int | None = None

    def _eligible(self, route_id: str, max_cost_units: int | None) -> RouteOption | None:
        """``route_id`` if it is one of the routes and eligible as step 3 decides; else None."""
        own = [route for route in self._routes if route.route_id == route_id]
        decision = choose_route(own, capability=REQUIRED_CAPABILITY, max_cost_units=max_cost_units)
        return decision.chosen

    def _review(
        self, reason: Reason, route: RouteOption | None, rung: int | None
    ) -> VerificationOutcome:
        audit = None
        if route is not None:
            audit = RoutingAudit(route.route_id, cast(int, route.estimated_cost_units), self._asked)
        return VerificationOutcome(
            Status.NEEDS_REVIEW,
            False,
            self._findings,
            (),
            reason,
            audit,
            self._reported,
            _above_zero(rung),
        )

    def run(
        self, ladder: LadderPolicy, max_cost_units: int | None, cancelled: Callable[[], bool]
    ) -> VerificationOutcome:
        need = len(self._fields)
        first = self._eligible(ladder.ladder[0], max_cost_units)
        if first is None:
            return self._review(Reason.NO_ELIGIBLE_ROUTE, None, None)
        # Rung 0 is entered as today (step 4): its reads, without reserving retries.
        if self._calls.remaining_for(first.route_id) < need * ladder.reads_at(0):
            return self._review(Reason.PROVIDER_CALL_CAP_REACHED, first, None)

        def calls_left(rung: int) -> bool:
            route_id = ladder.ladder[rung]
            return self._calls.remaining_for(route_id) >= need * ladder.calls_for(rung)

        made = [self._rung(ladder, 0, first, None, None, cancelled)]
        route = first
        while True:
            step = escalation.next_step(ladder, [r.read for r in made], calls_left)
            if isinstance(step, Accept):
                return self._accepted(made[-1], route)
            if isinstance(step, Review):
                return self._review(Reason(step.reason.value), route, len(made) - 1)
            target = self._eligible(ladder.ladder[step.to_rung], max_cost_units)
            if target is None:
                return self._review(Reason.NO_ELIGIBLE_ROUTE, route, len(made) - 1)
            origin = self._calls.made - 1  # the last call of the rung that raised the trigger
            made.append(self._rung(ladder, step.to_rung, target, origin, step.trigger, cancelled))
            route = target

    def _accepted(self, last: _RungRead, route: RouteOption) -> VerificationOutcome:
        audit = RoutingAudit(route.route_id, cast(int, route.estimated_cost_units), self._asked)
        rung = _above_zero(last.read.rung)
        return VerificationOutcome(
            last.outcome.status,
            last.outcome.provider_assisted,
            last.outcome.findings,
            (),
            last.outcome.reason,
            audit,
            self._reported,
            rung,
        )

    def _rung(
        self,
        ladder: LadderPolicy,
        rung: int,
        route: RouteOption,
        origin: int | None,
        trigger: Signal | None,
        cancelled: Callable[[], bool],
    ) -> _RungRead:
        reads = [
            self._read(rung, route, origin, trigger, cancelled)
            for _ in range(ladder.reads_at(rung))
        ]
        if len(reads) == 1:
            return reads[0]
        a, b = reads
        combined = escalation.combine_rung_reads(a.read, b.read)
        chosen = b if (not a.read.usable and b.read.usable) else a
        return _RungRead(combined, chosen.outcome, chosen.asked)

    def _read(
        self,
        rung: int,
        route: RouteOption,
        origin: int | None,
        trigger: Signal | None,
        cancelled: Callable[[], bool],
    ) -> _RungRead:
        estimate = cast(int, route.estimated_cost_units)
        provider = self._providers[route.route_id]
        values: dict[str, int] = {}
        asked = 0
        for field in self._fields:
            if cancelled():
                raise VerificationCancelled
            request = make_request(
                capability=REQUIRED_CAPABILITY,
                route_id=route.route_id,
                field_kind=field.kind,
                raw=field.raw,
                timeout=self._timeout,
            )
            response = self._calls.call(
                provider,
                request,
                item_index=self._item_index,
                estimated_cost_units=estimate,
                rung=rung if rung > 0 else None,
                escalated_from_seq=origin,
                escalation_trigger=trigger,
            )
            asked += 1
            self._asked += 1
            value = _valid_value(response)
            if value is None:
                outcome = VerificationOutcome(
                    Status.NEEDS_REVIEW,
                    False,
                    self._findings,
                    (),
                    Reason.PROVIDER_RESPONSE_INVALID,
                    None,
                )
                verdict = escalation.Verdict(
                    escalation.Status.NEEDS_REVIEW, Reason.PROVIDER_RESPONSE_INVALID.value
                )
                unusable = Read(rung, frozenset({Signal.REPLY_UNUSABLE}), {}, verdict)
                return _RungRead(unusable, outcome, asked)
            values[field.path] = value
            if response.reported_cost_units is not None:
                self._reported = (self._reported or 0) + response.reported_cost_units
        decided = _decided_with_provider(substitute(self._invoice, values), None, None)
        signals = (
            frozenset({Signal.RULE_FAILED})
            if decided.status is Status.REJECTED
            else frozenset[Signal]()
        )
        checked = {path: str(value) for path, value in values.items()}
        verdict = escalation.Verdict(escalation.Status(decided.status.value))
        return _RungRead(Read(rung, signals, checked, verdict), decided, asked)


def _decided_with_provider(
    invoice: Invoice, audit: RoutingAudit | None, reported: int | None
) -> VerificationOutcome:
    findings = run_checks(invoice)
    failed = any(finding.verdict is Verdict.FAIL for finding in findings)
    status = Status.REJECTED if failed else Status.VERIFIED
    return VerificationOutcome(status, True, findings, (), None, audit, reported)


def _ask(provider: Provider, request: ProviderRequest) -> ProviderResponse | Exception:
    """The provider's reply, or the fixed-text error to raise in place of whatever it did.

    The error is returned, not raised, so the caller raises it outside the handlers
    below (nothing is chained) and records the call outside them too: a recorder's
    exception is never caught here.
    """
    try:
        reply = _reply_of(provider, request)
    except ProviderTransientError as exc:
        return ProviderTransientError(exc.code)
    except ProviderPermanentError as exc:
        return ProviderPermanentError(exc.code)
    except Exception:  # whatever it was, its text is not ours to store
        return PermanentError(PROTOCOL_VIOLATION)
    if isinstance(reply, ProviderResponse):
        return reply
    return PermanentError(PROTOCOL_VIOLATION)


def _reply_of(provider: Provider, request: ProviderRequest) -> object:
    """What the provider returned, typed as unchecked: a broken provider may return anything."""
    return provider.interpret(request)


def _valid_value(response: ProviderResponse) -> int | None:
    """The integer the reply denotes, or ``None`` if the reply is not acceptable."""
    cost: object = response.reported_cost_units
    if cost is not None and (isinstance(cost, bool) or not isinstance(cost, int) or cost < 0):
        return None
    return parse_canonical(response.value)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
