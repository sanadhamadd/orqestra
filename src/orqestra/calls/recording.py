"""What is recorded about each provider call, and the interface a recorder implements.

A caller records a ``ProviderCallIntent`` before it calls a provider and a
``ProviderCallResult`` once the call has ended in a known way. A call whose end
is unknown (the provider raised something that is not a provider error, returned
something that is not a ``ProviderResponse``, or the process was interrupted) has
an intent and no result: it stays *unresolved*.

The records carry only closed codes, numbers, route and capability names and the
provider's own ``ProviderUsage``. They never carry a raw string, a request id,
the reply's value, a prompt or ``reported_cost_units``. ``outcome`` uses the
usage ledger's values, and ``call_seq`` and ``item_index`` (``MAX_CALL_SEQ``) and
``estimated_cost_units`` (``MAX_COST_UNITS``) its ranges. ``route_id`` and
``capability`` are only checked to be a ``str`` here. On the invoice verification
path, ``route_id`` comes from a checked ``RouteOption``, which uses the ledger's
identifier pattern, and ``capability`` is the constant ``interpret_amount``, so
the ledger accepts every intent made there once a durable recorder adds the
provider. A record built some other way can carry a ``route_id`` the ledger
refuses; a durable recorder then raises in ``record_intent``, before the call.
``field_kind`` is ``None`` for a call about a whole document rather than one
amount (the ledger's column is nullable); the invoice verification path always
gives one. A result may carry what the provider said about the call:
``model_served`` and ``provider_generation_id`` (text, ``MODEL_MAX_LENGTH`` and
``GENERATION_ID_MAX_LENGTH``), ``input_tokens`` and ``output_tokens`` (up to
``BIGINT_MAX``) and ``latency_ms`` (up to ``INTEGER_MAX``). They are held to the
ledger's own rules (``orqestra.persistence.provider_usage``), mirrored here because
this module must not import persistence; a test keeps the limits equal. The text
rule: a ``str``, not blank after ``.strip()``, within its limit, without ``NUL`` and
encodable as UTF-8.
``usage`` is bounded only by ``ProviderUsage``, which is looser than the ledger's
amount range (below 1E+20, at most 18 decimal places): what a durable recorder does
with a reported amount outside that range is its own decision, and it learns of it
only after the call was made. A wrong type raises ``TypeError`` and a bad value
``ValueError``; no message quotes the rejected value.

A record does not name the provider, job, task or prompt version: a durable
recorder adds those from its own wiring, so this module never depends on the
worker.

This module performs no I/O. ``InMemoryCallRecorder`` keeps records in memory
only, for tests and local runs; it is not durable.
"""

import uuid
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

from orqestra.calls.escalation import AGREEMENT, ESCALATING, MAX_RUNGS, Signal
from orqestra.calls.provider import FieldKind, PermanentCode, ProviderUsage, TransientCode

MAX_CALL_SEQ = 2**31 - 1
MAX_COST_UNITS = 2**63 - 1
# The usage ledger's limits for a result's call metadata (orqestra.persistence.provider_usage).
MODEL_MAX_LENGTH = 128
GENERATION_ID_MAX_LENGTH = 128
BIGINT_MAX = 2**63 - 1
INTEGER_MAX = 2**31 - 1


class CallOutcome(StrEnum):
    """How a provider call ended, when that is known. The usage ledger's values."""

    ANSWERED = "answered"
    FAILED = "failed"


def _check_uuid(name: str, value: object) -> None:
    if not isinstance(value, uuid.UUID):
        msg = f"{name} must be a UUID, got {type(value).__name__}"
        raise TypeError(msg)


def _check_int(name: str, value: object, maximum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{name} must be an integer, got {type(value).__name__}"
        raise TypeError(msg)
    if value < 0:
        msg = f"{name} must not be negative"
        raise ValueError(msg)
    if value > maximum:
        msg = f"{name} must be at most {maximum}"
        raise ValueError(msg)


def _check_str(name: str, value: object) -> None:
    if not isinstance(value, str):
        msg = f"{name} must be a str, got {type(value).__name__}"
        raise TypeError(msg)


def _check_text(name: str, value: object, limit: int) -> None:
    """The ledger's text rule; messages never echo the value."""
    if not isinstance(value, str):
        msg = f"{name} must be a str, got {type(value).__name__}"
        raise TypeError(msg)
    if not value.strip():
        msg = f"{name} must not be blank"
        raise ValueError(msg)
    if len(value) > limit:
        msg = f"{name} must be at most {limit} characters"
        raise ValueError(msg)
    if "\x00" in value:
        msg = f"{name} must not contain NUL"
        raise ValueError(msg)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        msg = f"{name} must be valid Unicode text"
        raise ValueError(msg) from None


def _check_type(name: str, value: object, *kinds: type) -> None:
    if not isinstance(value, kinds):
        expected = " or ".join(kind.__name__ for kind in kinds)
        msg = f"{name} must be a {expected}, got {type(value).__name__}"
        raise TypeError(msg)


# The signals a call above rung 0 may name as its escalation's trigger: those that move
# an item up the ladder, on their own or under the agreement rule. transient_exhausted
# never does (DEC-055). Migration 0010's CHECK holds the same list, pinned by a test.
ESCALATION_TRIGGERS: frozenset[Signal] = ESCALATING | AGREEMENT


def check_escalation(
    call_seq: int,
    rung: int | None,
    escalated_from_seq: int | None,
    escalation_trigger: Signal | None,
) -> None:
    """The rules migration 0010's CHECKs hold a call's rung and escalation to.

    ``rung`` is ``None`` (no ladder) or 0 to ``MAX_RUNGS - 1``. ``escalated_from_seq``
    and ``escalation_trigger`` are set together, exactly when ``rung`` is above 0;
    the call escalated from is an earlier one, and the trigger one of
    ``ESCALATION_TRIGGERS``.
    """
    if rung is not None:
        _check_int("rung", rung, MAX_RUNGS - 1)
    if (escalated_from_seq is None) != (escalation_trigger is None):
        msg = "escalated_from_seq and escalation_trigger must be set together"
        raise ValueError(msg)
    if (escalated_from_seq is not None) != (rung is not None and rung > 0):
        msg = "a call is escalated exactly when its rung is above 0"
        raise ValueError(msg)
    if escalated_from_seq is not None:
        _check_int("escalated_from_seq", escalated_from_seq, MAX_CALL_SEQ)
        if escalated_from_seq >= call_seq:
            msg = "escalated_from_seq must be an earlier call than call_seq"
            raise ValueError(msg)
        _check_type("escalation_trigger", escalation_trigger, Signal)
        if escalation_trigger not in ESCALATION_TRIGGERS:
            msg = "escalation_trigger must be a signal that can escalate"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True, kw_only=True)
class ProviderCallIntent:
    """Call ``call_seq`` of attempt ``attempt_id`` is about to be made.

    ``item_index`` is the absolute index of the item the call is about (the
    batch offset plus its position), at most ``MAX_CALL_SEQ``, and
    ``estimated_cost_units`` the chosen route's estimate, at most
    ``MAX_COST_UNITS``; the estimate is not accounting. ``field_kind`` is ``None``
    for a call about a whole document.

    ``rung`` is the ladder rung the call is made at, ``None`` for a call made
    without a ladder. A call above rung 0 names the earlier call whose result made
    the item climb (``escalated_from_seq``) and the signal that did
    (``escalation_trigger``). Every call at rung k > 0, retries included, names the
    call whose signal moved the item to rung k, and that signal: a rung-1 retry
    repeats the first rung-1 call's origin and trigger. The rules are
    ``check_escalation``'s.
    """

    attempt_id: uuid.UUID
    call_seq: int
    item_index: int
    route_id: str
    capability: str
    field_kind: FieldKind | None
    estimated_cost_units: int
    rung: int | None = None
    escalated_from_seq: int | None = None
    escalation_trigger: Signal | None = None

    def __post_init__(self) -> None:
        _check_uuid("attempt_id", self.attempt_id)
        _check_int("call_seq", self.call_seq, MAX_CALL_SEQ)
        _check_int("item_index", self.item_index, MAX_CALL_SEQ)
        _check_str("route_id", self.route_id)
        _check_str("capability", self.capability)
        if self.field_kind is not None:
            _check_type("field_kind", self.field_kind, FieldKind)
        _check_int("estimated_cost_units", self.estimated_cost_units, MAX_COST_UNITS)
        check_escalation(self.call_seq, self.rung, self.escalated_from_seq, self.escalation_trigger)


@dataclass(frozen=True, slots=True, kw_only=True)
class ProviderCallResult:
    """How call ``call_seq`` of attempt ``attempt_id`` ended.

    ``failure_code`` is the provider error's code, set exactly when ``outcome``
    is ``FAILED``. ``usage`` is the provider's own report, if it gave one. The
    other optional fields are what the provider said about the call, held to the
    ledger's limits (module docstring); ``None`` when not known.
    """

    attempt_id: uuid.UUID
    call_seq: int
    outcome: CallOutcome
    failure_code: TransientCode | PermanentCode | None = None
    usage: ProviderUsage | None = None
    model_served: str | None = None
    provider_generation_id: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    latency_ms: int | None = None

    def __post_init__(self) -> None:
        _check_uuid("attempt_id", self.attempt_id)
        _check_int("call_seq", self.call_seq, MAX_CALL_SEQ)
        _check_type("outcome", self.outcome, CallOutcome)
        if self.failure_code is not None:
            _check_type("failure_code", self.failure_code, TransientCode, PermanentCode)
        if (self.failure_code is not None) != (self.outcome is CallOutcome.FAILED):
            msg = "failure_code must be set exactly when the outcome is FAILED"
            raise ValueError(msg)
        if self.usage is not None:
            _check_type("usage", self.usage, ProviderUsage)
        if self.model_served is not None:
            _check_text("model_served", self.model_served, MODEL_MAX_LENGTH)
        if self.provider_generation_id is not None:
            _check_text(
                "provider_generation_id", self.provider_generation_id, GENERATION_ID_MAX_LENGTH
            )
        if self.input_tokens is not None:
            _check_int("input_tokens", self.input_tokens, BIGINT_MAX)
        if self.output_tokens is not None:
            _check_int("output_tokens", self.output_tokens, BIGINT_MAX)
        if self.latency_ms is not None:
            _check_int("latency_ms", self.latency_ms, INTEGER_MAX)


@runtime_checkable
class ProviderCallRecorder(Protocol):
    """Where provider call records go.

    ``record_intent`` returns only once the intent is recorded; if it raises, the
    caller does not make the call. Whatever either method raises propagates to the
    caller unchanged.
    """

    def record_intent(self, intent: ProviderCallIntent) -> None: ...

    def record_result(self, result: ProviderCallResult) -> None: ...


type CallEvent = ProviderCallIntent | ProviderCallResult


class InMemoryCallRecorder:
    """A ``ProviderCallRecorder`` that keeps every record in memory, in order. Not durable.

    It raises ``ValueError``, and records nothing, for a defect in what it is
    given: per attempt, ``call_seq`` must start at 0 and go up by 1; a result
    needs a recorded intent; and a call has at most one result. It takes no lock:
    each attempt has a single writer thread.
    """

    def __init__(self) -> None:
        self._events: list[CallEvent] = []
        self._next_seq: dict[uuid.UUID, int] = {}
        self._resolved: set[tuple[uuid.UUID, int]] = set()

    @property
    def events(self) -> tuple[CallEvent, ...]:
        """Every intent and result, in the order they were recorded."""
        return tuple(self._events)

    @property
    def intents(self) -> tuple[ProviderCallIntent, ...]:
        return tuple(e for e in self._events if isinstance(e, ProviderCallIntent))

    @property
    def results(self) -> tuple[ProviderCallResult, ...]:
        return tuple(e for e in self._events if isinstance(e, ProviderCallResult))

    def unresolved(self) -> tuple[ProviderCallIntent, ...]:
        """The intents that have no result, in order."""
        return tuple(
            intent
            for intent in self.intents
            if (intent.attempt_id, intent.call_seq) not in self._resolved
        )

    def record_intent(self, intent: ProviderCallIntent) -> None:
        _check_type("intent", intent, ProviderCallIntent)
        expected = self._next_seq.get(intent.attempt_id, 0)
        if intent.call_seq != expected:
            msg = "call_seq must start at 0 and go up by 1 within an attempt"
            raise ValueError(msg)
        self._next_seq[intent.attempt_id] = expected + 1
        self._events.append(intent)

    def record_result(self, result: ProviderCallResult) -> None:
        _check_type("result", result, ProviderCallResult)
        key = (result.attempt_id, result.call_seq)
        if result.call_seq >= self._next_seq.get(result.attempt_id, 0):
            msg = "a result needs a recorded intent"
            raise ValueError(msg)
        if key in self._resolved:
            msg = "a call has at most one result"
            raise ValueError(msg)
        self._resolved.add(key)
        self._events.append(result)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
