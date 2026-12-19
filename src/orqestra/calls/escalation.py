"""Escalation along a ladder of routes: a pure step function, no I/O, no clock, no state.

An item is read by the first route of a ladder (rung 0). The workload checks the read
deterministically and describes it as a ``Read``: the signals its checks raised, the
normalised values the checks used, and the verdict they reached. ``next_step`` then decides
from the reads so far whether to accept a verdict, to read the item again one rung higher,
or to send it to review with an engine reason.

Every signal is computed by Orqestra from the reply and the document, never reported by the
model about itself. A low-confidence read is one where two reads at one rung disagree
(``reads_disagree``) or a value was accepted only by a lenient parse (``doubtful_value``).

The safety rule: a later read never overrules an earlier usable one. When a stronger read
follows a usable read, the item takes the stronger read's verdict only if both read the
same values for every field the checks used; otherwise it goes to review
(``reads_disagree_after_escalation``). So a misread at a higher rung can confirm a verdict
or send the item to review, but it cannot turn a rejected invoice into a verified one.
An accepted verdict is therefore always the latest read's: the first usable read, at
whatever rung it came (after only unusable reads it stands on its own), or a later read
that agrees with the last earlier usable one. Agreement outranks doubt: an agreeing read
is accepted even if it carries ``doubtful_value`` or ``field_missing`` itself.

What the ladder does not judge: whether the next route can do better. A cut-off reply
(``reply_unusable``) climbs like any unusable one, so a ladder whose next route has the
same output limit pays for a read that will likely be cut off too; order a ladder's routes
so each can do what the one below could not.

Defaults (owner questions open until answered; see the routing design note):
- only ``reply_unusable`` escalates; ``reads_disagree`` and ``doubtful_value`` are opt-in,
  and ``field_missing`` and ``rule_failed`` escalate only under the agreement rule;
- ``transient_exhausted`` is never a trigger: moving to another route after transient
  failures is failover, which DEC-055 rules out;
- a route with no calls left never sends an item to another route: the item goes to review
  (``provider_call_cap_reached``).

``run_item`` drives one item through ``next_step`` with a caller-supplied reader, which is
how a handler or an offline evaluation over recorded answers uses it.
"""

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType

MAX_RUNGS = 3
MAX_RETRIES_PER_CALL = 10
# The route identifier rule of ``orqestra.calls.routing`` (a test keeps the two equal).
ROUTE_ID_PATTERN = r"[A-Za-z0-9._-]{1,64}"
_ROUTE_ID = re.compile(ROUTE_ID_PATTERN, re.ASCII)


def _check_instance(name: str, value: object, kind: type) -> None:
    if not isinstance(value, kind):
        msg = f"{name} must be a {kind.__name__}, got {type(value).__name__}"
        raise TypeError(msg)


class Signal(StrEnum):
    """What a workload's checks found about one read. Values are stable identifiers."""

    REPLY_UNUSABLE = "reply_unusable"  # cut off, not JSON, or the wrong shape
    TRANSIENT_EXHAUSTED = "transient_exhausted"  # never a trigger (DEC-055)
    FIELD_MISSING = "field_missing"
    RULE_FAILED = "rule_failed"
    READS_DISAGREE = "reads_disagree"  # two reads at one rung differ
    DOUBTFUL_VALUE = "doubtful_value"  # a value was accepted only by a lenient parse


# Signals that move an item up the ladder on their own.
ESCALATING = frozenset({Signal.REPLY_UNUSABLE, Signal.READS_DISAGREE, Signal.DOUBTFUL_VALUE})
# Signals that move an item up only under the agreement rule: they are findings about the
# document, so a stronger read must confirm them, not replace them.
AGREEMENT = frozenset({Signal.FIELD_MISSING, Signal.RULE_FAILED})


class Status(StrEnum):
    VERIFIED = "verified"
    REJECTED = "rejected"
    NEEDS_REVIEW = "needs_review"


class ReviewReason(StrEnum):
    """Why the engine, not the checks, sent an item to review. Values are stable."""

    READS_DISAGREE = "reads_disagree"
    DOUBTFUL_VALUE = "doubtful_value"
    READS_DISAGREE_AFTER_ESCALATION = "reads_disagree_after_escalation"
    PROVIDER_CALL_CAP_REACHED = "provider_call_cap_reached"


_REVIEW_FOR = {
    Signal.READS_DISAGREE: ReviewReason.READS_DISAGREE,
    Signal.DOUBTFUL_VALUE: ReviewReason.DOUBTFUL_VALUE,
}


@dataclass(frozen=True, slots=True)
class Verdict:
    """What the workload's checks decided from one read; ``reason`` is the workload's code."""

    status: Status
    reason: str | None = None

    def __post_init__(self) -> None:
        _check_instance("status", self.status, Status)
        if self.reason is not None and (not isinstance(self.reason, str) or not self.reason):
            msg = "reason must be None or a non-empty str"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Read:
    """One rung's read of one item, as the workload's checks describe it.

    ``checked_fields`` maps each field the checks used to its normalised value as text; it
    is empty for an unusable read. ``verdict`` is what the checks decided from this read
    alone (for an unusable read, the workload's ``needs_review`` with its reason).
    """

    rung: int
    signals: frozenset[Signal]
    checked_fields: Mapping[str, str]
    verdict: Verdict

    def __post_init__(self) -> None:
        if isinstance(self.rung, bool) or not isinstance(self.rung, int):
            msg = f"rung must be an integer, got {type(self.rung).__name__}"
            raise TypeError(msg)
        if not 0 <= self.rung < MAX_RUNGS:
            msg = f"rung must be from 0 to {MAX_RUNGS - 1}"
            raise ValueError(msg)
        if not isinstance(self.signals, frozenset) or not all(
            isinstance(signal, Signal) for signal in self.signals
        ):
            msg = "signals must be a frozenset of Signal"
            raise TypeError(msg)
        _check_instance("verdict", self.verdict, Verdict)
        fields = dict(self.checked_fields)
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in fields.items()):
            msg = "checked_fields must map str to str"
            raise TypeError(msg)
        if Signal.REPLY_UNUSABLE in self.signals:
            if fields:
                msg = "an unusable read has no checked fields"
                raise ValueError(msg)
            if self.verdict.status is not Status.NEEDS_REVIEW:
                msg = "an unusable read's verdict is needs_review"
                raise ValueError(msg)
        object.__setattr__(self, "checked_fields", MappingProxyType(fields))

    @property
    def usable(self) -> bool:
        return Signal.REPLY_UNUSABLE not in self.signals


@dataclass(frozen=True, slots=True)
class Accept:
    """The item ends with this verdict."""

    verdict: Verdict


@dataclass(frozen=True, slots=True)
class Escalate:
    """Read the item again at ``to_rung``, because of ``trigger``."""

    to_rung: int
    trigger: Signal


@dataclass(frozen=True, slots=True)
class Review:
    """The item ends ``needs_review`` for an engine reason."""

    reason: ReviewReason


type Step = Accept | Escalate | Review


@dataclass(frozen=True, slots=True)
class LadderPolicy:
    """The routes an item may climb, in order, and what moves it up.

    ``escalate_on`` takes signals from ``ESCALATING``; ``agreement_triggers`` from
    ``AGREEMENT``; the two are disjoint. ``reads_disagree`` and ``second_read_on_rung0``
    go together: two reads at one rung are the only way a disagreement exists, and a
    second read whose disagreement nothing acts on would double rung 0's cost for nothing.
    ``retries_per_call`` is DEC-073's in-attempt retry count: a rung is entered only when
    its route can pay for every read with all its retries (``calls_for``).
    """

    ladder: tuple[str, ...]
    escalate_on: frozenset[Signal] = frozenset({Signal.REPLY_UNUSABLE})
    agreement_triggers: frozenset[Signal] = frozenset()
    second_read_on_rung0: bool = False
    retries_per_call: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.ladder, tuple) or not all(isinstance(r, str) for r in self.ladder):
            msg = "ladder must be a tuple of route ids"
            raise TypeError(msg)
        if not 1 <= len(self.ladder) <= MAX_RUNGS:
            msg = f"a ladder has 1 to {MAX_RUNGS} routes"
            raise ValueError(msg)
        if any(_ROUTE_ID.fullmatch(route) is None for route in self.ladder):
            msg = "each route id must be 1 to 64 letters, digits, '.', '_' or '-'"
            raise ValueError(msg)
        if len(set(self.ladder)) != len(self.ladder):
            msg = "a ladder's routes must be distinct"
            raise ValueError(msg)
        for name in ("escalate_on", "agreement_triggers"):
            value = getattr(self, name)
            if not isinstance(value, frozenset) or not all(isinstance(s, Signal) for s in value):
                msg = f"{name} must be a frozenset of Signal"
                raise TypeError(msg)
        if Signal.TRANSIENT_EXHAUSTED in self.escalate_on | self.agreement_triggers:
            msg = "transient_exhausted is not a trigger: that would be failover (DEC-055)"
            raise ValueError(msg)
        if not self.escalate_on <= ESCALATING:
            msg = "escalate_on takes only reply_unusable, reads_disagree and doubtful_value"
            raise ValueError(msg)
        if not self.agreement_triggers <= AGREEMENT:
            msg = "agreement_triggers takes only field_missing and rule_failed"
            raise ValueError(msg)
        _check_instance("second_read_on_rung0", self.second_read_on_rung0, bool)
        if Signal.READS_DISAGREE in self.escalate_on and not self.second_read_on_rung0:
            msg = "reads_disagree needs second_read_on_rung0"
            raise ValueError(msg)
        if self.second_read_on_rung0 and Signal.READS_DISAGREE not in self.escalate_on:
            msg = "second_read_on_rung0 needs reads_disagree in escalate_on"
            raise ValueError(msg)
        retries = self.retries_per_call
        if isinstance(retries, bool) or not isinstance(retries, int):
            msg = "retries_per_call must be an integer"
            raise TypeError(msg)
        if not 0 <= retries <= MAX_RETRIES_PER_CALL:
            msg = f"retries_per_call must be from 0 to {MAX_RETRIES_PER_CALL}"
            raise ValueError(msg)

    @property
    def triggers(self) -> frozenset[Signal]:
        return self.escalate_on | self.agreement_triggers

    def reads_at(self, rung: int) -> int:
        """How many reads one item makes at ``rung`` when it gets there."""
        return 2 if rung == 0 and self.second_read_on_rung0 else 1

    def calls_for(self, rung: int) -> int:
        """The most calls one item can make at ``rung``: its reads, each with every retry."""
        return self.reads_at(rung) * (1 + self.retries_per_call)

    def reachable_rungs(self) -> range:
        """The rungs an item can reach: only rung 0 when nothing triggers."""
        return range(len(self.ladder) if self.triggers else 1)

    def worst_case_calls(self) -> dict[str, int]:
        """Per route, the most calls one item can make: reads x (1 + retries_per_call)."""
        return {self.ladder[rung]: self.calls_for(rung) for rung in self.reachable_rungs()}


_POLICY_KEYS = frozenset(
    {"ladder", "escalate_on", "agreement_triggers", "second_read_on_rung0", "retries_per_call"}
)


def parse_ladder_policy(value: object) -> LadderPolicy:
    """A ``LadderPolicy`` from decoded JSON; errors never quote a value."""
    if not isinstance(value, Mapping):
        msg = "a ladder policy must be a JSON object"
        raise TypeError(msg)
    unknown = set(value) - _POLICY_KEYS
    if unknown:
        msg = f"unknown keys in a ladder policy: {len(unknown)}"
        raise ValueError(msg)
    ladder = value.get("ladder")
    if not isinstance(ladder, list):
        msg = "ladder must be a list of route ids"
        raise TypeError(msg)
    return LadderPolicy(
        ladder=tuple(ladder),
        escalate_on=_signals(value.get("escalate_on", [Signal.REPLY_UNUSABLE.value])),
        agreement_triggers=_signals(value.get("agreement_triggers", [])),
        second_read_on_rung0=value.get("second_read_on_rung0", False),
        retries_per_call=value.get("retries_per_call", 0),
    )


def _signals(value: object) -> frozenset[Signal]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        msg = "a trigger list must be a list of signal names"
        raise TypeError(msg)
    known = {signal.value for signal in Signal}
    if not set(value) <= known:
        msg = "a trigger list names an unknown signal"
        raise ValueError(msg)
    return frozenset(Signal(item) for item in value)


def disagreeing_fields(first: Read, second: Read) -> frozenset[str]:
    """The checked fields two usable reads do not read the same, a missing one included."""
    a, b = first.checked_fields, second.checked_fields
    return frozenset(name for name in set(a) | set(b) if a.get(name) != b.get(name))


def combine_rung_reads(first: Read, second: Read) -> Read:
    """Two reads at one rung as the rung's one read.

    Two reads that agree give the first. Two usable reads that disagree give the first with
    ``reads_disagree`` added. One usable and one unusable read give the usable one with
    ``reads_disagree`` added: the rung did read the item, so a later rung must agree with
    that read (the safety rule), but the rung is not trusted on its own. Two unusable reads
    give the first.
    """
    if first.rung != second.rung:
        msg = "both reads must be at the same rung"
        raise ValueError(msg)
    usable = [read for read in (first, second) if read.usable]
    if not usable:
        return first
    if len(usable) == 1:
        (only,) = usable
        return Read(
            only.rung, only.signals | {Signal.READS_DISAGREE}, only.checked_fields, only.verdict
        )
    if disagreeing_fields(first, second) or first.verdict != second.verdict:
        return Read(
            first.rung,
            first.signals | {Signal.READS_DISAGREE},
            first.checked_fields,
            first.verdict,
        )
    return first


def next_step(
    policy: LadderPolicy, reads: Sequence[Read], calls_left: Callable[[int], bool]
) -> Step:
    """What to do after ``reads``, one per rung from 0; see the module docstring.

    ``calls_left(rung)`` says whether that rung's route has calls left for this item under
    its cap. ``ValueError`` if ``reads`` is empty, longer than the ladder, or out of order.
    """
    _check_reads(policy, reads)
    latest = reads[-1]
    earlier = [read for read in reads[:-1] if read.usable]

    def climb(trigger: Signal, otherwise: Step) -> Step:
        target = latest.rung + 1
        if target >= len(policy.ladder):
            return otherwise
        if not calls_left(target):
            return Review(ReviewReason.PROVIDER_CALL_CAP_REACHED)
        return Escalate(target, trigger)

    if not latest.usable:
        if Signal.REPLY_UNUSABLE in policy.escalate_on:
            return climb(Signal.REPLY_UNUSABLE, Accept(latest.verdict))
        return Accept(latest.verdict)
    if earlier:
        # A stronger read after a usable one decides only by agreeing with it.
        before = earlier[-1]
        if disagreeing_fields(before, latest) or before.verdict != latest.verdict:
            return Review(ReviewReason.READS_DISAGREE_AFTER_ESCALATION)
        return Accept(latest.verdict)
    escalating = sorted(latest.signals & policy.escalate_on)
    if escalating:
        signal = escalating[0]
        return climb(signal, Review(_REVIEW_FOR[signal]))
    agreeing = sorted(latest.signals & policy.agreement_triggers)
    if agreeing:
        return climb(agreeing[0], Accept(latest.verdict))
    return Accept(latest.verdict)


def _check_reads(policy: LadderPolicy, reads: Sequence[Read]) -> None:
    if not reads:
        msg = "next_step needs at least one read"
        raise ValueError(msg)
    if len(reads) > len(policy.ladder):
        msg = "more reads than the ladder has rungs"
        raise ValueError(msg)
    if any(read.rung != rung for rung, read in enumerate(reads)):
        msg = "reads must be one per rung, from rung 0, in order"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class ItemRun:
    """How one item climbed: its reads (one per rung reached), its end, and calls per route."""

    reads: tuple[Read, ...]
    end: Accept | Review
    escalations: tuple[Escalate, ...]
    calls: Mapping[str, int] = field(default_factory=dict)


def run_item(
    policy: LadderPolicy,
    read: Callable[[int, int], Read],
    calls_left: Mapping[str, int],
) -> ItemRun:
    """Drive one item to its end. ``read(rung, n)`` makes read ``n`` (0 or 1) at ``rung``.

    ``calls_left`` is each route's remaining calls for this item. A rung is entered only when
    its route can pay for the rung's worst case, every read with all its retries
    (``LadderPolicy.calls_for``), and that worst case is then reserved; a rung it cannot pay
    for sends the item to review (``provider_call_cap_reached``), never to another route.
    So no retry can take a route past its cap. Rung 0 is always entered: the caller has
    already reserved it, as a handler does today. ``ItemRun.calls`` counts the reads made.
    """
    remaining = dict(calls_left)
    used: dict[str, int] = {}
    reads: list[Read] = []
    escalations: list[Escalate] = []

    def take(rung: int) -> Read:
        route = policy.ladder[rung]
        made = [read(rung, n) for n in range(policy.reads_at(rung))]
        used[route] = used.get(route, 0) + len(made)
        remaining[route] = remaining.get(route, 0) - policy.calls_for(rung)
        return made[0] if len(made) == 1 else combine_rung_reads(made[0], made[1])

    def affordable(rung: int) -> bool:
        return remaining.get(policy.ladder[rung], 0) >= policy.calls_for(rung)

    reads.append(take(0))
    while True:
        step = next_step(policy, reads, affordable)
        if isinstance(step, Escalate):
            escalations.append(step)
            reads.append(take(step.to_rung))
            continue
        return ItemRun(tuple(reads), step, tuple(escalations), MappingProxyType(used))


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
