"""Judge a fleet's health from one snapshot of aggregate figures.

A ``FleetSnapshot`` holds what one read-only database snapshot says about the
whole fleet: queue depth and age per job kind, running attempts, attempts whose
lease ended without a revocation (recovery lag), and what finished in a recent
window. ``assess`` turns it into a ``FleetHealth`` with a short list of
findings, each with a closed code and severity.

What it says, and what it does not:

- **Counts and ages only.** A snapshot never holds a payload, a result, shared
  data, an error message or provider data. Failures are told apart only by
  ``error_type``, a closed class name.
- **Ages come from the database.** Every age is measured against the read's
  own instant (``read_at``), in the database, never from a local clock.
  ``assess`` takes no clock, so the same snapshot always gives the same
  findings.
- **Claims, not workers.** The database records which kinds were *claimed* in
  the window, not which kinds a worker supports. ``kind_unclaimed`` therefore
  means "no claim seen", and an idle worker is invisible.
- **Windowed figures are snapshots.** Nothing is kept between reads, so no
  figure is a monotonic counter.

The thresholds compare as their names say: an age or a lag must be *more
than* its threshold, a share of attempts near their deadline *more than* its
threshold, and a failed share *at least* its threshold, over at least
``failure_min`` finished attempts.
"""

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class FindingCode(StrEnum):
    """The closed set of things ``assess`` can report."""

    KIND_UNCLAIMED = "kind_unclaimed"
    RECOVERY_LAGGING = "recovery_lagging"
    QUEUE_AGING = "queue_aging"
    DEADLINE_PRESSURE = "deadline_pressure"
    FAILURES_RISING = "failures_rising"


class Severity(StrEnum):
    """How serious a finding is. An ``error`` makes the fleet unhealthy."""

    WARNING = "warning"
    ERROR = "error"

    @property
    def rank(self) -> int:
        return _SEVERITY_RANK[self]


_SEVERITY_RANK = {Severity.WARNING: 1, Severity.ERROR: 2}

_SEVERITY_OF = {
    FindingCode.KIND_UNCLAIMED: Severity.ERROR,
    FindingCode.RECOVERY_LAGGING: Severity.ERROR,
    FindingCode.QUEUE_AGING: Severity.WARNING,
    FindingCode.DEADLINE_PRESSURE: Severity.WARNING,
    FindingCode.FAILURES_RISING: Severity.WARNING,
}

FAILED_STATE = "failed"
"""The attempt state counted as a failure by ``failures_rising``."""


def _count(name: str, value: int) -> None:
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a non-negative int")


def _seconds(name: str, value: float | None, *, optional: bool = True) -> None:
    if value is None:
        if not optional:
            raise ValueError(f"{name} is required")
        return
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a finite, non-negative number of seconds")


def _kind(value: str) -> None:
    if type(value) is not str or not value.strip():
        raise ValueError("a kind must be a non-blank string")


@dataclass(frozen=True, slots=True)
class KindQueue:
    """Live tasks of one kind that no attempt is running.

    ``queued`` counts every queued task; ``eligible`` those whose retry delay
    has passed; ``oldest_eligible_age_s`` is the age of the oldest eligible one
    (``None`` when none is eligible); ``blocked`` counts staged tasks waiting
    for their stage's barrier.
    """

    kind: str
    queued: int
    eligible: int
    oldest_eligible_age_s: float | None
    blocked: int = 0

    def __post_init__(self) -> None:
        _kind(self.kind)
        _count("queued", self.queued)
        _count("eligible", self.eligible)
        _count("blocked", self.blocked)
        _seconds("oldest_eligible_age_s", self.oldest_eligible_age_s)
        if self.eligible > self.queued:
            raise ValueError("eligible cannot exceed queued")
        if (self.eligible == 0) != (self.oldest_eligible_age_s is None):
            raise ValueError("oldest_eligible_age_s is given exactly when a task is eligible")

    @property
    def delayed(self) -> int:
        """Queued tasks still waiting out a retry delay."""
        return self.queued - self.eligible


@dataclass(frozen=True, slots=True)
class KindRunning:
    """Running attempts of one kind.

    ``expired_unrevoked`` counts attempts whose lease has ended but that no
    sweep has revoked yet; ``near_deadline`` those whose deadline falls within
    the read's margin; ``cancel_requested`` those whose task has a pending
    cancellation request.
    """

    kind: str
    running: int
    expired_unrevoked: int = 0
    near_deadline: int = 0
    cancel_requested: int = 0

    def __post_init__(self) -> None:
        _kind(self.kind)
        for name in ("running", "expired_unrevoked", "near_deadline", "cancel_requested"):
            _count(name, getattr(self, name))
        for name in ("expired_unrevoked", "near_deadline", "cancel_requested"):
            if getattr(self, name) > self.running:
                raise ValueError(f"{name} cannot exceed running")


@dataclass(frozen=True, slots=True)
class FinishedCount:
    """Attempts of one kind that finished in the window in one state."""

    kind: str
    state: str
    count: int

    def __post_init__(self) -> None:
        _kind(self.kind)
        if type(self.state) is not str or not self.state.strip():
            raise ValueError("state must be a non-blank string")
        _count("count", self.count)


@dataclass(frozen=True, slots=True)
class FailedCount:
    """Failed attempts of one kind in the window with one ``error_type``."""

    kind: str
    error_type: str
    count: int

    def __post_init__(self) -> None:
        _kind(self.kind)
        if type(self.error_type) is not str or not self.error_type.strip():
            raise ValueError("error_type must be a non-blank string")
        _count("count", self.count)


def _unique(name: str, keys: Iterable[tuple[str, ...]]) -> None:
    seen: set[tuple[str, ...]] = set()
    for key in keys:
        if key in seen:
            raise ValueError(f"{name} lists {key!r} twice")
        seen.add(key)


@dataclass(frozen=True, slots=True)
class FleetSnapshot:
    """What one consistent read says about the fleet.

    ``read_at`` is the database's instant for the read, in UTC.
    ``recovery_lag_s`` is how long ago the oldest unrevoked lease ended
    (``None`` when no lease has ended unrevoked). ``claimed_kinds`` are the
    kinds of which some attempt started in the window. ``read_seconds`` is how
    long the read took, when measured.
    """

    read_at: datetime
    window_s: float
    deadline_margin_s: float
    queues: tuple[KindQueue, ...] = ()
    running: tuple[KindRunning, ...] = ()
    recovery_lag_s: float | None = None
    finished: tuple[FinishedCount, ...] = ()
    failed: tuple[FailedCount, ...] = ()
    claimed_kinds: frozenset[str] = frozenset()
    workers_seen: int = 0
    read_seconds: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.read_at, datetime) or self.read_at.utcoffset() is None:
            raise ValueError("read_at must be an aware datetime")
        object.__setattr__(self, "read_at", self.read_at.astimezone(UTC))
        _seconds("window_s", self.window_s, optional=False)
        _seconds("deadline_margin_s", self.deadline_margin_s, optional=False)
        if self.window_s <= 0:
            raise ValueError("window_s must be positive")
        _seconds("recovery_lag_s", self.recovery_lag_s)
        _seconds("read_seconds", self.read_seconds)
        _count("workers_seen", self.workers_seen)
        for name, cls in (
            ("queues", KindQueue),
            ("running", KindRunning),
            ("finished", FinishedCount),
            ("failed", FailedCount),
        ):
            items = tuple(getattr(self, name))
            if not all(type(item) is cls for item in items):
                raise ValueError(f"{name} must hold {cls.__name__} values")
            object.__setattr__(self, name, items)
        claimed = frozenset(self.claimed_kinds)
        for kind in claimed:
            _kind(kind)
        object.__setattr__(self, "claimed_kinds", claimed)
        _unique("queues", ((q.kind,) for q in self.queues))
        _unique("running", ((r.kind,) for r in self.running))
        _unique("finished", ((f.kind, f.state) for f in self.finished))
        _unique("failed", ((f.kind, f.error_type) for f in self.failed))
        expired = sum(r.expired_unrevoked for r in self.running)
        if (expired == 0) != (self.recovery_lag_s is None):
            raise ValueError("recovery_lag_s is given exactly when a lease ended unrevoked")


@dataclass(frozen=True, slots=True)
class FleetThresholds:
    """When ``assess`` raises each finding. The defaults are provisional."""

    unclaimed_after_s: float = 15 * 60
    recovery_lag_s: float = 5 * 60
    queue_age_s: float = 30 * 60
    deadline_share: float = 0.5
    failure_share: float = 0.2
    failure_min: int = 10

    def __post_init__(self) -> None:
        for name in ("unclaimed_after_s", "recovery_lag_s", "queue_age_s"):
            value = getattr(self, name)
            _seconds(name, value, optional=False)
            if value <= 0:
                raise ValueError(f"{name} must be positive")
        for name in ("deadline_share", "failure_share"):
            value = getattr(self, name)
            if type(value) not in (int, float) or not 0 < value <= 1:
                raise ValueError(f"{name} must be within (0, 1]")
        if type(self.failure_min) is not int or self.failure_min < 1:
            raise ValueError("failure_min must be a positive int")


@dataclass(frozen=True, slots=True)
class Finding:
    """One thing wrong with the fleet.

    ``kind`` is ``None`` for a fleet-wide finding. ``value`` is the measured
    figure (seconds or a share) and ``threshold`` the bound it crossed.
    """

    code: FindingCode
    kind: str | None
    value: float
    threshold: float
    severity: Severity = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "severity", _SEVERITY_OF[self.code])

    def sort_key(self) -> tuple[int, str, str]:
        return (-self.severity.rank, self.code.value, self.kind or "")

    def as_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "severity": self.severity.value,
            "kind": self.kind,
            "value": self.value,
            "threshold": self.threshold,
        }


@dataclass(frozen=True, slots=True)
class FleetHealth:
    """A snapshot, the thresholds it was judged by and the findings."""

    snapshot: FleetSnapshot
    thresholds: FleetThresholds
    findings: tuple[Finding, ...]

    @property
    def healthy(self) -> bool:
        """No error finding. Warnings alone leave the fleet healthy."""
        return not self.has_findings_at(Severity.ERROR)

    def has_findings_at(self, severity: Severity) -> bool:
        """Whether any finding is at least as serious as ``severity``."""
        return any(f.severity.rank >= severity.rank for f in self.findings)

    def as_dict(self) -> dict[str, Any]:
        """A JSON-ready view, in a fixed order."""
        s = self.snapshot
        return {
            "healthy": self.healthy,
            "read_at": s.read_at.isoformat(),
            "window_seconds": s.window_s,
            "deadline_margin_seconds": s.deadline_margin_s,
            "findings": [f.as_dict() for f in self.findings],
            "queues": [
                {
                    "kind": q.kind,
                    "queued": q.queued,
                    "eligible": q.eligible,
                    "delayed": q.delayed,
                    "blocked": q.blocked,
                    "oldest_eligible_age_seconds": q.oldest_eligible_age_s,
                    "claimed_in_window": q.kind in s.claimed_kinds,
                }
                for q in sorted(s.queues, key=lambda q: q.kind)
            ],
            "running": [
                {
                    "kind": r.kind,
                    "running": r.running,
                    "expired_unrevoked": r.expired_unrevoked,
                    "near_deadline": r.near_deadline,
                    "cancel_requested": r.cancel_requested,
                }
                for r in sorted(s.running, key=lambda r: r.kind)
            ],
            "recovery_lag_seconds": s.recovery_lag_s,
            "finished_in_window": [
                {"kind": f.kind, "state": f.state, "count": f.count}
                for f in sorted(s.finished, key=lambda f: (f.kind, f.state))
            ],
            "failed_in_window": [
                {"kind": f.kind, "error_type": f.error_type, "count": f.count}
                for f in sorted(s.failed, key=lambda f: (f.kind, f.error_type))
            ],
            "workers_seen_in_window": s.workers_seen,
            "read_seconds": s.read_seconds,
        }


def _finished_by_kind(finished: Iterable[FinishedCount]) -> Mapping[str, tuple[int, int]]:
    totals: dict[str, tuple[int, int]] = {}
    for f in finished:
        total, failed = totals.get(f.kind, (0, 0))
        totals[f.kind] = (total + f.count, failed + (f.count if f.state == FAILED_STATE else 0))
    return totals


def assess(snapshot: FleetSnapshot, thresholds: FleetThresholds | None = None) -> FleetHealth:
    """Judge ``snapshot`` against ``thresholds`` (the defaults when ``None``)."""
    t = thresholds if thresholds is not None else FleetThresholds()
    findings: list[Finding] = []

    for q in snapshot.queues:
        age = q.oldest_eligible_age_s
        if age is None:
            continue
        unclaimed = q.kind not in snapshot.claimed_kinds and age > t.unclaimed_after_s
        if unclaimed:
            findings.append(
                Finding(FindingCode.KIND_UNCLAIMED, q.kind, float(age), float(t.unclaimed_after_s))
            )
        elif age > t.queue_age_s:
            findings.append(
                Finding(FindingCode.QUEUE_AGING, q.kind, float(age), float(t.queue_age_s))
            )

    lag = snapshot.recovery_lag_s
    if lag is not None and lag > t.recovery_lag_s:
        findings.append(
            Finding(FindingCode.RECOVERY_LAGGING, None, float(lag), float(t.recovery_lag_s))
        )

    for r in snapshot.running:
        if r.running == 0:
            continue
        share = r.near_deadline / r.running
        if share > t.deadline_share:
            findings.append(
                Finding(FindingCode.DEADLINE_PRESSURE, r.kind, share, float(t.deadline_share))
            )

    for kind, (total, failed) in _finished_by_kind(snapshot.finished).items():
        if total < t.failure_min:
            continue
        share = failed / total
        if share >= t.failure_share:
            findings.append(
                Finding(FindingCode.FAILURES_RISING, kind, share, float(t.failure_share))
            )

    findings.sort(key=Finding.sort_key)
    return FleetHealth(snapshot=snapshot, thresholds=t, findings=tuple(findings))


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
