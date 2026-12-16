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
- **Claims, not workers.** The database records which kinds were *claimed*,
  not which kinds a worker supports. ``kind_unclaimed`` therefore means "no
  claim seen and nothing running", and an idle worker is invisible. The claim
  look-back must reach at least ``unclaimed_after_s``, or ``assess`` refuses.
- **Failures by class, revocations by reason.** A failure is ``transient``,
  ``permanent`` or ``unclassified``; only the last two count towards
  ``failures_rising``. A revocation for an ended lease or deadline is the sign
  of a dead or stuck worker and counts towards ``revocations_rising``; one at
  the end of a requested cancellation's grace does not.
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
    REVOCATIONS_RISING = "revocations_rising"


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
    FindingCode.REVOCATIONS_RISING: Severity.WARNING,
}

FAILED_STATE = "failed"
REVOKED_STATE = "revoked"
FINISHED_STATES = frozenset({"succeeded", FAILED_STATE, "cancelled", REVOKED_STATE})
"""Migration 0002's attempt states, less ``running``: the states an attempt finishes in."""
FAILURE_KINDS = frozenset({"transient", "permanent", "unclassified"})
"""Migration 0001's closed set of ``attempts.failure_kind``."""
COUNTED_FAILURE_KINDS = frozenset({"permanent", "unclassified"})
"""The failures ``failures_rising`` counts: a transient one is retried."""
REVOKED_REASONS = frozenset({"lease_expired", "deadline_exceeded", "cancellation_grace_expired"})
"""Migration 0003's closed set of ``attempts.revoked_reason``."""
COUNTED_REVOKED_REASONS = frozenset({"lease_expired", "deadline_exceeded"})
"""The revocations ``revocations_rising`` counts: a dead or stuck worker's."""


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
    has passed; ``oldest_eligible_age_s`` is how long the oldest eligible one has
    been eligible, measured from ``greatest(updated_at, available_at)`` so that a
    requeued task does not read as old (``None`` when none is eligible);
    ``blocked`` counts staged tasks waiting for their stage's barrier.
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
    sweep has revoked yet; ``near_deadline`` those whose remaining time is within
    the read's ``deadline_margin_share`` of their own span (``deadline_at -
    started_at``); ``cancel_requested`` those whose task has a pending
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
        if self.state not in FINISHED_STATES:
            raise ValueError(f"state must be one of {sorted(FINISHED_STATES)}")
        _count("count", self.count)


@dataclass(frozen=True, slots=True)
class FailedCount:
    """Failed attempts of one kind in the window, by ``error_type`` and ``failure_kind``."""

    kind: str
    error_type: str
    failure_kind: str
    count: int

    def __post_init__(self) -> None:
        _kind(self.kind)
        if type(self.error_type) is not str or not self.error_type.strip():
            raise ValueError("error_type must be a non-blank string")
        if self.failure_kind not in FAILURE_KINDS:
            raise ValueError(f"failure_kind must be one of {sorted(FAILURE_KINDS)}")
        _count("count", self.count)


@dataclass(frozen=True, slots=True)
class RevokedCount:
    """Attempts of one kind revoked in the window with one ``revoked_reason``."""

    kind: str
    reason: str
    count: int

    def __post_init__(self) -> None:
        _kind(self.kind)
        if self.reason not in REVOKED_REASONS:
            raise ValueError(f"reason must be one of {sorted(REVOKED_REASONS)}")
        _count("count", self.count)


def _unique(name: str, keys: Iterable[tuple[str, ...]]) -> None:
    seen: set[tuple[str, ...]] = set()
    for key in keys:
        if key in seen:
            raise ValueError(f"{name} lists a key twice")
        seen.add(key)


def _share(name: str, value: float) -> None:
    if type(value) not in (int, float) or not 0 < value <= 1:
        raise ValueError(f"{name} must be within (0, 1]")


def _adds_up(
    finished: Iterable[FinishedCount],
    state: str,
    parts: Iterable[FailedCount] | Iterable[RevokedCount],
) -> None:
    totals = {f.kind: f.count for f in finished if f.state == state}
    split: dict[str, int] = {}
    for part in parts:
        split[part.kind] = split.get(part.kind, 0) + part.count
    for kind in set(totals) | set(split):
        if totals.get(kind, 0) != split.get(kind, 0):
            raise ValueError(f"the {state} attempts of a kind do not add up to their split")


@dataclass(frozen=True, slots=True)
class FleetSnapshot:
    """What one consistent read says about the fleet.

    ``read_at`` is the database's one instant for the read, in UTC: every age is
    measured against it. ``window_s`` bounds the finished, failed and revoked
    counts. ``recovery_lag_s`` is how long ago the oldest unrevoked lease ended
    (``None`` when no lease has ended unrevoked). ``claimed_kinds`` are the
    kinds of which some attempt started within ``claim_lookback_s``.
    ``read_seconds`` is how long the read took, when measured.

    The failed and revoked counts of a kind add up to its ``failed`` and
    ``revoked`` finished counts.
    """

    read_at: datetime
    window_s: float
    claim_lookback_s: float
    deadline_margin_share: float
    queues: tuple[KindQueue, ...] = ()
    running: tuple[KindRunning, ...] = ()
    recovery_lag_s: float | None = None
    finished: tuple[FinishedCount, ...] = ()
    failed: tuple[FailedCount, ...] = ()
    revoked: tuple[RevokedCount, ...] = ()
    claimed_kinds: frozenset[str] = frozenset()
    workers_seen: int = 0
    read_seconds: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.read_at, datetime) or self.read_at.utcoffset() is None:
            raise ValueError("read_at must be an aware datetime")
        object.__setattr__(self, "read_at", self.read_at.astimezone(UTC))
        for name in ("window_s", "claim_lookback_s"):
            _seconds(name, getattr(self, name), optional=False)
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        _share("deadline_margin_share", self.deadline_margin_share)
        _seconds("recovery_lag_s", self.recovery_lag_s)
        _seconds("read_seconds", self.read_seconds)
        _count("workers_seen", self.workers_seen)
        for name, cls in (
            ("queues", KindQueue),
            ("running", KindRunning),
            ("finished", FinishedCount),
            ("failed", FailedCount),
            ("revoked", RevokedCount),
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
        _unique("failed", ((f.kind, f.error_type, f.failure_kind) for f in self.failed))
        _unique("revoked", ((r.kind, r.reason) for r in self.revoked))
        _adds_up(self.finished, FAILED_STATE, self.failed)
        _adds_up(self.finished, REVOKED_STATE, self.revoked)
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
    revocation_share: float = 0.1
    failure_min: int = 10

    def __post_init__(self) -> None:
        for name in ("unclaimed_after_s", "recovery_lag_s", "queue_age_s"):
            value = getattr(self, name)
            _seconds(name, value, optional=False)
            if value <= 0:
                raise ValueError(f"{name} must be positive")
        for name in ("deadline_share", "failure_share", "revocation_share"):
            _share(name, getattr(self, name))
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
            "claim_lookback_seconds": s.claim_lookback_s,
            "deadline_margin_share": s.deadline_margin_share,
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
                {
                    "kind": f.kind,
                    "error_type": f.error_type,
                    "failure_kind": f.failure_kind,
                    "count": f.count,
                }
                for f in sorted(s.failed, key=lambda f: (f.kind, f.error_type, f.failure_kind))
            ],
            "revoked_in_window": [
                {"kind": r.kind, "reason": r.reason, "count": r.count}
                for r in sorted(s.revoked, key=lambda r: (r.kind, r.reason))
            ],
            "workers_seen_in_window": s.workers_seen,
            "read_seconds": s.read_seconds,
        }


def _by_kind(snapshot: FleetSnapshot) -> Mapping[str, tuple[int, int, int]]:
    """Per kind: attempts finished in the window, counted failures, counted revocations."""
    totals: dict[str, list[int]] = {}
    for f in snapshot.finished:
        totals.setdefault(f.kind, [0, 0, 0])[0] += f.count
    for failed in snapshot.failed:
        if failed.failure_kind in COUNTED_FAILURE_KINDS:
            totals.setdefault(failed.kind, [0, 0, 0])[1] += failed.count
    for revoked in snapshot.revoked:
        if revoked.reason in COUNTED_REVOKED_REASONS:
            totals.setdefault(revoked.kind, [0, 0, 0])[2] += revoked.count
    return {kind: (t[0], t[1], t[2]) for kind, t in totals.items()}


def assess(snapshot: FleetSnapshot, thresholds: FleetThresholds | None = None) -> FleetHealth:
    """Judge ``snapshot`` against ``thresholds`` (the defaults when ``None``).

    Refuses a snapshot whose claim look-back is shorter than ``unclaimed_after_s``:
    it could not tell an unclaimed kind from one claimed just before it began.
    """
    t = thresholds if thresholds is not None else FleetThresholds()
    if snapshot.claim_lookback_s < t.unclaimed_after_s:
        msg = "the snapshot's claim_lookback_s is shorter than unclaimed_after_s"
        raise ValueError(msg)
    findings: list[Finding] = []
    working = {r.kind for r in snapshot.running if r.running > 0}

    for q in snapshot.queues:
        age = q.oldest_eligible_age_s
        if age is None:
            continue
        unclaimed = (
            q.kind not in snapshot.claimed_kinds
            and q.kind not in working
            and age > t.unclaimed_after_s
        )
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

    for kind, (total, failed, revoked) in _by_kind(snapshot).items():
        if total < t.failure_min:
            continue
        if failed / total >= t.failure_share:
            findings.append(
                Finding(FindingCode.FAILURES_RISING, kind, failed / total, float(t.failure_share))
            )
        if revoked / total >= t.revocation_share:
            findings.append(
                Finding(
                    FindingCode.REVOCATIONS_RISING,
                    kind,
                    revoked / total,
                    float(t.revocation_share),
                )
            )

    findings.sort(key=Finding.sort_key)
    return FleetHealth(snapshot=snapshot, thresholds=t, findings=tuple(findings))


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
