"""A provable bound on one invoice job's provider calls, checked against its ledger (DEC-065).

The bound is ``cap * sum(max_attempts)`` over the job's tasks: every attempt makes at
most ``cap`` calls (the per-attempt cap, DEC-057), and a task starts at most
``max_attempts`` attempts. It needs no price and no unit, so it stays inside
DEC-062, and it can be computed before the job is submitted.

What the check can and cannot say:

- **The cap is the operator's assumption.** It lives only in each worker's
  wiring, and the ledger checks nothing but ``call_seq >= 0``, so the bound holds
  only if every worker of the job used that cap. Nothing enforces that, as with
  the retry settings. Every check therefore carries ``cap_source = "operator"``.
- **``exceeded``** means more calls are recorded than the bound allows. Recorded
  calls only grow, so this holds at any finality, even for a lower bound: the
  assumed cap is wrong, a worker ran with a larger one, or there is a defect.
- **``within``** needs a ``CLOSED`` report, and it holds for that snapshot only:
  the ledger accepts late writes, which can contradict a closed report.
- **``unknown``** is every other case, with the report's finality as the reason.
  Unknown usage is never read as zero.

**A job with a stored routing policy (P2)** is checked against the policy's caps
instead, with ``cap_source = "job"``: the job against ``cap * max_attempts_total``
and each route against ``(its cap, or the attempt's) * max_attempts_total``. Such a
cap is stored, and enforced by every worker at this version. A worker running
older code, or one built without per-route caps, enforces only its own cap, so a
breach shows as ``over_bound`` on the route (``exceeded``). A route the policy
does not allow has a bound of 0. The per-route bounds overcount when several
routes have no cap of their own (FINAL-AUDIT-P2 H3); only the job's bound is
tight.

Nothing is enforced and nothing is priced. Reported amounts and estimated
exposure stay in the usage report and are never added to the check.
"""

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

from orqestra.aggregation.usage import (
    JobUsageReport,
    RouteUsageReport,
    UsageFinality,
    calls_by_route,
    read_job_usage,
)
from orqestra.calls.route_policy import RoutingPolicy, job_bound, route_bound
from orqestra.persistence._shared import Conn
from orqestra.persistence.snapshots import DEFAULT_FETCH_SIZE, job_batch_snapshot
from orqestra.workloads.invoice.verify import check_call_cap


class BudgetVerdict(StrEnum):
    """How a job's recorded calls compare with its call bound."""

    WITHIN = "within"
    EXCEEDED = "exceeded"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class CallBudgetCheck:
    """A job's recorded calls against ``bound = cap * max_attempts_total``.

    ``unknown_reason`` is the report's finality when the verdict is ``unknown``,
    and ``None`` otherwise. ``routes`` is empty for ``cap_source = "operator"``;
    for ``"job"`` it holds every allowed route by id, then any route the policy
    does not allow.
    """

    cap: int
    max_attempts_total: int
    bound: int
    calls: int
    finality: UsageFinality
    verdict: BudgetVerdict
    unknown_reason: UsageFinality | None
    cap_source: Literal["operator", "job"] = "operator"
    routes: tuple["RouteBudgetCheck", ...] = ()


def call_bound(max_attempts_total: int, cap: int) -> int:
    """The most provider calls a job's attempts can make: ``cap * max_attempts_total``.

    ``cap`` must be an ``int`` (not a ``bool``) from 0 to ``MAX_CALL_SEQ``, and
    ``max_attempts_total`` a non-negative ``int``; ``TypeError`` or ``ValueError``
    otherwise.
    """
    checked_cap = check_call_cap("cap", cap)
    if isinstance(max_attempts_total, bool) or not isinstance(max_attempts_total, int):
        msg = f"max_attempts_total must be an integer, got {type(max_attempts_total).__name__}"
        raise TypeError(msg)
    if max_attempts_total < 0:
        msg = "max_attempts_total must not be negative"
        raise ValueError(msg)
    return checked_cap * max_attempts_total


def check_call_budget(
    report: JobUsageReport, *, max_attempts_total: int, cap: int
) -> CallBudgetCheck:
    """Compare ``report``'s recorded calls with the job's call bound; see the module docstring."""
    bound = call_bound(max_attempts_total, cap)
    if report.calls > bound:
        verdict = BudgetVerdict.EXCEEDED
    elif report.finality is UsageFinality.CLOSED:
        verdict = BudgetVerdict.WITHIN
    else:
        verdict = BudgetVerdict.UNKNOWN
    return CallBudgetCheck(
        cap=cap,
        max_attempts_total=max_attempts_total,
        bound=bound,
        calls=report.calls,
        finality=report.finality,
        verdict=verdict,
        unknown_reason=report.finality if verdict is BudgetVerdict.UNKNOWN else None,
    )


@dataclass(frozen=True, slots=True)
class RouteBudgetCheck:
    """Recorded calls against a bound from the stored policy.

    ``route_id`` ``None`` is the whole job, against the attempt's cap.
    ``allowed`` is false for a route the policy does not name (cap and bound 0).
    ``unknown_reason`` is the finality when the verdict is ``unknown``.
    """

    route_id: str | None
    allowed: bool
    cap: int
    max_attempts_total: int
    bound: int
    calls: int
    finality: UsageFinality
    verdict: BudgetVerdict
    unknown_reason: UsageFinality | None
    cap_source: Literal["job"] = "job"

    @property
    def over_bound(self) -> bool:
        """More calls are recorded than the stored bound allows: true at any finality."""
        return self.calls > self.bound


def _verdict(calls: int, bound: int, finality: UsageFinality) -> BudgetVerdict:
    if calls > bound:
        return BudgetVerdict.EXCEEDED  # recorded calls only grow: true at any finality
    if finality is UsageFinality.CLOSED:
        return BudgetVerdict.WITHIN
    return BudgetVerdict.UNKNOWN


def _check(
    route_id: str | None,
    *,
    allowed: bool,
    cap: int,
    max_attempts_total: int,
    bound: int,
    calls: int,
    finality: UsageFinality,
) -> RouteBudgetCheck:
    verdict = _verdict(calls, bound, finality)
    return RouteBudgetCheck(
        route_id=route_id,
        allowed=allowed,
        cap=cap,
        max_attempts_total=max_attempts_total,
        bound=bound,
        calls=calls,
        finality=finality,
        verdict=verdict,
        unknown_reason=finality if verdict is BudgetVerdict.UNKNOWN else None,
    )


def check_route_budgets(
    policy: RoutingPolicy,
    *,
    max_attempts_total: int,
    calls_by_route: Mapping[str, int],
    finality: UsageFinality,
) -> tuple[RouteBudgetCheck, ...]:
    """The job's check first, then every allowed route by id, then any route it does not allow.

    A route the policy allows with no recorded calls is checked at 0 calls.
    """
    _nonnegative("max_attempts_total", max_attempts_total)
    recorded = {route_id: _nonnegative("calls", n) for route_id, n in calls_by_route.items()}
    checks = [
        _check(
            None,
            allowed=True,
            cap=policy.max_calls_per_attempt,
            max_attempts_total=max_attempts_total,
            bound=job_bound(policy, max_attempts_total),
            calls=sum(recorded.values()),
            finality=finality,
        )
    ]
    for route in policy.routes:
        checks.append(
            _check(
                route.route_id,
                allowed=True,
                cap=policy.cap_for(route.route_id),
                max_attempts_total=max_attempts_total,
                bound=route_bound(policy, route.route_id, max_attempts_total),
                calls=recorded.get(route.route_id, 0),
                finality=finality,
            )
        )
    for route_id in sorted(set(recorded) - policy.route_ids):
        checks.append(
            _check(
                route_id,
                allowed=False,
                cap=0,
                max_attempts_total=max_attempts_total,
                bound=0,
                calls=recorded[route_id],
                finality=finality,
            )
        )
    return tuple(checks)


def _nonnegative(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{name} must be an integer, got {type(value).__name__}"
        raise TypeError(msg)
    if value < 0:
        msg = f"{name} must not be negative"
        raise ValueError(msg)
    return value


def check_policy_call_budget(
    report: JobUsageReport,
    routes: RouteUsageReport,
    *,
    max_attempts_total: int,
    policy: RoutingPolicy,
) -> CallBudgetCheck:
    """Compare ``report``'s recorded calls with the bounds of the job's stored policy.

    The caps are stored, and enforced by every worker at this version, so
    ``cap_source = "job"``. The check's own figures are the job's; ``routes``
    holds one check per route, each with ``over_bound`` and a verdict by the same
    rules as the job's. ``routes`` must be the report's own ``RouteUsageReport``,
    read in the same snapshot; routes that do not add up to its calls are
    ``ValueError``.
    """
    recorded = calls_by_route(routes.by_route)
    if sum(recorded.values()) != report.calls:
        msg = "a policy check needs the report's own by_route, read in the same snapshot"
        raise ValueError(msg)
    job, *checked = check_route_budgets(
        policy,
        max_attempts_total=max_attempts_total,
        calls_by_route=recorded,
        finality=report.finality,
    )
    return CallBudgetCheck(
        cap=job.cap,
        max_attempts_total=max_attempts_total,
        bound=job.bound,
        calls=report.calls,
        finality=report.finality,
        verdict=job.verdict,
        unknown_reason=job.unknown_reason,
        cap_source="job",
        routes=tuple(checked),
    )


def read_job_route_budget(
    conn: Conn, job_id: uuid.UUID, *, cap: int, fetch_size: int = DEFAULT_FETCH_SIZE
) -> tuple[JobUsageReport, RouteUsageReport, CallBudgetCheck] | None:
    """Job ``job_id``'s usage report, its routes and its call budget check, from one snapshot.

    Returns ``None`` if there is no such job. The usage is read first, so another
    kind of job raises ``WrongJobKindError`` before any ledger row or task is
    read. The retry limits are summed afterwards in the same snapshot, so the
    routes add up to the report and the check matches both. Otherwise it raises
    as ``report_job_usage`` does, and refuses an invalid ``cap`` before any read.

    A job with a stored routing policy, read in the same snapshot, is checked
    against it (``check_policy_call_budget``, ``cap_source = "job"``) and ``cap``
    is not used. Any other job is checked against ``cap``.
    """
    check_call_cap("cap", cap)
    with job_batch_snapshot(conn, job_id, fetch_size=fetch_size) as snapshot:
        if snapshot is None:
            return None
        builder = read_job_usage(snapshot, read_policy=True)
        max_attempts_total = snapshot.max_attempts_total()
    report, routes = builder.finish(), builder.route_report()
    policy = builder.stored_policy
    if policy is not None:
        check = check_policy_call_budget(
            report, routes, max_attempts_total=max_attempts_total, policy=policy
        )
        return report, routes, check
    return report, routes, check_call_budget(report, max_attempts_total=max_attempts_total, cap=cap)


def read_job_call_budget(
    conn: Conn, job_id: uuid.UUID, *, cap: int, fetch_size: int = DEFAULT_FETCH_SIZE
) -> tuple[JobUsageReport, CallBudgetCheck] | None:
    """Job ``job_id``'s usage report and call budget check, from one snapshot.

    ``read_job_route_budget`` without the routes: the same single snapshot, the
    same refusals (an invalid ``cap`` before any read, another kind of job before
    any ledger row or task), and ``None`` if there is no such job. A job with a
    stored routing policy is checked against it and ``cap`` is not used; any
    other job is checked against ``cap`` exactly as before.
    """
    read = read_job_route_budget(conn, job_id, cap=cap, fetch_size=fetch_size)
    if read is None:
        return None
    report, _routes, check = read
    return report, check


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
