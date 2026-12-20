"""Report one invoice job's provider usage from its ledger, next to its summary.

``report_job_usage`` reads, in one consistent snapshot (``job_batch_snapshot``),
the job row, its exact usage totals, one usage row per attempt and the task rows,
and folds them with the pure ``UsageReportBuilder``. The snapshot ends before
the report is built.

What a report says, and what it does not:

- **Reported figures only.** Amounts are what providers reported, summed by
  PostgreSQL per exact unit string: no unit is normalized or converted, and
  no currency, price or cost is derived. ``credits`` and ``Credits`` are two
  units.
- **Finality.** Each attempt's capture is ``OPEN`` (still running),
  ``CLOSED`` (a complete closure that this snapshot confirms),
  ``LOWER_BOUND`` (calls may be missing) or ``NOT_CAPTURED`` (finished with
  nothing recorded: absent capture, never a zero). A job's figures are
  ``CLOSED`` only when every attempt is, and ``OPEN`` while the job or any
  attempt is unfinished. A ``CLOSED`` report is a statement about this
  snapshot: the ledger accepts late writes, and a later one turns the
  attempt's closure into a contradiction.
- **Exposure.** ``estimated_exposure_units`` sums the route estimates of
  calls that have no result yet. Estimates are opaque route units, never added
  to reported amounts; a call without an estimate is counted apart, never read
  as zero.
- **By route (P2).** ``by_route`` gives, per route and model, the calls made,
  answered, failed and unresolved, the input and output token sums and the
  reported amounts per exact unit, read in the same snapshot. A token count a
  provider did not give is never read as zero: each token total carries
  ``missing``, the answered calls without a count, and is partial unless that is
  0 (FINAL-AUDIT-P2 G6). The routes add up to the job's figures, or the report
  is refused as a defect.
- **Cross-check.** For each succeeded task, the items its result marks
  ``provider_assisted`` (by the summary's own rules, ``SummaryBuilder``) are
  compared with the answered calls of its succeeded attempt, when that
  attempt is ``CLOSED``. Fewer answered calls than assisted items is reported
  as an anomaly, never raised. ``assisted_items`` equals the summary's
  ``provider_assisted_items`` for the same database state.

Anomalies carry a code, a task key and an attempt number, never a value from
the data.
"""

import bisect
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, Inexact, localcontext
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol

from orqestra.aggregation.invoice import WrongJobKindError
from orqestra.calls.route_policy import RoutingPolicy
from orqestra.domain.jobs import Job, JobStatus, derive_job_status
from orqestra.domain.states import AttemptState, TaskState
from orqestra.persistence._shared import Conn
from orqestra.persistence.provider_usage import CaptureState
from orqestra.persistence.snapshots import (
    DEFAULT_FETCH_SIZE,
    AttemptUsageRow,
    EscalationRow,
    JobBatchSnapshot,
    RouteCallRow,
    RouteUnitRow,
    RungCallRow,
    UsageTotalRow,
    job_batch_snapshot,
)
from orqestra.workloads.invoice.handler import JOB_KIND
from orqestra.workloads.invoice.summary import MAX_SAMPLES, SummaryBuilder, TaskRowLike

_FINISHED = frozenset({JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED})


class AttemptCapture(StrEnum):
    """How much of one attempt's provider usage the ledger is known to hold."""

    OPEN = "open"
    CLOSED = "closed"
    LOWER_BOUND = "lower_bound"
    NOT_CAPTURED = "not_captured"


class UsageFinality(StrEnum):
    """Whether a job's figures are final as of the snapshot, a lower bound, or still open."""

    OPEN = "open"
    CLOSED = "closed"
    LOWER_BOUND = "lower_bound"


class UsageAnomalyCode(StrEnum):
    """The closed set of ledger inconsistencies a report names. Values are stable identifiers."""

    CLOSURE_CONTRADICTED = "closure_contradicted"
    ASSISTED_EXCEEDS_ANSWERED = "assisted_exceeds_answered"


@dataclass(frozen=True, slots=True)
class UsageAnomaly:
    """One reported inconsistency: a code, the task key and the attempt number."""

    code: UsageAnomalyCode
    task_key: str
    attempt_number: int

    def sort_key(self) -> tuple[str, int, str]:
        return (self.task_key, self.attempt_number, self.code.value)


@dataclass(frozen=True, slots=True)
class UnitTotal:
    """The exact sum of the amounts reported in one unit, and how many calls reported one."""

    amount: Decimal
    calls: int


@dataclass(frozen=True, slots=True)
class ProvenanceUsage:
    """The usage of the attempts that are currently in one state.

    ``calls == answered + failed + unresolved``. ``reported_totals`` is keyed by
    the exact unit string.
    """

    attempts: int
    calls: int
    answered: int
    failed: int
    unresolved: int
    reported_totals: Mapping[str, UnitTotal]


RouteKey = tuple[str, str | None]
"""A route id and the model its intents named, ``None`` where none was recorded."""


@dataclass(frozen=True, slots=True)
class TokenTotal:
    """A token sum and how many answered calls had no count. ``total`` is a lower bound
    unless ``missing`` is 0."""

    total: int
    missing: int

    @property
    def complete(self) -> bool:
        return self.missing == 0


@dataclass(frozen=True, slots=True)
class RouteUsage:
    """One route and model's usage. ``calls == answered + failed + unresolved``.

    ``answered_without_tokens`` counts the answered calls that recorded no input
    or no output token count (FINAL-AUDIT-P2 G6). A missing count is never added
    as zero: while it is above 0 the token sums are partial (``tokens_partial``).
    """

    route_id: str
    model: str | None
    calls: int
    answered: int
    failed: int
    unresolved: int
    input_tokens: TokenTotal
    output_tokens: TokenTotal
    answered_without_tokens: int
    reported_totals: Mapping[str, UnitTotal]

    @property
    def tokens_partial(self) -> bool:
        """Whether the token sums leave out answered calls that recorded no count."""
        return self.answered_without_tokens > 0


def _route_order(key: RouteKey) -> tuple[str, bool, str]:
    route_id, model = key
    return (route_id, model is not None, model or "")


def fold_route_usage(
    call_rows: Iterable[RouteCallRow], unit_rows: Iterable[RouteUnitRow]
) -> Mapping[RouteKey, RouteUsage]:
    """``by_route``: every route and model with calls, in route order, a missing model first.

    ``ValueError`` if a route and model appear twice, a unit appears twice for
    one, a unit belongs to a route and model with no calls, or more calls
    reported in a unit than settled.
    """
    calls: dict[RouteKey, RouteCallRow] = {}
    for row in call_rows:
        if row.key in calls:
            msg = "a route and model appear twice"
            raise ValueError(msg)
        calls[row.key] = row
    units: dict[RouteKey, dict[str, UnitTotal]] = {key: {} for key in calls}
    for unit_row in unit_rows:
        if unit_row.key not in calls:
            msg = "a reported unit belongs to a route and model with no calls"
            raise ValueError(msg)
        totals = units[unit_row.key]
        if unit_row.unit in totals:
            msg = "a unit appears twice for one route and model"
            raise ValueError(msg)
        settled = calls[unit_row.key].answered + calls[unit_row.key].failed
        if unit_row.calls > settled:
            msg = "more calls reported an amount than were settled"
            raise ValueError(msg)
        totals[unit_row.unit] = UnitTotal(unit_row.amount, unit_row.calls)
    folded: dict[RouteKey, RouteUsage] = {}
    for key in sorted(calls, key=_route_order):
        row = calls[key]
        folded[key] = RouteUsage(
            route_id=row.route_id,
            model=row.model,
            calls=row.calls,
            answered=row.answered,
            failed=row.failed,
            unresolved=row.unresolved,
            input_tokens=TokenTotal(row.input_tokens, row.input_tokens_missing),
            output_tokens=TokenTotal(row.output_tokens, row.output_tokens_missing),
            answered_without_tokens=row.answered_without_tokens,
            reported_totals=MappingProxyType(dict(sorted(units[key].items()))),
        )
    return MappingProxyType(folded)


# Digits for summing ledger amounts exactly: an amount is below 10**20 with at most 18
# places, so this covers any sum of fewer than 10**900 of them.
_EXACT_SUM_PRECISION = 1000


def route_sum_mismatches(
    by_route: Mapping[RouteKey, RouteUsage],
    *,
    calls: int,
    answered: int,
    failed: int,
    unresolved: int,
    reported_totals: Mapping[str, UnitTotal],
) -> tuple[str, ...]:
    """The names of the job totals that ``by_route`` does not add up to; empty when all do."""
    found: list[str] = []
    routes = list(by_route.values())
    for name, total in (
        ("calls", calls),
        ("answered", answered),
        ("failed", failed),
        ("unresolved", unresolved),
    ):
        if sum(getattr(route, name) for route in routes) != total:
            found.append(name)
    summed: dict[str, tuple[Decimal, int]] = {}
    # The ledger's amounts carry up to 38 significant digits, so the default 28-digit
    # context would round their sums. This context is wide enough for any sum of
    # them, and a sum that would still need rounding raises instead.
    with localcontext() as exact:
        exact.prec = _EXACT_SUM_PRECISION
        exact.traps[Inexact] = True
        for route in routes:
            for unit, unit_total in route.reported_totals.items():
                amount, count = summed.get(unit, (Decimal(0), 0))
                summed[unit] = (amount + unit_total.amount, count + unit_total.calls)
    expected = {unit: (t.amount, t.calls) for unit, t in reported_totals.items()}
    if summed != expected:
        found.append("reported_totals")
    return tuple(found)


def calls_by_route(by_route: Mapping[RouteKey, RouteUsage]) -> Mapping[str, int]:
    """Each route's calls over all its models, in route order."""
    totals: dict[str, int] = {}
    for usage in by_route.values():
        totals[usage.route_id] = totals.get(usage.route_id, 0) + usage.calls
    return MappingProxyType(dict(sorted(totals.items())))


@dataclass(frozen=True, slots=True)
class RungUsage:
    """One ladder rung's calls. ``calls == answered + failed + unresolved``."""

    rung: int
    calls: int
    answered: int
    failed: int
    unresolved: int


def fold_rung_usage(rows: Iterable[RungCallRow]) -> Mapping[int, RungUsage]:
    """``by_rung``: every rung with calls, in rung order. ``ValueError`` for a rung given twice."""
    folded: dict[int, RungUsage] = {}
    for row in rows:
        if row.rung in folded:
            msg = "a rung appears twice"
            raise ValueError(msg)
        folded[row.rung] = RungUsage(row.rung, row.calls, row.answered, row.failed, row.unresolved)
    return MappingProxyType(dict(sorted(folded.items())))


def fold_escalations(rows: Iterable[EscalationRow]) -> Mapping[str, int]:
    """``escalations``: climbs by trigger, in trigger order. ``ValueError`` for one given twice."""
    folded: dict[str, int] = {}
    for row in rows:
        if row.trigger in folded:
            msg = "a trigger appears twice"
            raise ValueError(msg)
        folded[row.trigger] = row.climbs
    return MappingProxyType(dict(sorted(folded.items())))


def rung_sum_mismatches(
    by_rung: Mapping[int, RungUsage], *, calls: int, answered: int, failed: int, unresolved: int
) -> list[str]:
    """The names of the job totals that ``by_rung`` does not add up to; empty when all do."""
    rungs = list(by_rung.values())
    expected = {"calls": calls, "answered": answered, "failed": failed, "unresolved": unresolved}
    return [
        name for name, total in expected.items() if sum(getattr(r, name) for r in rungs) != total
    ]


@dataclass(frozen=True, slots=True)
class RouteUsageReport:
    """``by_route``: one job's usage per route and model, read with its ``JobUsageReport``.

    It is a separate value so the report's own fields, and every output built from
    them, are unchanged. Its routes add up to the report's calls, answered,
    failed, unresolved and reported totals; the builder refuses them otherwise.

    For a job whose stored routing policy has a ladder, ``by_rung`` holds its calls
    by rung, a call recorded without a rung counting as rung 0, and adds up to the
    same totals; ``escalations`` holds its climbs by trigger, each climb once
    however many calls it made. Both are ``None`` for a job without a ladder.
    """

    by_route: Mapping[RouteKey, RouteUsage]
    by_rung: Mapping[int, RungUsage] | None = None
    escalations: Mapping[str, int] | None = None


@dataclass(frozen=True, slots=True)
class JobUsageReport:
    """What a job's provider usage ledger says, as of one consistent read.

    ``observed_at`` is the database ``statement_timestamp()`` of the snapshot's
    first query: approximate, not the snapshot instant. ``job_status`` is
    derived from this snapshot's own task rows.

    ``calls == answered + failed + unresolved``, and the per-state figures in
    ``by_attempt_state`` add up to the job's counts and, unit by unit, to
    ``reported_totals``. ``settled_without_reported_usage`` counts answered or
    failed calls that reported no amount. A true zero is ``CLOSED`` with no
    call; a job whose attempts recorded nothing and closed nothing is
    ``LOWER_BOUND`` with ``NOT_CAPTURED`` attempts.

    ``unclosed_attempts`` counts finished attempts that recorded calls but no
    closure. ``late_intents`` and ``late_results`` are advisory.
    ``assisted_checked_tasks`` counts succeeded tasks whose succeeded attempt
    is ``CLOSED`` and was compared; ``assisted_unchecked_tasks`` counts the other
    succeeded tasks.
    """

    job: Job
    observed_at: datetime
    job_status: JobStatus
    finality: UsageFinality
    attempts_by_capture: Mapping[AttemptCapture, int]
    unclosed_attempts: int
    calls: int
    answered: int
    failed: int
    unresolved: int
    settled_without_reported_usage: int
    reported_totals: Mapping[str, UnitTotal]
    by_attempt_state: Mapping[AttemptState, ProvenanceUsage]
    late_intents: int
    late_results: int
    estimated_exposure_units: int
    unresolved_without_estimate: int
    assisted_items: int
    assisted_checked_tasks: int
    assisted_unchecked_tasks: int
    anomalies: Mapping[UsageAnomalyCode, int]
    anomaly_samples: tuple[UsageAnomaly, ...]

    @property
    def finished(self) -> bool:
        return self.job_status in _FINISHED


class UsageTaskRowLike(TaskRowLike, Protocol):
    """A task row as the summary reads it, with the task's id."""

    @property
    def task_id(self) -> uuid.UUID: ...


def closure_contradicted(row: AttemptUsageRow) -> bool:
    """A complete closure that no longer counts every intent, each with its result.

    The ledger accepts an intent or a result after a complete closure, so a
    report re-checks it against the calls in its own snapshot.
    """
    return row.closure_capture is CaptureState.COMPLETE and (
        row.closure_call_count != row.intents or row.unresolved != 0
    )


def attempt_capture(row: AttemptUsageRow) -> AttemptCapture:
    """The capture state of one attempt, as of the snapshot it was read from."""
    if row.state is AttemptState.RUNNING:
        return AttemptCapture.OPEN
    if row.closure_capture is None:
        return AttemptCapture.NOT_CAPTURED if row.intents == 0 else AttemptCapture.LOWER_BOUND
    if row.closure_capture is CaptureState.COMPLETE and not closure_contradicted(row):
        return AttemptCapture.CLOSED
    return AttemptCapture.LOWER_BOUND


@dataclass(slots=True)
class _StateTally:
    attempts: int = 0
    calls: int = 0
    answered: int = 0
    failed: int = 0
    unresolved: int = 0
    totals: dict[str, UnitTotal] = field(default_factory=dict)

    def freeze(self) -> ProvenanceUsage:
        return ProvenanceUsage(
            attempts=self.attempts,
            calls=self.calls,
            answered=self.answered,
            failed=self.failed,
            unresolved=self.unresolved,
            reported_totals=_frozen_totals(self.totals),
        )


@dataclass(slots=True)
class UsageReportBuilder:
    """Fold one snapshot's usage rows into a ``JobUsageReport``.

    Pure, with no I/O. Add the totals, then every attempt row, then every task
    row, each once, and finish once. Attempts must all be added before the
    first task, because a task is cross-checked against its succeeded attempt.
    Memory is the counters, one ``(attempt_number, answered, capture)`` entry per
    succeeded attempt until its task is read, and at most ``MAX_SAMPLES`` anomaly
    samples.
    """

    job: Job
    observed_at: datetime
    _job_totals: dict[str, UnitTotal] = field(default_factory=dict)
    _states: dict[AttemptState, _StateTally] = field(
        default_factory=lambda: {state: _StateTally() for state in AttemptState}
    )
    _captures: dict[AttemptCapture, int] = field(
        default_factory=lambda: dict.fromkeys(AttemptCapture, 0)
    )
    _task_states: dict[TaskState, int] = field(default_factory=lambda: dict.fromkeys(TaskState, 0))
    _anomalies: dict[UsageAnomalyCode, int] = field(
        default_factory=lambda: dict.fromkeys(UsageAnomalyCode, 0)
    )
    _samples: list[UsageAnomaly] = field(default_factory=list)
    _succeeded: dict[uuid.UUID, tuple[int, int, AttemptCapture]] = field(default_factory=dict)
    _unclosed: int = 0
    _settled_without_amount: int = 0
    _late_intents: int = 0
    _late_results: int = 0
    _exposure: int = 0
    _without_estimate: int = 0
    _assisted: int = 0
    _checked: int = 0
    _unchecked: int = 0
    _tasks_started: bool = False
    _finished: bool = False
    _route_calls: tuple[RouteCallRow, ...] | None = None
    _route_units: tuple[RouteUnitRow, ...] = ()
    _route_report: RouteUsageReport | None = None
    _ladder: tuple[tuple[RungCallRow, ...], tuple[EscalationRow, ...]] | None = None
    stored_policy: RoutingPolicy | None = None
    """The job's stored routing policy, parsed, when ``read_job_usage`` was asked for it."""

    def add_ladder_usage(
        self, rungs: Iterable[RungCallRow], escalations: Iterable[EscalationRow]
    ) -> None:
        """Record a ladder job's calls by rung and climbs by trigger, given once.

        After ``finish``, ``route_report`` holds them as ``by_rung`` and
        ``escalations``; a job never given them has neither.
        """
        self._check_open()
        if self._ladder is not None:
            msg = "ladder usage is given once"
            raise RuntimeError(msg)
        self._ladder = (tuple(rungs), tuple(escalations))

    def add_route_usage(self, calls: Iterable[RouteCallRow], units: Iterable[RouteUnitRow]) -> None:
        """Record the job's calls by route and model, given once; folded at ``finish``.

        After ``finish``, ``route_report`` returns them as a ``RouteUsageReport``.
        """
        self._check_open()
        if self._route_calls is not None:
            msg = "route usage is given once"
            raise RuntimeError(msg)
        self._route_calls = tuple(calls)
        self._route_units = tuple(units)

    def add_total(self, row: UsageTotalRow) -> None:
        """Record one exact total; each (state, unit) pair is given once, else ``ValueError``."""
        self._check_open()
        state = row.attempt_state
        totals = self._job_totals if state is None else self._states[state].totals
        if row.unit in totals:
            msg = "a usage total was given twice for the same unit and state"
            raise ValueError(msg)
        totals[row.unit] = UnitTotal(row.amount, row.calls)

    def add_totals(self, rows: Iterable[UsageTotalRow]) -> None:
        for row in rows:
            self.add_total(row)

    def add_attempt(self, row: AttemptUsageRow) -> None:
        """Account for one attempt. Inconsistencies are reported as anomalies, never raised."""
        self._check_open()
        if self._tasks_started:
            msg = "every attempt must be added before the first task"
            raise RuntimeError(msg)
        capture = attempt_capture(row)
        self._captures[capture] += 1
        tally = self._states[row.state]
        tally.attempts += 1
        tally.calls += row.intents
        tally.answered += row.answered
        tally.failed += row.failed
        tally.unresolved += row.unresolved
        self._settled_without_amount += row.settled_without_amount
        self._late_intents += row.late_intents
        self._late_results += row.late_results
        self._exposure += row.unresolved_estimate_units
        self._without_estimate += row.unresolved_without_estimate
        if row.state is not AttemptState.RUNNING and row.closure_capture is None and row.intents:
            self._unclosed += 1
        if closure_contradicted(row):
            self._report(UsageAnomalyCode.CLOSURE_CONTRADICTED, row.task_key, row.attempt_number)
        if row.state is AttemptState.SUCCEEDED:
            self._succeeded[row.task_id] = (row.attempt_number, row.answered, capture)

    def add_task(self, row: UsageTaskRowLike) -> None:
        """Account for one task: its state, and the cross-check of a succeeded one."""
        self._check_open()
        self._tasks_started = True
        self._task_states[row.state] += 1
        if row.state is not TaskState.SUCCEEDED:
            return
        assisted = _assisted_items(row, self.job, self.observed_at)
        self._assisted += assisted
        attempt = self._succeeded.pop(row.task_id, None)
        if attempt is None or attempt[2] is not AttemptCapture.CLOSED:
            self._unchecked += 1
            return
        attempt_number, answered, _ = attempt
        self._checked += 1
        if answered < assisted:
            self._report(UsageAnomalyCode.ASSISTED_EXCEEDS_ANSWERED, row.task_key, attempt_number)

    def finish(self) -> JobUsageReport:
        """The report. Raises ``ValueError`` for a job without tasks (``derive_job_status``)."""
        self._check_open()
        status = derive_job_status(self._task_states)
        tallies = self._states.values()
        if self._route_calls is not None:
            by_route = fold_route_usage(self._route_calls, self._route_units)
            mismatched = route_sum_mismatches(
                by_route,
                calls=sum(t.calls for t in tallies),
                answered=sum(t.answered for t in tallies),
                failed=sum(t.failed for t in tallies),
                unresolved=sum(t.unresolved for t in tallies),
                reported_totals=self._job_totals,
            )
            if mismatched:  # one snapshot: the reads cannot disagree unless code is wrong
                msg = "by_route does not add up to the job's totals: " + ", ".join(mismatched)
                raise ValueError(msg)
            self._route_report = RouteUsageReport(by_route)
        if self._ladder is not None:
            if self._route_report is None:
                msg = "ladder usage needs route usage"
                raise RuntimeError(msg)
            rung_rows, escalation_rows = self._ladder
            by_rung = fold_rung_usage(rung_rows)
            missing = rung_sum_mismatches(
                by_rung,
                calls=sum(t.calls for t in tallies),
                answered=sum(t.answered for t in tallies),
                failed=sum(t.failed for t in tallies),
                unresolved=sum(t.unresolved for t in tallies),
            )
            if missing:
                msg = "by_rung does not add up to the job's totals: " + ", ".join(missing)
                raise ValueError(msg)
            self._route_report = RouteUsageReport(
                self._route_report.by_route, by_rung, fold_escalations(escalation_rows)
            )
        self._finished = True
        return JobUsageReport(
            job=self.job,
            observed_at=self.observed_at,
            job_status=status,
            finality=self._finality(status),
            attempts_by_capture=MappingProxyType(dict(self._captures)),
            unclosed_attempts=self._unclosed,
            calls=sum(t.calls for t in tallies),
            answered=sum(t.answered for t in tallies),
            failed=sum(t.failed for t in tallies),
            unresolved=sum(t.unresolved for t in tallies),
            settled_without_reported_usage=self._settled_without_amount,
            reported_totals=_frozen_totals(self._job_totals),
            by_attempt_state=MappingProxyType(
                {state: tally.freeze() for state, tally in self._states.items()}
            ),
            late_intents=self._late_intents,
            late_results=self._late_results,
            estimated_exposure_units=self._exposure,
            unresolved_without_estimate=self._without_estimate,
            assisted_items=self._assisted,
            assisted_checked_tasks=self._checked,
            assisted_unchecked_tasks=self._unchecked,
            anomalies=MappingProxyType(dict(self._anomalies)),
            anomaly_samples=tuple(self._samples),
        )

    def route_report(self) -> RouteUsageReport:
        """The routes given to ``add_route_usage``, folded; only after ``finish``."""
        if not self._finished or self._route_report is None:
            msg = "the route report needs route usage and a finished report"
            raise RuntimeError(msg)
        return self._route_report

    def _finality(self, status: JobStatus) -> UsageFinality:
        if status not in _FINISHED or self._captures[AttemptCapture.OPEN]:
            return UsageFinality.OPEN
        not_closed = sum(
            n for capture, n in self._captures.items() if capture is not AttemptCapture.CLOSED
        )
        return UsageFinality.LOWER_BOUND if not_closed else UsageFinality.CLOSED

    def _check_open(self) -> None:
        if self._finished:
            msg = "the report is already finished"
            raise RuntimeError(msg)

    def _report(self, code: UsageAnomalyCode, task_key: str, attempt_number: int) -> None:
        self._anomalies[code] += 1
        # Keep the smallest by (task_key, attempt_number, code): the same samples
        # whatever the order in which the anomalies were found.
        sample = UsageAnomaly(code, task_key, attempt_number)
        bisect.insort(self._samples, sample, key=UsageAnomaly.sort_key)
        del self._samples[MAX_SAMPLES:]


def _assisted_items(row: TaskRowLike, job: Job, observed_at: datetime) -> int:
    """The task's ``provider_assisted`` items, by exactly the summary's rules."""
    builder = SummaryBuilder()
    builder.add(row)
    return builder.finish(job, observed_at).provider_assisted_items


def _frozen_totals(totals: dict[str, UnitTotal]) -> Mapping[str, UnitTotal]:
    """Totals ordered by unit code point, so equal reports read the same."""
    return MappingProxyType({unit: totals[unit] for unit in sorted(totals)})


def report_job_usage(
    conn: Conn, job_id: uuid.UUID, *, fetch_size: int = DEFAULT_FETCH_SIZE
) -> JobUsageReport | None:
    """Job ``job_id``'s usage report as of one snapshot, or ``None`` if there is no such job.

    Raises ``WrongJobKindError`` (before any ledger row or task is read) for
    another kind of job, ``ValueError`` for a job without tasks and
    ``RuntimeError`` if ``conn`` is already inside a transaction. Inconsistencies
    in the ledger are reported in the report and never raised. Database and
    connection errors propagate and no partial report is returned.
    """
    with job_batch_snapshot(conn, job_id, fetch_size=fetch_size) as snapshot:
        if snapshot is None:
            return None
        builder = read_job_usage(snapshot)
    return builder.finish()


def report_job_route_usage(
    conn: Conn, job_id: uuid.UUID, *, fetch_size: int = DEFAULT_FETCH_SIZE
) -> tuple[JobUsageReport, RouteUsageReport] | None:
    """Job ``job_id``'s usage report and its usage by route, from one snapshot.

    The stored routing policy is read in the same snapshot, so a ladder job's report
    has its calls by rung and its climbs. ``None`` if there is no such job;
    otherwise it raises as ``report_job_usage`` does.
    """
    with job_batch_snapshot(conn, job_id, fetch_size=fetch_size) as snapshot:
        if snapshot is None:
            return None
        builder = read_job_usage(snapshot, read_policy=True)
    return builder.finish(), builder.route_report()


def read_job_usage(snapshot: JobBatchSnapshot, *, read_policy: bool = False) -> UsageReportBuilder:
    """Fold ``snapshot``'s job, ledger and task reads into a builder; finish it after the block.

    Raises ``WrongJobKindError`` before any ledger row or task is read for
    another kind of job. Use it to read more from the same snapshot, as
    ``orqestra.aggregation.budget`` does; ``report_job_usage`` is the usual entry point.
    With ``read_policy``, the job's stored routing policy is read in the same query
    snapshot and kept as ``stored_policy``.
    """
    job = snapshot.job
    if job.kind != JOB_KIND:
        raise WrongJobKindError(job.id, job.kind)
    builder = UsageReportBuilder(job, snapshot.observed_at)
    builder.add_totals(snapshot.usage_totals())
    routes = snapshot.route_usage(read_policy=read_policy)
    builder.add_route_usage(routes.calls, routes.units)
    if routes.policy is not None and routes.policy.ladder is not None:
        builder.add_ladder_usage(routes.rungs, routes.escalations)
    builder.stored_policy = routes.policy
    for attempt in snapshot.attempt_usage():
        builder.add_attempt(attempt)
    for task in snapshot.tasks():
        builder.add_task(task)
    return builder


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
