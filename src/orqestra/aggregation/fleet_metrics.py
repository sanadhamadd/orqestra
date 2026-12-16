"""Render a ``FleetHealth`` as OpenMetrics text, for any scraper to collect.

The text goes to stdout or to a file that a collector reads (for example
Prometheus's node-exporter textfile collector). Orqestra runs no service to
serve it (DEC-054).

Every figure is a gauge. Windowed counts describe the read's window only and
are never monotonic counters: Orqestra keeps nothing between reads, so a
``rate()`` over them would be wrong, and each HELP line says so. Job kinds are
label values, escaped as the format requires, and never part of a metric name.
"""

from collections.abc import Iterable
from dataclasses import dataclass

from orqestra.aggregation.fleet import FleetHealth

CONTENT_TYPE = "application/openmetrics-text; version=1.0.0; charset=utf-8"


@dataclass(frozen=True, slots=True)
class _Family:
    name: str
    help: str
    samples: tuple[tuple[tuple[tuple[str, str], ...], float], ...]


def escape_label_value(value: str) -> str:
    """Escape a label value: backslash, double quote and line feed."""
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _number(value: float) -> str:
    if isinstance(value, int) or float(value).is_integer():
        return str(int(value))
    return repr(float(value))


def _labels(pairs: tuple[tuple[str, str], ...]) -> str:
    if not pairs:
        return ""
    return "{" + ",".join(f'{k}="{escape_label_value(v)}"' for k, v in pairs) + "}"


def _sorted(
    samples: Iterable[tuple[tuple[tuple[str, str], ...], float]],
) -> tuple[tuple[tuple[tuple[str, str], ...], float], ...]:
    return tuple(sorted(samples, key=lambda sample: sample[0]))


def _families(health: FleetHealth) -> list[_Family]:
    s = health.snapshot
    window = f" in the last {_number(s.window_s)} s, as of the read; not a counter"
    tasks = [((("kind", q.kind), ("state", "queued")), q.queued) for q in s.queues]
    tasks += [((("kind", q.kind), ("state", "blocked")), q.blocked) for q in s.queues]
    tasks += [((("kind", r.kind), ("state", "running")), r.running) for r in s.running]
    families = [
        _Family(
            "orqestra_tasks",
            "Live tasks by job kind and state, as of the read.",
            _sorted(tasks),
        ),
        _Family(
            "orqestra_queue_eligible",
            "Queued tasks whose retry delay has passed, by job kind.",
            _sorted(((("kind", q.kind),), q.eligible) for q in s.queues),
        ),
        _Family(
            "orqestra_queue_oldest_age_seconds",
            "Age of the oldest eligible queued task, by job kind; absent when none is eligible.",
            _sorted(
                ((("kind", q.kind),), q.oldest_eligible_age_s)
                for q in s.queues
                if q.oldest_eligible_age_s is not None
            ),
        ),
        _Family(
            "orqestra_attempts_running",
            "Running attempts by job kind.",
            _sorted(((("kind", r.kind),), r.running) for r in s.running),
        ),
        _Family(
            "orqestra_attempts_expired_unrevoked",
            "Running attempts whose lease has ended and that no sweep has revoked yet.",
            _sorted(((("kind", r.kind),), r.expired_unrevoked) for r in s.running),
        ),
        _Family(
            "orqestra_recovery_lag_seconds",
            "How long ago the oldest unrevoked lease ended; 0 when none waits.",
            (((), s.recovery_lag_s or 0),),
        ),
        _Family(
            "orqestra_attempts_near_deadline",
            "Running attempts with at most "
            f"{_number(s.deadline_margin_share * 100)}% of their own span left "
            "before their deadline.",
            _sorted(((("kind", r.kind),), r.near_deadline) for r in s.running),
        ),
        _Family(
            "orqestra_attempts_finished_window",
            "Attempts finished by job kind and state" + window + ".",
            _sorted(((("kind", f.kind), ("state", f.state)), f.count) for f in s.finished),
        ),
        _Family(
            "orqestra_attempts_failed_window",
            "Failed attempts by job kind, error type and failure kind" + window + ".",
            _sorted(
                (
                    (
                        ("kind", f.kind),
                        ("error_type", f.error_type),
                        ("failure_kind", f.failure_kind),
                    ),
                    f.count,
                )
                for f in s.failed
            ),
        ),
        _Family(
            "orqestra_attempts_revoked_window",
            "Revoked attempts by job kind and reason" + window + ".",
            _sorted(((("kind", r.kind), ("reason", r.reason)), r.count) for r in s.revoked),
        ),
        _Family(
            "orqestra_workers_seen_window",
            "Distinct workers that ran an attempt" + window + "; idle workers are not seen.",
            (((), s.workers_seen),),
        ),
        _Family(
            "orqestra_finding",
            "1 for each finding of the read; kind is empty for a fleet-wide finding.",
            _sorted(
                (
                    (
                        ("code", f.code.value),
                        ("kind", f.kind or ""),
                        ("severity", f.severity.value),
                    ),
                    1,
                )
                for f in health.findings
            ),
        ),
        _Family(
            "orqestra_fleet_healthy",
            "1 when the read found no error finding, else 0.",
            (((), 1 if health.healthy else 0),),
        ),
    ]
    if s.read_seconds is not None:
        families.append(
            _Family(
                "orqestra_fleet_read_seconds",
                "How long the fleet read took.",
                (((), s.read_seconds),),
            )
        )
    return families


def render_openmetrics(health: FleetHealth) -> str:
    """The whole exposition, ending with ``# EOF`` and a line feed."""
    lines: list[str] = []
    for family in _families(health):
        lines.append(f"# TYPE {family.name} gauge")
        lines.append(f"# HELP {family.name} {family.help}")
        for labels, value in family.samples:
            lines.append(f"{family.name}{_labels(labels)} {_number(value)}")
    lines.append("# EOF")
    return "\n".join(lines) + "\n"


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
