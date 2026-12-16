"""The fleet metrics text (PLAN-X1): it parses under a strict reader, label
values survive any kind name, and every figure is a gauge."""

import random
import re
from datetime import UTC, datetime

import pytest

from orqestra.aggregation.fleet import (
    FailedCount,
    FinishedCount,
    FleetSnapshot,
    KindQueue,
    KindRunning,
    RevokedCount,
    assess,
)
from orqestra.aggregation.fleet_metrics import escape_label_value, render_openmetrics

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)

_NAME = r"[a-zA-Z_:][a-zA-Z0-9_:]*"
_LABEL = rf'({_NAME})="((?:[^"\\\n]|\\\\|\\"|\\n)*)"'
_SAMPLE = re.compile(rf"^({_NAME})(?:\{{((?:{_LABEL})(?:,{_LABEL})*)\}})? (\S+)$")


def _unescape(value: str) -> str:
    out, i = [], 0
    while i < len(value):
        if value[i] == "\\":
            out.append({"\\": "\\", '"': '"', "n": "\n"}[value[i + 1]])
            i += 2
        else:
            out.append(value[i])
            i += 1
    return "".join(out)


def parse(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    """A minimal strict reader: declared gauges, well-formed samples, # EOF last."""
    assert text.endswith("# EOF\n")
    lines = text[: -len("# EOF\n")].split("\n")[:-1]
    families: dict[str, list[tuple[dict[str, str], float]]] = {}
    helped: set[str] = set()
    current: str | None = None
    for line in lines:
        if line.startswith("# TYPE "):
            name, kind = line[len("# TYPE ") :].split(" ")
            assert kind == "gauge"
            assert name not in families, f"{name} declared twice"
            families[name] = []
            current = name
        elif line.startswith("# HELP "):
            name = line[len("# HELP ") :].split(" ", 1)[0]
            assert name == current
            helped.add(name)
        else:
            match = _SAMPLE.match(line)
            assert match, f"malformed sample line: {line!r}"
            name = match.group(1)
            assert name == current, f"{name} outside its family"
            labels = {}
            if match.group(2):
                for key, value in re.findall(_LABEL, match.group(2)):
                    assert key not in labels
                    labels[key] = _unescape(value)
            families[name].append((labels, float(match.group(match.lastindex or 0))))
    assert helped == set(families)
    return families


def snap(**kwargs: object) -> FleetSnapshot:
    base: dict[str, object] = {
        "read_at": NOW,
        "window_s": 900.0,
        "claim_lookback_s": 900.0,
        "deadline_margin_share": 0.1,
    }
    base.update(kwargs)
    return FleetSnapshot(**base)  # type: ignore[arg-type]


def test_an_empty_fleet_renders_the_fleet_wide_gauges_only() -> None:
    families = parse(render_openmetrics(assess(snap())))
    assert families["orqestra_recovery_lag_seconds"] == [({}, 0.0)]
    assert families["orqestra_workers_seen_window"] == [({}, 0.0)]
    assert families["orqestra_fleet_healthy"] == [({}, 1.0)]
    assert families["orqestra_tasks"] == []
    assert "orqestra_fleet_read_seconds" not in families


def test_every_figure_is_rendered_with_its_labels() -> None:
    s = snap(
        queues=(
            KindQueue("k", queued=3, eligible=1, oldest_eligible_age_s=2000.5, blocked=4),
            KindQueue("idle", queued=2, eligible=0, oldest_eligible_age_s=None),
        ),
        running=(KindRunning("k", running=2, expired_unrevoked=1, near_deadline=2),),
        recovery_lag_s=400.0,
        finished=(
            FinishedCount("k", "succeeded", 7),
            FinishedCount("k", "failed", 2),
            FinishedCount("k", "revoked", 1),
        ),
        failed=(FailedCount("k", "ValueError", "transient", 2),),
        revoked=(RevokedCount("k", "lease_expired", 1),),
        workers_seen=3,
        read_seconds=0.125,
    )
    f = parse(render_openmetrics(assess(s)))
    assert sorted((d["kind"], d["state"], v) for d, v in f["orqestra_tasks"]) == [
        ("idle", "blocked", 0),
        ("idle", "queued", 2),
        ("k", "blocked", 4),
        ("k", "queued", 3),
        ("k", "running", 2),
    ]
    assert f["orqestra_queue_oldest_age_seconds"] == [({"kind": "k"}, 2000.5)]
    assert f["orqestra_attempts_expired_unrevoked"] == [({"kind": "k"}, 1)]
    assert f["orqestra_recovery_lag_seconds"] == [({}, 400.0)]
    assert f["orqestra_attempts_failed_window"] == [
        ({"kind": "k", "error_type": "ValueError", "failure_kind": "transient"}, 2)
    ]
    assert f["orqestra_attempts_revoked_window"] == [({"kind": "k", "reason": "lease_expired"}, 1)]
    assert f["orqestra_fleet_read_seconds"] == [({}, 0.125)]
    assert f["orqestra_fleet_healthy"] == [({}, 0.0)]
    assert sorted((d["code"], d["kind"], d["severity"]) for d, _ in f["orqestra_finding"]) == [
        ("deadline_pressure", "k", "warning"),
        ("queue_aging", "k", "warning"),  # k is running, so never unclaimed
        ("recovery_lagging", "", "error"),  # a fleet-wide finding has an empty kind
        ("revocations_rising", "k", "warning"),
    ]


def test_windowed_figures_say_they_are_not_counters() -> None:
    text = render_openmetrics(assess(snap()))
    for name in ("finished_window", "failed_window", "revoked_window", "workers_seen_window"):
        help_line = next(
            line
            for line in text.splitlines()
            if f"HELP orqestra_attempts_{name}" in line or f"HELP orqestra_{name}" in line
        )
        assert "not a counter" in help_line
    assert "counter" not in "".join(line for line in text.splitlines() if line.startswith("# TYPE"))


@pytest.mark.parametrize(
    "kind", ['q"uote', "back\\slash", "new\nline", "brace}{", 'all\\"\n', "ünïcode", "a,b=c"]
)
def test_odd_kind_names_round_trip_as_label_values(kind: str) -> None:
    s = snap(queues=(KindQueue(kind, queued=1, eligible=1, oldest_eligible_age_s=1.0),))
    families = parse(render_openmetrics(assess(s)))
    assert families["orqestra_queue_eligible"] == [({"kind": kind}, 1.0)]


def test_escape_label_value() -> None:
    assert escape_label_value('a\\b"c\nd') == 'a\\\\b\\"c\\nd'


def test_rendering_is_deterministic_whatever_the_input_order() -> None:
    a = KindQueue("a", queued=1, eligible=1, oldest_eligible_age_s=1.0)
    b = KindQueue("b", queued=2, eligible=0, oldest_eligible_age_s=None)
    one = render_openmetrics(assess(snap(queues=(a, b))))
    two = render_openmetrics(assess(snap(queues=(b, a))))
    assert one == two


def test_generated_snapshots_always_parse() -> None:
    rng = random.Random(15122026)
    kinds = ["a", 'q"', "x\\y", "n\nl", "plain_kind"]
    for _ in range(300):
        chosen = rng.sample(kinds, rng.randint(0, len(kinds)))
        queues, running = [], []
        for kind in chosen:
            queued = rng.randint(0, 9)
            eligible = rng.randint(0, queued)
            age = rng.uniform(0, 5000) if eligible else None
            queues.append(KindQueue(kind, queued, eligible, age))
            n = rng.randint(0, 9)
            running.append(KindRunning(kind, n, rng.randint(0, n), rng.randint(0, n)))
        lag = rng.uniform(0, 900) if any(r.expired_unrevoked for r in running) else None
        s = snap(queues=tuple(queues), running=tuple(running), recovery_lag_s=lag)
        parse(render_openmetrics(assess(s)))


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
