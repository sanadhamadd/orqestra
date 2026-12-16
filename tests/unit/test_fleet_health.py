"""Fleet health (PLAN-X1): the snapshot's checks, every finding at and below
its threshold, and ``assess`` as a total, deterministic function."""

import dataclasses
import json
import random
from datetime import UTC, datetime, timedelta, timezone

import pytest

from orqestra.aggregation.fleet import (
    FailedCount,
    FindingCode,
    FinishedCount,
    FleetHealth,
    FleetSnapshot,
    FleetThresholds,
    KindQueue,
    KindRunning,
    RevokedCount,
    Severity,
    assess,
)

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
T = FleetThresholds()


def snap(**kwargs: object) -> FleetSnapshot:
    base: dict[str, object] = {
        "read_at": NOW,
        "window_s": 900.0,
        "claim_lookback_s": 900.0,
        "deadline_margin_share": 0.1,
    }
    base.update(kwargs)
    return FleetSnapshot(**base)  # type: ignore[arg-type]


def codes(health: FleetHealth) -> list[tuple[str, str | None]]:
    return [(f.code.value, f.kind) for f in health.findings]


# --- the snapshot holds counts and ages only --------------------------------

FORBIDDEN = {"payload", "result", "results", "data", "shared_data", "error_message", "message"}


@pytest.mark.parametrize(
    "cls",
    [
        FleetSnapshot,
        KindQueue,
        KindRunning,
        FinishedCount,
        FailedCount,
        RevokedCount,
        FleetThresholds,
    ],
)
def test_no_type_has_a_field_for_private_data(cls: type) -> None:
    names = {f.name for f in dataclasses.fields(cls)}
    assert not names & FORBIDDEN


def test_read_at_must_be_aware_and_is_held_in_utc() -> None:
    with pytest.raises(ValueError, match="aware"):
        snap(read_at=datetime(2026, 12, 15, 12, 0))
    plus_two = NOW.astimezone(timezone(timedelta(hours=2)))
    s = snap(read_at=plus_two)
    assert s.read_at == NOW
    assert s.read_at.tzinfo is UTC


@pytest.mark.parametrize(
    "kwargs",
    [
        {"queued": -1, "eligible": 0, "oldest_eligible_age_s": None},
        {"queued": 1, "eligible": 2, "oldest_eligible_age_s": 1.0},
        {"queued": 1, "eligible": 1, "oldest_eligible_age_s": None},
        {"queued": 1, "eligible": 0, "oldest_eligible_age_s": 3.0},
        {"queued": 1, "eligible": 1, "oldest_eligible_age_s": float("nan")},
        {"queued": 1, "eligible": 1, "oldest_eligible_age_s": -1.0},
        {"queued": True, "eligible": 0, "oldest_eligible_age_s": None},
    ],
)
def test_a_queue_refuses_figures_that_cannot_be_true(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError, match=r"must|cannot|exactly"):
        KindQueue("k", **kwargs)  # type: ignore[arg-type]


def test_a_queue_counts_its_delayed_tasks() -> None:
    assert KindQueue("k", queued=5, eligible=2, oldest_eligible_age_s=1.0).delayed == 3


@pytest.mark.parametrize("field", ["expired_unrevoked", "near_deadline", "cancel_requested"])
def test_running_parts_cannot_exceed_running(field: str) -> None:
    with pytest.raises(ValueError, match="exceed"):
        KindRunning("k", running=1, **{field: 2})


@pytest.mark.parametrize("kind", ["", "  ", None, 3])
def test_a_kind_must_be_a_non_blank_string(kind: object) -> None:
    with pytest.raises(ValueError, match="non-blank"):
        KindRunning(kind, running=0)  # type: ignore[arg-type]


def test_a_snapshot_refuses_a_kind_listed_twice() -> None:
    q = KindQueue("k", queued=0, eligible=0, oldest_eligible_age_s=None)
    with pytest.raises(ValueError, match="twice"):
        snap(queues=(q, q))
    f = FinishedCount("k", "failed", 1)
    with pytest.raises(ValueError, match="twice"):
        snap(finished=(f, f))


@pytest.mark.parametrize("state", ["revokd", "running", "queued", "", "Succeeded", None])
def test_a_finished_count_refuses_a_state_an_attempt_cannot_finish_in(state: object) -> None:
    # A misspelt state would escape the split invariant and still count in every share.
    with pytest.raises(ValueError, match="state must be one of"):
        FinishedCount("k", state, 1)  # type: ignore[arg-type]


def test_the_list_refusals_never_quote_the_kind() -> None:
    kind = "secret-shaped-kind"
    q = KindQueue(kind, queued=0, eligible=0, oldest_eligible_age_s=None)
    with pytest.raises(ValueError, match="twice") as twice:
        snap(queues=(q, q))
    with pytest.raises(ValueError, match="add up") as split:
        snap(finished=(FinishedCount(kind, "failed", 2),))
    for refusal in (twice, split):
        assert kind not in str(refusal.value)


def test_recovery_lag_is_given_exactly_when_a_lease_ended_unrevoked() -> None:
    with pytest.raises(ValueError, match="recovery_lag_s"):
        snap(running=(KindRunning("k", running=1, expired_unrevoked=1),))
    with pytest.raises(ValueError, match="recovery_lag_s"):
        snap(recovery_lag_s=10.0)
    snap(running=(KindRunning("k", running=1, expired_unrevoked=1),), recovery_lag_s=0.0)


def test_the_window_must_be_positive() -> None:
    with pytest.raises(ValueError, match="window_s"):
        snap(window_s=0)


def test_a_snapshot_refuses_the_wrong_item_type() -> None:
    with pytest.raises(ValueError, match="KindQueue"):
        snap(queues=(KindRunning("k", running=0),))


# --- the thresholds ----------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs",
    [
        {"unclaimed_after_s": 0},
        {"recovery_lag_s": -1},
        {"queue_age_s": float("inf")},
        {"deadline_share": 0},
        {"deadline_share": 1.5},
        {"failure_share": -0.1},
        {"failure_min": 0},
        {"failure_min": 2.5},
    ],
)
def test_thresholds_refuse_nonsense(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError, match="must be"):
        FleetThresholds(**kwargs)  # type: ignore[arg-type]


def test_the_default_thresholds_are_the_plans() -> None:
    assert (T.unclaimed_after_s, T.recovery_lag_s, T.queue_age_s) == (900, 300, 1800)
    assert (T.deadline_share, T.failure_share, T.failure_min) == (0.5, 0.2, 10)


# --- each finding at its threshold and just past it ---------------------------


def queue(kind: str, age: float) -> KindQueue:
    return KindQueue(kind, queued=3, eligible=2, oldest_eligible_age_s=age)


def test_an_empty_fleet_is_healthy_with_no_findings() -> None:
    health = assess(snap())
    assert health.findings == ()
    assert health.healthy


def test_kind_unclaimed_needs_no_claim_and_an_age_past_the_threshold() -> None:
    assert codes(assess(snap(queues=(queue("k", 900.0),)))) == []
    health = assess(snap(queues=(queue("k", 900.5),)))
    assert codes(health) == [("kind_unclaimed", "k")]
    assert health.findings[0].severity is Severity.ERROR
    assert not health.healthy


def test_a_slow_kind_that_is_claimed_is_queue_aging_never_kind_unclaimed() -> None:
    claimed = frozenset({"k"})
    assert codes(assess(snap(queues=(queue("k", 1000.0),), claimed_kinds=claimed))) == []
    assert codes(assess(snap(queues=(queue("k", 1800.0),), claimed_kinds=claimed))) == []
    health = assess(snap(queues=(queue("k", 1800.5),), claimed_kinds=claimed))
    assert codes(health) == [("queue_aging", "k")]
    assert health.healthy, "a warning alone leaves the fleet healthy"


def test_a_kind_busy_with_long_tasks_is_never_unclaimed() -> None:
    busy = KindRunning("k", running=1)
    assert codes(assess(snap(queues=(queue("k", 1000.0),), running=(busy,)))) == []
    aging = assess(snap(queues=(queue("k", 1800.5),), running=(busy,)))
    assert codes(aging) == [("queue_aging", "k")]


def test_a_claim_look_back_shorter_than_unclaimed_after_is_refused() -> None:
    short = snap(window_s=300.0, claim_lookback_s=300.0)
    with pytest.raises(ValueError, match="claim_lookback_s"):
        assess(short)
    assess(short, FleetThresholds(unclaimed_after_s=300))


def test_an_unclaimed_kind_is_reported_once_not_also_as_aging() -> None:
    assert codes(assess(snap(queues=(queue("k", 5000.0),)))) == [("kind_unclaimed", "k")]


def test_unclaimed_with_a_queue_age_below_the_unclaimed_threshold() -> None:
    t = FleetThresholds(queue_age_s=60)
    assert codes(assess(snap(queues=(queue("k", 120.0),)), t)) == [("queue_aging", "k")]


def test_a_queue_with_nothing_eligible_raises_nothing() -> None:
    delayed = KindQueue("k", queued=4, eligible=0, oldest_eligible_age_s=None, blocked=9)
    assert codes(assess(snap(queues=(delayed,)))) == []


def expired(lag: float) -> FleetSnapshot:
    return snap(running=(KindRunning("k", running=2, expired_unrevoked=1),), recovery_lag_s=lag)


def test_recovery_lagging_is_fleet_wide_and_past_the_threshold() -> None:
    assert codes(assess(expired(300.0))) == []
    health = assess(expired(300.25))
    assert codes(health) == [("recovery_lagging", None)]
    assert health.findings[0].value == 300.25
    assert not health.healthy


def near(count: int, running: int = 4) -> FleetSnapshot:
    return snap(running=(KindRunning("k", running=running, near_deadline=count),))


def test_deadline_pressure_is_a_share_more_than_the_threshold() -> None:
    assert codes(assess(near(2))) == []
    assert codes(assess(near(3))) == [("deadline_pressure", "k")]
    assert codes(assess(snap(running=(KindRunning("k", running=0),)))) == []


def finished(failed: int, succeeded: int) -> FleetSnapshot:
    return snap(
        finished=(
            FinishedCount("k", "failed", failed),
            FinishedCount("k", "succeeded", succeeded),
        ),
        failed=(FailedCount("k", "ProviderError", "permanent", failed),),
    )


def test_failures_rising_is_a_share_at_least_the_threshold_over_enough_attempts() -> None:
    assert codes(assess(finished(1, 9))) == []
    assert codes(assess(finished(2, 8))) == [("failures_rising", "k")]
    assert codes(assess(finished(3, 7))) == [("failures_rising", "k")]
    assert codes(assess(finished(1, 8))) == [], "under failure_min attempts"


def classed(permanent: int, transient: int, unclassified: int, succeeded: int) -> FleetSnapshot:
    failed = permanent + transient + unclassified
    return snap(
        finished=(
            FinishedCount("k", "failed", failed),
            FinishedCount("k", "succeeded", succeeded),
        ),
        failed=(
            FailedCount("k", "ProviderError", "permanent", permanent),
            FailedCount("k", "ProviderError", "transient", transient),
            FailedCount("k", "TypeError", "unclassified", unclassified),
        ),
    )


def test_failures_rising_counts_permanent_and_unclassified_failures_only() -> None:
    assert codes(assess(classed(0, 9, 0, 1))) == [], "transient failures are retried"
    assert codes(assess(classed(2, 9, 2, 7))) == [("failures_rising", "k")]  # 4 of 20
    assert codes(assess(classed(1, 9, 2, 8))) == []  # 3 of 20


def test_the_failure_split_must_add_up_to_the_failed_count() -> None:
    with pytest.raises(ValueError, match="add up"):
        snap(
            finished=(FinishedCount("k", "failed", 2),),
            failed=(FailedCount("k", "TimeoutError", "permanent", 50),),
        )
    with pytest.raises(ValueError, match="add up"):
        snap(failed=(FailedCount("k", "TimeoutError", "permanent", 1),))
    with pytest.raises(ValueError, match="add up"):
        snap(finished=(FinishedCount("k", "revoked", 1),))


def test_failure_kinds_and_revocation_reasons_are_closed_sets() -> None:
    with pytest.raises(ValueError, match="failure_kind"):
        FailedCount("k", "E", "fatal", 1)
    with pytest.raises(ValueError, match="reason"):
        RevokedCount("k", "worker_died", 1)


def revoked(lease: int, deadline: int, grace: int, succeeded: int) -> FleetSnapshot:
    return snap(
        finished=(
            FinishedCount("k", "revoked", lease + deadline + grace),
            FinishedCount("k", "succeeded", succeeded),
        ),
        revoked=(
            RevokedCount("k", "lease_expired", lease),
            RevokedCount("k", "deadline_exceeded", deadline),
            RevokedCount("k", "cancellation_grace_expired", grace),
        ),
    )


def test_revocations_rising_counts_ended_leases_and_deadlines_not_cancellations() -> None:
    assert codes(assess(revoked(0, 0, 9, 1))) == [], "a requested cancellation's grace"
    assert codes(assess(revoked(1, 0, 0, 9))) == [("revocations_rising", "k")]
    assert codes(assess(revoked(0, 1, 0, 9))) == [("revocations_rising", "k")]
    assert codes(assess(revoked(0, 1, 0, 10))) == [], "under the share"
    assert codes(assess(revoked(1, 0, 0, 8))) == [], "under failure_min attempts"


def test_findings_sort_errors_first_then_code_then_kind() -> None:
    s = snap(
        queues=(queue("b", 4000.0), queue("a", 4000.0), queue("c", 4000.0)),
        claimed_kinds=frozenset({"c"}),
        running=(KindRunning("z", running=2, near_deadline=2, expired_unrevoked=1),),
        recovery_lag_s=900.0,
    )
    assert codes(assess(s)) == [
        ("kind_unclaimed", "a"),
        ("kind_unclaimed", "b"),
        ("recovery_lagging", None),
        ("deadline_pressure", "z"),
        ("queue_aging", "c"),
    ]


def test_has_findings_at_follows_severity() -> None:
    warning_only = assess(snap(queues=(queue("k", 1801.0),), claimed_kinds=frozenset({"k"})))
    assert warning_only.has_findings_at(Severity.WARNING)
    assert not warning_only.has_findings_at(Severity.ERROR)
    error = assess(expired(301.0))
    assert error.has_findings_at(Severity.WARNING)
    assert error.has_findings_at(Severity.ERROR)


def test_as_dict_is_json_and_holds_every_figure() -> None:
    s = snap(
        queues=(KindQueue("k", queued=3, eligible=1, oldest_eligible_age_s=2.5, blocked=4),),
        running=(KindRunning("k", running=2, expired_unrevoked=1, cancel_requested=1),),
        recovery_lag_s=1.0,
        finished=(
            FinishedCount("k", "succeeded", 7),
            FinishedCount("k", "failed", 2),
            FinishedCount("k", "revoked", 1),
        ),
        failed=(FailedCount("k", "ValueError", "permanent", 2),),
        revoked=(RevokedCount("k", "deadline_exceeded", 1),),
        claimed_kinds=frozenset({"k"}),
        workers_seen=3,
        read_seconds=0.02,
    )
    view = json.loads(json.dumps(assess(s).as_dict()))
    assert view["healthy"] is True
    assert view["read_at"] == "2026-12-15T12:00:00+00:00"
    assert view["queues"] == [
        {
            "kind": "k",
            "queued": 3,
            "eligible": 1,
            "delayed": 2,
            "blocked": 4,
            "oldest_eligible_age_seconds": 2.5,
            "claimed_in_window": True,
        }
    ]
    assert view["running"][0]["expired_unrevoked"] == 1
    assert view["failed_in_window"] == [
        {"kind": "k", "error_type": "ValueError", "failure_kind": "permanent", "count": 2}
    ]
    assert view["revoked_in_window"] == [{"kind": "k", "reason": "deadline_exceeded", "count": 1}]
    assert (view["claim_lookback_seconds"], view["deadline_margin_share"]) == (900.0, 0.1)
    assert view["workers_seen_in_window"] == 3


# --- assess is total and deterministic ----------------------------------------


def random_snapshot(rng: random.Random) -> FleetSnapshot:
    kinds = rng.sample(["a", "b", "c", "d", "kind with spaces", 'q"uote'], rng.randint(0, 4))
    queues = []
    running = []
    finished = []
    failed = []
    revoked = []
    for kind in kinds:
        queued = rng.randint(0, 50)
        eligible = rng.randint(0, queued)
        age = rng.choice([0.0, 1.0, 899.0, 900.0, 901.0, 1800.0, 1801.0, 99999.0])
        queues.append(
            KindQueue(kind, queued, eligible, age if eligible else None, rng.randint(0, 5))
        )
        n = rng.randint(0, 20)
        running.append(
            KindRunning(kind, n, rng.randint(0, n), rng.randint(0, n), rng.randint(0, n))
        )
        if rng.random() < 0.7:
            finished.append(FinishedCount(kind, "succeeded", rng.randint(0, 30)))
        split = {fk: rng.randint(0, 6) for fk in ("permanent", "transient", "unclassified")}
        failed += [FailedCount(kind, "E", fk, n) for fk, n in split.items()]
        finished.append(FinishedCount(kind, "failed", sum(split.values())))
        reasons = {r: rng.randint(0, 4) for r in ("lease_expired", "cancellation_grace_expired")}
        revoked += [RevokedCount(kind, r, n) for r, n in reasons.items()]
        finished.append(FinishedCount(kind, "revoked", sum(reasons.values())))
    expired_any = any(r.expired_unrevoked for r in running)
    return snap(
        queues=tuple(queues),
        running=tuple(running),
        finished=tuple(finished),
        failed=tuple(failed),
        revoked=tuple(revoked),
        recovery_lag_s=rng.choice([0.0, 300.0, 301.0, 5000.0]) if expired_any else None,
        claimed_kinds=frozenset(k for k in kinds if rng.random() < 0.5),
        workers_seen=rng.randint(0, 9),
    )


def test_assess_is_total_deterministic_and_sorted_over_generated_snapshots() -> None:
    rng = random.Random(20261215)
    for _ in range(500):
        s = random_snapshot(rng)
        first = assess(s)
        assert assess(s) == first
        keys = [f.sort_key() for f in first.findings]
        assert keys == sorted(keys)
        assert len(set(keys)) == len(keys)
        assert first.healthy == all(f.severity is Severity.WARNING for f in first.findings)
        for f in first.findings:
            assert f.code in FindingCode
            if f.code is FindingCode.KIND_UNCLAIMED:
                assert f.kind not in s.claimed_kinds
                assert all(r.running == 0 for r in s.running if r.kind == f.kind)
        json.dumps(first.as_dict())


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
