import ast
import itertools
import random
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from orqestra.calls import escalation, routing
from orqestra.calls.escalation import (
    AGREEMENT,
    ESCALATING,
    Accept,
    Escalate,
    LadderPolicy,
    Read,
    Review,
    ReviewReason,
    Signal,
    Status,
    Verdict,
    combine_rung_reads,
    next_step,
    parse_ladder_policy,
    run_item,
)

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

ROUTES = ("reader", "hard_reader", "expert")
FIELDS = ({"total": "100.00", "vendor": "A"}, {"total": "110.00", "vendor": "A"})
VERDICTS = (
    Verdict(Status.VERIFIED),
    Verdict(Status.REJECTED),
    Verdict(Status.NEEDS_REVIEW, "field_missing"),
)
UNUSABLE_VERDICT = Verdict(Status.NEEDS_REVIEW, "reply_incomplete")
READ_SIGNALS = (Signal.FIELD_MISSING, Signal.RULE_FAILED, Signal.DOUBTFUL_VALUE)


def usable(rung: int, fields: int = 0, verdict: int = 0, *signals: Signal) -> Read:
    return Read(rung, frozenset(signals), FIELDS[fields], VERDICTS[verdict])


def unusable(rung: int) -> Read:
    return Read(rung, frozenset({Signal.REPLY_UNUSABLE}), {}, UNUSABLE_VERDICT)


def constant(read: Read) -> Callable[[int, int], Read]:
    return lambda _rung, _n: read


def always(_rung: int) -> bool:
    return True


def never(_rung: int) -> bool:
    return False


def subsets(items: frozenset[Signal]) -> Iterator[frozenset[Signal]]:
    ordered = sorted(items)
    for size in range(len(ordered) + 1):
        for chosen in itertools.combinations(ordered, size):
            yield frozenset(chosen)


def every_policy() -> Iterator[LadderPolicy]:
    for length, escalate_on, agreement, second, retries in itertools.product(
        range(1, 4), subsets(ESCALATING), subsets(AGREEMENT), (False, True), (0, 2)
    ):
        if (Signal.READS_DISAGREE in escalate_on) != second:
            continue
        yield LadderPolicy(ROUTES[:length], escalate_on, agreement, second, retries)


POLICIES = list(every_policy())


def random_read(rng: random.Random, rung: int) -> Read:
    if rng.random() < 0.25:
        return unusable(rung)
    signals = [s for s in (*READ_SIGNALS, Signal.READS_DISAGREE) if rng.random() < 0.3]
    return usable(rung, rng.randrange(2), rng.randrange(3), *signals)


def random_reads(rng: random.Random, policy: LadderPolicy) -> list[Read]:
    return [random_read(rng, rung) for rung in range(rng.randint(1, len(policy.ladder)))]


def cases(count: int, seed: int) -> Iterator[tuple[LadderPolicy, list[Read]]]:
    rng = random.Random(seed)
    for _ in range(count):
        policy = rng.choice(POLICIES)
        yield policy, random_reads(rng, policy)


# --- (a) a later read never overrules an earlier usable one ------------------------------------


def test_a_an_accepted_verdict_is_the_latest_reads_and_agrees_with_any_earlier_usable_one() -> None:
    for policy, reads in cases(20_000, seed=1):
        step = next_step(policy, reads, always)
        if not isinstance(step, Accept):
            continue
        latest = reads[-1]
        assert step.verdict == latest.verdict
        earlier = [read for read in reads[:-1] if read.usable]
        if earlier and latest.usable:
            assert dict(earlier[-1].checked_fields) == dict(latest.checked_fields)
            assert earlier[-1].verdict == latest.verdict


def test_a_rung1_misread_that_passes_a_broken_invoice_goes_to_review() -> None:
    policy = LadderPolicy(ROUTES[:2], agreement_triggers=frozenset({Signal.RULE_FAILED}))
    rejected = usable(0, 0, 1, Signal.RULE_FAILED)  # read right: the total is wrong
    assert next_step(policy, [rejected], always) == Escalate(1, Signal.RULE_FAILED)
    misread = usable(1, 1, 0)  # a different total, so the rules pass
    assert next_step(policy, [rejected, misread], always) == Review(
        ReviewReason.READS_DISAGREE_AFTER_ESCALATION
    )


def test_a_agreement_compares_with_the_last_usable_read_across_an_unusable_one() -> None:
    policy = LadderPolicy(
        ROUTES, escalate_on=frozenset({Signal.REPLY_UNUSABLE, Signal.DOUBTFUL_VALUE})
    )
    reads = [usable(0, 0, 1, Signal.DOUBTFUL_VALUE), unusable(1), usable(2, 1, 0)]
    assert next_step(policy, reads, always) == Review(ReviewReason.READS_DISAGREE_AFTER_ESCALATION)
    agreeing = [usable(0, 0, 1, Signal.DOUBTFUL_VALUE), unusable(1), usable(2, 0, 1)]
    assert next_step(policy, agreeing, always) == Accept(VERDICTS[1])


def test_a_a_usable_read_after_only_unusable_ones_stands_on_its_own() -> None:
    policy = LadderPolicy(ROUTES[:2])
    assert next_step(policy, [unusable(0)], always) == Escalate(1, Signal.REPLY_UNUSABLE)
    assert next_step(policy, [unusable(0), usable(1, 0, 0)], always) == Accept(VERDICTS[0])


def test_a_agreement_outranks_the_agreeing_reads_own_doubt() -> None:
    policy = LadderPolicy(ROUTES[:2], agreement_triggers=frozenset({Signal.RULE_FAILED}))
    rejected = usable(0, 0, 1, Signal.RULE_FAILED)
    for signals in ({Signal.DOUBTFUL_VALUE}, {Signal.FIELD_MISSING}, set(READ_SIGNALS)):
        agreeing = usable(1, 0, 1, *signals)
        assert next_step(policy, [rejected, agreeing], always) == Accept(VERDICTS[1])


def test_a_a_rung0_with_one_usable_read_of_two_binds_the_next_rung_to_it() -> None:
    policy = LadderPolicy(
        ROUTES[:2], escalate_on=frozenset({Signal.READS_DISAGREE}), second_read_on_rung0=True
    )
    answers = {(0, 0): unusable(0), (0, 1): usable(0, 0, 1), (1, 0): usable(1, 1, 0)}
    run = run_item(policy, lambda rung, n: answers[(rung, n)], dict.fromkeys(ROUTES, 9))
    assert run.escalations == (Escalate(1, Signal.READS_DISAGREE),)
    assert run.end == Review(ReviewReason.READS_DISAGREE_AFTER_ESCALATION)


# --- (b) the rung only rises, at most len(ladder) - 1 times ------------------------------------


def test_b_an_escalation_is_one_rung_up_within_the_ladder_for_a_trigger_present() -> None:
    for policy, reads in cases(20_000, seed=2):
        step = next_step(policy, reads, always)
        if isinstance(step, Escalate):
            assert step.to_rung == reads[-1].rung + 1 < len(policy.ladder)
            assert step.trigger in policy.triggers
            assert step.trigger in reads[-1].signals


def test_b_an_item_climbs_at_most_the_ladder() -> None:
    rng = random.Random(3)
    for _ in range(5_000):
        policy = rng.choice(POLICIES)
        run = run_item(policy, lambda rung, _n: random_read(rng, rung), dict.fromkeys(ROUTES, 99))
        assert len(run.escalations) <= len(policy.ladder) - 1
        assert [read.rung for read in run.reads] == list(range(len(run.reads)))


# --- (c) calls per route never pass the route's cap or the worst case ---------------------------


def test_c_run_item_stays_within_each_route_cap_and_the_worst_case() -> None:
    rng = random.Random(4)
    for _ in range(5_000):
        policy = rng.choice(POLICIES)
        caps = {route: rng.randint(0, 3) for route in ROUTES}
        caps[policy.ladder[0]] = max(caps[policy.ladder[0]], policy.reads_at(0))
        run = run_item(policy, lambda rung, _n: random_read(rng, rung), caps)
        worst = policy.worst_case_calls()
        for route, used in run.calls.items():
            assert used <= caps[route]
            assert used * (1 + policy.retries_per_call) <= worst[route]
        for read in run.reads[1:]:  # every rung entered could pay for all its retries
            assert policy.calls_for(read.rung) <= caps[policy.ladder[read.rung]]


def test_c_a_rung_is_entered_only_if_its_route_can_pay_for_every_retry() -> None:
    policy = LadderPolicy(ROUTES[:2], retries_per_call=1)  # one read may cost two calls
    short = run_item(policy, lambda rung, _n: unusable(rung), {"reader": 2, "hard_reader": 1})
    assert short.end == Review(ReviewReason.PROVIDER_CALL_CAP_REACHED)
    assert short.escalations == ()
    enough = run_item(policy, lambda rung, _n: unusable(rung), {"reader": 2, "hard_reader": 2})
    assert enough.escalations == (Escalate(1, Signal.REPLY_UNUSABLE),)
    assert dict(enough.calls) == {"reader": 1, "hard_reader": 1}


def test_c_a_rung_with_exactly_enough_calls_left_is_entered() -> None:
    """Liveness: the cap stops a climb only when the next route has too few calls."""
    policy = LadderPolicy(ROUTES)
    run = run_item(policy, lambda rung, _n: unusable(rung), {"reader": 1, "hard_reader": 1})
    assert run.escalations == (Escalate(1, Signal.REPLY_UNUSABLE),)
    assert dict(run.calls) == {"reader": 1, "hard_reader": 1}
    assert run.end == Review(ReviewReason.PROVIDER_CALL_CAP_REACHED)  # "expert" has none


def test_c_a_cap_review_means_the_next_route_really_had_too_few_calls() -> None:
    rng = random.Random(7)
    capped = 0
    for _ in range(5_000):
        policy = rng.choice(POLICIES)
        caps = {route: rng.randint(0, 2) for route in ROUTES}
        caps[policy.ladder[0]] = max(caps[policy.ladder[0]], policy.reads_at(0))
        run = run_item(policy, lambda rung, _n: random_read(rng, rung), caps)
        if run.end == Review(ReviewReason.PROVIDER_CALL_CAP_REACHED):
            capped += 1
            target = len(run.reads)
            route = policy.ladder[target]
            assert caps[route] - run.calls.get(route, 0) < policy.calls_for(
                target
            )  # its worst case, retries included
    assert capped >= 100  # the property is exercised, not vacuous


def test_c_a_route_out_of_calls_never_moves_the_item_to_another_route() -> None:
    policy = LadderPolicy(ROUTES)
    assert next_step(policy, [unusable(0)], never) == Review(ReviewReason.PROVIDER_CALL_CAP_REACHED)
    run = run_item(policy, lambda rung, _n: unusable(rung), {"reader": 1, "hard_reader": 0})
    assert run.end == Review(ReviewReason.PROVIDER_CALL_CAP_REACHED)
    assert dict(run.calls) == {"reader": 1}


def test_c_worst_case_counts_reads_and_retries_on_reachable_rungs_only() -> None:
    assert LadderPolicy(ROUTES, retries_per_call=3).worst_case_calls() == dict.fromkeys(ROUTES, 4)
    second = LadderPolicy(
        ROUTES[:2],
        escalate_on=frozenset({Signal.READS_DISAGREE}),
        second_read_on_rung0=True,
        retries_per_call=1,
    )
    assert second.worst_case_calls() == {"reader": 4, "hard_reader": 2}
    nothing = LadderPolicy(ROUTES, escalate_on=frozenset())
    assert nothing.worst_case_calls() == {"reader": 1}


# --- (d) with no trigger, the result is today's -------------------------------------------------


def test_d_without_triggers_the_first_read_decides_as_today() -> None:
    rng = random.Random(5)
    for length in range(1, 4):
        policy = LadderPolicy(ROUTES[:length], escalate_on=frozenset())
        for _ in range(2_000):
            first = random_read(rng, 0)
            assert next_step(policy, [first], always) == Accept(first.verdict)
            run = run_item(policy, constant(first), dict.fromkeys(ROUTES, 9))
            assert run.end == Accept(first.verdict)
            assert dict(run.calls) == {"reader": 1}
            assert run.escalations == ()


# --- (e) total and deterministic -----------------------------------------------------------------


def test_e_next_step_is_total_and_deterministic() -> None:
    for policy, reads in cases(20_000, seed=6):
        first = next_step(policy, reads, always)
        assert isinstance(first, Accept | Escalate | Review)
        assert next_step(policy, list(reads), always) == first
        capped = next_step(policy, reads, never)
        assert capped == first or (
            isinstance(first, Escalate) and capped == Review(ReviewReason.PROVIDER_CALL_CAP_REACHED)
        )


def test_e_every_short_sequence_is_handled_exhaustively() -> None:
    rung0 = [unusable(0)] + [
        usable(0, f, v, *s)
        for f, v in itertools.product(range(2), range(3))
        for s in subsets(frozenset(READ_SIGNALS))
    ]
    for policy in POLICIES:
        for read in rung0:
            step = next_step(policy, [read], always)
            assert isinstance(step, Accept | Escalate | Review)


def test_e_the_generator_reaches_every_branch_often() -> None:
    """A floor per branch, so a change of seed or weights cannot starve a property."""
    seen = {"confirmed": 0, "after_escalation": 0, "escalate": 0, "lone_after_unusable": 0}
    for policy, reads in cases(20_000, seed=1):
        step = next_step(policy, reads, always)
        earlier = [read for read in reads[:-1] if read.usable]
        if isinstance(step, Escalate):
            seen["escalate"] += 1
        elif step == Review(ReviewReason.READS_DISAGREE_AFTER_ESCALATION):
            seen["after_escalation"] += 1
        elif isinstance(step, Accept) and reads[-1].usable and len(reads) > 1:
            seen["confirmed" if earlier else "lone_after_unusable"] += 1
    assert all(count >= 100 for count in seen.values()), seen


# --- rules one at a time --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("signal", "review"),
    [
        (Signal.DOUBTFUL_VALUE, ReviewReason.DOUBTFUL_VALUE),
        (Signal.READS_DISAGREE, ReviewReason.READS_DISAGREE),
    ],
)
def test_a_low_confidence_signal_escalates_then_reviews_at_the_top(
    signal: Signal, review: ReviewReason
) -> None:
    second = signal is Signal.READS_DISAGREE
    policy = LadderPolicy(ROUTES[:2], escalate_on=frozenset({signal}), second_read_on_rung0=second)
    assert next_step(policy, [usable(0, 0, 0, signal)], always) == Escalate(1, signal)
    top = LadderPolicy(ROUTES[:1], escalate_on=frozenset({signal}), second_read_on_rung0=second)
    assert next_step(top, [usable(0, 0, 0, signal)], always) == Review(review)


def test_an_agreement_trigger_at_the_top_keeps_the_checks_verdict() -> None:
    top = LadderPolicy(ROUTES[:1], agreement_triggers=frozenset({Signal.FIELD_MISSING}))
    read = usable(0, 0, 2, Signal.FIELD_MISSING)
    assert next_step(top, [read], always) == Accept(read.verdict)


def test_by_default_only_an_unusable_reply_escalates() -> None:
    policy = LadderPolicy(ROUTES[:2])
    for signal in READ_SIGNALS:
        read = usable(0, 0, 1, signal)
        assert next_step(policy, [read], always) == Accept(read.verdict)
    assert next_step(policy, [unusable(0)], always) == Escalate(1, Signal.REPLY_UNUSABLE)
    assert next_step(policy, [unusable(0), unusable(1)], always) == Accept(UNUSABLE_VERDICT)


def test_two_rung0_reads_combine() -> None:
    a, b = usable(0, 0, 0), usable(0, 1, 0)
    assert combine_rung_reads(a, a) == a
    assert Signal.READS_DISAGREE in combine_rung_reads(a, b).signals
    flagged = Read(0, a.signals | {Signal.READS_DISAGREE}, a.checked_fields, a.verdict)
    assert combine_rung_reads(a, unusable(0)) == flagged
    assert combine_rung_reads(unusable(0), a) == flagged
    assert combine_rung_reads(unusable(0), unusable(0)) == unusable(0)
    with pytest.raises(ValueError, match="same rung"):
        combine_rung_reads(a, usable(1))


def test_two_rung0_reads_with_equal_fields_but_different_verdicts_disagree() -> None:
    a, b = usable(0, 0, 0), usable(0, 0, 1)
    assert Signal.READS_DISAGREE in combine_rung_reads(a, b).signals


def test_a_field_one_read_lacks_is_a_disagreement_after_escalation() -> None:
    policy = LadderPolicy(ROUTES[:2], agreement_triggers=frozenset({Signal.RULE_FAILED}))
    first = usable(0, 0, 1, Signal.RULE_FAILED)
    fewer = Read(1, frozenset(), {"total": FIELDS[0]["total"]}, first.verdict)  # no vendor
    assert next_step(policy, [first, fewer], always) == Review(
        ReviewReason.READS_DISAGREE_AFTER_ESCALATION
    )


def test_of_two_escalating_signals_the_first_by_name_decides() -> None:
    """Pins today's choice: at the top rung it decides the review reason."""
    both = frozenset({Signal.DOUBTFUL_VALUE, Signal.READS_DISAGREE})
    top = LadderPolicy(ROUTES[:1], escalate_on=both, second_read_on_rung0=True)
    read = usable(0, 0, 0, *both)
    assert next_step(top, [read], always) == Review(ReviewReason.DOUBTFUL_VALUE)
    two = LadderPolicy(ROUTES[:2], escalate_on=both, second_read_on_rung0=True)
    assert next_step(two, [read], always) == Escalate(1, Signal.DOUBTFUL_VALUE)


def test_run_item_makes_two_reads_at_rung0_when_asked() -> None:
    policy = LadderPolicy(
        ROUTES[:2], escalate_on=frozenset({Signal.READS_DISAGREE}), second_read_on_rung0=True
    )
    answers = {(0, 0): usable(0, 0, 0), (0, 1): usable(0, 1, 0), (1, 0): usable(1, 0, 0)}
    run = run_item(policy, lambda rung, n: answers[(rung, n)], dict.fromkeys(ROUTES, 9))
    assert run.escalations == (Escalate(1, Signal.READS_DISAGREE),)
    assert run.end == Accept(VERDICTS[0])
    assert dict(run.calls) == {"reader": 2, "hard_reader": 1}


# --- validation -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"ladder": ()}, ValueError),
        ({"ladder": ("a", "b", "c", "d")}, ValueError),
        ({"ladder": ("a", "a")}, ValueError),
        ({"ladder": ("bad route",)}, ValueError),
        ({"ladder": ["a"]}, TypeError),
        ({"ladder": ("a",), "escalate_on": frozenset({Signal.TRANSIENT_EXHAUSTED})}, ValueError),
        ({"ladder": ("a",), "escalate_on": frozenset({Signal.RULE_FAILED})}, ValueError),
        ({"ladder": ("a",), "agreement_triggers": frozenset({Signal.REPLY_UNUSABLE})}, ValueError),
        ({"ladder": ("a",), "escalate_on": frozenset({Signal.READS_DISAGREE})}, ValueError),
        ({"ladder": ("a",), "retries_per_call": 11}, ValueError),
        ({"ladder": ("a",), "retries_per_call": True}, TypeError),
        ({"ladder": ("a",), "second_read_on_rung0": 1}, TypeError),
        ({"ladder": ("a",), "second_read_on_rung0": True}, ValueError),
    ],
)
def test_a_bad_policy_is_refused(kwargs: dict[str, object], error: type[Exception]) -> None:
    with pytest.raises(error):
        LadderPolicy(**kwargs)  # type: ignore[arg-type]


def test_reads_are_checked() -> None:
    with pytest.raises(ValueError, match="no checked fields"):
        Read(0, frozenset({Signal.REPLY_UNUSABLE}), {"total": "1"}, UNUSABLE_VERDICT)
    with pytest.raises(ValueError, match="needs_review"):
        Read(0, frozenset({Signal.REPLY_UNUSABLE}), {}, VERDICTS[0])
    with pytest.raises(ValueError, match="rung"):
        usable(3)
    with pytest.raises(TypeError, match="verdict"):
        Read(0, frozenset(), {}, "verified")  # type: ignore[arg-type]
    policy = LadderPolicy(ROUTES[:2])
    for reads in ([], [usable(1)], [usable(0), usable(0)], [usable(0), usable(1), usable(2)]):
        with pytest.raises(ValueError, match="read"):
            next_step(policy, reads, always)


def test_a_policy_parses_from_json_without_quoting_values() -> None:
    parsed = parse_ladder_policy(
        {"ladder": ["reader", "hard_reader"], "agreement_triggers": ["rule_failed"]}
    )
    assert parsed == LadderPolicy(
        ("reader", "hard_reader"), agreement_triggers=frozenset({Signal.RULE_FAILED})
    )
    assert parse_ladder_policy({"ladder": ["reader"]}).escalate_on == {Signal.REPLY_UNUSABLE}
    for bad in ({"ladder": ["r"], "secret": 1}, {"ladder": ["r"], "escalate_on": ["sk-secret"]}):
        with pytest.raises(ValueError, match="unknown") as caught:
            parse_ladder_policy(bad)
        assert "secret" not in str(caught.value)


def test_the_route_rule_is_routings() -> None:
    assert routing._ROUTE_ID.pattern == escalation.ROUTE_ID_PATTERN


def test_the_module_imports_only_the_standard_library() -> None:
    tree = ast.parse(Path(escalation.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0
            imported.add((node.module or "").split(".")[0])
    assert imported <= set(sys.stdlib_module_names)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
