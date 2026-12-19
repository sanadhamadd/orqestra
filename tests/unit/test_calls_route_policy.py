"""The routing policy (P2-1): parsing, the canonical text, sizing, bounds, the fleet file and
the estimate. Pure: no database, no network, no provider."""

import copy
import itertools
import json
import random
import re
from collections.abc import Callable
from datetime import timedelta
from decimal import Decimal
from typing import Any

import pytest

from orqestra.calls.escalation import LadderPolicy, Signal
from orqestra.calls.recording import MAX_CALL_SEQ
from orqestra.calls.route_policy import (
    ESTIMATE_LABEL,
    LADDER_MAX_RETRIES_PER_CALL,
    MAX_RETRIES_PER_CALL,
    MAX_ROUTES,
    MAX_TIMEOUT_S,
    CapShortfall,
    Estimate,
    Fleet,
    FleetProblem,
    FleetProblemCode,
    FleetRoute,
    PolicyError,
    PolicyErrorCode,
    RoutePolicy,
    RoutingPolicy,
    canonical_policy_text,
    cap_shortfalls,
    estimate,
    fleet_problems,
    job_bound,
    parse_fleet,
    parse_fleet_text,
    parse_policy,
    parse_policy_text,
    parse_prices,
    parse_prices_text,
    policy_document,
    policy_sha256,
    route_bound,
    route_bounds,
    worst_case_call_time,
    worst_case_calls,
)

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

SECRET = "sk-or-v1-do-not-print-me"
Mutation = Callable[[dict[str, Any]], object]


def plan_example() -> dict[str, Any]:
    """The policy of PLAN-P2 section 3.1."""
    return {
        "version": 1,
        "routes": [
            {
                "route_id": "reader",
                "max_calls_per_attempt": 60,
                "timeout_s": 20,
                "prompt_version": "extract-invoice.v2",
            },
            {"route_id": "hard_reader", "max_calls_per_attempt": 10, "timeout_s": 40},
        ],
        "max_calls_per_attempt": 60,
        "retries_per_call": 3,
    }


def fleet_example() -> dict[str, Any]:
    return {
        "version": 1,
        "routes": {
            "reader": {"provider": "openrouter", "model": "vendor/cheap", "timeout_ms": 20_000},
            "hard_reader": {
                "provider": "openrouter",
                "model": "vendor/strong",
                "timeout_ms": 40_000,
            },
        },
        "execution_timeout_ms": 600_000,
        "fence_margin_ms": 5_000,
        "usage_handoff_bound_ms": 15_000,
        "db_operation_timeout_ms": 5_000,
    }


def policy(*routes: RoutePolicy, cap: int = 60, retries: int = 0) -> RoutingPolicy:
    return RoutingPolicy(routes or (RoutePolicy("reader", 20),), cap, retries)


def refused(parse: Callable[[object], object], data: object) -> PolicyError:
    with pytest.raises(PolicyError) as caught:
        parse(data)
    return caught.value


def random_policy(rng: random.Random, *, max_routes: int = 5, max_cap: int = 30) -> RoutingPolicy:
    cap = rng.randrange(0, max_cap + 1)
    routes = tuple(
        RoutePolicy(
            f"route-{i}",
            rng.randrange(1, 60),
            rng.choice([None, rng.randrange(1, cap + 1)]) if cap else None,
        )
        for i in range(rng.randrange(1, max_routes + 1))
    )
    return RoutingPolicy(routes, cap, rng.randrange(0, 4))


# --- Parsing ---------------------------------------------------------------------------


def test_the_plans_example_parses() -> None:
    parsed = parse_policy(plan_example())
    assert parsed.max_calls_per_attempt == 60
    assert parsed.retries_per_call == 3
    assert [r.route_id for r in parsed.routes] == ["hard_reader", "reader"]
    assert parsed.route("reader") == RoutePolicy("reader", 20, 60, "extract-invoice.v2")
    assert parsed.route("hard_reader") == RoutePolicy("hard_reader", 40, 10, None)
    assert parsed.route("other") is None
    assert parsed.route_ids == frozenset({"reader", "hard_reader"})
    assert dict(parsed.route_caps()) == {"hard_reader": 10, "reader": 60}
    assert parsed.route("reader") is not None
    assert parsed.routes[1].timeout == timedelta(seconds=20)


def test_route_order_does_not_matter() -> None:
    data = plan_example()
    reversed_data = copy.deepcopy(data)
    reversed_data["routes"].reverse()
    assert parse_policy(data) == parse_policy(reversed_data)
    assert hash(parse_policy(data)) == hash(parse_policy(reversed_data))


def test_optional_route_keys_may_be_left_out() -> None:
    parsed = parse_policy(
        {
            "version": 1,
            "routes": [{"route_id": "r", "timeout_s": 1}],
            "max_calls_per_attempt": 0,
            "retries_per_call": 0,
        }
    )
    assert parsed.routes == (RoutePolicy("r", 1),)
    assert parsed.cap_for("r") == 0
    assert dict(parsed.route_caps()) == {"r": None}
    with pytest.raises(KeyError):
        parsed.cap_for("other")


def test_a_route_cap_of_zero_is_refused_but_an_attempt_cap_of_zero_is_not() -> None:
    # A route that must never be called is left out; a cap of 0 could never pass
    # cap_shortfalls. The attempt cap keeps 0, as the worker's own cap does.
    data = {
        "version": 1,
        "routes": [{"route_id": "r", "timeout_s": 1, "max_calls_per_attempt": 0}],
        "max_calls_per_attempt": 3,
        "retries_per_call": 0,
    }
    with pytest.raises(PolicyError) as caught:
        parse_policy(data)
    assert (caught.value.code, caught.value.location) == (
        PolicyErrorCode.OUT_OF_RANGE,
        "routes[0].max_calls_per_attempt",
    )
    with pytest.raises(PolicyError):
        RoutePolicy("r", 1, 0)
    assert RoutePolicy("r", 1, 1).max_calls_per_attempt == 1
    assert RoutingPolicy((RoutePolicy("r", 1),), 0, 0).cap_for("r") == 0


def set_route_id(bad: object) -> Mutation:
    return lambda d: d["routes"][1].update(route_id=bad)


POLICY_REFUSALS: list[tuple[Mutation, PolicyErrorCode, str]] = [
    (lambda d: d.pop("version"), PolicyErrorCode.MISSING_KEY, "version"),
    (lambda d: d.pop("routes"), PolicyErrorCode.MISSING_KEY, "routes"),
    (
        lambda d: d.pop("max_calls_per_attempt"),
        PolicyErrorCode.MISSING_KEY,
        "max_calls_per_attempt",
    ),
    (lambda d: d.pop("retries_per_call"), PolicyErrorCode.MISSING_KEY, "retries_per_call"),
    (lambda d: d.update(version=2), PolicyErrorCode.UNSUPPORTED_VERSION, "version"),
    (lambda d: d.update(version=0), PolicyErrorCode.UNSUPPORTED_VERSION, "version"),
    (lambda d: d.update(version=True), PolicyErrorCode.NOT_AN_INTEGER, "version"),
    (lambda d: d.update(version=1.0), PolicyErrorCode.NOT_AN_INTEGER, "version"),
    (lambda d: d.update(version=Decimal(1)), PolicyErrorCode.NOT_AN_INTEGER, "version"),
    (lambda d: d.update(version="1"), PolicyErrorCode.NOT_AN_INTEGER, "version"),
    (lambda d: d.update(escalate_on=["reply_unusable"]), PolicyErrorCode.UNKNOWN_KEY, "policy"),
    (lambda d: d.update(extra=1), PolicyErrorCode.UNKNOWN_KEY, "policy"),
    (lambda d: d.update(routes={}), PolicyErrorCode.NOT_A_LIST, "routes"),
    (lambda d: d.update(routes=[]), PolicyErrorCode.NO_ROUTES, "routes"),
    (lambda d: d.update(routes=["reader"]), PolicyErrorCode.NOT_AN_OBJECT, "routes[0]"),
    (
        lambda d: d.update(max_calls_per_attempt=-1),
        PolicyErrorCode.OUT_OF_RANGE,
        "max_calls_per_attempt",
    ),
    (
        lambda d: d.update(max_calls_per_attempt=MAX_CALL_SEQ + 1),
        PolicyErrorCode.OUT_OF_RANGE,
        "max_calls_per_attempt",
    ),
    (
        lambda d: d.update(max_calls_per_attempt=60.0),
        PolicyErrorCode.NOT_AN_INTEGER,
        "max_calls_per_attempt",
    ),
    (
        lambda d: d.update(max_calls_per_attempt=False),
        PolicyErrorCode.NOT_AN_INTEGER,
        "max_calls_per_attempt",
    ),
    (
        lambda d: d.update(retries_per_call=MAX_RETRIES_PER_CALL + 1),
        PolicyErrorCode.OUT_OF_RANGE,
        "retries_per_call",
    ),
    (lambda d: d.update(retries_per_call=-1), PolicyErrorCode.OUT_OF_RANGE, "retries_per_call"),
    (
        lambda d: d.update(retries_per_call=None),
        PolicyErrorCode.NOT_AN_INTEGER,
        "retries_per_call",
    ),
    (lambda d: d["routes"][1].update(x=1), PolicyErrorCode.UNKNOWN_KEY, "routes[1]"),
    (
        lambda d: d["routes"][1].update(escalate_on=[]),
        PolicyErrorCode.UNKNOWN_KEY,
        "routes[1]",
    ),
    (lambda d: d["routes"][1].pop("route_id"), PolicyErrorCode.MISSING_KEY, "routes[1].route_id"),
    (
        lambda d: d["routes"][1].pop("timeout_s"),
        PolicyErrorCode.MISSING_KEY,
        "routes[1].timeout_s",
    ),
    *[
        (
            set_route_id(bad),
            PolicyErrorCode.INVALID_ROUTE_ID,
            "routes[1].route_id",
        )
        for bad in ("", "a b", "x" * 65, "é", 7, None, "a/b")
    ],
    (
        lambda d: d["routes"][1].update(route_id="reader"),
        PolicyErrorCode.DUPLICATE_ROUTE,
        "routes[1].route_id",
    ),
    (
        lambda d: d["routes"][0].update(timeout_s=0),
        PolicyErrorCode.OUT_OF_RANGE,
        "routes[0].timeout_s",
    ),
    (
        lambda d: d["routes"][0].update(timeout_s=MAX_TIMEOUT_S + 1),
        PolicyErrorCode.OUT_OF_RANGE,
        "routes[0].timeout_s",
    ),
    (
        lambda d: d["routes"][0].update(timeout_s=1.5),
        PolicyErrorCode.NOT_AN_INTEGER,
        "routes[0].timeout_s",
    ),
    (
        lambda d: d["routes"][0].update(max_calls_per_attempt=-1),
        PolicyErrorCode.OUT_OF_RANGE,
        "routes[0].max_calls_per_attempt",
    ),
    (
        lambda d: d["routes"][0].update(max_calls_per_attempt=None),
        PolicyErrorCode.NOT_AN_INTEGER,
        "routes[0].max_calls_per_attempt",
    ),
    (
        lambda d: d["routes"][0].update(max_calls_per_attempt=61),
        PolicyErrorCode.ROUTE_CAP_EXCEEDS_ATTEMPT_CAP,
        "routes[0].max_calls_per_attempt",
    ),
    (
        lambda d: d["routes"][0].update(prompt_version="has space"),
        PolicyErrorCode.INVALID_PROMPT_VERSION,
        "routes[0].prompt_version",
    ),
    (
        lambda d: d["routes"][0].update(prompt_version=None),
        PolicyErrorCode.INVALID_PROMPT_VERSION,
        "routes[0].prompt_version",
    ),
]


@pytest.mark.parametrize(("mutate", "code", "location"), POLICY_REFUSALS)
def test_each_refusal_has_a_closed_code_and_a_location(
    mutate: Mutation, code: PolicyErrorCode, location: str
) -> None:
    data = plan_example()
    mutate(data)
    error = refused(parse_policy, data)
    assert error.code is code
    assert error.location == location
    assert str(error) == f"refused at {location}: {code.value}"


def test_a_document_that_is_not_an_object_is_refused() -> None:
    values: tuple[object, ...] = (None, [], "policy", 1, True)
    for value in values:
        assert refused(parse_policy, value).code is PolicyErrorCode.NOT_AN_OBJECT


def test_too_many_routes_is_refused() -> None:
    data = plan_example()
    data["routes"] = [{"route_id": f"r{i}", "timeout_s": 1} for i in range(MAX_ROUTES + 1)]
    assert refused(parse_policy, data).code is PolicyErrorCode.TOO_MANY_ROUTES
    data["routes"] = data["routes"][:MAX_ROUTES]
    assert len(parse_policy(data).routes) == MAX_ROUTES


def test_a_later_version_is_refused_by_its_version_before_its_keys() -> None:
    data = plan_example()
    data.update(version=2, escalate_on=["x"], future=True)
    assert refused(parse_policy, data).code is PolicyErrorCode.UNSUPPORTED_VERSION


def secret_mutations() -> list[Mutation]:
    return [
        lambda d: d.update({SECRET: 1}),
        lambda d: d["routes"][0].update({SECRET: 1}),
        lambda d: d["routes"][0].update(route_id=SECRET + " "),
        lambda d: d["routes"][0].update(prompt_version=SECRET + " "),
        lambda d: d.update(version=SECRET),
        lambda d: d.update(max_calls_per_attempt=SECRET),
        lambda d: d["routes"][0].update(timeout_s=SECRET),
        lambda d: d.update(routes=[SECRET]),
        lambda d: d.update(escalate_on=SECRET),
    ]


def test_no_refusal_quotes_a_value_or_an_unknown_key() -> None:
    for mutate in secret_mutations():
        data = plan_example()
        mutate(data)
        error = refused(parse_policy, data)
        assert SECRET not in str(error)
        assert SECRET not in repr(error.args)
        assert SECRET not in error.location


def test_property_refusal_messages_never_contain_an_input_value() -> None:
    # Random corruptions of every field, with a recognisable marker as the bad value.
    rng = random.Random(31)
    paths: list[tuple[str | int, ...]] = [
        ("version",),
        ("max_calls_per_attempt",),
        ("retries_per_call",),
        ("routes",),
        ("routes", 0),
        ("routes", 0, "route_id"),
        ("routes", 0, "timeout_s"),
        ("routes", 0, "max_calls_per_attempt"),
        ("routes", 1, "prompt_version"),
    ]
    # A bare SECRET is a valid identifier, so every marker here is invalid wherever it goes.
    markers: list[object] = [
        f"{SECRET}/",
        f"{SECRET} ",
        [SECRET],
        {SECRET: SECRET},
        10**40,
        -(10**40),
    ]
    for _ in range(500):
        data = plan_example()
        path = rng.choice(paths)
        target: Any = data
        for step in path[:-1]:
            target = target[step]
        target[path[-1]] = rng.choice(markers)
        with pytest.raises(PolicyError) as caught:
            parse_policy(data)
        message = str(caught.value)
        assert SECRET not in message
        assert str(10**40) not in message


def test_policy_text_refuses_duplicates_constants_and_garbage_without_quoting() -> None:
    text = json.dumps(plan_example())
    assert parse_policy_text(text) == parse_policy(plan_example())
    assert parse_policy_text(text.encode()) == parse_policy(plan_example())
    bad: dict[str | bytes, PolicyErrorCode] = {
        '{"version": 1, "version": 1}': PolicyErrorCode.DUPLICATE_KEY,
        text.replace('"timeout_s": 20', '"timeout_s": NaN'): PolicyErrorCode.INVALID_JSON,
        text.replace('"timeout_s": 20', '"timeout_s": -Infinity'): PolicyErrorCode.INVALID_JSON,
        text.replace('"timeout_s": 20', '"timeout_s": 20.0'): PolicyErrorCode.NOT_AN_INTEGER,
        text.replace('"version": 1', '"version": 1.0'): PolicyErrorCode.NOT_AN_INTEGER,
        "{": PolicyErrorCode.INVALID_JSON,
        f'"{SECRET}': PolicyErrorCode.INVALID_JSON,
        "": PolicyErrorCode.INVALID_JSON,
        "[" * 100_000: PolicyErrorCode.INVALID_JSON,
        b"\xff\xfe": PolicyErrorCode.INVALID_JSON,
    }
    for source, code in bad.items():
        with pytest.raises(PolicyError) as caught:
            parse_policy_text(source)
        assert caught.value.code is code
        assert SECRET not in str(caught.value)
        assert caught.value.__cause__ is None


def test_the_dataclasses_check_themselves() -> None:
    with pytest.raises(PolicyError, match="invalid_route_id"):
        RoutePolicy("a b", 1)
    with pytest.raises(PolicyError, match="out_of_range"):
        RoutePolicy("a", 0)
    with pytest.raises(PolicyError, match="not_an_integer"):
        RoutePolicy("a", 1, True)
    with pytest.raises(PolicyError, match="invalid_prompt_version"):
        RoutePolicy("a", 1, None, "")
    with pytest.raises(PolicyError, match="no_routes"):
        RoutingPolicy((), 1, 0)
    with pytest.raises(PolicyError, match="not_a_list"):
        RoutingPolicy([RoutePolicy("a", 1)], 1, 0)  # type: ignore[arg-type]
    with pytest.raises(PolicyError, match="not_an_object"):
        RoutingPolicy(("a",), 1, 0)  # type: ignore[arg-type]
    with pytest.raises(PolicyError, match="too_many_routes"):
        RoutingPolicy(tuple(RoutePolicy(f"r{i}", 1) for i in range(MAX_ROUTES + 1)), 1, 0)
    with pytest.raises(PolicyError, match="duplicate_route"):
        RoutingPolicy((RoutePolicy("a", 1), RoutePolicy("a", 2)), 1, 0)
    with pytest.raises(PolicyError, match="unsupported_version"):
        RoutingPolicy((RoutePolicy("a", 1),), 1, 0, version=3)
    with pytest.raises(PolicyError, match="refused at ladder: missing_key"):
        RoutingPolicy((RoutePolicy("a", 1),), 1, 0, version=2)  # version 2 needs its ladder
    with pytest.raises(PolicyError, match="unsupported_version"):
        RoutingPolicy((RoutePolicy("a", 1),), 1, 0, version=True)
    with pytest.raises(PolicyError, match="route_cap_exceeds_attempt_cap"):
        RoutingPolicy((RoutePolicy("a", 1, 2),), 1, 0)


def test_route_caps_may_add_up_past_the_attempt_cap() -> None:
    # The plan's own example: 60 + 10 > 60. The attempt cap still binds (P2-3).
    parsed = parse_policy(plan_example())
    assert sum(parsed.cap_for(r) for r in parsed.route_ids) > parsed.max_calls_per_attempt


def test_property_no_route_cap_is_above_the_attempt_cap() -> None:
    rng = random.Random(5)
    for _ in range(500):
        cap = rng.randrange(0, 20)
        route_cap = rng.randrange(1, 40)
        route = RoutePolicy("r", 1, route_cap)
        if route_cap > cap:
            with pytest.raises(PolicyError, match="route_cap_exceeds_attempt_cap"):
                RoutingPolicy((route,), cap, 0)
        else:
            built = RoutingPolicy((route,), cap, 0)
            assert all(built.cap_for(r) <= built.max_calls_per_attempt for r in built.route_ids)


def test_prompt_versions_per_route_fall_back_to_the_default() -> None:
    parsed = parse_policy(plan_example())
    assert dict(parsed.prompt_versions("extract-invoice.v1")) == {
        "hard_reader": "extract-invoice.v1",
        "reader": "extract-invoice.v2",
    }
    assert dict(parsed.prompt_versions(None)) == {
        "hard_reader": None,
        "reader": "extract-invoice.v2",
    }


# --- The canonical text ----------------------------------------------------------------


def test_the_canonical_text_round_trips_and_is_stable() -> None:
    parsed = parse_policy(plan_example())
    assert parse_policy(policy_document(parsed)) == parsed
    assert parse_policy_text(canonical_policy_text(parsed)) == parsed
    assert canonical_policy_text(parsed) == (
        '{"max_calls_per_attempt":60,"retries_per_call":3,"routes":['
        '{"max_calls_per_attempt":10,"route_id":"hard_reader","timeout_s":40},'
        '{"max_calls_per_attempt":60,"prompt_version":"extract-invoice.v2",'
        '"route_id":"reader","timeout_s":20}],"version":1}'
    )
    digest = policy_sha256(parsed)
    assert len(digest) == 64
    assert digest == digest.lower()
    assert all(c in "0123456789abcdef" for c in digest)


def test_two_key_orders_give_one_hash() -> None:
    data = plan_example()
    shuffled = copy.deepcopy(data)
    shuffled["routes"].reverse()
    shuffled["routes"] = [dict(reversed(list(r.items()))) for r in shuffled["routes"]]
    text_a = json.dumps(data, indent=2)
    text_b = json.dumps(dict(reversed(list(shuffled.items()))))
    assert text_a != text_b
    assert policy_sha256(parse_policy_text(text_a)) == policy_sha256(parse_policy_text(text_b))
    other = copy.deepcopy(data)
    other["retries_per_call"] = 2
    assert policy_sha256(parse_policy(other)) != policy_sha256(parse_policy(data))


# --- Sizing and bounds -----------------------------------------------------------------


def test_worst_case_counts_one_plus_retries_per_call() -> None:
    parsed = parse_policy(plan_example())  # retries 3
    assert worst_case_calls(parsed, "reader", items=25, calls_per_item=1) == 100
    assert worst_case_calls(parsed, "hard_reader", items=5, calls_per_item=3) == 60
    assert worst_case_calls(parsed, "reader", items=0, calls_per_item=3) == 0
    assert worst_case_calls(policy(retries=0), "reader", items=7, calls_per_item=2) == 14
    with pytest.raises(ValueError, match="not in the routing policy"):
        worst_case_calls(parsed, "other", items=1, calls_per_item=1)
    bad_counts: tuple[object, ...] = (-1, True, 1.0)
    for bad in bad_counts:
        with pytest.raises((TypeError, ValueError)):
            worst_case_calls(parsed, "reader", items=bad, calls_per_item=1)  # type: ignore[arg-type]
        with pytest.raises((TypeError, ValueError)):
            worst_case_calls(parsed, "reader", items=1, calls_per_item=bad)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        worst_case_calls(plan_example(), "reader", items=1, calls_per_item=1)  # type: ignore[arg-type]


def test_cap_shortfalls_name_each_short_cap_and_the_smallest_cap_that_fits() -> None:
    parsed = parse_policy(plan_example())  # attempt 60, reader 60, hard_reader 10, retries 3
    assert cap_shortfalls(parsed, largest_batch=2, calls_per_item=1) == ()  # needs 8
    assert cap_shortfalls(parsed, largest_batch=3, calls_per_item=1) == (
        CapShortfall("hard_reader", 10, 12),
    )
    assert cap_shortfalls(parsed, largest_batch=16, calls_per_item=1) == (
        CapShortfall(None, 60, 64),
        CapShortfall("hard_reader", 10, 64),
        CapShortfall("reader", 60, 64),
    )
    uncapped = policy(RoutePolicy("a", 1), RoutePolicy("b", 1), cap=10)
    assert cap_shortfalls(uncapped, largest_batch=11, calls_per_item=1) == (
        CapShortfall(None, 10, 11),
    )


def test_bounds_per_route_and_per_job() -> None:
    parsed = parse_policy(plan_example())
    assert route_bound(parsed, "reader", 9) == 540
    assert route_bound(parsed, "hard_reader", 9) == 90
    assert route_bound(parsed, "unlisted", 9) == 0
    assert dict(route_bounds(parsed, 9)) == {"hard_reader": 90, "reader": 540}
    assert job_bound(parsed, 9) == 540
    assert job_bound(parsed, 0) == 0
    with pytest.raises(ValueError, match="negative"):
        job_bound(parsed, -1)
    with pytest.raises(TypeError):
        route_bound(parsed, "reader", True)


def test_uncapped_route_bounds_overcount_together_and_only_the_job_bound_is_tight() -> None:
    # H3: two uncapped routes each get the attempt cap's bound, though they share it.
    uncapped = policy(RoutePolicy("a", 1), RoutePolicy("b", 1, 3), RoutePolicy("c", 1), cap=10)
    bounds = route_bounds(uncapped, 2)
    assert dict(bounds) == {"a": 20, "b": 6, "c": 20}
    assert sum(bounds.values()) > job_bound(uncapped, 2) == 20


def test_property_no_sequence_of_calls_within_the_caps_passes_a_bound() -> None:
    # Any calls an attempt can make within its caps, repeated over max_attempts_total
    # attempts, stay within every route's bound and the job's.
    rng = random.Random(20261215)
    for _ in range(300):
        built = random_policy(rng)
        attempts = rng.randrange(0, 6)
        ids = sorted(built.route_ids)
        per_route = dict.fromkeys(ids, 0)
        for _ in range(attempts):
            made = dict.fromkeys(ids, 0)
            for _ in range(rng.randrange(0, 3 * built.max_calls_per_attempt + 3)):
                route = rng.choice(ids)
                within_attempt = sum(made.values()) < built.max_calls_per_attempt
                if within_attempt and made[route] < built.cap_for(route):
                    made[route] += 1
            for route in ids:
                per_route[route] += made[route]
        assert sum(per_route.values()) <= job_bound(built, attempts)
        for route in ids:
            assert per_route[route] <= route_bound(built, route, attempts)
            assert route_bound(built, route, attempts) <= job_bound(built, attempts)


def test_property_a_policy_sized_by_the_rule_fits_every_route() -> None:
    rng = random.Random(99)
    for _ in range(300):
        items = rng.randrange(0, 12)
        per_item = rng.randrange(1, 4)
        retries = rng.randrange(0, 4)
        needed = items * per_item * (1 + retries)
        ids = [f"r{i}" for i in range(rng.randrange(1, 4))]
        routes = tuple(
            RoutePolicy(route_id, 5, rng.choice([None, needed]) if needed else None)
            for route_id in ids
        )
        built = RoutingPolicy(routes, needed, retries)
        assert cap_shortfalls(built, largest_batch=items, calls_per_item=per_item) == ()
        for route_id in ids:
            assert built.cap_for(route_id) >= worst_case_calls(
                built, route_id, items=items, calls_per_item=per_item
            )
        if needed > 1:  # a route cap is at least 1
            short = RoutingPolicy(routes, needed, retries)
            smaller = RoutingPolicy(
                tuple(RoutePolicy(r.route_id, 5, needed - 1) for r in short.routes),
                needed,
                retries,
            )
            assert {
                s.needed
                for s in cap_shortfalls(smaller, largest_batch=items, calls_per_item=per_item)
            } == {needed}


# --- Timing ----------------------------------------------------------------------------

SECOND = 1_000_000


def timeouts(built: RoutingPolicy) -> dict[str, timedelta]:
    return {r.route_id: r.timeout for r in built.routes}


def test_one_route_without_its_own_cap_is_todays_rule() -> None:
    handoff = timedelta(seconds=3)
    for cap, timeout_s in itertools.product((0, 1, 7, 60), (1, 20, 40)):
        built = policy(RoutePolicy("r", timeout_s), cap=cap)
        assert worst_case_call_time(built, timeouts(built), handoff) == cap * (
            (timeout_s + 6) * SECOND
        )


def test_the_attempt_cap_is_spent_on_the_slowest_routes_first() -> None:
    parsed = parse_policy(plan_example())  # hard_reader 10 x 42 s, then reader 50 x 22 s
    handoff = timedelta(seconds=1)
    assert worst_case_call_time(parsed, timeouts(parsed), handoff) == (10 * 42 + 50 * 22) * SECOND
    # Two uncapped routes share the attempt cap at the slower timeout, not each at the
    # full cap (FINAL-AUDIT-P2 H3).
    two = policy(RoutePolicy("a", 10), RoutePolicy("b", 30), cap=5)
    assert worst_case_call_time(two, timeouts(two), timedelta(0)) == 5 * 30 * SECOND


def test_the_callers_timeouts_are_used_not_the_policys() -> None:
    built = policy(RoutePolicy("a", 10), cap=3)
    fast = {"a": timedelta(milliseconds=1500), "unused": timedelta(days=1)}
    assert worst_case_call_time(built, fast, timedelta(microseconds=7)) == 3 * (1_500_000 + 14)


def test_timing_inputs_are_checked_without_quoting() -> None:
    built = parse_policy(plan_example())
    with pytest.raises(ValueError, match="no timeout for a route"):
        worst_case_call_time(built, {"reader": timedelta(seconds=1)}, timedelta(0))
    for bad in (timedelta(0), timedelta(seconds=-1)):
        with pytest.raises(ValueError, match="positive"):
            worst_case_call_time(built, {**timeouts(built), "reader": bad}, timedelta(0))
    with pytest.raises(ValueError, match="negative"):
        worst_case_call_time(built, timeouts(built), timedelta(microseconds=-1))
    with pytest.raises(TypeError):
        worst_case_call_time(plan_example(), {}, timedelta(0))  # type: ignore[arg-type]


def test_the_largest_policy_does_not_overflow() -> None:
    routes = tuple(RoutePolicy(f"r{i}", MAX_TIMEOUT_S) for i in range(MAX_ROUTES))
    built = RoutingPolicy(routes, MAX_CALL_SEQ, MAX_RETRIES_PER_CALL)
    worst = worst_case_call_time(built, timeouts(built), timedelta(days=1))
    assert worst == MAX_CALL_SEQ * 3 * 86_400 * SECOND


def test_property_the_time_bound_is_the_exact_maximum() -> None:
    # Brute force over every split of calls the caps allow, on small policies.
    rng = random.Random(7)
    handoff = timedelta(seconds=1)
    for _ in range(300):
        built = random_policy(rng, max_routes=3, max_cap=6)
        caps = [built.cap_for(r.route_id) for r in built.routes]
        times = [(r.timeout_s + 2) * SECOND for r in built.routes]
        best = 0
        for split in itertools.product(*(range(cap + 1) for cap in caps)):
            if sum(split) <= built.max_calls_per_attempt:
                best = max(best, sum(n * t for n, t in zip(split, times, strict=True)))
        assert worst_case_call_time(built, timeouts(built), handoff) == best


# --- The fleet file --------------------------------------------------------------------


def test_the_fleet_example_parses() -> None:
    fleet = parse_fleet(fleet_example())
    assert list(fleet.routes) == ["hard_reader", "reader"]
    assert fleet.routes["reader"] == FleetRoute(
        "reader", "openrouter", "vendor/cheap", timedelta(seconds=20)
    )
    assert fleet.execution_timeout == timedelta(minutes=10)
    assert fleet.fence_margin == timedelta(seconds=5)
    assert fleet.usage_handoff_bound == timedelta(seconds=15)
    assert fleet.db_operation_timeout == timedelta(seconds=5)
    assert parse_fleet_text(json.dumps(fleet_example())) == fleet
    zero_margin = fleet_example()
    zero_margin["fence_margin_ms"] = 0
    assert parse_fleet(zero_margin).fence_margin == timedelta(0)


FLEET_REFUSALS: list[tuple[Mutation, PolicyErrorCode, str]] = [
    (lambda d: d.update(version=2), PolicyErrorCode.UNSUPPORTED_VERSION, "version"),
    (lambda d: d.pop("version"), PolicyErrorCode.MISSING_KEY, "version"),
    (lambda d: d.update({SECRET: 1}), PolicyErrorCode.UNKNOWN_KEY, "fleet"),
    (lambda d: d.pop("fence_margin_ms"), PolicyErrorCode.MISSING_KEY, "fence_margin_ms"),
    (lambda d: d.update(routes=[]), PolicyErrorCode.NOT_AN_OBJECT, "routes"),
    (lambda d: d.update(routes={}), PolicyErrorCode.NO_ROUTES, "routes"),
    (
        lambda d: d.update(routes={f"r{i}": {} for i in range(MAX_ROUTES + 1)}),
        PolicyErrorCode.TOO_MANY_ROUTES,
        "routes",
    ),
    (
        lambda d: d["routes"].update({SECRET + " ": d["routes"]["reader"]}),
        PolicyErrorCode.INVALID_ROUTE_ID,
        "routes[2]",
    ),
    (lambda d: d["routes"].update(reader=[]), PolicyErrorCode.NOT_AN_OBJECT, "routes[0]"),
    (
        lambda d: d["routes"]["reader"].update({SECRET: 1}),
        PolicyErrorCode.UNKNOWN_KEY,
        "routes[0]",
    ),
    (
        lambda d: d["routes"]["reader"].pop("model"),
        PolicyErrorCode.MISSING_KEY,
        "routes[0].model",
    ),
    (
        lambda d: d["routes"]["reader"].update(provider=SECRET + "/"),
        PolicyErrorCode.INVALID_PROVIDER,
        "routes[0].provider",
    ),
    (
        lambda d: d["routes"]["reader"].update(model=" "),
        PolicyErrorCode.INVALID_MODEL,
        "routes[0].model",
    ),
    (
        lambda d: d["routes"]["reader"].update(model="m" * 129),
        PolicyErrorCode.INVALID_MODEL,
        "routes[0].model",
    ),
    (
        lambda d: d["routes"]["reader"].update(model=7),
        PolicyErrorCode.INVALID_MODEL,
        "routes[0].model",
    ),
    (
        lambda d: d["routes"]["reader"].update(timeout_ms=0),
        PolicyErrorCode.OUT_OF_RANGE,
        "routes[0].timeout_ms",
    ),
    (
        lambda d: d["routes"]["reader"].update(timeout_ms=1.5),
        PolicyErrorCode.NOT_AN_INTEGER,
        "routes[0].timeout_ms",
    ),
    (
        lambda d: d.update(execution_timeout_ms=0),
        PolicyErrorCode.OUT_OF_RANGE,
        "execution_timeout_ms",
    ),
    (
        lambda d: d.update(execution_timeout_ms=10**12),
        PolicyErrorCode.OUT_OF_RANGE,
        "execution_timeout_ms",
    ),
    (lambda d: d.update(fence_margin_ms=-1), PolicyErrorCode.OUT_OF_RANGE, "fence_margin_ms"),
    (
        lambda d: d.update(db_operation_timeout_ms=True),
        PolicyErrorCode.NOT_AN_INTEGER,
        "db_operation_timeout_ms",
    ),
    (
        lambda d: d.update(usage_handoff_bound_ms=14_999),
        PolicyErrorCode.HANDOFF_BELOW_DATABASE_BOUNDS,
        "usage_handoff_bound_ms",
    ),
]


@pytest.mark.parametrize(("mutate", "code", "location"), FLEET_REFUSALS)
def test_each_fleet_refusal_has_a_closed_code(
    mutate: Mutation, code: PolicyErrorCode, location: str
) -> None:
    data = fleet_example()
    mutate(data)
    error = refused(parse_fleet, data)
    assert (error.code, error.location) == (code, location)
    assert SECRET not in str(error)


def test_fleet_text_refuses_duplicate_route_keys() -> None:
    text = (
        '{"version": 1, "routes": {"r": {"provider": "p", "model": "m", "timeout_ms": 1},'
        ' "r": {"provider": "p", "model": "m", "timeout_ms": 1}}}'
    )
    with pytest.raises(PolicyError, match="duplicate_key"):
        parse_fleet_text(text)


def test_a_fleet_that_serves_the_policy_has_no_problems() -> None:
    assert (
        fleet_problems(
            parse_policy(plan_example()),
            parse_fleet(fleet_example()),
            largest_batch=2,
            calls_per_item=1,
        )
        == ()
    )


def test_fleet_problems_come_in_their_fixed_order() -> None:
    data = fleet_example()
    del data["routes"]["hard_reader"]
    data["routes"]["reader"]["timeout_ms"] = 20_001
    data["routes"]["spare"] = {"provider": "p", "model": "m", "timeout_ms": 1}
    problems = fleet_problems(
        parse_policy(plan_example()), parse_fleet(data), largest_batch=16, calls_per_item=1
    )
    assert problems == (
        FleetProblem(FleetProblemCode.ROUTE_MISSING, "hard_reader"),
        FleetProblem(FleetProblemCode.ROUTE_TIMEOUT_ABOVE_POLICY, "reader"),
        FleetProblem(FleetProblemCode.CAP_BELOW_WORST_CASE, None, 64),
        FleetProblem(FleetProblemCode.CAP_BELOW_WORST_CASE, "hard_reader", 64),
        FleetProblem(FleetProblemCode.CAP_BELOW_WORST_CASE, "reader", 64),
    )


def test_a_fleet_timeout_equal_to_the_policys_is_allowed() -> None:
    data = fleet_example()
    data["routes"]["reader"]["timeout_ms"] = 20_000
    assert (
        fleet_problems(
            parse_policy(plan_example()), parse_fleet(data), largest_batch=0, calls_per_item=1
        )
        == ()
    )
    assert isinstance(parse_fleet(data), Fleet)


# --- The estimate ----------------------------------------------------------------------


def prices(**ceilings: object) -> dict[str, Any]:
    return {"version": 1, "per_call_ceiling_usd": dict(ceilings)}


def test_the_estimate_is_the_sum_of_route_bounds_times_ceilings() -> None:
    ceilings = parse_prices(prices(reader="0.0004", hard_reader="0.003", unused="1"))
    assert list(ceilings) == ["hard_reader", "reader", "unused"]
    result = estimate(parse_policy(plan_example()), ceilings, 4)
    # reader 60 x 4 x 0.0004 = 0.096; hard_reader 10 x 4 x 0.003 = 0.12
    assert result.per_route == {"hard_reader": Decimal("0.120"), "reader": Decimal("0.0960")}
    assert result.total == Decimal("0.216")
    assert str(result.total) == "0.2160"  # exact, never rounded
    assert result.label == ESTIMATE_LABEL == "estimate, not a charge"
    assert result.exceeds(Decimal("0.2"))
    assert not result.exceeds(Decimal("0.216"))
    with pytest.raises(ValueError, match="finite"):
        result.exceeds(Decimal("NaN"))


def scaled(value: Decimal, places: int) -> int:
    """``value`` times ``10**places`` as an exact integer: an oracle independent of ``Decimal``."""
    sign, digits, exponent = value.as_tuple()
    assert isinstance(exponent, int)
    assert sign == 0
    assert places + exponent >= 0
    whole: int = int("".join(map(str, digits)) or "0")
    return whole * int("1" + "0" * (places + exponent))


def test_large_bounds_times_fine_ceilings_are_exact_not_rounded_to_28_digits() -> None:
    # D's reproduction: with the default context these products and the total were rounded.
    policy = RoutingPolicy((RoutePolicy("a", 1), RoutePolicy("b", 1)), MAX_CALL_SEQ, 0)
    ceilings = parse_prices(prices(a="999.999999999999999999", b="0.000000000000000001"))
    attempts = 10**6
    result = estimate(policy, ceilings, attempts)

    bound = MAX_CALL_SEQ * attempts
    places = 18
    expected_a = bound * scaled(ceilings["a"], places)
    expected_b = bound * scaled(ceilings["b"], places)
    assert scaled(result.per_route["a"], places) == expected_a
    assert scaled(result.per_route["b"], places) == expected_b
    assert scaled(result.total, places) == expected_a + expected_b
    assert str(result.per_route["a"]) == "2147483646999999999.997852516353000000"
    assert str(result.per_route["b"]) == "0.002147483647000000"
    # The two fractions add up to exactly 1, which a rounded "a" would miss.
    assert result.total == 2147483647000000000
    rounded = Decimal(bound) * ceilings["a"]  # the default 28-digit context
    assert rounded != result.per_route["a"]
    # One 10**-18 below the total, written out: arithmetic in the default context would round it.
    assert result.exceeds(Decimal("2147483646999999999.999999999999999999"))
    assert not result.exceeds(result.total)


def test_property_the_estimate_equals_an_integer_oracle() -> None:
    rng = random.Random(23)
    for _ in range(300):
        cap = rng.randrange(1, MAX_CALL_SEQ + 1)
        policy = RoutingPolicy(
            tuple(RoutePolicy(f"r{i}", 1) for i in range(rng.randrange(1, 4))), cap, 0
        )
        texts = {
            route_id: f"{rng.randrange(0, 1000)}.{rng.randrange(0, 10**18):018d}"
            for route_id in policy.route_ids
        }
        ceilings = parse_prices(prices(**texts))
        attempts = rng.randrange(0, 10**9)
        result = estimate(policy, ceilings, attempts)
        want = sum(cap * attempts * scaled(c, 18) for c in ceilings.values())
        assert scaled(result.total, 18) == want


def test_a_route_without_a_ceiling_is_an_error_never_zero() -> None:
    with pytest.raises(PolicyError) as caught:
        estimate(parse_policy(plan_example()), parse_prices(prices(reader="0")), 1)
    assert caught.value.code is PolicyErrorCode.MISSING_CEILING
    assert caught.value.location == "routes[0]"


def test_a_zero_ceiling_and_zero_attempts_estimate_zero() -> None:
    one = RoutingPolicy((RoutePolicy("r", 1),), 5, 0)
    assert estimate(one, {"r": Decimal(1)}, 0).total == 0
    assert estimate(one, {"r": Decimal(0)}, 9).total == 0
    assert Estimate({}, Decimal(0)).label == ESTIMATE_LABEL


PRICE_REFUSALS: list[tuple[object, PolicyErrorCode, str]] = [
    ([], PolicyErrorCode.NOT_AN_OBJECT, "prices"),
    ({"per_call_ceiling_usd": {}}, PolicyErrorCode.MISSING_KEY, "version"),
    ({"version": 1}, PolicyErrorCode.MISSING_KEY, "per_call_ceiling_usd"),
    ({**prices(), SECRET: 1}, PolicyErrorCode.UNKNOWN_KEY, "prices"),
    ({**prices(), "version": 2}, PolicyErrorCode.UNSUPPORTED_VERSION, "version"),
    ({**prices(), "version": True}, PolicyErrorCode.NOT_AN_INTEGER, "version"),
    (
        {"version": 1, "per_call_ceiling_usd": []},
        PolicyErrorCode.NOT_AN_OBJECT,
        "per_call_ceiling_usd",
    ),
    (
        {"version": 1, "per_call_ceiling_usd": {SECRET + " ": "1"}},
        PolicyErrorCode.INVALID_ROUTE_ID,
        "per_call_ceiling_usd[0]",
    ),
    *[
        (prices(r=bad), PolicyErrorCode.INVALID_CEILING, "per_call_ceiling_usd[0]")
        for bad in (
            0.5,
            1,
            Decimal("0.5"),
            True,
            None,
            "-0.1",
            "-0",
            "NaN",
            "sNaN",
            "Infinity",
            "1000",
            "1e-19",
            SECRET,
            "",
            " 1",
        )
    ],
]


@pytest.mark.parametrize(("data", "code", "location"), PRICE_REFUSALS)
def test_each_price_file_refusal_has_a_closed_code(
    data: object, code: PolicyErrorCode, location: str
) -> None:
    error = refused(parse_prices, data)
    assert (error.code, error.location) == (code, location)
    assert SECRET not in str(error)


def test_valid_ceilings_are_kept_exactly() -> None:
    parsed = parse_prices(prices(a="0.000000000000000001", b="0", c="999.99", d="7"))
    assert parsed == {
        "a": Decimal("1E-18"),
        "b": Decimal(0),
        "c": Decimal("999.99"),
        "d": Decimal(7),
    }


def test_price_text_refuses_numbers_and_constants() -> None:
    good = json.dumps(prices(reader="0.0004", hard_reader="1"))
    assert parse_prices_text(good) == {"hard_reader": Decimal(1), "reader": Decimal("0.0004")}
    for text, code in (
        ('{"version": 1, "per_call_ceiling_usd": {"r": 0.5}}', PolicyErrorCode.INVALID_CEILING),
        ('{"version": 1, "per_call_ceiling_usd": {"r": 1}}', PolicyErrorCode.INVALID_CEILING),
        ('{"version": 1, "per_call_ceiling_usd": {"r": NaN}}', PolicyErrorCode.INVALID_JSON),
        ('{"version": 1.0, "per_call_ceiling_usd": {}}', PolicyErrorCode.NOT_AN_INTEGER),
        (f'"{SECRET}', PolicyErrorCode.INVALID_JSON),
    ):
        with pytest.raises(PolicyError) as caught:
            parse_prices_text(text)
        assert caught.value.code is code
        assert SECRET not in str(caught.value)


def test_every_combination_of_ceilings_sums_exactly() -> None:
    built = policy(RoutePolicy("a", 1, 3), RoutePolicy("b", 1), cap=7)
    for ca, cb in itertools.product(("0", "0.1", "0.000000000000000001"), ("0", "0.3", "999")):
        result = estimate(built, {"a": Decimal(ca), "b": Decimal(cb)}, 11)
        assert result.total == 33 * Decimal(ca) + 77 * Decimal(cb)


# --- Version 2: the escalation ladder (P2c-1) ----------------------------------------------


def ladder_example(**extra: object) -> dict[str, Any]:
    """A-ROUTING-NEXT section 3's version 2 policy, with ``extra`` keys set over it."""
    data: dict[str, Any] = {
        "version": 2,
        "routes": [
            {"route_id": "reader", "max_calls_per_attempt": 60, "timeout_s": 20},
            {"route_id": "hard_reader", "max_calls_per_attempt": 10, "timeout_s": 40},
        ],
        "ladder": ["reader", "hard_reader"],
        "escalate_on": ["reply_unusable"],
        "agreement_triggers": [],
        "second_read_on_rung0": False,
        "max_calls_per_attempt": 70,
        "retries_per_call": 3,
    }
    data.update(extra)
    return data


def ladders(data: object) -> RoutingPolicy:
    return parse_policy(data, ladders=True)


def test_version_2_is_refused_unless_ladders_are_asked_for() -> None:
    # Every reader of today (the CLI, the stored policy, the worker's claim) calls
    # parse_policy without ladders, so none can accept a ladder and then ignore it.
    for parse in (parse_policy, lambda d: parse_policy_text(json.dumps(d))):
        error = refused(parse, ladder_example())
        assert (error.code, error.location) == (PolicyErrorCode.UNSUPPORTED_VERSION, "version")
    assert parse_policy_text(json.dumps(ladder_example()), ladders=True) == ladders(
        ladder_example()
    )


def test_version_1_parses_exactly_as_before_with_or_without_ladders() -> None:
    for data in (plan_example(), policy_document(policy())):
        plain = parse_policy(data)
        assert ladders(data) == plain
        assert plain.ladder is None
        assert canonical_policy_text(ladders(data)) == canonical_policy_text(plain)
    # Version 1 still knows no ladder key, whoever reads it.
    for key in ("ladder", "escalate_on", "agreement_triggers", "second_read_on_rung0"):
        data = plan_example()
        data[key] = []
        for parse in (parse_policy, ladders):
            error = refused(parse, data)
            assert (error.code, error.location) == (PolicyErrorCode.UNKNOWN_KEY, "policy")


def test_a_ladder_parses_with_the_owners_defaults() -> None:
    minimal = ladder_example()
    for key in ("escalate_on", "agreement_triggers", "second_read_on_rung0"):
        del minimal[key]
    parsed = ladders(minimal)
    assert parsed.version == 2
    assert parsed.ladder == LadderPolicy(("reader", "hard_reader"), retries_per_call=3)
    assert parsed.ladder.escalate_on == frozenset({Signal.REPLY_UNUSABLE})
    assert parsed.ladder.agreement_triggers == frozenset()
    assert parsed.ladder.second_read_on_rung0 is False
    assert ladders(ladder_example()) == parsed


def test_the_ladder_canonical_text_round_trips_and_keeps_ladder_order() -> None:
    parsed = ladders(
        ladder_example(
            ladder=["hard_reader", "reader"],
            escalate_on=["reads_disagree", "doubtful_value", "reply_unusable"],
            agreement_triggers=["rule_failed", "field_missing"],
            second_read_on_rung0=True,
        )
    )
    document = policy_document(parsed)
    assert document["ladder"] == ["hard_reader", "reader"]  # an order, so never sorted
    assert document["escalate_on"] == ["doubtful_value", "reads_disagree", "reply_unusable"]
    assert document["agreement_triggers"] == ["field_missing", "rule_failed"]
    assert document["second_read_on_rung0"] is True
    assert ladders(document) == parsed
    assert parse_policy_text(canonical_policy_text(parsed), ladders=True) == parsed
    assert policy_sha256(parsed) != policy_sha256(ladders(ladder_example()))
    plain = parse_policy(plan_example())
    assert set(policy_document(plain)) == {
        "version",
        "routes",
        "max_calls_per_attempt",
        "retries_per_call",
    }
    assert '"ladder"' not in canonical_policy_text(plain)


LADDER_REFUSALS: list[tuple[str, dict[str, Any], PolicyErrorCode, str]] = [
    ("no ladder", {"ladder": None}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    ("empty", {"ladder": []}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    ("four rungs", {"ladder": ["a", "b", "c", "d"]}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    ("repeated", {"ladder": ["reader", "reader"]}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    ("not a string", {"ladder": ["reader", 1]}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    ("bad id", {"ladder": ["reader", "a b"]}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    ("unknown signal", {"escalate_on": ["x"]}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    (
        "transient_exhausted",
        {"escalate_on": ["transient_exhausted"]},
        PolicyErrorCode.INVALID_LADDER,
        "ladder",
    ),
    (
        "agreement signal escalates",
        {"escalate_on": ["rule_failed"]},
        PolicyErrorCode.INVALID_LADDER,
        "ladder",
    ),
    (
        "second read alone",
        {"second_read_on_rung0": True},
        PolicyErrorCode.INVALID_LADDER,
        "ladder",
    ),
    (
        "reads_disagree alone",
        {"escalate_on": ["reply_unusable", "reads_disagree"]},
        PolicyErrorCode.INVALID_LADDER,
        "ladder",
    ),
    ("not a boolean", {"second_read_on_rung0": 1}, PolicyErrorCode.INVALID_LADDER, "ladder"),
    (
        "unknown route",
        {"ladder": ["reader", "other"]},
        PolicyErrorCode.LADDER_ROUTE_UNKNOWN,
        "ladder[1]",
    ),
    (
        "uncapped route",
        {"routes": [{"route_id": "reader", "timeout_s": 20}], "ladder": ["reader"]},
        PolicyErrorCode.LADDER_ROUTE_UNCAPPED,
        "ladder[0]",
    ),
    (
        "retries past the ladder's limit",
        {"retries_per_call": LADDER_MAX_RETRIES_PER_CALL + 1},
        PolicyErrorCode.OUT_OF_RANGE,
        "retries_per_call",
    ),
    ("unknown key", {"failover": True}, PolicyErrorCode.UNKNOWN_KEY, "policy"),
    ("version 3", {"version": 3}, PolicyErrorCode.UNSUPPORTED_VERSION, "version"),
]


@pytest.mark.parametrize(
    ("change", "code", "location"),
    [pytest.param(c, code, loc, id=name) for name, c, code, loc in LADDER_REFUSALS],
)
def test_each_ladder_refusal_has_a_closed_code_and_a_location(
    change: dict[str, Any], code: PolicyErrorCode, location: str
) -> None:
    error = refused(ladders, ladder_example(**change))
    assert (error.code, error.location) == (code, location)


def test_a_version_2_document_without_a_ladder_is_refused() -> None:
    data = ladder_example()
    del data["ladder"]
    error = refused(ladders, data)
    assert (error.code, error.location) == (PolicyErrorCode.MISSING_KEY, "ladder")


def test_ladder_refusals_never_quote_a_value() -> None:
    for change in (
        {"ladder": ["reader", SECRET]},
        {"ladder": [SECRET]},
        {"escalate_on": [SECRET]},
        {"agreement_triggers": [SECRET]},
        {"second_read_on_rung0": SECRET},
        {SECRET: 1},
    ):
        error = refused(ladders, ladder_example(**change))
        assert SECRET not in str(error)
        assert error.code.value in str(error)


def test_the_version_1_retries_limit_stands() -> None:
    data = plan_example()
    data["retries_per_call"] = MAX_RETRIES_PER_CALL
    assert parse_policy(data).retries_per_call == MAX_RETRIES_PER_CALL > LADDER_MAX_RETRIES_PER_CALL


def test_a_ladder_built_in_python_is_checked_too() -> None:
    routes = (RoutePolicy("reader", 20, 60), RoutePolicy("hard_reader", 40))
    ladder = LadderPolicy(("reader", "hard_reader"), retries_per_call=3)
    cases: list[tuple[dict[str, Any], str]] = [
        ({"retries_per_call": 3, "version": 2}, "refused at ladder[1]: ladder_route_uncapped"),
        ({"retries_per_call": 2, "version": 2}, "refused at ladder: invalid_ladder"),
        ({"retries_per_call": 3, "version": 1}, "refused at policy: unknown_key"),
    ]
    for kwargs, message in cases:
        with pytest.raises(PolicyError, match=re.escape(message)):
            RoutingPolicy(routes, 60, ladder=ladder, **kwargs)
    with pytest.raises(PolicyError, match="refused at ladder: invalid_ladder"):
        RoutingPolicy(routes[:1], 60, 0, 2, ("reader",))  # type: ignore[arg-type]
    with pytest.raises(PolicyError, match="refused at retries_per_call: out_of_range"):
        RoutingPolicy(
            (RoutePolicy("reader", 20, 60),),
            60,
            LADDER_MAX_RETRIES_PER_CALL + 1,
            2,
            LadderPolicy(("reader",), retries_per_call=LADDER_MAX_RETRIES_PER_CALL),
        )


# --- Version 2 sizing: every reachable rung, with its reads and retries ---------------------


def test_worst_case_counts_each_reachable_rungs_reads() -> None:
    parsed = ladders(ladder_example())  # retries 3: a read costs 4 calls
    assert worst_case_calls(parsed, "reader", items=5, calls_per_item=1) == 20
    assert worst_case_calls(parsed, "hard_reader", items=5, calls_per_item=1) == 20
    second = ladders(
        ladder_example(escalate_on=["reply_unusable", "reads_disagree"], second_read_on_rung0=True)
    )
    assert worst_case_calls(second, "reader", items=5, calls_per_item=1) == 40  # two reads
    assert worst_case_calls(second, "hard_reader", items=5, calls_per_item=2) == 40
    assert second.ladder is not None
    for rung, route in enumerate(second.ladder.ladder):
        assert worst_case_calls(second, route, items=1, calls_per_item=1) == (
            second.ladder.calls_for(rung)
        )


def test_a_route_off_the_ladder_or_past_its_reach_counts_as_in_version_1() -> None:
    extra = {"route_id": "spare", "max_calls_per_attempt": 50, "timeout_s": 5}
    parsed = ladders(ladder_example(routes=[*ladder_example()["routes"], extra]))
    assert worst_case_calls(parsed, "spare", items=5, calls_per_item=1) == 20
    # Nothing triggers, so only rung 0 is reached; rung 1's route may still be chosen.
    flat = ladders(ladder_example(escalate_on=[]))
    assert flat.ladder is not None
    assert flat.ladder.reachable_rungs() == range(1)
    assert worst_case_calls(flat, "hard_reader", items=5, calls_per_item=1) == 20


def test_the_attempt_must_cover_one_item_climbing_every_reachable_rung() -> None:
    parsed = ladders(ladder_example(max_calls_per_attempt=60))  # 4 + 4 calls per item
    assert cap_shortfalls(parsed, largest_batch=2, calls_per_item=1) == ()
    assert cap_shortfalls(parsed, largest_batch=8, calls_per_item=1) == (
        CapShortfall(None, 60, 64),  # 32 + 32: the sum of the rungs, not the larger
        CapShortfall("hard_reader", 10, 32),
    )
    assert cap_shortfalls(parsed, largest_batch=3, calls_per_item=1) == (
        CapShortfall("hard_reader", 10, 12),
    )
    # The same caps in version 1 need only the largest single route.
    plain_keys = {"version", "routes", "max_calls_per_attempt", "retries_per_call"}
    example = ladder_example(version=1, max_calls_per_attempt=60)
    flat = parse_policy({k: v for k, v in example.items() if k in plain_keys})
    assert cap_shortfalls(flat, largest_batch=8, calls_per_item=1) == (
        CapShortfall("hard_reader", 10, 32),
    )


def test_rungs_nothing_can_reach_are_not_counted_toward_the_attempt() -> None:
    """D's P2c-1 survivor: with nothing to trigger a climb only rung 0 is reachable, so the
    attempt needs the largest single route's count, not the sum over the ladder's routes."""
    flat = ladders(ladder_example(escalate_on=[], max_calls_per_attempt=60))  # 4 calls a read
    climbing = ladders(ladder_example(max_calls_per_attempt=60))
    assert flat.ladder is not None
    assert list(flat.ladder.reachable_rungs()) == [0]
    # 10 items: 40 calls on one route; climbing both rungs would need 80.
    assert cap_shortfalls(flat, largest_batch=10, calls_per_item=1) == (
        CapShortfall("hard_reader", 10, 40),
    )
    assert cap_shortfalls(climbing, largest_batch=10, calls_per_item=1)[0] == CapShortfall(
        None, 60, 80
    )


def test_property_no_ladder_walk_within_the_sizing_passes_a_cap() -> None:
    """Caps sized by ``cap_shortfalls`` hold every item climbing every reachable rung."""
    rng = random.Random(20261218)
    for _ in range(300):
        rungs = rng.randrange(1, 4)
        second = rng.random() < 0.5
        escalate = (["reply_unusable"] if rng.random() < 0.8 else []) + (
            ["reads_disagree"] if second else []
        )
        data = ladder_example(
            routes=[
                {"route_id": f"r{i}", "max_calls_per_attempt": 1, "timeout_s": 1}
                for i in range(rungs)
            ],
            ladder=[f"r{i}" for i in range(rungs)],
            escalate_on=escalate,
            agreement_triggers=rng.sample(["field_missing", "rule_failed"], rng.randrange(3)),
            second_read_on_rung0=second,
            retries_per_call=rng.randrange(LADDER_MAX_RETRIES_PER_CALL + 1),
            max_calls_per_attempt=1,
        )
        items = rng.randrange(1, 6)
        for shortfall in cap_shortfalls(ladders(data), largest_batch=items, calls_per_item=1):
            if shortfall.route_id is None:
                data["max_calls_per_attempt"] = shortfall.needed
        data["max_calls_per_attempt"] = max(data["max_calls_per_attempt"], 1)
        for shortfall in cap_shortfalls(ladders(data), largest_batch=items, calls_per_item=1):
            assert shortfall.route_id is not None  # the attempt's cap is now sized
            data["routes"][int(shortfall.route_id[1:])]["max_calls_per_attempt"] = shortfall.needed
        fitted = ladders(data)
        assert cap_shortfalls(fitted, largest_batch=items, calls_per_item=1) == ()
        assert fitted.ladder is not None
        spent = dict.fromkeys(fitted.route_ids, 0)
        for _item in range(items):
            for rung in fitted.ladder.reachable_rungs():
                spent[fitted.ladder.ladder[rung]] += fitted.ladder.calls_for(rung)
        for route_id, calls in spent.items():
            assert calls <= fitted.cap_for(route_id)
        assert sum(spent.values()) <= fitted.max_calls_per_attempt


def test_the_time_bound_covers_the_slowest_ladder_walk() -> None:
    parsed = ladders(
        ladder_example(
            routes=[
                {"route_id": "a", "max_calls_per_attempt": 8, "timeout_s": 10},
                {"route_id": "b", "max_calls_per_attempt": 4, "timeout_s": 30},
                {"route_id": "c", "max_calls_per_attempt": 4, "timeout_s": 60},
            ],
            ladder=["a", "b", "c"],
            escalate_on=["reply_unusable", "reads_disagree"],
            second_read_on_rung0=True,
            retries_per_call=1,
            max_calls_per_attempt=16,
        )
    )
    assert parsed.ladder is not None
    handoff = timedelta(seconds=2)
    timeouts_by_route = {r.route_id: r.timeout for r in parsed.routes}
    walk = timedelta(0)
    for rung, route in enumerate(parsed.ladder.ladder):
        walk += parsed.ladder.calls_for(rung) * (timeouts_by_route[route] + 2 * handoff)
    bound = worst_case_call_time(parsed, timeouts_by_route, handoff)
    assert walk // timedelta(microseconds=1) <= bound


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
