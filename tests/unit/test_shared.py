"""Shared job data's validation (PLAN-P1b P1b-1): what is accepted and refused, quoting nothing."""

import json
import math
import random
from typing import Any

import pytest

from orqestra.domain.shared import (
    MAX_SHARED_DATA_BYTES,
    MAX_SHARED_DATA_DEPTH,
    check_shared_data,
)

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

SECRET = "sk-SECRET-VALUE-7f3a"


def nested(depth: int, leaf: Any = 1, *, use_lists: bool = False) -> Any:
    """An object ``depth`` levels deep, counting the top-level object as 1."""
    value = leaf
    for _ in range(depth - 1):
        value = [value] if use_lists else {"k": value}
    return {"top": value} if depth > 1 else {"top": leaf}


def test_the_bound_is_one_mebibyte() -> None:
    assert MAX_SHARED_DATA_BYTES == 1_048_576 == 2**20


@pytest.mark.parametrize(
    "value",
    [
        {},
        {"prompt": "Read the invoice."},
        {"rates": {"EUR": 1.0, "USD": 1.08}, "flags": [True, False, None], "n": 10**30},
        {"unicode": "Grüße, 東京, emoji \U0001f600"},
        {"": "an empty key is still a key"},
    ],
)
def test_json_objects_are_accepted_and_returned_as_given(value: dict[str, Any]) -> None:
    assert check_shared_data(value) is value


@pytest.mark.parametrize(
    "value",
    [None, [], [{"a": 1}], "text", 3, 1.5, True, ({"a": 1},), b"{}"],
    ids=["null", "list", "list-of-object", "str", "int", "float", "bool", "tuple", "bytes"],
)
def test_a_top_level_that_is_not_an_object_is_a_type_error(value: object) -> None:
    with pytest.raises(TypeError, match="must be a JSON object"):
        check_shared_data(value)


@pytest.mark.parametrize(
    ("value", "error", "rule"),
    [
        pytest.param({"a": math.nan}, ValueError, "not finite", id="nan"),
        pytest.param({"a": [math.inf]}, ValueError, "not finite", id="inf-in-list"),
        pytest.param({"a": {"b": -math.inf}}, ValueError, "not finite", id="minus-inf"),
        pytest.param({1: "x"}, TypeError, "key that is not a string", id="int-key"),
        pytest.param({"a": {(1, 2): "x"}}, TypeError, "key that is not a string", id="tuple-key"),
        pytest.param({"a": (1, 2)}, TypeError, "not JSON", id="tuple-value"),
        pytest.param({"a": {1, 2}}, TypeError, "not JSON", id="set-value"),
        pytest.param({"a": b"x"}, TypeError, "not JSON", id="bytes-value"),
        pytest.param({"a": object()}, TypeError, "not JSON", id="object-value"),
        pytest.param({"a": "nul\x00inside"}, ValueError, "NUL", id="nul-in-string"),
        pytest.param({"nul\x00key": 1}, ValueError, "NUL", id="nul-in-key"),
        pytest.param({"a": "\ud800"}, ValueError, "not valid Unicode", id="lone-surrogate"),
        pytest.param({"\udfff": 1}, ValueError, "not valid Unicode", id="surrogate-key"),
    ],
)
def test_invalid_shared_data_is_refused_naming_the_rule(
    value: object, error: type[Exception], rule: str
) -> None:
    with pytest.raises(error, match=rule):
        check_shared_data(value)


def test_the_depth_limit_is_exact_for_objects_and_lists() -> None:
    for use_lists in (False, True):
        check_shared_data(nested(MAX_SHARED_DATA_DEPTH, use_lists=use_lists))
        with pytest.raises(ValueError, match="nested deeper"):
            check_shared_data(nested(MAX_SHARED_DATA_DEPTH + 1, use_lists=use_lists))


def test_a_very_deep_value_is_a_value_error_not_a_recursion_error() -> None:
    with pytest.raises(ValueError, match="nested deeper"):
        check_shared_data(nested(100_000))


@pytest.mark.parametrize(
    "value",
    [
        {SECRET: math.nan},
        {"a": SECRET + "\x00"},
        {"a": {SECRET: (SECRET,)}},
        {SECRET + "\ud800": 1},
        {"a": nested(MAX_SHARED_DATA_DEPTH + 2, SECRET)},
    ],
)
def test_no_error_quotes_a_key_or_a_value(value: object) -> None:
    with pytest.raises((TypeError, ValueError)) as caught:
        check_shared_data(value)
    assert SECRET not in str(caught.value)
    assert "SECRET" not in repr(caught.value)


def random_json(rng: random.Random, depth: int = 0) -> Any:
    kind = rng.randrange(7 if depth < 6 else 5)
    if kind == 0:
        return None
    if kind == 1:
        return rng.random() < 0.5
    if kind == 2:
        return rng.randrange(-(10**20), 10**20)
    if kind == 3:
        return rng.uniform(-1e9, 1e9)
    if kind == 4:
        return "".join(chr(rng.randrange(1, 0xD7FF)) for _ in range(rng.randrange(0, 8)))
    if kind == 5:
        return [random_json(rng, depth + 1) for _ in range(rng.randrange(0, 4))]
    return {f"k{i}": random_json(rng, depth + 1) for i in range(rng.randrange(0, 4))}


def test_property_accepted_data_round_trips_through_json_unchanged() -> None:
    rng = random.Random(11)
    for _ in range(500):
        value = {f"k{i}": random_json(rng) for i in range(rng.randrange(0, 5))}
        check_shared_data(value)
        text = json.dumps(value, allow_nan=False, ensure_ascii=False)
        assert json.loads(text) == value
        assert "\\u0000" not in text


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
