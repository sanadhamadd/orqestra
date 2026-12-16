import json
import random
from collections.abc import Callable, Sequence

import pytest

from orqestra.domain.errors import PermanentError
from orqestra.domain.jobs import JsonValue, TaskSpec
from orqestra.domain.stages import plan_staged_job
from orqestra.workloads.supplier_totals.totals import (
    INPUT_INVALID,
    ITEM_INVALID,
    MAX_INTEGER_DIGITS,
    MAX_SCALE,
    MAX_SUPPLIER_CHARS,
    PAYLOAD_INVALID,
    Total,
    combine_totals,
    fold,
    format_amount,
    item_totals,
    jsonb_text,
    merge,
    parse_amount,
    part_totals,
    read_result,
    result_bytes,
    to_result,
)

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

type Combine = Callable[[JsonValue, Sequence[tuple[str, JsonValue]]], JsonValue]

SUPPLIERS = ("Avelor Freight", "Brisk Paper", "Cendra Tools", "Dorvo Foods", "Ëlan Ltd")
CURRENCIES = ("CHF", "EUR", "GBP", "USD")


def item(supplier: str = "Brisk Paper", currency: str = "EUR", total: str = "10.00") -> JsonValue:
    return {"supplier": supplier, "currency": currency, "total": total}


def random_items(rng: random.Random, count: int) -> list[JsonValue]:
    """Items over a few suppliers and currencies, amounts at mixed scales and sizes."""
    items: list[JsonValue] = []
    for _ in range(count):
        scale = rng.choice((0, 1, 2, 2, 2, 3, MAX_SCALE))
        units = rng.choice((0, rng.randrange(1, 100), rng.randrange(10**12)))
        items.append(
            item(rng.choice(SUPPLIERS), rng.choice(CURRENCIES), format_amount(units, scale))
        )
    return items


def part_payload(items: list[JsonValue], offset: int = 0, params: JsonValue = None) -> JsonValue:
    return {"offset": offset, "items": items, "params": params}


def stored(result: JsonValue) -> JsonValue:
    """The value a later task reads back: through JSON text, keys reordered as jsonb may."""
    value: JsonValue = json.loads(json.dumps(result, sort_keys=True))
    return value


def canonical(result: JsonValue) -> str:
    return json.dumps(result, sort_keys=True, ensure_ascii=False)


def flat(items: list[JsonValue]) -> JsonValue:
    """The answer with no tree at all: every item folded in one pass."""
    return to_result(item_totals(items))


# --- amounts ----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "parsed"),
    [
        ("0", (0, 0)),
        ("7", (7, 0)),
        ("1234.50", (123450, 2)),
        ("0.05", (5, 2)),
        ("0.000001", (1, 6)),
        ("9" * MAX_INTEGER_DIGITS, (10**MAX_INTEGER_DIGITS - 1, 0)),
    ],
)
def test_an_item_amount_is_read_exactly(text: str, parsed: tuple[int, int]) -> None:
    assert parse_amount(text) == parsed
    assert format_amount(*parsed) == text


@pytest.mark.parametrize(
    "text",
    [
        "",
        " 1",
        "1 ",
        "01",
        "-1",
        "+1",
        "1.",
        ".5",
        "1e3",
        "1,000.00",
        "1.0000000",
        "1" + "0" * MAX_INTEGER_DIGITS,
        "١٢",  # Arabic-Indic digits: not ASCII
        "NaN",
        1,
        1.5,
        True,
        None,
    ],
)
def test_anything_else_is_not_an_item_amount(text: object) -> None:
    assert parse_amount(text) is None


def test_a_sum_keeps_the_larger_scale() -> None:
    assert Total(1, 15, 1).plus(Total(1, 225, 2)) == Total(2, 375, 2)
    assert Total(1, 150, 2).plus(Total(1, 250, 2)).text == "4.00"
    assert Total(1, 0, 3).text == "0.000"


# --- the part step ----------------------------------------------------------------------------


def test_a_part_totals_each_supplier_and_currency() -> None:
    items = [
        item("Brisk Paper", "EUR", "10.50"),
        item("Avelor Freight", "USD", "3"),
        item("Brisk Paper", "EUR", "0.25"),
        item("Brisk Paper", "GBP", "1.5"),
    ]
    assert part_totals(part_payload(items)) == {
        "totals": {
            "Avelor Freight": {"USD": {"invoices": 1, "total": "3"}},
            "Brisk Paper": {
                "EUR": {"invoices": 2, "total": "10.75"},
                "GBP": {"invoices": 1, "total": "1.5"},
            },
        }
    }


def test_a_result_lists_suppliers_and_currencies_in_code_point_order() -> None:
    items = [item("b", "USD"), item("a", "EUR"), item("b", "CHF")]
    result = part_totals(part_payload(items))
    assert isinstance(result, dict)
    totals = result["totals"]
    assert isinstance(totals, dict)
    assert list(totals) == ["a", "b"]
    b = totals["b"]
    assert isinstance(b, dict)
    assert list(b) == ["CHF", "USD"]


@pytest.mark.parametrize("params", [None, {}])
def test_a_part_takes_no_params(params: JsonValue) -> None:
    assert part_totals(part_payload([item()], params=params)) == flat([item()])


@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        {"offset": 0, "items": [item()]},
        {"offset": 0, "items": [item()], "params": None, "extra": 1},
        {"offset": -1, "items": [item()], "params": None},
        {"offset": True, "items": [item()], "params": None},
        {"offset": "0", "items": [item()], "params": None},
        {"offset": 0, "items": [], "params": None},
        {"offset": 0, "items": item(), "params": None},
        {"inputs": ["batch-0"], "params": None},
    ],
)
def test_a_part_refuses_another_payload(payload: JsonValue) -> None:
    with pytest.raises(PermanentError, match=PAYLOAD_INVALID):
        part_totals(payload)


@pytest.mark.parametrize("params", [{"x": 1}, [], 0, "", False])
def test_a_part_refuses_params(params: JsonValue) -> None:
    with pytest.raises(PermanentError, match=f"{PAYLOAD_INVALID}: params"):
        part_totals(part_payload([item()], params=params))


@pytest.mark.parametrize(
    ("bad", "path"),
    [
        ("not an object", "items[7]"),
        ({"supplier": "a", "currency": "EUR"}, "items[7]"),
        ({**item(), "tax": "1"}, "items[7]"),  # type: ignore[dict-item]
        (item(supplier=""), "items[7].supplier"),
        (item(supplier="   "), "items[7].supplier"),
        (item(supplier="a\nb"), "items[7].supplier"),
        (item(supplier="Caf\u00e9\u00a0Nord"), "items[7].supplier"),  # a no-break space
        (item(supplier="x" * (MAX_SUPPLIER_CHARS + 1)), "items[7].supplier"),
        ({**item(), "supplier": 5}, "items[7].supplier"),  # type: ignore[dict-item]
        (item(currency="eur"), "items[7].currency"),
        (item(currency="EURO"), "items[7].currency"),
        ({**item(), "currency": None}, "items[7].currency"),  # type: ignore[dict-item]
        (item(total="1,5"), "items[7].total"),
        ({**item(), "total": 10}, "items[7].total"),  # type: ignore[dict-item]
        ({**item(), "total": 10.5}, "items[7].total"),  # type: ignore[dict-item]
    ],
)
def test_a_bad_item_fails_the_part_with_its_job_position(bad: JsonValue, path: str) -> None:
    with pytest.raises(PermanentError) as caught:
        part_totals(part_payload([item(), bad], offset=6))
    assert str(caught.value) == f"{ITEM_INVALID}: {path}"


def test_a_refusal_names_no_value() -> None:
    with pytest.raises(PermanentError) as caught:
        part_totals(part_payload([item(supplier="Secret Supplier", total="12x")]))
    assert "Secret" not in str(caught.value)
    assert "12x" not in str(caught.value)


def test_the_longest_supplier_name_is_accepted() -> None:
    name = "x" * MAX_SUPPLIER_CHARS
    assert part_totals(part_payload([item(supplier=name)])) == flat([item(supplier=name)])


# --- the combine step -------------------------------------------------------------------------


def combine_payload(keys: list[str], params: JsonValue = None) -> JsonValue:
    inputs: list[JsonValue] = list(keys)
    return {"inputs": inputs, "params": params}


def test_a_combine_step_returns_the_part_type_and_accepts_its_own() -> None:
    a = part_totals(part_payload([item("a", "EUR", "1.10"), item("b", "USD", "2")]))
    b = part_totals(part_payload([item("a", "EUR", "0.9"), item("c", "GBP", "5")], offset=2))
    once = combine_totals(combine_payload(["batch-0", "batch-1"]), [("batch-0", a), ("batch-1", b)])
    assert once == {
        "totals": {
            "a": {"EUR": {"invoices": 2, "total": "2.00"}},
            "b": {"USD": {"invoices": 1, "total": "2"}},
            "c": {"GBP": {"invoices": 1, "total": "5"}},
        }
    }
    again = combine_totals(combine_payload(["combine-01-0"]), [("combine-01-0", stored(once))])
    assert again == once


def test_a_combine_step_of_one_input_returns_its_totals() -> None:
    part = part_totals(part_payload(random_items(random.Random(3), 40)))
    assert combine_totals(combine_payload(["batch-0"]), [("batch-0", stored(part))]) == part


@pytest.mark.parametrize(
    "pairs",
    [
        [("batch-1", None), ("batch-0", None)],  # out of order
        [("batch-0", None)],  # one missing
        [("batch-0", None), ("batch-1", None), ("batch-2", None)],  # one extra
    ],
)
def test_a_combine_step_refuses_inputs_that_are_not_the_payloads(
    pairs: list[tuple[str, JsonValue]],
) -> None:
    part = part_totals(part_payload([item()]))
    with pytest.raises(PermanentError, match=f"{INPUT_INVALID}: inputs do not match"):
        combine_totals(combine_payload(["batch-0", "batch-1"]), [(key, part) for key, _ in pairs])


@pytest.mark.parametrize("key", ["Batch-0", "BATCH-0", " batch-0", "batch-0 ", "batch-00"])
def test_one_input_whose_key_differs_only_in_case_or_padding_is_refused(key: str) -> None:
    part = part_totals(part_payload([item()]))
    with pytest.raises(PermanentError, match=f"{INPUT_INVALID}: inputs do not match"):
        combine_totals(combine_payload(["batch-0"]), [(key, part)])


@pytest.mark.parametrize("payload", [None, {"inputs": ["batch-0"], "params": None}])
def test_a_combine_step_given_no_inputs_fails_permanently_first(payload: JsonValue) -> None:
    """``None`` is a wiring defect: a clear refusal, never a TypeError from iterating it."""
    with pytest.raises(PermanentError, match=f"{INPUT_INVALID}: a combine step was given no"):
        combine_totals(payload, None)


@pytest.mark.parametrize(
    "payload",
    [
        None,
        {"inputs": ["batch-0"]},
        {"inputs": [], "params": None},
        {"inputs": "batch-0", "params": None},
        {"inputs": ["batch-0"], "params": None, "offset": 0},
        {"inputs": ["batch-0"], "params": {"x": 1}},
    ],
)
def test_a_combine_step_refuses_another_payload(payload: JsonValue) -> None:
    with pytest.raises(PermanentError, match=PAYLOAD_INVALID):
        combine_totals(payload, [("batch-0", part_totals(part_payload([item()])))])


GOOD_GROUP: JsonValue = {"invoices": 1, "total": "1.00"}


@pytest.mark.parametrize(
    "value",
    [
        None,
        {},
        {"totals": {}, "extra": 1},
        {"totals": []},
        {"totals": {"a": {}}},
        {"totals": {"": {"EUR": GOOD_GROUP}}},
        {"totals": {"a": {"eur": GOOD_GROUP}}},
        {"totals": {"a": {"EUR": {"invoices": 0, "total": "1"}}}},
        {"totals": {"a": {"EUR": {"invoices": True, "total": "1"}}}},
        {"totals": {"a": {"EUR": {"invoices": 1, "total": 1}}}},
        {"totals": {"a": {"EUR": {"invoices": 1, "total": "-1"}}}},
        {"totals": {"a": {"EUR": {"invoices": 1, "total": "1.0000000"}}}},
        {"totals": {"a": {"EUR": {"invoices": 1}}}},
        {"totals": {"a": {"EUR": {"invoices": 1, "total": "1", "x": 0}}}},
        {"totals": {"a": {"EUR": {"invoices": 1, "total": "9" * 5000}}}},
    ],
)
def test_a_combine_input_that_is_not_a_result_fails_the_task(value: JsonValue) -> None:
    with pytest.raises(PermanentError, match=f"{INPUT_INVALID}: inputs\\[1\\]"):
        combine_totals(
            combine_payload(["batch-0", "batch-1"]),
            [("batch-0", part_totals(part_payload([item()]))), ("batch-1", value)],
        )


def test_an_empty_totals_object_is_a_result() -> None:
    assert read_result({"totals": {}}) == {}


def test_a_sum_may_pass_an_items_digit_bound() -> None:
    big = "9" * MAX_INTEGER_DIGITS
    part = part_totals(part_payload([item(total=big), item(total=big)]))
    assert read_result(stored(part))[("Brisk Paper", "EUR")].units == 2 * (
        10**MAX_INTEGER_DIGITS - 1
    )


# --- the merge is associative: R13 ------------------------------------------------------------


def test_merge_is_associative_and_commutative_on_random_totals() -> None:
    rng = random.Random(20261215)
    for _ in range(200):
        a, b, c = (item_totals(random_items(rng, rng.randrange(0, 12))) for _ in range(3))
        assert to_result(merge(merge(a, b), c)) == to_result(merge(a, merge(b, c)))
        assert to_result(merge(a, b)) == to_result(merge(b, a))
        assert to_result(fold([a, b, c])) == to_result(merge(a, merge(b, c)))


def random_tree_result(
    rng: random.Random, parts: list[tuple[str, JsonValue]], combine: Combine, name: str = "top"
) -> JsonValue:
    """The answer of a random tree over ``parts``, as one combine step at the top.

    The step's children are ``parts`` cut into a random number of contiguous groups. A
    group of one part may be that part itself; any other group is a subtree built the
    same way. So leaves sit at mixed depths, and a node may have one child.
    """
    count = rng.randint(1, len(parts))
    cuts = sorted(rng.sample(range(1, len(parts)), count - 1))
    children: list[tuple[str, JsonValue]] = []
    for index, (start, end) in enumerate(zip([0, *cuts], [*cuts, len(parts)], strict=True)):
        group = parts[start:end]
        if count == 1 or (len(group) == 1 and rng.random() < 0.5):
            children.extend(group)
        else:
            key = f"{name}.{index}"
            children.append((key, stored(random_tree_result(rng, group, combine, key))))
    keys: list[JsonValue] = [key for key, _ in children]
    return combine({"inputs": keys, "params": None}, children)


def part_results(items: list[JsonValue], batch: int) -> list[tuple[str, JsonValue]]:
    return [
        (f"batch-{index}", stored(part_totals(part_payload(items[start : start + batch], start))))
        for index, start in enumerate(range(0, len(items), batch))
    ]


def test_r13_a_random_tree_equals_the_flat_fold() -> None:
    rng = random.Random(1316)
    for _ in range(300):
        items = random_items(rng, rng.randint(1, 120))
        parts = part_results(items, rng.randint(1, 15))
        answer = random_tree_result(rng, parts, combine_totals)
        assert canonical(answer) == canonical(flat(items))
        assert canonical(answer) == canonical(to_result(fold(read_result(p) for _, p in parts)))


def run_plan(tasks: Sequence[TaskSpec], combine: Combine) -> JsonValue:
    """Run a staged plan as the engine would: stage by stage, inputs in payload order."""
    results: dict[str, JsonValue] = {}
    for task in sorted(tasks, key=lambda task: (task.stage or 0, task.task_key)):
        if task.stage == 0:
            results[task.task_key] = stored(part_totals(task.payload))
            continue
        assert isinstance(task.payload, dict)
        keys = task.payload["inputs"]
        assert isinstance(keys, list)
        inputs = [(key, results[key]) for key in keys if isinstance(key, str)]
        results[task.task_key] = stored(combine(task.payload, inputs))
    top = max(tasks, key=lambda task: task.stage or 0)
    return results[top.task_key]


def test_r13_every_planned_tree_equals_the_flat_fold() -> None:
    rng = random.Random(77)
    for _ in range(200):
        items = random_items(rng, rng.randint(1, 200))
        plan = plan_staged_job(
            items,
            batch_size=rng.randint(1, 20),
            fan_in=rng.randint(2, 9),
            max_attempts=3,
            params=rng.choice([None, {}]),
        )
        assert canonical(run_plan(plan, combine_totals)) == canonical(flat(items))


def test_r13_a_one_part_job_equals_the_flat_fold() -> None:
    rng = random.Random(1)
    items = random_items(rng, 30)
    plan = plan_staged_job(items, batch_size=100, fan_in=4, max_attempts=1, params=None)
    assert [task.stage for task in plan] == [0, 1]
    assert canonical(run_plan(plan, combine_totals)) == canonical(flat(items))
    one = [item()]
    plan = plan_staged_job(one, batch_size=1, fan_in=2, max_attempts=1, params=None)
    assert run_plan(plan, combine_totals) == flat(one)


def test_the_tree_checks_catch_a_combine_that_is_not_a_merge() -> None:
    """The R13 checks fail for a combine step that keeps only its last input."""

    def last_only(payload: JsonValue, inputs: Sequence[tuple[str, JsonValue]]) -> JsonValue:
        return inputs[-1][1]

    def sum_of_counts_only(
        payload: JsonValue, inputs: Sequence[tuple[str, JsonValue]]
    ) -> JsonValue:
        merged = fold(read_result(result) for _, result in inputs)
        return to_result({key: Total(t.invoices, t.units, 0) for key, t in merged.items()})

    rng = random.Random(5)
    items = random_items(rng, 60)
    plan = plan_staged_job(items, batch_size=7, fan_in=3, max_attempts=1, params=None)
    for broken in (last_only, sum_of_counts_only):
        assert canonical(run_plan(plan, broken)) != canonical(flat(items))
        parts = part_results(items, 7)
        assert canonical(random_tree_result(random.Random(9), parts, broken)) != canonical(
            flat(items)
        )


# --- size: result_bytes and N1 ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (None, "null"),
        (True, "true"),
        (-12, "-12"),
        ("a", '"a"'),
        ([], "[]"),
        ({}, "{}"),
        ([1, "x", None], '[1, "x", null]'),
        ({"bb": 1, "a": 2, "ab": 3}, '{"a": 2, "ab": 3, "bb": 1}'),
        ({"é": 1, "zz": 2}, '{"zz": 2, "é": 1}'),  # é is two bytes, as long as zz, and sorts last
        ('q"\\/', '"q\\"\\\\/"'),
        ("\b\f\n\r\t\x01\x1f", '"\\b\\f\\n\\r\\t\\u0001\\u001f"'),
        (
            {"totals": {"a": {"EUR": {"total": "1.00", "invoices": 2}}}},
            '{"totals": {"a": {"EUR": {"total": "1.00", "invoices": 2}}}}',
        ),
    ],
)
def test_result_bytes_measures_the_jsonb_rendering(value: JsonValue, text: str) -> None:
    assert result_bytes(value) == len(text.encode("utf-8"))


def test_jsonb_text_ignores_the_key_order_it_is_given() -> None:
    value: JsonValue = {"b": {"y": 1, "x": [2, "z"]}, "a": None}
    reordered: JsonValue = {"a": None, "b": {"x": [2, "z"], "y": 1}}
    assert jsonb_text(value) == jsonb_text(reordered) == '{"a": null, "b": {"x": [2, "z"], "y": 1}}'


def test_result_bytes_counts_utf8_bytes() -> None:
    assert result_bytes("Ëlan") == len('"Ëlan"'.encode())


def test_result_bytes_refuses_a_float() -> None:
    with pytest.raises(TypeError, match="float"):
        result_bytes({"x": 1.5})


def test_n1_a_merge_can_outgrow_a_bound_its_inputs_fit() -> None:
    """Each part fits the job's max_result_bytes; their merge does not.

    The worker measures the combine step's result against the bound before it
    completes the task, and fails it as ResultTooLarge (P1-5): the job fails late,
    after every part has run. So the bound must fit the final answer.
    """
    left = part_totals(part_payload([item(f"Supplier {n:02d}", "EUR", "1.00") for n in range(10)]))
    right = part_totals(
        part_payload([item(f"Supplier {n:02d}", "EUR", "1.00") for n in range(10, 20)], 10)
    )
    bound = max(result_bytes(left), result_bytes(right))
    merged = combine_totals(
        combine_payload(["batch-0", "batch-1"]), [("batch-0", left), ("batch-1", right)]
    )
    assert result_bytes(merged) > bound
    whole = flat([item(f"Supplier {n:02d}", "EUR", "1.00") for n in range(20)])
    assert result_bytes(merged) == result_bytes(whole)


def test_n1_a_merge_of_the_same_groups_does_not_grow_past_its_digits() -> None:
    """Merging the same suppliers adds counts and sums: the size grows by digits only."""
    part = part_totals(part_payload([item(f"S{n}", "EUR", "1.00") for n in range(10)]))
    merged = combine_totals(
        combine_payload(["batch-0", "batch-1"]), [("batch-0", part), ("batch-1", part)]
    )
    assert result_bytes(merged) == result_bytes(part)  # 1 -> 2 invoices, 1.00 -> 2.00


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
