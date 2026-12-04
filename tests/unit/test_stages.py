"""The stage planner (DEC-077): pure, so every case runs without a database."""

import ast
import itertools
import math
from pathlib import Path
from typing import Any, cast

import pytest

from orqestra.domain import stages
from orqestra.domain.jobs import JobSubmission, JsonValue, TaskSpec
from orqestra.domain.partitioning import partition
from orqestra.domain.stages import MAX_STAGE, MAX_STAGE_WIDTH, plan_staged_job, stage_widths

pytestmark = pytest.mark.unit

PARAMS: JsonValue = {"currency": "EUR", "group_by": ["supplier"]}


def by_stage(tasks: tuple[TaskSpec, ...]) -> list[list[TaskSpec]]:
    """The plan's tasks grouped by stage, checking they come out stage by stage."""
    found: list[list[TaskSpec]] = []
    for task in tasks:
        assert task.stage is not None
        if task.stage == len(found):
            found.append([])
        assert task.stage == len(found) - 1, "tasks must come out in stage order"
        found[-1].append(task)
    return found


def payload(task: TaskSpec) -> dict[str, Any]:
    assert isinstance(task.payload, dict)
    return cast(dict[str, Any], task.payload)


def test_every_plan_is_a_tree_over_partition_s_parts() -> None:
    # Every item count from 1 to 300, fan_in 2 to 9, and three batch sizes.
    for n in range(1, 301):
        items: list[JsonValue] = [i % 11 for i in range(n)]  # repeats kept
        for size in (1, 7, 25):
            parts = partition(items, batch_size=size, max_attempts=4)
            for fan_in in range(2, 10):
                plan = plan_staged_job(
                    items, batch_size=size, fan_in=fan_in, max_attempts=4, params=PARAMS
                )
                assert plan == plan_staged_job(
                    items, batch_size=size, fan_in=fan_in, max_attempts=4, params=PARAMS
                )
                levels = by_stage(plan)
                # Stage 0 is partition() with params added (F6).
                assert [t.task_key for t in levels[0]] == [p.task_key for p in parts]
                assert [payload(t) for t in levels[0]] == [
                    {**payload(p), "params": PARAMS} for p in parts
                ]
                # At least one combine stage, and exactly one task at the top.
                assert len(levels) >= 2
                assert len(levels[-1]) == 1
                assert [len(level) for level in levels[1:]] == list(
                    stage_widths(len(parts), fan_in)
                )
                for below, level in itertools.pairwise(levels):
                    assert len(level) == math.ceil(len(below) / fan_in)
                    inputs = [payload(t)["inputs"] for t in level]
                    # Every task below is an input of exactly one task, in order, fan_in at a time.
                    assert [key for group in inputs for key in group] == [t.task_key for t in below]
                    assert all(1 <= len(group) <= fan_in for group in inputs)
                    assert all(len(group) == fan_in for group in inputs[:-1])
                    assert all(set(payload(t)) == {"inputs", "params"} for t in level)
                assert all(payload(t)["params"] == PARAMS for t in plan)
                keys = [t.task_key for t in plan]
                assert len(set(keys)) == len(keys)
                assert sorted(keys) == keys  # code-point order is plan order (DEC-027)
                assert {t.max_attempts for t in plan} == {4}


def test_a_one_part_job_still_has_one_combine_task() -> None:
    plan = plan_staged_job([1, 2, 3], batch_size=10, fan_in=4, max_attempts=3, params=None)
    assert plan == (
        TaskSpec("batch-0", {"offset": 0, "items": [1, 2, 3], "params": None}, 3, stage=0),
        TaskSpec("combine-01-0", {"inputs": ["batch-0"], "params": None}, 3, stage=1),
    )


def test_exact_values_for_ten_parts_at_fan_in_three() -> None:
    items: list[JsonValue] = list(range(10))
    plan = plan_staged_job(items, batch_size=1, fan_in=3, max_attempts=2, params={"p": 1})
    combine = [(t.task_key, t.stage, payload(t)["inputs"]) for t in plan if t.stage]
    assert combine == [
        ("combine-01-0", 1, ["batch-0", "batch-1", "batch-2"]),
        ("combine-01-1", 1, ["batch-3", "batch-4", "batch-5"]),
        ("combine-01-2", 1, ["batch-6", "batch-7", "batch-8"]),
        ("combine-01-3", 1, ["batch-9"]),
        ("combine-02-0", 2, ["combine-01-0", "combine-01-1", "combine-01-2"]),
        ("combine-02-1", 2, ["combine-01-3"]),
        ("combine-03-0", 3, ["combine-02-0", "combine-02-1"]),
    ]
    assert [t.task_key for t in plan[:10]] == [f"batch-{i}" for i in range(10)]
    assert all(t.stage == 0 for t in plan[:10])


def test_keys_pad_the_stage_so_stage_ten_sorts_after_stage_nine() -> None:
    items: list[JsonValue] = list(range(2**10))  # 1,024 parts at fan_in 2: ten combine stages
    plan = plan_staged_job(items, batch_size=2, fan_in=2, max_attempts=1, params=None)
    levels = by_stage(plan)
    assert len(levels) == 1 + 9  # 512 parts: stages 1 to 9 (256, 128, ..., 1)
    deeper = plan_staged_job(items, batch_size=1, fan_in=2, max_attempts=1, params=None)
    top = deeper[-1]
    assert (top.task_key, top.stage) == ("combine-10-0", 10)
    keys = [t.task_key for t in deeper]
    assert sorted(keys) == keys
    assert by_stage(deeper)[1][0].task_key == "combine-01-000"  # 512 tasks: three digits
    assert by_stage(deeper)[9][0].task_key == "combine-09-0"


def test_the_bounds_are_inclusive() -> None:
    assert stage_widths(MAX_STAGE_WIDTH * 2, 2)[0] == MAX_STAGE_WIDTH  # exactly the width bound
    assert stage_widths(1, 2) == (1,)
    # Exactly MAX_STAGE stages passes the depth check: what refuses it is its width.
    with pytest.raises(ValueError, match=f"combine stage of {2 ** (MAX_STAGE - 1)} tasks"):
        stage_widths(2**MAX_STAGE, 2)


def test_a_stage_wider_than_the_bound_is_refused() -> None:
    items: list[JsonValue] = list(range(MAX_STAGE_WIDTH * 2 + 1))
    with pytest.raises(ValueError, match=f"combine stage of {MAX_STAGE_WIDTH + 1} tasks"):
        plan_staged_job(items, batch_size=1, fan_in=2, max_attempts=1, params=None)
    accepted = plan_staged_job(items[:-1], batch_size=1, fan_in=2, max_attempts=1, params=None)
    assert len(by_stage(accepted)[1]) == MAX_STAGE_WIDTH


def test_a_plan_deeper_than_the_last_stage_is_refused_before_its_width() -> None:
    items: list[JsonValue] = [0] * 2**MAX_STAGE
    items.append(1)  # one part too many for 15 stages at fan_in 2
    with pytest.raises(ValueError, match=f"need more than {MAX_STAGE} combine stages"):
        plan_staged_job(items, batch_size=1, fan_in=2, max_attempts=1, params=None)
    with pytest.raises(ValueError, match="combine stages"):
        stage_widths(2**MAX_STAGE + 1, 2)


@pytest.mark.parametrize(
    ("fan_in", "error"),
    [
        (1, ValueError),
        (0, ValueError),
        (-1, ValueError),
        (True, TypeError),
        (False, TypeError),
        (2.0, TypeError),
        ("2", TypeError),
        (None, TypeError),
    ],
)
def test_a_bad_fan_in_is_refused(fan_in: Any, error: type[Exception]) -> None:
    expected = "fan_in must be at least 2" if error is ValueError else "fan_in must be an integer"
    with pytest.raises(error, match=expected):
        plan_staged_job([1, 2], batch_size=1, fan_in=fan_in, max_attempts=1, params=None)


@pytest.mark.parametrize(
    ("items", "batch_size", "error", "match"),
    [
        ([], 1, ValueError, "no items"),
        ("ab", 1, TypeError, "sequence"),
        ([1], 0, ValueError, "batch_size"),
        ([1], True, TypeError, "batch_size"),
    ],
)
def test_partition_s_refusals_pass_through(
    items: Any, batch_size: Any, error: type[Exception], match: str
) -> None:
    with pytest.raises(error, match=match):
        plan_staged_job(items, batch_size=batch_size, fan_in=2, max_attempts=1, params=None)


def test_a_plan_is_a_valid_submission_and_leaves_its_inputs_unchanged() -> None:
    items: list[JsonValue] = [{"n": i} for i in range(9)]
    params: JsonValue = {"k": [1, 2]}
    before = (repr(items), repr(params))
    plan = plan_staged_job(items, batch_size=2, fan_in=2, max_attempts=3, params=params)
    assert (repr(items), repr(params)) == before
    submission = JobSubmission("kind", plan, max_result_bytes=1, max_combine_input_bytes=2)
    assert len(submission.tasks) == len(plan)
    assert plan == plan_staged_job(
        tuple(items), batch_size=2, fan_in=2, max_attempts=3, params=params
    )


def test_the_planner_imports_only_the_standard_library_and_the_domain() -> None:
    tree = ast.parse(Path(stages.__file__).read_text(encoding="utf-8"))
    imported = {
        node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
    } | {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    assert imported == {"collections.abc", "orqestra.domain.jobs", "orqestra.domain.partitioning"}


@pytest.mark.parametrize("parts", [0, -1, True])
def test_stage_widths_needs_at_least_one_part(parts: Any) -> None:
    with pytest.raises(ValueError, match="at least one part"):
        stage_widths(parts, 2)


def test_the_bounds_are_the_planned_values() -> None:
    assert (MAX_STAGE, MAX_STAGE_WIDTH) == (15, 1000)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
