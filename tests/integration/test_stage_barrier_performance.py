"""How long the stage barrier's largest transactions take (DEC-080). Recorded, never asserted.

Performance-marked, so never in the PR lane. The figures go in DEC-080, with the
machine and the commit they were taken on.
"""

import secrets
import time
import uuid

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.domain.jobs import JobSubmission, JsonValue, TaskSpec
from orqestra.domain.stages import MAX_STAGE, MAX_STAGE_WIDTH
from orqestra.persistence.jobs import list_tasks, submit_job
from orqestra.persistence.lifecycle import start_attempt
from tests.integration.test_attempt_lifecycle import KIND, POLICY, SUCCESS, complete
from tests.integration.test_stage_barrier import PERMANENT

pytestmark = [pytest.mark.integration, pytest.mark.performance]

Conn = psycopg.Connection[TupleRow]


def tree(widths: list[int], fan_in: int) -> tuple[TaskSpec, ...]:
    """A staged plan with ``widths[s]`` tasks at stage s.

    Each stage groups the one below in order, ``fan_in`` at a time; a stage as wide as
    the one below gives each task a single input, so a plan can be deeper than
    ``plan_staged_job`` builds.
    """
    specs = [TaskSpec(f"part-{i:05d}", {"items": [i]}, 1, stage=0) for i in range(widths[0])]
    below = [s.task_key for s in specs]
    for stage, width in enumerate(widths[1:], start=1):
        per = 1 if width == len(below) else fan_in
        keys = [f"combine-{stage:02d}-{i:05d}" for i in range(width)]
        for i, key in enumerate(keys):
            inputs: list[JsonValue] = list(below[i * per : (i + 1) * per])
            specs.append(TaskSpec(key, {"inputs": inputs, "params": {}}, 1, stage=stage))
        below = keys
    return tuple(specs)


def submitted(db: Conn, plan: tuple[TaskSpec, ...], fan_in: int) -> list[list[uuid.UUID]]:
    job = submit_job(
        db,
        JobSubmission(
            KIND,
            plan,
            idempotency_key=f"perf-{secrets.token_hex(6)}",
            max_result_bytes=100,
            max_combine_input_bytes=100 * fan_in,
        ),
    ).job
    stages: list[list[uuid.UUID]] = []
    for task in sorted(list_tasks(db, job.id), key=lambda t: t.task_key):
        assert task.stage is not None
        while len(stages) <= task.stage:
            stages.append([])
        stages[task.stage].append(task.id)
    return stages


# A release or cascade finds blocked tasks through (job_id, task_key), so it reads every
# task of the job: each figure is taken with the largest stage 0 the planner allows at
# its fan_in (MAX_STAGE_WIDTH x fan_in parts), and printed with the job's size.
FAN_INS = [2, 8]


@pytest.mark.parametrize("fan_in", FAN_INS)
def test_one_release_of_a_full_width_stage(db: Conn, fan_in: int) -> None:
    db.execute("SET statement_timeout = 0")
    widths = [MAX_STAGE_WIDTH * fan_in, MAX_STAGE_WIDTH]
    while widths[-1] > 1:
        widths.append((widths[-1] + fan_in - 1) // fan_in)
    stages = submitted(db, tree(widths, fan_in), fan_in)
    for task_id in stages[0][:-1]:
        complete(db, start_attempt(db, task_id, "w", policy=POLICY), SUCCESS)
    last = start_attempt(db, stages[0][-1], "w", policy=POLICY)
    started = time.monotonic()
    complete(db, last, SUCCESS)
    took = time.monotonic() - started
    row = db.execute(
        "SELECT count(*) FROM tasks WHERE id = ANY(%s) AND state = 'queued'", (stages[1],)
    ).fetchone()
    assert row == (MAX_STAGE_WIDTH,)
    size = sum(len(s) for s in stages)
    print(
        f"\nfan_in {fan_in}, a job of {size} tasks: the completion releasing "
        f"{MAX_STAGE_WIDTH} tasks took {took * 1000:.0f} ms"
    )


@pytest.mark.parametrize("fan_in", FAN_INS)
def test_one_cascade_over_a_fifteen_stage_plan(db: Conn, fan_in: int) -> None:
    db.execute("SET statement_timeout = 0")
    widths = [MAX_STAGE_WIDTH * fan_in, MAX_STAGE_WIDTH]
    while len(widths) <= MAX_STAGE:
        widths.append(max(1, (widths[-1] + fan_in - 1) // fan_in))
    stages = submitted(db, tree(widths, fan_in), fan_in)
    above = sum(len(s) for s in stages[1:])
    failing = start_attempt(db, stages[0][0], "w", policy=POLICY)
    started = time.monotonic()
    complete(db, failing, PERMANENT)
    took = time.monotonic() - started
    row = db.execute(
        "SELECT count(*) FROM tasks t JOIN tasks f ON f.job_id = t.job_id "
        "WHERE f.id = %s AND t.stage > 0 AND t.state = 'cancelled'",
        (stages[0][0],),
    ).fetchone()
    assert row == (above,)
    size = sum(len(s) for s in stages)
    print(
        f"\nfan_in {fan_in}, a job of {size} tasks: the failure cancelling {above} tasks "
        f"over {MAX_STAGE} stages took {took * 1000:.0f} ms"
    )


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
