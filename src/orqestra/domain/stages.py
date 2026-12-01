"""The stage planner: a job's items as parts, then combine stages up to one task (DEC-077).

A pure function, no I/O. ``plan_staged_job`` builds on ``partition`` (DEC-052):

- **Stage 0, the parts:** one task per ``partition`` batch, with the same key
  (``batch-<index>``), offset and items, and the payload
  ``{"offset": ..., "items": [...], "params": params}``.
- **Stage k >= 1, the combine tasks:** stage k-1's tasks, in order, ``fan_in`` at a
  time, each group one task keyed ``combine-<stage>-<index>`` with the payload
  ``{"inputs": [the group's task keys, in order], "params": params}``.
- **The top:** it stops at the first stage with a single task. There is always at
  least one combine stage, so a job with one part still gets ``combine-01-0`` with that
  one input, and the job's answer always comes from the combine handler.

Keys sort in plan order by code point (DEC-027): the stage is zero-padded to two
digits and the index to the width of its stage's last index, and every ``batch-``
key sorts before every ``combine-`` key. The tasks are returned in plan order (stage,
then index), and the same arguments always give equal tasks, so a submission built
from them replays idempotently (DEC-025).

``params`` is placed in every payload as given: like any payload, it is not copied,
so treat it as read-only (DEC-026). The database judges whether it is JSON.

A plan is refused before any combine task is built: ``TypeError`` for a ``fan_in`` that is
not an ``int`` (``bool`` included); ``ValueError`` for a ``fan_in`` below 2, a top
stage above ``MAX_STAGE``, or a combine stage wider than ``MAX_STAGE_WIDTH``. The
item and ``batch_size`` refusals are ``partition``'s own.
"""

from collections.abc import Sequence

from orqestra.domain.jobs import JsonValue, TaskSpec
from orqestra.domain.partitioning import partition

MAX_STAGE = 15
"""The highest stage number a plan may reach (stage 0 is the parts).

At the provisional ``MAX_STAGE_WIDTH`` of 1,000 and a ``fan_in`` of at least 2, an
accepted plan has at most 11 combine stages, so this bound refuses nothing the width
bound would not; it binds only if the width is raised.
"""

MAX_STAGE_WIDTH = 1000
"""Provisional: the most tasks a combine stage may have.

One transaction releases a whole stage, so its width bounds that transaction. The
value is not measured yet; the staged-job measurements decide it.
"""

PART_PREFIX = "batch"
COMBINE_PREFIX = "combine"


def plan_staged_job(
    items: Sequence[JsonValue],
    *,
    batch_size: int,
    fan_in: int,
    max_attempts: int,
    params: JsonValue,
) -> tuple[TaskSpec, ...]:
    """Plan ``items`` as parts of ``batch_size`` and combine stages of ``fan_in``.

    See the module docstring for the tasks, their keys and payloads, and the
    refusals.
    """
    _check_fan_in(fan_in)
    parts = partition(items, batch_size=batch_size, max_attempts=max_attempts)
    widths = stage_widths(len(parts), fan_in)
    planned = [
        TaskSpec(part.task_key, _with_params(part.payload, params), max_attempts, stage=0)
        for part in parts
    ]
    below = [part.task_key for part in parts]
    for stage, width in enumerate(widths, start=1):
        digits = len(str(width - 1))
        keys = [f"{COMBINE_PREFIX}-{stage:02d}-{index:0{digits}d}" for index in range(width)]
        for index, key in enumerate(keys):
            inputs: list[JsonValue] = list(below[index * fan_in : (index + 1) * fan_in])
            payload: JsonValue = {"inputs": inputs, "params": params}
            planned.append(TaskSpec(key, payload, max_attempts, stage=stage))
        below = keys
    return tuple(planned)


def stage_widths(parts: int, fan_in: int) -> tuple[int, ...]:
    """The number of tasks in each combine stage, from stage 1 to the single top task.

    Arithmetic only, so a plan is refused before any combine task is built:
    ``ValueError`` for fewer than one part, or when the top stage would be
    above ``MAX_STAGE`` or a combine stage wider than ``MAX_STAGE_WIDTH``.
    """
    _check_fan_in(fan_in)
    if isinstance(parts, bool) or not isinstance(parts, int) or parts < 1:
        msg = f"a plan needs at least one part, got {parts!r}"
        raise ValueError(msg)
    widths = [-(-parts // fan_in)]  # ceil: at least one combine stage, even for one part
    while widths[-1] > 1 and len(widths) <= MAX_STAGE:  # bounded, whatever fan_in is
        widths.append(-(-widths[-1] // fan_in))
    if len(widths) > MAX_STAGE:
        msg = (
            f"{parts} parts at fan_in {fan_in} need more than {MAX_STAGE} combine stages; "
            f"the most is {MAX_STAGE}"
        )
        raise ValueError(msg)
    if widths[0] > MAX_STAGE_WIDTH:
        msg = (
            f"{parts} parts at fan_in {fan_in} make a combine stage of {widths[0]} tasks; "
            f"the most is {MAX_STAGE_WIDTH}"
        )
        raise ValueError(msg)
    return tuple(widths)


def _with_params(payload: JsonValue, params: JsonValue) -> JsonValue:
    if not isinstance(payload, dict):  # pragma: no cover - partition always builds a dict
        msg = "a part's payload must be partition()'s envelope"
        raise TypeError(msg)
    return {**payload, "params": params}


def _check_fan_in(fan_in: object) -> None:
    if isinstance(fan_in, bool) or not isinstance(fan_in, int):
        msg = f"fan_in must be an integer, got {type(fan_in).__name__}"
        raise TypeError(msg)
    if fan_in < 2:
        msg = f"fan_in must be at least 2, got {fan_in}"
        raise ValueError(msg)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
