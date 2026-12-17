"""The routing policy examples in ``docs/usage.md`` against the real loaders.

The section "Routing policy, caps and reporting" shows a tasks file, a policy, a fleet,
a fleet whose route is too slow, and a price file, each a ``json`` block under a
``<!-- routing-example: NAME -->`` marker. Each block must load through the loader
``orqestra job submit`` uses, the policy must pass the submission's own fleet check
against the fleet, and the slow fleet must be refused with exactly the error line the
page prints. The ``calls_per_task`` the prose states must be the tasks file's own. No
network and no database: only the files are checked, not the commands.
"""

import json
import re
from collections.abc import Mapping
from pathlib import Path

import pytest

from orqestra import cli
from orqestra.calls.route_policy import (
    PolicyError,
    parse_fleet_text,
    parse_policy_text,
    parse_prices_text,
)

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT / "docs" / "usage.md"
HEADING = "## Routing policy, caps and reporting"
NAMES = ("tasks", "policy", "fleet", "fleet-too-slow", "prices")
REFUSAL_PREFIX = "the fleet in --routes cannot serve the routing policy: "

_MARKED = re.compile(r"<!-- routing-example: ([a-z-]+) -->\n```json\n(.*?)^```$", re.M | re.S)
_FENCE = re.compile(r"^```(\S*)\n(.*?)^```$", re.M | re.S)
_CALLS = re.compile(r"`calls_per_task`, (\d+)")


def section(text: str) -> str:
    """The section's text, from its heading to the next ``## `` heading."""
    start = text.index(HEADING)
    rest = text[start + len(HEADING) :]
    end = rest.find("\n## ")
    return rest if end == -1 else rest[:end]


def examples(text: str) -> dict[str, str]:
    """Each marked ``json`` block by name; every ``json`` block must be marked, once."""
    found: dict[str, str] = {}
    for name, body in _MARKED.findall(text):
        assert name not in found, f"two blocks are marked {name}"
        found[name] = body
    blocks = [body for language, body in _FENCE.findall(text) if language == "json"]
    assert len(blocks) == len(found), "a json block has no routing-example marker"
    assert sorted(found) == sorted(NAMES), sorted(found)
    return found


def calls_per_task(tasks_text: str) -> int:
    """What ``job submit`` counts for the tasks file: its largest task's calls."""
    tasks = json.loads(tasks_text)
    return max(cli._task_calls(index, task["payload"]) for index, task in enumerate(tasks))


def problems(blocks: Mapping[str, str]) -> list[str]:
    """Everything wrong with the examples, empty if they hold together."""
    try:
        policy = parse_policy_text(blocks["policy"])
        fleet = parse_fleet_text(blocks["fleet"])
        slow = parse_fleet_text(blocks["fleet-too-slow"])
        prices = parse_prices_text(blocks["prices"])
    except PolicyError as exc:
        return [f"a block does not load: {exc}"]
    calls = calls_per_task(blocks["tasks"])
    refused = cli._fleet_refusals(policy, fleet, calls)
    found = [f"the fleet refuses the policy: {reason}" for reason in refused]
    if not cli._fleet_refusals(policy, slow, calls):
        found.append("the slow fleet is not refused")
    named = {route.route_id for route in policy.routes}
    found += [f"no price for {route_id}" for route_id in sorted(named - set(prices))]
    return found


@pytest.fixture(scope="module")
def text() -> str:
    return section(DOC.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def blocks(text: str) -> dict[str, str]:
    return examples(text)


def test_every_example_loads_and_the_policy_fits_the_fleet(blocks: dict[str, str]) -> None:
    assert problems(blocks) == []


def test_the_policy_example_is_the_documented_shape(blocks: dict[str, str]) -> None:
    policy = parse_policy_text(blocks["policy"])
    assert "escalate_on" not in json.loads(blocks["policy"])
    for route in policy.routes:
        assert route.max_calls_per_attempt is None or (
            route.max_calls_per_attempt <= policy.max_calls_per_attempt
        )


def test_the_stated_calls_per_task_is_the_tasks_files_own(
    text: str, blocks: dict[str, str]
) -> None:
    stated = _CALLS.findall(text)
    assert stated == [str(calls_per_task(blocks["tasks"]))]


def test_the_refusal_shown_is_exactly_what_the_check_returns(
    text: str, blocks: dict[str, str]
) -> None:
    policy = parse_policy_text(blocks["policy"])
    slow = parse_fleet_text(blocks["fleet-too-slow"])
    reasons = cli._fleet_refusals(policy, slow, calls_per_task(blocks["tasks"]))
    assert reasons == ["route_timeout_above_policy (route reader)"]
    line = json.dumps({"status": "error", "error": REFUSAL_PREFIX + "; ".join(reasons)})
    assert f"# {line}\n" in text


# --- an edit the checks above would notice ------------------------------------------------


def edited(blocks: Mapping[str, str], name: str, change: object) -> dict[str, str]:
    data = json.loads(blocks[name])
    change(data)  # type: ignore[operator]
    return {**blocks, name: json.dumps(data)}


def test_an_escalate_on_key_in_the_policy_is_noticed(blocks: dict[str, str]) -> None:
    broken = edited(blocks, "policy", lambda d: d.update(escalate_on=["needs_review"]))
    assert problems(broken) != []


def test_a_route_dropped_from_the_fleet_is_noticed(blocks: dict[str, str]) -> None:
    def drop(data: dict[str, object]) -> None:
        data["routes"] = {"other": {"provider": "double", "model": "m", "timeout_ms": 1000}}

    assert problems(edited(blocks, "fleet", drop)) != []


def test_a_task_needing_more_calls_than_the_route_cap_is_noticed(blocks: dict[str, str]) -> None:
    def more(data: list[dict[str, object]]) -> None:
        payload = data[0]["payload"]
        assert isinstance(payload, dict)
        line = {"line_id": "L2", "quantity": "1,0", "unit_amount": "2,0"}
        payload["items"][0]["lines"].append(line)

    assert problems(edited(blocks, "tasks", more)) != []


def test_an_unmarked_json_block_is_noticed(text: str) -> None:
    with pytest.raises(AssertionError, match="no routing-example marker"):
        examples(text + '\n```json\n{"version": 1}\n```\n')


def test_a_missing_example_is_noticed(text: str) -> None:
    without = text.replace("<!-- routing-example: prices -->\n", "", 1)
    with pytest.raises(AssertionError):
        examples(without)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
