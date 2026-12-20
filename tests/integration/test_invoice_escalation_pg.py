"""The invoice handler climbing a version 2 policy's ladder, against PostgreSQL (P2c-3a).

A real ``Worker`` with a usage sink reads the job's stored version 2 policy and runs the
real invoice handler on the offline mock (marked non-billable: no provider is reached
and nothing is paid). Rung 0's reply is unusable, so the item climbs to rung 1, whose
call is recorded with its rung, the call it escalated from and the trigger. With the
answer to the rung-1 intent's commit lost, the sink replays it to the one row, as it
does any call (DEC-057).
"""

from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg.rows import TupleRow

from orqestra.calls.escalation import LadderPolicy
from orqestra.calls.mock import MockProvider
from orqestra.calls.route_policy import RoutePolicy, RoutingPolicy
from orqestra.persistence.routing_policies import read_routing_policy
from orqestra.workloads.invoice.handler import JOB_KIND, invoice_verification_handler
from tests.integration.pg_proxy import PgProxy
from tests.integration.test_attempt_lifecycle import assert_invariants
from tests.integration.test_worker_routing_pg import (
    R2,
    TIMEOUTS,
    result_of,
    sink,
    submit_invoices,
)
from tests.integration.test_worker_runtime import (
    events,
    eventually,
    rows,
    running_worker,
    task_states,
)
from tests.unit.test_invoice_verify import ROUTE, TIMEOUT

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]

# Test values only (DEC-034): one call a route, inside the worker's timing as FITTING is.
LADDER = RoutingPolicy(
    (
        RoutePolicy("r1", 5, max_calls_per_attempt=1),
        RoutePolicy("r2", 5, max_calls_per_attempt=1),
    ),
    2,
    0,
    2,
    LadderPolicy(("r1", "r2")),
)
# Only a call with a rung sends the insert with 0010's columns, so this marks the rung-1 intent.
RUNG_INTENT = b"escalation_trigger\n)\nSELECT"


@pytest.fixture
def checked(db: Conn) -> Iterator[Conn]:
    yield db
    assert_invariants(db)


def ledger(db: Conn, task_id: Any) -> list[tuple[Any, ...]]:
    return rows(
        db,
        "SELECT c.call_seq, c.route_id, c.rung, c.escalated_from_seq, c.escalation_trigger, "
        "r.call_seq IS NOT NULL FROM provider_calls c JOIN attempts a ON a.id = c.attempt_id "
        "LEFT JOIN provider_call_results r ON r.attempt_id = c.attempt_id "
        "AND r.call_seq = c.call_seq WHERE a.task_id = %s ORDER BY c.call_seq",
        task_id,
    )


@pytest.mark.parametrize("lost", [None, True, False], ids=["plain", "committed", "rolled-back"])
def test_a_rung_1_escalation_is_recorded_and_replayed_after_a_lost_answer(
    schema_url: str, checked: Conn, caplog: pytest.LogCaptureFixture, lost: bool | None
) -> None:
    caplog.set_level("INFO", logger="orqestra.worker")
    task = submit_invoices(checked, 1, LADDER)
    job_id = rows(checked, "SELECT job_id FROM tasks WHERE id = %s", task.id)[0][0]
    assert read_routing_policy(checked, job_id) == LADDER
    reader, stronger = MockProvider(["five"]), MockProvider(["5"])
    usage = sink()
    handler = invoice_verification_handler(
        {"r1": reader, "r2": stronger},
        [ROUTE, R2],
        TIMEOUT,
        max_provider_calls_per_attempt=4,
        non_billable_routes=frozenset({"r1", "r2"}),
        recorder=usage.recorder,
    )
    with PgProxy(schema_url) as proxy:
        if lost is not None:
            proxy.drop_commit(RUNG_INTENT, committed=lost)
        with running_worker(
            proxy.url(schema_url),
            {JOB_KIND: handler},
            usage=usage,
            route_timeouts=TIMEOUTS,
        ) as probe:
            eventually(lambda: task_states(checked, [task]) == [("succeeded", 1)], "the job")
    assert probe.terminations == []
    assert proxy.drop_count == (0 if lost is None else 1)
    assert ("usage_write_ambiguous" in events(caplog)) is (lost is not None)
    (result,) = result_of(checked, task)["results"]
    assert (result["status"], result["routing"], result["rung"]) == (
        "verified",
        {"route_id": "r2"},
        1,
    )
    # One call per route, each made once, and one row each: rung 0 rung-less as today.
    assert (len(reader.requests), len(stronger.requests)) == (1, 1)
    assert ledger(checked, task.id) == [
        (0, "r1", None, None, None, True),
        (1, "r2", 1, 0, "reply_unusable", True),
    ]


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
