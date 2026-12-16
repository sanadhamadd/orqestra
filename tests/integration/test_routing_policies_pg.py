"""The stored routing policy (migration 0008, ``persistence/routing_policies``) on PostgreSQL.

Writes go through ``insert_routing_policy`` on a test transaction's cursor, as
``submit_job`` will call it (P2-5). The table is append-only and refers to its job.
"""

import uuid

import psycopg
import pytest
from psycopg import errors
from psycopg.rows import TupleRow, tuple_row

from orqestra.calls.route_policy import (
    RoutePolicy,
    RoutingPolicy,
    canonical_policy_text,
    parse_policy,
    policy_document,
    policy_sha256,
)
from orqestra.domain.jobs import JobSubmission, TaskSpec
from orqestra.persistence.jobs import submit_job
from orqestra.persistence.routing_policies import (
    insert_routing_policy,
    read_routing_policy,
    same_stored_policy,
)

pytestmark = pytest.mark.integration

Conn = psycopg.Connection[TupleRow]
KIND = "routing-policy"

POLICY = parse_policy(
    {
        "version": 1,
        "routes": [
            {"route_id": "reader", "max_calls_per_attempt": 60, "timeout_s": 20},
            {"route_id": "hard_reader", "max_calls_per_attempt": 10, "timeout_s": 40},
        ],
        "max_calls_per_attempt": 60,
        "retries_per_call": 3,
    }
)
OTHER = RoutingPolicy((RoutePolicy("reader", 20),), 5, 0)


def new_job(db: Conn) -> uuid.UUID:
    return submit_job(db, JobSubmission(KIND, (TaskSpec("t0", {}, 3),))).job.id


def store(db: Conn, job_id: uuid.UUID, policy: RoutingPolicy) -> None:
    with db.transaction(), db.cursor(row_factory=tuple_row) as cur:
        insert_routing_policy(cur, job_id, policy)


def same(db: Conn, job_id: uuid.UUID, policy: RoutingPolicy | None) -> bool:
    with db.transaction(), db.cursor(row_factory=tuple_row) as cur:
        return same_stored_policy(cur, job_id, policy)


def count(db: Conn) -> int:
    row = db.execute("SELECT count(*) FROM job_routing_policies").fetchone()
    assert row is not None
    return int(row[0])


def test_a_policy_round_trips_as_its_canonical_document(db: Conn) -> None:
    job_id = new_job(db)
    assert read_routing_policy(db, job_id) is None
    store(db, job_id, POLICY)
    read = read_routing_policy(db, job_id)
    assert read == POLICY
    assert read is not None
    # jsonb re-renders what it stores, so the stored text is never compared: the
    # document is equal as jsonb, and the label is the hash of the read policy.
    row = db.execute(
        "SELECT policy = %s::jsonb, policy_sha256, recorded_at IS NOT NULL "
        "FROM job_routing_policies WHERE job_id = %s",
        (canonical_policy_text(POLICY), job_id),
    ).fetchone()
    assert row == (True, policy_sha256(read), True)


def test_a_stored_label_that_does_not_match_is_refused_on_read(db: Conn) -> None:
    job_id = new_job(db)
    wrong = policy_sha256(OTHER)
    db.execute(
        "INSERT INTO job_routing_policies (job_id, policy, policy_sha256) "
        "VALUES (%s, %s::jsonb, %s)",
        (job_id, canonical_policy_text(POLICY), wrong),
    )
    with pytest.raises(ValueError, match="does not match its hash") as raised:
        read_routing_policy(db, job_id)
    message = str(raised.value)
    assert str(job_id) in message
    for value in (wrong, policy_sha256(POLICY), "reader", "hard_reader"):
        assert value not in message


def test_comparison_is_by_jsonb_equality(db: Conn) -> None:
    with_policy, without = new_job(db), new_job(db)
    store(db, with_policy, POLICY)
    assert same(db, with_policy, POLICY)
    assert same(db, with_policy, parse_policy(policy_document(POLICY)))
    assert not same(db, with_policy, OTHER)
    assert not same(db, with_policy, None)  # absent on one side
    assert same(db, without, None)
    assert not same(db, without, POLICY)


def test_a_second_policy_for_one_job_is_refused(db: Conn) -> None:
    job_id = new_job(db)
    store(db, job_id, POLICY)
    with pytest.raises(errors.UniqueViolation) as raised:
        store(db, job_id, OTHER)
    assert raised.value.diag.constraint_name == "job_routing_policies_pkey"
    assert read_routing_policy(db, job_id) == POLICY


def test_a_policy_without_its_job_is_refused(db: Conn) -> None:
    with pytest.raises(errors.ForeignKeyViolation) as raised:
        store(db, uuid.uuid4(), POLICY)
    assert raised.value.diag.constraint_name == "job_routing_policies_job_fk"
    assert count(db) == 0


def test_a_job_with_a_policy_cannot_be_deleted(db: Conn) -> None:
    job_id = uuid.uuid4()  # a job with no tasks, so only the policy refers to it
    db.execute("INSERT INTO jobs (id, kind) VALUES (%s, %s)", (job_id, KIND))
    store(db, job_id, POLICY)
    with pytest.raises(errors.ForeignKeyViolation) as raised:
        db.execute("DELETE FROM jobs WHERE id = %s", (job_id,))
    assert raised.value.diag.constraint_name == "job_routing_policies_job_fk"


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE job_routing_policies SET policy_sha256 = repeat('0', 64) WHERE job_id = %s",
        "UPDATE job_routing_policies SET policy = '{}' WHERE job_id = %s",
        "DELETE FROM job_routing_policies WHERE job_id = %s",
    ],
)
def test_a_stored_policy_never_changes(db: Conn, statement: str) -> None:
    job_id = new_job(db)
    store(db, job_id, POLICY)
    with pytest.raises(errors.CheckViolation) as raised:
        db.execute(statement, (job_id,))
    assert raised.value.diag.constraint_name == "job_routing_policies_immutable"
    assert read_routing_policy(db, job_id) == POLICY


def test_the_table_cannot_be_truncated(db: Conn) -> None:
    store(db, new_job(db), POLICY)
    with pytest.raises(errors.CheckViolation) as raised:
        db.execute("TRUNCATE job_routing_policies")
    assert raised.value.diag.constraint_name == "job_routing_policies_immutable"
    assert count(db) == 1


@pytest.mark.parametrize(
    ("policy", "sha", "constraint"),
    [
        ("[]", "0" * 64, "job_routing_policies_policy_object"),
        ("{}", "0" * 63, "job_routing_policies_policy_sha256_shape"),
        ("{}", "A" * 64, "job_routing_policies_policy_sha256_shape"),
        ("{}", "g" * 64, "job_routing_policies_policy_sha256_shape"),
    ],
)
def test_the_columns_are_checked(db: Conn, policy: str, sha: str, constraint: str) -> None:
    job_id = new_job(db)
    with pytest.raises(errors.CheckViolation) as raised:
        db.execute(
            "INSERT INTO job_routing_policies (job_id, policy, policy_sha256) "
            "VALUES (%s, %s::jsonb, %s)",
            (job_id, policy, sha),
        )
    assert raised.value.diag.constraint_name == constraint


def test_the_insert_joins_the_callers_transaction(db: Conn) -> None:
    job_id = new_job(db)
    with pytest.raises(RuntimeError, match="injected"), db.transaction():  # noqa: PT012
        with db.cursor(row_factory=tuple_row) as cur:
            insert_routing_policy(cur, job_id, POLICY)
        msg = "injected"
        raise RuntimeError(msg)
    assert read_routing_policy(db, job_id) is None
    assert count(db) == 0


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
