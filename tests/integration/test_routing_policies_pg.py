"""The stored routing policy (migration 0008, ``persistence/routing_policies``) on PostgreSQL.

Writes go through ``insert_routing_policy`` on a test transaction's cursor, as
``submit_job`` will call it (P2-5). The table is append-only and refers to its job.
"""

import uuid

import psycopg
import pytest
from psycopg import errors
from psycopg.rows import TupleRow, tuple_row

from orqestra.calls.escalation import LadderPolicy
from orqestra.calls.route_policy import (
    RoutePolicy,
    RoutingPolicy,
    canonical_policy_text,
    parse_policy,
    policy_document,
    policy_sha256,
)
from orqestra.domain.jobs import JobSubmission, TaskSpec
from orqestra.domain.stages import plan_staged_job
from orqestra.persistence import jobs
from orqestra.persistence.jobs import IdempotencyConflictError, list_tasks, submit_job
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


# --- submit_job stores the policy with its job (P2-5) -------------------------------------


def with_policy(
    policy: RoutingPolicy | None, key: str | None = "with-policy", keys: tuple[str, ...] = ("t0",)
) -> JobSubmission:
    return JobSubmission(
        KIND, tuple(TaskSpec(k, {}, 3) for k in keys), idempotency_key=key, routing_policy=policy
    )


def jobs_with_key(db: Conn, key: str) -> int:
    row = db.execute("SELECT count(*) FROM jobs WHERE idempotency_key = %s", (key,)).fetchone()
    assert row is not None
    return int(row[0])


def test_submit_job_stores_the_policy_in_the_jobs_transaction(db: Conn) -> None:
    job = submit_job(db, with_policy(POLICY)).job
    assert read_routing_policy(db, job.id) == POLICY
    assert same(db, job.id, POLICY)
    assert count(db) == 1


def test_a_job_without_a_policy_stores_no_row(db: Conn) -> None:
    job = submit_job(db, with_policy(None)).job
    assert read_routing_policy(db, job.id) is None
    assert count(db) == 0


def test_the_same_policy_replays_the_same_job(db: Conn) -> None:
    first = submit_job(db, with_policy(POLICY))
    again = submit_job(db, with_policy(parse_policy(policy_document(POLICY))))
    assert (again.job, again.created) == (first.job, False)
    assert count(db) == 1


@pytest.mark.parametrize(
    ("stored", "sent"),
    [(POLICY, OTHER), (POLICY, None), (None, POLICY)],
    ids=["another-policy", "stored-only", "sent-only"],
)
def test_a_replay_with_another_policy_conflicts_and_stores_nothing(
    db: Conn, stored: RoutingPolicy | None, sent: RoutingPolicy | None
) -> None:
    first = submit_job(db, with_policy(stored)).job
    with pytest.raises(IdempotencyConflictError) as conflict:
        submit_job(db, with_policy(sent))
    assert conflict.value.job_id == first.id
    assert jobs_with_key(db, "with-policy") == 1
    assert count(db) == (0 if stored is None else 1)
    assert read_routing_policy(db, first.id) == stored


def test_a_fault_after_the_policy_insert_rolls_back_the_job_and_its_policy(
    db: Conn, monkeypatch: pytest.MonkeyPatch
) -> None:
    def insert_then_fail(cur: object, job_id: uuid.UUID, policy: RoutingPolicy) -> None:
        insert_routing_policy(cur, job_id, policy)  # type: ignore[arg-type]
        msg = "injected after the policy insert"
        raise RuntimeError(msg)

    monkeypatch.setattr(jobs, "insert_routing_policy", insert_then_fail)
    with pytest.raises(RuntimeError, match="injected"):
        submit_job(db, with_policy(POLICY, keys=("a", "b")))
    assert jobs_with_key(db, "with-policy") == 0
    row = db.execute("SELECT count(*) FROM tasks").fetchone()
    assert row == (0,)
    assert count(db) == 0
    assert db.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


def test_a_staged_job_carries_its_policy_and_the_two_do_not_interact(db: Conn) -> None:
    plan = plan_staged_job(
        [{"n": i} for i in range(8)], batch_size=2, fan_in=2, max_attempts=3, params={}
    )

    def staged(key: str, policy: RoutingPolicy | None) -> JobSubmission:
        return JobSubmission(
            KIND,
            plan,
            idempotency_key=key,
            max_result_bytes=100,
            max_combine_input_bytes=200,
            routing_policy=policy,
        )

    with_it = submit_job(db, staged("staged-policy", POLICY)).job
    without = submit_job(db, staged("staged-plain", None)).job
    assert read_routing_policy(db, with_it.id) == POLICY
    assert read_routing_policy(db, without.id) is None

    def stage_rows(job_id: uuid.UUID) -> list[tuple[object, ...]]:
        return db.execute(
            "SELECT stage, task_count, succeeded, finished, released_at FROM job_stages "
            "WHERE job_id = %s ORDER BY stage",
            (job_id,),
        ).fetchall()

    def bounds(job_id: uuid.UUID) -> object:
        return db.execute(
            "SELECT max_result_bytes, max_combine_input_bytes FROM staged_jobs WHERE job_id = %s",
            (job_id,),
        ).fetchone()

    def shape(job_id: uuid.UUID) -> list[tuple[object, ...]]:
        return [(t.task_key, t.stage, t.state, t.payload) for t in list_tasks(db, job_id)]

    assert stage_rows(with_it.id) == stage_rows(without.id)
    assert len(stage_rows(with_it.id)) > 1
    assert bounds(with_it.id) == bounds(without.id) == (100, 200)
    assert shape(with_it.id) == shape(without.id)
    again = submit_job(db, staged("staged-policy", POLICY))
    assert (again.job, again.created) == (with_it, False)
    with pytest.raises(IdempotencyConflictError):
        submit_job(db, staged("staged-policy", None))
    assert count(db) == 1


# --- Version 2 is not stored until the engine runs ladders (P2c-1, until P2c-3a) ------------

LADDER = RoutingPolicy(
    (RoutePolicy("reader", 20, 60), RoutePolicy("hard_reader", 40, 10)),
    70,
    3,
    2,
    LadderPolicy(("reader", "hard_reader"), retries_per_call=3),
)


def jobs_count(db: Conn) -> int:
    row = db.execute("SELECT count(*) FROM jobs").fetchone()
    assert row is not None
    return int(row[0])


def test_a_ladder_policy_is_refused_at_the_store_and_nothing_is_written(db: Conn) -> None:
    job_id = new_job(db)
    with pytest.raises(ValueError, match="only a version 1 routing policy") as caught:
        store(db, job_id, LADDER)
    assert str(caught.value) == f"job {job_id}: only a version 1 routing policy can be stored"
    assert "reader" not in str(caught.value)  # the job's id only, never the policy
    assert count(db) == 0
    assert read_routing_policy(db, job_id) is None


def tasks_count(db: Conn) -> int:
    row = db.execute("SELECT count(*) FROM tasks").fetchone()
    assert row is not None
    return int(row[0])


def test_a_job_submitted_with_a_ladder_policy_is_not_stored_at_all(db: Conn) -> None:
    before = (jobs_count(db), tasks_count(db))
    with pytest.raises(ValueError, match="only a version 1 routing policy") as caught:
        submit_job(db, with_policy(LADDER, key="ladder", keys=("t0", "t1")))
    assert "reader" not in str(caught.value)  # ids only
    assert jobs_with_key(db, "ladder") == 0  # the job's own transaction rolled back
    assert (jobs_count(db), tasks_count(db)) == before
    assert count(db) == 0
    # A replay of a stored version 1 job with the ladder is a conflict, and writes nothing.
    submit_job(db, with_policy(POLICY, key="replayed"))
    with pytest.raises(IdempotencyConflictError):
        submit_job(db, with_policy(LADDER, key="replayed"))
    assert count(db) == 1


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
