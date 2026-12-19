"""The routing policy a job was submitted with (migration 0008), stored once and never changed.

Part of routing policy, caps and reporting (P2-2). ``job_routing_policies`` holds at
most one policy per job, append-only. The stored ``policy`` is the canonical policy
document of ``orqestra.calls.route_policy``, and ``policy_sha256`` the SHA-256 of its
canonical text: a label, never the comparison (FINAL-AUDIT-P2 H2).

- ``insert_routing_policy`` writes on the caller's cursor and opens no transaction,
  so ``submit_job`` can write the policy in the job's own transaction (P2-5). It
  raises what PostgreSQL raises: a second policy for a job is a unique violation,
  and a policy without its job a foreign-key violation. Until the engine runs
  ladders (P2c-3a) it stores only a version 1 policy: a version 2 policy is
  refused before anything is sent, naming only the job, because no worker can
  read it back yet and each worker that claimed its job would end.
- ``same_stored_policy`` compares by ``jsonb`` equality on the caller's cursor, for
  an idempotent resubmission (DEC-025): a missing policy on one side is a difference.
- ``read_routing_policy`` reads and parses a job's policy in one statement, or
  returns ``None`` for a job without one. It recomputes the hash from the parsed
  policy and refuses a row whose stored label does not match, so the canonical form
  of ``orqestra.calls.route_policy`` is frozen for stored policies: changing it needs
  a new policy version. It does no lease arithmetic.

Nothing here logs, and no error quotes a policy value. Nothing outside the tests
calls ``insert_routing_policy`` yet.
"""

import uuid

from orqestra.calls.route_policy import (
    POLICY_VERSION,
    RoutingPolicy,
    canonical_policy_text,
    parse_policy,
    policy_sha256,
)
from orqestra.persistence._shared import Conn, Cursor, tuple_cursor

_INSERT = (
    "INSERT INTO job_routing_policies (job_id, policy, policy_sha256) VALUES (%s, %s::jsonb, %s)"
)
_SAME = "SELECT policy = %s::jsonb FROM job_routing_policies WHERE job_id = %s"
_READ = "SELECT policy, policy_sha256 FROM job_routing_policies WHERE job_id = %s"


def _check_policy(policy: object) -> RoutingPolicy:
    if not isinstance(policy, RoutingPolicy):
        msg = f"policy must be a RoutingPolicy, got {type(policy).__name__}"
        raise TypeError(msg)
    return policy


def insert_routing_policy(cur: Cursor, job_id: uuid.UUID, policy: RoutingPolicy) -> None:
    """Store ``policy`` for ``job_id`` on ``cur``, inside the caller's transaction.

    ``ValueError``, naming only the job and sending nothing, for a policy that is
    not version 1: ``read_routing_policy`` could not read it back (P2c-3a).
    """
    checked = _check_policy(policy)
    if checked.version != POLICY_VERSION:
        msg = f"job {job_id}: only a version 1 routing policy can be stored"
        raise ValueError(msg)
    cur.execute(_INSERT, (job_id, canonical_policy_text(checked), policy_sha256(checked)))


def same_stored_policy(cur: Cursor, job_id: uuid.UUID, policy: RoutingPolicy | None) -> bool:
    """Whether ``job_id``'s stored policy equals ``policy`` as ``jsonb``; ``None`` means none.

    True when both are absent, or both present and equal; false otherwise.
    """
    text = None if policy is None else canonical_policy_text(_check_policy(policy))
    row = cur.execute(_SAME, (text, job_id)).fetchone()
    if row is None:
        return policy is None
    return policy is not None and row[0] is True


def read_routing_policy(conn: Conn, job_id: uuid.UUID) -> RoutingPolicy | None:
    """The policy ``job_id`` was submitted with, parsed, or ``None`` if it has none.

    Raises ``ValueError``, naming only the job, if the stored hash is not the hash
    of the parsed policy's canonical text.
    """
    with tuple_cursor(conn) as cur:
        row = cur.execute(_READ, (job_id,)).fetchone()
    if row is None:
        return None
    policy = parse_policy(row[0])
    if policy_sha256(policy) != row[1]:
        msg = f"the stored routing policy of job {job_id} does not match its hash"
        raise ValueError(msg)
    return policy


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
