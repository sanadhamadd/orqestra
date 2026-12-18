"""The least-privilege roles of docs/database-roles.md work, and refuse what they should.

The SQL is read from the document itself, so the page and the test cannot drift apart.
Both roles get unique names, and so does their schema: roles are global to the server,
which other test runs share. Everything is dropped in ``finally``, whatever step failed.

As the owner role, ``orqestra migrate`` applies the schema. As the application role, the
real CLI submits a job, a real ``orqestra worker run`` completes it, and ``job status``
reads it back. The application role is then refused every change to the schema, the
safety triggers and the server's files.

The optional observer (DEC-094) runs the real ``fleet status`` and ``fleet metrics`` and
is refused everything else. Its column grants are exactly the document's list, and each
one is needed by the read.

Unlike the other integration tests, this one skips when the connecting role cannot create
roles: creating roles is a server-wide right a test database need not grant.
"""

import json
import os
import re
import secrets
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import make_conninfo

from orqestra.calls.route_policy import (
    RoutePolicy,
    RoutingPolicy,
    canonical_policy_text,
    policy_sha256,
)
from orqestra.persistence.fleet import read_fleet_snapshot
from orqestra.persistence.migrate import verify_current
from tests.integration.test_worker_process import ENVIRONMENT

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT / "docs" / "database-roles.md"
WAIT = 60.0
POLICY = RoutingPolicy((RoutePolicy("reader", 1),), 1, 0)


def sql_block(name: str) -> str:
    """The SQL between the document's ``BEGIN SQL: name`` and ``END SQL: name`` markers."""
    text = DOC.read_text(encoding="utf-8")
    match = re.search(
        rf"<!-- BEGIN SQL: {re.escape(name)} -->\s*```sql\n(.*?)```\s*"
        rf"<!-- END SQL: {re.escape(name)} -->",
        text,
        re.DOTALL,
    )
    assert match is not None, f"docs/database-roles.md has no SQL block {name!r}"
    return match.group(1)


def renamed(sql: str, owner: str, app: str, schema: str, observer: str = "") -> str:
    """The document's SQL with its role and schema names replaced, whole words only."""
    if observer:
        sql = re.sub(r"\borqestra_observer\b", observer, sql)
    sql = re.sub(r"\borqestra_owner\b", owner, sql)
    sql = re.sub(r"\borqestra_app\b", app, sql)
    return re.sub(r"\borqestra\b", schema, sql)


def as_role(database_url: str, role: str) -> str:
    """``database_url`` connecting as ``role``, with the role's own search_path."""
    return make_conninfo(database_url, user=role, options="")


def run_cli(url: str, *args: str, stdin: str | None = None) -> subprocess.CompletedProcess[str]:
    """Run ``orqestra`` once as the role in ``url``."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("ORQESTRA_")}
    env["ORQESTRA_DATABASE_URL"] = url
    return subprocess.run(  # a fixed command
        [sys.executable, "-m", "orqestra.cli", *args],
        cwd=ROOT,
        env=env,
        input=stdin,
        capture_output=True,
        text=True,
        timeout=WAIT,
        check=False,
    )


def cli(url: str, *args: str, stdin: str | None = None) -> dict[str, Any]:
    """Run ``orqestra`` once as the role in ``url``; its JSON answer (exit 0 required)."""
    done = run_cli(url, *args, stdin=stdin)
    assert done.returncode == 0, (done.returncode, done.stdout[-500:], done.stderr[-2000:])
    answer: dict[str, Any] = json.loads(done.stdout.strip().splitlines()[-1])
    return answer


@pytest.fixture
def roles(database_url: str) -> Iterator[tuple[str, str, str]]:
    """Unique owner and application roles and a schema, created from the document's first
    block; everything is dropped afterwards, even if a step failed partway."""
    with psycopg.connect(database_url, autocommit=True) as admin:
        row = admin.execute(
            "SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname = current_user"
        ).fetchone()
        if not (row and row[0]):
            pytest.skip("the test database role cannot create roles (CREATEROLE)")
        suffix = secrets.token_hex(4)
        owner, app, schema = f"orq_owner_{suffix}", f"orq_app_{suffix}", f"orq_roles_{suffix}"
        try:
            admin.execute(renamed(sql_block("before migrate"), owner, app, schema))
            yield owner, app, schema
        finally:
            for role in (app, owner):
                admin.execute(
                    "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity "
                    "WHERE usename = %s",
                    (role,),
                )
            admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            for role in (app, owner):
                exists = admin.execute(
                    "SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)
                ).fetchone()
                if exists:
                    admin.execute(f'DROP OWNED BY "{role}"')
                    admin.execute(f'DROP ROLE "{role}"')


@pytest.fixture
def roles_with_observer(
    database_url: str, roles: tuple[str, str, str]
) -> Iterator[tuple[str, str, str, str]]:
    """The roles of ``roles`` and a unique optional observer (DEC-094), created from the
    document's observer block and dropped afterwards, before ``roles`` drops the rest."""
    owner, app, schema = roles
    observer = "orq_obs_" + owner.removeprefix("orq_owner_")
    with psycopg.connect(database_url, autocommit=True) as admin:
        try:
            admin.execute(renamed(sql_block("observer role"), owner, app, schema, observer))
            yield owner, app, schema, observer
        finally:
            admin.execute(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE usename = %s",
                (observer,),
            )
            exists = admin.execute(
                "SELECT 1 FROM pg_roles WHERE rolname = %s", (observer,)
            ).fetchone()
            if exists:
                admin.execute(f'DROP OWNED BY "{observer}"')
                admin.execute(f'DROP ROLE "{observer}"')


def refused(conn: psycopg.Connection[Any], statement: str) -> None:
    with pytest.raises(errors.InsufficientPrivilege):
        conn.execute(statement)


def test_the_documented_roles_run_orqestra_and_refuse_everything_else(
    database_url: str, roles: tuple[str, str, str], tmp_path: Path
) -> None:
    owner, app, schema = roles
    owner_url, app_url = as_role(database_url, owner), as_role(database_url, app)

    # The owner migrates, then grants exactly what the document grants.
    assert cli(owner_url, "migrate")["status"] == "ok"
    with psycopg.connect(owner_url, autocommit=True) as conn:
        conn.execute(renamed(sql_block("after migrate"), owner, app, schema))

    # The application role submits a job, runs a worker to completion and reads it back.
    tasks = tmp_path / "tasks.json"
    tasks.write_text(
        json.dumps([{"task_key": f"t{i}", "payload": {"n": i}, "max_attempts": 2} for i in (1, 2)]),
        encoding="utf-8",
    )
    job_id = cli(app_url, "job", "submit", "--kind", "diagnostic.echo", str(tasks))["job_id"]
    env = {k: v for k, v in os.environ.items() if not k.startswith("ORQESTRA_")}
    env |= ENVIRONMENT | {"ORQESTRA_DATABASE_URL": app_url}
    worker = subprocess.Popen(  # a fixed command
        [sys.executable, "-m", "orqestra.cli", "worker", "run", "--kind", "diagnostic.echo"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + WAIT
        status: dict[str, Any] = {}
        while time.monotonic() < deadline:
            status = cli(app_url, "job", "status", job_id)
            if status.get("job_status") == "succeeded":
                break
            assert worker.poll() is None, worker.communicate(timeout=5)
            time.sleep(0.2)
        assert status.get("job_status") == "succeeded", status
    finally:
        if worker.poll() is None:
            worker.send_signal(signal.SIGTERM)
        _, stderr = worker.communicate(timeout=WAIT)
    assert worker.returncode == 0, stderr[-2000:]

    # And it is refused every change to the schema, the safety triggers and the server.
    with psycopg.connect(app_url, autocommit=True) as conn:
        flags = conn.execute(
            "SELECT rolsuper, rolcreaterole, rolcreatedb, "
            "pg_has_role(current_user, 'pg_read_server_files', 'member'), "
            "pg_has_role(current_user, 'pg_signal_backend', 'member') "
            "FROM pg_roles WHERE rolname = current_user"
        ).fetchone()
        assert flags == (False, False, False, False, False)
        refused(conn, "ALTER TABLE tasks ADD COLUMN extra integer")
        refused(conn, "ALTER TABLE tasks DISABLE TRIGGER tasks_attempt_count_fencing")
        refused(conn, "DROP TABLE tasks")
        refused(conn, "CREATE TABLE extra (i integer)")
        refused(conn, "DELETE FROM tasks")
        refused(conn, "SELECT pg_read_file('postgresql.conf')")
        refused(conn, "COPY tasks FROM '/etc/hosts'")

        # The tables added after the first release: what is granted works, and what is
        # not is refused by the grant itself, before any trigger runs.
        conn.execute(
            "INSERT INTO job_routing_policies (job_id, policy, policy_sha256) "
            "VALUES (%s, %s::jsonb, %s)",
            (job_id, canonical_policy_text(POLICY), policy_sha256(POLICY)),
        )
        stored = conn.execute(
            "SELECT policy_sha256 FROM job_routing_policies WHERE job_id = %s", (job_id,)
        ).fetchone()
        assert stored == (policy_sha256(POLICY),)
        refused(conn, "UPDATE job_routing_policies SET policy_sha256 = policy_sha256")
        refused(conn, "DELETE FROM job_routing_policies")
        conn.execute("SELECT count(*) FROM staged_jobs")
        conn.execute("INSERT INTO staged_jobs SELECT * FROM staged_jobs WHERE false")
        refused(conn, "UPDATE staged_jobs SET max_result_bytes = max_result_bytes")
        refused(conn, "DELETE FROM staged_jobs")
        conn.execute("SELECT count(*) FROM job_stages")
        conn.execute("INSERT INTO job_stages SELECT * FROM job_stages WHERE false")
        conn.execute("UPDATE job_stages SET released_at = released_at WHERE false")
        refused(conn, "DELETE FROM job_stages")
        conn.execute(
            "INSERT INTO job_shared_data (job_id, data) VALUES (%s, %s::jsonb)",
            (job_id, '{"prompt": "p"}'),
        )
        shared = conn.execute(
            "SELECT data FROM job_shared_data WHERE job_id = %s", (job_id,)
        ).fetchone()
        assert shared == ({"prompt": "p"},)
        refused(conn, "UPDATE job_shared_data SET data = data")
        refused(conn, "DELETE FROM job_shared_data")


# --- the optional observer (DEC-094) -------------------------------------------------------

PERMISSION_DENIED = "the database request failed (InsufficientPrivilege, SQLSTATE 42501)"


def observer_columns() -> set[tuple[str, str]]:
    """The (table, column) pairs the document's observer block grants SELECT on."""
    grants = re.findall(
        r"GRANT SELECT \(([^)]*)\)\s+ON orqestra\.(\w+) TO orqestra_observer",
        sql_block("observer grants"),
    )
    assert grants, "the observer block grants no columns"
    return {(table, column.strip()) for columns, table in grants for column in columns.split(",")}


def fleet_read(conn: psycopg.Connection[Any]) -> None:
    """What ``fleet status`` and ``fleet metrics`` read: the schema check, then the fleet."""
    verify_current(conn)
    read_fleet_snapshot(
        conn,
        window=timedelta(minutes=15),
        claim_lookback=timedelta(minutes=30),
        deadline_margin_share=0.1,
        timeout=timedelta(seconds=10),
    )


def test_the_documented_observer_runs_the_fleet_read_and_nothing_else(
    database_url: str, roles_with_observer: tuple[str, str, str, str], tmp_path: Path
) -> None:
    owner, app, schema, observer = roles_with_observer
    owner_url, app_url = as_role(database_url, owner), as_role(database_url, app)
    observer_url = as_role(database_url, observer)

    # The owner migrates and runs both documented after-migration blocks as written.
    assert cli(owner_url, "migrate")["status"] == "ok"
    with psycopg.connect(owner_url, autocommit=True) as conn:
        conn.execute(renamed(sql_block("after migrate"), owner, app, schema))
        conn.execute(renamed(sql_block("observer grants"), owner, app, schema, observer))

    # Rows to read: privileges are checked when a statement is planned, whatever the rows,
    # but a job makes the read a real one.
    tasks = tmp_path / "tasks.json"
    tasks.write_text(
        json.dumps([{"task_key": "t1", "payload": {"secret": 1}, "max_attempts": 2}]),
        encoding="utf-8",
    )
    job_id = cli(app_url, "job", "submit", "--kind", "diagnostic.echo", str(tasks))["job_id"]

    # The real fleet commands run as the observer. Every statement of the read is sent, so a
    # read that names a column this role is not granted fails here (DEC-094's drift guard);
    # count(*) works under column grants.
    status = cli(observer_url, "fleet", "status")
    assert status["status"] == "ok"
    assert status["queues"], status  # the submitted job's kind is seen
    metrics = run_cli(observer_url, "fleet", "metrics")
    assert metrics.returncode == 0, (metrics.stdout[-500:], metrics.stderr[-2000:])
    assert metrics.stdout.endswith("# EOF\n")

    # Every other command is refused, by a permission error.
    refused_cli = run_cli(observer_url, "job", "status", job_id)
    assert refused_cli.returncode == 1
    assert json.loads(refused_cli.stdout.strip().splitlines()[-1]) == {
        "status": "error",
        "error": PERMISSION_DENIED,
    }

    with psycopg.connect(observer_url, autocommit=True) as conn:
        flags = conn.execute(
            "SELECT rolsuper, rolcreaterole, rolcreatedb, rolinherit, "
            "pg_has_role(current_user, %s, 'member') FROM pg_roles WHERE rolname = current_user",
            (app,),
        ).fetchone()
        assert flags == (False, False, False, False, False)
        for statement in (
            "SELECT payload FROM tasks",
            "SELECT result FROM tasks",
            "SELECT error_message FROM attempts",
            "SELECT idempotency_key FROM jobs",  # a jobs column the read does not need
            "SELECT * FROM tasks",
            "SELECT count(*) FROM job_shared_data",
            "SELECT count(*) FROM job_routing_policies",
            "SELECT count(*) FROM staged_jobs",
            "SELECT count(*) FROM provider_calls",
            "INSERT INTO jobs (id, kind) VALUES (gen_random_uuid(), 'k')",
            "UPDATE tasks SET state = state WHERE false",
            "UPDATE job_stages SET finished = finished WHERE false",
            "DELETE FROM attempts WHERE false",
            "DELETE FROM jobs WHERE false",
            "CREATE TABLE extra (i integer)",
            "ALTER TABLE tasks DISABLE TRIGGER tasks_attempt_count_fencing",
        ):
            refused(conn, statement)

    # Exactly the document's columns: no more (no table-level grant, nothing to PUBLIC), no
    # fewer, and each one needed by the read.
    documented = observer_columns()
    assert len(documented) == 26
    with psycopg.connect(owner_url, autocommit=True) as conn:
        granted = conn.execute(
            "SELECT table_name, column_name, privilege_type "
            "FROM information_schema.column_privileges "
            "WHERE grantee = %s AND table_schema = %s",
            (observer, schema),
        ).fetchall()
        assert {(table, column) for table, column, _ in granted} == documented
        assert {kind for *_, kind in granted} == {"SELECT"}
        for grantee in (observer, "PUBLIC"):
            tables = conn.execute(
                "SELECT table_name, privilege_type FROM information_schema.table_privileges "
                "WHERE grantee = %s AND table_schema = %s",
                (grantee, schema),
            ).fetchall()
            assert tables == [], (grantee, tables)
        with psycopg.connect(observer_url, autocommit=True) as watcher:
            fleet_read(watcher)  # the full grant list reads
            for table, column in sorted(documented):
                grant = f'SELECT ("{column}") ON "{schema}"."{table}" TO "{observer}"'
                conn.execute(f'REVOKE {grant[: grant.index(" TO ")]} FROM "{observer}"')
                try:
                    with pytest.raises(errors.InsufficientPrivilege):
                        fleet_read(watcher)
                finally:
                    conn.execute(f"GRANT {grant}")
            fleet_read(watcher)  # and every grant is back


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
