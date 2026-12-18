# Database roles for production

Orqestra keeps all of its state in PostgreSQL. This page describes how to connect it with the least
privilege it needs, so that a bug or a compromise in a worker cannot change the schema, switch off its
safety checks, or reach the database server's files.

## The quickstart roles are for a laptop only

The [README's quickstart](../README.md#database) and the [Docker Compose server](development.md#local-postgresql-with-docker-compose)
both connect as a **superuser**:

- `createdb orqestra` with `postgresql:///orqestra` connects as your operating-system user, which is the
  superuser of a default local PostgreSQL installation.
- The Compose server's `POSTGRES_USER` is created as a superuser, and the server trusts every connection
  without a password.

That is convenient on your own machine. Never use either setup for a database that holds real data, or one
that anything else can reach. A superuser can change or drop every table, read files on the database server
and run programs there.

## Two roles

Use two roles:

- **The owner** runs `orqestra migrate` and owns the schema. Use it only when you apply migrations; its
  password does not belong on a worker host.
- **The application role** is what `orqestra worker run` and the `orqestra job` commands connect as. It can
  read and write Orqestra's rows, and nothing more.

Neither is a superuser, and neither can create databases or roles.

### 1. Before the first migration

Run this as an administrator, in the database Orqestra will use. Then set each role's password with
`\password orqestra_owner` and `\password orqestra_app` in `psql`, so no password is written to a file.

<!-- BEGIN SQL: before migrate -->
```sql
CREATE ROLE orqestra_owner LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE orqestra_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
CREATE SCHEMA orqestra AUTHORIZATION orqestra_owner;
ALTER ROLE orqestra_owner SET search_path = orqestra;
ALTER ROLE orqestra_app SET search_path = orqestra;
DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO orqestra_owner, orqestra_app', current_database());
END
$$;
```
<!-- END SQL: before migrate -->

Then apply the migrations as the owner:

```sh
ORQESTRA_DATABASE_URL=postgresql://orqestra_owner@db.example.internal/orqestra uv run orqestra migrate
```

### 2. After every migration

Run this as the owner after each `orqestra migrate`. A new table gets no privileges by default, so a table
added by a later migration stays out of the application role's reach until you grant it here.

<!-- BEGIN SQL: after migrate -->
```sql
GRANT USAGE ON SCHEMA orqestra TO orqestra_app;
GRANT SELECT ON orqestra.schema_migrations TO orqestra_app;
GRANT SELECT, INSERT ON orqestra.jobs TO orqestra_app;
GRANT SELECT, INSERT, UPDATE ON orqestra.tasks, orqestra.attempts TO orqestra_app;
GRANT SELECT, INSERT ON orqestra.provider_calls, orqestra.provider_call_results,
    orqestra.attempt_usage_closures TO orqestra_app;
GRANT SELECT, INSERT ON orqestra.staged_jobs TO orqestra_app;
GRANT SELECT, INSERT, UPDATE ON orqestra.job_stages TO orqestra_app;
GRANT SELECT, INSERT ON orqestra.job_routing_policies TO orqestra_app;
GRANT SELECT, INSERT ON orqestra.job_shared_data TO orqestra_app;
```
<!-- END SQL: after migrate -->

What each grant is for:

| Table | Granted | Used by |
| --- | --- | --- |
| `schema_migrations` | `SELECT` | the check, before any work, that the schema is current |
| `jobs` | `SELECT`, `INSERT` | `job submit`, `job status`, `job summary`, `job usage`, and a worker's claim |
| `tasks`, `attempts` | `SELECT`, `INSERT`, `UPDATE` | claims, lease renewals, completions, recovery and cancellation; row locks need `UPDATE` |
| `provider_calls`, `provider_call_results`, `attempt_usage_closures` | `SELECT`, `INSERT` | the provider usage ledger, whose rows never change once written |
| `staged_jobs` | `SELECT`, `INSERT` | a staged job's limits, written once at submission and never changed |
| `job_stages` | `SELECT`, `INSERT`, `UPDATE` | the stage barrier: each stage's counters and its release; row locks need `UPDATE` |
| `job_routing_policies` | `SELECT`, `INSERT` | the routing policy a job was submitted with, written once by `job submit` and read by the route budget check |
| `job_shared_data` | `SELECT`, `INSERT` | `job submit` stores a job's shared data with the job, and a worker reads it; its rows never change once written |

The application role cannot delete rows, create objects, or change, disable or drop a table, a trigger or
a constraint.

The stage barrier is switched on per transaction by the custom setting `orqestra.stage_barrier`, which any
role may set, so it needs no grant. Never make it a role or database default (`ALTER ROLE ... SET` or
`ALTER DATABASE ... SET`): that would open the barrier's guard for every session.

## Which address goes where

- `orqestra migrate`: the owner's address.
- `orqestra worker run`, `orqestra job submit`, `orqestra job status`, `orqestra job summary`,
  `orqestra job usage`: the application role's address.
- `orqestra fleet status`, `orqestra fleet metrics`: the observer's address if you created it, otherwise the
  application role's.

## Never grant these to the application role

Nor to the observer. Never grant the observer, either, a table-level `SELECT` (it would reach every payload,
result and error message) or membership of `orqestra_app`.

- **Superuser, or ownership of the schema or its tables.** Either one lets the role change the schema and
  switch off the triggers that keep two workers from completing the same attempt.
- **`pg_signal_backend`.** A worker that abandons a stalled claim ends that claim's database session
  (DEC-074). PostgreSQL already lets a role end its own sessions, which is all the worker needs.
  `pg_signal_backend` would let it end any other application's sessions as well.
- **`pg_read_server_files`, `pg_write_server_files`, `pg_execute_server_program`.** These read and write
  files on the database server, or run programs there.

## Protect the connection

- **The database address is a secret.** `ORQESTRA_DATABASE_URL` carries the password. Keep it in a secret
  store or the process environment, never in the repository or a shared file.
- **Require TLS for a database on another machine.** Add `sslmode=verify-full` and `sslrootcert=` with the
  server's CA certificate to the address. Without it, libpq falls back to an unencrypted, unverified
  connection when the server allows one.

## An optional read-only observer

`orqestra fleet status` and `orqestra fleet metrics` ([docs/observability.md](observability.md)) only read. They
run as `orqestra_app`, but a monitoring host need not hold that role's password: it reads every payload and result,
and it can write. Create the observer for such a host instead. It can run the two fleet commands and nothing else
(DEC-094).

### 1. Once, as an administrator

Set its password with `\password orqestra_observer` in `psql`.

<!-- BEGIN SQL: observer role -->
```sql
CREATE ROLE orqestra_observer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
ALTER ROLE orqestra_observer SET search_path = orqestra;
DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO orqestra_observer', current_database());
END
$$;
```
<!-- END SQL: observer role -->

### 2. After every migration, as the owner

Run it with the application role's grants. Each grant names columns, not tables, so a column a later migration
adds stays out of the observer's reach unless this block grants it.

<!-- BEGIN SQL: observer grants -->
```sql
GRANT USAGE ON SCHEMA orqestra TO orqestra_observer;
GRANT SELECT (version, name, checksum) ON orqestra.schema_migrations TO orqestra_observer;
GRANT SELECT (id, kind) ON orqestra.jobs TO orqestra_observer;
GRANT SELECT (id, job_id, state, available_at, updated_at, cancel_requested_at)
    ON orqestra.tasks TO orqestra_observer;
GRANT SELECT (job_id, stage, task_count, finished, released_at) ON orqestra.job_stages TO orqestra_observer;
GRANT SELECT (task_id, state, started_at, finished_at, lease_expires_at, deadline_at, error_type, failure_kind,
    revoked_reason, worker_id) ON orqestra.attempts TO orqestra_observer;
```
<!-- END SQL: observer grants -->

These are exactly the columns the two commands read:

| Table | Columns | Read by |
| --- | --- | --- |
| `schema_migrations` | `version`, `name`, `checksum` | the check, before any read, that the schema is current |
| `jobs` | `id`, `kind` | every figure, which is per kind |
| `tasks` | `id`, `job_id`, `state`, `available_at`, `updated_at`, `cancel_requested_at` | queued tasks and their age, and cancellations requested of running ones |
| `job_stages` | `job_id`, `stage`, `task_count`, `finished`, `released_at` | tasks blocked behind an unreleased stage |
| `attempts` | `task_id`, `state`, `started_at`, `finished_at`, `lease_expires_at`, `deadline_at`, `error_type`, `failure_kind`, `revoked_reason`, `worker_id` | running attempts, expired leases and deadline pressure, the window's finished, failed and revoked attempts, claims, and the count of workers |

What the observer can and cannot do:

- It can't read a payload, a result or an error message (`tasks.payload`, `tasks.result`,
  `attempts.error_message`), and nothing of shared data, routing policies, staged-job limits or the provider usage
  ledger.
- It can't insert, update or delete any row, and it can't change the schema.
- It **can** select the granted columns row by row, not only in aggregate. `attempts.worker_id` holds the worker's
  host name, so the observer can list which hosts ran attempts. `failure_kind` and `revoked_reason` hold values
  from fixed lists. `error_type` holds the class name of the exception a handler raised: it is never the error's
  message, but its author chooses the name, so it is not a fixed list.
- Every other `orqestra` command reads a column it isn't granted, and is refused with a permission error.

If a later version's fleet read needs another column, this block grants it, and a test applies this block as
written and runs both commands as the observer, so the list here can't fall behind the read.

## What this protects, and what it does not

With these roles, a compromised worker host, or a bug in a task handler that lets an attacker run code,
can no longer change the schema, switch off the safety triggers, read the server's files or run programs on
the database server.

It can still read and write every job's rows, because the application role is the role that does that
work. Worker identity is not authentication: any client with the application role's password can act as
any worker. Keep that password as safe as the data.

<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->
