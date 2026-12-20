"""Deterministic provider faults for the poison-input drill (D4), and the worker that has them.

``FaultingReader`` answers exactly as ``SeparatorReader`` does, except for two
kinds of marked raw strings:

- **always**: every call raises ``ProviderTransientError(UNAVAILABLE)``, so the
  batch that holds it fails each attempt and ends ``failed`` once its attempts
  are used up;
- **once**: the first call, across every process, raises the same error, and
  every later call is answered. "First" is decided by PostgreSQL: the reader
  inserts the raw string into ``bench_provider_faults`` with
  ``ON CONFLICT DO NOTHING RETURNING`` and faults only when that created the
  row. A provider is built per process and request ids are pure functions of
  content, so no per-process state could say "first attempt only".

- **climb** (drill d6, a version 2 policy's ladder): on the ladder's first route
  (rung 0) every call gets an unusable reply, so the item climbs on
  ``reply_unusable``. On a higher rung, the job's first climb-marked call holds
  until the drill writes the release row: the call that creates the job-wide
  ``HOLD_KEY`` row in the fault table holds, every other call (the retry's included)
  answers at once. An unmarked string never holds, on any route. The hold has no
  timeout of its own: the drill releases it after its kill, at its deadline, and
  before the workers stop.

A marked string writes a total's digits one per group (``poison_total``):
``1_2_3_4`` for always, ``1 2 3 4`` for once and ``1,2,3,4`` for climb. The
generator always groups digits by three, so it never produces any of them, and the
reader still reads each to the total's digits.

``python -m benchmarks.faults`` is the benchmark worker of ``benchmarks.worker``
with this reader in place of ``SeparatorReader``, one per route; nothing else differs,
the route flags (``--route``, ``--route-cap``, ``--prompt-version``) and the
``route_timeouts`` that let it serve a routing policy's job included. Its
fault table lives in the run schema its ``ORQESTRA_DATABASE_URL`` selects
(``create_fault_table``). Like the double, it never touches a network.
"""

import argparse
import functools
import json
import os
import sys
import time
from collections.abc import Callable, Sequence
from datetime import timedelta
from enum import StrEnum
from typing import Any

import psycopg
from pydantic import ValidationError

from benchmarks.provider import SEPARATORS, USAGE_UNIT, SeparatorReader
from benchmarks.worker import (
    DATABASE_URL_ENV,
    DEFAULT_CALL_TIMEOUT,
    DEFAULT_CAP,
    DEFAULT_ROUTES,
    RouteMap,
    add_route_arguments,
    invoice_wiring,
    parse_duration,
    route_map,
)
from orqestra.calls.provider import (
    ProviderRequest,
    ProviderResponse,
    ProviderTransientError,
    ProviderUsage,
    TransientCode,
)
from orqestra.logging import configure_logging
from orqestra.worker.handlers import HandlerRegistry
from orqestra.worker.runtime import Worker, connect_supervisor
from orqestra.worker.settings import WorkerSettings
from orqestra.worker.shutdown import run_until_signalled
from orqestra.worker.usage import check_provider_call_budget
from orqestra.workloads.invoice.handler import JOB_KIND

FAULT_TABLE = "bench_provider_faults"
_CREATE = (
    f"CREATE TABLE {FAULT_TABLE} "
    "(raw text PRIMARY KEY, faulted_at timestamptz NOT NULL DEFAULT clock_timestamp())"
)
_CLAIM_FAULT = f"INSERT INTO {FAULT_TABLE} (raw) VALUES (%s) ON CONFLICT DO NOTHING RETURNING raw"
_ALWAYS_SEPARATOR = "_"
_ONCE_SEPARATOR = " "
_CLIMB_SEPARATOR = ","
assert {_ALWAYS_SEPARATOR, _ONCE_SEPARATOR, _CLIMB_SEPARATOR} <= SEPARATORS
# d6's hold: one call per job holds (the claim of HOLD_KEY), until RELEASE_KEY exists.
# Neither is digits with separators, so no raw string can be either.
HOLD_KEY = "climb-hold"
RELEASE_KEY = "climb-release"
HOLD_POLL = 0.02  # how often a held call looks for the release row
_RELEASED = f"SELECT 1 FROM {FAULT_TABLE} WHERE raw = %s"
UNUSABLE_REPLY = "unreadable"  # not a number: the handler's read is reply_unusable


class Fault(StrEnum):
    ALWAYS = "always"
    ONCE = "once"
    CLIMB = "climb"


_SEPARATOR_OF = {
    Fault.ALWAYS: _ALWAYS_SEPARATOR,
    Fault.ONCE: _ONCE_SEPARATOR,
    Fault.CLIMB: _CLIMB_SEPARATOR,
}


def poison_total(total: int, fault: Fault) -> str:
    """``total`` written with one digit per group, marked for ``fault``; needs two digits."""
    digits = str(total)
    if isinstance(total, bool) or total < 10:
        msg = "a poison total needs at least two digits"
        raise ValueError(msg)
    return _SEPARATOR_OF[fault].join(digits)


def fault_of(raw: str) -> Fault | None:
    """Which fault ``raw`` is marked for, if any."""
    for fault, separator in _SEPARATOR_OF.items():
        parts = raw.split(separator)
        if len(parts) >= 2 and all(len(part) == 1 and part.isdigit() for part in parts):
            return fault
    return None


def create_fault_table(conn: psycopg.Connection[Any]) -> None:
    """Create the shared fault table in ``conn``'s current schema (a run schema)."""
    conn.execute(_CREATE)


def release_hold(conn: psycopg.Connection[Any]) -> None:
    """Write d6's release row: the held call, if any, answers. Idempotent."""
    conn.execute(_CLAIM_FAULT, (RELEASE_KEY,))


class FaultingReader:
    """``SeparatorReader`` with the marked faults; ``url`` selects the fault table's schema.

    ``rung`` is the reader's route's place in the worker's routes (``build_worker``),
    the ladder's order for a version 2 policy; it matters only to a climb mark.
    """

    def __init__(
        self, url: str, rung: int = 0, wait: Callable[[float], object] = time.sleep
    ) -> None:
        self._url = url
        self._rung = rung
        self._wait = wait
        self._reader = SeparatorReader()
        self._conn: psycopg.Connection[Any] | None = None

    def interpret(self, request: ProviderRequest) -> ProviderResponse:
        fault = fault_of(request.raw)
        if fault is Fault.ALWAYS or (fault is Fault.ONCE and self._first(request.raw)):
            raise ProviderTransientError(TransientCode.UNAVAILABLE)
        if fault is Fault.CLIMB and self._rung == 0:
            usage = ProviderUsage(str(len(request.raw)), USAGE_UNIT)
            return ProviderResponse(value=UNUSABLE_REPLY, usage=usage)
        if fault is Fault.CLIMB and self._rung > 0 and self._first(HOLD_KEY):  # the one hold
            while not self._released():
                self._wait(HOLD_POLL)
        return self._reader.interpret(request)

    def _connection(self) -> psycopg.Connection[Any]:
        if self._conn is None:  # one connection per process, used by the handler thread only
            self._conn = psycopg.connect(self._url, autocommit=True, connect_timeout=5)
        return self._conn

    def _first(self, raw: str) -> bool:
        """Whether this call is the first for ``raw`` in any process, decided by PostgreSQL."""
        return self._connection().execute(_CLAIM_FAULT, (raw,)).fetchone() is not None

    def _released(self) -> bool:
        return self._connection().execute(_RELEASED, (RELEASE_KEY,)).fetchone() is not None


def build_worker(
    url: str,
    settings: WorkerSettings,
    *,
    cap: int,
    call_timeout: timedelta,
    routes: RouteMap = DEFAULT_ROUTES,
) -> Worker:
    """``benchmarks.worker.build_worker`` with a ``FaultingReader`` as each route's provider.

    The readers share the fault table, so a call is "first" once per raw string across
    every route and process. Each reader's rung is its route's place in ``routes``.
    """
    readers = {route: FaultingReader(url, rung) for rung, route in enumerate(routes.routes)}
    sink, handler, route_timeouts = invoice_wiring(
        readers, routes, cap=cap, call_timeout=call_timeout
    )
    return Worker(
        registry=HandlerRegistry({JOB_KIND: handler}),
        settings=settings,
        connect=functools.partial(connect_supervisor, url, settings),
        usage=sink,
        route_timeouts=route_timeouts,
    )


def _refuse(message: str) -> int:
    print(json.dumps({"status": "error", "error": message}))
    return 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.faults", description=__doc__)
    parser.add_argument("--cap", type=int, default=DEFAULT_CAP)
    parser.add_argument(
        "--call-timeout", type=parse_duration, default=parse_duration(DEFAULT_CALL_TIMEOUT)
    )
    add_route_arguments(parser)
    args = parser.parse_args(argv)
    try:
        routes = route_map(args.route, args.route_cap, args.prompt_version, cap=args.cap)
    except ValueError as exc:
        return _refuse(str(exc))
    try:
        settings = WorkerSettings(_env_file=None)
    except ValidationError as exc:
        fields = sorted({".".join(map(str, error["loc"])) for error in exc.errors()})
        return _refuse(f"invalid ORQESTRA_WORKER_* settings: {', '.join(fields)}")
    try:
        check_provider_call_budget(
            settings,
            max_provider_calls_per_attempt=args.cap,
            provider_call_timeout=args.call_timeout,
        )
    except (TypeError, ValueError) as exc:
        return _refuse(f"refused: {exc}")
    url = os.environ.get(DATABASE_URL_ENV, "").strip()
    if not url:
        return _refuse(f"{DATABASE_URL_ENV} is not set")
    configure_logging("INFO")
    run_until_signalled(
        build_worker(url, settings, cap=args.cap, call_timeout=args.call_timeout, routes=routes)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
