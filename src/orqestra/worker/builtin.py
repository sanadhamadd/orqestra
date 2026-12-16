"""The fixed, code-reviewed handlers ``orqestra worker run`` can register (DEC-051).

Two diagnostics for development and tests, which ``orqestra worker run`` refuses
when ``ORQESTRA_ENVIRONMENT`` is ``production``, and one staged workload,
``supplier_totals``: the reference staged job (``orqestra.workloads.supplier_totals``),
pure and offline, with no provider call and no database connection. A worker runs
only the kinds it is asked for with ``--kind``; nothing is imported dynamically.

- ``diagnostic.echo`` returns its payload unchanged.
- ``supplier_totals`` runs a staged job's parts (``part_totals``) and combine steps
  (``combine_totals``, given the inputs the worker loads).
- ``diagnostic.wait`` takes ``{"seconds": n}``: it waits up to ``n`` seconds on
  the attempt's read-only cancellation signal, then returns
  ``{"waited_seconds": n}``, or raises ``HandlerCancelled`` once told of a
  committed cancellation request. ``n`` must be a finite, non-negative number,
  not a boolean, and no longer than the worker's ``execution_timeout`` or the
  longest wait the platform supports (``threading.TIMEOUT_MAX``); any other
  payload is a permanent failure.
"""

import math
import threading
from collections.abc import Mapping
from datetime import timedelta
from types import MappingProxyType

from orqestra.domain.errors import PermanentError
from orqestra.domain.jobs import JsonValue
from orqestra.worker.handlers import Handler, HandlerCancelled, StagedHandlers, TaskContext
from orqestra.worker.settings import WorkerSettings
from orqestra.workloads.supplier_totals import totals

DIAGNOSTIC_PREFIX = "diagnostic."
ECHO = "diagnostic.echo"
WAIT = "diagnostic.wait"
SUPPLIER_TOTALS = totals.JOB_KIND
KINDS = (ECHO, WAIT, SUPPLIER_TOTALS)


def supplier_totals_part(context: TaskContext, payload: JsonValue) -> JsonValue:
    """A ``supplier_totals`` part: its items' totals."""
    return totals.part_totals(payload)


def supplier_totals_combine(context: TaskContext, payload: JsonValue) -> JsonValue:
    """A ``supplier_totals`` combine step: the merge of the inputs the worker loaded."""
    return totals.combine_totals(payload, context.inputs)


SUPPLIER_TOTALS_HANDLERS = StagedHandlers(
    part=supplier_totals_part, combine=supplier_totals_combine
)


def echo(context: TaskContext, payload: JsonValue) -> JsonValue:
    """Return the payload unchanged."""
    return payload


def waiting(limit: timedelta) -> Handler:
    """``diagnostic.wait``, refusing any request longer than ``limit`` or than it can wait."""
    # Event.wait raises OverflowError beyond TIMEOUT_MAX, which execution_timeout may exceed.
    bound = min(limit.total_seconds(), threading.TIMEOUT_MAX)

    def wait(context: TaskContext, payload: JsonValue) -> JsonValue:
        seconds = _seconds(payload, bound)
        if context.cancellation.wait(seconds):  # an event wait: no polling
            raise HandlerCancelled
        return {"waited_seconds": seconds}

    return wait


def _seconds(payload: JsonValue, bound: float) -> int | float:
    if not isinstance(payload, dict) or set(payload) != {"seconds"}:
        msg = 'diagnostic.wait takes exactly {"seconds": <number>}'
        raise PermanentError(msg)
    seconds = payload["seconds"]
    if isinstance(seconds, bool) or not isinstance(seconds, int | float):
        msg = f"seconds must be a number, got {type(seconds).__name__}"
        raise PermanentError(msg)
    # Only a float can be infinite or NaN; an int of any size compares exactly, whereas
    # math.isfinite would first convert it to a float and overflow (10**1000).
    if (isinstance(seconds, float) and not math.isfinite(seconds)) or seconds < 0:
        msg = "seconds must be finite and not negative"
        raise PermanentError(msg)
    if seconds > bound:
        msg = (
            f"seconds must not exceed {bound} s (the worker's execution_timeout, "
            "or the longest wait this platform supports)"
        )
        raise PermanentError(msg)
    return seconds


def handlers(settings: WorkerSettings) -> Mapping[str, Handler | StagedHandlers]:
    """Every built-in handler by kind; ``diagnostic.wait`` is bounded by ``execution_timeout``."""
    return MappingProxyType(
        {
            ECHO: echo,
            WAIT: waiting(settings.execution_timeout),
            SUPPLIER_TOTALS: SUPPLIER_TOTALS_HANDLERS,
        }
    )


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
