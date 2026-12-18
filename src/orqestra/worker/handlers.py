"""Task handlers, the registry of supported job kinds, and handler outcomes (DEC-042, DEC-043).

A handler is a plain synchronous function of a ``TaskContext`` and the task's
payload that returns the task's result as a JSON value. It gets no database
connection: recording the outcome is the worker's job. It may raise the
domain's ``TransientError`` or ``PermanentError`` to choose how a failure is
retried, and it learns of a cancellation request through ``context.cancellation``,
a read-only view of an event that only the worker can set.

``run_handler`` is the boundary between a handler and the attempt lifecycle.
It turns what the handler did into exactly one ``HandlerOutcome``:

- a valid JSON result is ``AttemptSucceeded`` holding a checked copy of it
  (JSON ``null`` included), so later changes to the handler's object cannot
  reach the outcome;
- an invalid result is ``AttemptFailed``, unclassified, as an
  ``InvalidHandlerResult``, detected before anything is written;
- an exception is classified by ``AttemptFailed.from_exception``, except that
  ``HandlerCancelled`` is ``AttemptCancelled`` once cancellation was observed;
- a control-plane signal (``SystemExit``, ``KeyboardInterrupt`` or any other
  ``BaseException`` that is not an ``Exception``) is a ``ControlPlaneSignal``:
  no outcome may be recorded for it (DEC-009).

Nothing here catches or reclassifies database errors: they happen when the
worker records the outcome, after this boundary.

A staged job's kind is registered as ``StagedHandlers``: one handler for its parts
(stage 0) and one combine handler for every stage above. ``HandlerRegistry.handler_for``
picks the handler for a claimed task's stage. A worker whose registry cannot serve that
stage (a plain handler for a staged task, or ``StagedHandlers`` for a plain one) runs
``refuse_missing_stage``, which fails the task permanently through the normal completion
path, and keeps running.
"""

import inspect
import json
import math
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import NoReturn, cast

from orqestra.calls.route_policy import RoutingPolicy
from orqestra.domain.errors import PermanentError
from orqestra.domain.jobs import (
    AttemptCancelled,
    AttemptFailed,
    AttemptOutcome,
    AttemptSucceeded,
    JsonValue,
)
from orqestra.domain.kinds import check_job_kinds
from orqestra.domain.policy import FailureKind, classify_failure


class CancellationSignal:
    """A read-only view of the worker's cancellation event for one attempt.

    The worker owns the ``threading.Event`` and sets it once it has observed a
    committed cancellation request. A handler gets only this view: it can ask
    whether the event is set and wait for it, but the view has no way to set or
    clear it, and its event cannot be replaced. Python cannot prevent deliberate
    introspection, so the authority stays with the database: an attempt is
    recorded as cancelled only after a committed request (``next_task_state``).
    """

    __slots__ = ("_event",)
    _event: threading.Event

    def __init__(self, event: threading.Event) -> None:
        object.__setattr__(self, "_event", _event_of(event))

    def is_set(self) -> bool:
        """Whether the worker has observed a committed cancellation request."""
        return self._event.is_set()

    def wait(self, timeout: float | None = None) -> bool:
        """Wait up to ``timeout`` seconds (forever if ``None``); return ``is_set()``."""
        return self._event.wait(timeout)

    def __setattr__(self, name: str, value: object) -> NoReturn:
        msg = "a CancellationSignal is read-only"
        raise AttributeError(msg)

    def __delattr__(self, name: str) -> NoReturn:
        msg = "a CancellationSignal is read-only"
        raise AttributeError(msg)

    def __repr__(self) -> str:
        return f"CancellationSignal(set={self.is_set()})"


def _event_of(event: object) -> threading.Event:
    if not isinstance(event, threading.Event):
        msg = f"a CancellationSignal views a threading.Event, got {type(event).__name__}"
        raise TypeError(msg)
    return event


@dataclass(frozen=True, slots=True)
class TaskContext:
    """What a handler knows about the attempt it runs. There is no database connection.

    ``cancellation`` must be a ``CancellationSignal``, never the worker's event
    itself, so a handler cannot set it.

    ``stage`` is ``None`` for a plain task. ``inputs`` is set only for a combine task
    (stage 1 or more): its inputs' ``(task_key, result)`` pairs, in the order its
    payload lists them. The pairs are a tuple, but the results are not deep-frozen,
    so a handler must treat them as read-only, as it does its payload.

    ``routing_policy`` is the job's stored routing policy, set only when the worker
    read it before the handler started and the policy fits this worker (DEC-090):
    a worker with a usage sink, for a kind the sink covers. It is ``None`` otherwise,
    so a plain job's context is unchanged. The policy is frozen.

    ``shared`` is the job's shared data (PLAN-P1b), set only for a kind the registry
    declares in ``uses_shared`` and a job that has some; ``None`` otherwise. It is a
    ``dict`` or ``None``, nothing else: shared data is always a JSON object (the schema
    refuses anything else), so a ``None`` can only mean "no shared data", never a JSON
    ``null``. It is a fresh parse of the stored text for this attempt alone, on purpose:
    a handler may change it, and nothing it does reaches another attempt or task.
    """

    task_id: uuid.UUID
    attempt_id: uuid.UUID
    attempt_number: int
    kind: str
    cancellation: CancellationSignal
    stage: int | None = None
    inputs: tuple[tuple[str, JsonValue], ...] | None = None
    routing_policy: RoutingPolicy | None = None
    shared: JsonValue | None = None

    def __post_init__(self) -> None:
        _require_signal(self.cancellation)
        _check_stage_and_inputs(self.stage, self.inputs)
        policy: object = self.routing_policy  # an untyped caller may pass anything
        if policy is not None and not isinstance(policy, RoutingPolicy):
            msg = (
                "TaskContext.routing_policy must be a RoutingPolicy or None, "
                f"got {type(policy).__name__}"
            )
            raise TypeError(msg)
        shared: object = self.shared
        if shared is not None and type(shared) is not dict:
            # Named by its type only: the value is the job's data.
            msg = f"TaskContext.shared must be a dict or None, got {type(shared).__name__}"
            raise TypeError(msg)


def _check_stage_and_inputs(stage: object, inputs: object) -> None:
    if stage is not None and (type(stage) is not int or stage < 0):
        msg = f"TaskContext.stage must be None or a stage number of 0 or more, got {stage!r}"
        raise ValueError(msg)
    if inputs is None:
        return
    if stage is None or stage == 0:
        msg = "TaskContext.inputs are set only for a combine task (stage 1 or more)"
        raise ValueError(msg)
    if type(inputs) is not tuple or not all(
        type(pair) is tuple and len(pair) == 2 and type(pair[0]) is str for pair in inputs
    ):
        msg = "TaskContext.inputs must be a tuple of (task_key, result) pairs"
        raise TypeError(msg)


def _require_signal(cancellation: object) -> None:
    if not isinstance(cancellation, CancellationSignal):
        msg = (
            "TaskContext.cancellation must be a read-only CancellationSignal, "
            f"got {type(cancellation).__name__}"
        )
        raise TypeError(msg)


type Handler = Callable[[TaskContext, JsonValue], JsonValue]


@dataclass(frozen=True, slots=True)
class StagedHandlers:
    """The handlers of a staged job kind: ``part`` runs stage 0, ``combine`` every stage above.

    One combine handler serves every stage, so it receives part results at stage 1 and
    its own results above: a part and a combine step return the same type, and the
    merge must be associative. Its inputs arrive in the payload's order, so it need not
    be commutative. Both handlers are required, and each is checked as a plain handler is.
    """

    part: Handler
    combine: Handler

    def __post_init__(self) -> None:
        _check_handler("part", self.part)
        _check_handler("combine", self.combine)


class StageHandlerMissing(PermanentError):  # noqa: N818 - the name is the stored error_type
    """The worker's registry cannot serve the claimed task's stage; the task fails."""


class ResultTooLarge(PermanentError):  # noqa: N818 - the name is the stored error_type
    """A staged task's result is larger than its job's ``max_result_bytes``."""


def refuse_missing_stage(context: TaskContext, payload: JsonValue) -> JsonValue:
    """The fixed handler for a task whose stage the worker's registry cannot serve.

    A job kind is either staged or plain across a fleet. A worker registered the other
    way fails the task permanently, through the normal completion path, and keeps
    running.
    """
    if context.stage is None:
        reason = f"kind {context.kind!r} is registered as staged here; this task is plain"
    else:
        reason = (
            f"kind {context.kind!r} is registered as plain here; this task is of stage "
            f"{context.stage}"
        )
    raise StageHandlerMissing(reason)


class RouteUnavailable(PermanentError):  # noqa: N818 - the name is the stored error_type
    """This worker has no provider or call timeout for a route of the job's routing policy."""


class RoutingPolicyExceedsTiming(PermanentError):  # noqa: N818 - the name is the stored error_type
    """The job's routing policy does not fit this worker's call timeouts or execution time."""


ROUTE_UNAVAILABLE = "route_unavailable"
EXCEEDS_TIMING = "routing_policy_exceeds_timing"
_REFUSALS: dict[str, type[PermanentError]] = {
    ROUTE_UNAVAILABLE: RouteUnavailable,
    EXCEEDS_TIMING: RoutingPolicyExceedsTiming,
}
PROMPT_VERSION_DIFFERS = "prompt_version_differs"
_DETAILS: dict[str, str] = {PROMPT_VERSION_DIFFERS: "the prompt version differs"}


def refuse_routing_policy(
    code: str, worker_id: str, route_id: str | None, detail: str | None = None
) -> Handler:
    """The fixed handler for a task whose routing policy this worker cannot serve (DEC-090).

    ``code`` is a refusal code of ``orqestra.worker.usage.RefusalCode``, as its value:
    ``route_unavailable`` or ``routing_policy_exceeds_timing``. ``detail`` is a
    ``RefusalDetail`` value or ``None``; only ``prompt_version_differs`` exists, and
    only with ``route_unavailable``. The handler makes no provider call and raises
    the matching permanent error, so the task fails through the normal completion
    path, as ``refuse_missing_stage`` does, and the worker keeps running. Its message
    names the worker and the route (or the attempt's calls as a whole) and the
    detail's reason, never a value of the policy: not even a prompt version.
    """
    try:
        error = _REFUSALS[code]
    except KeyError:
        msg = "code must be a routing policy refusal code"
        raise ValueError(msg) from None
    if detail is not None and (detail not in _DETAILS or error is not RouteUnavailable):
        msg = "detail must be a route_unavailable refusal detail"
        raise ValueError(msg)
    what = "the attempt's calls" if route_id is None else f"route {route_id!r}"
    if error is RouteUnavailable:
        reason = f"worker {worker_id!r} cannot serve {what} of the job's routing policy"
        if detail is not None:
            reason += f": {_DETAILS[detail]}"
    else:
        reason = (
            f"worker {worker_id!r} cannot serve {what} of the job's routing policy "
            "within its timing"
        )

    def refuse(context: TaskContext, payload: JsonValue) -> JsonValue:
        raise error(reason)

    return refuse


class SharedDataNotAccepted(PermanentError):  # noqa: N818 - the name is the stored error_type
    """The task's job has shared data, and its kind does not accept any on this worker."""


def refuse_unaccepted_shared(context: TaskContext, payload: JsonValue) -> JsonValue:
    """The fixed handler for a task whose job has shared data its kind does not accept.

    A kind accepts shared data only if the registry lists it in ``uses_shared``. The data
    was meant for some handler, so running one without it could compute a wrong answer
    silently: the task fails permanently instead, through the normal completion path, and
    the worker keeps running (PLAN-P1b 2.3). No provider call is made. The message names
    the kind only, never the data or its size.
    """
    reason = f"job kind {context.kind!r} does not accept shared data; this task's job has some"
    raise SharedDataNotAccepted(reason)


class HandlerCancelled(Exception):  # noqa: N818 - it reports a stop, not an error
    """Raised by a handler that stopped because cancellation was requested.

    It ends the attempt as cancelled only if the worker had observed a request
    (``context.cancellation`` is set); otherwise it is an ordinary,
    unclassified failure.
    """


class InvalidHandlerResult(Exception):  # noqa: N818 - the name is the stored error_type
    """A handler returned a value that cannot be stored as a task's JSON result."""


@dataclass(frozen=True, slots=True)
class ControlPlaneSignal:
    """The handler raised a control-plane signal; no attempt outcome may be recorded.

    Such signals are not handler failures and are never classified (DEC-009):
    the worker must not complete the attempt for them. ``signal_type`` is the
    signal's qualified class name, for logs.
    """

    signal_type: str


type HandlerOutcome = AttemptOutcome | ControlPlaneSignal


type Registered = Handler | StagedHandlers


class HandlerRegistry(Mapping[str, Registered]):
    """An immutable map from exact job kinds to the handlers that run them.

    It needs at least one kind. Kinds follow the claim's rule (``check_job_kinds``)
    and match exactly. A kind maps to a handler (a plain kind) or to
    ``StagedHandlers`` (a staged kind). Each handler must be a synchronous callable:
    coroutine, generator and async-generator functions are refused. ``kinds`` is what
    a worker passes to ``claim_next_attempt``; there is no fallback handler.

    ``uses_shared`` names the registered kinds whose handlers accept a job's shared data
    (``TaskContext.shared``); a task of any other kind whose job has shared data fails
    with ``SharedDataNotAccepted`` (PLAN-P1b R2). The kinds follow the same rule and
    must be registered here.
    """

    __slots__ = ("_handlers", "_uses_shared")

    def __init__(
        self, handlers: Mapping[str, Registered], *, uses_shared: Iterable[str] = ()
    ) -> None:
        self._handlers = MappingProxyType(_checked_handlers(handlers))
        self._uses_shared = _checked_uses_shared(uses_shared, self._handlers)

    @property
    def kinds(self) -> tuple[str, ...]:
        """The supported job kinds, sorted, for ``claim_next_attempt(..., kinds=...)``."""
        return tuple(self._handlers)

    def handler_for(self, kind: str, stage: int | None) -> Handler:
        """The handler that runs a task of ``kind`` at ``stage`` (``None``: a plain task).

        ``part`` runs stage 0 and ``combine`` every stage above. A stage this registry
        cannot serve gets ``refuse_missing_stage``. A kind it does not hold raises
        ``KeyError``, as indexing does.
        """
        registered = self._handlers[kind]
        if isinstance(registered, StagedHandlers):
            if stage is None:
                return refuse_missing_stage
            return registered.part if stage == 0 else registered.combine
        return registered if stage is None else refuse_missing_stage

    def accepts_shared(self, kind: str) -> bool:
        """Whether a task of ``kind`` may be given its job's shared data.

        A kind this registry does not hold raises ``KeyError``, as indexing does.
        """
        if kind not in self._handlers:
            raise KeyError(kind)
        return kind in self._uses_shared

    def __getitem__(self, kind: str) -> Registered:
        return self._handlers[kind]

    def __iter__(self) -> Iterator[str]:
        return iter(self._handlers)

    def __len__(self) -> int:
        return len(self._handlers)

    def __repr__(self) -> str:
        if not self._uses_shared:
            return f"HandlerRegistry(kinds={list(self._handlers)!r})"
        return (
            f"HandlerRegistry(kinds={list(self._handlers)!r}, "
            f"uses_shared={sorted(self._uses_shared)!r})"
        )


def _checked_uses_shared(uses_shared: object, handlers: Mapping[str, Registered]) -> frozenset[str]:
    """The kinds that accept shared data, checked as claim kinds and registered here."""
    if isinstance(uses_shared, str | bytes) or not isinstance(uses_shared, Iterable):
        msg = f"uses_shared must be an iterable of job kinds, not {type(uses_shared).__name__}"
        raise TypeError(msg)
    kinds = tuple(uses_shared)
    if not kinds:
        return frozenset()
    checked = check_job_kinds(kinds)
    unknown = sorted(set(checked) - set(handlers))
    if unknown:
        msg = f"uses_shared names kinds without a registered handler: {unknown!r}"
        raise ValueError(msg)
    return frozenset(checked)


def _checked_handlers(handlers: object) -> dict[str, Registered]:
    """The handlers by kind, in kind order, checked; raise for anything else.

    A ``StagedHandlers`` value checked its two handlers when it was built.
    """
    if not isinstance(handlers, Mapping):
        msg = f"handlers must map job kinds to handlers, got {type(handlers).__name__}"
        raise TypeError(msg)
    kinds = check_job_kinds(handlers.keys())
    for kind in kinds:
        if not isinstance(handlers[kind], StagedHandlers):
            _check_handler(f"kind {kind!r}", handlers[kind])
    return {kind: cast(Registered, handlers[kind]) for kind in kinds}


def _check_handler(name: str, handler: object) -> None:
    if not callable(handler):
        msg = f"the handler for {name} must be callable, got {type(handler).__name__}"
        raise TypeError(msg)
    if (
        inspect.iscoroutinefunction(handler)
        or inspect.isasyncgenfunction(handler)
        or inspect.isgeneratorfunction(handler)
    ):
        msg = f"the handler for {name} must be a synchronous function that returns its result"
        raise TypeError(msg)


def run_handler(handler: Handler, context: TaskContext, payload: JsonValue) -> HandlerOutcome:
    """Call ``handler`` and return the outcome of what it did; never raise for it.

    Cancellation counts as observed if ``context.cancellation`` is set when
    the handler has finished.
    """
    try:
        result = handler(context, payload)
    except BaseException as raised:  # control-plane signals become ControlPlaneSignal
        return outcome_of_exception(raised, cancellation_observed=context.cancellation.is_set())
    try:
        return outcome_of_result(result)
    except Exception as unchecked:  # a backstop: the result's own code raised while checked
        reason = f"result could not be checked ({type(unchecked).__name__})"
        return _failure(InvalidHandlerResult(reason))


def outcome_of_result(result: object) -> AttemptOutcome:
    """``AttemptSucceeded`` for a valid JSON result; otherwise an ``InvalidHandlerResult`` failure.

    A valid result is built only from ``None``, ``bool``, ``int``, finite
    ``float``, ``str``, ``list`` and ``dict`` with ``str`` keys (exact types,
    so nothing is silently converted on the way to ``jsonb``), with no NUL
    character or unpaired surrogate in any string, no cycle, and nesting
    shallow enough to check.

    The outcome holds a checked copy: new lists and dicts with the same keys,
    order and immutable scalar values, so it equals the result as JSON but is
    not the handler's object, and nothing done to that object afterwards can
    change it. A coroutine or generator returned by mistake is reported and
    never run; an unstarted native coroutine is closed, which runs none of its
    code and avoids a "never awaited" warning. Other awaitables are left alone.
    """
    try:
        snapshot = _snapshot(result, "result", set())
        json.dumps(snapshot, allow_nan=False)  # what jsonb storage will need, e.g. int size
    except InvalidHandlerResult as invalid:
        return _failure(invalid)
    except RecursionError:
        return _failure(InvalidHandlerResult("result is nested too deeply to store"))
    except ValueError as unencodable:
        return _failure(InvalidHandlerResult(f"result cannot be encoded as JSON: {unencodable}"))
    return AttemptSucceeded(snapshot)


def outcome_of_exception(exc: BaseException, *, cancellation_observed: bool) -> HandlerOutcome:
    """The outcome of a handler that raised ``exc``.

    A ``BaseException`` that is not an ``Exception`` is a ``ControlPlaneSignal``
    and is never classified. ``HandlerCancelled`` is ``AttemptCancelled`` only
    if cancellation was observed. Any other exception is classified by
    ``AttemptFailed.from_exception``.
    """
    if not isinstance(exc, Exception):
        return ControlPlaneSignal(_qualified_name(type(exc)))
    if isinstance(exc, HandlerCancelled) and cancellation_observed:
        return AttemptCancelled()
    return _failure(exc)


def storable_text(text: str) -> str:
    """``text`` as PostgreSQL can store it: NUL and unpaired surrogates written as escapes.

    The mapping is deterministic, so the stored text is exactly what was sent.
    """
    return text.replace("\x00", "\\u0000").encode("utf-8", "backslashreplace").decode("utf-8")


def _failure(exc: Exception) -> AttemptFailed:
    """``exc`` as a stored failure, built so that the exception's own code cannot break it.

    ``AttemptFailed.from_exception`` calls ``str(exc)``, which runs the exception's
    ``__str__``. If that raises, the message is a fixed text naming only the type of
    what it raised; if classifying raises, the failure is unclassified.
    """
    try:
        kind = classify_failure(exc)
    except Exception:
        kind = FailureKind.UNCLASSIFIED
    try:
        message = str(exc) or None
    except Exception as unreadable:
        message = f"the exception's message could not be read ({type(unreadable).__name__})"
    return AttemptFailed(
        kind,
        storable_text(_qualified_name(type(exc))),
        None if message is None else storable_text(message),
    )


def _qualified_name(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def _snapshot(value: object, path: str, containers: set[int]) -> JsonValue:
    """A checked copy of ``value``: new lists and dicts, the same immutable scalars.

    Raise ``InvalidHandlerResult`` unless ``value`` is a storable JSON value.
    ``containers`` holds the ids of the lists and dicts being copied above
    ``value``, to refuse cycles.
    """
    kind = type(value)
    if value is None or kind is bool or kind is int:
        return cast(JsonValue, value)
    if kind is float:
        if not math.isfinite(cast(float, value)):
            msg = f"{path} is {value}, which JSON cannot represent"
            raise InvalidHandlerResult(msg)
        return cast(float, value)
    if kind is str:
        _check_text(cast(str, value), path)
        return cast(str, value)
    if kind is list or kind is dict:
        if id(value) in containers:
            msg = f"{path} contains itself"
            raise InvalidHandlerResult(msg)
        containers.add(id(value))
        copy: JsonValue
        # Each container's entries are taken in one step (a C-level copy under
        # the GIL), so another thread still changing it cannot break the copy.
        if kind is list:
            items = list(cast(list[object], value))
            copy = [
                _snapshot(item, f"{path}[{index}]", containers) for index, item in enumerate(items)
            ]
        else:
            entries: dict[str, JsonValue] = {}
            for key, item in list(cast(dict[object, object], value).items()):
                if type(key) is not str:
                    # Named by its type only: a key's repr is its own code, and can raise.
                    msg = f"{path} has a {type(key).__name__} key; JSON keys are strings"
                    raise InvalidHandlerResult(msg)
                _check_text(key, f"a key of {path}")
                entries[key] = _snapshot(item, f"{path}[{key!r}]", containers)
            copy = entries
        containers.discard(id(value))
        return copy
    if inspect.iscoroutine(value) and inspect.getcoroutinestate(value) == inspect.CORO_CREATED:
        value.close()  # an unstarted coroutine has no frame to run: closing executes nothing
    if inspect.isawaitable(value) or inspect.isgenerator(value):
        msg = f"{path} is a {kind.__name__}; handlers must be synchronous and return their result"
        raise InvalidHandlerResult(msg)
    msg = f"{path} is a {kind.__name__}, not a JSON value"
    raise InvalidHandlerResult(msg)


def _check_text(text: str, path: str) -> None:
    if "\x00" in text:
        msg = f"{path} contains a NUL character, which PostgreSQL cannot store"
        raise InvalidHandlerResult(msg)
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        msg = f"{path} contains an unpaired surrogate, which is not valid Unicode"
        raise InvalidHandlerResult(msg) from None


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
