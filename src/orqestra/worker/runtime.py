"""The single-slot worker runtime: a supervisor and one handler thread at a time (DEC-045).

The supervisor runs on the calling thread and alone uses one autocommit
database connection. It claims a task of a supported kind, runs its handler on
a separate thread, renews the attempt's lease while the handler runs, sweeps
for expired attempts while idle or busy, and records the handler's outcome.
It never claims again until the previous task is settled.

Every supervisor database call is bounded by ``statement_timeout`` and, on the
client side, by the watchdog's operation guard; a running handler is bounded
by the ownership guard (``fence``). When the supervisor cannot establish that
it still owns a running task, it ends the process and recovery (a live worker's
sweep, ``revoke_next_expired``) decides.

An idle call (DEC-074), made while no handler runs or awaits settlement (a claim,
or an idle sweep step), that runs past its bound does not end the process. The
watchdog shuts that connection's socket; the call fails, its connection is
discarded, and the worker logs ``idle_operation_abandoned``, backs off with
jitter and tries again on a fresh connection. An outcome the call returned is
still honoured. An abandoned claim's statement may still commit on the server,
so no claim is sent until that backend is confirmed gone
(``pg_terminate_backend``, matched by pid and start), and then none for one
lease, as after a lost claim answer. After ``idle_stall_limit`` idle stalls in
a row the worker ends itself (exit 4); a call made while it owns a task ends it
at once, as before (DEC-045).

When a completion's answer is lost, the supervisor keeps the handler's outcome
and reconciles it from PostgreSQL's evidence (DEC-047): the completion
committed, the attempt still runs and the same outcome is written again, or
recovery revoked it. The handler never runs again for it. If that cannot be
established before the attempt's deadline, the process ends.

Cancellation is cooperative (DEC-048): when a heartbeat shows that a
cancellation request has committed, the supervisor stops renewing, moves the
fence to the end of the grace period, and sets the attempt's cancellation
event, which the handler sees through its read-only ``CancellationSignal``.
Notice arrives only with a heartbeat, so it is not guaranteed before the
grace period ends.

Shutdown is graceful and bounded (DEC-049). ``request_stop`` only sets a flag
and wakes the supervisor; the supervisor latches the request at its next step,
and from then on sends no claim, starts no handler and starts no sweep. A task
it already holds is drained: heartbeats, completion and reconciliation go on,
and the watchdog's drain guard ends the process (exit 9) if the task is not
settled within ``shutdown_timeout`` of the latch. Shutdown never cancels or
fails a task and writes nothing; an abandoned attempt is left to recovery.
``shutdown.py`` turns SIGTERM and SIGINT into stop requests.

Provider usage (DEC-059). With a ``UsageSink`` (``Worker(usage=sink)``), the
supervisor also writes the provider call records of the sink's kinds to the usage
ledger, one at a time, each in one guarded call: an intent before its call, a
result after it. A due heartbeat comes first, and a record waits while the next
heartbeat is due within one database bound, as sweeps do; records come before
sweeps and go on while a stopping worker drains. A retryable error is retried, a
lost answer replayed with the same key, and anything the worker cannot record in
time ends the process; a ledger failure is never the handler's outcome. While the
handler waits, the ownership fence stays armed before the attempt's deadline, so
in practice the fence ends the process first (exit 3, no call made, nothing
recorded for the attempt); exit 8 (``usage_intent_unrecorded``,
``usage_result_unrecorded``) is the supervisor's backstop behind it. The
completion closes such an attempt's capture (``complete(n)`` when every confirmed
intent has a confirmed result, ``incomplete`` otherwise), and sweeps close
revoked attempts of those kinds at T3. Without a sink nothing changes.

``orqestra worker run`` starts a worker from the command line (DEC-051);
there is no production service or workload handler yet.
"""

import contextlib
import hashlib
import logging
import math
import os
import select
import socket
import threading
import time
import uuid
import weakref
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Any, NoReturn

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from orqestra.calls.route_policy import RoutingPolicy
from orqestra.domain.jobs import Attempt, AttemptFailed, AttemptOutcome, AttemptSucceeded, JsonValue
from orqestra.domain.leases import check_duration
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.persistence._shared import owned_transaction
from orqestra.persistence.jobs import get_task
from orqestra.persistence.lifecycle import (
    AttemptCompletion,
    AttemptFinishedError,
    AttemptRevocation,
    AttemptRevokedError,
    CancellationRequestedError,
    CompletionEvidence,
    LeaseExpiredError,
    NotFoundError,
    StaleAttemptError,
    WorkerMismatchError,
    claim_next_attempt,
    complete_attempt,
    read_completion_evidence,
    renew_lease_at,
    revoke_next_expired,
)
from orqestra.persistence.provider_usage import (
    CallIntent,
    CallIntentNotFoundError,
    CallResult,
    CaptureNotCompleteError,
    CaptureState,
    CaptureTier,
    ClosedBy,
    Recorded,
    StoredCall,
    StoredResult,
    UsageClosure,
    UsageReplayConflictError,
    record_call_intent,
    record_call_result,
)
from orqestra.persistence.routing_policies import read_routing_policy
from orqestra.persistence.shared_data import read_job_for_attempt, read_shared_text
from orqestra.persistence.stages import (
    CombineInputsInvalid,
    combine_input_keys,
    combine_inputs,
    measure_result,
    read_combine_inputs,
)
from orqestra.worker.fence import ExitCode, Guard, Watchdog, end_process, local_deadline
from orqestra.worker.handlers import (
    CancellationSignal,
    ControlPlaneSignal,
    HandlerOutcome,
    HandlerRegistry,
    ResultTooLarge,
    StagedHandlers,
    TaskContext,
    outcome_of_exception,
    refuse_routing_policy,
    refuse_unaccepted_shared,
    run_handler,
)
from orqestra.worker.settings import WorkerSettings, server_milliseconds
from orqestra.worker.shared_cache import SharedCache
from orqestra.worker.usage import (
    Refusal,
    Reply,
    UsageRequest,
    UsageSink,
    policy_fits_worker,
    usage_handoff_bound,
)

logger = logging.getLogger("orqestra.worker")

Conn = psycopg.Connection[Any]

# Server errors after which the transaction certainly rolled back and the same
# write may be tried again: serialization failure, deadlock, lock not
# available, statement timeout.
RETRYABLE_SQLSTATES = frozenset({"40001", "40P01", "55P03", "57014"})

# Heartbeat errors after which the attempt can no longer be renewed: its
# ownership is lost or about to be, so a running handler must be stopped.
_OWNERSHIP_LOST = (
    LeaseExpiredError,
    AttemptRevokedError,
    StaleAttemptError,
    WorkerMismatchError,
    AttemptFinishedError,
    NotFoundError,
)


class ConnectionUnavailable(Exception):  # noqa: N818 - it names a state, not an error kind
    """The supervisor could not connect; nothing was sent to the database."""


@dataclass(frozen=True, slots=True)
class Backend:
    """A supervisor connection's server process: its pid and its start, which a reused
    pid never shares."""

    pid: int
    started: datetime


class OperationAbandoned(Exception):  # noqa: N818 - it names what happened, not an error kind
    """An idle call ran past its bound and its connection was shut (DEC-074).

    ``sent`` says the call itself had been sent and failed after the abort: its
    statement may still be running on the server process ``backend`` (``None`` if that
    process could not be identified).
    """

    def __init__(self, operation: str, backend: Backend | None, *, sent: bool = False) -> None:
        super().__init__(operation)
        self.operation = operation
        self.backend = backend
        self.sent = sent


# The calls that are idle when no handler runs or awaits settlement (DEC-074): past
# their bound they are abandoned and retried, not fatal. Every other call keeps
# DEC-045's fail-fast, including the reads of a claimed task not yet started.
IDLE_OPERATIONS = frozenset({"claim", "revoke_next_expired", "settle_abandoned"})
# The connection's own server process, read once per connection, before its first
# abortable claim (DEC-074).
_BACKEND = (
    "SELECT pg_backend_pid(), backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
)
# Ends an abandoned claim's server process and waits for it, up to the given milliseconds.
# No row: the process is gone. A reused pid has another start, so it is never touched.
_TERMINATE = (
    "SELECT pg_terminate_backend(pid, %s) FROM pg_stat_activity "
    "WHERE pid = %s AND backend_start = %s"
)


def _identify(conn: Conn) -> Backend | None:
    # In its own transaction, so backend_start is decoded in UTC (DEC-067).
    with owned_transaction(conn, "identify_backend") as cur:
        row = cur.execute(_BACKEND).fetchone()
    return None if row is None else Backend(int(row[0]), row[1])


def _terminate_backend(conn: Conn, backend: Backend, wait_ms: int) -> bool:
    """Whether ``backend`` is certainly gone: never listed, or terminated within the wait."""
    with owned_transaction(conn, "settle_abandoned") as cur:
        row = cur.execute(_TERMINATE, (wait_ms, backend.pid, backend.started)).fetchone()
    return row is None or bool(row[0])


class _Abort:
    """The watchdog's abort for one idle call: it shuts that call's socket (DEC-074).

    ``shutdown(2)`` on a duplicate descriptor ends the socket for both, touches no
    libpq state, and returns at once, so it is safe from the watchdog thread; the
    supervisor's blocked read then fails. The descriptor is attached after the
    connection is open and detached before it is closed, under one lock, so an abort
    can never reach a descriptor number that has since been reused.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._fd: int | None = None
        self.fired = False

    def attach(self, fd: int) -> bool:
        """Watch ``fd``; ``False`` if the abort has already fired."""
        with self._lock:
            if self.fired:
                return False
            self._fd = fd
            return True

    def detach(self) -> None:
        with self._lock:
            self._fd = None

    def __call__(self) -> None:
        with self._lock:
            self.fired = True
            if self._fd is None:
                return
            try:
                duplicate = socket.socket(fileno=os.dup(self._fd))
            except OSError:
                return
            try:
                duplicate.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass  # already shut, or not a socket: the backstop still bounds the call
            finally:
                duplicate.close()


class UncontrolledExitError(RuntimeError):
    """``SystemExit`` with a success code escaped the supervisor without a controlled stop.

    ``run`` raises this instead, so an unexpected exit can never end the
    process with status 0 (DEC-049).
    """


class Step(StrEnum):
    """What the supervisor does next."""

    HEARTBEAT = "heartbeat"
    COMPLETE = "complete"
    USAGE = "usage"  # write the provider usage record a running handler waits on (DEC-059)
    SWEEP = "sweep"
    CLAIM = "claim"
    STOP = "stop"
    ABANDON = "abandon"  # a stopping worker's drain deadline passed with its task unsettled
    WAIT = "wait"


@dataclass(frozen=True, slots=True)
class Timing:
    """The supervisor's schedule at one instant; all times are on the local clock."""

    now: float
    running: bool  # a handler thread is executing
    completing: bool  # a handler has finished and its outcome is not yet settled
    stopping: bool  # a stop request has been latched (DEC-049)
    drain_due: float | None  # while a stopping worker holds a task: its drain deadline
    heartbeat_due: float | None  # None: the lease is no longer renewed
    completion_due: float
    sweep_due: float  # a sweep in progress is due at once
    claim_due: float
    sweep_reserve: float  # the time one database step may take (db_operation_timeout)
    # When the usage record a running handler waits on is due; None: none waits (DEC-059).
    usage_due: float | None = None
    # The armed ownership deadline while a handler runs; None: none is armed (DEC-070).
    fence_due: float | None = None
    # When the running attempt's last heartbeat call returned; None: none yet (DEC-070).
    heartbeat_ended: float | None = None


def next_step(timing: Timing) -> tuple[Step, float]:
    """The supervisor's next step, and for ``WAIT`` how many seconds to wait.

    A drain deadline that has passed comes first: the task is abandoned.
    Then, in order: a finished handler's completion; a running handler's
    heartbeat; the usage record it waits on (DEC-059); a recovery sweep step;
    then, only when idle, a stop or a claim. While a handler runs, a usage
    write and a sweep step start only if they can take their full
    ``sweep_reserve`` and still end before the next heartbeat is due (always,
    once renewals have stopped). A step that was already due when the last
    heartbeat ended, and still does not fit that way, may also start if it and
    a heartbeat after it can both take their full ``sweep_reserve`` and still
    end before the ownership fence (DEC-070). The first never delays a
    heartbeat; the second delays one by at most one ``sweep_reserve`` and never
    past the point where it could still be confirmed, so a heartbeat that takes
    nearly its whole bound cannot hold every other step back, and a step that
    falls due between heartbeats still waits for the next one as before. A
    usage record is written while a stopping worker
    drains; a stopping worker starts no sweep and no claim (DEC-049). Every
    wait is finite and positive, and the supervisor's wake pipe can end it
    sooner.
    """
    t = timing
    if t.drain_due is not None and t.now >= t.drain_due:
        return Step.ABANDON, 0.0
    if t.completing:
        if t.now >= t.completion_due:
            return Step.COMPLETE, 0.0
        return Step.WAIT, _until(t, t.completion_due)
    if t.running:
        heartbeat = t.heartbeat_due
        if heartbeat is not None and t.now >= heartbeat:
            return Step.HEARTBEAT, 0.0
        # The latest due time a step may have and still start now.
        if heartbeat is None or heartbeat - t.now >= t.sweep_reserve:
            due_by = math.inf  # it ends before the next heartbeat is due
        elif (
            t.fence_due is not None
            and t.heartbeat_ended is not None
            and t.fence_due - t.now >= 2 * t.sweep_reserve
        ):
            due_by = t.heartbeat_ended  # it and a heartbeat after it end before the fence
        else:
            due_by = -math.inf
        usage = t.usage_due
        if usage is not None and t.now >= usage and usage <= due_by:
            return Step.USAGE, 0.0
        sweeping = not t.stopping
        if sweeping and t.now >= t.sweep_due and t.sweep_due <= due_by:
            return Step.SWEEP, 0.0
        # Work held back for the heartbeat waits for it; otherwise wake for whichever is due.
        wakes = [] if heartbeat is None else [heartbeat]
        if usage is not None and usage > t.now:
            wakes.append(usage)
        if sweeping and t.sweep_due > t.now:
            wakes.append(t.sweep_due)
        return Step.WAIT, _until(t, *wakes)
    if t.stopping:
        return Step.STOP, 0.0
    if t.now >= t.sweep_due:
        return Step.SWEEP, 0.0
    if t.now >= t.claim_due:
        return Step.CLAIM, 0.0
    return Step.WAIT, min(t.sweep_due, t.claim_due) - t.now


def _until(t: Timing, *wakes: float) -> float:
    """Seconds until the earliest of ``wakes`` and the drain deadline, if any."""
    due = [*wakes] if t.drain_due is None else [*wakes, t.drain_due]
    if not due:  # pragma: no cover - a stopping worker that holds a task has a drain deadline
        return t.sweep_reserve
    return min(due) - t.now


class CompletionError(StrEnum):
    """How a database error raised while recording an outcome is treated."""

    AMBIGUOUS = "ambiguous"  # the connection broke: the write may or may not have committed
    RETRY = "retry"  # nothing committed, and the same write is worth trying again
    REJECTED = "rejected"  # rolled back, and the database refuses a valid outcome


def classify_completion_error(
    exc: psycopg.Error | ConnectionUnavailable, *, connection_closed: bool
) -> CompletionError:
    """Classify a database error from ``complete_attempt``; it is never a handler failure.

    A failed connect sent nothing. Without a working connection or a server
    error code, the client cannot know whether the commit happened. With one,
    the transaction rolled back.
    """
    if isinstance(exc, ConnectionUnavailable):
        return CompletionError.RETRY
    if connection_closed or exc.sqlstate is None:
        return CompletionError.AMBIGUOUS
    if exc.sqlstate in RETRYABLE_SQLSTATES:
        return CompletionError.RETRY
    return CompletionError.REJECTED


def supervisor_connect_timeout(settings: WorkerSettings) -> int:
    """The supervisor's ``connect_timeout`` in whole seconds: ``max(2, ceil(bound) + 1)``.

    The one source of the value: ``supervisor_conninfo`` sends it and an idle call's
    backstop waits for it. It is at least a second above every bound of a second or
    more, so a connect that a frozen server stalls fails after the idle abort's
    deadline, never in a tie with it; at a whole-second bound ``ceil(bound)`` alone
    would expire together with the abort. Under a second it is 2, the least libpq
    honours.
    """
    return max(2, math.ceil(settings.db_operation_timeout.total_seconds()) + 1)


def supervisor_conninfo(database_url: str, settings: WorkerSettings) -> str:
    """``database_url`` with the supervisor's server-side bounds added.

    In whole milliseconds, rounded up (``server_milliseconds``):

    - ``statement_timeout`` is ``db_operation_timeout``;
    - ``lock_timeout`` is ``lock_timeout``, shorter, so that an ordinary lock
      wait fails with ``55P03``, which every supervisor path treats as
      unconfirmed and retries, rather than running into the watchdog's operation
      guard (DEC-050). This protects ordinary lock waits; it is not a timing
      guarantee: the guard bounds the whole call, so earlier statements of the
      same transaction, the network and scheduling can use up the difference,
      and the guard may still end the process first;
    - ``idle_in_transaction_session_timeout`` is ``db_operation_timeout``. Every
      supervisor transaction runs inside one guarded call, so a supervisor still
      running never sits idle in a transaction that long. A frozen, killed or cut
      off one may: PostgreSQL then ends its session, rolling the transaction
      back and releasing its locks, so recovery can proceed (DEC-050).

    ``connect_timeout`` is ``supervisor_connect_timeout``: whole seconds, at least a
    second above the bound and never under 2. Existing ``options``, such as a
    ``search_path``, are kept. These bound ordinary slow calls only: a stalled call
    is ended by the watchdog's operation guard.
    """
    statement = server_milliseconds(settings.db_operation_timeout)
    bounds = (
        f"-c statement_timeout={statement} "
        f"-c lock_timeout={server_milliseconds(settings.lock_timeout)} "
        f"-c idle_in_transaction_session_timeout={statement}"
    )
    existing = conninfo_to_dict(database_url).get("options")
    options = f"{existing} {bounds}" if existing else bounds
    return make_conninfo(
        database_url,
        options=options,
        connect_timeout=str(supervisor_connect_timeout(settings)),
        application_name="orqestra-worker",
    )


def connect_supervisor(database_url: str, settings: WorkerSettings) -> Conn:
    """Open the supervisor's autocommit connection with its server-side bounds."""
    return psycopg.connect(supervisor_conninfo(database_url, settings), autocommit=True)


def new_worker_id() -> str:
    """A worker ID unique to this process start: host, process ID and a random suffix."""
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


type Terminate = Callable[[ExitCode, str, str, Mapping[str, str]], NoReturn]


def _lease(attempt: Attempt) -> tuple[datetime, datetime]:
    if attempt.lease_expires_at is None or attempt.deadline_at is None:  # pragma: no cover
        msg = f"attempt {attempt.id} has no lease"  # every claim since migration 0002 has one
        raise RuntimeError(msg)
    return attempt.lease_expires_at, attempt.deadline_at


@dataclass(slots=True)
class _Usage:
    """What the supervisor confirmed of one attempt's provider calls (DEC-059)."""

    intents: set[int] = field(default_factory=set)  # call_seq of each committed intent
    results: set[int] = field(default_factory=set)  # call_seq of each committed result
    # An intent whose write may have committed was withdrawn unconfirmed.
    unknown: bool = False

    def closure(self, attempt_id: uuid.UUID) -> UsageClosure:
        """The worker's closure: complete exactly when every confirmed intent has its result."""
        if self.unknown or self.intents != self.results:
            return UsageClosure(
                attempt_id=attempt_id,
                capture=CaptureState.INCOMPLETE,
                closed_by=ClosedBy.WORKER,
                capture_tier=CaptureTier.T3,
            )
        return UsageClosure(
            attempt_id=attempt_id,
            capture=CaptureState.COMPLETE,
            closed_by=ClosedBy.WORKER,
            capture_tier=CaptureTier.T3,
            call_count=len(self.intents),
        )


@dataclass(slots=True)
class _Running:
    """The one task this worker holds, from its claim until its outcome is settled."""

    attempt: Attempt
    context: Mapping[str, str]
    anchor: float  # the local clock just before the claim was sent
    token: int  # the ownership guard's token
    thread: threading.Thread
    done: threading.Event
    outcome: list[HandlerOutcome]
    # Set once a heartbeat has confirmed a committed cancellation request; the
    # handler sees it only through its read-only CancellationSignal (DEC-048).
    cancel: threading.Event
    heartbeat_due: float | None
    completion_due: float = 0.0
    heartbeat_ended: float | None = None  # when the last heartbeat call returned (DEC-070)
    # An earlier write of this outcome may have committed: read the evidence
    # before writing again (DEC-047).
    uncertain: bool = False
    # Set for an attempt of a usage sink's kind: its confirmed records (DEC-059).
    usage: _Usage | None = None
    # The latest confirmed exchange with the database: the local clock read before it
    # was sent and the database instant it answered with. None: the claim (DEC-075).
    reference: tuple[float, datetime] | None = None
    # A staged task's stage and job; None for a plain task (DEC-083).
    stage: int | None = None
    job_id: uuid.UUID | None = None
    # The outcome every completion write records, fixed once before the first of them:
    # a staged success is measured first and may become ResultTooLarge (DEC-083, F3).
    fixed: AttemptOutcome | None = None

    def local(self, instant: datetime) -> float:
        """A database instant of this attempt on the local clock, never later than it.

        It is mapped from the latest confirmed exchange: the claim, then each confirmed
        renewal or cancellation. A database clock step or drift before that exchange
        therefore never carries into the mapping (DEC-075).
        """
        anchor, database = self.reference or (self.anchor, self.attempt.started_at)
        return local_deadline(anchor=anchor, started_at=database, instant=instant)


@dataclass(frozen=True, slots=True)
class _Held:
    """A claim that may hold an attempt whose handler never started (DEC-049)."""

    attempt: Attempt | None  # None: the claim's answer was lost
    until: float  # the local clock by which its lease has certainly ended


def _close_pipe(*fds: int) -> None:
    for fd in fds:
        os.close(fd)


# The longest timeout select.poll accepts: a C int of milliseconds, about 24.8 days.
_LONGEST_POLL_MS = 2**31 - 1


class _Wake:
    """A nonblocking self-pipe that ends the supervisor's waits early (DEC-049).

    The handler thread when it ends, ``request_stop`` and, through
    ``signal.set_wakeup_fd``, the C-level signal handler of whichever thread
    receives a signal each write one byte. Writing takes no Python lock, so a
    signal handler may do it. The supervisor empties the pipe before it reads
    any state and then waits on it, so a wake that comes after the read ends
    the wait at once, and none is lost.

    The descriptors are closed only once this object is garbage. While
    anything can still write to them (the worker, its handler thread, a signal
    handler holding the worker), they stay open, so no write can ever reach a
    closed or reused descriptor.
    """

    def __init__(self) -> None:
        read_fd, write_fd = os.pipe()
        os.set_blocking(read_fd, False)
        os.set_blocking(write_fd, False)
        self.read_fd, self.write_fd = read_fd, write_fd
        self._poll = select.poll()
        self._poll.register(read_fd, select.POLLIN)
        weakref.finalize(self, _close_pipe, read_fd, write_fd)

    def notify(self) -> None:
        with contextlib.suppress(BlockingIOError):  # full: a wake is already pending
            os.write(self.write_fd, b"\0")

    def drain(self) -> None:
        with contextlib.suppress(BlockingIOError):  # empty
            while os.read(self.read_fd, 4096):
                pass

    def wait(self, seconds: float) -> None:
        """Wait up to ``seconds`` (rounded up to whole milliseconds), or until woken.

        ``poll`` takes a C ``int`` of milliseconds, so a longer wait is cut to
        ``_LONGEST_POLL_MS`` (about 24.8 days) and returns early; the supervisor
        then reads its schedule again and waits for the rest. A negative timeout
        would make ``poll`` wait forever, so one below zero is a check that does
        not wait.
        """
        self._poll.poll(max(0, min(math.ceil(seconds * 1000), _LONGEST_POLL_MS)))


@dataclass(slots=True)
class _Sweep:
    due: float
    started: float = 0.0
    left: int = 0  # revocations left in the sweep in progress; 0 when none is


@dataclass(slots=True)
class _Schedule:
    sweep: _Sweep
    claim_due: float
    running: _Running | None = field(default=None)


def _route_timeouts(route_timeouts: object, usage: UsageSink | None) -> Mapping[str, timedelta]:
    """A read-only copy of a worker's call timeout per route; empty when none are given.

    Given only with a usage sink, for routes the sink maps, each a positive duration.
    No message quotes a route id or a value.
    """
    if route_timeouts is None:
        return MappingProxyType({})
    if usage is None:
        msg = "route_timeouts needs a usage sink: the routes are the sink's"
        raise ValueError(msg)
    if not isinstance(route_timeouts, Mapping):
        msg = f"route_timeouts must map route ids to timedelta, got {type(route_timeouts).__name__}"
        raise TypeError(msg)
    copied: dict[str, timedelta] = {}
    for route, timeout in route_timeouts.items():
        if not isinstance(route, str) or route not in usage.routes:
            msg = "route_timeouts names a route the usage sink does not map"
            raise ValueError(msg)
        check_duration("route call timeout", timeout)
        copied[route] = timeout
    return MappingProxyType(copied)


class Worker:
    """A single-slot worker: claims, runs and records one task at a time.

    ``connect`` opens a new supervisor connection in autocommit mode (see
    ``connect_supervisor``). ``clock``, ``watchdog`` and ``terminate`` are
    injectable for tests; by default ``terminate`` ends the process. ``run``
    works until ``request_stop`` is latched; a worker runs once.

    ``usage``, if given, is the ``UsageSink`` whose records this worker writes
    (DEC-059). Every kind it names must be in ``registry``; it is bound to this
    worker. Without it nothing is written to the usage ledger.

    ``route_timeouts``, given only with ``usage``, is this worker's own call timeout
    for each route its sink maps. A claimed task of a kind the sink covers has its
    job's routing policy read before the handler starts and checked against the sink
    and these timeouts (``policy_fits_worker``); a policy this worker cannot serve
    fails the task through a fixed refusing handler (DEC-090). Without
    ``route_timeouts`` no policy route has a timeout here, so every policy job of a
    sink kind is refused as ``route_unavailable``; jobs without a policy run as before.
    """

    def __init__(
        self,
        *,
        registry: HandlerRegistry,
        settings: WorkerSettings,
        connect: Callable[[], Conn],
        worker_id: str | None = None,
        clock: Callable[[], float] = time.monotonic,
        watchdog: Watchdog | None = None,
        terminate: Terminate = end_process,
        usage: UsageSink | None = None,
        route_timeouts: Mapping[str, timedelta] | None = None,
    ) -> None:
        if usage is not None:
            if not isinstance(usage, UsageSink):  # an untyped caller may pass anything
                kind = type(usage).__name__  # type: ignore[unreachable]
                msg = f"usage must be a UsageSink, got {kind}"
                raise TypeError(msg)
            if not set(usage.kinds) <= set(registry.kinds):
                msg = "every kind of the usage sink must have a registered handler"
                raise ValueError(msg)
        timeouts = _route_timeouts(route_timeouts, usage)
        self.worker_id = worker_id or new_worker_id()
        self._registry = registry
        self._settings = settings
        self._policy = settings.lease_policy
        self._retry_policy = settings.retry_policy
        self._connect = connect
        self._clock = clock
        self._watchdog = watchdog or Watchdog(clock=clock)
        self._terminate = terminate
        self._conn: Conn | None = None
        now = clock()
        self._schedule = _Schedule(sweep=_Sweep(due=now), claim_due=now)
        self._wake = _Wake()
        self._stop_requested = False  # set by request_stop; read by the supervisor only
        self._stopping_at: float | None = None  # the latch (DEC-049)
        self._drain_due: float | None = None
        self._drain_token: int | None = None
        self._held: _Held | None = None
        self._backend: Backend | None = None  # the open connection's server process
        self._abandoned: Backend | None = None  # an abandoned claim's, until it is gone
        self._idle_stalls = 0  # idle calls abandoned in a row (DEC-074)
        self._finished = False
        self._usage = usage
        self._route_timeouts = timeouts
        # Jobs' shared data, by job (PLAN-P1b 2.3): a hit sends no statement.
        self._shared_cache = SharedCache(settings.shared_cache_bytes)
        if usage is not None:
            usage.bind(clock=clock, wake=self._wake.notify)

    def request_stop(self) -> None:
        """Ask the worker to stop; the supervisor latches the request at its next step.

        Safe from a signal handler and from any thread: it sets a flag and
        writes one byte to the wake pipe, and takes no lock. It never cancels
        or fails the task the worker holds (DEC-049).
        """
        self._stop_requested = True
        self._wake.notify()

    @property
    def finished(self) -> bool:
        """Whether ``run`` has returned through a controlled stop."""
        return self._finished

    @property
    def wakeup_fd(self) -> int:
        """The wake pipe's write end, for ``signal.set_wakeup_fd`` (``shutdown.py``)."""
        return self._wake.write_fd

    def run(self) -> None:
        """Work until a stop request is latched; a task already started is drained first.

        It returns only through a controlled stop: no handler is running, and
        each one this worker started has ended as PostgreSQL confirmed. A claim
        whose handler never started may still hold an attempt; that is logged
        (``stopped_with_unstarted_claim``) and left to recovery. Anything else
        ends the process or raises (DEC-049).
        """
        self._watchdog.start()
        self._event(logging.INFO, "worker_started", f"kinds={list(self._registry.kinds)}")
        try:
            while True:
                self._wake.drain()  # before any state is read, so no wake is lost
                self._observe_stop()
                step, seconds = next_step(self._timing())
                if step is Step.STOP:
                    self._stopped()
                    return
                if step is Step.WAIT:
                    self._wake.wait(seconds)
                elif step is Step.ABANDON:
                    self._terminate(
                        ExitCode.SHUTDOWN,
                        "drain_deadline_passed",
                        "the drain deadline passed before the task was settled; recovery decides",
                        self._require_running().context,
                    )
                elif step is Step.HEARTBEAT:
                    held = self._require_running()
                    self._heartbeat(held)
                    held.heartbeat_ended = self._clock()
                elif step is Step.COMPLETE:
                    self._complete(self._require_running())
                elif step is Step.USAGE:
                    self._serve_usage(self._require_running())
                elif step is Step.SWEEP:
                    self._sweep()
                else:
                    self._claim()
        except BaseException as exc:
            running = self._schedule.running
            if running is not None and not running.done.is_set():
                # Nothing would supervise the handler any more: end the process.
                self._terminate(
                    ExitCode.FENCED,
                    "supervisor_failed",
                    "the supervisor stopped while a handler ran",
                    running.context,
                )
            if isinstance(exc, SystemExit) and exc.code in (None, 0):
                # Never a silent success: only a controlled stop returns.
                msg = "SystemExit with a success code ended the supervisor without a stop"
                raise UncontrolledExitError(msg) from exc
            raise
        finally:
            self._close()
            self._watchdog.stop(self._bound())

    # --- stopping -------------------------------------------------------------

    def _observe_stop(self) -> bool:
        """Latch a stop request, the shutdown's linearization point; True once latched.

        From the latch on, the supervisor sends no claim and starts no handler
        or sweep. A task it already holds, including one whose handler started
        after the request but before this read, is drained: the drain guard
        ends the process unless it is settled within ``shutdown_timeout``.
        """
        if self._stopping_at is None and self._stop_requested:
            self._stopping_at = now = self._clock()
            running = self._schedule.running
            if running is None:
                self._event(logging.INFO, "shutdown_requested", "idle")
            else:
                timeout = self._settings.shutdown_timeout.total_seconds()
                self._drain_due = now + timeout
                self._drain_token = self._watchdog.arm(
                    Guard.DRAIN, self._drain_due, running.context
                )
                self._event(
                    logging.INFO,
                    "shutdown_requested",
                    f"draining: the task has {timeout}s to settle",
                    running.context,
                )
        return self._stopping_at is not None

    def _stopped(self) -> None:
        if self._abandoned is not None:
            self._event(
                logging.WARNING,
                "stopped_with_uncertain_claim",
                "an abandoned claim's backend was not confirmed gone; if the claim "
                "committed, recovery revokes that attempt once its lease ends, using one "
                "attempt of its task's budget",
            )
        held = self._held
        if held is not None and self._clock() < held.until:
            # Exit 0 does not mean every claim is settled: say which one is not.
            if held.attempt is None:
                self._event(
                    logging.WARNING,
                    "stopped_with_uncertain_claim",
                    "a claim's answer was lost; if it committed, recovery revokes that attempt "
                    "once its lease ends, using one attempt of its task's budget",
                )
            else:
                lease_expires_at, _ = _lease(held.attempt)
                self._event(
                    logging.WARNING,
                    "stopped_with_unstarted_claim",
                    f"generation={held.attempt.attempt_number} "
                    f"lease_expires_at={lease_expires_at.isoformat()}: its handler never "
                    "started; recovery revokes it once its lease ends, using one attempt of its "
                    "task's budget",
                    self._context(held.attempt),
                )
        self._finished = True
        self._event(logging.INFO, "worker_stopped")

    # --- scheduling -----------------------------------------------------------

    def _timing(self) -> Timing:
        running = self._schedule.running
        busy = running is not None and not running.done.is_set()
        request = self._waiting_usage() if busy else None
        return Timing(
            now=self._clock(),
            running=busy,
            completing=running is not None and not busy,
            stopping=self._stopping_at is not None,
            drain_due=self._drain_due,
            heartbeat_due=running.heartbeat_due if running is not None else None,
            completion_due=running.completion_due if running is not None else 0.0,
            sweep_due=self._schedule.sweep.due,
            claim_due=self._schedule.claim_due,
            sweep_reserve=self._bound(),
            usage_due=None if request is None else request.due,
            fence_due=self._watchdog.deadline(Guard.OWNERSHIP) if busy else None,
            heartbeat_ended=running.heartbeat_ended if busy and running is not None else None,
        )

    def _waiting_usage(self) -> UsageRequest | None:
        """The usage record the running handler waits on, if it is of a sink's kind."""
        running = self._schedule.running
        if self._usage is None or running is None or running.usage is None:
            return None
        return self._usage.pending()

    # --- claiming and running ---------------------------------------------------

    def _claim(self) -> None:
        if self._abandoned is not None:
            self._settle_abandoned()  # no claim while an abandoned one may still commit
            return
        anchor = self._clock()
        poll = self._settings.poll_interval.total_seconds()
        try:
            attempt = self._call(
                "claim",
                lambda conn: claim_next_attempt(
                    conn, self.worker_id, kinds=self._registry.kinds, policy=self._policy
                ),
                {},
            )
        except OperationAbandoned as abandoned:
            if abandoned.sent and abandoned.backend is None:
                # Sent, but its server process is unknown, so it cannot be ended: take
                # the lost-claim hold, as for a lost claim answer (DEC-046, DEC-074).
                self._event(logging.WARNING, "claim_uncertain", "abandoned; backend unknown")
                until = self._clock() + self._policy.lease.total_seconds()
                self._held = _Held(None, until)
                self._schedule.claim_due = until
            else:
                self._abandoned = abandoned.backend  # None: the claim was never sent
            self._idle_stall("claim")
            return
        # No ValueError is caught here, on purpose. The claim's only ValueError sources are
        # initial_lease, which the settings rule out (DEC-070's century rule: now +
        # execution_timeout stays representable for a century, so only a database clock
        # a century ahead of this one could reach it), and check_job_kinds, which the
        # registry's kinds have already passed. Were one ever raised, it would not be
        # skipped: _claim runs only while the worker is idle, and a supervisor failing
        # while idle just raises, so run() ends loudly with the traceback.
        except (psycopg.Error, ConnectionUnavailable) as exc:
            if classify_completion_error(exc, connection_closed=self._conn is None) is (
                CompletionError.AMBIGUOUS
            ):
                # The claim may have committed. Claim nothing else until any such
                # attempt's lease has certainly ended; recovery then takes it back.
                self._event(logging.WARNING, "claim_uncertain", type(exc).__name__)
                until = self._clock() + self._policy.lease.total_seconds()
                self._held = _Held(None, until)
                self._schedule.claim_due = until
            else:
                self._event(logging.WARNING, "claim_failed", type(exc).__name__)
                self._schedule.claim_due = self._clock() + poll
            return
        returned = self._clock()
        self._idle_stalls = 0
        if attempt is None:
            self._schedule.claim_due = returned + poll
            return
        context = self._context(attempt)
        self._event(
            logging.INFO, "attempt_claimed", f"generation={attempt.attempt_number}", context
        )
        # A stop is looked for after each database call of this step, so it is
        # latched no more than one call after it was requested (DEC-049).
        if self._stopping_before_start(attempt, returned, context):
            return
        try:
            task = self._call("read_task", lambda conn: get_task(conn, attempt.task_id), context)
            if task is not None and self._stopping_before_start(attempt, returned, context):
                return
            # The job and its shared data's size in one statement, as get_job's read was
            # (PLAN-P1b R1): no job gains a database step, and a plain job no new failure.
            read = (
                None
                if task is None
                else self._call(
                    "read_job", lambda conn: read_job_for_attempt(conn, task.job_id), context
                )
            )
            if task is None or read is None or read[0].kind not in self._registry:
                self._terminate(
                    ExitCode.DEFECT,
                    "claimed_task_unreadable",
                    "a claimed task, its job or its handler is missing",
                    context,
                )
            job, shared_size = read
            refuse_shared = self._shared_refused(job.kind, shared_size, task.job_id, context)
            policy = None
            inputs = None
            shared = None
            if refuse_shared:
                # The task fails with SharedDataNotAccepted before any other read: it
                # needs neither its policy, its inputs nor its data.
                pass
            elif self._usage is not None and job.kind in self._usage.kinds:
                # A pre-start read like read_task and read_job (DEC-090): an error holds
                # the attempt below, and a call past its bound ends the process in _call.
                # A worker without a sink, or a kind its sink does not cover, reads nothing.
                policy = self._read_policy(task.job_id, context)
            if not refuse_shared and self._loads_inputs(job.kind, task.stage):
                # A third read in this phase, beside read_task and read_job (DEC-083, F2).
                # Only a combine task whose kind is staged here loads; the refusing
                # handler (a plain kind here) needs no inputs. As after read_job, _start
                # looks for a stop before the handler starts.
                inputs = self._load_inputs(task.job_id, task.payload, context)
            if shared_size is not None and not refuse_shared:
                shared = self._load_shared(task.job_id, context)
        except (psycopg.Error, ConnectionUnavailable) as exc:
            # Without its payload, its inputs or its shared data the handler cannot run;
            # nothing was cached for a failed read (S9).
            self._event(logging.ERROR, "claimed_task_not_started", type(exc).__name__, context)
            self._hold(attempt, returned)
            return
        if not self._start(
            attempt,
            anchor,
            context,
            task.payload,
            job.kind,
            task.stage,
            job_id=task.job_id,
            inputs=inputs,
            policy=policy,
            shared=shared,
            refuse_shared=refuse_shared,
        ):
            self._hold(attempt, returned)

    def _shared_refused(
        self,
        kind: str,
        size: int | None,
        job_id: uuid.UUID,
        context: Mapping[str, str],
    ) -> bool:
        """Whether a task of ``kind`` must fail for shared data it does not accept (pure).

        ``size`` is the job's shared data size from the job read, ``None`` for none
        (PLAN-P1b 2.3's table). A size over the schema's bound cannot be stored, so it is
        a defect (exit 7), naming the job only.
        """
        if size is None:
            return False
        if size > MAX_SHARED_DATA_BYTES:
            self._terminate(
                ExitCode.DEFECT,
                "shared_data_invalid",
                f"the stored shared data of job {job_id} is over the schema's bound",
                context,
            )
        return not self._registry.accepts_shared(kind)

    def _load_shared(self, job_id: uuid.UUID, context: Mapping[str, str]) -> JsonValue:
        """This attempt's own copy of the job's shared data: a fresh parse of its text.

        A cache hit sends no statement. A miss reads the text in one supervisor call
        (operation ``read_shared``) under the operation guard: a database error
        propagates to ``_claim``, which holds the attempt and caches nothing, and a
        call past ``db_operation_timeout`` ends the process (exit 4) in ``_call``. The
        row is immutable, so a cached text never needs invalidating (PLAN-P1b 2.3). A
        row the job read saw but this read cannot find, or a text the cache refuses,
        is a defect (exit 7), naming the job only. The parse for every attempt is
        deliberate: a frozen view shared by all attempts would change the types a
        handler sees.
        """
        cache = self._shared_cache
        if job_id not in cache:
            text = self._call("read_shared", lambda conn: read_shared_text(conn, job_id), context)
            if text is None:
                self._terminate(
                    ExitCode.DEFECT,
                    "shared_data_invalid",
                    f"the shared data of job {job_id} was not found after its job read",
                    context,
                )
            try:
                cache.put(job_id, text)
            except (TypeError, ValueError):
                self._terminate(
                    ExitCode.DEFECT,
                    "shared_data_invalid",
                    f"the stored shared data of job {job_id} cannot be cached",
                    context,
                )
        return cache.get(job_id)

    def _refusal(self, policy: RoutingPolicy | None, kind: str) -> Refusal | None:
        """Why this worker cannot serve ``policy`` for a ``kind`` task, or ``None`` (pure)."""
        if policy is None or self._usage is None:
            return None
        return policy_fits_worker(
            policy, self._usage, self._settings, self._route_timeouts, kind=kind
        )

    def _read_policy(self, job_id: uuid.UUID, context: Mapping[str, str]) -> RoutingPolicy | None:
        """The claimed task's job's routing policy, or ``None``; a broken one is a defect.

        Database errors propagate to ``_claim``, which holds the attempt; a call past
        ``db_operation_timeout`` ends the process (exit 4) in ``_call``. A stored policy
        whose label or document does not check can only come from a defect (0008's
        table is append-only and written by ``submit_job`` alone), so it ends the
        process, naming the job only.
        """
        try:
            return self._call(
                "read_policy", lambda conn: read_routing_policy(conn, job_id), context
            )
        except ValueError:
            self._terminate(
                ExitCode.DEFECT,
                "routing_policy_unreadable",
                f"the stored routing policy of job {job_id} does not check",
                context,
            )

    def _loads_inputs(self, kind: str, stage: int | None) -> bool:
        """Whether a claimed task of ``kind`` at ``stage`` is a combine task this worker runs."""
        return stage is not None and stage > 0 and isinstance(self._registry[kind], StagedHandlers)

    def _load_inputs(
        self, job_id: uuid.UUID, payload: JsonValue, context: Mapping[str, str]
    ) -> tuple[tuple[str, JsonValue], ...]:
        """The combine task's inputs in its payload's order; a broken input is a defect.

        Database errors propagate to ``_claim``, which holds the attempt; a call past
        ``db_operation_timeout`` ends the process (exit 4) in ``_call``.
        """
        try:
            keys = combine_input_keys(payload)
        except CombineInputsInvalid as invalid:
            self._terminate(ExitCode.DEFECT, "combine_inputs_invalid", str(invalid), context)
        rows = self._call(
            "read_inputs", lambda conn: read_combine_inputs(conn, job_id, keys), context
        )
        try:
            return combine_inputs(keys, rows)
        except CombineInputsInvalid as invalid:
            self._terminate(ExitCode.DEFECT, "combine_inputs_invalid", str(invalid), context)

    def _settle_abandoned(self) -> None:
        """End an abandoned claim's server process, then hold claims for one lease.

        Once the process is gone its claim either committed before now or never
        will, so the lost-claim hold (no claim until now + lease) covers any attempt
        it made. Until then nothing is claimed, and every try that cannot confirm it
        counts as an idle stall (DEC-074).
        """
        backend = self._abandoned
        assert backend is not None
        wait_ms = max(1, math.floor(self._bound() * 500))  # half the bound
        try:
            gone = self._call(
                "settle_abandoned",
                lambda conn: _terminate_backend(conn, backend, wait_ms),
                {},
            )
        except OperationAbandoned:
            self._idle_stall("settle_abandoned")
            return
        except (psycopg.Error, ConnectionUnavailable) as exc:
            self._event(logging.WARNING, "abandoned_claim_unsettled", type(exc).__name__)
            self._idle_stall("settle_abandoned")
            return
        if not gone:
            self._event(
                logging.WARNING, "abandoned_claim_unsettled", f"backend {backend.pid} still runs"
            )
            self._idle_stall("settle_abandoned")
            return
        self._abandoned = None
        self._idle_stalls = 0
        self._event(
            logging.WARNING,
            "claim_uncertain",
            f"an abandoned claim's backend {backend.pid} is gone; if the claim committed, "
            "recovery takes that attempt back once its lease ends",
        )
        until = self._clock() + self._policy.lease.total_seconds()
        self._held = _Held(None, until)
        self._schedule.claim_due = until

    def _idle_stall(self, operation: str, context: Mapping[str, str] | None = None) -> None:
        """Count one abandoned idle call; back off, or end the process at the limit."""
        self._idle_stalls += 1
        stalls = self._idle_stalls
        if stalls >= self._settings.idle_stall_limit:
            self._terminate(
                ExitCode.STALLED,
                "idle_stall_limit_reached",
                f"{stalls} idle database calls in a row ran past their bound",
                {**self._base_context(), **(context or {}), "operation": operation},
            )
        wait = self._idle_backoff(stalls)
        self._event(
            logging.WARNING,
            "idle_operation_abandoned",
            f"operation={operation} consecutive={stalls} retry_in={wait:.3f}s",
            context,
        )
        due = self._clock() + wait
        self._schedule.claim_due = max(self._schedule.claim_due, due)
        sweep = self._schedule.sweep
        sweep.left = 0  # a sweep in progress ends here
        sweep.due = max(sweep.due, due)

    def _idle_backoff(self, stalls: int) -> float:
        """The wait after the ``stalls``-th idle stall in a row, in [capped / 2, capped]:
        ``capped = min(8, 2 ** (stalls - 1)) * db_operation_timeout``, its jitter keyed by
        the worker and the count (DEC-053's shape)."""
        capped = self._bound() * min(8, 1 << (min(stalls, 4) - 1))
        digest = hashlib.sha256(f"{self.worker_id}:{stalls}".encode()).digest()
        fraction = int.from_bytes(digest[:8], "big") / 2**64
        return capped / 2 + capped / 2 * fraction

    def _stopping_before_start(
        self, attempt: Attempt, returned: float, context: Mapping[str, str]
    ) -> bool:
        """True, holding ``attempt`` unstarted, if a stop is latched before its handler starts."""
        if not self._observe_stop():
            return False
        self._event(logging.WARNING, "claimed_task_not_started", "stopping", context)
        self._hold(attempt, returned)
        return True

    def _hold(self, attempt: Attempt, returned: float) -> None:
        """Claim nothing else until ``attempt``'s lease has certainly ended.

        The attempt was claimed but not started; it stays running in the
        database until recovery revokes it. ``returned`` is the local clock
        after the claim's answer arrived, later than the claim instant, so
        this waits at least until the real end of the lease.
        """
        lease_expires_at, _ = _lease(attempt)
        until = local_deadline(
            anchor=returned, started_at=attempt.started_at, instant=lease_expires_at
        )
        self._held = _Held(attempt, until)
        self._schedule.claim_due = until

    def _start(
        self,
        attempt: Attempt,
        anchor: float,
        context: Mapping[str, str],
        payload: JsonValue,
        kind: str,
        stage: int | None = None,
        *,
        job_id: uuid.UUID | None = None,
        inputs: tuple[tuple[str, JsonValue], ...] | None = None,
        policy: RoutingPolicy | None = None,
        shared: JsonValue | None = None,
        refuse_shared: bool = False,
    ) -> bool:
        """Start the handler under the ownership guard; False if it must not start.

        It must not start once a stop is latched (this is the last read before
        ``thread.start``), or if too little of the lease is left.
        """
        if self._observe_stop():
            self._event(logging.WARNING, "claimed_task_not_started", "stopping", context)
            return False
        lease_expires_at, _ = _lease(attempt)
        deadline = (
            local_deadline(anchor=anchor, started_at=attempt.started_at, instant=lease_expires_at)
            - self._margin()
        )
        if deadline <= self._clock():
            # Too little of the lease is left to run the handler safely.
            self._event(logging.ERROR, "claimed_task_not_started", "lease too short", context)
            return False
        token = self._watchdog.arm(Guard.OWNERSHIP, deadline, context)
        # A stage this registry cannot serve runs the fixed refusing handler (DEC-043 note),
        # and so does a routing policy this worker cannot serve (DEC-090).
        # The refusals in order: shared data the kind does not accept, then a routing
        # policy this worker cannot serve, then a stage it cannot serve; each fails the
        # task permanently through the normal completion path (PLAN-P1b 2.3, DEC-090).
        handler = self._registry.handler_for(kind, stage)
        refusal = self._refusal(policy, kind)
        if refuse_shared:
            handler = refuse_unaccepted_shared
            policy = None
        elif refusal is not None:
            handler = refuse_routing_policy(
                refusal.code.value, self.worker_id, refusal.route_id, refusal.detail
            )
            policy = None  # a refused policy never reaches a handler
        cancel = threading.Event()  # this attempt's own, unset until a request is confirmed
        task_context = TaskContext(
            attempt.task_id,
            attempt.id,
            attempt.attempt_number,
            kind,
            CancellationSignal(cancel),
            stage=stage,
            inputs=inputs,
            routing_policy=policy,
            shared=shared,
        )
        done = threading.Event()
        outcome: list[HandlerOutcome] = []
        wake = self._wake
        usage = None
        if self._usage is not None and kind in self._usage.kinds:
            # The handler's wait for a usage record ends, at the latest, five database
            # bounds after the attempt's deadline D. While heartbeats succeed or are not
            # due, that is strictly later than the supervisor's worst case, D + 4 bounds
            # (a retry due at D may still wait for a step in progress and a heartbeat,
            # lose a write's answer, and fail its immediate replay before it gives up).
            # Heartbeats that keep failing are retried within one bound, which holds
            # usage writes back as it holds sweeps, so exit 8 may never come; then the
            # ownership fence, which the lease's cap keeps before D, or this backstop
            # ends the process. In a real process the fence ends it first either way.
            _, deadline_at = _lease(attempt)
            local_end = local_deadline(
                anchor=anchor, started_at=attempt.started_at, instant=deadline_at
            )
            handoff = usage_handoff_bound(self._settings).total_seconds()
            backstop = local_end + handoff + 2 * self._bound()
            self._usage.begin(attempt.id, cancel=cancel, backstop=backstop, context=context)
            usage = _Usage()

        def execute() -> None:
            try:
                outcome.append(run_handler(handler, task_context, payload))
            finally:
                self._watchdog.disarm(token)  # the protected execution has ended
                done.set()
                wake.notify()  # the supervisor records the outcome at once

        thread = threading.Thread(
            target=execute, name=f"orqestra-handler-{attempt.id}", daemon=True
        )
        self._schedule.running = _Running(
            attempt=attempt,
            context=context,
            anchor=anchor,
            token=token,
            thread=thread,
            done=done,
            outcome=outcome,
            cancel=cancel,
            heartbeat_due=anchor + self._settings.heartbeat_interval.total_seconds(),
            usage=usage,
            stage=stage,
            job_id=job_id,
        )
        thread.start()
        self._event(logging.INFO, "handler_started", f"kind={kind}", context)
        return True

    # --- heartbeats -----------------------------------------------------------------

    def _heartbeat(self, running: _Running) -> None:
        attempt = running.attempt
        sent = self._clock()
        try:
            renewal = self._call(
                "renew_lease",
                lambda conn: renew_lease_at(
                    conn,
                    attempt.id,
                    generation=attempt.attempt_number,
                    worker_id=self.worker_id,
                    policy=self._policy,
                ),
                running.context,
            )
        except CancellationRequestedError as exc:
            # A committed request (renew_lease read it under the attempt lock): the
            # lease now ends with the grace period, sooner or later than the lease
            # last confirmed (DEC-040), and nothing renews it again. Move the fence
            # exactly there first, so fencing holds whatever follows; then tell the
            # handler. False means the handler has ended: the completion decides.
            running.heartbeat_due = None
            if exc.now is not None:
                running.reference = (sent, exc.now)  # map from this exchange (DEC-075)
            self._watchdog.move_to(
                running.token, running.local(exc.lease_expires_at) - self._margin()
            )
            running.cancel.set()
            self._withdraw_intent(running)
            self._event(
                logging.WARNING,
                "cancellation_requested",
                f"renewals stop; the handler is told; grace_end={exc.lease_expires_at.isoformat()}",
                running.context,
            )
            return
        except _OWNERSHIP_LOST as exc:
            if running.done.is_set():
                running.heartbeat_due = None  # the handler has ended; the completion decides
                return
            self._terminate(
                ExitCode.FENCED,
                "ownership_lost",
                f"the attempt can no longer be renewed: {type(exc).__name__}",
                running.context,
            )
        except (psycopg.Error, ConnectionUnavailable) as exc:
            # Unconfirmed: the local deadline stays where the last confirmed
            # lease put it. Try again soon; the watchdog fences if this never succeeds.
            running.heartbeat_due = self._clock() + self._bound()
            self._event(
                logging.WARNING, "heartbeat_unconfirmed", type(exc).__name__, running.context
            )
            return
        running.attempt = renewal.attempt
        # Map the renewed lease from this renewal, not the claim, and set the fence
        # exactly there: earlier too, if a clock step made the old one late (DEC-075).
        running.reference = (sent, renewal.now)
        lease_expires_at, _ = _lease(renewal.attempt)
        self._watchdog.move_to(running.token, running.local(lease_expires_at) - self._margin())
        running.heartbeat_due = sent + self._settings.heartbeat_interval.total_seconds()
        self._event(logging.DEBUG, "lease_renewed", "", running.context)

    # --- completion -------------------------------------------------------------------

    def _complete(self, running: _Running) -> None:
        running.thread.join(self._bound())
        if running.thread.is_alive() or not running.outcome:
            self._terminate(
                ExitCode.DEFECT,
                "handler_thread_unsettled",
                "the handler thread ended without an outcome",
                running.context,
            )
        outcome = running.outcome[0]
        if isinstance(outcome, ControlPlaneSignal):
            # Never classified and never recorded (DEC-009); recovery decides.
            self._terminate(
                ExitCode.HANDLER_ABORTED,
                "handler_aborted",
                f"the handler raised {outcome.signal_type}; nothing was recorded",
                running.context,
            )
        fixed = self._fixed_outcome(running, outcome)
        if fixed is not None:  # None: the measure failed and is tried again later
            self._record(running, fixed)

    def _fixed_outcome(self, running: _Running, outcome: AttemptOutcome) -> AttemptOutcome | None:
        """The outcome every completion write of this attempt records, fixed once (DEC-083).

        A staged task's success is first measured as it would be stored: over its job's
        ``max_result_bytes`` it becomes a permanent ``ResultTooLarge`` failure. This
        happens before the first completion write and never after one, so the write and
        every rewrite after a lost answer carry the same outcome (DEC-047). A failed
        measuring read wrote nothing and is tried again; a data error is a defect,
        because ``run_handler`` already refused what ``jsonb`` cannot store.
        """
        if running.fixed is not None:
            return running.fixed
        job_id = running.job_id
        if running.stage is None or job_id is None or not isinstance(outcome, AttemptSucceeded):
            running.fixed = outcome
            return outcome
        result = outcome.result
        try:
            measured = self._call(
                "measure_result",
                lambda conn: measure_result(conn, job_id, result),
                running.context,
            )
        except (psycopg.Error, ConnectionUnavailable) as exc:
            if isinstance(exc, psycopg.Error) and (
                (exc.sqlstate or "").startswith("22")
                or classify_completion_error(exc, connection_closed=self._conn is None)
                is CompletionError.REJECTED
            ):
                self._terminate(
                    ExitCode.DEFECT,
                    "result_unmeasurable",
                    f"the database refused to measure the result ({exc.sqlstate})",
                    running.context,
                )
            self._retry_later(running, "result_unmeasured", type(exc).__name__)
            return None
        if measured is None:
            self._terminate(
                ExitCode.DEFECT,
                "result_unmeasurable",
                "the staged task's job has no staged_jobs row",
                running.context,
            )
        size, bound = measured
        fixed: AttemptOutcome = outcome
        if size > bound:
            too_large = outcome_of_exception(
                ResultTooLarge(
                    f"the result is {size} bytes, over the job's max_result_bytes of {bound}"
                ),
                cancellation_observed=False,
            )
            if not isinstance(too_large, AttemptFailed):  # an Exception is never a signal
                self._terminate(
                    ExitCode.DEFECT,
                    "result_unmeasurable",
                    "ResultTooLarge did not map to a failure",
                    running.context,
                )
            fixed = too_large
            self._event(
                logging.WARNING, "result_too_large", f"bytes={size} bound={bound}", running.context
            )
        running.fixed = fixed
        return fixed

    def _record(self, running: _Running, outcome: AttemptOutcome) -> None:
        """Record the outcome; after a lost answer, reconcile it from the evidence first."""
        if running.uncertain:
            evidence = self._read_evidence(running, outcome)
            if evidence is None:
                return  # the read failed; tried again later, within the deadline
            if evidence is CompletionEvidence.MATCHES:
                self._event(
                    logging.INFO, "completion_reconciled", "it had committed", running.context
                )
                self._settled()
                return
            if evidence is CompletionEvidence.REVOKED:
                self._event(logging.WARNING, "outcome_discarded", "revoked", running.context)
                self._settled()
                return
            if evidence is not CompletionEvidence.RUNNING:
                self._terminate(
                    ExitCode.DEFECT,
                    "completion_conflicts",
                    f"the recorded completion is {evidence.value}",
                    running.context,
                )
            # Still running: nothing committed, so write the same outcome again. A
            # stop requested during the read is latched before that write (DEC-049).
            self._observe_stop()
        attempt = running.attempt
        # The same closure on every write and rewrite: its replay is identical (DEC-047).
        closure = None if running.usage is None else running.usage.closure(attempt.id)

        def write(conn: Conn) -> AttemptCompletion:
            if closure is None:
                return complete_attempt(
                    conn,
                    attempt.id,
                    generation=attempt.attempt_number,
                    outcome=outcome,
                    retry_policy=self._retry_policy,
                )
            return complete_attempt(
                conn,
                attempt.id,
                generation=attempt.attempt_number,
                outcome=outcome,
                retry_policy=self._retry_policy,
                usage_closure=closure,
            )

        try:
            completion = self._call("complete_attempt", write, running.context)
        except (AttemptRevokedError, StaleAttemptError, AttemptFinishedError, NotFoundError) as exc:
            if running.uncertain:
                # A rejection cannot tell an earlier write that committed from one
                # that did not (the generation is checked first): ask the evidence.
                running.completion_due = self._clock()
                return
            if isinstance(exc, AttemptRevokedError | StaleAttemptError):
                # Ownership ended before this completion: its outcome does not count.
                self._event(
                    logging.WARNING, "outcome_discarded", type(exc).__name__, running.context
                )
                self._settled()
                return
            self._terminate(
                ExitCode.DEFECT,
                "completion_refused",
                f"the completion was refused: {type(exc).__name__}",
                running.context,
            )
        except (
            ValueError,
            RuntimeError,
            CaptureNotCompleteError,
            UsageReplayConflictError,
        ) as exc:
            self._terminate(
                ExitCode.DEFECT,
                "completion_refused",
                f"the completion was refused: {type(exc).__name__}",
                running.context,
            )
        except (psycopg.Error, ConnectionUnavailable) as exc:
            self._completion_failed(running, exc)
            return
        self._event(
            logging.INFO,
            "attempt_completed",
            f"attempt={completion.attempt.state.value} task={completion.task.state.value}",
            running.context,
        )
        self._settled()

    def _read_evidence(
        self, running: _Running, outcome: AttemptOutcome
    ) -> CompletionEvidence | None:
        """The completion evidence, or None after a failed read (retried later)."""
        attempt = running.attempt
        try:
            return self._call(
                "read_completion_evidence",
                lambda conn: read_completion_evidence(
                    conn, attempt.id, generation=attempt.attempt_number, outcome=outcome
                ),
                running.context,
            )
        except (psycopg.Error, ConnectionUnavailable) as exc:
            self._retry_later(running, "evidence_unread", type(exc).__name__)
            return None

    def _completion_failed(
        self, running: _Running, exc: psycopg.Error | ConnectionUnavailable
    ) -> None:
        kind = classify_completion_error(exc, connection_closed=self._conn is None)
        if kind is CompletionError.REJECTED:
            sqlstate = exc.sqlstate if isinstance(exc, psycopg.Error) else None
            self._terminate(
                ExitCode.DEFECT,
                "completion_rejected",
                f"the database rejected a valid outcome ({sqlstate})",
                running.context,
            )
        if kind is CompletionError.AMBIGUOUS:
            # The answer was lost: the write may have committed. Keep the outcome,
            # never rerun the handler, and reconcile from the evidence on a fresh
            # connection (DEC-047).
            first = not running.uncertain
            running.uncertain = True
            self._close()
            if first:  # always read the evidence once, at once, whatever the deadline
                running.completion_due = self._clock()
                self._event(logging.WARNING, "completion_ambiguous", "reconciling", running.context)
                return
            self._retry_later(running, "completion_ambiguous", "again")
            return
        self._retry_later(running, "completion_retry", type(exc).__name__)

    def _retry_later(self, running: _Running, event: str, detail: str) -> None:
        """Schedule the next completion step, or end the process once the deadline has passed.

        The bound is the attempt's execution deadline on the local clock. An
        outcome that may already have been recorded ends the process as
        ambiguous; one that certainly was not, as unrecorded.
        """
        _, deadline_at = _lease(running.attempt)
        if self._clock() >= running.local(deadline_at):
            if running.uncertain:
                self._terminate(
                    ExitCode.AMBIGUOUS,
                    "reconciliation_unresolved",
                    "whether the completion committed could not be established before the "
                    "attempt's deadline",
                    running.context,
                )
            self._terminate(
                ExitCode.UNRECORDED,
                "completion_unrecorded",
                "the outcome could not be recorded before the attempt's deadline",
                running.context,
            )
        running.completion_due = self._clock() + self._bound()
        self._event(logging.WARNING, event, detail, running.context)

    def _settled(self) -> None:
        if self._usage is not None:
            self._usage.end()  # a no-op unless the settled attempt was the sink's
        self._schedule.running = None
        self._schedule.claim_due = self._clock()
        if self._drain_token is not None:
            # Settled while stopping: the drain guard has done its job (DEC-049).
            self._watchdog.disarm(self._drain_token)
            self._drain_token = self._drain_due = None

    # --- provider usage (DEC-059) ------------------------------------------------------------

    def _serve_usage(self, running: _Running) -> None:
        """Write the usage record the handler waits on, and answer it once it committed.

        An intent is answered only after its row committed while the attempt was
        still running, so a call is never made unrecorded or after ownership
        ended. A result is always written; it is never withdrawn. A ledger failure
        is never the handler's: it is retried, replayed, or ends the process.
        """
        sink, usage = self._usage, running.usage
        request = self._waiting_usage()
        if sink is None or usage is None or request is None:  # pragma: no cover - scheduled
            return
        if request.is_intent and running.cancel.is_set():
            self._withdraw_intent(running)  # never taken once cancellation is known
            return
        context = {**running.context, "call_seq": str(request.call_seq)}
        record = request.record
        stored_intent: Recorded[StoredCall] | None = None
        stored_result: Recorded[StoredResult] | None = None
        try:
            if isinstance(record, CallIntent):
                intent: CallIntent = record
                stored_intent = self._call(
                    "record_call_intent", lambda conn: record_call_intent(conn, intent), context
                )
            else:
                result: CallResult = record
                stored_result = self._call(
                    "record_call_result", lambda conn: record_call_result(conn, result), context
                )
        except (
            NotFoundError,
            CallIntentNotFoundError,
            UsageReplayConflictError,
            RuntimeError,
        ) as exc:
            self._terminate(
                ExitCode.DEFECT,
                "usage_write_rejected",
                f"the usage ledger refused a record: {type(exc).__name__}",
                context,
            )
        except (psycopg.Error, ConnectionUnavailable) as exc:
            self._usage_failed(running, request, exc, context)
            return
        if stored_intent is not None:
            if not stored_intent.created and not request.uncertain:
                # Nothing of ours could have written it: the attempt's numbering is shared.
                self._terminate(
                    ExitCode.DEFECT,
                    "usage_write_rejected",
                    "a first intent found a row already recorded under its key",
                    context,
                )
            if stored_intent.record.late:
                # Ownership ended first: no call. The row stays, a conservative unresolved call.
                self._terminate(
                    ExitCode.FENCED,
                    "usage_intent_late",
                    "the intent was recorded after the attempt stopped running; no call is made",
                    context,
                )
            usage.intents.add(request.call_seq)
        elif stored_result is not None:
            usage.results.add(request.call_seq)
        sink.answer(request, Reply.ACKED)

    def _usage_failed(
        self,
        running: _Running,
        request: UsageRequest,
        exc: psycopg.Error | ConnectionUnavailable,
        context: Mapping[str, str],
    ) -> None:
        """Retry or replay a usage write that failed, until the attempt's local deadline.

        While the handler runs, the ownership fence (capped before that deadline by
        the lease) ends the process first, as exit 3; the exit-8 branches below are
        the backstop behind it.
        """
        kind = classify_completion_error(exc, connection_closed=self._conn is None)
        sqlstate = exc.sqlstate if isinstance(exc, psycopg.Error) else None
        if kind is CompletionError.REJECTED:
            self._terminate(
                ExitCode.DEFECT,
                "usage_write_rejected",
                f"the database rejected a usage record: {type(exc).__name__} ({sqlstate})",
                context,
            )
        now = self._clock()
        if kind is CompletionError.AMBIGUOUS:
            # The write may have committed: replay the same keyed write on a fresh
            # connection, at once the first time; a replay is matched, never doubled.
            first = not request.uncertain
            request.uncertain = True
            self._close()
            if first:
                request.due = now
                self._event(logging.WARNING, "usage_write_ambiguous", type(exc).__name__, context)
                return
        _, deadline_at = _lease(running.attempt)
        deadline = running.local(deadline_at)
        if now >= deadline:
            if request.is_intent:
                self._terminate(
                    ExitCode.UNRECORDED,
                    "usage_intent_unrecorded",
                    "a provider call's intent could not be recorded before the attempt's "
                    "deadline; the call was not made",
                    context,
                )
            self._terminate(
                ExitCode.UNRECORDED,
                "usage_result_unrecorded",
                "a provider call's result could not be recorded before the attempt's deadline; "
                "the call stays unresolved",
                context,
            )
        request.due = min(now + self._bound(), deadline)
        self._event(
            logging.WARNING, "usage_write_retry", f"{type(exc).__name__} ({sqlstate})", context
        )

    def _withdraw_intent(self, running: _Running) -> None:
        """Withdraw an intent still waiting once cancellation is known: no call is made."""
        if self._usage is None or running.usage is None:
            return
        withdrawn = self._usage.withdraw()
        if withdrawn is None:
            return
        if withdrawn.uncertain:
            running.usage.unknown = True  # its row may exist: the closure cannot be complete
        context = {**running.context, "call_seq": str(withdrawn.call_seq)}
        self._event(logging.INFO, "usage_intent_withdrawn", "cancellation requested", context)

    # --- recovery -------------------------------------------------------------------------

    def _sweep(self) -> None:
        sweep = self._schedule.sweep
        if sweep.left == 0:
            sweep.started, sweep.left = self._clock(), self._settings.recovery_batch_limit
        tiers = None if self._usage is None else self._usage.tiers

        def revoke(conn: Conn) -> AttemptRevocation | None:
            if tiers is None:
                return revoke_next_expired(conn, retry_policy=self._retry_policy)
            # The sink's kinds are closed at T3 (DEC-059); every worker must use this map.
            return revoke_next_expired(conn, retry_policy=self._retry_policy, usage_capture=tiers)

        idle = self._schedule.running is None  # a sweep step is idle only then (DEC-074)
        try:
            revocation = self._call("revoke_next_expired", revoke, {})
        except OperationAbandoned:
            self._idle_stall("revoke_next_expired")  # it also ends this sweep
            return
        except (psycopg.Error, ConnectionUnavailable) as exc:
            self._event(logging.WARNING, "sweep_failed", type(exc).__name__)
            revocation, sweep.left = None, 1  # end this sweep
        except ValueError as exc:
            # A retry time recovery cannot represent; the transaction rolled back, so
            # the attempt stays overdue for every worker. The settings refuse a delay
            # that can reach this (DEC-070); this is the backstop, as for completions.
            self._terminate(
                ExitCode.DEFECT,
                "sweep_refused",
                f"the recovery sweep was refused: {type(exc).__name__}",
                self._base_context(),
            )
        else:
            if idle:
                self._idle_stalls = 0
        if revocation is not None:
            revoked = revocation.attempt
            self._event(
                logging.WARNING,
                "attempt_revoked",
                f"reason={revoked.revoked_reason} owner={revoked.worker_id}",
                self._context(revoked),
            )
        sweep.left -= 1
        if revocation is None or sweep.left == 0:
            sweep.left = 0
            sweep.due = sweep.started + self._settings.recovery_interval.total_seconds()
        else:
            sweep.due = self._clock()

    # --- database calls ---------------------------------------------------------------------

    def _call[T](self, operation: str, call: Callable[[Conn], T], context: Mapping[str, str]) -> T:
        """Run one supervisor database call under the watchdog's operation guard.

        An idle call, one of ``IDLE_OPERATIONS`` made while no handler runs or
        awaits settlement, is abortable (DEC-074): past its bound the watchdog shuts
        its socket. If the call then fails, ``OperationAbandoned`` is raised instead,
        carrying the server process when the call had been sent. An outcome the call
        returned is still returned. Either way an aborted call's connection is
        discarded, so the next call opens a fresh one. Any other call ends the
        process past its bound.

        A connect, or a claim's read of its server process, that fails at or after
        the deadline is an idle stall whether or not the watchdog has fired yet: the
        connect timeout and the abort are separate timers, and which thread reports
        first must not decide the outcome. A statement that fails before the abort
        fired is the server's answer, as before.
        """
        guard_context = {**self._base_context(), **context, "operation": operation}
        idle = operation in IDLE_OPERATIONS and self._schedule.running is None
        abort = _Abort() if idle and self._settings.idle_stall_limit > 0 else None
        bound = self._bound()
        deadline = self._clock() + bound
        discard = False  # a connection given up on by time, before the abort fired

        def stalled() -> bool:
            return abort is not None and (abort.fired or self._clock() >= deadline)

        token = (
            self._watchdog.arm(Guard.OPERATION, deadline, guard_context)
            if abort is None
            else self._watchdog.arm_abortable(
                deadline, guard_context, abort=abort, backstop=self._idle_backstop()
            )
        )
        try:
            if self._conn is None:
                try:
                    self._conn = self._connect()
                except psycopg.Error as exc:
                    if stalled():
                        # The connect itself outlived the bound: an idle stall, nothing sent.
                        raise OperationAbandoned(operation, None) from exc
                    raise ConnectionUnavailable(str(exc)) from exc
                self._backend = None
            if abort is not None and not abort.attach(self._conn.fileno()):
                raise OperationAbandoned(operation, None)
            if abort is not None and operation == "claim" and self._backend is None:
                # Only a claim needs its server process known, to end it if abandoned;
                # read once per connection, inside the claim's own guard, so no owning
                # call ever spends its bound on it.
                try:
                    self._backend = _identify(self._conn)
                except psycopg.Error:
                    if stalled():
                        discard = True
                        raise OperationAbandoned(operation, None) from None
                    raise
            backend = self._backend
            try:
                return call(self._conn)
            except Exception as exc:
                if abort is not None and abort.fired:
                    raise OperationAbandoned(operation, backend, sent=True) from exc
                raise
        finally:
            self._watchdog.disarm(token)
            if abort is not None:
                abort.detach()  # before any close: a reused descriptor is never shut
                if abort.fired or discard:
                    self._close()
            if self._conn is not None and self._conn.closed:
                self._conn = None

    def _close(self) -> None:
        conn, self._conn, self._backend = self._conn, None, None
        if conn is not None:
            with contextlib.suppress(psycopg.Error):  # a shut socket may fail to close cleanly
                conn.close()

    # --- helpers --------------------------------------------------------------------------------

    def _require_running(self) -> _Running:
        running = self._schedule.running
        if running is None:  # pragma: no cover - next_step schedules these only for a task
            msg = "no running task"
            raise RuntimeError(msg)
        return running

    def _bound(self) -> float:
        return self._settings.db_operation_timeout.total_seconds()

    def _idle_backstop(self) -> float:
        """How long an aborted idle call gets to return: the connect timeout
        (``supervisor_connect_timeout``), which is never under the bound, so a connect
        stalled by a frozen server fails as an idle stall before the backstop could end
        the process."""
        return float(supervisor_connect_timeout(self._settings))

    def _margin(self) -> float:
        return self._settings.fence_margin.total_seconds()

    def _base_context(self) -> dict[str, str]:
        return {"worker_id": self.worker_id}

    def _context(self, attempt: Attempt) -> dict[str, str]:
        return {
            **self._base_context(),
            "task_id": str(attempt.task_id),
            "attempt_id": str(attempt.id),
        }

    def _event(
        self, level: int, event: str, detail: str = "", context: Mapping[str, str] | None = None
    ) -> None:
        extra = {**self._base_context(), **(context or {}), "event": event}
        logger.log(level, f"{event}: {detail}" if detail else event, extra=extra)


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
