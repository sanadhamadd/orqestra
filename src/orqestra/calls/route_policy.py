"""A job's routing policy: the routes it may use and what each may spend.

Part of "routing policy, caps and reporting" (P2a, task P2-1). A policy is data,
checked here with no I/O and the standard library only. It names the routes a
handler may choose from, the attempt's call cap (DEC-057), an optional cap per
route inside it, each route's call timeout and prompt version, and the
in-attempt retries per call (DEC-073) that sizing must count. It changes no
routing decision: ``choose_route`` still picks the cheapest eligible route
(DEC-055), and nothing fails over.

What is here:

- **Parsing and validation** (``parse_policy``, ``parse_policy_text``): closed
  error codes at a location built from the schema's own key names and list
  indexes, so an error never quotes a value from the document, not even an
  unknown key. Unknown keys (in version 1, ``escalate_on`` among them), duplicate keys,
  booleans, floats, non-finite numbers, out-of-range integers, duplicate routes
  and a route cap above the attempt cap are refused.
- **The canonical text** (``canonical_policy_text``, ``policy_sha256``): routes
  in ``route_id`` order, absent optional keys left out, sorted keys, no
  insignificant whitespace, UTF-8. The hash is a label over that text only.
  Stored policies are compared by ``jsonb`` equality (as DEC-025 compares
  payloads), never by the hash (FINAL-AUDIT-P2 H2).
- **Sizing** (``worst_case_calls``, ``cap_shortfalls``): one call costs
  ``1 + retries_per_call`` calls, and any route can be chosen for every item, so
  each route's effective cap must cover the largest batch's worst case.
- **Bounds** (``route_bound``, ``job_bound``): see ``route_bound`` for what is
  tight and what overcounts (H3).
- **Timing** (``worst_case_call_time``): the most time an attempt's calls can
  take under the caps, each with its two usage handoffs. It is exact, the true
  worst case, and the batch's only timing arithmetic: the worker's budget check
  (P2-3) calls it with its own call timeouts.
- **The fleet file** (``parse_fleet``, ``fleet_problems``): the operator's
  statement of the fleet's routes and timing for ``orqestra job submit
  --routes``. It is checked against the policy here, purely; it is a file, not
  the running workers (G4). The fleet's timing check is ``worst_case_call_time``
  with the fleet file's call timeouts, which P2-6 runs at submission.
- **The estimate** (``parse_prices``, ``estimate``): the operator's dollar
  ceiling per call per route, times each route's bound (G5). Printed, never
  stored, and never a cost (DEC-062).

**Version 2** (P2c-1, A-ROUTING-NEXT §3) adds an escalation ladder: version 1's
keys plus ``ladder`` and the optional ``escalate_on``, ``agreement_triggers`` and
``second_read_on_rung0``, checked by ``orqestra.calls.escalation``. The ladder
shares the policy's ``retries_per_call``. ``parse_policy`` reads version 2 only
when asked (``ladders=True``), so no reader that would ignore a ladder can accept
one; and ``orqestra.persistence.routing_policies`` stores only version 1, since
a stored ladder would stop every worker that claims its job. P2c-3a lifts both.
Version 1's documents, canonical text and hash are unchanged. Sizing a ladder
counts, per route, the reads of the rung it sits on for every rung an item can
reach (``LadderPolicy.reachable_rungs``), and the attempt one item climbing all
of them.

``retries_per_call`` is declared for sizing, not enforced (H5). A handler that
retries more than it says makes the caps bind sooner, so items go to review
(``provider_call_cap_reached``); the caps still hold.
"""

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal, Inexact, localcontext
from enum import StrEnum
from types import MappingProxyType

from orqestra.calls.escalation import MAX_RETRIES_PER_CALL as _LADDER_RETRIES
from orqestra.calls.escalation import LadderPolicy, parse_ladder_policy
from orqestra.calls.recording import MAX_CALL_SEQ, MODEL_MAX_LENGTH

POLICY_VERSION = 1
LADDER_POLICY_VERSION = 2
LADDER_MAX_RETRIES_PER_CALL = _LADDER_RETRIES  # a ladder's retries, at most
FLEET_VERSION = 1
PRICES_VERSION = 1
MAX_ROUTES = 64
MAX_RETRIES_PER_CALL = 100
MAX_TIMEOUT_S = 86_400
MAX_DURATION_MS = 7 * 86_400_000
MAX_CEILING_SCALE = 18
CEILING_LIMIT = Decimal(1000)
ESTIMATE_LABEL = "estimate, not a charge"
# One usage record may wait for three database bounds (usage_handoff_bound, worker/usage.py).
HANDOFF_DATABASE_BOUNDS = 3

_IDENTIFIER = re.compile(r"[A-Za-z0-9._-]{1,64}", re.ASCII)
_DECIMAL_TEXT = re.compile(r"[0-9]{1,32}(?:\.[0-9]{1,32})?", re.ASCII)

_POLICY_KEYS = frozenset({"version", "routes", "max_calls_per_attempt", "retries_per_call"})
_LADDER_KEYS = frozenset({"ladder", "escalate_on", "agreement_triggers", "second_read_on_rung0"})
_ROUTE_KEYS = frozenset({"route_id", "max_calls_per_attempt", "timeout_s", "prompt_version"})
_ROUTE_REQUIRED = frozenset({"route_id", "timeout_s"})
_FLEET_TIMING = (
    "execution_timeout_ms",
    "fence_margin_ms",
    "usage_handoff_bound_ms",
    "db_operation_timeout_ms",
)
_FLEET_KEYS = frozenset({"version", "routes", *_FLEET_TIMING})
_FLEET_ROUTE_KEYS = frozenset({"provider", "model", "timeout_ms"})
_PRICES_KEYS = frozenset({"version", "per_call_ceiling_usd"})


class PolicyErrorCode(StrEnum):
    """Why a policy, fleet or price document was refused. Values are stable identifiers."""

    INVALID_JSON = "invalid_json"
    DUPLICATE_KEY = "duplicate_key"
    NOT_AN_OBJECT = "not_an_object"
    UNKNOWN_KEY = "unknown_key"
    MISSING_KEY = "missing_key"
    UNSUPPORTED_VERSION = "unsupported_version"
    NOT_A_LIST = "not_a_list"
    NO_ROUTES = "no_routes"
    TOO_MANY_ROUTES = "too_many_routes"
    INVALID_ROUTE_ID = "invalid_route_id"
    DUPLICATE_ROUTE = "duplicate_route"
    NOT_AN_INTEGER = "not_an_integer"
    OUT_OF_RANGE = "out_of_range"
    INVALID_PROMPT_VERSION = "invalid_prompt_version"
    ROUTE_CAP_EXCEEDS_ATTEMPT_CAP = "route_cap_exceeds_attempt_cap"
    INVALID_PROVIDER = "invalid_provider"
    INVALID_MODEL = "invalid_model"
    HANDOFF_BELOW_DATABASE_BOUNDS = "handoff_below_database_bounds"
    INVALID_CEILING = "invalid_ceiling"
    MISSING_CEILING = "missing_ceiling"
    INVALID_LADDER = "invalid_ladder"
    LADDER_ROUTE_UNKNOWN = "ladder_route_unknown"
    LADDER_ROUTE_UNCAPPED = "ladder_route_uncapped"


class PolicyError(ValueError):
    """A refused document: a closed ``code`` at a ``location`` such as ``routes[1].timeout_s``.

    The location uses only the schema's key names and list indexes, never a
    value or a key from the document, so the message is safe to print and log.
    """

    def __init__(self, code: PolicyErrorCode, location: str) -> None:
        self.code = code
        self.location = location
        super().__init__(f"refused at {location}: {code.value}")


def _integer(value: object, location: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise PolicyError(PolicyErrorCode.NOT_AN_INTEGER, location)
    if not low <= value <= high:
        raise PolicyError(PolicyErrorCode.OUT_OF_RANGE, location)
    return value


def _identifier(value: object, location: str, code: PolicyErrorCode) -> str:
    if not isinstance(value, str) or _IDENTIFIER.fullmatch(value) is None:
        raise PolicyError(code, location)
    return value


def _route_id(value: object, location: str) -> str:
    return _identifier(value, location, PolicyErrorCode.INVALID_ROUTE_ID)


def _object(value: object, location: str) -> Mapping[object, object]:
    if not isinstance(value, Mapping):
        raise PolicyError(PolicyErrorCode.NOT_AN_OBJECT, location)
    return value


def _check_keys(
    data: Mapping[object, object],
    location: str,
    allowed: frozenset[str],
    required: frozenset[str] | None = None,
) -> None:
    for key in data:
        if key not in allowed:  # the key itself is never quoted
            raise PolicyError(PolicyErrorCode.UNKNOWN_KEY, location)
    for key in sorted(allowed if required is None else required):
        if key not in data:
            where = key if location in {"policy", "fleet", "prices"} else f"{location}.{key}"
            raise PolicyError(PolicyErrorCode.MISSING_KEY, where)


def _version(data: Mapping[object, object], expected: int) -> None:
    if "version" not in data:
        raise PolicyError(PolicyErrorCode.MISSING_KEY, "version")
    version = data["version"]
    if isinstance(version, bool) or not isinstance(version, int):
        raise PolicyError(PolicyErrorCode.NOT_AN_INTEGER, "version")
    if version != expected:
        raise PolicyError(PolicyErrorCode.UNSUPPORTED_VERSION, "version")


def _no_duplicates(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise PolicyError(PolicyErrorCode.DUPLICATE_KEY, "document")
        result[key] = value
    return result


def _no_constant(_name: str) -> object:
    raise PolicyError(PolicyErrorCode.INVALID_JSON, "document")


def _load(text: str | bytes) -> object:
    """JSON text as a value; duplicate keys, ``NaN`` and ``Infinity`` are refused.

    A number with a fraction is read as a ``Decimal``, so every rule that wants
    an integer refuses it, and none can mistake ``1.0`` for ``1``.
    """
    try:
        return json.loads(
            text,
            object_pairs_hook=_no_duplicates,
            parse_constant=_no_constant,
            parse_float=Decimal,
        )
    except PolicyError:
        raise
    except (ValueError, TypeError, RecursionError):
        raise PolicyError(PolicyErrorCode.INVALID_JSON, "document") from None


# --- The policy ------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RoutePolicy:
    """One route a policy allows: its call timeout, and an optional cap and prompt version.

    ``max_calls_per_attempt`` ``None`` means the route is bounded only by the
    attempt's cap; a route's own cap is 1 to ``MAX_CALL_SEQ``, since a route
    that must never be called is left out of the policy instead (a cap of 0
    would also fail every ``cap_shortfalls`` check). ``prompt_version`` ``None``
    means the worker's default.
    """

    route_id: str
    timeout_s: int
    max_calls_per_attempt: int | None = None
    prompt_version: str | None = None

    def __post_init__(self) -> None:
        _route_id(self.route_id, "route_id")
        _integer(self.timeout_s, "timeout_s", 1, MAX_TIMEOUT_S)
        if self.max_calls_per_attempt is not None:
            _integer(self.max_calls_per_attempt, "max_calls_per_attempt", 1, MAX_CALL_SEQ)
        if self.prompt_version is not None:
            _identifier(
                self.prompt_version, "prompt_version", PolicyErrorCode.INVALID_PROMPT_VERSION
            )

    @property
    def timeout(self) -> timedelta:
        return timedelta(seconds=self.timeout_s)


@dataclass(frozen=True, slots=True)
class RoutingPolicy:
    """A checked policy. ``routes`` is kept in ``route_id`` order, so equal policies compare equal.

    Each route's own cap is at most the attempt's cap. The attempt's cap may be
    0, for parity with the worker's own cap (``check_call_cap``); such a policy
    allows no call at all. Route caps may add up to
    more than the attempt's cap (PLAN-P2's example has 60 and 10 under 60): the
    attempt's cap still binds, so all routes' calls together never pass it.

    ``ladder`` is set exactly when ``version`` is 2. Its routes are routes of this
    policy, each with a cap of its own, and its ``retries_per_call`` is the
    policy's, at most ``LADDER_MAX_RETRIES_PER_CALL``.
    """

    routes: tuple[RoutePolicy, ...]
    max_calls_per_attempt: int
    retries_per_call: int
    version: int = POLICY_VERSION
    ladder: LadderPolicy | None = None
    _by_id: Mapping[str, RoutePolicy] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if isinstance(self.version, bool) or self.version not in {
            POLICY_VERSION,
            LADDER_POLICY_VERSION,
        }:
            raise PolicyError(PolicyErrorCode.UNSUPPORTED_VERSION, "version")
        if self.version == POLICY_VERSION and self.ladder is not None:
            raise PolicyError(PolicyErrorCode.UNKNOWN_KEY, "policy")
        if self.version == LADDER_POLICY_VERSION and self.ladder is None:
            raise PolicyError(PolicyErrorCode.MISSING_KEY, "ladder")
        _integer(self.max_calls_per_attempt, "max_calls_per_attempt", 0, MAX_CALL_SEQ)
        _integer(self.retries_per_call, "retries_per_call", 0, MAX_RETRIES_PER_CALL)
        if not isinstance(self.routes, tuple):
            raise PolicyError(PolicyErrorCode.NOT_A_LIST, "routes")
        if not self.routes:
            raise PolicyError(PolicyErrorCode.NO_ROUTES, "routes")
        if len(self.routes) > MAX_ROUTES:
            raise PolicyError(PolicyErrorCode.TOO_MANY_ROUTES, "routes")
        by_id: dict[str, RoutePolicy] = {}
        for index, route in enumerate(self.routes):
            location = f"routes[{index}]"
            if not isinstance(route, RoutePolicy):
                raise PolicyError(PolicyErrorCode.NOT_AN_OBJECT, location)
            if route.route_id in by_id:
                raise PolicyError(PolicyErrorCode.DUPLICATE_ROUTE, f"{location}.route_id")
            cap = route.max_calls_per_attempt
            if cap is not None and cap > self.max_calls_per_attempt:
                raise PolicyError(
                    PolicyErrorCode.ROUTE_CAP_EXCEEDS_ATTEMPT_CAP,
                    f"{location}.max_calls_per_attempt",
                )
            by_id[route.route_id] = route
        if self.ladder is not None:
            self._check_ladder(self.ladder, by_id)
        ordered = tuple(by_id[route_id] for route_id in sorted(by_id))
        object.__setattr__(self, "routes", ordered)
        object.__setattr__(self, "_by_id", MappingProxyType({r.route_id: r for r in ordered}))

    def _check_ladder(self, ladder: object, by_id: Mapping[str, RoutePolicy]) -> None:
        if not isinstance(ladder, LadderPolicy):
            raise PolicyError(PolicyErrorCode.INVALID_LADDER, "ladder")
        if self.retries_per_call > LADDER_MAX_RETRIES_PER_CALL:
            raise PolicyError(PolicyErrorCode.OUT_OF_RANGE, "retries_per_call")
        if ladder.retries_per_call != self.retries_per_call:
            raise PolicyError(PolicyErrorCode.INVALID_LADDER, "ladder")
        for index, route_id in enumerate(ladder.ladder):
            route = by_id.get(route_id)
            if route is None:
                raise PolicyError(PolicyErrorCode.LADDER_ROUTE_UNKNOWN, f"ladder[{index}]")
            if route.max_calls_per_attempt is None:
                raise PolicyError(PolicyErrorCode.LADDER_ROUTE_UNCAPPED, f"ladder[{index}]")

    @property
    def route_ids(self) -> frozenset[str]:
        return frozenset(self._by_id)

    def route(self, route_id: str) -> RoutePolicy | None:
        """The route ``route_id``, or ``None`` if the policy does not allow it."""
        return self._by_id.get(route_id)

    def cap_for(self, route_id: str) -> int:
        """The route's effective cap: its own, or the attempt's. ``KeyError`` if not allowed."""
        cap = self._by_id[route_id].max_calls_per_attempt
        return self.max_calls_per_attempt if cap is None else cap

    def route_caps(self) -> Mapping[str, int | None]:
        """Each allowed route's own cap, ``None`` where only the attempt's cap binds."""
        return MappingProxyType({r.route_id: r.max_calls_per_attempt for r in self.routes})

    def prompt_versions(self, default: str | None) -> Mapping[str, str | None]:
        """Each route's prompt version, ``default`` where the route names none (DEC-059)."""
        return MappingProxyType(
            {
                r.route_id: default if r.prompt_version is None else r.prompt_version
                for r in self.routes
            }
        )


def _parse_route(value: object, index: int) -> RoutePolicy:
    location = f"routes[{index}]"
    data = _object(value, location)
    _check_keys(data, location, _ROUTE_KEYS, _ROUTE_REQUIRED)
    route_id = _route_id(data["route_id"], f"{location}.route_id")
    timeout_s = _integer(data["timeout_s"], f"{location}.timeout_s", 1, MAX_TIMEOUT_S)
    cap: int | None = None
    if "max_calls_per_attempt" in data:
        cap = _integer(
            data["max_calls_per_attempt"], f"{location}.max_calls_per_attempt", 1, MAX_CALL_SEQ
        )
    prompt_version: str | None = None
    if "prompt_version" in data:
        prompt_version = _identifier(
            data["prompt_version"],
            f"{location}.prompt_version",
            PolicyErrorCode.INVALID_PROMPT_VERSION,
        )
    return RoutePolicy(route_id, timeout_s, cap, prompt_version)


def _policy_version(data: Mapping[object, object], *, ladders: bool) -> int:
    if not ladders:
        _version(data, POLICY_VERSION)
        return POLICY_VERSION
    if "version" not in data:
        raise PolicyError(PolicyErrorCode.MISSING_KEY, "version")
    version = data["version"]
    if isinstance(version, bool) or not isinstance(version, int):
        raise PolicyError(PolicyErrorCode.NOT_AN_INTEGER, "version")
    if version not in {POLICY_VERSION, LADDER_POLICY_VERSION}:
        raise PolicyError(PolicyErrorCode.UNSUPPORTED_VERSION, "version")
    return version


def _parse_ladder(policy: Mapping[object, object], retries: int) -> LadderPolicy:
    if retries > LADDER_MAX_RETRIES_PER_CALL:
        raise PolicyError(PolicyErrorCode.OUT_OF_RANGE, "retries_per_call")
    section: dict[str, object] = {str(k): v for k, v in policy.items() if k in _LADDER_KEYS}
    section["retries_per_call"] = retries
    try:
        return parse_ladder_policy(section)
    except (TypeError, ValueError):  # escalation's messages are not closed codes
        raise PolicyError(PolicyErrorCode.INVALID_LADDER, "ladder") from None


def parse_policy(data: object, *, ladders: bool = False) -> RoutingPolicy:
    """A ``RoutingPolicy`` from a decoded JSON value; ``PolicyError`` with a closed code otherwise.

    The version is checked first, so a later version's document is refused as
    an unsupported version rather than by its keys. In version 1 every key
    outside the schema, ``escalate_on`` included, is an unknown key.

    Version 2 (a ladder) is read only with ``ladders=True``. Without it, a
    version 2 document is an unsupported version, exactly as before version 2
    existed, so a reader that would run a ladder as a plain policy refuses it.
    """
    policy = _object(data, "policy")
    version = _policy_version(policy, ladders=ladders)
    if version == POLICY_VERSION:
        _check_keys(policy, "policy", _POLICY_KEYS)
    else:
        _check_keys(policy, "policy", _POLICY_KEYS | _LADDER_KEYS, _POLICY_KEYS | {"ladder"})
    cap = _integer(policy["max_calls_per_attempt"], "max_calls_per_attempt", 0, MAX_CALL_SEQ)
    retries = _integer(policy["retries_per_call"], "retries_per_call", 0, MAX_RETRIES_PER_CALL)
    raw_routes = policy["routes"]
    if not isinstance(raw_routes, list):
        raise PolicyError(PolicyErrorCode.NOT_A_LIST, "routes")
    if not raw_routes:
        raise PolicyError(PolicyErrorCode.NO_ROUTES, "routes")
    if len(raw_routes) > MAX_ROUTES:
        raise PolicyError(PolicyErrorCode.TOO_MANY_ROUTES, "routes")
    routes = tuple(_parse_route(value, index) for index, value in enumerate(raw_routes))
    if version == POLICY_VERSION:
        return RoutingPolicy(routes, cap, retries)
    return RoutingPolicy(routes, cap, retries, version, _parse_ladder(policy, retries))


def parse_policy_text(text: str | bytes, *, ladders: bool = False) -> RoutingPolicy:
    """``parse_policy`` of JSON text, as read from ``--routing-policy FILE``."""
    return parse_policy(_load(text), ladders=ladders)


# --- The canonical text ----------------------------------------------------------------


def policy_document(policy: RoutingPolicy) -> dict[str, object]:
    """The policy as a JSON-ready value in its canonical shape; ``parse_policy`` reads it back.

    This is the value stored as ``jsonb``.
    """
    routes: list[dict[str, object]] = []
    for route in policy.routes:
        entry: dict[str, object] = {"route_id": route.route_id, "timeout_s": route.timeout_s}
        if route.max_calls_per_attempt is not None:
            entry["max_calls_per_attempt"] = route.max_calls_per_attempt
        if route.prompt_version is not None:
            entry["prompt_version"] = route.prompt_version
        routes.append(entry)
    document: dict[str, object] = {
        "version": policy.version,
        "routes": routes,
        "max_calls_per_attempt": policy.max_calls_per_attempt,
        "retries_per_call": policy.retries_per_call,
    }
    ladder = policy.ladder
    if ladder is not None:  # version 1 gains no key: its text and hash are unchanged
        document["ladder"] = list(ladder.ladder)
        document["escalate_on"] = sorted(signal.value for signal in ladder.escalate_on)
        document["agreement_triggers"] = sorted(s.value for s in ladder.agreement_triggers)
        document["second_read_on_rung0"] = ladder.second_read_on_rung0
    return document


def canonical_policy_text(policy: RoutingPolicy) -> str:
    """``policy_document`` as JSON: sorted keys, no insignificant whitespace, UTF-8 when encoded."""
    return json.dumps(
        policy_document(policy), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def policy_sha256(policy: RoutingPolicy) -> str:
    """The lowercase hex SHA-256 of ``canonical_policy_text`` in UTF-8: a label, never a test."""
    return hashlib.sha256(canonical_policy_text(policy).encode("utf-8")).hexdigest()


# --- Sizing and bounds -----------------------------------------------------------------


def _count(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{name} must be an integer, got {type(value).__name__}"
        raise TypeError(msg)
    if value < 0:
        msg = f"{name} must not be negative"
        raise ValueError(msg)
    return value


def _check_policy(policy: object) -> RoutingPolicy:
    if not isinstance(policy, RoutingPolicy):
        msg = f"policy must be a RoutingPolicy, got {type(policy).__name__}"
        raise TypeError(msg)
    return policy


def _allowed(policy: RoutingPolicy, route_id: str) -> RoutePolicy:
    route = policy.route(route_id)
    if route is None:
        msg = "the route is not in the routing policy"
        raise ValueError(msg)
    return route


def worst_case_calls(
    policy: RoutingPolicy, route_id: str, *, items: int, calls_per_item: int
) -> int:
    """The most calls one attempt can make on ``route_id`` for a batch of ``items``.

    ``items * calls_per_item * (1 + retries_per_call)``: any route may be chosen
    for every item. ``calls_per_item`` is the workload's rule, 1 for extraction
    and, for verification, the most ambiguous amounts an item can carry.
    On a version 2 policy, a route at a rung an item can reach
    (``LadderPolicy.reachable_rungs``) counts that rung's reads instead:
    ``items * calls_per_item * ladder.calls_for(rung)``. A route off the ladder,
    or at a rung nothing can reach, keeps version 1's count.
    ``ValueError`` for a route the policy does not allow.
    """
    _check_policy(policy)
    _allowed(policy, route_id)
    return (
        _count("items", items)
        * _count("calls_per_item", calls_per_item)
        * _calls_per_read(policy, route_id)
    )


def _calls_per_read(policy: RoutingPolicy, route_id: str) -> int:
    """The calls one of the workload's reads can cost on ``route_id``, with every retry."""
    ladder = policy.ladder
    if ladder is not None:
        for rung in ladder.reachable_rungs():
            if ladder.ladder[rung] == route_id:
                return ladder.calls_for(rung)
    return 1 + policy.retries_per_call


def _ladder_calls(policy: RoutingPolicy, *, items: int, calls_per_item: int) -> int:
    """The most calls one attempt can make climbing the ladder: every reachable rung's."""
    ladder = policy.ladder
    if ladder is None:
        return 0
    return sum(
        worst_case_calls(policy, ladder.ladder[rung], items=items, calls_per_item=calls_per_item)
        for rung in ladder.reachable_rungs()
    )


@dataclass(frozen=True, slots=True)
class CapShortfall:
    """A cap below a batch's worst case, and the smallest cap that fits it (``needed``).

    ``route_id`` ``None`` is the attempt's own cap.
    """

    route_id: str | None
    cap: int
    needed: int


def cap_shortfalls(
    policy: RoutingPolicy, *, largest_batch: int, calls_per_item: int
) -> tuple[CapShortfall, ...]:
    """Every cap below the largest batch's worst case: the attempt's first, then routes by id.

    An uncapped route is covered by the attempt's cap, so it never appears.
    On a version 2 policy the attempt must also cover one item climbing every
    reachable rung: the sum of their worst cases, not the largest. The attempt
    needs the larger of that sum and the largest single route's count; every
    term is linear in the items, so this also covers a batch where some items
    climb and others go to a route off the ladder.
    """
    _check_policy(policy)
    found: list[CapShortfall] = []
    attempt_needed = 0
    for route in policy.routes:
        needed = worst_case_calls(
            policy, route.route_id, items=largest_batch, calls_per_item=calls_per_item
        )
        attempt_needed = max(attempt_needed, needed)
        cap = route.max_calls_per_attempt
        if cap is not None and cap < needed:
            found.append(CapShortfall(route.route_id, cap, needed))
    attempt_needed = max(
        attempt_needed,
        _ladder_calls(policy, items=largest_batch, calls_per_item=calls_per_item),
    )
    if policy.max_calls_per_attempt < attempt_needed:
        found.insert(0, CapShortfall(None, policy.max_calls_per_attempt, attempt_needed))
    return tuple(found)


def route_bound(policy: RoutingPolicy, route_id: str, max_attempts_total: int) -> int:
    """The most calls a job can make on one route: ``(cap_r, or the attempt cap) * max_attempts``.

    ``max_attempts_total`` is the sum of the job's tasks' ``max_attempts``. A
    route the policy does not allow has a bound of 0, not an error: the job's
    call budget checks the ledger's calls on every route against its bound, and
    a route outside the policy (an older worker's) must show up as over it.
    ``worst_case_calls`` sizes a route the policy names, so it refuses one it
    does not.

    Each bound is safe on its own, but they overcount together: when several
    routes have no cap of their own, each is bounded by the full attempt cap,
    though all of them share it. Only the job's bound (``job_bound``) is tight
    for the job as a whole (FINAL-AUDIT-P2 H3). The timing rule, by contrast, is
    exact (``worst_case_call_time``).
    """
    _check_policy(policy)
    total = _count("max_attempts_total", max_attempts_total)
    if policy.route(route_id) is None:
        return 0
    return policy.cap_for(route_id) * total


def route_bounds(policy: RoutingPolicy, max_attempts_total: int) -> Mapping[str, int]:
    """``route_bound`` of every allowed route, by ``route_id``."""
    return MappingProxyType(
        {r.route_id: route_bound(policy, r.route_id, max_attempts_total) for r in policy.routes}
    )


def job_bound(policy: RoutingPolicy, max_attempts_total: int) -> int:
    """The most calls a job can make: the attempt cap times ``max_attempts_total`` (DEC-065)."""
    _check_policy(policy)
    return policy.max_calls_per_attempt * _count("max_attempts_total", max_attempts_total)


# --- Timing ----------------------------------------------------------------------------

_MICROSECOND = timedelta(microseconds=1)


def worst_case_call_time(
    policy: RoutingPolicy, route_timeouts: Mapping[str, timedelta], handoff_bound: timedelta
) -> int:
    """The most time, in whole microseconds, one attempt's calls can take under the caps.

    Each call on route ``r`` costs ``route_timeouts[r] + 2 * handoff_bound``: the
    caller's own call timeout (a worker's, or the fleet file's) and two usage
    handoffs. The attempt cap is spent on the slowest routes first, each up to
    its effective cap, which gives the exact maximum over every schedule the
    caps allow. With one route and no route cap it is today's rule,
    ``cap * (timeout + 2 * handoff_bound)``. Integer arithmetic: no overflow.

    ``route_timeouts`` must give a positive timeout for every route of the
    policy (others are ignored), and ``handoff_bound`` must not be negative;
    ``ValueError`` otherwise, naming no value.
    """
    _check_policy(policy)
    if handoff_bound < timedelta(0):
        msg = "handoff_bound must not be negative"
        raise ValueError(msg)
    handoff = handoff_bound // _MICROSECOND
    per_call: list[tuple[int, int]] = []
    for route in policy.routes:
        timeout = route_timeouts.get(route.route_id)
        if timeout is None:
            msg = "route_timeouts has no timeout for a route of the policy"
            raise ValueError(msg)
        if timeout <= timedelta(0):
            msg = "a route timeout must be positive"
            raise ValueError(msg)
        per_call.append((timeout // _MICROSECOND + 2 * handoff, policy.cap_for(route.route_id)))
    left = policy.max_calls_per_attempt
    total = 0
    for duration, cap in sorted(per_call, reverse=True):
        taken = min(cap, left)
        total += taken * duration
        left -= taken
    return total


# --- The fleet file (--routes) ---------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FleetRoute:
    """One route as the fleet maps it: provider, model and the workers' call timeout."""

    route_id: str
    provider: str
    model: str
    timeout: timedelta


@dataclass(frozen=True, slots=True)
class Fleet:
    """The operator's statement of every worker's routes and timing (a uniform fleet).

    It is what ``orqestra job submit --routes FILE`` reads. Nothing compares it
    with the running workers; the claim-time check (P2-7) is the only check
    against a real worker (FINAL-AUDIT-P2 G4).
    """

    routes: Mapping[str, FleetRoute]
    execution_timeout: timedelta
    fence_margin: timedelta
    usage_handoff_bound: timedelta
    db_operation_timeout: timedelta


def _milliseconds(value: object, location: str, *, low: int = 1) -> timedelta:
    return timedelta(milliseconds=_integer(value, location, low, MAX_DURATION_MS))


def parse_fleet(data: object) -> Fleet:
    """A ``Fleet`` from a decoded fleet file; ``PolicyError`` with a closed code otherwise.

    The shape::

        {"version": 1,
         "routes": {"reader": {"provider": "openrouter", "model": "vendor/model",
                               "timeout_ms": 20000}},
         "execution_timeout_ms": 600000, "fence_margin_ms": 5000,
         "usage_handoff_bound_ms": 15000, "db_operation_timeout_ms": 5000}

    Durations are whole milliseconds (DEC-050's resolution); ``fence_margin_ms``
    may be 0. ``usage_handoff_bound_ms`` may not be less than three database
    bounds, the worker's own rule, so a file cannot understate it. An error in
    a route is located as ``routes[<index>]``, the index counting the routes in
    the document's key order, so no route id is quoted.
    """
    fleet = _object(data, "fleet")
    _version(fleet, FLEET_VERSION)
    _check_keys(fleet, "fleet", _FLEET_KEYS)
    routes_data = _object(fleet["routes"], "routes")
    if not routes_data:
        raise PolicyError(PolicyErrorCode.NO_ROUTES, "routes")
    if len(routes_data) > MAX_ROUTES:
        raise PolicyError(PolicyErrorCode.TOO_MANY_ROUTES, "routes")
    routes: dict[str, FleetRoute] = {}
    for index, (route_id, value) in enumerate(routes_data.items()):
        location = f"routes[{index}]"
        checked_id = _route_id(route_id, location)
        entry = _object(value, location)
        _check_keys(entry, location, _FLEET_ROUTE_KEYS)
        provider = _identifier(
            entry["provider"], f"{location}.provider", PolicyErrorCode.INVALID_PROVIDER
        )
        model = entry["model"]
        if not isinstance(model, str) or not model.strip() or len(model) > MODEL_MAX_LENGTH:
            raise PolicyError(PolicyErrorCode.INVALID_MODEL, f"{location}.model")
        timeout = _milliseconds(entry["timeout_ms"], f"{location}.timeout_ms")
        routes[checked_id] = FleetRoute(checked_id, provider, model, timeout)
    execution = _milliseconds(fleet["execution_timeout_ms"], "execution_timeout_ms")
    margin = _milliseconds(fleet["fence_margin_ms"], "fence_margin_ms", low=0)
    handoff = _milliseconds(fleet["usage_handoff_bound_ms"], "usage_handoff_bound_ms")
    database = _milliseconds(fleet["db_operation_timeout_ms"], "db_operation_timeout_ms")
    if handoff < HANDOFF_DATABASE_BOUNDS * database:
        raise PolicyError(PolicyErrorCode.HANDOFF_BELOW_DATABASE_BOUNDS, "usage_handoff_bound_ms")
    return Fleet(
        MappingProxyType(dict(sorted(routes.items()))), execution, margin, handoff, database
    )


def parse_fleet_text(text: str | bytes) -> Fleet:
    """``parse_fleet`` of JSON text, as read from ``--routes FILE``."""
    return parse_fleet(_load(text))


class FleetProblemCode(StrEnum):
    """Why a stated fleet cannot serve a policy. Values are stable identifiers."""

    ROUTE_MISSING = "route_missing"
    ROUTE_TIMEOUT_ABOVE_POLICY = "route_timeout_above_policy"
    CAP_BELOW_WORST_CASE = "cap_below_worst_case"


@dataclass(frozen=True, slots=True)
class FleetProblem:
    """One reason a fleet cannot serve a policy.

    ``route_id`` is the policy's route concerned, or ``None`` for the attempt's
    cap. ``needed`` is the smallest cap that fits, for ``cap_below_worst_case``
    only. A route id is a checked identifier, never free text.
    """

    code: FleetProblemCode
    route_id: str | None
    needed: int | None = None


def fleet_problems(
    policy: RoutingPolicy, fleet: Fleet, *, largest_batch: int, calls_per_item: int
) -> tuple[FleetProblem, ...]:
    """Everything the fleet cannot serve, in a fixed order; empty if it can serve the policy.

    The order: routes the fleet does not map, by id; routes whose workers wait
    longer than the policy's ``timeout_s``, by id; then caps below the largest
    batch's worst case (the attempt's, then routes by id). Timing is checked
    separately, with ``worst_case_call_time`` and the fleet file's call
    timeouts (P2-6 runs it at submission).
    """
    _check_policy(policy)
    missing: list[FleetProblem] = []
    slow: list[FleetProblem] = []
    for route in policy.routes:
        mapped = fleet.routes.get(route.route_id)
        if mapped is None:
            missing.append(FleetProblem(FleetProblemCode.ROUTE_MISSING, route.route_id))
        elif mapped.timeout > route.timeout:
            slow.append(FleetProblem(FleetProblemCode.ROUTE_TIMEOUT_ABOVE_POLICY, route.route_id))
    caps = [
        FleetProblem(FleetProblemCode.CAP_BELOW_WORST_CASE, shortfall.route_id, shortfall.needed)
        for shortfall in cap_shortfalls(
            policy, largest_batch=largest_batch, calls_per_item=calls_per_item
        )
    ]
    return (*missing, *slow, *caps)


# --- The estimate ----------------------------------------------------------------------


def _ceiling(value: object, location: str) -> Decimal:
    # Plain decimal text only: no sign, exponent or space. A JSON number could be a binary
    # float, not the price written.
    if not isinstance(value, str) or _DECIMAL_TEXT.fullmatch(value) is None:
        raise PolicyError(PolicyErrorCode.INVALID_CEILING, location)
    ceiling = Decimal(value)
    exponent = ceiling.as_tuple().exponent
    if ceiling >= CEILING_LIMIT or not isinstance(exponent, int) or -exponent > MAX_CEILING_SCALE:
        raise PolicyError(PolicyErrorCode.INVALID_CEILING, location)
    return ceiling


def parse_prices(data: object) -> Mapping[str, Decimal]:
    """Each route's dollar ceiling per call, from a decoded price file.

    The shape: ``{"version": 1, "per_call_ceiling_usd": {"reader": "0.0004"}}``.
    A ceiling is plain decimal text (``"0.0004"``: digits, an optional fraction,
    no sign, exponent or space), read exactly, below 1000 and with at most 18
    decimal places. A file may price routes that no policy uses.
    """
    prices = _object(data, "prices")
    _version(prices, PRICES_VERSION)
    _check_keys(prices, "prices", _PRICES_KEYS)
    ceilings = _object(prices["per_call_ceiling_usd"], "per_call_ceiling_usd")
    parsed: dict[str, Decimal] = {}
    for index, (route_id, value) in enumerate(ceilings.items()):
        location = f"per_call_ceiling_usd[{index}]"
        parsed[_route_id(route_id, location)] = _ceiling(value, location)
    return MappingProxyType(dict(sorted(parsed.items())))


def parse_prices_text(text: str | bytes) -> Mapping[str, Decimal]:
    """``parse_prices`` of JSON text, as read from ``--estimate-prices FILE``."""
    return parse_prices(_load(text))


@dataclass(frozen=True, slots=True)
class Estimate:
    """The most a job's calls could be priced at under the operator's ceilings.

    An estimate, not a charge: printed with ``label``, compared, and never
    stored (DEC-062). ``per_route`` is ``route_bound * ceiling`` per route.
    """

    per_route: Mapping[str, Decimal]
    total: Decimal
    label: str = ESTIMATE_LABEL

    def exceeds(self, max_estimated_spend: Decimal) -> bool:
        """Whether the estimate is above ``max_estimated_spend``; equal is allowed."""
        if not isinstance(max_estimated_spend, Decimal) or not max_estimated_spend.is_finite():
            msg = "max_estimated_spend must be a finite Decimal"
            raise ValueError(msg)
        return self.total > max_estimated_spend


def estimate(
    policy: RoutingPolicy, prices: Mapping[str, Decimal], max_attempts_total: int
) -> Estimate:
    """``sum over the policy's routes of route_bound * ceiling``, exact, never rounded.

    A route with no ceiling is ``PolicyError`` (``missing_ceiling``) at its
    position in the policy's route order, never read as zero.

    The arithmetic runs in a local decimal context whose precision is sized
    from the figures themselves, with ``Inexact`` trapped: the default context
    keeps 28 digits, and a large bound times an 18-place ceiling needs more. A
    result that would still need rounding raises instead of being returned.
    """
    _check_policy(policy)
    factors: list[tuple[str, int, Decimal]] = []
    for index, route in enumerate(policy.routes):
        ceiling = prices.get(route.route_id)
        if ceiling is None:
            raise PolicyError(PolicyErrorCode.MISSING_CEILING, f"routes[{index}]")
        factors.append(
            (route.route_id, route_bound(policy, route.route_id, max_attempts_total), ceiling)
        )
    with localcontext() as exact:
        exact.traps[Inexact] = True
        per_route: dict[str, Decimal] = {}
        for route_id, bound, ceiling in factors:
            exact.prec = _digits(Decimal(bound)) + _digits(ceiling) + 1
            per_route[route_id] = Decimal(bound) * ceiling
        terms = list(per_route.values())
        exact.prec = _sum_digits(terms)
        total = sum(terms, Decimal(0))
    return Estimate(MappingProxyType(per_route), total)


def _digits(value: Decimal) -> int:
    """The significant digits of a finite ``Decimal``, at least 1."""
    return max(1, len(value.as_tuple().digits))


def _sum_digits(terms: list[Decimal]) -> int:
    """A precision that holds the exact sum of ``terms``: their span of places, plus carries."""
    nonzero = [t for t in terms if t]
    if not nonzero:
        return 1
    top = max(t.adjusted() for t in nonzero)
    bottom = min(_exponent(t) for t in nonzero)
    return top - bottom + 2 + len(str(len(nonzero)))


def _exponent(value: Decimal) -> int:
    exponent = value.as_tuple().exponent
    if not isinstance(exponent, int):  # NaN or infinity: never a parsed ceiling
        raise PolicyError(PolicyErrorCode.INVALID_CEILING, "prices")
    return exponent


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
