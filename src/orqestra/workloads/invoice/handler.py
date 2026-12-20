"""The ``invoice_verification`` batch handler, built by a factory (not registered anywhere).

It follows the engine's contracts and adds none:

- the payload is the partitioner's batch, ``{"offset": int, "items": [invoice, ...]}``
  (DEC-052); any other shape is ``PermanentError("batch_payload_invalid")``;
- the result is ``{"offset": n, "results": [item result, ...]}``, one result per
  item in order, built only from JSON types;
- cancellation is checked before each item and before each provider call; an
  in-flight call is not interrupted. ``VerificationCancelled`` becomes
  ``HandlerCancelled``;
- a provider error fails the whole batch task with the error's closed code, and a
  retry runs the whole batch again (DEC-009, DEC-053);
- each ``handle()`` is one attempt: one ``ProviderCalls`` for ``context.attempt_id``
  numbers every provider call of the batch, across items and routes, and holds the
  attempt to ``max_provider_calls_per_attempt``. An invoice that would exceed the
  remaining cap is ``needs_review`` (``provider_call_cap_reached``) without a call;
- with ``route_caps``, each named route also has its own cap per attempt, inside the
  attempt's. An invoice that would exceed what its chosen route has left is
  ``needs_review`` (``provider_call_cap_reached``) without a call, and no other
  route is chosen instead: routing does not fail over (DEC-055);
- with a routing policy in ``context.routing_policy`` (DEC-090), the attempt and each
  route take the smaller of the handler's cap and the policy's. A route of the
  handler that the policy does not name gets 0: a policy leaves out a route that must
  never be called, and its stored bound for that route is 0 (DEC-086, DEC-089). Its
  invoices go to ``needs_review`` (``provider_call_cap_reached``), and no other route
  is chosen (DEC-088). That 0 is the only thing that keeps such a route uncalled: the
  worker's claim-time check (``policy_fits_worker``) looks only at the policy's own
  routes. Without a policy the caps are the handler's own, as before;
- with a version 2 policy, each invoice climbs the policy's ladder (P2c-3a,
  ``verify_invoice``): rung ``k`` reads on the ladder's route ``k``, under the same
  caps, and a ladder route the handler does not serve is never eligible. The
  item result also carries ``rung`` when a rung above 0 decided, so a run that never
  climbs returns today's results exactly;
- with a ``recorder``, every call is recorded (DEC-057). A billable provider
  requires one. Whatever the recorder raises fails the task like any handler error.
  The worker's durable sink (``orqestra.worker.usage``, DEC-059) raises only for an
  invalid record (``ValueError``) or a cancellation (``HandlerCancelled``): a ledger
  failure ends the worker process and never fails the task.

An item result is::

    {"index": offset + i, "status": ..., "provider_assisted": bool,
     "findings": [{"rule", "verdict", "path"}], "issues": [{"code", "path"}],
     "reason": str | null, "routing": {"route_id": str} | null}

``routing`` records only which route the routing decision chose, for the attempt
that completed; it is not usage accounting. Estimated costs, call counts and
provider-reported usage are never stored, and neither are raw values,
identifiers or provider text.

An item that is ``rejected``, ``malformed`` or ``needs_review`` is a successful
item result: the task still succeeds, so a job whose items were all rejected
still derives as ``succeeded`` (DEC-031). Read the item results to aggregate.
"""

from collections.abc import Mapping, Sequence
from datetime import timedelta
from types import MappingProxyType

from orqestra.calls.mock import MockProvider
from orqestra.calls.provider import Provider
from orqestra.calls.recording import ProviderCallRecorder
from orqestra.calls.route_policy import RoutingPolicy
from orqestra.calls.routing import RouteOption, check_routes, check_units
from orqestra.domain.errors import PermanentError
from orqestra.domain.jobs import JsonValue
from orqestra.worker.handlers import Handler, HandlerCancelled, TaskContext
from orqestra.workloads.invoice.verify import (
    ProviderCalls,
    VerificationCancelled,
    VerificationOutcome,
    check_call_cap,
    check_recorder,
    check_route_caps,
    check_wiring,
    verify_invoice,
)

JOB_KIND = "invoice_verification"
BATCH_PAYLOAD_INVALID = "batch_payload_invalid"


def billable_routes(
    providers: Mapping[str, Provider], non_billable_routes: object
) -> frozenset[str]:
    """The provider keys treated as billable: every key except those explicitly marked.

    Billability is deny-by-default: a provider is billable unless the wiring
    marks its key in ``non_billable_routes``, and only the offline
    ``MockProvider`` itself may be marked (``type(p) is MockProvider``, so a
    subclass does not count). Nothing is read from the provider objects, so a
    provider cannot declare itself free.

    ``non_billable_routes`` must be a ``frozenset`` of ``str``, each naming a key
    of ``providers``; otherwise this raises ``TypeError`` or ``ValueError``.
    """
    if not isinstance(non_billable_routes, frozenset):
        msg = f"non_billable_routes must be a frozenset, got {type(non_billable_routes).__name__}"
        raise TypeError(msg)
    for key in non_billable_routes:
        if not isinstance(key, str):
            msg = f"non_billable_routes entries must be str, got {type(key).__name__}"
            raise TypeError(msg)
    for key in sorted(non_billable_routes):
        if key not in providers:
            msg = f"non-billable route {key!r} has no provider"
            raise ValueError(msg)
        if type(providers[key]) is not MockProvider:
            msg = f"non-billable route {key!r} is not the offline mock provider"
            raise ValueError(msg)
    return frozenset(key for key in providers if key not in non_billable_routes)


def invoice_verification_handler(
    providers: Mapping[str, Provider],
    routes: Sequence[RouteOption],
    timeout: timedelta,
    max_cost_units: int | None = None,
    *,
    max_provider_calls_per_attempt: int,
    recorder: ProviderCallRecorder | None = None,
    non_billable_routes: frozenset[str] = frozenset(),
    route_caps: Mapping[str, int] | None = None,
) -> Handler:
    """The handler for ``JOB_KIND``.

    Every route needs a provider, ``timeout`` must be a positive duration,
    ``max_cost_units``, if given, a non-negative integer, and
    ``non_billable_routes`` must pass ``billable_routes``.
    ``max_provider_calls_per_attempt`` is required: an ``int`` (not a ``bool``)
    from 0 to ``MAX_CALL_SEQ``, where 0 allows deterministic results only.
    ``recorder``, if given, must be a ``ProviderCallRecorder``, and it is required
    when any provider is billable. ``route_caps``, if given, maps routes of
    ``routes`` to a cap each, from 0 to ``max_provider_calls_per_attempt``; a route
    it leaves out is bounded by the attempt's cap alone. Otherwise this raises now,
    not when a task runs. The routes, providers and route caps are copied.

    Whether the cap, the per-call timeout and the recorder's write bounds fit in
    the worker's execution timeout is not checked here: that needs the worker's
    settings and is left to the worker's wiring (DEC-057), which can check it with
    ``orqestra.worker.usage.check_provider_call_budget`` (DEC-059).
    """
    checked_routes = check_routes(routes)
    checked_providers: Mapping[str, Provider] = MappingProxyType(dict(providers))
    check_wiring(checked_routes, checked_providers, timeout)
    if max_cost_units is not None:
        check_units("max_cost_units", max_cost_units)
    cap = check_call_cap("max_provider_calls_per_attempt", max_provider_calls_per_attempt)
    caps = check_route_caps("route_caps", route_caps, cap)
    if caps is not None and not set(caps) <= {route.route_id for route in checked_routes}:
        msg = "route_caps names a route that is not one of the handler's routes"
        raise ValueError(msg)
    billable = billable_routes(checked_providers, non_billable_routes)
    recorder = check_recorder(recorder)
    if billable and recorder is None:
        msg = "a billable provider needs a recorder: pass recorder, or mark the offline mock"
        raise ValueError(msg)

    route_ids = tuple(route.route_id for route in checked_routes)

    def handle(context: TaskContext, payload: JsonValue) -> JsonValue:
        offset, items = _batch(payload)
        attempt_cap, attempt_caps = cap, caps
        ladder = None
        if context.routing_policy is not None:
            attempt_cap, attempt_caps = policy_caps(cap, caps, route_ids, context.routing_policy)
            ladder = context.routing_policy.ladder
        calls = ProviderCalls(
            attempt_id=context.attempt_id,
            cap=attempt_cap,
            recorder=recorder,
            route_caps=attempt_caps,
        )
        results: list[JsonValue] = []
        for position, item in enumerate(items):
            if context.cancellation.is_set():
                raise HandlerCancelled
            try:
                outcome = verify_invoice(
                    item,
                    routes=checked_routes,
                    providers=checked_providers,
                    timeout=timeout,
                    calls=calls,
                    item_index=offset + position,
                    max_cost_units=max_cost_units,
                    cancelled=context.cancellation.is_set,
                    ladder=ladder,
                )
            except VerificationCancelled:
                raise HandlerCancelled from None
            results.append(_item_result(offset + position, outcome))
        return {"offset": offset, "results": results}

    return handle


def policy_caps(
    cap: int,
    route_caps: Mapping[str, int] | None,
    route_ids: Sequence[str],
    policy: RoutingPolicy,
) -> tuple[int, Mapping[str, int]]:
    """The attempt's cap and each route's under ``policy``: the smaller of the two, per route.

    ``cap`` and ``route_caps`` are the handler's own (a route ``route_caps`` leaves out
    is bounded by ``cap``). A route of ``route_ids`` that the policy does not name gets 0.
    """
    attempt = min(cap, policy.max_calls_per_attempt)
    allowed = policy.route_caps()
    own = {} if route_caps is None else route_caps
    per_route: dict[str, int] = {}
    for route_id in route_ids:
        if route_id not in allowed:
            per_route[route_id] = 0
        else:
            per_route[route_id] = min(own.get(route_id, cap), policy.cap_for(route_id), attempt)
    return attempt, MappingProxyType(per_route)


def _batch(payload: JsonValue) -> tuple[int, list[JsonValue]]:
    """The offset and items of a batch payload; raise ``PermanentError`` for any other shape."""
    if not isinstance(payload, dict) or set(payload) != {"offset", "items"}:
        raise PermanentError(BATCH_PAYLOAD_INVALID)
    offset = payload["offset"]
    items = payload["items"]
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise PermanentError(BATCH_PAYLOAD_INVALID)
    if not isinstance(items, list):
        raise PermanentError(BATCH_PAYLOAD_INVALID)
    return offset, items


def _item_result(index: int, outcome: VerificationOutcome) -> JsonValue:
    findings: list[JsonValue] = []
    for finding in outcome.findings:
        findings.append(
            {"rule": finding.rule.value, "verdict": finding.verdict.value, "path": finding.path}
        )
    issues: list[JsonValue] = []
    for issue in outcome.issues:
        issues.append({"code": issue.code.value, "path": issue.path})
    routing: JsonValue = None
    if outcome.routing is not None:
        routing = {"route_id": outcome.routing.route_id}
    result: dict[str, JsonValue] = {
        "index": index,
        "status": outcome.status.value,
        "provider_assisted": outcome.provider_assisted,
        "findings": findings,
        "issues": issues,
        "reason": None if outcome.reason is None else outcome.reason.value,
        "routing": routing,
    }
    if outcome.rung is not None:  # only above rung 0, so a run that never climbs is unchanged
        result["rung"] = outcome.rung
    return result


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
