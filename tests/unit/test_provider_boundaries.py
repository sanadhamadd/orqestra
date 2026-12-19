"""The providers package's import boundary, that nothing uses it yet, and its mirrored limits.

An AST scan holds every module of ``orqestra.providers`` to an allow-list: the
standard library modules below, the provider contract module, ``orqestra.domain`` and the
package itself. Only ``stdlib_transport`` may import the network stack. No other
``src`` module imports the package, so the adapter is unwired. The adapter copies
the usage ledger's limits instead of importing persistence; a test keeps them equal.

The routing policy module (``orqestra.calls.route_policy``) is held to its own
allow-list: the standard library, the call recording contract and the domain. It
imports no storage, worker, workload, report or provider code.
"""

import ast
import json
import subprocess
import sys
import uuid
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import SecretStr

import orqestra
import orqestra.providers
from orqestra.calls import escalation, route_policy, routing
from orqestra.calls.provider import FieldKind, make_request
from orqestra.persistence import provider_usage
from orqestra.persistence.provider_usage import CallIntent, CallOutcome, CallResult
from orqestra.providers import openrouter, stdlib_transport
from orqestra.providers.openrouter import OpenRouterConfig, OpenRouterProvider
from orqestra.providers.transport import Deadline

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

STDLIB = frozenset(
    {
        "collections",
        "contextlib",
        "dataclasses",
        "datetime",
        "decimal",
        "enum",
        "json",
        "re",
        "time",
        "types",
        "typing",
    }
)
NETWORK = frozenset({"http", "ssl", "socket"})
NETWORK_MODULE = "stdlib_transport.py"
ORQESTRA = ("orqestra.calls.provider", "orqestra.domain", "orqestra.providers")
FORBIDDEN_CALLS = frozenset({"__import__", "eval", "exec", "compile"})


def allowed_orqestra(module: str) -> bool:
    return any(module == root or module.startswith(f"{root}.") for root in ORQESTRA)


def violations(source: str, *, network: bool) -> list[str]:
    """What in ``source`` breaks the providers import rules."""
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            modules = ["." * node.level + (node.module or "")]
        else:
            modules = []
            if isinstance(node, ast.Name) and node.id in FORBIDDEN_CALLS:
                found.append(f"use of {node.id}")
        for module in modules:
            top = module.split(".")[0]
            if top in NETWORK:
                if not network:
                    found.append(f"network import {module}")
            elif top == "orqestra":
                if not allowed_orqestra(module):
                    found.append(f"import {module} is not allowed")
            elif top not in STDLIB:
                found.append(f"import {module} is not allowed")
    return found


def provider_modules() -> list[Path]:
    root = Path(orqestra.providers.__file__ or "").parent
    return sorted(root.rglob("*.py"))


def test_the_scan_finds_every_module() -> None:
    names = {path.name for path in provider_modules()}
    assert names == {"__init__.py", "transport.py", "stdlib_transport.py", "openrouter.py"}


def test_every_module_keeps_to_the_allow_list() -> None:
    for path in provider_modules():
        source = path.read_text(encoding="utf-8")
        assert violations(source, network=path.name == NETWORK_MODULE) == [], path.name


@pytest.mark.parametrize(
    ("source", "network", "expected"),
    [
        ("import http.client", False, ["network import http.client"]),
        ("import ssl", False, ["network import ssl"]),
        ("from socket import create_connection", False, ["network import socket"]),
        ("import http.client\nimport ssl", True, []),
        ("import urllib.request", True, ["import urllib.request is not allowed"]),
        ("import pydantic", False, ["import pydantic is not allowed"]),
        ("from orqestra.config import Settings", False, ["import orqestra.config is not allowed"]),
        ("import orqestra.persistence", False, ["import orqestra.persistence is not allowed"]),
        ("from orqestra.worker import runtime", False, ["import orqestra.worker is not allowed"]),
        ("import orqestra.workloads", False, ["import orqestra.workloads is not allowed"]),
        ("import orqestra.aggregation", False, ["import orqestra.aggregation is not allowed"]),
        ("from orqestra import cli", False, ["import orqestra is not allowed"]),
        ("import orqestra.calls.routing", False, ["import orqestra.calls.routing is not allowed"]),
        ("from orqestra.calls.provider import x", False, []),
        ("from orqestra.domain.errors import x", False, []),
        ("from orqestra.providers.transport import x", False, []),
        ("import orqestra.providersx", False, ["import orqestra.providersx is not allowed"]),
        ("import importlib", False, ["import importlib is not allowed"]),
        ("import subprocess", False, ["import subprocess is not allowed"]),
        ("from . import sibling", False, ["import . is not allowed"]),
        ("x = __import__('os')", False, ["use of __import__"]),
        ("eval('1')", False, ["use of eval"]),
    ],
)
def test_the_scan_catches_what_it_is_meant_to_catch(
    source: str, network: bool, expected: list[str]
) -> None:
    assert violations(source, network=network) == expected


def imports_providers(source: str, module: str) -> bool:
    """Whether ``source``, the code of the dotted ``module``, imports ``orqestra.providers``.

    A relative import is resolved against the module's package, as Python does; one
    that climbs above the top package cannot be resolved, so it counts as an import.
    A package's ``__init__`` is named with it, for example ``orqestra.__init__``.
    """
    package = module.split(".")[:-1]
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                kept = len(package) - (node.level - 1)
                if kept < 1:
                    return True  # above the top package: Python would refuse it
                parts = package[:kept]
                base = ".".join([*parts, *([node.module] if node.module else [])])
            names = [base, *(f"{base}.{alias.name}" for alias in node.names)]
        else:
            continue
        if any(name.split(".")[:2] == ["orqestra", "providers"] for name in names):
            return True
    return False


def module_name(path: Path, src: Path) -> str:
    """The dotted module of ``path`` under ``src``'s parent, ``__init__`` included."""
    return ".".join(path.relative_to(src.parent).with_suffix("").parts)


def test_no_module_outside_the_package_imports_it() -> None:
    src = Path(orqestra.__file__ or "").parent
    providers = Path(orqestra.providers.__file__ or "").parent
    users = [
        path.relative_to(src).as_posix()
        for path in sorted(src.rglob("*.py"))
        if providers not in path.parents
        and imports_providers(path.read_text(encoding="utf-8"), module_name(path, src))
    ]
    assert users == []


@pytest.mark.parametrize(
    ("source", "module", "expected"),
    [
        ("import orqestra.providers.openrouter", "orqestra.worker.builtin", True),
        ("from orqestra.providers import openrouter", "orqestra.worker.builtin", True),
        ("from orqestra import providers", "orqestra.worker.builtin", True),
        ("from orqestra.calls import provider", "orqestra.worker.builtin", False),
        ("import orqestra.persistence", "orqestra.worker.builtin", False),
        ("from ..providers import openrouter", "orqestra.worker.builtin", True),
        ("from .. import providers", "orqestra.worker.builtin", True),
        ("from ..providers.openrouter import OpenRouterProvider", "orqestra.worker.builtin", True),
        ("from . import runtime", "orqestra.worker.builtin", False),
        ("from ..calls import provider", "orqestra.worker.builtin", False),
        ("from ...x import y", "orqestra.worker.builtin", True),
        ("from .providers import openrouter", "orqestra.cli", True),
        ("from . import providers", "orqestra.__init__", True),
        ("from .. import providers", "orqestra.__init__", True),
    ],
)
def test_the_unwired_check_sees_every_form_of_import(
    source: str, module: str, expected: bool
) -> None:
    assert imports_providers(source, module) is expected


def test_the_scan_names_each_file_as_python_does() -> None:
    src = Path(orqestra.__file__ or "").parent
    assert module_name(src / "__init__.py", src) == "orqestra.__init__"
    assert module_name(src / "worker" / "builtin.py", src) == "orqestra.worker.builtin"


def test_the_adapter_loads_no_network_module() -> None:
    # A fresh interpreter without site hooks, so only this import decides what loads.
    root = Path(orqestra.__file__ or "").parent.parent
    probe = (
        "import sys\n"
        f"sys.path.insert(0, {str(root)!r})\n"
        "import orqestra.providers.openrouter\n"
        "print(sorted(m for m in ('http.client', 'ssl') if m in sys.modules))\n"
    )
    command = [sys.executable, "-I", "-S", "-c", probe]
    result = subprocess.run(command, capture_output=True, text=True, check=True, timeout=60)
    assert result.stdout.strip() == "[]"


# --- mirrored constants -----------------------------------------------------------------


def test_the_mirrored_limits_equal_the_ledgers() -> None:
    assert openrouter.AMOUNT_MAX_SCALE == provider_usage.AMOUNT_MAX_SCALE
    assert openrouter.AMOUNT_LIMIT == provider_usage.AMOUNT_LIMIT
    assert str(openrouter.AMOUNT_LIMIT) == str(provider_usage.AMOUNT_LIMIT)
    assert openrouter.TOKEN_MAX == provider_usage.BIGINT_MAX
    assert openrouter.ID_MAX_LENGTH == provider_usage.GENERATION_ID_MAX_LENGTH
    assert openrouter.MODEL_MAX_LENGTH == provider_usage.MODEL_MAX_LENGTH


def test_the_mirrored_rules_equal_their_sources() -> None:
    assert routing._ROUTE_ID.pattern == openrouter.ROUTE_ID_PATTERN
    assert openrouter.CHAT_COMPLETIONS_PATH == stdlib_transport.CHAT_COMPLETIONS_PATH
    assert provider_usage._IDENTIFIER.fullmatch(openrouter.PROMPT_VERSION) is not None


class FakeExchange:
    def __init__(self, body: bytes) -> None:
        self.status = 200
        self._body = [body]

    def read(self, max_bytes: int, deadline: Deadline) -> bytes:
        return self._body.pop(0) if self._body else b""

    def close(self) -> None:
        pass


class FakeTransport:
    def __init__(self, body: bytes) -> None:
        self.body = body

    def post(self, *, path: str, headers: object, body: bytes, deadline: Deadline) -> FakeExchange:
        return FakeExchange(self.body)


def test_an_answer_at_every_limit_can_be_recorded_in_the_ledger() -> None:
    top = 2**63 - 1
    cost = "99999999999999999999.999999999999999999"
    document = {
        "id": "g" * 128,
        "model": "m" * 128,
        "choices": [{"finish_reason": "stop", "message": {"content": "12"}}],
        "usage": {"prompt_tokens": top, "completion_tokens": top, "cost": "__COST__"},
    }
    body = json.dumps(document).replace('"__COST__"', cost).encode()
    config = OpenRouterConfig(credential=SecretStr("sk-test"), route_models={"route-a": "m"})
    provider = OpenRouterProvider(config, FakeTransport(body))
    request = make_request(
        capability="interpret_amount",
        route_id="route-a",
        field_kind=FieldKind.TOTAL,
        raw="twelve",
        timeout=timedelta(seconds=10),
    )
    report = provider.call(request)
    usage = report.response.usage
    assert usage is not None
    attempt = uuid.UUID(int=7)
    CallIntent(
        attempt_id=attempt,
        call_seq=0,
        provider="openrouter",
        route_id=request.route_id,
        capability=request.capability,
        prompt_version=openrouter.PROMPT_VERSION,
        model="m",
        field_kind=request.field_kind,
    )
    result = CallResult(
        attempt_id=attempt,
        call_seq=0,
        outcome=CallOutcome.ANSWERED,
        reported_amount=Decimal(usage.amount),
        reported_unit=usage.unit,
        model_served=report.model_served,
        provider_generation_id=report.generation_id,
        input_tokens=report.input_tokens,
        output_tokens=report.output_tokens,
        latency_ms=report.latency_ms,
    )
    assert result.reported_amount == Decimal(cost)
    assert provider_usage.amount_identity(Decimal(usage.amount)) == (Decimal(cost), 18)


ROUTE_POLICY_STDLIB = frozenset(
    {"collections", "dataclasses", "datetime", "decimal", "enum", "hashlib", "json", "re", "types"}
)
ROUTE_POLICY_ORQESTRA = (
    "orqestra.calls.escalation",
    "orqestra.calls.recording",
    "orqestra.domain",
)


def route_policy_violations(source: str) -> list[str]:
    """What in ``source`` breaks the routing policy module's import rules."""
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            modules = ["." * node.level + (node.module or "")]
        else:
            modules = []
            if isinstance(node, ast.Name) and node.id in FORBIDDEN_CALLS:
                found.append(f"use of {node.id}")
        for module in modules:
            top = module.split(".")[0]
            allowed = any(
                module == root or module.startswith(f"{root}.") for root in ROUTE_POLICY_ORQESTRA
            )
            if not allowed if top == "orqestra" else top not in ROUTE_POLICY_STDLIB:
                found.append(f"import {module} is not allowed")
    return found


def test_the_route_policy_imports_only_the_standard_library_and_the_contracts() -> None:
    source = Path(route_policy.__file__ or "").read_text(encoding="utf-8")
    assert route_policy_violations(source) == []


def test_the_escalation_ladder_imports_only_the_standard_library() -> None:
    """The ladder is pure: route_policy may import it, and it imports no orqestra module."""
    source = Path(escalation.__file__ or "").read_text(encoding="utf-8")
    assert route_policy_violations(source) == []
    imported = {
        node.module or ""
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.ImportFrom)
    } | {
        alias.name
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    assert not any(module.split(".")[0] == "orqestra" for module in imported)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import orqestra.persistence", ["import orqestra.persistence is not allowed"]),
        (
            "from orqestra.persistence.provider_usage import x",
            ["import orqestra.persistence.provider_usage is not allowed"],
        ),
        ("from orqestra.worker import usage", ["import orqestra.worker is not allowed"]),
        ("import orqestra.workloads.invoice", ["import orqestra.workloads.invoice is not allowed"]),
        ("from orqestra.aggregation import budget", ["import orqestra.aggregation is not allowed"]),
        ("import orqestra.providers", ["import orqestra.providers is not allowed"]),
        ("from orqestra.calls.routing import x", ["import orqestra.calls.routing is not allowed"]),
        ("from orqestra import cli", ["import orqestra is not allowed"]),
        ("import pydantic", ["import pydantic is not allowed"]),
        ("import socket", ["import socket is not allowed"]),
        ("from . import recording", ["import . is not allowed"]),
        ("eval('1')", ["use of eval"]),
        ("from orqestra.calls.recording import MAX_CALL_SEQ", []),
        ("from orqestra.domain.errors import x", []),
        ("from decimal import Decimal", []),
    ],
)
def test_the_route_policy_scan_catches_what_it_is_meant_to_catch(
    source: str, expected: list[str]
) -> None:
    assert route_policy_violations(source) == expected


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
