"""Invoice totals per supplier and currency, as a part step and a combine step. Pure, no I/O.

**An item** is one invoice's summary, a closed object::

    {"supplier": str, "currency": str, "total": str}

- ``supplier`` is 1 to ``MAX_SUPPLIER_CHARS`` printable characters, not blank.
  Python's ``isprintable`` counts the ASCII space as printable but no other space
  separator, so a name holding a no-break space (U+00A0) or another Unicode space is
  refused;
- ``currency`` is three ASCII capital letters, such as ``EUR`` (no list is checked);
- ``total`` is a non-negative exact decimal string: ``0`` or digits without a leading
  zero, up to ``MAX_INTEGER_DIGITS`` of them, then optionally a point and 1 to
  ``MAX_SCALE`` digits, such as ``1234.50``. A number, an exponent, a sign or a
  separator is refused, so no value is ever read through a binary float.

**A result**, from a part and from a combine step alike, is::

    {"totals": {supplier: {currency: {"invoices": int, "total": str}}}}

``invoices`` counts the items in the group (at least 1) and ``total`` is their exact
sum, written with the largest scale among them: ``1.5`` and ``2.25`` make ``3.75``,
and ``1.50`` and ``2.50`` make ``4.00``. Amounts are integers scaled by a power of ten
throughout, never floats.

**The combine contract** (PLAN-P1 section 3.5) holds by construction:

- a part and a combine step return the same type, and the combine step accepts it;
- ``merge`` is associative, and commutative too: counts and scaled values add, and
  the scale of a sum is the largest scale, so any tree of merges over the same items
  gives an equal result, written byte for byte the same;
- a combine step with one input returns that input's totals, so a one-part job's
  answer is its part's.

**Refusals** are ``PermanentError``, so the task fails and is not retried (DEC-009):
``PAYLOAD_INVALID`` for a payload of another shape, ``ITEM_INVALID`` for an item that
is not as above, and ``INPUT_INVALID`` for a combine input that is not a result or
whose keys are not the payload's, in order (a combine step given no inputs at all is
``INPUT_INVALID`` first). A message carries a code and a positional
path, never a value.

**Size (FINAL-AUDIT-P1 N1).** A merged result holds the union of its inputs' groups, so
it can be larger than any input, and a combine step high in the tree can pass the
job's ``max_result_bytes`` after every part has run. The worker then fails that task as
``ResultTooLarge`` and the job fails late. The bound must fit the *final* answer: about
``result_bytes`` of the totals of every distinct supplier and currency in the job.
``result_bytes`` reproduces PostgreSQL's ``octet_length(result::text)`` for the values
this module builds, as a test oracle and for sizing a job by hand. It decides
nothing: the database measures a result (``orqestra.persistence.stages.result_size``,
used by the completion backstop and the worker's check before completing), and no
code path compares ``result_bytes`` with ``max_result_bytes``.
"""

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from orqestra.domain.errors import PermanentError
from orqestra.domain.jobs import JsonValue

JOB_KIND = "supplier_totals"

PAYLOAD_INVALID = "supplier_totals_payload_invalid"
ITEM_INVALID = "supplier_totals_item_invalid"
INPUT_INVALID = "supplier_totals_input_invalid"

MAX_SUPPLIER_CHARS = 128
MAX_INTEGER_DIGITS = 30
MAX_SCALE = 6

_ITEM_KEYS = frozenset({"supplier", "currency", "total"})
_GROUP_KEYS = frozenset({"invoices", "total"})
_CURRENCY = re.compile(r"[A-Z]{3}", re.ASCII)
_ITEM_AMOUNT = re.compile(
    rf"(0|[1-9][0-9]{{0,{MAX_INTEGER_DIGITS - 1}}})(?:\.([0-9]{{1,{MAX_SCALE}}}))?", re.ASCII
)
# A sum has no digit bound of its own: the job's max_result_bytes bounds a result.
_RESULT_AMOUNT = re.compile(rf"(0|[1-9][0-9]*)(?:\.([0-9]{{1,{MAX_SCALE}}}))?", re.ASCII)


@dataclass(frozen=True, slots=True)
class Total:
    """One group's count and exact sum: ``units`` in steps of ``10 ** -scale``."""

    invoices: int
    units: int
    scale: int

    def plus(self, other: "Total") -> "Total":
        """The two groups as one: counts and sums add, at the larger scale."""
        scale = max(self.scale, other.scale)
        units = self.units * 10 ** (scale - self.scale) + other.units * 10 ** (scale - other.scale)
        return Total(self.invoices + other.invoices, units, scale)

    @property
    def text(self) -> str:
        """The sum as an exact decimal string with ``scale`` digits after the point."""
        return format_amount(self.units, self.scale)


type Totals = Mapping[tuple[str, str], Total]
"""Groups keyed by ``(supplier, currency)``."""


def parse_amount(text: object) -> tuple[int, int] | None:
    """An item's ``total`` as ``(units, scale)``, or ``None`` for anything not as documented."""
    return _parse(text, _ITEM_AMOUNT)


def format_amount(units: int, scale: int) -> str:
    """``units`` steps of ``10 ** -scale`` as a decimal string, such as ``1234.50``."""
    if scale == 0:
        return str(units)
    whole, fraction = divmod(units, 10**scale)
    return f"{whole}.{fraction:0{scale}d}"


def merge(left: Totals, right: Totals) -> dict[tuple[str, str], Total]:
    """The groups of both, with a group in both added. Associative and commutative."""
    merged = dict(left)
    for key, total in right.items():
        merged[key] = merged[key].plus(total) if key in merged else total
    return merged


def fold(parts: Iterable[Totals]) -> dict[tuple[str, str], Total]:
    """Every ``parts`` merged from left to right; no parts give no groups."""
    merged: dict[tuple[str, str], Total] = {}
    for part in parts:
        merged = merge(merged, part)
    return merged


def item_totals(items: Sequence[JsonValue], *, offset: int = 0) -> dict[tuple[str, str], Total]:
    """The groups of ``items``. ``offset`` numbers them in refusal messages, as in the job."""
    totals: dict[tuple[str, str], Total] = {}
    for position, item in enumerate(items):
        key, total = _item(item, offset + position)
        totals[key] = totals[key].plus(total) if key in totals else total
    return totals


def part_totals(payload: JsonValue) -> JsonValue:
    """The part step: the result for a stage 0 payload ``{"offset", "items", "params"}``."""
    if not isinstance(payload, dict) or set(payload) != {"offset", "items", "params"}:
        raise PermanentError(PAYLOAD_INVALID)
    offset = payload["offset"]
    items = payload["items"]
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise PermanentError(PAYLOAD_INVALID)
    if not isinstance(items, list) or not items:
        raise PermanentError(PAYLOAD_INVALID)
    _check_params(payload["params"])
    return to_result(item_totals(items, offset=offset))


def combine_totals(payload: JsonValue, inputs: Sequence[tuple[str, JsonValue]] | None) -> JsonValue:
    """The combine step: the merge of ``inputs``, in order, for a payload ``{"inputs", "params"}``.

    ``inputs`` are the ``(task key, result)`` pairs the worker loads, in the payload's
    order; their keys must be the payload's ``inputs``, in that order. ``None`` (no
    inputs loaded, a wiring defect) is refused as ``INPUT_INVALID`` before anything
    else is read.
    """
    if inputs is None:
        raise PermanentError(f"{INPUT_INVALID}: a combine step was given no inputs")
    if not isinstance(payload, dict) or set(payload) != {"inputs", "params"}:
        raise PermanentError(PAYLOAD_INVALID)
    keys = payload["inputs"]
    if not isinstance(keys, list) or not keys:
        raise PermanentError(PAYLOAD_INVALID)
    _check_params(payload["params"])
    if [key for key, _ in inputs] != keys:
        raise PermanentError(f"{INPUT_INVALID}: inputs do not match the payload")
    results = (read_result(result, f"inputs[{i}]") for i, (_, result) in enumerate(inputs))
    return to_result(fold(results))


def to_result(totals: Totals) -> JsonValue:
    """``totals`` as a result, suppliers and currencies in code-point order."""
    groups: dict[str, dict[str, JsonValue]] = {}
    for supplier, currency in sorted(totals):
        total = totals[supplier, currency]
        groups.setdefault(supplier, {})[currency] = {
            "invoices": total.invoices,
            "total": total.text,
        }
    suppliers: dict[str, JsonValue] = dict(groups)
    return {"totals": suppliers}


def read_result(value: JsonValue, path: str = "result") -> dict[tuple[str, str], Total]:
    """The groups of a result; ``PermanentError(INPUT_INVALID)`` for anything else.

    ``path`` names the value in the refusal's message.
    """
    if not isinstance(value, dict) or set(value) != {"totals"}:
        raise PermanentError(f"{INPUT_INVALID}: {path}")
    suppliers = value["totals"]
    if not isinstance(suppliers, dict):
        raise PermanentError(f"{INPUT_INVALID}: {path}.totals")
    totals: dict[tuple[str, str], Total] = {}
    for s_index, (supplier, currencies) in enumerate(sorted(suppliers.items())):
        where = f"{path}.totals[{s_index}]"
        if not _is_supplier(supplier) or not isinstance(currencies, dict) or not currencies:
            raise PermanentError(f"{INPUT_INVALID}: {where}")
        for c_index, (currency, group) in enumerate(sorted(currencies.items())):
            total = _group(group)
            if _CURRENCY.fullmatch(currency) is None or total is None:
                raise PermanentError(f"{INPUT_INVALID}: {where}[{c_index}]")
            totals[supplier, currency] = total
    return totals


def result_bytes(value: JsonValue) -> int:
    """The bytes of ``value`` as PostgreSQL renders it from ``jsonb``: ``octet_length(v::text)``.

    A test oracle only: the database measures a result, and nothing compares this
    with ``max_result_bytes`` (see the module's Size note).
    PostgreSQL stores an object's keys shortest first, then by their UTF-8 bytes, and
    writes ``", "`` and ``": "`` between members. Floats are refused (``TypeError``):
    their ``numeric`` rendering is not reproduced here, and no result of this module
    holds one.
    """
    return len(jsonb_text(value).encode("utf-8"))


def jsonb_text(value: JsonValue) -> str:
    """``value`` as PostgreSQL writes it from ``jsonb`` (``v::text``): a test oracle.

    Equal results give equal text whatever their key order, so two stored answers can
    be compared byte for byte with what this module computes.
    """
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return _jsonb_string(value)
    if isinstance(value, list):
        return "[" + ", ".join(jsonb_text(item) for item in value) + "]"
    if isinstance(value, dict):
        keys = sorted(value, key=lambda key: (len(key.encode("utf-8")), key.encode("utf-8")))
        members = (f"{_jsonb_string(key)}: {jsonb_text(value[key])}" for key in keys)
        return "{" + ", ".join(members) + "}"
    msg = f"result_bytes does not measure a {type(value).__name__}"
    raise TypeError(msg)


_ESCAPES = {
    '"': '\\"',
    "\\": "\\\\",
    "\b": "\\b",
    "\f": "\\f",
    "\n": "\\n",
    "\r": "\\r",
    "\t": "\\t",
}


def _jsonb_string(text: str) -> str:
    """``text`` quoted as PostgreSQL's ``escape_json`` writes it."""
    out = []
    for char in text:
        if char in _ESCAPES:
            out.append(_ESCAPES[char])
        elif char < " ":
            out.append(f"\\u{ord(char):04x}")
        else:
            out.append(char)
    return '"' + "".join(out) + '"'


def _parse(text: object, pattern: re.Pattern[str]) -> tuple[int, int] | None:
    if type(text) is not str:
        return None
    match = pattern.fullmatch(text)
    if match is None:
        return None
    whole, fraction = match.group(1), match.group(2) or ""
    try:
        return int(whole + fraction), len(fraction)
    except ValueError:  # beyond int()'s digit limit: no result of a real job is that long
        return None


def _is_supplier(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= MAX_SUPPLIER_CHARS
        and value.isprintable()
        and bool(value.strip())
    )


def _item(item: JsonValue, index: int) -> tuple[tuple[str, str], Total]:
    path = f"items[{index}]"
    if not isinstance(item, dict) or set(item) != _ITEM_KEYS:
        raise PermanentError(f"{ITEM_INVALID}: {path}")
    supplier, currency = item["supplier"], item["currency"]
    if not isinstance(supplier, str) or not _is_supplier(supplier):
        raise PermanentError(f"{ITEM_INVALID}: {path}.supplier")
    if not isinstance(currency, str) or _CURRENCY.fullmatch(currency) is None:
        raise PermanentError(f"{ITEM_INVALID}: {path}.currency")
    amount = parse_amount(item["total"])
    if amount is None:
        raise PermanentError(f"{ITEM_INVALID}: {path}.total")
    return (supplier, currency), Total(1, *amount)


def _group(group: JsonValue) -> Total | None:
    if not isinstance(group, dict) or set(group) != _GROUP_KEYS:
        return None
    invoices = group["invoices"]
    if isinstance(invoices, bool) or not isinstance(invoices, int) or invoices < 1:
        return None
    amount = _parse(group["total"], _RESULT_AMOUNT)
    if amount is None:
        return None
    return Total(invoices, *amount)


def _check_params(params: JsonValue) -> None:
    """This workload takes no parameters: ``params`` is ``null`` or ``{}``."""
    if params is not None and params != {}:
        raise PermanentError(f"{PAYLOAD_INVALID}: params")


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
