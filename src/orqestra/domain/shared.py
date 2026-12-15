"""A job's shared data, checked before it is stored (PLAN-P1b 2.1 and 2.2).

Shared data is one JSON object, written with the job and never changed, that
every task of the job can read. ``check_shared_data`` accepts exactly what
PostgreSQL's ``jsonb`` stores and ``json`` reads back the same:

- the top level is a ``dict`` with ``str`` keys;
- values are ``None``, ``bool``, ``int``, finite ``float``, ``str``, ``list``
  or ``dict`` with ``str`` keys, nested at most ``MAX_SHARED_DATA_DEPTH`` deep;
- no string or key holds a NUL character (``jsonb`` refuses ``\\u0000``) or a
  lone surrogate (it has no UTF-8 encoding).

The walk is iterative, so a deep value raises ``ValueError``, never
``RecursionError``. Errors name the rule and the depth, never a key or a value.

The size is not checked here. Its measure is PostgreSQL's rendering of the
stored value, ``octet_length(data::text)``, and the schema's CHECK enforces
``MAX_SHARED_DATA_BYTES``. Rebuilding that rendering in Python would be a second,
drifting measure.
"""

import math
from collections.abc import Mapping

from orqestra.domain.jobs import JsonValue

# Provisional (PLAN-P1b 2.1): the schema's CHECK holds the same literal, and a test pins them equal.
MAX_SHARED_DATA_BYTES = 1_048_576
# Deep enough for any reference table or prompt; shallow enough for every JSON reader.
MAX_SHARED_DATA_DEPTH = 64

_SCALARS = (bool, int, str, type(None))


def check_shared_data(value: object) -> Mapping[str, JsonValue]:
    """Return ``value`` if it is valid shared data; ``TypeError`` or ``ValueError`` otherwise.

    The value is returned as given, not copied: callers treat it as read-only,
    as they do a payload.
    """
    if not isinstance(value, dict):
        msg = f"shared data must be a JSON object, got {type(value).__name__}"
        raise TypeError(msg)
    stack: list[tuple[object, int]] = [(value, 1)]
    while stack:
        item, depth = stack.pop()
        if isinstance(item, dict):
            if depth > MAX_SHARED_DATA_DEPTH:
                msg = f"shared data is nested deeper than {MAX_SHARED_DATA_DEPTH} levels"
                raise ValueError(msg)
            for key, child in item.items():
                if not isinstance(key, str):
                    msg = f"shared data has a key that is not a string, at depth {depth}"
                    raise TypeError(msg)
                _check_text(key, "a key", depth)
                stack.append((child, depth + 1))
        elif isinstance(item, list):
            if depth > MAX_SHARED_DATA_DEPTH:
                msg = f"shared data is nested deeper than {MAX_SHARED_DATA_DEPTH} levels"
                raise ValueError(msg)
            stack.extend((child, depth + 1) for child in item)
        elif isinstance(item, float):
            if not math.isfinite(item):
                msg = f"shared data has a number that is not finite, at depth {depth}"
                raise ValueError(msg)
        elif isinstance(item, str):
            _check_text(item, "a string", depth)
        elif not isinstance(item, _SCALARS):
            kind = type(item).__name__
            msg = f"shared data has a value that is not JSON ({kind}), at depth {depth}"
            raise TypeError(msg)
    return value


def _check_text(text: str, what: str, depth: int) -> None:
    if "\x00" in text:
        msg = f"shared data has {what} with a NUL character, at depth {depth}"
        raise ValueError(msg)
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        msg = f"shared data has {what} that is not valid Unicode, at depth {depth}"
        raise ValueError(msg) from None


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
