"""The worker's cache of shared job data (PLAN-P1b 2.3). Pure: no I/O, no clock, no threads.

A job's shared data is immutable: its row is written in the job's own
transaction and refused every UPDATE, DELETE and TRUNCATE. So a cached entry
never needs invalidating.

``SharedCache`` maps a job id to the stored JSON text of a present row. It holds
no entry for a job without shared data: the job read the claim already makes
says that (PLAN-P1b R1). It evicts the least recently used entries by bytes.
Each entry costs its text's UTF-8 length plus ``ENTRY_OVERHEAD_BYTES``, and the
total never exceeds ``max_bytes``. ``get`` parses the text afresh on every call,
so a handler that mutates its copy can never change what a later attempt sees.

It is not thread-safe: the supervisor that claims tasks is its only user.
"""

import json
import uuid
from collections import OrderedDict
from typing import Final

from orqestra.domain.jobs import JsonValue

ENTRY_OVERHEAD_BYTES: Final = 64
# The cost of the smallest entry, the text "{}": a cache must hold at least one.
MIN_CACHE_BYTES: Final = ENTRY_OVERHEAD_BYTES + 2


class SharedCache:
    """An LRU cache, bounded by bytes, of jobs' shared data as stored JSON text."""

    def __init__(self, max_bytes: int) -> None:
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int):
            msg = f"max_bytes must be an integer, got {type(max_bytes).__name__}"
            raise TypeError(msg)
        if max_bytes < MIN_CACHE_BYTES:
            msg = f"max_bytes must be at least {MIN_CACHE_BYTES}"
            raise ValueError(msg)
        self._max_bytes = max_bytes
        self._entries: OrderedDict[uuid.UUID, tuple[str, int]] = OrderedDict()
        self._total = 0

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    @property
    def total_bytes(self) -> int:
        """The bytes the entries cost now, overhead included; never above ``max_bytes``."""
        return self._total

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, job_id: object) -> bool:
        return job_id in self._entries

    def get(self, job_id: uuid.UUID) -> JsonValue:
        """``None`` on a miss, else a fresh parse of the cached text: a new object every call.

        A hit becomes the most recently used entry. Shared data is always a
        JSON object, so ``None`` is never a cached value.
        """
        entry = self._entries.get(job_id)
        if entry is None:
            return None
        self._entries.move_to_end(job_id)
        parsed: JsonValue = json.loads(entry[0])
        return parsed

    def put(self, job_id: uuid.UUID, text: str) -> None:
        """Remember ``job_id``'s stored shared data text as the most recently used entry.

        The text must be a JSON object. An entry that alone costs more than
        ``max_bytes`` raises ``ValueError`` and changes nothing; otherwise the
        least recently used entries are evicted until it fits. Putting a job
        again replaces its entry.
        """
        given: object = job_id  # checked at run time too: a str key would be another job
        if not isinstance(given, uuid.UUID):
            msg = f"job_id must be a UUID, got {type(given).__name__}"
            raise TypeError(msg)
        cost = ENTRY_OVERHEAD_BYTES + _text_bytes(text)
        if cost > self._max_bytes:
            msg = f"a cache entry of {cost} bytes exceeds the cache's {self._max_bytes} bytes"
            raise ValueError(msg)
        old = self._entries.pop(job_id, None)
        if old is not None:
            self._total -= old[1]
        while self._entries and self._total + cost > self._max_bytes:
            _, (_, evicted) = self._entries.popitem(last=False)
            self._total -= evicted
        self._entries[job_id] = (text, cost)
        self._total += cost


def _text_bytes(text: object) -> int:
    """The UTF-8 size of stored JSON object text. Refuses anything else."""
    if not isinstance(text, str):
        msg = f"a cache entry must be JSON text, got {type(text).__name__}"
        raise TypeError(msg)
    try:
        parsed = json.loads(text)
    except ValueError:
        msg = "a cache entry must be JSON text"
        raise ValueError(msg) from None
    if not isinstance(parsed, dict):
        msg = "a cache entry must be the text of a JSON object"
        raise ValueError(msg)
    try:
        return len(text.encode("utf-8"))
    except UnicodeEncodeError:
        msg = "a cache entry must be valid Unicode text"
        raise ValueError(msg) from None


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
