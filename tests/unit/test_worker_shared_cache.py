"""The worker's shared data cache (PLAN-P1b P1b-1): LRU by bytes, fresh copies, bounded always."""

import json
import random
import uuid

import pytest

from orqestra.worker import shared_cache
from orqestra.worker.shared_cache import ENTRY_OVERHEAD_BYTES, MIN_CACHE_BYTES, SharedCache

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]


def job(n: int) -> uuid.UUID:
    return uuid.UUID(int=n)


def text_of(size: int) -> str:
    """JSON object text of exactly ``size`` UTF-8 bytes (at least 8)."""
    text = '{"v":"' + "x" * (size - 8) + '"}'
    assert len(text.encode()) == size
    return text


def cost(text: str) -> int:
    return ENTRY_OVERHEAD_BYTES + len(text.encode())


def test_a_miss_is_none_and_a_hit_is_parsed() -> None:
    cache = SharedCache(10_000)
    assert cache.get(job(1)) is None
    cache.put(job(2), '{"rate": 1.08, "names": ["a", "b"]}')
    cache.put(job(3), "{}")
    assert cache.get(job(2)) == {"rate": 1.08, "names": ["a", "b"]}
    assert cache.get(job(3)) == {}
    assert (len(cache), job(2) in cache, job(1) in cache) == (2, True, False)


def test_there_is_no_absent_entry() -> None:
    # PLAN-P1b R1: the job read says a job has no shared data, so the cache never does.
    assert not hasattr(shared_cache, "ABSENT")
    cache = SharedCache(10_000)
    with pytest.raises(TypeError, match="JSON text"):
        cache.put(job(1), None)  # type: ignore[arg-type]
    assert len(cache) == 0


def test_every_get_is_a_fresh_copy() -> None:
    cache = SharedCache(10_000)
    cache.put(job(1), '{"table": {"a": [1, 2]}}')
    first = cache.get(job(1))
    assert isinstance(first, dict)
    table = first["table"]
    assert isinstance(table, dict)
    items = table["a"]
    assert isinstance(items, list)
    items.append(3)
    first["added"] = True
    assert cache.get(job(1)) == {"table": {"a": [1, 2]}}
    assert cache.get(job(1)) is not cache.get(job(1))


def test_the_least_recently_used_entry_is_evicted_by_bytes() -> None:
    small = text_of(100)
    cache = SharedCache(3 * cost(small))
    for n in (1, 2, 3):
        cache.put(job(n), small)
    assert cache.total_bytes == cache.max_bytes
    cache.get(job(1))  # 1 is now the most recent: 2 is the oldest
    cache.put(job(4), small)
    assert [n for n in (1, 2, 3, 4) if job(n) in cache] == [1, 3, 4]


def test_a_large_entry_evicts_as_many_as_it_needs() -> None:
    small, large = text_of(100), text_of(250)
    cache = SharedCache(4 * cost(small))
    for n in (1, 2, 3, 4):
        cache.put(job(n), small)
    cache.put(job(5), large)
    assert [n for n in range(1, 6) if job(n) in cache] == [3, 4, 5]
    assert cache.total_bytes <= cache.max_bytes


def test_an_entry_larger_than_the_cache_is_refused_and_changes_nothing() -> None:
    cache = SharedCache(cost(text_of(200)))
    cache.put(job(1), text_of(100))
    with pytest.raises(ValueError, match="exceeds the cache") as caught:
        cache.put(job(2), text_of(201))
    assert "xxxx" not in str(caught.value)
    assert (len(cache), job(1) in cache, job(2) in cache) == (1, True, False)
    cache.put(job(2), text_of(200))  # exactly the cache's size fits, evicting the rest
    assert (len(cache), cache.total_bytes) == (1, cache.max_bytes)


def test_putting_a_job_again_replaces_it_without_double_counting() -> None:
    cache = SharedCache(10_000)
    cache.put(job(1), text_of(100))
    cache.put(job(1), text_of(100))
    cache.put(job(1), "{}")
    assert (len(cache), cache.total_bytes) == (1, MIN_CACHE_BYTES)


def test_many_small_entries_are_bounded_too() -> None:
    cache = SharedCache(10 * MIN_CACHE_BYTES)
    for n in range(1000):
        cache.put(job(n), "{}")
    assert len(cache) == 10
    assert cache.total_bytes == cache.max_bytes


def test_multibyte_text_is_counted_in_utf8_bytes() -> None:
    text = '{"v":"東京"}'
    cache = SharedCache(10_000)
    cache.put(job(1), text)
    assert (
        cache.total_bytes
        == ENTRY_OVERHEAD_BYTES + len(text.encode())
        > ENTRY_OVERHEAD_BYTES + len(text)
    )


@pytest.mark.parametrize(
    ("cached", "error", "match"),
    [
        pytest.param("[1, 2]", ValueError, "JSON object", id="array-text"),
        pytest.param("null", ValueError, "JSON object", id="null-text"),
        pytest.param("{not json", ValueError, "JSON text", id="not-json"),
        pytest.param(b"{}", TypeError, "JSON text", id="bytes"),
        pytest.param(None, TypeError, "JSON text", id="none"),
        pytest.param({"a": 1}, TypeError, "JSON text", id="parsed-object"),
        pytest.param('{"a": "\ud800"}', ValueError, "valid Unicode", id="lone-surrogate"),
    ],
)
def test_only_json_object_text_can_be_cached(
    cached: object, error: type[Exception], match: str
) -> None:
    cache = SharedCache(10_000)
    with pytest.raises(error, match=match):
        cache.put(job(1), cached)  # type: ignore[arg-type]
    assert len(cache) == 0


def test_the_job_id_must_be_a_uuid() -> None:
    cache = SharedCache(10_000)
    with pytest.raises(TypeError, match="UUID"):
        cache.put(str(job(1)), "{}")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("max_bytes", "error"),
    [(True, TypeError), (1.5, TypeError), ("100", TypeError), (0, ValueError), (65, ValueError)],
)
def test_the_size_must_be_an_integer_that_holds_the_smallest_entry(
    max_bytes: object, error: type[Exception]
) -> None:
    with pytest.raises(error, match="max_bytes"):
        SharedCache(max_bytes)  # type: ignore[arg-type]
    assert ENTRY_OVERHEAD_BYTES + len("{}") == MIN_CACHE_BYTES
    assert SharedCache(MIN_CACHE_BYTES).max_bytes == MIN_CACHE_BYTES


def test_property_the_total_never_exceeds_the_bound_and_matches_the_entries() -> None:
    rng = random.Random(3)
    for _ in range(200):
        cache = SharedCache(rng.randrange(MIN_CACHE_BYTES, 3000))
        model: dict[uuid.UUID, str] = {}
        for _ in range(rng.randrange(1, 60)):
            key = job(rng.randrange(12))
            if rng.random() < 0.6:
                text = "{}" if rng.random() < 0.3 else text_of(rng.randrange(8, 1200))
                try:
                    cache.put(key, text)
                except ValueError:
                    assert cost(text) > cache.max_bytes
                    continue
                model[key] = text
                assert key in cache
            else:
                got = cache.get(key)
                if got is not None:
                    assert got == json.loads(model[key])
            assert cache.total_bytes <= cache.max_bytes
            assert len(cache) <= len(model)


def test_property_a_caller_s_mutation_never_changes_a_later_get() -> None:
    rng = random.Random(5)
    cache = SharedCache(1_000_000)
    for n in range(100):
        value = {
            f"k{i}": [rng.randrange(100) for _ in range(3)] for i in range(rng.randrange(1, 5))
        }
        cache.put(job(n), json.dumps(value))
        got = cache.get(job(n))
        assert isinstance(got, dict)
        for items in got.values():
            assert isinstance(items, list)
            items.clear()
        got["extra"] = None
        assert cache.get(job(n)) == value


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
