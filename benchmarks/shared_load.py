"""The cost of loading a job's shared data, and whether its bound is safe (PLAN-P1b S4, P1b-6).

A worker whose kind accepts shared data loads a job's text once per job
(``Worker._load_shared``). On a cache miss it reads the text in one supervisor
statement, ``read_shared_text``, under the operation guard: a read slower than
``db_operation_timeout`` ends the process (exit 4), and since a failed load
caches nothing, every worker that claims the job ends the same way (N1: a poison
job). The text is then checked and kept by ``SharedCache.put`` and parsed for
the attempt by ``SharedCache.get``; a cache hit is that parse alone. Both parses
run outside the guard, before the lease check.

**What is measured**, at 1 KB, 64 KB, 256 KB and 1 MiB (``MAX_SHARED_DATA_BYTES``),
each exactly that size as PostgreSQL measures it (the generated ``size_bytes``):

- *guarded*: ``read_shared_text`` alone, the statement under the guard: discarded
  warm-up runs, then ``--runs`` timed runs (p50, p99, max);
- *cold*: the same read once after each of ``--cold-restarts`` server restarts
  (``--container``, a dedicated ``orqestra-bench-*`` container). A restart empties
  ``shared_buffers``, not the operating system's page cache. Without a container
  it is one read, the first after the data was stored, and the record says so;
- *miss*: read, ``put`` and ``get`` on a fresh cache, as one claim's miss;
- *hit*: ``get`` alone, the parse every attempt pays.

The data is a seeded reference-table-like object of pseudo-random strings, which
TOAST cannot compress much, so the read pays a real detoast; the record keeps the
compressed size on disk (``pg_column_size``) beside the text size. It is stored
through ``submit_job``, the real write path.

**The verdict** covers the guarded statement only: at 1 MiB, the worst of every
cold read and the warm p99, times ``MARGIN`` (3), must be at most
``TIMEOUT_MS`` (2 s). If not, the tool exits 4: the bound is not changed here,
that is the Manager's call and a migration.

**Memory.** A child process holds what a combine attempt holds at once: the inputs
of a combine task whose inputs total ``--combine-input-bytes`` (default 10 MiB, the
largest input load P1-7 measured, not a limit), and 1 MiB of shared data with its
parsed copies. It reports its peak RSS (``ru_maxrss``) and the same figure taken
after it had imported and connected. The figure is reported, not judged.

The figures depend on the machine and the server; they are recorded, never
asserted. Run against the benchmark database (``benchmarks.database``)::

    uv run python -m benchmarks.shared_load --out benchmarks/results/shared_load/shared_load.json \\
        [--markdown build/bench/shared_load.md] [--container orqestra-bench-pg]

The committed record lives in its own directory, ``RECORD``: ``benchmarks.report``
reads every top-level ``benchmarks/results/*.json`` as a benchmark cell, and would
refuse this record there.
"""

import argparse
import json
import os
import random
import resource
import string
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import psycopg
from psycopg.rows import TupleRow

from benchmarks.database import (
    UnsafeBenchDatabaseError,
    connect_verified,
    create_run_schema,
    drop_run_schema,
    require_bench_database_url,
    run_schema_name,
    schema_url,
    unreachable_message,
)
from benchmarks.fleet_read import (
    COLD_FIRST_RUN,
    COLD_SERVER,
    NOISY_LOAD,
    Server,
    distribution,
    load_average,
    noisy,
    require_free_disk,
)
from benchmarks.result import ROOT, code_state, environment

# The staged benchmark's own plan and completion helpers, so a combine task's inputs are
# made exactly as P1-7's input-load figure made them.
from benchmarks.run import (
    STAGED_FAN_IN,
    _finish,  # private on purpose: the same in-process completion P1-7 measured with
    _parts_plan,  # private on purpose: the same staged plan
    _submit_plan,  # private on purpose: the same staged submission
)
from orqestra.domain.jobs import AttemptSucceeded, JobSubmission, JsonValue, TaskSpec
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES
from orqestra.persistence.jobs import submit_job
from orqestra.persistence.migrate import migrate
from orqestra.persistence.shared_data import read_shared_text
from orqestra.persistence.stages import read_combine_inputs, result_size
from orqestra.worker.settings import DEFAULT_SHARED_CACHE_BYTES
from orqestra.worker.shared_cache import SharedCache

Conn = psycopg.Connection[TupleRow]

FORMAT = 1
RESULT_KIND = "shared_load"
# The committed record, outside the top level that benchmarks.report reads as cells.
RECORD = Path("benchmarks/results/shared_load/shared_load.json")
SIZES = (1_024, 65_536, 262_144, MAX_SHARED_DATA_BYTES)
DEFAULT_RUNS = 30
DEFAULT_WARMUPS = 3
DEFAULT_COLD_RESTARTS = 3
DEFAULT_COMBINE_INPUT_BYTES = 10 * 1024 * 1024  # P1-7's largest measured input load
TIMEOUT_MS = 2000.0
MARGIN = 3
# usage.md's worker example (test values, DEC-034): the timeout a reader may have set,
# and the lease the miss path's parses count against.
EXAMPLE_DB_OPERATION_TIMEOUT_MS = 800.0
EXAMPLE_LEASE_MS = 4000.0
SEED = 1_048_576
JOB_KIND = "bench.shared"  # no worker ever claims it
EXIT_DOES_NOT_FIT = 4
COPYRIGHT = "<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->"
_ALPHABET = string.ascii_letters + string.digits
_CHILD_URL = "ORQESTRA_SHARED_LOAD_CHILD_URL"


# --- the data ---------------------------------------------------------------------


def build_shared(size: int, seed: int) -> dict[str, JsonValue]:
    """A reference-table-like object of seeded pseudo-random strings, a little under ``size``.

    Every string is ASCII letters and digits, so its JSON text needs no escape and
    the padding ``fit_to_size`` adds grows the text one byte per character.
    """
    rng = random.Random(seed)  # benchmark data, not a secret
    rows: dict[str, JsonValue] = {}
    data: dict[str, JsonValue] = {"pad": "", "rows": rows}
    used = len('{"pad": "", "rows": {}}')
    index = 0
    while True:
        row: dict[str, JsonValue] = {
            "code": "".join(rng.choices(_ALPHABET, k=8)),
            "name": "".join(rng.choices(_ALPHABET, k=24)),
            "rate": rng.randrange(10**6),
        }
        cost = len(json.dumps({f"r{index:06d}": row})) - 2 + (2 if rows else 0)
        if used + cost > size - 16:
            return data
        rows[f"r{index:06d}"] = row
        used += cost
        index += 1


def pg_size(conn: Conn, data: Mapping[str, JsonValue]) -> int:
    """``data``'s size as the schema measures shared data: its ``jsonb`` text in bytes."""
    row = conn.execute(f"SELECT {result_size('%s')}", (json.dumps(data),)).fetchone()
    assert row is not None
    return int(row[0])


def fit_to_size(conn: Conn, size: int, seed: int) -> dict[str, JsonValue]:
    """``build_shared(size, seed)``, padded until PostgreSQL measures it at exactly ``size``."""
    data = build_shared(size, seed)
    short = size - pg_size(conn, data)
    if short < 0:
        msg = f"the data for {size} bytes is already larger"
        raise RuntimeError(msg)
    data["pad"] = "x" * short
    measured = pg_size(conn, data)
    if measured != size:
        msg = f"the data for {size} bytes measures {measured}"
        raise RuntimeError(msg)
    return data


def store_shared(conn: Conn, data: Mapping[str, JsonValue]) -> uuid.UUID:
    """A one-task job carrying ``data`` as its shared data, through ``submit_job``."""
    submission = JobSubmission(
        JOB_KIND,
        (TaskSpec("t-0", {}, 1),),
        idempotency_key=f"shared-{uuid.uuid4().hex}",
        shared=data,
    )
    return submit_job(cast(psycopg.Connection[Any], conn), submission).job.id


def stored_sizes(conn: Conn, job_id: uuid.UUID) -> tuple[int, int]:
    """The stored row's ``size_bytes`` and its size on disk, compressed (``pg_column_size``)."""
    row = conn.execute(
        "SELECT size_bytes, pg_column_size(data) FROM job_shared_data WHERE job_id = %s",
        (job_id,),
    ).fetchone()
    assert row is not None
    return int(row[0]), int(row[1])


# --- the timings ------------------------------------------------------------------


def time_guarded(conn: Conn, job_id: uuid.UUID) -> float:
    """Seconds for ``read_shared_text``, the statement under the operation guard."""
    began = time.perf_counter()
    text = read_shared_text(conn, job_id)
    elapsed = time.perf_counter() - began
    assert text is not None
    return elapsed


def time_miss(conn: Conn, job_id: uuid.UUID) -> float:
    """Seconds for one claim's miss: the read, ``put`` and ``get`` on a fresh cache."""
    cache = SharedCache(DEFAULT_SHARED_CACHE_BYTES)
    began = time.perf_counter()
    text = read_shared_text(conn, job_id)
    assert text is not None
    cache.put(job_id, text)
    cache.get(job_id)
    return time.perf_counter() - began


def time_hit(cache: SharedCache, job_id: uuid.UUID) -> float:
    """Seconds for one attempt's ``get`` on a cache that holds the job: a fresh parse."""
    began = time.perf_counter()
    cache.get(job_id)
    return time.perf_counter() - began


def _ms(values: Sequence[float]) -> dict[str, float | int]:
    return distribution([round(value * 1000, 4) for value in values])


def measure_size(
    server: Server,
    url: str,
    size: int,
    *,
    runs: int,
    warmups: int,
    cold_restarts: int,
    load: Callable[[], list[float]] = load_average,
) -> dict[str, Any]:
    """One size's figures, on the migrated schema at ``url``."""
    load_before = load()
    with psycopg.connect(url, autocommit=True) as conn:
        data = fit_to_size(conn, size, SEED + size)
        job_id = store_shared(conn, data)
        size_bytes, stored_bytes = stored_sizes(conn, job_id)
    cold: list[float] = []
    for _ in range(cold_restarts if server.container else 1):
        server.restart()
        with psycopg.connect(url, autocommit=True) as conn:
            cold.append(time_guarded(conn, job_id))
    with psycopg.connect(url, autocommit=True) as conn:
        for _ in range(warmups):
            time_guarded(conn, job_id)
            time_miss(conn, job_id)
        guarded = [time_guarded(conn, job_id) for _ in range(runs)]
        miss = [time_miss(conn, job_id) for _ in range(runs)]
        text = read_shared_text(conn, job_id)
    assert text is not None
    cache = SharedCache(DEFAULT_SHARED_CACHE_BYTES)
    cache.put(job_id, text)
    for _ in range(warmups):
        time_hit(cache, job_id)
    hit = [time_hit(cache, job_id) for _ in range(runs)]
    load_after = load()
    return {
        "size": size,
        "size_bytes": size_bytes,
        "stored_bytes": stored_bytes,
        "cold_ms": [round(value * 1000, 4) for value in cold],
        "guarded_ms": _ms(guarded),
        "miss_ms": _ms(miss),
        "hit_ms": _ms(hit),
        "load_before": load_before,
        "load_after": load_after,
        "noisy": noisy(load_before, load_after),
    }


def bound_check(measurements: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The verdict on the bound: the worst guarded read at the bound, times ``MARGIN``."""
    (at_bound,) = [m for m in measurements if m["size"] == MAX_SHARED_DATA_BYTES]
    worst = max(max(at_bound["cold_ms"]), at_bound["guarded_ms"]["p99"])
    needed = round(worst * MARGIN, 4)
    return {
        "bound_bytes": MAX_SHARED_DATA_BYTES,
        "timeout_ms": TIMEOUT_MS,
        "margin": MARGIN,
        "worst_ms": worst,
        "smallest_timeout_ms": needed,
        "fits": needed <= TIMEOUT_MS,
    }


# --- the combine step's memory -------------------------------------------------------


def max_rss_bytes(value: int, platform: str = sys.platform) -> int:
    """``ru_maxrss`` in bytes: macOS reports bytes, Linux kibibytes."""
    return value if platform == "darwin" else value * 1024


def _peak() -> int:
    return max_rss_bytes(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def prepare_combine(conn: Conn, combine_input_bytes: int) -> tuple[uuid.UUID, list[str]]:
    """A staged job whose ``STAGED_FAN_IN`` part results total ``combine_input_bytes`` exactly.

    Its ``max_combine_input_bytes`` is that total, so the combine task holds the most
    inputs the job allows. The part results are ``{"pad": "x..."}``, each one tenth.
    """
    if combine_input_bytes % STAGED_FAN_IN:
        msg = f"--combine-input-bytes must be a multiple of {STAGED_FAN_IN}"
        raise ValueError(msg)
    each = combine_input_bytes // STAGED_FAN_IN
    plan = _parts_plan(STAGED_FAN_IN, STAGED_FAN_IN)
    stages = _submit_plan(conn, plan, STAGED_FAN_IN, each)
    for task_id in stages[0]:
        _finish(conn, task_id, AttemptSucceeded({"pad": "x" * (each - len('{"pad": ""}'))}))
    rows = conn.execute(
        "SELECT job_id, task_key FROM tasks WHERE id = ANY(%s) ORDER BY task_key", (stages[0],)
    ).fetchall()
    return rows[0][0], [str(row[1]) for row in rows]


def rss_child(
    url: str, combine_job: uuid.UUID, keys: Sequence[str], shared_job: uuid.UUID
) -> dict[str, int]:
    """What one combine attempt holds at once, and the process's peak RSS before and after."""
    with psycopg.connect(url, autocommit=True) as conn:
        baseline = _peak()
        inputs = read_combine_inputs(conn, combine_job, keys)
        text = read_shared_text(conn, shared_job)
        assert text is not None
        cache = SharedCache(DEFAULT_SHARED_CACHE_BYTES)
        cache.put(shared_job, text)
        shared = cache.get(shared_job)
        peak = _peak()
    input_bytes = sum(row.size or 0 for row in inputs)
    assert shared is not None
    return {
        "baseline_bytes": baseline,
        "peak_bytes": peak,
        "input_bytes": input_bytes,
        "shared_bytes": len(text.encode()),
    }


def parse_child_line(output: str) -> dict[str, int]:
    """The child's one JSON line, checked: four non-negative integers, peak not below baseline."""
    lines = output.strip().splitlines()
    if len(lines) != 1:
        msg = "the memory child must print exactly one line"
        raise ValueError(msg)
    figures = json.loads(lines[0])
    names = {"baseline_bytes", "peak_bytes", "input_bytes", "shared_bytes"}
    if not isinstance(figures, dict) or set(figures) != names:
        msg = f"the memory child must report {sorted(names)}"
        raise ValueError(msg)
    for name in names:
        value = figures[name]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            msg = f"{name} must be a non-negative integer"
            raise ValueError(msg)
    if figures["peak_bytes"] < figures["baseline_bytes"]:
        msg = "peak_bytes must not be below baseline_bytes"
        raise ValueError(msg)
    return cast(dict[str, int], figures)


def measure_combine_rss(url: str, combine_input_bytes: int) -> dict[str, Any]:
    """The combine step's memory, measured in a fresh child process."""
    with psycopg.connect(url, autocommit=True) as conn:
        combine_job, keys = prepare_combine(conn, combine_input_bytes)
        shared_job = store_shared(conn, fit_to_size(conn, MAX_SHARED_DATA_BYTES, SEED))
    completed = subprocess.run(  # this module, with ids it made; the URL goes in the environment
        [
            sys.executable,
            "-m",
            "benchmarks.shared_load",
            "--rss-child",
            str(combine_job),
            ",".join(keys),
            str(shared_job),
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=600,
        cwd=ROOT,
        env={**os.environ, _CHILD_URL: url, "PYTHONPATH": str(ROOT)},
    )
    if completed.returncode != 0:
        # The last line is the exception's type and message; the child prints no URL.
        last = (completed.stderr.strip().splitlines() or ["no output"])[-1]
        msg = f"the memory child failed: {last}"
        raise RuntimeError(msg)
    figures: dict[str, Any] = dict(parse_child_line(completed.stdout))
    figures["combine_input_bytes"] = combine_input_bytes
    figures["fan_in"] = STAGED_FAN_IN
    return figures


# --- the record ---------------------------------------------------------------------


def build_record(
    measurements: list[dict[str, Any]],
    combine: dict[str, Any],
    *,
    env: dict[str, Any],
    cold_method: str,
    runs: int,
    warmups: int,
    cold_restarts: int,
) -> dict[str, Any]:
    return {
        "format": FORMAT,
        "kind": RESULT_KIND,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "environment": env,
        "settings": {
            "runs": runs,
            "warmups": warmups,
            "cold_restarts": cold_restarts,
            "cold_method": cold_method,
            "seed": SEED,
        },
        "measurements": measurements,
        "bound_check": bound_check(measurements),
        "combine": combine,
    }


def _fail(message: str) -> None:
    raise ValueError(message)


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and value >= 0


def _check_distribution(name: str, value: object, runs: object) -> None:
    if not isinstance(value, dict) or set(value) != {"n", "p50", "p99", "max"}:
        _fail(f"{name} must hold n, p50, p99 and max")
        return
    if value["n"] != runs:
        _fail(f"{name}.n must be {runs}")
    if not all(_is_number(value[key]) for key in ("p50", "p99", "max")):
        _fail(f"{name} must hold numbers")
    elif not value["p50"] <= value["p99"] <= value["max"]:
        _fail(f"{name} must be ordered")


def _check_load(name: str, value: object) -> None:
    if not isinstance(value, list) or len(value) != 3 or not all(map(_is_number, value)):
        _fail(f"{name} must be the three load averages")


def validate_record(record: object) -> None:
    """Raise ``ValueError`` unless ``record`` is a well-formed format 1 shared-load record."""
    if not isinstance(record, dict):
        _fail("a record must be an object")
        return
    if record.get("format") != FORMAT or record.get("kind") != RESULT_KIND:
        _fail(f"a record must be format {FORMAT} of kind {RESULT_KIND}")
    settings = record.get("settings")
    if not isinstance(settings, dict):
        _fail("settings must be an object")
        return
    runs, method, restarts = (
        settings.get("runs"),
        settings.get("cold_method"),
        settings.get("cold_restarts"),
    )
    if method not in (COLD_SERVER, COLD_FIRST_RUN):
        _fail("settings.cold_method is unknown")
    if method == COLD_SERVER and not (
        isinstance(restarts, int) and restarts >= DEFAULT_COLD_RESTARTS
    ):
        _fail(f"a cold figure after server restarts needs at least {DEFAULT_COLD_RESTARTS} of them")
    measurements = record.get("measurements")
    if not isinstance(measurements, list) or [
        m.get("size") if isinstance(m, dict) else None for m in measurements
    ] != list(SIZES):
        _fail(f"measurements must be the sizes {list(SIZES)}, in order")
        return
    for m in measurements:
        size = m["size"]
        if m.get("size_bytes") != size:
            _fail(f"size {size}: size_bytes must be {size}")
        if not _is_number(m.get("stored_bytes")):
            _fail(f"size {size}: stored_bytes must be a number")
        cold = m.get("cold_ms")
        expected = restarts if method == COLD_SERVER else 1
        if not isinstance(cold, list) or len(cold) != expected or not all(map(_is_number, cold)):
            _fail(f"size {size}: cold_ms must hold {expected} reads")
        for name in ("guarded_ms", "miss_ms", "hit_ms"):
            _check_distribution(f"size {size}: {name}", m.get(name), runs)
        _check_load(f"size {size}: load_before", m.get("load_before"))
        _check_load(f"size {size}: load_after", m.get("load_after"))
        flag = m.get("noisy")
        if not isinstance(flag, bool):
            _fail(f"size {size}: noisy must be true or false")
        elif flag != noisy(m["load_before"], m["load_after"]):
            _fail(f"size {size}: noisy must agree with the 1-minute load before and after")
    if record.get("bound_check") != bound_check(measurements):
        _fail("bound_check must follow from the 1 MiB figures")
    combine = record.get("combine")
    if not isinstance(combine, dict):
        _fail("combine must be an object")
        return
    parse_child_line(
        json.dumps(
            {
                k: combine.get(k)
                for k in ("baseline_bytes", "peak_bytes", "input_bytes", "shared_bytes")
            }
        )
    )
    if combine.get("input_bytes") != combine.get("combine_input_bytes"):
        _fail("combine.input_bytes must equal combine_input_bytes")


# --- the page -----------------------------------------------------------------------


def _n(value: float) -> str:
    return f"{value:,.2f}"


def _mib(value: int) -> str:
    return f"{value / 1024**2:,.1f} MiB"


def _size(size: int) -> str:
    return f"{size // 1024:,} KiB" if size < 1024**2 else f"{size // 1024**2} MiB"


def render_markdown(record: Mapping[str, Any]) -> str:
    """The figures as Markdown: the table, the verdict, the memory and where they ran."""
    env = record["environment"]
    check = record["bound_check"]
    lines = [
        "| Shared data | Stored on disk | Guarded read p50 (ms) | p99 | Cold reads (ms) "
        "| Miss p99 (ms) | Hit p50 (ms) | p99 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for m in record["measurements"]:
        cold = ", ".join(_n(value) for value in m["cold_ms"])
        mark = " (noisy)" if m["noisy"] else ""
        lines.append(
            f"| {_size(m['size'])}{mark} | {m['stored_bytes']:,} B | {_n(m['guarded_ms']['p50'])} "
            f"| {_n(m['guarded_ms']['p99'])} | {cold} | {_n(m['miss_ms']['p99'])} "
            f"| {_n(m['hit_ms']['p50'])} | {_n(m['hit_ms']['p99'])} |"
        )
    at_bound = record["measurements"][-1]
    noisy_sizes = [_size(m["size"]) for m in record["measurements"] if m["noisy"]]
    loads = [m["load_before"][0] for m in record["measurements"]] + [
        m["load_after"][0] for m in record["measurements"]
    ]
    combine = record["combine"]
    settings = record["settings"]
    verdict = (
        "fits: the 1 MiB bound stands, now measured, not provisional."
        if check["fits"]
        else "does not fit: the bound must not be relied on (exit 4)."
    )
    lines += [
        "",
        f"- **The verdict, {verdict}** The worst guarded read at 1 MiB was "
        f"{_n(check['worst_ms'])} ms (the largest of the cold reads and the warm p99); "
        f"{check['margin']} times that is {_n(check['smallest_timeout_ms'])} ms, against a "
        f"{check['timeout_ms']:,.0f} ms `db_operation_timeout`.",
        f"- **The smallest `db_operation_timeout` that keeps the {check['margin']}x margin** is "
        f"{_n(check['smallest_timeout_ms'])} ms (derived: {check['margin']} x worst). usage.md's "
        f"example worker uses {EXAMPLE_DB_OPERATION_TIMEOUT_MS:,.0f} ms.",
        f"- **The miss path at 1 MiB** (read, check and parse, before the lease check): p99 "
        f"{_n(at_bound['miss_ms']['p99'])} ms, beside usage.md's example lease of "
        f"{EXAMPLE_LEASE_MS:,.0f} ms. Reported, not judged.",
        f"- **A combine step's memory** ({combine['fan_in']} inputs totalling "
        f"{_mib(combine['combine_input_bytes'])}, P1-7's largest measured load, not a limit, plus "
        f"1 MiB of shared data and its parsed copies): peak RSS {_mib(combine['peak_bytes'])}, "
        f"{_mib(combine['peak_bytes'] - combine['baseline_bytes'])} above the process after it "
        "had imported and connected. Reported, not judged.",
        f"- **Runs:** {settings['runs']} timed after {settings['warmups']} warm-ups per figure; "
        f"cold: {settings['cold_method']}"
        + (
            f", {settings['cold_restarts']} restarts per size"
            if settings["cold_method"] == COLD_SERVER
            else ""
        )
        + ".",
        f"- **Where:** {env.get('cpu_model')}, {env.get('cores')} cores, "
        f"{_mib(int(env.get('memory_bytes') or 0))} of memory, {env.get('platform')}; "
        f"{' '.join(str((env.get('postgres') or {}).get('version', '?')).split()[:2])}; git "
        f"`{str(env.get('git_sha', ''))[:7]}`; 1-minute load {min(loads):g} to {max(loads):g}"
        + (
            f"; noisy (above {NOISY_LOAD:g}): {', '.join(noisy_sizes)}."
            if noisy_sizes
            else f"; no size was noisy (above {NOISY_LOAD:g})."
        ),
        "",
        COPYRIGHT,
        "",
    ]
    return "\n".join(lines)


# --- the command ---------------------------------------------------------------------


def main(argv: Sequence[str] | None = None) -> int:
    args_list = list(sys.argv[1:] if argv is None else argv)
    if args_list[:1] == ["--rss-child"]:
        combine_job, keys, shared_job = args_list[1:]
        figures = rss_child(
            os.environ[_CHILD_URL], uuid.UUID(combine_job), keys.split(","), uuid.UUID(shared_job)
        )
        print(json.dumps(figures))
        return 0
    parser = argparse.ArgumentParser(prog="python -m benchmarks.shared_load", description=__doc__)
    parser.add_argument("--runs", type=int, default=DEFAULT_RUNS)
    parser.add_argument("--warmups", type=int, default=DEFAULT_WARMUPS)
    parser.add_argument("--cold-restarts", type=int, default=DEFAULT_COLD_RESTARTS)
    parser.add_argument("--combine-input-bytes", type=int, default=DEFAULT_COMBINE_INPUT_BYTES)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--markdown", type=Path)
    parser.add_argument("--container")
    parser.add_argument("--note", default="")
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--min-free-gb", type=float, default=2.0)
    args = parser.parse_args(args_list)
    try:
        return _measure(args)
    except (ValueError, UnsafeBenchDatabaseError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    except psycopg.OperationalError as exc:
        print(f"refused: {unreachable_message(exc)}", file=sys.stderr)
        return 1
    except RuntimeError as exc:
        print(f"stopped: {exc}", file=sys.stderr)
        return 1


def _measure(args: argparse.Namespace) -> int:
    if args.cold_restarts < DEFAULT_COLD_RESTARTS:
        msg = f"--cold-restarts must be at least {DEFAULT_COLD_RESTARTS}"
        raise ValueError(msg)
    url = require_bench_database_url(os.environ)
    server = Server(url, args.container)
    if code_state()["git_dirty"] and not args.allow_dirty:
        print("refused: the working tree has uncommitted changes", file=sys.stderr)
        return 1
    require_free_disk(args.min_free_gb)
    run_id = uuid.uuid4().hex[:12]
    schema = run_schema_name(run_id, "shared")
    with connect_verified(url) as admin:
        create_run_schema(admin, schema)
        target = schema_url(admin, url, schema)
    try:
        migrate(target)
        measurements = []
        for size in SIZES:
            measurements.append(
                measure_size(
                    server,
                    target,
                    size,
                    runs=args.runs,
                    warmups=args.warmups,
                    cold_restarts=args.cold_restarts,
                )
            )
            print(f"measured {size:,} bytes", file=sys.stderr)
        combine = measure_combine_rss(target, args.combine_input_bytes)
    finally:
        with connect_verified(url) as admin:
            drop_run_schema(admin, schema)
    with connect_verified(url) as admin:
        env = environment(admin, container=args.container, note=args.note)
    record = build_record(
        measurements,
        combine,
        env=env,
        cold_method=server.cold_method,
        runs=args.runs,
        warmups=args.warmups,
        cold_restarts=args.cold_restarts,
    )
    validate_record(record)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(args.out)
    if args.markdown is not None:
        args.markdown.parent.mkdir(parents=True, exist_ok=True)
        args.markdown.write_text(render_markdown(record), encoding="utf-8")
        print(args.markdown)
    check = record["bound_check"]
    if not check["fits"]:
        print(
            f"does not fit: {check['margin']} x {check['worst_ms']} ms is over "
            f"{check['timeout_ms']} ms at {check['bound_bytes']:,} bytes",
            file=sys.stderr,
        )
        return EXIT_DOES_NOT_FIT
    return 0


if __name__ == "__main__":
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
