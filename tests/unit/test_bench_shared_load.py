"""The shared-load benchmark's rules, offline: its data, verdict, record and page."""

import copy
import json
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from benchmarks import report, shared_load
from benchmarks.fleet_read import COLD_FIRST_RUN, COLD_SERVER
from benchmarks.result import RESULTS_DIR, ROOT
from benchmarks.shared_load import (
    MARGIN,
    SIZES,
    TIMEOUT_MS,
    bound_check,
    build_record,
    build_shared,
    fit_to_size,
    max_rss_bytes,
    parse_child_line,
    render_markdown,
    validate_record,
)
from orqestra.domain.shared import MAX_SHARED_DATA_BYTES, check_shared_data

ENV = {
    "git_sha": "a" * 40,
    "git_dirty": False,
    "platform": "macOS-test",
    "cpu_model": "Test CPU",
    "cores": 8,
    "memory_bytes": 8 * 1024**3,
    "postgres": {"version": "PostgreSQL 16.15 on test"},
}
COMBINE = {
    "baseline_bytes": 60_000_000,
    "peak_bytes": 110_000_000,
    "input_bytes": 10 * 1024**2,
    "shared_bytes": MAX_SHARED_DATA_BYTES,
    "combine_input_bytes": 10 * 1024**2,
    "fan_in": 10,
}


def dist(p50: float, p99: float, runs: int = 3) -> dict[str, float | int]:
    return {"n": runs, "p50": p50, "p99": p99, "max": p99}


def measurement(
    size: int,
    *,
    cold: list[float] | None = None,
    p50: float = 1.0,
    p99: float = 2.0,
    load: float = 1.0,
) -> dict[str, Any]:
    return {
        "size": size,
        "size_bytes": size,
        "stored_bytes": size // 2,
        "cold_ms": [3.0, 2.5, 2.0] if cold is None else cold,
        "guarded_ms": dist(p50, p99),
        "miss_ms": dist(p50 * 2, p99 * 2),
        "hit_ms": dist(0.1, 0.2),
        "load_before": [load, 1.0, 1.0],
        "load_after": [1.0, 1.0, 1.0],
        "noisy": load > 8,
    }


def record(**at_bound: Any) -> dict[str, Any]:
    measurements = [measurement(size) for size in SIZES[:-1]]
    measurements.append(measurement(MAX_SHARED_DATA_BYTES, **at_bound))
    return build_record(
        measurements,
        dict(COMBINE),
        env=dict(ENV),
        cold_method=COLD_SERVER,
        runs=3,
        warmups=1,
        cold_restarts=3,
    )


# --- the data ----------------------------------------------------------------------


@pytest.mark.parametrize("size", SIZES)
def test_the_data_is_a_deterministic_object_a_little_under_its_size(size: int) -> None:
    data = build_shared(size, 5)
    assert data == build_shared(size, 5)
    assert data != build_shared(size, 6)
    assert check_shared_data(data) == data
    assert size - 128 <= len(json.dumps(data)) <= size - 16  # less than one row short


class _JsonSizer:
    """A connection that measures as PostgreSQL does for this data: ASCII, no escapes."""

    def __init__(self, skew: int = 0) -> None:
        self.skew = skew

    def execute(self, query: str, params: tuple[str]) -> "_JsonSizer":
        assert "octet_length" in query
        self.size = len(params[0].encode()) + self.skew
        return self

    def fetchone(self) -> tuple[int]:
        return (self.size,)


@pytest.mark.parametrize("size", SIZES)
def test_the_padding_makes_the_measured_size_exact(size: int) -> None:
    data = fit_to_size(_JsonSizer(), size, 5)  # type: ignore[arg-type]
    assert len(json.dumps(data)) == size


def test_a_measure_that_drifts_is_refused() -> None:
    sizer = _JsonSizer()
    calls = 0

    def drift(query: str, params: tuple[str]) -> _JsonSizer:
        nonlocal calls
        calls += 1
        sizer.size = len(params[0].encode()) + (1 if calls == 2 else 0)
        return sizer

    sizer.execute = drift  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="measures 1025"):
        fit_to_size(sizer, 1_024, 5)  # type: ignore[arg-type]


# --- the verdict ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("worst", "fits"), [(666.6666, True), (666.66666667, True), (666.6667, False)]
)  # 1,999.9998, exactly 2,000 after rounding, and 2,000.0001
@pytest.mark.parametrize("decided_by", ["cold", "p99"])
def test_the_verdict_is_three_times_the_worst_guarded_read_within_two_seconds(
    worst: float, fits: bool, decided_by: str
) -> None:
    if decided_by == "cold":
        m = measurement(MAX_SHARED_DATA_BYTES, cold=[1.0, worst, 2.0], p99=5.0)
    else:
        m = measurement(MAX_SHARED_DATA_BYTES, cold=[1.0, 2.0, 3.0], p99=worst)
    check = bound_check([measurement(1_024, p99=900.0), m])
    assert (check["worst_ms"], check["fits"]) == (worst, fits)
    assert check["smallest_timeout_ms"] == round(worst * 3, 4)
    if worst == 666.66666667:
        assert check["smallest_timeout_ms"] == 2000.0
    assert (check["timeout_ms"], check["margin"]) == (2000.0, 3)
    assert (TIMEOUT_MS, MARGIN) == (2000.0, 3)


def test_the_verdict_uses_the_p99_not_the_median() -> None:
    m = measurement(MAX_SHARED_DATA_BYTES, cold=[1.0, 1.0, 1.0], p50=10.0, p99=700.0)
    assert bound_check([m])["worst_ms"] == 700.0
    assert bound_check([m])["fits"] is False


def test_only_the_bound_decides_the_verdict() -> None:
    small = measurement(1_024, cold=[5_000.0], p99=5_000.0)
    assert bound_check([small, measurement(MAX_SHARED_DATA_BYTES)])["fits"] is True


# --- the record ---------------------------------------------------------------------


def test_a_well_formed_record_is_accepted() -> None:
    validate_record(record())
    validate_record(record(cold=[1.0, 2.0, 3.0], p99=700.0))  # a record that does not fit


def _broken(change: str) -> dict[str, Any]:
    r = copy.deepcopy(record())
    at_bound = r["measurements"][-1]
    if change == "missing size":
        del r["measurements"][1]
    elif change == "size_bytes":
        at_bound["size_bytes"] = MAX_SHARED_DATA_BYTES - 1
    elif change == "runs":
        at_bound["hit_ms"]["n"] = 2
    elif change == "fits":
        r["bound_check"]["fits"] = False
    elif change == "worst":
        r["bound_check"]["worst_ms"] = 1.0
    elif change == "bool number":
        at_bound["guarded_ms"]["p99"] = True
    elif change == "two restarts":
        r["settings"]["cold_restarts"] = 2
        for m in r["measurements"]:
            m["cold_ms"] = m["cold_ms"][:2]
    elif change == "cold count":
        at_bound["cold_ms"] = [1.0]
    elif change == "noisy":
        at_bound["noisy"] = True
    elif change == "combine bytes":
        r["combine"]["input_bytes"] = 1
    elif change == "peak":
        r["combine"]["peak_bytes"] = 1
    return r


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ("missing size", "must be the sizes"),
        ("size_bytes", "size_bytes must be"),
        ("runs", "hit_ms.n must be 3"),
        ("fits", "bound_check must follow"),
        ("worst", "bound_check must follow"),
        ("bool number", "must hold numbers"),
        ("two restarts", "at least 3"),
        ("cold count", "cold_ms must hold 3"),
        ("noisy", "noisy must agree"),
        ("combine bytes", "input_bytes must equal"),
        ("peak", "not be below"),
    ],
)
def test_a_malformed_record_is_refused(change: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        validate_record(_broken(change))


def test_without_a_container_the_cold_figure_is_one_first_read() -> None:
    measurements = [measurement(size, cold=[2.0]) for size in SIZES]
    r = build_record(
        measurements,
        dict(COMBINE),
        env=dict(ENV),
        cold_method=COLD_FIRST_RUN,
        runs=3,
        warmups=1,
        cold_restarts=3,
    )
    validate_record(r)


# --- the page -----------------------------------------------------------------------


def test_the_page_has_the_table_the_verdict_and_the_machine() -> None:
    page = render_markdown(record(cold=[2.0, 3.0, 4.0], p99=5.0))
    assert page.startswith(
        "| Shared data | Stored on disk | Guarded read p50 (ms) | p99 | Cold reads (ms) "
        "| Miss p99 (ms) | Hit p50 (ms) | p99 |\n"
    )
    assert "| 1 MiB | 524,288 B | 1.00 | 5.00 | 2.00, 3.00, 4.00 | 10.00 | 0.10 | 0.20 |" in page
    assert "fits: the 1 MiB bound stands, now measured, not provisional." in page
    assert "was 5.00 ms (the largest of the cold reads and the warm p99)" in page
    assert "3 times that is 15.00 ms, against a 2,000 ms `db_operation_timeout`" in page
    assert "smallest `db_operation_timeout` that keeps the 3x margin** is 15.00 ms" in page
    assert "example worker uses 800 ms" in page
    assert "p99 10.00 ms, beside usage.md's example lease of 4,000 ms" in page
    assert "peak RSS 104.9 MiB, 47.7 MiB above" in page
    assert "P1-7's largest measured load, not a limit" in page
    assert "Test CPU, 8 cores, 8,192.0 MiB of memory" in page
    assert "PostgreSQL 16.15" in page
    assert "no size was noisy" in page


def test_a_record_that_does_not_fit_says_so() -> None:
    page = render_markdown(record(cold=[1.0, 2.0, 3.0], p99=700.0))
    assert "does not fit" in page
    assert "now measured" not in page


def test_a_noisy_size_is_marked() -> None:
    page = render_markdown(record(load=9.5))
    assert "| 1 MiB (noisy) |" in page
    assert "noisy (above 8): 1 MiB." in page


# --- the memory child ---------------------------------------------------------------


@pytest.mark.parametrize(("platform", "factor"), [("darwin", 1), ("linux", 1024)])
def test_max_rss_is_in_bytes_on_both_platforms(platform: str, factor: int) -> None:
    assert max_rss_bytes(1000, platform) == 1000 * factor


def test_the_childs_line_is_parsed_and_checked() -> None:
    line = json.dumps(
        {k: COMBINE[k] for k in ("baseline_bytes", "peak_bytes", "input_bytes", "shared_bytes")}
    )
    assert parse_child_line(line + "\n")["peak_bytes"] == 110_000_000
    with pytest.raises(ValueError, match="exactly one line"):
        parse_child_line(line + "\n" + line)
    with pytest.raises(ValueError, match="must report"):
        parse_child_line(json.dumps({"peak_bytes": 1}))
    with pytest.raises(ValueError, match="non-negative integer"):
        parse_child_line(line.replace("60000000", "-1"))


# --- where the record lives -------------------------------------------------------------


def test_the_report_ignores_a_shared_load_record_in_its_own_directory(tmp_path: Path) -> None:
    (tmp_path / "shared_load").mkdir()
    (tmp_path / "shared_load" / "shared_load.json").write_text(json.dumps(record()), "utf-8")
    report.render(tmp_path)  # no ReportError: the directory is not read


def test_the_report_refuses_a_shared_load_record_at_the_top_level(tmp_path: Path) -> None:
    (tmp_path / "shared_load.json").write_text(json.dumps(record()), "utf-8")
    with pytest.raises(report.ReportError, match=r"^shared_load\.json: "):
        report.render(tmp_path)


def test_the_committed_record_is_valid_where_the_report_does_not_read_it() -> None:
    validate_record(json.loads((ROOT / shared_load.RECORD).read_text(encoding="utf-8")))
    assert shared_load.RECORD.parent.parent == Path("benchmarks/results")
    for path in RESULTS_DIR.glob("*.json"):
        assert json.loads(path.read_text(encoding="utf-8")).get("kind") != "shared_load", path
    report.render(RESULTS_DIR)  # what --check reads: the committed tree renders


# --- the command --------------------------------------------------------------------


@pytest.mark.parametrize(("p99", "code"), [(5.0, 0), (700.0, 4)])
def test_the_command_exits_4_when_the_bound_does_not_fit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, p99: float, code: int
) -> None:
    @contextmanager
    def admin(url: str) -> Any:
        yield object()

    monkeypatch.setenv("ORQESTRA_BENCH_DATABASE_URL", "postgresql:///orqestra_bench")
    monkeypatch.setattr(shared_load, "code_state", lambda: {"git_dirty": False})
    monkeypatch.setattr(shared_load, "require_free_disk", lambda gb: None)
    monkeypatch.setattr(shared_load, "connect_verified", admin)
    monkeypatch.setattr(shared_load, "create_run_schema", lambda conn, name: None)
    monkeypatch.setattr(shared_load, "drop_run_schema", lambda conn, name: None)
    monkeypatch.setattr(shared_load, "schema_url", lambda conn, url, name: url)
    monkeypatch.setattr(shared_load, "migrate", lambda url: None)
    monkeypatch.setattr(shared_load, "environment", lambda conn, **kw: dict(ENV))

    def measure(server: object, url: str, size: int, **kw: Any) -> dict[str, Any]:
        return measurement(size, cold=[1.0], p99=p99 if size == MAX_SHARED_DATA_BYTES else 1.0)

    monkeypatch.setattr(shared_load, "measure_size", measure)
    monkeypatch.setattr(shared_load, "measure_combine_rss", lambda url, n: dict(COMBINE))
    out = tmp_path / "shared_load.json"
    assert shared_load.main(["--out", str(out), "--runs", "3"]) == code
    validate_record(json.loads(out.read_text(encoding="utf-8")))


def test_fewer_than_three_cold_restarts_are_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert shared_load.main(["--out", str(tmp_path / "x.json"), "--cold-restarts", "2"]) == 1
    assert "at least 3" in capsys.readouterr().err


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
