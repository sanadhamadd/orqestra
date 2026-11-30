"""The dashboard page (benchmarks/dashboard/static): the film's look, no external request,
no HTML sink, a style for every state of the snapshot contract, only contract fields read,
and the sample shown as D6 built it: its notice, its kinds and its texts fetched on their own.

The page itself is plain HTML, CSS and JavaScript with no test runner here, so these checks
read its source. Rendering is checked by hand in fixture mode (docs/dashboard.md).
"""

import hashlib
import html.parser
import inspect
import json
import re
import tempfile
import types
from enum import StrEnum
from pathlib import Path
from typing import Any, Union, get_args, get_origin, get_type_hints

import pytest

from benchmarks.dashboard import HONESTY, Provider
from benchmarks.dashboard import snapshot as contract
from benchmarks.dashboard.replay import READER, RecordingError, load_recording, recording_path
from benchmarks.dashboard.sample import KINDS, SAMPLE_JSON, sample_view
from benchmarks.dashboard.sample.company import COMPANY, SUPPLIERS
from benchmarks.dashboard.session import Session
from benchmarks.dashboard.snapshot import (
    CardState,
    DocumentStatus,
    EventKind,
    Phase,
    SampleKind,
    TileState,
    validate_snapshot,
)
from benchmarks.live import API_KEY_ENV

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
STATIC = ROOT / "benchmarks" / "dashboard" / "static"
PAGE = STATIC / "index.html"
STYLES = STATIC / "dashboard.css"
SCRIPT = STATIC / "dashboard.js"
FIXTURES = [
    ROOT / "tests" / "fixtures" / name
    for name in ("dashboard_snapshot.json", "dashboard_snapshot_live.json")
]
LIVE_FIXTURE = FIXTURES[1]
COPYRIGHT = "Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE."

# The explainer film's palette: background, accent, text and lines.
FILM_COLOURS = {"#ECECEA", "#F26207", "#1F1F1E", "#4A4A48"}

# The three typefaces, committed unmodified with their licences (SIL OFL 1.1). Source Code
# Pro's licence reserves the name "Source", so the file must never be subset or renamed.
FONTS = {
    "Newsreader": (
        "Newsreader-VF.ttf",
        "8a08d13f8a6c0d51be379a60af84f945f65369a67e509ee3c3bdcc421254d7c1",
    ),
    "DM Sans": (
        "DMSans-VF.ttf",
        "8cd08d97e89c24d0aa92edd2f0f4c8ee6195eee9b7c9f154865a58b02f0c1c0d",
    ),
    "Source Code Pro": (
        "SourceCodePro-VF.ttf",
        "b400fc584e10aff25d0e775ce181b4fc1c5ea1b5dc37b81aeb2084375b945790",
    ),
}

# Each enum of the contract and the CSS class prefix the page draws it with.
STATE_CLASSES: list[tuple[type[StrEnum], str]] = [
    (TileState, "tile"),
    (CardState, "card"),
    (DocumentStatus, "status"),
    (Phase, "phase"),
    (Provider, "provider"),
    (SampleKind, "kind"),
]

# Fields the contract no longer has, which the page must not read: a sample document's text is
# fetched on its own (GET /api/sample/<id>), never sent with the snapshot.
REMOVED_FIELDS = [(contract.SampleDocument, "doc", "text")]

# The script names each variable holding a contract object after its type.
TYPED_NAMES: dict[str, Any] = {
    "snapshot": contract.Snapshot,
    "job": contract.Job,
    "card": contract.Card,
    "lease": contract.Lease,
    "tile": contract.Tile,
    "event": contract.Event,
    "sample": contract.Sample,
    "company": contract.Company,
    "doc": contract.SampleDocument,
    "results": contract.Results,
    "result": contract.DocumentResult,
    "field": contract.FieldResult,
    "reports": contract.Reports,
    "check": contract.OracleCheck,
    "action": contract.Action,
    "caps": contract.CapsView,
}


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def script_code() -> str:
    """dashboard.js without its comments, so prose cannot pass for code."""
    return "\n".join(
        line for line in text(SCRIPT).splitlines() if not line.lstrip().startswith("//")
    )


class _Tags(html.parser.HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.tags: list[tuple[str, dict[str, str | None]]] = []
        self.script_bodies: list[str] = []
        self._in_script = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.tags.append((tag, dict(attrs)))
        self._in_script = tag == "script"

    def handle_endtag(self, tag: str) -> None:
        if tag == "script":
            self._in_script = False

    def handle_data(self, data: str) -> None:
        if self._in_script and data.strip():
            self.script_bodies.append(data)


def page_tags() -> _Tags:
    parser = _Tags()
    parser.feed(text(PAGE))
    return parser


# --- the film's look -------------------------------------------------------------------------


def test_only_the_film_s_four_colours_are_used() -> None:
    for path in (PAGE, STYLES, SCRIPT):
        source = text(path)
        found = {match.upper() for match in re.findall(r"(?<![\w-])#[0-9A-Fa-f]{3,8}\b", source)}
        assert found <= FILM_COLOURS, (path.name, found - FILM_COLOURS)
        assert not re.search(r"\b(?:rgba?|hsla?|hwb|lab|lch|color-mix)\(", source), path.name
    css = text(STYLES)
    assert {colour.upper() for colour in re.findall(r"#[0-9A-Fa-f]{6}", css)} == FILM_COLOURS
    # No tints: every pixel is one of the four values, so nothing is drawn half transparent.
    for value in re.findall(r"opacity:\s*([0-9.]+)", css):
        assert float(value) == 1


def test_the_three_typefaces_are_committed_unmodified_with_their_licences() -> None:
    css = text(STYLES)
    faces = re.findall(r"@font-face\s*{([^}]*)}", css)
    declared: dict[str, str] = {}
    for face in faces:
        named = re.search(r'font-family:\s*"([^"]+)"', face)
        loaded = re.search(r'src:\s*url\("fonts/([^"]+)"\)', face)
        assert named is not None
        assert loaded is not None
        declared[named.group(1)] = loaded.group(1)
    assert declared == {family: file for family, (file, _) in FONTS.items()}
    for family, (file, sha256) in FONTS.items():
        font = STATIC / "fonts" / file
        assert hashlib.sha256(font.read_bytes()).hexdigest() == sha256, file
        licence = text(STATIC / "fonts" / file.replace("-VF.ttf", "-OFL.txt"))
        assert "SIL OPEN FONT LICENSE Version 1.1" in licence
        # Each family is used by a rule, not only declared.
        assert re.search(rf'--\w+:\s*"{family}"', css), family
    assert sorted(path.name for path in (STATIC / "fonts").iterdir()) == sorted(
        [file for file, _ in FONTS.values()]
        + [file.replace("-VF.ttf", "-OFL.txt") for file, _ in FONTS.values()]
    )


@pytest.mark.parametrize(("enum", "prefix"), STATE_CLASSES)
def test_every_state_of_the_contract_has_its_own_class(enum: type[StrEnum], prefix: str) -> None:
    css = text(STYLES)
    for member in enum:
        assert re.search(rf"\.{prefix}--{re.escape(member.value)}\b", css), (
            f"{prefix}--{member.value}"
        )


def test_every_state_in_the_fixtures_is_drawn() -> None:
    css = text(STYLES)
    for path in FIXTURES:
        fixture = json.loads(text(path))
        states = {f"tile--{tile['state']}" for tile in fixture["tiles"]}
        states |= {f"card--{card['state']}" for card in fixture["cards"]}
        states |= {f"phase--{fixture['phase']}", f"provider--{fixture['provider']}"}
        if fixture["results"] is not None:
            states |= {f"status--{doc['status']}" for doc in fixture["results"]["documents"]}
        if fixture["sample"] is not None:
            states |= {f"kind--{doc['kind']}" for doc in fixture["sample"]["documents"]}
        for state in states:
            assert f".{state}" in css, (path.name, state)


# --- no external request, no injected markup ---------------------------------------------------


def test_the_page_makes_no_external_request() -> None:
    for path in (PAGE, STYLES, SCRIPT):
        assert not re.search(r"https?://", text(path)), path.name
    tags = page_tags()
    for tag, attrs in tags.tags:
        reference = (
            attrs.get("src") if tag == "script" else attrs.get("href") if tag == "link" else None
        )
        if reference is None:
            continue
        assert not reference.startswith(("/", "//")), reference
        assert (STATIC / reference).is_file(), reference
    for file, _ in FONTS.values():
        assert f'url("fonts/{file}")' in text(STYLES)


def test_there_is_no_inline_script_style_or_handler() -> None:
    tags = page_tags()
    assert tags.script_bodies == []
    for tag, attrs in tags.tags:
        assert "style" not in attrs, tag
        assert not [name for name in attrs if name.startswith("on")], tag
        if tag == "script":
            assert attrs.get("src") == "dashboard.js"
    policy = [
        attrs["content"]
        for tag, attrs in tags.tags
        if attrs.get("http-equiv") == "Content-Security-Policy"
    ]
    assert len(policy) == 1
    for directive in (
        "default-src 'self'",
        "script-src 'self'",
        "style-src 'self'",
        "base-uri 'none'",
    ):
        assert directive in (policy[0] or "")


def test_the_script_never_parses_text_as_html() -> None:
    code = script_code()
    for sink in (
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
        "new Function",
    ):
        assert sink not in code, sink
    assert "textContent" in code


# --- honesty and the snapshot contract -----------------------------------------------------------


def test_the_honesty_line_is_on_the_page_before_any_script_runs() -> None:
    assert HONESTY in " ".join(text(PAGE).split())
    # Afterwards the page shows the snapshot's own line, word for word.
    assert 'setText("honesty", snapshot.honesty);' in script_code()


@pytest.mark.parametrize("path", FIXTURES, ids=lambda path: path.name)
def test_the_fixtures_the_page_renders_keep_to_the_contract(path: Path) -> None:
    validate_snapshot(json.loads(text(path)))


def _resolve(hint: Any) -> Any:
    """``hint`` without ``None``: the TypedDict or other type a non-null value has."""
    if get_origin(hint) in (Union, types.UnionType):
        options = [option for option in get_args(hint) if option is not type(None)]
        if len(options) == 1:
            return options[0]
    return hint


def test_the_script_reads_only_fields_of_the_contract() -> None:
    names = "|".join(TYPED_NAMES)
    # Not after "/" or ".": a path such as "../sample/sample.json" or a property is not a name.
    paths = set(re.findall(rf"(?<![\w./])({names})\.([a-z_]+(?:\.[a-z_]+)*)", script_code()))
    assert paths, "the script reads no contract field"
    for name, path in paths:
        current: Any = TYPED_NAMES[name]
        for segment in path.split("."):
            if not (isinstance(current, type) and hasattr(current, "__required_keys__")):
                break  # past the contract: a list, a dict, a string or an enum, and its methods
            hints = get_type_hints(current)
            assert segment in hints, (
                f"{name}.{path}: {segment} is not a field of {current.__name__}"
            )
            current = _resolve(hints[segment])


def test_the_script_reads_no_field_the_contract_removed() -> None:
    code = script_code()
    for typed_dict, name, field in REMOVED_FIELDS:
        assert field not in get_type_hints(typed_dict), f"{typed_dict.__name__}.{field} is back"
        assert not re.search(rf"(?<![\w./]){name}\.{field}\b", code), f"{name}.{field}"


def test_the_fixture_mode_points_at_the_contract_s_fixtures() -> None:
    code = script_code()
    for path in FIXTURES:
        relative = f"../../../tests/fixtures/{path.name}"
        assert f'"{relative}"' in code
        assert (STATIC / relative).resolve() == path


def test_the_page_uses_the_agreed_server_interface() -> None:
    code = script_code()
    for endpoint in (
        "/api/state",
        "/api/run",
        "/api/kill",
        "/api/freeze",
        "/api/cut",
        "/api/workers/add",
        "/api/stop",
        "/api/reset",
        "/api/reports",
        "/api/sample/",
        "/api/sample",
        "/api/providers",
    ):
        assert f'"{endpoint}"' in code, endpoint
    assert 'TOKEN_HEADER = "X-Orqestra-Token"' in code
    # Every action is a POST, reading the reports too (it runs three CLI commands): no GET.
    assert 'method: "POST"' in code
    assert '"GET"' not in code
    # A document's text is fetched by its id, escaped, with the token.
    assert "API.sample + encodeURIComponent(id)" in code
    assert '<meta name="orqestra-token" content="">' in text(PAGE)
    # Every button maps to an endpoint, and every action of the contract has a button.
    buttons = {
        attrs.get("data-action") for _, attrs in page_tags().tags if attrs.get("data-action")
    }
    assert buttons == set(get_type_hints(contract.Actions))


# --- the sample, as D6 built it ----------------------------------------------------------------


def _kinds_in_script() -> dict[str, tuple[str, str]]:
    block = re.search(r"const KINDS = {(.*?)\n};", script_code(), re.DOTALL)
    assert block is not None
    return {
        kind: (title, why)
        for kind, title, why in re.findall(r'(\w+): \["([^"]+)", "([^"]+)"\]', block.group(1))
    }


def test_the_page_groups_the_gallery_by_every_kind_with_d6_s_words() -> None:
    kinds = _kinds_in_script()
    assert set(kinds) == {kind.value for kind in SampleKind}
    assert kinds == {kind.value: words for kind, words in KINDS.items()}
    # The deliberately broken kinds come first, the clean ones last.
    assert list(kinds)[:2] == ["missing_field", "wrong_total"]
    assert list(kinds)[-1] == "clean"
    assert "groups.get(doc.kind)" in script_code()


def test_the_fictional_company_notice_is_on_every_view_of_the_sample() -> None:
    ids = {attrs.get("id") for _, attrs in page_tags().tags}
    assert {"sample-notice", "document-notice"} <= ids
    code = script_code()
    assert 'setText("sample-notice", sample.notice);' in code
    assert 'setText("document-notice", view.notice || "");' in code


def test_fixture_mode_reads_document_texts_from_d6_s_preview_data() -> None:
    match = re.search(r'PREVIEW_DATA = "([^"]+)"', script_code())
    assert match is not None
    assert (STATIC / match.group(1)).resolve() == SAMPLE_JSON.resolve()
    preview_ids = {entry["id"] for entry in json.loads(text(SAMPLE_JSON))["documents"]}
    documents = json.loads(text(LIVE_FIXTURE))["sample"]["documents"]
    assert {doc["id"] for doc in documents} <= preview_ids


def test_the_live_fixture_is_a_slice_of_d6_s_sample() -> None:
    sample = json.loads(text(LIVE_FIXTURE))["sample"]
    view = json.loads(json.dumps(sample_view()))  # the enums as their JSON values
    assert sample["company"] == view["company"]
    assert sample["notice"] == view["notice"]
    by_id = {doc["id"]: doc for doc in view["documents"]}
    for doc in sample["documents"]:
        assert doc == by_id[doc["id"]], doc["id"]


def test_the_live_fixture_names_only_the_fictional_sample_s_parties() -> None:
    fixture = json.loads(text(LIVE_FIXTURE))
    parties = {COMPANY.name} | {party.name for party in SUPPLIERS.values()}
    assert {doc["supplier"] for doc in fixture["sample"]["documents"]} <= parties
    for result in fixture["results"]["documents"]:
        for field in result["fields"]:
            if field["name"] == "vendor_name":
                assert {field["expected"], field["extracted"]} <= parties


# --- loading and running the sample (D10, the interface agreed with D5) ------------------------

STANDINS = STATIC / "fixtures"
PROVIDER_CASES = ("none", "replay", "all")


def _function(code: str, name: str) -> str:
    start = code.index(f"function {name}(")
    following = code.find("\nfunction ", start + 1)
    following_async = code.find("\nasync function ", start + 1)
    ends = [end for end in (following, following_async) if end != -1]
    return code[start : min(ends)] if ends else code[start:]


def test_the_sample_stand_in_is_exactly_sample_view() -> None:
    standin = json.loads(text(STANDINS / "sample.json"))
    assert standin == json.loads(json.dumps(sample_view()))


def _missing_recording_reason() -> str:
    with tempfile.TemporaryDirectory() as empty:
        try:
            load_recording(recording_path(READER, Path(empty)), READER)
        except RecordingError as refused:
            return str(refused)
    raise AssertionError("an empty directory has a recording")


@pytest.mark.parametrize("case", PROVIDER_CASES)
def test_each_provider_stand_in_keeps_to_the_agreed_shape(case: str) -> None:
    offered = json.loads(text(STANDINS / f"providers-{case}.json"))
    assert set(offered) == {"default", "providers"}
    assert set(offered["providers"]) == {provider.value for provider in Provider}
    for availability in offered["providers"].values():
        assert set(availability) == {"available", "reason"}
        assert (availability["reason"] is None) is availability["available"]
    assert offered["providers"]["double"]["available"] is True
    assert offered["providers"][offered["default"]]["available"] is True
    # The reasons are the session's own words, not the page's.
    refusals = {
        "replay": _missing_recording_reason(),
        "live": "no OpenRouter key is set in this Codespace: add your own key as a "
        f"user-level Codespaces secret named {API_KEY_ENV}, never a repository one",
    }
    assert "no OpenRouter key is set in this Codespace" in inspect.getsource(Session.providers)
    for name, availability in offered["providers"].items():
        if not availability["available"]:
            assert availability["reason"] == refusals[name], (case, name)


def test_fixture_mode_reads_the_stand_ins() -> None:
    code = script_code()
    assert 'sample_view: "fixtures/sample.json"' in code
    assert "fixtures/providers-${" in code
    assert 'const PROVIDER_CASES = ["none", "replay", "all"];' in code
    for case in PROVIDER_CASES:
        assert (STANDINS / f"providers-{case}.json").is_file()
    assert "view.fixture ? FIXTURE_STANDINS[name] : API[name]" in code


def test_the_page_loads_the_sample_and_shows_every_provider() -> None:
    tags = page_tags().tags
    load = [attrs for tag, attrs in tags if attrs.get("id") == "load-sample"]
    assert len(load) == 1
    assert "data-action" not in load[0]  # the data-action buttons stay exactly the Actions
    radios = [attrs for tag, attrs in tags if tag == "input" and attrs.get("name") == "provider"]
    assert [attrs.get("type") for attrs in radios] == ["radio"] * 3
    assert {attrs.get("value") for attrs in radios} == {provider.value for provider in Provider}
    ids = {attrs.get("id") for _, attrs in tags}
    for provider in Provider:
        assert f"reason-provider-{provider.value}" in ids  # an unavailable one says why
    code = script_code()
    choice = _function(code, "renderChoice")
    assert "input.disabled = !availability.available;" in choice
    assert "Not available: ${availability.reason}." in choice
    assert "offered.default" in choice


def test_the_run_sends_the_chosen_provider_after_checking_it_again() -> None:
    run = _function(script_code(), "runSample")
    assert "JSON.stringify({ ...formValues(), provider: chosen.value })" in run
    assert "sample:" not in run  # replay and live imply the sample: no sample field
    assert run.index('readJson("providers")') < run.index("fetch(API.start")
    assert "if (!chosen || chosen.disabled)" in run
    assert "body.reason" in run  # a 409 or 400 says why, in the server's words
    assert "[TOKEN_HEADER]: token()" in run


def test_the_loaded_sample_is_shown_until_a_run_s_snapshot_carries_one() -> None:
    sample = _function(script_code(), "renderSample")
    assert "const sample = snapshot.sample ?? view.loadedSample;" in sample
    assert "const results = snapshot.sample ? snapshot.results : null;" in sample


@pytest.mark.parametrize(
    "path",
    [PAGE, STYLES, SCRIPT, ROOT / "docs" / "dashboard.md"],
    ids=lambda path: path.name,
)
def test_each_file_ends_with_the_copyright_line(path: Path) -> None:
    assert COPYRIGHT in text(path).splitlines()[-1]


def test_every_cost_the_page_prints_says_how_it_is_known() -> None:
    # A cost reaches the page only through costValue, costPhrase or signedCost, which show it
    # as reported, estimated with its note, or "cost not reported": never a bare "$0.00".
    code = script_code()
    printers = ("costValue", "costPhrase", "signedCost")
    rest = code
    for name in printers:
        rest = rest.replace(_function(code, name), "")
    assert "$${" not in rest
    for name in ("cost_basis", "cost_note"):
        assert f"results.{name}" in code
    assert "cost not reported" in _function(code, "costPhrase")


def test_calls_are_shown_against_caps_only_on_a_live_run() -> None:
    code = _function(script_code(), "callsText")
    live, rest = code.split('if (provider === "live") {', 1)[1].split("const answers", 1)
    assert "cap ${caps.calls_run_max}" in live
    assert "cap ${caps.calls_session_max}" in live
    assert "cap" not in rest.replace("caps", "")  # a replay's counts carry no cap
    assert "no billed calls" in rest
    assert "callsText(snapshot.provider, results, snapshot.caps)" in script_code()


def test_a_refused_report_shows_the_cli_s_words_and_labels_the_dashboard_s_reading() -> None:
    code = _function(script_code(), "reportBlocks")
    assert "reports.refused[name]" in code
    assert '"the CLI says"' in code
    assert "the dashboard's reading of this extraction job, not the CLI's" in code
    assert "reports.dashboard_reading.includes(name)" in code


# --- the guided tour (U1): four steps, read from the snapshot itself -----------------------------

GUIDED_STANDINS = {
    "idle": STANDINS / "snapshot-idle.json",
    "finished": STANDINS / "snapshot-finished.json",
}
# The events that mean the visitor broke something, and the ones the narrator must explain.
BREAK_EVENTS = {"paused", "killed", "frozen", "database_cut"}
NARRATED = BREAK_EVENTS | {
    "lease_expired",
    "revoked",
    "replaced",
    "database_back",
    "completed_after_cut",
}
# The freeze's endings are measured by the session (D3): the page shows its words, never its own.
MEASURED = {"thawed", "fenced", "stalled"}
# Every control and panel that moved into the collapsed Advanced section.
ADVANCED_IDS = {
    "invoices",
    "batch",
    "workers",
    "action-start",
    "action-kill",
    "action-freeze",
    "action-cut_database",
    "action-add_worker",
    "action-stop",
    "action-reset",
    "action-reports",
    "load-sample",
    "sample-run",
    "events",
    "ledger-intents",
}


class _Within(html.parser.HTMLParser):
    """The ids found inside the element with ``container`` as its id."""

    def __init__(self, container: str) -> None:
        super().__init__()
        self.container = container
        self.depth = 0
        self.found: set[str] = set()
        self.radios: set[str] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        named = dict(attrs)
        if self.depth:
            if tag not in {"input", "meta", "link", "br"}:
                self.depth += 1
            if named.get("id"):
                self.found.add(str(named["id"]))
            if tag == "input" and named.get("name") == "provider":
                self.radios.add(str(named.get("value")))
        elif named.get("id") == self.container:
            self.depth = 1

    def handle_endtag(self, tag: str) -> None:
        if self.depth and tag not in {"input", "meta", "link", "br"}:
            self.depth -= 1


def within(container: str) -> _Within:
    parser = _Within(container)
    parser.feed(text(PAGE))
    return parser


def _map_keys(code: str, name: str) -> set[str]:
    """The keys of a JavaScript object literal ``const NAME = {...};``, on one line or several."""
    line = re.search(rf"const {name} = {{([^\n]*)}};", code)
    if line is not None:
        return set(re.findall(r"(\w+):", line.group(1)))
    block = re.search(rf"const {name} = {{\n(.*?)\n}};", code, re.DOTALL)
    assert block is not None, name
    return set(re.findall(r"^\s{2}(\w+):", block.group(1), re.MULTILINE))


@pytest.mark.parametrize("name", sorted(GUIDED_STANDINS))
def test_the_guided_stand_ins_keep_to_the_contract(name: str) -> None:
    snapshot = json.loads(text(GUIDED_STANDINS[name]))
    validate_snapshot(snapshot)
    assert snapshot["phase"] == name
    assert f'{name}: "fixtures/snapshot-{name}.json"' in script_code()
    if name == "finished":
        assert {check["name"] for check in snapshot["reports"]["checks"]} >= {
            "no_lost_tasks",
            "no_duplicate_results",
            "no_duplicate_calls",
        }


def test_each_step_comes_from_the_snapshot_s_phase() -> None:
    step_of = _function(script_code(), "stepOf")
    for phase in Phase:
        assert f'case "{phase.value}":' in step_of, phase
    assert "BREAK_EVENTS.has(event.kind)" in step_of
    assert _map_keys(script_code(), "BREAKS") == {"kill", "freeze", "cut_database"}
    code = script_code()
    block = re.search(r"const BREAK_EVENTS = new Set\(\[(.*?)\]\);", code, re.DOTALL)
    assert block is not None
    assert set(re.findall(r'"(\w+)"', block.group(1))) == BREAK_EVENTS


def test_the_narrator_explains_every_break_and_leaves_the_measured_endings_to_the_session() -> None:
    narrated = _map_keys(script_code(), "NARRATOR")
    assert narrated <= {kind.value for kind in EventKind}
    assert narrated >= NARRATED
    assert not narrated & MEASURED
    assert "words ? words(snapshot, event) : event.text" in _function(script_code(), "narrate")


def test_the_break_cards_are_the_drills_and_appear_as_soon_as_a_worker_runs() -> None:
    tags = page_tags().tags
    for name in ("kill", "freeze", "cut_database"):
        cards = [a for t, a in tags if t == "button" and a.get("id") == f"guide-{name}"]
        assert len(cards) == 1, name
        assert cards[0].get("data-action") == name, name
    run = _function(script_code(), "renderRun")
    assert 'cardsIn(snapshot, "running").length > 0' in run
    assert 'byId("guide-breaks").hidden = !(step === 3 || running);' in run
    assert "!action.allowed" in run  # disabled, with the server's reason, when not allowed


def test_every_existing_control_is_inside_advanced() -> None:
    advanced = within("advanced")
    assert advanced.found >= ADVANCED_IDS, ADVANCED_IDS - advanced.found
    assert advanced.radios == {provider.value for provider in Provider}
    reports = within("reports-details")
    assert {"reports", "report-blocks", "checks", "reports-json"} <= reports.found


def test_lost_and_duplicated_are_shown_only_as_the_checks_vouch() -> None:
    code = script_code()
    vouched = _function(code, "vouched")
    assert 'checks.every((check) => check.passed)) return { value: "0"' in vouched
    result = _function(code, "renderResult")
    assert 'vouched(reports, ["no_lost_tasks"])' in result
    assert 'vouched(reports, ["no_duplicate_results", "no_duplicate_calls"])' in result
    assert "0 lost" not in code
    assert "0 duplicated" not in code


def test_a_run_that_breaks_nothing_says_so_and_the_honesty_line_stays_the_server_s() -> None:
    code = script_code()
    result = _function(code, "renderResult")
    assert '"Run it again and break something"' in result
    assert 'byId("guide-result-unbroken").hidden = broke' in result
    assert 'setText("honesty", snapshot.honesty);' in code
    assert code.count('setText("honesty",') == 1  # the short line never stands in for it
    assert "You didn't break anything this time" in text(PAGE)


def test_start_and_run_again_use_the_agreed_calls() -> None:
    code = script_code()
    start = _function(code, "startRun")
    assert start.index('readJson("providers")') < start.index("fetch(API.start")
    assert "provider: view.offered.default" in start
    again = _function(code, "runAgain")
    assert "fetch(API.reset" in again
    assert "view.restartPending = true" in again
    guide = _function(code, "renderGuide")
    assert 'view.restartPending && snapshot.phase === "idle"' in guide


def test_every_engine_word_on_the_page_is_explained() -> None:
    terms = [a for _, a in page_tags().tags if "term" in (a.get("class") or "").split()]
    assert len(terms) >= 4
    assert all((a.get("title") or "").strip() for a in terms)
    for word in ("lease", "generation", "fenced", "worker"):
        assert re.search(rf'<dt class="term" title="[^"]+">{word}</dt>', text(PAGE)), word


# --- U2: B's six points from the U1 review -----------------------------------------------------


def test_the_company_card_shows_only_for_the_sample_s_runs_or_before_a_run() -> None:
    company = _function(script_code(), "renderCompany")
    assert 'const before = snapshot.phase === "idle" || snapshot.phase === "failed";' in company
    assert "const sample = snapshot.sample ?? (before ? view.loadedSample : null);" in company


def test_a_run_s_start_is_remembered_beyond_the_last_hundred_events() -> None:
    code = script_code()
    events = _function(code, "runEvents")
    assert "runStartId(snapshot)" in events
    assert "event.id >= first" in events
    start = _function(code, "runStartId")
    assert "known.runId === snapshot.run_id && newest >= known.firstId" in start
    assert 'event.kind === "reset"' in start  # a page that opens late: after the last reset
    assert "view.runStart = { runId: snapshot.run_id, firstId };" in start


def test_every_guide_message_lands_where_the_visitor_can_see_it() -> None:
    code = script_code()
    # A refused restart after Run it again reports on step 1, which is showing then.
    assert 'startRun("guide-start-error");' in _function(code, "renderGuide")
    assert 'startRun("guide-again-error")' not in code
    # "Not allowed" has its own slot, set on every render, so it clears once allowed.
    assert 'setText("guide-start-reason", action.allowed ? "" :' in _function(code, "renderStart")
    assert 'setText("guide-again-reason", snapshot.actions.reset.allowed ? "" :' in _function(
        code, "renderResult"
    )
    # A failed first start shows its reason, from the events since the last reset.
    assert 'sinceReset(snapshot).filter((event) => event.kind === "failed_start")' in _function(
        code, "renderStart"
    )
    # A refused break shows beside the guide's cards, not inside the collapsed Advanced.
    assert 'async function send(name, errorId = "action-error")' in code
    assert 'send(button.dataset.action, button.dataset.error || "action-error")' in code
    for name in ("kill", "freeze", "cut_database"):
        button = [a for t, a in page_tags().tags if a.get("id") == f"guide-{name}"]
        assert button[0].get("data-error") == "guide-break-error", name
    ids = {attrs.get("id") for _, attrs in page_tags().tags}
    assert {"guide-break-error", "guide-start-reason", "guide-again-reason"} <= ids
    assert "guide-break-error" not in within("advanced").found


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
