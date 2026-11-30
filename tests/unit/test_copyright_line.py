"""Every tracked file that can hold a comment ends with one copyright line, and no file
carries the multi-line header that used to open it. A file type with no rule here fails the
test, so a new kind of file is given a comment syntax or listed as one that cannot hold one.
"""

import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
TEXT = "Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE."
LINES = {
    "#": f"# {TEXT}",
    "//": f"// {TEXT}",
    "<!--": f"<!-- {TEXT} -->",
    "/*": f"/* {TEXT} */",
}
BY_SUFFIX = {
    ".py": "#",
    ".sh": "#",
    ".yml": "#",
    ".yaml": "#",
    ".toml": "#",
    ".txt": "#",
    ".example": "#",
    ".md": "<!--",
    ".html": "<!--",
    ".js": "//",
    ".css": "/*",
}
BY_NAME = {"Makefile": "#", ".gitignore": "#"}
BY_PATH = {".devcontainer/devcontainer.json": "//"}  # JSON with comments, read as such
# Files that get no line: data a parser reads whole (JSON, JSON lines, the lockfile), binary
# fonts, the fonts' own licences, the migrations (each is checksummed once applied), marker
# files, and the two legal texts, which stay as they are.
NO_LINE_SUFFIXES = {".json", ".jsonl", ".lock", ".ttf", ".sql"}
NO_LINE_NAMES = {"LICENSE", "AI_POLICY.md", "py.typed", ".python-version"}
NO_LINE_ENDINGS = ("-OFL.txt",)
# The old header's first two lines, built here in pieces so this file does not match them.
OLD = (
    "All rights reserved. Part of " + "Orqestra.",
    "No licence is granted; " + "see LICENSE.",
)


def tracked() -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True
    ).stdout.decode("utf-8")
    return [name for name in out.split("\0") if name]


def style(name: str) -> str | None:
    """The comment syntax of the file's closing line, or None for a file that has none."""
    path = Path(name)
    if name in BY_PATH:
        return BY_PATH[name]
    if (
        path.name in NO_LINE_NAMES
        or path.suffix in NO_LINE_SUFFIXES
        or path.name.endswith(NO_LINE_ENDINGS)
    ):
        return None
    found = BY_NAME.get(path.name) or BY_SUFFIX.get(path.suffix)
    assert found is not None, f"{name}: no copyright-line rule for this kind of file"
    return found


def test_every_file_that_can_hold_a_comment_ends_with_the_one_line() -> None:
    names = tracked()
    assert "pyproject.toml" in names  # the listing is the repository's
    for name in names:
        syntax = style(name)
        if syntax is None:
            continue
        text = (ROOT / name).read_text(encoding="utf-8")
        line = LINES[syntax]
        assert text.endswith(f"\n{line}\n") or text == f"{line}\n", name
        assert text.splitlines().count(line) == 1, name


def test_no_file_carries_the_old_header() -> None:
    for name in tracked():
        if Path(name).suffix == ".ttf":
            continue
        text = (ROOT / name).read_text(encoding="utf-8")
        for marker in OLD:
            assert marker not in text, name


def test_the_files_without_a_line_are_the_listed_kinds() -> None:
    skipped = {name for name in tracked() if style(name) is None}
    assert {"LICENSE", "AI_POLICY.md", "uv.lock"} <= skipped
    assert all(
        not name.endswith((".py", ".md", ".yml")) or name == "AI_POLICY.md" for name in skipped
    )


def test_the_legal_texts_carry_no_closing_line() -> None:
    for name in ("LICENSE", "AI_POLICY.md"):
        assert TEXT not in (ROOT / name).read_text(encoding="utf-8")


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
