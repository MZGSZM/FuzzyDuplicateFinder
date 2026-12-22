"""CHANGELOG.md keeps the Keep a Changelog format the release workflow reads."""

import datetime
import os
import re

from fdf import VERSION

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SECTIONS = {"Added", "Changed", "Deprecated", "Removed", "Fixed", "Security"}
HEADING = re.compile(r"## \[(\d+\.\d+\.\d+)\] - (\d{4}-\d{2}-\d{2})(?: \[YANKED\])?")

with open(os.path.join(ROOT, "CHANGELOG.md"), encoding="utf-8") as handle:
    LINES = handle.read().splitlines()


def releases():
    """[(version, date)] in file order. Fails on a heading it cannot read."""
    headings = [line for line in LINES if line.startswith("## ")]
    assert headings[0] == "## [Unreleased]"
    out = []
    for line in headings[1:]:
        match = HEADING.fullmatch(line)
        assert match, f"not '## [X.Y.Z] - YYYY-MM-DD': {line}"
        out.append((match[1], datetime.date.fromisoformat(match[2])))
    return out


def test_newest_first_and_current_version_present():
    found = releases()
    versions = [tuple(map(int, version.split("."))) for version, _date in found]
    assert versions == sorted(set(versions), reverse=True)
    dates = [date for _version, date in found]
    assert dates == sorted(dates, reverse=True)
    assert VERSION in [version for version, _date in found]


def test_only_known_sections_and_none_empty():
    content = [line for line in LINES if line.strip()]
    for line, following in zip(content, content[1:] + [""], strict=True):
        if line.startswith("### "):
            assert line[4:] in SECTIONS, line
            assert following.startswith("- "), f"empty section: {line}"


def test_every_version_has_a_link():
    linked = {match[1] for match in (re.match(r"\[([^]]+)\]: https://", line) for line in LINES)
              if match}
    assert linked == {"Unreleased"} | {version for version, _date in releases()}
