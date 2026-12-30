"""Reads expected.txt, so that pytest knows which tests don't pass, and why.

If one of them passes all the same, that is an error, so the list stays true.
"""

from collections import Counter
from fnmatch import fnmatchcase
from pathlib import Path

import pytest


def read():
    """Returns pairs of a reason and a pattern for names of tests."""
    lines = Path(__file__).with_name("expected.txt").read_text().splitlines()
    return [line.split() for line in lines if line and not line.startswith("#")]


def matches(name, pattern):
    # Only the star is special
    return fnmatchcase(name, pattern.replace("[", "[[]"))


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items):
    unused = []
    for reason, pattern in read():
        found = [item for item in items if matches(item.name, pattern)]
        for item in found:
            item.add_marker(pytest.mark.xfail(reason=reason, strict=True))
        if not found:
            unused.append(pattern)
    if unused:
        raise pytest.UsageError(f"no test is called like this in expected.txt: {unused}")


def pytest_terminal_summary(terminalreporter):
    """Tells how many tests don't pass, by the reasons."""
    counts = Counter(report.wasxfail for report in terminalreporter.stats.get("xfailed", []))
    terminalreporter.section("not offered")
    for reason, count in counts.most_common():
        terminalreporter.line(f"{count:5} {reason}")
