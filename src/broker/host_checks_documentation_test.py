"""Hold the installation guide's host-check tables to the checks the broker grades."""

from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path


def graded(source: str, function: str) -> set[str]:
    """The check names one evaluator's definition grades."""
    definition = re.search(rf"(?<![:\w]){function}\(", source)
    if definition is None:
        raise AssertionError(f"{function} is not defined")
    body = source[definition.end() :].split("\n}\n", 1)[0]
    return set(re.findall(r'\{\s*"([a-z_]+)",', body))


def documented(table: str) -> set[str]:
    return set(re.findall(r"^\| `([a-z_]+)` \|", table, re.MULTILINE))


class HostCheckDocumentationTest(unittest.TestCase):
    def test_the_guide_lists_exactly_the_checks_the_broker_grades(self) -> None:
        source = Path(sys.argv[1]).read_text(encoding="utf-8")
        guide = Path(sys.argv[2]).read_text(encoding="utf-8")
        section = guide.split("### Host checks\n", 1)[1].split("\n### ", 1)[0]
        tables = re.split(r"\n(?=\| Check \|)", section)[1:]
        self.assertEqual(len(tables), 2)
        host, device = (documented(table) for table in tables)

        host_checks = graded(source, "evaluate_host_checks")
        device_checks = graded(source, "evaluate_filesystem_checks") | graded(
            source, "evaluate_device_root"
        )
        self.assertGreater(len(host_checks), 10)
        self.assertGreater(len(device_checks), 3)
        self.assertEqual(host, host_checks)
        self.assertEqual(device, device_checks)


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
