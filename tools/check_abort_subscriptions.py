"""Refuse abort subscriptions that allocate.

An abort source keeps a subscription's callback inside the subscription only
when the callback takes the abort's reason and is small: a callback that
takes nothing is wrapped in a larger function that is always allocated.
Production code subscribes through runtime::subscribe, whose static_assert
pins each callback's form and size; tests may subscribe directly, but never
with a callback that takes nothing.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

try:
    from tools.check_cross_shard_usage import (
        SOURCE_SUFFIXES,
        code_view,
        is_production_source,
        line_number,
    )
except ModuleNotFoundError:
    from check_cross_shard_usage import (
        SOURCE_SUFFIXES,
        code_view,
        is_production_source,
        line_number,
    )

NO_REASON = "abort callback that takes no reason"
DIRECT = "abort subscription outside runtime::subscribe"

# A call names subscribe, with or without the template keyword before it, and
# with or without template arguments after it: its parameter list is found by
# skipping the arguments' balanced angle brackets.
SUBSCRIBE_NAME = re.compile(r"\bsubscribe\b")
MEMBER_SUBSCRIBE = re.compile(r"(?:\.|->)\s*(?:template\s+)?subscribe\b")

# The one place that calls the abort source itself.
ALLOWED_RULE_COUNTS = {
    "src/runtime/abort_subscription.h": {DIRECT: 1},
}

OPENING = {"(": ")", "[": "]", "{": "}"}


def matching(code: str, start: int) -> int:
    """Return the offset just past the bracket that closes code[start]."""
    stack = [OPENING[code[start]]]
    index = start + 1
    while index < len(code) and stack:
        character = code[index]
        if character in OPENING:
            stack.append(OPENING[character])
        elif character == stack[-1]:
            stack.pop()
        index += 1
    return index


def arguments(code: str, opening: int) -> list[tuple[int, str]]:
    """Split a call's arguments at its own commas, with their offsets."""
    end = matching(code, opening) - 1
    found: list[tuple[int, str]] = []
    start = opening + 1
    index = start
    while index < end:
        character = code[index]
        if character in OPENING:
            index = matching(code, index)
            continue
        if character == ",":
            found.append((start, code[start:index]))
            start = index + 1
        index += 1
    found.append((start, code[start:end]))
    return found


def call_opening(code: str, end: int) -> int | None:
    """The offset of the parenthesis that opens a call whose name ends at end,
    past any template arguments; None when no call follows the name."""
    index = end
    while index < len(code) and code[index].isspace():
        index += 1
    if index < len(code) and code[index] == "<":
        depth = 0
        while index < len(code):
            character = code[index]
            if character == "<":
                depth += 1
            elif character == ">":
                depth -= 1
                if depth == 0:
                    index += 1
                    break
            elif character in OPENING:
                index = matching(code, index) - 1
            elif character == ";":
                return None
            index += 1
        while index < len(code) and code[index].isspace():
            index += 1
    if index < len(code) and code[index] == "(":
        return index
    return None


def takes_no_reason(code: str, offset: int, argument: str) -> bool:
    """Whether a lambda argument has no parameter list, an empty one or one
    that is only void."""
    stripped = argument.lstrip()
    if not stripped.startswith("["):
        return False
    begin = offset + len(argument) - len(stripped)
    after = matching(code, begin)
    while after < len(code) and code[after].isspace():
        after += 1
    if after >= len(code) or code[after] != "(":
        return True
    closing = matching(code, after)
    return code[after + 1 : closing - 1].strip() in ("", "void")


def scan_source(relative: Path, text: str, allowed: dict[str, int]) -> list[str]:
    code, physical_offsets = code_view(text)
    found: list[tuple[int, str]] = []
    for match in SUBSCRIBE_NAME.finditer(code):
        opening = call_opening(code, match.end())
        if opening is None:
            continue
        for offset, argument in arguments(code, opening):
            if takes_no_reason(code, offset, argument):
                found.append((match.start(), NO_REASON))
                break
    if is_production_source(relative):
        direct = tuple(
            match
            for match in MEMBER_SUBSCRIBE.finditer(code)
            if call_opening(code, match.end()) is not None
        )
        for match in direct[allowed.get(DIRECT, 0) :]:
            found.append((match.start(), DIRECT))
    return [
        f"{relative}:{line_number(text, physical_offsets[start])}: {rule}"
        for start, rule in sorted(found)
    ]


def source_files(root: Path, paths: list[Path]) -> list[Path]:
    files: set[Path] = set()
    for supplied in paths:
        resolved = root / supplied
        if resolved.is_file() and supplied.suffix in SOURCE_SUFFIXES:
            files.add(supplied)
        elif resolved.is_dir():
            files.update(
                candidate.relative_to(root)
                for candidate in resolved.rglob("*")
                if candidate.is_file() and candidate.suffix in SOURCE_SUFFIXES
            )
    return sorted(files)


def scan_paths(
    root: Path,
    paths: list[Path],
    allowed_rules: dict[str, dict[str, int]] | None = None,
) -> list[str]:
    allowed = ALLOWED_RULE_COUNTS if allowed_rules is None else allowed_rules
    violations: list[str] = []
    for relative in source_files(root, paths):
        with (root / relative).open(encoding="utf-8", newline="") as source:
            text = source.read()
        violations.extend(
            scan_source(relative, text, allowed.get(relative.as_posix(), {}))
        )
    return violations


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Reject abort subscriptions that allocate"
    )
    parser.add_argument("paths", nargs="*", default=["src"])
    arguments_given = parser.parse_args()

    root = Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY", Path.cwd())).resolve()
    violations = scan_paths(root, [Path(path) for path in arguments_given.paths])
    if violations:
        print("\n".join(violations), file=sys.stderr)
        return 1
    print("Abort subscription checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
