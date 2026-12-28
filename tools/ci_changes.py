"""Select CI jobs from a complete Git diff.

Native CI is skipped only for changes proven to be documentation, and the protocol
models are checked unless a change is proven to leave them alone.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path, PurePosixPath

# What decides a model's answer: the models, their driver and the job that runs it.
MODEL_DRIVERS = frozenset(
    {"tools/run_tlc.py", "tools/run_tlc_test.py", ".github/workflows/ci.yml"}
)
ROOT_DOCUMENTS = frozenset({"CODE_OF_CONDUCT.md", "CONTRIBUTING.md", "SECURITY.md"})


def documentation_path(path: str) -> bool:
    value = PurePosixPath(path)
    return (
        value.name == "README.md"
        or path in ROOT_DOCUMENTS
        or (value.parts[0] == "docs" and value.suffix in {".md", ".rst", ".adoc"})
    )


def changes(diff: bytes) -> list[tuple[bytes, str]]:
    fields = diff.split(b"\0")
    if fields.pop() != b"" or len(fields) % 2 or any(not path for path in fields[1::2]):
        raise ValueError("incomplete Git name-status output")
    return [
        (status, os.fsdecode(path)) for status, path in zip(fields[::2], fields[1::2])
    ]


def documentation_only(diff: bytes) -> bool:
    return all(
        status in {b"A", b"M"} and documentation_path(path)
        for status, path in changes(diff)
    )


def touches_models(diff: bytes) -> bool:
    return any(
        path.startswith("specs/") or path in MODEL_DRIVERS for _, path in changes(diff)
    )


def comparison_base(event_name: str, event: dict) -> str | None:
    if event_name == "pull_request":
        return event["pull_request"]["base"]["sha"]
    if event_name == "push":
        return event["before"]
    if event_name == "merge_group":
        return event["merge_group"]["base_sha"]
    # Manual workflow dispatches and unknown events receive the complete checks.
    return None


def complete_diff(event_name: str, event: dict, head: str, root: Path) -> bytes | None:
    """The change's name-status output, or None when it cannot be known."""
    try:
        base = comparison_base(event_name, event)
        if base is None:
            return None
        for revision in (base, head):
            if not re.fullmatch(
                r"[0-9a-f]{40}|[0-9a-f]{64}", revision
            ) or not revision.strip("0"):
                raise ValueError("missing comparison revision")
        actual_head = subprocess.run(
            ["git", "rev-parse", "--verify", "HEAD"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        ).stdout.strip()
        if actual_head != head:
            raise ValueError("checkout does not match the workflow revision")
        # Compare the tested merge tree for PRs/merge queues and the complete
        # before/after range for pushes. Disabling rename detection retains both
        # sides of a source-to-document rename. NUL delimiters preserve filenames.
        diff = subprocess.run(
            [
                "git",
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                "--no-renames",
                "--name-status",
                "-z",
                base,
                head,
                "--",
            ],
            cwd=root,
            check=True,
            capture_output=True,
            timeout=30,
        ).stdout
        changes(diff)
        return diff
    except (
        KeyError,
        TypeError,
        ValueError,
        OSError,
        subprocess.SubprocessError,
    ) as error:
        print(f"Cannot read the complete change; running all checks: {error}")
        return None


def requires_checks(diff: bytes | None) -> bool:
    return diff is None or not documentation_only(diff)


def requires_models(diff: bytes | None) -> bool:
    return diff is None or touches_models(diff)


def main() -> None:
    try:
        event = json.loads(
            Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8")
        )
        diff = complete_diff(
            os.environ["GITHUB_EVENT_NAME"],
            event,
            os.environ["GITHUB_SHA"],
            Path.cwd(),
        )
    except (KeyError, ValueError, OSError) as error:
        print(f"Cannot read workflow event; running all checks: {error}")
        diff = None
    run_checks = requires_checks(diff)
    run_models = requires_models(diff)
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        output.write(f"run_checks={str(run_checks).lower()}\n")
        output.write(f"run_models={str(run_models).lower()}\n")
    print(
        "Full CI checks selected"
        if run_checks
        else "Documentation-only changes; native CI skipped"
    )
    print("Protocol models selected" if run_models else "Protocol models unchanged")


if __name__ == "__main__":
    main()
