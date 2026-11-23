"""Route public CI from a Git tree diff.

This is deliberately conservative. A classification failure, an empty diff, or
any path outside ``tools.publish_data.PUBLISH_PATHS`` returns ``false`` so the
full code CI remains the default.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.publish_data import PUBLISH_PATHS  # noqa: E402

ROUTING_INPUTS = {".github/workflows/ci.yml", "tools/ci_data_refresh.py"}
DEPENDENCY_INPUTS = {"pyproject.toml", "uv.lock", "uv.toml", ".python-version", "requirements.txt"}


def is_publish_path(path: str) -> bool:
    """Whether one repo-relative path is inside the unattended publish scope."""
    normalized = path.replace("\\", "/").lstrip("./")
    return any(normalized == root or normalized.startswith(f"{root.rstrip('/')}/") for root in PUBLISH_PATHS)


def is_data_refresh_only(paths: Iterable[str]) -> bool:
    """True only for a non-empty diff made entirely of publishable data files."""
    changed = [path for path in paths if path]
    return bool(changed) and all(is_publish_path(path) for path in changed)


def changes_between(base: str, head: str) -> list[tuple[str, str]] | None:
    """Return Git status and path pairs, or None for an unavailable or ambiguous diff."""
    if not base or not head or base == "0" * 40:
        return None
    result = subprocess.run(
        ["git", "diff", "--name-status", "-z", "-M", base, head, "--"],
        capture_output=True,
        check=False,
        encoding="utf-8",
        errors="surrogateescape",
    )
    if result.returncode:
        return None

    if result.stdout and not result.stdout.endswith("\0"):
        return None
    tokens = iter(result.stdout.split("\0")[:-1])
    changes: list[tuple[str, str]] = []
    for status in tokens:
        if status not in {"A", "D", "M", "T"}:
            return None
        path = next(tokens, "")
        if not path:
            return None
        changes.append((status, path))
    return changes


def paths_between(base: str, head: str) -> list[str] | None:
    """Return changed paths for the data-refresh classifier."""
    changes = changes_between(base, head)
    return None if changes is None else [path for _, path in changes]


def classify_ci_changes(changes: list[tuple[str, str]] | None, *, event: str, actor: str) -> dict[str, bool]:
    """Select only checks whose inputs changed when the diff is conclusive."""
    paths = {path for _, path in changes or ()}
    uncertain = not changes or event not in {"push", "pull_request"} or bool(paths & ROUTING_INPUTS)
    return {
        "data_refresh_only": (
            not uncertain and event == "push" and actor == "github-actions[bot]" and is_data_refresh_only(paths)
        ),
        # README and Markdown outside doc/ may be wheel or other package inputs.
        "docs_only": not uncertain
        and all(
            status in {"A", "M"} and path.startswith("doc/") and path.endswith(".md") for status, path in changes or ()
        ),
        "dependency_inputs_changed": uncertain or bool(paths & DEPENDENCY_INPUTS),
        # Deleting or replacing a path can break links even with unchanged Markdown.
        "link_inputs_changed": uncertain
        or any(
            status in {"D", "T"} or path == "lychee.toml" or path.lower().endswith((".md", ".mdx", ".html", ".htm"))
            for status, path in changes or ()
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="Git revision before the push or PR base")
    parser.add_argument("--head", required=True, help="Git revision after the push or PR merge commit")
    parser.add_argument("--github-output", type=Path, help="Append the CI job selector outputs")
    parser.add_argument("--event", default="push")
    parser.add_argument("--actor", default="")
    args = parser.parse_args(argv)
    if args.github_output is not None:
        flags = classify_ci_changes(changes_between(args.base, args.head), event=args.event, actor=args.actor)
        with args.github_output.open("a", encoding="utf-8") as output:
            for flag, value in flags.items():
                print(f"{flag}={str(value).lower()}", file=output)
        return 0

    # Preserve the data-refresh-only command line used by existing callers.

    changed = paths_between(args.base, args.head)
    print("true" if changed is not None and is_data_refresh_only(changed) else "false")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
