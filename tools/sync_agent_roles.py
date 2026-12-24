#!/usr/bin/env python
"""Generate the Antigravity role files from the Codex role files, so each subagent role is written once.

.codex/agents/<name>.toml is the source. For each one this tool renders .agents/agents/<name>.md: YAML front
matter with the same name and description, then the role's developer_instructions text unchanged. The Codex
model keys are left out, because they name another vendor's models; the role then uses the client's default.
A role whose source says `sandbox_mode = "read-only"` gets an explicit list of read and search tools.

    python tools/sync_agent_roles.py --write   # render every role; a file that is already right is not touched
    python tools/sync_agent_roles.py --check   # name each missing, stale or sourceless file; writes nothing

--write never deletes a .md file that has no source, since it may be the only copy of a role: it names the file
and exits 1. Files are written as UTF-8 with no byte-order mark and LF line endings. A file on disk whose only
difference is CRLF counts as up to date, because git writes CRLF on checkout when core.autocrlf is true.

Exit codes: 0 every role file matches its source, 1 at least one does not, 2 the tool could not run (no role
files, or a role file that cannot be read or lacks a required key; nothing is written then).
"""

from __future__ import annotations

import argparse
import json
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = ".codex/agents"
TARGET_DIR = ".agents/agents"
REQUIRED_KEYS = ("name", "description", "developer_instructions")
# The tools a read-only role may use, named as https://antigravity.google/docs/hooks documents them under
# "Supported tools" (Markdown page read 2026-12-24): `read_file` at line 155, `search_web` at line 166. No
# file-search tool is listed there; https://antigravity.google/docs/migration line 70 maps file search to
# `read_file`. A misspelt name can hang the subagent (docs/subagents.md line 61), so copy names from the page.
READ_ONLY_TOOLS = ("read_file", "search_web")


def load_roles(root: Path) -> dict[str, dict[str, object]]:
    """Each role's TOML table by file stem. Raises ValueError naming the first file that is not a role."""
    roles: dict[str, dict[str, object]] = {}
    for path in sorted((root / SOURCE_DIR).glob("*.toml")):
        rel = f"{SOURCE_DIR}/{path.name}"
        try:
            role = tomllib.loads(path.read_bytes().decode("utf-8"))
        except ValueError as exc:  # not UTF-8, or not TOML
            raise ValueError(f"{rel}: {exc}") from exc
        for key in REQUIRED_KEYS:
            if not isinstance(role.get(key), str) or not role[key]:
                raise ValueError(f"{rel}: `{key}` must be a non-empty string")
        roles[path.stem] = role
    if not roles:
        raise ValueError(f"no role files (*.toml) under {(root / SOURCE_DIR).as_posix()}")
    return roles


def render(stem: str, role: dict[str, object]) -> str:
    """The generated file's text. A JSON string is also a YAML double-quoted string, so any value survives."""
    lines = [
        "---",
        f"# Generated from {SOURCE_DIR}/{stem}.toml by tools/sync_agent_roles.py --write; do not edit by hand.",
        f"name: {json.dumps(role['name'], ensure_ascii=False)}",
        f"description: {json.dumps(role['description'], ensure_ascii=False)}",
    ]
    if role.get("sandbox_mode") == "read-only":
        lines += ["tools:", *(f"  - {tool}" for tool in READ_ONLY_TOOLS)]
    return "\n".join([*lines, "---", str(role["developer_instructions"])])


def _is_current(path: Path, text: str) -> bool:
    return path.is_file() and path.read_bytes().replace(b"\r\n", b"\n") == text.encode("utf-8")


def write_roles(root: Path, rendered: dict[str, str]) -> list[str]:
    """Write each file that is missing or stale; return the paths written."""
    written = []
    for rel, text in rendered.items():
        path = root / rel
        if _is_current(path, text):
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(text.encode("utf-8"))
        written.append(rel)
    return written


def find_problems(root: Path, rendered: dict[str, str]) -> list[str]:
    """One line per role file that is missing, stale or has no source, sorted by path."""
    fix = "run `python tools/sync_agent_roles.py --write`"
    problems: dict[str, str] = {}
    for rel, text in rendered.items():
        path = root / rel
        if not path.is_file():
            problems[rel] = f"missing; {fix}"
        elif not _is_current(path, text):
            problems[rel] = f"stale; {fix}"
    for path in (root / TARGET_DIR).rglob("*.md"):
        rel = path.relative_to(root).as_posix()
        if rel not in rendered:
            problems[rel] = f"no source; move this role into a new {SOURCE_DIR}/*.toml file, or delete it"
    return [f"{rel}: {problem}" for rel, problem in sorted(problems.items())]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").partition("\n")[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="render every role")
    mode.add_argument("--check", action="store_true", help="report drift; write nothing")
    parser.add_argument("--root", type=Path, default=ROOT, help="repository root (default: this checkout)")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    try:
        roles = load_roles(root)
        rendered = {f"{TARGET_DIR}/{stem}.md": render(stem, role) for stem, role in roles.items()}
        written = write_roles(root, rendered) if args.write else []
        problems = find_problems(root, rendered)
    except (OSError, ValueError) as exc:
        print(f"ERROR {exc}", file=sys.stderr)
        return 2
    for rel in written:
        print(f"wrote {rel}")
    for problem in problems:
        print(problem)
    if problems:
        return 1
    print(f"PASS agent-roles: {len(rendered)} role files match {SOURCE_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
