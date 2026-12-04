"""Outline source files without reading them: one ``kind name start-end`` line per definition.

Agents spent most of their tokens reading whole files to find one function (token review,
2026-11-28). The MCP code_outline tool refuses untracked files and the private tree, so it
cannot help in a worktree or in planning/product. This command works on any path on disk:

    python tools/outline.py <file> [<file> ...]          # definitions with line spans
    python tools/outline.py <file> --grep render         # only definitions naming "render"
    python tools/outline.py <dir>                        # per-file summary: lines, definitions

Then Read(file, offset=<start>, limit=<end - start + 1>) the one span you need.

Python is parsed with ast (mcp_server.code_index.outline_source), so its spans are exact.
TypeScript and JavaScript use a line regex for top-level declarations and for one-level
methods and nested functions; their end line is the line before the next declaration at the
same or shallower indent, so it can include trailing comments. The file header says which.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from mcp_server.code_index import outline_source  # noqa: E402

TS_SUFFIXES = {".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs"}
CODE_SUFFIXES = {".py", *TS_SUFFIXES}
SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".next", "dist", "build", ".mypy_cache"}
SECTION_MAP_LINES = 60

_TS_TOP = re.compile(
    r"^(?:export\s+(?:default\s+)?)?(?:declare\s+)?(?:abstract\s+)?(?:async\s+)?"
    r"(?P<kind>function\*?|class|interface|type|enum|const|let|namespace)\s+(?P<name>[A-Za-z_$][\w$]*)"
)
_TS_NESTED = re.compile(
    r"^  (?:(?:async\s+)?function\s+(?P<fn>[A-Za-z_$][\w$]*)"
    r"|const\s+(?P<arrow>[A-Za-z_$][\w$]*)\s*(?::[^=]*)?=\s*(?:async\s*)?\([^)]*\)\s*(?::[^=]*)?=>)"
)
_TS_METHOD = re.compile(
    r"^  (?:(?:public|private|protected|static|readonly|async|override|get|set)\s+)*"
    r"(?P<name>#?[A-Za-z_$][\w$]*)\s*(?:<[^>]*>)?\("
)
_NOT_METHODS = {"if", "for", "while", "switch", "return", "catch", "super"}
_CLASS_BODY_STARTS = {"", " ", "\t", "}", "/", "*", "@"}


def _ts_hits(lines: list[str]) -> list[tuple[int, int, str, str]]:
    """(line, indent, kind, name) for each declaration the regexes find."""
    hits: list[tuple[int, int, str, str]] = []
    in_class = False
    for number, line in enumerate(lines, 1):
        top = _TS_TOP.match(line)
        if line[:1] not in _CLASS_BODY_STARTS:
            in_class = False  # any other top-level statement ends the class body
        if top:
            in_class = top["kind"] == "class"
            hits.append((number, 0, top["kind"].rstrip("*"), top["name"]))
            continue
        nested = _TS_NESTED.match(line)
        method = _TS_METHOD.match(line) if in_class else None
        if nested:
            hits.append((number, 2, "function", nested["fn"] or nested["arrow"]))
        elif method and method["name"] not in _NOT_METHODS:
            hits.append((number, 2, "method", method["name"]))
    return hits


def _ts_end(lines: list[str], start: int, indent: int, bound: int) -> int:
    """The closing bracket line at the declaration's own indent, else ``bound``.

    Right for formatter-laid-out code (prettier, the project's style); a one-line
    declaration ending in ";" ends where it starts.
    """
    if lines[start - 1].rstrip().endswith(";"):
        return start
    for number in range(start + 1, bound + 1):
        text = lines[number - 1]
        if text[:indent].strip() == "" and text[indent : indent + 1] in ("}", ")", "]"):
            return number
    return bound


def ts_outline(text: str) -> list[str]:
    """``kind name start-end`` lines for TypeScript/JavaScript; ends are approximate."""
    lines = text.splitlines()
    hits = _ts_hits(lines)
    out: list[str] = []
    parent = ""
    for index, (start, indent, kind, name) in enumerate(hits):
        later = (h[0] for h in hits[index + 1 :] if h[1] <= indent)
        end = _ts_end(lines, start, indent, next(later, len(lines) + 1) - 1)
        parent = name if indent == 0 else parent
        out.append(f"{kind} {f'{parent}.{name}' if indent else name} {start}-{end}")
    return out


def definitions(path: Path) -> tuple[list[str], str]:
    """Outline lines for one file, and how they were made ('ast', 'regex' or 'none')."""
    if path.suffix == ".py":
        return outline_source(path), "ast"
    if path.suffix in TS_SUFFIXES:
        return ts_outline(path.read_text(encoding="utf-8", errors="replace")), "regex"
    return [], "none"


def span_of(line: str) -> tuple[str, int, int]:
    """Split an outline line into (kind + name, start, end)."""
    head, span = line.rsplit(" ", 1)
    start, _, end = span.partition("-")
    return head, int(start), int(end or start)


def has_section_map(path: Path) -> bool:
    with path.open(encoding="utf-8", errors="replace") as fh:
        return any("SECTION MAP" in fh.readline() for _ in range(SECTION_MAP_LINES))


def _line_count(path: Path) -> int:
    with path.open("rb") as fh:
        return sum(1 for _ in fh)


def outline_file(path: Path, pattern: str = "", limit: int = 200) -> list[str]:
    defs, how = definitions(path)
    method = {"ast": "python ast, exact spans", "regex": "regex, ends approximate", "none": "no outline"}[how]
    lines = [f"== {path} ({_line_count(path)} lines, {method})"]
    if has_section_map(path):
        lines.append(f"   has a SECTION MAP in its first {SECTION_MAP_LINES} lines: read that header first")
    shown = [d for d in defs if pattern.lower() in d.lower()]
    lines += [f"   {d}" for d in shown[:limit]]
    if len(shown) > limit:
        lines.append(f"   ... {len(shown) - limit} more (narrow with --grep)")
    return lines


def code_files(folder: Path) -> list[Path]:
    found = []
    for path in sorted(folder.rglob("*")):
        inside = path.relative_to(folder).parts
        if path.suffix in CODE_SUFFIXES and not SKIP_DIRS.intersection(inside) and path.is_file():
            found.append(path)
    return found


def outline_dir(folder: Path) -> list[str]:
    lines = [f"== {folder} (per file: lines, definitions; outline one file for spans)"]
    for path in code_files(folder):
        try:
            count = len(definitions(path)[0])
        except (SyntaxError, UnicodeDecodeError, ValueError):
            count = "unparseable"
        lines.append(f"   {path.relative_to(folder).as_posix()} {_line_count(path)} lines, {count} definitions")
    return lines


def _outline_one(target: Path, args: argparse.Namespace) -> list[str]:
    if target.is_dir():
        return outline_dir(target)
    return outline_file(target, args.grep, args.limit)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="outline", description=__doc__.split("\n")[0])
    parser.add_argument("paths", nargs="+", type=Path, help="files or directories, any path on disk")
    parser.add_argument("--grep", default="", help="keep only definitions whose line contains this (any case)")
    parser.add_argument("--limit", type=int, default=200, help="definitions shown per file")
    args = parser.parse_args(argv)
    status = 0
    for target in args.paths:
        try:
            print("\n".join(_outline_one(target, args)))
        except (OSError, SyntaxError, UnicodeDecodeError, ValueError) as exc:
            print(f"== {target}: cannot outline: {type(exc).__name__}: {exc}")
            status = 1
    return status


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
