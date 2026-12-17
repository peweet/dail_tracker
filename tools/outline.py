"""Outline source and markdown files without reading them: one ``kind name start-end`` line each.

Agents spent most of their tokens reading whole files to find one function (token review,
2026-11-28). The MCP code_outline tool refuses untracked files and the private tree, so it
cannot help in a worktree or in planning/product. This command works on any path on disk:

    python tools/outline.py <file> [<file> ...]          # definitions or headings with line spans
    python tools/outline.py <file> --grep render         # only the lines naming "render"
    python tools/outline.py <file> --grep render --show  # those spans' source too, in one call
    python tools/outline.py <dir>                        # per-file summary: lines, definitions

``--show`` is the cheap form. Every request re-reads the whole prompt, so an outline followed
by a Read costs two requests where ``--grep <name> --show`` costs one (token review,
2026-12-17: plans and state files were read whole because they had no outline). Without
``--show``, Read(file, offset=<start>, limit=<end - start + 1>) the one span you need.

Python is parsed with ast (mcp_server.code_index.outline_source), so its spans are exact.
TypeScript and JavaScript use a line regex for top-level declarations and for one-level
methods and nested functions; their end line is the line before the next declaration at the
same or shallower indent, so it can include trailing comments. Markdown lists ``#`` headings
as ``h<level> title``; a section runs to the last non-blank line before the next heading at
the same or a shallower level, so a parent holds its subsections. Underlined (setext)
headings are not listed. The file header says which method was used.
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
MD_SUFFIXES = {".md", ".markdown"}
SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".next", "dist", "build", ".mypy_cache"}
SECTION_MAP_LINES = 60
SHOW_MAX_LINES = 400

_MD_HEADING = re.compile(r"^ {0,3}(?P<marks>#{1,6})[ \t]+(?P<title>.*?)(?:[ \t]+#+)?[ \t]*$")
_MD_FENCE = re.compile(r"^ {0,3}(?P<fence>`{3,}|~{3,})")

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


def _md_body_start(lines: list[str]) -> int:
    """Index of the first line after YAML front matter, or 0 when the file has none."""
    if not lines or lines[0].strip() != "---":
        return 0
    closing = next((i for i in range(1, len(lines)) if lines[i].strip() in ("---", "...")), None)
    return 0 if closing is None else closing + 1


def _md_hits(lines: list[str]) -> list[tuple[int, int, str]]:
    """(line, level, title) for each ``#`` heading outside code fences and front matter."""
    hits: list[tuple[int, int, str]] = []
    fence = ""
    for number in range(_md_body_start(lines) + 1, len(lines) + 1):
        line = lines[number - 1]
        mark = _MD_FENCE.match(line)
        if fence:
            # A fence closes on a line holding only its own character, at least as many times.
            closes = mark and line.strip() == mark["fence"] and mark["fence"].startswith(fence)
            fence = "" if closes else fence
            continue
        if mark:
            fence = mark["fence"]
            continue
        heading = _MD_HEADING.match(line)
        if heading and heading["title"].strip():
            hits.append((number, len(heading["marks"]), heading["title"].strip()))
    return hits


def md_outline(text: str) -> list[str]:
    """``h<level> title start-end`` lines for markdown; a parent's span holds its subsections."""
    lines = text.splitlines()
    hits = _md_hits(lines)
    out: list[str] = []
    for index, (start, level, title) in enumerate(hits):
        end = next((h[0] for h in hits[index + 1 :] if h[1] <= level), len(lines) + 1) - 1
        while end > start and not lines[end - 1].strip():
            end -= 1
        out.append(f"h{level} {title} {start}-{end}")
    return out


def definitions(path: Path) -> tuple[list[str], str]:
    """Code outline lines for one file, and how they were made ('ast', 'regex' or 'none').

    Code only on purpose: tools/code_packet.py copies the definition around each changed
    hunk, and a markdown section there would copy prose the diff already shows.
    """
    if path.suffix == ".py":
        return outline_source(path), "ast"
    if path.suffix in TS_SUFFIXES:
        return ts_outline(path.read_text(encoding="utf-8", errors="replace")), "regex"
    return [], "none"


def outline_lines(path: Path) -> tuple[list[str], str]:
    """Outline lines for one file of any outlined kind: markdown headings or code definitions."""
    if path.suffix.lower() in MD_SUFFIXES:
        return md_outline(path.read_text(encoding="utf-8", errors="replace")), "headings"
    return definitions(path)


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


_METHODS = {
    "ast": "python ast, exact spans",
    "regex": "regex, ends approximate",
    "headings": "markdown headings, exact spans",
    "none": "no outline",
}


def show_spans(path: Path, outline: list[str], max_lines: int = SHOW_MAX_LINES) -> list[str]:
    """The numbered source of each outlined span, within a budget of ``max_lines``.

    A span inside one already printed is skipped, so a class or a parent section prints
    once. A span over what is left of the budget is named with its size and not printed.
    """
    source = path.read_text(encoding="utf-8", errors="replace").splitlines()
    out: list[str] = []
    printed: list[tuple[int, int]] = []
    left = max_lines
    for line in outline:
        _, start, end = span_of(line)
        if any(first <= start and end <= last for first, last in printed):
            continue
        size = end - start + 1
        if size > left:
            out.append(f"-- {line}: {size} lines, over the {left} left of --max-lines; narrow --grep or Read the span")
            continue
        out.append(f"-- {line}")
        out += [f"{number:>5}  {source[number - 1]}" for number in range(start, end + 1)]
        printed.append((start, end))
        left -= size
    return out


def outline_file(
    path: Path, pattern: str = "", limit: int = 200, show: bool = False, max_lines: int = SHOW_MAX_LINES
) -> list[str]:
    defs, how = outline_lines(path)
    lines = [f"== {path} ({_line_count(path)} lines, {_METHODS[how]})"]
    if has_section_map(path):
        lines.append(f"   has a SECTION MAP in its first {SECTION_MAP_LINES} lines: read that header first")
    shown = [d for d in defs if pattern.lower() in d.lower()]
    lines += [f"   {d}" for d in shown[:limit]]
    if len(shown) > limit:
        lines.append(f"   ... {len(shown) - limit} more (narrow with --grep)")
    if show:
        lines += show_spans(path, shown[:limit], max_lines)
    return lines


def outlined_files(folder: Path) -> list[Path]:
    found = []
    for path in sorted(folder.rglob("*")):
        inside = path.relative_to(folder).parts
        outlined = path.suffix in CODE_SUFFIXES or path.suffix.lower() in MD_SUFFIXES
        if outlined and not SKIP_DIRS.intersection(inside) and path.is_file():
            found.append(path)
    return found


def outline_dir(folder: Path) -> list[str]:
    lines = [f"== {folder} (per file: lines, definitions; outline one file for spans)"]
    for path in outlined_files(folder):
        noun = "headings" if path.suffix.lower() in MD_SUFFIXES else "definitions"
        try:
            count = len(outline_lines(path)[0])
        except (SyntaxError, UnicodeDecodeError, ValueError):
            count = "unparseable"
        lines.append(f"   {path.relative_to(folder).as_posix()} {_line_count(path)} lines, {count} {noun}")
    return lines


def _outline_one(target: Path, args: argparse.Namespace) -> list[str]:
    if target.is_dir():
        note = ["   --show prints spans of a file; name a file from the list above"] if args.show else []
        return outline_dir(target) + note
    return outline_file(target, args.grep, args.limit, args.show, args.max_lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="outline", description=__doc__.split("\n")[0])
    parser.add_argument("paths", nargs="+", type=Path, help="files or directories, any path on disk")
    parser.add_argument("--grep", default="", help="keep only outline lines that contain this (any case)")
    parser.add_argument("--limit", type=int, default=200, help="outline lines shown per file")
    parser.add_argument("--show", action="store_true", help="also print the source of the spans --grep kept")
    parser.add_argument("--max-lines", type=int, default=SHOW_MAX_LINES, help="source lines --show may print per file")
    args = parser.parse_args(argv)
    if args.show and not args.grep:
        parser.error("--show needs --grep: name the definitions or headings to print")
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
