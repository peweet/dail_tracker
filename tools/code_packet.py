"""Build one code packet for a fan-out: the diff plus the full source of each changed definition.

Token review, 2026-11-28: on fan-outs every agent re-read the same modules to rebuild the
context of one change, and reading code was the largest share of agent spend. Build the
packet once, then point every brief at the file:

    python tools/code_packet.py --repo <checkout> --base origin/main --out <packet.md>
    python tools/code_packet.py --repo <checkout> --base origin/main --out <packet.md> -- <path> ...

For each changed file the packet holds its outline (tools/outline.py), the diff against the
merge-base of --base and HEAD, and the full source of every function, method or class a hunk
touches when the hunk does not already show all of it. Working-tree edits are included;
untracked files are not (stage them with `git add -N` first). The command prints the packet
path, its size and an estimated token count (chars/2.4, the measured tool-result ratio).
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.outline import definitions, span_of  # noqa: E402

CHARS_PER_TOKEN = 2.4
MAX_SPAN_LINES = 400
DEFAULT_MAX_CHARS = 400_000
_HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")


def git(repo: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        stdin=subprocess.DEVNULL,
        check=False,
    )
    if done.returncode:
        raise RuntimeError(f"git {' '.join(args)} failed: {done.stderr.strip()}")
    return done.stdout


def changed_files(repo: Path, base: str, paths: list[str]) -> list[str]:
    out = git(repo, "diff", "--name-only", "--diff-filter=ACMRD", base, "--", *paths)
    return [line for line in out.splitlines() if line]


def changed_ranges(diff: str) -> list[tuple[int, int]]:
    """New-side (first, last) CHANGED line per hunk, context excluded.

    A deleted line maps to the new-side line after it. Context lines are left out so a hunk
    whose first context line sits in the previous function does not pick that function.
    """
    ranges: list[tuple[int, int]] = []
    hunk: list[int] = []
    line_no = 0
    in_hunk = False
    for line in diff.splitlines():
        match = _HUNK.match(line)
        if match:
            ranges += [(min(hunk), max(hunk))] if hunk else []
            hunk, line_no, in_hunk = [], int(match[1]), True
        elif not in_hunk or line.startswith("\\"):
            continue
        elif line.startswith("-"):
            hunk.append(line_no)
        else:
            hunk += [line_no] if line.startswith("+") else []
            line_no += 1
    ranges += [(min(hunk), max(hunk))] if hunk else []
    return ranges


def enclosing_spans(defs: list[str], ranges: list[tuple[int, int]]) -> list[tuple[str, int, int]]:
    """The innermost definition holding each hunk's first and last changed line.

    A definition the hunk changes from its first line to its last is skipped: the diff
    already shows all of it.
    """
    spans = [span_of(line) for line in defs]
    chosen: dict[tuple[str, int, int], None] = {}
    for first, last in ranges:
        for point in (first, last):
            holding = [s for s in spans if s[1] <= point <= s[2]]
            inner = min(holding, key=lambda s: s[2] - s[1]) if holding else None
            if inner and not (first <= inner[1] and inner[2] <= last):
                chosen.setdefault(inner)
    return list(chosen)


def _span_block(path: Path, lines: list[str], span: tuple[str, int, int]) -> str:
    name, start, end = span
    if end - start + 1 > MAX_SPAN_LINES:
        return f"### {name} {start}-{end}: over {MAX_SPAN_LINES} lines, not copied; read only the span you need\n"
    body = "\n".join(lines[start - 1 : end])
    return f"### {name} ({path.name}:{start}-{end})\n```\n{body}\n```\n"


def render_file(repo: Path, base: str, rel: str) -> str:
    """One file's section: outline, diff, then the full changed definitions."""
    path = repo / rel
    diff = git(repo, "diff", "--no-color", "--unified=3", base, "--", rel)
    parts = [f"## {rel}\n"]
    defs: list[str] = []
    if path.is_file():
        try:
            defs = definitions(path)[0]
        except (SyntaxError, UnicodeDecodeError, ValueError) as exc:
            parts.append(f"outline failed: {type(exc).__name__}: {exc}\n")
    if defs:
        parts.append("Outline:\n```\n" + "\n".join(defs) + "\n```\n")
    parts.append("Diff:\n```diff\n" + diff.rstrip("\n") + "\n```\n")
    spans = enclosing_spans(defs, changed_ranges(diff))
    if spans:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        parts.append("Changed definitions, full source:\n")
        parts += [_span_block(path, lines, span) for span in spans]
    return "\n".join(parts)


def build_packet(repo: Path, base: str, paths: list[str], max_chars: int) -> tuple[str, list[str]]:
    """The packet text, and the files left out because the packet reached max_chars."""
    base_sha = git(repo, "merge-base", base, "HEAD").strip()
    head = git(repo, "rev-parse", "--short", "HEAD").strip()
    header = f"# Code packet: {repo.name} {base} (merge-base {base_sha[:10]}) -> {head} + working tree\n"
    sections, skipped, size = [header], [], len(header)
    for rel in changed_files(repo, base_sha, paths):
        section = render_file(repo, base_sha, rel)
        if size + len(section) > max_chars:
            skipped.append(rel)
            continue
        sections.append(section)
        size += len(section)
    if skipped:
        sections.append("## Not included (packet size limit)\n" + "\n".join(f"- {rel}" for rel in skipped) + "\n")
    return "\n".join(sections), skipped


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="code_packet", description=__doc__.split("\n")[0])
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="checkout to diff (default: current directory)")
    parser.add_argument("--base", default="origin/main", help="compare against the merge-base with this revision")
    parser.add_argument("--out", type=Path, required=True, help="packet file to write (markdown)")
    parser.add_argument("--max-chars", type=int, default=DEFAULT_MAX_CHARS, help="stop adding files past this size")
    parser.add_argument("paths", nargs="*", help="limit the packet to these paths (after --)")
    args = parser.parse_args(argv)
    try:
        text, skipped = build_packet(args.repo.resolve(), args.base, args.paths, args.max_chars)
    except RuntimeError as exc:
        print(f"code_packet: {exc}")
        return 2
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(text, encoding="utf-8", newline="\n")
    tokens = int(len(text) / CHARS_PER_TOKEN)
    print(f"wrote {args.out} ({len(text):,} chars, ~{tokens:,} tokens at chars/{CHARS_PER_TOKEN})")
    if skipped:
        print(f"{len(skipped)} file(s) left out at --max-chars {args.max_chars:,}; listed at the end of the packet")
    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
