#!/usr/bin/env python
"""Gate the instruction text every coding agent loads, so the rules live in one checked place.

Each AGENTS.md is the single source of instructions for every agent. A per-agent file beside it
(CLAUDE.md today) is only an adapter that imports it; ADAPTERS and AGENT_FACING below are the one
place an agent or its folders are named, so supporting another agent is one entry in each. Five rules:

    T1 adapter        every tracked AGENTS.md, nested ones included, has each adapter beside it;
                      a per-agent file next to an AGENTS.md holds exactly its adapter text, and
                      no per-agent file exists without an AGENTS.md beside it; no AGENTS.override.md
                      (a file generated on one machine, which Codex reads in place of AGENTS.md) is
                      tracked, and one on disk at the root holds the current AGENTS.md, then only rule pages
    T2 budget         a root AGENTS.md stays within ROOT_MAX_WORDS, a nested one within
                      NESTED_MAX_WORDS, so the always-loaded text cannot grow back; a file listed
                      in OVERSIZE_BASELINE may hold up to its recorded count and no more
    T3 dead pointers  in AGENTS.md and AGENT_FACING files, each backticked path or path-like word
                      inside a backticked command and every relative markdown link target
                      (inline, angle-bracket, image or reference definition, whatever its
                      extension) is tracked, or on disk untracked and not ignored (paths under
                      the nested private roots are skipped), and every `tools/dev.py <task>` it
                      names in a code span or a fence is a task tools/dev.py defines
    T4 single source  no block of SHARED_BLOCK_WORDS words (lower-cased, whitespace-collapsed) is
                      in two AGENTS.md files, or in an AGENTS.md and a file under AGENT_FACING
    T5 skills         every tracked SKILL.md opens with front matter holding a name and a one-line
                      description

    python tools/check_agent_text.py                  # all rules; exit 1 on any finding
    python tools/check_agent_text.py --rule T1 --json # one rule, machine-readable report
    python tools/check_agent_text.py --write-adapters # create each missing adapter from ADAPTERS
    python tools/check_agent_text.py --write-adapters --force  # also overwrite one that holds other text

Limits. Only tracked files are read, from the working tree; a tracked file absent on disk (a
sparse checkout) is skipped with a note, but a missing, unreadable or empty root AGENTS.md stops
the tool (exit 2), since a run that read no instructions proves nothing. Task names come from
importing tools/dev.py, which merges the private task module only when the private checkout is
present; without it, the static PRIVATE_TASK_NAMES list stands in for the private tasks, so a
misspelt name still fails in a public-only clone. Paths inside fenced code blocks are not checked;
`tools/dev.py <task>` commands inside them are, after a `#` comment is dropped from the line. A task name in
prose is not judged, because the word after `tools/dev.py` in a sentence ("run tools/dev.py to list every
task") is rarely a task. A word is judged as a task only when it is lower-case letters, digits and hyphens
starting with a letter, so a placeholder (TASK, <task>) is skipped, and only when tools/dev.py is not the tail
of a longer path, so `planning/product/tools/dev.py`, `./tools/dev.py` and `tools\\dev.py` are not judged. T1
compares an adapter after removing a leading byte-order mark and trailing whitespace; --write-adapters still
writes the exact text. An existing adapter file that holds other text is never overwritten without --force,
since it may still hold the only copy of an agent's rules. A word inside a multi-word code span counts as a
path only when it holds a slash and ends in a known extension or a slash. A one-word span with a
slash, no known extension and no trailing slash counts only when its first segment is a tracked
top-level entry, so a git ref or a remote (origin/main, owner/repo) is not read as a path.

Exit codes: 0 clean (or adapters written), 1 findings (or an adapter refused), 2 the tool could not run.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import posixpath
import re
import subprocess
import sys
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]

# The only place an agent is named: adapter file name -> its exact contents.
ADAPTERS: dict[str, str] = {"CLAUDE.md": "@AGENTS.md\n"}
# The only place an agent's folders are named: folder -> the file name (or extension) under it, at any depth,
# that the agent loads as instructions. T4 reads these, so a block copied into one of them is a finding.
AGENT_FACING: dict[str, str] = {
    ".agents/agents": ".md",
    ".agents/skills": "SKILL.md",
    ".claude/agents": ".md",
    ".claude/rules": ".md",
    ".codex/agents": ".toml",
    ".github/prompts": ".md",
    "dail_tracker_bold_ui_contract_pack_v5/prompts": ".md",
    "dail_tracker_bold_ui_contract_pack_v5/page_runbooks": ".md",
}
SOURCE_NAME = "AGENTS.md"
# Read by some agents instead of the AGENTS.md beside it. The copy here is generated on one machine and holds
# rule text from outside this repository, so T1 fails when git tracks one, at any depth.
LOCAL_OVERRIDE_NAME = "AGENTS.override.md"
# The command that generates it, and the first line that command writes. The AGENTS.md text follows that line.
LOCAL_OVERRIDE_SYNC = "planning/product/tools/wiki.py setup-project --sync-agents"
LOCAL_OVERRIDE_BANNER = f"<!-- generated by {LOCAL_OVERRIDE_SYNC}; do not edit -->"
# How each rule page after that text opens, its one separating newline included: render_project_agents in the
# private planning/product/tools/wiki.py writes it. If that heading changes there, change it here too.
LOCAL_OVERRIDE_PAGE_START = "\n# Project rule page "
ROOT_MAX_WORDS = 900
NESTED_MAX_WORDS = 250
# An AGENTS.md allowed over its normal budget: path -> the word count recorded for it. A listed file may hold up
# to that count and no more, so it can shrink but never grow; once it fits the normal budget the tool asks for
# the entry to be removed. Loosening this needs a Baseline-Change trailer (tools/check_commit_hygiene.py).
OVERSIZE_BASELINE: dict[str, int] = {}
SHARED_BLOCK_WORDS = 12
PRIVATE_ROOTS = ("planning/product/", "apps/public-signal/")
PATH_EXTENSIONS = frozenset(
    {
        ".py", ".md", ".toml", ".json", ".jsonl", ".yaml", ".yml", ".sql", ".txt", ".csv", ".tsv",
        ".ps1", ".sh", ".cmd", ".bat", ".ts", ".tsx", ".js", ".mjs", ".cjs", ".css", ".html",
        ".lock", ".ini", ".cfg", ".parquet", ".ipynb",
    }
)  # fmt: skip
RULES = ("T1", "T2", "T3", "T4", "T5")
DEV_LIST_ALIASES = frozenset({"list"})
# Private tools/dev.py tasks the public instruction files name (2026-12-10). A public-only clone (CI) cannot
# import the private task module, so T3 judges a non-public name against this list instead: a misspelt name
# still fails there. When the private module loads, its real task list is used and this one is not read.
PRIVATE_TASK_NAMES = frozenset(
    {
        "agent-context",
        "code-context",
        "consolidation",
        "discoveries",
        "hook-health",
        "hygiene",
        "roots",
        "session-closeout",
        "task-contract",
        "verify",
        "web-deps",
        "wiki",
        "worktree-new",
    }
)

_INLINE_CODE = re.compile(r"`([^`\n]+)`")
# Inline and image link targets, bare or in angle brackets: [x](doc/a.md), ![x](doc/a.png), [x](<doc/a b.md>).
_MD_LINK = re.compile(r"\]\(\s*(?:<([^<>\n]*)>|([^)\s]+))")
# Reference-style link definitions, `[label]: target`; a footnote definition (`[^1]: text`) is not one.
_REF_DEF = re.compile(r"^ {0,3}\[(?!\^)[^\]]+\]:\s*(?:<([^<>\n]*)>|(\S+))")
_URL_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")
_BOM = chr(0xFEFF)
# A word after tools/dev.py is judged as a task only when it looks like one (lower-case letters, digits and
# hyphens, starting with a letter), and only when tools/dev.py is not the tail of a longer path
# (planning/product/tools/dev.py is the private checkout's own file).
_DEV_TASK = re.compile(r"(?<![\w./\\-])tools/dev\.py\s+([a-z][a-z0-9-]*)(?!\w)")
# A shell or PowerShell comment on a fence line: a `#` that starts the line or follows whitespace.
_FENCE_COMMENT = re.compile(r"(?:^|\s)#.*$")
_NOT_PATH_CHARS = re.compile(r"[\s<>*?\[\]{}|$%=\"'(),;]")
_LOCATION_SUFFIX = re.compile(r"(::.*|#.*|:\d+(-\d+)?)$")
_DRIVE = re.compile(r"^[A-Za-z]:")


@dataclass(frozen=True)
class Finding:
    rule: str
    path: str
    line: int
    message: str

    def render(self) -> str:
        return f"{self.path}:{self.line}: [{self.rule}] {self.message}"


@dataclass
class Report:
    findings: list[Finding] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def counts(self) -> dict[str, int]:
        return {rule: sum(f.rule == rule for f in self.findings) for rule in RULES}


def _folders(paths: Iterable[str]) -> frozenset[str]:
    out: set[str] = set()
    for rel in paths:
        parts = rel.split("/")
        out.update("/".join(parts[:i]) for i in range(1, len(parts)))
    return frozenset(out)


@dataclass(frozen=True)
class Tree:
    """A repository root and the paths git tracks in it (forward slashes, root-relative).

    `untracked` holds the files on disk that git neither tracks nor ignores; T3 accepts them as pointer
    targets so a new doc passes before it is staged. None means git could not list them.

    `local_override` says LOCAL_OVERRIDE_NAME is on disk at the root. Git ignores that file, so neither list
    shows it; main() looks for it, and a tree built without looking leaves it False."""

    root: Path
    tracked: tuple[str, ...]
    untracked: tuple[str, ...] | None = ()
    local_override: bool = False

    def text(self, rel: str) -> str | None:
        path = self.root / rel
        try:
            return path.read_text(encoding="utf-8", errors="replace") if path.is_file() else None
        except OSError:
            return None


@dataclass(frozen=True)
class TaskNames:
    """The task names tools/dev.py accepts; complete is False when private tasks were not loaded."""

    names: frozenset[str]
    complete: bool


def _dir(rel: str) -> str:
    return posixpath.dirname(rel)


def sources(tree: Tree) -> list[str]:
    return sorted(rel for rel in tree.tracked if posixpath.basename(rel) == SOURCE_NAME)


def is_agent_facing(rel: str) -> bool:
    """Tracked files besides AGENTS.md whose text an agent loads as instructions (see AGENT_FACING)."""
    name = posixpath.basename(rel)
    return any(
        rel.startswith(folder + "/") and (name == ending or (ending.startswith(".") and name.endswith(ending)))
        for folder, ending in AGENT_FACING.items()
    )


def unreadable_root(tree: Tree) -> str | None:
    """Why the gate cannot run on this tree, or None. A run that read no AGENTS.md would pass vacuously."""
    if SOURCE_NAME not in tree.tracked:
        return (
            f"no {SOURCE_NAME} is tracked at the root of {tree.root.as_posix()}, so there are no instructions "
            "to check; run the tool from a checkout of this repository or pass its root with --root."
        )
    text = tree.text(SOURCE_NAME)
    if text is None:
        return (
            f"the root {SOURCE_NAME} is tracked but cannot be read from {tree.root.as_posix()} (deleted, or "
            "outside a sparse checkout); restore the file, then run the tool again."
        )
    if not text.removeprefix(_BOM).strip():
        return (
            f"the root {SOURCE_NAME} in {tree.root.as_posix()} is tracked but empty, so there are no "
            "instructions to check; restore its text, then run the tool again."
        )
    return None


def _read_all(tree: Tree, rels: list[str], report: Report) -> dict[str, str]:
    texts: dict[str, str] = {}
    for rel in rels:
        text = tree.text(rel)
        if text is None:
            report.notes.append(f"{rel}: tracked but not on disk (sparse checkout?); not checked")
        else:
            texts[rel] = text
    return texts


# ── T1 adapters ──────────────────────────────────────────────────────────────


def check_adapters(tree: Tree, report: Report) -> None:
    _check_missing_adapters(tree, report)
    _check_adapter_files(tree, report)
    _check_local_overrides(tree, report)
    _check_override_copy(tree, report)


def _check_missing_adapters(tree: Tree, report: Report) -> None:
    """Every tracked AGENTS.md, nested ones included, has each adapter tracked beside it."""
    tracked = frozenset(tree.tracked)
    for source in sources(tree):
        for name in ADAPTERS:
            rel = posixpath.join(_dir(source), name)
            if rel not in tracked:
                report.findings.append(
                    Finding(
                        "T1",
                        source,
                        1,
                        f"no {rel} beside this {SOURCE_NAME}, so that agent never loads it; run "
                        "`python tools/check_agent_text.py --write-adapters` and commit the file it writes.",
                    )
                )


def _check_adapter_files(tree: Tree, report: Report) -> None:
    source_dirs = {_dir(rel) for rel in sources(tree)}
    for rel in sorted(tree.tracked):
        name = posixpath.basename(rel)
        if name not in ADAPTERS:
            continue
        expected = ADAPTERS[name].strip()
        if _dir(rel) not in source_dirs:
            report.findings.append(
                Finding(
                    "T1",
                    rel,
                    1,
                    f"no {SOURCE_NAME} beside this file; move its rules into a new {SOURCE_NAME} in this "
                    f"folder, then run `python tools/check_agent_text.py --write-adapters --force` so this "
                    f"file holds only `{expected}`.",
                )
            )
            continue
        text = tree.text(rel)
        if text is None:
            report.notes.append(f"{rel}: tracked but not on disk (sparse checkout?); not checked")
        elif _adapter_body(text) != _adapter_body(ADAPTERS[name]):
            report.findings.append(
                Finding(
                    "T1",
                    rel,
                    1,
                    f"this file must hold exactly `{expected}`; move any rule it has into {SOURCE_NAME} "
                    f"beside it, then run `python tools/check_agent_text.py --write-adapters --force` to "
                    "replace its text.",
                )
            )


def _check_local_overrides(tree: Tree, report: Report) -> None:
    for rel in sorted(tree.tracked):
        if posixpath.basename(rel) == LOCAL_OVERRIDE_NAME:
            report.findings.append(
                Finding(
                    "T1",
                    rel,
                    1,
                    f"this file is generated on one machine and may hold private rule text, so it must never be "
                    f"committed; run `git rm --cached {rel}` and keep it ignored.",
                )
            )


def _check_override_copy(tree: Tree, report: Report) -> None:
    """The override on disk, tracked or not, is generated: the banner, the current root AGENTS.md text, then rule
    pages or nothing. Other text there is an old copy whose last lines AGENTS.md no longer has.

    Tree.text reads CRLF as LF. The generator drops a byte-order mark from AGENTS.md, so it is dropped here too."""
    if not tree.local_override:
        return
    text, source = tree.text(LOCAL_OVERRIDE_NAME), tree.text(SOURCE_NAME)
    if text is None or source is None:
        report.notes.append(f"{LOCAL_OVERRIDE_NAME}: on disk, but it could not be compared with {SOURCE_NAME}")
        return
    first_line, _, copy = text.partition("\n")
    current = source.removeprefix(_BOM)
    rest = copy.removeprefix(current)
    if first_line != LOCAL_OVERRIDE_BANNER:
        message = (
            f"this file is not generated (its first line is not the generated banner), and Codex reads it in place "
            f"of {SOURCE_NAME}; move any rule it has into {SOURCE_NAME}, then delete it."
        )
    elif not copy.startswith(current) or (rest and not rest.startswith(LOCAL_OVERRIDE_PAGE_START)):
        message = (
            f"this file holds a stale copy of {SOURCE_NAME}, and Codex reads it in place of {SOURCE_NAME}; re-run "
            f"`python {LOCAL_OVERRIDE_SYNC}`, or delete this file."
        )
    else:
        return
    report.findings.append(Finding("T1", LOCAL_OVERRIDE_NAME, 1, message))


def _adapter_body(text: str) -> str:
    """An adapter's text as T1 compares it: a leading byte-order mark and trailing whitespace removed."""
    return text.removeprefix(_BOM).rstrip()


def write_adapters(tree: Tree, *, force: bool = False) -> tuple[list[str], list[str]]:
    """Create each missing adapter beside every tracked AGENTS.md; return (written, refused) paths.

    Each is written with the exact text ADAPTERS gives, which also replaces one that differs only by a
    byte-order mark or trailing whitespace. An existing file that holds other text is refused, because it may
    hold the only copy of an agent's rules. With `force` it is overwritten."""
    written: list[str] = []
    refused: list[str] = []
    for source in sources(tree):
        for name, content in ADAPTERS.items():
            rel = posixpath.join(_dir(source), name)
            path = tree.root / rel
            current = tree.text(rel)
            if current == content:
                continue
            same_text = current is not None and _adapter_body(current) == _adapter_body(content)
            if path.exists() and not force and not same_text:
                refused.append(rel)
                continue
            with path.open("w", encoding="utf-8", newline="\n") as handle:
                handle.write(content)
            written.append(rel)
    return written, refused


# ── T2 budget ────────────────────────────────────────────────────────────────


_CUT_HOW = "by deleting rules a check already enforces or moving detail into a linked doc."


def _over_budget(rel: str, words: int, report: Report) -> Finding | None:
    """The T2 finding for one AGENTS.md of `words` words, or None; notes a baseline entry it no longer needs."""
    kind = "nested" if "/" in rel else "root"
    limit = NESTED_MAX_WORDS if kind == "nested" else ROOT_MAX_WORDS
    recorded = OVERSIZE_BASELINE.get(rel)
    if recorded is None:
        if words <= limit:
            return None
        message = f"{words} words is over the {limit}-word budget for a {kind} {SOURCE_NAME}; cut {words - limit}"
        return Finding("T2", rel, 1, f"{message} words {_CUT_HOW}")
    if words <= limit:
        report.notes.append(
            f"{rel}: {words} words now fits the {limit}-word budget for a {kind} {SOURCE_NAME}; remove its "
            "entry from OVERSIZE_BASELINE"
        )
    if words <= recorded:
        return None
    message = f"{words} words is over the {recorded} words OVERSIZE_BASELINE records for this file; cut"
    return Finding("T2", rel, 1, f"{message} {words - recorded} words {_CUT_HOW}")


def check_budget(texts: dict[str, str], report: Report) -> None:
    for rel, text in sorted(texts.items()):
        finding = _over_budget(rel, len(text.split()), report)
        if finding is not None:
            report.findings.append(finding)
    for rel in sorted(set(OVERSIZE_BASELINE) - set(texts)):
        report.notes.append(
            f"OVERSIZE_BASELINE lists {rel}, but no tracked {SOURCE_NAME} was read there; remove the entry "
            "once the file is gone"
        )


# ── T3 dead pointers ─────────────────────────────────────────────────────────


def path_token(token: str) -> str | None:
    """The repository path a backticked token names, or None when it does not look like one."""
    if _NOT_PATH_CHARS.search(token) or "://" in token or _DRIVE.match(token):
        return None
    if token.startswith(("/", "~", "-", "@")):
        return None
    path = _LOCATION_SUFFIX.sub("", token)
    if not path:
        return None
    suffix = posixpath.splitext(path.rstrip("/"))[1].lower()
    if "/" not in path and suffix not in PATH_EXTENSIONS:
        return None
    if "/" in path and suffix and suffix not in PATH_EXTENSIONS and not path.endswith("/"):
        # a dotted name with a slash, e.g. a version or ref spelling; not a path
        return None
    return path


def link_path(target: str) -> str | None:
    """The repository path a markdown link target names, whatever its extension (`doc/a.png` too), or None
    for a URL or other scheme, a bare anchor or an absolute path."""
    target = target.strip()
    if not target or _URL_SCHEME.match(target) or target.startswith(("#", "/", "~")):
        return None
    return unquote(re.split(r"[#?]", target, maxsplit=1)[0]) or None


def _is_private(path: str) -> bool:
    clean = posixpath.normpath(path)
    return any(clean == root.rstrip("/") or clean.startswith(root) for root in PRIVATE_ROOTS)


@dataclass(frozen=True)
class Known:
    """What a T3 pointer may name: tracked files, untracked files git does not ignore, the folders of both,
    and the top-level entries git tracks."""

    files: frozenset[str]
    folders: frozenset[str]
    top: frozenset[str]

    @classmethod
    def of(cls, tree: Tree) -> Known:
        files = frozenset(tree.tracked) | frozenset(tree.untracked or ())
        return cls(files, _folders(files), frozenset(rel.split("/", 1)[0] for rel in tree.tracked))

    def resolves(self, path: str, citing: str) -> bool:
        for base in ("", _dir(citing)):
            candidate = posixpath.normpath(posixpath.join(base, path)).rstrip("/")
            if candidate in self.files or candidate in self.folders:
                return True
        return False

    def is_repo_path(self, path: str, citing: str) -> bool:
        """False for a slash-word with no known extension and no trailing slash whose first segment is not a
        tracked top-level entry: a git ref or a remote (`origin/main`, `owner/repo`), not a dead path."""
        if path.endswith("/") or "/" not in path or posixpath.splitext(path)[1].lower() in PATH_EXTENSIONS:
            return True
        if path.startswith(("./", "../")):
            path = posixpath.normpath(posixpath.join(_dir(citing), path))
        return path.split("/", 1)[0] in self.top


def _lines(text: str) -> Iterator[tuple[int, str, bool]]:
    """(line number, line, inside a fence) per line; fence markers are skipped."""
    in_fence = False
    for number, line in enumerate(text.splitlines(), 1):
        if line.lstrip().startswith(("```", "~~~")):
            in_fence = not in_fence
            continue
        yield number, line, in_fence


def span_paths(span: str) -> list[str]:
    """The words of a backticked span to check as paths: the span itself when it is one path, else each word
    with a slash that ends in a known extension or a slash (`python tools/x.py --check` gives tools/x.py)."""
    # A page name is supplied at runtime. Its fixed directory must already exist.
    parent, _, name = span.rpartition("/")
    if parent and name.startswith(("<page>", "<PAGE_ID>", "${input:page_id}")):
        return [parent + "/"]
    if path_token(span) is not None:
        return [span]
    words = []
    for word in span.split():
        path = path_token(word)
        if path is not None and "/" in path and (path.endswith("/") or posixpath.splitext(path)[1]):
            words.append(word)
    return words


def link_targets(line: str) -> list[str]:
    """Inline, angle-bracket, image and reference-definition link targets on a line, code spans removed."""
    prose = _INLINE_CODE.sub("", line)
    return [bare or angled for pattern in (_MD_LINK, _REF_DEF) for angled, bare in pattern.findall(prose)]


def _dead_spans(line: str, citing: str, known: Known) -> list[str]:
    """Code-span words on a line that name a repository path nothing on disk or on record matches."""
    dead = []
    for word in (word for span in _INLINE_CODE.findall(line) for word in span_paths(span)):
        path = path_token(word)
        if path is None or _is_private(path) or not known.is_repo_path(path, citing):
            continue
        if not known.resolves(path, citing):
            dead.append(word)
    return dead


def _dead_links(line: str, citing: str, known: Known) -> list[str]:
    """Relative link targets on a line, outside the private roots, that nothing on disk or on record matches."""
    return [
        target
        for target in link_targets(line)
        if (path := link_path(target)) is not None and not _is_private(path) and not known.resolves(path, citing)
    ]


def _accepted_tasks(tasks: TaskNames) -> frozenset[str]:
    """Task names a pointer may use; without the private module its static list stands in for it."""
    extra = DEV_LIST_ALIASES if tasks.complete else DEV_LIST_ALIASES | PRIVATE_TASK_NAMES
    return tasks.names | extra


def _command_text(line: str, in_fence: bool) -> list[str]:
    """The parts of a line that hold commands: the line inside a fence with any `#` comment dropped, else each
    code span.

    Prose is left out, because the word after `tools/dev.py` in a sentence is rarely a task name; a comment in
    a fence is prose too."""
    return [_FENCE_COMMENT.sub("", line)] if in_fence else _INLINE_CODE.findall(line)


def _check_tasks(rel: str, text: str, accepted: frozenset[str], report: Report) -> None:
    """Every `tools/dev.py <task>` in a code span or a fence names a defined task."""
    for number, line, in_fence in _lines(text):
        names = (name for part in _command_text(line, in_fence) for name in _DEV_TASK.findall(part))
        for task in (name for name in names if name not in accepted):
            report.findings.append(
                Finding(
                    "T3",
                    rel,
                    number,
                    f"`tools/dev.py {task}` is not a task tools/dev.py defines; use a name from "
                    "`python tools/dev.py list` or delete the pointer.",
                )
            )


def _check_paths(rel: str, text: str, known: Known, report: Report) -> None:
    for number, line, in_fence in _lines(text):
        if in_fence:
            continue
        for token in _dead_spans(line, rel, known) + _dead_links(line, rel, known):
            report.findings.append(
                Finding(
                    "T3",
                    rel,
                    number,
                    f"`{token}` names no tracked file or folder; correct the path or delete the pointer.",
                )
            )


def check_pointers(tree: Tree, texts: dict[str, str], tasks: TaskNames | None, report: Report) -> None:
    known = Known.of(tree)
    for rel, text in sorted(texts.items()):
        if tasks is not None:
            _check_tasks(rel, text, _accepted_tasks(tasks), report)
        _check_paths(rel, text, known, report)
    if tree.untracked is None:
        report.notes.append("git could not list untracked files, so only tracked files counted as pointer targets")
    if tasks is None:
        report.notes.append("tools/dev.py not found; `tools/dev.py <task>` names were not checked")
    elif not tasks.complete:
        report.notes.append("private task module absent, so private task names were judged against PRIVATE_TASK_NAMES")


def load_task_names(root: Path) -> TaskNames | None:
    path = root / "tools" / "dev.py"
    if not path.is_file():
        return None
    spec = importlib.util.spec_from_file_location("_agent_text_dev_tasks", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dev.py defines dataclasses, which look their module up here
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(spec.name, None)
    return TaskNames(frozenset(module.task_names()), module.PRIVATE is not None)


# ── T4 single source ─────────────────────────────────────────────────────────


def _words(text: str) -> list[tuple[str, int]]:
    return [(word.lower(), number) for number, line in enumerate(text.splitlines(), 1) for word in line.split()]


def _shingles(words: list[tuple[str, int]]) -> list[tuple[str, ...]]:
    size = SHARED_BLOCK_WORDS
    return [tuple(word for word, _ in words[i : i + size]) for i in range(len(words) - size + 1)]


def shared_blocks(rel_a: str, text_a: str, rel_b: str, text_b: str) -> list[Finding]:
    """One finding per maximal run of `text_a` that also appears in `text_b`."""
    words_a, words_b = _words(text_a), _words(text_b)
    first_in_b: dict[tuple[str, ...], int] = {}
    for index, shingle in enumerate(_shingles(words_b)):
        first_in_b.setdefault(shingle, index)
    findings: list[Finding] = []
    shingles_a = _shingles(words_a)
    index = 0
    while index < len(shingles_a):
        if shingles_a[index] not in first_in_b:
            index += 1
            continue
        start = index
        while index + 1 < len(shingles_a) and shingles_a[index + 1] in first_in_b:
            index += 1
        length = index - start + SHARED_BLOCK_WORDS
        line_b = words_b[first_in_b[shingles_a[start]]][1]
        findings.append(
            Finding(
                "T4",
                rel_a,
                words_a[start][1],
                f"a {length}-word block here is also at {rel_b}:{line_b}; keep the text in one file and "
                "replace the copy with a pointer to it.",
            )
        )
        index += 1
    return findings


def check_single_source(texts: dict[str, str], others: dict[str, str], report: Report) -> None:
    names = sorted(texts)
    for i, rel_a in enumerate(names):
        for rel_b in names[i + 1 :]:
            report.findings.extend(shared_blocks(rel_a, texts[rel_a], rel_b, texts[rel_b]))
        for rel_b in sorted(others):
            report.findings.extend(shared_blocks(rel_a, texts[rel_a], rel_b, others[rel_b]))


# ── T5 skills ────────────────────────────────────────────────────────────────


def _unquoted(value: str) -> str:
    """A front-matter value without one pair of surrounding quotes, so `""` reads as empty."""
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        return value[1:-1].strip()
    return value


def skill_front_matter_problem(text: str) -> tuple[int, str] | None:
    """(line, fix) for the first front-matter defect of a SKILL.md, or None when it is valid."""
    lines = text.removeprefix(_BOM).splitlines()
    fix = "open the file with `---`, a `name:` line, a one-line `description:` line and a closing `---`."
    if not lines or lines[0].strip() != "---":
        return 1, f"SKILL.md has no front matter; {fix}"
    try:
        end = next(i for i in range(1, len(lines)) if lines[i].strip() == "---")
    except StopIteration:
        return 1, f"the front matter is never closed; {fix}"
    keys: dict[str, tuple[int, str]] = {}
    for i in range(1, end):
        match = re.match(r"([A-Za-z_][\w-]*):(.*)$", lines[i])
        if match:
            keys.setdefault(match.group(1), (i, match.group(2).strip()))
    for key in ("name", "description"):
        if key not in keys or not _unquoted(keys[key][1]):
            line = keys[key][0] + 1 if key in keys else 1
            return line, f"the front matter has no `{key}:` value; {fix}"
    line_index, value = keys["description"]
    continued = line_index + 1 < end and lines[line_index + 1][:1] in (" ", "\t")
    if value[:1] in ("|", ">") or continued:
        return line_index + 1, "the description spans several lines; write it on the `description:` line alone."
    return None


def check_skills(tree: Tree, report: Report) -> None:
    skills = sorted(rel for rel in tree.tracked if posixpath.basename(rel) == "SKILL.md")
    for rel, text in _read_all(tree, skills, report).items():
        problem = skill_front_matter_problem(text)
        if problem is not None:
            report.findings.append(Finding("T5", rel, problem[0], problem[1]))


# ── driver ───────────────────────────────────────────────────────────────────


def run(tree: Tree, rules: tuple[str, ...] = RULES, tasks: TaskNames | None = None) -> Report:
    report = Report()
    texts = _read_all(tree, sources(tree), report) if {"T2", "T3", "T4"} & set(rules) else {}
    if "T1" in rules:
        check_adapters(tree, report)
    if "T2" in rules:
        check_budget(texts, report)
    others = {}
    if "T3" in rules or "T4" in rules:
        others = _read_all(tree, sorted(rel for rel in tree.tracked if is_agent_facing(rel)), report)
    if "T3" in rules:
        check_pointers(tree, texts | others, tasks, report)
    if "T4" in rules:
        check_single_source(texts, others, report)
    if "T5" in rules:
        check_skills(tree, report)
    report.findings.sort(key=lambda f: (f.rule, f.path, f.line))
    return report


def _ls_files(root: Path, *args: str) -> tuple[str, ...]:
    completed = subprocess.run(
        ["git", "-C", root.as_posix(), "ls-files", "-z", *args],
        capture_output=True,
        stdin=subprocess.DEVNULL,
        check=True,
    )
    return tuple(sorted(rel for rel in completed.stdout.decode("utf-8").split("\0") if rel))


def tracked_files(root: Path) -> tuple[str, ...]:
    return _ls_files(root)


def untracked_files(root: Path) -> tuple[str, ...] | None:
    """Files on disk that git neither tracks nor ignores, or None when git cannot list them. A None only
    makes T3 stricter (fewer accepted targets), never a pass, so it is a note rather than a stop."""
    try:
        return _ls_files(root, "--others", "--exclude-standard")
    except (OSError, subprocess.CalledProcessError):
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").partition("\n")[0])
    parser.add_argument("--root", type=Path, default=ROOT, help="repository root (default: this checkout)")
    parser.add_argument("--rule", action="append", choices=RULES, help="run only this rule (repeatable)")
    parser.add_argument("--json", action="store_true", help="print the report as JSON")
    parser.add_argument("--write-adapters", action="store_true", help="create each missing adapter file, then exit")
    parser.add_argument("--force", action="store_true", help="with --write-adapters, also overwrite other text")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    try:
        tree = Tree(root, tracked_files(root), local_override=(root / LOCAL_OVERRIDE_NAME).is_file())
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"ERROR cannot list tracked files under {root}: {exc}", file=sys.stderr)
        return 2
    problem = unreadable_root(tree)
    if problem is not None:
        print(f"ERROR {problem}", file=sys.stderr)
        return 2
    if args.write_adapters:
        return _write_adapters_command(tree, force=args.force)
    rules = tuple(args.rule) if args.rule else RULES
    try:
        tasks = load_task_names(root) if "T3" in rules else None
    except Exception as exc:  # any failure to import dev.py is a tool error, never a pass
        print(f"ERROR cannot read task names from tools/dev.py: {exc}", file=sys.stderr)
        return 2
    if "T3" in rules:
        tree = replace(tree, untracked=untracked_files(root))
    report = run(tree, rules, tasks)
    _print_report(report, rules, as_json=args.json)
    return 1 if report.findings else 0


def _write_adapters_command(tree: Tree, *, force: bool) -> int:
    """--write-adapters: 0 when every adapter is in place, 1 when an existing file was left alone."""
    written, refused = write_adapters(tree, force=force)
    for rel in written:
        print(f"wrote {rel}")
    for rel in refused:
        print(
            f"ERROR {rel} already holds other text, so it was left alone; move its rules into the "
            f"{SOURCE_NAME} beside it, then run again with --force to replace it.",
            file=sys.stderr,
        )
    return 1 if refused else 0


def _print_report(report: Report, rules: tuple[str, ...], *, as_json: bool) -> None:
    if as_json:
        payload = {
            "findings": [asdict(f) for f in report.findings],
            "counts": report.counts(),
            "notes": report.notes,
        }
        print(json.dumps(payload, indent=2))
        return
    for finding in report.findings:
        print(finding.render())
    for note in report.notes:
        print(f"NOTE {note}")
    if not report.findings:
        print(f"PASS agent-text: {', '.join(rules)}")


if __name__ == "__main__":
    raise SystemExit(main())
