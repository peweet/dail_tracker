"""Commit hygiene guards for a working tree shared by concurrent agent sessions.

Called by .githooks/pre-commit and .githooks/commit-msg. Two failure modes, both
observed live on 2026-08-14 (three incidents in one session):

1. SWEEP COMMITS. Several Claude sessions share this one working tree and index, so
   ``git add -A`` / ``commit -a`` stages another session's in-flight work. A wide
   staged set while more than one agent session is running is presumptively a sweep:
   the incident commit bundled 8 files across 6 top-level directories belonging to a
   different session under an unrelated message.

2. LABEL-FREE MESSAGES. "changes", "planning changes", "Checkpoint: ..." make
   bisecting and unbundling impossible exactly when a sweep needs undoing.

Thresholds are tuned against the recorded incidents and this repo's legitimate
commits (largest legitimate same-day commit: 6 files / 2 top dirs; the sweep:
8 files / 6 top dirs). Overrides, one commit each:

    DAIL_ALLOW_SWEEP=1         git commit ...   # deliberate wide commit
    DAIL_ALLOW_LOOSE_MSG=1     git commit ...   # deliberate short message
    DAIL_ALLOW_LONG_SUBJECT=1  git commit ...   # deliberate first line over 72 characters
    DAIL_ALLOW_MOJIBAKE=1      git commit ...   # deliberate mojibake in an added line

Rules added 2026-12-10, each replacing a prose rule agents were told to follow:

3. SUBJECT LENGTH. The first line of a message is at most 72 characters.
4. TEST ESCAPES. An added skip/skipif/xfail marker, pytest.skip(), unittest skip, ``raise SkipTest``,
   ``contextlib.suppress(Exception)`` or bare/broad ``except`` (one whose handler does not re-raise)
   in a test file that already existed needs a
   ``Test-Escape: <file>[::<test>]: <reason>`` trailer that names each such file. ``Assertion-Change:``
   licenses removed or inverted assertions only, so a commit that does both needs both trailers.
5. BASELINES. A staged change to a recorded baseline (``RECORDED_BASELINE_FILES``, ``tools/baselines/``,
   a ``BASELINE_*`` constant, or a constant registered in ``KNOWN_RATCHETS``) in a file that already
   existed needs a ``Baseline-Change:`` trailer that names each changed file or constant. A change that
   can only tighten needs none: a ``BASELINE_*`` collection that only loses entries, or a per-file count
   baseline (``COUNT_BASELINES``) that only drops files or lowers numbers.
6. MOJIBAKE. Added lines of staged source files must not hold UTF-8 text that went through a
   wrong-codepage round trip (``\\u00c3\\u00a9`` for e-acute) or bytes that are not valid UTF-8.

A Test-Escape or Baseline-Change line counts only when text follows its key, and several names may share
one line. Rules 3 to 6 are skipped while a merge, cherry-pick or revert is in progress, as the assertion
rule already was. The generic-message rule still runs then.

The guard FAILS OPEN on internal errors: a broken guard must not lock commits, and
the pre-push gate plus CI still stand behind it. What failing open authorises is a
sweep slipping through while the guard itself is broken -- accepted, because the
alternative (failing closed) blocks every commit including the fix to the guard.
It fails open one rule at a time: a rule that raises prints its error and counts as
passing, while every other rule still runs and a finding it makes still blocks.
(A git error that makes a diff unreadable is not an internal error: those rules block.)

Limits. Rule 4 reads each added line on its own, so a skip reached through another
name (`from pytest import skip as s` and then `s()`, `suppress` imported under an alias)
is not seen. Nor is `collect_ignore` added to a conftest, `raise` changed to `pass` in a
handler, an early `return` added to a test, a re-raise made conditional, or an `except (`
tuple written across several lines. Rule 4 also flags two shapes that hide nothing:
`except Exception` followed by `pytest.fail(...)`, and a trailing comment that mentions
`pytest.skip`. Rule 5 reads module-level statements, those inside a module-level
if/for/while/with/try/match included, so a function body that changes a baseline when it
runs is not seen, nor is a class body that changes one. Nor is a baseline changed through
another name (`for k, v in X.items(): v.append(...)`), through a call that takes it as an
argument (`dict.update(X, ...)`), through a method reached with no call written (a bare
decorator `@X.append`, `map(X.update, ...)`), through an expression (`(X or {})[k] = v`)
or by a star import that rebinds it. Rule 5 counts a call to any method outside _READ_ONLY_METHODS as a
change, a read through one included (`X[k].split()`, `X.copy().update(...)`), and reads
a `BASELINE_*` tuple, list or set of numbers that loses an entry as a tightening. A
trailer key counts only in its exact case at the start of a line.
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import re
import subprocess
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass

SWEEP_FILE_FLOOR = 15  # staged files at/above this = presumptive sweep
SWEEP_DIR_FLOOR = 5  # distinct top-level dirs at/above this = presumptive sweep
MIN_MESSAGE_LEN = 8

# Messages that carry no information. Two-word forms cover the recorded
# "planning changes" / "engine changes" incidents.
_GENERIC_MSG = re.compile(
    r"^(changes?|wip|checkpoint\b.*|fix(es)?|updates?|misc|stuff|tmp|temp|cleanup|commit|asdf+|x+|\.+)$"
    r"|^\S+ (changes?|fixes?|updates?)$",
    re.IGNORECASE,
)
_EXEMPT_MSG = re.compile(r"^(Merge |Revert |fixup!|squash!)")

_AGENT_IMAGES = ("claude.exe", "codex.exe")


def _run(args: list[str]) -> str:
    return subprocess.run(args, capture_output=True, text=True, check=False).stdout


def agent_session_count() -> int:
    """Running agent processes; 0 off Windows (the gate is then inert)."""
    if sys.platform != "win32":
        return 0
    total = 0
    for image in _AGENT_IMAGES:
        out = _run(["tasklist", "/FI", f"IMAGENAME eq {image}", "/FO", "CSV", "/NH"])
        total += sum(1 for line in out.splitlines() if image in line.lower())
    return total


def is_generic_message(first_line: str) -> bool:
    line = first_line.strip()
    if _EXEMPT_MSG.match(line):
        return False
    return bool(_GENERIC_MSG.match(line)) or len(line) < MIN_MESSAGE_LEN


def sweep_verdict(staged: list[str], sessions: int) -> str | None:
    """A reason string when the staged set looks like a parallel-session sweep."""
    if sessions < 2:
        return None
    top_dirs = {p.split("/", 1)[0] for p in staged}
    if len(staged) >= SWEEP_FILE_FLOOR:
        return f"{len(staged)} files staged (floor {SWEEP_FILE_FLOOR})"
    if len(top_dirs) >= SWEEP_DIR_FLOOR:
        return f"{len(top_dirs)} top-level directories staged (floor {SWEEP_DIR_FLOOR})"
    return None


def _in_replay_state() -> bool:
    """Merge/cherry-pick replays legitimately stage wide sets -- exempt them."""
    for ref in ("MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD"):
        if (
            subprocess.run(
                ["git", "rev-parse", "-q", "--verify", ref],
                capture_output=True,
                check=False,
            ).returncode
            == 0
        ):
            return True
    return False


def _run_rules(hook: str, rules: Sequence[tuple[str, Callable[[], int]]]) -> int:
    """The worst result of `rules`, each run in turn.

    A rule that raises fails open, the policy for an internal error (see the module docstring): it prints
    the error and counts as passing. The other rules still run, and a finding they make still blocks."""
    worst = 0
    for name, rule in rules:
        try:
            worst = max(worst, rule())
        except Exception as exc:  # noqa: BLE001 -- fail open for this rule only, never lock commits
            print(
                f"{hook}: the {name} rule errored ({exc!r}); it allows the commit, the other rules still decide.",
                file=sys.stderr,
            )
    return worst


def check_pre_commit() -> int:
    if _in_replay_state():
        return 0
    return _run_rules("pre-commit", (("sweep", check_sweep), ("mojibake", check_mojibake)))


def check_sweep() -> int:
    if os.environ.get("DAIL_ALLOW_SWEEP") == "1":
        return 0
    staged = [p for p in _run(["git", "diff", "--cached", "--name-only"]).splitlines() if p]
    reason = sweep_verdict(staged, agent_session_count())
    if reason is None:
        return 0
    print(
        f"pre-commit: BLOCKED as a presumptive parallel-session sweep: {reason}, "
        "with 2+ agent sessions sharing this working tree.\n"
        "Another session's in-flight work may be in your staged set. Staged:",
        file=sys.stderr,
    )
    for p in staged[:15]:
        print(f"  {p}", file=sys.stderr)
    if len(staged) > 15:
        print(f"  ... and {len(staged) - 15} more", file=sys.stderr)
    print(
        "Stage explicit paths you actually edited, or if this wide commit is "
        "deliberate: DAIL_ALLOW_SWEEP=1 git commit ...",
        file=sys.stderr,
    )
    return 1


# Assertion changes (added 2026-11-19). A staged diff that removes or rewrites an `assert` line in an existing test
# is how a change gets made to pass: on 2026-11-17 an existing assertion was inverted and passed two reviews. Such a
# commit must name each test in an `Assertion-Change: <test>: <why>` line. Only the first line of an assert is seen;
# a line moved within one file, or within a renamed file, nets out.
ASSERTION_TRAILER = "Assertion-Change:"
_ASSERT_LINE = re.compile(r"\s*(assert\b|self\.assert\w*\()")  # pytest asserts and unittest assert methods
_TEST_PATHSPECS = (":(glob)**/test_*.py", ":(glob)test/**/*.py")


def removed_assertions(diff: str) -> list[str]:
    """`path: assert ...` for each assert line a unified diff removes from an existing file, net of re-added lines."""
    removed: dict[str, Counter] = {}
    added: dict[str, Counter] = {}
    path, in_hunk = "", False
    for line in diff.splitlines():
        if line.startswith("diff --git "):
            path, in_hunk = "", False
        elif not in_hunk and line.startswith("--- "):
            path = line[6:].rstrip("\t") if line.startswith("--- a/") else ""
        elif line.startswith("@@"):
            in_hunk = True
        elif in_hunk and path and line[:1] in ("-", "+") and _ASSERT_LINE.match(line[1:]):
            side = removed if line[0] == "-" else added
            side.setdefault(path, Counter())[line[1:].strip()] += 1
    return [
        f"{name}: {text}"
        for name, lines in sorted(removed.items())
        for text in sorted((lines - added.get(name, Counter())).elements())
    ]


def check_assertion_changes(message_lines: list[str]) -> int:
    if _in_replay_state() or any(ln.startswith(ASSERTION_TRAILER) for ln in message_lines):
        return 0
    done = subprocess.run(
        # core.quotepath=false: git would otherwise quote a non-ASCII path and the header would not parse.
        [
            "git",
            "-c",
            "core.quotepath=false",
            "diff",
            "--cached",
            "-U0",
            "--no-color",
            "--no-ext-diff",
            "--diff-filter=MDR",
            "--",
            *_TEST_PATHSPECS,
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if done.returncode:
        # An unreadable diff is not an empty one: passing here would let any removal through.
        print(
            "commit-msg: BLOCKED -- git could not read the staged diff, so a removed test assertion cannot be "
            f"ruled out: {(done.stderr or '').strip()[:200] or f'exit {done.returncode}'}\n"
            "Fix the git error and commit again.",
            file=sys.stderr,
        )
        return 1
    dropped = removed_assertions(done.stdout)
    if not dropped:
        return 0
    print(
        "commit-msg: BLOCKED -- this commit removes or rewrites existing test assertions:\n  "
        + "\n  ".join(dropped[:10])
        + ("\n  ..." if len(dropped) > 10 else "")
        + "\nAn assertion is never weakened to make a change pass. If the change is deliberate, add one line per "
        f"test to the message: {ASSERTION_TRAILER} <test>: <why the old assertion was wrong> "
        f"({TEST_ESCAPE_TRAILER} covers an added skip, not a removed assertion)",
        file=sys.stderr,
    )
    return 1


def _staged_diff(*args: str) -> tuple[str, str | None]:
    """(stdout, None) for a staged `git diff`, or ("", reason) when git could not read it."""
    done = subprocess.run(
        # core.quotepath=false: git would otherwise quote a non-ASCII path and the header would not parse.
        ["git", "-c", "core.quotepath=false", "diff", "--cached", "--no-color", "--no-ext-diff", *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="surrogateescape",  # keep invalid bytes visible (U+DC80-U+DCFF) for the mojibake rule
        check=False,
    )
    if done.returncode:
        return "", (done.stderr or "").strip()[:200] or f"exit {done.returncode}"
    return done.stdout, None


def _unreadable(hook: str, reason: str, what: str) -> int:
    # An unreadable diff is not an empty one: passing here would let any violation through.
    print(
        f"{hook}: BLOCKED -- git could not read the staged diff, so {what} cannot be ruled out: {reason}\n"
        "Fix the git error and commit again.",
        file=sys.stderr,
    )
    return 1


_HUNK = re.compile(r"@@ -\d+(?:,\d+)? \+(\d+)")


def _added_lines(diff: str) -> list[tuple[str, int, str, Counter]]:
    """(new path, line, text, removed-lines Counter of its file) for each `+` line of a -U0 unified diff."""
    out: list[tuple[str, int, str, Counter]] = []
    path, lineno, in_hunk, removed = "", 0, False, Counter()
    for line in diff.splitlines():
        if line.startswith("diff --git "):
            path, in_hunk, removed = "", False, Counter()
        elif not in_hunk and line.startswith("+++ "):
            path = line[6:].rstrip("\t") if line.startswith("+++ b/") else ""
        elif line.startswith("@@"):
            m = _HUNK.match(line)
            lineno, in_hunk = (int(m.group(1)) if m else 0), True
        elif in_hunk and path and line.startswith("-"):
            removed[line[1:].strip()] += 1
        elif in_hunk and path and line.startswith("+"):
            out.append((path, lineno, line[1:], removed))
            lineno += 1
    return out


# Subject length (added 2026-12-10, owner rule ~/.claude/rules/working-style.md L24).
MAX_SUBJECT_LEN = 72
# The routine data refresh commits with the subject tools/publish_data.py `_build_message()` writes,
# `data refresh <date> - votes->2026-12-09, ..., statutory_instruments->2026-09-04 [auto]` (an em dash, not a
# hyphen), which runs past 72 characters (126 on 2026-12-10). No person writes it and it is not edited, so
# exactly that generated shape is exempt: anchored at both ends, the date, then `key->value` items only.
# A hand-written subject that merely ends in [auto] still has to fit.
_GENERATED_REFRESH_SUBJECT = re.compile(
    rf"^data refresh \d{{4}}-\d{{2}}-\d{{2}}(?: {chr(0x2014)} [a-z_]+->[^,\s]+(?:, [a-z_]+->[^,\s]+)*)? \[auto\]$"
)
# `git commit --fixup=amend:<commit>` writes `amend! <the subject it amends>`, which passes 72 characters when
# that subject was near the limit. Only this rule exempts it, and only with text after the prefix: the
# generic-message rule still reads `amend! changes`, as it did before 2026-12-10.
_AMEND_SUBJECT = re.compile(r"^amend! \S")


def subject_too_long(first_line: str) -> bool:
    line = first_line.strip()
    exempt = _EXEMPT_MSG.match(line) or _AMEND_SUBJECT.match(line) or _GENERATED_REFRESH_SUBJECT.match(line)
    return not exempt and len(line) > MAX_SUBJECT_LEN


def check_subject_length(msg_file: str, first: str) -> int:
    # A replayed message was written under the rules of its day, before this rule existed.
    if os.environ.get("DAIL_ALLOW_LONG_SUBJECT") == "1" or not subject_too_long(first) or _in_replay_state():
        return 0
    print(
        f"commit-msg: BLOCKED -- {msg_file}:1: the first line is {len(first.strip())} characters, over the "
        f"{MAX_SUBJECT_LEN} limit. Cut it to one line of at most {MAX_SUBJECT_LEN} characters that says what "
        "changed and move the detail into the body, or for a deliberate exception: "
        "DAIL_ALLOW_LONG_SUBJECT=1 git commit ...",
        file=sys.stderr,
    )
    return 1


# Test escapes (added 2026-12-10, .claude/rules/tests.md L16). Skipping a test, marking it xfail or widening an
# `except` turns a red test green without fixing anything, so it carries its own trailer. It is not the
# assertion trailer: one Assertion-Change line must not also license a skip, nor a Test-Escape line a removal.
TEST_ESCAPE_TRAILER = "Test-Escape:"
# A broad except whose handler raises within this many added lines of its hunk re-raises or fails the test.
RERAISE_WINDOW = 3
_EXCEPT_LINE = re.compile(r"\s*except\b")
_RAISE_LINE = re.compile(r"\s*raise\b")
_TEST_ESCAPE = re.compile(
    r"\bpytest\.(?:mark\.)?(?:skip|skipif|xfail|importorskip)\b"  # markers, pytest.skip(), pytest.xfail()
    r"|(?<![\w.])mark\.(?:skip|skipif|xfail)\b"  # `from pytest import mark`
    r"|\bunittest\.(?:skip\w*|expectedFailure)\b|^\s*@(?:skip|skipIf|skipUnless|expectedFailure)\b|\.skipTest\("
    r"|\braise\s+(?:[\w.]+\.)?SkipTest\b"  # raise unittest.SkipTest(...), raise SkipTest(...)
    r"|^\s*except\s*:"  # bare except
    r"|^\s*except\s*\*?\s*\(?[^:#]*\b(?:Exception|BaseException)\b"  # broad except, alone or in a tuple
    r"|\bsuppress\s*\([^)#]*\b(?:Exception|BaseException)\b"  # contextlib.suppress(Exception) swallows like one
)


# One-line string literals are blanked before matching, so a test of a test (a fixture source string holding
# "@pytest.mark.xfail") is not read as a marker; `pytest.skip("why")` still matches as `pytest.skip("")`.
_STRING_LITERAL = re.compile(r""""(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'""")


def _new_files(diff: str) -> set[str]:
    """Paths a unified diff creates (its old side is /dev/null)."""
    created: set[str] = set()
    from_nothing, in_hunk = False, False
    for line in diff.splitlines():
        if line.startswith("diff --git "):
            from_nothing, in_hunk = False, False
        elif line.startswith("@@"):
            in_hunk = True
        elif not in_hunk and line.startswith("--- "):
            from_nothing = line == "--- /dev/null"
        elif not in_hunk and line.startswith("+++ b/") and from_nothing:
            created.add(line[6:].rstrip("\t"))
    return created


def _indent(text: str) -> int:
    return len(text) - len(text.lstrip())


def _handler_reraises(added: list[tuple[str, int, str, Counter]], index: int) -> bool:
    """True when the `except` line at added[index] has a `raise` inside its handler within the next
    RERAISE_WINDOW added lines of the same hunk: it re-raises or fails the test, so it hides nothing. In a
    -U0 diff two added lines are in one hunk exactly when they are consecutive lines of the same file."""
    path, lineno, text, _removed = added[index]
    for offset, (other, number, line, _r) in enumerate(added[index + 1 : index + 1 + RERAISE_WINDOW], 1):
        if other != path or number != lineno + offset or (line.strip() and _indent(line) <= _indent(text)):
            return False  # another hunk, or the handler ended
        if _RAISE_LINE.match(line):
            return True
    return False


def _test_escape_hits(diff: str) -> list[tuple[str, int, str]]:
    """(path, line, text) for each skip/xfail or bare/broad except a -U0 diff adds to an EXISTING test file.

    The rule is about weakening a test that already ran. A new test file arrives with its importorskip and
    platform skipif lines, which skip nothing that passed before: replayed over 300 commits, every one of the
    23 commits the rule would have blocked was that shape. Moved lines net out, and an except whose handler
    re-raises is not an escape."""
    found = []
    created = _new_files(diff)
    added = _added_lines(diff)
    for index, (path, lineno, text, removed) in enumerate(added):
        stripped = text.strip()
        if path in created or stripped.startswith("#") or not _TEST_ESCAPE.search(_STRING_LITERAL.sub('""', text)):
            continue
        if removed[stripped]:  # moved within its file, not added
            removed[stripped] -= 1
            continue
        if not (_EXCEPT_LINE.match(text) and _handler_reraises(added, index)):
            found.append((path, lineno, stripped))
    return found


def added_test_escapes(diff: str) -> list[str]:
    """`path:line: text` for each hit of _test_escape_hits."""
    return [f"{path}:{lineno}: {text}" for path, lineno, text in _test_escape_hits(diff)]


def trailer_texts(message_lines: list[str], key: str) -> list[str]:
    """The text after `key` on each message line that starts with it. A line with only the key is left out."""
    return [text for line in message_lines if line.startswith(key) and (text := line[len(key) :].strip())]


def _mentions(text: str, name: str) -> bool:
    """Whether `text` holds `name` as a whole word. A path also counts when the text gives only its file name.

    The match may not follow a path character, nor run on into one or into a further extension, so
    `test_x.py.orig` does not name `test_x.py`; a full stop that ends the sentence still counts."""
    words = {name, name.rsplit("/", 1)[-1]}
    return any(re.search(rf"(?<![\w./\\-]){re.escape(word)}(?![\w/\\-]|\.\w)", text) for word in words)


def unnamed(names: list[str], texts: list[str]) -> list[str]:
    """The names, sorted and without repeats, that no trailer text mentions."""
    return sorted({name for name in names if not any(_mentions(text, name) for text in texts)})


def _missing_line(key: str, missing: list[str]) -> str:
    return f"\nNo {key} line names: {', '.join(missing)}"


def check_test_escapes(message_lines: list[str]) -> int:
    if _in_replay_state():
        return 0
    # M and R only: an added or copied test file is new, and the rule guards tests that already ran.
    diff, err = _staged_diff("-U0", "--diff-filter=MR", "--", *_TEST_PATHSPECS)
    if err:
        return _unreadable("commit-msg", err, "an added test skip or broad except")
    hits = _test_escape_hits(diff)
    missing = unnamed([path for path, _line, _text in hits], trailer_texts(message_lines, TEST_ESCAPE_TRAILER))
    if not missing:
        return 0
    added = [f"{path}:{lineno}: {text}" for path, lineno, text in hits]
    print(
        "commit-msg: BLOCKED -- this commit adds a skip, xfail or bare/broad except to tests:\n  "
        + "\n  ".join(added[:10])
        + ("\n  ..." if len(added) > 10 else "")
        + _missing_line(TEST_ESCAPE_TRAILER, missing)
        + "\nA test is never skipped or its except widened to get green: fix the code, or record the expected "
        "failure with a reason and an owner in test/expected_failures.yaml. If the skip is deliberate (a platform "
        f"or optional-dependency skip), name each file in a line of the message: {TEST_ESCAPE_TRAILER} "
        f"<file>[::<test>]: <reason> ({ASSERTION_TRAILER} covers a removed assertion, not an added skip)",
        file=sys.stderr,
    )
    return 1


# Recorded baselines (added 2026-12-10, working-style.md L17, .claude/rules/tests.md L19). A baseline is the
# file a gate compares the tree against, so editing it is how a failing gate gets made to pass. Each file here
# is rewritten by a deliberate flag (`--update-baseline`, `--write-baseline`, `--writebaseline`) or by hand,
# with one exception: a plain basedpyright run (the `type` task, part of `dev.py check`) rewrites
# .basedpyright/baseline.json whenever the error count goes DOWN. So that file is SHRINK_ONLY_BASELINES: a
# change that only removes entries needs no trailer, one that adds or alters an entry does. None is rewritten
# by a routine refresh (tools/publish_data.py commits only its PUBLISH_PATHS). Routine pipeline snapshots
# (data/_meta/*_coverage.json, gold_quality.json, *_regressions.json, freshness.json, backup_manifest.tsv)
# are deliberately absent. Value = the check that reads it.
BASELINE_TRAILER = "Baseline-Change:"
_FILE_CHANGED = "recorded baseline file changed"
BASELINE_DIR = "tools/baselines/"  # every file under it is a baseline, including one added later
RECORDED_BASELINE_FILES: dict[str, str] = {
    ".basedpyright/baseline.json": "basedpyright, its default baselineFile (the `type` task)",
    "data/_meta/output_baseline.json": "tools/check_output_regressions.py",
    "data/_meta/gold_quality_baseline.json": "tools/check_gold_quality.py",
    "data/_meta/extraction_quality_baseline.json": "tools/check_extraction_quality.py",
    "test/expected_failures.yaml": "tools/check_expected_failures.py, test/conftest.py",
    "tools/baselines/api_parity_baseline.txt": "tools/migration/check_api_parity.py",
    "tools/baselines/markup_inline_baseline.json": "tools/migration/scan_framework_coupling.py",
    "tools/baselines/source_fidelity_baseline.json": "tools/audit_source_fidelity.py",
    "tools/baselines/unstyled_classes_baseline.txt": "tools/migration/extract_class_contract.py",
}
SHRINK_ONLY_BASELINES = frozenset({".basedpyright/baseline.json"})
# In-code baselines: a module-level `BASELINE` / `BASELINE_*` (or `_BASELINE_*`) bound to a literal
# collection or number anywhere, plus these ratchets, allowlists, reviewed-exception sets and budgets whose
# name does not say baseline (any value counts for a registered name).
_BASELINE_CONST = re.compile(r"^_?BASELINE(?:_[A-Z0-9_]+)?$")
KNOWN_RATCHETS: dict[str, frozenset[str]] = {
    "tools/check_imports_execute.py": frozenset({"KNOWN_UNIMPORTABLE"}),
    "test/contracts/test_la_publisher_naming.py": frozenset({"KNOWN_LA_NAME_DRIFT"}),
    "test/sql_views/test_views_misc.py": frozenset({"_KNOWN_UNPREFIXED_VIEWS"}),
    "test/tools/test_runtime_manifest.py": frozenset({"KNOWN_SHIP_GAPS"}),
    "tools/check_commit_hygiene.py": frozenset(
        {
            "COUNT_BASELINES",  # a name added there may then drop its counts without a trailer
            "KNOWN_RATCHETS",
            "MAX_SUBJECT_LEN",
            "MOJIBAKE_EXEMPT",
            "MOJIBAKE_OUT_OF_SCOPE",
            "MOJIBAKE_SUFFIXES",  # scope: a dropped suffix stops the mojibake scan for that file type
            "RECORDED_BASELINE_FILES",
            "RERAISE_WINDOW",
            "SHRINK_ONLY_BASELINES",
            "_TEST_PATHSPECS",  # scope: a dropped pathspec takes those test files out of rule 4 and the assert rule
        }
    ),
    "test/_bare_run_guard.py": frozenset(
        # scope: an added flag or variable, or a dropped false value of CI, lets a bare pytest run through
        {"EXEMPT_FLAGS", "_CI_FALSE_VALUES", "_PASS_ENV"}
    ),
    "tools/check_agent_text.py": frozenset(
        {
            "ADAPTERS",
            "AGENT_FACING",  # scope: a dropped folder leaves T4
            "DEV_LIST_ALIASES",
            "NESTED_MAX_WORDS",
            "OVERSIZE_BASELINE",
            "PATH_EXTENSIONS",  # scope: a dropped extension stops T3 reading those words as paths
            "PRIVATE_ROOTS",
            "PRIVATE_TASK_NAMES",
            "ROOT_MAX_WORDS",
            "SHARED_BLOCK_WORDS",
        }
    ),
    # _SKIP_DIRS is scope: a folder added there leaves every AST rule's scan. SANDBOX_BOUNDARY_SKIP and
    # _BOUNDARY_SKIP_NAMES are the same for R21's repository scan.
    "tools/check_conventions.py": frozenset(
        {
            "EXTRACTOR_TEST_ALIASES",
            "JS_COMPONENT_MODULES",
            "SANDBOX_BOUNDARY_SKIP",
            "_BOUNDARY_SKIP_NAMES",
            "_SKIP_DIRS",
        }
    ),
    "test/tools/test_no_bulk_test_fixtures.py": frozenset({"PARQUET_ALLOWLIST", "SIZE_ALLOWLIST", "SIZE_CAP_BYTES"}),
    "test/tools/test_check_no_private_ip.py": frozenset({"REVIEWED_ALLOWLIST_EXCEPTIONS"}),
}
# Per-file count baselines: each maps a file to a number it may not exceed (offences, words or bytes), so a
# lower number or a dropped file only tightens the check. Such a change needs no trailer. Every other
# constant keeps demanding one for any changed value, because the code cannot tell which way it moved: a
# number can be a ceiling or a floor.
COUNT_BASELINES: dict[str, frozenset[str]] = {
    "test/tools/test_no_bulk_test_fixtures.py": frozenset({"SIZE_ALLOWLIST"}),
    "test/tools/test_ps1_ascii.py": frozenset({"BASELINE"}),
    "tools/check_agent_text.py": frozenset({"OVERSIZE_BASELINE"}),
    "tools/check_conventions.py": frozenset(
        {"BASELINE_FUZZY_NAME_MATCH", "BASELINE_INLINE_STYLE", "BASELINE_PANDAS_CALLS_IN_CORE"}
    ),
}
_COLLECTION_CALLS = {"set", "frozenset", "dict", "list", "tuple"}


def is_baseline_file(path: str) -> bool:
    return path in RECORDED_BASELINE_FILES or path.startswith(BASELINE_DIR)


def _shape(value: object) -> object:
    """A field's value with each child node written as a marker; a list keeps its length and its None slots.

    An int that is not a bool is written in hex, which has no digit limit, so a huge int literal can be written."""
    if isinstance(value, ast.AST):
        return "<node>"
    if isinstance(value, list):
        return [_shape(item) for item in value]
    if isinstance(value, int) and not isinstance(value, bool):
        return ("int", hex(value))
    return value


def _dump(node: ast.AST) -> str:
    """ast.dump, or a flat walk of the same tree when ast.dump cannot write it.

    ast.dump raises RecursionError on a tree too deep to recurse, and ValueError on an int literal of more than
    4,300 decimal digits (written in hex, such a literal parses). The walk is breadth-first and gives each node its
    type and every field, a child node written as a marker, so it keeps the tree's whole shape: `{**A, "k": B}`
    and `{"k": A, **B}` stay different. A change to such a statement must still show as a change: an error here
    would make the whole baseline rule fail open and let a raised baseline through."""
    try:
        return ast.dump(node)
    except (RecursionError, ValueError):
        return "\n".join(
            f"{type(child).__name__}{[(name, _shape(value)) for name, value in ast.iter_fields(child)]!r}"
            for child in ast.walk(node)
        )


def _is_collection(node: ast.expr) -> bool:
    if isinstance(node, ast.Set | ast.Dict | ast.List | ast.Tuple):
        return True
    return isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in _COLLECTION_CALLS


def _is_number(node: ast.expr) -> bool:
    """A numeric literal such as a ceiling (`BASELINE_MAX = 42`); a str is a path or a label, not a ratchet."""
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub | ast.UAdd):
        node = node.operand
    return isinstance(node, ast.Constant) and type(node.value) in (int, float)


def _literal_collection(node: ast.expr) -> ast.expr | None:
    """The literal set, list, tuple or dict a value spells, through `set()` / `frozenset({...})` style calls."""
    if isinstance(node, ast.Set | ast.Dict | ast.List | ast.Tuple):
        return node
    if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in _COLLECTION_CALLS):
        return None
    if node.keywords or len(node.args) > 1:
        return None
    if not node.args:
        return ast.Tuple(elts=[], ctx=ast.Load())  # set(), dict(): no entries
    return node.args[0] if isinstance(node.args[0], ast.Set | ast.Dict | ast.List | ast.Tuple) else None


def _dict_entries(node: ast.Dict) -> Counter | None:
    """A dict's keys, plus one entry per key and value; a value that spells a literal set, list or tuple, through
    a `set()` / `frozenset({...})` style call too, gives one entry per member, so dropping one file from a rule's
    grandfathered set is a lost entry, and so is dropping its last file to leave `set()`."""
    out: Counter = Counter()
    for key, value in zip(node.keys, node.values, strict=True):
        if key is None:
            return None  # a ** spread is not a literal
        out[("key", _dump(key))] += 1
        literal = _literal_collection(value)
        members = literal.elts if isinstance(literal, ast.Set | ast.List | ast.Tuple) else [value]
        out.update((_dump(key), _dump(member)) for member in members)
    return out


def _entries(node: ast.expr) -> Counter | None:
    """Each entry of a literal collection as a countable key, or None when the value is not one."""
    literal = _literal_collection(node)
    if isinstance(literal, ast.Dict):
        return _dict_entries(literal)
    if isinstance(literal, ast.Set | ast.List | ast.Tuple):
        return Counter(_dump(elt) for elt in literal.elts)
    return None


def _counts(node: ast.expr) -> dict[str, int] | None:
    """{file: number} for a literal dict of string keys and int values, else None. An empty call counts as {}."""
    literal = _literal_collection(node)
    if isinstance(literal, ast.Tuple) and not literal.elts:
        return {}
    if not isinstance(literal, ast.Dict):
        return None
    counts: dict[str, int] = {}
    for key, value in zip(literal.keys, literal.values, strict=True):
        if not (isinstance(key, ast.Constant) and isinstance(key.value, str)):
            return None
        if not (isinstance(value, ast.Constant) and type(value.value) is int):
            return None
        counts[key.value] = value.value
    return counts


@dataclass(frozen=True)
class _Constant:
    dump: str  # ast dump of the value, layout and comments excluded
    line: int
    entries: Counter | None  # see _entries
    counts: dict[str, int] | None  # see _counts
    # ast dumps, sorted, of every other module-level statement that rebinds, stores into, aug-assigns or deletes
    # the name, or calls a method on it that is not read-only (see _touched_name)
    others: tuple[str, ...] = ()


# The fields of a block statement that hold its inner statements. A module-level if/for/while/with/try/match
# is read statement by statement; a def or class body is not entered.
_BLOCK_FIELDS = ("body", "orelse", "finalbody", "handlers", "cases")
_NEW_SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


def _module_units(nodes: Iterable[ast.AST]) -> Iterator[ast.AST]:
    """Each module-level statement in source order. A block statement gives its header (a copy with its
    blocks emptied) and then each statement inside its blocks; a def or class gives its header only."""
    for node in nodes:
        fields = dict(ast.iter_fields(node))
        blocks = [field for field in _BLOCK_FIELDS if field in fields]
        if not blocks:
            yield node
            continue
        yield type(node)(**{field: ([] if field in blocks else value) for field, value in fields.items()})
        if not isinstance(node, _NEW_SCOPES):
            yield from _module_units(child for field in blocks for child in fields[field])


# Methods that only read their receiver: a module-level call to one of these is not a change to it, so
# `X.items()` in a parametrize decorator or `X.get(k)` leaves a baseline's free shrink alone.
_READ_ONLY_METHODS = frozenset(
    {
        "copy",
        "count",
        "difference",
        "get",
        "index",
        "intersection",
        "isdisjoint",
        "issubset",
        "issuperset",
        "items",
        "keys",
        "symmetric_difference",
        "union",
        "values",
    }
)


def _root_name(node: ast.AST) -> str | None:
    """`X` for `X`, `X.a`, `X[k]`, `X.a[k].b` or `X.get(k).b`; None when the chain does not start at a plain
    name. A method call in the chain is walked through, so `X.get(k).append(v)` still reaches X."""
    while True:
        if isinstance(node, ast.Attribute | ast.Subscript):
            node = node.value
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            node = node.func.value
        else:
            return node.id if isinstance(node, ast.Name) else None


def _bound_name(node: ast.AST) -> str | None:
    """The name an import alias, an `except ... as`, a match capture or a def/class header binds, else None."""
    if isinstance(node, ast.alias):
        return node.asname or node.name.split(".", 1)[0]
    if isinstance(node, ast.MatchMapping):
        return node.rest
    if isinstance(node, ast.ExceptHandler | ast.MatchAs | ast.MatchStar | ast.FunctionDef | ast.ClassDef):
        return node.name
    return node.name if isinstance(node, ast.AsyncFunctionDef) else None


def _touched_name(node: ast.AST) -> str | None:
    """The name one AST node rebinds, deletes, stores into through a subscript or attribute, or calls a method
    on that is not in _READ_ONLY_METHODS, else None. A read (`X[k]`, `X.get(k)`, `sorted(X)`) touches nothing."""
    if isinstance(node, ast.Name):
        return node.id if isinstance(node.ctx, ast.Store | ast.Del) else None
    if isinstance(node, ast.Subscript | ast.Attribute):
        return _root_name(node.value) if isinstance(node.ctx, ast.Store | ast.Del) else None
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        return None if node.func.attr in _READ_ONLY_METHODS else _root_name(node.func.value)
    return _bound_name(node)


def _primary(unit: ast.AST, ratchets: frozenset[str]) -> list[tuple[str, ast.expr]]:
    """(name, value) for each baseline constant one statement binds with a plain `NAME = value`."""
    if isinstance(unit, ast.Assign):
        targets, value = unit.targets, unit.value
    elif isinstance(unit, ast.AnnAssign) and unit.value is not None:
        targets, value = [unit.target], unit.value
    else:
        return []
    return [
        (t.id, value)
        for t in targets
        if isinstance(t, ast.Name)
        and (t.id in ratchets or (_BASELINE_CONST.match(t.id) and (_is_collection(value) or _is_number(value))))
    ]


def _later_statements(units: list[ast.AST], firsts: dict[str, ast.AST]) -> dict[str, tuple[str, ...]]:
    """{name: sorted ast dumps} of every module-level statement besides a constant's first binding that touches
    it (see _touched_name), so `BASELINE_X |= {...}` or a rebinding inside an `if` is part of its value."""
    found: dict[str, list[str]] = {name: [] for name in firsts}
    for unit in units:
        touched = firsts.keys() & {_touched_name(node) for node in ast.walk(unit)}
        for name in sorted(touched):
            if firsts[name] is not unit:
                found[name].append(_dump(unit))
    return {name: tuple(sorted(dumps)) for name, dumps in found.items()}


def baseline_constants(
    path: str, source: str, ratchets: Mapping[str, frozenset[str]] | None = None
) -> dict[str, _Constant]:
    """{name: constant} for each module-level baseline constant in a Python source.

    A constant is its first plain binding at module level, a binding inside a module-level block included,
    plus every other module-level statement that changes it. `ratchets` defaults to KNOWN_RATCHETS."""
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return {}
    registered = (KNOWN_RATCHETS if ratchets is None else ratchets).get(path, frozenset())
    units = list(_module_units(tree.body))
    firsts: dict[str, ast.AST] = {}
    values: dict[str, ast.expr] = {}
    for unit in units:
        for name, value in _primary(unit, registered):
            if name not in firsts:
                firsts[name], values[name] = unit, value
    others = _later_statements(units, firsts)
    return {
        name: _Constant(_dump(value), getattr(firsts[name], "lineno", 1), _entries(value), _counts(value), others[name])
        for name, value in values.items()
    }


def _lowers_counts(before: dict[str, int] | None, after: dict[str, int] | None) -> bool:
    """True when every file in `after` was in `before` with a number at least as high."""
    if before is None or after is None:
        return False
    return all(file in before and number <= before[file] for file, number in after.items())


def _only_tightens(
    path: str,
    name: str,
    before: _Constant | None,
    after: _Constant | None,
    counts: Mapping[str, frozenset[str]] | None = None,
) -> bool:
    """True for a change that can only make its check stricter, so it needs no trailer.

    A BASELINE_* collection that only loses entries qualifies: a ratchet-down, which the convention checker
    itself asks for. A COUNT_BASELINES constant (or one `counts` lists) that only drops files or lowers numbers
    qualifies too. Any other constant, a number, a value that is not a literal, or a constant that any other
    module-level statement changes on either side never qualifies, because its direction is unknown."""
    if before is None or after is None or before.others or after.others:
        return False
    count_names = (COUNT_BASELINES if counts is None else counts).get(path, frozenset())
    if name in count_names and _lowers_counts(before.counts, after.counts):
        return True
    if not _BASELINE_CONST.match(name) or before.entries is None or after.entries is None:
        return False
    return not (after.entries - before.entries)


@dataclass(frozen=True)
class Registry:
    """The registries a staged change is judged by (see judging_registry)."""

    ratchets: Mapping[str, frozenset[str]]
    counts: Mapping[str, frozenset[str]]


def changed_baseline_constants(
    path: str, old: str, new: str, old_path: str | None = None, registry: Registry | None = None
) -> list[str]:
    """`path:line: NAME` for each baseline constant whose value differs between two versions of a file, except
    a change that only tightens (see _only_tightens). `old_path` is the file's name before a rename; `registry`
    defaults to this file's KNOWN_RATCHETS and COUNT_BASELINES."""
    rules = registry or Registry(KNOWN_RATCHETS, COUNT_BASELINES)
    before = baseline_constants(old_path or path, old, rules.ratchets)
    after = baseline_constants(path, new, rules.ratchets)
    found = []
    for name in sorted(before.keys() | after.keys()):
        was, now = before.get(name), after.get(name)
        unchanged = was is not None and now is not None and (was.dump, was.others) == (now.dump, now.others)
        if unchanged or _only_tightens(path, name, was, now, rules.counts):
            continue
        shown = now if now is not None else was
        found.append(f"{path}:{shown.line if shown is not None else 1}: {name}")
    return found


HYGIENE_FILE = "tools/check_commit_hygiene.py"


def _set_literal(node: ast.expr) -> frozenset[str]:
    """A `frozenset({...})` / `set({...})` call or a set literal, read with ast.literal_eval."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in {"frozenset", "set"}:
        if node.keywords or len(node.args) > 1:
            raise ValueError("not a literal set")
        return frozenset(ast.literal_eval(node.args[0])) if node.args else frozenset()
    return frozenset(ast.literal_eval(node))


def registry_constant(source: str, name: str) -> dict[str, frozenset[str]] | None:
    """{path: names} for a module-level `name = {path: frozenset({...}), ...}` in `source`, or None when the
    source does not parse or holds no such literal."""
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return None
    for unit in _module_units(tree.body):
        for bound, value in _primary(unit, frozenset({name})):
            if bound != name or not isinstance(value, ast.Dict) or None in value.keys:
                continue
            try:
                return {
                    ast.literal_eval(k): _set_literal(v)
                    for k, v in zip(value.keys, value.values, strict=True)
                    if k is not None  # never None here (checked above); states it for the type checker
                }
            except (ValueError, TypeError, SyntaxError):
                return None
    return None


def judging_registry() -> Registry:
    """KNOWN_RATCHETS joined with its copy in HEAD, and COUNT_BASELINES cut to the names both copies list.

    One commit could otherwise drop a name from the working-tree registry and loosen that constant with no
    trailer. A name stays a ratchet while either copy lists it, and gets the count-baseline exemption only
    while both do. When HEAD has no such file or constant, the working-tree copy alone decides."""
    head = _show(f"HEAD:{HYGIENE_FILE}")
    head_ratchets = registry_constant(head, "KNOWN_RATCHETS") if head else None
    head_counts = registry_constant(head, "COUNT_BASELINES") if head else None
    ratchets = dict(KNOWN_RATCHETS)
    for path, names in (head_ratchets or {}).items():
        ratchets[path] = ratchets.get(path, frozenset()) | names
    counts = dict(COUNT_BASELINES)
    if head_counts is not None:
        counts = {path: names & head_counts.get(path, frozenset()) for path, names in counts.items()}
    return Registry(ratchets, counts)


def _first_changed_lines(diff: str) -> dict[str, int]:
    """{path: first changed line} from a -U0 diff (line 1 for a deletion)."""
    first: dict[str, int] = {}
    path = ""
    for line in diff.splitlines():
        if line.startswith("diff --git "):
            path = line.split(" b/", 1)[-1]
        elif line.startswith("@@") and path and path not in first:
            m = _HUNK.match(line)
            first[path] = max(int(m.group(1)) if m else 1, 1)
    return first


def _show(spec: str) -> str:
    done = subprocess.run(
        ["git", "show", spec], capture_output=True, text=True, encoding="utf-8", errors="replace", check=False
    )
    return done.stdout if done.returncode == 0 else ""


def _baseline_entries(text: str) -> Counter | None:
    """Each {file: [entry, ...]} entry of a basedpyright baseline as a countable key, or None when unparseable."""
    try:
        files = json.loads(text).get("files")
        return Counter(
            (path, json.dumps(entry, sort_keys=True)) for path, entries in files.items() for entry in entries
        )
    except (ValueError, AttributeError, TypeError):
        return None


def only_removes_entries(old: str, new: str) -> bool:
    """True when every entry of the new baseline was already in the old one: errors fixed, none accepted."""
    before, after = _baseline_entries(old), _baseline_entries(new)
    return before is not None and after is not None and not (after - before)


def _status_rows(status: str) -> list[tuple[str, str, str]]:
    """(kind letter, old path, new path) per `--name-status` row."""
    rows = []
    for row in status.splitlines():
        parts = row.split("\t")
        if len(parts) >= 2:
            rows.append((parts[0][:1], parts[1], parts[-1]))
    return rows


def _baseline_file_moved(kind: str, old: str, new: str) -> bool:
    if not (is_baseline_file(new) or is_baseline_file(old)):
        return False
    if kind == "M" and new in SHRINK_ONLY_BASELINES:
        return not only_removes_entries(_show(f"HEAD:{old}"), _show(f":{new}"))
    return True


def _changed_constants(kind: str, old: str, new: str, registry: Registry) -> list[str]:
    # Only a file that existed before (M, R) can move a constant; a constant in an added file is not a change.
    if kind not in ("M", "R") or not new.endswith(".py"):
        return []
    staged, head = _show(f":{new}"), _show(f"HEAD:{old}")
    # Both sides: renaming or deleting a file's only BASELINE_* constant leaves no BASELINE in the staged text.
    if "BASELINE" not in staged and "BASELINE" not in head and not {old, new} & registry.ratchets.keys():
        return []
    return changed_baseline_constants(new, head, staged, old_path=old, registry=registry)


def staged_baseline_changes() -> tuple[list[str], str | None]:
    """(`path:line: what` for each staged baseline change, git error or None)."""
    status, err = _staged_diff("--name-status", "-M", "--diff-filter=ACMRD")
    if err:
        return [], err
    found: list[str] = []
    files: list[str] = []
    registry = judging_registry()
    for kind, old, new in _status_rows(status):
        if _baseline_file_moved(kind, old, new):
            files.append(new)
        found += _changed_constants(kind, old, new, registry)
    if files:
        diff, err = _staged_diff("-U0", "-M", "--", *files)
        if err:
            return [], err
        lines = _first_changed_lines(diff)
        found = [f"{p}:{lines.get(p, 1)}: {_FILE_CHANGED}" for p in files] + found
    return found, None


def baseline_change_name(item: str) -> str:
    """The name a Baseline-Change line must give for one staged_baseline_changes() item.

    A constant item (`path:line: NAME`) gives NAME; a file item gives its path."""
    head, what = item.rsplit(": ", 1)
    return head.rsplit(":", 1)[0] if what == _FILE_CHANGED else what


def check_baselines(message_lines: list[str]) -> int:
    if _in_replay_state():
        return 0
    found, err = staged_baseline_changes()
    if err:
        return _unreadable("commit-msg", err, "a changed recorded baseline")
    missing = unnamed([baseline_change_name(item) for item in found], trailer_texts(message_lines, BASELINE_TRAILER))
    if not missing:
        return 0
    print(
        "commit-msg: BLOCKED -- this commit changes a recorded baseline that a gate compares against:\n  "
        + "\n  ".join(found[:10])
        + ("\n  ..." if len(found) > 10 else "")
        + _missing_line(BASELINE_TRAILER, missing)
        + "\nA baseline is never moved to make a change pass: fix the code, or if the move is deliberate and "
        "backed by evidence, name each file or constant in a line of the message: "
        f"{BASELINE_TRAILER} <file or constant>: <the evidence, e.g. the query or run that shows the new value "
        "is right>",
        file=sys.stderr,
    )
    return 1


# Mojibake (added 2026-12-10, ~/.claude/rules/windows-shell-traps.md L19). A PowerShell 5.1 Get-Content |
# Set-Content round trip reads a BOM-less UTF-8 file as cp1252 and writes it back, so each non-ASCII
# character becomes two or three: e-acute (C3 A9) turns into U+00C3 U+00A9, an em dash into U+00E2 U+20AC
# U+201D. The pattern matches those pairs: a UTF-8 lead byte read as cp1252 followed by continuation bytes
# read as cp1252. Bytes that are not valid UTF-8 at all (an ANSI write) arrive as U+DC80-U+DCFF through
# surrogateescape. Data files are out of scope: upstream sources ship mojibake that the pipeline records.
_CP1252_CONT = "".join(bytes([b]).decode("cp1252", errors="ignore") or chr(b) for b in range(0x80, 0xC0))
# chr() and not escapes: this file must stay ASCII, and some editors decode a typed escape. The C1 range
# U+0080-U+009F is what a Latin-1 (not cp1252) read makes of continuation bytes 0x80-0x9F: an em dash
# becomes a-circumflex U+0080 U+0094, E-acute becomes A-tilde U+0089.
_CONT = f"[{re.escape(_CP1252_CONT)}{chr(0x80)}-{chr(0x9F)}]"
_MOJIBAKE = re.compile(
    f"[{chr(0xC2)}{chr(0xC3)}]{_CONT}"  # two-byte characters: Latin-1 letters, NBSP, pound sign
    f"|{chr(0xE2)}{_CONT}{{2}}"  # three-byte punctuation: dashes, curly quotes, euro sign
    f"|{chr(0xEF)}{chr(0xBB)}{chr(0xBF)}"  # a byte-order mark read as text
    f"|[{chr(0xDC80)}-{chr(0xDCFF)}]"  # bytes that are not valid UTF-8 (surrogateescape)
)
MOJIBAKE_SUFFIXES = (
    ".py", ".pyi", ".md", ".rst", ".txt", ".toml", ".cfg", ".ini", ".yml", ".yaml", ".json", ".sql",
    ".ps1", ".psm1", ".sh", ".cmd", ".bat", ".js", ".mjs", ".cjs", ".ts", ".tsx", ".css", ".html",
)  # fmt: skip
# Upstream text, not hand-edited files: pipeline data, and text extracted from source PDFs in their own codepage.
MOJIBAKE_OUT_OF_SCOPE = ("data/", "doc/source_pdfs/")
# Files that held mojibake on 2026-12-10, one by one, so only a new offender fails (a ratchet: delete a row once
# its file is clean). An added mojibake line in one of these passes.
MOJIBAKE_EXEMPT: frozenset[str] = frozenset(
    {
        "pipeline_sandbox/new_sources/research_ireland_grants.py",  # comment quotes the mojibake it repairs
        "shared/text_encoding.py",  # docstring quotes the mojibake it repairs
    }
)


def in_mojibake_scope(path: str) -> bool:
    return (
        path.endswith(MOJIBAKE_SUFFIXES) and not path.startswith(MOJIBAKE_OUT_OF_SCOPE) and path not in MOJIBAKE_EXEMPT
    )


def added_mojibake(diff: str) -> list[str]:
    """`path:line: snippet` for each added line of an in-scope file that holds mojibake or invalid UTF-8."""
    found = []
    for path, lineno, text, _removed in _added_lines(diff):
        m = _MOJIBAKE.search(text) if in_mojibake_scope(path) else None
        if m:
            snippet = text[max(m.start() - 20, 0) : m.end() + 20].strip()
            found.append(f"{path}:{lineno}: {snippet.encode('ascii', 'backslashreplace').decode()}")
    return found


def check_mojibake() -> int:
    if os.environ.get("DAIL_ALLOW_MOJIBAKE") == "1":
        return 0
    specs = [f":(glob)**/*{ext}" for ext in MOJIBAKE_SUFFIXES]
    diff, err = _staged_diff("-U0", "--diff-filter=ACMR", "--", *specs)
    if err:
        return _unreadable("pre-commit", err, "mojibake in an added line")
    found = added_mojibake(diff)
    if not found:
        return 0
    print(
        "pre-commit: BLOCKED -- added lines hold mojibake (UTF-8 text decoded with the wrong codepage and "
        "written back) or bytes that are not valid UTF-8:\n  "
        + "\n  ".join(found[:10])
        + ("\n  ..." if len(found) > 10 else "")
        + "\nRestore each character from the original and re-save the file as UTF-8 with an editor or the Edit "
        "tool, never PowerShell Get-Content | Set-Content; write a deliberate fixture as \\u escapes, or for a "
        "deliberate exception: DAIL_ALLOW_MOJIBAKE=1 git commit ...",
        file=sys.stderr,
    )
    return 1


def check_commit_msg(msg_file: str) -> int:
    # The generic-message rule runs during a merge, cherry-pick or revert too, as it always has. Each rule
    # added on 2026-12-10 skips a replayed message itself.
    with open(msg_file, encoding="utf-8", errors="replace") as fh:
        lines = [ln for ln in fh.read().splitlines() if not ln.startswith("#")]
    first = next((ln for ln in lines if ln.strip()), "")
    if os.environ.get("DAIL_ALLOW_LOOSE_MSG") != "1" and is_generic_message(first):
        print(
            f"commit-msg: BLOCKED -- {first.strip()!r} says nothing about the change. "
            "Mislabeled commits are what make parallel-session sweeps unrecoverable "
            "(three live incidents 2026-08-14). Say what the commit does, or for a "
            "deliberate exception: DAIL_ALLOW_LOOSE_MSG=1 git commit ...",
            file=sys.stderr,
        )
        return 1
    # Every rule runs, so one attempt reports every problem, and one rule's error does not hide another's finding.
    rules = (
        ("subject-length", lambda: check_subject_length(msg_file, first)),
        ("assertion", lambda: check_assertion_changes(lines)),
        ("test-escape", lambda: check_test_escapes(lines)),
        ("baseline", lambda: check_baselines(lines)),
    )
    return _run_rules("commit-msg", rules)


def _assertion_guard_selftest() -> list[str]:
    inverted = (
        "diff --git a/test/t.py b/test/t.py\n--- a/test/t.py\n+++ b/test/t.py\n@@ -3 +3 @@\n"
        "-    assert verdict() == 1\n+    assert verdict() == 0\n"
    )
    failures = []
    if removed_assertions(inverted) != ["test/t.py: assert verdict() == 1"]:
        failures.append("should flag an inverted assertion")
    if removed_assertions(inverted.replace("== 0", "== 1")):
        failures.append("should allow an assertion moved within its file")
    return failures


def selftest() -> int:
    bad_msgs = ["changes", "planning changes", "engine changes", "wip", "Checkpoint: local work", "x", "fix"]
    good_msgs = [
        "Redact raw DuckDB errors from caller-visible query failures",
        "Merge branch 'feature'",
        'Revert "engine changes RFSA"',
        "Fix typo in siting docstring",
    ]
    failures = []
    for m in bad_msgs:
        if not is_generic_message(m):
            failures.append(f"should block message: {m!r}")
    for m in good_msgs:
        if is_generic_message(m):
            failures.append(f"should allow message: {m!r}")
    wide = [f"dir{i}/f.py" for i in range(6)]
    many = [f"pkg/f{i}.py" for i in range(15)]
    small = ["a/one.py", "b/two.py", "a/three.py"]
    if sweep_verdict(wide, sessions=2) is None:
        failures.append("should block 6 top dirs at 2 sessions")
    if sweep_verdict(many, sessions=2) is None:
        failures.append("should block 15 files at 2 sessions")
    if sweep_verdict(small, sessions=2) is not None:
        failures.append("should allow 3 files / 2 dirs")
    if sweep_verdict(wide, sessions=1) is not None:
        failures.append("should allow anything at 1 session")
    failures += _assertion_guard_selftest()
    for f in failures:
        print(f"SELFTEST FAIL: {f}", file=sys.stderr)
    print(
        f"selftest: {'FAIL' if failures else 'PASS'} ({len(bad_msgs) + len(good_msgs) + 6 - len(failures)} assertions)"
    )
    return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--pre-commit", action="store_true")
    mode.add_argument("--commit-msg", metavar="MSG_FILE")
    mode.add_argument("--selftest", action="store_true")
    args = parser.parse_args()
    if args.selftest:
        return selftest()
    try:
        if args.pre_commit:
            return check_pre_commit()
        return check_commit_msg(args.commit_msg)
    except Exception as exc:  # noqa: BLE001 -- fail open, never lock commits (see module docstring)
        print(f"commit-hygiene guard errored ({exc!r}); allowing the commit.", file=sys.stderr)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
