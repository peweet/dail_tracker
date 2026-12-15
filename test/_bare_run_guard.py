"""Stop a pytest run that would collect the whole suite by accident, before collection starts.

A run that names no test path collects every test under `testpaths`. That takes minutes and has exhausted
memory on this machine, and it mostly happens by accident: a script builds its file list from a search that
came back empty and starts pytest with nothing. bare_run_refusal makes the decision; test/conftest.py turns a
refusal into exit code 4 before collection starts.

What counts as a test path: a positional argument (a file, a folder, a node id such as
`test/tools/test_dev.py::test_x`, or a module name under --pyargs), read the way pytest reads its command
line: PYTEST_ADDOPTS goes in front, each `@file` argument is replaced by the file's lines, and an option's
value is not a path, including the value a short-flag cluster such as `-qk votes` hands its last letter.
A folder equal to or above a `testpaths` entry, the rootdir, or the test/ folder that holds this file does not
count (`test`, `test/`, `.`, `./`, `--pyargs test`), after any `::node` part is stripped, because it names the
whole suite. The last holds when `--rootdir` or `-c` points outside the repository.

Exempt: -h/--help, -V/--version, --markers and --cache-show, which print and exit without importing a test
module. --collect-only and --fixtures are not exempt: they import every test module, which is the costly
step. Neither is a marker or keyword expression (-m, -k), --lf, --ff or --testmon without a path.

Let through: DAIL_FULL_SUITE=1 (a deliberate full run), CI set to a true value (anything but empty, 0,
false, no or off), and any PYTEST_XDIST_WORKER (a worker whose controller already passed the guard).

Limits. A bare run from a folder under test/ is refused, although pytest would collect only that folder.
The hook lives in test/conftest.py and runs only when pytest loads that file at startup, which it does when a
named path that exists (for a node id, its file) is test/, anything under it, or the folder that holds test/,
and, when no named path exists on disk (no path, a --pyargs name, a mistyped path), when the starting folder
is one of those. With no path, from the rootdir, pytest names the `testpaths` entries instead: test/ here, so
`-o testpaths=<another folder>` skips the hook. A run that reaches test/ only during collection is never
judged (`pytest ..` from the repository root, or any path above it). --noconftest skips the hook, and so
does a --confcutdir below test/ (`--confcutdir test/sub test`), which stops pytest loading test/conftest.py.
A --pyargs name is mapped to a folder by its dotted path under
the invocation folder and the rootdir, without an import, so a package installed elsewhere is read as a named
path. The ini `addopts` value is not read.
"""

from __future__ import annotations

import re
import shlex
from collections.abc import Mapping, Sequence
from pathlib import Path

FULL_SUITE_ENV = "DAIL_FULL_SUITE"
MESSAGE = (
    "This pytest run names no test path, or only a folder at or above testpaths, so it would run the whole "
    f"suite: pass the test files or node ids to run, or set {FULL_SUITE_ENV}=1 to run everything on purpose."
)
# Any of these in the environment lets a bare run through: a CI runner and an xdist worker. CI counts only
# with a true value, so a CI=false or CI=0 left in a shell does not.
_PASS_ENV = ("CI", "PYTEST_XDIST_WORKER")
# Values of CI that do not mean a CI runner, compared lower-cased with surrounding spaces removed.
_CI_FALSE_VALUES = frozenset({"", "0", "false", "no", "off"})
# Flags that only print and exit without importing a test module, so they never run the suite. Each also
# counts in its `--flag=value` form. --collect-only and --fixtures are not here: they import every test
# module, and that collection is the costly step.
EXEMPT_FLAGS = frozenset(
    {
        "-h",
        "--help",
        "-V",
        "--version",
        "--markers",
        "--cache-show",
    }
)
# Options that take the next argument as their value: pytest 9.0 with pytest-cov, pytest-testmon,
# hypothesis and typeguard (read from the option parser on 2026-12-10), plus pytest-xdist. An option
# missing here only makes the guard read its value as a test path and let the run through; it never
# blocks a run that names a path. A one-letter option here also takes a value at the end of a cluster.
VALUE_OPTIONS = frozenset(
    {
        "-c",
        "-k",
        "-m",
        "-n",
        "-o",
        "-p",
        "-r",
        "-W",
        "--assert",
        "--basetemp",
        "--capture",
        "--code-highlight",
        "--color",
        "--confcutdir",
        "--config-file",
        "--cov-config",
        "--cov-context",
        "--cov-fail-under",
        "--cov-precision",
        "--cov-report",
        "--deselect",
        "--dist",
        "--doctest-glob",
        "--doctest-report",
        "--durations",
        "--durations-min",
        "--hypothesis-profile",
        "--hypothesis-seed",
        "--hypothesis-verbosity",
        "--ignore",
        "--ignore-glob",
        "--import-mode",
        "--junit-prefix",
        "--junit-xml",
        "--junitprefix",
        "--junitxml",
        "--last-failed-no-failures",
        "--lfnf",
        "--log-auto-indent",
        "--log-cli-date-format",
        "--log-cli-format",
        "--log-cli-level",
        "--log-date-format",
        "--log-disable",
        "--log-file",
        "--log-file-date-format",
        "--log-file-format",
        "--log-file-level",
        "--log-file-mode",
        "--log-format",
        "--log-level",
        "--maxfail",
        "--maxprocesses",
        "--numprocesses",
        "--override-ini",
        "--pastebin",
        "--pdbcls",
        "--pythonwarnings",
        "--rootdir",
        "--show-capture",
        "--tb",
        "--testmon-env",
        "--typeguard-collection-check-strategy",
        "--typeguard-forward-ref-policy",
        "--typeguard-packages",
        "--typeguard-typecheck-fail-callback",
        "--verbosity",
    }
)
# Options whose value is optional: they take the next argument only when it does not start with "-".
OPTIONAL_VALUE_OPTIONS = frozenset({"--cov", "--debug"})
_MODULE_NAME = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*")
_GLOB_CHARS = frozenset("*?[")
# The test/ folder that holds this file. It always counts as a suite root, whatever rootdir or ini file pytest
# was given, and a suite root covers every folder above it: `--rootdir <outside> .` and
# `-c <outside>/pytest.ini .` still name the whole suite.
_GUARD_DIR = Path(__file__).resolve().parent


def _cluster_takes_next(arg: str) -> bool:
    """Whether a short-flag cluster such as `-qk` ends in a letter that takes a value.

    argparse reads a cluster letter by letter: the first letter that takes a value takes the rest of the
    cluster as that value (`-qkvotes`), or the next argument when it is the last letter (`-qk votes`)."""
    for index, letter in enumerate(arg[1:], 1):
        if f"-{letter}" in VALUE_OPTIONS:
            return index == len(arg) - 1
    return False


def _takes_next(option: str, following: str | None) -> bool:
    """Whether pytest reads the argument after `option` as that option's value."""
    if option in VALUE_OPTIONS:
        return True
    if option in OPTIONAL_VALUE_OPTIONS:
        return following is not None and not following.startswith("-")
    return not option.startswith("--") and _cluster_takes_next(option)


def positional_args(args: Sequence[str]) -> list[str]:
    """The arguments pytest reads as test paths, node ids or --pyargs targets.

    An empty or blank argument is left out. pytest reads it as the current folder, so `pytest "$FILES"`
    with an empty variable would run everything below it. Every argument after `--` is positional."""
    found: list[str] = []
    skip_next = False
    for index, arg in enumerate(args):
        if skip_next:
            skip_next = False
        elif arg == "--":
            found.extend(rest for rest in args[index + 1 :] if rest.strip())
            break
        elif arg.startswith("-"):
            following = args[index + 1] if index + 1 < len(args) else None
            skip_next = _takes_next(arg, following)
        elif arg.strip():
            found.append(arg)
    return found


def expand_argfiles(args: Sequence[str], cwd: Path, _reading: frozenset[Path] = frozenset()) -> list[str] | None:
    """`args` with each `@file` argument replaced by that file's lines, the way pytest's argparse reads them.

    A relative file name is read from `cwd`, in a nested file too. None when a file cannot be read or reads
    itself again, since pytest then stops with its own error."""
    out: list[str] = []
    for arg in args:
        if not arg.startswith("@"):
            out.append(arg)
            continue
        path = (cwd / arg[1:]).resolve()
        try:
            lines = None if path in _reading else path.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeDecodeError):
            lines = None
        inner = None if lines is None else expand_argfiles(lines, cwd, _reading | {path})
        if inner is None:
            return None
        out.extend(inner)
    return out


def _suite_roots(rootdir: Path, testpaths: Sequence[str]) -> list[Path]:
    """The rootdir, each folder a `testpaths` entry names under it (a glob entry expanded), and _GUARD_DIR,
    which a `--rootdir` or `-c` that points outside the repository does not move."""
    roots = [rootdir, _GUARD_DIR]
    for entry in testpaths:
        roots.extend(rootdir.glob(entry) if _GLOB_CHARS.intersection(entry) else [rootdir / entry])
    return [root.resolve() for root in roots]


def _named_paths(arg: str, cwd: Path, rootdir: Path, pyargs: bool) -> list[Path]:
    """What a positional may name, its `::node` part stripped: the path itself, and under --pyargs a dotted
    module name read as a folder path under the invocation folder and under the rootdir."""
    path = arg.split("::", 1)[0]
    named = [cwd / path]
    if pyargs and _MODULE_NAME.fullmatch(path):
        named += [base.joinpath(*path.split(".")) for base in (cwd, rootdir)]
    return named


def _names_whole_suite(arg: str, cwd: Path, rootdir: Path, roots: list[Path], pyargs: bool) -> bool:
    """Whether a positional resolves to the rootdir, a `testpaths` folder, or a folder above one of them."""
    for named in _named_paths(arg, cwd, rootdir, pyargs):
        try:
            resolved = named.resolve()
        except (OSError, ValueError):  # a name no file system can hold names no folder of the suite
            continue
        if any(root.is_relative_to(resolved) for root in roots):
            return True
    return False


def _passes(name: str, value: str) -> bool:
    """Whether one _PASS_ENV variable lets a bare run through: CI only with a true value, the others when set."""
    if name == "CI":
        return value.strip().lower() not in _CI_FALSE_VALUES
    return bool(value)


def bare_run_refusal(
    args: Sequence[str],
    env: Mapping[str, str],
    *,
    rootdir: Path | None = None,
    testpaths: Sequence[str] = ("test",),
    cwd: Path | None = None,
) -> str | None:
    """MESSAGE when pytest started with `args` and `env` would collect the whole suite by accident, else None.

    `args` is the command line after `pytest`; PYTEST_ADDOPTS in `env` counts as part of it, the way pytest
    reads it. `cwd` is the folder pytest started in and `rootdir` its rootdir; both default to the current
    folder, and `testpaths` to this repository's ini value, so the function also works outside a pytest run."""
    if env.get(FULL_SUITE_ENV) == "1" or any(_passes(name, env.get(name, "")) for name in _PASS_ENV):
        return None
    here = Path.cwd() if cwd is None else cwd
    tokens = expand_argfiles([*shlex.split(env.get("PYTEST_ADDOPTS", "")), *args], here)
    if tokens is None:
        return MESSAGE
    if any(token.partition("=")[0] in EXEMPT_FLAGS for token in tokens):
        return None
    root = here if rootdir is None else rootdir
    roots, pyargs = _suite_roots(root, testpaths), "--pyargs" in tokens
    targets = positional_args(tokens)
    if targets and not any(_names_whole_suite(target, here, root, roots, pyargs) for target in targets):
        return None
    return MESSAGE
