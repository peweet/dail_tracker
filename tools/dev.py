#!/usr/bin/env python
"""One cross-platform command surface for local and agent development.

Use the CI-equivalent uv command documented in AGENTS.md with `tools/dev.py
list` to see the stable task names. The task surface deliberately wraps existing
project checks rather than inventing a second set of policies.
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
PYTHON = sys.executable


# rumdl has no `-m` shim (unlike ruff/basedpyright) — `python -m rumdl` errors looking
# for a cargo-built binary. Resolve the console-script installed alongside PYTHON.
def resolve_uv() -> str:
    """Resolve `uv`, falling back to bare `'uv'` when no candidate exists on disk."""
    from tools.check_dependency_state import resolve_uv as find_uv

    return find_uv() or "uv"


RUMDL = str(Path(PYTHON).parent / ("rumdl.exe" if os.name == "nt" else "rumdl"))
UV = resolve_uv() or "uv"
_INITIAL_UV = UV
# The fast lane leaves out: integration / bronze (need pipeline output beyond gold), sql (its own
# task against committed gold), sources (external network; source health runs on a schedule in
# nightly.yml), layers (the siting layer cache is not in the public checkout) and slow / crosshair
# (the explicit test-slow task).
FAST_MARKERS = (
    "not integration and not sql and not sources and not bronze and not layers and not slow and not crosshair"
)
SLOW_MARKERS = "slow or crosshair"
INTEGRATION_MARKERS = "integration"
SOURCES_MARKERS = "sources"
DEV_PROFILE_ENV = "DAIL_DEV_PROFILE_ACTIVE"
DEV_PROFILE_ARGS = (
    "--locked",
    "--group",
    "dev",
    "--extra",
    "pipeline",
    "--extra",
    "api",
    "--extra",
    "mcp",
)
DEV_PROFILE_MODULES = (
    "cosmic_ray",
    "fastapi",
    "hypothesis",
    "jedi",
    "mcp",
    "openpyxl",
    "pandera",
    "polars",
    "sqlglot",
)
STDLIB_TASKS = frozenset({"job-status", "agent-text", "agent-roles"})
# Without committed gold every SQL contract skips and the run goes falsely green.
GOLD_SENTINEL = "data/gold/parquet/current_dail_vote_history.parquet"
# Tasks whose tests read the committed gold instead of the small CI fixtures.
INTEGRATION_ENV_TASKS = frozenset({"sql-contracts", "test-integration"})


@dataclass(frozen=True)
class Task:
    description: str
    commands: tuple[tuple[str, ...], ...]


@dataclass(frozen=True)
class Group:
    """A named run of tasks; each member keeps its own commands and environment."""

    description: str
    tasks: tuple[str, ...]


def _resolve_venv_parent(root: Path = ROOT, python_bin: str = PYTHON) -> Path:
    """Resolve the parent directory containing `.venv` across primary checkouts and linked worktrees."""
    if (root / ".venv").is_dir():
        return root
    py_parents = Path(python_bin).absolute().parents
    if len(py_parents) >= 3 and py_parents[1].name == ".venv":
        return py_parents[2]
    return root


TASKS: dict[str, Task] = {
    "lint": Task("Ruff lint for the repository", ((PYTHON, "-m", "ruff", "check", "."),)),
    "format-check": Task(
        "Check formatting without changing files",
        ((PYTHON, "-m", "ruff", "format", "--check", "."),),
    ),
    "type": Task(
        "Run the scoped basedpyright contract",
        ((PYTHON, "-m", "basedpyright", "--venvpath", str(_resolve_venv_parent())),),
    ),
    "lint-md": Task("Markdown lint via rumdl (informational — not in check/CI)", ((RUMDL, "check", "."),)),
    "firewall": Task(
        "Enforce the Streamlit data/logic boundary",
        ((PYTHON, "tools/check_streamlit_logic_firewall.py"),),
    ),
    "conventions": Task(
        "Run repository convention ratchets",
        ((PYTHON, "tools/check_conventions.py"),),
    ),
    "agent-text": Task(
        "Check agent instruction files: adapters, word budgets, dead pointers, one source, skill front matter",
        ((PYTHON, "tools/check_agent_text.py"),),
    ),
    "agent-roles": Task(
        "Check that the generated subagent role files match their .codex/agents sources",
        ((PYTHON, "tools/sync_agent_roles.py", "--check"),),
    ),
    # Same script as .githooks/pre-push and ci.yml. It was previously ONLY at those two points, so
    # a tracked file importing an untracked module surfaced either at push or in CI — or, locally,
    # after a ~7-minute full-suite run. It costs ~4s; there is no reason to learn this late.
    "untracked-imports": Task(
        "Block tracked files importing modules git does not track",
        ((PYTHON, "tools/check_no_untracked_imports.py"),),
    ),
    "private-ip": Task(
        "Block private engine/product files reaching the public remote",
        ((PYTHON, "tools/check_no_private_ip.py"),),
    ),
    "private-doc-content": Task(
        "Check committed Markdown against local private module names (requires private checkout)",
        ((PYTHON, "tools/check_no_private_ip.py", "--content", "--ref", "HEAD"),),
    ),
    # Compilation proves a file parses and check_dependency_declarations proves its packages are
    # declared; neither executes an import. This does, in subprocesses with services.runtime_env
    # imported first so the BLAS-thread cap is preserved.
    "imports-execute": Task(
        "Prove every tracked module actually imports (not just parses)",
        ((PYTHON, "tools/check_imports_execute.py"),),
    ),
    "expected-failures": Task(
        "Check the expected-failures register matches reality",
        ((PYTHON, "tools/check_expected_failures.py"),),
    ),
    # The committed-gold data contract. These run in CI's sql-contracts job and previously had no
    # local entry point at all, so a silent row/content/match-rate regression in gold was only
    # discoverable after a push. They cost ~13s together and read committed parquet, so they work
    # on any clone. Each compares against a committed baseline in data/_meta/; an intended change
    # re-baselines with the script's --update-baseline flag, as its own commit.
    "gold-guards": Task(
        "Gold completeness, content-drift and extraction match-rate guards",
        (
            (PYTHON, "tools/check_output_regressions.py", "--strict"),
            (PYTHON, "tools/check_gold_quality.py", "--strict"),
            (PYTHON, "tools/check_extraction_quality.py", "--strict"),
        ),
    ),
    "mcp-catalog": Task(
        "Check the MCP read-only and always-loaded context budget",
        ((PYTHON, "tools/check_mcp_catalog.py"),),
    ),
    "job-status": Task(
        "Record or inspect measured status for a long-running build, transfer, or gate",
        ((PYTHON, "tools/job_status.py"),),
    ),
    "ui-contracts": Task(
        "Check live frontend URL, style, markup, API, and machine-readable contracts",
        (
            (PYTHON, "tools/migration/extract_url_contract.py", "--check"),
            (PYTHON, "tools/migration/extract_class_contract.py", "--check"),
            (PYTHON, "tools/migration/scan_framework_coupling.py", "--check-markup"),
            (PYTHON, "tools/migration/build_frontend_contract.py", "--check"),
            (PYTHON, "tools/migration/check_api_parity.py"),
        ),
    ),
    "doc-index": Task(
        "Check that doc/INDEX.md matches the documentation tree",
        ((PYTHON, "tools/build_doc_index.py", "--check"),),
    ),
    "fixture-divergence": Task(
        "Fail when ignored-but-present files sit under test/ (pass-locally-fail-in-CI trap)",
        ((PYTHON, "tools/check_test_fixture_divergence.py"),),
    ),
    # pyproject.toml (intent) -> uv.lock (resolved) -> requirements.txt (the app-runtime export).
    "lock": Task(
        "Check that uv.lock matches pyproject.toml and requirements.txt is its current export",
        ((PYTHON, "tools/check_dependency_state.py"),),
    ),
    "declarations": Task(
        "Fail on any import of a package pyproject.toml does not declare",
        ((PYTHON, "tools/check_dependency_declarations.py"),),
    ),
    # Module-level import guards turn a missing capability into skipped tests, which reads green.
    "profile": Task(
        "Prove every module of the dev profile imports, so no capability test skips silently",
        ((PYTHON, "-c", "import services.runtime_env; import " + ", ".join(DEV_PROFILE_MODULES)),),
    ),
    "test": Task("Run pytest with caller-supplied arguments", ((PYTHON, "-m", "pytest"),)),
    "test-fast": Task(
        "Run the deterministic, low-memory pytest lane",
        ((PYTHON, "-m", "pytest", "-q", "-m", FAST_MARKERS),),
    ),
    # Coverage is a backslide ratchet, not a target. The floor sits just under the measured figure
    # so ordinary churn does not flap the build, while deleting or bypassing a meaningful chunk of
    # tested code fails. What counts is pinned in [tool.coverage.run] in pyproject.toml. RAISE the
    # floor when a tree genuinely improves; never lower it to turn a red build green.
    "test-cov": Task(
        "Run the fast pytest lane with the coverage backslide floor",
        (
            (
                PYTHON,
                "-m",
                "pytest",
                "-q",
                "-m",
                FAST_MARKERS,
                "--cov",
                "--cov-report=term-missing:skip-covered",
                "--cov-fail-under=38",
            ),
        ),
    ),
    "test-slow": Task(
        "Run the explicit timing, stress, and symbolic-execution pytest lane",
        ((PYTHON, "-m", "pytest", "-q", "-m", SLOW_MARKERS),),
    ),
    "test-integration": Task(
        "Run local pipeline-output and locally held-fixture pytest contracts",
        ((PYTHON, "-m", "pytest", "-q", "-m", INTEGRATION_MARKERS),),
    ),
    "test-sources": Task(
        "Run real upstream-source pytest contracts",
        ((PYTHON, "-m", "pytest", "-q", "-m", SOURCES_MARKERS),),
    ),
    "sql-contracts": Task(
        "Run SQL contracts against committed gold data",
        (
            (
                PYTHON,
                "-c",
                f"import pathlib, sys; sys.exit(0 if pathlib.Path({GOLD_SENTINEL!r}).is_file() "
                f"else 'committed gold is missing: {GOLD_SENTINEL}')",
            ),
            (PYTHON, "-m", "pytest", "-q", "-m", "sql"),
        ),
    ),
}

# test/conftest.py refuses a pytest run that names no test path, or only a folder at or above testpaths
# (test/, .), unless DAIL_FULL_SUITE=1. Every task here that runs pytest does so on purpose, so it sets the
# variable. `test` is left out: it forwards the caller's arguments, and a bare `dev.py test` is the accident
# the guard stops.
FULL_SUITE_ENV = "DAIL_FULL_SUITE"
FULL_SUITE_TASKS = frozenset(
    name for name, task in TASKS.items() if name != "test" and any("pytest" in command for command in task.commands)
)

CHECK_TASKS = (
    "lint",
    "format-check",
    "type",
    "lock",
    "declarations",
    "firewall",
    "conventions",
    "agent-text",
    "agent-roles",
    "untracked-imports",
    "mcp-catalog",
    "ui-contracts",
    "doc-index",
    "fixture-divergence",
    "test-fast",
)

# ── CI groups ────────────────────────────────────────────────────────────────
# Each check job in .github/workflows/ci.yml runs exactly one `ci-<job>` group through this file,
# so a check's command line exists once, here. CI then runs the same commands as a local run, and
# when Actions cannot run (no minutes, an outage) `preflight` below still runs every one of them.
# test/tools/test_ci_uses_dev_tasks.py fails when a job runs a check any other way.
CI_GROUPS: dict[str, Group] = {
    "ci-lint": Group(
        "The CI lint job",
        ("lint", "format-check", "doc-index", "mcp-catalog", "ui-contracts", "agent-text", "agent-roles"),
    ),
    "ci-deps": Group("The CI deps job (runs when dependency inputs change)", ("lock",)),
    "ci-firewall": Group("The CI firewall job", ("firewall", "private-ip", "untracked-imports")),
    "ci-typecheck": Group("The CI typecheck job", ("type",)),
    "ci-test": Group("The CI test job", ("profile", "expected-failures", "test-cov")),
    "ci-slow-contracts": Group("The CI slow-contracts job", ("test-slow",)),
    "ci-sql-contracts": Group("The CI sql-contracts job", ("gold-guards", "sql-contracts")),
}

# Gate tasks no CI group runs, and why. Preflight runs every one of them.
LOCAL_ONLY_TASKS: dict[str, str] = {
    "private-doc-content": "reads the private checkout, which public CI never has",
    "fixture-divergence": "looks for ignored files under test/, which a clean checkout never has",
    "conventions": "CI runs the same ratchet inside the test job (test/tools/test_conventions.py)",
    "declarations": "not yet run on a Linux runner; move it into ci-lint after one green run there",
    "imports-execute": "not yet run on a Linux runner; move it into ci-firewall after one green run there",
}
# CI tasks preflight leaves out, and why: a gate slow enough that people skip it is worse than none.
# CI's `delivery` job (wheel, API image, non-root container smoke) needs Docker and has no task.
CI_ONLY_TASKS: dict[str, str] = {
    "sql-contracts": "executes every registered view against committed gold; too long for a push gate",
}
# `check` tasks that a CI group runs in a stricter form.
SUPERSEDED_IN_CI: dict[str, str] = {"test-fast": "test-cov"}

# `check` is the fast iteration gate. PREFLIGHT is the pre-push/pre-release gate, derived from the
# CI groups: every CI task except CI_ONLY_TASKS, then LOCAL_ONLY_TASKS. A red build is found here in
# minutes instead of after a push, and a task added to a CI group joins preflight with no second edit.
PREFLIGHT_TASKS = tuple(
    dict.fromkeys(
        (
            *(task for group in CI_GROUPS.values() for task in group.tasks if task not in CI_ONLY_TASKS),
            *LOCAL_ONLY_TASKS,
        )
    )
)


def build_groups(check: tuple[str, ...], preflight: tuple[str, ...]) -> dict[str, Group]:
    """Every runnable group name, given the final check and preflight lists."""
    return {
        "check": Group("Local approximation of the deterministic CI merge gates", check),
        "preflight": Group("Every CI check that runs here, plus the local-only guards", preflight),
        "deps": Group("Lock/export parity and the undeclared-import contract", ("lock", "declarations")),
        **CI_GROUPS,
    }


RESERVED_NAMES = frozenset({"verify", *build_groups((), ())})


# ── private tasks ────────────────────────────────────────────────────────────
# The harness and operations scripts (hooks, evals, hygiene and session gates, backups, box and
# worktree tooling) live in the private repo. Its task module merges into this surface when that
# checkout sits at planning/product/, so the commands stay `python tools/dev.py <task>` there and
# a public-only clone runs without them.
PRIVATE_TASKS_FILE = ROOT / "planning" / "product" / "tools" / "dev_tasks.py"


def load_private_tasks(path: Path = PRIVATE_TASKS_FILE) -> ModuleType | None:
    """The private checkout's task module, or None when the file is absent."""
    if not path.is_file():
        return None
    spec = importlib.util.spec_from_file_location("dail_private_dev_tasks", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load the private task module at {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def merge_private_tasks(
    module: ModuleType,
    tasks: dict[str, Task],
    stdlib: frozenset[str],
    check: tuple[str, ...],
    preflight: tuple[str, ...],
) -> tuple[dict[str, Task], frozenset[str], tuple[str, ...], tuple[str, ...]]:
    """Public tasks plus the private ones; a private name may never replace a public one."""
    merged = dict(tasks)
    for name, (description, commands) in module.TASKS.items():
        if name in merged or name in RESERVED_NAMES:
            raise ValueError(f"private task {name!r} would replace a public task")
        merged[name] = Task(description, tuple(tuple(command) for command in commands))
    private_check = tuple(module.CHECK_TASKS)
    return (
        merged,
        stdlib | frozenset(module.STDLIB_TASKS),
        (*check, *private_check),
        (*preflight, *private_check, *module.PREFLIGHT_TASKS),
    )


PRIVATE = load_private_tasks()
if PRIVATE is not None:
    TASKS, STDLIB_TASKS, CHECK_TASKS, PREFLIGHT_TASKS = merge_private_tasks(
        PRIVATE, TASKS, STDLIB_TASKS, CHECK_TASKS, PREFLIGHT_TASKS
    )
GROUPS = build_groups(CHECK_TASKS, PREFLIGHT_TASKS)


def task_names() -> tuple[str, ...]:
    return (*(("verify",) if PRIVATE is not None else ()), *GROUPS, *TASKS)


def commands_for(name: str, extra: tuple[str, ...] = ()) -> tuple[tuple[str, ...], ...]:
    """A task's commands, with extra arguments on its last one; a group's commands ignore extras."""
    if name in GROUPS:
        return tuple(command for task in GROUPS[name].tasks for command in TASKS[task].commands)
    if name not in TASKS:
        raise KeyError(name)
    commands = TASKS[name].commands
    if extra:
        commands = (*commands[:-1], (*commands[-1], *extra))
    return commands


def _display(command: tuple[str, ...]) -> str:
    return subprocess.list2cmdline(command)


def _configure_console_output() -> None:
    """Keep legacy console encodings from aborting a development command."""

    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        with suppress(OSError, TypeError, ValueError):
            reconfigure(errors="backslashreplace")


def _requires_dev_profile(args: list[str]) -> bool:
    """Whether an invocation runs a check rather than only inspecting it."""

    if not args or args[0] not in task_names() or "--dry-run" in args:
        return False
    if args[0] in STDLIB_TASKS:
        return False
    return not (args[0] == "verify" and "--plan" in args)


def _dev_profile_is_available() -> bool:
    """Whether this interpreter already has the capability profile checks require."""

    return all(importlib.util.find_spec(module) is not None for module in DEV_PROFILE_MODULES)


def _reexec_in_dev_profile(args: list[str]) -> int | None:
    """Run executable tasks once in the same dependency profile CI uses."""

    if not _requires_dev_profile(args) or os.environ.get(DEV_PROFILE_ENV) == "1" or _dev_profile_is_available():
        return None

    reexec_args = list(args)
    if reexec_args[0] == "verify" and "--no-cache" not in reexec_args:
        reexec_args.append("--no-cache")
    uv_bin = UV if UV != _INITIAL_UV else (resolve_uv() or "uv")
    command = (
        uv_bin,
        "run",
        *DEV_PROFILE_ARGS,
        "python",
        str(Path(__file__).resolve()),
        *reexec_args,
    )
    env = dict(os.environ)
    env[DEV_PROFILE_ENV] = "1"
    return subprocess.run(command, cwd=ROOT, env=env).returncode


def _steps(name: str, extra: tuple[str, ...]) -> tuple[tuple[str, tuple[tuple[str, ...], ...]], ...]:
    """(task, commands) pairs, so each member of a group keeps its own environment."""
    if name in GROUPS:
        return tuple((task, TASKS[task].commands) for task in GROUPS[name].tasks)
    return ((name, commands_for(name, extra)),)


def _task_env(task: str) -> dict[str, str] | None:
    """The environment a task's commands run in, or None to inherit this process's."""
    extra = {}
    if task in INTEGRATION_ENV_TASKS:
        extra["DAIL_INTEGRATION_TESTS"] = "1"
    if task in FULL_SUITE_TASKS:
        extra[FULL_SUITE_ENV] = "1"
    return dict(os.environ, **extra) if extra else None


@contextmanager
def _full_suite_allowed() -> Iterator[None]:
    """Set DAIL_FULL_SUITE=1 in this process while the block runs, then restore what was there."""
    previous = os.environ.get(FULL_SUITE_ENV)
    os.environ[FULL_SUITE_ENV] = "1"
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(FULL_SUITE_ENV, None)
        else:
            os.environ[FULL_SUITE_ENV] = previous


def run_task(name: str, extra: tuple[str, ...] = (), *, dry_run: bool = False) -> int:
    for task, commands in _steps(name, extra):
        env = _task_env(task)
        for command in commands:
            print(f"-> {_display(command)}")
            if dry_run:
                continue
            completed = subprocess.run(command, cwd=ROOT, env=env)
            if completed.returncode:
                return completed.returncode
    return 0


def print_tasks() -> None:
    width = max(len(name) for name in task_names())
    if PRIVATE is not None:
        print(f"{'verify':<{width}}  Focused checks selected from the Git diff; successful states are cached")
    for name, group in GROUPS.items():
        print(f"{name:<{width}}  {group.description}")
    for name, task in TASKS.items():
        print(f"{name:<{width}}  {task.description}")


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    _configure_console_output()
    if not args or args[0] in {"list", "--list", "-l"}:
        print_tasks()
        return 0

    name = args[0]
    if name not in task_names():
        print(
            f"Unknown task: {name}. Run `uv run --locked --group dev --extra pipeline --extra api "
            "--extra mcp python tools/dev.py list`.",
            file=sys.stderr,
        )
        return 2

    reexec_result = _reexec_in_dev_profile(args)
    if reexec_result is not None:
        return reexec_result

    args.pop(0)
    dry_run = "--dry-run" in args
    if dry_run:
        args.remove("--dry-run")

    if name == "verify":
        assert PRIVATE is not None  # task_names() offers verify only with the private checkout
        # verify falls back to the whole fast, slow or SQL lane with no test path on purpose: its full
        # verification runs `pytest -q -m <markers>` with an empty target list, in a child that copies
        # os.environ (planning/product/tools/verify_changed.py, the pytest-fast/slow/sql checks).
        with _full_suite_allowed():
            return PRIVATE.verify(args)
    return run_task(name, tuple(args), dry_run=dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
