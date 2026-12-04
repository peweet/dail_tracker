"""CI runs its checks through tools/dev.py, so the check list exists once.

Each check job in .github/workflows/ci.yml runs one ``ci-<job>`` group with the documented dev
profile command, and ``preflight`` is derived from those groups. When Actions cannot run (no
minutes, an outage), ``python tools/dev.py preflight`` still runs every CI check that can run
locally. These tests fail when a job runs a check another way, when a job has neither a group nor a
recorded reason, or when a gate task is in neither CI nor the recorded local-only list.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml

import tools.dev as dev

ROOT = Path(__file__).resolve().parents[2]
CI = yaml.load((ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
JOBS = CI["jobs"]

# Jobs that run no dev.py group, and why. A new job must join a group or this table.
JOBS_OUTSIDE_DEV = {
    "changes": "selects which jobs run; it checks nothing",
    "links": "lychee runs as an action, not a Python task",
    "secrets": "gitleaks runs as an action over the full history",
    "delivery": "builds the wheel and the API image, which needs Docker",
}
# The modules CI's test job asserted before its steps moved into dev.py.
CAPABILITY_MODULES = {"fastapi", "jedi", "mcp", "sqlglot"}


def _dev_command(group: str) -> str:
    return " ".join(("uv", "run", *dev.DEV_PROFILE_ARGS, "python", "tools/dev.py", group))


def _run_steps(job: dict) -> list[str]:
    return [step["run"].strip() for step in job["steps"] if "run" in step]


def _ci_tasks() -> set[str]:
    return {task for group in dev.CI_GROUPS.values() for task in group.tasks}


def _public(tasks: tuple[str, ...]) -> set[str]:
    private = set(dev.PRIVATE.TASKS) if dev.PRIVATE is not None else set()
    return {task for task in tasks if task not in private}


def test_each_ci_group_is_the_only_run_step_of_its_job():
    for group in dev.CI_GROUPS:
        job = group.removeprefix("ci-")
        assert job in JOBS, f"{group} has no {job!r} job in ci.yml"
        assert _run_steps(JOBS[job]) == [_dev_command(group)]


def test_every_ci_job_runs_a_group_or_has_a_recorded_reason():
    grouped = {group.removeprefix("ci-") for group in dev.CI_GROUPS}
    assert not grouped & set(JOBS_OUTSIDE_DEV)
    assert set(JOBS) == grouped | set(JOBS_OUTSIDE_DEV)


def test_every_job_pins_one_uv_version():
    versions = {
        step.get("with", {}).get("version")
        for job in JOBS.values()
        for step in job["steps"]
        if step.get("uses", "").startswith("astral-sh/setup-uv@")
    }
    assert None not in versions and len(versions) == 1, versions


def test_group_members_are_real_tasks():
    for name, group in dev.CI_GROUPS.items():
        assert group.tasks, name
        assert set(group.tasks) <= set(dev.TASKS), name


def test_every_gate_task_runs_in_ci_or_has_a_recorded_reason():
    gates = _public(dev.CHECK_TASKS) | _public(dev.PREFLIGHT_TASKS)
    unaccounted = gates - _ci_tasks() - set(dev.LOCAL_ONLY_TASKS) - set(dev.SUPERSEDED_IN_CI)
    assert not unaccounted


def test_preflight_runs_every_ci_task_except_the_recorded_ones():
    expected = (_ci_tasks() - set(dev.CI_ONLY_TASKS)) | set(dev.LOCAL_ONLY_TASKS)
    assert _public(dev.PREFLIGHT_TASKS) == expected


def test_recorded_exceptions_name_real_tasks_with_reasons():
    for table in (dev.LOCAL_ONLY_TASKS, dev.CI_ONLY_TASKS):
        for task, reason in table.items():
            assert task in dev.TASKS and reason.strip(), task
    assert set(dev.CI_ONLY_TASKS) <= _ci_tasks()
    assert not set(dev.LOCAL_ONLY_TASKS) & _ci_tasks()
    for check_task, ci_task in dev.SUPERSEDED_IN_CI.items():
        assert check_task in dev.TASKS and ci_task in _ci_tasks()


def test_profile_task_still_covers_the_capabilities_ci_used_to_assert():
    assert set(dev.DEV_PROFILE_MODULES) >= CAPABILITY_MODULES
    assert "profile" in dev.CI_GROUPS["ci-test"].tasks


def test_a_group_gives_the_integration_environment_only_to_its_integration_task(monkeypatch):
    seen: dict[tuple[str, ...], str | None] = {}

    def run(command, **kwargs):
        seen[command] = (kwargs.get("env") or {}).get("DAIL_INTEGRATION_TESTS")
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(dev.subprocess, "run", run)

    assert dev.run_task("ci-sql-contracts") == 0
    assert all(seen[command] is None for command in dev.TASKS["gold-guards"].commands)
    assert all(seen[command] == "1" for command in dev.TASKS["sql-contracts"].commands)


def test_sql_contracts_stop_when_committed_gold_is_missing(tmp_path):
    gold_check = dev.TASKS["sql-contracts"].commands[0]

    missing = subprocess.run(gold_check, cwd=tmp_path, capture_output=True, text=True)
    present = subprocess.run(gold_check, cwd=ROOT, capture_output=True, text=True)

    assert missing.returncode == 1
    assert "committed gold is missing" in missing.stderr
    assert present.returncode == 0, present.stderr


def test_private_tasks_cannot_take_a_group_name(tmp_path):
    module_path = tmp_path / "dev_tasks.py"
    module_path.write_text(
        "TASKS = {'ci-lint': ('A shadow', (('python', 'x.py'),))}\n"
        "STDLIB_TASKS = ()\nCHECK_TASKS = ()\nPREFLIGHT_TASKS = ()\n",
        encoding="utf-8",
    )
    module = dev.load_private_tasks(module_path)
    assert module is not None
    with pytest.raises(ValueError, match="would replace a public task"):
        dev.merge_private_tasks(module, {"lint": dev.TASKS["lint"]}, frozenset(), (), ())
