"""Static safety rails for unattended data-refresh workflow changes."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"


def _workflow(name: str) -> str:
    return (WORKFLOWS / name).read_text(encoding="utf-8")


def test_changed_refresh_workflows_remain_valid_yaml() -> None:
    for name in (
        "ci.yml",
        "money_flow_refresh.yml",
        "live_tenders_refresh.yml",
        "legal_diary_openview_refresh.yml",
    ):
        assert yaml.safe_load(_workflow(name))


def test_refresh_workflows_are_manual_and_serialised_while_repair_is_pending() -> None:
    for name in (
        "money_flow_refresh.yml",
        "live_tenders_refresh.yml",
        "legal_diary_openview_refresh.yml",
    ):
        text = _workflow(name)
        assert "if: github.event_name == 'workflow_dispatch'" in text
        assert "group: data-refresh-publish" in text


def test_money_flow_never_publishes_or_backs_up_after_a_pipeline_failure() -> None:
    text = _workflow("money_flow_refresh.yml")

    assert "- name: Require the R2 state restore prerequisites" in text
    assert "- name: Stop after a failed pipeline" in text
    assert "if: ${{ steps.run.outputs.pipeline_exit != '0' }}" in text
    assert "if: ${{ steps.run.outputs.pipeline_exit == '0' && github.event.inputs.skip_publish != 'true' }}" in text
    assert (
        "if: ${{ success() && steps.run.outputs.pipeline_exit == '0' && env.RCLONE_CONFIG_R2_ACCESS_KEY_ID != '' }}"
        in text
    )
    assert not any(
        line.lstrip().startswith("rclone copy ") and "data/silver" in line and "--ignore-existing" in line
        for line in text.splitlines()
    )


def test_ci_only_skips_jobs_when_their_change_conditions_allow_it() -> None:
    ci = yaml.load(_workflow("ci.yml"), Loader=yaml.BaseLoader)
    jobs = ci["jobs"]
    gating_script = next(step for step in jobs["changes"]["steps"] if step.get("id") == "classify")
    assert "tools/ci_data_refresh.py" in gating_script["run"]
    assert "--github-output" in gating_script["run"]
    assert "github.event.pull_request.base.sha" in gating_script["env"]["BASE_SHA"]
    assert "github.run_id" in ci["concurrency"]["group"]

    bot_guard = "needs.changes.outputs.data_refresh_only != 'true'"
    docs_guard = "needs.changes.outputs.docs_only != 'true'"
    for name in ("lint", "firewall", "secrets"):
        assert jobs[name]["if"] == bot_guard
    for name in ("typecheck", "test", "delivery", "slow-contracts"):
        assert jobs[name]["if"] == f"{bot_guard} && {docs_guard}"
    assert jobs["sql-contracts"]["if"] == docs_guard
    assert jobs["deps"]["if"] == f"{bot_guard} && needs.changes.outputs.dependency_inputs_changed != 'false'"
    assert jobs["links"]["if"] == f"{bot_guard} && needs.changes.outputs.link_inputs_changed != 'false'"
    for job in jobs.values():
        if "if" in job:
            assert job["needs"] == "changes"
