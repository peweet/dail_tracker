"""The contract pack must check the actual policy fields, even in a sparse checkout."""

import subprocess
import sys
from pathlib import Path

import pytest

PACK = Path(__file__).resolve().parents[2] / "dail_tracker_bold_ui_contract_pack_v5"
PAGES = PACK / "utility/page_contracts"
CHECK = PACK / "tools/check_contract_shape.py"


def run_check(path: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, str(CHECK), str(path)], capture_output=True, text=True, check=False)


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ("mode: duckdb_in_process_registered_analytical_views", "mode: persistent"),
        ("persistent_duckdb_file: null", "persistent_duckdb_file: live.duckdb"),
        ("persistent_duckdb_file: null", ""),
        ("streamlit_may_register_views: false", "streamlit_may_register_views: true"),
        ("streamlit_may_read_parquet: false", "streamlit_may_read_parquet: 0"),
        ("allowed_statements: [SELECT]", "allowed_statements: [SELECT, DELETE]"),
        ("parameter_binding_required: true", "parameter_binding_required: false"),
        ("missing_data_action: TODO_PIPELINE_VIEW_REQUIRED", "missing_data_action: guess"),
        ("approved_registered_views:", "old_approved_registered_views:"),
        ("ui_creativity_budget:", "old_ui_creativity_budget:"),
        ("streamlit_may_read_parquet: false", "streamlit_may_read_parquet: true\n  streamlit_may_read_parquet: false"),
    ],
)
def test_comments_cannot_satisfy_policy(tmp_path, before, after):
    page = (PAGES / "attendance.yaml").read_text(encoding="utf-8")
    assert page.count(before) == 1
    planted = tmp_path / "bad.yaml"
    planted.write_text(page.replace(before, after) + "\n# " + before, encoding="utf-8")
    result = run_check(planted)
    assert result.returncode == 1 and "FAIL" in result.stdout, result


def test_pack_page_contracts_are_loadable_and_safe():
    pages = sorted(PAGES.glob("[!_]*.yaml"))
    assert pages
    for page in pages:
        result = run_check(page)
        assert result.returncode == 0, result
