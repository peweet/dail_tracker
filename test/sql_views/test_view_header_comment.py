"""Every sql_views/**/*.sql file opens with a ``-- v_<name> - <one-line purpose>`` header line.

search_project and the fact cards index that leading comment (mcp_server/project_metadata.py,
section 3), so a file without it is harder to find. Replaces the prose rule in
.claude/rules/sql-views.md L15.

Ratchet: ``BASELINE`` lists today's files without the header, one by one. A new file without
it fails; a baselined file that gains the header fails until its entry is deleted.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
HEADER = re.compile(r"--\s*v_\w+")

# Today's files (2026-12-10) whose first non-blank line is not a `-- v_<name>` header. Only shrink it.
BASELINE: frozenset[str] = frozenset(
    {
        "sql_views/attendance/attendance_member_year_summary.sql",
        "sql_views/attendance/attendance_summary.sql",
        "sql_views/attendance/attendance_timeline.sql",
        "sql_views/constituency/constituency_la_ce_reports.sql",
        "sql_views/corporate/corporate_receiver.sql",
        "sql_views/lobbying/lobbying_experimental_org_index_enriched.sql",
        "sql_views/procurement/procurement_pre_tender_leads.sql",
        "sql_views/procurement/procurement_pre_tender_work_packages.sql",
        "sql_views/procurement/procurement_ted_awards_history.sql",
        "sql_views/sipo/sipo_candidate_expenses.sql",
        "sql_views/sipo/sipo_ge2020_party_national.sql",
        "sql_views/sipo/sipo_ge2024_party_finance.sql",
        "sql_views/sipo/sipo_party_national_expenses.sql",
        "sql_views/votes/vote_index.sql",
        "sql_views/votes/vote_member_detail.sql",
        "sql_views/votes/vote_party_breakdown.sql",
        "sql_views/votes/vote_result_summary.sql",
        "sql_views/votes/vote_sources.sql",
        "sql_views/votes/vote_td_summary.sql",
        "sql_views/votes/vote_td_year_summary.sql",
    }
)


def header_finding(path: str, text: str) -> str | None:
    """A message when the first non-blank line is not a `-- v_<name>` header, else None."""
    for no, line in enumerate(text.splitlines(), start=1):
        if line.strip():
            if HEADER.match(line.strip()):
                return None
            return (
                f"{path}:{no}: first non-blank line is not a view header; make line 1 "
                "'-- v_<view_name> - <one-line purpose>' so search_project can index the file."
            )
    return f"{path}:1: file is empty; start it with '-- v_<view_name> - <one-line purpose>'."


def findings(files: dict[str, str], baseline: frozenset[str]) -> list[str]:
    out: list[str] = []
    for path, text in sorted(files.items()):
        message = header_finding(path, text)
        if message and path not in baseline:
            out.append(message)
        elif not message and path in baseline:
            out.append(f"{path}:1: file now has its header; delete it from BASELINE in {Path(__file__).name}.")
    for path in sorted(baseline - set(files)):
        out.append(f"{path}:1: no longer a tracked view file; delete it from BASELINE in {Path(__file__).name}.")
    return out


def _git(*args: str) -> bytes:
    return subprocess.run(["git", *args], cwd=REPO, capture_output=True, check=True).stdout


def tracked_view_files() -> dict[str, str]:
    """Every tracked sql_views/**/*.sql: working-tree text, or the index blob when a sparse checkout lacks it."""
    listed = _git("ls-files", "-z", "--", "sql_views").decode("utf-8").split("\0")
    out: dict[str, str] = {}
    for path in (p for p in listed if p.endswith(".sql")):
        disk = REPO / path
        raw = disk.read_bytes() if disk.is_file() else _git("cat-file", "blob", f":{path}")
        out[path] = raw.decode("utf-8")
    return out


def test_planted_missing_header_is_reported(tmp_path: Path) -> None:
    planted = tmp_path / "x.sql"
    planted.write_text("\n-- Grain: one row per thing\nCREATE OR REPLACE VIEW v_x AS SELECT 1;\n", encoding="utf-8")
    found = findings({"sql_views/d/x.sql": planted.read_text(encoding="utf-8")}, frozenset())
    assert found == [
        "sql_views/d/x.sql:2: first non-blank line is not a view header; make line 1 "
        "'-- v_<view_name> - <one-line purpose>' so search_project can index the file."
    ]
    assert findings({"sql_views/d/e.sql": ""}, frozenset())[0].startswith("sql_views/d/e.sql:1: file is empty")


def test_header_passes_and_baseline_is_a_ratchet() -> None:
    good = "\n-- v_x - one row per thing\nCREATE OR REPLACE VIEW v_x AS SELECT 1;\n"
    bad = "CREATE OR REPLACE VIEW v_x AS SELECT 1;\n"
    assert findings({"a.sql": good}, frozenset()) == []
    assert findings({"a.sql": bad}, frozenset({"a.sql"})) == []
    assert "delete it from BASELINE" in findings({"a.sql": good}, frozenset({"a.sql"}))[0]
    assert "no longer a tracked" in findings({}, frozenset({"gone.sql"}))[0]


def test_view_files_open_with_a_header() -> None:
    files = tracked_view_files()
    if not files:
        pytest.fail("git ls-files found no sql_views/**/*.sql file, so this check verified nothing.")
    problems = findings(files, BASELINE)
    assert not problems, "\n".join(problems)
