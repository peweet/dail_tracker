"""A file under sql_views/ only defines views.

Every statement must be ``CREATE [OR REPLACE] [TEMP] VIEW``, and none of INSERT, UPDATE, DELETE,
DROP, COPY or ATTACH may appear outside a comment or a string literal. Views are registered on
every connection the app opens, so a write there would run on each page load. Replaces the prose
rule "always a SELECT, never INSERT/UPDATE/DELETE" (dail_tracker_bold_ui_contract_pack_v5/AGENTS.md
L85, .claude/agents/data_view.md L23).

A quoted identifier ("update") is masked like a string, so it never trips the keyword check.
No parquet is read; this runs in the fast lane.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]

FORBIDDEN = re.compile(r"\b(INSERT|UPDATE|DELETE|DROP|COPY|ATTACH)\b", re.IGNORECASE)
VIEW_STATEMENT = re.compile(r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+|TEMPORARY\s+)?VIEW\b", re.IGNORECASE)
FIX = (
    "keep only CREATE OR REPLACE VIEW ... AS SELECT in sql_views/ and move any data change "
    "into the pipeline code that writes the parquet the view reads"
)


# A line comment, a block comment, a '...' string or a "..." identifier; a doubled quote is an
# escaped quote, and an unterminated one runs to the end of the file.
_MASKED = re.compile(r"--[^\n]*|/\*.*?(?:\*/|\Z)|'(?:[^']|'')*'?|\"(?:[^\"]|\"\")*\"?", re.DOTALL)


def mask(text: str) -> str:
    """Blank out comments, string literals and quoted identifiers, keeping every offset and newline."""
    return _MASKED.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def findings(path: str, text: str) -> list[str]:
    """Messages for every non-view statement and every forbidden keyword in one SQL file."""
    masked = mask(text)
    out: list[str] = []

    def line_of(offset: int) -> int:
        return masked.count("\n", 0, offset) + 1

    start = 0
    for chunk in masked.split(";"):
        body = chunk.lstrip()
        if body and not VIEW_STATEMENT.match(body):
            offset = start + len(chunk) - len(body)
            head = " ".join(body.split()[:4])
            out.append(f"{path}:{line_of(offset)}: statement starting '{head}' is not CREATE [OR REPLACE] VIEW; {FIX}.")
        start += len(chunk) + 1
    for match in FORBIDDEN.finditer(masked):
        word = match.group(1).upper()
        out.append(f"{path}:{line_of(match.start())}: {word} outside a comment or string; {FIX}.")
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


def test_planted_write_statements_are_reported(tmp_path: Path) -> None:
    planted = tmp_path / "bad.sql"
    planted.write_text(
        "-- v_bad - planted\nCREATE OR REPLACE VIEW v_bad AS SELECT 1 AS x;\n"
        "INSERT INTO t VALUES (1);\nCOPY t TO 'x.csv';\nATTACH 'other.db';\n",
        encoding="utf-8",
    )
    found = findings("sql_views/x/bad.sql", planted.read_text(encoding="utf-8"))
    assert any(m.startswith("sql_views/x/bad.sql:3: statement starting 'INSERT INTO t VALUES'") for m in found)
    assert any(m.startswith("sql_views/x/bad.sql:3: INSERT outside") for m in found)
    assert any(m.startswith("sql_views/x/bad.sql:4: COPY outside") for m in found)
    assert any(m.startswith("sql_views/x/bad.sql:5: ATTACH outside") for m in found)
    assert any(":2:" in m for m in findings("f.sql", "-- v_t\nCREATE TABLE t AS SELECT 1;"))


def test_compliant_view_passes_even_with_keywords_in_comments_and_strings() -> None:
    text = (
        "-- v_ok - never DELETE or DROP here\n"
        "/* UPDATE notes: COPY of the old view */\n"
        "CREATE OR REPLACE VIEW v_ok AS\n"
        "SELECT 'INSERT; DROP' AS label, \"update\" AS u, is_deleted FROM read_parquet('a.parquet');\n"
        "CREATE VIEW v_ok2 AS SELECT 1;\n"
    )
    assert findings("sql_views/x/ok.sql", text) == []


def test_view_files_only_define_views() -> None:
    files = tracked_view_files()
    if not files:
        pytest.fail("git ls-files found no sql_views/**/*.sql file, so this check verified nothing.")
    problems = [m for path, text in sorted(files.items()) for m in findings(path, text)]
    assert not problems, "\n".join(problems)
