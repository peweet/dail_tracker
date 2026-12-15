"""Runs the convention ratchet (tools/check_conventions.py) in the fast suite.

The ratchet is what keeps the 2026-07 shared-utility consolidation from
regrowing: new extractors must use http_engine/coverage_io/save_parquet/
run_extractor, pages must not re-clone ui.format helpers, and every page
entry must carry @dt_page. Grandfathered offenders live in the tool's
baselines; this test fails on any NEW occurrence.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools import check_conventions


def test_conventions_ratchet_holds(capsys):
    rc = check_conventions.main()
    out = capsys.readouterr().out
    assert rc == 0, f"convention violations:\n{out}"


def test_parquet_scan_skips_nested_environment_but_checks_product_source(tmp_path, monkeypatch):
    product = tmp_path / "planning" / "product"
    library = product / ".venv" / "Lib" / "site-packages" / "example.py"
    library.parent.mkdir(parents=True)
    library.write_text("frame.write_parquet('library.parquet')", encoding="utf-8")
    cache = product / ".cache" / "release" / "example.py"
    cache.parent.mkdir(parents=True)
    cache.write_text("frame.write_parquet('cache.parquet')", encoding="utf-8")
    artifact = product / "artifacts" / "audit" / "example.py"
    artifact.parent.mkdir(parents=True)
    artifact.write_text("frame.write_parquet('artifact.parquet')", encoding="utf-8")
    source = product / "core" / "example.py"
    source.parent.mkdir()
    source.write_text("frame.write_parquet('product.parquet')", encoding="utf-8")
    monkeypatch.setattr(check_conventions, "ROOT", tmp_path)
    monkeypatch.setattr(check_conventions, "EXTRACTOR_DIRS", ())
    violations = check_conventions._raw_parquet_outside_extractors()
    assert len(violations) == 1
    assert violations[0].startswith("planning/product/core/example.py")


# ── R15-R20: each rule fails on a planted violation and passes a compliant input ──


def _plant(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _repoint(monkeypatch, root: Path) -> None:
    extractor_dirs = (root / "extractors", root / "planning/civic/extractors")
    for folder in extractor_dirs:  # both extractor roots exist in the repo; a missing one is its own violation
        folder.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(check_conventions, "ROOT", root)
    monkeypatch.setattr(check_conventions, "EXTRACTOR_DIRS", extractor_dirs)


def test_duckdb_connect_detector_is_alias_aware():
    assert check_conventions.duckdb_connect_lines("import duckdb\n\ndef q():\n    return duckdb.connect()\n") == [4]
    assert check_conventions.duckdb_connect_lines("import duckdb as ddb\nc = ddb.connect(':memory:')\n") == [2]
    assert check_conventions.duckdb_connect_lines("from duckdb import connect as c\nx = c()\n") == [2]
    compliant = (
        "import duckdb\n"
        '"""duckdb.connect() is banned here."""\n'
        "def q(conn: duckdb.DuckDBPyConnection):\n"
        "    # never duckdb.connect() in a query\n"
        "    return conn.execute('select 1').fetchall()\n"
    )
    assert check_conventions.duckdb_connect_lines(compliant) == []


def test_adhoc_duckdb_connect_reports_file_line_and_fix(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "dail_tracker_core/queries/sub/new.py", "import duckdb\n\nconn = duckdb.connect()\n")
    _plant(tmp_path, "dail_tracker_core/queries/ok.py", "def q(conn):\n    return conn.sql('select 1')\n")
    violations, stale = check_conventions._adhoc_duckdb_connect()
    assert stale == []
    assert len(violations) == 1
    assert violations[0].startswith("[adhoc-duckdb-connect] dail_tracker_core/queries/sub/new.py:3 — ")
    assert "dail_tracker_core.connections" in violations[0]


def test_new_extractor_without_test_fails_and_either_test_name_passes(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_EXTRACTOR_WITHOUT_TEST", {"extractors/old_extract.py"})
    monkeypatch.setattr(check_conventions, "EXTRACTOR_TEST_ALIASES", {})
    for name in ("old", "new", "long", "short"):
        _plant(tmp_path, f"extractors/{name}_extract.py", "")
    _plant(tmp_path, "planning/civic/extractors/civic_extract.py", "")
    _plant(tmp_path, "extractors/helper.py", "")  # not an *_extract.py: out of scope
    _plant(tmp_path, "test/extractors/test_long_extract.py", "")
    _plant(tmp_path, "test/extractors/test_short.py", "")
    violations, stale = check_conventions._extractors_without_tests()
    assert stale == []
    assert [v.split(" — ")[0] for v in violations] == [
        "[extractor-without-test] extractors/new_extract.py:1",
        "[extractor-without-test] planning/civic/extractors/civic_extract.py:1",
    ]
    assert "test/extractors/test_new_extract.py" in violations[0]

    _plant(tmp_path, "test/extractors/test_old_extract.py", "")
    _, stale = check_conventions._extractors_without_tests()
    assert stale and stale[0].startswith("[extractor-without-test] extractors/old_extract.py ")


def test_extractor_test_alias_counts_only_when_the_aliased_test_exists(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_EXTRACTOR_WITHOUT_TEST", set())
    monkeypatch.setattr(
        check_conventions, "EXTRACTOR_TEST_ALIASES", {"extractors/odd_extract.py": "test/other/test_odd_sentinels.py"}
    )
    _plant(tmp_path, "extractors/odd_extract.py", "")
    # each extractor root must hold a scanned file (an empty root is its own violation), so populate the second
    _plant(tmp_path, "planning/civic/extractors/civic_extract.py", "")
    _plant(tmp_path, "test/extractors/test_civic_extract.py", "")
    violations, _ = check_conventions._extractors_without_tests()
    assert len(violations) == 1
    _plant(tmp_path, "test/other/test_odd_sentinels.py", "")
    violations, _ = check_conventions._extractors_without_tests()
    assert violations == []


def test_pandas_in_core_ratchet(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_PANDAS_IN_CORE", {"dail_tracker_core/old.py"})
    _plant(tmp_path, "dail_tracker_core/old.py", "import pandas as pd\n")
    _plant(tmp_path, "dail_tracker_core/queries/new.py", "import polars as pl\n\n\ndef f():\n    import pandas as pd\n")
    _plant(tmp_path, "dail_tracker_core/clean.py", "import polars as pl\n# pandas only in utility/\n")
    violations, stale = check_conventions._pandas_in_core()
    assert stale == []
    assert len(violations) == 1
    assert violations[0].startswith("[pandas-in-core] dail_tracker_core/queries/new.py:5 — ")
    assert "utility/" in violations[0]


def test_inline_style_detector_reads_string_literals_only():
    planted = "import streamlit as st\nst.html(f'<div style=\"color:{c}\">x</div><b style=\\'x\\'>y</b>')\n"
    assert check_conventions.inline_style_lines(planted) == [2, 2]
    compliant = (
        '"""Never write style="..." inline."""\n'
        "import streamlit as st\n"
        "st.html('<div class=\"dt-card\">x</div>')\n"
        "ax.text(0, 0, 'x', style='italic')\n"
        '# a comment with style="color:red"\n'
        "st.html('<p data-style=\"x\">y</p>')\n"
    )
    assert check_conventions.inline_style_lines(compliant) == []


def test_inline_style_count_ratchet_blocks_growth_in_a_grandfathered_file(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_INLINE_STYLE", {"utility/pages_code/old.py": 1})
    _plant(tmp_path, "utility/pages_code/old.py", "a = '<i style=\"x\">'\nb = '<i style=\"y\">'\n")
    _plant(tmp_path, "utility/pages_code/sub/new.py", "a = '<i style=\"x\">'\n")
    _plant(tmp_path, "utility/pages_code/clean.py", "a = '<i class=\"dt-x\">'\n")
    violations, stale = check_conventions._inline_style()
    assert stale == []
    assert [v.split(" — ")[0] for v in violations] == [
        "[inline-style] utility/pages_code/old.py:1,2",
        "[inline-style] utility/pages_code/sub/new.py:1",
    ]
    assert "utility/static/dailtracker.css" in violations[0]

    _plant(tmp_path, "utility/pages_code/old.py", "a = 1\n")
    violations, stale = check_conventions._inline_style()
    assert len(violations) == 1
    assert stale and "remove the entry" in stale[0]


def test_custom_js_detector():
    assert check_conventions.custom_js_lines("import streamlit as st\nst.html('<script>alert(1)</script>')\n") == [2]
    assert check_conventions.custom_js_lines(
        "import streamlit.components.v1 as components\ncomponents.html('x')\n"
    ) == [2]
    assert check_conventions.custom_js_lines("import streamlit as st\nst.components.v1.html('x')\n") == [2]
    assert check_conventions.custom_js_lines("from streamlit.components.v1 import html\nhtml('x')\n") == [2]
    compliant = (
        "from ui import components\n"
        "import streamlit as st\n"
        "# Streamlit strips <script> outright\n"
        "components.html_card('x')\n"
        "st.html('<div class=\"dt-x\">y</div>')\n"
        "st.components.v2.component('dt_x', js='')\n"
    )
    assert check_conventions.custom_js_lines(compliant) == []


def test_custom_js_allows_only_the_component_module(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "JS_COMPONENT_MODULES", {"utility/ui/spa.py"})
    script = "import streamlit as st\nst.html('<SCRIPT src=x></SCRIPT>')\n"
    _plant(tmp_path, "utility/ui/spa.py", script)
    _plant(tmp_path, "utility/pages_code/page.py", script)
    _plant(tmp_path, "utility/ui/panel.py", "import streamlit.components.v1 as stc\nstc.html('x')\n")
    violations, _ = check_conventions._custom_js()
    assert [v.split(" — ")[0] for v in violations] == [
        "[custom-js] utility/pages_code/page.py:2",
        "[custom-js] utility/ui/panel.py:2",
    ]
    assert "st.components.v2.component" in violations[0]


def test_fuzzy_match_detector():
    planted = (
        "import difflib\n"
        "from difflib import SequenceMatcher as SM\n"
        "m = difflib.get_close_matches(name, roster, n=1, cutoff=0.6)\n"
        "r = SM(None, a, b).ratio()\n"
        "from rapidfuzz import process\n"
        "import jellyfish\n"
        "sql = 'select * from a join b on jaro_winkler_similarity(a.name, b.name) > 0.9'\n"
    )
    assert check_conventions.fuzzy_match_lines(planted) == [3, 4, 5, 6, 7]
    compliant = (
        '"""A difflib.get_close_matches fold merged two councillors once."""\n'
        "import difflib\n"
        "from shared.normalise_join_key import normalise_df_td_name\n"
        "# difflib.SequenceMatcher is banned here\n"
        "d = difflib.unified_diff(a, b)\n"
        "hit = roster.get(key)\n"
    )
    assert check_conventions.fuzzy_match_lines(compliant) == []


def test_fuzzy_name_match_ratchet_counts_per_file(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_FUZZY_NAME_MATCH", {"extractors/old_extract.py": 1})
    one = "import difflib\nx = difflib.SequenceMatcher(None, a, b)\n"
    _plant(tmp_path, "extractors/old_extract.py", one + "y = difflib.get_close_matches(n, names, cutoff=0.6)\n")
    _plant(tmp_path, "planning/civic/extractors/new.py", one)
    violations, stale = check_conventions._fuzzy_name_matching()
    assert stale == []
    assert [v.split(" — ")[0] for v in violations] == [
        "[fuzzy-name-match] extractors/old_extract.py:2,3",
        "[fuzzy-name-match] planning/civic/extractors/new.py:2",
    ]
    assert "4d1f7e4a30" in violations[0] and "shared.normalise_join_key" in violations[0]


def test_new_rules_hold_on_todays_tree():
    for check in check_conventions.NEW_RULE_CHECKS:
        violations, _ = check()
        assert violations == [], f"{check.__name__}:\n" + "\n".join(violations)


# ── an empty scan is a violation, never a silent pass ─────────────────────────

_RULE_ROOTS = ("dail_tracker_core/queries", "utility/pages_code", "utility/ui")


@pytest.mark.parametrize("check", check_conventions.NEW_RULE_CHECKS, ids=lambda check: check.__name__)
def test_a_new_rule_with_a_missing_scan_root_fails(tmp_path, monkeypatch, check):
    monkeypatch.setattr(check_conventions, "ROOT", tmp_path)
    monkeypatch.setattr(check_conventions, "EXTRACTOR_DIRS", (tmp_path / "extractors", tmp_path / "planning/x"))
    violations, _ = check()
    assert violations and all("the scan root is missing" in v for v in violations), violations


@pytest.mark.parametrize("check", check_conventions.NEW_RULE_CHECKS, ids=lambda check: check.__name__)
def test_a_new_rule_that_scans_zero_files_fails(tmp_path, monkeypatch, check):
    _repoint(monkeypatch, tmp_path)
    for rel in _RULE_ROOTS:
        (tmp_path / rel).mkdir(parents=True)
    violations, _ = check()
    assert len(violations) == 1 and "zero files scanned" in violations[0], violations


_TWO_ROOT_PLANTS = {
    # check name: (its rule tag, a file that populates only the first root, the empty second root)
    "_extractors_without_tests": ("extractor-without-test", "extractors/a_extract.py", "planning/civic/extractors/"),
    "_fuzzy_name_matching": ("fuzzy-name-match", "extractors/a_extract.py", "planning/civic/extractors/"),
    "_extractor_rules": ("extractor-rules", "extractors/a_extract.py", "planning/civic/extractors/"),
    "_custom_js": ("custom-js", "utility/pages_code/page.py", "utility/ui/"),
}


@pytest.mark.parametrize("name", sorted(_TWO_ROOT_PLANTS))
def test_a_populated_root_does_not_hide_an_empty_one(tmp_path, monkeypatch, name):
    # Review 2026-12-10: the zero-file check summed both roots, so one populated root hid an empty one.
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_EXTRACTOR_WITHOUT_TEST", set())
    for rel in _RULE_ROOTS:
        (tmp_path / rel).mkdir(parents=True, exist_ok=True)
    rule, planted, empty_root = _TWO_ROOT_PLANTS[name]
    _plant(tmp_path, planted, "x = 1\n")
    _plant(tmp_path, "test/extractors/test_a_extract.py", "")
    violations, _ = getattr(check_conventions, name)()
    assert [v.split(" — ")[0] for v in violations] == [f"[{rule}] {empty_root}"]
    assert "zero files scanned" in violations[0]


def test_the_extractor_rules_need_both_roots(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "extractors/a_extract.py", "x = 1\n")
    _plant(tmp_path, "planning/civic/extractors/b_extract.py", "x = 1\n")
    violations, _ = check_conventions._extractor_rules()
    assert violations == []
    (tmp_path / "planning/civic/extractors/b_extract.py").unlink()
    (tmp_path / "planning/civic/extractors").rmdir()
    violations, _ = check_conventions._extractor_rules()
    assert [v.split(" — ")[0] for v in violations] == ["[extractor-rules] planning/civic/extractors/"]
    assert "the scan root is missing" in violations[0]


def test_one_missing_extractor_root_fails_even_when_the_other_has_files(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_EXTRACTOR_WITHOUT_TEST", set())
    _plant(tmp_path, "extractors/a_extract.py", "")
    _plant(tmp_path, "test/extractors/test_a_extract.py", "")
    (tmp_path / "planning/civic/extractors").rmdir()
    violations, _ = check_conventions._extractors_without_tests()
    assert [v.split(" — ")[0] for v in violations] == ["[extractor-without-test] planning/civic/extractors/"]


# ── near-misses the first draft let through ───────────────────────────────────


def test_duckdb_default_connection_calls_count_as_adhoc():
    assert check_conventions.duckdb_connect_lines(
        "import duckdb\n\ndef q():\n    a = duckdb.sql('select 1').pl()\n    return duckdb.execute('x').fetchall()\n"
    ) == [4, 5]
    assert check_conventions.duckdb_connect_lines("import duckdb as d\nd.sql('select 1')\n") == [2]
    assert check_conventions.duckdb_connect_lines("from duckdb import sql as q\nq('select 1')\n") == [2]
    assert check_conventions.duckdb_connect_lines("from duckdb import *\nconn = connect()\n") == [2]
    compliant = "def q(conn):\n    conn.sql('select 1')\n    return conn.execute('select 2').fetchall()\n"
    assert check_conventions.duckdb_connect_lines(compliant) == []


def test_adhoc_duckdb_rule_reports_a_default_connection_query(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "dail_tracker_core/queries/q.py", "import duckdb\n\nrows = duckdb.sql('select 1').fetchall()\n")
    violations, _ = check_conventions._adhoc_duckdb_connect()
    assert [v.split(" — ")[0] for v in violations] == ["[adhoc-duckdb-connect] dail_tracker_core/queries/q.py:3"]
    assert "default connection" in violations[0]


_DEFAULT_CONNECTION_CALLS = (
    "query",
    "read_parquet",
    "read_csv",
    "read_json",
    "from_df",
    "from_arrow",
    "table",
    "view",
    "values",
    "default_connection",
    "cursor",
)


@pytest.mark.parametrize("call", _DEFAULT_CONNECTION_CALLS)
def test_every_module_level_duckdb_call_counts_as_adhoc(call):
    # Review 2026-12-10: only connect, sql and execute were caught; these run on the default connection too.
    assert check_conventions.duckdb_connect_lines(f"import duckdb\n\nrel = duckdb.{call}('x')\n") == [3]
    assert check_conventions.duckdb_connect_lines(f"import duckdb as d\nrel = d.{call}('x')\n") == [2]
    assert check_conventions.duckdb_connect_lines(f"from duckdb import {call} as f\nrel = f('x')\n") == [2]
    assert check_conventions.duckdb_connect_lines(f"def q(conn):\n    return conn.{call}('x')\n") == []


def test_adhoc_duckdb_rule_reports_a_module_level_read(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "dail_tracker_core/queries/q.py", "import duckdb\n\nrel = duckdb.read_parquet('x.parquet')\n")
    violations, _ = check_conventions._adhoc_duckdb_connect()
    assert [v.split(" — ")[0] for v in violations] == ["[adhoc-duckdb-connect] dail_tracker_core/queries/q.py:3"]
    assert "duckdb.read_parquet" in violations[0]


def test_rule_file_jargon_reads_the_root_agents_file(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "AGENTS.md", "# Rules\n\nWe leverage the shared helper.\n\n| a table row may quote: utilize |\n")
    _plant(tmp_path, "CLAUDE.md", "@AGENTS.md\n")
    found = check_conventions._rule_file_jargon()
    assert [line.split(" — ")[0].split(": ")[0] for line in found] == ["AGENTS.md:3"]
    assert "leverage" in found[0]


def test_pandas_call_detector_counts_conversions_without_an_import():
    planted = (
        "def q(con, frame, table):\n"
        "    a = con.execute('select 1').df()\n"
        "    b = con.sql('select 2').fetchdf()\n"
        "    c = con.execute('select 3').fetch_df()\n"
        "    return a, b, c, frame.to_pandas(), table.to_pandas()\n"
    )
    assert check_conventions.pandas_call_lines(planted) == [2, 3, 4, 5, 5]
    compliant = (
        '"""Never call .df() here."""\n'
        "def q(con):\n"
        "    # .to_pandas() belongs in utility/\n"
        "    df = con.sql('select 1').pl()\n"
        "    return df.height, con.df\n"
    )
    assert check_conventions.pandas_call_lines(compliant) == []


def test_pandas_call_count_ratchet_blocks_growth(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_PANDAS_CALLS_IN_CORE", {"dail_tracker_core/old.py": 1})
    _plant(tmp_path, "dail_tracker_core/old.py", "def f(c):\n    return c.sql('a').df(), c.sql('b').df()\n")
    _plant(tmp_path, "dail_tracker_core/queries/new.py", "def f(frame):\n    return frame.to_pandas()\n")
    _plant(tmp_path, "dail_tracker_core/clean.py", "def f(c):\n    return c.sql('a').pl()\n")
    violations, stale = check_conventions._pandas_calls_in_core()
    assert stale == []
    assert [v.split(" — ")[0] for v in violations] == [
        "[pandas-call-in-core] dail_tracker_core/old.py:2,2",
        "[pandas-call-in-core] dail_tracker_core/queries/new.py:2",
    ]
    assert "utility/" in violations[0]


def test_fuzzy_matcher_after_a_star_import_counts():
    assert check_conventions.fuzzy_match_lines("from difflib import *\nm = get_close_matches(a, b)\n") == [2]
    assert check_conventions.fuzzy_match_lines("from difflib import *\nd = unified_diff(a, b)\n") == []


def test_new_rule_baselines_name_files_not_patterns():
    baselines = [
        check_conventions.BASELINE_EXTRACTOR_WITHOUT_TEST,
        check_conventions.BASELINE_PANDAS_IN_CORE,
        set(check_conventions.BASELINE_PANDAS_CALLS_IN_CORE),
        set(check_conventions.BASELINE_INLINE_STYLE),
        set(check_conventions.BASELINE_FUZZY_NAME_MATCH),
        check_conventions.JS_COMPONENT_MODULES,
        check_conventions.BASELINE_PIPELINE_SANDBOX_IMPORTS,
    ]
    for baseline in baselines:
        for rel in baseline:
            assert rel.endswith(".py") and not any(ch in rel for ch in "*?[]"), rel


# -- R21: the pipeline_sandbox/ import boundary --

# The rule tag ends where the separator every rule prints begins.
RULE_END = f" {check_conventions._EM_DASH} "


def test_module_import_detector_catches_each_form():
    planted = (
        "import pipeline_sandbox\n"
        "import pipeline_sandbox.new_sources.abp as abp\n"
        "from pipeline_sandbox import scratch_batch\n"
        "from pipeline_sandbox.council_minutes.consolidate import doc_type\n"
        "import importlib\n"
        "m = importlib.import_module('pipeline_sandbox.x')\n"
        "from importlib import import_module\n"
        "n = import_module('pipeline_sandbox')\n"
        "o = __import__('pipeline_sandbox.y')\n"
        "def f():\n"
        "    from pipeline_sandbox import z\n"
    )
    assert check_conventions.module_import_lines(planted, "pipeline_sandbox") == [1, 2, 3, 4, 6, 8, 9, 11]
    compliant = (
        '"""pipeline_sandbox is never imported here."""\n'
        "# import pipeline_sandbox\n"
        "import pipeline_sandboxed\n"
        "from pipeline import main\n"
        "from . import pipeline_sandbox\n"
        "path = 'pipeline_sandbox/scratch_batch.py'\n"
        "m = importlib.import_module(name)\n"
    )
    assert check_conventions.module_import_lines(compliant, "pipeline_sandbox") == []
    assert check_conventions.module_import_lines(compliant, "pipeline") == [4]
    assert check_conventions.module_import_lines("import pipeline_sandbox.pipeline\n", "pipeline") == []


def test_module_import_detector_reads_the_name_keyword():
    # Review 2026-12-10: only the first positional argument was read.
    planted = (
        "from importlib import import_module\n"
        "m = import_module(name='pipeline_sandbox.x')\n"
        "n = __import__(name='pipeline_sandbox')\n"
        "o = import_module(package='pkg', name='pipeline_sandbox.y')\n"
    )
    assert check_conventions.module_import_lines(planted, "pipeline_sandbox") == [2, 3, 4]
    compliant = "m = import_module(name=name)\nn = import_module(package='pipeline_sandbox')\n"
    assert check_conventions.module_import_lines(compliant, "pipeline_sandbox") == []


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, stdin=subprocess.DEVNULL)


def test_pipeline_sandbox_boundary_reads_the_files_git_lists(tmp_path, monkeypatch):
    # Review 2026-12-10: a filesystem walk read 35,394 files in ignored scratch trees and reported 13 of them.
    _repoint(monkeypatch, tmp_path)
    _git(tmp_path, "init", "-q")
    _plant(tmp_path, ".gitignore", "scratch/\n")
    _plant(tmp_path, "pipeline_sandbox/trial.py", "x = 1\n")
    _plant(tmp_path, "extractors/a_extract.py", "import pipeline_sandbox\n")  # tracked
    _plant(tmp_path, "extractors/gone_extract.py", "import pipeline_sandbox\n")  # tracked, then off disk
    _git(tmp_path, "add", "pipeline_sandbox/trial.py", "extractors/a_extract.py", "extractors/gone_extract.py")
    (tmp_path / "extractors" / "gone_extract.py").unlink()
    _plant(tmp_path, "tools/new_probe.py", "import pipeline_sandbox\n")  # untracked, no ignore rule covers it
    _plant(tmp_path, "scratch/old_probe.py", "import pipeline_sandbox\n")  # ignored
    _plant(tmp_path, "planning/civic/sandbox/probe.py", "import pipeline_sandbox\n")  # a sandbox outside the line
    violations, stale = check_conventions._pipeline_sandbox_boundary()
    assert [v.split(RULE_END)[0] for v in violations] == [
        "[pipeline-sandbox-boundary] extractors/a_extract.py:1",
        "[pipeline-sandbox-boundary] planning/civic/sandbox/probe.py:1",
        "[pipeline-sandbox-boundary] tools/new_probe.py:1",
    ]
    assert stale == []


def test_pipeline_sandbox_boundary_walks_a_tree_git_does_not_hold(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "pipeline_sandbox/trial.py", "x = 1\n")
    _plant(tmp_path, "scratch/old_probe.py", "import pipeline_sandbox\n")
    assert check_conventions._git_modules(tmp_path) is None
    violations, _ = check_conventions._pipeline_sandbox_boundary()
    assert [v.split(RULE_END)[0] for v in violations] == ["[pipeline-sandbox-boundary] scratch/old_probe.py:1"]


def test_the_sandbox_boundary_prints_one_note_when_it_walks_instead_of_asking_git(tmp_path, monkeypatch, capsys):
    # Review 2026-12-10: the fall back to a folder walk was silent.
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "pipeline_sandbox/trial.py", "x = 1\n")
    _plant(tmp_path, "extractors/a_extract.py", "x = 1\n")
    check_conventions._pipeline_sandbox_boundary()
    notes = capsys.readouterr().out.splitlines()
    assert len(notes) == 1 and notes[0].startswith("NOTE  [pipeline-sandbox-boundary] ")
    assert "is not a git checkout, so R21 walks the folder instead" in notes[0]
    (tmp_path / ".git").write_text("gitdir: no/such/folder\n", encoding="utf-8")  # git ls-files now fails
    check_conventions._pipeline_sandbox_boundary()
    (note,) = capsys.readouterr().out.splitlines()
    assert "is a git checkout but git ls-files failed, so R21 walks the folder instead" in note
    (tmp_path / ".git").unlink()
    _git(tmp_path, "init", "-q")
    check_conventions._pipeline_sandbox_boundary()
    assert capsys.readouterr().out == ""


def test_pipeline_sandbox_boundary_reports_both_directions(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    monkeypatch.setattr(check_conventions, "BASELINE_PIPELINE_SANDBOX_IMPORTS", {"extractors/old_extract.py"})
    _plant(tmp_path, "pipeline.py", "def main():\n    return 0\n")
    _plant(tmp_path, "extractors/a_extract.py", "import os\n\nfrom pipeline_sandbox.trial import run\n")
    _plant(tmp_path, "extractors/old_extract.py", "import os\n")
    _plant(tmp_path, "test/test_trial.py", "from pipeline_sandbox.trial import run\n")
    _plant(tmp_path, "planning/product/core/x.py", "import pipeline_sandbox\n")
    _plant(tmp_path, "pipeline_sandbox/trial.py", "import pipeline\n\n\ndef run():\n    return pipeline.main()\n")
    _plant(tmp_path, "pipeline_sandbox/peer.py", "from pipeline_sandbox.trial import run\n")
    violations, stale = check_conventions._pipeline_sandbox_boundary()
    assert [v.split(RULE_END)[0] for v in violations] == [
        "[pipeline-sandbox-boundary] extractors/a_extract.py:3",
        "[pipeline-sandbox-boundary] pipeline_sandbox/trial.py:1",
    ]
    assert "promote the code you need into a live package" in violations[0]
    assert "read the parquet or CSV the pipeline writes" in violations[1]
    assert stale == [
        f"[pipeline-sandbox-boundary] extractors/old_extract.py no longer offends{RULE_END}"
        "remove it from BASELINE_PIPELINE_SANDBOX_IMPORTS"
    ]


def test_pipeline_sandbox_boundary_needs_the_sandbox_root(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "pipeline.py", "x = 1\n")
    violations, _ = check_conventions._pipeline_sandbox_boundary()
    assert [v.split(RULE_END)[0] for v in violations] == ["[pipeline-sandbox-boundary] pipeline_sandbox/"]
    assert "the scan root is missing" in violations[0]
    (tmp_path / "pipeline_sandbox").mkdir()
    violations, _ = check_conventions._pipeline_sandbox_boundary()
    assert len(violations) == 1 and "zero files scanned" in violations[0], violations


def test_pipeline_sandbox_boundary_fails_when_the_repository_walk_finds_nothing(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "pipeline_sandbox/trial.py", "x = 1\n")
    _plant(tmp_path, "test/test_trial.py", "x = 1\n")
    violations, _ = check_conventions._pipeline_sandbox_boundary()
    assert [v.split(RULE_END)[0] for v in violations] == ["[pipeline-sandbox-boundary] ./"]
    assert "zero files scanned" in violations[0]


def test_the_sandbox_boundary_runs_in_the_ratchet(monkeypatch, capsys):
    monkeypatch.setattr(
        check_conventions, "_pipeline_sandbox_boundary", lambda: (["[pipeline-sandbox-boundary] planted"], [])
    )
    assert check_conventions.main() == 1
    assert "FAIL  [pipeline-sandbox-boundary] planted" in capsys.readouterr().out


def test_commit_hygiene_guards_the_sandbox_baseline_and_scope():
    from tools import check_commit_hygiene as hygiene

    source = Path(check_conventions.__file__).read_text(encoding="utf-8")
    found = hygiene.baseline_constants("tools/check_conventions.py", source)
    assert {"BASELINE_PIPELINE_SANDBOX_IMPORTS", "SANDBOX_BOUNDARY_SKIP", "_BOUNDARY_SKIP_NAMES"} <= set(found)


def test_parquet_zstd_policy_catches_planted_non_zstd_writers():
    assert check_conventions.parquet_zstd_violations("df.sink_parquet('x.parquet')\n", "extractors/new.py")
    assert check_conventions.parquet_zstd_violations("pq.ParquetWriter(p, schema)\n", "extractors/new.py")
    assert check_conventions.parquet_zstd_violations("pq.write_table(t, p)\n", "extractors/new.py")
    assert check_conventions.parquet_zstd_violations(
        "pq.write_table(t, p, compression='snappy')\n", "extractors/new.py"
    )
    assert check_conventions.parquet_zstd_violations(
        "con.execute(\"COPY t TO 'x.parquet' (FORMAT PARQUET)\")\n", "api/routers/exports.py"
    )
    assert check_conventions.parquet_zstd_violations(
        "con.execute(\"ATTACH 'ducklake:cat.ducklake' AS h\")\n", "services/new_lake.py"
    )


def test_parquet_zstd_policy_accepts_compliant_zstd_writers():
    ok = [
        ("pq.ParquetWriter(p, schema, compression='zstd', write_statistics=True)\n", "extractors/ok.py"),
        ("pq.write_table(t, p, compression='zstd')\n", "extractors/ok.py"),
        (
            "def f(compression: str = 'zstd'):\n    pq.ParquetWriter(p, schema, compression=compression)\n",
            "services/ok.py",
        ),
        ("con.execute(\"COPY t TO 'x.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)\")\n", "api/routers/exports.py"),
        ("df.sink_parquet(tmp, **opts)\n", "services/parquet_io.py"),
    ]
    for src, rel in ok:
        assert check_conventions.parquet_zstd_violations(src, rel) == [], (rel, src)


def test_parquet_zstd_policy_scans_active_repo_files(tmp_path, monkeypatch):
    _repoint(monkeypatch, tmp_path)
    _plant(tmp_path, "extractors/bad_extract.py", "import pyarrow.parquet as pq\npq.write_table(t, 'out.parquet')\n")
    _plant(
        tmp_path,
        "services/ok.py",
        "import pyarrow.parquet as pq\npq.write_table(t, 'out.parquet', compression='zstd')\n",
    )
    violations = check_conventions._parquet_zstd_policy()
    assert len(violations) == 1
    assert violations[0].startswith("extractors/bad_extract.py:2:")
