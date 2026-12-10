"""The logic firewall's ban on raw parquet reads and view registration in SQL string literals.

Pages query registered views only. read_parquet(...), parquet_scan(...) and CREATE VIEW in a SQL
string are each reported, in every file the firewall scans.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools import check_streamlit_logic_firewall as firewall


def _codes(tmp_path: Path, source: str) -> list[tuple[int, str]]:
    page = tmp_path / "page.py"
    page.write_text(source, encoding="utf-8")
    return [(v.line, v.code) for v in firewall.check_file(page)]


@pytest.mark.parametrize(
    "source",
    [
        "rows = con.sql(\"SELECT * FROM read_parquet('data/gold/x.parquet')\").df()\n",
        "rows = con.sql(f\"SELECT name FROM read_parquet('{path}') WHERE x = 1\").df()\n",
        "rows = con.sql(\"SELECT * FROM parquet_scan('x.parquet')\").df()\n",
        "con.execute('CREATE VIEW v_page AS SELECT 1')\n",
        "con.execute('create or replace temp view v_page as select 1')\n",
        "con.execute(f'CREATE TEMPORARY VIEW {name} AS SELECT * FROM t')\n",
        "con.execute(f'CREATE VIEW IF NOT EXISTS {schema}.v AS SELECT 1')\n",
        'con.execute("CREATE VIEW main.v_page AS SELECT 1")\n',
        "con.execute('CREATE VIEW v_page (a, b) AS SELECT 1, 2')\n",
        "con.execute('CREATE VIEW \"page view\" AS SELECT 1')\n",
        "SQL = 'read_parquet (?)'\n",
        # Review 2026-12-10: a schema-qualified quoted name, and text assembled by + or by a literal .join().
        "con.execute('CREATE VIEW main.\"v\" AS SELECT 1')\n",
        'con.execute(\'CREATE VIEW "main"."v" AS WITH x AS (SELECT 1) SELECT * FROM x\')\n',
        "con.execute('CREATE OR REPLACE VIEW ' + name + ' AS SELECT 1')\n",
        "con.execute(f'CREATE VIEW {name} ' + 'AS SELECT 1')\n",
        "con.execute(' '.join(['CREATE VIEW', name, 'AS', sql]))\n",
        "con.execute(' '.join(('CREATE TEMP VIEW', name, 'AS (', sql, ')')))\n",
        "con.execute('select * from read_' + 'parquet(x)')\n",
        "con.execute('CREATE VIEW v AS ' + body)\n",
        "con.execute('CREATE VIEW v AS VALUES (1)')\n",
        # Review 2026-12-10 (round 3): a comment between AS and the SQL hid the view (the shape of
        # sql_views/member/member_registry.sql:14-15), and DuckDB's PIVOT and SUMMARIZE were not read as SQL.
        (
            'con.execute("""\nCREATE OR REPLACE TEMP VIEW v_page AS\n-- members in office only\n'
            'SELECT name, party FROM v_member_registry WHERE in_office\n""")\n'
        ),
        "con.execute('CREATE VIEW v_page AS /* note */ SELECT 1')\n",
        "con.execute('CREATE VIEW v_page AS PIVOT t ON c USING sum(x)')\n",
        "con.execute('CREATE VIEW v_page AS SUMMARIZE t')\n",
        # Review 2026-12-10 (round 4): DuckDB's other pivot statements, and a line comment that ends the text.
        "con.execute('CREATE VIEW v_page AS UNPIVOT t ON a, b INTO NAME k VALUE v')\n",
        "con.execute('CREATE VIEW v_page AS PIVOT_WIDER t ON c IN (1, 2) USING sum(x)')\n",
        "con.execute('CREATE VIEW v_page AS PIVOT_LONGER t ON a, b')\n",
        "SQL = 'CREATE VIEW v_page AS -- body appended below'\n",
        "con.execute('CREATE VIEW v_page AS FROM t SELECT a')\n",
        "con.execute('CREATE VIEW v_page AS TABLE t')\n",
        # Review 2026-12-10 (round 5): an empty line comment, an empty block comment, a block comment over two
        # lines with stars inside, four comment lines, and a tab after AS.
        "con.execute('CREATE VIEW v_page AS --\\nSELECT 1')\n",
        "con.execute('CREATE VIEW v_page AS /**/ SELECT 1')\n",
        "con.execute('CREATE VIEW v_page AS /** one\\n * two */ SELECT 1')\n",
        (
            'con.execute("""\n    CREATE OR REPLACE VIEW v_page AS\n    -- note 1\n    -- note 2\n    -- note 3\n'
            '    -- note 4\n    SELECT 1\n""")\n'
        ),
        "con.execute('CREATE VIEW v_page AS\\tSELECT 1')\n",
        # A %s placeholder after AS, and a view after an earlier `create view ... as` that is prose.
        "con.execute('CREATE VIEW %s AS %s' % (name, sql))\n",
        "con.execute('-- create view helpers as needed\\nCREATE VIEW v_page AS SELECT 1')\n",
        # Each CREATE starts a head of its own: a view after another statement's CREATE, and a view written inside
        # an earlier head's column list.
        "con.execute('CREATE TABLE t (a INT); CREATE VIEW v_page AS SELECT a FROM t')\n",
        "con.execute('CREATE VIEW v (CREATE VIEW v_page AS SELECT 1) AS x')\n",
    ],
)
def test_each_forbidden_form_is_reported(tmp_path, source):
    assert (1, "SQL_SOURCE") in _codes(tmp_path, source)


@pytest.mark.parametrize(
    "text",
    ["CREATE VIEW v AS /* " * 5000, "CREATE VIEW v AS -- " * 5000 + "\nzzz"],
    ids=["block comments", "line comments"],  # the 100 kB text as an id overflows PYTEST_CURRENT_TEST
)
def test_a_long_run_of_unclosed_comments_is_scanned_quickly(tmp_path, text):
    # Review 2026-12-10 (round 4): each CREATE's lookahead ran through every later comment, 5 to 10 s here.
    started = time.perf_counter()
    _codes(tmp_path, f"SQL = {text!r}\n")
    assert time.perf_counter() - started < 4


@pytest.mark.parametrize(
    "text",
    [
        "/* CREATE VIEW v AS /* x */ " * 3600 + "zzz",
        "-- CREATE VIEW v AS --\n" * 4400 + "zzz",
        "-- CREATE VIEW v_name AS\n-- SELECT a, b FROM t;\n" * 2000 + "INSERT INTO x VALUES (1)",
    ],
    ids=["block comments", "line comments", "commented-out script"],
)
def test_a_long_chain_of_closed_comments_is_scanned_quickly(tmp_path, text):
    # Review 2026-12-10 (round 5): each CREATE ... AS read on through every later closed comment to the text that
    # ends the chain, 3 to 11 s at 100 kB. The window after AS bounds the reading.
    started = time.perf_counter()
    _codes(tmp_path, f"SQL = {text!r}\n")
    assert time.perf_counter() - started < 2


@pytest.mark.parametrize(("before", "after"), [("/*", "*/ "), ("--", "\n")], ids=["block comment", "line comment"])
def test_sql_is_read_only_when_it_starts_inside_the_window_after_as(tmp_path, before, after):
    # The window that keeps the scan linear is the limit the module docstring states: SQL that starts 2,000 or
    # more characters after AS is not seen. Here a space and one comment make a run of `run` characters.
    for run, expected in ((1999, [(1, "SQL_SOURCE")]), (2000, [])):
        comment = before + "x" * (run - 1 - len(before) - len(after)) + after
        assert len(" " + comment) == run
        text = "CREATE VIEW v AS " + comment + "SELECT 1"
        assert _codes(tmp_path, f"SQL = {text!r}\n") == expected, run


def test_a_nested_block_comment_after_as_is_a_documented_miss(tmp_path):
    # DuckDB nests block comments, but here a block comment ends at its first */, so ` c */ SELECT 1` follows it
    # and `c` is not SQL. The module docstring names this miss.
    assert _codes(tmp_path, "con.execute('CREATE VIEW v AS /* a /* b */ c */ SELECT 1')\n") == []


def test_an_f_string_view_is_reported_once(tmp_path):
    assert _codes(tmp_path, "con.execute(f'CREATE VIEW v AS SELECT * FROM {table}')\n") == [(1, "SQL_SOURCE")]
    assert _codes(tmp_path, "con.execute(f'CREATE VIEW {name} AS SELECT 1')\n") == [(1, "SQL_SOURCE")]


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("con.execute('CREATE OR REPLACE VIEW ' + name + ' AS SELECT 1')\n", [(1, "SQL_SOURCE")]),
        ("con.execute(' '.join(['CREATE VIEW', name, 'AS', sql]))\n", [(1, "SQL_SOURCE")]),
        ("con.execute('CREATE VIEW v AS SELECT 1' + where)\n", [(1, "SQL_SOURCE")]),  # the literal alone matches
        ("con.execute(f'CREATE VIEW {v} AS SELECT 1' + ' WHERE x')\n", [(1, "SQL_SOURCE")]),
        ("sql = (\n    'CREATE VIEW '\n    + name\n    + ' AS SELECT 1'\n)\n", [(2, "SQL_SOURCE")]),
        ("sql = ('CREATE VIEW ' + name + ' AS SELECT 1')  # logic_firewall: display_only\n", []),
    ],
)
def test_an_assembled_view_is_reported_once(tmp_path, source, expected):
    assert _codes(tmp_path, source) == expected


@pytest.mark.parametrize(
    "source",
    [
        '"""Forbidden here: read_parquet, parquet_scan, CREATE VIEW."""\n',
        "def f():\n    '''Never call read_parquet() from a page.'''\n",
        "# con.sql(\"SELECT * FROM read_parquet('x')\")\n",
        "label = 'A Direction can strike a zoning, never create one.'\n",
        # Review 2026-12-10: UI copy that names the action is not SQL.
        "if st.button('Create view'):\n    pass\n",
        "st.caption('Create view of the data as a table')\n",
        "st.button(f'Create view for {member}')\n",
        # Review 2026-12-10: what follows AS must be SQL, so this caption is UI copy.
        "st.caption('Pick a column to create view filters as needed')\n",
        "st.caption('Create view ' + label + ' as needed')\n",
        # A block comment ends at its first */, so the text after it decides: here it is prose.
        "st.caption('Create view x as /* a */ needed /* b */ select')\n",
        # Review 2026-12-10 (round 5): a lone - or / after `as` opens no comment, and a statement word must end
        # where the word after `as` ends.
        "st.caption('Create view sales as - see the note')\n",
        "st.caption('Create view sales as / see the note */')\n",
        "st.caption('Create view sales as withdrawn')\n",
        "label = ' '.join(['Create view', name])\n",
        "rows = con.sql('SELECT * FROM v_registered WHERE x = ?', [x]).df()\n",
        "frame = load_parquet_view(con)\n",
    ],
)
def test_prose_comments_and_registered_view_queries_pass(tmp_path, source):
    assert _codes(tmp_path, source) == []


def test_a_planted_page_fails_the_run_with_file_line_and_fix(tmp_path, capsys):
    pages = tmp_path / "pages_code"
    pages.mkdir()
    (pages / "clean.py").write_text("rows = con.sql('SELECT a FROM v_x').df()\n", encoding="utf-8")
    (pages / "bad.py").write_text(
        "import streamlit as st\n\nrows = con.sql(\"SELECT * FROM read_parquet('x.parquet')\").df()\n",
        encoding="utf-8",
    )
    assert firewall.main(["prog", str(pages)]) == 1
    out = capsys.readouterr().out
    assert "bad.py:3: [SQL_SOURCE] read_parquet(...) in SQL: query a registered view by name" in out
    assert "clean.py" not in out


def test_the_ban_also_holds_in_the_data_access_layer(tmp_path):
    data_access = tmp_path / "data_access"
    data_access.mkdir()
    module = data_access / "thing_data.py"
    module.write_text("def q(con):\n    return con.sql('CREATE VIEW v AS SELECT 1')\n", encoding="utf-8")
    assert [(v.line, v.code) for v in firewall.check_file(module)] == [(2, "SQL_SOURCE")]


def test_the_live_tree_passes(capsys):
    assert firewall.main(["prog"]) == 0, capsys.readouterr().out
