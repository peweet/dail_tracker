"""Planted violations for the same offline lint that checks tracked SQL views."""

import pytest

from tools import check_money_grain_sums as lint

pytest.importorskip("sqlglot")

GRAINS = {"awards": "awarded", "payments": "payments", "ted_ie_awards": "ted"}


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT SUM(t.award_value_eur) FROM ted_ie_awards AS t",
        "SELECT SUM(estimated_value_eur) FROM read_parquet('ted_ie_tenders.parquet')",
        "SELECT SUM(award_value_eur) FROM read_parquet('ted_ie_winner_history.parquet')",
        "WITH a AS (SELECT * FROM awards) SELECT SUM(a.v+p.v) FROM a JOIN payments p ON a.id=p.id",
        "SELECT SUM(a.v)+SUM(p.v) FROM awards a JOIN payments p ON a.id=p.id",
        "SELECT v FROM (SELECT * FROM awards) a UNION ALL SELECT v FROM payments",
        "WITH a AS (SELECT * FROM awards) SELECT v FROM a UNION SELECT v FROM payments",
        "SELECT SUM(a.v+p.v) FROM awards a, payments p",
    ],
)
def test_mixed_or_notice_totals_fail(sql):
    errors, _ = lint.analyse(sql, "planted", GRAINS, {})
    assert errors and "parse" not in errors[0]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT SUM(a.v),SUM(p.v) FROM awards a JOIN payments p ON a.id=p.id",
        "SELECT SUM(t.lot_count) FROM ted_ie_awards t",
        "SELECT SUM(a.award_value_eur), COUNT(t.id) FROM awards a JOIN ted_ie_awards t ON a.id=t.id",
        "SELECT v FROM awards UNION SELECT v FROM awards",
        "SELECT (SELECT SUM(x.v) FROM awards x),(SELECT SUM(x.v) FROM payments x)",
        "SELECT SUM(a.v) FROM awards a JOIN (SELECT id FROM payments) p ON a.id=p.id",
    ],
)
def test_distinct_comparisons_and_counts_pass(sql):
    errors, _ = lint.analyse(sql, "control", GRAINS, {})
    assert errors == []


def test_declared_view_names_and_long_chains(tmp_path, monkeypatch, capsys):
    sql = tmp_path / "sql_views"
    sql.mkdir()
    facts = tmp_path / "facts.json"
    facts.write_text(
        '{"facts":{"awards":{"money_grain":"awarded"},"payments":{"money_grain":"payments"}}}', encoding="utf-8"
    )
    monkeypatch.setattr(lint, "FACT_CARDS", facts)
    monkeypatch.setattr(lint, "SQL_VIEWS", sql)
    monkeypatch.setattr(lint, "ROOT", tmp_path)
    for i in range(7):
        source = f"v_stage{i + 1}" if i < 6 else "awards"
        (sql / f"file{i}.sql").write_text(f"CREATE VIEW v_stage{i} AS SELECT v FROM {source}", encoding="utf-8")
    (sql / "bad.sql").write_text(
        "CREATE VIEW v_total AS SELECT v FROM v_stage0 UNION SELECT v FROM payments", encoding="utf-8"
    )
    assert lint.main() == 1
    assert "bad.sql: UNION mixes money grains" in capsys.readouterr().out


@pytest.mark.parametrize(
    "sql",
    [
        "WITH a AS (SELECT * FROM awards), p AS (SELECT * FROM payments) SELECT council FROM a UNION SELECT council FROM p",
        "SELECT a.v AS awarded, NULL::DOUBLE AS paid FROM awards a UNION ALL SELECT NULL,p.v FROM payments p",
        "SELECT SUM(CASE WHEN t.award_value_eur>0 THEN 1 ELSE 0 END) FROM ted_ie_awards t",
    ],
)
def test_non_money_and_separate_slots(sql):
    errors, _ = lint.analyse(sql, "comparison", GRAINS, {})
    assert errors == []


def test_relabelled_amounts_in_same_slot_are_still_money():
    sql = "SELECT v AS council FROM awards UNION SELECT v AS council FROM payments"
    errors, _ = lint.analyse(sql, "planted", GRAINS, {})
    assert any("UNION mixes" in e for e in errors)


@pytest.mark.parametrize("column,expected", [("paid", 0), ("awarded", 1)])
def test_comparison_view_keeps_column_origins(tmp_path, monkeypatch, column, expected):
    sql = tmp_path / "sql_views"
    sql.mkdir()
    facts = tmp_path / "facts.json"
    facts.write_text(
        '{"facts":{"awards":{"money_grain":"awarded"},"payments":{"money_grain":"payments"}}}', encoding="utf-8"
    )
    monkeypatch.setattr(lint, "FACT_CARDS", facts)
    monkeypatch.setattr(lint, "SQL_VIEWS", sql)
    monkeypatch.setattr(lint, "ROOT", tmp_path)
    (sql / "comparison.sql").write_text(
        "CREATE VIEW v_pair AS SELECT a.v AS awarded,p.v AS paid FROM awards a, payments p", encoding="utf-8"
    )
    (sql / "other.sql").write_text(
        f"CREATE VIEW v_out AS SELECT q.{column} FROM v_pair q UNION ALL SELECT v FROM payments", encoding="utf-8"
    )
    assert lint.main() == expected
