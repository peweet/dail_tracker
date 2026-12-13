"""Synthetic payment rankings. No pipeline data or upstream registration required."""

from ._view_test_helpers import _con, _load


def _check_ranking(view_sql: str) -> None:
    with _con() as con:
        con.execute("""
            CREATE TABLE v_payments_yearly_evolution AS
            SELECT * FROM (VALUES
                ('Aster', NULL, 'D', 2020, 100, 1, 'Deputy', 'Far'),
                ('Aster',   '', 'D', 2022,  20, 2, 'Chair', 'Near'),
                ('Brook',   '', 'D', 2022,  70, 1, NULL, NULL),
                ('Cedar', NULL, 'D', 2023,  30, 1, NULL, 'Near'),
                ('Aster', NULL, 'S', 2021,  60, 3, 'Senator', 'Far')
            ) AS yearly(member_name, unique_member_code, house, payment_year,
                        total_paid, payment_count, position, taa_band_label)
        """)
        con.execute(view_sql)
        result = con.execute("""
            SELECT member_name, house, unique_member_code, position, taa_band_label,
                   total_paid_since_2020, payment_count_since_2020, earliest_year, latest_year, rank_high
            FROM v_payments_alltime_ranking ORDER BY house, member_name
        """).fetchall()
    assert result == [
        ("Aster", "D", "", "Chair", "Near", 120, 3, 2020, 2022, 1),
        ("Brook", "D", "", "Deputy", "", 70, 1, 2022, 2022, 2),
        ("Cedar", "D", "", "Deputy", "Near", 30, 1, 2023, 2023, 3),
        ("Aster", "S", "", "Senator", "Far", 60, 3, 2021, 2021, 1),
    ]


def test_missing_codes_use_distinct_names_per_house_and_latest_attributes():
    _check_ranking(_load("payments_zz_alltime_ranking.sql"))
