"""Money-grain lint — no SQL view may SUM or UNION across money grains.

The never-break rule: the money grains never union/sum together —
procurement awarded vs. payments vs. budget are different money, and TED
overlaps awards. Until 2026-08-01 this rule was enforced by metadata only
(fact-card ``never_sum_with`` carriage + per-row ``value_safe_to_sum`` flags,
test/tools/test_fact_cards.py, test/contracts/test_gold_invariants.py) — the
*act* of writing a cross-grain SUM in a new view had no machine check. This is
that check, at zero baseline.

What fails (per view file in sql_views/):
  * a single SUM(...) whose column qualifiers resolve to sources of >=2
    different money grains (e.g. ``SUM(a.value + p.amount)``);
  * a UNION whose sides read sources of different money grains.

What deliberately does NOT fail:
  * a view that references two grains and SUMs each separately — comparison
    views (procurement_afs_vs_po_coverage) are the sanctioned pattern: compare
    side by side, never add together. These are printed as NOTEs for visibility.

Track aliases per query scope and propagate facts through CTEs and declared views.
This also checks additions of aggregate totals and SUM over named TED notice values.
Ambiguous multi-grain projections, renamed notice columns and dynamic SQL still
need review. The SQLGlot dependency is in the mcp extra.

Run:  ./.venv/Scripts/python tools/check_money_grain_sums.py
Also runs in the fast pytest suite via test/tools/test_money_grain_sums.py.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FACT_CARDS = ROOT / "data" / "_meta" / "fact_cards.json"
SQL_VIEWS = ROOT / "sql_views"


def load_grain_map() -> dict[str, str]:
    """Dataset stem -> money grain, from fact_cards.json."""
    cards = json.loads(FACT_CARDS.read_text(encoding="utf-8"))["facts"]
    return {stem: card["money_grain"] for stem, card in cards.items() if card.get("money_grain")}


def _stem_of(path_literal: str) -> str:
    name = path_literal.replace("\\", "/").rstrip("*").split("/")[-1]
    for suffix in (".parquet", ".csv"):
        if name.endswith(suffix):
            name = name[: -len(suffix)]
    return name


# Notice datasets lacking a money_grain in the current fact cards still carry
# explicitly non-additive notice values. Other fields (e.g. counts) remain usable.
NOTICE_SOURCES = {"ted_ie_awards": "ted", "ted_ie_winner_history": "ted", "ted_ie_tenders": "ted_estimate"}
NOTICE_COLUMNS = {"award_value_eur", "estimated_value_eur"}


def _audit(statement, view_name, grain_map, view_grains, view_columns):
    from sqlglot import exp
    from sqlglot.optimizer.scope import Scope, find_all_in_scope, traverse_scope

    grains = NOTICE_SOURCES | grain_map
    violations: list[str] = []
    touched: set[str] = set()
    resolved: dict[Scope, set[str]] = {}

    def provenance(source):
        if isinstance(source, Scope):
            return resolved.get(source, set())
        if not isinstance(source, exp.Table):
            return set()
        name = (source.name or "").lower()
        if name in grains:
            return {grains[name]}
        if name in view_grains:
            return view_grains[name]
        stems = {_stem_of(lit.this) for lit in source.find_all(exp.Literal) if lit.is_string}
        return {grains[stem] for stem in stems if stem in grains}

    # Each UNION output slot keeps its own lineage. Directory keys and
    # non-monetary attributes are identified by input column, never output alias.
    directory_columns = {
        "council",
        "supplier",
        "supplier_norm",
        "supplier_normalised",
        "contracting_authority",
        "cpv_description",
        "cpv_code",
        "publisher_name",
        "n_payments",
        "n_publishers",
        "n_awards",
        "n_suppliers",
        "n_authorities",
        "company_num",
        "on_lobbying_register",
        "realisation_tier",
    }
    slots: dict[Scope, list[set[str]]] = {}

    def source_columns(source):
        if isinstance(source, Scope):
            return dict(zip(source.expression.named_selects, slots.get(source, []), strict=False))
        return view_columns.get((source.name or "").lower(), {})

    def column_grains(col, sources, columns):
        alias = col.table.lower() if col.table else next(iter(sources), "") if len(sources) == 1 else None
        if alias is None:
            return set().union(*sources.values())
        return columns.get(alias, {}).get(col.name.lower(), sources.get(alias, set()))

    def projection(item, sources, columns):
        if isinstance(item, exp.Alias):
            item = item.this
        if isinstance(item, exp.Column) and item.name.lower() in directory_columns:
            return set()
        if item.is_star:
            return set().union(*sources.values())
        result = set()
        for col in find_all_in_scope(item, exp.Column):
            result.update(column_grains(col, sources, columns))
        return result

    for scope in traverse_scope(statement):
        if scope.union_scopes:
            left, right = map(provenance, scope.union_scopes)
            resolved[scope] = left | right
            first, second = (slots.get(child, []) for child in scope.union_scopes)
            if not first or len(first) != len(second) or scope.expression.args.get("by_name"):
                first, second = [left], [right]
            pairs = list(zip(first, second, strict=True))
            slots[scope] = [a | b for a, b in pairs]
            if isinstance(scope.expression, exp.Union) and any(a and b and a != b for a, b in pairs):
                violations.append(f"{view_name}: UNION mixes money grains {sorted(left)} vs {sorted(right)}")
            continue
        sources = {alias.lower(): provenance(src) for alias, (_, src) in scope.selected_sources.items()}
        columns = {alias.lower(): source_columns(src) for alias, (_, src) in scope.selected_sources.items()}
        slots[scope] = (
            [projection(item, sources, columns) for item in scope.expression.selects]
            if isinstance(scope.expression, exp.Select)
            else []
        )
        resolved[scope] = set().union(*sources.values())
        touched.update(resolved[scope])

        def sum_grains(func, sources=sources, columns=columns):
            found = set()
            for col in find_all_in_scope(func.this, exp.Column):
                source = column_grains(col, sources, columns)
                if len(source) == 1:
                    found.update(source)
            return found

        for func in scope.find_all(exp.Sum):
            involved = sum_grains(func)
            if len(involved) >= 2:
                violations.append(f"{view_name}: SUM() draws columns from money grains {sorted(involved)}")
            if involved & {"ted", "ted_estimate"}:
                for col in find_all_in_scope(func.this, exp.Column):
                    # An amount used only in the predicate of a conditional count adds no money.
                    conditional = col.find_ancestor(exp.If)
                    if conditional is not None and conditional in func.walk() and col in conditional.this.walk():
                        continue
                    if col.name.lower() not in NOTICE_COLUMNS:
                        continue
                    if col.table and not sources.get(col.table.lower(), set()) & {"ted", "ted_estimate"}:
                        continue
                    violations.append(f"{view_name}: SUM() of non-additive TED notice value {col.name}")
        for add in scope.find_all(exp.Add):
            parts = [sum_grains(func) for func in find_all_in_scope(add, exp.Sum)]
            if len(parts) > 1 and len(set().union(*parts)) > 1:
                violations.append(f"{view_name}: adding SUMs across money grains")
    outputs = {}
    for scope, fields in slots.items():
        if scope.is_root:
            for field, origins in zip(scope.expression.named_selects, fields, strict=False):
                outputs.setdefault(field.lower(), set()).update(origins)
    return violations, touched, outputs


def _parse(sql_text, view_name):
    import sqlglot

    try:
        return [s for s in sqlglot.parse(sql_text, read="duckdb") if s is not None], []
    except sqlglot.errors.ParseError as error:
        return [], [f"{view_name}: sqlglot could not parse the view ({str(error).splitlines()[0]})"]


def analyse(sql_text: str, view_name: str, grain_map: dict[str, str], view_grains: dict[str, set[str]]):
    """Return violations and the grains touched by one SQL input."""
    statements, errors = _parse(sql_text, view_name)
    touched = set()
    for stmt in statements:
        findings, observed, _ = _audit(stmt, view_name, grain_map, view_grains, {})
        errors.extend(findings)
        touched.update(observed)
    return errors, touched


def main() -> int:
    try:
        import sqlglot  # noqa: F401
    except ImportError:
        print("SKIP — sqlglot not installed (mcp extra); money-grain lint not evaluated.")
        return 0
    if not FACT_CARDS.exists() or not SQL_VIEWS.exists():
        print("SKIP — fact_cards.json or sql_views/ missing in this checkout.")
        return 0

    grain_map = load_grain_map()
    files = sorted(SQL_VIEWS.rglob("*.sql"))

    # Resolve actual CREATE VIEW names independently of filenames. Every update
    # adds a known grain, so this reaches a fixed point even for cyclic references.
    from sqlglot import exp

    violations: list[str] = []
    notes: list[str] = []
    statements = []
    view_grains: dict[str, set[str]] = {}
    view_columns: dict[str, dict[str, set[str]]] = {}
    for path in files:
        label = path.relative_to(ROOT).as_posix()
        parsed, errors = _parse(path.read_text(encoding="utf-8"), label)
        violations.extend(errors)
        for stmt in parsed:
            name = None
            if isinstance(stmt, exp.Create) and stmt.kind == "VIEW":
                table = stmt.this.this if isinstance(stmt.this, exp.Schema) else stmt.this
                name = table.name.lower()
                view_grains.setdefault(name, set())
                view_columns[name] = {field.lower(): set() for field in stmt.expression.named_selects}
            statements.append((label, stmt, name))
    while True:
        changed = False
        for label, stmt, name in statements:
            if name:
                _, touched, fields = _audit(stmt, label, grain_map, view_grains, view_columns)
                for field, origins in fields.items():
                    known = view_columns[name].setdefault(field, set())
                    if origins - known:
                        known.update(origins)
                        changed = True
                if touched - view_grains[name]:
                    view_grains[name].update(touched)
                    changed = True
        if not changed:
            break

    for label, stmt, _ in statements:
        findings, touched, _ = _audit(stmt, label, grain_map, view_grains, view_columns)
        violations.extend(findings)
        if len(touched) >= 2 and not findings:
            notes.append(f"{label} touches grains {sorted(touched)} (check comparison)")
    for n in notes:
        print(f"NOTE  {n}")
    if violations:
        for v in violations:
            print(f"FAIL  {v}")
        print(f"\nFAIL — {len(violations)} money-grain violation(s).")
        return 1
    print(f"OK — no cross-grain SUM/UNION in {len(files)} views ({len(notes)} comparison candidate(s) noted).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
