"""
Streamlit logic-firewall checker.

Usage:
    python tools/check_streamlit_logic_firewall.py [PATH ...]

If no paths supplied, scans:
    utility/pages_code/
    utility/data_access/
    utility/ui/

Returns exit code 0 when clean, 1 when any violation is found. Designed for CI.

Violations detected (per docs/PIPELINE_VIEW_BOUNDARY.md):
    - pd.read_parquet / pd.read_csv / pl.read_* / pl.scan_*
    - duckdb.connect(":memory:")
    - register pandas frame (con.register pattern)
    - DataFrame.merge / pd.merge
    - DataFrame.groupby followed by agg / sum / count / first / value_counts
    - SQL string literals containing JOIN, GROUP BY, HAVING, OVER (
    - any string that spells read_parquet( / parquet_scan( / CREATE [OR REPLACE] [TEMP] VIEW <name> AS <SQL>:
      a literal, an f-string, a `+` chain of strings, or a literal separator's .join() of a list or tuple,
      each non-literal part read as a {} placeholder
    - DataFrame.pivot / pivot_table / melt
    - DataFrame/Series.apply / applymap (row-wise callables)
    - Series.map with a lambda / call / function reference (dict relabelling is fine)
    - collections.Counter / defaultdict (manual Python aggregation containers)
    - dict-accumulation counting (d[k] = d.get(k, 0) + 1 / d[k] += 1)

Allow-list:
    A line ending with `# logic_firewall: display_only` is exempt. Use for
    sanctioned display-only aggregations (e.g. value_counts driving a chip
    layout on an already-filtered subset, or a .melt reshaping an
    already-aggregated frame into chart input).

The checker is intentionally conservative: it works on the AST + string
literals, never executes user code. False positives can be silenced with
the allow-list marker; do not change the checker to widen its definitions.

Limits of the SQL-source rules: SQL text held in a variable, assembled across
statements, joined from an iterable that is not a list or tuple literal or with
a separator that is not a literal, or produced by .format() or % from a template
that lacks the keywords is not seen. Nor is a DuckDB raw parquet read that names
the file in quotes after FROM (`SELECT * FROM 'x.parquet'`), or a CREATE VIEW
whose SQL starts 2,000 or more characters after its AS: the rule reads at most
2,000 characters after each AS, and sees only SQL that starts among them or a
text that ends within them. A nested block comment after AS ends at its first */
here, so a view such as `CREATE VIEW v AS /* a /* b */ c */ SELECT 1` is not
seen. UI copy that spells `create view <name> as` followed, after any whitespace
and `--` or `/* */` comments, by one of SELECT, WITH, FROM, VALUES, TABLE, PIVOT,
PIVOT_WIDER, PIVOT_LONGER, UNPIVOT or SUMMARIZE in any letter case, an open
parenthesis, a `{...}` or `%s` placeholder, or the end of the text is reported,
whether it is one literal, an f-string, a `+` chain or a `.join()`:
`create view {x} as {y}` reads as SQL.
"""

from __future__ import annotations

import ast
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass
class Violation:
    path: Path
    line: int
    code: str
    message: str

    def render(self) -> str:
        try:
            rel = self.path.relative_to(_PROJECT_ROOT).as_posix()
        except ValueError:
            rel = self.path.as_posix()
        return f"{rel}:{self.line}: [{self.code}] {self.message}"


# Bare-attribute calls that are always forbidden.
_FORBIDDEN_CALLS = {
    # pandas
    "pd.read_parquet": "raw parquet read in UI / data-access layer",
    "pd.read_csv": "raw CSV read in UI / data-access layer",
    "pd.merge": "pandas merge — joins belong in the pipeline view",
    # polars
    "pl.read_parquet": "raw parquet read in UI / data-access layer",
    "pl.read_csv": "raw CSV read in UI / data-access layer",
    "pl.scan_parquet": "raw parquet scan in UI / data-access layer",
    "pl.scan_csv": "raw CSV scan in UI / data-access layer",
}

# Manual Python aggregation containers — a groupby/count written as a loop.
_PY_ROLLUP_CALLS = {
    "Counter",
    "collections.Counter",
    "defaultdict",
    "collections.defaultdict",
}

# Method calls on DataFrames that are forbidden (matched on attribute name).
_FORBIDDEN_METHODS = {
    "merge": "DataFrame.merge — joins belong in the pipeline view",
    "pivot": "DataFrame.pivot — reshape belongs in the pipeline view",
    "pivot_table": "DataFrame.pivot_table — reshape belongs in the pipeline view",
    "melt": "DataFrame.melt — reshape belongs in the pipeline view "
    "(silence with the marker when reshaping an already-aggregated frame into chart input)",
    "apply": "DataFrame/Series.apply — row-wise callable; the transform belongs in the pipeline view "
    "(silence with the marker for pure display formatting on the active set)",
    "applymap": "DataFrame.applymap — element-wise callable; the transform belongs in the pipeline view",
}

# Aggregations chained after groupby/value_counts: scan for these chained calls.
_AGGREGATION_TERMINALS = {"agg", "sum", "count", "first", "last", "value_counts"}

# SQL keywords that are forbidden in retrieval SQL string literals
# (registered views inside sql_views/ are exempt; we only check pages_code/
# and data_access/).
_FORBIDDEN_SQL_PATTERNS = [
    (re.compile(r"\bJOIN\b", re.IGNORECASE), "JOIN in retrieval SQL"),
    (re.compile(r"\bGROUP\s+BY\b", re.IGNORECASE), "GROUP BY in retrieval SQL"),
    (re.compile(r"\bHAVING\b", re.IGNORECASE), "HAVING in retrieval SQL"),
    (re.compile(r"\bOVER\s*\("), "WINDOW function in retrieval SQL"),
]

# Raw file reads and view registration in SQL. The UI contract pack forbids all three in page files;
# every utility/data_access/ module repeats the ban in its own docstring and none uses one, so these
# apply to every file this checker scans. Each check is SQL syntax (a call with its open parenthesis,
# or CREATE ... VIEW <name> AS), so they run on every string literal, not only on strings that
# _looks_like_retrieval_sql accepts: `CREATE VIEW v AS SELECT 1` has no FROM. The view name (bare, quoted or
# schema-qualified such as main."v") and AS are required, and what follows AS must be SQL: one of
# _SQL_STATEMENT_WORDS, an open parenthesis, a placeholder or the end of the text, after any whitespace,
# `--` line comments and `/* */` block comments. So UI copy such as st.button('Create view') or
# 'create view filters as needed' is not SQL. An f-string, a `+` chain and a literal separator's .join() of a
# list or tuple are also read whole, each non-literal part written as {}, so `f"CREATE VIEW {name} AS ..."`
# and `"CREATE VIEW " + name + " AS ..."` still match. A line comment ends at its line end and a block comment
# at its first */. Only _VIEW_WINDOW characters after each AS are read, and the SQL must start inside them.
# Without that bound, each CREATE ... AS read on through every later comment, so a 100 kB chain of closed
# comments with a CREATE ... AS in each took 3 to 11 s (review 2026-12-10, round 5); with it, each AS costs at
# most one window of reading. The longest run of whitespace and comments between AS and a view's SQL under
# sql_views/ is 1,031 characters (member/member_registry.sql:14), well inside the window.
_VIEW_NAME_PART = r'(?:"[^"]*"|[^\s(".]+)'
_SQL_STATEMENT_WORDS = "SELECT|WITH|FROM|VALUES|TABLE|PIVOT|PIVOT_WIDER|PIVOT_LONGER|UNPIVOT|SUMMARIZE"
_VIEW_HEAD_START = re.compile("CREATE", re.IGNORECASE)
_VIEW_HEAD = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"{_VIEW_NAME_PART}(?:\.{_VIEW_NAME_PART})*(?:\s*\([^()]*\))?\s+AS",
    re.IGNORECASE,
)
_VIEW_WINDOW = 2000
_SQL_SPACE_AND_COMMENTS = re.compile(r"(?:\s+|--[^\n]*(?:\n|$)|/\*.*?\*/)*", re.DOTALL)
_SQL_BODY_START = re.compile(rf"\{{[^{{}}]*\}}|%s|\(|(?:{_SQL_STATEMENT_WORDS})\b", re.IGNORECASE)


def _creates_view(text: str) -> bool:
    """Whether the text spells CREATE ... VIEW <name> AS followed by SQL that starts inside the window after AS.

    The window is cut from the text, but the SQL is matched against the whole text, so a word the window cuts
    in two still reads whole. Whitespace and comments that fill the whole window are the end of the text only
    when the window reaches it: a cut window is not the end. Each CREATE is tried as the start of a head, so a
    head written inside an earlier head's quoted name or column list is read too."""
    for start in _VIEW_HEAD_START.finditer(text):
        head = _VIEW_HEAD.match(text, start.start())
        if head is None:
            continue
        window = text[head.end() : head.end() + _VIEW_WINDOW]
        run = _SQL_SPACE_AND_COMMENTS.match(window)
        body = head.end() + (run.end() if run else 0)
        if body == len(text) or (body < head.end() + len(window) and _SQL_BODY_START.match(text, body)):
            return True
    return False


_FORBIDDEN_SOURCE_SQL_CHECKS: list[tuple[Callable[[str], object], str]] = [
    (
        re.compile(r"\bread_parquet\s*\(", re.IGNORECASE).search,
        "read_parquet(...) in SQL: query a registered view by name instead of reading the parquet file",
    ),
    (
        re.compile(r"\bparquet_scan\s*\(", re.IGNORECASE).search,
        "parquet_scan(...) in SQL: query a registered view by name instead of scanning the parquet file",
    ),
    (_creates_view, "CREATE VIEW in SQL: add the view under sql_views/ and query it by name"),
]

# Marker that exempts a line.
_ALLOW_MARKER = "logic_firewall: display_only"


def _dotted_name(node: ast.AST) -> str | None:
    """Render an Attribute/Name node as a dotted string like 'pd.read_parquet'."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        head = _dotted_name(node.value)
        return f"{head}.{node.attr}" if head else None
    return None


_ALLOW_LOOKBACK = 6  # lines above the violation to scan for a marker


def _line_is_allowed(source_lines: list[str], lineno: int) -> bool:
    """Return True iff the violation line, or any of the _ALLOW_LOOKBACK
    lines above it, carries the allow marker. Comment blocks immediately
    above a value_counts() / groupby() call count as documentation of why
    the aggregation is sanctioned."""
    idx = lineno - 1
    start = max(0, idx - _ALLOW_LOOKBACK)
    return any(0 <= ln < len(source_lines) and _ALLOW_MARKER in source_lines[ln] for ln in range(start, idx + 1))


def _looks_like_retrieval_sql(text: str) -> bool:
    """Heuristic: the string is actual retrieval SQL, not prose mentioning it.

    Require either:
      - the string, when stripped, starts with SELECT / WITH / INSERT / UPDATE / DELETE
      - or a SELECT ... FROM pattern within ~500 characters
    A docstring like 'Forbidden: JOIN, GROUP BY, HAVING, WINDOW' won't match.
    """
    s = text.lstrip()
    if re.match(r"(?i)^(SELECT|WITH|INSERT|UPDATE|DELETE)\b", s):
        return True
    return bool(re.search(r"(?is)\bSELECT\b.{0,500}?\bFROM\b", text))


def _scan_sql_literal(text: str, lineno: int, path: Path, source_lines: list[str]) -> list[Violation]:
    """Inspect a Python string literal for forbidden SQL keywords."""
    if _line_is_allowed(source_lines, lineno):
        return []
    out = [Violation(path, lineno, "SQL_SOURCE", msg) for check, msg in _FORBIDDEN_SOURCE_SQL_CHECKS if check(text)]
    if _looks_like_retrieval_sql(text):
        out.extend(
            Violation(path, lineno, "SQL", msg) for pattern, msg in _FORBIDDEN_SQL_PATTERNS if pattern.search(text)
        )
    return out


def _rendered(node: ast.AST) -> str:
    """The text a string expression spells, with {} for each part that is not a literal.

    A str constant gives its value, an f-string its literal parts with each replacement field as {}, and a
    `+` chain its operands in order; anything else is one {}."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else "{}"
    if isinstance(node, ast.JoinedStr):
        return "".join(_rendered(part) if isinstance(part, ast.Constant) else "{}" for part in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _rendered(node.left) + _rendered(node.right)
    return "{}"


def _add_chain(node: ast.expr) -> list[ast.expr]:
    """The operands of a `+` chain, left to right: `a + (b + c)` gives a, b and c."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _add_chain(node.left) + _add_chain(node.right)
    return [node]


def _join_parts(node: ast.Call) -> list[str] | None:
    """[separator, each element as text] for `'sep'.join([...])` or `'sep'.join((...))`, else None."""
    func = node.func
    if not (isinstance(func, ast.Attribute) and func.attr == "join" and isinstance(func.value, ast.Constant)):
        return None
    items = node.args[0] if len(node.args) == 1 and not node.keywords else None
    if not isinstance(func.value.value, str) or not isinstance(items, ast.List | ast.Tuple):
        return None
    return [func.value.value, *(_rendered(item) for item in items.elts)]


def _assembled_source_violations(whole: str, parts: list[str], lineno: int, path: Path) -> list[Violation]:
    """SQL_SOURCE violations that only the assembled text shows, each non-literal part written as {}.

    A check that one part already matches is reported where that part is visited (a literal by
    visit_Constant, an f-string by visit_JoinedStr), so nothing counts twice."""
    return [
        Violation(path, lineno, "SQL_SOURCE", msg)
        for check, msg in _FORBIDDEN_SOURCE_SQL_CHECKS
        if check(whole) and not any(check(part) for part in parts)
    ]


def _collect_docstring_lines(tree: ast.Module) -> set[int]:
    """Return the set of line numbers that fall inside a docstring of any
    module / function / class. Used to skip prose that quotes SQL examples."""
    doc_lines: set[int] = set()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        body = getattr(node, "body", None) or []
        if not body:
            continue
        first = body[0]
        if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
            start = first.lineno
            end = getattr(first, "end_lineno", start) or start
            for ln in range(start, end + 1):
                doc_lines.add(ln)
    return doc_lines


def _is_callable_map_arg(arg: ast.AST) -> bool:
    """True when a .map() argument is a callable-style transform (lambda,
    call result, or function reference like json.loads) rather than a plain
    dict / dict variable used for display relabelling."""
    return isinstance(arg, (ast.Lambda, ast.Call, ast.Attribute))


class _Visitor(ast.NodeVisitor):
    def __init__(self, path: Path, source_lines: list[str], doc_lines: set[int]):
        self.path = path
        self.source_lines = source_lines
        self.doc_lines = doc_lines
        self.violations: list[Violation] = []

    # ── Forbidden function/method calls ─────────────────────────────────
    def visit_Call(self, node: ast.Call) -> None:  # noqa: N802
        self._report_join(node)
        dotted = _dotted_name(node.func)
        if dotted in _FORBIDDEN_CALLS and not _line_is_allowed(self.source_lines, node.lineno):
            self.violations.append(Violation(self.path, node.lineno, "CALL", _FORBIDDEN_CALLS[dotted]))

        # Counter(...) / defaultdict(...) — a rollup written as a Python loop.
        if dotted in _PY_ROLLUP_CALLS and not _line_is_allowed(self.source_lines, node.lineno):
            self.violations.append(
                Violation(
                    self.path,
                    node.lineno,
                    "PY_ROLLUP",
                    f"{dotted}(...) — manual Python aggregation; the rollup belongs in the pipeline view "
                    "(silence with `# logic_firewall: display_only` for render-time chips/stripes "
                    "on the active filter set)",
                )
            )

        # Method-style: <expr>.merge(...), <expr>.pivot(...), etc.
        if isinstance(node.func, ast.Attribute):
            attr = node.func.attr
            if attr in _FORBIDDEN_METHODS and not _line_is_allowed(self.source_lines, node.lineno):
                self.violations.append(Violation(self.path, node.lineno, "METHOD", _FORBIDDEN_METHODS[attr]))

            # Series.map(<lambda/call/function>) — a row-wise transform or an
            # enrichment join in disguise. st.map (the chart) and .map(dict)
            # relabelling are fine.
            if (
                attr == "map"
                and dotted != "st.map"
                and node.args
                and _is_callable_map_arg(node.args[0])
                and not _line_is_allowed(self.source_lines, node.lineno)
            ):
                self.violations.append(
                    Violation(
                        self.path,
                        node.lineno,
                        "MAP",
                        "Series.map(<callable>) — row-wise transform/enrichment belongs in the "
                        "pipeline view (a plain dict relabelling for display is allowed)",
                    )
                )

            # groupby(...).<agg>(...) — flag the agg, since groupby alone
            # is sometimes used for iteration patterns inside transitional
            # code. We require the aggregation terminal to count it as a
            # modelling rollup.
            if attr in _AGGREGATION_TERMINALS:
                inner = node.func.value
                if _is_groupby_chain(inner) and not _line_is_allowed(self.source_lines, node.lineno):
                    self.violations.append(
                        Violation(
                            self.path,
                            node.lineno,
                            "GROUPBY",
                            f".groupby(...).{attr}(...) — rollup belongs in the pipeline view",
                        )
                    )

            # bare .value_counts() on a column / Series
            if (
                attr == "value_counts"
                and not _is_inside_groupby_chain(node.func)
                and not _line_is_allowed(self.source_lines, node.lineno)
            ):
                self.violations.append(
                    Violation(
                        self.path,
                        node.lineno,
                        "VALUE_COUNTS",
                        "Series.value_counts() — frequency rollup belongs in the pipeline view "
                        "(silence with `# logic_firewall: display_only` if this is a "
                        "render-time aggregation on the active filter set)",
                    )
                )

        # duckdb.connect(":memory:") — in-memory frame registration pattern
        if dotted == "duckdb.connect" and node.args:
            first = node.args[0]
            if (
                isinstance(first, ast.Constant)
                and first.value == ":memory:"
                and not _line_is_allowed(self.source_lines, node.lineno)
            ):
                self.violations.append(
                    Violation(
                        self.path,
                        node.lineno,
                        "DUCKDB_MEMORY",
                        "duckdb.connect(':memory:') — register-a-frame pattern; "
                        "use the page's shared get_*_conn() and a registered view",
                    )
                )

        # con.register('view_name', df) — registering a DataFrame as a view
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "register"
            and not _line_is_allowed(self.source_lines, node.lineno)
        ):
            self.violations.append(
                Violation(
                    self.path,
                    node.lineno,
                    "REGISTER",
                    "con.register(...) — registering a frame as a view is pipeline territory",
                )
            )

        self.generic_visit(node)

    # ── Manual counting loops ───────────────────────────────────────────
    def visit_AugAssign(self, node: ast.AugAssign) -> None:  # noqa: N802
        # d[k] += 1  (numeric accumulation into a subscript = counting loop)
        if (
            isinstance(node.target, ast.Subscript)
            and isinstance(node.op, ast.Add)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, (int, float))
            and not _line_is_allowed(self.source_lines, node.lineno)
        ):
            self.violations.append(
                Violation(
                    self.path,
                    node.lineno,
                    "DICT_ACCUM",
                    "d[k] += n — manual counting loop; the rollup belongs in the pipeline view",
                )
            )
        self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign) -> None:  # noqa: N802
        # d[k] = d.get(k, 0) + 1  (dict-accumulation counting)
        if (
            len(node.targets) == 1
            and isinstance(node.targets[0], ast.Subscript)
            and isinstance(node.value, ast.BinOp)
            and isinstance(node.value.op, ast.Add)
            and not _line_is_allowed(self.source_lines, node.lineno)
        ):
            for side in (node.value.left, node.value.right):
                if isinstance(side, ast.Call) and isinstance(side.func, ast.Attribute) and side.func.attr == "get":
                    self.violations.append(
                        Violation(
                            self.path,
                            node.lineno,
                            "DICT_ACCUM",
                            "d[k] = d.get(k, …) + … — dict-accumulation counting; "
                            "the rollup belongs in the pipeline view",
                        )
                    )
                    break
        self.generic_visit(node)

    # ── SQL string literals ─────────────────────────────────────────────
    def visit_Constant(self, node: ast.Constant) -> None:  # noqa: N802
        if isinstance(node.value, str) and node.lineno not in self.doc_lines:
            self.violations.extend(_scan_sql_literal(node.value, node.lineno, self.path, self.source_lines))
        self.generic_visit(node)

    def visit_JoinedStr(self, node: ast.JoinedStr) -> None:  # noqa: N802
        literal_parts = [
            part.value for part in node.values if isinstance(part, ast.Constant) and isinstance(part.value, str)
        ]
        self._report_assembled(node, _rendered(node), literal_parts)
        self.generic_visit(node)

    def visit_BinOp(self, node: ast.BinOp) -> None:  # noqa: N802
        """A `+` chain is read once, as a whole, at its outermost `+`; its operands are then visited."""
        if not isinstance(node.op, ast.Add):
            self.generic_visit(node)
            return
        operands = _add_chain(node)
        self._report_assembled(node, _rendered(node), [_rendered(operand) for operand in operands])
        for operand in operands:
            self.visit(operand)

    def _report_join(self, node: ast.Call) -> None:
        parts = _join_parts(node)
        if parts is not None:
            self._report_assembled(node, parts[0].join(parts[1:]), parts)

    def _report_assembled(self, node: ast.expr, whole: str, parts: list[str]) -> None:
        if node.lineno not in self.doc_lines and not _line_is_allowed(self.source_lines, node.lineno):
            self.violations.extend(_assembled_source_violations(whole, parts, node.lineno, self.path))


def _is_groupby_chain(node: ast.AST) -> bool:
    """Return True iff node is a `.groupby(...)` call chain."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        return node.func.attr == "groupby"
    return False


def _is_inside_groupby_chain(attr_node: ast.Attribute) -> bool:
    """Walk down attr.value to detect a groupby further down — to avoid
    double-counting `.groupby(...).value_counts()` which the GROUPBY branch
    already catches."""
    cur: ast.AST = attr_node.value
    while True:
        if isinstance(cur, ast.Call):
            if isinstance(cur.func, ast.Attribute):
                if cur.func.attr == "groupby":
                    return True
                cur = cur.func.value
            else:
                return False
        elif isinstance(cur, ast.Attribute):
            cur = cur.value
        else:
            return False


def check_file(path: Path) -> list[Violation]:
    text = path.read_text(encoding="utf-8")
    try:
        tree = ast.parse(text, filename=str(path))
    except SyntaxError as e:
        return [Violation(path, e.lineno or 0, "PARSE", f"could not parse: {e.msg}")]
    doc_lines = _collect_docstring_lines(tree)
    visitor = _Visitor(path, text.splitlines(), doc_lines)
    visitor.visit(tree)
    return visitor.violations


def _default_targets() -> list[Path]:
    return [
        _PROJECT_ROOT / "utility" / "pages_code",
        _PROJECT_ROOT / "utility" / "data_access",
        _PROJECT_ROOT / "utility" / "ui",
        # Private siting product pages — absent from public checkouts (planning/product/
        # is gitignored there), so this target is a no-op in CI and only checks anything
        # on a local disk that also has the private overlay.
        _PROJECT_ROOT / "planning" / "product" / "ui",
    ]


def main(argv: list[str]) -> int:
    targets: list[Path] = [Path(a).resolve() for a in argv[1:]] or _default_targets()
    files: list[Path] = []
    for t in targets:
        if t.is_dir():
            files.extend(sorted(t.rglob("*.py")))
        elif t.is_file() and t.suffix == ".py":
            files.append(t)

    violations: list[Violation] = []
    for f in files:
        if f.name == "__init__.py":
            continue
        violations.extend(check_file(f))

    if not violations:
        print(f"OK — scanned {len(files)} files, no logic-firewall violations.")
        return 0

    for v in violations:
        print(v.render())
    print(f"\nFAIL — {len(violations)} violation(s) across {len(files)} files.")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
