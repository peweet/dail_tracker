"""Convention ratchet — keeps the shared-utility consolidation from regrowing.

The 2026-07 refactor (memory: refactor-utility-portfolio) collapsed the big
duplication clusters into shared utilities:

    services/http_engine.fetch_bytes + polite_headers   (was: 91 hand-rolled HTTP files)
    services/coverage_io.save_coverage                  (was: ~43 raw write_text(json.dumps..))
    services/extract_runner.run_extractor               (was: 94 ad-hoc __main__ blocks)
    utility/ui/format.py                                (was: 8+ divergent _eur/_fmt clones)
    ui.components.dt_page                               (was: 12 pages without an error boundary)

`save_parquet` proved that a utility only reaches 100% adoption when a check
enforces it. This tool is that check, as a RATCHET: files that already carried
a pattern before the refactor are grandfathered in the baselines below and stay
allowed; any NEW file (or a rule with an empty baseline) fails. When you fix a
grandfathered file, the tool tells you to delete it from the baseline so the
ratchet only ever tightens. Do NOT add new files to a baseline — use the
shared utility instead.

Run:  ./.venv/Scripts/python tools/check_conventions.py
Also runs in the fast pytest suite via test/tools/test_conventions.py.
"""

from __future__ import annotations

import ast
import functools
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
# Two extractor roots since the civic planning lane moved under planning/ (consolidation plan §6):
# a file leaving extractors/ must NOT silently leave the ratchet.
EXTRACTOR_DIRS = (ROOT / "extractors", ROOT / "planning" / "civic" / "extractors")
PAGES = ROOT / "utility" / "pages_code"

# ── Rules over extractors/ ────────────────────────────────────────────────────

# R1: hand-rolled HTTP. New scrapers must use services.http_engine
#     (fetch_bytes / fetch_json / fetch_text / polite_headers).
RE_RAW_HTTP = re.compile(r"requests\.(get|post|Session)\(|urllib\.request")
# Ratcheted to empty 2026-08-17: every remaining entry stopped offending
# (http_engine adoption reached 100% of extractors).
BASELINE_RAW_HTTP: set[str] = set()

# R2: User-Agent literals. Use polite_headers(browser=...) instead.
RE_UA_LITERAL = re.compile(r"Mozilla/5\.0")
BASELINE_UA_LITERAL = {
    "afs_amalgamated_extract.py",
    "cbi_registers_extract.py",
    "etenders_live_tenders_extract.py",
    "_gnews_resolve.py",
    "la_budgets_extract.py",
    "la_councillor_payments_extract.py",
    "lgas_audit_reports_extract.py",
    "ministerial_diaries_extract.py",
    "news_mentions_extract.py",
    "opr_plan_directions_extract.py",
    "procurement_la_payments_extract.py",
    "procurement_la_seed.py",
    "sample_extract_procurement_pdf.py",
    "sipo_candidate_expenses_crawl.py",
    "stateboards_roster_extract.py",
}

# R3: direct parquet writes. save_parquet is at 100% adoption — keep it there.
RE_RAW_PARQUET = re.compile(r"\.(?:write_parquet|to_parquet|sink_parquet)\(")
BASELINE_RAW_PARQUET: set[str] = set()

# R4: ad-hoc logging config. run_extractor / setup_standalone_logging own this.
RE_BASICCONFIG = re.compile(r"logging\.basicConfig")
BASELINE_BASICCONFIG = {"participation_extract.py"}

# R5: raw coverage-JSON emits. Use services.coverage_io.save_coverage (atomic).
RE_RAW_COVERAGE = re.compile(r"write_text\(json\.dumps")
BASELINE_RAW_COVERAGE = {
    "cbi_registers_extract.py",
    "diary_ocr.py",
    "disclosed_bq_po_extract.py",
    "disclosed_bq_po_newbodies_extract.py",
    "judiciary_bench_extract.py",
    "judiciary_diary_link.py",
    "la_afs_camelot_capital_ie.py",
    "la_afs_camelot_ie.py",
    "la_afs_capital_extract.py",
    "legal_diary_extract.py",
    "legal_diary_openview_extract.py",
    "ministerial_briefs_extract.py",
    "noac_scorecard_history_extract.py",
    "planning_cpo_compensation.py",
    "procurement_dept_readingorder_parser.py",
    "procurement_hse_tusla_materialize.py",
    "procurement_hse_tusla_parser.py",
    "procurement_la_payments_extract.py",
    "procurement_la_seed.py",
    "procurement_nphdb_parser.py",
    "procurement_nta_parser.py",
    "procurement_seai_parser.py",
    "sample_extract_procurement_pdf.py",
    "si_legislation_directory_extract.py",
    "si_lrc_classlist_extract.py",
    "si_lrc_enrichment_build.py",
    "sipo_candidate_expenses_crawl.py",
    "sipo_candidate_ocr.py",
    "sipo_donations_paddle_etl.py",
    "sipo_expense_items_paddle_etl.py",
    "sipo_expenses_paddle_etl.py",
    "stateboards_roster_extract.py",
    "ted_ireland_extract.py",
    "ted_ireland_buyer_history_extract.py",
    "ted_ireland_tenders_extract.py",
}

# R11: pandas in the ETL layer. Never-break rule: "Polars for ETL,
#     pandas only in the UI layer." Baseline is EMPTY (verified zero offenders
#     across both extractor roots 2026-07-31) — this is the R3 pattern: lock in
#     100% adoption before the first offender exists. The concrete threat is
#     model library-familiarity bias (Twist & Harman et al., Findings of ACL
#     2026, arXiv:2503.17181): under pressure a code model reaches for the
#     familiar library, and pandas/polars look interchangeable at a glance.
# R13: polars row iteration above the runbook threshold. Row-materialising calls (iter_rows /
#      to_dicts) and per-row Python callbacks (map_elements) build one Python object per row and
#      forfeit the parallelism polars would otherwise apply -- the data is columnar
#      ["Row iteration is not optimal as the underlying data is stored in columnar form", the
#      polars DataFrame.iter_rows docs]. Owner rule 2026-08-30: permitted ONLY on a frame bounded
#      to <= 100,000 rows (an arbitrary line, chosen so the rule is machine-checkable rather than
#      re-argued per site).
#
#      THE NEGATIVE LOOKAHEAD IS THE WHOLE RULE. A bare `.iter_rows(` regex flags every
#      group_by().len().iter_rows() -- a handful of rows, exempt by construction -- and that noise
#      would make the rule unenforceable. Same-line group_by / value_counts / head / limit /
#      unique / first are treated as bounded and skipped. A multi-line chain still slips through;
#      the frozen baseline below is the backstop, not the regex.
#
#      Migrate via tools/row_iteration_runbook.yaml and prove it with tools/row_iteration_ab.py,
#      which refuses to report a speedup unless the output is BYTE-identical (Arrow IPC bytes).
RE_ROW_ITERATION = re.compile(
    r"^(?!.*(?:group_by|value_counts|\.head\(|\.limit\(|\.unique\(|\.first\(\)))"
    r".*\.(?:iter_rows|to_dicts|map_elements)\(",
    re.MULTILINE,
)
# Frozen 2026-08-30: 37 files, 87 unbounded hits. This set may only SHRINK -- a file that stops
# offending must be removed from it, which the existing stale-baseline check enforces.
BASELINE_ROW_ITERATION: set[str] = {
    "_paid_flag_clean.py",
    "cbi_registers_extract.py",
    "corporate_receiver_enrich.py",
    "cro_corporate_xref_enrichment.py",
    "cso_pxstat_extract.py",
    "derelict_sites_levy_extract.py",
    "diary_build_ocr_queue.py",
    "diary_entry_classify.py",
    "diary_lobbying_overlap.py",
    "diary_merge_depts.py",
    "diary_org_match.py",
    "diary_promote_gold.py",
    "etenders_live_tenders_extract.py",
    "housing_construction_pipeline_extract.py",
    "hsa_comah_extract.py",
    "judiciary_bench_extract.py",
    "judiciary_diary_link.py",
    "la_afs_capital_extract.py",
    "la_afs_extract.py",
    "legal_diary_extract.py",
    "legal_diary_openview_extract.py",
    "local_authority_arv_extract.py",
    "news_mentions_extract.py",
    "persist_judiciary_data.py",
    "procurement_etenders_extract.py",
    "procurement_hse_tusla_parser.py",
    "procurement_la_payments_extract.py",
    "procurement_la_seed.py",
    "procurement_nphdb_parser.py",
    "procurement_payments_consolidate.py",
    "si_legislation_directory_extract.py",
    "sipo_candidate_expenses_aggregate.py",
    "sipo_donations_paddle_etl.py",
    "sipo_expenses_paddle_etl.py",
    "sipo_promote_to_gold.py",
    "ted_enrich.py",
    "ted_ireland_winner_history_extract.py",
}

RE_PANDAS_IMPORT = re.compile(r"^\s*(?:import pandas\b|from pandas\b)", re.MULTILINE)
BASELINE_PANDAS_IMPORT: set[str] = set()

# ── Rules over utility/pages_code/ ────────────────────────────────────────────

# R6: retired page-local formatter clones. The canonical versions live in
#     ui/format.py — redefining one of these names re-opens the drift the
#     consolidation closed (divergent rounding/NA handling per page).
RE_RETIRED_FORMATTER = re.compile(
    r"^def (_eur|_eur_scale|_eur_full|_fine_eur|_esc|_truthy|_coalesce|_fmt_period|_fmt_meeting_date|fmt_civic_date|fmt_month)\(",
    re.MULTILINE,
)

EXTRACTOR_RULES = [
    ("raw-http", RE_RAW_HTTP, BASELINE_RAW_HTTP, "use services.http_engine (fetch_bytes/fetch_json/polite_headers)"),
    ("ua-literal", RE_UA_LITERAL, BASELINE_UA_LITERAL, "use services.http_engine.polite_headers(browser=...)"),
    ("raw-parquet-write", RE_RAW_PARQUET, BASELINE_RAW_PARQUET, "use services.parquet_io.save_parquet (atomic, zstd)"),
    ("logging-basicconfig", RE_BASICCONFIG, BASELINE_BASICCONFIG, "use services.extract_runner.run_extractor(main)"),
    ("raw-coverage-json", RE_RAW_COVERAGE, BASELINE_RAW_COVERAGE, "use services.coverage_io.save_coverage (atomic)"),
    (
        "pandas-in-etl",
        RE_PANDAS_IMPORT,
        BASELINE_PANDAS_IMPORT,
        "Polars for ETL; pandas only in the UI layer (never-break rule)",
    ),
    (
        "row-iteration",
        RE_ROW_ITERATION,
        BASELINE_ROW_ITERATION,
        "polars row iteration is an anti-pattern above 100k rows -- eliminate it with expressions "
        "(tools/row_iteration_runbook.yaml; prove byte-identical with tools/row_iteration_ab.py)",
    ),
]


def _page_entry_missing_dt_page(source: str, path: Path) -> list[str]:
    """R7: every top-level ``<name>_page`` entry function in pages_code must be
    decorated with @dt_page (CSS + sidebar + error boundary in one path)."""
    out: list[str] = []
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:  # a syntax error should fail loudly, not pass silently
        return [f"{path.name}: syntax error prevented dt_page check ({exc})"]
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        if not node.name.endswith("_page") or node.name.startswith("_"):
            continue
        deco_names = {d.id if isinstance(d, ast.Name) else getattr(d, "attr", "") for d in node.decorator_list}
        if "dt_page" not in deco_names:
            out.append(f"{path.name}:{node.lineno}: entry `{node.name}` lacks @dt_page")
    return out


# ── R9: largest-file ratchet ─────────────────────────────────────────────────
# planning/product/doc/harness/REFACTORING_TOKEN_ECONOMICS.md: an agent's cost to change a file scales
# with the largest file it must read, and the saving from splitting only lands
# when the big file physically shrinks. These are the seven candidates from
# doc/REFACTORING_CANDIDATES.md at their 2026-07-30 baseline line counts.
# Growth past the cap fails: either extract the addition into a module (see the
# candidate plan) or, if the growth is deliberate, raise the cap in this table —
# visibly, in a diff. When a candidate is refactored, ratchet its cap DOWN.
LARGEST_FILE_CAPS = {
    # The shared CSS was extracted unchanged on 2026-08-07. Keep the adapter small
    # and ratchet the order-dependent asset independently.
    "utility/shared_css.py": 48,
    "utility/static/dailtracker.css": 6570,
    # procurement.py (4,665) split into pages_code/procurement/ 2026-07-31 (C2,
    # doc/REFACTORING_CANDIDATES.md) — cap its largest resulting module instead.
    "utility/pages_code/procurement/patterns.py": 737,
    "utility/pages_code/member_overview.py": 2498,
    # Raised 2155→2191 2026-08-01 after measured component growth.
    "utility/ui/components.py": 2191,
    # Raised 2923→3172 2026-08-04 after the privacy-safe code index, bounded JSON
    # reader, external-memory opt-in and nested-outline response caps landed.
    # The cap equals the formatted file exactly; future growth still fails.
    "mcp_server/server.py": 3172,
    "test/sql_views/test_sql_views.py": 3579,
    "extractors/procurement_public_body_extract.py": 2948,
}


def _largest_file_ratchet() -> list[str]:
    out: list[str] = []
    for rel, cap in LARGEST_FILE_CAPS.items():
        path = ROOT / rel
        if not path.exists():  # split/renamed away — the ratchet's win condition
            continue
        with path.open(encoding="utf-8", errors="replace") as fh:
            loc = sum(1 for _ in fh)
        if loc > cap:
            out.append(
                f"{rel}: {loc} lines > cap {cap} — extract the addition into a module "
                f"(doc/REFACTORING_CANDIDATES.md) or raise the cap here deliberately"
            )
    return out


# ── R10: split-candidate gate watch ──────────────────────────────────────────
# doc/REFACTORING_CANDIDATES.md §Scope (2026-07-31): a file qualifies for the
# split-for-tokens program only at >=2,000 lines AND >=30 changes/6mo AND a
# localizing common change — and it gets a cost-of-change bench baseline
# (planning/product/tools/evals/cost_of_change_bench.py) BEFORE anyone splits it. This watch
# NOTES (advisory, never fails) any tracked source file that crosses the size
# threshold and was not part of the 2026-07-31 assessment, so new crossers get
# measured instead of refactored on faith. Churn is deliberately not computed
# here (git-dependent, non-deterministic in CI) — the NOTE tells you to check.
SPLIT_GATE_LINES = 2000
# Assessed 2026-07-31 (already in LARGEST_FILE_CAPS, or excluded with cause in
# the doc's Scope section). Directories whose whole class is excluded:
SPLIT_GATE_EXCLUDED_DIRS = ("extractors/", "iris/", "pipeline_sandbox/", "test/")
SPLIT_GATE_ASSESSED = {
    "utility/pages_code/corporate.py",  # excluded: churn <15/6mo
    "utility/pages_code/lobbying_3.py",  # excluded: churn <15/6mo
}


def _split_gate_watch() -> list[str]:
    out: list[str] = []
    import subprocess

    try:
        tracked = subprocess.run(
            ["git", "ls-files", "*.py"], cwd=str(ROOT), capture_output=True, text=True, check=True
        ).stdout.splitlines()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return out  # no git (e.g. a bare CI checkout step) — the watch is advisory anyway
    for rel in tracked:
        if rel.startswith(SPLIT_GATE_EXCLUDED_DIRS) or rel in SPLIT_GATE_ASSESSED:
            continue
        if rel in LARGEST_FILE_CAPS:
            continue
        path = ROOT / rel
        if not path.exists():
            continue
        with path.open(encoding="utf-8", errors="replace") as fh:
            loc = sum(1 for _ in fh)
        if loc >= SPLIT_GATE_LINES:
            out.append(
                f"{rel}: {loc} lines — crossed the split-gate size threshold since the "
                f"2026-07-31 assessment. Check its churn; if >=30 changes/6mo, freeze a bench "
                f"prompt and record a baseline BEFORE splitting (doc/REFACTORING_CANDIDATES.md §Scope)"
            )
    return out


# ── R8: rule-file self-hygiene ────────────────────────────────────────────────
# The always-loaded instruction files must not use the borrowed-abstraction
# vocabulary that .claude/rules/communication.md bans — "token multipliers" sat in
# CLAUDE.md for months and shipped the counter-example alongside the rule until a
# manual audit caught it (2026-07-20). Zero-tolerance (empty baseline): these files
# are small and hand-edited, so there is nothing to grandfather. communication.md
# and evidence.md are exempt — they QUOTE the banned phrases in order to ban them.
RE_RULE_JARGON = re.compile(
    r"token multiplier|has implications for|the tension here is|\butilize\b|\bleverage\b"
    r"|\boperationali[sz]e\b|\bcommence\b|it's worth noting|it is worth noting",
    re.IGNORECASE,
)
RULE_JARGON_EXEMPT = {"communication.md", "evidence.md"}


def _rule_file_jargon() -> list[str]:
    out: list[str] = []
    # AGENTS.md is the file every agent loads; CLAUDE.md is its one-line adapter and stays listed so a
    # checkout that still holds prose there is read too.
    targets = [ROOT / "AGENTS.md", ROOT / "CLAUDE.md"] + sorted((ROOT / ".claude" / "rules").glob("*.md"))
    for md in targets:
        if not md.exists() or md.name in RULE_JARGON_EXEMPT:
            continue
        in_fence = False
        for lineno, line in enumerate(md.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
            if line.lstrip().startswith("```"):
                in_fence = not in_fence
                continue
            if in_fence or line.lstrip().startswith("|"):  # code + tables may quote
                continue
            m = RE_RULE_JARGON.search(line)
            if m:
                rel = md.relative_to(ROOT).as_posix()
                out.append(f"{rel}:{lineno}: “{m.group(0)}” — use the plain word (communication.md rule 3)")
    return out


# ── R12: extraction quality report (completeness + recall sections) ──────────
# Correctness gates say nothing about what an extraction MISSED (memory:
# feedback_source_fidelity_audit_method). Any extraction OUTPUT directory — one
# holding a corpus/ subdir or a *_clean.jsonl — must ship a quality report (.md)
# containing BOTH "## Completeness" and "## Recall" section markers, per
# doc/EXTRACTION_QUALITY_CHECKLIST.md. Ratchet: dirs predating the rule are
# grandfathered; new extractions fail until the report exists. Deliberately a
# marker check, not a content check — the sections' quality is judgement
# (guardrail-determinism tiers), their PRESENCE is deterministic.
EXTRACTION_QUALITY_SECTIONS = ("## Completeness", "## Recall")
BASELINE_EXTRACTION_QUALITY = {
    "pipeline_sandbox/committee_evidence",
    "pipeline_sandbox/council_minutes",
    "pipeline_sandbox/semistate_minutes",
}


def _extraction_quality_reports() -> list[str]:
    out: list[str] = []
    roots = [ROOT / "pipeline_sandbox", *EXTRACTOR_DIRS]
    seen: set[Path] = set()
    for root in roots:
        if not root.exists():
            continue
        for marker in list(root.glob("*/corpus")) + list(root.glob("*/*_clean.jsonl")):
            d = marker.parent
            if d in seen:
                continue
            seen.add(d)
            rel = d.relative_to(ROOT).as_posix()
            if rel in BASELINE_EXTRACTION_QUALITY:
                continue
            mds = list(d.glob("*.md"))
            ok = any(
                all(s in md.read_text(encoding="utf-8", errors="replace") for s in EXTRACTION_QUALITY_SECTIONS)
                for md in mds
            )
            if not ok:
                out.append(
                    f"{rel}: extraction output with no quality report carrying "
                    f"{' + '.join(EXTRACTION_QUALITY_SECTIONS)} sections — "
                    f"see doc/EXTRACTION_QUALITY_CHECKLIST.md"
                )
    return out


# ── R13: raw parquet writes OUTSIDE the extractor dirs ───────────────────────
# R3 locked save_parquet at 100% in the two extractor roots, but the never-break
# rule ("parquet writes are atomic, zstd, row-floor guard") is repo-wide. The
# 2026-08-01 prose-rule audit swept services/, dail_tracker_core/, votes/,
# attendance/, payments/, iris/, tools/, planning/ and found ONE production
# bypass (planning/product/core/dem.py, fixed same day) — so this locks the
# whole production tree at zero, the R3/R11 move. Sandbox trees and tests stay
# out of scope. The root service and the deliberately vendored planning-product
# service are the two canonical writer implementations.
PARQUET_SCAN_DIRS = (
    "services",
    "dail_tracker_core",
    "votes",
    "attendance",
    "payments",
    "iris",
    "tools",
    "planning",
    "wikidata",
    "committees",
    "reference",
)
PARQUET_SCAN_EXEMPT = {
    "planning/product/services/parquet_io.py",
    "services/parquet_io.py",
}
BASELINE_RAW_PARQUET_REPO: set[str] = set()


def _raw_parquet_outside_extractors() -> list[str]:
    out: list[str] = []
    extractor_rels = {d.relative_to(ROOT).as_posix() for d in EXTRACTOR_DIRS}
    for dirname in PARQUET_SCAN_DIRS:
        root = ROOT / dirname
        if not root.exists():  # planning/product is overlay-tracked; absent in CI checkouts
            continue
        ignored_dirs = {
            "sandbox",
            "pipeline_sandbox",
            "test",
            "__pycache__",
            ".tmp",
            "tmp",
            ".cache",
            "artifacts",
            ".venv",
            ".uv-envs",
            "node_modules",
        }
        source_files = []
        for directory, subdirs, filenames in root.walk():
            # Prune dependency and scratch trees before opening or enumerating their files.
            subdirs[:] = sorted(name for name in subdirs if name not in ignored_dirs)
            source_files.extend(directory / name for name in filenames if name.endswith(".py"))
        for py in sorted(source_files):
            rel = py.relative_to(ROOT).as_posix()
            parts = set(rel.split("/"))
            # ".tmp" skips release-staging copies (e.g. planning/product/.tmp/
            # release-*/), which mirror source files but are build artifacts.
            if parts & ignored_dirs:
                continue
            if rel in PARQUET_SCAN_EXEMPT or rel in BASELINE_RAW_PARQUET_REPO:
                continue
            if any(rel.startswith(ex + "/") for ex in extractor_rels):
                continue  # R3's ground
            if RE_RAW_PARQUET.search(py.read_text(encoding="utf-8", errors="replace")):
                out.append(f"{rel} — use services.parquet_io.save_parquet (atomic, zstd; min_rows opt-in)")
    return out


_ZSTD_POLICY_DIRS = (
    "api",
    "attendance",
    "charity",
    "committees",
    "corporate",
    "dail_tracker_core",
    "debates",
    "extractors",
    "iris",
    "legislation",
    "lobbying",
    "mcp_server",
    "members",
    "payments",
    "pdf_infra",
    "planning",
    "reference",
    "services",
    "shared",
    "tools",
    "utility",
    "votes",
    "wikidata",
)
_ZSTD_POLICY_SKIP = frozenset(
    {
        "product",
        "sandbox",
        "pipeline_sandbox",
        "experimental",
        "archive",
        "test",
        "tests",
        "__pycache__",
        ".tmp",
        "tmp",
        ".cache",
        "artifacts",
        ".venv",
        ".uv-envs",
        "node_modules",
    }
)
_RE_SQL_FORMAT_PARQUET = re.compile(r"FORMAT\s+PARQUET\b[^)\n;]*", re.IGNORECASE)
_RE_DUCKLAKE_ATTACH = re.compile(r"ATTACH\s+['\"]ducklake:", re.IGNORECASE)


def _parquet_string_constants(tree: ast.Module) -> dict[str, str]:
    out: dict[str, str] = {}
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
        ):
            out[node.targets[0].id] = node.value.value
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
        ):
            out[node.target.id] = node.value.value
    return out


def _parquet_func_string_defaults(func: ast.FunctionDef | ast.AsyncFunctionDef) -> dict[str, str]:
    out: dict[str, str] = {}
    positional = [*func.args.posonlyargs, *func.args.args]
    offset = len(positional) - len(func.args.defaults)
    for arg, default in zip(positional[offset:], func.args.defaults, strict=True):
        if isinstance(default, ast.Constant) and isinstance(default.value, str):
            out[arg.arg] = default.value
    for arg, default in zip(func.args.kwonlyargs, func.args.kw_defaults, strict=True):
        if isinstance(default, ast.Constant) and isinstance(default.value, str):
            out[arg.arg] = default.value
    return out


def _is_zstd_value(expr: ast.expr, env: dict[str, str]) -> bool:
    if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
        return expr.value.strip().lower() == "zstd"
    if isinstance(expr, ast.Name):
        val = env.get(expr.id)
        return val is not None and val.strip().lower() == "zstd"
    return False


def parquet_zstd_violations(source: str, rel_path: str) -> list[str]:
    """Static check that PyArrow, Polars/pandas, DuckDB SQL, and DuckLake writers enforce ZSTD."""
    try:
        tree = ast.parse(source, filename=rel_path)
    except SyntaxError as exc:
        return [f"{rel_path}:{exc.lineno}: syntax error prevented parquet ZSTD check ({exc.msg})"]

    violations: list[str] = []
    module_env = _parquet_string_constants(tree)

    def walk(node: ast.AST, env: dict[str, str]) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            child_env = {**env, **_parquet_func_string_defaults(node)}
            for child in ast.iter_child_nodes(node):
                walk(child, child_env)
            return

        if isinstance(node, ast.Call):
            fn = node.func
            attr = fn.attr if isinstance(fn, ast.Attribute) else None
            if attr in {"write_parquet", "to_parquet", "sink_parquet"} and rel_path not in PARQUET_SCAN_EXEMPT:
                violations.append(
                    f"{rel_path}:{node.lineno}: raw .{attr}() bypasses services.parquet_io.save_parquet (atomic, zstd)"
                )

            is_writer = (isinstance(fn, ast.Attribute) and fn.attr == "ParquetWriter") or (
                isinstance(fn, ast.Name) and fn.id == "ParquetWriter"
            )
            is_pq_write_table = (
                isinstance(fn, ast.Attribute)
                and fn.attr == "write_table"
                and isinstance(fn.value, ast.Name)
                and fn.value.id in {"pq", "parquet"}
            )
            if is_writer or is_pq_write_table:
                kw = {k.arg: k.value for k in node.keywords if k.arg is not None}
                has_star = any(k.arg is None for k in node.keywords)
                label = "ParquetWriter" if is_writer else "pq.write_table"
                if "compression" not in kw:
                    if not has_star:
                        violations.append(
                            f"{rel_path}:{node.lineno}: {label}() omits compression='zstd' (PyArrow defaults to SNAPPY)"
                        )
                elif not _is_zstd_value(kw["compression"], env):
                    violations.append(
                        f"{rel_path}:{node.lineno}: {label}() uses non-zstd compression={ast.unparse(kw['compression'])}"
                    )

        for child in ast.iter_child_nodes(node):
            walk(child, env)

    walk(tree, module_env)

    for node in ast.walk(tree):
        text: str | None = None
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            text = node.value
        elif isinstance(node, ast.JoinedStr):
            text = "".join(
                part.value if isinstance(part, ast.Constant) and isinstance(part.value, str) else "{expr}"
                for part in node.values
            )
        if text and _RE_SQL_FORMAT_PARQUET.search(text):
            for match in _RE_SQL_FORMAT_PARQUET.finditer(text):
                if "ZSTD" not in match.group(0).upper():
                    violations.append(
                        f"{rel_path}:{node.lineno}: SQL FORMAT PARQUET omits COMPRESSION ZSTD (DuckDB defaults to SNAPPY)"
                    )

    if _RE_DUCKLAKE_ATTACH.search(source):
        has_zstd = "parquet_compression" in source and ("'zstd'" in source.lower() or '"zstd"' in source.lower())
        if not has_zstd:
            violations.append(
                f"{rel_path}: DuckLake ATTACH omits parquet_compression='zstd' (DuckLake defaults to SNAPPY)"
            )

    return violations


def _parquet_zstd_policy() -> list[str]:
    out: list[str] = []
    for dirname in _ZSTD_POLICY_DIRS:
        root = ROOT / dirname
        if not root.exists():
            continue
        for directory, subdirs, filenames in root.walk():
            subdirs[:] = sorted(name for name in subdirs if name not in _ZSTD_POLICY_SKIP)
            for filename in sorted(filenames):
                if not filename.endswith(".py"):
                    continue
                py = directory / filename
                rel = py.relative_to(ROOT).as_posix()
                if set(rel.split("/")) & _ZSTD_POLICY_SKIP:
                    continue
                out.extend(parquet_zstd_violations(py.read_text(encoding="utf-8", errors="replace"), rel))
    return out


# ── R14: hand-rolled accent-fold normalisation ───────────────────────────────
# Never-break rule: the members join key is the normalised TD name —
# "reuse the existing normaliser; don't invent matching." The canonicals are
# shared/normalise_join_key.py and shared/name_norm.py. 25 files predating this
# rule carry their own unicodedata.normalize("NFKD"/"NFD") call (many fold ORG
# or LA names, which is legitimate — but nothing distinguishes them mechanically,
# so they are grandfathered rather than judged here). The ratchet stops call-site
# #26: a NEW hand-rolled fold either belongs in a shared/ helper or should import
# one. Threat model = library-familiarity bias, same as R11.
RE_HAND_NFKD = re.compile(r"""unicodedata\.normalize\(\s*["']NFK?D["']""")
# The two canonical homes, plus this file (its comments QUOTE the banned call —
# same exemption logic as R8's RULE_JARGON_EXEMPT).
NFKD_CANONICAL = {"shared/normalise_join_key.py", "shared/name_norm.py", "tools/check_conventions.py"}
BASELINE_HAND_NFKD = {
    # council_votes_extract graduated from the sandbox 2026-08-01 carrying _fold():
    # an initial-PRESERVING person-name fold for RosterResolver.initials ("O. Moran"
    # → "Orla Moran"). Neither canonical fits: normalise_join_key SORTS characters
    # (destroys initial+surname structure), name_norm is the ORG-name variant.
    # Documented semantic difference, not drift.
    "extractors/council_votes_extract.py",
    "committees/committees_long_format_etl.py",
    "dail_tracker_core/buyer_xref.py",
    "extractors/_diary_minister.py",
    "extractors/cbi_registers_extract.py",
    "extractors/diary_company_influence.py",
    "extractors/diary_lobbying_overlap.py",
    "extractors/diary_org_match.py",
    "extractors/hsa_comah_extract.py",
    "extractors/judiciary_bench_extract.py",
    "extractors/la_budgets_extract.py",
    "extractors/lgas_audit_reports_extract.py",
    "extractors/lpt_laf_extract.py",
    "extractors/news_mentions_extract.py",
    "extractors/noac_indicators_long_extract.py",
    "extractors/noac_scorecard_extract.py",
    "extractors/noac_scorecard_history_extract.py",
    "extractors/persist_judiciary_data.py",
    "extractors/procurement_payments_consolidate.py",
    "planning/civic/extractors/opr_plan_directions_extract.py",
    "planning/civic/extractors/planning_appeal_outcomes.py",
    "reference/ec_constituency_crosswalk_extract.py",
    "utility/ui/avatars.py",
    "utility/ui/entity_links.py",
    "wikidata/ministerial_tenure_build.py",
    "wikidata/stateboards_wikidata_enrich.py",
}


def _hand_rolled_nfkd() -> tuple[list[str], list[str]]:
    """Returns (violations, stale_baseline_notes)."""
    import subprocess

    try:
        tracked = subprocess.run(
            ["git", "ls-files", "*.py"], cwd=str(ROOT), capture_output=True, text=True, check=True
        ).stdout.splitlines()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return [], []
    offenders: set[str] = set()
    for rel in tracked:
        rel = rel.replace("\\", "/")
        # .cosmic-ray/ holds mutation-target copies that are deliberately
        # self-contained: importing the shared normaliser would remove the very
        # fold logic the mutation session exists to mutate (commit 8827eee1).
        if rel.startswith(("test/", "pipeline_sandbox/", ".cosmic-ray/")) or rel in NFKD_CANONICAL:
            continue
        path = ROOT / rel
        if not path.exists():
            continue
        if RE_HAND_NFKD.search(path.read_text(encoding="utf-8", errors="replace")):
            offenders.add(rel)
    violations = [
        f"{rel} — import shared.normalise_join_key / shared.name_norm instead of hand-rolling the fold"
        for rel in sorted(offenders - BASELINE_HAND_NFKD)
    ]
    stale = [
        f"[hand-rolled-nfkd] {rel} no longer offends — remove it from the baseline (ratchet down)"
        for rel in sorted(BASELINE_HAND_NFKD - offenders)
    ]
    return violations, stale


# ── Streamlit API compliance (was civic-ui-review "Pass B") ───────────────────
# Moved out of the review skill 2026-08-01. These are decidable by reading the
# source, so a model re-deciding them each review was both slower and less
# reliable: the skill's `html.escape` check was a false NEGATIVE on
# lobbying_3.py, which escapes via `from html import escape as _h` (line 95).
# Keeping them here frees the skill to spend its attention on what only a human
# or a rendered page can judge.
RE_API_RULES = (
    (
        "unsafe-allow-html",
        re.compile(r"unsafe_allow_html\s*=\s*True"),
        "use st.html(...) — st.markdown(unsafe_allow_html=True) is the deprecated path",
    ),
    (
        "use-container-width",
        re.compile(r"use_container_width\s*=\s*True"),
        'use width="stretch"',
    ),
    (
        "radio-horizontal",
        re.compile(r"st\.radio\((?:[^()]|\([^()]*\))*horizontal\s*=\s*True", re.S),
        "use st.segmented_control(...) for a 2-5 option toggle",
    ),
    (
        "blank-write-spacer",
        re.compile(r"st\.write\(\s*['\"]\s*['\"]\s*\)"),
        "use st.space(n) for vertical spacing",
    ),
    (
        "page-local-css",
        re.compile(r"<style"),
        "move the rules into utility/shared_css.py — page-local CSS forks the design system",
    ),
)

# Grandfathered at introduction (2026-08-01). Counts then: unsafe-allow-html 20
# occurrences across 9 files, page-local-css 15 across 8. The other three rules
# start EMPTY — they had zero offenders, so they are a pure ratchet.
BASELINE_API: dict[str, set[str]] = {
    "unsafe-allow-html": {
        "committees.py",
        "corporate.py",
        "election_2024.py",
        "judiciary.py",
        "lobbying_3.py",
        "public_appointments.py",
        "statutory_instruments.py",
        "support.py",
        "what_they_own.py",
    },
    "page-local-css": {
        "corporate.py",
        "election_2024.py",
        "judiciary.py",
        "patterns.py",
        "public_appointments.py",
        "statutory_instruments.py",
        "your_council.py",
    },
    "use-container-width": set(),
    "radio-horizontal": set(),
    "blank-write-spacer": set(),
}

# Both escapers count. `ui.format.esc` (format.py:115) is the repo's canonical one —
# it wraps html.escape and renders NA as "". Recognising only the stdlib spelling
# reproduced the exact false positive this rule exists to prevent: 13 of the 14
# first-run hits were files escaping correctly through `from ui.format import esc`.
RE_ESCAPE_IMPORT = re.compile(
    r"^\s*(?:from\s+html\s+import\s+escape|import\s+html\b|from\s+ui\.format\s+import\s+[^\n]*\besc\b)",
    re.M,
)
RE_HTML_FSTRING = re.compile(r"st\.html\(\s*f['\"]")


def _streamlit_api_compliance() -> tuple[list[str], list[str]]:
    """Returns (violations, stale_baseline_notes)."""
    violations: list[str] = []
    found: dict[str, set[str]] = {rule: set() for rule, _, _ in RE_API_RULES}
    for py in sorted(PAGES.rglob("*.py")):
        source = py.read_text(encoding="utf-8", errors="replace")
        rel = py.relative_to(ROOT).as_posix()
        for rule, regex, fix in RE_API_RULES:
            match = regex.search(source)
            if not match:
                continue
            found[rule].add(py.name)
            if py.name in BASELINE_API[rule]:
                continue
            line = source[: match.start()].count("\n") + 1
            violations.append(f"[{rule}] {rel}:{line} — {fix}")
        # Escaping is checked at FILE level and alias-aware on purpose: matching
        # the literal string "html.escape(" misses every aliased import, which is
        # exactly how the old skill checklist cleared a file it should have read.
        if RE_HTML_FSTRING.search(source) and not RE_ESCAPE_IMPORT.search(source):
            violations.append(
                f'[unescaped-html] {rel} — interpolates into st.html(f"...") but imports no '
                f"escaper; add `from html import escape`"
            )
    stale = [
        f"[{rule}] {name} no longer offends — remove it from BASELINE_API (ratchet down)"
        for rule in sorted(BASELINE_API)
        for name in sorted(BASELINE_API[rule] - found[rule])
    ]
    return violations, stale


# ── Shared helpers for R15-R20 ────────────────────────────────────────────────
# These rules read the AST, not the raw text: a comment or docstring that QUOTES a
# banned call (council_votes_extract.py:108 describes the difflib defect it fixed)
# must not count, and an aliased import must not slip past.
_SKIP_DIRS = {"__pycache__", ".venv", "node_modules", "sandbox", "pipeline_sandbox"}


def _py_files(root: Path) -> list[Path]:
    if not root.exists():
        return []
    return sorted(p for p in root.rglob("*.py") if not set(p.relative_to(root).parts[:-1]) & _SKIP_DIRS)


def _root_label(root: Path) -> str:
    try:
        return root.relative_to(ROOT).as_posix()
    except ValueError:
        return root.as_posix()


def _empty_scan(rule: str, roots: tuple[Path, ...], files: list[Path]) -> list[str]:
    """Violations for a missing scan root, or for a root that holds none of the scanned ``files``: an empty
    scan is not a pass.

    Each root is judged on its own, so a populated root cannot hide an empty one. Without this a moved or
    renamed folder turns the rule into a silent pass, and every baseline row only shows up as a stale NOTE."""
    missing = [
        f"[{rule}] {_root_label(root)}/ — the scan root is missing, so this rule checked nothing: restore the "
        "folder or correct its path in tools/check_conventions.py"
        for root in roots
        if not root.is_dir()
    ]
    empty = [root for root in roots if root.is_dir() and not any(py.is_relative_to(root) for py in files)]
    if not empty:
        return missing
    labels = ", ".join(f"{_root_label(root)}/" for root in empty)
    return missing + [
        f"[{rule}] {labels} — zero files scanned, so this rule checked nothing there: correct the scan path or "
        "file pattern in tools/check_conventions.py"
    ]


def _import_aliases(tree: ast.AST, module: str, names: set[str]) -> tuple[set[str], set[str]]:
    """Local names bound to ``module`` itself, and to ``names`` imported from it.

    ``from module import *`` binds every one of ``names``."""
    modules: set[str] = set()
    bound: set[str] = set()
    parent, _, leaf = module.rpartition(".")
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.asname or module for alias in node.names if alias.name == module)
        elif isinstance(node, ast.ImportFrom) and node.module == module:
            star = any(alias.name == "*" for alias in node.names)
            bound.update(names if star else {alias.asname or alias.name for alias in node.names if alias.name in names})
        elif isinstance(node, ast.ImportFrom) and parent and node.module == parent:
            modules.update(alias.asname or leaf for alias in node.names if alias.name == leaf)
    return modules, bound


@functools.lru_cache(maxsize=512)
def _parse(source: str) -> ast.Module:
    """R18 and R19 read the same page files; parse each once. Callers must not mutate the tree."""
    return ast.parse(source)


def _dotted(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        head = _dotted(node.value)
        return f"{head}.{node.attr}" if head else ""
    return ""


def _string_constants(tree: ast.AST) -> list[tuple[int, str]]:
    """(line, text) of every str literal (f-string parts included) except docstrings."""
    docstrings: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                docstrings.add(id(first.value))
    return [
        (node.lineno, node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings
    ]


def _scan(files: list[Path], detector, prefilter: re.Pattern[str], rule: str) -> tuple[dict[str, list[int]], list[str]]:
    """Run ``detector(source) -> [line, ...]`` over files the cheap ``prefilter`` regex matches.

    Returns ({rel: lines}, syntax_error_violations). A file that does not parse fails
    loudly instead of passing silently (same stance as R7)."""
    hits: dict[str, list[int]] = {}
    errors: list[str] = []
    for py in files:
        source = py.read_text(encoding="utf-8", errors="replace")
        if not prefilter.search(source):
            continue
        rel = py.relative_to(ROOT).as_posix()
        try:
            lines = detector(source)
        except SyntaxError as exc:
            errors.append(f"[{rule}] {rel}:{exc.lineno or 1} — syntax error prevented the check; fix the syntax")
            continue
        if lines:
            hits[rel] = lines
    return hits, errors


@dataclass(frozen=True)
class CountRatchet:
    """One per-file count ratchet: its rule tag, its baseline and how its messages read."""

    rule: str
    baseline: dict[str, int]
    baseline_name: str
    what: str
    fix: str


def _count_ratchet(ratchet: CountRatchet, hits: dict[str, list[int]]) -> tuple[list[str], list[str]]:
    """Per-file COUNT ratchet: a grandfathered file may not gain a new occurrence either.

    A set-of-files baseline would let a grandfathered file keep growing the pattern;
    counting closes that hole while still pinning every grandfathered file by name."""
    rule, baseline, baseline_name, what = ratchet.rule, ratchet.baseline, ratchet.baseline_name, ratchet.what
    violations: list[str] = []
    stale: list[str] = []
    for rel in sorted(hits):
        lines = hits[rel]
        allowed = baseline.get(rel, 0)
        if len(lines) <= allowed:
            continue
        shown = ",".join(str(n) for n in lines[:12]) + (f" (+{len(lines) - 12} more)" if len(lines) > 12 else "")
        allow = f"{baseline_name} allows {allowed}" if allowed else "none allowed"
        violations.append(f"[{rule}] {rel}:{shown} — {len(lines)} {what}, {allow}: {ratchet.fix}")
    for rel, allowed in sorted(baseline.items()):
        found = len(hits.get(rel, []))
        if found < allowed:
            action = f"lower it to {found}" if found else "remove the entry"
            stale.append(f"[{rule}] {rel} has {found} {what} where {baseline_name} allows {allowed} — {action}")
    return violations, stale


# ── R15: ad-hoc DuckDB connections in query functions ────────────────────────
# dail_tracker_core/AGENTS.md L5: "Reuse the shared connection and view-registration
# helpers. Do not open ad-hoc DuckDB connections in query functions." A query that opens
# its own connection runs against no registered views and outside the connection setup in
# dail_tracker_core/connections.py. Zero offenders at introduction (2026-12-10), so the
# baseline is empty: the R3 move. connections.py and db.py sit outside queries/ on purpose.
# Module-level calls that run on duckdb's default in-process connection count too (duckdb.sql,
# duckdb.execute, duckdb.query, duckdb.read_parquet, duckdb.table and the rest of DUCKDB_MODULE_CALLS):
# that connection is just as ad hoc. None of them had an offender on 2026-12-10.
BASELINE_ADHOC_DUCKDB: set[str] = set()
DUCKDB_MODULE_CALLS = {
    "connect",
    "cursor",
    "default_connection",
    "execute",
    "from_arrow",
    "from_df",
    "query",
    "read_csv",
    "read_json",
    "read_parquet",
    "sql",
    "table",
    "values",
    "view",
}


def duckdb_connect_lines(source: str) -> list[int]:
    """Line numbers of calls to DUCKDB_MODULE_CALLS on the duckdb module itself, alias-aware."""
    tree = _parse(source)
    modules, funcs = _import_aliases(tree, "duckdb", DUCKDB_MODULE_CALLS)
    modules.add("duckdb")
    lines = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if (
            isinstance(func, ast.Attribute) and func.attr in DUCKDB_MODULE_CALLS and _dotted(func.value) in modules
        ) or (isinstance(func, ast.Name) and func.id in funcs):
            lines.append(node.lineno)
    return sorted(lines)


def _adhoc_duckdb_connect() -> tuple[list[str], list[str]]:
    rule = "adhoc-duckdb-connect"
    root = ROOT / "dail_tracker_core" / "queries"
    files = _py_files(root)
    # Every way to reach duckdb's module functions names the module, aliases included.
    hits, errors = _scan(files, duckdb_connect_lines, re.compile(r"duckdb"), rule)
    fix = (
        "take the connection as a parameter or get it from dail_tracker_core.connections "
        "(domain_conn / api_conn) or dail_tracker_core.db.connect_with_views, which register the views; "
        "a query function never calls duckdb.connect, nor a module-level duckdb call such as duckdb.sql, "
        "duckdb.query or duckdb.read_parquet, which run on duckdb's default connection"
    )
    violations = (
        _empty_scan(rule, (root,), files)
        + errors
        + [
            f"[{rule}] {rel}:{line} — {fix}"
            for rel, lines in sorted(hits.items())
            if rel not in BASELINE_ADHOC_DUCKDB
            for line in lines
        ]
    )
    stale = [
        f"[{rule}] {rel} no longer offends — remove it from the baseline"
        for rel in sorted(BASELINE_ADHOC_DUCKDB - set(hits))
    ]
    return violations, stale


# ── R16: every extractor ships a test ────────────────────────────────────────
# extractors/AGENTS.md L6: "Add or update the closest test/extractors/test_<name>.py
# test." Only EXISTENCE is decidable; whether the test covers the change stays review
# work. A test counts under either spelling, test_<stem>.py or test_<stem minus
# _extract>.py (10 extractors used the short form at introduction), or under an explicit
# alias below for a test that imports the extractor under another name.
EXTRACTOR_TEST_DIR = ("test", "extractors")
EXTRACTOR_TEST_ALIASES = {
    # imports procurement_etenders_extract as pe (test file line 24)
    "extractors/procurement_etenders_extract.py": "test/extractors/test_procurement_etenders_sentinels.py",
    # imports planning.civic.extractors.opr_plan_directions_extract (test file line 22)
    "planning/civic/extractors/opr_plan_directions_extract.py": "test/sql_views/test_la_plan_directions.py",
}
# Frozen 2026-12-10: the 28 *_extract.py files with no test. This set may only SHRINK.
BASELINE_EXTRACTOR_WITHOUT_TEST: set[str] = {
    "extractors/cbi_registers_extract.py",
    "extractors/census_saps_land_extract.py",
    "extractors/cso_pxstat_extract.py",
    "extractors/dafm_forestry_extract.py",
    "extractors/disclosed_bq_po_newbodies_extract.py",
    "extractors/epa_licensed_facilities_extract.py",
    "extractors/etenders_live_tenders_extract.py",
    "extractors/fj_land_price_extract.py",
    "extractors/housing_construction_pipeline_extract.py",
    "extractors/ipav_farming_extract.py",
    "extractors/la_afs_balancesheet_extract.py",
    "extractors/la_afs_loanmovement_extract.py",
    "extractors/la_councillor_payments_extract.py",
    "extractors/lgas_audit_reports_extract.py",
    "extractors/local_authority_arv_extract.py",
    "extractors/lpt_laf_extract.py",
    "extractors/ministerial_diaries_extract.py",
    "extractors/nphdb_bam_disclosures_extract.py",
    "extractors/npws_datasheets_extract.py",
    "extractors/ppr_sales_extract.py",
    "extractors/procurement_la_payments_extract.py",
    "extractors/procurement_public_body_extract.py",
    "extractors/si_legislation_directory_extract.py",
    "extractors/si_lrc_classlist_extract.py",
    "extractors/ted_ireland_buyer_history_extract.py",
    "extractors/ted_ireland_extract.py",
    "extractors/ted_ireland_tenders_extract.py",
    "extractors/ted_ireland_winner_history_extract.py",
}


def _extractor_has_test(rel: str, stem: str) -> bool:
    tests = ROOT.joinpath(*EXTRACTOR_TEST_DIR)
    short = stem.removesuffix("_extract")
    if (tests / f"test_{stem}.py").exists() or (tests / f"test_{short}.py").exists():
        return True
    alias = EXTRACTOR_TEST_ALIASES.get(rel)
    return bool(alias) and (ROOT / alias).exists()


def _extractors_without_tests() -> tuple[list[str], list[str]]:
    rule = "extractor-without-test"
    extractors = [py for exdir in EXTRACTOR_DIRS for py in sorted(exdir.glob("*_extract.py"))]
    missing: set[str] = set()
    for py in extractors:
        rel = py.relative_to(ROOT).as_posix()
        if not _extractor_has_test(rel, py.stem):
            missing.add(rel)
    test_dir = "/".join(EXTRACTOR_TEST_DIR)
    violations = _empty_scan(rule, tuple(EXTRACTOR_DIRS), extractors) + [
        f"[{rule}] {rel}:1 — no {test_dir}/test_{Path(rel).stem}.py exists: add one that runs the "
        f"extractor's parsing on a small fixture before the extractor merges"
        for rel in sorted(missing - BASELINE_EXTRACTOR_WITHOUT_TEST)
    ]
    stale = [
        f"[{rule}] {rel} now has a test or no longer exists — remove it from BASELINE_EXTRACTOR_WITHOUT_TEST"
        for rel in sorted(BASELINE_EXTRACTOR_WITHOUT_TEST - missing)
    ]
    return violations, stale


# ── R17: pandas in dail_tracker_core ─────────────────────────────────────────
# .claude/rules/data-access.md L20: polars for heavy transforms, pandas only at the
# render boundary. dail_tracker_core is shared by the API, the MCP server and the UI, so
# it is not that boundary: utility/ is. R11 covers the extractor roots only; this extends
# the same regex to the core package. Frozen 2026-12-10 at today's importers.
BASELINE_PANDAS_IN_CORE: set[str] = {
    "dail_tracker_core/attendance.py",
    "dail_tracker_core/dossiers.py",
    "dail_tracker_core/queries/lobbying.py",
    "dail_tracker_core/queries/votes.py",
    "dail_tracker_core/results.py",
    "dail_tracker_core/serialize.py",
}


def _pandas_in_core() -> tuple[list[str], list[str]]:
    rule = "pandas-in-core"
    root = ROOT / "dail_tracker_core"
    files = _py_files(root)
    offenders: dict[str, list[int]] = {}
    for py in files:
        source = py.read_text(encoding="utf-8", errors="replace")
        lines = [source[: m.start()].count("\n") + 1 for m in RE_PANDAS_IMPORT.finditer(source)]
        if lines:
            offenders[py.relative_to(ROOT).as_posix()] = lines
    fix = (
        "dail_tracker_core feeds the API, MCP and UI, so keep it in polars/duckdb "
        "and convert to pandas only in utility/ where the page renders"
    )
    violations = _empty_scan(rule, (root,), files) + [
        f"[{rule}] {rel}:{line} — {fix}"
        for rel, lines in sorted(offenders.items())
        if rel not in BASELINE_PANDAS_IN_CORE
        for line in lines
    ]
    stale = [
        f"[{rule}] {rel} no longer imports pandas — remove it from BASELINE_PANDAS_IN_CORE"
        for rel in sorted(BASELINE_PANDAS_IN_CORE - set(offenders))
    ]
    return violations, stale


# R17 also counts the calls that make a pandas frame with no pandas import in the file:
# duckdb's .df() / .fetchdf() / .fetch_df() and polars or Arrow .to_pandas(). Frozen 2026-12-10
# as per-file COUNTS (see _count_ratchet), so a grandfathered file cannot add a second one.
PANDAS_CALLS = {"df", "fetchdf", "fetch_df", "to_pandas"}
BASELINE_PANDAS_CALLS_IN_CORE: dict[str, int] = {
    "dail_tracker_core/dossiers.py": 1,  # :688 publisher names via .df()
    "dail_tracker_core/queries/__init__.py": 1,  # :51 the shared query runner's .df()
}


def pandas_call_lines(source: str) -> list[int]:
    """One entry per ``.df()``, ``.fetchdf()``, ``.fetch_df()`` or ``.to_pandas()`` call."""
    tree = _parse(source)
    return sorted(
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in PANDAS_CALLS
    )


def _pandas_calls_in_core() -> tuple[list[str], list[str]]:
    rule = "pandas-call-in-core"
    root = ROOT / "dail_tracker_core"
    files = _py_files(root)
    prefilter = re.compile(r"\.\s*(?:df|fetchdf|fetch_df|to_pandas)\s*\(")
    hits, errors = _scan(files, pandas_call_lines, prefilter, rule)
    ratchet = CountRatchet(
        rule=rule,
        baseline=BASELINE_PANDAS_CALLS_IN_CORE,
        baseline_name="BASELINE_PANDAS_CALLS_IN_CORE",
        what="pandas conversion call(s)",
        fix="dail_tracker_core feeds the API, MCP and UI, so return polars (.pl()) or rows and convert to "
        "pandas only in utility/ where the page renders",
    )
    violations, stale = _count_ratchet(ratchet, hits)
    return _empty_scan(rule, (root,), files) + errors + violations, stale


def _pages_dir() -> Path:
    """Read at call time, so a test that repoints ROOT repoints this too."""
    return ROOT / "utility" / "pages_code"


# ── R18: inline style= attributes in page HTML ───────────────────────────────
# dail_tracker_bold_ui_contract_pack_v5/AGENTS.md L232: "Add reusable global classes
# when needed. Do not create a new page-local CSS system. No inline style="" attributes."
# Read from str literals only, so a Python keyword argument named style= never counts.
# Frozen 2026-12-10 as per-file COUNTS (see _count_ratchet): most page files carried some
# at introduction, so a file-level baseline would have exempted most of the tree.
RE_INLINE_STYLE = re.compile(r"""(?<![\w-])style\s*=\s*["']""", re.IGNORECASE)
# 242 attributes across 27 files at introduction.
BASELINE_INLINE_STYLE: dict[str, int] = {
    "utility/pages_code/accommodation_spend.py": 39,
    "utility/pages_code/body.py": 1,
    "utility/pages_code/committees.py": 6,
    "utility/pages_code/company.py": 3,
    "utility/pages_code/constituency.py": 7,
    "utility/pages_code/corporate.py": 16,
    "utility/pages_code/election_2024.py": 20,
    "utility/pages_code/follow_the_money.py": 1,
    "utility/pages_code/housing.py": 3,
    "utility/pages_code/judiciary.py": 9,
    "utility/pages_code/legislation.py": 1,
    "utility/pages_code/lobbying_3.py": 12,
    "utility/pages_code/local_government.py": 14,
    "utility/pages_code/member_overview.py": 7,
    "utility/pages_code/ministerial_diaries.py": 14,
    "utility/pages_code/procurement/_shared.py": 1,
    "utility/pages_code/procurement/councils.py": 4,
    "utility/pages_code/procurement/national.py": 1,
    "utility/pages_code/procurement/patterns.py": 5,
    "utility/pages_code/procurement/pay_profiles.py": 3,
    "utility/pages_code/procurement/profiles.py": 3,
    "utility/pages_code/procurement/ted.py": 3,
    "utility/pages_code/public_appointments.py": 8,
    "utility/pages_code/public_payments.py": 9,
    "utility/pages_code/statutory_instruments.py": 8,
    "utility/pages_code/your_council.py": 13,
    "utility/pages_code/your_councillors.py": 31,
}


def inline_style_lines(source: str) -> list[int]:
    """One entry per inline style= attribute inside a string literal (docstrings excluded)."""
    tree = _parse(source)
    return sorted(line for line, text in _string_constants(tree) for _ in RE_INLINE_STYLE.finditer(text))


def _inline_style() -> tuple[list[str], list[str]]:
    root = _pages_dir()
    files = _py_files(root)
    hits, errors = _scan(files, inline_style_lines, re.compile(r"style\s*=", re.IGNORECASE), "inline-style")
    errors = _empty_scan("inline-style", (root,), files) + errors
    ratchet = CountRatchet(
        rule="inline-style",
        baseline=BASELINE_INLINE_STYLE,
        baseline_name="BASELINE_INLINE_STYLE",
        what="inline style= attribute(s)",
        fix='move the styling into a reusable class in utility/static/dailtracker.css and use class="..." instead',
    )
    violations, stale = _count_ratchet(ratchet, hits)
    return errors + violations, stale


# ── R19: custom JavaScript outside the one component module ──────────────────
# dail_tracker_bold_ui_contract_pack_v5/AGENTS.md L33 bans injecting <script> tags;
# L36: "Custom JavaScript is permitted only via the CCv2 API (st.components.v2.component())".
# A <script> inside any str literal, or a streamlit.components.v1.html(...) call, in page
# or ui code is an offence unless it is in JS_COMPONENT_MODULES. Zero offenders at
# introduction (2026-12-10; utility/ui/components.py:1910 mentions <script> in a comment,
# which this AST scan ignores), so there is no baseline.
JS_COMPONENT_MODULES = {"utility/ui/spa_links.py"}
RE_SCRIPT_TAG = re.compile(r"<script\b", re.IGNORECASE)


def custom_js_lines(source: str) -> list[int]:
    tree = _parse(source)
    lines = [line for line, text in _string_constants(tree) if RE_SCRIPT_TAG.search(text)]
    modules, funcs = _import_aliases(tree, "streamlit.components.v1", {"html"})
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr == "html":
            owner = _dotted(func.value)
            if owner in modules or owner == "components.v1" or owner.endswith(".components.v1"):
                lines.append(node.lineno)
        elif isinstance(func, ast.Name) and func.id in funcs:
            lines.append(node.lineno)
    return sorted(lines)


def _custom_js() -> tuple[list[str], list[str]]:
    rule = "custom-js"
    roots = (_pages_dir(), ROOT / "utility" / "ui")
    files = [py for root in roots for py in _py_files(root)]
    prefilter = re.compile(r"<script|streamlit\.components|components\.v1", re.IGNORECASE)
    hits, errors = _scan(files, custom_js_lines, prefilter, rule)
    errors = _empty_scan(rule, roots, files) + errors
    allowed = sorted(JS_COMPONENT_MODULES)[0]
    fix = (
        "custom JavaScript is allowed only as a CCv2 component (st.components.v2.component) in "
        f"{allowed}; render markup with st.html and no <script> tag or components.html call"
    )
    violations = errors + [
        f"[{rule}] {rel}:{line} — {fix}"
        for rel, lines in sorted(hits.items())
        if rel not in JS_COMPONENT_MODULES
        for line in lines
    ]
    return violations, []


# ── R20: fuzzy matching of person or organisation names in extractors ────────
# R14 stops a hand-rolled accent fold; it does not stop similarity matching, which is how
# two different people became one: council_votes_extract.normalise_members folded names
# with difflib.get_close_matches(cutoff=0.6) and gave John Pender's votes to Daniel Pender
# (fixed in commit 4d1f7e4a30, which moved it onto RosterResolver). Counted: calls to
# difflib.get_close_matches / difflib.SequenceMatcher (alias-aware, and bare calls after
# `from difflib import *`), imports of a
# third-party fuzzy matcher, and DuckDB similarity functions inside SQL strings. The
# shared resolvers live in shared/, outside this scan. Frozen 2026-12-10 as per-file
# COUNTS, so a grandfathered file cannot add a second matcher either.
FUZZY_LIBS = (
    "rapidfuzz",
    "thefuzz",
    "fuzzywuzzy",
    "jellyfish",
    "Levenshtein",
    "textdistance",
    "polyleven",
    "strsimpy",
    "fuzzyset",
    "recordlinkage",
    "splink",
)
RE_SQL_SIMILARITY = re.compile(
    r"\b(?:jaro_winkler_similarity|jaro_similarity|damerau_levenshtein|levenshtein|jaccard)\s*\(", re.IGNORECASE
)
# council_votes_extract.py: RosterResolver.initials (:293) and the corpus-roster fold (:1010) use
# SequenceMatcher >= 0.86 on the SURNAME only, after an exact first-initial match, and keep the row
# as printed when the match is ambiguous. sipo_expenses_paddle_etl.match_constituency (:116, :119)
# matches OCR'd CONSTITUENCY names with get_close_matches(cutoff=0.80). The scan is not semantic, so
# both are grandfathered rather than judged here.
BASELINE_FUZZY_NAME_MATCH: dict[str, int] = {
    "extractors/council_votes_extract.py": 2,
    "extractors/sipo_expenses_paddle_etl.py": 2,
}


def fuzzy_match_lines(source: str) -> list[int]:
    tree = _parse(source)
    modules, funcs = _import_aliases(tree, "difflib", {"get_close_matches", "SequenceMatcher"})
    lines = [line for line, text in _string_constants(tree) if RE_SQL_SIMILARITY.search(text)]
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            if (
                isinstance(func, ast.Attribute)
                and func.attr in {"get_close_matches", "SequenceMatcher"}
                and _dotted(func.value) in modules
            ) or (isinstance(func, ast.Name) and func.id in funcs):
                lines.append(node.lineno)
        elif isinstance(node, ast.Import):
            lines.extend(node.lineno for a in node.names if a.name.split(".")[0] in FUZZY_LIBS)
        elif isinstance(node, ast.ImportFrom) and node.module and node.module.split(".")[0] in FUZZY_LIBS:
            lines.append(node.lineno)
    return sorted(lines)


def _fuzzy_name_matching() -> tuple[list[str], list[str]]:
    rule = "fuzzy-name-match"
    files = [py for exdir in EXTRACTOR_DIRS for py in _py_files(exdir)]
    prefilter = re.compile("|".join(("difflib", "jaro", "levenshtein", "jaccard", *FUZZY_LIBS)), re.IGNORECASE)
    hits, errors = _scan(files, fuzzy_match_lines, prefilter, rule)
    errors = _empty_scan(rule, tuple(EXTRACTOR_DIRS), files) + errors
    ratchet = CountRatchet(
        rule=rule,
        baseline=BASELINE_FUZZY_NAME_MATCH,
        baseline_name="BASELINE_FUZZY_NAME_MATCH",
        what="fuzzy matcher(s)",
        fix="similarity matching merged two different councillors in commit 4d1f7e4a30, so match names on an "
        "exact key from shared.normalise_join_key or shared.name_norm, or through a resolver that refuses "
        "ambiguous candidates, and quarantine what does not match",
    )
    violations, stale = _count_ratchet(ratchet, hits)
    return errors + violations, stale


# -- R21: pipeline_sandbox/ stays on its own side of the import line --
# dail_tracker_bold_ui_contract_pack_v5/CLAUDE.md L98-L104: pipeline_sandbox/ is self-contained. It does
# not import the main pipeline, and nothing outside it calls into it. Two directions, read with ast:
# (a) a module outside pipeline_sandbox/ and test/ imports pipeline_sandbox or a submodule; (b) a module
# under pipeline_sandbox/ imports the root pipeline module. Both counts were zero on 2026-12-10, so the
# baseline is empty: the R3 move. test/ may import the sandbox to test it. Git supplies the file list:
# tracked .py files plus untracked ones that no ignore rule covers. So a new file counts before it is
# staged, and an ignored scratch tree (logs/, tmp/) is never read. A tree that is not a git checkout (a
# test's tmp_path), or one where git fails, is walked instead, and the run prints one NOTE that says so and
# why. Git mode does not read inside a submodule or an untracked nested repository; the public tree has neither.
# Scope: what the scan for (a) leaves out besides pipeline_sandbox/ itself, dot-folders and
# _BOUNDARY_SKIP_NAMES. data/ holds pipeline output; planning/product/ and apps/public-signal/ are separate
# private repositories this one does not track.
SANDBOX_BOUNDARY_SKIP = frozenset({"test", "data", "planning/product", "apps/public-signal"})
# Folder names R21 never reads, wherever they sit. Unlike _SKIP_DIRS this set leaves out "sandbox". A
# folder such as planning/civic/sandbox/ sits outside pipeline_sandbox/, so an import from it crosses the line.
_BOUNDARY_SKIP_NAMES = frozenset({"__pycache__", "node_modules"})
BASELINE_PIPELINE_SANDBOX_IMPORTS: set[str] = set()
DYNAMIC_IMPORT_CALLS = {"import_module", "__import__"}
# The separator every rule here prints, spelled with chr so this file gains no non-ASCII byte.
_EM_DASH = chr(0x2014)
_SANDBOX_INWARD_FIX = (
    "pipeline_sandbox/ holds experiments, so promote the code you need into a live package with its tests "
    "and import it from there"
)
_SANDBOX_OUTWARD_FIX = (
    "a pipeline_sandbox/ module is self-contained, so read the parquet or CSV the pipeline writes instead of "
    "importing the pipeline module"
)


def _imported_names(node: ast.AST) -> list[str]:
    """Absolute module names an import statement, or an import_module / __import__ call with a literal, loads.

    The literal may be the first argument or the `name=` keyword. The rule cannot see a name built at run
    time (an f-string or a variable), code run through exec or runpy, or a sys.path edit followed by a plain
    import of a module inside pipeline_sandbox/."""
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if isinstance(node, ast.ImportFrom):
        return [node.module] if node.module and not node.level else []
    if isinstance(node, ast.Call) and _dotted(node.func).rpartition(".")[2] in DYNAMIC_IMPORT_CALLS:
        keyword = next((kw.value for kw in node.keywords if kw.arg == "name"), None)
        first = node.args[0] if node.args else keyword
        return [first.value] if isinstance(first, ast.Constant) and isinstance(first.value, str) else []
    return []


def module_import_lines(source: str, module: str) -> list[int]:
    """Line numbers of imports that load ``module`` or one of its submodules.

    A relative import never reaches a top-level module, so it never counts."""
    tree = _parse(source)
    return sorted(
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom, ast.Call))  # the only nodes _imported_names reads
        and any(name == module or name.startswith(module + ".") for name in _imported_names(node))
    )


def _scanned_folder(folder: PurePosixPath, skip: frozenset[str]) -> bool:
    """Whether R21 reads ``folder``, a path relative to its scan root.

    A dot-folder, a _BOUNDARY_SKIP_NAMES name and a ``skip`` path are left out."""
    name = folder.name
    return not name.startswith(".") and name not in _BOUNDARY_SKIP_NAMES and folder.as_posix() not in skip


def _walk_modules(root: Path, skip: frozenset[str] = frozenset()) -> list[Path]:
    """Every .py file under ``root`` in a folder R21 reads. This is the fallback when git cannot list files."""
    found: list[Path] = []
    for directory, subdirs, filenames in root.walk():
        rel = PurePosixPath(directory.relative_to(root).as_posix())
        subdirs[:] = sorted(name for name in subdirs if _scanned_folder(rel / name, skip))
        found.extend(directory / name for name in filenames if name.endswith(".py"))
    return sorted(found)


def _git_modules(root: Path) -> list[Path] | None:
    """The .py files git lists under ``root``: tracked ones, plus untracked ones no ignore rule covers.

    None when ``root`` is not the top of a git checkout or git fails, so the caller walks the folder instead.
    A listed file that is not on disk (outside a sparse checkout, or deleted) is left out. git lists a
    submodule as one entry and an untracked nested repository as one folder, so the files inside either are
    not read in git mode; the public tree has neither."""
    if not (root / ".git").exists():
        return None
    try:
        listed = subprocess.run(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.py"],
            cwd=root,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    return sorted({root / rel for rel in listed.split("\0") if rel and (root / rel).is_file()})


def _in_scanned_folders(path: Path, root: Path, skip: frozenset[str]) -> bool:
    """Whether every folder between ``root`` and ``path`` is one R21 reads."""
    rel = PurePosixPath(path.relative_to(root).as_posix())
    return all(_scanned_folder(folder, skip) for folder in list(rel.parents)[:-1])


def _walk_note(root: Path) -> str:
    """The NOTE R21 prints when it walks ``root`` because git could not list its files, with the reason."""
    why = "is not a git checkout" if not (root / ".git").exists() else "is a git checkout but git ls-files failed"
    return (
        f"NOTE  [pipeline-sandbox-boundary] {root.as_posix()} {why}, so R21 walks the folder instead: ignored "
        "scratch trees are read too"
    )


def _boundary_files(sandbox: Path) -> tuple[list[Path], list[Path]]:
    """(modules outside ``sandbox`` and SANDBOX_BOUNDARY_SKIP, modules inside ``sandbox``)."""
    outside = SANDBOX_BOUNDARY_SKIP | {sandbox.relative_to(ROOT).as_posix()}
    listed = _git_modules(ROOT)
    if listed is None:
        print(_walk_note(ROOT))
        return _walk_modules(ROOT, outside), (_walk_modules(sandbox) if sandbox.is_dir() else [])
    importers = [py for py in listed if _in_scanned_folders(py, ROOT, outside)]
    inside = [py for py in listed if py.is_relative_to(sandbox) and _in_scanned_folders(py, sandbox, frozenset())]
    return importers, inside


def _boundary_hits(files: list[Path], module: str, rule: str) -> tuple[dict[str, list[int]], list[str]]:
    detector = functools.partial(module_import_lines, module=module)
    return _scan(files, detector, re.compile(rf"\b{module}\b"), rule)


def _boundary_messages(rule: str, hits: dict[str, list[int]], fix: str) -> list[str]:
    return [
        f"[{rule}] {rel}:{line} {_EM_DASH} {fix}"
        for rel, lines in sorted(hits.items())
        if rel not in BASELINE_PIPELINE_SANDBOX_IMPORTS
        for line in lines
    ]


def _pipeline_sandbox_boundary() -> tuple[list[str], list[str]]:
    rule = "pipeline-sandbox-boundary"
    sandbox = ROOT / "pipeline_sandbox"
    importers, sandbox_files = _boundary_files(sandbox)
    inward, inward_errors = _boundary_hits(importers, "pipeline_sandbox", rule)
    outward, outward_errors = _boundary_hits(sandbox_files, "pipeline", rule)
    violations = (
        _empty_scan(rule, (ROOT,), importers)
        + _empty_scan(rule, (sandbox,), sandbox_files)
        + inward_errors
        + outward_errors
        + _boundary_messages(rule, inward, _SANDBOX_INWARD_FIX)
        + _boundary_messages(rule, outward, _SANDBOX_OUTWARD_FIX)
    )
    stale = [
        f"[{rule}] {rel} no longer offends {_EM_DASH} remove it from BASELINE_PIPELINE_SANDBOX_IMPORTS"
        for rel in sorted(BASELINE_PIPELINE_SANDBOX_IMPORTS - set(inward) - set(outward))
    ]
    return violations, stale


NEW_RULE_CHECKS = (
    _adhoc_duckdb_connect,
    _extractors_without_tests,
    _pandas_in_core,
    _pandas_calls_in_core,
    _inline_style,
    _custom_js,
    _fuzzy_name_matching,
)


def _extractor_files() -> list[Path]:
    """The files the EXTRACTOR_RULES read: each extractor root's top-level *.py except __init__.py."""
    return [py for exdir in EXTRACTOR_DIRS for py in sorted(exdir.glob("*.py")) if py.name != "__init__.py"]


def _regex_offenders(regex: re.Pattern[str], files: list[Path]) -> dict[str, str]:
    """{file name: repo path} for each extractor whose source matches `regex` (a later dir wins a name clash)."""
    offender_paths: dict[str, str] = {}
    for py in files:
        if regex.search(py.read_text(encoding="utf-8", errors="replace")):
            offender_paths[py.name] = py.relative_to(ROOT).as_posix()
    return offender_paths


def _extractor_rules() -> tuple[list[str], list[str]]:
    """The EXTRACTOR_RULES file-set ratchets: (violations, stale baseline notes)."""
    files = _extractor_files()
    # Both extractor roots must exist and hold files, so a moved root cannot leave these rules unseen.
    violations: list[str] = _empty_scan("extractor-rules", tuple(EXTRACTOR_DIRS), files)
    stale: list[str] = []
    for rule, regex, baseline, fix in EXTRACTOR_RULES:
        offender_paths = _regex_offenders(regex, files)
        offenders = set(offender_paths)
        violations.extend(f"[{rule}] {offender_paths[name]} — {fix}" for name in sorted(offenders - baseline))
        stale.extend(
            f"[{rule}] {name} no longer offends — remove it from the baseline (ratchet down)"
            for name in sorted(baseline - offenders)
        )
    return violations, stale


def _page_violations() -> list[str]:
    """Retired formatters re-defined in a page, and page entry functions missing @dt_page."""
    violations: list[str] = []
    # rglob: page packages (e.g. pages_code/procurement/) keep their entry function
    # and formatter hygiene in submodules — a flat glob would silently stop checking them.
    for py in sorted(PAGES.rglob("*.py")):
        source = py.read_text(encoding="utf-8", errors="replace")
        for m in RE_RETIRED_FORMATTER.finditer(source):
            line = source[: m.start()].count("\n") + 1
            violations.append(
                f"[retired-formatter] utility/pages_code/{py.name}:{line} — "
                f"`{m.group(0).strip()}` re-defines a ui.format canonical; import it instead"
            )
        violations.extend(f"[missing-dt-page] utility/pages_code/{v}" for v in _page_entry_missing_dt_page(source, py))
    return violations


def main() -> int:
    violations, stale_baseline = _extractor_rules()
    violations.extend(_page_violations())
    violations.extend(f"[rule-file-jargon] {v}" for v in _rule_file_jargon())
    violations.extend(f"[largest-file-ratchet] {v}" for v in _largest_file_ratchet())
    violations.extend(f"[extraction-quality] {v}" for v in _extraction_quality_reports())
    violations.extend(f"[raw-parquet-write] {v}" for v in _raw_parquet_outside_extractors())
    violations.extend(f"[parquet-zstd-policy] {v}" for v in _parquet_zstd_policy())
    nfkd_violations, nfkd_stale = _hand_rolled_nfkd()
    violations.extend(f"[hand-rolled-nfkd] {v}" for v in nfkd_violations)
    stale_baseline.extend(nfkd_stale)
    api_violations, api_stale = _streamlit_api_compliance()
    violations.extend(api_violations)
    stale_baseline.extend(api_stale)
    # R21 is not in NEW_RULE_CHECKS: its first scan root is the repository itself, which the shared
    # missing-root tests for those rules cannot remove.
    for check in (*NEW_RULE_CHECKS, _pipeline_sandbox_boundary):
        new_violations, new_stale = check()
        violations.extend(new_violations)
        stale_baseline.extend(new_stale)

    for note in stale_baseline:
        print(f"NOTE  {note}")
    for note in _split_gate_watch():
        print(f"NOTE  [split-gate] {note}")
    if violations:
        for v in violations:
            print(f"FAIL  {v}")
        print(
            f"\nFAIL — {len(violations)} convention violation(s). See tools/check_conventions.py header for the fixes."
        )
        return 1
    print("OK — conventions hold (ratchet baselines unchanged).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
