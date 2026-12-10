"""Tests for the private-IP / secret leak guard (tools/check_no_private_ip.py).

Covers three things:
  1. Known siting-IP + secret shapes are flagged.
  2. The CIVIC planning-stats lane and ordinary app files are NOT flagged
     (the guard must never block the public transparency data).
  3. The real tracked tree is clean — this is the live regression that fails
     the moment private IP is committed.
"""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[2]
_SPEC = importlib.util.spec_from_file_location("check_no_private_ip", _REPO / "tools" / "check_no_private_ip.py")
guard = importlib.util.module_from_spec(_SPEC)
assert _SPEC and _SPEC.loader
_SPEC.loader.exec_module(guard)


# ── 1. sensitive shapes must be flagged ──────────────────────────────────────
FLAGGED = [
    "planning/product/core/engine.py",
    "planning/product/rules/county_councils/mayo_county_council/dm_standards.md",
    "planning/product/test/test_engine.py",
    "doc/private/SITING_COMMERCIALISATION_REVIEW.md",
    "planning/product/mcp/precedent_fts.py",
    "planning/product/tools/build_point_scoped_layers.py",
    "apps/planspec-demo/README.md",
    "apps/planspec-demo/public/app.js",
    "apps/public-signal/README.md",
    "apps/public-signal/worker/index.js",
    "test/apps/test_publicsignal_private_api.py",
    "dail_tracker_core/queries/procurement/opportunities.py",
    "test/api/test_api_publicsignal_feed.py",
    "test/dail_tracker_core/test_publicsignal_opportunities.py",
    "utility/pages_code/siting_remote.py",
    "pipeline_sandbox/test_planning_siting_layers.py",
    "data/silver/parquet/planning_layers/curated_landmarks_resolve_cache.jsonl",
    "config/prod.pem",
    ".env",
    "app/secrets.toml",
    "site_53.27070_-9.05680_one_off_house.html",
    "data/exports/site_53.1234_-8.5678_commercial.pdf",
    "site_51.82557_-8.31624_commercial_summary.pdf",
    # the ArcGIS/QGIS package directory (core/gis.py:write_gis_package) carries the
    # coordinates in the DIRECTORY name, not the file's own basename
    "site_53.27070_-9.05680_one_off_house_gis/constraints_points.geojson",
    "site_53.27070_-9.05680_one_off_house_gis/site.geojson",
    "site_53.27070_-9.05680_one_off_house_gis/README.txt",
    "out/site_53.27070_-9.05680_one_off_house_gis/OPEN ME - site map.html",
]


def test_sensitive_paths_are_flagged() -> None:
    for path in FLAGGED:
        assert guard.classify(path) is not None, f"should be flagged: {path}"


# ── 2. civic lane + ordinary files must NOT be flagged ───────────────────────
ALLOWED = [
    # civic transparency lane (deliberately public)
    "planning/civic/extractors/planning_appeal_outcomes.py",
    "planning/civic/extractors/planning_decision_profiles.py",
    "planning/civic/extractors/planning_applications_ingest.py",
    "planning/civic/extractors/planning_cpo_compensation.py",
    "sql_views/constituency/constituency_la_planning_overturn.sql",
    "test/sql_views/test_la_planning_overturn.py",
    "planning/civic/sandbox/planning_partv_liability_probe.py",
    "planning/civic/sandbox/iris_planning_notices_audit.py",
    "doc/archive/PLANNING_DEVELOPMENT_CONTRIBUTIONS.md",
    "data/silver/parquet/planning_appeal_outcomes.parquet",
    # ordinary app / pipeline files
    "utility/app.py",
    "dail_tracker_core/queries/procurement.py",
    "mcp_server/server.py",
    "logs/session_token_ledger.jsonl",  # 'token' must not trip a secret rule
]


def test_public_paths_are_not_flagged() -> None:
    for path in ALLOWED:
        assert guard.classify(path) is None, f"should NOT be flagged: {path}"


def test_find_offenders_returns_pairs() -> None:
    offenders = guard.find_offenders(["utility/app.py", "planning/product/core/engine.py"])
    assert offenders == [("planning/product/core/engine.py", offenders[0][1])]
    # the engine is caught by the planning/product/ directory prefix since the consolidation
    assert "planning/product/" in offenders[0][1]


# ── 3. the live tracked tree must be clean ───────────────────────────────────
def test_real_tracked_tree_is_clean() -> None:
    """Fails the instant private siting IP is committed to the tracked tree."""
    result = subprocess.run(
        [sys.executable, str(_REPO / "tools" / "check_no_private_ip.py")],
        cwd=_REPO,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"leak guard flagged tracked files:\n{result.stdout}\n{result.stderr}"


def _repo(tmp_path: Path, name: str) -> Path:
    root = tmp_path / name
    root.mkdir()
    _run(["git", "init", "-q", "-b", "main"], root)
    _run(["git", "config", "user.email", "test@example.invalid"], root)
    _run(["git", "config", "user.name", "content-test"], root)
    return root


def _save_commit(root: Path, path: str, body: str) -> str:
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(body, encoding="utf-8")
    _run(["git", "add", "--", path], root)
    _run(["git", "commit", "-qm", "fixture"], root)
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()


def test_content_scan_reads_pushed_blob_not_cleaned_worktree(tmp_path, monkeypatch):
    public = _repo(tmp_path, "public")
    private = _repo(tmp_path, "private")
    private_sha = _save_commit(private, "core/secret_widget_engine.py", "pass\n")
    sha = _save_commit(public, "guide.md", "See secret_widget_engine for details.\n")
    (public / "guide.md").write_text("clean working copy\n", encoding="utf-8")
    monkeypatch.setattr(guard, "_PROJECT_ROOT", public)
    result = guard.scan_content(sha, private, private_sha)
    assert result["status"] == "FAIL"
    assert result["findings"] == [{"path": "guide.md", "line": 1}]
    assert "secret_widget_engine" not in str(result)


def test_content_scan_public_names_and_word_boundaries(tmp_path, monkeypatch):
    public = _repo(tmp_path, "public")
    private = _repo(tmp_path, "private")
    _save_commit(private, "core/secret_widget_engine.py", "pass\n")
    _save_commit(private, "core/public_widget_engine.py", "pass\n")
    _save_commit(public, "public_widget_engine.py", "pass\n")
    sha = _save_commit(public, "guide.md", "public_widget_engine secret_widget_engine_extra\n")
    monkeypatch.setattr(guard, "_PROJECT_ROOT", public)
    assert guard.scan_content(sha, private, "main")["status"] == "PASS"


def test_content_scan_missing_nested_repo_is_not_run(tmp_path, monkeypatch):
    public = _repo(tmp_path, "public")
    sha = _save_commit(public, "guide.md", "safe\n")
    nested = public / "nested"
    nested.mkdir()
    monkeypatch.setattr(guard, "_PROJECT_ROOT", public)
    assert guard.scan_content(sha, nested, "main")["status"] == "NOT_RUN"


def test_withdrawn_public_paths_are_read_from_the_private_registry(tmp_path):
    private = _repo(tmp_path, "private")
    _save_commit(private, guard.WITHDRAWN_REGISTRY, "# header\ntools/example_moved_tool.py\n\ndoc/EXAMPLE.md\n")
    withdrawn = guard.withdrawn_paths(private, "main")
    assert withdrawn == {"tools/example_moved_tool.py", "doc/EXAMPLE.md"}
    assert guard.classify("tools/example_moved_tool.py", withdrawn) is not None
    assert guard.classify("tools/example_moved_tool.py") is None
    assert guard.classify("tools/dev.py", withdrawn) is None
    assert guard.find_offenders(["tools/dev.py", "doc/EXAMPLE.md"], withdrawn) == [
        ("doc/EXAMPLE.md", guard.classify("doc/EXAMPLE.md", withdrawn))
    ]


def test_withdrawn_paths_are_empty_without_a_private_checkout(tmp_path):
    assert guard.withdrawn_paths(tmp_path / "absent", "main") == frozenset()
    assert guard.withdrawn_paths(_repo(tmp_path, "empty_private"), "main") == frozenset()


def test_harness_directories_are_private_even_without_the_registry() -> None:
    assert guard.classify("tools/hooks/any_new_hook.py") is not None
    assert guard.classify("tools/wiki_templates/project/rules/x.md") is not None
    assert guard.classify("tools/evals/tool_retrieval_queries.json") is None


def test_content_exception_is_bound_to_document_bytes(tmp_path, monkeypatch):
    import hashlib

    public = _repo(tmp_path, "public")
    private = _repo(tmp_path, "private")
    _save_commit(private, "core/source_coverage.py", "pass\n")
    body = "Public column: source_coverage\n"
    sha = _save_commit(public, "guide.md", body)
    monkeypatch.setattr(guard, "_PROJECT_ROOT", public)
    monkeypatch.setattr(
        guard,
        "CONTENT_EXCEPTIONS",
        {"guide.md": (hashlib.sha256(body.encode()).hexdigest(), "Public column name collision")},
    )
    assert guard.scan_content(sha, private, "main")["status"] == "PASS"
    changed = _save_commit(public, "guide.md", body + "Changed architecture: source_coverage\n")
    assert guard.scan_content(changed, private, "main")["status"] == "FAIL"


# ── 4. --all-branches must catch a leak sitting on a branch other than HEAD's ─
def _run(cmd: list[str], cwd: Path) -> None:
    subprocess.run(cmd, cwd=cwd, check=True, capture_output=True, text=True)


def test_all_branches_catches_a_leak_on_a_non_head_branch(tmp_path: Path, monkeypatch) -> None:
    """A branch pushed before a path became private stays exposed until re-swept by hand
    (confirmed 2026-08-29: origin/bq_hse_enrich sat exposed for 2 months). Uses a synthetic
    local remote so this doesn't depend on this repo's own branch list."""
    origin = tmp_path / "origin.git"
    _run(["git", "init", "-q", "--bare", "-b", "main", str(origin)], tmp_path)

    work = tmp_path / "work"
    _run(["git", "clone", "-q", str(origin), str(work)], tmp_path)
    _run(["git", "config", "user.email", "t@example.com"], work)
    _run(["git", "config", "user.name", "t"], work)
    (work / "app.py").write_text("print('ok')\n")
    _run(["git", "add", "-A"], work)
    _run(["git", "commit", "-q", "-m", "init"], work)
    _run(["git", "push", "-q", "-u", "origin", "main"], work)

    _run(["git", "checkout", "-q", "-b", "leaky"], work)
    (work / "planning" / "product").mkdir(parents=True)
    (work / "planning" / "product" / "engine.py").write_text("secret\n")
    _run(["git", "add", "-A"], work)
    _run(["git", "commit", "-q", "-m", "leak"], work)
    _run(["git", "push", "-q", "-u", "origin", "leaky"], work)

    clone = tmp_path / "clone"
    _run(["git", "clone", "-q", str(origin), str(clone)], tmp_path)

    monkeypatch.setattr(guard, "_PROJECT_ROOT", clone)
    by_branch = guard.find_all_branch_offenders()
    assert set(by_branch) == {"origin/leaky"}
    assert by_branch["origin/leaky"] == [("planning/product/engine.py", by_branch["origin/leaky"][0][1])]


# ── 5. the ALLOWLIST must not quietly reopen a deny rule ─────────────────────
# classify() returns before any deny rule for an ALLOWLIST path, so an entry under a deny
# directory, or holding a deny substring, publishes that file. Each such entry needs a reviewed
# reason here. Replaces a prose rule that the root instruction file used to carry.
REVIEWED_ALLOWLIST_EXCEPTIONS: dict[str, str] = {
    "test/mcp_server/test_mcp_siting_vocabulary.py": (
        "tests the public MCP siting_check vocabulary guard; allowlisted in c506a21c05 (2026-08-08)"
    ),
}


def allowlist_deny_overlaps(
    allowlist: frozenset[str],
    prefixes: tuple[str, ...],
    substrings: tuple[str, ...],
    exceptions: dict[str, str],
    source: str = "",
) -> list[str]:
    """Messages for ALLOWLIST entries that hit a deny prefix or substring without a reviewed exception."""
    lines = source.splitlines()

    def line_of(entry: str) -> int:
        return next((no for no, text in enumerate(lines, start=1) if f'"{entry}"' in text), 1)

    out: list[str] = []
    for entry in sorted(allowlist - set(exceptions)):
        hits = [f"starts with deny prefix {p!r}" for p in prefixes if entry.startswith(p)]
        hits += [f"holds deny substring {s!r}" for s in substrings if s in entry.lower()]
        if hits:
            out.append(
                f"tools/check_no_private_ip.py:{line_of(entry)}: ALLOWLIST entry {entry!r} {' and '.join(hits)}, "
                "and the allowlist overrides every deny rule; remove the entry, or if the file is truly public "
                "add it to REVIEWED_ALLOWLIST_EXCEPTIONS in test/tools/test_check_no_private_ip.py with the reason."
            )
    for entry in sorted(set(exceptions) - allowlist):
        out.append(
            f"test/tools/test_check_no_private_ip.py:1: {entry!r} is no longer in ALLOWLIST; "
            "delete it from REVIEWED_ALLOWLIST_EXCEPTIONS."
        )
    return out


def test_planted_allowlist_entry_under_a_deny_rule_is_reported() -> None:
    source = 'ALLOWLIST = frozenset(\n    {\n        "planning/product/core/engine.py",\n        "doc/x_SITING.md",\n'
    found = allowlist_deny_overlaps(
        frozenset({"planning/product/core/engine.py", "doc/x_SITING.md", "utility/app.py"}),
        ("planning/product/",),
        ("siting",),
        {},
        source,
    )
    assert len(found) == 2
    assert found[0].startswith("tools/check_no_private_ip.py:4: ALLOWLIST entry 'doc/x_SITING.md' holds deny substring")
    assert found[1].startswith(
        "tools/check_no_private_ip.py:3: ALLOWLIST entry 'planning/product/core/engine.py' starts"
    )
    reviewed = {"doc/x_SITING.md": "r", "planning/product/core/engine.py": "r"}
    assert allowlist_deny_overlaps(frozenset(reviewed), ("planning/product/",), ("siting",), reviewed) == []
    assert "no longer in ALLOWLIST" in allowlist_deny_overlaps(frozenset(), (), (), {"gone.py": "r"})[0]


def test_allowlist_does_not_reopen_a_deny_rule() -> None:
    source = (_REPO / "tools" / "check_no_private_ip.py").read_text(encoding="utf-8")
    problems = allowlist_deny_overlaps(
        guard.ALLOWLIST, guard.DENY_DIR_PREFIXES, guard.DENY_SUBSTRINGS, REVIEWED_ALLOWLIST_EXCEPTIONS, source
    )
    assert not problems, "\n".join(problems)


def allowlist_entries_classify_flags(allowlist: frozenset[str], exceptions: dict[str, str]) -> list[str]:
    """ALLOWLIST entries that classify() flags, by ANY rule, once ALLOWLIST no longer shields them.

    The prefix and substring comparison above misses DENY_EXACT, the site-report shapes and the secret
    names; asking classify itself covers every deny rule, including one added later. The caller patches
    guard.ALLOWLIST empty first."""
    return [
        f"ALLOWLIST entry {entry!r} is private by classify() ({reason}), and the allowlist overrides it; remove "
        "the entry, or if the file is truly public add it to REVIEWED_ALLOWLIST_EXCEPTIONS with the reason."
        for entry in sorted(allowlist - set(exceptions))
        if (reason := guard.classify(entry)) is not None
    ]


def test_planted_allowlist_entry_flagged_by_any_deny_rule_is_reported(monkeypatch) -> None:
    planted = frozenset(
        {
            "config/prod.pem",  # secret suffix: no deny prefix or substring
            "pipeline_sandbox/planning_layers_wfs.py",  # DENY_EXACT
            "out/site_53.27070_-9.05680_one_off_house_gis/site.geojson",  # site-report directory
            "doc/private/reviewed.md",  # deny prefix, reviewed
            "utility/app.py",
        }
    )
    monkeypatch.setattr(guard, "ALLOWLIST", frozenset())
    found = allowlist_entries_classify_flags(planted, {"doc/private/reviewed.md": "r"})
    assert [line.split("'")[1] for line in found] == [
        "config/prod.pem",
        "out/site_53.27070_-9.05680_one_off_house_gis/site.geojson",
        "pipeline_sandbox/planning_layers_wfs.py",
    ]
    assert allowlist_deny_overlaps(planted, guard.DENY_DIR_PREFIXES, guard.DENY_SUBSTRINGS, {}) != []


def test_no_allowlist_entry_is_private_by_classify_unless_reviewed(monkeypatch) -> None:
    allowlist = guard.ALLOWLIST
    monkeypatch.setattr(guard, "ALLOWLIST", frozenset())
    problems = allowlist_entries_classify_flags(allowlist, REVIEWED_ALLOWLIST_EXCEPTIONS)
    assert not problems, "\n".join(problems)
