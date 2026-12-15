"""TDD contract tests for the public Dáil Tracker PEEK orientation brain (tools/public_brain.py)."""

from __future__ import annotations

from pathlib import Path

from tools import public_brain

ROOT = Path(__file__).resolve().parents[2]


def test_public_brain_manifest_links_and_1024_token_budget_are_clean():
    report = public_brain.inspect_public_brain(ROOT)
    assert report["ok"] is True, report
    assert report["manifest_errors"] == []
    assert report["broken_links"] == []
    assert report["token_count"] <= public_brain.MAX_TOKENS == 1024
    assert report["advisory_violations"] == []


def test_public_brain_rejects_over_budget_or_advisory_rule_leakage(tmp_path):
    doc = tmp_path / "doc"
    meta = tmp_path / "data" / "_meta"
    doc.mkdir(parents=True)
    meta.mkdir(parents=True)
    (tmp_path / "AGENTS.md").write_text("# guide\n", encoding="utf-8")
    (doc / "PUBLIC_BRAIN.md").write_text(
        "---\nstatus: LIVE\ndomain: infra\nupdated: 2026-12-08\nread_when: orienting\n---\n"
        "# Public Brain\nAlways do X and never do Y. [missing](NOPE.md)\n" + ("token " * 1200),
        encoding="utf-8",
    )
    (meta / "PUBLIC_MANIFEST.json").write_text(
        '{"schema": "dail-public-brain/1", "entrypoint": "doc/PUBLIC_BRAIN.md", '
        '"authority_manifests": {"guide": "AGENTS.md", "gone": "missing.json"}}',
        encoding="utf-8",
    )
    report = public_brain.inspect_public_brain(tmp_path)
    assert report["ok"] is False
    assert any("missing.json" in err for err in report["manifest_errors"])
    assert report["broken_links"] == [{"source": "doc/PUBLIC_BRAIN.md", "target": "NOPE.md"}]
    assert report["token_count"] > 1024
    assert report["advisory_violations"]
