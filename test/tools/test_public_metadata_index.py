"""Contract tests for the public Dáil Tracker METADATA_INDEX.md front door."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)#\s]+)")
_FORBIDDEN_PRIVATE_TOKENS = (
    "planning/product",
    "planning\\product",
    "specplan",
)


def _tracked_files() -> set[str]:
    out = subprocess.check_output(
        ["git", "-C", str(ROOT), "ls-files"],
        text=True,
        encoding="utf-8",
        stdin=subprocess.DEVNULL,
    )
    return {line.strip() for line in out.splitlines() if line.strip()}


def test_public_metadata_index_exists_and_all_links_resolve() -> None:
    index_path = ROOT / "METADATA_INDEX.md"
    assert index_path.is_file(), "missing root METADATA_INDEX.md"
    text = index_path.read_text(encoding="utf-8")
    tracked = _tracked_files()
    links = [
        m.group(1) for m in _LINK_RE.finditer(text) if not m.group(1).startswith(("http://", "https://", "mailto:"))
    ]
    assert len(links) >= 12, f"expected >= 12 indexed public metadata links, found {len(links)}"
    broken: list[str] = []
    for target in links:
        resolved = (index_path.parent / target).resolve().relative_to(ROOT.resolve()).as_posix()
        if not (ROOT / resolved).exists() and resolved not in tracked:
            broken.append(f"{target} ({resolved})")
    assert broken == [], f"broken links in METADATA_INDEX.md: {broken}"


def test_public_metadata_index_has_zero_private_references() -> None:
    text = (ROOT / "METADATA_INDEX.md").read_text(encoding="utf-8").lower()
    hits = [tok for tok in _FORBIDDEN_PRIVATE_TOKENS if tok in text]
    assert hits == [], f"public METADATA_INDEX.md must not reference private repo paths: {hits}"


def test_public_metadata_index_is_linked_from_brain_agents_and_manifest() -> None:
    assert "METADATA_INDEX.md" in (ROOT / "doc" / "PUBLIC_BRAIN.md").read_text(encoding="utf-8")
    assert "METADATA_INDEX.md" in (ROOT / "AGENTS.md").read_text(encoding="utf-8")
    manifest = json.loads((ROOT / "data" / "_meta" / "PUBLIC_MANIFEST.json").read_text(encoding="utf-8"))
    assert manifest["authority_manifests"].get("metadata_index") == "METADATA_INDEX.md"
