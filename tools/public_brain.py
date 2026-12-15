#!/usr/bin/env python
"""Verify the public Dáil Tracker PEEK orientation brain and manifest authority.

Enforces three invariants inspired by PEEK (arXiv:2608.15071) and ADR-0359:
1. Manifest authority: data/_meta/PUBLIC_MANIFEST.json exists, uses schema
   'dail-public-brain/1', and every declared authority_manifests path exists.
2. Zero broken links: every relative Markdown link in doc/PUBLIC_BRAIN.md resolves.
3. Compact orientation firewall: doc/PUBLIC_BRAIN.md stays <= 1,024 tokens and
   contains zero advisory rule-dump chatter ('always do', 'never do').
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
MANIFEST_REL = Path("data/_meta/PUBLIC_MANIFEST.json")
EXPECTED_SCHEMA = "dail-public-brain/1"
MAX_TOKENS = 1024

MD_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
TOKEN_PIECE_RE = re.compile(r"[A-Za-z0-9]+|[^\sA-Za-z0-9]")
ADVISORY_CHATTER_RE = re.compile(
    r"\b(?:always do|never do|remember to always|make sure to always)\b",
    re.IGNORECASE,
)


def estimate_tokens(text: str) -> int:
    """Offline, zero-network upper-bound token estimator (~BPE word+punct vs UTF-8/4)."""
    pieces = len(TOKEN_PIECE_RE.findall(text))
    byte_est = (len(text.encode("utf-8")) + 3) // 4
    return max(pieces, byte_est)


def _strip_code_fences(text: str) -> str:
    return re.sub(r"```.*?```", "", text, flags=re.DOTALL)


def inspect_public_brain(root: Path | None = None) -> dict[str, Any]:
    repo_root = (root or ROOT).resolve()
    manifest_path = repo_root / MANIFEST_REL
    manifest_errors: list[str] = []
    broken_links: list[dict[str, str]] = []
    advisory_violations: list[str] = []
    token_count = 0
    entrypoint_rel = "doc/PUBLIC_BRAIN.md"

    if not manifest_path.is_file():
        manifest_errors.append(f"Missing manifest: {MANIFEST_REL.as_posix()}")
        data: dict[str, Any] = {}
    else:
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            manifest_errors.append(f"Invalid JSON in {MANIFEST_REL.as_posix()}: {exc}")
            data = {}

    if data:
        schema = data.get("schema")
        if schema != EXPECTED_SCHEMA:
            manifest_errors.append(f"Unexpected schema {schema!r}; expected {EXPECTED_SCHEMA!r}")
        raw_entry = data.get("entrypoint")
        if isinstance(raw_entry, str) and raw_entry.strip():
            entrypoint_rel = raw_entry.strip()
        else:
            manifest_errors.append("Missing 'entrypoint' in PUBLIC_MANIFEST.json")

        manifests = data.get("authority_manifests")
        if not isinstance(manifests, dict) or not manifests:
            manifest_errors.append("Missing or empty 'authority_manifests' mapping")
        else:
            for key, rel_target in sorted(manifests.items()):
                if not isinstance(rel_target, str) or not rel_target.strip():
                    manifest_errors.append(f"authority_manifests[{key!r}] must be a non-empty path")
                    continue
                candidate = (repo_root / rel_target).resolve()
                if not candidate.exists():
                    manifest_errors.append(f"Missing authority manifest {key!r}: {rel_target}")

    entry_path = (repo_root / entrypoint_rel).resolve()
    if not entry_path.is_file():
        manifest_errors.append(f"Missing entrypoint file: {entrypoint_rel}")
    else:
        text = entry_path.read_text(encoding="utf-8")
        token_count = estimate_tokens(text)
        prose = _strip_code_fences(text)

        for match in ADVISORY_CHATTER_RE.finditer(prose):
            advisory_violations.append(match.group(0))

        for match in MD_LINK_RE.finditer(prose):
            raw_target = match.group(1).strip()
            if not raw_target or raw_target.startswith(("#", "http://", "https://", "mailto:")):
                continue
            clean_target = raw_target.split("#", 1)[0].strip()
            if not clean_target:
                continue
            resolved = (entry_path.parent / clean_target).resolve()
            if not resolved.exists():
                broken_links.append({"source": entrypoint_rel, "target": raw_target})

    ok = not manifest_errors and not broken_links and 0 < token_count <= MAX_TOKENS and not advisory_violations
    return {
        "ok": ok,
        "entrypoint": entrypoint_rel,
        "token_count": token_count,
        "token_budget": MAX_TOKENS,
        "manifest_errors": manifest_errors,
        "broken_links": broken_links,
        "advisory_violations": advisory_violations,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Exit 1 when any invariant fails")
    parser.add_argument("--root", type=Path, default=ROOT, help="Repository root to inspect")
    args = parser.parse_args(argv)

    report = inspect_public_brain(args.root)
    print(json.dumps(report, indent=2))
    if args.check and not report["ok"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
