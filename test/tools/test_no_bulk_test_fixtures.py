"""No production data as a test fixture.

A tracked file under test/ may not be a .parquet file, and may not exceed ``SIZE_CAP_BYTES``,
unless it is listed below. A fixture is built from a few literal rows in the test, or by
test/fixtures/sql_views/_generate.py, never copied from data/silver or data/gold. Replaces the
prose rule "never build a fixture from production parquet" (AGENTS.md L117).

The size cap is a proxy: it cannot prove where a small file came from. Ratchet: both lists hold
today's files one by one. A new parquet or oversized file fails; an entry whose file is gone
fails until it is deleted.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SIZE_CAP_BYTES = 128 * 1024

# Today's parquet fixtures (2026-12-10), each under the size cap. Only shrink it.
PARQUET_ALLOWLIST: frozenset[str] = frozenset(
    {
        "test/fixtures/afs/afs_amalgamated_divisions.parquet",
        "test/fixtures/la_afs/la_afs_divisions.parquet",
        "test/fixtures/sql_views/data/gold/parquet/cso_cpi_deflator.parquet",
        "test/fixtures/sql_views/data/gold/parquet/cso_govt_consumption_deflator.parquet",
        "test/fixtures/sql_views/data/gold/parquet/ec_constituency_pop_2022.parquet",
        "test/fixtures/sql_views/data/gold/parquet/epa_supplier_compliance.parquet",
        "test/fixtures/sql_views/data/gold/parquet/procurement_awards.parquet",
        "test/fixtures/sql_views/data/gold/parquet/procurement_lobbying_overlap.parquet",
        "test/fixtures/sql_views/data/gold/parquet/procurement_supplier_cro_match.parquet",
        "test/fixtures/sql_views/data/gold/parquet/public_appointments.parquet",
        "test/fixtures/sql_views/data/gold/parquet/scsi_tpi_deflator.parquet",
        "test/fixtures/sql_views/data/gold/parquet/si_current_state.parquet",
        "test/fixtures/sql_views/data/gold/parquet/statutory_instruments.parquet",
        "test/fixtures/sql_views/data/silver/committees/committee_assignments.parquet",
        "test/fixtures/sql_views/data/silver/committees/office_holders.parquet",
        "test/fixtures/sql_views/data/silver/parquet/dail_member_interests_combined.parquet",
        "test/fixtures/sql_views/data/silver/parquet/questions.parquet",
        "test/fixtures/sql_views/data/silver/parquet/seanad_member_interests_combined.parquet",
        "test/fixtures/sql_views/gold/parquet/pretty_votes.parquet",
        "test/fixtures/sql_views/silver/parquet/flattened_members.parquet",
        "test/fixtures/sql_views/silver/parquet/member_contact_details.parquet",
        "test/fixtures/sql_views/silver/parquet/member_external_links.parquet",
    }
)

# Today's files over the cap (2026-12-10), each with its own ceiling in bytes. Only shrink it.
SIZE_ALLOWLIST: dict[str, int] = {
    "test/fixtures/api/debates_sample.json": 340_000,  # 332,011 bytes on 2026-12-10
}

FIX = (
    "build the fixture from a few literal rows in the test (or in test/fixtures/sql_views/_generate.py) "
    "instead of copying production data into test/"
)


def findings(sizes: dict[str, int], parquet_allow: frozenset[str], size_allow: dict[str, int]) -> list[str]:
    """``sizes`` maps each tracked repo-relative path under test/ to its size in bytes."""
    out: list[str] = []
    for path, size in sorted(sizes.items()):
        if path.lower().endswith(".parquet") and path not in parquet_allow:
            out.append(f"{path}:1: parquet file under test/ ({size:,} bytes); {FIX}.")
        ceiling = size_allow.get(path, SIZE_CAP_BYTES)
        if size > ceiling:
            out.append(f"{path}:1: {size:,} bytes, over the {ceiling:,}-byte limit for a test file; {FIX}.")
    here = Path(__file__).name
    for path in sorted((parquet_allow | set(size_allow)) - set(sizes)):
        out.append(f"{path}:1: no longer tracked; delete its allowlist entry in {here}.")
    return out


def _git(*args: str, stdin: bytes | None = None) -> bytes:
    return subprocess.run(["git", *args], cwd=REPO, input=stdin, capture_output=True, check=True).stdout


def tracked_test_sizes() -> dict[str, int]:
    """Size of the index blob of every tracked file under test/.

    The blob size is what a commit stores, so it is the same on every platform and in a sparse
    checkout; the on-disk size differs on Windows when git converts line endings.
    """
    rows: list[tuple[str, str]] = []
    for entry in _git("ls-files", "-s", "-z", "--", "test").decode("utf-8").split("\0"):
        if entry:
            meta, path = entry.split("\t", 1)
            rows.append((meta.split()[1], path))
    if not rows:
        return {}
    batch = _git("cat-file", "--batch-check=%(objectsize)", stdin="".join(f"{sha}\n" for sha, _ in rows).encode())
    blob_sizes = [int(line) for line in batch.decode("ascii").split()]
    return {path: size for (_, path), size in zip(rows, blob_sizes, strict=True)}


def test_planted_parquet_and_oversized_file_are_reported() -> None:
    found = findings(
        {"test/fixtures/new/awards.parquet": 900, "test/fixtures/big.json": SIZE_CAP_BYTES + 1, "test/ok.py": 10},
        frozenset(),
        {},
    )
    assert found == [
        f"test/fixtures/big.json:1: {SIZE_CAP_BYTES + 1:,} bytes, over the {SIZE_CAP_BYTES:,}-byte limit "
        f"for a test file; {FIX}.",
        f"test/fixtures/new/awards.parquet:1: parquet file under test/ (900 bytes); {FIX}.",
    ]


def test_allowlists_pass_and_are_ratchets() -> None:
    sizes = {"test/a.parquet": 500, "test/big.json": 200_000, "test/ok.py": 10}
    assert findings(sizes, frozenset({"test/a.parquet"}), {"test/big.json": 250_000}) == []
    assert (
        "over the 150,000-byte limit" in findings(sizes, frozenset({"test/a.parquet"}), {"test/big.json": 150_000})[0]
    )
    over_cap_parquet = findings({"test/a.parquet": SIZE_CAP_BYTES + 1}, frozenset({"test/a.parquet"}), {})
    assert len(over_cap_parquet) == 1 and "limit for a test file" in over_cap_parquet[0]
    assert "no longer tracked" in findings({}, frozenset({"test/gone.parquet"}), {})[0]


def test_tracked_test_files_hold_no_bulk_data() -> None:
    sizes = tracked_test_sizes()
    if not sizes:
        pytest.fail("git ls-files found no tracked file under test/, so this check verified nothing.")
    problems = findings(sizes, PARQUET_ALLOWLIST, SIZE_ALLOWLIST)
    assert not problems, "\n".join(problems)
