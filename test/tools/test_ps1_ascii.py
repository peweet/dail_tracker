"""A tracked .ps1 file holds only ASCII bytes unless it starts with a UTF-8 BOM.

Windows PowerShell 5.1 reads a BOM-less script in the ANSI code page, so a UTF-8 em dash or
curly quote turns into mojibake and can end a string early: the script then fails to parse.
Replaces the prose rule in ~/.claude/rules/windows-shell-traps.md L20.

Ratchet: ``BASELINE`` lists today's offending files one by one, each with its number of
non-ASCII lines. A new file, or a baselined file that gains a non-ASCII line, fails. A
baselined file that becomes clean fails too, until its entry is deleted.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
UTF8_BOM = b"\xef\xbb\xbf"

# Today's offenders (2026-12-10) and their count of lines holding a non-ASCII byte. Only shrink it.
BASELINE: dict[str, int] = {
    "tools/health_check.ps1": 1,
    "tools/legal_diary_daily_prompt.ps1": 1,
    "tools/refresh.ps1": 1,
    "tools/refresh_routine.ps1": 2,
    "tools/register_legal_diary_task.ps1": 2,
    "tools/run_legal_diary_daily.ps1": 11,
}

FIX = (
    "replace the non-ASCII character with ASCII (for example '-' for an em dash, straight quotes "
    "for curly ones), or save the file as UTF-8 with BOM, because PowerShell 5.1 misreads a "
    "BOM-less UTF-8 script"
)


def non_ascii_lines(data: bytes) -> list[int]:
    """1-based numbers of the lines holding a byte above 0x7F; empty when the file starts with a BOM."""
    if data.startswith(UTF8_BOM):
        return []
    return [no for no, line in enumerate(data.splitlines(), start=1) if any(b > 0x7F for b in line)]


def findings(files: dict[str, bytes], baseline: dict[str, int]) -> list[str]:
    """Return one message per violation; ``files`` maps a repo-relative .ps1 path to its bytes."""
    out: list[str] = []
    for path, data in sorted(files.items()):
        lines = non_ascii_lines(data)
        allowed = baseline.get(path, 0)
        if len(lines) > allowed:
            note = f" (baseline allows {allowed} such lines, file now has {len(lines)})" if allowed else ""
            out.extend(f"{path}:{no}: non-ASCII byte in a .ps1 without a UTF-8 BOM{note}; {FIX}." for no in lines)
        elif allowed and not lines:
            out.append(f"{path}:1: file is now ASCII-only; delete its entry from BASELINE in {Path(__file__).name}.")
    for path in sorted(set(baseline) - set(files)):
        out.append(f"{path}:1: no longer a tracked .ps1; delete its entry from BASELINE in {Path(__file__).name}.")
    return out


def _git(*args: str) -> bytes:
    return subprocess.run(["git", *args], cwd=REPO, capture_output=True, check=True).stdout


def tracked_ps1_bytes() -> dict[str, bytes]:
    """Every tracked .ps1: the working-tree bytes, or the index blob when a sparse checkout lacks the file."""
    paths = [p for p in _git("ls-files", "-z", "--", "*.ps1").decode("utf-8").split("\0") if p]
    out: dict[str, bytes] = {}
    for path in paths:
        disk = REPO / path
        out[path] = disk.read_bytes() if disk.is_file() else _git("cat-file", "blob", f":{path}")
    return out


def test_planted_bom_less_non_ascii_is_reported(tmp_path: Path) -> None:
    script = tmp_path / "new.ps1"
    script.write_bytes(b"Write-Host 'ok'\r\n# step one \xe2\x80\x94 fetch\r\n")
    found = findings({"tools/new.ps1": script.read_bytes()}, {})
    assert len(found) == 1
    assert found[0].startswith("tools/new.ps1:2: non-ASCII byte")
    assert "UTF-8 with BOM" in found[0]


def test_ascii_or_bom_files_pass() -> None:
    assert findings({"a.ps1": b"Write-Host 'ok'\n"}, {}) == []
    assert findings({"b.ps1": UTF8_BOM + b"# caf\xc3\xa9\n"}, {}) == []


def test_baseline_is_a_ratchet() -> None:
    em_dash_line = b"# a \xe2\x80\x94 b\n"
    assert findings({"old.ps1": em_dash_line}, {"old.ps1": 1}) == []
    grown = findings({"old.ps1": em_dash_line * 2}, {"old.ps1": 1})
    assert len(grown) == 2 and "baseline allows 1" in grown[0]
    assert "delete its entry" in findings({"old.ps1": b"# clean\n"}, {"old.ps1": 1})[0]
    assert "no longer a tracked" in findings({}, {"gone.ps1": 1})[0]


def test_tracked_ps1_files_are_ascii_or_carry_a_bom() -> None:
    files = tracked_ps1_bytes()
    if not files:
        pytest.fail("git ls-files found no tracked .ps1 file, so this check verified nothing; fix the enumeration.")
    problems = findings(files, BASELINE)
    assert not problems, "\n".join(problems)
