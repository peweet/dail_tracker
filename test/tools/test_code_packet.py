"""tools/code_packet.py: one file holding a change's diff and the full changed definitions."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import tools.code_packet as packet

BASE = """def untouched(a):
    return a


def edited(a):
    b = a + 1
    c = b + 2
    d = c + 3
    e = d + 4
    f = e + 5
    g = f + 6
    h = g + 7
    return h
"""
ADDED = "\n\ndef added(a):\n" + "".join(f"    a = a + {n}  # step {n} of the new function\n" for n in range(15))


def _git(repo: Path, *args: str) -> None:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    cmd = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args]
    subprocess.run(cmd, check=True, capture_output=True, env=env, stdin=subprocess.DEVNULL)


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    (repo / "mod.py").write_text(BASE, encoding="utf-8", newline="\n")
    (repo / "notes.md").write_text("old\n", encoding="utf-8", newline="\n")
    _git(repo, "add", "mod.py", "notes.md")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "branch", "base")
    return repo


def test_changed_ranges_skip_context_lines():
    diff = "--- a/m.py\n+++ b/m.py\n@@ -4,5 +4,6 @@ def f\n \n def edited(a):\n-    b = 1\n+    b = 2\n+    x = 3\n     c = b\n"
    assert packet.changed_ranges(diff) == [(6, 7)]


def test_enclosing_spans_take_the_innermost_definition_and_skip_whole_new_ones():
    defs = ["class C 1-20", "def C.m 3-10", "def new 22-25"]
    assert packet.enclosing_spans(defs, [(5, 6), (22, 25)]) == [("def C.m", 3, 10)]


def test_packet_holds_the_diff_and_the_full_edited_function(tmp_path):
    repo = _repo(tmp_path)
    edited = BASE.replace("    h = g + 7", "    h = g + 70")
    (repo / "mod.py").write_text(edited, encoding="utf-8", newline="\n")
    (repo / "notes.md").write_text("new\n", encoding="utf-8", newline="\n")

    text, skipped = packet.build_packet(repo, "base", [], max_chars=100_000)

    assert skipped == []
    assert "## mod.py" in text and "## notes.md" in text
    assert "+    h = g + 70" in text
    assert "### def edited (mod.py:5-13)" in text
    assert "def edited(a):\n    b = a + 1" in text, "the def line sits outside the hunk's 3 context lines"
    assert "### def untouched" not in text


def test_packet_lists_files_past_the_size_limit(tmp_path, capsys):
    repo = _repo(tmp_path)
    (repo / "mod.py").write_text(BASE + ADDED, encoding="utf-8", newline="\n")
    (repo / "notes.md").write_text("new\n", encoding="utf-8", newline="\n")
    out = tmp_path / "packet.md"

    rc = packet.main(["--repo", str(repo), "--base", "base", "--out", str(out), "--max-chars", "500"])

    assert rc == 0
    text = out.read_text(encoding="utf-8")
    assert "## notes.md" in text
    assert "## Not included (packet size limit)\n- mod.py" in text
    assert "1 file(s) left out at --max-chars 500" in capsys.readouterr().out


def test_unknown_base_exits_two(tmp_path, capsys):
    repo = _repo(tmp_path)

    assert packet.main(["--repo", str(repo), "--base", "no-such-rev", "--out", str(tmp_path / "p.md")]) == 2
    assert "merge-base" in capsys.readouterr().out
