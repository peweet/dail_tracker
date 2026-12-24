"""Tests for the role-file generator (tools/sync_agent_roles.py).

Each test builds a small checkout in tmp_path. The live-tree test at the end checks the committed role files.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import yaml

import tools.check_agent_text as gate
import tools.dev as dev
import tools.sync_agent_roles as sync

SOURCE = ".codex/agents"
TARGET = ".agents/agents"
READ_ONLY = 'sandbox_mode = "read-only"\n'
OLD = 1_000_000_000  # an mtime no test run can produce by itself


def add_role(root: Path, name: str, *, description: str = "Does it.", body: str = "Do it.\n", extra: str = "") -> None:
    path = root / SOURCE / f"{name}.toml"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = f"name = {json.dumps(name)}\ndescription = {json.dumps(description)}\n{extra}"
    path.write_text(f"{text}developer_instructions = {json.dumps(body)}\n", encoding="utf-8", newline="\n")


def run(root: Path, mode: str) -> int:
    return sync.main([mode, "--root", str(root)])


def split(root: Path, name: str) -> tuple[dict, str]:
    """(front matter as YAML reads it, body) of one generated file."""
    text = (root / TARGET / f"{name}.md").read_bytes().decode("utf-8")
    opening, front, body = text.split("---\n", 2)
    assert opening == ""
    return yaml.safe_load(front), body


def snapshot(root: Path) -> dict[str, tuple[bytes, int]]:
    files = (path for path in root.rglob("*") if path.is_file())
    return {path.relative_to(root).as_posix(): (path.read_bytes(), path.stat().st_mtime_ns) for path in files}


@pytest.mark.parametrize(
    "description",
    [
        "Plain words.",
        "Use when: a colon, a # hash and 'single' quotes appear",
        'Says "PASS" \\ or not — and é survives',
        "- starts like a list",
        "true",
    ],
)
def test_name_and_description_are_copied_exactly(tmp_path: Path, description: str) -> None:
    add_role(tmp_path, "data_view", description=description)
    assert run(tmp_path, "--write") == 0
    front, _ = split(tmp_path, "data_view")
    assert (front["name"], front["description"]) == ("data_view", description)


@pytest.mark.parametrize(
    "body",
    ["One line, no final newline", "# Title\n\nText — with `code`.\n", "a\n---\nb: c\n---\n", "\n  indented  \n\n"],
)
def test_body_equals_developer_instructions(tmp_path: Path, body: str) -> None:
    add_role(tmp_path, "builder", body=body)
    assert run(tmp_path, "--write") == 0
    assert split(tmp_path, "builder")[1] == body


def test_no_model_key_is_written(tmp_path: Path) -> None:
    add_role(tmp_path, "worker", extra='model = "vendor-model"\nmodel_reasoning_effort = "high"\n')
    assert run(tmp_path, "--write") == 0
    assert set(split(tmp_path, "worker")[0]) == {"name", "description"}
    assert "vendor-model" not in (tmp_path / TARGET / "worker.md").read_text(encoding="utf-8")


def test_a_read_only_role_gets_only_read_and_search_tools(tmp_path: Path) -> None:
    add_role(tmp_path, "scout", extra=READ_ONLY)
    assert run(tmp_path, "--write") == 0
    assert split(tmp_path, "scout")[0]["tools"] == ["read_file", "search_web"]


@pytest.mark.parametrize("extra", ["", 'sandbox_mode = "workspace-write"\n'])
def test_a_writing_role_gets_no_tools_key(tmp_path: Path, extra: str) -> None:
    add_role(tmp_path, "worker", extra=extra)
    assert run(tmp_path, "--write") == 0
    assert "tools" not in split(tmp_path, "worker")[0]


def test_each_file_says_it_is_generated_and_names_its_source(tmp_path: Path) -> None:
    add_role(tmp_path, "scout")
    assert run(tmp_path, "--write") == 0
    marker = (tmp_path / TARGET / "scout.md").read_text(encoding="utf-8").splitlines()[1]
    assert marker.startswith("# Generated from .codex/agents/scout.toml")
    assert "do not edit" in marker


def test_check_names_stale_missing_and_sourceless_files_and_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in ("good", "stale", "missing"):
        add_role(tmp_path, name)
    assert run(tmp_path, "--write") == 0
    add_role(tmp_path, "stale", description="Changed since.")
    (tmp_path / TARGET / "missing.md").unlink()
    (tmp_path / TARGET / "orphan.md").write_text("by hand\n", encoding="utf-8")
    (tmp_path / TARGET / "nested").mkdir()
    (tmp_path / TARGET / "nested" / "agent.md").write_text("by hand\n", encoding="utf-8")
    before = snapshot(tmp_path)
    capsys.readouterr()

    assert run(tmp_path, "--check") == 1
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(";")[0] for line in lines] == [
        f"{TARGET}/missing.md: missing",
        f"{TARGET}/nested/agent.md: no source",
        f"{TARGET}/orphan.md: no source",
        f"{TARGET}/stale.md: stale",
    ]
    assert snapshot(tmp_path) == before


def test_check_passes_after_write(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    add_role(tmp_path, "scout", extra=READ_ONLY)
    add_role(tmp_path, "worker")
    assert run(tmp_path, "--check") == 1
    assert run(tmp_path, "--write") == 0
    capsys.readouterr()
    assert run(tmp_path, "--check") == 0
    assert "2 role files" in capsys.readouterr().out


def test_a_second_write_rewrites_nothing(tmp_path: Path) -> None:
    add_role(tmp_path, "scout", extra=READ_ONLY)
    add_role(tmp_path, "worker")
    assert run(tmp_path, "--write") == 0
    for path in (tmp_path / TARGET).iterdir():
        os.utime(path, (OLD, OLD))
    before = snapshot(tmp_path)
    assert run(tmp_path, "--write") == 0
    assert snapshot(tmp_path) == before


def test_write_replaces_only_the_stale_file(tmp_path: Path) -> None:
    add_role(tmp_path, "scout")
    add_role(tmp_path, "worker")
    assert run(tmp_path, "--write") == 0
    for path in (tmp_path / TARGET).iterdir():
        os.utime(path, (OLD, OLD))
    add_role(tmp_path, "worker", body="New text.\n")
    assert run(tmp_path, "--write") == 0
    assert split(tmp_path, "worker")[1] == "New text.\n"
    assert (tmp_path / TARGET / "scout.md").stat().st_mtime == OLD


def test_write_leaves_a_sourceless_file_in_place_and_fails(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # It may be the only copy of a role somebody wrote by hand, so the tool names it and never deletes it.
    add_role(tmp_path, "scout")
    orphan = tmp_path / TARGET / "orphan.md"
    orphan.parent.mkdir(parents=True)
    orphan.write_text("by hand\n", encoding="utf-8")
    assert run(tmp_path, "--write") == 1
    assert f"{TARGET}/orphan.md: no source" in capsys.readouterr().out
    assert orphan.read_text(encoding="utf-8") == "by hand\n"
    assert (tmp_path / TARGET / "scout.md").is_file()


def test_output_has_no_byte_order_mark_and_lf_endings_even_from_a_crlf_source(tmp_path: Path) -> None:
    add_role(tmp_path, "scout")
    text = 'name = "scout"\r\ndescription = "é"\r\ndeveloper_instructions = """\r\none\r\ntwo — three\r\n"""\r\n'
    (tmp_path / SOURCE / "scout.toml").write_bytes(text.encode("utf-8"))
    assert run(tmp_path, "--write") == 0
    data = (tmp_path / TARGET / "scout.md").read_bytes()
    assert data.startswith(b"---\n")
    assert b"\r" not in data
    assert data.endswith("one\ntwo — three\n".encode())


def test_a_checkout_that_git_converted_to_crlf_is_not_stale(tmp_path: Path) -> None:
    # core.autocrlf=true rewrites LF to CRLF on checkout; the committed text is still the generated text.
    add_role(tmp_path, "scout")
    assert run(tmp_path, "--write") == 0
    path = tmp_path / TARGET / "scout.md"
    path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
    assert run(tmp_path, "--check") == 0
    path.write_bytes(b"\xef\xbb\xbf" + path.read_bytes())
    assert run(tmp_path, "--check") == 1


@pytest.mark.parametrize("mode", ["--check", "--write"])
def test_exit_2_when_there_is_no_role_or_a_role_is_unreadable(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], mode: str
) -> None:
    assert run(tmp_path, mode) == 2
    assert "no role files" in capsys.readouterr().err
    add_role(tmp_path, "good")
    bad = tmp_path / SOURCE / "bad.toml"
    for text in (
        'name = "bad"\ndescription = "x"\n',
        'name = "bad"\ndescription = "x"\ndeveloper_instructions = 3\n',
        "=",
    ):
        bad.write_text(text, encoding="utf-8")
        assert run(tmp_path, mode) == 2
        assert f"{SOURCE}/bad.toml" in capsys.readouterr().err
    assert not (tmp_path / TARGET).exists()


def test_both_role_folders_are_registered_as_agent_facing() -> None:
    assert gate.AGENT_FACING[sync.SOURCE_DIR] == ".toml"
    assert gate.AGENT_FACING[sync.TARGET_DIR] == ".md"


def test_the_role_check_runs_wherever_the_agent_text_check_runs() -> None:
    assert dev.commands_for("agent-roles") == ((dev.PYTHON, "tools/sync_agent_roles.py", "--check"),)
    assert "agent-roles" in dev.STDLIB_TASKS
    for tasks in (dev.CHECK_TASKS, dev.PREFLIGHT_TASKS, dev.CI_GROUPS["ci-lint"].tasks):
        assert {"agent-text", "agent-roles"} <= set(tasks)


def test_live_role_files_match_their_sources(capsys: pytest.CaptureFixture[str]) -> None:
    assert sync.main(["--check"]) == 0, capsys.readouterr().out
