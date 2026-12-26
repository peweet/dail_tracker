"""Tests for the agent-instruction text gate (tools/check_agent_text.py).

Each rule gets a planted violation built in tmp_path (it must be reported with file:line) and a
compliant twin (it must pass). The live-tree test runs all five rules. It stays red until the
instruction files are migrated to AGENTS.md plus adapters, because T1 and T2 fail on the tree today.
"""

from __future__ import annotations

import ast
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[2]
_SPEC = importlib.util.spec_from_file_location("check_agent_text", _REPO / "tools" / "check_agent_text.py")
assert _SPEC and _SPEC.loader
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

ADAPTER = gate.ADAPTERS["CLAUDE.md"]
ALL_TASKS = gate.TaskNames(frozenset({"check", "firewall", "test-fast"}), complete=True)


def make_tree(root: Path, files: dict[str, str]):
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")
    return gate.Tree(root, tuple(sorted(files)))


def words(count: int, stem: str = "w") -> str:
    return " ".join(f"{stem}{i}" for i in range(count))


def rendered(report, rule: str) -> list[str]:
    return [f.render() for f in report.findings if f.rule == rule]


# ── T1 adapters ──────────────────────────────────────────────────────────────


def test_t1_adapter_with_exact_text_passes(tmp_path: Path) -> None:
    tree = make_tree(
        tmp_path,
        {"AGENTS.md": "rules\n", "CLAUDE.md": ADAPTER, "sub/AGENTS.md": "x\n", "sub/CLAUDE.md": ADAPTER},
    )
    assert rendered(gate.run(tree, ("T1",)), "T1") == []


def test_t1_full_instruction_file_beside_agents_md_fails(tmp_path: Path) -> None:
    tree = make_tree(tmp_path, {"AGENTS.md": "rules\n", "CLAUDE.md": "# Rules\nNever do X.\n"})
    (line,) = rendered(gate.run(tree, ("T1",)), "T1")
    assert line.startswith("CLAUDE.md:1: [T1] this file must hold exactly `@AGENTS.md`")
    assert "--write-adapters --force" in line


def test_t1_adapter_without_sibling_agents_md_fails(tmp_path: Path) -> None:
    tree = make_tree(tmp_path, {"AGENTS.md": "rules\n", "CLAUDE.md": ADAPTER, "pack/CLAUDE.md": ADAPTER})
    (line,) = rendered(gate.run(tree, ("T1",)), "T1")
    assert line.startswith("pack/CLAUDE.md:1: [T1] no AGENTS.md beside this file")


def test_t1_every_agents_md_needs_each_adapter_beside_it(tmp_path: Path) -> None:
    tree = make_tree(tmp_path, {"AGENTS.md": "rules\n", "CLAUDE.md": ADAPTER, "sub/deep/AGENTS.md": "x\n"})
    (line,) = rendered(gate.run(tree, ("T1",)), "T1")
    assert line.startswith("sub/deep/AGENTS.md:1: [T1] no sub/deep/CLAUDE.md beside this AGENTS.md")
    assert "--write-adapters" in line
    bare_root = make_tree(tmp_path / "bare", {"AGENTS.md": "rules\n"})
    assert [f.path for f in gate.run(bare_root, ("T1",)).findings] == ["AGENTS.md"]


def test_t1_write_adapters_creates_missing_ones_and_keeps_other_text(tmp_path: Path) -> None:
    # Review 2026-12-10: it overwrote any adapter-named file, so a full root instruction file would be lost.
    tree = make_tree(tmp_path, {"AGENTS.md": "rules\n", "CLAUDE.md": "old text\n", "sub/AGENTS.md": "x\n"})
    assert gate.write_adapters(tree) == (["sub/CLAUDE.md"], ["CLAUDE.md"])
    assert (tmp_path / "CLAUDE.md").read_text(encoding="utf-8") == "old text\n"
    assert (tmp_path / "sub" / "CLAUDE.md").read_bytes() == ADAPTER.encode()
    assert gate.write_adapters(tree, force=True) == (["CLAUDE.md"], [])
    assert (tmp_path / "CLAUDE.md").read_bytes() == ADAPTER.encode()
    tree = gate.Tree(tmp_path, tuple(sorted({*tree.tracked, "sub/CLAUDE.md"})))  # the files the user then commits
    assert gate.write_adapters(tree) == ([], [])
    assert rendered(gate.run(tree, ("T1",)), "T1") == []


@pytest.mark.parametrize(
    "text",
    [chr(0xFEFF) + ADAPTER, ADAPTER.rstrip("\n"), ADAPTER + "\n\n", ADAPTER.rstrip("\n") + "  \n"],
    ids=["bom", "no-final-newline", "extra-blank-lines", "trailing-spaces"],
)
def test_t1_an_adapter_that_differs_only_by_a_bom_or_trailing_whitespace_passes(tmp_path: Path, text: str) -> None:
    # Review 2026-12-10: each of these was reported, though an agent reads the same import from it.
    tree = make_tree(tmp_path, {"AGENTS.md": "rules\n", "CLAUDE.md": text})
    assert rendered(gate.run(tree, ("T1",)), "T1") == []
    assert gate.write_adapters(tree) == (["CLAUDE.md"], [])
    assert (tmp_path / "CLAUDE.md").read_bytes() == ADAPTER.encode()
    assert gate.write_adapters(tree) == ([], [])


def test_t1_other_text_around_the_adapter_still_fails(tmp_path: Path) -> None:
    for text in (" " + ADAPTER, ADAPTER + "Never do X.\n", chr(0xFEFF) + chr(0xFEFF) + ADAPTER):
        tree = make_tree(tmp_path, {"AGENTS.md": "rules\n", "CLAUDE.md": text})
        assert [f.path for f in gate.run(tree, ("T1",)).findings] == ["CLAUDE.md"], repr(text)
        assert gate.write_adapters(tree) == ([], ["CLAUDE.md"])


def test_t1_another_agent_is_one_table_entry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(gate.ADAPTERS, "OTHER.md", "see AGENTS.md\n")
    tree = make_tree(tmp_path, {"AGENTS.md": "rules\n", "CLAUDE.md": ADAPTER, "OTHER.md": "own rules\n"})
    assert [f.path for f in gate.run(tree, ("T1",)).findings] == ["OTHER.md"]


@pytest.mark.parametrize("rel", ["AGENTS.override.md", "sub/AGENTS.override.md"])
def test_t1_a_tracked_local_override_fails_and_an_untracked_one_passes(tmp_path: Path, rel: str) -> None:
    files = {"AGENTS.md": "rules\n", "CLAUDE.md": ADAPTER, "sub/AGENTS.md": "x\n", "sub/CLAUDE.md": ADAPTER}
    tracked = make_tree(tmp_path, {**files, rel: "rule text from this machine\n"})
    (line,) = rendered(gate.run(tracked, ("T1",)), "T1")
    assert line.startswith(f"{rel}:1: [T1] this file is generated on one machine")
    assert f"git rm --cached {rel}" in line
    on_disk_only = gate.Tree(tmp_path, tuple(sorted(files)), (rel,))
    assert rendered(gate.run(on_disk_only, ("T1",)), "T1") == []


OVERRIDE = "AGENTS.override.md"
BANNER = b"<!-- generated by planning/product/tools/wiki.py setup-project --sync-agents; do not edit -->\n"
SYNC = "python planning/product/tools/wiki.py setup-project --sync-agents"
SOURCE = "# Rules\n\nNever do X \u2014 ever.\n".encode()
PAGES = b"\n# Project rule page one.md\n\nA rule page.\n"


@pytest.fixture
def override_findings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]):
    """Write AGENTS.md and the override (None: no file), run the CLI, return its T1 findings on the override."""

    def findings(source: bytes, override: bytes | None, *, tracked: bool = False, argv: tuple = ("--rule", "T1")):
        make_tree(tmp_path, {"CLAUDE.md": ADAPTER})
        (tmp_path / "AGENTS.md").write_bytes(source)
        (tmp_path / OVERRIDE).unlink(missing_ok=True)
        if override is not None:
            (tmp_path / OVERRIDE).write_bytes(override)
        listed = ("AGENTS.md", OVERRIDE, "CLAUDE.md") if tracked else ("AGENTS.md", "CLAUDE.md")
        monkeypatch.setattr(gate, "tracked_files", lambda root: listed)
        code = gate.main(["--root", str(tmp_path), "--json", *argv])
        payload = json.loads(capsys.readouterr().out)
        assert set(payload["counts"]) == {"T1", "T2", "T3", "T4", "T5"}
        assert code == (1 if payload["findings"] else 0)
        assert all((f["rule"], f["path"]) == ("T1", OVERRIDE) for f in payload["findings"])
        return [f["message"] for f in payload["findings"]]

    return findings


def test_t1_an_absent_or_fresh_local_override_passes_and_an_old_one_fails(override_findings) -> None:
    assert override_findings(SOURCE, None) == []
    assert override_findings(SOURCE, BANNER + SOURCE + PAGES) == []
    assert override_findings(SOURCE, BANNER + SOURCE) == []  # no rule pages to append
    assert len(override_findings(SOURCE + b"New rule.\n", BANNER + SOURCE + PAGES)) == 1


@pytest.mark.parametrize(
    "edited",
    [SOURCE + b"New last rule.\n", SOURCE.replace(b"Never", b"Always"), b"New first line.\n" + SOURCE],
    ids=["appended", "changed", "prepended"],
)
def test_t1_agents_md_edited_after_the_sync_names_the_command_to_rerun(override_findings, edited: bytes) -> None:
    (message,) = override_findings(edited, BANNER + SOURCE + PAGES)
    assert "stale copy of AGENTS.md" in message
    assert f"`{SYNC}`" in message and "delete" in message


@pytest.mark.parametrize("pages", [PAGES, PAGES + PAGES, b""], ids=["one-page", "two-pages", "no-page"])
def test_t1_text_deleted_from_the_end_of_agents_md_makes_the_copy_stale(override_findings, pages: bytes) -> None:
    # The shorter text is still a prefix of the old copy, so what follows the copy has to be judged too.
    copy = BANNER + SOURCE + b"\n## Last section\n\nAn old rule.\n" + pages
    (message,) = override_findings(SOURCE, copy)
    assert "stale copy of AGENTS.md" in message and f"`{SYNC}`" in message


def test_t1_other_text_after_the_copy_is_stale(override_findings) -> None:
    for rest in (b"Added by hand.\n", b"\n" + PAGES, b"\n", PAGES.lstrip(b"\n")):
        assert len(override_findings(SOURCE, BANNER + SOURCE + rest)) == 1, rest


def test_t1_the_copy_followed_directly_by_a_rule_page_passes(override_findings) -> None:
    assert override_findings(SOURCE, BANNER + SOURCE + PAGES) == []
    no_newline = SOURCE.rstrip(b"\n")  # the generator adds no newline of its own before a page
    assert override_findings(no_newline, BANNER + no_newline + PAGES) == []


def test_t1_the_copy_at_the_end_of_the_file_passes(override_findings) -> None:
    assert override_findings(SOURCE, BANNER + SOURCE) == []


@pytest.mark.parametrize(
    "override",
    [
        b"My own rules.\n",
        SOURCE + PAGES,
        b"\n" + BANNER + SOURCE + PAGES,
        BANNER.replace(b"do not edit", b"edited") + SOURCE + PAGES,
    ],
    ids=["hand-written", "banner-missing", "banner-on-line-2", "banner-changed"],
)
def test_t1_a_local_override_without_the_banner_is_reported_once(override_findings, override: bytes) -> None:
    (message,) = override_findings(SOURCE, override)
    assert "not generated" in message and "in place of AGENTS.md" in message
    assert "stale" not in message


@pytest.mark.parametrize("crlf", [("source",), ("override",), ("source", "override")], ids="+".join)
def test_t1_crlf_alone_never_makes_a_local_override_stale(override_findings, crlf: tuple[str, ...]) -> None:
    def ending(name: str, data: bytes) -> bytes:
        return data.replace(b"\n", b"\r\n") if name in crlf else data

    copy = ending("override", BANNER + SOURCE + PAGES)
    assert override_findings(ending("source", SOURCE), copy) == []
    assert len(override_findings(ending("source", SOURCE + b"New rule.\n"), copy)) == 1


def test_t1_a_byte_order_mark_on_agents_md_does_not_make_the_copy_stale(override_findings) -> None:
    # The generator drops it when it copies the text.
    mark = chr(0xFEFF).encode()
    assert override_findings(mark + SOURCE, BANNER + SOURCE + PAGES) == []
    assert len(override_findings(mark + SOURCE + b"New rule.\n", BANNER + SOURCE + PAGES)) == 1


def test_t1_a_tracked_and_stale_override_gets_both_findings_with_every_rule_on(override_findings) -> None:
    messages = override_findings(SOURCE + b"New rule.\n", BANNER + SOURCE + PAGES, tracked=True, argv=())
    assert len(messages) == 2
    assert any("must never be committed" in m for m in messages) and any("stale copy" in m for m in messages)


def _agent_table_lines(module: ast.Module) -> set[int]:
    lines: set[int] = set()
    for node in module.body:
        target = node.target if isinstance(node, ast.AnnAssign) else None
        if isinstance(target, ast.Name) and target.id in {"ADAPTERS", "AGENT_FACING"}:
            lines.update(range(node.lineno, (node.end_lineno or node.lineno) + 1))
    return lines


def test_check_logic_names_no_agent_outside_the_adapter_table() -> None:
    source = (_REPO / "tools" / "check_agent_text.py").read_text(encoding="utf-8")
    module = ast.parse(source)
    docstring = module.body[0]
    assert isinstance(docstring, ast.Expr)
    tables = _agent_table_lines(module)
    assert tables, "ADAPTERS and AGENT_FACING must be annotated module-level assignments"
    # every agent name and folder the two tables hold, e.g. claude, .claude, .codex, .github
    needles = {"claude"} | {name.split(".")[0].lower() for name in gate.ADAPTERS}
    needles |= {folder.split("/")[0].lower() for folder in gate.AGENT_FACING}
    offenders = [
        (number, needle)
        for number, line in enumerate(source.splitlines(), 1)
        for needle in sorted(needles)
        if needle in line.lower()
        and not docstring.lineno <= number <= (docstring.end_lineno or 0)
        and not line.startswith("ADAPTERS:")
        and number not in tables
    ]
    assert offenders == []


# ── T2 budget ────────────────────────────────────────────────────────────────


def test_t2_budget_boundaries(tmp_path: Path) -> None:
    ok = make_tree(
        tmp_path / "ok",
        {"AGENTS.md": words(gate.ROOT_MAX_WORDS), "a/AGENTS.md": words(gate.NESTED_MAX_WORDS)},
    )
    assert rendered(gate.run(ok, ("T2",)), "T2") == []
    over = make_tree(
        tmp_path / "over",
        {"AGENTS.md": words(gate.ROOT_MAX_WORDS + 1), "a/AGENTS.md": words(gate.NESTED_MAX_WORDS + 1)},
    )
    lines = rendered(gate.run(over, ("T2",)), "T2")
    assert lines == [
        f"AGENTS.md:1: [T2] {gate.ROOT_MAX_WORDS + 1} words is over the {gate.ROOT_MAX_WORDS}-word budget "
        "for a root AGENTS.md; cut 1 words by deleting rules a check already enforces or moving detail "
        "into a linked doc.",
        f"a/AGENTS.md:1: [T2] {gate.NESTED_MAX_WORDS + 1} words is over the {gate.NESTED_MAX_WORDS}-word "
        "budget for a nested AGENTS.md; cut 1 words by deleting rules a check already enforces or moving "
        "detail into a linked doc.",
    ]


def test_t2_oversize_baseline_caps_a_listed_file_at_its_recorded_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gate, "OVERSIZE_BASELINE", {"pack/AGENTS.md": 300})
    nested_over = gate.NESTED_MAX_WORDS + 1
    at = make_tree(
        tmp_path / "at", {"AGENTS.md": "x\n", "pack/AGENTS.md": words(300), "other/AGENTS.md": words(nested_over)}
    )
    assert [line.split(" [T2]")[0] for line in rendered(gate.run(at, ("T2",)), "T2")] == ["other/AGENTS.md:1:"]
    over = make_tree(tmp_path / "over", {"AGENTS.md": "x\n", "pack/AGENTS.md": words(301)})
    assert rendered(gate.run(over, ("T2",)), "T2") == [
        "pack/AGENTS.md:1: [T2] 301 words is over the 300 words OVERSIZE_BASELINE records for this file; cut 1 "
        "words by deleting rules a check already enforces or moving detail into a linked doc."
    ]
    fits = make_tree(tmp_path / "fits", {"AGENTS.md": "x\n", "pack/AGENTS.md": words(gate.NESTED_MAX_WORDS)})
    report = gate.run(fits, ("T2",))
    assert report.findings == []
    assert report.notes == [
        f"pack/AGENTS.md: {gate.NESTED_MAX_WORDS} words now fits the {gate.NESTED_MAX_WORDS}-word budget for a "
        "nested AGENTS.md; remove its entry from OVERSIZE_BASELINE"
    ]
    gone = gate.run(make_tree(tmp_path / "gone", {"AGENTS.md": "x\n"}), ("T2",))
    assert gone.findings == [] and any("OVERSIZE_BASELINE lists pack/AGENTS.md" in note for note in gone.notes)


# ── T3 dead pointers ─────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("token", "expected"),
    [
        ("tools/dev.py", "tools/dev.py"),
        ("doc/INDEX.md:12-30", "doc/INDEX.md"),
        ("doc/a.md#anchor", "doc/a.md"),
        ("test/x.py::test_y", "test/x.py"),
        ("utility/pages_code/", "utility/pages_code/"),
        ("pyproject.toml", "pyproject.toml"),
        ("test/extractors/test_<name>.py", None),
        ("sql_views/*.sql", None),
        ("/compact", None),
        ("--group", None),
        ("https://example.org/a.md", None),
        ("C:/tmp/x.py", None),
        ("~/.claude/rules/", None),
        ("uv run python", None),
        ("data/v1.2", None),
        (".claude", None),
        ("services.parquet_io", None),
    ],
)
def test_t3_path_token(token: str, expected: str | None) -> None:
    assert gate.path_token(token) == expected


def test_t3_dead_path_reported_with_line(tmp_path: Path) -> None:
    text = "intro\nsee `tools/gone.py` and `tools/live.py`\n"
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/live.py": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == [
        "AGENTS.md:2: [T3] `tools/gone.py` names no tracked file or folder; correct the path or delete the pointer."
    ]


def test_t3_live_and_exempt_paths_pass(tmp_path: Path) -> None:
    text = (
        "`tools/live.py:3` `tools/` `local.md` `../tools/live.py` `planning/product/core/x.py` "
        "`apps/public-signal/` `planning/product`\n```\nrun tools/missing.py\n```\n"
    )
    tree = make_tree(tmp_path, {"sub/AGENTS.md": text, "sub/local.md": "", "tools/live.py": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == []


def test_t3_unknown_dev_task_fails_inline_and_in_fence(tmp_path: Path) -> None:
    text = "`uv run python tools/dev.py firewall`\n`python tools/dev.py fierwall`\n```\npython tools/dev.py nope\n```\n"
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/dev.py": ""})
    lines = rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3")
    assert [line.split(" [T3]")[0] for line in lines] == ["AGENTS.md:2:", "AGENTS.md:4:"]
    assert "`tools/dev.py fierwall` is not a task tools/dev.py defines" in lines[0]


def test_t3_placeholder_and_list_are_not_tasks(tmp_path: Path) -> None:
    tree = make_tree(tmp_path, {"AGENTS.md": "`tools/dev.py <task>` `python tools/dev.py list`\n", "tools/dev.py": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == []


@pytest.mark.parametrize(
    "text",
    [
        # Review 2026-12-10: a fence comment, a placeholder and another checkout's dev.py were judged as tasks.
        "```bash\n# see tools/dev.py for the task list\npython tools/dev.py check  # every gate\n```\n",
        "```powershell\n    # tools/dev.py fierwall was the old spelling\n```\n",
        "`python tools/dev.py TASK`\n",
        "`python tools/dev.py Check`\n",
        "`python planning/product/tools/dev.py verfy`\n",
        "```\npython planning/product/tools/dev.py verfy\n```\n",
        "`python tools/dev.py test_fast`\n",
    ],
)
def test_t3_comments_placeholders_and_other_checkouts_are_not_tasks(tmp_path: Path, text: str) -> None:
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/dev.py": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == []


def test_t3_a_command_before_a_fence_comment_is_still_judged(tmp_path: Path) -> None:
    text = "```bash\npython tools/dev.py fierwall  # the firewall\ncurl https://x.example/a#b tools/dev.py nope\n```\n"
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/dev.py": ""})
    lines = rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3")
    assert [line.split(" is not a task")[0] for line in lines] == [
        "AGENTS.md:2: [T3] `tools/dev.py fierwall`",
        "AGENTS.md:3: [T3] `tools/dev.py nope`",
    ]


def test_t3_private_task_names_stand_in_when_the_private_module_is_absent(tmp_path: Path) -> None:
    text = "`python tools/dev.py verify`\n`python tools/dev.py preflght`\n`python tools/dev.py roots`\n"
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/dev.py": ""})
    public_only = gate.TaskNames(frozenset({"check", "preflight"}), complete=False)
    report = gate.run(tree, ("T3",), public_only)
    lines = rendered(report, "T3")
    assert len(lines) == 1 and lines[0].startswith("AGENTS.md:2: [T3] `tools/dev.py preflght` is not a task")
    assert any("PRIVATE_TASK_NAMES" in note for note in report.notes)
    # with the private module loaded its real list decides, and the static list is not read
    complete = gate.TaskNames(frozenset({"check", "preflight", "verify"}), complete=True)
    lines = rendered(gate.run(tree, ("T3",), complete), "T3")
    assert [line.split(" [T3]")[0] for line in lines] == ["AGENTS.md:2:", "AGENTS.md:3:"]


def test_t3_private_task_names_are_real_private_tasks() -> None:
    tasks = gate.load_task_names(_REPO)
    assert tasks is not None
    if tasks.complete:  # the private module loaded: every static name must still be one of its tasks
        assert sorted(gate.PRIVATE_TASK_NAMES - tasks.names) == []
    else:  # public tasks only: a static name that is also a public task is a stale copy
        assert sorted(gate.PRIVATE_TASK_NAMES & tasks.names) == []


def test_t3_paths_inside_commands_and_link_targets_are_checked(tmp_path: Path) -> None:
    text = (
        "Run `python tools/missing_tool.py --check` now.\n"
        "See [the guide](doc/missing.md) and [live](doc/live.md#part).\n"
        "Run `uv run python tools/live.py --root planning/product --rev origin/main` and see "
        "[x](https://example.org/a.md), [y](#anchor), [z](planning/product/doc/X.md), `[w](doc/gone.md)`.\n"
        "Also `pytest test/<name>.py -q` and `ls sql_views/*.sql`.\n"
        "```\npython tools/fenced_missing.py\n[f](doc/fenced.md)\n```\n"
    )
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/live.py": "", "doc/live.md": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == [
        "AGENTS.md:1: [T3] `tools/missing_tool.py` names no tracked file or folder; correct the path or delete "
        "the pointer.",
        "AGENTS.md:2: [T3] `doc/missing.md` names no tracked file or folder; correct the path or delete the pointer.",
    ]


def test_t3_a_compliant_command_span_passes(tmp_path: Path) -> None:
    text = "`uv run --group dev python tools/live.py --out doc/ -q`\n"
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/live.py": "", "doc/a.md": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == []


DEAD = "names no tracked file or folder; correct the path or delete the pointer."


@pytest.mark.parametrize(
    "ref", ["origin/main", "refs/remotes/origin/main", "owner/repo", "github.com/peweet/dail_tracker"]
)
@pytest.mark.parametrize("citing", ["AGENTS.md", "sub/AGENTS.md"])
def test_t3_a_git_ref_or_remote_in_a_one_word_span_is_not_a_path(tmp_path: Path, ref: str, citing: str) -> None:
    # Review 2026-12-10: a one-word span skipped the multi-word filter, so `origin/main` was reported dead.
    files = {citing: f"diff against `{ref}` first\n", "tools/live.py": "", "doc/a.md": "", "sub/x.md": ""}
    tree = make_tree(tmp_path, files)
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == []


def test_t3_a_dead_path_under_a_tracked_top_level_entry_is_still_reported(tmp_path: Path) -> None:
    text = "`tools/gone_dir/x.py`\n`doc/gone/`\n`tools/gone_dir`\n`../tools/gone_dir`\n`tools/live.py`\n"
    tree = make_tree(tmp_path, {"AGENTS.md": "x\n", "sub/AGENTS.md": text, "tools/live.py": "", "doc/a.md": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == [
        f"sub/AGENTS.md:1: [T3] `tools/gone_dir/x.py` {DEAD}",
        f"sub/AGENTS.md:2: [T3] `doc/gone/` {DEAD}",
        f"sub/AGENTS.md:3: [T3] `tools/gone_dir` {DEAD}",
        f"sub/AGENTS.md:4: [T3] `../tools/gone_dir` {DEAD}",
    ]


def test_t3_reference_angle_bracket_and_image_link_targets_are_checked(tmp_path: Path) -> None:
    # Review 2026-12-10: only bare inline targets with a known extension were read.
    text = (
        "[g]: doc/gone.md\n"
        "See [x](<doc/gone.md>) and ![logo](doc/gone.png).\n"
        "[ok]: <doc/live.md#part>\n"
        "![img](doc/live.png) and [spaced](<doc/live file.md>) and [encoded](doc/live%20file.md)\n"
        "[^1]: a footnote, not a link definition\n"
        "[web]: https://example.org/a.md\n"
        "  [h]: #anchor\n"
    )
    files = {"AGENTS.md": text, "doc/live.md": "", "doc/live.png": "", "doc/live file.md": ""}
    tree = make_tree(tmp_path, files)
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == [
        f"AGENTS.md:1: [T3] `doc/gone.md` {DEAD}",
        f"AGENTS.md:2: [T3] `doc/gone.md` {DEAD}",
        f"AGENTS.md:2: [T3] `doc/gone.png` {DEAD}",
    ]


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        ("doc/a.png", "doc/a.png"),
        ("doc/v1.2", "doc/v1.2"),
        ("doc/a.md#part", "doc/a.md"),
        ("doc/a%20b.md?plain=1", "doc/a b.md"),
        ("https://example.org/a.md", None),
        ("mailto:x@example.invalid", None),
        ("C:/tmp/a.md", None),
        ("#anchor", None),
        ("/abs/a.md", None),
    ],
)
def test_t3_link_path(target: str, expected: str | None) -> None:
    assert gate.link_path(target) == expected


@pytest.mark.parametrize(
    "sentence",
    [
        "Run tools/dev.py to list every task.",
        "The tools/dev.py script runs each check the same way CI does.",
    ],
)
def test_t3_prose_after_dev_py_is_not_a_task(tmp_path: Path, sentence: str) -> None:
    # Review 2026-12-10: prose was judged, so "Run tools/dev.py to list" reported `tools/dev.py to`.
    tree = make_tree(tmp_path, {"AGENTS.md": sentence + "\n", "tools/dev.py": ""})
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == []


def test_t3_an_unknown_task_in_a_code_span_beside_prose_still_fails(tmp_path: Path) -> None:
    text = "Run tools/dev.py to list every task, then `python tools/dev.py fierwall`.\n"
    tree = make_tree(tmp_path, {"AGENTS.md": text, "tools/dev.py": ""})
    lines = rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3")
    assert [line.split(" is not a task")[0] for line in lines] == ["AGENTS.md:1: [T3] `tools/dev.py fierwall`"]


def test_t3_accepts_an_untracked_file_git_does_not_ignore(tmp_path: Path) -> None:
    text = "`doc/new.md` and [n](doc/new.md) and `doc/new/` and `doc/ignored.md`\n"
    make_tree(tmp_path, {"AGENTS.md": text, "doc/new.md": "", "doc/ignored.md": ""})
    tree = gate.Tree(tmp_path, ("AGENTS.md", "doc/a.md"), ("doc/new.md",))
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == [
        f"AGENTS.md:1: [T3] `doc/new/` {DEAD}",
        f"AGENTS.md:1: [T3] `doc/ignored.md` {DEAD}",
    ]
    tracked_only = gate.Tree(tmp_path, ("AGENTS.md", "doc/a.md"))
    assert len(rendered(gate.run(tracked_only, ("T3",), ALL_TASKS), "T3")) == 4


def test_untracked_files_lists_files_git_neither_tracks_nor_ignores(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True, capture_output=True)
    (tmp_path / ".gitignore").write_text("ignored.md\n", encoding="utf-8")
    (tmp_path / "doc").mkdir()
    (tmp_path / "doc" / "new.md").write_text("x\n", encoding="utf-8")
    (tmp_path / "ignored.md").write_text("x\n", encoding="utf-8")
    assert gate.untracked_files(tmp_path) == (".gitignore", "doc/new.md")
    assert gate.untracked_files(tmp_path / "absent") is None


def test_cli_accepts_an_untracked_target_and_notes_when_git_cannot_list_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    make_tree(tmp_path, {"AGENTS.md": "`doc/new.md`\n", "doc/new.md": ""})
    monkeypatch.setattr(gate, "tracked_files", lambda root: ("AGENTS.md",))
    monkeypatch.setattr(gate, "untracked_files", lambda root: ("doc/new.md",))
    assert gate.main(["--root", str(tmp_path), "--rule", "T3"]) == 0
    capsys.readouterr()
    monkeypatch.setattr(gate, "untracked_files", lambda root: None)
    assert gate.main(["--root", str(tmp_path), "--rule", "T3", "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["counts"]["T3"] == 1
    assert any("could not list untracked files" in note for note in payload["notes"])


# ── T4 single source ─────────────────────────────────────────────────────────


def test_t4_twelve_word_block_in_two_agents_files_fails(tmp_path: Path) -> None:
    block = words(12, "s")
    tree = make_tree(
        tmp_path,
        {"AGENTS.md": f"head\n{block}\n", "a/AGENTS.md": f"x\ny\n{block.upper()}\n"},
    )
    assert rendered(gate.run(tree, ("T4",)), "T4") == [
        "AGENTS.md:2: [T4] a 12-word block here is also at a/AGENTS.md:3; keep the text in one file and "
        "replace the copy with a pointer to it."
    ]


def test_t4_eleven_words_and_non_agent_files_pass(tmp_path: Path) -> None:
    block = words(12, "s")
    tree = make_tree(
        tmp_path,
        {"AGENTS.md": f"{words(11, 's')} end\n", "a/AGENTS.md": block, "doc/guide.md": f"{block}\n"},
    )
    tree2 = make_tree(tmp_path / "b", {"AGENTS.md": block, "doc/guide.md": block})
    assert rendered(gate.run(tree, ("T4",)), "T4") == []
    assert rendered(gate.run(tree2, ("T4",)), "T4") == []


def test_t4_whitespace_split_block_matches_agent_facing_file(tmp_path: Path) -> None:
    run = words(30, "r")
    spread = "\n".join(run.split()[:15]) + "\n   " + "  ".join(run.split()[15:])
    tree = make_tree(
        tmp_path,
        {"AGENTS.md": f"one\ntwo\n{run}\n", ".codex/agents/worker.toml": f'text = """\n{spread}\n"""\n'},
    )
    assert rendered(gate.run(tree, ("T4",)), "T4") == [
        "AGENTS.md:3: [T4] a 30-word block here is also at .codex/agents/worker.toml:2; keep the text in "
        "one file and replace the copy with a pointer to it."
    ]


@pytest.mark.parametrize(
    "rel",
    [
        ".github/prompts/build.prompt.md",
        ".agents/skills/demo/SKILL.md",
        ".codex/agents/a.toml",
        ".claude/agents/reviewer.md",
        ".claude/rules/data.md",
    ],
)
def test_t4_agent_facing_files(rel: str) -> None:
    assert gate.is_agent_facing(rel)
    assert not gate.is_agent_facing("doc/" + rel.rsplit("/", 1)[1])


@pytest.mark.parametrize("rel", [".claude/rules/x.md", ".claude/agents/reviewer.md"])
def test_t4_block_copied_into_another_agent_folder_fails(tmp_path: Path, rel: str) -> None:
    block = words(16, "c")
    tree = make_tree(tmp_path, {"AGENTS.md": f"head\n{block}\n", rel: f"# copy\n{block}\n"})
    assert rendered(gate.run(tree, ("T4",)), "T4") == [
        f"AGENTS.md:2: [T4] a 16-word block here is also at {rel}:2; keep the text in one file and "
        "replace the copy with a pointer to it."
    ]


def test_t4_generated_role_files_are_agent_facing(tmp_path: Path) -> None:
    rel = ".agents/agents/reviewer.md"
    assert gate.is_agent_facing(rel)
    assert not gate.is_agent_facing(".agents/agents/reviewer.toml")
    block = words(16, "c")
    tree = make_tree(tmp_path, {"AGENTS.md": f"head\n{block}\n", rel: f"# copy\n{block}\n"})
    assert [f.path for f in gate.run(tree, ("T4",)).findings] == ["AGENTS.md"]


def test_t4_agent_facing_needs_the_listed_file_kind() -> None:
    assert not gate.is_agent_facing(".codex/agents/notes.md")
    assert not gate.is_agent_facing(".agents/skills/demo/NOTSKILL.md")
    assert not gate.is_agent_facing(".claude/settings.json")


# ── T5 skills ────────────────────────────────────────────────────────────────

VALID_SKILL = "---\nname: demo\ndescription: Do the demo thing. Use when asked.\n---\n# Demo\n"


@pytest.mark.parametrize(
    ("text", "line", "fragment"),
    [
        ("# Demo\n", 1, "has no front matter"),
        ("---\nname: demo\ndescription: x\n", 1, "never closed"),
        ("---\nname: demo\n---\n", 1, "no `description:` value"),
        ("---\nname:\ndescription: x\n---\n", 2, "no `name:` value"),
        ("---\nname: demo\ndescription: >\n  folded\n---\n", 3, "spans several lines"),
        ("---\nname: demo\ndescription: first\n  second\n---\n", 3, "spans several lines"),
        ('---\nname: demo\ndescription: ""\n---\n', 3, "no `description:` value"),
        ("---\nname: demo\ndescription: '  '\n---\n", 3, "no `description:` value"),
        ("---\nname: ''\ndescription: x\n---\n", 2, "no `name:` value"),
        (chr(0xFEFF) + "# Demo\n", 1, "has no front matter"),
    ],
)
def test_t5_bad_front_matter(tmp_path: Path, text: str, line: int, fragment: str) -> None:
    tree = make_tree(tmp_path, {".agents/skills/demo/SKILL.md": text, "other/SKILL.md": VALID_SKILL})
    (finding,) = gate.run(tree, ("T5",)).findings
    assert (finding.path, finding.line) == (".agents/skills/demo/SKILL.md", line)
    assert fragment in finding.message


def test_t5_valid_front_matter_passes(tmp_path: Path) -> None:
    tree = make_tree(tmp_path, {".agents/skills/demo/SKILL.md": VALID_SKILL})
    assert gate.run(tree, ("T5",)).findings == []


def test_t5_a_byte_order_mark_before_valid_front_matter_passes(tmp_path: Path) -> None:
    tree = make_tree(tmp_path, {".agents/skills/demo/SKILL.md": chr(0xFEFF) + VALID_SKILL})
    assert gate.run(tree, ("T5",)).findings == []
    quoted = VALID_SKILL.replace("Do the demo thing. Use when asked.", '"Do the demo thing."')
    assert gate.skill_front_matter_problem(quoted) is None


@pytest.mark.parametrize(
    "source",
    [
        ".codex/agents/contract.toml",
        ".github/prompts/page.prompt.md",
        ".agents/skills/ui/SKILL.md",
        "dail_tracker_bold_ui_contract_pack_v5/prompts/build.prompt.md",
    ],
)
def test_t3_checks_prompts_roles_and_skills(tmp_path: Path, source: str) -> None:
    tree = make_tree(
        tmp_path,
        {
            "AGENTS.md": "rules\n",
            source: (
                "Use `doc/missing.md` and `utility/page_contracts/<page>.yaml`.\n"
                "See `doc/guide.md`, `pack/pages/${input:page_id}.md` and `utility/pages/<PAGE_ID>.py`.\n"
            ),
            "doc/guide.md": "guide",
            "utility/pages/live.py": "",
            "pack/pages/live.md": "",
        },
    )
    assert rendered(gate.run(tree, ("T3",), ALL_TASKS), "T3") == [
        f"{source}:1: [T3] `doc/missing.md` {DEAD}",
        f"{source}:1: [T3] `utility/page_contracts/` {DEAD}",
    ]


def test_ui_instructions_route_styles_to_the_stylesheet() -> None:
    pack = _REPO / "dail_tracker_bold_ui_contract_pack_v5"
    stylesheet = "utility/static/dailtracker.css"
    assert (_REPO / stylesheet).is_file()
    paths = [
        pack / "AGENTS.md",
        _REPO / ".codex/agents/streamlit_frontend.toml",
        *pack.glob("prompts/*.prompt.md"),
        *pack.glob("page_runbooks/*.md"),
    ]
    obsolete = ("utility/styles/base.css", "utility/shared_css.py")
    assert not [path.name for path in paths if any(old in path.read_text(encoding="utf-8") for old in obsolete)]
    assert stylesheet in (pack / "AGENTS.md").read_text(encoding="utf-8")


# ── CLI and live tree ────────────────────────────────────────────────────────


def test_cli_json_report_and_exit_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    files = {"AGENTS.md": "`gone/x.py`\n", "CLAUDE.md": "full text\n"}
    make_tree(tmp_path, files)
    monkeypatch.setattr(gate, "tracked_files", lambda root: tuple(sorted(files)))
    assert gate.main(["--root", str(tmp_path), "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["counts"] == {"T1": 1, "T2": 0, "T3": 1, "T4": 0, "T5": 0}
    assert {(f["rule"], f["path"], f["line"]) for f in payload["findings"]} == {
        ("T1", "CLAUDE.md", 1),
        ("T3", "AGENTS.md", 1),
    }
    capsys.readouterr()
    assert gate.main(["--root", str(tmp_path), "--write-adapters"]) == 1
    captured = capsys.readouterr()
    assert "CLAUDE.md already holds other text" in captured.err and "--force" in captured.err
    assert (tmp_path / "CLAUDE.md").read_text(encoding="utf-8") == "full text\n"
    assert gate.main(["--root", str(tmp_path), "--write-adapters", "--force"]) == 0
    assert "wrote CLAUDE.md" in capsys.readouterr().out
    assert gate.main(["--root", str(tmp_path), "--rule", "T1"]) == 0


@pytest.mark.parametrize(
    ("files", "on_disk", "fragment"),
    [
        ({}, {}, "no AGENTS.md is tracked at the root"),  # zero tracked files
        ({"sub/AGENTS.md": "x\n"}, {"sub/AGENTS.md": "x\n"}, "no AGENTS.md is tracked at the root"),
        ({"AGENTS.md": "x\n", "CLAUDE.md": ADAPTER}, {"CLAUDE.md": ADAPTER}, "tracked but cannot be read"),
    ],
)
def test_cli_exits_2_when_the_root_agents_md_is_missing_or_unreadable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    files: dict[str, str],
    on_disk: dict[str, str],
    fragment: str,
) -> None:
    make_tree(tmp_path, on_disk)
    monkeypatch.setattr(gate, "tracked_files", lambda root: tuple(sorted(files)))
    for argv in (["--json"], ["--rule", "T5"], ["--write-adapters"]):
        assert gate.main(["--root", str(tmp_path), *argv]) == 2
        captured = capsys.readouterr()
        assert fragment in captured.err and captured.out == ""


@pytest.mark.parametrize("text", ["", "  \n\t\n", chr(0xFEFF) + "\n"])
def test_cli_exits_2_when_the_root_agents_md_is_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], text: str
) -> None:
    files = {"AGENTS.md": text, "CLAUDE.md": ADAPTER}
    make_tree(tmp_path, files)
    monkeypatch.setattr(gate, "tracked_files", lambda root: tuple(sorted(files)))
    for argv in (["--json"], ["--rule", "T5"], ["--write-adapters"]):
        assert gate.main(["--root", str(tmp_path), *argv]) == 2
        captured = capsys.readouterr()
        assert "tracked but empty" in captured.err and captured.out == ""


def test_live_tree_is_clean() -> None:
    tree = gate.Tree(_REPO, gate.tracked_files(_REPO))
    report = gate.run(tree, ("T1", "T2", "T3", "T4", "T5"), gate.load_task_names(_REPO))
    assert [f.render() for f in report.findings] == []
