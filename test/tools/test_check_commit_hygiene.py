"""The commit-msg guard: a commit that removes or rewrites an existing test assertion must say why."""

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

from tools import check_commit_hygiene as hygiene

INVERTED = (
    "diff --git a/test/t.py b/test/t.py\n--- a/test/t.py\n+++ b/test/t.py\n@@ -3 +3 @@\n"
    "-    assert verdict() == 1\n+    assert verdict() == 0\n"
)


def test_an_inverted_assertion_is_reported():
    assert hygiene.removed_assertions(INVERTED) == ["test/t.py: assert verdict() == 1"]


def test_an_assertion_moved_within_its_file_nets_out():
    assert hygiene.removed_assertions(INVERTED.replace("== 0", "== 1")) == []


def test_a_new_file_and_assert_lookalikes_are_not_removed_assertions():
    diff = (
        "diff --git a/test/n.py b/test/n.py\n--- /dev/null\n+++ b/test/n.py\n@@ -0,0 +1 @@\n+    assert x\n"
        "diff --git a/test/t.py b/test/t.py\n--- a/test/t.py\n+++ b/test/t.py\n@@ -3,2 +3 @@\n"
        "-    mock.assert_called_once()\n-    assert_frame_equal(a, b)\n+    pass\n"
    )
    assert hygiene.removed_assertions(diff) == []


def test_a_removed_unittest_assertion_is_reported():
    diff = INVERTED.replace("-    assert verdict() == 1", "-        self.assertEqual(verdict(), 1)")
    assert hygiene.removed_assertions(diff) == ["test/t.py: self.assertEqual(verdict(), 1)"]


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.invalid",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        check=True,
        capture_output=True,
    )


@pytest.fixture(params=["test_x.py", "test_é.py"])  # git quotes a non-ASCII path in diff headers unless told not to
def staged_inversion(tmp_path, monkeypatch, request):
    _git(tmp_path, "init", "-q")
    test_file = tmp_path / "test" / request.param
    test_file.parent.mkdir()
    test_file.write_text("def test_x():\n    assert run() == 1\n", encoding="utf-8")
    _git(tmp_path, "add", f"test/{request.param}")
    _git(tmp_path, "commit", "-q", "--no-verify", "-m", "Add the stale-run test")
    test_file.write_text("def test_x():\n    assert run() == 0\n", encoding="utf-8")
    _git(tmp_path, "add", f"test/{request.param}")
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.mark.parametrize(
    "message, expect",
    [
        ("Accept the stale ladder run\n", 1),
        ("Accept the stale ladder run\n\nAssertion-Change: test_x: the old expectation was wrong\n", 0),
    ],
)
def test_a_staged_assertion_change_needs_a_reason_in_the_message(staged_inversion, message, expect):
    msg = staged_inversion / "MSG"
    msg.write_text(message, encoding="utf-8")
    assert hygiene.check_commit_msg(str(msg)) == expect


def test_a_staged_diff_git_cannot_read_blocks_instead_of_passing(tmp_path, monkeypatch, capsys):
    # A failed `git diff` printed nothing, which read as "no assertion removed" (review 2026-11-19).
    real_run = subprocess.run

    def failing_diff(args, *rest, **kwargs):
        if "diff" in args:
            return subprocess.CompletedProcess(args, 128, stdout="", stderr="fatal: unable to read index")
        return real_run(args, *rest, **kwargs)

    monkeypatch.setattr(hygiene.subprocess, "run", failing_diff)
    monkeypatch.setattr(hygiene, "_in_replay_state", lambda: False)
    msg = tmp_path / "MSG"
    msg.write_text("Accept the stale ladder run\n", encoding="utf-8")
    assert hygiene.check_commit_msg(str(msg)) == 1
    assert "unable to read index" in capsys.readouterr().err


# ---------------------------------------------------------------------------------------------------------------
# Rules added 2026-12-10. The git glue is stubbed (`_staged_diff`, `_show`): these tests stage nothing.


def _diff(path: str, added: list[str], start: int = 1, removed: tuple[str, ...] = (), new: bool = False) -> str:
    old = "/dev/null" if new else f"a/{path}"
    head = f"diff --git a/{path} b/{path}\n--- {old}\n+++ b/{path}\n"
    hunk = f"@@ -{start},{len(removed)} +{start},{len(added)} @@\n"
    return head + hunk + "".join(f"-{r}\n" for r in removed) + "".join(f"+{a}\n" for a in added)


@pytest.fixture
def no_replay(monkeypatch):
    monkeypatch.setattr(hygiene, "_in_replay_state", lambda: False)
    for var in ("DAIL_ALLOW_SWEEP", "DAIL_ALLOW_LOOSE_MSG", "DAIL_ALLOW_LONG_SUBJECT", "DAIL_ALLOW_MOJIBAKE"):
        monkeypatch.delenv(var, raising=False)


def _stub_diff(monkeypatch, out: str = "", err: str | None = None) -> None:
    monkeypatch.setattr(hygiene, "_staged_diff", lambda *args: (out, err))


# --- subject length --------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "subject, too_long",
    [
        ("x" * 72, False),
        ("x" * 73, True),
        ("  " + "x" * 72 + "  ", False),  # surrounding whitespace is not counted
        ("Merge branch '" + "x" * 80 + "'", False),
        ('Revert "' + "x" * 80 + '"', False),
        ("fixup! " + "x" * 80, False),
        ("amend! " + "x" * 80, False),
        ("Rename " + "the council scorecard view " * 4, True),  # a hand-written subject over 100 characters
        ("Refresh the council and the procurement data for the December release [auto]", True),
        ("data refresh 2026-12-10 " + chr(0x2014) + " " + "x" * 80 + " [auto]", True),  # free text, not key->value
        ("Run data refresh 2026-12-10 " + chr(0x2014) + " votes->2026-12-09, " + "x" * 40 + "->y [auto]", True),
    ],
)
def test_subject_length_limit_is_72_characters(subject, too_long):
    assert hygiene.subject_too_long(subject) is too_long


@pytest.mark.parametrize(
    ("message", "blocked"),
    [("amend! changes", True), ("amend!", True), ("amend! update", True), ("amend! wip", False)],
)
def test_amend_is_not_exempt_from_the_generic_message_rule(message, blocked):
    # Review 2026-12-10: amend! joined the shared exemption, so the first three passed where HEAD blocked them.
    assert hygiene.is_generic_message(message) is blocked


def test_amend_is_exempt_from_the_subject_rule_only_with_text_after_it():
    assert hygiene.subject_too_long("amend! " + "x" * 80) is False
    assert hygiene.subject_too_long("amend!" + "x" * 80) is True


def test_the_generated_data_refresh_subject_is_exempt(tmp_path):
    from tools import publish_data

    meta = tmp_path / "data" / "_meta"
    meta.mkdir(parents=True)
    datasets = {
        "votes": {"latest_record_date": "2026-12-09"},
        "questions": {"latest_record_date": "2026-12-08"},
        "iris": {"latest_period_end_date": "2026-12-05"},
        "statutory_instruments": {"latest_record_date": "2026-09-04"},
    }
    (meta / "freshness.json").write_text(json.dumps({"datasets": datasets}), encoding="utf-8")
    subject = publish_data._build_message(tmp_path)
    assert len(subject) > hygiene.MAX_SUBJECT_LEN and subject.endswith(" [auto]")
    assert hygiene.subject_too_long(subject) is False
    assert hygiene.subject_too_long(publish_data._build_message(tmp_path / "absent")) is False
    hand_written = ("Refresh the data " + "and record the new coverage " * 3).strip()
    assert len(hand_written) == 100 and hygiene.subject_too_long(hand_written) is True


def test_the_subject_rule_skips_while_a_replay_is_in_progress(tmp_path, monkeypatch):
    for var in ("DAIL_ALLOW_LOOSE_MSG", "DAIL_ALLOW_LONG_SUBJECT"):
        monkeypatch.delenv(var, raising=False)
    for rule in ("check_assertion_changes", "check_test_escapes", "check_baselines"):
        monkeypatch.setattr(hygiene, rule, lambda lines: 0)
    msg = tmp_path / "MSG"
    msg.write_text("Cherry-picked: " + "an old subject from before the length rule " * 2 + "\n", encoding="utf-8")
    monkeypatch.setattr(hygiene, "_in_replay_state", lambda: False)
    assert hygiene.check_commit_msg(str(msg)) == 1
    monkeypatch.setattr(hygiene, "_in_replay_state", lambda: True)
    assert hygiene.check_commit_msg(str(msg)) == 0


def test_the_generic_message_rule_still_blocks_during_a_replay(tmp_path, monkeypatch, capsys):
    # Review 2026-12-10: an early replay return skipped this rule, which ran there before 2026-12-10.
    monkeypatch.delenv("DAIL_ALLOW_LOOSE_MSG", raising=False)
    for rule in ("check_assertion_changes", "check_test_escapes", "check_baselines"):
        monkeypatch.setattr(hygiene, rule, lambda lines: 0)
    monkeypatch.setattr(hygiene, "_in_replay_state", lambda: True)
    msg = tmp_path / "MSG"
    msg.write_text("wip\n", encoding="utf-8")
    assert hygiene.check_commit_msg(str(msg)) == 1
    assert "says nothing about the change" in capsys.readouterr().err
    msg.write_text("Merge branch 'feature'\n", encoding="utf-8")
    assert hygiene.check_commit_msg(str(msg)) == 0


@pytest.mark.parametrize("rule", ["check_test_escapes", "check_baselines"])
def test_the_trailer_rules_skip_while_a_replay_is_in_progress(monkeypatch, rule):
    monkeypatch.setattr(hygiene, "_in_replay_state", lambda: True)
    monkeypatch.setattr(hygiene, "_staged_diff", lambda *args: pytest.fail("a replay must not read the diff"))
    assert getattr(hygiene, rule)(["Replay an older commit"]) == 0


def test_a_long_subject_blocks_with_the_line_and_the_fix(tmp_path, no_replay, capsys, monkeypatch):
    subject = "Add the provenance footer to every council page and the procurement drill-down"
    assert len(subject) > 72
    msg = tmp_path / "MSG"
    assert hygiene.check_subject_length(str(msg), subject) == 1
    err = capsys.readouterr().err
    assert f"{msg}:1:" in err and "72" in err and "DAIL_ALLOW_LONG_SUBJECT=1" in err
    monkeypatch.setenv("DAIL_ALLOW_LONG_SUBJECT", "1")
    assert hygiene.check_subject_length(str(msg), subject) == 0


def test_commit_msg_runs_the_subject_rule_and_keeps_the_loose_msg_override(tmp_path, no_replay, monkeypatch):
    for rule in ("check_assertion_changes", "check_test_escapes", "check_baselines"):
        monkeypatch.setattr(hygiene, rule, lambda lines: 0)
    msg = tmp_path / "MSG"
    msg.write_text("# a git comment line is ignored\n" + "Rename the council scorecard view " * 3 + "\n")
    assert hygiene.check_commit_msg(str(msg)) == 1
    msg.write_text("Rename the council scorecard view\n")
    assert hygiene.check_commit_msg(str(msg)) == 0
    msg.write_text("wip\n")
    assert hygiene.check_commit_msg(str(msg)) == 1
    monkeypatch.setenv("DAIL_ALLOW_LOOSE_MSG", "1")
    assert hygiene.check_commit_msg(str(msg)) == 0


# --- test escapes ----------------------------------------------------------------------------------------------

ESCAPES = [
    "@pytest.mark.skip(reason='flaky')",
    '@pytest.mark.skipif(sys.platform == "win32", reason="posix only")',
    "@pytest.mark.xfail(strict=False)",
    '    pytest.skip("no data")',
    '    pytest.xfail("known bug")',
    '    pl = pytest.importorskip("polars")',
    "@mark.xfail",
    '@unittest.skip("later")',
    "@skipIf(True, 'x')",
    '        self.skipTest("later")',
    "    except:",
    "    except Exception:",
    "    except Exception as exc:  # noqa: BLE001",
    "    except (ValueError, BaseException) as exc:",
    # Review 2026-12-10: each of these skips or swallows like the forms above.
    '    raise unittest.SkipTest("flaky")',
    '    raise SkipTest("flaky")',
    "    with contextlib.suppress(Exception):",
    "    with suppress(BaseException):",
    "    with suppress(KeyError, Exception):",
]
NOT_ESCAPES = [
    "    except ValueError:",
    "    except (KeyError, OSError) as exc:",
    "    except ExceptionGroup:",
    "    with contextlib.suppress(FileNotFoundError):",
    "    raise SkipTestError()",
    "    raise ValueError('SkipTest')",
    "# pytest.mark.skip once lived here",
    "    rows = read(skip_rows=2)",
    '    src = "import pytest\\n@pytest.mark.xfail\\ndef test_x(): ..."',
    "    assert skipped == 0",
]


@pytest.mark.parametrize("line", ESCAPES)
def test_an_added_skip_xfail_or_broad_except_is_reported(line):
    found = hygiene.added_test_escapes(_diff("test/test_t.py", ["def helper():", line], start=7))
    assert found == [f"test/test_t.py:8: {line.strip()}"]


@pytest.mark.parametrize("line", NOT_ESCAPES)
def test_ordinary_test_lines_are_not_escapes(line):
    assert hygiene.added_test_escapes(_diff("test/test_t.py", [line])) == []


def test_a_skip_in_a_new_test_file_does_not_count_and_a_moved_skip_nets_out():
    # The rule guards tests that already ran (review 2026-12-10: 23 of 23 replayed hits were new files).
    skip = "@pytest.mark.skip(reason='x')"
    assert hygiene.added_test_escapes(_diff("test/test_new.py", [skip], new=True)) == []
    assert hygiene.added_test_escapes(_diff("test/test_t.py", [skip])) == [f"test/test_t.py:1: {skip}"]
    assert hygiene.added_test_escapes(_diff("test/test_t.py", [skip], start=9, removed=(skip,))) == []


def test_a_removed_line_that_looks_like_a_header_does_not_mark_a_file_new():
    skip = "@pytest.mark.skip(reason='x')"
    diff = _diff("test/test_t.py", [skip], removed=("-- /dev/null",))
    assert hygiene.added_test_escapes(diff) == [f"test/test_t.py:1: {skip}"]


def test_check_test_escapes_reads_existing_test_files_only(no_replay, monkeypatch, capsys):
    importorskip = '    pl = pytest.importorskip("polars")'
    both = _diff("test/test_new.py", [importorskip], new=True) + _diff("test/test_old.py", [importorskip], start=4)
    calls = []

    def fake_diff(*args):
        calls.append(args)
        return both, None

    monkeypatch.setattr(hygiene, "_staged_diff", fake_diff)
    assert hygiene.check_test_escapes(["Add the polars coverage test"]) == 1
    err = capsys.readouterr().err
    assert "test/test_old.py:4:" in err and "test/test_new.py" not in err
    assert "--diff-filter=MR" in calls[0]
    _stub_diff(monkeypatch, _diff("test/test_new.py", [importorskip], new=True))
    assert hygiene.check_test_escapes(["Add the polars coverage test"]) == 0


def test_an_added_skip_blocks_unless_a_test_escape_trailer_names_it(no_replay, monkeypatch, capsys):
    # Review 2026-12-10: the skip used to share Assertion-Change:, so one line licensed both rules.
    _stub_diff(monkeypatch, _diff("test/test_t.py", ['    pytest.skip("flaky")'], start=12))
    assert hygiene.check_test_escapes(["Skip the flaky ledger test"]) == 1
    err = capsys.readouterr().err
    assert "test/test_t.py:12:" in err and "test/expected_failures.yaml" in err
    assert "Test-Escape: <file>[::<test>]: <reason>" in err
    assert "No Test-Escape: line names: test/test_t.py" in err
    lines = ["Skip the ledger test on Linux", "", "Assertion-Change: test_ledger: Windows-only file lock"]
    assert hygiene.check_test_escapes(lines) == 1
    lines = ["Skip the ledger test on Linux", "", "Test-Escape: test/test_t.py::test_ledger: Windows-only file lock"]
    assert hygiene.check_test_escapes(lines) == 0


TWO_SKIPS = _diff("test/a/test_t.py", ['    pytest.skip("x")'], start=3) + _diff(
    "test/b/test_u.py", ['    pytest.skip("y")'], start=8
)


@pytest.mark.parametrize(
    "trailers, missing",
    [
        # Review 2026-12-10: a bare key licensed the commit, and one line licensed every flagged file.
        (["Test-Escape:"], ["test/a/test_t.py", "test/b/test_u.py"]),
        (["Test-Escape:   "], ["test/a/test_t.py", "test/b/test_u.py"]),
        (["Test-Escape: test/a/test_t.py: windows only"], ["test/b/test_u.py"]),
        (["Test-Escape: test_ledger: windows only"], ["test/a/test_t.py", "test/b/test_u.py"]),
        (["Test-Escape: my_test_t.py: a longer name is another file"], ["test/a/test_t.py", "test/b/test_u.py"]),
        (["Test-Escape: test/c/test_t.py: another folder"], ["test/a/test_t.py", "test/b/test_u.py"]),
        (["Test-Escape: test/a/test_t.py and test/b/test_u.py: windows only"], []),
        (["Test-Escape: test_t.py::test_one: windows only", "Test-Escape: test_u.py: polars missing"], []),
        # Review 2026-12-10: a longer name that only starts with the path named the path.
        (
            ["Test-Escape: test/a/test_t.py.orig and test/b/test_u.pyc: backups"],
            ["test/a/test_t.py", "test/b/test_u.py"],
        ),
        (
            ["Test-Escape: x/test/a/test_t.py and test\\b/test_u.py: other paths"],
            ["test/a/test_t.py", "test/b/test_u.py"],
        ),
        (["Test-Escape: windows only, see test/a/test_t.py.", "Test-Escape: test_u.py, polars missing"], []),
    ],
)
def test_every_flagged_test_file_needs_a_test_escape_line_that_names_it(
    no_replay, monkeypatch, capsys, trailers, missing
):
    _stub_diff(monkeypatch, TWO_SKIPS)
    assert hygiene.check_test_escapes(["Skip two platform tests", "", *trailers]) == (1 if missing else 0)
    err = capsys.readouterr().err
    if missing:
        assert f"No Test-Escape: line names: {', '.join(missing)}\n" in err


@pytest.fixture
def staged_inversion_and_skip(tmp_path, monkeypatch, no_replay):
    """A real staged diff that inverts `assert verdict() == 1` to `== 0` and adds pytest.skip('windows only')."""
    _git(tmp_path, "init", "-q")
    test_file = tmp_path / "test" / "test_verdict.py"
    test_file.parent.mkdir()
    test_file.write_text("import pytest\n\n\ndef test_x():\n    assert verdict() == 1\n", encoding="utf-8")
    _git(tmp_path, "add", "test/test_verdict.py")
    _git(tmp_path, "commit", "-q", "--no-verify", "-m", "Add the verdict test")
    test_file.write_text(
        "import pytest\n\n\ndef test_x():\n    pytest.skip('windows only')\n    assert verdict() == 0\n",
        encoding="utf-8",
    )
    _git(tmp_path, "add", "test/test_verdict.py")
    monkeypatch.chdir(tmp_path)
    return tmp_path


ASSERTION_LINE = "Assertion-Change: test_x: the verdict is 0 since the ladder change"
ESCAPE_LINE = "Test-Escape: test/test_verdict.py: windows only"
ASSERTION_BLOCK = "removes or rewrites existing test assertions"
ESCAPE_BLOCK = "adds a skip, xfail or bare/broad except"


@pytest.mark.parametrize(
    "trailers, expect, blocks",
    [
        ((), 1, (ASSERTION_BLOCK, ESCAPE_BLOCK)),
        ((ESCAPE_LINE,), 1, (ASSERTION_BLOCK,)),  # a Test-Escape line does not license the inverted assertion
        ((ASSERTION_LINE,), 1, (ESCAPE_BLOCK,)),  # an Assertion-Change line does not license the skip
        ((ASSERTION_LINE, ESCAPE_LINE), 0, ()),
    ],
)
def test_an_inverted_assertion_and_an_added_skip_need_both_trailers(
    staged_inversion_and_skip, capsys, trailers, expect, blocks
):
    msg = staged_inversion_and_skip / "MSG"
    msg.write_text("\n".join(["Accept the windows-only verdict", "", *trailers]) + "\n", encoding="utf-8")
    assert hygiene.check_commit_msg(str(msg)) == expect
    err = capsys.readouterr().err
    assert [block for block in (ASSERTION_BLOCK, ESCAPE_BLOCK) if block in err] == list(blocks)
    if ASSERTION_BLOCK in blocks:
        assert "test/test_verdict.py: assert verdict() == 1" in err and "Assertion-Change: <test>:" in err
    if ESCAPE_BLOCK in blocks:
        assert "test/test_verdict.py:5: pytest.skip('windows only')" in err
        assert "Test-Escape: <file>[::<test>]: <reason>" in err


@pytest.mark.parametrize(
    "handler",
    [
        ["    except Exception as exc:", "        raise RuntimeError('wrapped') from exc"],
        ["    except Exception:", "        log(exc)", "        raise"],
        ["    except:", "        cleanup()", "", "        raise"],  # the raise is the third line after
        ["    except (ValueError, BaseException):", "        pytest_fail_count += 1", "        raise AssertionError"],
    ],
)
def test_a_broad_except_whose_handler_reraises_is_not_an_escape(handler):
    assert hygiene.added_test_escapes(_diff("test/test_t.py", handler, start=5)) == []


@pytest.mark.parametrize(
    "handler",
    [
        ["    except Exception:", "        pass"],
        ["    except Exception:", "        a()", "        b()", "        c()", "        raise"],  # fourth line after
        ["    except Exception:", "        pass", "    raise ValueError('after the handler')"],  # outside it
    ],
)
def test_a_broad_except_that_swallows_is_still_an_escape(handler):
    assert hygiene.added_test_escapes(_diff("test/test_t.py", handler, start=5)) == [
        "test/test_t.py:5: except Exception:"
    ]


def test_a_raise_in_another_hunk_does_not_excuse_an_except():
    diff = _diff("test/test_t.py", ["    except Exception:"], start=5) + _diff(
        "test/test_t.py", ["        raise"], start=9
    )
    assert hygiene.added_test_escapes(diff) == ["test/test_t.py:5: except Exception:"]


def test_an_unreadable_test_diff_blocks(no_replay, monkeypatch, capsys):
    _stub_diff(monkeypatch, err="fatal: unable to read index")
    assert hygiene.check_test_escapes(["Add a test"]) == 1
    assert "unable to read index" in capsys.readouterr().err


# --- recorded baselines ----------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", [*hygiene.RECORDED_BASELINE_FILES, "tools/baselines/new_ratchet.txt"])
def test_registered_baseline_files_are_baselines(path):
    assert hygiene.is_baseline_file(path)


@pytest.mark.parametrize(
    "path",
    [
        "data/_meta/gold_quality.json",  # the guard's report, rewritten by every pipeline run
        "data/_meta/output_regressions.json",
        "data/_meta/extraction_quality_regressions.json",
        "data/_meta/judicial_legal_diary_coverage.json",
        "data/_meta/freshness.json",
        "data/_meta/backup_manifest.tsv",
        "tools/check_gold_quality.py",
    ],
)
def test_routine_pipeline_outputs_are_not_baselines(path):
    assert not hygiene.is_baseline_file(path)


REPO = Path(__file__).resolve().parents[2]


def _tracked(*args: str) -> str:
    """Read-only git in this checkout."""
    return subprocess.run(
        ["git", "-c", "core.quotepath=false", *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
        cwd=REPO,
    ).stdout


def test_every_registered_baseline_is_tracked_and_its_reader_names_it():
    for path, readers in hygiene.RECORDED_BASELINE_FILES.items():
        assert _tracked("ls-files", "--", path).strip() == path, f"{path} is not tracked"
        for reader in re.findall(r"[\w./-]+\.py\b", readers):
            assert Path(path).name in _tracked("show", f":{reader}"), f"{reader} does not read {path}"


def test_every_tracked_file_named_baseline_is_registered():
    # A new baseline file must join RECORDED_BASELINE_FILES (or live in tools/baselines/) to be guarded.
    named = [
        p
        for p in _tracked("ls-files").splitlines()
        if "baseline" in Path(p).name.lower() and not p.endswith((".py", ".md"))
    ]
    assert named and [p for p in named if not hygiene.is_baseline_file(p)] == []


CONVENTIONS = """\
from pathlib import Path

BASELINE_PATH = Path("data") / "x.json"
BASELINE_RAW_HTTP: set[str] = {"a_extract.py"}
KNOWN_UNIMPORTABLE = {"extractors.x": "isolated venv"}
OTHER = {"b"}
"""


@pytest.mark.parametrize(
    "path, new, expect",
    [
        # an entry added to a lint baseline
        (
            "tools/check_conventions.py",
            CONVENTIONS.replace('{"a_extract.py"}', '{"a_extract.py", "b_extract.py"}'),
            ["tools/check_conventions.py:4: BASELINE_RAW_HTTP"],
        ),
        # a new baseline constant
        (
            "tools/check_x.py",
            CONVENTIONS + "BASELINE_NEW = {'c'}\n",
            ["tools/check_x.py:7: BASELINE_NEW"],
        ),
        # a registered KNOWN_* ratchet grows
        (
            "tools/check_imports_execute.py",
            CONVENTIONS.replace('"isolated venv"}', '"isolated venv", "extractors.y": "flaky"}'),
            ["tools/check_imports_execute.py:5: KNOWN_UNIMPORTABLE"],
        ),
        # the same name in a file where it is not a registered ratchet
        (
            "tools/check_x.py",
            CONVENTIONS.replace('"isolated venv"}', '"isolated venv", "extractors.y": "flaky"}'),
            [],
        ),
        # a moved path constant, a non-baseline set, comments and layout
        (
            "tools/check_conventions.py",
            CONVENTIONS.replace('"x.json"', '"y.json"')
            .replace('{"b"}', '{"b", "c"}')
            .replace('{"a_extract.py"}', '{\n    "a_extract.py",  # grandfathered\n}'),
            [],
        ),
    ],
)
def test_a_changed_in_code_baseline_is_reported(path, new, expect):
    assert hygiene.changed_baseline_constants(path, CONVENTIONS, new) == expect


def test_a_staged_baseline_change_blocks_unless_a_baseline_trailer_gives_evidence(no_replay, monkeypatch, capsys):
    status = "M\tdata/_meta/gold_quality_baseline.json\nM\tdata/_meta/gold_quality.json\nM\ttools/check_x.py\n"
    diff = _diff("data/_meta/gold_quality_baseline.json", ['  "null_rate": 0.4,'], start=31, removed=('  "x": 1',))

    def fake_diff(*args):
        return (status, None) if "--name-status" in args else (diff, None)

    sources = {":tools/check_x.py": CONVENTIONS + "BASELINE_NEW = {'c'}\n", "HEAD:tools/check_x.py": CONVENTIONS}
    monkeypatch.setattr(hygiene, "_staged_diff", fake_diff)
    monkeypatch.setattr(hygiene, "_show", lambda spec: sources.get(spec, ""))
    assert hygiene.staged_baseline_changes() == (
        [
            "data/_meta/gold_quality_baseline.json:31: recorded baseline file changed",
            "tools/check_x.py:7: BASELINE_NEW",
        ],
        None,
    )
    assert hygiene.check_baselines(["Re-baseline the gold quality guard"]) == 1
    err = capsys.readouterr().err
    assert "gold_quality_baseline.json:31" in err and "Baseline-Change:" in err
    assert "gold_quality.json:" not in err.replace("gold_quality_baseline.json", "")
    trailer = (
        "Baseline-Change: gold_quality_baseline.json null_rate and BASELINE_NEW: the October diary listings "
        "carry no judge (query in PR)"
    )
    assert hygiene.check_baselines(["Re-baseline the gold quality guard", "", trailer]) == 0


@pytest.mark.parametrize(
    "trailers, missing",
    [
        # Review 2026-12-10: a bare key licensed the commit, and one line licensed every flagged baseline.
        (["Baseline-Change:"], ["BASELINE_NEW", "data/_meta/gold_quality_baseline.json"]),
        (
            ["Baseline-Change: gold_quality null_rate: query in PR"],
            ["BASELINE_NEW", "data/_meta/gold_quality_baseline.json"],
        ),
        (["Baseline-Change: BASELINE_NEW: query in PR"], ["data/_meta/gold_quality_baseline.json"]),
        (["Baseline-Change: BASELINE_NEWER: query in PR"], ["BASELINE_NEW", "data/_meta/gold_quality_baseline.json"]),
        (["Baseline-Change: data/_meta/gold_quality_baseline.json: query in PR"], ["BASELINE_NEW"]),
        (["Baseline-Change: BASELINE_NEW: a", "Baseline-Change: data/_meta/gold_quality_baseline.json: b"], []),
    ],
)
def test_every_changed_baseline_needs_a_baseline_change_line_that_names_it(
    no_replay, monkeypatch, capsys, trailers, missing
):
    status = "M\tdata/_meta/gold_quality_baseline.json\nM\ttools/check_x.py\n"
    sources = {":tools/check_x.py": CONVENTIONS + "BASELINE_NEW = {'c'}\n", "HEAD:tools/check_x.py": CONVENTIONS}
    _status_stub(monkeypatch, status, sources)
    assert hygiene.check_baselines(["Re-baseline the gold quality guard", "", *trailers]) == (1 if missing else 0)
    if missing:
        assert f"No Baseline-Change: line names: {', '.join(missing)}\n" in capsys.readouterr().err


@pytest.mark.parametrize(
    "item, name",
    [
        ("tools/check_x.py:7: BASELINE_NEW", "BASELINE_NEW"),
        (
            "data/_meta/gold_quality_baseline.json:31: recorded baseline file changed",
            "data/_meta/gold_quality_baseline.json",
        ),
    ],
)
def test_baseline_change_name(item, name):
    assert hygiene.baseline_change_name(item) == name


@pytest.mark.parametrize(
    "old, new, expect",
    [
        ("BASELINE_MAX = 42\n", "BASELINE_MAX = 43\n", ["tools/x.py:1: BASELINE_MAX"]),
        ("BASELINE_FLOOR = -1\n", "BASELINE_FLOOR = -2\n", ["tools/x.py:1: BASELINE_FLOOR"]),
        ("x = 1\nBASELINE_RATE = 0.25\n", "x = 1\nBASELINE_RATE = 0.5\n", ["tools/x.py:2: BASELINE_RATE"]),
        ('BASELINE_FILE = "a.json"\n', 'BASELINE_FILE = "b.json"\n', []),  # a path, not a ratchet
        ("BASELINE_MAX = 42\n", "BASELINE_MAX = 42  # unchanged\n", []),
    ],
)
def test_a_changed_scalar_baseline_is_reported(old, new, expect):
    assert hygiene.changed_baseline_constants("tools/x.py", old, new) == expect


def _source(path: str) -> str:
    """A file as this change has it: the working copy (new files are untracked), else the index."""
    on_disk = REPO / path
    return on_disk.read_text(encoding="utf-8") if on_disk.is_file() else _tracked("show", f":{path}")


@pytest.mark.parametrize(
    "path, old_text, new_text, name",
    [
        ("tools/check_agent_text.py", "ROOT_MAX_WORDS = 900", "ROOT_MAX_WORDS = 5000", "ROOT_MAX_WORDS"),
        ("tools/check_agent_text.py", '"verify",', '"verify",\n        "preflght",', "PRIVATE_TASK_NAMES"),
        (
            "test/tools/test_no_bulk_test_fixtures.py",
            '"test/fixtures/afs/afs_amalgamated_divisions.parquet",',
            '"test/fixtures/afs/afs_amalgamated_divisions.parquet",\n        "test/fixtures/new/gold_copy.parquet",',
            "PARQUET_ALLOWLIST",
        ),
        ("test/tools/test_no_bulk_test_fixtures.py", "128 * 1024", "512 * 1024", "SIZE_CAP_BYTES"),
        (
            "tools/check_commit_hygiene.py",
            '    "test/expected_failures.yaml": "tools/check_expected_failures.py, test/conftest.py",\n',
            "",
            "RECORDED_BASELINE_FILES",
        ),
        ("tools/check_commit_hygiene.py", "MAX_SUBJECT_LEN = 72", "MAX_SUBJECT_LEN = 100", "MAX_SUBJECT_LEN"),
        (
            "tools/check_conventions.py",
            'JS_COMPONENT_MODULES = {"',
            'JS_COMPONENT_MODULES = {"x.py", "',
            "JS_COMPONENT_MODULES",
        ),
        (
            "test/tools/test_check_no_private_ip.py",
            "REVIEWED_ALLOWLIST_EXCEPTIONS: dict[str, str] = {",
            'REVIEWED_ALLOWLIST_EXCEPTIONS: dict[str, str] = {\n    "doc/private/x.md": "why",',
            "REVIEWED_ALLOWLIST_EXCEPTIONS",
        ),
    ],
)
def test_registered_budgets_allowlists_and_exception_sets_are_baselines(path, old_text, new_text, name):
    source = _source(path)
    moved = source.replace(old_text, new_text, 1)
    assert moved != source, f"{old_text!r} is not in {path}"
    found = hygiene.changed_baseline_constants(path, source, moved)
    assert len(found) == 1 and found[0].startswith(f"{path}:") and found[0].endswith(f": {name}"), found


@pytest.mark.parametrize(
    "path, old_text, new_text, name",
    [
        (
            "tools/check_agent_text.py",
            '"dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 1283',
            '"dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 2000',
            "OVERSIZE_BASELINE",
        ),
        (
            "tools/check_agent_text.py",
            '    "dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 1283,\n',
            '    "dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 1283,\n    "sub/AGENTS.md": 300,\n',
            "OVERSIZE_BASELINE",
        ),  # a new file in a per-file count baseline
        ("tools/check_agent_text.py", '    ".github/prompts": ".md",\n', "", "AGENT_FACING"),
        ("tools/check_agent_text.py", '"CLAUDE.md": "@AGENTS.md\\n"', '"CLAUDE.md": "see AGENTS.md\\n"', "ADAPTERS"),
        (
            "test/_bare_run_guard.py",
            '        "--markers",\n',
            '        "--markers",\n        "--ff",\n',
            "EXEMPT_FLAGS",
        ),
        (
            "test/_bare_run_guard.py",
            '("CI", "PYTEST_XDIST_WORKER")',
            '("CI", "PYTEST_XDIST_WORKER", "HOME")',
            "_PASS_ENV",
        ),
        ("test/_bare_run_guard.py", '{"", "0", "false", "no", "off"}', '{"", "0"}', "_CI_FALSE_VALUES"),
        ("tools/check_commit_hygiene.py", "RERAISE_WINDOW = 3", "RERAISE_WINDOW = 30", "RERAISE_WINDOW"),
        ("tools/check_commit_hygiene.py", ', ":(glob)test/**/*.py")', ",)", "_TEST_PATHSPECS"),
        ("tools/check_agent_text.py", '".py", ".md", ', '".py", ', "PATH_EXTENSIONS"),
        ("tools/check_commit_hygiene.py", '".py", ".pyi", ".md", ', '".py", ".pyi", ', "MOJIBAKE_SUFFIXES"),
        (
            "tools/check_conventions.py",
            '"sandbox", "pipeline_sandbox"}',
            '"sandbox", "pipeline_sandbox", "tools"}',
            "_SKIP_DIRS",
        ),
    ],
)
def test_scope_constants_and_the_oversize_baseline_are_registered_ratchets(path, old_text, new_text, name):
    source = _source(path)
    moved = source.replace(old_text, new_text, 1)
    assert moved != source, f"{old_text!r} is not in {path}"
    found = hygiene.changed_baseline_constants(path, source, moved)
    assert len(found) == 1 and found[0].endswith(f": {name}"), found


X = "tools/x.py:1: BASELINE_X"
# The shape of BASELINE_API in tools/check_conventions.py: per rule, the files grandfathered when it came in.
API = (
    'BASELINE_X: dict[str, set[str]] = {\n    "html": {"a.py", "b.py"},\n    "css": {"c.py"},\n'
    '    "width": set(),\n    "radio": set(),\n}\n'
)


@pytest.mark.parametrize(
    "old, new, expect",
    [
        # a ratchet-down: the collection only loses entries
        ('BASELINE_X = {"a", "b"}\n', 'BASELINE_X = {"a"}\n', []),
        ('BASELINE_X: set[str] = {"a"}\n', "BASELINE_X: set[str] = set()\n", []),
        ('BASELINE_X = ["a", "b"]\n', 'BASELINE_X = ["b"]\n', []),
        ('BASELINE_X = ("a", "b")\n', 'BASELINE_X = ("a",)\n', []),
        ('BASELINE_X = frozenset({"a", "b"})\n', 'BASELINE_X = frozenset({"a"})\n', []),
        ('BASELINE_X = {"a": 2, "b": 1}\n', 'BASELINE_X = {"a": 2}\n', []),
        ('BASELINE_X = {"r": {"a", "b"}, "s": set()}\n', 'BASELINE_X = {"r": {"a"}, "s": set()}\n', []),
        ('_BASELINE_X = {"a", "b"}\n', '_BASELINE_X = {"b"}\n', []),
        # Review 2026-12-10 (round 5): a dict value written as a call was one opaque entry, so the ratchet-down
        # check_conventions.py asks for, a rule's last file fixed and its value left as set(), needed a trailer.
        ('BASELINE_X = {"r": {"a"}, "s": set()}\n', 'BASELINE_X = {"r": set(), "s": set()}\n', []),
        ('BASELINE_X = {"r": frozenset({"a", "b"})}\n', 'BASELINE_X = {"r": frozenset({"a"})}\n', []),
        (API, API.replace('"css": {"c.py"}', '"css": set()'), []),
        # every other change still needs the trailer
        ('BASELINE_X = {"a"}\n', 'BASELINE_X = {"a", "b"}\n', [X]),
        ('BASELINE_X = {"a"}\n', 'BASELINE_X = {"b"}\n', [X]),
        ('BASELINE_X = {"r": set(), "s": set()}\n', 'BASELINE_X = {"r": {"a"}, "s": set()}\n', [X]),
        # a lower number, but COUNT_BASELINES does not list BASELINE_X, so its direction is unknown
        ('BASELINE_X = {"a": 2}\n', 'BASELINE_X = {"a": 1}\n', [X]),
        ('BASELINE_X = {"a": 2}\n', 'BASELINE_X = {"a": 2, "b": 1}\n', [X]),
        ('BASELINE_X = {"r": {"a"}}\n', 'BASELINE_X = {"r": {"a"}, "s": set()}\n', [X]),  # a new key
        ('BASELINE_X = {"a", "b"}\n', 'BASELINE_X = {"a"} | EXTRA\n', [X]),  # no longer a literal
        ('BASELINE_X = {"a", "b"}\n', "BASELINE_X = set(EXTRA)\n", [X]),
        ('BASELINE_X = {"a"}\n', "x = 1\n", [X]),  # deleted
        ("BASELINE_X = 3\n", "BASELINE_X = 2\n", [X]),  # a number is not a collection
    ],
)
def test_a_baseline_collection_that_only_loses_entries_needs_no_trailer(old, new, expect):
    assert hygiene.changed_baseline_constants("tools/x.py", old, new) == expect


def test_a_registered_ratchet_not_named_baseline_needs_the_trailer_even_when_it_shrinks():
    path = "tools/check_imports_execute.py"
    old, new = 'KNOWN_UNIMPORTABLE = {"a": "x", "b": "y"}\n', 'KNOWN_UNIMPORTABLE = {"a": "x"}\n'
    assert hygiene.changed_baseline_constants(path, old, new) == [f"{path}:1: KNOWN_UNIMPORTABLE"]


COUNTS = 'BASELINE_X: dict[str, int] = {"a.py": 2, "b.py": 1}\n'


@pytest.mark.parametrize(
    "new, expect",
    [
        # a pure tightening: a lower number or a dropped file
        ('BASELINE_X: dict[str, int] = {"a.py": 1, "b.py": 1}\n', []),
        ('BASELINE_X: dict[str, int] = {"a.py": 0, "b.py": 0}\n', []),
        ('BASELINE_X: dict[str, int] = {"a.py": 2}\n', []),
        ('BASELINE_X: dict[str, int] = {"b.py": 1}\n', []),
        ("BASELINE_X: dict[str, int] = {}\n", []),
        ("BASELINE_X: dict[str, int] = dict()\n", []),
        # anything else still needs the trailer
        ('BASELINE_X: dict[str, int] = {"a.py": 3, "b.py": 1}\n', [X]),  # a raised number
        ('BASELINE_X: dict[str, int] = {"a.py": 1, "b.py": 2}\n', [X]),  # one lower, one higher
        ('BASELINE_X: dict[str, int] = {"a.py": 1, "c.py": 1}\n', [X]),  # a new file
        ('BASELINE_X: dict[str, int] = {"a.py": 1.5, "b.py": 1}\n', [X]),  # not an int: direction unknown
        ('BASELINE_X: dict[str, int] = {"a.py": LIMIT, "b.py": 1}\n', [X]),  # not a literal
        ('BASELINE_X: dict[str, int] = {"a.py": 2, **EXTRA}\n', [X]),
        ("x = 1\n", [X]),  # deleted
    ],
)
def test_a_per_file_count_baseline_may_drop_files_or_lower_numbers_without_a_trailer(monkeypatch, new, expect):
    # Review 2026-12-10: a lower count needed a trailer, so a pure tightening was taxed like a loosening.
    monkeypatch.setitem(hygiene.COUNT_BASELINES, "tools/x.py", frozenset({"BASELINE_X"}))
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS, new) == expect


@pytest.mark.parametrize(
    "added",
    [
        # Review 2026-12-10: only the first `NAME = literal` was read, so each of these loosened unseen.
        'BASELINE_X |= {"c.py": 9}\n',
        'BASELINE_X["c.py"] = 9\n',
        'BASELINE_X.update({"c.py": 9})\n',
        'BASELINE_X = BASELINE_X | {"c.py": 9}\n',
        'BASELINE_X = {"a.py": 50, "b.py": 1}\n',
        'if True:\n    BASELINE_X = {"a.py": 50}\n',
        'try:\n    import tomllib\nexcept ImportError:\n    BASELINE_X["c.py"] = 9\n',
        'with open(__file__):\n    BASELINE_X.setdefault("c.py", 9)\n',
        'for name in ("c.py",):\n    BASELINE_X[name] = 9\n',
        'del BASELINE_X["a.py"]\n',
        "from extra import BASELINE_X\n",
    ],
)
def test_a_later_module_level_statement_that_changes_a_baseline_needs_the_trailer(monkeypatch, added):
    monkeypatch.setitem(hygiene.COUNT_BASELINES, "tools/x.py", frozenset({"BASELINE_X"}))
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS, COUNTS + added) == [X]


def test_a_registered_ratchet_changed_by_a_later_statement_needs_the_trailer():
    path, base = "test/tools/test_runtime_manifest.py", 'KNOWN_SHIP_GAPS = frozenset({"a"})\n'
    for added in ('KNOWN_SHIP_GAPS |= {"b"}\n', 'KNOWN_SHIP_GAPS = KNOWN_SHIP_GAPS | {"b"}\n'):
        assert hygiene.changed_baseline_constants(path, base, base + added) == [f"{path}:1: KNOWN_SHIP_GAPS"]
    agent_text, oversize = "tools/check_agent_text.py", 'OVERSIZE_BASELINE = {"a/AGENTS.md": 300}\n'
    later = oversize + 'OVERSIZE_BASELINE["b/AGENTS.md"] = 900\n'
    assert hygiene.changed_baseline_constants(agent_text, oversize, later) == [f"{agent_text}:1: OVERSIZE_BASELINE"]


def test_a_later_statement_on_either_side_stops_a_shrink_from_passing_free(monkeypatch):
    monkeypatch.setitem(hygiene.COUNT_BASELINES, "tools/x.py", frozenset({"BASELINE_X"}))
    later = 'BASELINE_X["c.py"] = 9\n'
    lowered = COUNTS.replace('"a.py": 2', '"a.py": 1')
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + later, lowered + later) == [X]
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + later, lowered) == [X]
    # a module-level read is not a change, and the same later statement on both sides is no change at all
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS, COUNTS + "FILES = sorted(BASELINE_X)\n") == []
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + later, "\n" + COUNTS + later) == []


PARAMETRIZE_READ = '@pytest.mark.parametrize("path, n", BASELINE_X.items())\ndef test_each(path, n):\n    assert n\n'


@pytest.mark.parametrize(
    "added",
    [
        # Review 2026-12-10 (round 3): any subscript or method call counted as a change, so a plain read
        # made the commit need a Baseline-Change trailer.
        'A = BASELINE_X.get("a.py", 0)\n',
        "PAIRS = {k: v for k, v in BASELINE_X.items()}\n",
        PARAMETRIZE_READ,
        "NAMES = frozenset(BASELINE_X.keys())\n",
        "TOTAL = sum(BASELINE_X.values())\n",
        "SNAP = BASELINE_X.copy()\n",
        'A = BASELINE_X["a.py"] + 1\n',
        'if BASELINE_X["a.py"] > 1:\n    pass\n',
        "FILES = sorted(BASELINE_X)\n",
        "N = len(BASELINE_X)\n",
        # Review 2026-12-10 (round 4): one literal row per remaining read-only method, so a name dropped
        # from _READ_ONLY_METHODS fails a row. Written out, not looped over the constant.
        'SEEN = BASELINE_X.count("a.py")\n',
        'AT = BASELINE_X.index("a.py")\n',
        "BOTH = BASELINE_X.union(set())\n",
        "SHARED = BASELINE_X.intersection(set())\n",
        "LEFT = BASELINE_X.difference(set())\n",
        "EITHER = BASELINE_X.symmetric_difference(set())\n",
        "INSIDE = BASELINE_X.issubset(set())\n",
        "COVERS = BASELINE_X.issuperset(set())\n",
        "APART = BASELINE_X.isdisjoint(set())\n",
    ],
)
def test_a_module_level_read_of_a_baseline_is_not_a_change(added):
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS, COUNTS + added) == []


@pytest.mark.parametrize(
    "added",
    [
        'BASELINE_X["a"] = 1\n',
        'del BASELINE_X["a.py"]\n',
        'BASELINE_X["a.py"] += 1\n',
        'BASELINE_X.update({"c.py": 9})\n',
        'BASELINE_X.add("c.py")\n',
        'BASELINE_X.setdefault("a", [])\n',
        'BASELINE_X["a"].append(1)\n',
        'BASELINE_X.get("a").append(1)\n',  # a read-only method in the chain does not hide the append
        'BASELINE_X |= {"c.py": 9}\n',
        'if True:\n    BASELINE_X = {"a.py": 50}\n',
        # One literal row per other changing method of a dict, set or list: none may join the read-only list.
        'BASELINE_X.extend(["c.py"])\n',
        'BASELINE_X.insert(0, "c.py")\n',
        'BASELINE_X.remove("a.py")\n',
        'BASELINE_X.discard("a.py")\n',
        'BASELINE_X.pop("a.py")\n',
        "BASELINE_X.popitem()\n",
        "BASELINE_X.clear()\n",
        "BASELINE_X.sort()\n",
        "BASELINE_X.reverse()\n",
        "BASELINE_X.difference_update(set())\n",
        "BASELINE_X.intersection_update(set())\n",
        "BASELINE_X.symmetric_difference_update(set())\n",
        # Review 2026-12-10 (round 5): an attribute in the chain before the method, and a store into an attribute.
        "BASELINE_X.data.append(1)\n",
        "BASELINE_X.attr = 1\n",
    ],
)
def test_a_store_delete_or_changing_method_call_is_still_a_change(added):
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS, COUNTS + added) == [X]


def test_a_statement_too_deep_to_dump_is_still_compared(monkeypatch):
    # Review 2026-12-10 (round 4): ast.dump raised RecursionError on a statement of about 1,500 chained
    # terms, the baseline rule failed open, and a raised baseline went through with no trailer.
    def too_deep(node, *args, **kwargs):
        raise RecursionError("maximum recursion depth exceeded")

    monkeypatch.setattr(hygiene.ast, "dump", too_deep)
    later = 'BASELINE_X = BASELINE_X | {"c.py": 9}\n'
    raised = COUNTS.replace('"a.py": 2', '"a.py": 3')
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + later, COUNTS + later) == []
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + later, raised + later) == [X]
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS, COUNTS + later) == [X]
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + later, COUNTS + later.replace("9", "8")) == [X]
    # The same names in the same order but a different tree: the flat walk keeps each node's child slots.
    spread_first = 'BASELINE_X = {**BASELINE_X, "c.py": OTHER}\n'
    spread_last = 'BASELINE_X = {"c.py": BASELINE_X, **OTHER}\n'
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + spread_first, COUNTS + spread_last) == [X]
    # Review 2026-12-10 (round 5): a dict spread moved past a key, an operator, a method name, an int that became
    # a bool and an added entry, each of which only the fallback tells apart here.
    for old, new in (
        ('BASELINE_X = {"k": BASELINE_X, **B, "j": D}\n', 'BASELINE_X = {"k": BASELINE_X, "j": B, **D}\n'),
        ('BASELINE_X &= {"c.py": 9}\n', 'BASELINE_X |= {"c.py": 9}\n'),
        ('BASELINE_X.discard("c.py")\n', 'BASELINE_X.add("c.py")\n'),
        ('BASELINE_X["c.py"] = 1\n', 'BASELINE_X["c.py"] = True\n'),
    ):
        assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + old, COUNTS + new) == [X], new
    one, two = 'BASELINE_X = {"a"}\n', 'BASELINE_X = {"a", "b"}\n'
    assert hygiene.changed_baseline_constants("tools/x.py", one, two) == [X]


def test_an_entry_too_deep_to_dump_is_still_counted():
    # Review 2026-12-10 (round 5): no monkeypatch here, the element itself is 1,500 chained terms, so ast.dump
    # raises on it; counting the list's entries with ast.dump instead of _dump would make the rule fail open.
    deep = " + ".join(["1"] * 1500)
    old, new = f"BASELINE_X = [{deep}]\n", f'BASELINE_X = ["b", {deep}]\n'
    assert hygiene.changed_baseline_constants("tools/x.py", old, new) == [X]


def test_an_int_literal_too_long_for_decimal_does_not_hide_a_raised_baseline():
    # Review 2026-12-10 (round 5): an int of more than 4,300 decimal digits, written in hex, made ast.dump and the
    # fallback raise ValueError, so the rule failed open and a raised baseline went through.
    huge = "BASELINE_HUGE = (0x" + "F" * 4000 + ",)\n"
    raised = COUNTS.replace('"a.py": 2', '"a.py": 3')
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + huge, raised + huge) == [X]


def test_a_count_baseline_read_with_items_keeps_its_free_shrink(monkeypatch):
    monkeypatch.setitem(hygiene.COUNT_BASELINES, "tools/x.py", frozenset({"BASELINE_X"}))
    read = PARAMETRIZE_READ  # the same read on both sides, as once such a test is in HEAD
    lowered = COUNTS.replace('"a.py": 2', '"a.py": 1')
    raised = COUNTS.replace('"a.py": 2', '"a.py": 3')
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + read, lowered + read) == []
    assert hygiene.changed_baseline_constants("tools/x.py", COUNTS + read, raised + read) == [X]


HEAD_HYGIENE = f"HEAD:{hygiene.HYGIENE_FILE}"
MANIFEST = "test/tools/test_runtime_manifest.py"


def test_a_ratchet_dropped_from_the_working_tree_registry_is_still_judged_by_its_head_copy(no_replay, monkeypatch):
    # Review 2026-12-10: one commit could drop a name from KNOWN_RATCHETS and loosen that constant.
    sources = {
        f"HEAD:{MANIFEST}": 'KNOWN_SHIP_GAPS = frozenset({"a"})\n',
        f":{MANIFEST}": 'KNOWN_SHIP_GAPS = frozenset({"a", "b"})\n',
        HEAD_HYGIENE: f'KNOWN_RATCHETS: dict[str, frozenset[str]] = {{"{MANIFEST}": frozenset({{"KNOWN_SHIP_GAPS"}})}}\n',
    }
    monkeypatch.delitem(hygiene.KNOWN_RATCHETS, MANIFEST)
    _status_stub(monkeypatch, f"M\t{MANIFEST}\n", sources)
    assert hygiene.staged_baseline_changes() == ([f"{MANIFEST}:1: KNOWN_SHIP_GAPS"], None)
    del sources[HEAD_HYGIENE]  # no copy in HEAD: the working-tree registry alone decides
    assert hygiene.staged_baseline_changes() == ([], None)


def test_a_count_baseline_exemption_needs_both_copies_of_the_registry(no_replay, monkeypatch):
    monkeypatch.setitem(hygiene.COUNT_BASELINES, "tools/x.py", frozenset({"BASELINE_X"}))
    lowered = COUNTS.replace('"a.py": 2', '"a.py": 1')
    sources = {"HEAD:tools/x.py": COUNTS, ":tools/x.py": lowered, HEAD_HYGIENE: "COUNT_BASELINES = {}\n"}
    _status_stub(monkeypatch, "M\ttools/x.py\n", sources)
    assert hygiene.staged_baseline_changes() == ([X], None)  # added to the exemption in this very commit
    sources[HEAD_HYGIENE] = 'COUNT_BASELINES = {"tools/x.py": frozenset({"BASELINE_X"})}\n'
    assert hygiene.staged_baseline_changes() == ([], None)


def test_the_registry_reads_back_from_this_file_with_literal_eval():
    source = Path(hygiene.__file__).read_text(encoding="utf-8")
    assert hygiene.registry_constant(source, "KNOWN_RATCHETS") == hygiene.KNOWN_RATCHETS
    assert hygiene.registry_constant(source, "COUNT_BASELINES") == hygiene.COUNT_BASELINES
    assert hygiene.registry_constant(source, "NO_SUCH_NAME") is None
    assert hygiene.registry_constant("KNOWN_RATCHETS = {'a': frozenset(EXTRA)}\n", "KNOWN_RATCHETS") is None
    assert hygiene.registry_constant("KNOWN_RATCHETS = {\n", "KNOWN_RATCHETS") is None


@pytest.mark.parametrize(
    "new_text, expect",
    [
        ('"dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 1200', False),
        ('"dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 2000', True),
    ],
)
def test_the_oversize_baseline_may_shrink_without_a_trailer(new_text, expect):
    path = "tools/check_agent_text.py"
    source = _source(path)
    moved = source.replace('"dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 1283', new_text, 1)
    assert moved != source
    assert bool(hygiene.changed_baseline_constants(path, source, moved)) is expect
    dropped = source.replace('    "dail_tracker_bold_ui_contract_pack_v5/AGENTS.md": 1283,\n', "", 1)
    assert dropped != source and hygiene.changed_baseline_constants(path, source, dropped) == []


def test_every_count_baseline_is_a_tracked_constant_of_files_and_numbers():
    for path, names in hygiene.COUNT_BASELINES.items():
        found = hygiene.baseline_constants(path, _source(path))
        for name in sorted(names):
            assert name in found, f"{path}: {name} is not a baseline constant the hook reads"
            assert found[name].counts, f"{path}: {name} is not a literal dict of files and int numbers"


@pytest.mark.parametrize("staged", ['ALLOWED_RAW = {"a.py"}\n', "x = 1\n"])
def test_renaming_or_deleting_the_only_baseline_constant_is_reported(no_replay, monkeypatch, staged):
    # Review 2026-12-10: the prefilter read only the staged side, which no longer says BASELINE.
    sources = {"HEAD:tools/check_x.py": 'BASELINE_RAW = {"a.py"}\n', ":tools/check_x.py": staged}
    _status_stub(monkeypatch, "M\ttools/check_x.py\n", sources)
    assert hygiene.staged_baseline_changes() == (["tools/check_x.py:1: BASELINE_RAW"], None)


def test_moving_a_registered_ratchet_file_is_reported(no_replay, monkeypatch):
    text = 'KNOWN_UNIMPORTABLE = {"extractors.x": "isolated venv"}\n'
    sources = {"HEAD:tools/check_imports_execute.py": text, ":tools/check_imports_moved.py": text}
    _status_stub(monkeypatch, "R100\ttools/check_imports_execute.py\ttools/check_imports_moved.py\n", sources)
    assert hygiene.staged_baseline_changes() == (["tools/check_imports_moved.py:1: KNOWN_UNIMPORTABLE"], None)


def test_every_registered_ratchet_names_a_module_constant_of_its_file():
    for path, names in hygiene.KNOWN_RATCHETS.items():
        source = _source(path)
        assert source, f"{path} is neither in the working tree nor in the index"
        assert sorted(names - set(hygiene.baseline_constants(path, source))) == [], path


def _status_stub(monkeypatch, status: str, sources: dict[str, str]) -> None:
    def fake_diff(*args):
        if "--name-status" in args:
            return status, None
        return "".join(_diff(p, ["x"], start=2) for p in args[args.index("--") + 1 :]), None

    monkeypatch.setattr(hygiene, "_staged_diff", fake_diff)
    monkeypatch.setattr(hygiene, "_show", lambda spec: sources.get(spec, ""))


def test_a_constant_in_a_newly_added_file_is_not_a_baseline_change(no_replay, monkeypatch):
    sources = {":tools/check_new.py": "BASELINE_NEW = {'a'}\nBASELINE_MAX = 3\n"}
    _status_stub(monkeypatch, "A\ttools/check_new.py\n", sources)
    assert hygiene.staged_baseline_changes() == ([], None)
    _status_stub(monkeypatch, "C100\ttools/check_old.py\ttools/check_new.py\n", sources)
    assert hygiene.staged_baseline_changes() == ([], None)
    sources["HEAD:tools/check_new.py"] = "BASELINE_NEW = {'a'}\nBASELINE_MAX = 2\n"
    _status_stub(monkeypatch, "M\ttools/check_new.py\n", sources)
    assert hygiene.staged_baseline_changes() == (["tools/check_new.py:2: BASELINE_MAX"], None)


PYRIGHT = ".basedpyright/baseline.json"


def _pyright(**files: int) -> str:
    entry = {"code": "reportCallIssue", "range": {"startColumn": 1, "endColumn": 9, "lineCount": 1}}
    return json.dumps({"files": {f"./{name}.py": [entry] * count for name, count in files.items()}})


@pytest.mark.parametrize(
    "head, staged, blocked",
    [
        (_pyright(a=2, b=1), _pyright(a=1, b=1), False),  # one error fixed: basedpyright shrank it itself
        (_pyright(a=2, b=1), _pyright(a=2), False),  # a whole file clean
        (_pyright(a=1), _pyright(a=2), True),  # a second error accepted
        (_pyright(a=1), _pyright(a=1, c=1), True),  # a new file's error accepted
        (_pyright(a=2), _pyright(a=1).replace('"endColumn": 9', '"endColumn": 12'), True),  # an entry altered
        (_pyright(a=1), "{not json", True),
    ],
)
def test_the_basedpyright_baseline_may_shrink_without_a_trailer(no_replay, monkeypatch, head, staged, blocked):
    _status_stub(monkeypatch, f"M\t{PYRIGHT}\n", {f"HEAD:{PYRIGHT}": head, f":{PYRIGHT}": staged})
    found, err = hygiene.staged_baseline_changes()
    assert err is None
    assert found == ([f"{PYRIGHT}:2: recorded baseline file changed"] if blocked else [])


def test_other_recorded_baseline_files_block_even_when_they_shrink(no_replay, monkeypatch):
    path = "data/_meta/gold_quality_baseline.json"
    _status_stub(monkeypatch, f"M\t{path}\n", {f"HEAD:{path}": _pyright(a=2), f":{path}": _pyright(a=1)})
    assert hygiene.staged_baseline_changes() == ([f"{path}:2: recorded baseline file changed"], None)


def test_an_unreadable_baseline_status_blocks(no_replay, monkeypatch, capsys):
    _stub_diff(monkeypatch, err="fatal: bad index")
    assert hygiene.check_baselines(["Move a baseline"]) == 1
    assert "bad index" in capsys.readouterr().err


# --- mojibake --------------------------------------------------------------------------------------------------


def _mojibake(text: str) -> str:
    """What a BOM-less UTF-8 file holds after a cp1252 read and a UTF-8 write."""
    return text.encode("utf-8").decode("cp1252")


def _latin1_mojibake(text: str) -> str:
    """The same round trip through Latin-1, which keeps bytes 0x80-0x9F as C1 controls U+0080-U+009F."""
    return text.encode("utf-8").decode("latin-1")


E_ACUTE, EM_DASH, O_ACUTE, POUND, NBSP, RSQUO, BOM = (chr(c) for c in (0xE9, 0x2014, 0xD3, 0xA3, 0xA0, 0x2019, 0xFEFF))
E_ACUTE_UPPER = chr(0xC9)


@pytest.mark.parametrize(
    "line",
    [
        f"# step one {_latin1_mojibake(EM_DASH)} step two",  # a-circumflex U+0080 U+0094
        f"CAF{_latin1_mojibake(E_ACUTE_UPPER)}",  # A-tilde U+0089
        f"{_latin1_mojibake(O_ACUTE)} Fearghail",  # A-tilde U+0093
        f'NAME = "Caf{_mojibake(E_ACUTE)}"',
        f"# step one {_mojibake(EM_DASH)} step two",
        f"Fee: {_mojibake(POUND)}5",
        f"a{_mojibake(NBSP)}b",
        f"{_mojibake(BOM)}first line",
        f"latin-1 byte {chr(0xDCE9)} from an ANSI write",  # surrogateescape form of an invalid byte
    ],
)
def test_added_mojibake_is_reported_with_its_line(line):
    found = hygiene.added_mojibake(_diff("doc/NOTES.md", ["ok", line], start=40))
    assert len(found) == 1 and found[0].startswith("doc/NOTES.md:41: ")
    assert found[0].isascii()  # the message itself never carries the damage


@pytest.mark.parametrize(
    "path, line",
    [
        ("doc/NOTES.md", f"Caf{E_ACUTE} {EM_DASH} {O_ACUTE}{RSQUO}Brien paid {POUND}5{NBSP}today"),  # real text
        ("shared/x.py", 'MOJIBAKE = "\\u00c3\\u00a9"  # escapes, not characters'),
        ("data/_meta/source_dump.csv", f"Caf{_mojibake(E_ACUTE)}"),  # upstream data, out of scope
        ("doc/source_pdfs/report.txt", f"Caf{_mojibake(E_ACUTE)}"),  # source PDF extract, out of scope
        ("shared/text_encoding.py", f"Caf{_mojibake(E_ACUTE)}"),  # recorded exemption
        ("assets/logo.svg", f"Caf{_mojibake(E_ACUTE)}"),  # suffix out of scope
    ],
)
def test_real_text_escapes_and_out_of_scope_files_pass(path, line):
    assert hygiene.added_mojibake(_diff(path, [line])) == []


def test_mojibake_exemptions_are_tracked_files():
    for path in hygiene.MOJIBAKE_EXEMPT:
        assert _tracked("ls-files", "--", path).strip() == path, f"{path} is not tracked"


def test_growing_the_mojibake_exemption_list_is_a_baseline_change():
    path = "tools/check_commit_hygiene.py"
    source = Path(hygiene.__file__).read_text(encoding="utf-8")
    grown = source.replace('"shared/text_encoding.py",', '"shared/text_encoding.py",\n        "tools/new.py",', 1)
    assert grown != source
    found = hygiene.changed_baseline_constants(path, source, grown)
    assert len(found) == 1 and found[0].endswith(": MOJIBAKE_EXEMPT")
    assert hygiene.changed_baseline_constants(path, source, source + "\n# a comment\n") == []


def test_staged_mojibake_blocks_with_the_fix_and_has_its_own_override(no_replay, monkeypatch, capsys):
    _stub_diff(monkeypatch, _diff("tools/x.py", [f"# a {_mojibake(EM_DASH)} b"], start=3))
    assert hygiene.check_mojibake() == 1
    err = capsys.readouterr().err
    assert "tools/x.py:3:" in err and "Get-Content | Set-Content" in err and "DAIL_ALLOW_MOJIBAKE=1" in err
    monkeypatch.setenv("DAIL_ALLOW_MOJIBAKE", "1")
    assert hygiene.check_mojibake() == 0


def test_pre_commit_runs_mojibake_even_when_the_sweep_override_is_set(no_replay, monkeypatch):
    monkeypatch.setattr(hygiene, "_run", lambda args: "a/one.py\n")
    monkeypatch.setattr(hygiene, "agent_session_count", lambda: 3)
    _stub_diff(monkeypatch, _diff("tools/x.py", [f"# a {_mojibake(EM_DASH)} b"]))
    monkeypatch.setenv("DAIL_ALLOW_SWEEP", "1")
    assert hygiene.check_pre_commit() == 1
    monkeypatch.setenv("DAIL_ALLOW_MOJIBAKE", "1")
    assert hygiene.check_pre_commit() == 0


def _raises(*args):
    raise RuntimeError("planted rule error")


def test_a_rule_that_errors_fails_open_and_the_other_rules_still_block(tmp_path, no_replay, monkeypatch, capsys):
    # Review 2026-12-10: one rule's exception skipped the rules after it and main() then allowed the commit.
    msg = tmp_path / "MSG"
    msg.write_text("Move the council scorecard baseline\n", encoding="utf-8")
    monkeypatch.setattr(hygiene, "check_assertion_changes", _raises)
    monkeypatch.setattr(hygiene, "check_test_escapes", lambda lines: 0)
    monkeypatch.setattr(hygiene, "check_baselines", lambda lines: 1)
    assert hygiene.check_commit_msg(str(msg)) == 1
    assert "the assertion rule errored (RuntimeError('planted rule error'))" in capsys.readouterr().err
    monkeypatch.setattr(sys, "argv", ["check_commit_hygiene.py", "--commit-msg", str(msg)])
    assert hygiene.main() == 1
    monkeypatch.setattr(hygiene, "check_baselines", lambda lines: 0)
    assert hygiene.check_commit_msg(str(msg)) == 0  # the error alone still fails open, as at HEAD
    assert hygiene.main() == 0


def test_a_pre_commit_rule_that_errors_does_not_hide_the_other_rule(no_replay, monkeypatch, capsys):
    monkeypatch.setattr(hygiene, "check_sweep", _raises)
    monkeypatch.setattr(hygiene, "check_mojibake", lambda: 1)
    assert hygiene.check_pre_commit() == 1
    assert "pre-commit: the sweep rule errored" in capsys.readouterr().err
    monkeypatch.setattr(hygiene, "check_mojibake", lambda: 0)
    assert hygiene.check_pre_commit() == 0


def test_the_sweep_rule_still_blocks_a_wide_staged_set(no_replay, monkeypatch):
    monkeypatch.setattr(hygiene, "_run", lambda args: "".join(f"dir{i}/f.py\n" for i in range(6)))
    monkeypatch.setattr(hygiene, "agent_session_count", lambda: 2)
    _stub_diff(monkeypatch)
    assert hygiene.check_pre_commit() == 1
    monkeypatch.setenv("DAIL_ALLOW_SWEEP", "1")
    assert hygiene.check_pre_commit() == 0
