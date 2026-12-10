"""The bare-run guard: a pytest run that names no test path, or only the whole suite, stops before collection
with exit code 4."""

from __future__ import annotations

import ast
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import tools.dev as dev
from test._bare_run_guard import FULL_SUITE_ENV, MESSAGE, bare_run_refusal, expand_argfiles, positional_args

TEST_ROOT = Path(__file__).resolve().parents[1]
GUARD = TEST_ROOT / "_bare_run_guard.py"
CONFTEST = TEST_ROOT / "conftest.py"
GUARD_ENV = ("CI", FULL_SUITE_ENV, "PYTEST_ADDOPTS", "PYTEST_XDIST_WORKER")

REFUSED = [
    [],
    ["-q"],
    ["-p", "no:cacheprovider"],
    ["--cov", "--cov-report=term", "--cov-fail-under=38"],
    # An empty or blank argument: pytest reads "" as the current folder (`pytest "$FILES"`, variable empty).
    [""],
    ["  "],
    ["-q", "", "-x"],
    ["-q", "-m", ""],
    ["-k", " ", "-x"],
    ["-m"],
    ["--maxfail", "1", "--tb", "short"],
    ["--pyargs"],
    ["--testmon-env", "x"],
    ["--typeguard-packages", "test/tools/test_dev.py"],  # the value of a typeguard option, not a path
    # --cov takes the path as its source, so pytest itself runs the whole suite here.
    ["--cov", "test/tools/test_dev.py"],
    # A marker or keyword expression with no path still imports every test module before it filters.
    ["-q", "-m", "not slow"],
    ["-m", "sql", "--maxfail", "1", "--tb", "short"],
    ["-k", "votes", "-x"],
    ["-m=sql"],
    ["-msql"],
    # Each of these can run every test.
    ["--ff"],
    ["--failed-first"],
    ["--testmon"],
    ["--testmon", "-q"],
    # --lf alone runs everything when no failure is recorded, and with --lfnf none it still imports every
    # test module before it deselects them (review 2026-12-10: the exemption imported the whole tree).
    ["--lf"],
    ["--last-failed", "-q"],
    ["--lf", "--lfnf", "all"],
    ["--lf", "--lfnf", "none", "--lfnf", "all"],
    ["--lfnf", "none"],
    ["--last-failed-no-failures=none"],
    ["--lf", "--lfnf", "none"],
    ["--lf", "--lfnf=none", "-q"],
    ["--last-failed", "--last-failed-no-failures", "none"],
    ["--last-failed-no-failures=none", "--last-failed"],
    # Collect-only and fixture listings import every test module, which is the costly step.
    ["--collect-only", "-q"],
    ["--co"],
    ["--co", "-q"],
    ["--collectonly", "-m", "sql"],
    ["--fixtures"],
    ["--fixtures-per-test"],
    ["--funcargs"],
    # A short-flag cluster whose last letter takes a value takes the next argument (review 2026-12-10).
    ["-qm", "not slow"],
    ["-qk", "votes"],
    ["-xm", "slow"],
    ["-vk", "name"],
    ["-qkvotes"],
    ["-pno:cacheprovider"],
    # A positional that names the whole suite: the rootdir, a testpaths entry, or a folder above one.
    ["test"],
    ["test/"],
    ["test::test_x"],
    ["."],
    ["./"],
    [".."],
    ["-m", "not slow", "test"],
    ["-m", "not slow", "."],
    ["test/tools/test_dev.py", "test"],
    ["--pyargs", "test"],
    ["--", ""],
]
ALLOWED = [
    ["test/tools/test_dev.py"],
    ["test/tools/test_dev.py::test_check_expands_to_each_fast_gate"],
    ["test/tools/test_dev.py::test_check_expands_to_each_fast_gate", "-k", "name"],
    ["-q", "-p", "no:cacheprovider", "test/tools"],
    ["-x", "-q", "test/tools/test_dev.py"],
    ["-q", "", "test/tools/test_dev.py"],
    ["-mslow", "test/tools/test_dev.py"],
    ["-msql", "test/sql_views"],
    ["-m=sql", "test/sql_views"],
    ["-k", "votes", "-x", "test/tools"],
    ["-qk", "votes", "test/tools"],
    ["-pno:cacheprovider", "test/tools"],
    ["--ff", "test/tools"],
    ["--lf", "test/tools"],
    ["--testmon", "test/tools/test_dev.py"],
    ["--cov=tools", "test/tools/test_dev.py"],
    ["--pyargs", "test.tools.test_dev"],
    ["--pyargs", "test.tools"],
    ["--co", "test/tools/test_dev.py"],
    ["--fixtures", "test/tools/test_dev.py"],
    ["--", "test/tools/test_dev.py"],
    ["-h"],
    ["--help"],
    ["-V"],
    ["--version"],
    ["--markers"],
    ["--cache-show"],
    ["--cache-show=*"],
]


REPO = TEST_ROOT.parent
IN_REPO = {"rootdir": REPO, "testpaths": ("test",), "cwd": REPO}


@pytest.mark.parametrize("args", REFUSED)
def test_a_run_without_a_test_path_is_refused(args):
    assert bare_run_refusal(args, {}, **IN_REPO) == MESSAGE


@pytest.mark.parametrize("args", ALLOWED)
def test_a_path_a_node_id_or_an_exempt_flag_lets_the_run_through(args):
    assert bare_run_refusal(args, {}, **IN_REPO) is None


@pytest.mark.parametrize(
    ("env", "refused"),
    [
        ({FULL_SUITE_ENV: "1"}, False),
        ({FULL_SUITE_ENV: "0"}, True),
        ({"CI": "true"}, False),
        ({"CI": "1"}, False),
        ({"CI": "yes"}, False),
        ({"CI": ""}, True),
        # Review 2026-12-10: any non-empty CI let a bare run through, CI=false included.
        ({"CI": "false"}, True),
        ({"CI": "FALSE"}, True),
        ({"CI": "0"}, True),
        ({"CI": " off "}, True),
        ({"CI": "no"}, True),
        ({"PYTEST_XDIST_WORKER": "gw0"}, False),
        ({"PYTEST_ADDOPTS": "test/tools/test_dev.py"}, False),
        ({"PYTEST_ADDOPTS": "--lf --lfnf none"}, True),
        ({"PYTEST_ADDOPTS": "--co"}, True),
        ({"PYTEST_ADDOPTS": "test"}, True),
        ({"PYTEST_ADDOPTS": "-qk votes"}, True),
        ({"PYTEST_ADDOPTS": "-q -m 'not slow'"}, True),
        ({"PYTEST_ADDOPTS": "-q -x --tb short"}, True),
    ],
)
def test_the_environment_can_let_a_bare_run_through(env, refused):
    assert (bare_run_refusal(["-q"], env, **IN_REPO) == MESSAGE) is refused


def test_option_values_are_not_read_as_paths():
    args = ["-m", "not slow", "-p", "no:x", "--deselect", "a.py::t", "--cov", "-q", "test/b.py"]
    assert positional_args(args) == ["test/b.py"]
    assert positional_args(["", " ", "\t", "test/b.py", ""]) == ["test/b.py"]
    assert positional_args(["--typeguard-forward-ref-policy", "ERROR", "test/b.py"]) == ["test/b.py"]
    # A cluster: the first letter that takes a value takes the rest, or the next argument when it is last.
    assert positional_args(["-qk", "votes", "test/b.py"]) == ["test/b.py"]
    assert positional_args(["-xvm", "not slow", "-qkvotes", "test/b.py"]) == ["test/b.py"]
    assert positional_args(["-pno:x", "-qx", "test/b.py"]) == ["test/b.py"]
    assert positional_args(["--", "-q", "", "test/b.py"]) == ["-q", "test/b.py"]


def test_an_argfile_is_read_as_its_lines(tmp_path):
    # Review 2026-12-10: pytest 9 reads `@file` as its lines, and `pytest @empty.txt` ran the whole tree.
    (tmp_path / "test" / "tools").mkdir(parents=True)
    files = {
        "empty.txt": "",
        "flags.txt": "-q\n-x\n",
        "paths.txt": "-q\ntest/tools/test_dev.py\n",
        "nested.txt": "@paths.txt\n",
        "suite.txt": "test\n",
        "loop.txt": "@loop.txt\n",
    }
    for name, text in files.items():
        (tmp_path / name).write_text(text, encoding="utf-8")
    here = {"rootdir": tmp_path, "testpaths": ("test",), "cwd": tmp_path}
    for refused in (["@empty.txt"], ["@flags.txt"], ["@suite.txt"], ["@missing.txt"], ["@loop.txt"], ["@"]):
        assert bare_run_refusal(refused, {}, **here) == MESSAGE, refused
    for allowed in (["@paths.txt"], ["@nested.txt", "-q"], ["@empty.txt", "test/tools"]):
        assert bare_run_refusal(allowed, {}, **here) is None, allowed
    assert bare_run_refusal([], {"PYTEST_ADDOPTS": "@empty.txt"}, **here) == MESSAGE
    assert expand_argfiles(["-q", "@nested.txt"], tmp_path) == ["-q", "-q", "test/tools/test_dev.py"]


def test_a_folder_at_or_above_testpaths_is_the_whole_suite(tmp_path):
    tools = tmp_path / "test" / "tools"
    tools.mkdir(parents=True)
    here = {"rootdir": tmp_path, "testpaths": ("test",)}
    for arg in ("test", "test/", ".", "./", "..", str(tmp_path), str(tmp_path / "test"), "test::t"):
        assert bare_run_refusal([arg], {}, cwd=tmp_path, **here) == MESSAGE, arg
    for arg in ("test/tools", "test/tools/test_x.py::test_y", "tools", str(tools)):
        assert bare_run_refusal([arg], {}, cwd=tmp_path, **here) is None, arg
    # From a subfolder, `.` names only that folder; `..` is test/ again.
    assert bare_run_refusal(["."], {}, cwd=tools, **here) is None
    assert bare_run_refusal([".."], {}, cwd=tools, **here) == MESSAGE
    # A --pyargs module name maps to its folder; without --pyargs a dotted word is a plain path.
    assert bare_run_refusal(["--pyargs", "test"], {}, cwd=tmp_path, **here) == MESSAGE
    assert bare_run_refusal(["--pyargs", "test"], {}, cwd=tools, **here) == MESSAGE  # under the rootdir
    assert bare_run_refusal(["--pyargs", "test.tools"], {}, cwd=tmp_path, **here) is None
    # A glob testpaths entry and an empty one: the rootdir itself still counts.
    assert bare_run_refusal(["test"], {}, cwd=tmp_path, rootdir=tmp_path, testpaths=("te*",)) == MESSAGE
    assert bare_run_refusal(["."], {}, cwd=tmp_path, rootdir=tmp_path, testpaths=()) == MESSAGE
    assert bare_run_refusal(["test"], {}, cwd=tmp_path, rootdir=tmp_path, testpaths=()) is None


def test_a_rootdir_outside_the_repository_still_counts_the_guards_test_folder(tmp_path):
    # Review 2026-12-10 (round 3): the suite roots came from the rootdir alone, so `--rootdir <outside> .` and
    # `-c <outside>/pytest.ini .` from the repository ran every test.
    outside = {"rootdir": tmp_path, "cwd": REPO}
    for testpaths in (("test",), ()):
        for arg in (".", "./", "test", "test/", str(REPO), str(REPO / "test")):
            assert bare_run_refusal([arg], {}, testpaths=testpaths, **outside) == MESSAGE, (arg, testpaths)
        for arg in ("test/tools", "test/tools/test_dev.py", "test/tools/test_dev.py::test_x"):
            assert bare_run_refusal([arg], {}, testpaths=testpaths, **outside) is None, (arg, testpaths)
    # `--rootdir test`: a file, node id or sub-folder under test/ still runs.
    inside = {"rootdir": REPO / "test", "testpaths": ("test",), "cwd": REPO}
    for arg in ("test/tools", "test/tools/test_dev.py", "test/tools/test_dev.py::test_x"):
        assert bare_run_refusal([arg], {}, **inside) is None, arg
    assert bare_run_refusal(["."], {}, **inside) == MESSAGE


def test_the_message_is_one_sentence_that_names_the_fix():
    assert MESSAGE.endswith(".") and MESSAGE.count(". ") == 0
    assert f"{FULL_SUITE_ENV}=1" in MESSAGE and "test files" in MESSAGE


def _pytest_args(command: tuple[str, ...]) -> tuple[str, ...]:
    return command[command.index("pytest") + 1 :]


def test_every_dev_task_the_guard_would_refuse_sets_the_variable(monkeypatch):
    seen: dict[tuple[str, ...], str | None] = {}

    def run(command, **kwargs):
        seen[command] = (kwargs.get("env") or {}).get(FULL_SUITE_ENV)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.delenv(FULL_SUITE_ENV, raising=False)
    monkeypatch.setattr(dev.subprocess, "run", run)
    refused = {
        name: command
        for name, task in dev.TASKS.items()
        for command in task.commands
        if name != "test" and "pytest" in command and bare_run_refusal(_pytest_args(command), {}, **IN_REPO)
    }
    lanes = {"test-fast", "test-cov", "test-slow", "test-integration", "test-sources", "sql-contracts"}
    assert set(refused) >= lanes
    for name, command in refused.items():
        assert dev.run_task(name) == 0
        assert seen[command] == "1", name


def test_dev_test_with_no_arguments_does_not_set_the_variable(monkeypatch):
    seen: list[str | None] = []

    def run(command, **kwargs):
        seen.append((kwargs.get("env") or {}).get(FULL_SUITE_ENV))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.delenv(FULL_SUITE_ENV, raising=False)
    monkeypatch.setattr(dev.subprocess, "run", run)
    assert "test" not in dev.FULL_SUITE_TASKS
    assert bare_run_refusal(_pytest_args(dev.TASKS["test"].commands[0]), {}, **IN_REPO) == MESSAGE
    assert dev.run_task("test") == 0
    assert seen == [None]


def test_dev_verify_runs_with_the_variable_and_restores_it(monkeypatch):
    seen: list[str | None] = []

    class Private:
        @staticmethod
        def verify(argv):
            seen.append(os.environ.get(FULL_SUITE_ENV))
            return 0

    monkeypatch.setenv(FULL_SUITE_ENV, "0")
    monkeypatch.setattr(dev, "PRIVATE", Private)
    monkeypatch.setattr(dev, "_dev_profile_is_available", lambda: True)
    assert dev.main(["verify", "--plan"]) == 0
    assert seen == ["1"]
    assert os.environ[FULL_SUITE_ENV] == "0"


# -- end to end: a real pytest process against a tiny copy of the wiring --


def _hook_source() -> str:
    """test/conftest.py's pytest_cmdline_main, decorator included, exactly as written there."""
    source = CONFTEST.read_text(encoding="utf-8")
    hook = next(
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef) and node.name == "pytest_cmdline_main"
    )
    first = min(node.lineno for node in [hook, *hook.decorator_list])
    return "\n".join(source.splitlines()[first - 1 : hook.end_lineno]) + "\n"


def _tiny_tree(root: Path) -> Path:
    tests = root / "test"
    tests.mkdir()
    (root / "pytest.ini").write_text("[pytest]\ntestpaths = test\n", encoding="utf-8")
    (tests / "__init__.py").write_text("", encoding="utf-8")
    shutil.copyfile(GUARD, tests / "_bare_run_guard.py")
    header = "import os\n\nimport pytest\n\nfrom test._bare_run_guard import bare_run_refusal\n\n\n"
    (tests / "conftest.py").write_text(header + _hook_source(), encoding="utf-8")
    (tests / "test_one.py").write_text("def test_one():\n    assert True\n", encoding="utf-8")
    return root


def _pytest(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items() if key not in GUARD_ENV}
    env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    command = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", *args]
    return subprocess.run(command, cwd=root, env=env, capture_output=True, text=True, timeout=120, check=False)


def test_a_bare_run_stops_before_collection_and_a_named_path_runs(tmp_path):
    root = _tiny_tree(tmp_path)

    bare = _pytest(root)
    assert bare.returncode == 4, bare.stdout + bare.stderr
    assert MESSAGE in bare.stderr
    assert "collected" not in bare.stdout and "passed" not in bare.stdout

    named = _pytest(root, "test/test_one.py")
    assert named.returncode == 0, named.stdout + named.stderr
    assert "1 passed" in named.stdout


@pytest.mark.parametrize(
    ("args", "folder", "code"),
    [
        (("@empty.txt",), "", 4),
        (("-qk", "one"), "", 4),
        (("test",), "", 4),
        ((".",), "", 4),
        (("--co", "-q"), "", 4),
        (("--fixtures",), "", 4),
        ((), "test", 4),  # a bare run from a folder under test/, which pytest would limit to that folder
        (("-qk", "one", "test/test_one.py"), "", 0),
        (("--co", "test/test_one.py"), "", 0),
        (("--version",), "", 0),
    ],
)
def test_the_hook_refuses_each_whole_suite_shape_before_any_test_module_imports(tmp_path, args, folder, code):
    # Review 2026-12-10: each refused shape here ran or imported the whole tiny tree.
    root = _tiny_tree(tmp_path)
    (root / "empty.txt").write_text("", encoding="utf-8")
    marker = root / "imported.txt"
    (root / "test" / "test_mark.py").write_text(
        f"from pathlib import Path\n\nPath({str(marker)!r}).write_text('x')\n", encoding="utf-8"
    )
    result = _pytest(root / folder, *args)
    assert result.returncode == code, result.stdout + result.stderr
    assert (MESSAGE in result.stderr) is (code == 4)
    assert not marker.exists()


OUTSIDE = "<outside>"


@pytest.mark.parametrize(
    ("args", "code"),
    [
        (("--rootdir", OUTSIDE, "."), 4),
        (("-c", f"{OUTSIDE}/pytest.ini", "."), 4),
        (("-c", f"{OUTSIDE}/pytest.ini"), 4),
        (("--rootdir", "test", "test/test_one.py"), 0),
        (("--rootdir", "test", "test/test_one.py::test_one"), 0),
        (("--rootdir", "test", "test/sub"), 0),
        (("-c", f"{OUTSIDE}/pytest.ini", "test/test_one.py"), 0),
        (("-c", f"{OUTSIDE}/pytest.ini", "test/test_one.py::test_one"), 0),
        (("-c", f"{OUTSIDE}/pytest.ini", "test/sub"), 0),
    ],
)
def test_a_rootdir_or_ini_outside_the_tree_still_refuses_the_whole_suite(tmp_path, args, code):
    # Review 2026-12-10 (round 3): the hook ran, but read the suite roots from a rootdir outside the tree, so `.`
    # imported and ran every test.
    root, outside = tmp_path / "tree", tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (outside / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    _tiny_tree(root)
    sub = root / "test" / "sub"
    sub.mkdir()
    (sub / "__init__.py").write_text("", encoding="utf-8")
    (sub / "test_sub.py").write_text("def test_sub():\n    assert True\n", encoding="utf-8")
    marker = root / "imported.txt"
    (root / "test" / "test_mark.py").write_text(
        f"from pathlib import Path\n\nPath({str(marker)!r}).write_text('x')\n", encoding="utf-8"
    )
    result = _pytest(root, *(arg.replace(OUTSIDE, str(outside)) for arg in args))
    assert result.returncode == code, result.stdout + result.stderr
    assert (MESSAGE in result.stderr) is (code == 4)
    assert not marker.exists()
