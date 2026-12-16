"""Regression tests for .githooks/pre-commit and .githooks/pre-push hardening.

Covers:
1. Linked-worktree ``basedpyright --venvpath`` fallback to ``--git-common-dir`` parent.
2. Mass-deletion brake (> 50 tracked files) on commit and push (existing + new branches),
   with ``ALLOW_MASS_DELETE=1`` override.
3. Pre-commit ``gitleaks protect --staged`` early secret detection (including WinGet path
   fallback on Windows when ``gitleaks`` is absent from ``PATH``).
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
PRE_PUSH_HOOK = REPO / ".githooks" / "pre-push"
PRE_COMMIT_HOOK = REPO / ".githooks" / "pre-commit"


def _find_sh() -> str:
    shell = shutil.which("sh")
    if shell is not None:
        return shell
    git = shutil.which("git")
    assert git is not None
    return str(Path(git).resolve().parents[1] / "bin" / "sh.exe")


def _clean_git_env() -> dict[str, str]:
    probe_env = os.environ.copy()
    for name in tuple(probe_env):
        if name.startswith("GIT_"):
            probe_env.pop(name)
    names = subprocess.run(
        ["git", "rev-parse", "--local-env-vars"],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=True,
        env=probe_env,
    ).stdout.split()
    for name in names:
        probe_env.pop(name, None)
    probe_env.pop("ALLOW_MASS_DELETE", None)
    probe_env.pop("DAIL_SKIP_PUSH_GATE", None)
    return probe_env


def _git(cwd: Path, *args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(cwd), *args],
        capture_output=True,
        text=True,
        check=False,
        env=env or _clean_git_env(),
    )


def _git_ok(cwd: Path, *args: str, env: dict[str, str] | None = None) -> str:
    res = _git(cwd, *args, env=env)
    assert res.returncode == 0, f"git {' '.join(args)} failed:\n{res.stderr}"
    return res.stdout.strip()


def _install_hook(repo: Path, name: str, source: Path) -> Path:
    hooks_dir = repo / ".githooks"
    hooks_dir.mkdir(exist_ok=True)
    dst = hooks_dir / name
    dst.write_bytes(source.read_bytes())
    dst.chmod(0o755)
    return hooks_dir


def _write_exec(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8", newline="\n")
    path.chmod(0o755)
    return path


def _isolated_path_without_gitleaks(tmp_path: Path, sh_bin: str) -> str:
    if os.name != "nt":
        bin_dir = tmp_path / "isolated_posix_bin"
        bin_dir.mkdir(exist_ok=True)
        for tool in ("sh", "git", "wc", "tr", "dirname", "printf", "basename", "sed", "grep", "uname", "cat", "test"):
            found = shutil.which(tool)
            if found is not None:
                link = bin_dir / tool
                if not link.exists():
                    link.symlink_to(found)
        sh_link = bin_dir / "sh"
        if not sh_link.exists():
            sh_link.symlink_to(sh_bin)
        return str(bin_dir)

    sh_dir = str(Path(sh_bin).parent)
    git_bin = shutil.which("git")
    assert git_bin is not None
    git_dir = str(Path(git_bin).parent)
    return os.pathsep.join([sh_dir, git_dir])


def test_pre_push_linked_worktree_resolves_primary_venvpath(tmp_path: Path) -> None:
    bare = tmp_path / "origin.git"
    primary = tmp_path / "primary"
    linked = tmp_path / "linked_wt"

    _git_ok(tmp_path, "init", "-q", "--bare", "-b", "main", str(bare))
    _git_ok(tmp_path, "init", "-q", "-b", "main", str(primary))
    _git_ok(primary, "config", "user.name", "hook-test")
    _git_ok(primary, "config", "user.email", "hook-test@example.invalid")
    _git_ok(primary, "remote", "add", "origin", str(bare))

    hooks_dir = _install_hook(primary, "pre-push", PRE_PUSH_HOOK)
    (primary / ".gitignore").write_text(".venv/\n", encoding="utf-8")

    # Untracked .venv lives ONLY in primary, matching real linked-worktree setups.
    _write_exec(
        primary / ".venv" / "Scripts" / "python",
        "#!/bin/sh\n"
        'printf "%s\\n" "$*" >> "$CALL_TRACE"\n'
        'if [ "$1" = "-m" ] && [ "$2" = "basedpyright" ] && [ "$3" = "--venvpath" ]; then\n'
        '  [ -d "$4/.venv" ] || { echo "missing .venv at $4" >&2; exit 1; }\n'
        "fi\n"
        "exit 0\n",
    )

    _git_ok(primary, "add", ".gitignore", ".githooks/pre-push")
    _git_ok(primary, "commit", "-q", "-m", "Initial hook setup")
    _git_ok(primary, "push", "-q", "-u", "origin", "main", env={**_clean_git_env(), "DAIL_SKIP_PUSH_GATE": "1"})
    _git_ok(primary, "config", "core.hooksPath", str(hooks_dir))

    _git_ok(primary, "worktree", "add", "-q", "-b", "feature", str(linked))
    assert not (linked / ".venv").exists()

    (linked / "note.txt").write_text("worktree change\n", encoding="utf-8")
    _git_ok(linked, "add", "note.txt")
    _git_ok(linked, "commit", "-q", "-m", "Add worktree note")

    trace = tmp_path / "calls.txt"
    env = _clean_git_env()
    env["CALL_TRACE"] = str(trace)

    pushed = _git(linked, "push", "-q", "origin", "feature", env=env)
    assert pushed.returncode == 0, pushed.stderr
    assert trace.exists(), "primary .venv python was never invoked from linked worktree"
    calls = trace.read_text(encoding="utf-8").splitlines()
    basedpyright_calls = [c for c in calls if "-m basedpyright --venvpath" in c]
    assert len(basedpyright_calls) == 1
    passed_parent = Path(basedpyright_calls[0].split("--venvpath ", 1)[1].strip()).resolve()
    assert passed_parent == primary.resolve()


def test_pre_commit_mass_delete_brake_and_override(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _git_ok(tmp_path, "init", "-q", "-b", "main", str(repo))
    _git_ok(repo, "config", "user.name", "hook-test")
    _git_ok(repo, "config", "user.email", "hook-test@example.invalid")

    hooks_dir = _install_hook(repo, "pre-commit", PRE_COMMIT_HOOK)
    _write_exec(repo / ".venv" / "Scripts" / "python", "#!/bin/sh\nexit 0\n")
    (repo / ".gitignore").write_text(".venv/\n", encoding="utf-8")

    for idx in range(52):
        (repo / f"file_{idx:03d}.txt").write_text(f"row {idx}\n", encoding="utf-8")
    _git_ok(repo, "add", ".")
    _git_ok(repo, "commit", "-q", "--no-verify", "-m", "Seed 52 tracked files")
    _git_ok(repo, "config", "core.hooksPath", str(hooks_dir))

    # Exactly 50 deletions: permitted (threshold is strictly > 50).
    _git_ok(repo, "rm", "-q", *[f"file_{idx:03d}.txt" for idx in range(50)])
    ok_50 = _git(repo, "commit", "-q", "-m", "Delete 50 tracked files")
    assert ok_50.returncode == 0, ok_50.stderr

    # Restore and test 51 deletions: blocked without ALLOW_MASS_DELETE=1.
    _git_ok(repo, "reset", "-q", "--hard", "HEAD~1")
    _git_ok(repo, "rm", "-q", *[f"file_{idx:03d}.txt" for idx in range(51)])
    blocked = _git(repo, "commit", "-q", "-m", "Accidental mass delete of 51 files")
    assert blocked.returncode != 0
    assert "51" in blocked.stderr
    assert "ALLOW_MASS_DELETE=1" in blocked.stderr

    # With ALLOW_MASS_DELETE=1: permitted.
    allowed_env = _clean_git_env()
    allowed_env["ALLOW_MASS_DELETE"] = "1"
    allowed = _git(repo, "commit", "-q", "-m", "Authorized mass delete of 51 files", env=allowed_env)
    assert allowed.returncode == 0, allowed.stderr


def test_pre_push_mass_delete_brake_on_existing_and_new_branch(tmp_path: Path) -> None:
    bare = tmp_path / "origin.git"
    repo = tmp_path / "repo"
    _git_ok(tmp_path, "init", "-q", "--bare", "-b", "main", str(bare))
    _git_ok(tmp_path, "init", "-q", "-b", "main", str(repo))
    _git_ok(repo, "config", "user.name", "hook-test")
    _git_ok(repo, "config", "user.email", "hook-test@example.invalid")
    _git_ok(repo, "remote", "add", "origin", str(bare))

    hooks_dir = _install_hook(repo, "pre-push", PRE_PUSH_HOOK)
    _write_exec(repo / ".venv" / "Scripts" / "python", "#!/bin/sh\nexit 0\n")
    (repo / ".gitignore").write_text(".venv/\n", encoding="utf-8")

    for idx in range(52):
        (repo / f"tracked_{idx:03d}.txt").write_text(f"item {idx}\n", encoding="utf-8")
    _git_ok(repo, "add", ".")
    _git_ok(repo, "commit", "-q", "-m", "Seed 52 files")

    base_env = _clean_git_env()
    base_env["DAIL_SKIP_PUSH_GATE"] = "1"
    _git_ok(repo, "push", "-q", "-u", "origin", "main", env=base_env)
    _git_ok(repo, "config", "core.hooksPath", str(hooks_dir))

    _git_ok(repo, "rm", "-q", *[f"tracked_{idx:03d}.txt" for idx in range(51)])
    _git_ok(repo, "commit", "-q", "--no-verify", "-m", "Delete 51 tracked files")

    # 1. Existing remote branch push -> blocked.
    blocked_update = _git(repo, "push", "-q", "origin", "main", env=base_env)
    assert blocked_update.returncode != 0
    assert "51" in blocked_update.stderr
    assert "ALLOW_MASS_DELETE=1" in blocked_update.stderr

    # 2. New branch push (remote_sha == 0000..., typical worktree push) -> ALSO blocked.
    blocked_new = _git(repo, "push", "-q", "origin", "HEAD:refs/heads/wt-branch", env=base_env)
    assert blocked_new.returncode != 0
    assert "51" in blocked_new.stderr
    assert "ALLOW_MASS_DELETE=1" in blocked_new.stderr

    # 3. Override with ALLOW_MASS_DELETE=1 -> permitted.
    override_env = {**base_env, "ALLOW_MASS_DELETE": "1"}
    allowed_new = _git(repo, "push", "-q", "origin", "HEAD:refs/heads/wt-branch", env=override_env)
    assert allowed_new.returncode == 0, allowed_new.stderr


def test_pre_commit_locates_winget_gitleaks_and_blocks_staged_secret(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _git_ok(tmp_path, "init", "-q", "-b", "main", str(repo))
    _git_ok(repo, "config", "user.name", "hook-test")
    _git_ok(repo, "config", "user.email", "hook-test@example.invalid")

    _install_hook(repo, "pre-commit", PRE_COMMIT_HOOK)
    _write_exec(repo / ".venv" / "Scripts" / "python", "#!/bin/sh\nexit 0\n")
    (repo / ".gitleaks.toml").write_text("[extend]\nuseDefault = true\n", encoding="utf-8")

    # Place a stub gitleaks executable ONLY under the WinGet Packages path (not on PATH).
    fake_localappdata = tmp_path / "LocalAppData"
    trace_file = tmp_path / "gitleaks_args.txt"
    stub_gitleaks = (
        fake_localappdata / "Microsoft" / "WinGet" / "Packages" / "Gitleaks.Gitleaks_Stub_12345" / "gitleaks.exe"
    )
    _write_exec(
        stub_gitleaks,
        '#!/bin/sh\nprintf "%s\\n" "$*" > "$GITLEAKS_TRACE"\nexit "$GITLEAKS_EXIT"\n',
    )

    (repo / "secret_sample.py").write_text("TOKEN = 'redacted'\n", encoding="utf-8")
    _git_ok(repo, "add", "secret_sample.py")

    sh_bin = _find_sh()
    env = _clean_git_env()
    env["PATH"] = _isolated_path_without_gitleaks(tmp_path, sh_bin)
    assert shutil.which("gitleaks", path=env["PATH"]) is None
    env["LOCALAPPDATA"] = str(fake_localappdata)
    env["GITLEAKS_TRACE"] = str(trace_file)
    env["GITLEAKS_EXIT"] = "1"

    blocked = subprocess.run(
        [sh_bin, str(repo / ".githooks" / "pre-commit")],
        cwd=repo,
        capture_output=True,
        text=True,
        env=env,
    )
    assert blocked.returncode == 1
    assert "gitleaks" in blocked.stderr.lower()
    assert trace_file.exists(), "WinGet fallback gitleaks binary was not executed"
    recorded_args = trace_file.read_text(encoding="utf-8").strip()
    assert "protect" in recorded_args
    assert "--staged" in recorded_args
    assert "--no-banner" in recorded_args
    assert "--redact" in recorded_args
    assert ".gitleaks.toml" in recorded_args

    # When gitleaks exits 0, pre-commit passes.
    env["GITLEAKS_EXIT"] = "0"
    clean = subprocess.run(
        [sh_bin, str(repo / ".githooks" / "pre-commit")],
        cwd=repo,
        capture_output=True,
        text=True,
        env=env,
    )
    assert clean.returncode == 0, clean.stderr

    # When gitleaks is absent from BOTH PATH and LOCALAPPDATA (unexpanded WinGet glob
    # or unset LOCALAPPDATA), pre-commit degrades gracefully and exits 0.
    empty_lad = tmp_path / "EmptyLocalAppData"
    (empty_lad / "Microsoft" / "WinGet" / "Packages").mkdir(parents=True)
    trace_file.unlink()
    absent_win_env = {**env, "LOCALAPPDATA": str(empty_lad)}
    absent_win = subprocess.run(
        [sh_bin, str(repo / ".githooks" / "pre-commit")],
        cwd=repo,
        capture_output=True,
        text=True,
        env=absent_win_env,
    )
    assert absent_win.returncode == 0, absent_win.stderr
    assert not trace_file.exists()

    absent_posix_env = dict(env)
    absent_posix_env.pop("LOCALAPPDATA", None)
    absent_posix = subprocess.run(
        [sh_bin, str(repo / ".githooks" / "pre-commit")],
        cwd=repo,
        capture_output=True,
        text=True,
        env=absent_posix_env,
    )
    assert absent_posix.returncode == 0, absent_posix.stderr
    assert not trace_file.exists()


def test_pre_commit_real_gitleaks_blocks_runtime_constructed_token_if_installed(tmp_path: Path) -> None:
    # Verify real gitleaks (if installed on PATH or WinGet) catches a staged token and redacts its value.
    has_gitleaks = shutil.which("gitleaks") is not None
    if not has_gitleaks and os.environ.get("LOCALAPPDATA"):
        winget_root = Path(os.environ["LOCALAPPDATA"]) / "Microsoft" / "WinGet"
        if winget_root.exists():
            has_gitleaks = any(winget_root.rglob("gitleaks.exe"))
    if not has_gitleaks:
        return

    repo = tmp_path / "repo"
    _git_ok(tmp_path, "init", "-q", "-b", "main", str(repo))
    _git_ok(repo, "config", "user.name", "hook-test")
    _git_ok(repo, "config", "user.email", "hook-test@example.invalid")

    hooks_dir = _install_hook(repo, "pre-commit", PRE_COMMIT_HOOK)
    _write_exec(repo / ".venv" / "Scripts" / "python", "#!/bin/sh\nexit 0\n")
    (repo / ".gitleaks.toml").write_bytes((REPO / ".gitleaks.toml").read_bytes())
    (repo / ".gitignore").write_text(".venv/\n", encoding="utf-8")
    _git_ok(repo, "config", "core.hooksPath", str(hooks_dir))

    # Construct a deterministic synthetic GitHub PAT at runtime (never stored literally in source).
    alphabet = "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"
    synthetic_token = "gh" + "p_" + alphabet
    (repo / "test_fixture.py").write_text(f'API_TOKEN = "{synthetic_token}"\n', encoding="utf-8")
    _git_ok(repo, "add", "test_fixture.py")

    committed = _git(repo, "commit", "-q", "-m", "Attempt commit with synthetic token")
    assert committed.returncode != 0
    combined = committed.stdout + "\n" + committed.stderr
    assert "gitleaks" in combined.lower()
    assert synthetic_token not in combined
