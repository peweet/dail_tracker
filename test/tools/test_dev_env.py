from __future__ import annotations

import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from tools import dev_env


def test_profiles_do_not_share_an_environment(tmp_path: Path) -> None:
    assert dev_env.environment_path("public", tmp_path) == (tmp_path / "public").resolve()
    assert dev_env.environment_path("siting", tmp_path) == (tmp_path / "siting").resolve()
    assert dev_env.environment_path("siting-ai", tmp_path) == (tmp_path / "siting-ai").resolve()


def test_siting_profile_targets_the_private_locked_runtime(monkeypatch, tmp_path: Path) -> None:
    captured: dict[str, object] = {}

    monkeypatch.setattr(dev_env, "uv_executable", lambda: "uv")

    def run(command, **kwargs):
        captured["command"] = command
        captured.update(kwargs)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(dev_env.subprocess, "run", run)

    assert dev_env._run_uv("check", "siting", env_root=tmp_path).returncode == 0

    assert captured["cwd"] == dev_env.ROOT
    assert captured["command"] == [
        "uv",
        "sync",
        "--project",
        str(dev_env.ROOT / "planning" / "product"),
        "--locked",
        "--python",
        dev_env.python_request(dev_env.PRIVATE_SITING_PROJECT),
        "--no-install-project",
        "--only-group",
        "siting-engine",
        "--only-group",
        "siting-ci",
        "--only-group",
        "siting-test",
        "--only-group",
        "siting-acquire",
        "--check",
    ]


def test_siting_ai_remains_a_separate_root_model_edge() -> None:
    public = set(dev_env.PROFILES["public"].extras)
    siting_ai = set(dev_env.PROFILES["siting-ai"].extras)
    assert public < siting_ai
    assert siting_ai - public == {"siting", "siting-ai"}
    assert dev_env.PROFILES["siting-ai"].project == dev_env.ROOT


def test_profile_arguments_are_locked_and_explicit() -> None:
    args = dev_env.uv_profile_args("public")
    assert args[:3] == ("--locked", "--python", dev_env.python_request())
    assert args.count("--group") == 1
    assert args.count("--extra") == 3
    assert "pipeline" in args and "api" in args and "mcp" in args


def test_python_request_is_an_exact_64_bit_312_interpreter() -> None:
    assert Path(dev_env.python_request()).resolve() == Path(dev_env.sys.executable).resolve()
    assert dev_env.struct.calcsize("P") * 8 == 64


def test_a_nested_project_pinned_to_another_version_gets_a_64_bit_request_for_it(tmp_path: Path) -> None:
    project = tmp_path / "nested"
    project.mkdir()
    pin = project / ".python-version"
    pin.write_text("3.14\n", encoding="utf-8")
    expected = "cpython-3.14-windows-x86_64-none" if os.name == "nt" else "cpython-3.14"
    assert dev_env.python_request(project) == expected
    # A pin equal to the bootstrap's version keeps the exact interpreter, as for the public project.
    pin.write_text(f"{dev_env.sys.version_info.major}.{dev_env.sys.version_info.minor}\n", encoding="utf-8")
    assert Path(dev_env.python_request(project)).resolve() == Path(dev_env.sys.executable).resolve()


def test_uv_failure_classification_does_not_call_cache_failure_lock_drift() -> None:
    failure = dev_env.classify_uv_failure(
        "Failed to initialize cache at C:/Users/me/AppData/Local/uv/cache: Access is denied"
    )
    assert failure.kind == "cache_unavailable"
    assert "not evaluated" in failure.summary


def test_uv_failure_classifies_environment_drift() -> None:
    failure = dev_env.classify_uv_failure("Would install 4 packages\nThe environment is outdated")
    assert failure.kind == "environment_outdated"


def test_uv_failure_classifies_missing_executable_as_setup_failure() -> None:
    failure = dev_env.classify_uv_failure("uv executable was not found on PATH")
    assert failure.kind == "uv_unavailable"
    assert "not evaluated" in failure.summary


def test_doctor_uses_uv_dependency_check_for_a_pipless_profile(monkeypatch, tmp_path: Path) -> None:
    captured: dict[str, object] = {}
    profile_python = dev_env.environment_python((tmp_path / "siting").resolve())

    monkeypatch.setattr(
        dev_env,
        "_environment_probe",
        lambda _python: (0, {"executable": str(profile_python), "version": "3.12.0", "bits": 64}, ""),
    )
    monkeypatch.setattr(dev_env, "check_profile", lambda *args, **kwargs: 0)
    monkeypatch.setattr(dev_env, "uv_executable", lambda: "uv")

    def run(command, **kwargs):
        captured["command"] = command
        captured.update(kwargs)
        return subprocess.CompletedProcess(command, 0, "All dependencies are compatible", "")

    monkeypatch.setattr(dev_env.subprocess, "run", run)

    assert dev_env.doctor_profile("siting", env_root=tmp_path) == 0
    assert captured["command"] == ["uv", "pip", "check", "--python", str(profile_python)]
    assert captured["cwd"] == dev_env.ROOT
    assert captured["env"][dev_env.PROFILE_VAR] == "siting"


def test_profile_environment_restores_windows_machine_and_repository_import_root(monkeypatch, tmp_path: Path) -> None:
    # Replace only this module's platform seam. Mutating the process-wide os.name changes
    # pathlib's flavour on Linux and makes the test order-dependent.
    monkeypatch.setattr(dev_env, "os", SimpleNamespace(name="nt", environ=os.environ, pathsep=os.pathsep))
    monkeypatch.delenv("PROCESSOR_ARCHITECTURE", raising=False)
    monkeypatch.delenv("PYTHONPATH", raising=False)
    monkeypatch.setattr(dev_env.sysconfig, "get_platform", lambda: "win-amd64")

    env = dev_env.profile_environment("siting", tmp_path)

    assert env["PROCESSOR_ARCHITECTURE"] == "AMD64"
    assert env["PYTHONPATH"] == str(dev_env.ROOT)


def test_uv_discovery_uses_the_standard_per_user_install_when_path_is_stale(monkeypatch, tmp_path: Path) -> None:
    executable = tmp_path / ".local" / "bin" / ("uv.exe" if os.name == "nt" else "uv")
    executable.parent.mkdir(parents=True)
    executable.write_bytes(b"")
    monkeypatch.setattr(dev_env.shutil, "which", lambda _name: None)
    monkeypatch.setattr(dev_env.Path, "home", classmethod(lambda _cls: tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.delenv("UV_EXECUTABLE", raising=False)

    assert dev_env.uv_executable() == str(executable.resolve())


def test_run_rewrites_python_to_the_profile_interpreter(monkeypatch, tmp_path: Path) -> None:
    captured: dict[str, object] = {}

    monkeypatch.setattr(dev_env, "check_profile", lambda *args, **kwargs: 0)

    def run(command, **kwargs):
        captured["command"] = command
        captured.update(kwargs)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(dev_env.subprocess, "run", run)
    assert dev_env.run_in_profile("public", ["python", "-V"], env_root=tmp_path) == 0
    assert captured["command"][0] == str(dev_env.environment_python((tmp_path / "public").resolve()))
    assert captured["env"][dev_env.PROFILE_VAR] == "public"
    assert captured["env"]["VIRTUAL_ENV"] == str((tmp_path / "public").resolve())
    assert captured["env"]["PATH"].split(os.pathsep)[0] == str(dev_env.environment_bin((tmp_path / "public").resolve()))


def test_run_refuses_to_mutate_or_execute_a_stale_profile(monkeypatch, capsys) -> None:
    calls = 0

    def stale(*args, **kwargs):
        nonlocal calls
        calls += 1
        return 1

    monkeypatch.setattr(dev_env, "check_profile", stale)
    monkeypatch.setattr(
        dev_env.subprocess,
        "run",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("unexpected command execution")),
    )
    assert dev_env.run_in_profile("public", ["python", "-V"]) == 1
    assert calls == 2
    assert "REFUSING" in capsys.readouterr().out


def test_canonical_guidance_separates_persistent_and_isolated_environments() -> None:
    agents = (dev_env.ROOT / "AGENTS.md").read_text(encoding="utf-8")
    assert "uv run --locked --group dev --extra pipeline --extra api --extra mcp" in agents

    # planning/product/ is the gitignored private overlay, so its guidance file only
    # exists on a checkout that carries the overlay.
    private_path = dev_env.ROOT / "planning" / "product" / "AGENTS.md"
    if not private_path.exists():
        pytest.skip("private planning overlay is not present in this checkout")
    private_agents = private_path.read_text(encoding="utf-8")

    assert "uv run --isolated --locked" in private_agents
    assert "tools/dev_env.py sync siting" in private_agents


def test_uv_executable_accepts_an_explicit_install(monkeypatch, tmp_path: Path) -> None:
    executable = tmp_path / "custom-uv.exe"
    executable.write_bytes(b"uv")
    monkeypatch.setenv(dev_env.UV_EXECUTABLE_VAR, str(executable))
    monkeypatch.setattr(dev_env.shutil, "which", lambda command: None)

    assert dev_env.uv_executable() == str(executable.resolve())


def test_uv_executable_finds_the_standard_user_local_install(monkeypatch, tmp_path: Path) -> None:
    executable = tmp_path / ".local" / "bin" / ("uv.exe" if dev_env.os.name == "nt" else "uv")
    executable.parent.mkdir(parents=True)
    executable.write_bytes(b"uv")
    monkeypatch.delenv(dev_env.UV_EXECUTABLE_VAR, raising=False)
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setattr(dev_env.shutil, "which", lambda command: None)

    assert dev_env.uv_executable() == str(executable.resolve())
