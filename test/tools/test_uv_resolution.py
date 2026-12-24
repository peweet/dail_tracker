"""Regression tests for deterministic uv resolution and API parity plumbing exclusions."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from tools import check_dependency_state, dev
from tools.migration import check_api_parity


def _uv_name() -> str:
    return "uv.exe" if os.name == "nt" else "uv"


def _py_name() -> str:
    return "python.exe" if os.name == "nt" else "python"


def _make_executable(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")
    path.chmod(0o755)
    return path


def test_resolve_uv_prefers_which_on_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    on_path = str(tmp_path / "path_bin" / _uv_name())
    _make_executable(tmp_path / ".local" / "bin" / _uv_name())

    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: on_path)
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: tmp_path))

    assert check_dependency_state.resolve_uv() == on_path
    assert dev.resolve_uv() == on_path


def test_resolve_uv_checks_sys_executable_sibling_before_home(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    venv_bin = tmp_path / "venv" / ("Scripts" if os.name == "nt" else "bin")
    fake_python = _make_executable(venv_bin / _py_name())
    sibling_uv = _make_executable(venv_bin / _uv_name())

    fake_home = tmp_path / "home"
    _make_executable(fake_home / ".local" / "bin" / _uv_name())

    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: None)
    monkeypatch.setattr(check_dependency_state.sys, "executable", str(fake_python))
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))

    assert check_dependency_state.resolve_uv() == str(sibling_uv)
    assert dev.resolve_uv() == str(sibling_uv)


def test_resolve_uv_finds_local_bin_when_missing_from_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    venv_bin = tmp_path / "venv" / ("Scripts" if os.name == "nt" else "bin")
    fake_python = _make_executable(venv_bin / _py_name())

    fake_home = tmp_path / "home"
    fake_home.mkdir()

    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: None)
    monkeypatch.setattr(check_dependency_state.sys, "executable", str(fake_python))
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))

    # Absent in fake home -> None for dependency gate, "uv" fallback for dev runner.
    assert check_dependency_state.resolve_uv() is None
    assert dev.resolve_uv() == "uv"

    local_uv = _make_executable(fake_home / ".local" / "bin" / _uv_name())

    assert check_dependency_state.resolve_uv() == str(local_uv)
    assert dev.resolve_uv() == str(local_uv)


def test_resolve_uv_falls_back_to_cargo_bin(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    venv_bin = tmp_path / "venv" / ("Scripts" if os.name == "nt" else "bin")
    fake_python = _make_executable(venv_bin / _py_name())

    fake_home = tmp_path / "home"
    cargo_uv = _make_executable(fake_home / ".cargo" / "bin" / _uv_name())

    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: None)
    monkeypatch.setattr(check_dependency_state.sys, "executable", str(fake_python))
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))

    assert check_dependency_state.resolve_uv() == str(cargo_uv)
    assert dev.resolve_uv() == str(cargo_uv)


def test_resolve_uv_skips_directory_named_uv(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    venv_bin = tmp_path / "venv" / ("Scripts" if os.name == "nt" else "bin")
    fake_python = _make_executable(venv_bin / _py_name())

    fake_home = tmp_path / "home"
    (fake_home / ".local" / "bin" / _uv_name()).mkdir(parents=True)

    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: None)
    monkeypatch.setattr(check_dependency_state.sys, "executable", str(fake_python))
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))

    assert check_dependency_state.resolve_uv() is None
    assert dev.resolve_uv() == "uv"

    cargo_uv = _make_executable(fake_home / ".cargo" / "bin" / _uv_name())
    assert check_dependency_state.resolve_uv() == str(cargo_uv)


def test_resolve_uv_handles_path_home_runtime_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    venv_bin = tmp_path / "venv" / ("Scripts" if os.name == "nt" else "bin")
    fake_python = _make_executable(venv_bin / _py_name())

    def _raise_no_home(_cls: type[Path]) -> Path:
        raise RuntimeError("Could not determine home directory.")

    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: None)
    monkeypatch.setattr(check_dependency_state.sys, "executable", str(fake_python))
    monkeypatch.setattr(Path, "home", classmethod(_raise_no_home))

    assert check_dependency_state.resolve_uv() is None
    assert dev.resolve_uv() == "uv"

    sibling_uv = _make_executable(venv_bin / _uv_name())
    assert check_dependency_state.resolve_uv() == str(sibling_uv)
    assert dev.resolve_uv() == str(sibling_uv)


def test_resolve_uv_skips_non_executable_file_on_posix(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    venv_bin = tmp_path / "venv" / "bin"
    fake_python = _make_executable(venv_bin / "python")

    fake_home = tmp_path / "home"
    non_exec_uv = fake_home / ".local" / "bin" / "uv"
    non_exec_uv.parent.mkdir(parents=True, exist_ok=True)
    non_exec_uv.write_bytes(b"")
    non_exec_uv.chmod(0o644)

    exec_uv = _make_executable(fake_home / ".cargo" / "bin" / "uv")

    posix_os = SimpleNamespace(
        name="posix",
        X_OK=os.X_OK,
        access=lambda candidate, _mode: Path(candidate) == exec_uv,
    )
    monkeypatch.setattr(check_dependency_state, "os", posix_os)
    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: None)
    monkeypatch.setattr(check_dependency_state.sys, "executable", str(fake_python))
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: fake_home))

    assert check_dependency_state.resolve_uv() == str(exec_uv)

    posix_none_exec = SimpleNamespace(
        name="posix",
        X_OK=os.X_OK,
        access=lambda _candidate, _mode: False,
    )
    monkeypatch.setattr(check_dependency_state, "os", posix_none_exec)
    assert check_dependency_state.resolve_uv() is None


def test_dev_reexec_resolves_uv_dynamically_unless_uv_monkeypatched(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    captured: list[tuple[str, ...]] = []

    def fake_run(command, **_kwargs):
        captured.append(tuple(command))
        return subprocess.CompletedProcess(command, 0)

    dynamic_uv = str(tmp_path / "dynamic" / _uv_name())
    monkeypatch.delenv(dev.DEV_PROFILE_ENV, raising=False)
    monkeypatch.setattr(dev, "_dev_profile_is_available", lambda: False)
    monkeypatch.setattr(dev.subprocess, "run", fake_run)
    monkeypatch.setattr(check_dependency_state.shutil, "which", lambda _cmd: dynamic_uv)

    assert dev._reexec_in_dev_profile(["test-fast"]) == 0
    assert captured[-1][0] == dynamic_uv

    monkeypatch.setattr(dev, "UV", "explicit-override-uv")
    assert dev._reexec_in_dev_profile(["test-fast"]) == 0
    assert captured[-1][0] == "explicit-override-uv"


def test_check_api_parity_excludes_with_limit_plumbing() -> None:
    assert "with_limit" in check_api_parity.EXCLUDED_FUNCS
    assert check_api_parity.main([]) == 0
