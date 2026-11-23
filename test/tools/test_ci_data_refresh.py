"""Regression tests for the data-refresh-only CI classifier."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from tools import ci_data_refresh
from tools.ci_data_refresh import is_data_refresh_only, is_publish_path, paths_between
from tools.publish_data import _validate


def test_publish_paths_are_recognised() -> None:
    assert is_publish_path("data/gold/parquet/procurement_awards.parquet")
    assert is_publish_path("data/silver/parquet/etenders_live_tenders.parquet")
    assert is_publish_path("data/_meta/freshness.json")
    assert is_publish_path("data/_meta/heartbeats/money_flow.json")


def test_data_refresh_only_requires_a_nonempty_allowlisted_diff() -> None:
    assert is_data_refresh_only(
        [
            "data/gold/parquet/procurement_awards.parquet",
            "data/_meta/heartbeats/live_tenders.json",
        ]
    )
    assert not is_data_refresh_only([])
    assert not is_data_refresh_only(["data/gold/parquet/procurement_awards.parquet", "utility/app.py"])


def test_classifier_rejects_nearby_but_unpublishable_paths() -> None:
    assert not is_publish_path("data/silver/parquet/unrelated.parquet")
    assert not is_publish_path("data/_meta/source_health.json")
    assert not is_publish_path(".github/workflows/ci.yml")


@pytest.mark.parametrize(
    "deleted_path",
    [
        "data/silver/parquet/etenders_live_tenders.parquet",
        "data/_meta/freshness.json",
    ],
)
def test_publish_gate_rejects_deleted_runtime_artifacts(tmp_path: Path, deleted_path: str) -> None:
    with pytest.raises(SystemExit, match="allowed runtime artifact was deleted"):
        _validate(tmp_path, [deleted_path], tolerance=0.5)


def test_publish_gate_allows_an_existing_metadata_update(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "data" / "_meta" / "freshness.json"
    path.parent.mkdir(parents=True)
    path.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        "tools.publish_data.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout="", stderr=""),
    )

    _validate(tmp_path, ["data/_meta/freshness.json"], tolerance=0.5)


def test_classifier_fails_closed_for_renamed_publishable_data(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "tools.ci_data_refresh.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(
            returncode=0,
            stdout=("R100\0data/gold/parquet/old.parquet\0data/gold/parquet/new.parquet\0"),
        ),
    )

    assert paths_between("base", "head") is None


@pytest.mark.parametrize(
    ("changes", "docs_only", "dependency_inputs_changed", "link_inputs_changed"),
    [
        (None, False, True, True),
        ([], False, True, True),
        ([("M", "doc/README.md")], True, False, True),
        ([("A", "doc/archive/New guide.md")], True, False, True),
        ([("D", "doc/README.md")], False, False, True),
        ([("M", "README.md")], False, False, True),
        ([("M", "doc/contracts/data.yaml")], False, False, False),
        ([("M", "api/main.py")], False, False, False),
        ([("M", "api/main.py"), ("M", "doc/README.md")], False, False, True),
        ([("M", "data/silver/cro/companies.parquet")], False, False, False),
        ([("D", "api/linked-file.py")], False, False, True),
        ([("T", "doc/reference.txt")], False, False, True),
        ([("M", "requirements.txt")], False, True, False),
        ([("M", "lychee.toml")], False, False, True),
        ([("M", ".github/workflows/ci.yml")], False, True, True),
        ([("M", "tools/ci_data_refresh.py")], False, True, True),
    ],
)
def test_ci_routes_documentation_links_and_dependency_changes(
    changes, docs_only, dependency_inputs_changed, link_inputs_changed
) -> None:
    assert ci_data_refresh.classify_ci_changes(changes, event="pull_request", actor="contributor") == {
        "data_refresh_only": False,
        "docs_only": docs_only,
        "dependency_inputs_changed": dependency_inputs_changed,
        "link_inputs_changed": link_inputs_changed,
    }


@pytest.mark.parametrize(
    ("event", "actor", "expected"),
    [
        ("push", "github-actions[bot]", True),
        ("push", "contributor", False),
        ("pull_request", "github-actions[bot]", False),
    ],
)
def test_only_the_existing_bot_push_can_skip_code_and_security_checks(event, actor, expected) -> None:
    flags = ci_data_refresh.classify_ci_changes(
        [("M", "data/gold/parquet/procurement_awards.parquet")], event=event, actor=actor
    )
    assert flags["data_refresh_only"] is expected
    assert flags["docs_only"] is False
