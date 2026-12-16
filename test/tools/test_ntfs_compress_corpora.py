"""Deterministic unit and Windows WOF/LZX round-trip tests for tools/ntfs_compress_corpora.py."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tools import ntfs_compress_corpora as ncc


def _git_init_and_track(repo: Path, rel_path: str) -> None:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True, capture_output=True, env=env)
    subprocess.run(["git", "-C", str(repo), "add", rel_path], check=True, capture_output=True, env=env)


def test_collect_eligible_enforces_size_tracked_hardlink_reparse_and_compressed_guards(tmp_path: Path) -> None:
    corpus = tmp_path / "custom_root"
    corpus.mkdir()

    payload = ("irish parliamentary debate transcript line\n" * 200).encode("utf-8")
    assert len(payload) >= ncc.MIN_BYTES

    # 1. Eligible uncompressed untracked text file.
    eligible_txt = corpus / "eligible.txt"
    eligible_txt.write_bytes(payload)

    # 2. Small text file (< 4096 bytes) -> skipped_small.
    small_json = corpus / "tiny.json"
    small_json.write_text('{"ok": true}\n', encoding="utf-8")

    # 3. Non-text file (.parquet / .bin) -> ignored completely.
    non_text = corpus / "ignored.bin"
    non_text.write_bytes(payload)

    # 4. Git-tracked text file (under custom_root, not data/) -> skipped_tracked.
    tracked_csv = corpus / "tracked.csv"
    tracked_csv.write_bytes(payload)
    _git_init_and_track(tmp_path, "custom_root/tracked.csv")

    # 5. Hardlinked text files (st_nlink == 2) -> skipped_hardlink.
    hl_src = corpus / "hardlink_a.jsonl"
    hl_dst = corpus / "hardlink_b.jsonl"
    hl_src.write_bytes(payload)
    os.link(hl_src, hl_dst)

    # 6. Already-compressed file -> skipped_already_compressed.
    already_xml = corpus / "already.xml"
    already_xml.write_bytes(payload)

    # 7. Reparse directory & reparse file -> skipped_reparse (never descended).
    outside_target = tmp_path / "outside_dir"
    outside_target.mkdir()
    (outside_target / "secret_inside_reparse.html").write_bytes(payload)

    reparse_dir = corpus / "linked_subdir"
    if sys.platform == "win32":
        import _winapi

        _winapi.CreateJunction(str(outside_target), str(reparse_dir))
    else:
        reparse_dir.symlink_to(outside_target, target_is_directory=True)

    reparse_flagged_file = corpus / "cloud_placeholder.html"
    reparse_flagged_file.write_bytes(payload)

    already_abs = os.path.normcase(os.path.abspath(str(already_xml)))
    placeholder_abs = os.path.normcase(os.path.abspath(str(reparse_flagged_file)))

    def fake_allocated(path_str: str) -> int:
        if os.path.normcase(os.path.abspath(path_str)) == already_abs:
            return len(payload) // 4
        return len(payload)

    def fake_reparse(path: Path) -> bool:
        if os.path.normcase(os.path.abspath(str(path))) == placeholder_abs:
            return True
        return ncc.is_reparse_point(path)

    cfg = ncc.CompressConfig(
        repo_root=tmp_path,
        roots=("custom_root",),
        allocated_fn=fake_allocated,
        reparse_fn=fake_reparse,
    )
    tracked = ncc.git_tracked_files(tmp_path, [corpus])
    eligible, stats = ncc.collect_eligible(corpus, tracked, cfg)

    assert eligible == [eligible_txt]
    assert stats["skipped_small"] == 1
    assert stats["skipped_tracked"] == 1
    assert stats["skipped_hardlink"] == 2
    assert stats["skipped_already_compressed"] == 1
    assert stats["skipped_reparse"] == 2  # reparse_dir + cloud_placeholder.html


def test_top_level_reparse_root_is_never_walked(tmp_path: Path) -> None:
    real_dir = tmp_path / "real_corpus"
    real_dir.mkdir()
    (real_dir / "doc.txt").write_text("compressible line\n" * 400, encoding="utf-8")

    junction_root = tmp_path / "junction_corpus"
    if sys.platform == "win32":
        import _winapi

        _winapi.CreateJunction(str(real_dir), str(junction_root))
    else:
        junction_root.symlink_to(real_dir, target_is_directory=True)

    cfg = ncc.CompressConfig(repo_root=tmp_path, roots=("junction_corpus",))
    eligible, stats = ncc.collect_eligible(junction_root, set(), cfg)
    assert eligible == []
    assert stats["skipped_reparse"] == 1


def test_batch_paths_respects_file_count_and_command_char_caps(tmp_path: Path) -> None:
    paths = [tmp_path / f"item_{idx:03d}.json" for idx in range(120)]
    by_count = ncc.batch_paths(paths, max_files=50, max_cmd_chars=100_000)
    assert [len(b) for b in by_count] == [50, 50, 20]

    one_len = len(os.path.abspath(str(paths[0]))) + 3
    by_chars = ncc.batch_paths(paths[:5], max_files=50, max_cmd_chars=one_len * 2 + 1)
    assert [len(b) for b in by_chars] == [2, 2, 1]


def test_dry_run_writes_receipt_and_invokes_no_compressor(tmp_path: Path) -> None:
    corpus = tmp_path / "data" / "bronze"
    corpus.mkdir(parents=True)
    sample = corpus / "record.json"
    content = ('{"speech": "' + ("oireachtas " * 50) + '"}\n') * 20
    sample.write_text(content, encoding="utf-8")
    before_stat = sample.stat()
    before_sha = hashlib.sha256(sample.read_bytes()).hexdigest()

    receipt = tmp_path / "out" / "dry_receipt.json"
    called = False

    def forbidden_runner(cmd: list[str]) -> int:
        nonlocal called
        called = True
        return 0

    cfg = ncc.CompressConfig(
        repo_root=tmp_path,
        roots=("data/bronze",),
        dry_run=True,
        receipt_path=receipt,
        compact_runner=forbidden_runner,
        allocated_fn=lambda p: Path(p).stat().st_size,
        reparse_fn=lambda p: False,
    )
    summary = ncc.compress_corpora(cfg)
    assert not called
    assert summary["dry_run"] is True
    assert summary["totals"]["eligible_files"] == 1
    assert summary["totals"]["compressed_files"] == 0
    assert summary["totals"]["saved_bytes"] == 0
    assert receipt.is_file()
    persisted = json.loads(receipt.read_text(encoding="utf-8"))
    assert persisted["dry_run"] is True
    assert sample.stat().st_mtime_ns == before_stat.st_mtime_ns
    assert hashlib.sha256(sample.read_bytes()).hexdigest() == before_sha


def test_verification_detects_content_or_timestamp_mutation(tmp_path: Path) -> None:
    corpus = tmp_path / "corpus"
    corpus.mkdir()
    victim = corpus / "tampered.txt"
    raw = b"A" * 8192
    victim.write_bytes(raw)

    def mutating_runner(cmd: list[str]) -> int:
        # Flip 1 byte while keeping exact file size and restoring nothing else -> SHA-256 mismatch!
        target = Path(cmd[-1])
        orig_st = target.stat()
        target.write_bytes(b"B" + raw[1:])
        os.utime(target, ns=(orig_st.st_atime_ns, orig_st.st_mtime_ns))
        return 0

    receipt = tmp_path / "tamper_receipt.json"
    cfg = ncc.CompressConfig(
        repo_root=tmp_path,
        roots=("corpus",),
        receipt_path=receipt,
        compact_runner=mutating_runner,
        allocated_fn=lambda p: len(raw),
        reparse_fn=lambda p: False,
    )
    summary = ncc.compress_corpora(cfg)
    assert summary["totals"]["eligible_files"] == 1
    assert summary["totals"]["verification_mismatches"] == 1
    assert summary["totals"]["compressed_files"] == 0
    assert str(victim) in summary["roots"]["corpus"]["mismatch_samples"]

    # Also verify timestamp mutation is flagged as a verification mismatch.
    victim2 = corpus / "mtime_tampered.txt"
    victim2.write_bytes(raw)

    def mtime_mutating_runner(cmd: list[str]) -> int:
        for arg in cmd[6:]:
            p = Path(arg)
            st = p.stat()
            os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))
        return 0

    cfg2 = ncc.CompressConfig(
        repo_root=tmp_path,
        roots=("corpus",),
        compact_runner=mtime_mutating_runner,
        allocated_fn=lambda p: len(raw),
        reparse_fn=lambda p: False,
    )
    summary2 = ncc.compress_corpora(cfg2)
    assert summary2["totals"]["verification_mismatches"] == 2


def test_cli_round_trip_compresses_and_preserves_identity(tmp_path: Path) -> None:
    corpus = tmp_path / "corpus"
    corpus.mkdir()
    doc = corpus / "debate.jsonl"
    doc.write_text(('{"speaker": "Ceann Comhairle", "line": "' + ("tekst " * 80) + '"}\n') * 40, encoding="utf-8")

    st_before = doc.stat()
    sha_before = hashlib.sha256(doc.read_bytes()).hexdigest()
    receipt = tmp_path / "receipt.json"

    if sys.platform == "win32":
        rc = ncc.main(["--repo-root", str(tmp_path), "--roots", "corpus", "--receipt", str(receipt)])
        assert rc == 0
        data = json.loads(receipt.read_text(encoding="utf-8"))
        assert data["totals"]["eligible_files"] == 1
        assert data["totals"]["compressed_files"] == 1
        assert data["totals"]["verification_mismatches"] == 0
        assert data["totals"]["allocated_after_bytes"] < data["totals"]["allocated_before_bytes"]

        st_after = doc.stat()
        assert (st_after.st_dev, st_after.st_ino, st_after.st_size, st_after.st_mtime_ns, st_after.st_nlink) == (
            st_before.st_dev,
            st_before.st_ino,
            st_before.st_size,
            st_before.st_mtime_ns,
            st_before.st_nlink,
        )
        assert hashlib.sha256(doc.read_bytes()).hexdigest() == sha_before

        # Second pass: file is now already compressed and skipped idempotently.
        receipt2 = tmp_path / "receipt2.json"
        rc2 = ncc.main(["--repo-root", str(tmp_path), "--roots", "corpus", "--receipt", str(receipt2)])
        assert rc2 == 0
        data2 = json.loads(receipt2.read_text(encoding="utf-8"))
        assert data2["totals"]["eligible_files"] == 0
        assert data2["roots"]["corpus"]["skipped"]["skipped_already_compressed"] == 1
    else:
        rc = ncc.main(["--repo-root", str(tmp_path), "--roots", "corpus", "--dry-run", "--receipt", str(receipt)])
        assert rc == 0


def test_non_win32_dry_run_succeeds_and_live_run_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    corpus = tmp_path / "corpus"
    corpus.mkdir()
    doc = corpus / "debate.jsonl"
    doc.write_text(('{"speaker": "Ceann Comhairle", "line": "' + ("tekst " * 80) + '"}\n') * 40, encoding="utf-8")
    expected_size = doc.stat().st_size
    assert expected_size >= ncc.MIN_BYTES

    monkeypatch.setattr(ncc.sys, "platform", "linux")
    monkeypatch.setattr(ncc, "_KERNEL", None)

    dry_receipt = tmp_path / "linux_dry_receipt.json"
    rc = ncc.main(["--repo-root", str(tmp_path), "--roots", "corpus", "--dry-run", "--receipt", str(dry_receipt)])
    assert rc == 0
    persisted = json.loads(dry_receipt.read_text(encoding="utf-8"))
    assert persisted["dry_run"] is True
    assert persisted["totals"]["eligible_files"] == 1
    assert persisted["totals"]["allocated_before_bytes"] == expected_size
    assert persisted["totals"]["saved_bytes"] == 0

    with pytest.raises(RuntimeError, match="win32"):
        ncc.main(["--repo-root", str(tmp_path), "--roots", "corpus", "--receipt", str(tmp_path / "live_receipt.json")])
