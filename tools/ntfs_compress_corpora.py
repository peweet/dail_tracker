"""Verified transparent Windows WOF/LZX compression for local uncompressed text corpora.

Never modifies file content, paths, timestamps, or git-tracked files; never follows symlinks,
junctions, or reparse points; refuses hardlinks (st_nlink != 1). Verifies SHA-256, logical byte
size, inode/device, link count, and mtime_ns before and after every batch and writes a JSON receipt.
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

TEXT_EXTS = frozenset({".txt", ".csv", ".json", ".xml", ".html", ".jsonl"})
MIN_BYTES = 4096
MAX_BATCH_FILES = 50
MAX_CMD_CHARS = 22_000
DEFAULT_ROOTS = ("data/bronze", "data/silver", "data/_sandbox")
FILE_ATTRIBUTE_REPARSE_POINT = 0x400
INVALID_FILE_ATTRIBUTES = 0xFFFFFFFF

_KERNEL: Any = None


def _get_kernel() -> Any:
    global _KERNEL
    if _KERNEL is not None:
        return _KERNEL
    if sys.platform != "win32":
        raise RuntimeError("Windows kernel32 WOF/NTFS APIs require win32.")
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetFileAttributesW.argtypes = [wintypes.LPCWSTR]
    kernel.GetFileAttributesW.restype = wintypes.DWORD
    kernel.GetCompressedFileSizeW.argtypes = [wintypes.LPCWSTR, ctypes.POINTER(wintypes.DWORD)]
    kernel.GetCompressedFileSizeW.restype = wintypes.DWORD
    _KERNEL = kernel
    return kernel


def allocated_bytes(path_str: str) -> int:
    if sys.platform != "win32":
        return os.stat(path_str, follow_symlinks=False).st_size
    from ctypes import wintypes

    kernel = _get_kernel()
    hi = wintypes.DWORD(0)
    ctypes.set_last_error(0)
    lo = kernel.GetCompressedFileSizeW(path_str, ctypes.byref(hi))
    err = ctypes.get_last_error()
    if lo == INVALID_FILE_ATTRIBUTES and err:
        raise ctypes.WinError(err)
    return (int(hi.value) << 32) | int(lo)


def sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def is_reparse_point(path: Path) -> bool:
    if path.is_symlink() or (hasattr(path, "is_junction") and path.is_junction()):
        return True
    if sys.platform != "win32":
        return False
    kernel = _get_kernel()
    attr = int(kernel.GetFileAttributesW(os.path.abspath(str(path))))
    return attr == INVALID_FILE_ATTRIBUTES or bool(attr & FILE_ATTRIBUTE_REPARSE_POINT)


def _norm_abs(path: Path | str) -> str:
    return os.path.normcase(os.path.abspath(str(path)))


@dataclass(frozen=True)
class FileSnapshot:
    dev: int
    ino: int
    size: int
    mtime_ns: int
    nlink: int
    sha256: str
    allocated: int

    def same_identity(self, other: FileSnapshot) -> bool:
        return (self.dev, self.ino, self.size, self.mtime_ns, self.nlink, self.sha256) == (
            other.dev,
            other.ino,
            other.size,
            other.mtime_ns,
            other.nlink,
            other.sha256,
        )


@dataclass
class RootCounters:
    eligible_files: int = 0
    compressed_files: int = 0
    no_reduction_files: int = 0
    refused_files: int = 0
    verification_mismatches: int = 0
    logical_bytes: int = 0
    allocated_before_bytes: int = 0
    allocated_after_bytes: int = 0
    mismatch_samples: list[str] = field(default_factory=list)

    def record_mismatch(self, path: Path) -> None:
        self.verification_mismatches += 1
        if len(self.mismatch_samples) < 10:
            self.mismatch_samples.append(str(path))

    def accumulate_into(self, totals: RootCounters) -> None:
        totals.eligible_files += self.eligible_files
        totals.compressed_files += self.compressed_files
        totals.no_reduction_files += self.no_reduction_files
        totals.refused_files += self.refused_files
        totals.verification_mismatches += self.verification_mismatches
        totals.logical_bytes += self.logical_bytes
        totals.allocated_before_bytes += self.allocated_before_bytes
        totals.allocated_after_bytes += self.allocated_after_bytes

    def to_dict(self, *, include_samples: bool = False) -> dict[str, Any]:
        saved = self.allocated_before_bytes - self.allocated_after_bytes
        pct = round(100.0 * saved / self.allocated_before_bytes, 2) if self.allocated_before_bytes else 0.0
        out: dict[str, Any] = {
            "eligible_files": self.eligible_files,
            "compressed_files": self.compressed_files,
            "no_reduction_files": self.no_reduction_files,
            "refused_files": self.refused_files,
            "verification_mismatches": self.verification_mismatches,
        }
        if include_samples:
            out["mismatch_samples"] = list(self.mismatch_samples)
        out.update(
            {
                "logical_bytes": self.logical_bytes,
                "allocated_before_bytes": self.allocated_before_bytes,
                "allocated_after_bytes": self.allocated_after_bytes,
                "saved_bytes": saved,
                "reduction_pct": pct,
            }
        )
        return out


@dataclass(frozen=True)
class CompressConfig:
    repo_root: Path
    roots: tuple[str, ...] = DEFAULT_ROOTS
    dry_run: bool = False
    receipt_path: Path | None = None
    compact_runner: Callable[[list[str]], int] | None = None
    allocated_fn: Callable[[str], int] = allocated_bytes
    reparse_fn: Callable[[Path], bool] = is_reparse_point


def _default_compact_runner(cmd: list[str]) -> int:
    return subprocess.run(cmd, capture_output=True, timeout=300, check=False).returncode


def _compact_exe_path() -> str:
    sys_root = os.environ.get("SYSTEMROOT", r"C:\Windows")
    return str(Path(sys_root) / "System32" / "compact.exe")


def git_tracked_files(repo_root: Path, root_paths: Sequence[Path]) -> set[str]:
    clean_env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    seen_toplevels: set[str] = set()
    tracked: set[str] = set()
    candidates = [repo_root, *root_paths]
    for candidate in candidates:
        probe_dir = candidate if candidate.is_dir() else candidate.parent
        if not probe_dir.exists():
            continue
        top_proc = subprocess.run(
            ["git", "-C", str(probe_dir), "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=clean_env,
            check=False,
        )
        if top_proc.returncode != 0:
            continue
        toplevel = Path(top_proc.stdout.strip())
        top_key = _norm_abs(toplevel)
        if top_key in seen_toplevels:
            continue
        seen_toplevels.add(top_key)
        ls_proc = subprocess.run(
            ["git", "-C", str(toplevel), "ls-files", "-z"],
            capture_output=True,
            env=clean_env,
            check=False,
        )
        if ls_proc.returncode != 0:
            continue
        for raw in ls_proc.stdout.split(b"\0"):
            if raw:
                tracked.add(_norm_abs(toplevel / os.fsdecode(raw)))
    return tracked


def _new_skip_stats() -> dict[str, int]:
    return {
        "skipped_small": 0,
        "skipped_already_compressed": 0,
        "skipped_tracked": 0,
        "skipped_hardlink": 0,
        "skipped_reparse": 0,
    }


def _skip_reason(path: Path, tracked: set[str], config: CompressConfig) -> str | None:
    if _norm_abs(path) in tracked:
        return "skipped_tracked"
    if config.reparse_fn(path):
        return "skipped_reparse"
    try:
        st = path.stat(follow_symlinks=False)
    except OSError:
        return "unreadable"
    reason: str | None = None
    if st.st_nlink != 1:
        reason = "skipped_hardlink"
    elif st.st_size < MIN_BYTES:
        reason = "skipped_small"
    elif config.allocated_fn(os.path.abspath(str(path))) < st.st_size * 0.9:
        reason = "skipped_already_compressed"
    return reason


def _inspect_candidate(
    path: Path,
    tracked: set[str],
    config: CompressConfig,
    stats: dict[str, int],
) -> bool:
    if path.suffix.lower() not in TEXT_EXTS:
        return False
    reason = _skip_reason(path, tracked, config)
    if reason is None:
        return True
    if reason in stats:
        stats[reason] += 1
    return False


def collect_eligible(
    root: Path,
    tracked: set[str],
    config: CompressConfig,
) -> tuple[list[Path], dict[str, int]]:
    eligible: list[Path] = []
    stats = _new_skip_stats()
    if root.is_symlink() or (hasattr(root, "is_junction") and root.is_junction()):
        stats["skipped_reparse"] += 1
        return eligible, stats
    if not root.exists():
        return eligible, stats
    if config.reparse_fn(root):
        stats["skipped_reparse"] += 1
        return eligible, stats

    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        keep: list[str] = []
        for dn in sorted(dirnames):
            if config.reparse_fn(dp / dn):
                stats["skipped_reparse"] += 1
            else:
                keep.append(dn)
        dirnames[:] = keep

        for fn in sorted(filenames):
            candidate = dp / fn
            if _inspect_candidate(candidate, tracked, config, stats):
                eligible.append(candidate)
    return eligible, stats


def batch_paths(
    paths: Sequence[Path],
    max_files: int = MAX_BATCH_FILES,
    max_cmd_chars: int = MAX_CMD_CHARS,
) -> list[list[Path]]:
    batches: list[list[Path]] = []
    cur: list[Path] = []
    cur_len = 0
    for path in paths:
        add = len(os.path.abspath(str(path))) + 3
        if cur and (len(cur) >= max_files or cur_len + add > max_cmd_chars):
            batches.append(cur)
            cur = []
            cur_len = 0
        cur.append(path)
        cur_len += add
    if cur:
        batches.append(cur)
    return batches


def _snapshot(path: Path, allocated_fn: Callable[[str], int]) -> tuple[str, FileSnapshot]:
    abs_path = os.path.abspath(str(path))
    st = path.stat(follow_symlinks=False)
    return abs_path, FileSnapshot(
        dev=st.st_dev,
        ino=st.st_ino,
        size=st.st_size,
        mtime_ns=st.st_mtime_ns,
        nlink=st.st_nlink,
        sha256=sha256_file(path),
        allocated=allocated_fn(abs_path),
    )


def _measure_dry_run(eligible: Sequence[Path], config: CompressConfig, counters: RootCounters) -> None:
    for path in eligible:
        abs_path = os.path.abspath(str(path))
        st = path.stat(follow_symlinks=False)
        alloc = config.allocated_fn(abs_path)
        counters.logical_bytes += st.st_size
        counters.allocated_before_bytes += alloc
        counters.allocated_after_bytes += alloc


def _compress_batch(
    batch: Sequence[Path],
    runner: Callable[[list[str]], int],
    config: CompressConfig,
    counters: RootCounters,
) -> None:
    pre = [(path, *_snapshot(path, config.allocated_fn)) for path in batch]
    cmd = [_compact_exe_path(), "/C", "/F", "/A", "/EXE:LZX", "/Q", *[item[1] for item in pre]]
    returncode = runner(cmd)

    for path, _abs_path, before in pre:
        _after_abs, after = _snapshot(path, config.allocated_fn)
        counters.logical_bytes += before.size
        counters.allocated_before_bytes += before.allocated
        counters.allocated_after_bytes += after.allocated
        if not before.same_identity(after):
            counters.record_mismatch(path)
        elif after.allocated < before.allocated:
            counters.compressed_files += 1
        elif returncode != 0:
            counters.refused_files += 1
        else:
            counters.no_reduction_files += 1


def _resolve_root(repo_root: Path, raw_root: str) -> Path:
    candidate = Path(raw_root)
    return candidate if candidate.is_absolute() else repo_root / candidate


def compress_corpora(config: CompressConfig) -> dict[str, Any]:
    if not config.dry_run and config.compact_runner is None and sys.platform != "win32":
        raise RuntimeError("Live WOF compression requires Windows (win32).")
    root_pairs = [(raw, _resolve_root(config.repo_root, raw)) for raw in config.roots]
    tracked = git_tracked_files(config.repo_root, [pair[1] for pair in root_pairs])
    runner = config.compact_runner or _default_compact_runner

    free_before = shutil.disk_usage(config.repo_root).free
    started = time.perf_counter()
    roots_summary: dict[str, Any] = {}
    totals = RootCounters()

    for label, root_path in root_pairs:
        t0 = time.perf_counter()
        eligible, skip_stats = collect_eligible(root_path, tracked, config)
        counters = RootCounters(eligible_files=len(eligible))
        if config.dry_run:
            _measure_dry_run(eligible, config, counters)
        else:
            batches = batch_paths(eligible)
            for batch in batches:
                _compress_batch(batch, runner, config, counters)
        root_entry = counters.to_dict(include_samples=True)
        root_entry["elapsed_s"] = round(time.perf_counter() - t0, 2)
        root_entry["skipped"] = skip_stats
        roots_summary[label] = root_entry
        counters.accumulate_into(totals)

    free_after = shutil.disk_usage(config.repo_root).free
    summary: dict[str, Any] = {
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "algorithm": "WOF/LZX (compact.exe /C /F /A /EXE:LZX /Q)",
        "dry_run": config.dry_run,
        "elapsed_s": round(time.perf_counter() - started, 2),
        "free_bytes_before": free_before,
        "free_bytes_after": free_after,
        "free_bytes_delta": free_after - free_before,
        "roots": roots_summary,
        "totals": totals.to_dict(include_samples=False),
    }
    if config.receipt_path is not None:
        config.receipt_path.parent.mkdir(parents=True, exist_ok=True)
        config.receipt_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=None,
        help="Repository root directory (defaults to current working directory).",
    )
    parser.add_argument(
        "--roots",
        nargs="+",
        default=list(DEFAULT_ROOTS),
        help="Target corpus directories relative to --repo-root (or absolute paths).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect and report eligible uncompressed text files without invoking compact.exe.",
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=None,
        help="Output JSON receipt path (defaults to <repo-root>/ntfs_compression_receipt.json when not --dry-run).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    repo_root = (args.repo_root or Path.cwd()).resolve()
    receipt_path: Path | None = args.receipt
    if receipt_path is None and not args.dry_run:
        receipt_path = repo_root / "ntfs_compression_receipt.json"

    config = CompressConfig(
        repo_root=repo_root,
        roots=tuple(args.roots),
        dry_run=bool(args.dry_run),
        receipt_path=receipt_path,
    )
    summary = compress_corpora(config)
    totals = summary["totals"]
    mode = "DRY-RUN" if config.dry_run else "DONE"
    print(
        f"{mode}: eligible={totals['eligible_files']} compressed={totals['compressed_files']} "
        f"mismatches={totals['verification_mismatches']} saved_bytes={totals['saved_bytes']}",
        flush=True,
    )
    return 1 if totals["verification_mismatches"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
