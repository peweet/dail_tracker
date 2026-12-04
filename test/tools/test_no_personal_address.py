"""No tracked Python file holds a personal mail address.

The operator's contact address reaches publishers only through DAIL_CONTACT_EMAIL, which
services/http_engine.py reads. A literal one in code ships the address in a public repo, and
it also makes every shell command that names the file a refused call for the coding assistant
(the pilot A/B run of 2026-12-04 lost two attempts that way).
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PERSONAL_ADDRESS = re.compile(
    r"[\w.+-]+@(?:gmail|googlemail|outlook|hotmail|live|yahoo|icloud|me|proton|protonmail|eircom)"
    r"\.(?:com|net|ie|me|co\.uk)\b",
    re.IGNORECASE,
)


def _tracked_python_files() -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z", "--", "*.py"],
        cwd=ROOT,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=True,
    ).stdout.decode("utf-8")
    return [name for name in out.split("\0") if name]


def test_the_pattern_catches_a_personal_address():
    # Built from parts so this file holds no address itself.
    line = 'USER_AGENT = "bot (mailto:' + "someone" + "@" + 'gmail.com)"'
    assert PERSONAL_ADDRESS.search(line)
    assert not PERSONAL_ADDRESS.search('"mailto:jane.doe@oireachtas.ie"')


def test_no_tracked_python_file_holds_a_personal_address():
    files = _tracked_python_files()
    assert len(files) > 500, f"git ls-files listed only {len(files)} Python files"
    hits = [
        name
        for name in files
        if (ROOT / name).is_file()
        and PERSONAL_ADDRESS.search((ROOT / name).read_text(encoding="utf-8", errors="replace"))
    ]
    assert not hits, f"personal address in {hits}: read it from DAIL_CONTACT_EMAIL via services.http_engine"
