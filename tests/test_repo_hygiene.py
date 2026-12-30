"""Phase 4: tracked files contain no personal paths, emails, secrets files, data files or big files.

Runs in CI on every push, so a mistake is caught before it spreads. It checks the files Git tracks
now; the one-off history check before publishing is described in docs/SETUP.md.
"""

import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
MAX_BYTES = 1_000_000
# Built from pieces so this file does not match its own patterns.
PERSONAL = [re.compile(p) for p in ("/" + "Users/", "/" + "home/[a-z]", "/private/" + "tmp", "as-" + "mac")]
# Bounded repeats keep the scan linear; unbounded ones backtrack badly on long text without an "@".
EMAIL = re.compile(r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,253}\.[A-Za-z]{2,24}")
ALLOWED_EMAILS = {"noreply@anthropic.com"}
FORBIDDEN_SUFFIXES = (".duckdb", ".wal", ".env", ".pem", ".key")
PARQUET_ALLOWED_IN = "tests/fixtures/"


def tracked_files() -> list[str]:
    """Files Git tracks, plus new files that are not ignored (they would be committed next)."""
    try:
        out = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"], cwd=ROOT, capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("not a git checkout")
    return [line for line in out.splitlines() if line]


def text_of(path: str) -> str | None:
    if (ROOT / path).stat().st_size > MAX_BYTES:
        return None  # reported as too large by the other test
    data = (ROOT / path).read_bytes()
    if b"\0" in data[:8000]:
        return None  # binary
    return data.decode("utf-8", errors="replace")


def test_no_personal_paths_or_emails():
    problems = []
    for path in tracked_files():
        text = text_of(path)
        if text is None:
            continue
        for pattern in PERSONAL:
            if pattern.search(text):
                problems.append(f"{path}: matches {pattern.pattern}")
        for email in set(EMAIL.findall(text)) - ALLOWED_EMAILS:
            problems.append(f"{path}: email address {email}")
    assert problems == []


def test_no_data_secret_or_large_files():
    problems = []
    for path in tracked_files():
        name = Path(path).name
        if name.endswith(FORBIDDEN_SUFFIXES) or name.startswith(".env"):
            problems.append(f"{path}: this kind of file must never be committed")
        if name.endswith(".parquet") and not path.startswith(PARQUET_ALLOWED_IN):
            problems.append(f"{path}: data files belong in data/, which Git ignores")
        if (ROOT / path).stat().st_size > MAX_BYTES:
            problems.append(f"{path}: larger than 1 MB")
    assert problems == []
