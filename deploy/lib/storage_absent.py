"""Decide from a failed `gcloud storage objects describe` whether the object is absent.

Usage: storage_absent.py URL ERROR_FILE

ERROR_FILE holds the standard error of `gcloud storage objects describe URL`
that exited non-zero, run with CLOUDSDK_CORE_CONSOLE_LOG_FORMAT=standard so no
line carries a timestamp. Exit 0 means the answer proves the object absent, 3
that the read was refused (permission or authentication), 1 that absence is
not proven. The ladder's idle check and the operator's check in
docs/operations.md both use it, so the two decide alike.

The answer is judged line by line. Absent needs exactly one diagnostic line,
complete, and it must be the Cloud SDK's not-found line for this very object:

    ERROR: (gcloud.storage.objects.describe) gs://BUCKET/OBJECT not found: 404.

The SDK prints that form whenever the failed request named the object, which
a describe always does, for a missing object and for a missing bucket alike
(googlecloudsdk/api_lib/storage/errors.py, GcsNotFoundError). Its fallback
form, `HTTPError 404: MESSAGE`, carries a server message whose exact texts
are not documented, so it never proves absence.

Beside that line only warning blocks whose text comes from the SDK source may
stand: the access token cache warnings of googlecloudsdk/core/credentials/
creds.py for a locked cache, and the two-line log directory warning of
googlecloudsdk/core/log.py. Any other line, a second ERROR line or an unknown
one, leaves absence unproven.

A refusal is read first, over every line, with the requested URL taken out,
so a bucket, object or dataset name that holds a refusal word or a number is
never read as one.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

PREFIX = "ERROR: (gcloud.storage.objects.describe) "
ABSENT, NOT_PROVEN, REFUSED = 0, 1, 3

STATUS = re.compile(r"HTTPError ([0-9]{3}):|not found: ([0-9]{3})\.")
REFUSAL = re.compile(
    r"PERMISSION_DENIED|UNAUTHENTICATED|access denied|permission denied|does not have permission"
    r"|does not have storage\.|Reauthentication|credentials", re.IGNORECASE)

CACHE_WARNINGS = (
    "WARNING: Could not initialize access token cache schema: database is locked",
    "WARNING: Could not load access token from cache: database is locked",
    "WARNING: Could not store access token in cache: database is locked",
)
LOG_DIR_WARNING = re.compile(r"WARNING: Could not setup log file in \S.*, \([A-Za-z]+Error: .*\.")
LOG_DIR_CONTINUATION = (
    "The configuration directory may not be writable. To learn more, see "
    "https://cloud.google.com/sdk/docs/configurations#creating_a_configuration")


def statuses(text: str) -> list[str]:
    return [first or second for first, second in STATUS.findall(text)]


def diagnostics(lines: list[str]) -> list[str] | None:
    """The lines left once the known SDK warning blocks are set aside, or None
    when a warning block is broken."""
    left, index = [], 0
    while index < len(lines):
        line = lines[index]
        if line in CACHE_WARNINGS:
            index += 1
        elif LOG_DIR_WARNING.fullmatch(line):
            if index + 1 >= len(lines) or lines[index + 1] != LOG_DIR_CONTINUATION:
                return None
            index += 2
        else:
            left.append(line)
            index += 1
    return left


def classify(url: str, answer: str) -> int:
    lines = [line.rstrip("\r") for line in answer.split("\n")]
    while lines and lines[-1] == "":
        lines.pop()
    left = diagnostics(lines)
    judged = left if left is not None else lines
    for line in judged:
        unnamed = line.replace(url, "")
        if any(code in ("401", "403") for code in statuses(unnamed)) or REFUSAL.search(unnamed):
            return REFUSED
    if left is not None and left == [f"{PREFIX}{url} not found: 404."]:
        return ABSENT
    return NOT_PROVEN


def main(argv: list[str]) -> int:
    if len(argv) != 2 or not argv[0].startswith("gs://"):
        print("usage: storage_absent.py gs://BUCKET/OBJECT ERROR_FILE", file=sys.stderr)
        return 2
    try:
        answer = Path(argv[1]).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return NOT_PROVEN
    return classify(argv[0], answer)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
