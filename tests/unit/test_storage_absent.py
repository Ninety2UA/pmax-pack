"""deploy/lib/storage_absent.py: when a failed lease describe proves the lease absent."""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
SCRIPT = PRODUCT / "deploy/lib/storage_absent.py"
spec = importlib.util.spec_from_file_location("storage_absent", SCRIPT)
storage_absent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(storage_absent)

PREFIX = "ERROR: (gcloud.storage.objects.describe) "
URL = "gs://reports/lease-pmax_marts_verify.json"
ABSENT, NOT_PROVEN, REFUSED = 0, 1, 3


LOG_DIR = ("WARNING: Could not setup log file in /home/op/.config/gcloud/logs/2026.12.13, "
           "(PermissionError: [Errno 13] Permission denied: '/home/op/.config/gcloud/logs/2026.12.13'.\n"
           "The configuration directory may not be writable. To learn more, see "
           "https://cloud.google.com/sdk/docs/configurations#creating_a_configuration")
LOCKED = "WARNING: Could not load access token from cache: database is locked"


@pytest.mark.parametrize("url,answer,verdict", [
    (URL, f"{PREFIX}{URL} not found: 404.", ABSENT),
    (URL, f"{PREFIX}{URL} not found: 404.\n", ABSENT),
    # A dataset named 404: the number in the object's name is no status.
    ("gs://reports/lease-404.json", f"{PREFIX}gs://reports/lease-404.json not found: 404.", ABSENT),
    # Names that hold a refusal word: the matched URL is taken out first.
    ("gs://reports/lease-credentials.json",
     f"{PREFIX}gs://reports/lease-credentials.json not found: 404.", ABSENT),
    ("gs://reports-credentials/lease.json",
     f"{PREFIX}gs://reports-credentials/lease.json not found: 404.", ABSENT),
    ("gs://reports/lease-credentials.json",
     f"{PREFIX}HTTPError 403: caller does not have storage.objects.get access to "
     "gs://reports/lease-credentials.json", REFUSED),
    # Warning blocks verified in the SDK source may stand beside the line.
    (URL, f"{LOCKED}\n{PREFIX}{URL} not found: 404.", ABSENT),
    (URL, f"{LOG_DIR}\n{PREFIX}{URL} not found: 404.", ABSENT),
    # A log directory warning without its continuation, a continuation alone.
    (URL, f"{LOG_DIR.splitlines()[0]}\n{PREFIX}{URL} not found: 404.", REFUSED),
    (URL, f"{LOG_DIR.splitlines()[1]}\n{PREFIX}{URL} not found: 404.", NOT_PROVEN),
    # Any other warning, including the multi-line Python version warning.
    (URL, f"WARNING: Python 3.9 is no longer supported.\n{PREFIX}{URL} not found: 404.", NOT_PROVEN),
    (URL, "WARNING:  Python 3.9.x is no longer officially supported by the Google Cloud CLI\n"
          f"and may not function correctly. Please use Python version 3.10 and up.\n{PREFIX}{URL} not found: 404.",
     NOT_PROVEN),
    (URL, f"WARNING: retrying after 503\n{PREFIX}{URL} not found: 404.", NOT_PROVEN),
    # The fallback form never proves absence: another object, a gateway text, this object.
    (URL, f"{PREFIX}HTTPError 404: No such object: other/lease-other.json", NOT_PROVEN),
    (URL, f"{PREFIX}HTTPError 404: upstream gateway could not route the request", NOT_PROVEN),
    (URL, f"{PREFIX}HTTPError 404: No such object: reports/lease-pmax_marts_verify.json", NOT_PROVEN),
    # The right line and a second error, a timestamped line, a line split in two.
    (URL, f"{PREFIX}{URL} not found: 404.\nERROR: connection reset", NOT_PROVEN),
    (URL, f"{PREFIX}HTTPError 404: No such object: reports/lease-pmax_marts_verify.json\n"
          "ERROR: connection reset", NOT_PROVEN),
    (URL, f"2026-12-13 10:00:00,000 {PREFIX}{URL} not found: 404.", NOT_PROVEN),
    (URL, f"{PREFIX}{URL} not found:\n404.\n", NOT_PROVEN),
    (URL, f"  {PREFIX}{URL} not found: 404.", NOT_PROVEN),
    # A retry status whose message mentions 404.
    (URL, f"{PREFIX}HTTPError 503: issue 404, please retry", NOT_PROVEN),
    # A refusal that mentions an unrelated 404, and one whose names hold "HTTPError".
    (URL, f"{PREFIX}HTTPError 403: caller does not have storage.objects.get access, see 404", REFUSED),
    ("gs://reports/lease-HTTPError.json",
     f"{PREFIX}HTTPError 403: caller does not have storage.objects.get access to "
     "gs://reports/lease-HTTPError.json", REFUSED),
    (URL, f"{PREFIX}HTTPError 401: Anonymous caller", REFUSED),
    (URL, f"{PREFIX}{URL} not found: 404. PERMISSION_DENIED", REFUSED),
    (URL, f"{PREFIX}{URL} not found: 404.\nERROR: Reauthentication required.", REFUSED),
    # A bucket or project that holds 404, on an answer that is no not-found.
    ("gs://reports-404/lease.json", f"{PREFIX}connection reset reading gs://reports-404/lease.json", NOT_PROVEN),
    ("gs://reports/lease.json", f"{PREFIX}project-404 billing disabled", NOT_PROVEN),
    # Not found for another object, two errors, an unknown form, nothing at all.
    (URL, f"{PREFIX}gs://reports/lease.json not found: 404.", NOT_PROVEN),
    (URL, f"{PREFIX}{URL} not found: 404.\n{PREFIX}HTTPError 500: backend", NOT_PROVEN),
    (URL, "ERROR: 404 NotFoundException", NOT_PROVEN),
    (URL, "", NOT_PROVEN),
])
def test_only_the_not_found_answer_for_the_object_proves_it_absent(url, answer, verdict):
    assert storage_absent.classify(url, answer) == verdict


def test_the_script_answers_by_exit_status(tmp_path):
    errors = tmp_path / "read.err"
    for answer, verdict in ((f"{PREFIX}{URL} not found: 404.", ABSENT),
                            (f"{PREFIX}HTTPError 403: denied", REFUSED),
                            (f"{PREFIX}HTTPError 503: issue 404", NOT_PROVEN)):
        errors.write_text(answer)
        result = subprocess.run([sys.executable, str(SCRIPT), URL, str(errors)], capture_output=True, text=True)
        assert result.returncode == verdict, answer
    result = subprocess.run([sys.executable, str(SCRIPT), URL, str(tmp_path / "missing.err")],
                            capture_output=True, text=True)
    assert result.returncode == NOT_PROVEN


def test_the_operator_check_and_the_idle_check_use_this_parser():
    operations = (PRODUCT / "docs/operations.md").read_text(encoding="utf-8")
    deploy = (PRODUCT / "deploy/deploy.sh").read_text(encoding="utf-8")
    for lease, errors in (('"gs://$REPORT_BUCKET/lease.json"', '"$EVIDENCE_SCRATCH/lease-read.err"'),
                          ('"$VERIFY_LEASE"', '"$EVIDENCE_SCRATCH/verify-lease-read.err"')):
        call = f"elif uv run python deploy/lib/storage_absent.py {lease} \\\n    {errors}; then"
        assert call in operations, call
    assert deploy.count("storage_answer_absent ") == 2
    pinned = "CLOUDSDK_CORE_CONSOLE_LOG_FORMAT=standard"
    assert deploy.count(f"{pinned} gcloud storage objects describe ") == 2
    assert operations.count(f"if {pinned} \\\n  gcloud storage objects describe ") == 2
    for text in (operations, deploy):
        assert not re.search(r"grep[^\n]*404", text)
