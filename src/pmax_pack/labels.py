"""BigQuery job-label safety.

BigQuery label values allow only lowercase letters, digits, underscores, and
hyphens, at most 63 characters (verified live 2026-08-27: an ISO timestamp with
uppercase T and Z in a run id was rejected with HTTP 400). The ledger keeps the
true run id; only the label copy is normalised.
"""
from __future__ import annotations

import os
import re

_INVALID = re.compile(r"[^a-z0-9_-]")


def label_value(value: str) -> str:
    """Return ``value`` normalised to a valid BigQuery label value."""
    lowered = _INVALID.sub("-", str(value).lower())
    return lowered[:63]


def tagged_run_id(base: str) -> str:
    """``base``, plus the supplied ``PMAX_RUN_ID`` cut so that the whole id fits a label value."""
    supplied = os.environ.get("PMAX_RUN_ID")
    if not supplied:
        return base
    return f"{base}-{label_value(supplied)[:63 - len(base) - 1]}"


def job_labels(run_id: str, env: str, stage: str) -> dict[str, str]:
    """Build job labels with a validated environment and normalized run ID."""
    if env not in {"prod", "verify", "parity", "ci"}:
        raise ValueError("env must be prod, verify, parity, or ci")
    return {"app": "pmax", "env": env, "run_id": label_value(run_id), "stage": stage}
