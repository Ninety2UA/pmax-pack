#!/usr/bin/env bash
# Audits the exact locked versions, every dependency group included, against
# the PyPI advisory feed. The auditor itself comes from the locked, hashed
# `audit` group in uv.lock. Only package names and versions leave the machine.
# An export or service failure fails the audit, as a finding does.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
requirements="$(mktemp "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/pmax-pack-locked-requirements.XXXXXX")"
uv export --quiet --locked --all-groups --no-emit-project --format requirements.txt --output-file "$requirements"
grep -q '==' "$requirements" || { echo "dependency audit: the lockfile export is empty" >&2; exit 1; }
uv run --locked --only-group audit pip-audit --requirement "$requirements" --require-hashes --disable-pip --progress-spinner off
