#!/usr/bin/env bash
# Scrubbed export of this product folder to a git target, as a release branch.
# Test only against a local bare repository. Never pass a GitHub URL from CI.
# A release pushes release/<version> on top of the target's main and never
# rewrites main or forces any push; the pull request merges it.
# Export is built from TRACKED files only (git ls-files), never a working-tree
# rsync, so untracked and ignored files cannot be exported.
set -euo pipefail

usage() {
  echo "usage: publish.sh --target <git-url-or-path> [--mode release] --version vX.Y.Z --terms <path> [--dry-run]" >&2
  exit 2
}

TARGET=""
MODE="release"
VERSION=""
TERMS=""
DRY_RUN=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --target)
      TARGET="${2:-}"
      shift 2
      ;;
    --mode)
      MODE="${2:-}"
      shift 2
      ;;
    --version)
      VERSION="${2:-}"
      shift 2
      ;;
    --terms)
      TERMS="${2:-}"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h|--help)
      usage
      ;;
    *)
      usage
      ;;
  esac
done

[[ -n "$TARGET" && -n "$VERSION" && -n "$TERMS" ]] || usage
# Make flags a caller exports (a dry run, ignored errors, a job server, extra
# makefiles) would let both make calls below exit 0 without running or checking
# their recipes, and an env file a nested `uv run` reads could narrow a run.
# Both make calls also name the real uv, so an exported UV cannot replace it.
unset MAKEFLAGS MFLAGS MAKELEVEL GNUMAKEFLAGS MAKEFILES UV_ENV_FILE
export UV_NO_ENV_FILE=1
# Release is the only mode; --mode release stays accepted for existing callers.
if [[ "$MODE" != "release" ]]; then
  usage
fi

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SCRUB="$ROOT/scripts/scrub_check.py"
EXCLUDE="$ROOT/scripts/publish-exclude.txt"
INCLUDE="$ROOT/scripts/publish-include.txt"
FILTER="$ROOT/scripts/publish_filter.py"

if [[ ! -f "$SCRUB" || ! -f "$EXCLUDE" || ! -f "$INCLUDE" || ! -f "$FILTER" ]]; then
  echo "publish.sh: missing scrub_check.py, publish-exclude.txt, publish-include.txt, or publish_filter.py" >&2
  exit 2
fi

if command -v python3.12 >/dev/null 2>&1; then
  PY=python3.12
else
  PY=python3
fi

# Validate terms before any git operation (empty/missing = exit 1).
if [[ ! -f "$TERMS" ]]; then
  echo "publish.sh: terms file missing: $TERMS" >&2
  exit 1
fi
EMPTY="$(mktemp -d "${TMPDIR:-/tmp}/pmax-pack-terms.XXXXXX")"
set +e
"$PY" "$SCRUB" --require-terms --terms "$TERMS" "$EMPTY"
TERMS_RC=$?
set -e
rm -rf "$EMPTY"
if [[ "$TERMS_RC" -ne 0 ]]; then
  exit "$TERMS_RC"
fi

if ! git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  echo "publish.sh: product folder is not inside a git work tree" >&2
  exit 1
fi

PORCELAIN="$(git -C "$ROOT" status --porcelain --untracked-files=no -- . || true)"
if [[ -n "$PORCELAIN" ]]; then
  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "publish.sh: warning: uncommitted changes to tracked files; dry-run continues" >&2
  else
    echo "publish.sh: refusing: uncommitted changes to tracked files" >&2
    exit 1
  fi
fi

EXPORT="$(mktemp -d "${TMPDIR:-/tmp}/pmax-pack-export.XXXXXX")"
WORK=""
GATES=""
cleanup() {
  rm -rf "$EXPORT"
  if [[ -n "$WORK" ]]; then
    rm -rf "$WORK"
  fi
  if [[ -n "$GATES" ]]; then
    rm -rf "$GATES"
  fi
}
trap cleanup EXIT

git -C "$ROOT" ls-files -z -- . | "$PY" "$FILTER" --exclude "$EXCLUDE" --include "$INCLUDE" \
  --src "$ROOT" --dst "$EXPORT"

"$PY" "$SCRUB" --require-terms --terms "$TERMS" "$EXPORT"

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "EXPORT_TREE:"
  (cd "$EXPORT" && find . -print | sort)
  exit 0
fi

git_ident() {
  git -C "$1" \
    -c user.email="pmax-pack@ninety2.example" \
    -c user.name="pmax-pack publish" \
    "${@:2}"
}

# Every push is preceded by `make -j4 gates`, the command CI runs, inside the
# exported tree, so what lands on the target is what passed. The gates run in a throwaway git copy of
# the export (the public repository is a git checkout), never in the export
# itself, so the virtualenv and caches they create cannot reach the push.
# A dry run exits above and never runs them.
if ! command -v make >/dev/null 2>&1; then
  echo "publish.sh: refusing: make is not installed, so the gates cannot run" >&2
  exit 1
fi
# A reported security hole in a locked version fails the public CI, so it
# refuses the push here, in seconds and before the long checks.
echo "publish: auditing the locked versions" >&2
if ! (cd "$ROOT" && make UV=uv audit </dev/null); then
  echo "publish.sh: refusing: the dependency audit failed; nothing was pushed" >&2
  exit 1
fi
# The harness cases that check out an earlier release's source by its commit
# skip in the export, which has no history, so they run first here in the
# source tree, where they must run: a skip or a failure refuses the push.
echo "publish: running the history cases in the source tree" >&2
if ! (cd "$ROOT" && make UV=uv history-cases </dev/null); then
  echo "publish.sh: refusing: the history cases failed or skipped in the source tree; nothing was pushed" >&2
  exit 1
fi
GATES="$(mktemp -d "${TMPDIR:-/tmp}/pmax-pack-gates.XXXXXX")"
cp -R "$EXPORT/." "$GATES/"
git -C "$GATES" init -q --initial-branch=main
git -C "$GATES" add -A
git_ident "$GATES" commit -q -m "pmax-pack gates ${VERSION}"
# The parts of the gates start side by side, so the environment is built before
# them, as CI does, and not by whichever part comes first.
if ! (cd "$GATES" && uv sync --locked </dev/null); then
  echo "publish.sh: refusing: uv sync --locked failed inside the exported tree; nothing was pushed" >&2
  exit 1
fi
echo "publish: running make gates inside the exported tree" >&2
if ! (cd "$GATES" && make UV=uv -j4 gates </dev/null); then
  echo "publish.sh: refusing: make gates failed inside the exported tree; nothing was pushed" >&2
  exit 1
fi

WORK="$(mktemp -d "${TMPDIR:-/tmp}/pmax-pack-release.XXXXXX")"
BRANCH="release/${VERSION}"
# A second publish of the same version lands as a further commit on the
# existing release branch (fast-forward), so an open PR simply re-runs CI.
if ! git clone --branch "$BRANCH" "$TARGET" "$WORK" 2>/dev/null; then
  rm -rf "$WORK"
  mkdir -p "$WORK"
  git clone --branch main "$TARGET" "$WORK"
  git -C "$WORK" checkout -b "$BRANCH"
fi
rsync -a --delete --exclude .git "$EXPORT/" "$WORK/"
git -C "$WORK" add -A
if git -C "$WORK" diff --cached --quiet; then
  echo "publish: export identical to $BRANCH head; nothing to commit" >&2
else
  git_ident "$WORK" commit -q -m "pmax-pack release ${VERSION}"
fi
git -C "$WORK" push -u "$TARGET" "$BRANCH"
echo "published $BRANCH at $(git -C "$WORK" rev-parse HEAD)"
echo "gh pr create --base main --head ${BRANCH} --title \"Release ${VERSION}\" --body \"Release ${VERSION}\""
