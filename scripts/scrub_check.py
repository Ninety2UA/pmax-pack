#!/usr/bin/env python3
"""Fail-closed credential and client-term scan for pmax-pack.

Mirrors check_secrets.py's shape (exit 0 clean, 1 on a hit, 2 on usage).
Pattern lists are imported from src/pmax_pack/redact.py (one source of
truth). Scans every text file under a path plus a filename denylist.
Output names file, line, and the pattern class, never the matched value.

A file that is not valid UTF-8 (an image, an archive, a file with one stray
byte) gets the same secret, credential, field, assignment and private-term
checks on a lossy UTF-8 decode, plus a private-term search in UTF-16 LE and
UTF-16 BE at both byte alignments. A PNG also has its tEXt, zTXt and iTXt
text chunks decoded (zTXt and compressed iTXt inflated) and checked like
text. What the scrub still cannot see: text drawn into pixels (IDAT image
data, WebP and JPEG pictures), text inside other compressed containers
(zip, gzip, compressed PDF streams, WebP or JPEG metadata blocks), base64 or
otherwise encoded payloads, and encodings other than UTF-8 and UTF-16.
Published images therefore still need an eye on what they show.

Usage:
    python3 scripts/scrub_check.py PATH
    python3 scripts/scrub_check.py PATH --terms PATH
    python3 scripts/scrub_check.py PATH --require-terms --terms PATH

A term matches as a case-folded substring. A term that is a figure, such as
1,234.56, matches as a whole number only, so the term list can hold the
figures of a private report without hitting every longer number.
"""
from __future__ import annotations

import argparse
import functools
import importlib.util
import re
import struct
import sys
import zlib
from pathlib import Path

TEXT_SUFFIXES = {
    ".svg",
    ".excalidraw",
    ".yml",
    ".yaml",
    ".md",
    ".sql",
    ".py",
    ".sh",
    ".json",
    ".toml",
    ".txt",
    ".cfg",
    ".ini",
    ".csv",
    ".html",
    ".xml",
    ".lock",
}

# Workspace record folders (never published: scripts/publish-exclude.txt)
# legitimately discuss credential key names; skip only when they are the
# first path component under the scan root. Nested names (docs/plans/)
# stay in scope. The repo-level check_secrets.py guard still covers the
# root record folders before every push.
RECORD_DIRS = {
    "plans",
    "learnings",
}

# Cache and venv names stay depth-agnostic under the scan root; ancestors
# of the scan root are never inspected.
CACHE_DIR_NAMES = {
    ".git",
    ".venv",
    "venv",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "node_modules",
}

GOOGLE_ADS_YAML = "google-ads.yaml"


def _load_redact():
    redact_path = (
        Path(__file__).resolve().parent.parent / "src" / "pmax_pack" / "redact.py"
    )
    spec = importlib.util.spec_from_file_location("_pmax_pack_redact", redact_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load redact module from {redact_path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_redact = _load_redact()
_CONTENT_PATTERNS = _redact._CONTENT_PATTERNS
_FIELD_PATTERNS = _redact._FIELD_PATTERNS
ASSIGNMENT_RE = _redact.ASSIGNMENT_RE

# Filename denylist (basename, case-insensitive). Ported from
# check_secrets.py DENY_NAMES plus google-ads.yaml and *credentials*.json.
DENY_NAMES = [
    re.compile(r"^google-ads\.yaml$", re.I),
    re.compile(r".*\.pem$", re.I),
    re.compile(r".*\.key$", re.I),
    re.compile(r".*\.p12$", re.I),
    re.compile(r".*\.pfx$", re.I),
    re.compile(r".*\.keystore$", re.I),
    re.compile(r".*\.jks$", re.I),
    re.compile(r".*\.ppk$", re.I),
    re.compile(r".*\.enc$", re.I),
    re.compile(r"^id_rsa(\..*)?$", re.I),
    re.compile(r"^id_ed25519(\..*)?$", re.I),
    re.compile(r"^\.netrc$", re.I),
    re.compile(r"^\.pypirc$", re.I),
    re.compile(r"^\.npmrc$", re.I),
    re.compile(r"^\.htpasswd$", re.I),
    re.compile(r"^client_secret.*\.json$", re.I),
    re.compile(r".*service[_-]account.*\.json$", re.I),
    re.compile(r"^application_default_credentials\.json$", re.I),
    re.compile(r".*credentials.*\.json$", re.I),
    re.compile(r"^token_cache\.json$", re.I),
    re.compile(r"^kaggle\.json$", re.I),
    re.compile(r"(.*\.env|^\.env)(\..*)?$", re.I),
]


def _iter_files(root: Path) -> list[Path]:
    if root.is_file():
        return [root]
    files: list[Path] = []
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        if len(rel.parts) > 1 and rel.parts[0] in RECORD_DIRS:
            continue
        if any(part in CACHE_DIR_NAMES for part in rel.parts):
            continue
        files.append(path)
    return sorted(files)


def _is_forced_text(path: Path) -> bool:
    if path.suffix.lower() in TEXT_SUFFIXES:
        return True
    if path.name.lower() == GOOGLE_ADS_YAML:
        return True
    return False


def _denied_filename(name: str) -> bool:
    return any(pat.match(name) for pat in DENY_NAMES)


def _load_terms(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8")
    terms: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        terms.append(stripped)
    return terms


# A term that is a figure (digits with optional thousands separators and a
# decimal part, such as 1,234.56) matches as a whole number only: not inside
# a longer number, where a coordinate or a hash would hit it by chance.
_FIGURE_TERM = re.compile(r"[0-9][0-9.,]*[0-9]")


@functools.cache
def _prepared(term: str) -> tuple[str, re.Pattern[str] | None]:
    """The case-folded term and, for a figure, its whole-number pattern, made
    once per process."""
    folded = term.casefold()
    pattern = None
    if _FIGURE_TERM.fullmatch(folded):
        pattern = re.compile(
            r"(?<![0-9])(?<![0-9]\.)" + re.escape(folded) + r"(?![0-9])(?!\.[0-9])"
        )
    return folded, pattern


def _term_hit(term: str, folded_text: str) -> bool:
    # A figure's pattern only matches text that holds the figure itself, so
    # the substring test first decides every miss without a regex search.
    folded, pattern = _prepared(term)
    if folded not in folded_text:
        return False
    return pattern is None or pattern.search(folded_text) is not None


PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
# Inflated text chunks larger than this are reported instead of scanned.
PNG_TEXT_LIMIT = 16 * 1024 * 1024


def _scan_text(loc: str, text: str, terms: list[str], suffix: str = "") -> list[tuple[str, int, str]]:
    hits: list[tuple[str, int, str]] = []
    if terms:
        # Case folding maps each character on its own, so a folded line is a
        # piece of the folded text: a term that hits a line is in the text.
        # Only those terms are checked line by line, in list order with repeats.
        folded_text = text.casefold()
        terms = [term for term in terms if term and _prepared(term)[0] in folded_text]
    for lineno, line in enumerate(text.splitlines(), start=1):
        for pat, label in _FIELD_PATTERNS:
            if pat.search(line):
                hits.append((loc, lineno, label + suffix))
        for pat, label in _CONTENT_PATTERNS:
            if pat.search(line):
                hits.append((loc, lineno, label + suffix))
        if ASSIGNMENT_RE.search(line):
            hits.append((loc, lineno, "credential_assignment" + suffix))
        if terms:
            folded = line.casefold()
            for term in terms:
                if _term_hit(term, folded):
                    hits.append((loc, lineno, "denylist-term" + suffix))
    return hits


def _inflate(data: bytes) -> bytes:
    inflater = zlib.decompressobj()
    out = inflater.decompress(data, PNG_TEXT_LIMIT + 1)
    if len(out) > PNG_TEXT_LIMIT:
        raise ValueError("text chunk too large")
    return out


def _png_text_chunks(data: bytes) -> list[str]:
    """Decode every tEXt, zTXt and iTXt chunk of a PNG; raise on damage."""
    texts: list[str] = []
    offset = len(PNG_SIGNATURE)
    while offset < len(data):
        if offset + 8 > len(data):
            raise ValueError("truncated chunk header")
        length, kind = struct.unpack(">I4s", data[offset:offset + 8])
        body = data[offset + 8:offset + 8 + length]
        if len(body) != length:
            raise ValueError("truncated chunk")
        offset += 12 + length
        if kind == b"tEXt":
            keyword, _, value = body.partition(b"\0")
            texts.append((keyword + b" " + value).decode("latin-1"))
        elif kind == b"zTXt":
            keyword, _, rest = body.partition(b"\0")
            texts.append(keyword.decode("latin-1") + " " + _inflate(rest[1:]).decode("latin-1"))
        elif kind == b"iTXt":
            keyword, _, rest = body.partition(b"\0")
            compressed = rest[:1] == b"\1"
            language, _, rest = rest[2:].partition(b"\0")
            translated, _, value = rest.partition(b"\0")
            if compressed:
                value = _inflate(value)
            texts.append(b" ".join((keyword, language, translated, value)).decode("utf-8", "replace"))
        elif kind == b"IEND":
            break
    return texts


def _scan_binary(loc: str, data: bytes, terms: list[str]) -> list[tuple[str, int, str]]:
    # A file that is not UTF-8 text gets every text check on a
    # lossy decode, so one stray byte cannot hide a credential beside it.
    hits = _scan_text(loc, data.decode("utf-8", "replace"), terms, " (binary)")
    for encoding in ("utf-16-le", "utf-16-be"):
        for start in (0, 1):
            folded = data[start:].decode(encoding, "replace").casefold()
            for term in terms:
                if term and _term_hit(term, folded):
                    hits.append((loc, 1, f"denylist-term ({encoding})"))
    if data.startswith(PNG_SIGNATURE):
        try:
            chunks = _png_text_chunks(data)
        except (ValueError, zlib.error, struct.error):
            hits.append((loc, 1, "scan-error (png text chunk)"))
            chunks = []
        for chunk in chunks:
            hits.extend(_scan_text(loc, chunk, terms, " (png text chunk)"))
    return hits


def _scan_file(path: Path, terms: list[str]) -> list[tuple[str, int, str]]:
    hits: list[tuple[str, int, str]] = []
    loc = str(path)
    name = path.name
    if name.lower() == GOOGLE_ADS_YAML:
        hits.append((loc, 1, "google-ads.yaml filename"))
    elif _denied_filename(name):
        hits.append((loc, 1, "denied-filename"))

    forced = _is_forced_text(path)
    try:
        data = path.read_bytes()
    except OSError:
        hits.append((loc, 1, "scan-error"))
        return hits
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        if forced:
            hits.append((loc, 1, "scan-error"))
        hits.extend(_scan_binary(loc, data, terms))
        return hits
    hits.extend(_scan_text(loc, text, terms))
    return hits


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="scrub_check.py", add_help=True)
    parser.add_argument("path", nargs="?", help="file or directory to scan")
    parser.add_argument("--terms", help="denylist terms file")
    parser.add_argument(
        "--require-terms",
        action="store_true",
        help="missing or empty terms file is a hard failure (exit 1)",
    )
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        code = exc.code
        return int(code) if isinstance(code, int) else 2

    if not args.path:
        parser.print_usage(sys.stderr)
        print("scrub_check: path is required", file=sys.stderr)
        return 2

    terms: list[str] = []
    if args.require_terms and not args.terms:
        print("scrub_check: --require-terms needs --terms PATH", file=sys.stderr)
        return 2
    if args.terms:
        terms_path = Path(args.terms)
        if not terms_path.is_file():
            print(
                f"scrub_check: terms file missing: {terms_path}",
                file=sys.stderr,
            )
            return 1
        try:
            terms = _load_terms(terms_path)
        except OSError as exc:
            print(f"scrub_check: cannot read terms file ({exc})", file=sys.stderr)
            return 1
        if args.require_terms and not terms:
            print("scrub_check: terms file is empty", file=sys.stderr)
            return 1

    root = Path(args.path)
    if not root.exists():
        print(f"scrub_check: path not found: {root}", file=sys.stderr)
        return 2

    hits: list[tuple[str, int, str]] = []
    scanned = 0
    for file_path in _iter_files(root):
        scanned += 1
        hits.extend(_scan_file(file_path, terms))

    if hits:
        print("scrub_check: BLOCKED -- credential or denylist material detected:")
        for loc, lineno, label in hits:
            print(f"  {loc}:{lineno}: {label}")
        return 1
    print(f"scrub_check: clean ({scanned} file(s) scanned)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
