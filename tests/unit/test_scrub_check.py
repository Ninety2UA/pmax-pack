"""scrub_check.py tests. Never reads deployments/scrub-terms.txt.

Planted credential values are assembled at runtime so this file never
holds a contiguous credential shape.
"""
from __future__ import annotations

import importlib.util
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
SCRUB = PRODUCT / "scripts" / "scrub_check.py"
EXAMPLE = PRODUCT / "config" / "example.yaml"


def _run(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRUB), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_fails_on_refresh_token_shape(tmp_path: Path):
    leak = tmp_path / "leak.yaml"
    leak.write_text("refresh" + "_token: 1//abc\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    assert result.returncode == 1
    blob = result.stdout + result.stderr
    assert "1//abc" not in blob
    assert str(leak.name) in blob or str(leak) in blob
    assert "refresh_token" in blob


def test_fails_on_terms_inside_svg(tmp_path: Path):
    scan = tmp_path / "scan"
    scan.mkdir()
    terms = tmp_path / "terms.txt"
    terms.write_text("AcmeFakeBankClient\n9998887776\n", encoding="utf-8")
    svg = scan / "chart.svg"
    svg.write_text(
        '<svg xmlns="http://www.w3.org/2000/svg">'
        "<text>AcmeFakeBankClient campaign 9998887776</text></svg>\n",
        encoding="utf-8",
    )
    result = _run([str(scan), "--terms", str(terms)])
    assert result.returncode == 1
    blob = result.stdout + result.stderr
    assert "chart.svg" in blob
    assert "AcmeFakeBankClient" not in blob
    assert "9998887776" not in blob


def test_example_yaml_passes_shape_only():
    result = _run([str(EXAMPLE)])
    assert result.returncode == 0


def test_require_terms_missing_file_exits_nonzero(tmp_path: Path):
    result = _run(
        [str(tmp_path), "--require-terms", "--terms", str(tmp_path / "missing.txt")]
    )
    assert result.returncode == 1


def test_usage_error_exits_2():
    result = _run([])
    assert result.returncode == 2


def test_a1_bare_refresh_token_exits_1_without_leaking_value(tmp_path: Path):
    planted = "1/" + "/0" + "x" * 34
    leak = tmp_path / "bare.txt"
    leak.write_text(f"token blob {planted}\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "refresh_token" in blob
    assert planted not in blob


def test_a1_pem_header_exits_1_without_leaking_value(tmp_path: Path):
    planted = "-----BEGIN " + "PRIVATE KEY-----"
    leak = tmp_path / "key.txt"
    leak.write_text(planted + "\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "private_key" in blob
    assert planted not in blob


def test_a1_aiza_key_exits_1_without_leaking_value(tmp_path: Path):
    planted = "AIza" + "A" * 35
    leak = tmp_path / "key.txt"
    leak.write_text(f"key {planted}\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "google_api_key" in blob
    assert planted not in blob


def test_a1_ghp_token_exits_1_without_leaking_value(tmp_path: Path):
    planted = "ghp_" + "A" * 36
    leak = tmp_path / "tok.txt"
    leak.write_text(f"auth {planted}\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "github_token" in blob
    assert planted not in blob


def test_a2_env_developer_token_assignment_is_hit(tmp_path: Path):
    env = tmp_path / ".env"
    env.write_text("FOO=bar\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "denied-filename" in blob


def test_a2_credentials_json_filename_is_hit(tmp_path: Path):
    path = tmp_path / "credentials.json"
    path.write_text("{}\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "denied-filename" in blob
    assert path.name in blob or str(path) in blob


def test_a2_google_ads_yaml_filename_is_hit(tmp_path: Path):
    path = tmp_path / "google-ads.yaml"
    path.write_text("{}\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "google-ads.yaml filename" in blob


def test_a2_assignment_in_txt_is_hit(tmp_path: Path):
    planted = "canaryAssign" + "Secret00000001"
    path = tmp_path / "notes.txt"
    path.write_text("API" + "_KEY=" + planted + "\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "credential_assignment" in blob
    assert planted not in blob


@pytest.mark.parametrize(
    ("relative_path", "line"),
    [
        (".github/workflows/trusted.yml", "id-token" + ": write"),
        (".github/workflows/trusted.yml", "id-token" + ": planted-value"),
        ("notes.yml", "id-token" + ": write"),
        (".github/workflows/trusted.yml", "api_token" + ": planted-value"),
    ],
)
def test_retired_trusted_workflow_keeps_no_token_exception(
    tmp_path: Path, relative_path: str, line: str
):
    # The trusted workflow is retired, so its OIDC permission exception is
    # gone and every token-shaped assignment is a hit, in any path.
    path = tmp_path / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(line + "\n", encoding="utf-8")
    result = _run([str(tmp_path)])
    assert result.returncode == 1
    assert "credential_assignment" in result.stdout + result.stderr


def _png(*chunks: tuple[bytes, bytes]) -> bytes:
    """A PNG byte string with the given (kind, body) chunks and an IEND."""
    import struct
    import zlib

    out = b"\x89PNG\r\n\x1a\n"
    for kind, body in (*chunks, (b"IEND", b"")):
        out += struct.pack(">I", len(body)) + kind + body
        out += struct.pack(">I", zlib.crc32(kind + body) & 0xFFFFFFFF)
    return out


def test_denylist_term_inside_a_binary_file_is_a_hit(tmp_path: Path):
    scan = tmp_path / "scan"
    scan.mkdir()
    terms = tmp_path / "terms.txt"
    terms.write_text("acmefakebankclient\n", encoding="utf-8")
    image = scan / "diagram.png"
    # Invalid UTF-8 bytes around a term in mixed case, as image metadata would hold it.
    image.write_bytes(_png((b"tEXt", b"Author\0AcmeFakeBankClient \xff\xfe")))
    result = _run([str(scan), "--terms", str(terms)])
    assert result.returncode == 1, result.stdout + result.stderr
    assert "denylist-term (binary)" in result.stdout + result.stderr
    image.write_bytes(_png((b"tEXt", b"Author\0nobody \xff\xfe")))
    clean = _run([str(scan), "--terms", str(terms)])
    assert clean.returncode == 0, clean.stdout + clean.stderr


def _credential_cases() -> list[tuple[str, bytes]]:
    # Assembled at runtime so this file never holds a contiguous shape.
    shape = ("1" + "//0") + "A" * 40
    header = "-----BEGIN " + "PRIVATE KEY-----"
    return [("refresh_token", shape.encode()), ("private_key_block", header.encode())]


@pytest.mark.parametrize("label,planted", _credential_cases())
def test_credential_inside_a_binary_file_fails_the_scrub(
    tmp_path: Path, label: str, planted: bytes
):
    scan = tmp_path / "scan"
    scan.mkdir()
    for name, data in (
        ("asset.bin", b"\x00\xff\xfe header " + planted + b" \x80\x81 tail"),
        ("asset.png", _png((b"IDAT", b"\x00\xff" + planted + b"\x80"))),
    ):
        path = scan / name
        path.write_bytes(data)
        result = _run([str(scan)])
        blob = result.stdout + result.stderr
        assert result.returncode == 1, blob
        assert f"{label} (binary)" in blob
        assert planted.decode() not in blob
        path.unlink()


def test_png_compressed_text_chunks_are_inflated_and_scanned(tmp_path: Path):
    import zlib

    scan = tmp_path / "scan"
    scan.mkdir()
    terms = tmp_path / "terms.txt"
    terms.write_text("acmefakebankclient\n", encoding="utf-8")
    shape = (("1" + "//0") + "B" * 40).encode()
    image = scan / "chart.png"
    for chunk, label in (
        ((b"zTXt", b"Comment\0\0" + zlib.compress(b"by AcmeFakeBankClient")), "denylist-term"),
        ((b"iTXt", b"Comment\0\1\0en\0\0" + zlib.compress(b"key " + shape)), "refresh_token"),
        ((b"iTXt", b"Title\0\0\0\0\0" + "ACMEFAKEBANKCLIENT".encode()), "denylist-term"),
    ):
        image.write_bytes(_png((b"IHDR", b"\x00" * 13), chunk))
        result = _run([str(scan), "--terms", str(terms)])
        blob = result.stdout + result.stderr
        assert result.returncode == 1, blob
        assert f"{label} (png text chunk)" in blob
        assert "AcmeFakeBankClient" not in blob
    image.write_bytes(_png((b"zTXt", b"Comment\0\0" + zlib.compress(b"plain words"))))
    assert _run([str(scan), "--terms", str(terms)]).returncode == 0
    image.write_bytes(_png((b"zTXt", b"Comment\0\0not zlib at all")))
    damaged = _run([str(scan), "--terms", str(terms)])
    assert damaged.returncode == 1
    assert "scan-error (png text chunk)" in damaged.stdout


@pytest.mark.parametrize("encoding,offset", [
    ("utf-16-le", b""), ("utf-16-be", b""), ("utf-16-le", b"\x00"), ("utf-16-be", b"\x00"),
])
def test_private_term_in_utf16_is_a_hit(tmp_path: Path, encoding: str, offset: bytes):
    scan = tmp_path / "scan"
    scan.mkdir()
    terms = tmp_path / "terms.txt"
    terms.write_text("acmefakebankclient\n", encoding="utf-8")
    (scan / "meta.bin").write_bytes(
        b"\xff\xfe\x80" + offset + "XMP author AcmeFakeBankClient".encode(encoding))
    result = _run([str(scan), "--terms", str(terms)])
    assert result.returncode == 1, result.stdout
    assert "denylist-term (utf-16" in result.stdout


def test_denylist_terms_match_case_insensitively(tmp_path: Path):
    scan = tmp_path / "scan"
    scan.mkdir()
    terms = tmp_path / "terms.txt"
    terms.write_text("acmefakebankclient\n", encoding="utf-8")
    svg = scan / "logo.svg"
    svg.write_text(
        '<svg xmlns="http://www.w3.org/2000/svg"><text>AcmeFakeBankClient</text></svg>\n',
        encoding="utf-8",
    )
    result = _run([str(scan), "--terms", str(terms)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "denylist-term" in blob
    assert "AcmeFakeBankClient" not in blob


def test_a4_empty_terms_with_require_flag_exits_1(tmp_path: Path):
    terms = tmp_path / "empty.txt"
    terms.write_text("", encoding="utf-8")
    result = _run([str(tmp_path), "--require-terms", "--terms", str(terms)])
    assert result.returncode == 1


def test_a4_empty_terms_without_flag_exits_0(tmp_path: Path):
    terms = tmp_path / "empty.txt"
    terms.write_text("# only comments\n\n", encoding="utf-8")
    result = _run([str(tmp_path), "--terms", str(terms)])
    assert result.returncode == 0


def test_a4_missing_terms_path_exits_1_without_require_flag(tmp_path: Path):
    result = _run([str(tmp_path), "--terms", str(tmp_path / "nope.txt")])
    assert result.returncode == 1


def test_a5_scrub_imports_content_patterns_from_redact():
    spec = importlib.util.spec_from_file_location("scrub_check_mod", SCRUB)
    mod = importlib.util.module_from_spec(spec)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(mod)
    from pmax_pack.redact import _CONTENT_PATTERNS, _FIELD_PATTERNS

    assert [p.pattern for p, _ in mod._CONTENT_PATTERNS] == [
        p.pattern for p, _ in _CONTENT_PATTERNS
    ]
    assert [p.pattern for p, _ in mod._FIELD_PATTERNS] == [
        p.pattern for p, _ in _FIELD_PATTERNS
    ]


def test_a5_content_patterns_parity_with_check_secrets():
    repo_root = PRODUCT.parent.parent
    path = repo_root / "check_secrets.py"
    if not path.is_file():
        pytest.skip("check_secrets.py absent (published copy)")
    spec = importlib.util.spec_from_file_location("check_secrets_mod", path)
    cs = importlib.util.module_from_spec(spec)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(cs)
    from pmax_pack.redact import _CONTENT_PATTERNS

    got = [p.pattern for p, _ in _CONTENT_PATTERNS]
    want = [p.pattern.decode("ascii") for p, _ in cs.CONTENT_PATTERNS]
    assert got == want


# Fixed binary bytes, never a host binary: a system file's content changes with
# the machine, and one may hold text the content patterns match.
UNDECODABLE_BYTES = bytes(range(0x80, 0x100)) * 64


def test_a6_text_suffix_undecodable_is_scan_error(tmp_path: Path):
    dest = tmp_path / "x.yaml"
    dest.write_bytes(UNDECODABLE_BYTES)
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "scan-error" in blob


def test_a6_same_bytes_as_png_exit_0(tmp_path: Path):
    dest = tmp_path / "x.png"
    dest.write_bytes(UNDECODABLE_BYTES)
    result = _run([str(tmp_path)])
    assert result.returncode == 0


def test_a6_unreadable_file_is_scan_error(tmp_path: Path):
    if os.geteuid() == 0:
        pytest.skip("running as root; chmod 000 would still be readable")
    path = tmp_path / "locked.yaml"
    path.write_text("ok: true\n", encoding="utf-8")
    os.chmod(path, 0)
    try:
        result = _run([str(tmp_path)])
    finally:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
    blob = result.stdout + result.stderr
    assert result.returncode == 1
    assert "scan-error" in blob


def test_scrub_check_clean_on_product_tree():
    result = _run([str(PRODUCT)])
    blob = result.stdout + result.stderr
    assert result.returncode == 0, blob


def test_tree_scan_skips_workspace_record_folders(tmp_path: Path):
    """plans/ and learnings/ are OS-anatomy records that never publish; the
    same credential key name under src/ is still a hit."""
    body = "the finding quoted refresh" + "_token: 1//abc as the tested shape\n"
    for folder in ("plans", "learnings"):
        record = tmp_path / folder / "reviews" / "note.md"
        record.parent.mkdir(parents=True)
        record.write_text(body, encoding="utf-8")
    result = _run([str(tmp_path)])
    assert result.returncode == 0, result.stdout + result.stderr
    src = tmp_path / "src" / "note.md"
    src.parent.mkdir()
    src.write_text(body, encoding="utf-8")
    result = _run([str(tmp_path)])
    assert result.returncode == 1
    assert "src" in result.stdout + result.stderr


@pytest.mark.parametrize("record_dir", ("plans", "learnings"))
def test_nested_docs_record_dir_credential_shape_is_a_hit(
    tmp_path: Path, record_dir: str
):
    """Root-anchored skip: docs/<RECORD_DIR>/ is not the product record folder."""
    body = "the finding quoted refresh" + "_token: 1//abc as the tested shape\n"
    nested = tmp_path / "docs" / record_dir / "note.md"
    nested.parent.mkdir(parents=True)
    nested.write_text(body, encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "note.md" in blob
    assert "1//abc" not in blob


@pytest.mark.parametrize("file_name", ("plans", "learnings"))
def test_top_level_file_named_like_record_dir_is_scanned(
    tmp_path: Path, file_name: str
) -> None:
    body = "the finding quoted refresh" + "_token: 1//abc as the tested shape\n"
    (tmp_path / file_name).write_text(body, encoding="utf-8")

    result = _run([str(tmp_path)])

    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert file_name in blob
    assert "1//abc" not in blob


def test_record_dirs_disjoint_from_cache_dir_names():
    spec = importlib.util.spec_from_file_location(
        "scrub_check_mod_disjoint", SCRUB
    )
    mod = importlib.util.module_from_spec(spec)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(mod)
    assert mod.RECORD_DIRS.isdisjoint(mod.CACHE_DIR_NAMES)


def test_nested_cache_dir_skip_is_depth_agnostic(tmp_path: Path):
    """Cache/venv names skip at any depth under the scan root, not only parts[0]."""
    body = "the finding quoted refresh" + "_token: 1//abc as the tested shape\n"
    nested = tmp_path / "src" / ".venv" / "lib" / "leak.txt"
    nested.parent.mkdir(parents=True)
    nested.write_text(body, encoding="utf-8")
    result = _run([str(tmp_path)])
    assert result.returncode == 0, result.stdout + result.stderr

    real = tmp_path / "src" / "real" / "leak.txt"
    real.parent.mkdir(parents=True)
    real.write_text(body, encoding="utf-8")
    result = _run([str(tmp_path)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "real" in blob
    assert ".venv" not in blob
    assert "1//abc" not in blob


def test_scan_root_under_cache_named_ancestor_still_scans(tmp_path: Path):
    """Ancestor cache/venv names of the scan root are never inspected."""
    body = "the finding quoted refresh" + "_token: 1//abc as the tested shape\n"
    scan = tmp_path / "venv" / "scanroot"
    scan.mkdir(parents=True)
    leak = scan / "file.txt"
    leak.write_text(body, encoding="utf-8")
    result = _run([str(scan)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "file.txt" in blob
    assert "1//abc" not in blob


def test_scan_root_parent_named_plans_still_scans_files(tmp_path: Path):
    """Ancestor directory names of the scan root are never inspected."""
    body = "the finding quoted refresh" + "_token: 1//abc as the tested shape\n"
    scan = tmp_path / "plans" / "scanroot"
    scan.mkdir(parents=True)
    leak = scan / "note.md"
    leak.write_text(body, encoding="utf-8")
    result = _run([str(scan)])
    blob = result.stdout + result.stderr
    assert result.returncode == 1, blob
    assert "note.md" in blob
    assert "1//abc" not in blob


def test_figure_term_matches_a_whole_number_only(tmp_path: Path):
    """A figure in the term list hits the figure itself, in a CSV row or in
    prose, and not a longer number that contains its digits."""
    terms = tmp_path / "terms.txt"
    terms.write_text("4,321.75\n87.65\n", encoding="utf-8")
    scan = tmp_path / "scan"
    scan.mkdir()
    longer = scan / "coordinates.svg"
    longer.write_text(
        '<path d="M 187.65 14,321.75 L 87.651 4,321.756 0.87.65"/>\n', encoding="utf-8"
    )
    assert _run([str(scan), "--terms", str(terms)]).returncode == 0

    row = scan / "fixture.csv"
    row.write_text('Enabled,Alpha,12.00,87.65,"4,321.75",3\n', encoding="utf-8")
    result = _run([str(scan), "--terms", str(terms)])
    assert result.returncode == 1
    assert (result.stdout + result.stderr).count("fixture.csv:1: denylist-term") == 2

    row.write_text("the total was 87.65.\n", encoding="utf-8")
    assert _run([str(scan), "--terms", str(terms)]).returncode == 1


def test_word_term_still_matches_inside_a_longer_word(tmp_path: Path):
    terms = tmp_path / "terms.txt"
    terms.write_text("acmefake\n", encoding="utf-8")
    scan = tmp_path / "scan"
    scan.mkdir()
    (scan / "note.md").write_text("see AcmeFakeBankClient\n", encoding="utf-8")
    assert _run([str(scan), "--terms", str(terms)]).returncode == 1



# --- the term checks against a frozen copy of the plain line-by-term loop ----
#
# The reference below is the term matcher as it stood before the scan learned
# to skip terms that are absent from a file: every line against every term, a
# fresh pattern for every figure. It is kept here, not imported from the
# script, so a change to the script cannot change the reference with it.


def _scrub_module():
    spec = importlib.util.spec_from_file_location("scrub_check_terms", SCRUB)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _reference_scan(module, data: bytes, terms: list[str]) -> list[tuple[str, int, str]]:
    import re

    def term_hit(term: str, folded_text: str) -> bool:
        folded = term.casefold()
        if not re.fullmatch(r"[0-9][0-9.,]*[0-9]", folded):
            return folded in folded_text
        return re.search(
            r"(?<![0-9])(?<![0-9]\.)" + re.escape(folded) + r"(?![0-9])(?!\.[0-9])",
            folded_text,
        ) is not None

    def scan_text(loc, text, terms, suffix=""):
        hits = []
        for lineno, line in enumerate(text.splitlines(), start=1):
            for pat, label in module._FIELD_PATTERNS:
                if pat.search(line):
                    hits.append((loc, lineno, label + suffix))
            for pat, label in module._CONTENT_PATTERNS:
                if pat.search(line):
                    hits.append((loc, lineno, label + suffix))
            if module.ASSIGNMENT_RE.search(line):
                hits.append((loc, lineno, "credential_assignment" + suffix))
            folded = line.casefold()
            for term in terms:
                if term and term_hit(term, folded):
                    hits.append((loc, lineno, "denylist-term" + suffix))
        return hits

    def scan_binary(loc, data, terms):
        hits = scan_text(loc, data.decode("utf-8", "replace"), terms, " (binary)")
        for encoding in ("utf-16-le", "utf-16-be"):
            for start in (0, 1):
                folded = data[start:].decode(encoding, "replace").casefold()
                for term in terms:
                    if term and term_hit(term, folded):
                        hits.append((loc, 1, f"denylist-term ({encoding})"))
        if data.startswith(module.PNG_SIGNATURE):
            try:
                chunks = module._png_text_chunks(data)
            except Exception:
                hits.append((loc, 1, "scan-error (png text chunk)"))
                chunks = []
            for chunk in chunks:
                hits.extend(scan_text(loc, chunk, terms, " (png text chunk)"))
        return hits

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return scan_binary("f", data, terms)
    return scan_text("f", text, terms)


def _new_scan(module, data: bytes, terms: list[str]) -> list[tuple[str, int, str]]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return module._scan_binary("f", data, list(terms))
    return module._scan_text("f", text, list(terms))


def _same_term_hits(data: bytes, terms: list[str]) -> list[tuple[str, int, str]]:
    module = _scrub_module()
    expected = _reference_scan(module, data, terms)
    assert _new_scan(module, data, terms) == expected
    return expected


def _term_lines(hits: list[tuple[str, int, str]]) -> list[int]:
    return [line for _, line, label in hits if label.startswith("denylist-term")]


@pytest.mark.parametrize("text,hit_lines", [
    ("4321\n", [1]),
    ("x4321\n4321x\n", [1, 2]),
    ("14321\n43210\n", []),
    ("1.4321\n4321.5\n", []),
    ("4321. done\nsee 4321,\n", [1, 2]),
    ("at line end 4321", [1]),
])
def test_figure_term_hits_equal_the_reference(text: str, hit_lines: list[int]):
    hits = _same_term_hits(text.encode(), ["4321"])
    assert _term_lines(hits) == hit_lines


@pytest.mark.parametrize("text,hit", [("1,234\n", True), ("1234\n", False), ("1.234\n", False)])
def test_figure_inside_a_longer_figure_equals_the_reference(text: str, hit: bool):
    assert bool(_term_lines(_same_term_hits(text.encode(), ["234"]))) is hit


@pytest.mark.parametrize("term,text,hit", [
    ("acmefake", "ACMEFAKE\n", True),
    ("STRASSE", "Straße\n", True),
    ("straße", "STRASSE\n", True),
    ("i̇stanbul", "İstanbul\n", True),
    ("istanbul", "İstanbul\n", False),
])
def test_case_folded_terms_equal_the_reference(term: str, text: str, hit: bool):
    assert bool(_term_lines(_same_term_hits(text.encode(), [term]))) is hit


def test_a_one_digit_term_inside_a_number_equals_the_reference():
    # A single digit is no figure: it hits as a plain substring, inside 27 too.
    assert _term_lines(_same_term_hits(b"27\nnone\n", ["7"])) == [1]


def test_repeated_terms_and_lines_equal_the_reference():
    once = _same_term_hits(b"acme and acme\nnothing\nacme\n", ["acme"])
    assert _term_lines(once) == [1, 3]
    twice = _same_term_hits(b"acme and acme\nnothing\nacme\n", ["acme", "", "acme"])
    assert _term_lines(twice) == [1, 1, 3, 3]


def test_binary_and_png_term_hits_equal_the_reference():
    import zlib

    terms = ["acmefake", "4321"]
    png = _png((b"tEXt", b"Author\0AcmeFake 4321"),
               (b"zTXt", b"Comment\0\0" + zlib.compress(b"acmefake again")))
    assert len(_term_lines(_same_term_hits(png, terms))) >= 3
    for encoding in ("utf-16-le", "utf-16-be"):
        for offset in (b"", b"\x00"):
            data = b"\xff\xfe\x80" + offset + "note AcmeFake 4321".encode(encoding)
            hits = _same_term_hits(data, terms)
            assert any(label.startswith(f"denylist-term ({encoding})") for _, _, label in hits)
    stray = b"plain acmefake text\n\xff one stray byte\n4321\n"
    assert _term_lines(_same_term_hits(stray, terms)) == [1, 3]


def test_unusual_line_ends_equal_the_reference():
    text = "acme\rnext acme\x0cpage acme sep 4321\n"
    hits = _same_term_hits(text.encode(), ["acme", "4321"])
    assert _term_lines(hits) == [1, 2, 3, 4]


def test_no_terms_and_no_hit_equal_the_reference():
    assert _same_term_hits(b"acme\n", []) == []
    assert _same_term_hits(b"nothing to see\n", ["acme", "4321"]) == []


def test_product_tree_term_hits_equal_the_reference():
    """Synthetic terms only: words and a figure that occur in tracked files,
    a case variant, and terms that occur nowhere."""
    terms = ["duckdb", "Cohort", "2026", "zq-term-found-nowhere", "98765.4321"]
    module = _scrub_module()
    total = 0
    private_list = PRODUCT / "deployments" / "scrub-terms.txt"
    for path in module._iter_files(PRODUCT):
        if path == private_list:
            continue
        data = path.read_bytes()
        expected = _reference_scan(module, data, terms)
        assert _new_scan(module, data, terms) == expected, path
        total += len(_term_lines(expected))
    assert total > 0
