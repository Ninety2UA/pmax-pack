"""The doc diagrams: every image a doc embeds exists, and each PNG matches its HTML source.

A diagram or section icon is drawn in docs/diagrams/src/<name>.html and exported
to docs/diagrams/<name>.png at twice its viewBox size.
exports.sha256 records each source as it was when its PNG was exported, so a
source edited without a new export fails here instead of reaching the public
export with a stale picture.
"""

from __future__ import annotations

import hashlib
import html
import re
import struct
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
DIAGRAMS = ROOT / "docs" / "diagrams"
SOURCES = sorted((DIAGRAMS / "src").glob("*.html"))
DOCS = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))]
IMAGE_REF = re.compile(r'(?:\]\(|src="|srcset=")([^)"\s]*diagrams/[^)"\s]+\.(?:png|svg|webp))')
ALT = re.compile(r'<img src="[^"]*diagrams/([^"/]+)\.(?:png|svg)"[^>]*\balt="([^"]*)"')
DESCRIPTION = re.compile(r"<desc[^>]*>([^<]+)</desc>")
VIEWBOX = re.compile(r'<svg[^>]*viewBox="0 0 (\d+) (\d+)"')


def _recorded() -> dict[str, str]:
    lines = (DIAGRAMS / "src" / "exports.sha256").read_text(encoding="utf-8").splitlines()
    return {name: digest for digest, name in (line.split() for line in lines if line.strip())}


def test_every_png_has_a_source():
    assert SOURCES
    pngs = {path.stem for path in DIAGRAMS.glob("*.png")} - {"readme-hero-static"}
    assert pngs == {source.stem for source in SOURCES}


def test_every_source_is_unchanged_since_its_export():
    recorded = _recorded()
    assert sorted(recorded) == [path.name for path in SOURCES]
    for path in SOURCES:
        assert hashlib.sha256(path.read_bytes()).hexdigest() == recorded[path.name], (
            f"{path.name} changed after its export: export {path.stem}.png again "
            "and rewrite exports.sha256"
        )


@pytest.mark.parametrize("source", SOURCES, ids=lambda path: path.stem)
def test_png_is_its_source_at_twice_the_size(source):
    match = VIEWBOX.search(source.read_text(encoding="utf-8"))
    assert match, f"{source.name} has no viewBox"
    png = (DIAGRAMS / f"{source.stem}.png").read_bytes()
    assert png[:8] == b"\x89PNG\r\n\x1a\n" and png[12:16] == b"IHDR"
    width, height = struct.unpack(">II", png[16:24])
    assert width == 2 * int(match[1])
    # The browser rounds the element box, which can add a pixel at each edge.
    assert abs(height - 2 * int(match[2])) <= 2


@pytest.mark.parametrize("doc", DOCS, ids=lambda path: str(path.relative_to(ROOT)))
def test_every_diagram_is_described_as_in_its_source(doc):
    """The alt text is the source's own description, so a redrawn picture cannot keep an old one."""
    for name, alt in ALT.findall(doc.read_text(encoding="utf-8")):
        source = DIAGRAMS / "src" / f"{name}.html"
        if source.is_file() and not name.startswith("section-"):
            described = DESCRIPTION.search(source.read_text(encoding="utf-8"))
            assert described and html.unescape(alt) == html.unescape(described[1]), f"{name} in {doc.name}"


@pytest.mark.parametrize("doc", DOCS, ids=lambda path: str(path.relative_to(ROOT)))
def test_every_embedded_image_exists(doc):
    for ref in IMAGE_REF.findall(doc.read_text(encoding="utf-8")):
        assert (doc.parent / ref).is_file(), f"{doc.relative_to(ROOT)} links a missing {ref}"
