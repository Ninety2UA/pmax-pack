#!/usr/bin/env python3
"""Export the diagrams: write each PNG at twice its size, and exports.sha256.

Edit docs/diagrams/src/<name>.html and run, from the product root:

    uv run --with playwright python docs/diagrams/src/export.py [name ...]

Without a name it exports all. A picture has its own dark ground, so one file
serves GitHub's light and dark pages. Its <desc> is also the alt text in the
docs. Needs Chromium for Playwright
(`uv run --with playwright playwright install chromium-headless-shell`) and
network access for the two web fonts. tests/unit/test_doc_diagrams.py holds the
result.
"""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

SRC = Path(__file__).resolve().parent
OUT = SRC.parent


def main(names: list[str]) -> int:
    sources = sorted(SRC.glob("*.html"))
    if names:
        missing = set(names) - {path.stem for path in sources}
        if missing:
            raise SystemExit(f"no such diagram: {', '.join(sorted(missing))}")
        sources = [path for path in sources if path.stem in names]
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(device_scale_factor=2, viewport={"width": 1400, "height": 1200})
        for source in sources:
            page.goto(source.as_uri(), wait_until="load")
            fonts = page.evaluate("document.fonts.ready.then(f => [...f].filter(x => x.status === 'loaded').length)")
            if not fonts and page.locator("svg text").count():
                raise SystemExit(f"{source.name}: no web font loaded; check the network and export again")
            svg = page.locator("svg").first
            svg.evaluate("el => { const b = el.viewBox.baseVal; el.style.width = b.width + 'px'; el.style.height = b.height + 'px'; }")
            svg.screenshot(path=str(OUT / f"{source.stem}.png"), omit_background=True)
            print(f"{source.stem}.png")
        browser.close()
    lines = [f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}" for path in sorted(SRC.glob("*.html"))]
    (SRC / "exports.sha256").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
