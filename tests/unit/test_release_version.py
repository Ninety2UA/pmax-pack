"""The package version, its lock entry and the README's release-notes link
name the same release, and that release has its notes."""
from __future__ import annotations

import tomllib
from pathlib import Path

PRODUCT = Path(__file__).resolve().parents[2]


def test_version_lock_and_readme_release_notes_agree() -> None:
    version = tomllib.loads((PRODUCT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    lock = tomllib.loads((PRODUCT / "uv.lock").read_text(encoding="utf-8"))
    assert {p["name"]: p["version"] for p in lock["package"]}["pmax-pack"] == version
    notes = f"docs/releases/v{version}.md"
    assert (PRODUCT / notes).is_file(), notes
    assert f"[Release notes]({notes})" in (PRODUCT / "README.md").read_text(encoding="utf-8")
