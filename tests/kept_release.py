"""The v2.2.0 over v2.1.0 release declaration, kept as history, in force.

deploy/lib/rollback_release.py declares this tree's release pair and keeps the
pairs before it. The tests of the v2.2.0 pair's refill path (nine
stg_entities_* tables) run its scripts as subprocesses, so a patch in the test
process would not reach them: they run a copy of the deploy tree whose
DECLARATION line names the kept pair. Nothing else in the copy differs.
"""
from __future__ import annotations

import atexit
import functools
from pathlib import Path
import re
import shutil
import tempfile

PRODUCT = Path(__file__).resolve().parents[1]
KEPT = "V2_2_0_OVER_V2_1_0"
_DECLARATION_LINE = re.compile(r"^DECLARATION = \w+$", re.M)


def kept_source(source: str) -> str:
    """rollback_release.py's source with the kept pair in force."""
    changed, count = _DECLARATION_LINE.subn(f"DECLARATION = {KEPT}", source)
    if count != 1 or f"\n{KEPT} = Declaration(" not in source:
        raise AssertionError("rollback_release.py has no single DECLARATION line or no kept v2.2.0 pair")
    return changed


def copy_kept_lib(target: Path) -> Path:
    """A copy of deploy/lib at `target` with the kept pair in force."""
    shutil.copytree(PRODUCT / "deploy/lib", target, ignore=shutil.ignore_patterns("__pycache__"))
    module = target / "rollback_release.py"
    module.write_text(kept_source(module.read_text(encoding="utf-8")), encoding="utf-8")
    return target


@functools.cache
def kept_tree() -> Path:
    """A product tree whose deploy folder holds the refill helper and the
    library with the kept pair in force. Its src is the product's own, so
    the renderer's default candidate manifest is this release's."""
    root = Path(tempfile.mkdtemp(prefix="pmax-kept-release-")) / "product"
    atexit.register(shutil.rmtree, root.parent, True)
    copy_kept_lib(root / "deploy/lib")
    shutil.copy2(PRODUCT / "deploy/rollback-refill-entity-staging.sh", root / "deploy")
    (root / "src").symlink_to(PRODUCT / "src", target_is_directory=True)
    return root
