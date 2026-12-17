"""The byte caps of the steps this release adds and of the family E swap.

Every step the candidate's manifest adds over the anchor's that can bill
carries its own maximum_bytes_billed, so none falls back to the pack's 10 GiB
default; a DDL step that only lays out its table and a view are exempt. The
swap's cap is one constant that its submission, the phase 68 dry run and the
release proof's judge share. A cap bounds a script whole, so each cap is at
least twice its step's floor summed over its statements (10 MiB for each
table a statement reads, and at least 10 MiB a statement), so an account
whose every table bills that floor passes the lower bound of the proof's band
and no script is refused outright at its floor, the nightly job's own caps
included.
"""
from __future__ import annotations

import ast
import inspect
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PRODUCT / "deploy/lib"))
import release_proof  # noqa: E402

from pmax_pack import loader  # noqa: E402
from pmax_pack.ledger import DEFAULT_MAXIMUM_BYTES_BILLED  # noqa: E402
from pmax_pack.runner import load_manifest  # noqa: E402

MIB = 1024 * 1024
MANIFEST = load_manifest(PRODUCT / "src/pmax_pack/manifest.yaml")
ANCHOR_STEPS = set(json.loads((PRODUCT / "deploy/tests/fixtures/anchor-manifest-steps.json").read_text())["steps"])
NEW = [step for step in MANIFEST.steps if step.name not in ANCHOR_STEPS]
READS = release_proof.manifest_reads(MANIFEST)

# The caps set from the source characterization: on its account every table
# these steps read holds less than 10 MiB, so each step bills its floor, and
# the cap is four times that.
DERIVED = ("build_int_entities_listing_group_filter", "assert_breakdown_reconciliation",
           "assert_product_group_not_published", "assert_breakdown_coverage", "assert_breakdown_load_run")


def billed(manifest_steps):
    return [step for step in manifest_steps if step.kind not in ("ddl", "view")]


def uncapped(manifest_steps):
    return [step.name for step in billed(manifest_steps) if step.maximum_bytes_billed is None]


def test_every_new_step_that_can_bill_has_its_own_cap():
    assert billed(NEW), "the release adds steps that bill"
    assert uncapped(NEW) == []


def test_a_new_step_without_a_cap_is_refused():
    bare = SimpleNamespace(name="build_new", kind="table", maximum_bytes_billed=None)
    assert uncapped([*NEW, bare]) == ["build_new"]


def test_the_exempt_steps_only_lay_out_a_table_or_make_a_view():
    for step in NEW:
        if step.kind == "ddl":
            # One statement that reads no table: the layout of its own.
            assert READS[step.name] == [frozenset()], step.name
        else:
            assert step.kind in ("table", "assertion", "view"), step.name


@pytest.mark.parametrize("step", billed(NEW), ids=lambda step: step.name)
def test_each_new_cap_holds_twice_the_floor_summed_over_its_statements(step):
    floor = release_proof.bill_floor(READS[step.name])
    assert step.maximum_bytes_billed >= 2 * floor


@pytest.mark.parametrize("step", [step for step in billed(MANIFEST.steps) if len(READS[step.name]) > 1],
                         ids=lambda step: step.name)
def test_every_script_the_nightly_job_runs_holds_twice_its_total_floor(step):
    # A cap below a script's total refuses the run; a step without its own
    # cap runs under the pack's default.
    cap = step.maximum_bytes_billed or DEFAULT_MAXIMUM_BYTES_BILLED
    assert cap >= 2 * release_proof.bill_floor(READS[step.name])


@pytest.mark.parametrize("name", DERIVED)
def test_a_derived_cap_is_four_times_its_floor(name):
    [step] = [step for step in MANIFEST.steps if step.name == name]
    assert step.maximum_bytes_billed == 4 * release_proof.bill_floor(READS[name])


def test_the_swap_has_its_own_cap_four_times_its_total_floor():
    cap = loader.FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED
    assert cap != DEFAULT_MAXIMUM_BYTES_BILLED
    # 17 statements reading 33 tables between them: the one that reads none
    # bills 10 MiB on its own.
    reads = release_proof.swap_reads()
    assert (len(reads), sum(len(tables) for tables in reads)) == (17, 32)
    floor = release_proof.bill_floor(reads)
    assert floor == 33 * 10 * MIB
    assert cap == 4 * floor


def test_the_swap_cap_is_one_constant_for_its_submission_dry_run_and_judge():
    cap = loader.FAMILY_E_SWAP_MAXIMUM_BYTES_BILLED
    # The submission: the swap's own default, which the load stage does not override.
    assert inspect.signature(loader.swap_family_e).parameters["maximum_bytes_billed"].default == cap
    tree = ast.parse((PRODUCT / "src/pmax_pack/pipeline.py").read_text())
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
             and getattr(node.func, "id", getattr(node.func, "attr", None)) == "swap_family_e"]
    assert calls and all("maximum_bytes_billed" not in {k.arg for k in call.keywords} for call in calls)
    # The judge.
    assert release_proof.swap_step().cap == cap
    # The dry run of phase 68.
    import create_added_tables

    config = SimpleNamespace(deployment=SimpleNamespace(project="p"),
                             datasets=SimpleNamespace(raw="pmax_raw", parity_scratch="pmax_parity_scratch"),
                             accounts=["1"], storage="window")
    items = create_added_tables.swap_item(config)
    assert items and {item[2] for item in items} == {cap}


@pytest.mark.parametrize("step", billed(NEW), ids=lambda step: step.name)
def test_no_new_cap_fails_the_upper_bound_on_a_small_account(step):
    # A small account bills at most the larger of the floor and the reference
    # bill; 20 times that holds every new cap.
    floor = release_proof.bill_floor(READS[step.name])
    low, high = release_proof.CAP_BAND
    assert step.maximum_bytes_billed <= high * max(floor, release_proof.UPPER_BAND_REFERENCE_MIN_BYTES)
