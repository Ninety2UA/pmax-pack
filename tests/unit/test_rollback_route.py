"""The rollback to the anchor: deploy/lib/rollback_inventory.py and the
rollback section of docs/migrations/v2.3.0.md.

The anchor is the live release v2.2.0, built from commit 011587f11. Its source
is read from this clone with git archive (no network); a test that needs it is
skipped with the reason when the commit is not here.

The page is held to the anchor's source three ways. Every command block names
the lines it was copied from; both run in a bash whose PATH holds nothing, so
each external command only records its argv, and the two argv lists must be
equal. A block marked as printed in plan mode must also be printed, argv for
argv, by the anchor's own ladder run with --plan against the anchor's own
test fakes (deploy/tests/lib.sh at that commit), with the page's launch
inputs. The prose cites are pinned to what the anchor's lines say. The page
belongs to v2.3.0, so "This release's lines" are read from that release's
commit.

The inventory runs against a fake reader that answers its INFORMATION_SCHEMA
and table reads; the anchor's retention guards run from the archive, in a
process of their own, against the inventory the fake holds.
"""
from __future__ import annotations

import ast
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tarfile

import pytest

PRODUCT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "deploy" / "tests"))
from history_commits import V210_COMMIT, V220_COMMIT, V230_COMMIT, archive, commit_present, show  # noqa: E402
LIB = PRODUCT / "deploy/lib"
sys.path.insert(0, str(LIB))
import anchor_config  # noqa: E402
import rollback_inventory as inventory  # noqa: E402
from rollback_release import ADDED_TABLES, ANCHOR_REPORTING_DDL  # noqa: E402

ANCHOR_COMMIT = V220_COMMIT
PAGE = PRODUCT / "docs/migrations/v2.3.0.md"
EXAMPLE = PRODUCT / "config/example.yaml"
DAY = date(2026, 12, 14)
GIB = 1073741824
# The inventory's clock: the copy of step 4 is named by its UTC second.
AT = datetime(2026, 12, 14, 9, 30, 5, tzinfo=timezone.utc)
# Candidates of the example config's deployment: the driver reads the
# continuation, and refuses an image of another project.
IMAGE_A = "europe-west1-docker.pkg.dev/your-project-id/pmax-pack/pmax-pack@sha256:" + "a" * 64
IMAGE_B = "europe-west1-docker.pkg.dev/your-project-id/pmax-pack/pmax-pack@sha256:" + "b" * 64
GENERATION = "c" * 32
ANCHOR_IMAGE = "europe-west1-docker.pkg.dev/test-pmax-project/pmax-pack/pmax-pack@sha256:" + "0" * 64
# The anchor's own test fakes (deploy/tests/lib.sh at the anchor) answer for
# these names, so the page's variables take them in both runs.
VALUES = {"PROJECT": "test-pmax-project", "REGION": "europe-west1", "BIGQUERY_LOCATION": "EU",
          "REPORT_BUCKET": "test-report-bucket", "DATASET_RAW": "pmax_raw", "DATASET_VERIFY": "pmax_marts_verify",
          "PMAX_ENV": "prod", "CONFIG_LOCAL": "/config/local.yaml", "CONFIG_URI": "gs://test-config-bucket/test.yaml",
          "PUBLISHED_DATE": "2026-12-01", "LAUNCH_DAY": "2026-12-01", "ANCHOR_IMAGE_REF": ANCHOR_IMAGE,
          "ROLLBACK_CLONE": "/rollback-clone"}
# What the operator's shell can still hold from an earlier release's launch and
# the anchor's ladder reads, and where it reads each: a signature makes its
# phase 00 take the launch for a signed pass, a parity confirmation takes it
# past phase 80, and either alert flag needs an alert proof the clone lacks.
INHERITED = {"PMAX_SIGNED_REVIEW": ("deploy/phases/00-preflight.sh", 218, 228),
             "PMAX_PARITY_LOCAL_CONFIRMED": ("deploy/phases/80-parity.sh", 97, 98),
             "PMAX_ALERT_CONFIRMED": ("deploy/deploy.sh", 552, 561),
             "PMAX_SKIPPED_ALERT_SILENT": ("deploy/deploy.sh", 552, 561)}
INHERITED_VALUES = {"PMAX_SIGNED_REVIEW": "/operator/signed-review.yaml", "PMAX_PARITY_LOCAL_CONFIRMED": "1",
                    "PMAX_ALERT_CONFIRMED": "1", "PMAX_SKIPPED_ALERT_SILENT": "1"}


# --- the anchor's source ----------------------------------------------------------


def _checkout(commit: str, paths: list[str], folder: Path) -> Path:
    """The product root at `commit`, out of this clone with git archive."""
    # Only a repository without the source repository's history may lack the
    # commit; in the source repository an absent commit or a git error fails.
    if not commit_present(PRODUCT, commit):
        pytest.skip(f"commit {commit} is not in this clone")
    with tarfile.open(fileobj=io.BytesIO(archive(PRODUCT, commit, paths))) as handle:
        handle.extractall(folder / "product", filter="data")
    return folder / "product"


@pytest.fixture(scope="module")
def anchor(tmp_path_factory) -> Path:
    return _checkout(ANCHOR_COMMIT, ["deploy", "src", "config", "docs", "RUNBOOK.md", "README.md",
                                     "LICENSE", "NOTICE", "pyproject.toml", "uv.lock"],
                     tmp_path_factory.mktemp("anchor"))


@pytest.fixture(scope="module")
def v230(tmp_path_factory) -> Path:
    """The release the page belongs to."""
    return _checkout(V230_COMMIT, ["deploy"], tmp_path_factory.mktemp("v230"))


def _lines(path: Path, first: int, last: int) -> str:
    lines = path.read_text(encoding="utf-8").splitlines()
    assert last <= len(lines), (path, first, last)
    return "\n".join(lines[first - 1:last])


# --- the page -----------------------------------------------------------------------


def rollback_section() -> str:
    text = PAGE.read_text(encoding="utf-8")
    start = text.index("\n## Rollback\n")
    return text[start:]


CITE = re.compile(r"`([\w./-]+):(\d+)(?:-(\d+))?`")
MARKERS = ("Anchor lines:", "Anchor plan output, from", "This release's lines:", "This release:",
           "Anchor launch:", "This release's launch:", "This release's read:")


def blocks() -> list[dict]:
    """Each bash block of the rollback section, with the marker and cites of
    the text just before it."""
    section = rollback_section()
    found = []
    previous_end = 0
    for match in re.finditer(r"```bash\n(.*?)```", section, re.S):
        before = section[previous_end:match.start()]
        previous_end = match.end()
        positions = [(before.rfind(marker), marker) for marker in MARKERS if marker in before]
        code = "\n".join(line[3:] if line.startswith("   ") else line
                         for line in match.group(1).splitlines())
        if not positions:
            found.append({"code": code, "marker": None, "cites": [], "plan": False})
            continue
        position, marker = max(positions)
        tail = before[position:]
        cites = [(path, int(first), int(last or first)) for path, first, last in CITE.findall(tail)]
        found.append({"code": code, "marker": marker, "cites": cites,
                      "plan": "printed in plan mode" in " ".join(tail.split()) or marker.startswith("Anchor plan"),
                      "tail": tail})
    return found


def test_every_command_block_of_the_rollback_names_where_it_comes_from():
    found = blocks()
    assert len(found) >= 12
    for block in found:
        assert block["marker"], block["code"]
        if block["marker"] != "This release:":
            assert block["cites"], block["code"]


# --- the sandbox: what argv each command would run -------------------------------------

PRELUDE = r"""
PATH=/nonexistent-rollback-route
_record() {
  local arg
  for arg in "$@"; do printf '%d:%s' "${#arg}" "$arg" >>"$ARGV_LOG"; done
  printf '\n' >>"$ARGV_LOG"
  return 0
}
# Every external command a rollback step runs records its argv instead; any
# other command is not found and fails the run.
for _name in gcloud bq env uv bash git; do eval "$_name() { _record $_name \"\$@\"; }"; done
run_cmd() { "$@"; }
print_command() { "$@"; }
capture_cmd() { shift; "$@"; }
capture_readonly() { shift; "$@"; }
"""


def argvs(code: str, tmp_path: Path) -> list[list[str]]:
    """The argv of each external command the code would run. Nothing runs:
    PATH holds no directory, and each command a step runs is a function that records its argv."""
    log = tmp_path / "argv.log"
    log.write_bytes(b"")
    evidence = tmp_path / "evidence"
    evidence.mkdir(exist_ok=True)
    (evidence / "query.sql").write_text("SELECT 1;\n")
    env = {"ARGV_LOG": str(log), "LC_ALL": "C", "HOME": str(tmp_path), "EVIDENCE": str(evidence), **VALUES}
    result = subprocess.run(["/bin/bash", "--noprofile", "--norc", "-c", PRELUDE + "f() {\n" + code + "\n}\nf\n"],
                            env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    data, records, record, position = log.read_bytes(), [], [], 0
    while position < len(data):
        if data[position:position + 1] == b"\n":
            records.append(record)
            record = []
            position += 1
            continue
        colon = data.index(b":", position)
        size = int(data[position:colon])
        record.append(data[colon + 1:colon + 1 + size].decode())
        position = colon + 1 + size
    return records


# The one word the page changes in a copied line: the stage label of the
# runner's jobs names the rollback, so the job history tells its reads apart.
_LABEL_RENAMES = {"--label=stage:audit": "--label=stage:rollback"}


# The words the page adds to a copied command, by a word of the block they go
# into: the retry update states every retry value, as this release's phase 95
# does, where the anchor's left the doublings at the job's own value; the
# observation read carries the runner's byte cap and labels, the stage label
# naming the rollback.
_PAGE_ADDITIONS = {
    "--max-retry-attempts=3": ("--max-doublings=5",),
    "raw_observations": ("--maximum_bytes_billed=10737418240", "--label=app:pmax", "--label=env:prod",
                         "--label=stage:rollback"),
}


def _copied(argv: list[str], code: str) -> list[str]:
    added = {word for key, words in _PAGE_ADDITIONS.items() if key in code for word in words}
    return [word for word in argv if word not in added]


def _source(block: dict, anchor: Path, v230: Path) -> str:
    root = v230 if block["marker"] == "This release's lines:" else anchor
    text = "\n".join(_lines(root / path, first, last) for path, first, last in block["cites"])
    for old, new in _LABEL_RENAMES.items():
        text = text.replace(old, new)
    return text


def test_each_copied_command_runs_what_the_lines_it_cites_run(anchor, v230, tmp_path):
    checked = 0
    for block in blocks():
        if block["marker"] not in ("Anchor lines:", "This release's lines:"):
            continue
        page = argvs(block["code"], tmp_path)
        assert page, block["code"]
        assert [_copied(argv, block["code"]) for argv in page] == argvs(_source(block, anchor, v230), tmp_path), block["code"]
        checked += 1
    assert checked == 13


def test_the_retry_update_sets_every_value_this_releases_phase_95_sets(tmp_path):
    [block] = [block for block in blocks() if "--max-retry-attempts=3" in block["code"]]
    [update] = [argv for argv in argvs(block["code"], tmp_path) if argv[1:5] == ["scheduler", "jobs", "update", "http"]]
    phase95 = (PRODUCT / "deploy/phases/95-resume.sh").read_text(encoding="utf-8")
    flags = re.search(r"^SCHEDULER_RETRY_FLAGS=\((.*?)\)$", phase95, re.M | re.S).group(1).split()
    assert [word for word in update[6:] if not word.startswith(("--project=", "--location=", "--quiet"))] == flags
    assert all(addition in flags for addition in _PAGE_ADDITIONS["--max-retry-attempts=3"])


def test_a_changed_word_in_a_copied_command_is_noticed(anchor, v230, tmp_path):
    block = next(block for block in blocks() if "--max-retry-attempts=3" in block["code"])
    changed = block["code"].replace("--max-retry-attempts=3", "--max-retry-attempts=4")
    assert argvs(changed, tmp_path) != argvs(_source(block, anchor, v230), tmp_path)


def test_the_twin_lease_read_is_this_releases_because_the_anchor_never_reads_it(anchor):
    [block] = [block for block in blocks() if block["marker"] == "This release's lines:"]
    assert "lease-$DATASET_VERIFY.json" in block["code"]
    ladder = "\n".join(path.read_text() for path in (anchor / "deploy").rglob("*.sh"))
    assert "lease-$DATASET_VERIFY" not in ladder and "verify_lease" not in ladder
    assert '"lease-" + marts_dataset + ".json"' in _lines(anchor / "src/pmax_pack/cli.py", 108, 110)


# --- the anchor's ladder in plan mode --------------------------------------------------


def launch_block() -> dict:
    [block] = [block for block in blocks() if block["marker"] == "Anchor launch:"]
    return block


def launch_words() -> tuple[dict[str, str], list[str], list[str]]:
    """(the variables the launch sets, the command and its flags, the
    variables `env -u` clears). The launch runs from the rollback clone."""
    first, _, rest = launch_block()["code"].partition("\n")
    assert first == 'cd "$ROLLBACK_CLONE"'
    words = shlex.split(rest.replace("\\\n", " "))
    unset = []
    if words[0] == "env":
        words.pop(0)
        while words[0] == "-u":
            words.pop(0)
            unset.append(words.pop(0))
    assignments = {}
    while re.fullmatch(r"[A-Z_]+=.*", words[0]):
        name, _, value = words.pop(0).partition("=")
        assignments[name] = value
    return assignments, words, unset


@pytest.fixture(scope="module")
def anchor_plan(anchor, tmp_path_factory) -> str:
    """What the anchor's ladder prints in plan mode, run from the archive with
    its own test fakes and the page's launch inputs. Its environment is
    synced by uv from the anchor's lock, offline from the local cache."""
    assignments, words, unset = launch_words()
    script = anchor / "deploy/tests/rollback_route_plan.sh"

    def fill(word: str) -> str:
        # The credential is the fakes' file; every other variable takes the
        # value the fakes answer for.
        if word == "$CREDENTIAL_FILE":
            return '"$TMP/credential.yaml"'
        return shlex.quote(re.sub(r"\$([A-Z_]+)", lambda match: VALUES[match.group(1)], word))
    exports = " ".join(f"{name}={fill(value)}" for name, value in assignments.items())
    flags = " ".join(fill(word) for word in words[2:] if word != "</dev/null")
    # The operator's shell still holds what this release's last launch left;
    # the page's launch clears it, or the anchor's phase 00 refuses.
    inherited = " ".join(f"{name}={shlex.quote(value)}" for name, value in INHERITED_VALUES.items())
    clear = " ".join(f"-u {name}" for name in unset)
    script.write_text(
        "#!/usr/bin/env bash\nset -euo pipefail\n"
        'source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"\n'
        "printf '\\nstorage: window\\n' >>\"$TMP/config.yaml\"\n"
        f"export {inherited}\n"
        'PATH="$TMP/bin:$PATH" FAKE_CONFIG="$TMP/config.yaml" FAKE_JOB_EXISTS=1 FAKE_CONFIG_OBJECT_EXISTS=1 \\\n'
        f'  env {clear} {exports} "$DEPLOY" {flags} --plan\n')
    env = {key: value for key, value in os.environ.items()
           if key not in ("VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT", "PYTHONPATH", "UV_NO_SYNC")}
    env["UV_OFFLINE"] = "1"
    result = subprocess.run(["bash", str(script)], cwd=anchor, env=env, capture_output=True, text=True,
                            check=False, stdin=subprocess.DEVNULL, timeout=600)
    if result.returncode != 0 and re.search(r"offline|network|Failed to (fetch|download)|No solution",
                                            result.stderr):
        pytest.skip("the anchor's environment cannot be synced offline from the uv cache: " + result.stderr[-300:])
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    assert "Deployment phases complete." in result.stdout
    return result.stdout


def plan_argvs(text: str) -> list[list[str]]:
    found = []
    for line in text.splitlines():
        if not line.startswith("PLAN  "):
            continue
        try:
            found.append([re.sub(r"^PMAX_CONFIG=.*", "PMAX_CONFIG=<config>", word) for word in shlex.split(line[6:])])
        except ValueError:
            continue
    return found


def test_each_command_marked_as_printed_is_what_the_anchors_ladder_prints(anchor_plan, anchor, v230, tmp_path):
    printed = plan_argvs(anchor_plan)
    checked = 0
    for block in blocks():
        if not block["plan"]:
            continue
        for argv in argvs(block["code"], tmp_path):
            argv = [re.sub(r"^PMAX_CONFIG=.*", "PMAX_CONFIG=<config>", word) for word in _copied(argv, block["code"])]
            assert argv in printed, argv
            checked += 1
        if block["marker"].startswith("Anchor plan"):
            source = _source(block, anchor, v230)
            assert "gcloud monitoring policies list" in source
    # Every command the anchor prints that the route runs; the failed-job
    # policy read is this release's, with its state and channels.
    assert checked == 15


def test_the_launch_pins_phase_70_to_the_published_date_and_deploys_the_anchors_image(anchor_plan):
    published, image = VALUES["PUBLISHED_DATE"], VALUES["ANCHOR_IMAGE_REF"]
    assert f"--args=rebuild\\,--as-of\\,{published}\\,--target-dataset\\,pmax_marts" in anchor_plan
    assert f"gcloud run jobs deploy pmax-pack-daily --project=test-pmax-project --region=europe-west1 " \
           f"--image={image}" in anchor_plan
    assert "gcloud builds submit" not in anchor_plan


def test_the_launch_is_the_anchors_unsigned_upgrade_and_stops_before_its_resume(anchor):
    assignments, words, unset = launch_words()
    assert unset == list(INHERITED)
    assert words[:2] == ["bash", "deploy/deploy.sh"] and words[-1] == "</dev/null"
    usage = _lines(anchor / "deploy/deploy.sh", 12, 13)
    flags = [word for word in words[2:-1] if word.startswith("--")]
    assert flags == ["--project", "--region", "--config-uri", "--credential-file", "--upgrade"]
    assert all(flag in usage for flag in flags)
    assert assignments == {"PMAX_RUN_DAY": "$LAUNCH_DAY", "PMAX_MIGRATION_REVIEWED": "1",
                           "PMAX_CONFIRMED_PHASES": "10-apis,40-iam,45-wif,55-invoker,68-migration",
                           "PMAX_IMAGE_REF": "$ANCHOR_IMAGE_REF"}
    ladder = "\n".join(path.read_text() for path in (anchor / "deploy").rglob("*.sh") if "tests" not in path.parts)
    for name in assignments:
        assert "${" + name in ladder, name
    # The confirmed phases are the anchor's human-run phases before phase 80.
    specs = re.findall(r'"(\d\d)-([a-z-]+)\|(human-run|agent-safe)"', ladder)
    assert assignments["PMAX_CONFIRMED_PHASES"].split(",") == \
        [f"{number}-{name}" for number, name, owner in specs if owner == "human-run" and int(number) < 80]
    route = rollback_section()
    for word in ("PMAX_SIGNED_REVIEW=", "PMAX_PARITY_LOCAL_CONFIRMED=1 ", "PMAX_ALERT_CONFIRMED=",
                 "PMAX_SKIPPED_ALERT_SILENT=", "--yes", "--apply", "85-review", "PMAX_FORCE_BUILD"):
        assert word not in route, word


# --- the prose cites ---------------------------------------------------------------------

# Each place the page names, and what the anchor's lines there say.
PINS = {
    ("deploy/phases/00-preflight.sh", 240, 240): "verify_anchor_checkout",
    ("deploy/phases/88-rehearsal.sh", 31, 31): "verify_anchor_checkout",
    ("deploy/deploy.sh", 369, 388): "verify_anchor_digest",
    ("deploy/lib/rollback_release.py", 36, 37): 'ANCHOR_RELEASE = "v2.1.0"',
    ("deploy/phases/30-secret.sh", 68, 69): "deployment.yaml",
    ("deploy/phases/65-config.sh", 54, 67): 'echo "image: $IMAGE_REF"',
    ("deploy/phases/75-lease-drill.sh", 40, 51): "may still be running",
    ("src/pmax_pack/retention.py", 386, 428): "retention never-expire guard: refused",
    ("deploy/phases/50-build-deploy.sh", 6, 15): "PMAX_IMAGE_REF",
    ("deploy/phases/25-dry-run.sh", 4, 4): 'RUN_DAY="${PMAX_RUN_DAY:-',
    ("deploy/phases/70-first-run.sh", 150, 162): '"rebuild,--as-of,$RUN_DAY,--target-dataset,$DATASET_MARTS"',
    ("deploy/phases/68-migration.sh", 14, 19): "PMAX_RETENTION_CONFIRMED=never",
    ("deploy/phases/80-parity.sh", 97, 98): "run the printed local parity command as $OPERATOR_IDENTITY, then set "
                                            "PMAX_PARITY_LOCAL_CONFIRMED=1",
    ("src/pmax_pack/cli.py", 284, 288): "datetime.now(timezone.utc).date()",
    ("deploy/phases/95-resume.sh", 42, 46): "latest_observed_day",
    ("deploy/phases/60-scheduler.sh", 10, 10): "--max-retry-attempts=0",
    ("src/pmax_pack/cli.py", 108, 110): '"lease-"',
    ("deploy/phases/70-first-run.sh", 44, 47): "PHASE70_STEPS=(rebuild run history)",
    ("src/pmax_pack/cli.py", 511, 517): "raise _OlderAsOfRefused(decision)",
    ("src/pmax_pack/cli.py", 138, 155): "the publish stage replaces the whole reporting window",
    ("deploy/phases/75-lease-drill.sh", 11, 14): 'CONTENDER_RUN_ID="ldc-$LEASE_RUN_SUFFIX"',
    ("deploy/deploy.sh", 94, 105): 'printf -v "$target" \'%s\' "PLAN_VALUE"',
    ("deploy/phases/30-secret.sh", 79, 83): 'record.get("sm_resource") != sys.argv[2]',
    ("deploy/phases/00-preflight.sh", 218, 228): "PMAX_SIGNED_REVIEW",
    ("deploy/deploy.sh", 552, 561): "PMAX_SKIPPED_ALERT_SILENT",
    ("deploy/phases/70-first-run.sh", 136, 146): "settled execution belongs to a different phase-70 request",
    ("deploy/deploy.sh", 825, 828): 'state["image_ref"] not in (None, requested)',
    ("deploy/phases/25-dry-run.sh", 40, 45): "keeping the recorded observation baseline",
    ("src/pmax_pack/cli.py", 291, 299): 'base = f"{args.command}-{run_day.isoformat()}-{stamp}"',
    ("src/pmax_pack/report.py", 221, 223): 'return f"reports/{self.deployment}/{self.run_id}.md"',
    ("src/pmax_pack/report.py", 662, 662): 'return f"gs://{bucket}/{report.object_name}"',
    ("src/pmax_pack/report.py", 401, 411): "f\"- Dry run: {'yes' if source.dry_run else 'no'}\"",
}


def test_each_place_the_page_names_says_what_the_page_reads_there(anchor):
    cited = {(path, int(first), int(last or first)) for path, first, last in CITE.findall(rollback_section())}
    for (path, first, last), words in PINS.items():
        assert (path, first, last) in cited, (path, first, last)
        assert words in _lines(anchor / path, first, last), (path, first, last)
    assert "deploy: run the printed local parity command as ..., then set PMAX_PARITY_LOCAL_CONFIRMED=1" in \
        " ".join(rollback_section().split())
    assert "export PMAX_NOTIFICATION_CHANNEL" in _lines(anchor / "RUNBOOK.md", 112, 118)
    assert "lines 112 to 118" in rollback_section()


def _prose(text: str) -> str:
    return re.sub(r"`[^`]*`", "", re.sub(r"```.*?```", "", text, flags=re.S))


def test_the_page_says_what_was_not_run_and_the_rules_of_the_route():
    route = " ".join(rollback_section().split())
    for sentence in ("No part of this route has run against a live project",
                     "After a column is dropped, BigQuery no longer copies that table with `bq cp` or in the "
                     "console, so the copy comes first",
                     "is never corrected by hand",
                     "Clearing an expiry does not bring back a partition that has already expired",
                     "the owner's word on the day", "Emptying one is the owner's decision"):
        assert sentence in route, sentence
    assert "### Not exercised" in rollback_section()
    whole = PAGE.read_text(encoding="utf-8")
    assert chr(0x2014) not in whole and chr(0x2013) not in whole
    assert not re.search(r"\b(review|reviews|reviewer|reviewers|audit|audits)\b", _prose(whole), re.I)
    # Every section of the upgrade before the rollback holds text.
    head = whole[:whole.index("\n## Rollback\n")]
    sections = re.split(r"^## .*$", head, flags=re.M)[1:]
    assert sections and all(section.strip() for section in sections)


def test_the_afterwards_list_names_the_six_tables_this_release_added():
    step = rollback_section().split("8. **Afterwards.**", 1)[1].split("###", 1)[0]
    named = set(re.findall(r"`(\w+)`", step))
    added = {table for role, table in ADDED_TABLES if role == "reporting"}
    assert len(added) == 6 and added <= named
    assert not named & set(ANCHOR_REPORTING_DDL)


def test_the_inventory_commands_on_the_page_parse(tmp_path):
    seen = set()
    for block in blocks():
        if block["marker"] != "This release:":
            continue
        for argv in argvs(block["code"], tmp_path):
            assert argv[:5] == ["env", "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=", "uv", "run", "python"]
            assert argv[5] == "deploy/lib/rollback_inventory.py"
            parsed = parse(argv[6:])
            seen.add(parsed.command)
    assert seen == {"inventory", "published", "drill", "launch-day"}


def parse(argv: list[str]):
    """The inventory's own parser on ARGV, without running it."""
    import argparse

    captured = {}

    original = argparse.ArgumentParser.parse_args

    def stop(self, args=None, namespace=None):
        captured["args"] = original(self, args, namespace)
        raise SystemExit(0)
    argparse.ArgumentParser.parse_args = stop
    try:
        with pytest.raises(SystemExit):
            inventory.main(argv)
    finally:
        argparse.ArgumentParser.parse_args = original
    return captured["args"]


# --- the inventory against a fake reader -------------------------------------------------


def config():
    from pmax_pack.config import load_config

    return load_config(str(EXAMPLE))


class FakeBigQuery:
    """Answers the inventory's reads from a state; refuses anything else."""

    def __init__(self, cfg, *, columns=None, tables=None, options=None, published=None, ledger=None,
                 unlisted=None, size=GIB, copies=None):
        self.project = cfg.deployment.project
        # The asset link table's logical bytes (None: PARTITIONS answers a
        # NULL sum), and the columns of this release each copy holds.
        self.size = size
        self.copies = copies or {}
        names = inventory.datasets(cfg)
        self.names = {value: key for key, value in names.items()}
        self.columns = columns if columns is not None else inventory.anchor_columns()
        self.options = options or {}
        # TABLE_OPTIONS holds options of tables that exist, so each table with
        # an option is listed too, less UNLISTED: a table dropped between the
        # two reads.
        self.tables = {role: set((tables or {}).get(role, ())) | set(self.options.get(role, {}))
                       for role in {*(tables or {}), *self.options}}
        for role, gone in (unlisted or {}).items():
            self.tables[role] = self.tables.get(role, set()) - set(gone)
        self.published = published or {}
        self.ledger = ledger or []
        self.sent: list[str] = []

    def __call__(self, sql: str, cap: int = inventory.READ_CAP) -> list[dict]:
        self.sent.append(sql)
        assert sql.startswith("SELECT ") and ";" not in sql, sql
        match = re.search(rf"`{self.project}\.(\w+)\.INFORMATION_SCHEMA\.(\w+)`", sql)
        if match:
            role, view = self.names[match.group(1)], match.group(2)
            if view == "COLUMNS" and role == "snapshots":
                assert f"STARTS_WITH(table_name, '{inventory.COPY_PREFIX}')" in sql, sql
                return [{"table_name": table, "column_name": name}
                        for table, names in self.copies.items() for name in names]
            if view == "COLUMNS":
                assert role == "raw", sql
                return [{"column_name": name} for name in self.columns]
            if view == "PARTITIONS":
                assert role == "raw" and sql.endswith("WHERE table_name = 'entities_asset_group_asset'"), sql
                return [{"partitions": 0 if self.size is None else 30, "logical_bytes": self.size}]
            if view == "TABLES":
                return [{"table_name": name} for name in sorted(self.tables.get(role, ()))]
            if view == "TABLE_OPTIONS":
                return [{"table_name": table, "option_name": name, "option_value": value}
                        for table, values in self.options.get(role, {}).items() for name, value in values.items()]
        if "AS row_count" in sql:
            return [self.published[table] for table in re.findall(r"SELECT '(\w+)' AS table_name", sql)]
        if ".runs`" in sql:
            return self.ledger
        raise AssertionError(f"an unexpected read: {sql}")


def eleven(cfg) -> dict[str, dict[str, dict[str, str]]]:
    """The live tables this release gives an expiry in window mode, by dataset
    role, read from this release's own retention contract."""
    from pmax_pack import cli, retention
    from pmax_pack.runner import load_manifest

    added = {table for _, table in ADDED_TABLES}
    found: dict[str, dict] = {"raw": {}, "marts": {}, "twin": {}}
    for target, role_of in ((None, {cfg.datasets.raw: "raw", cfg.datasets.marts: "marts"}),
                            (cfg.datasets.marts_verify, {cfg.datasets.marts_verify: "twin"})):
        for table, days in retention.expected_retention(cfg, load_manifest(cli._MANIFEST_PATH), target).items():
            dataset, name = table.split(".")[1:]
            if name in added and days is not None:
                found[role_of[dataset]][name] = {"partition_expiration_days": f"{float(days)}"}
    return found


def records(tmp_path: Path, *, chain=(IMAGE_A,), image=IMAGE_B) -> Path:
    folder = tmp_path / "records"
    folder.mkdir(parents=True)
    (folder / "rollback-anchor.txt").write_text(f"anchor_digest={ANCHOR_IMAGE}\nanchor_source_commit={'1' * 40}\n")
    (folder / "ladder-continuation.json").write_text(json.dumps(
        {"version": 1, "project": "your-project-id", "region": "europe-west1", "pass_number": 1,
         "upgrade": True, "generation": GENERATION, "baselines": {}, "image_ref": image,
         "chain_candidates": list(chain),
         "deploy_mark": {"state": "deployed", "image": image, "previous": IMAGE_A}}))
    return folder


def retention_record(folder: Path, image: str, tables: list[str], altered: list[str], *, twin=None,
                     status="succeeded") -> Path:
    name = ("rehearsal-retention-" if twin else "retention-") + inventory.image_key(image) + ".json"
    path = folder / name
    path.write_text(json.dumps({
        "digest": image, "target_dataset": twin,
        "original_inventory": [{"table": table, "original_option": None, "after_option": 91} for table in tables],
        "attempts": [{"timestamp": "2026-12-10T05:00:00+00:00", "status": status, "tables_altered": altered}]}))
    return path


def run(argv: list[str], fake, *, code: int = 0, at: datetime = AT) -> str:
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(argv, reader=fake, now=lambda: at) == code
    return out.getvalue()


def statements(output: str) -> list[str]:
    return [line.strip() for line in output.splitlines() if line.strip().startswith("ALTER TABLE")
            and "partition_expiration_days" in line]


def qualified(cfg, role: str, tables) -> list[str]:
    dataset = inventory.datasets(cfg)[role]
    return [f"{cfg.deployment.project}.{dataset}.{table}" for table in tables]


def test_eleven_live_statements_after_candidate_a_applied_and_b_recorded_nothing(tmp_path):
    cfg = config()
    state = eleven(cfg)
    assert sum(len(state[role]) for role in ("raw", "marts")) == 11
    folder = records(tmp_path)
    live = [*qualified(cfg, "marts", state["marts"]), *qualified(cfg, "raw", state["raw"])]
    retention_record(folder, IMAGE_A, live, live)
    fake = FakeBigQuery(cfg, options={"raw": state["raw"], "marts": state["marts"]})
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(folder), "--day", DAY.isoformat()], fake)
    assert sorted(statements(output)) == sorted(
        f"ALTER TABLE `{table}` SET OPTIONS (partition_expiration_days = NULL);" for table in live)
    assert "RETENTION STATEMENTS  live: 11, twin: 0" in output
    # Both candidates' records are listed; B has none, the anchor is not a candidate.
    assert f"retention-{inventory.image_key(IMAGE_A)}.json: target live, original inventory of 11" in output
    assert f"retention-{inventory.image_key(IMAGE_B)}.json: none" in output
    assert f"candidate {ANCHOR_IMAGE}" not in output

    # B's apply then found nothing to change: its record is empty, the tables still expire.
    retention_record(folder, IMAGE_B, [], [])
    again = run(["inventory", "--config", str(EXAMPLE), "--records", str(folder), "--day", DAY.isoformat()], fake)
    assert statements(again) == statements(output)
    assert f"retention-{inventory.image_key(IMAGE_B)}.json: target live, original inventory of 0 table(s)" in again


def test_three_statements_after_an_apply_cut_at_three_tables_where_the_record_holds_eleven(tmp_path):
    from pmax_pack.retention import rollback_statements

    cfg = config()
    state = eleven(cfg)
    live = [*qualified(cfg, "marts", state["marts"]), *qualified(cfg, "raw", state["raw"])]
    folder = records(tmp_path, chain=())
    record = retention_record(folder, IMAGE_B, live, live[:3], status="failed")
    cut = {table.rsplit(".", 1)[1] for table in live[:3]}
    options = {role: {table: value for table, value in state[role].items() if table in cut}
               for role in ("raw", "marts")}
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(folder)],
                 FakeBigQuery(cfg, options=options))
    assert sorted(statements(output)) == sorted(
        f"ALTER TABLE `{table}` SET OPTIONS (partition_expiration_days = NULL);" for table in live[:3])
    # The record's own rollback would have set all eleven.
    assert len(rollback_statements(record)) == 11


def test_the_twins_five_after_a_failed_phase_88_changed_the_twin_before_any_phase_89(tmp_path):
    cfg = config()
    state = eleven(cfg)
    assert len(state["twin"]) == 5
    folder = records(tmp_path, chain=())
    retention_record(folder, IMAGE_B, qualified(cfg, "twin", state["twin"]), [], twin=cfg.datasets.marts_verify,
                     status="failed")
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(folder)],
                 FakeBigQuery(cfg, options={"twin": state["twin"]}))
    assert sorted(statements(output)) == sorted(
        f"ALTER TABLE `{table}` SET OPTIONS (partition_expiration_days = NULL);"
        for table in qualified(cfg, "twin", state["twin"]))
    assert "RETENTION STATEMENTS  live: 0, twin: 5" in output
    assert f"rehearsal-retention-{inventory.image_key(IMAGE_B)}.json: target {cfg.datasets.marts_verify}" in output


def test_no_statement_names_a_table_the_anchor_has_and_no_write_is_sent(tmp_path):
    from pmax_pack import cli, retention
    from pmax_pack.runner import load_manifest

    cfg = config()
    state = eleven(cfg)
    manifest = load_manifest(cli._MANIFEST_PATH)
    added = {table for _, table in ADDED_TABLES}
    # Every table of the contract carries an expiry, the anchor's included,
    # some with a value the anchor would not set.
    options = {"raw": {}, "marts": {}, "twin": {}}
    names = {value: key for key, value in inventory.datasets(cfg).items()}
    for target in (None, cfg.datasets.marts_verify):
        for table in retention.expected_retention(cfg, manifest, target):
            dataset, name = table.split(".")[1:]
            if names[dataset] in options:
                options[names[dataset]][name] = {"partition_expiration_days": "7.0"}
    fake = FakeBigQuery(cfg, options=options, tables={"raw": {"entities_campaign"}})
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path))], fake)
    found = statements(output)
    # One for each added table with an expiry: every added raw and marts table
    # live, every added marts table on the twin; none for a table the anchor has.
    assert len(found) == len(inventory.added_tables("raw")) + 2 * len(inventory.added_tables("marts"))
    for statement in found:
        assert re.search(r"\.(\w+)` SET", statement).group(1) in added
    assert not [line for line in output.splitlines() if "= NULL" in line
                and re.search(r"\.(\w+)` SET", line).group(1) not in added]
    assert set(state["raw"]) | set(state["marts"]) <= {re.search(r"\.(\w+)` SET", s).group(1) for s in found}
    # Only reads were sent: one SELECT each, on INFORMATION_SCHEMA.
    assert fake.sent and all(sql.startswith("SELECT ") and "INFORMATION_SCHEMA" in sql for sql in fake.sent)


def test_the_raw_schema_statements_are_written_for_the_columns_that_exist(tmp_path):
    cfg = config()
    added = inventory.added_columns()
    assert len(added) == 4
    fake = FakeBigQuery(cfg, columns=[*inventory.anchor_columns(), *added[:2]])
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--day", "2026-12-14",
                  "--sql-dir", str(sql_dir)], fake)
    assert f"{added[0]}: present" in output and f"{added[3]}: absent" in output
    assert "the columns differ from the anchor's raw spec" in output
    raw, snapshots = cfg.datasets.raw, cfg.datasets.snapshots
    project = cfg.deployment.project
    # A query copy, never a table copy, under a name of its own second and
    # without IF NOT EXISTS: a copy of that name already there fails it.
    assert (sql_dir / "policy-copy.sql").read_text() == (
        f"CREATE TABLE `{project}.{snapshots}.entities_asset_group_asset__pre_rollback_20261214_093005` "
        f"AS SELECT * FROM `{project}.{raw}.entities_asset_group_asset`;\n")
    # One statement for every column left, so no cut can come between two of them.
    drop = (sql_dir / "drop-columns.sql").read_text()
    assert re.findall(r"DROP COLUMN IF EXISTS (\w+)[,;]", drop) == added[:2]
    assert drop.count("ALTER TABLE") == 1 and drop.count(";") == 1 and drop.endswith(";\n")
    assert "copy_rows" in (sql_dir / "policy-copy-check.sql").read_text()
    assert (sql_dir / "retention-live.sql").read_text() == ""
    # After the drop the columns equal the anchor's spec and no schema statement is left.
    after = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path / "x"))],
                FakeBigQuery(cfg))
    assert "the columns equal the anchor's raw spec" in after
    assert "SCHEMA STATEMENTS  none" in after


def test_the_drop_statements_are_the_ones_the_anchor_load_proof_runs_on_its_scratch_copy():
    import anchor_load_proof

    cfg = config()
    proof = anchor_load_proof.statements(cfg.deployment.project, cfg.datasets.raw, "scratch")["drop_columns"]
    ours = inventory.schema_statements(cfg, {"columns": [*inventory.anchor_columns(), *inventory.added_columns()]},
                                       AT)["drop-columns"]
    copy = f"`{cfg.deployment.project}.scratch.{anchor_load_proof.COPY_TABLE}`"
    live = f"`{cfg.deployment.project}.{cfg.datasets.raw}.entities_asset_group_asset`"
    assert ours == proof.replace(copy, live)


def test_plan_mode_prints_the_reads_and_needs_no_google_cloud(tmp_path, monkeypatch):
    def refuse(*_args, **_kwargs):
        raise AssertionError("plan mode reached Google Cloud")
    monkeypatch.setattr(inventory, "bigquery_reader", refuse)
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)),
                               "--plan"]) == 0
        assert inventory.main(["published", "--config", str(EXAMPLE), "--plan"]) == 0
    printed = out.getvalue()
    assert printed.count("PLAN  read SELECT") >= 8
    assert "ALTER TABLE" not in printed.replace("PLAN  then", "")


def test_a_live_read_runs_as_the_verified_operator(monkeypatch):
    from types import SimpleNamespace

    from google.cloud import bigquery

    made = {}

    class Client:
        def __init__(self, **kwargs):
            made.update(kwargs)

        def query(self, sql, job_config):
            made["job"] = job_config
            return SimpleNamespace(result=lambda: [])
    monkeypatch.setattr(bigquery, "Client", Client)
    credentials = object()
    out = io.StringIO()
    with redirect_stdout(out):
        read = inventory.bigquery_reader(config(), DAY, lambda: SimpleNamespace(principal="operator",
                                                                                credentials=credentials))
        assert read("SELECT 1") == []
    assert made["credentials"] is credentials
    assert made["job"].maximum_bytes_billed == inventory.READ_CAP
    assert "impersonation off" in out.getvalue()


def test_a_statement_that_is_not_one_select_is_never_sent():
    for sql in ("ALTER TABLE `p.d.t` SET OPTIONS (partition_expiration_days = NULL)", "SELECT 1; DROP TABLE x"):
        with pytest.raises(SystemExit):
            inventory.checked(sql)


def test_the_published_list_names_the_six_tables_after_a_rollback_on_the_day_of_the_last_publish():
    cfg = config()
    added = [table for role, table in ADDED_TABLES if role == "reporting"]
    # The anchor's run of the day republished the eight; the six keep the
    # candidate's last publish of the same day, and one of them is empty.
    published = {table: publication_row(table, 10, "run-anchor-ldo-1") for table in ANCHOR_REPORTING_DDL}
    published.update({table: publication_row(table, 5, "run-candidate") for table in added})
    published["product_groups"] = publication_row("product_groups", 0, None)
    fake = FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published,
                        ledger=[{"run_id": "run-anchor-ldo-1", "status": "SUCCESS", "image_digest": ANCHOR_IMAGE,
                                 "report_uri": "gs://test-report-bucket/r.md", "as_of": "2026-12-14"}])
    output = run(["published", "--config", str(EXAMPLE)], fake)
    stale = [line.split(":")[0].strip() for line in output.splitlines() if "stale from the rollback on" in line]
    assert sorted(stale) == sorted(added)
    assert "product_groups: exists, empty: no rows, so no run id and no as_of" in output
    assert "placements: exists, 5 rows, run id run-candidate, as_of 2026-12-14" in output
    assert "the anchor's eight tables: one run id run-anchor-ldo-1, one as_of 2026-12-14" in output
    assert f"run-anchor-ldo-1: SUCCESS, image {ANCHOR_IMAGE}" in output
    # An absent table is said to be absent, and no read names it.
    del published["countries"]
    fake = FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published)
    output = run(["published", "--config", str(EXAMPLE)], fake)
    assert re.search(r"countries: absent \[added by this release", output)
    assert not any("countries`" in sql for sql in fake.sent)


def publication_row(table: str, rows: int, run_id: str | None, as_of: str = "2026-12-14") -> dict:
    """One table's row of the publication read (release_proof.publication_sql):
    ROWS rows, each with RUN_ID and AS_OF, or no rows at all."""
    return {"table_name": table, "row_count": rows, "run_rows": rows, "run_ids": 1 if rows else 0,
            "run_id": run_id if rows else None, "as_of_rows": rows, "as_of_days": 1 if rows else 0,
            "as_of": as_of if rows else None}


def anchor_publication(**changed: dict) -> dict[str, dict]:
    """Every published table, the anchor's eight on one run of one day,
    with the rows of CHANGED merged into the tables they name."""
    published = {table: publication_row(table, 10, "run-anchor-ldo-1") for table in ANCHOR_REPORTING_DDL}
    published.update({table: publication_row(table, 5, "run-candidate")
                      for role, table in ADDED_TABLES if role == "reporting"})
    for table, values in changed.items():
        published[table] = {**published[table], **values}
    return published


@pytest.mark.parametrize("changed", [
    {"campaign_truth": {"run_id": "run-candidate"}},
    {"campaign_truth": {"run_ids": 2}},
    {"cohort_asset": {"as_of_days": 2}},
], ids=["one table on another run", "one table holds a second run", "one table holds a second day"])
def test_the_anchors_eight_tables_are_one_run_only_when_each_holds_one_run_and_one_day(changed):
    """The verdict step 6 of the rollback reads: a table that still mixes the
    anchor's run with another, or two days, is not one run, even when its
    smallest run id and day equal the other seven's."""
    cfg = config()
    assert set(changed) <= set(ANCHOR_REPORTING_DDL)
    published = anchor_publication(**changed)
    fake = FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published)
    output = run(["published", "--config", str(EXAMPLE)], fake, code=1)
    assert "the anchor's eight tables do not carry one run id and one as_of" in output
    assert "the anchor's eight tables: one run id" not in output


def test_the_publication_read_is_sent_under_a_cap_that_covers_each_table_it_names(monkeypatch):
    """BigQuery bills at least 10 MiB for each table a query reads and refuses
    a job whose cap is below that before it runs (deploy/phases/88-rehearsal.sh,
    scripts/lint_plan_commands.py). The publication read names every published
    table that exists, fourteen after the upgrade."""
    from types import SimpleNamespace

    from google.cloud import bigquery

    published = anchor_publication()
    caps: dict[str, int] = {}

    class Client:
        def __init__(self, **kwargs):
            pass

        def query(self, sql, job_config):
            caps[sql] = job_config.maximum_bytes_billed
            if "INFORMATION_SCHEMA.TABLES" in sql:
                rows = [{"table_name": table} for table in published]
            elif "AS row_count" in sql:
                rows = [published[table] for table in re.findall(r"SELECT '(\w+)' AS table_name", sql)]
            else:
                rows = []
            return SimpleNamespace(result=lambda: rows)
    monkeypatch.setattr(bigquery, "Client", Client)
    with redirect_stdout(io.StringIO()):
        read = inventory.bigquery_reader(config(), DAY, lambda: SimpleNamespace(principal="operator",
                                                                                credentials=object()))
        inventory.published_report(config(), read)
    [publication] = [sql for sql in caps if "AS row_count" in sql]
    named = re.findall(r"SELECT '(\w+)' AS table_name", publication)
    assert len(named) == len(published) == 14
    assert caps[publication] >= 10 * 1024 * 1024 * len(named)
    # Every other read keeps the cap of one INFORMATION_SCHEMA view or table.
    assert {cap for sql, cap in caps.items() if sql != publication} == {inventory.READ_CAP}


def test_a_second_inventory_into_the_same_folder_leaves_no_statement_of_the_first(tmp_path):
    """Step 4 runs the inventory again after the drop. Each file the inventory
    owns is written on every run, empty when it has nothing to do, so no file
    of an earlier run is left in the folder looking current."""
    cfg = config()
    sql_dir = tmp_path / "evidence"
    owned = ["retention-live", "retention-twin", "policy-copy", "policy-copy-check", "drop-columns"]
    before = FakeBigQuery(cfg, columns=[*inventory.anchor_columns(), *inventory.added_columns()],
                          options=eleven(cfg))
    run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path / "a")), "--day", "2026-12-14",
         "--sql-dir", str(sql_dir)], before)
    assert all((sql_dir / f"{name}.sql").read_text().strip() for name in owned)
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path / "b")),
                  "--sql-dir", str(sql_dir)], FakeBigQuery(cfg))
    assert sorted(path.stem for path in sql_dir.iterdir()) == sorted(owned)
    assert {name: (sql_dir / f"{name}.sql").read_text() for name in owned} == {name: "" for name in owned}
    assert all(f"WROTE  {sql_dir / (name + '.sql')}" in output for name in owned)


# --- the anchor's own retention guards ----------------------------------------------------

ANCHOR_GUARDS = r"""
import json, sys
sys.path.insert(0, sys.argv[1])
from pmax_pack.config import load_config
from pmax_pack.runner import load_manifest
from pmax_pack import retention
config = load_config(sys.argv[2])
manifest = load_manifest(sys.argv[3])
payload = json.loads(sys.argv[4])
target = payload["target"]
live = retention.TableOptions()
for table, days in payload["options"].items():
    live[table] = days
changes = retention.retention_changes(config, manifest, live, target_dataset=target)
try:
    retention.alter_statements(changes)
    retention.assert_table_expirations(config, manifest, live, target_dataset=target)
    guard = "PASS"
except ValueError as exc:
    guard = str(exc)
expected = retention.expected_retention(config, manifest, target)
print(json.dumps({"guard": guard, "changes": [change.table for change in changes],
                  "expected": {table: days for table, days in expected.items() if days is not None},
                  "module": retention.__file__}))
"""


def anchor_guards(anchor: Path, target: str | None, options: dict[str, float | None]) -> dict:
    result = subprocess.run([sys.executable, "-I", "-c", ANCHOR_GUARDS, str(anchor / "src"),
                             str(anchor / "config/example.yaml"), str(anchor / "src/pmax_pack/manifest.yaml"),
                             json.dumps({"target": target, "options": options})],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    answer = json.loads(result.stdout)
    assert answer["module"].startswith(str(anchor)), answer["module"]
    return answer


@pytest.mark.parametrize("twin", [False, True], ids=["live", "twin"])
def test_the_anchors_guards_refuse_the_new_expiries_and_pass_after_the_inventorys_statements(anchor, tmp_path, twin):
    cfg = config()
    state = eleven(cfg)
    target = cfg.datasets.marts_verify if twin else None
    roles = ("twin",) if twin else ("raw", "marts")
    # The anchor's own contract holds for its tables; the new ones carry
    # this release's expiry.
    anchor_expected = anchor_guards(anchor, target, {})["expected"]
    options = dict(anchor_expected)
    for role in roles:
        options.update({table: float(value["partition_expiration_days"])
                        for table, value in zip(qualified(cfg, role, state[role]), state[role].values())})
    before = anchor_guards(anchor, target, options)
    assert before["guard"].startswith("retention never-expire guard: refused")
    assert sorted(before["changes"]) == sorted(table for role in roles for table in qualified(cfg, role, state[role]))
    assert len(before["changes"]) == (5 if twin else 11)

    # The inventory reads the same options and prints its statements; they are
    # applied to the options, and the anchor reads again.
    names = {value: key for key, value in inventory.datasets(cfg).items()}
    held = {"raw": {}, "marts": {}, "twin": {}}
    for table, days in options.items():
        dataset, name = table.split(".")[1:]
        held[names[dataset]][name] = {"partition_expiration_days": str(days)}
    fake = FakeBigQuery(cfg, options=held)
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path))], fake)
    after = dict(options)
    for statement in statements(output):
        table = re.search(r"`([^`]+)`", statement).group(1)
        assert table not in anchor_expected
        after.pop(table)
    result = anchor_guards(anchor, target, after)
    assert (result["guard"], result["changes"]) == ("PASS", [])


# --- the anchor's tables in the retention preview ------------------------------------------


def anchor_expected(cfg, anchor: Path, twin: bool) -> dict[str, int]:
    """The anchor's own contract: each table it expects to expire, by name."""
    target = cfg.datasets.marts_verify if twin else None
    return {table.split(".", 1)[1]: days for table, days in anchor_guards(anchor, target, {})["expected"].items()}


def test_the_inventory_holds_the_anchors_own_contract_of_tables_that_expire(anchor):
    cfg = config()
    ours = inventory.anchor_expiries(cfg)
    names = inventory.datasets(cfg)
    live = {f"{names[role]}.{table}": days for role in ("raw", "marts") for table, days in ours[role].items()}
    assert live and live == anchor_expected(cfg, anchor, twin=False)
    twin = {f"{names['twin']}.{table}": days for table, days in ours["twin"].items()}
    assert twin and twin == anchor_expected(cfg, anchor, twin=True)


def test_an_absent_twin_table_explains_the_anchors_preview_line_and_is_left_alone(anchor, tmp_path):
    """Phase 88 drops the twin's cohort tables before its rebuild and the twin
    keeps tables seven days, so a twin table the anchor expects can be
    absent. The anchor's preview reads it as a table without an expiry and
    prints an ALTER TABLE line for it; the inventory names that line, sends
    no statement for it, and its guards still pass."""
    cfg = config()
    expected = inventory.anchor_expiries(cfg)
    names = inventory.datasets(cfg)
    project = cfg.deployment.project
    gone = sorted(expected["twin"])[:2]
    twin = {table: {"partition_expiration_days": f"{float(days)}"}
            for table, days in expected["twin"].items() if table not in gone}
    live = {role: {table: {"partition_expiration_days": f"{float(days)}"} for table, days in expected[role].items()}
            for role in ("raw", "marts")}
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path))],
                 FakeBigQuery(cfg, options={**live, "twin": twin}))
    assert statements(output) == []
    named = re.findall(r"prints this line for it: (ALTER TABLE .*;)$", output, re.M)
    preview = anchor_guards(anchor, cfg.datasets.marts_verify,
                            {f"{project}.{names['twin']}.{table}": float(value["partition_expiration_days"])
                             for table, value in twin.items()})
    assert preview["guard"] == "PASS"
    assert sorted(preview["changes"]) == sorted(f"{project}.{names['twin']}.{table}" for table in gone)
    assert sorted(named) == sorted(inventory.anchor_preview_line(project, names["twin"], table, expected["twin"][table])
                                   for table in gone)
    for table in gone:
        assert f"{table}: absent from the twin, which is disposable: leave it" in output
    assert f"twin {project}.{names['twin']}: {len(expected['twin'])} expected, 2 absent, 0 with another expiry" in output
    assert "stop and report it" not in output


def test_a_live_table_of_the_anchors_that_is_absent_or_expires_otherwise_is_a_stop(tmp_path):
    cfg = config()
    expected = inventory.anchor_expiries(cfg)
    marts = {table: {"partition_expiration_days": f"{float(days)}"} for table, days in expected["marts"].items()}
    absent, other = sorted(marts)[:2]
    del marts[absent]
    marts[other] = {"partition_expiration_days": "7.0"}
    raw = {table: {"partition_expiration_days": f"{float(days)}"} for table, days in expected["raw"].items()}
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path))],
                 FakeBigQuery(cfg, options={"raw": raw, "marts": marts}))
    assert f"{absent}: absent from the live dataset, where the anchor writes it: stop and report it" in output
    assert f"{other}: partition expiry 7.0, the anchor's is {expected['marts'][other]}: stop and report it" in output


def test_no_statement_names_a_table_the_table_list_does_not_hold(tmp_path):
    """TABLE_OPTIONS and TABLES are two reads; a table dropped between them
    keeps its option in the first and is gone from the second. No ALTER is
    written for an object that does not exist."""
    cfg = config()
    state = eleven(cfg)
    gone = sorted(state["marts"])[0]
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path))],
                 FakeBigQuery(cfg, options={"raw": state["raw"], "marts": state["marts"]},
                              unlisted={"marts": {gone}}))
    found = statements(output)
    assert len(found) == 10
    assert not [statement for statement in found if f".{gone}`" in statement]


# --- the twin a cut rebuild left without its expiry -----------------------------------------


def at_anchor(cfg, role: str) -> dict[str, dict[str, str]]:
    """The options of one dataset role with every table the anchor expects at the anchor's expiry."""
    return {table: {"partition_expiration_days": f"{float(days)}"}
            for table, days in inventory.anchor_expiries(cfg)[role].items()}


def twin_at_anchor(cfg) -> dict[str, dict[str, str]]:
    return at_anchor(cfg, "twin")


def live_at_anchor(cfg) -> dict[str, dict[str, dict[str, str]]]:
    return {role: at_anchor(cfg, role) for role in ("raw", "marts")}


def test_the_twin_rebuild_tables_are_the_cohort_tables_phase_88_drops():
    phase88 = (PRODUCT / "deploy/phases/88-rehearsal.sh").read_text()
    listed = re.search(r"^COHORT_TABLES=\(([^)]*)\)", phase88, re.M).group(1).split()
    assert tuple(listed) == inventory.TWIN_REBUILD_TABLES
    assert set(listed) <= set(inventory.anchor_expiries(config())["twin"])


def test_a_twin_rebuild_cut_before_its_retention_gets_the_anchors_own_expiry_on_the_tables_that_exist(
        anchor, tmp_path):
    """Phase 88 dropped the twin's cohort tables, the candidate rebuilt four
    of them without a partition expiry, and the launch was cut before its
    twin retention. The inventory writes for each of the four the line the
    anchor's twin preview prints, and none for the two that do not exist;
    after them the anchor's twin preview has nothing left but those two."""
    cfg = config()
    expected = inventory.anchor_expiries(cfg)["twin"]
    names = inventory.datasets(cfg)
    project = cfg.deployment.project
    rebuilt, gone = list(inventory.TWIN_REBUILD_TABLES[:4]), list(inventory.TWIN_REBUILD_TABLES[4:])
    twin = {table: value for table, value in twin_at_anchor(cfg).items() if table not in inventory.TWIN_REBUILD_TABLES}
    # Two carry the twin's table lifetime, which is no partition expiry.
    twin.update({table: {"expiration_timestamp": "2026-12-21 05:00:00+00"} for table in rebuilt[:2]})
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--sql-dir",
                  str(sql_dir)], FakeBigQuery(cfg, options={**live_at_anchor(cfg), "twin": twin},
                                              tables={"twin": set(rebuilt)}))
    lines = [inventory.anchor_preview_line(project, names["twin"], table, expected[table])
             for table in sorted(rebuilt)]
    assert (sql_dir / "retention-twin.sql").read_text() == "".join(f"{line}\n" for line in lines)
    assert "stop and report it" not in output
    assert "TWIN REPAIR  4 statement(s), in retention-twin.sql" in output
    for table in rebuilt:
        assert f"{table}: no partition expiry, the anchor's is {expected[table]}: phase 88 dropped and " \
               "rebuilt" in output
    for table in gone:
        assert f"{table}: absent from the twin, which is disposable: leave it" in output
        assert f".{table}`" not in (sql_dir / "retention-twin.sql").read_text()
    # The anchor's own twin preview, after the repair lines ran: only the two absent tables are left.
    after = {f"{project}.{names['twin']}.{table}": float(value["partition_expiration_days"])
             for table, value in twin.items() if "partition_expiration_days" in value}
    after.update({f"{project}.{names['twin']}.{table}": float(expected[table]) for table in rebuilt})
    preview = anchor_guards(anchor, cfg.datasets.marts_verify, after)
    assert preview["guard"] == "PASS"
    assert sorted(preview["changes"]) == sorted(f"{project}.{names['twin']}.{table}" for table in gone)
    # The inventory again, on the repaired twin: no repair, no stop.
    repaired = dict(twin, **{table: {"partition_expiration_days": f"{float(expected[table])}"} for table in rebuilt})
    again = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path / "again")), "--sql-dir",
                 str(sql_dir)], FakeBigQuery(cfg, options={**live_at_anchor(cfg), "twin": repaired}))
    assert "TWIN REPAIR" not in again and "stop and report it" not in again
    assert (sql_dir / "retention-twin.sql").read_text() == ""


@pytest.mark.parametrize("case", ["another expiry on a twin cohort table", "a twin table phase 88 keeps",
                                  "a live cohort table"])
def test_every_other_expiry_the_anchor_does_not_hold_stays_a_stop_without_a_repair(tmp_path, case):
    cfg = config()
    expected = inventory.anchor_expiries(cfg)
    live = {role: {table: {"partition_expiration_days": f"{float(days)}"} for table, days in expected[role].items()}
            for role in ("raw", "marts")}
    twin = twin_at_anchor(cfg)
    tables: dict[str, set] = {}
    if case == "another expiry on a twin cohort table":
        table, role = "mart_cohort_campaign", "twin"
        twin[table] = {"partition_expiration_days": "7.0"}
    elif case == "a twin table phase 88 keeps":
        table, role = "mart_performance_campaign", "twin"
        del twin[table]
        tables = {"twin": {table}}
    else:
        table, role = "mart_cohort_campaign", "marts"
        del live["marts"][table]
        tables = {"marts": {table}}
    repairable = role == "twin" and table in inventory.TWIN_REBUILD_TABLES
    assert repairable == (case == "another expiry on a twin cohort table")
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--sql-dir",
                  str(sql_dir)], FakeBigQuery(cfg, options={**live, "twin": twin}, tables=tables))
    value = "7.0" if case.startswith("another") else "none"
    assert f"{table}: partition expiry {value}, the anchor's is {expected[role][table]}: stop and report it" in output
    assert "TWIN REPAIR" not in output
    assert {name: (sql_dir / f"{name}.sql").read_text() for name in ("retention-live", "retention-twin")} == \
        {"retention-live": "", "retention-twin": ""}


def test_the_page_runs_both_previews_always_and_never_a_line_the_anchors_preview_prints():
    route = " ".join(rollback_section().split())
    inventory_step = route.split("2. **Inventory.**", 1)[1].split("3. **Retention.**", 1)[0]
    retention_step = route.split("3. **Retention.**", 1)[1].split("4. **Raw schema.**", 1)[0]
    assert "a step whose files are empty is skipped" not in route
    assert "An empty file is not run; the rest of its step still runs." in inventory_step
    for words in ("run the anchor's own preview for the live datasets and for the twin, even when both files were "
                  "empty",
                  "Only a twin cohort table that exists and has no partition expiry gets that line; any other "
                  "difference stays a stop.",
                  "run the inventory of step 2 again, then the previews below: the second inventory must print no "
                  "`TWIN REPAIR` section and no `stop and report it`",
                  "Never run a line the anchor's preview prints: this step runs only the inventory's files."):
        assert words in retention_step, words


# --- the copy of the policy state -------------------------------------------------------


def test_each_attempt_gets_a_new_copy_and_the_earlier_ones_are_listed_to_keep(tmp_path):
    """A partial drop left two of the four columns and the first full copy.
    The next inventory writes a copy under a name of its own, by a query (the
    table has had a column dropped), and names the earlier copies to keep."""
    cfg = config()
    added = inventory.added_columns()
    first = inventory.copy_table(datetime(2026, 12, 13, 8, 0, 0, tzinfo=timezone.utc))
    older = "entities_asset_group_asset__pre_rollback_20261212"
    # A phase 68 that stopped after two of its four adds left the oldest copy two columns.
    fake = FakeBigQuery(cfg, columns=[*inventory.anchor_columns(), *added[2:]],
                        tables={"snapshots": {first, older, "entities_asset_group_asset__pre_upgrade_20261201"}},
                        copies={older: added[:2], first: added})
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--sql-dir",
                  str(sql_dir)], fake)
    copy = (sql_dir / "policy-copy.sql").read_text()
    name = re.search(r"CREATE TABLE `[^`]+\.(\w+)` AS SELECT \* FROM ", copy).group(1)
    assert name == inventory.copy_table(AT) and name not in (first, older)
    assert "IF NOT EXISTS" not in copy and " COPY " not in copy
    assert f"EARLIER COPIES  {cfg.deployment.project}.{cfg.datasets.snapshots}: {older}, {first}; keep every one, " \
           "never write over or drop one" in output
    # Each copy is listed with the columns of this release it holds, the oldest too.
    assert f"  {older}: holds {', '.join(added[:2])}\n  {first}: holds {', '.join(added)}\n" in output
    assert "first full copy" not in output
    # A later second gets a later name.
    later = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path / "x")), "--sql-dir",
                 str(sql_dir)], fake, at=datetime(2026, 12, 14, 9, 30, 6, tzinfo=timezone.utc))
    assert inventory.copy_table(datetime(2026, 12, 14, 9, 30, 6, tzinfo=timezone.utc)) in later
    assert name not in (sql_dir / "policy-copy.sql").read_text()


def test_after_the_columns_are_added_back_the_next_copy_is_new_and_the_page_says_what_each_holds(tmp_path):
    """The four columns came back empty after a stopped anchor launch, and a
    run of this release wrote into them. Step 4 run again the same day makes a
    copy of its own with all four columns, beside the earlier one."""
    cfg = config()
    earlier = inventory.copy_table(datetime(2026, 12, 14, 8, 0, 0, tzinfo=timezone.utc))
    fake = FakeBigQuery(cfg, columns=[*inventory.anchor_columns(), *inventory.added_columns()],
                        tables={"snapshots": {earlier}})
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--sql-dir",
                  str(sql_dir)], fake)
    copy = (sql_dir / "policy-copy.sql").read_text()
    assert inventory.copy_table(AT) in copy and earlier not in copy and AT.date() == date(2026, 12, 14)
    assert "policy_columns = 4" in (sql_dir / "policy-copy-check.sql").read_text()
    assert f"EARLIER COPIES  {cfg.deployment.project}.{cfg.datasets.snapshots}: {earlier}; keep every one" in output
    step = " ".join(rollback_section().split("5. **The anchor's ladder, unsigned.**", 1)[1]
                    .split("6. **Read what it left.**", 1)[0].split())
    for words in ("The columns come back empty: the policy state from before the drop is not put back",
                  "even one made the same day. The new copy holds it, so keep both."):
        assert words in step, words


def test_a_stop_in_phase_68_before_its_migration_leaves_rollback_steps_3_and_4_nothing_to_do(tmp_path):
    """Phase 68's cap test and anchor load proof come before its first live
    statement and after phase 50 deployed the candidate. On the upgrade's first
    launch no column or table of this release exists yet, so the inventory
    writes the files of steps 3 and 4 empty."""
    ladder = (PRODUCT / "deploy/deploy.sh").read_text()
    assert ladder.index('"25-dry-run|') < ladder.index('"50-build-deploy|') < ladder.index('"68-migration|')
    assert "run_cmd gcloud scheduler jobs pause pmax-pack-daily" in (PRODUCT / "deploy/phases/25-dry-run.sh").read_text()
    phase68 = (PRODUCT / "deploy/phases/68-migration.sh").read_text()
    assert phase68.index("release_proof_before_migration") < phase68.index('run_cmd "${LADDER68_QUERY[@]}"')
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--sql-dir",
                  str(sql_dir)], FakeBigQuery(config()))
    assert {path.name: path.read_text() for path in sql_dir.iterdir()} == \
        {f"{name}.sql": "" for name in inventory.SQL_FILES}
    assert "RETENTION STATEMENTS  live: 0, twin: 0" in output and "SCHEMA STATEMENTS  none" in output
    whole = PAGE.read_text(encoding="utf-8")
    stop = " ".join(whole.split("### A stop in phase 68\n", 1)[1].split("\n## ", 1)[0].split())
    for words in ("phase 50 deployed it, and phase 25 paused the Scheduler",
                  "put the anchor back on the Job by [Rollback](#rollback)",
                  "the rollback's steps 3 and 4 find no statement to run",
                  "Step 3's two previews and their guards still run", "Steps 1, 2 and 5 to 8 run as written"):
        assert words in stop, words
    assert whole.count("see [A stop in phase 68](#a-stop-in-phase-68)") == 2


def test_the_launch_that_settles_the_marks_writes_nothing_in_google_cloud():
    """Phase 00 sends no write: the marks are settled from two describes, and
    the job history read is one SELECT."""
    import release_proof

    assert "run_cmd" not in (PRODUCT / "deploy/phases/00-preflight.sh").read_text()
    ladder = (PRODUCT / "deploy/deploy.sh").read_text()
    settle = ladder[ladder.index("\nreconcile_ladder_marks() {"):]
    settle = settle[:settle.index("\n}\n")]
    assert "run_cmd" not in settle and settle.count("gcloud ") == 2 and settle.count(" describe ") == 2
    assert release_proof.job_history_sql("p", "EU").startswith("SELECT job_id FROM ")
    step = " ".join(rollback_section().split("1. **Settle the marks, then stop and drain.**", 1)[1]
                    .split("2. **Inventory.**", 1)[0].split())
    assert "Phase 00 writes nothing in Google Cloud" in step
    assert "that read is one query that reads a row and changes nothing" in step


def test_the_copy_check_compares_schema_and_every_row_with_its_multiplicity():
    import sqlglot

    cfg = config()
    added = inventory.added_columns()
    files = inventory.schema_statements(cfg, {"columns": [*inventory.anchor_columns(), *added[1:]]}, AT)
    check = files["policy-copy-check"]
    for name in ("policy-copy", "policy-copy-check", "drop-columns"):
        for statement in filter(str.strip, files[name].split(";")):
            sqlglot.parse_one(statement, read="bigquery")
    project, snapshots, raw = cfg.deployment.project, cfg.datasets.snapshots, cfg.datasets.raw
    copy = f"`{project}.{snapshots}.{inventory.copy_table(AT)}`"
    source = f"`{project}.{raw}.entities_asset_group_asset`"
    for table in (copy, source):
        assert f"SELECT TO_JSON_STRING(t) AS row_json, COUNT(*) AS copies FROM {table} AS t GROUP BY row_json" in check
    assert check.count("EXCEPT DISTINCT") == 4
    assert f"`{project}.{snapshots}.INFORMATION_SCHEMA.COLUMNS` WHERE table_name = '{inventory.copy_table(AT)}'" in check
    assert f"`{project}.{raw}.INFORMATION_SCHEMA.COLUMNS` WHERE table_name = 'entities_asset_group_asset'" in check
    assert f"WHERE column_name IN ({', '.join(repr(column) for column in added[1:])})" in check
    assert "AND policy_columns = 3) AS verified" in check


# --- the size of the copy and its check, the drop and the retries -------------------------------


def schema_files(sql_dir: Path) -> dict[str, str]:
    return {name: (sql_dir / f"{name}.sql").read_text() for name in inventory.SCHEMA_FILES}


def test_the_runner_cap_the_size_is_held_to_is_the_one_on_the_page():
    runner = re.search(r"--maximum_bytes_billed=(\d+)", rollback_section().split("### Steps", 1)[0]).group(1)
    assert int(runner) == inventory.RUNNER_CAP


@pytest.mark.parametrize(("size", "fits"), [
    (GIB, True), (2666004480, True), (2666004481, False), (40 * GIB, False), (None, False)],
    ids=["one GiB", "the largest that fits", "one byte more", "forty GiB", "no size read"])
def test_the_copy_and_its_check_are_written_only_when_both_fit_the_runners_cap(tmp_path, size, fits):
    cfg = config()
    sql_dir = tmp_path / "evidence"
    fake = FakeBigQuery(cfg, columns=[*inventory.anchor_columns(), *inventory.added_columns()], size=size,
                        options=eleven(cfg))
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--sql-dir",
                  str(sql_dir)], fake, code=0 if fits else 1)
    assert inventory.size_sql(cfg.deployment.project, cfg.datasets.raw) in fake.sent
    # The retention statements are written either way.
    assert (sql_dir / "retention-live.sql").read_text().count("ALTER TABLE") == 11
    if fits:
        assert all(schema_files(sql_dir).values())
        assert re.search(rf"COPY SIZE  entities_asset_group_asset: {size} logical bytes; .* against the runner's cap "
                         rf"of {inventory.RUNNER_CAP}: fits$", output, re.M)
        return
    assert schema_files(sql_dir) == {name: "" for name in inventory.SCHEMA_FILES}
    assert "SCHEMA STATEMENTS  none written: the copy or its check does not fit, see COPY SIZE" in output
    stop = ("does not fit: stop and report it" if size is not None
            else "its size could not be read, so whether the copy of step 4 and its check fit")
    assert stop in output and "Steps 3 and 4 have changed nothing" in output


def test_a_table_too_large_to_copy_needs_no_copy_once_its_columns_are_gone(tmp_path):
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path)), "--sql-dir",
                  str(sql_dir)], FakeBigQuery(config(), size=40 * GIB))
    assert "COPY SIZE  not needed: no column of this release is left" in output
    assert "SCHEMA STATEMENTS  none: no column of this release is left" in output


def test_the_bound_counts_the_table_and_the_copy_twice_each_in_the_check():
    """The check names the copy and the table in two row comparisons each,
    and each once more in a row count; five column reads stand beside them."""
    cfg = config()
    check = inventory.schema_statements(cfg, {"columns": [*inventory.anchor_columns(), *inventory.added_columns()]},
                                        AT)["policy-copy-check"]
    copy = f"`{cfg.deployment.project}.{cfg.datasets.snapshots}.{inventory.copy_table(AT)}`"
    source = f"`{cfg.deployment.project}.{cfg.datasets.raw}.entities_asset_group_asset`"
    reads = check.count(f"FROM {copy} AS t") + check.count(f"FROM {source} AS t")
    assert reads == inventory.CHECK_TABLE_READS
    small = check.count(f"COUNT(*) FROM {copy})") + check.count(f"COUNT(*) FROM {source})") \
        + check.count("INFORMATION_SCHEMA.COLUMNS")
    assert small == inventory.CHECK_SMALL_READS


def test_the_drop_is_one_statement_for_every_column_left():
    cfg = config()
    added = inventory.added_columns()
    for present in (added, added[1:], added[3:]):
        columns = {"columns": [*inventory.anchor_columns(), *present]}
        drop = inventory.schema_statements(cfg, columns, AT)["drop-columns"]
        assert drop == (f"ALTER TABLE `{cfg.deployment.project}.{cfg.datasets.raw}.entities_asset_group_asset` "
                        + ", ".join(f"DROP COLUMN IF EXISTS {column}" for column in present) + ";\n")


def test_after_a_re_add_the_inventory_is_run_again_before_step_4_and_names_what_each_copy_holds(tmp_path):
    """The drop succeeded, so the inventory after it wrote the files of step 4
    empty. The anchor launch then stopped before its deploy and the columns
    were added back. Step 4 can only run with the files of a new inventory:
    a new copy, all four columns dropped again, and the earlier copy kept with
    what it holds."""
    cfg = config()
    added = inventory.added_columns()
    sql_dir = tmp_path / "evidence"
    first = inventory.copy_table(datetime(2026, 12, 14, 8, 0, 0, tzinfo=timezone.utc))
    run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path / "a")), "--sql-dir",
         str(sql_dir)], FakeBigQuery(cfg, tables={"snapshots": {first}}, copies={first: added}))
    assert schema_files(sql_dir) == {name: "" for name in inventory.SCHEMA_FILES}
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(records(tmp_path / "b")), "--sql-dir",
                  str(sql_dir)], FakeBigQuery(cfg, columns=[*inventory.anchor_columns(), *added],
                                              tables={"snapshots": {first}}, copies={first: added}))
    files = schema_files(sql_dir)
    assert inventory.copy_table(AT) in files["policy-copy"] and first not in files["policy-copy"]
    assert re.findall(r"DROP COLUMN IF EXISTS (\w+)[,;]", files["drop-columns"]) == added
    assert f"  {first}: holds {', '.join(added)}" in output
    step = " ".join(rollback_section().split("5. **The anchor's ladder, unsigned.**", 1)[1]
                    .split("6. **Read what it left.**", 1)[0].split())
    for words in ("Once the columns are back, run the inventory of step 2 again, which writes the three files of "
                  "step 4 anew",
                  "Then run step 4 with them before the next anchor launch: the copy, its check, the owner's word "
                  "and the drop.",
                  "If BigQuery refuses the add, the Scheduler stays paused, so no run starts: settle the stop of "
                  "the anchor launch and launch it again."):
        assert words in step, words
    assert "run step 4 again before the next anchor launch" not in step
    assert not re.search(r"\breserved\b", rollback_section(), re.I)


def test_the_page_says_what_the_copy_keeps_and_that_it_never_replaces_the_raw_table():
    step = " ".join(rollback_section().split("4. **Raw schema.**", 1)[1].split("5. **The anchor's ladder", 1)[0]
                    .split())
    for words in ("The check compares the columns' names and types only.",
                  "its columns are all NULLABLE, and it has no partitioning and no clustering",
                  "never rename the copy or copy it into place as `entities_asset_group_asset`",
                  "one statement that drops every column of this release that is left",
                  "the line under it names the columns of this release each copy holds"):
        assert words in step, words
    assert "all four columns of it" not in step and "the oldest holds all four" not in rollback_section()
    inventory_step = " ".join(rollback_section().split("2. **Inventory.**", 1)[1].split("3. **Retention.**", 1)[0]
                              .split())
    assert "When the line ends in `does not fit`, or says the table's size could not be read, the inventory exits 1" \
        in inventory_step


# --- the publication verdict -------------------------------------------------------------


@pytest.mark.parametrize(("changed", "reason"), [
    ({"campaign_truth": {"run_rows": 9}}, "campaign_truth mixed"),
    ({"cohort_asset": {"as_of_rows": 4}}, "cohort_asset mixed"),
    ({"campaign_truth": {"run_rows": None}}, "campaign_truth mixed"),
    ({"campaign_truth": {"row_count": None}}, "campaign_truth unread"),
], ids=["rows without a run id", "rows without an as_of", "no run count", "no row count"])
def test_rows_a_count_leaves_out_make_the_set_mixed_and_exit_one(changed, reason):
    """COUNT(DISTINCT run_id) leaves NULLs out: two rows of which one carries
    a run id show one run. The rows with a run id and with an as_of are
    counted against all rows."""
    cfg = config()
    published = anchor_publication(**changed)
    output = run(["published", "--config", str(EXAMPLE)],
                 FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published), code=1)
    assert f"the anchor's eight tables do not carry one run id and one as_of: {reason}" in output


def test_an_empty_table_counts_only_when_read_and_a_missing_one_never():
    cfg = config()
    eight = sorted(ANCHOR_REPORTING_DDL)
    # Read and empty: the others still name the run.
    published = anchor_publication(**{eight[0]: {"row_count": 0, "run_rows": 0, "as_of_rows": 0, "run_ids": 0,
                                                 "as_of_days": 0, "run_id": None, "as_of": None}})
    output = run(["published", "--config", str(EXAMPLE)],
                 FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published))
    assert (f"the anchor's eight tables: one run id run-anchor-ldo-1, one as_of 2026-12-14; read and empty: "
            f"{eight[0]}") in output
    # Missing from the table list.
    missing = {table: row for table, row in anchor_publication().items() if table != eight[0]}
    output = run(["published", "--config", str(EXAMPLE)],
                 FakeBigQuery(cfg, tables={"reporting": set(missing)}, published=missing), code=1)
    assert f"do not carry one run id and one as_of: {eight[0]} missing" in output

    # Listed, but the read returned no row for it.
    class Unread(FakeBigQuery):
        def __call__(self, sql, cap=inventory.READ_CAP):
            rows = super().__call__(sql, cap)
            return [row for row in rows if row.get("table_name") != eight[0] or "AS row_count" not in sql]
    published = anchor_publication()
    output = run(["published", "--config", str(EXAMPLE)],
                 Unread(cfg, tables={"reporting": set(published)}, published=published), code=1)
    assert f"{eight[0]}: exists, but the read returned no count for it" in output
    assert f"do not carry one run id and one as_of: {eight[0]} unread" in output
    # Every table empty: no table names the run.
    empty = {table: publication_row(table, 0, None) for table in anchor_publication()}
    output = run(["published", "--config", str(EXAMPLE)],
                 FakeBigQuery(cfg, tables={"reporting": set(empty)}, published=empty), code=1)
    assert "no table holds rows, so none names the run" in output


def test_the_expected_run_id_must_be_the_one_the_eight_carry():
    cfg = config()
    published = anchor_publication()
    fake = FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published)
    run(["published", "--config", str(EXAMPLE), "--expect-run-id", "run-anchor-ldo-1"], fake)
    output = run(["published", "--config", str(EXAMPLE), "--expect-run-id", "run-anchor-ldc-1"], fake, code=1)
    assert "they carry run-anchor-ldo-1, not run-anchor-ldc-1" in output


# --- the latest drill --------------------------------------------------------------------

SINCE = "2026-12-14T09:00:00Z"


def drill_row(role: str, stamp: str, status: str, *, skipped=False, image=ANCHOR_IMAGE, mode="run",
              publish="SUCCESS", day="2026-12-14") -> dict:
    """One exit row of the drill read: the anchor's run id is the command, its
    day, its start and the drill's PMAX_RUN_ID (anchor src/pmax_pack/cli.py),
    and its report is the object the anchor writes for it."""
    run_id = f"run-{day}-{stamp[:8]}-{stamp[8:]}000000-{role}-{stamp}-4242"
    winner = status == "SUCCESS"
    return {"run_id": run_id, "status": status, "mode": mode, "image_digest": image,
            "report_uri": inventory.report_location(config(), run_id) if winner else None,
            "as_of": day, "finished_at": "2026-12-14T09:40:00.000000Z", "lease_skipped": skipped,
            "publish_status": publish if winner else None}


def anchor_report(run_id: str, as_of: str = "2026-12-14", *, status="PASS", hard=0, mode="run",
                  dry_run="no") -> str:
    """A report in the anchor's form (anchor src/pmax_pack/report.py:401-411)."""
    return "\n".join([f"# {status}: Validation report", "",
                      f"Summary: {hard} hard failure(s), 0 warning(s); exit code {1 if status == 'FAIL' else 0}.",
                      "", "## Run", "", f"- Run ID: `{run_id}`", f"- Mode: `{mode}`", f"- Dry run: {dry_run}",
                      f"- As of: `{as_of}`", f"- Image digest: `{ANCHOR_IMAGE}`", ""])


class FakeStorage:
    """Answers a download of one object; records every location asked for."""

    def __init__(self, objects: dict[str, str]):
        self.objects, self.asked = objects, []

    def __call__(self, location: str) -> str:
        self.asked.append(location)
        if location not in self.objects:
            raise LookupError(f"404 No such object: {location}")
        return self.objects[location]


def drill_world(rows, *, published=None, reports=None):
    """The ledger holds ROWS, the eight tables carry the winner's run id and
    as_of, and the winner's report is a passing one at its location."""
    cfg = config()
    winners = [row for row in rows if row["status"] == "SUCCESS"]
    run_id, as_of = (winners[-1]["run_id"], winners[-1]["as_of"]) if winners else ("run-none", "2026-12-14")
    if published is None:
        published = {table: publication_row(table, 10, run_id, as_of) for table in ANCHOR_REPORTING_DDL}
    if reports is None:
        reports = {inventory.report_location(cfg, row["run_id"]): anchor_report(row["run_id"], row["as_of"])
                   for row in winners}
    return (FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published, ledger=rows),
            FakeStorage(reports))


def drill(rows, *, code=0, image=ANCHOR_IMAGE, published=None, reports=None, world=None) -> str:
    fake, storage = world or drill_world(rows, published=published, reports=reports)
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(["drill", "--config", str(EXAMPLE), "--since", SINCE, "--image", image],
                              reader=fake, now=lambda: AT, fetch=storage) == code
    return out.getvalue()


def test_the_drill_read_names_the_latest_drills_winner_in_full():
    earlier = [drill_row("ldo", "20261214091000", "SUCCESS"), drill_row("ldc", "20261214091000", "SKIPPED",
                                                                       skipped=True)]
    before = [drill_row("ldo", "20261214085959", "SUCCESS")]
    latest = [drill_row("ldc", "20261214093000", "SUCCESS"), drill_row("ldo", "20261214093000", "SKIPPED",
                                                                      skipped=True)]
    output = drill([*before, *earlier, *latest])
    winner = latest[0]
    assert "DRILL  suffix 20261214093000-4242, the latest of 2 since 2026-12-14T09:00:00Z" in output
    assert (f"WINNER  {winner['run_id']}, image {ANCHOR_IMAGE}, mode run, day 2026-12-14, publish SUCCESS, "
            f"report {winner['report_uri']}") in output
    assert f"owner {latest[1]['run_id']}: SKIPPED, lease SKIPPED" in output
    assert (f"REPORT  {winner['report_uri']}: PASS, 0 hard failures, run {winner['run_id']}, mode run, "
            "not a dry run, as of 2026-12-14") in output
    assert (f"PUBLISHED  the anchor's eight tables: one run id {winner['run_id']}, one as_of 2026-12-14"
            in output)


@pytest.mark.parametrize(("fault", "reason"), [
    ("no lease event", "not one owner and one contender"),
    ("two successes", "not one owner and one contender"),
    ("one run", "not one owner and one contender"),
    ("another image", f"its image is not {ANCHOR_IMAGE}"),
    ("a failed publish", "its publish did not succeed"),
    ("not a run", "it is not a run"),
    ("none since", "DRILL  none started at or after"),
])
def test_a_drill_that_does_not_pair_or_whose_winner_fails_exits_one(fault, reason):
    owner = drill_row("ldo", "20261214093000", "SUCCESS")
    contender = drill_row("ldc", "20261214093000", "SKIPPED", skipped=True)
    rows = {"no lease event": [owner, {**contender, "lease_skipped": False}],
            "two successes": [owner, drill_row("ldc", "20261214093000", "SUCCESS")],
            "one run": [owner],
            "another image": [{**owner, "image_digest": IMAGE_A}, contender],
            "a failed publish": [{**owner, "publish_status": "FAILED"}, contender],
            "not a run": [{**owner, "mode": "rebuild"}, contender],
            "none since": [drill_row("ldo", "20261214085959", "SUCCESS"),
                           drill_row("ldc", "20261214085959", "SKIPPED", skipped=True)]}[fault]
    world = drill_world(rows)
    output = drill(rows, code=1, world=world)
    assert reason in output
    # Nothing after the drill is read: no report, no publication.
    assert world[1].asked == [] and not any("AS row_count" in sql for sql in world[0].sent)


def test_the_drill_read_is_one_select_on_the_ledger_and_parses():
    import sqlglot

    cfg = config()
    sql = inventory.drill_sql(cfg.deployment.project, cfg.datasets.ops, SINCE)
    assert inventory.checked(sql) == sql
    sqlglot.parse_one(sql, read="bigquery")
    for table in ("runs", "lease_events", "stages"):
        assert f"`{cfg.deployment.project}.{cfg.datasets.ops}.{table}`" in sql
    assert re.search(inventory.DRILL_PATTERN, drill_row("ldo", "20261214093000", "SUCCESS")["run_id"])
    with pytest.raises(SystemExit):
        inventory.drill_sql(cfg.deployment.project, cfg.datasets.ops, "2026-12-14 09:00")


# --- the winner bound to its run id, its report and the eight tables ----------------------------

STAMP = "20261214093000"


def paired(winner: dict) -> list[dict]:
    return [winner, drill_row("ldc", STAMP, "SKIPPED", skipped=True)]


def with_run_id(row: dict, run_id: str) -> dict:
    return {**row, "run_id": run_id, "report_uri": inventory.report_location(config(), run_id)}


def nothing_after_the_winner(world) -> bool:
    fake, storage = world
    return storage.asked == [] and not any("AS row_count" in sql for sql in fake.sent)


def test_a_winner_whose_run_id_names_another_day_and_whose_report_is_another_object_exits_one():
    """A paired drill whose winner's run id names another day than its as_of
    and whose report is an unrelated object, with a passing report there and
    the eight tables on that run, is refused before anything else is read."""
    owner = drill_row("ldo", STAMP, "SUCCESS")
    run_id = owner["run_id"].replace("run-2026-12-14-", "run-2026-12-01-")
    unrelated = "gs://some-other-bucket/unrelated/object.md"
    rows = paired({**owner, "run_id": run_id, "report_uri": unrelated})
    world = drill_world(rows, reports={unrelated: anchor_report(run_id),
                                       inventory.report_location(config(), run_id): anchor_report(run_id)})
    output = drill(rows, code=1, world=world)
    assert f"the winner does not hold: its run id names the day 2026-12-01, not its as_of 2026-12-14" in output
    assert (f"the winner does not hold: its report is not {inventory.report_location(config(), run_id)}, the "
            "object the anchor writes for it") in output
    assert nothing_after_the_winner(world)


@pytest.mark.parametrize(("change", "reason"), [
    (lambda run_id: run_id.replace("run-2026-12-14-", "run-2026-12-13-"),
     "its run id names the day 2026-12-13, not its as_of 2026-12-14"),
    (lambda run_id: f"run-2026-12-14-ldo-{STAMP}-4242", "its run id is not of the form"),
    (lambda run_id: "x" + run_id, "its run id is not of the form"),
    (lambda run_id: run_id.replace("run-2026-12-14-", "run-2026-02-30-"), "its run id is not of the form"),
], ids=["another day", "no start", "text before the command", "no such day"])
def test_a_winner_whose_run_id_is_not_the_anchors_form_of_its_day_exits_one(change, reason):
    owner = drill_row("ldo", STAMP, "SUCCESS")
    rows = paired(with_run_id(owner, change(owner["run_id"])))
    world = drill_world(rows)
    output = drill(rows, code=1, world=world)
    assert f"the winner does not hold: {reason}" in output
    assert nothing_after_the_winner(world)


@pytest.mark.parametrize("where", [
    "gs://another-bucket/reports/your-project-id/{run_id}.md",
    "gs://your-report-bucket/reports/another-project/{run_id}.md",
    "gs://your-report-bucket/reports/your-project-id/{contender}.md",
    "gs://your-report-bucket/reports/your-project-id/latest.md",
    "gs://your-report-bucket/reports/{run_id}.md",
], ids=["another bucket", "another deployment", "the contender's report", "the latest report", "no deployment"])
def test_a_winner_whose_report_is_not_the_object_the_anchor_writes_for_it_exits_one(where):
    owner = drill_row("ldo", STAMP, "SUCCESS")
    contender = drill_row("ldc", STAMP, "SKIPPED", skipped=True)
    uri = where.format(run_id=owner["run_id"], contender=contender["run_id"])
    rows = [{**owner, "report_uri": uri}, contender]
    world = drill_world(rows, reports={uri: anchor_report(owner["run_id"])})
    output = drill(rows, code=1, world=world)
    assert f"its report is not {inventory.report_location(config(), owner['run_id'])}" in output
    assert nothing_after_the_winner(world)


@pytest.mark.parametrize(("report", "reason"), [
    (dict(status="FAIL", hard=1), "it is not a PASS report"),
    (dict(hard=1), "it does not show 0 hard failures"),
    (dict(run_id="contender"), "it is not run"),
    (dict(mode="rebuild"), "it is not a run"),
    (dict(dry_run="yes"), "it is a dry run"),
    (dict(as_of="2026-12-13"), "its as_of is not 2026-12-14"),
    (None, "could not be read (LookupError: 404 No such object"),
], ids=["a FAIL report", "a hard failure", "another run's report", "not a run", "a dry run", "another day",
        "no object"])
def test_the_winners_report_must_be_a_passing_report_of_its_run(report, reason):
    owner = drill_row("ldo", STAMP, "SUCCESS")
    rows = paired(owner)
    location = inventory.report_location(config(), owner["run_id"])
    if report is None:
        reports = {}
    else:
        report = dict(report)
        run_id = rows[1]["run_id"] if report.pop("run_id", None) else owner["run_id"]
        reports = {location: anchor_report(run_id, report.pop("as_of", "2026-12-14"), **report)}
    world = drill_world(rows, reports=reports)
    output = drill(rows, code=1, world=world)
    assert f"REPORT  {location}: " in output and reason in output
    fake, storage = world
    assert storage.asked == [location]
    assert not any("AS row_count" in sql for sql in fake.sent)


@pytest.mark.parametrize(("published", "reason"), [
    ("another run", "they carry run-anchor-ldo-1, not {run_id}"),
    ("another day", "they carry the as_of 2026-12-13, not 2026-12-14"),
    ("one table mixed", "campaign_truth mixed"),
], ids=["another run", "another day", "one table mixed"])
def test_the_eight_tables_must_carry_the_winners_run_id_and_its_as_of(published, reason):
    owner = drill_row("ldo", STAMP, "SUCCESS")
    rows = paired(owner)
    eight = {table: publication_row(table, 10, owner["run_id"]) for table in ANCHOR_REPORTING_DDL}
    if published == "another run":
        eight = {table: publication_row(table, 10, "run-anchor-ldo-1") for table in ANCHOR_REPORTING_DDL}
    if published == "another day":
        eight = {table: publication_row(table, 10, owner["run_id"], "2026-12-13") for table in ANCHOR_REPORTING_DDL}
    if published == "one table mixed":
        eight["campaign_truth"] = {**eight["campaign_truth"], "run_ids": 2}
    output = drill(rows, code=1, published=eight)
    assert ("PUBLISHED  the anchor's eight tables do not carry one run id and one as_of: "
            + reason.format(run_id=owner["run_id"])) in output


def test_published_still_names_only_the_run_id_it_is_given():
    """`published --expect-run-id` keeps its own verdict: the as_of is the
    drill's to bind."""
    cfg = config()
    published = anchor_publication(**{table: {"as_of": "2026-12-13"} for table in ANCHOR_REPORTING_DDL})
    fake = FakeBigQuery(cfg, tables={"reporting": set(published)}, published=published)
    output = run(["published", "--config", str(EXAMPLE), "--expect-run-id", "run-anchor-ldo-1"], fake)
    assert "the anchor's eight tables: one run id run-anchor-ldo-1, one as_of 2026-12-13" in output


ANCHOR_RUN = r"""
import argparse, json, os, sys
from datetime import date
sys.path.insert(0, sys.argv[1])
os.environ["PMAX_RUN_ID"] = sys.argv[2]
os.environ.pop("PMAX_AS_OF", None)
from pmax_pack import cli, report
day = date.fromisoformat(sys.argv[3])
run_id = cli._run_id(argparse.Namespace(command="run"), day)
source = report.ReportInput(run_id=run_id, mode="run", deployment=sys.argv[4], as_of=day,
                            configured_accounts=["1"], resolved_accounts=["1"], image_digest=sys.argv[6],
                            credential_fingerprint="f", query_hash="q", api_version="v", reference_commit="c",
                            sql_files_resolved=1)
rendered = report.ValidationReport(run_id=run_id, mode="run", deployment=sys.argv[4], status="PASS", exit_code=0,
                                   markdown=report.redact(report._render(source, "PASS", [], [])), source=source)
print(json.dumps({"run_id": run_id, "uri": f"gs://{sys.argv[5]}/{rendered.object_name}",
                  "markdown": rendered.markdown, "module": report.__file__}))
"""


def test_the_anchors_own_run_id_report_and_location_pass_the_drill(anchor):
    """The run id the anchor's own code gives a drill run, the report it
    renders and the object it names are what the drill read accepts."""
    cfg = config()
    result = subprocess.run([sys.executable, "-I", "-c", ANCHOR_RUN, str(anchor / "src"), f"ldo-{STAMP}-4242",
                             "2026-12-14", cfg.deployment.project, cfg.buckets.report_bucket, ANCHOR_IMAGE],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    made = json.loads(result.stdout)
    assert made["module"].startswith(str(anchor)), made["module"]
    assert inventory.anchor_run_day(made["run_id"]) == "2026-12-14"
    assert inventory.report_location(cfg, made["run_id"]) == made["uri"]
    winner = {**drill_row("ldo", STAMP, "SUCCESS"), "run_id": made["run_id"], "report_uri": made["uri"]}
    rows = paired(winner)
    output = drill(rows, reports={made["uri"]: made["markdown"]})
    assert f"REPORT  {made['uri']}: PASS" in output


def test_the_report_is_downloaded_as_the_verified_operator_and_nothing_is_written(monkeypatch):
    from types import SimpleNamespace

    from google.cloud import bigquery, storage

    cfg = config()
    owner = drill_row("ldo", STAMP, "SUCCESS")
    rows = paired(owner)
    fake, objects = drill_world(rows)
    made: dict = {"verified": 0, "downloads": []}

    class Blob:
        def __init__(self, bucket, name):
            self.bucket, self.name = bucket, name

        def download_as_text(self, encoding=None):
            made["downloads"].append((self.bucket, self.name, encoding))
            return objects(f"gs://{self.bucket}/{self.name}")

    class Storage:
        def __init__(self, **kwargs):
            made["storage"] = kwargs

        def bucket(self, name):
            return SimpleNamespace(blob=lambda blob: Blob(name, blob))

    class BigQuery:
        def __init__(self, **kwargs):
            made["bigquery"] = kwargs

        def query(self, sql, job_config):
            return SimpleNamespace(result=lambda: fake(sql))
    monkeypatch.setattr(storage, "Client", Storage)
    monkeypatch.setattr(bigquery, "Client", BigQuery)
    credentials = object()

    def operator():
        made["verified"] += 1
        return SimpleNamespace(principal="operator", credentials=credentials)
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(["drill", "--config", str(EXAMPLE), "--since", SINCE, "--image", ANCHOR_IMAGE],
                              operator=operator, now=lambda: AT) == 0
    assert made["verified"] == 1
    assert made["storage"]["credentials"] is credentials and made["bigquery"]["credentials"] is credentials
    assert made["storage"]["project"] == cfg.deployment.project
    assert made["downloads"] == [(cfg.buckets.report_bucket,
                                  f"reports/{cfg.deployment.project}/{owner['run_id']}.md", "utf-8")]
    assert out.getvalue().count("OPERATOR  operator: user ADC, impersonation off") == 1


def test_the_drill_plan_sends_nothing_and_names_the_report_it_would_download(monkeypatch):
    def refuse(*_args, **_kwargs):
        raise AssertionError("plan mode reached Google Cloud")
    monkeypatch.setattr(inventory, "bigquery_reader", refuse)
    monkeypatch.setattr(inventory, "report_reader", refuse)
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(["drill", "--config", str(EXAMPLE), "--since", SINCE, "--image", ANCHOR_IMAGE,
                               "--plan"]) == 0
    printed = out.getvalue()
    assert printed.count("PLAN  read SELECT") == 1
    assert ("PLAN  then download gs://your-report-bucket/reports/your-project-id/<the winner's run id>.md as the "
            "operator, and read the anchor's eight tables as published does") in printed


def test_plan_mode_reads_the_marks_a_rollback_must_settle_first(tmp_path, monkeypatch):
    """Step 1 reads the continuation's marks with the inventory in plan mode,
    which sends nothing, before anything changes the Job or the Scheduler."""
    def refuse(*_args, **_kwargs):
        raise AssertionError("plan mode reached Google Cloud")
    monkeypatch.setattr(inventory, "bigquery_reader", refuse)
    folder = records(tmp_path)
    argv = ["inventory", "--config", str(EXAMPLE), "--records", str(folder), "--plan"]
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(argv) == 0
    assert "MARKS  none pending" in out.getvalue()
    state = json.loads((folder / "ladder-continuation.json").read_text())
    state["deploy_mark"]["state"] = "pending"
    state["resume_mark"] = {"image": IMAGE_B, "generation": GENERATION, "alert_proof_record": "proof.json",
                            "alert_confirmed_at": "2026-12-14T09:00:00Z", "observation_gate_record": "gate.json",
                            "alert_proof_sha256": "a" * 64, "observation_gate_sha256": "b" * 64}
    (folder / "ladder-continuation.json").write_text(json.dumps(state))
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(argv) == 0
    assert (f"MARKS  a pending deploy mark of {IMAGE_B}; a resume mark of {IMAGE_B}: settle them before the "
            "rollback changes the Job or the Scheduler") in out.getvalue()


def plan_read(folder: Path) -> tuple[int, str]:
    out = io.StringIO()
    with redirect_stdout(out):
        code = inventory.main(["inventory", "--config", str(EXAMPLE), "--records", str(folder), "--plan"])
    return code, out.getvalue()


def test_a_cut_continuation_is_unknown_and_stops_the_inventory(tmp_path, monkeypatch):
    """A continuation cut part way is not one without marks: the plan read
    exits 1 and says the marks cannot be told."""
    monkeypatch.setattr(inventory, "bigquery_reader", lambda *a, **k: pytest.fail("reached Google Cloud"))
    folder = records(tmp_path)
    path = folder / "ladder-continuation.json"
    state = json.loads(path.read_text())
    state["deploy_mark"]["state"] = "pending"
    text = json.dumps(state)
    path.write_text(text[:len(text) // 2])
    code, output = plan_read(folder)
    assert code == 1
    assert "MARKS  none pending" not in output
    assert ("MARKS  unknown: ladder continuation state is malformed: whether a deploy or resume mark is pending "
            "cannot be told; stop and report it, and change nothing") in output
    assert "PLAN  read" not in output


@pytest.mark.parametrize("fault", ["a link", "a folder", "a baseline it lists is gone", "another project",
                                   "a malformed resume mark"])
def test_a_continuation_the_ladder_refuses_is_unknown_to_the_inventory(tmp_path, fault):
    """The inventory reads the continuation with the driver's own checks:
    whatever a launch refuses, the inventory cannot read either."""
    folder = records(tmp_path)
    path = folder / "ladder-continuation.json"
    state = json.loads(path.read_text())
    if fault == "a link":
        target = tmp_path / "elsewhere.json"
        target.write_text(path.read_text())
        path.unlink()
        path.symlink_to(target)
        reason = "continuation state must not be a symlink"
    elif fault == "a folder":
        path.unlink()
        path.mkdir()
        reason = "ladder continuation state is malformed"
    elif fault == "a baseline it lists is gone":
        state["baselines"] = {"1": f"observation-before-{inventory.image_key(IMAGE_B)}-{GENERATION}-pass1.json"}
        path.write_text(json.dumps(state))
        reason = "continuation observation baseline is missing or unsafe"
    elif fault == "another project":
        state["project"] = "another-project"
        path.write_text(json.dumps(state))
        reason = "ladder continuation state is malformed"
    else:
        state["resume_mark"] = {"image": IMAGE_B, "generation": "f" * 32}
        path.write_text(json.dumps(state))
        reason = "ladder continuation resume mark is malformed"
    code, output = plan_read(folder)
    assert code == 1
    assert f"MARKS  unknown: {reason}:" in output
    assert "MARKS  none pending" not in output


def test_on_an_unknown_continuation_the_live_inventory_reads_and_writes_nothing(tmp_path):
    folder = records(tmp_path)
    (folder / "ladder-continuation.json").write_text("{")
    fake = FakeBigQuery(config())
    sql_dir = tmp_path / "evidence"
    output = run(["inventory", "--config", str(EXAMPLE), "--records", str(folder), "--sql-dir", str(sql_dir)],
                 fake, code=1)
    assert "MARKS  unknown:" in output
    assert fake.sent == []
    assert not sql_dir.exists()


def test_a_folder_that_never_held_a_continuation_says_so(tmp_path):
    folder = records(tmp_path)
    (folder / "ladder-continuation.json").unlink()
    code, output = plan_read(folder)
    assert code == 0
    assert ("MARKS  none: no ladder continuation is recorded in this folder, so no launch prepared a generation "
            "here") in output
    assert "MARKS  none pending" not in output


@pytest.mark.parametrize("trace", ["previous-image.txt", f"observation-before-pending-{GENERATION}-pass1.json",
                                   "image-build-sha256-bbbb.json", "resume-evidence-sha256-bbbb.json"])
def test_a_continuation_missing_beside_a_prepared_generations_records_is_unknown(tmp_path, trace):
    folder = records(tmp_path)
    (folder / "ladder-continuation.json").unlink()
    (folder / trace).write_text("{}\n")
    code, output = plan_read(folder)
    assert code == 1
    assert f"MARKS  unknown: ladder-continuation.json is missing beside {trace}, which only a prepared " \
           "generation leaves" in output


def test_the_generation_line_says_unfinished_or_abandoned(tmp_path):
    folder = records(tmp_path)
    code, output = plan_read(folder)
    assert code == 0
    assert f"GENERATION  {GENERATION}: an upgrade, image {IMAGE_B}, unfinished" in output
    path = folder / "ladder-continuation.json"
    state = json.loads(path.read_text())
    state["abandoned"] = {"anchor": ANCHOR_IMAGE, "recorded_at": "2026-12-14T10:00:00+00:00"}
    path.write_text(json.dumps(state))
    code, output = plan_read(folder)
    assert code == 0
    assert (f"GENERATION  {GENERATION}: an upgrade, image {IMAGE_B}, abandoned on {ANCHOR_IMAGE} at "
            "2026-12-14T10:00:00+00:00") in output


def generation_check() -> str:
    """The check step 8 runs on the plan read after the record of a rollback."""
    step = rollback_section().split("8. **Afterwards.**", 1)[1].split("###", 1)[0]
    [check] = re.findall(r"^\s*`(grep -E [^`\n]+)`$", step, re.M)
    return check


def checked(output: str, anchor: str = ANCHOR_IMAGE) -> subprocess.CompletedProcess:
    """The page's check, run by bash as the operator runs it, on OUTPUT."""
    return subprocess.run(["/bin/bash", "--noprofile", "--norc", "-c", generation_check()], input=output,
                          env={"PATH": os.environ["PATH"], "LC_ALL": "C", "ANCHOR_IMAGE_REF": anchor},
                          capture_output=True, text=True, check=False)


def test_the_line_the_record_of_a_rollback_prints_passes_the_pages_check(tmp_path):
    """Step 8: the plan read after the launch that records the rollback prints
    the GENERATION line with the time of the record, and the page's check
    takes that whole line, and only on the anchor's image."""
    folder = records(tmp_path)
    (folder / "previous-image.txt").write_text(ANCHOR_IMAGE + "\n")
    code, unfinished = plan_read(folder)
    assert code == 0 and ", unfinished" in unfinished
    assert checked(unfinished).returncode == 1 and checked(unfinished).stdout == ""
    # The record as the ladder's own continuation code writes it: the Job on
    # the anchor's image, the Scheduler ENABLED.
    argv = [sys.executable, "-", "record_rollback", str(folder), "your-project-id", "europe-west1", "", "0",
            "0", ANCHOR_IMAGE, "", "ENABLED"]
    result = subprocess.run(argv, input=inventory.driver_continuation_code(), capture_output=True, text=True,
                            check=False)
    assert result.returncode == 0 and result.stdout == "recorded\n", result.stderr
    recorded_at = json.loads((folder / "ladder-continuation.json").read_text())["abandoned"]["recorded_at"]
    code, output = plan_read(folder)
    [line] = [line for line in output.splitlines() if line.startswith("GENERATION")]
    assert code == 0 and line.endswith(f"abandoned on {ANCHOR_IMAGE} at {recorded_at}")
    passed = checked(output)
    assert passed.returncode == 0 and passed.stdout == line + "\n", passed.stderr
    assert checked(output, anchor=IMAGE_A).returncode == 1
    done = inventory.generation_line({"generation": GENERATION, "upgrade": True, "image_ref": IMAGE_B,
                                      "completed": True})
    assert checked(done + "\n").stdout == done + "\n"


def test_the_inventory_runs_the_ladders_own_continuation_code():
    source = (PRODUCT / "deploy/deploy.sh").read_text(encoding="utf-8")
    code = inventory.driver_continuation_code()
    assert "\n" + code + "PY_LADDER\n" in source
    assert "def load():" in code and 'if action == "records":' in code


# --- this release's own commands in the route ------------------------------------------------


def test_the_marks_are_settled_by_a_launch_of_this_release_that_can_change_nothing(tmp_path):
    """Step 1 settles a pending deploy or resume mark before the rollback
    changes the Job or the Scheduler: a launch of this release's ladder with
    nothing confirmed and standard input closed runs phase 00, which settles
    them, and stops at the first human-run phase, phase 10, at the latest."""
    [block] = [block for block in blocks() if block["marker"] == "This release's launch:"
               and "PMAX_ROLLED_BACK_TO" not in block["code"]]
    words = shlex.split(block["code"].replace("\\\n", " "))
    assert words[0] == "PMAX_CONFIRMED_PHASES=" and words[1:3] == ["bash", "deploy/deploy.sh"]
    assert words[-1] == "</dev/null" and "--plan" not in words
    flags = [word for word in words[3:-1] if word.startswith("--")]
    assert flags == ["--project", "--region", "--config-uri", "--credential-file", "--upgrade"]
    usage = _lines(PRODUCT / "deploy/deploy.sh", 10, 15)
    assert ("deploy/deploy.sh", 10, 15) in block["cites"] and all(flag in usage for flag in flags)
    source = (PRODUCT / "deploy/deploy.sh").read_text()
    specs = re.findall(r'"(\d\d-[a-z-]+)\|(human-run|agent-safe)"', source)
    assert specs[:2] == [("00-preflight", "agent-safe"), ("10-apis", "human-run")]
    assert _lines(PRODUCT / "deploy/phases/00-preflight.sh", 101, 101) == "reconcile_ladder_marks"
    assert "`deploy/phases/00-preflight.sh:101`" in rollback_section()
    # Phase 00 writes nothing to Google Cloud before it: each command is a read.
    preflight = "\n".join((PRODUCT / "deploy/phases/00-preflight.sh").read_text().splitlines()[:100])
    for verb in (" create", " update", " deploy", " delete", " add-iam", " enable", " pause", " resume", " cp "):
        assert not re.search(rf"^\s*(gcloud|bq)\b.*{verb}", preflight, re.M), verb



def test_the_finished_rollback_is_recorded_by_a_launch_of_this_release_that_can_change_nothing_else():
    """Step 8 records the rollback in this release's records folder: a launch
    with PMAX_ROLLED_BACK_TO on the anchor's image, nothing confirmed and
    standard input closed, whose phase 00 reads the Job and the Scheduler and
    writes the record; the ladder takes the input only on such a launch."""
    [block] = [block for block in blocks() if block["marker"] == "This release's launch:"
               and "PMAX_ROLLED_BACK_TO" in block["code"]]
    words = shlex.split(block["code"].replace("\\\n", " "))
    assert words[:4] == ['PMAX_ROLLED_BACK_TO=$ANCHOR_IMAGE_REF', "PMAX_CONFIRMED_PHASES=", "bash", "deploy/deploy.sh"]
    assert words[-1] == "</dev/null" and "--plan" not in words
    assert [word for word in words[4:-1] if word.startswith("--")] == \
        ["--project", "--region", "--config-uri", "--credential-file", "--upgrade"]
    assert ("deploy/deploy.sh", 10, 15) in block["cites"]
    source = (PRODUCT / "deploy/deploy.sh").read_text()
    reconcile = re.search(r"^reconcile_ladder_marks\(\) \{\n.*?^\}", source, re.M | re.S)[0]
    assert 'record_finished_rollback' in reconcile
    record = re.search(r"^record_finished_rollback\(\) \{\n.*?^\}", source, re.M | re.S)[0]
    assert '[[ -z "${PMAX_CONFIRMED_PHASES:-}" && ! -t 0 ]]' in record
    step = rollback_section().split("8. **Afterwards.**", 1)[1].split("###", 1)[0]
    assert "`deploy/phases/00-preflight.sh:101`" in step and "`GENERATION`" in step


def test_the_failed_job_policy_read_names_its_state_and_channels(tmp_path):
    [block] = [block for block in blocks() if block["marker"] == "This release's read:"]
    [argv] = argvs(block["code"], tmp_path)
    assert argv[:4] == ["gcloud", "monitoring", "policies", "list"]
    phase90 = (PRODUCT / "deploy/phases/90-alert.sh").read_text()
    name = re.search(r"upsert_alert_policy run_cmd '([^']+)' \"\$RENDERED_ALERT\"", phase90).group(1)
    assert f"--filter=displayName='{name}'" in argv
    assert "--format=value(name,enabled,notificationChannels)" in argv and "--limit=1" in argv
    assert "read `True` in its second field and name `PMAX_NOTIFICATION_CHANNEL` in its third" in \
        " ".join(rollback_section().split())


def test_the_observation_read_carries_the_runners_cap_and_the_rollback_label(tmp_path):
    [block] = [block for block in blocks() if "raw_observations" in block["code"]]
    [read] = argvs(block["code"], tmp_path)
    [runner] = [argv for found in blocks() if found["marker"] == "Anchor lines:" and "query.sql" in found["code"]
                for argv in argvs(found["code"], tmp_path)]
    for word in ("--maximum_bytes_billed=10737418240", "--label=app:pmax", "--label=env:prod",
                 "--label=stage:rollback"):
        assert word in read and word in runner


def test_the_retry_values_are_read_back_paused_before_a_resume_of_its_own():
    """The update and its read back are one block, the resume another and the
    final read of the state a third, so a failed update or a wrong value
    stops before the resume is sent."""
    found = [block for block in blocks() if "pmax-pack-daily" in block["code"] and "scheduler" in block["code"]]
    update = next(block for block in found if "jobs update http" in block["code"])
    assert "jobs resume" not in update["code"] and "jobs describe" in update["code"]
    [resume] = [block for block in found if "jobs resume" in block["code"]]
    assert resume["code"].count("gcloud") == 1
    order = [block["code"] for block in blocks()]
    after = order[order.index(resume["code"]) + 1]
    assert 'jobs describe pmax-pack-daily' in after and '--format="value(state)"' in after
    step = " ".join(rollback_section().split("7. **What the anchor's phase 95")[1].split("8. **Afterwards")[0].split())
    for words in ("`state: PAUSED`", "`retryCount` of 3", "`maxDoublings` of 5", "it must print `ENABLED`"):
        assert words in step, words


# --- the anchor's history rebuild, the launch day and the launch shell --------------------

# The read that found the fault: a run on 7 December with a 90-day window and
# a start of 1 December. This release's history rebuild starts at the floor,
# 8 September; the anchor's starts at 1 December, which its rebuild refuses.
REPRODUCTION = {"run_day": date(2026, 12, 7), "window": 90, "start": date(2026, 12, 1)}


def anchor_wall(anchor: Path):
    return anchor_config.anchor_wall_start(str(anchor))


def anchor_history_start(anchor: Path, start: date, run_day: date) -> date:
    """The start the anchor's phase 70 passes to its history rebuild: its own
    python lines (deploy/phases/70-first-run.sh:33-43), run with its wall."""
    text = (anchor / "deploy/phases/70-first-run.sh").read_text(encoding="utf-8")
    body = re.search(r"<<'PYHISTORY'\n(.*?)\nPYHISTORY", text, re.S).group(1)
    assert "from pmax_pack.extract import wall_start\n" in body
    body = body.replace("from pmax_pack.extract import wall_start\n", "").replace(
        "sys.argv[1:]", "ARGV")
    out = io.StringIO()
    with redirect_stdout(out):
        exec(body, {"wall_start": anchor_wall(anchor), "ARGV": [run_day.isoformat(), start.isoformat()]})
    return date.fromisoformat(out.getvalue().strip())


def anchor_rebuild_window(anchor: Path):
    """The anchor's own check of a rebuild's --window-start
    (src/pmax_pack/cli.py:138-155), run with its wall."""
    path = anchor / "src/pmax_pack/cli.py"
    [function] = [node for node in ast.parse(path.read_text(encoding="utf-8")).body
                  if isinstance(node, ast.FunctionDef) and node.name == "_transform_window_start"]
    function.body = [node for node in function.body
                     if not (isinstance(node, ast.ImportFrom) and node.module == "pmax_pack.extract")]
    namespace = {"timedelta": timedelta, "date": date, "wall_start": anchor_wall(anchor)}
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(path), "exec"), namespace)
    return namespace["_transform_window_start"]


def incremental_config(folder: Path, *, start: date | None, window: int = 90, storage: str = "incremental") -> Path:
    import yaml

    document = yaml.safe_load(EXAMPLE.read_text(encoding="utf-8"))
    document.update({"storage": storage, "reporting_window_days": window})
    document.pop("start_date", None)
    if start is not None:
        document["start_date"] = start.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"config-{storage}-{window}-{start}.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return path


def test_the_anchors_history_rebuild_refuses_the_start_this_release_moves_to_the_floor(anchor, tmp_path):
    from pmax_pack.cli import history_window_start

    run_day, window, start = REPRODUCTION["run_day"], REPRODUCTION["window"], REPRODUCTION["start"]
    assert history_window_start(run_day, start, window) == date(2026, 9, 8)
    assert anchor_history_start(anchor, start, run_day) == start
    with pytest.raises(ValueError, match="the publish stage replaces the whole reporting window"):
        anchor_rebuild_window(anchor)(type("Config", (), {"reporting_window_days": window})(), run_day, start)
    passed, line = anchor_config.history_route(str(anchor), str(incremental_config(tmp_path, start=start)), run_day)
    assert not passed
    assert ("the anchor's history rebuild of 2026-12-07 starts at 2026-12-01 (start_date 2026-12-01, wall "
            "2023-11-07); the nightly floor is 2026-09-08 (2026-12-07 less reporting_window_days 90): the anchor's "
            "rebuild refuses a start later than the floor; the first run day it accepts is 2027-03-01") == line


def test_the_route_check_agrees_with_the_anchors_own_code_on_every_start_and_window(anchor, tmp_path):
    """Run days across a year, the windows a config can name, starts unset and
    on the first of each month around them: the check passes exactly when the
    anchor's phase 70 and its rebuild would both take the start."""
    rebuild = anchor_rebuild_window(anchor)
    parser = anchor_config.anchor_parser(str(anchor))
    checked = refused = 0
    for window in (30, 45, 60, 90):
        starts = [None] + [date(2026, month, 1) for month in range(1, 13)] + [date(2027, 1, 1)]
        for start in starts:
            path = incremental_config(tmp_path, start=start, window=window)
            for run_day in (date(2026, 1, 15) + timedelta(days=step * 29) for step in range(13)):
                passed, _ = anchor_config.history_route(str(anchor), str(path), run_day)
                anchor_start = parser.load_config(str(path), run_date=run_day).start_date
                try:
                    history = anchor_history_start(anchor, anchor_start, run_day)
                    rebuild(type("Config", (), {"reporting_window_days": window})(), run_day, history)
                    expected = True
                except (SystemExit, ValueError):
                    expected = False
                assert passed == expected, (window, start, run_day)
                checked += 1
                refused += not expected
    assert checked == 4 * 14 * 13 and 0 < refused < checked


def test_a_window_config_has_no_history_rebuild_to_check(anchor, tmp_path):
    path = incremental_config(tmp_path, start=REPRODUCTION["start"], storage="window")
    assert anchor_config.history_route(str(anchor), str(path), REPRODUCTION["run_day"]) == (True, "")


RECORD = b"sm_resource: pmax-google-ads\nsm_version: 7\n"


def launch_setup(tmp_path: Path, anchor: Path, *, start: date | None = REPRODUCTION["start"],
                 storage: str = "incremental", record: bytes = RECORD, copy: bytes | None = None) -> dict:
    """A rollback clone with the anchor's parser and wall, this release's
    records folder, and the paths launch-day is given."""
    cfg = config()
    clone = tmp_path / "rollback-clone"
    (clone / "src/pmax_pack").mkdir(parents=True)
    (clone / "deploy").mkdir()
    (clone / "deploy/deploy.sh").write_text("# the anchor's driver\n")
    for name in ("config.py", "extract.py"):
        (clone / "src/pmax_pack" / name).write_bytes((anchor / "src/pmax_pack" / name).read_bytes())
    folder = tmp_path / "records"
    folder.mkdir()
    (folder / "deployment.yaml").write_bytes(record)
    target = clone / "deployments" / cfg.deployment.project
    target.mkdir(parents=True)
    (target / "deployment.yaml").write_bytes(record if copy is None else copy)
    operator_file = tmp_path / "credential.yaml"
    operator_file.write_text("not read\n")
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    path = incremental_config(tmp_path / "config", start=start, storage=storage)
    return {"--config": str(path), "--records": str(folder), "--clone": str(clone),
            "--credential-file": str(operator_file), "--evidence": str(evidence)}


def launch_day(paths: dict, *, as_of: str = "2026-12-06", code: int = 0, published: dict | None = None,
               at: datetime = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)) -> tuple[str, FakeBigQuery]:
    published = published or {table: publication_row(table, 10, "run-anchor-ldo-1", as_of)
                               for table in ANCHOR_REPORTING_DDL}
    fake = FakeBigQuery(config(), tables={"reporting": set(published)}, published=published)
    argv = ["launch-day", *[word for pair in paths.items() for word in pair]]
    return run(argv, fake, code=code, at=at), fake


def test_step_2_stops_on_the_start_the_anchors_history_rebuild_refuses(anchor, tmp_path):
    output, _ = launch_day(launch_setup(tmp_path, anchor), code=1)
    assert "the anchor's history rebuild of 2026-12-07 starts at 2026-12-01" in output
    assert "the nightly floor is 2026-09-08" in output and "the first run day it accepts is 2027-03-01" in output
    assert output.rstrip().endswith("stop and report it: steps 3 and 4 have changed nothing")
    assert "LAUNCH_DAY  " not in output


def test_step_2_prints_the_launch_day_of_each_mode(anchor, tmp_path):
    output, _ = launch_day(launch_setup(tmp_path / "a", anchor, start=date(2026, 9, 1)))
    assert "the anchor's rebuild accepts it" in output
    assert output.rstrip().splitlines()[-1] == "LAUNCH_DAY  2026-12-07"
    # Window: the published day, whatever the start; no history rebuild.
    output, _ = launch_day(launch_setup(tmp_path / "b", anchor, storage="window"))
    assert "rollback route" not in output and "history rebuild of" not in output
    assert output.rstrip().splitlines()[-1] == "LAUNCH_DAY  2026-12-06"
    # Read again after a window launch that published a newer day.
    output, _ = launch_day(launch_setup(tmp_path / "c", anchor, storage="window"), as_of="2026-12-07")
    assert output.rstrip().splitlines()[-1] == "LAUNCH_DAY  2026-12-07"


def test_step_2_stops_on_a_publication_the_launch_day_cannot_follow(anchor, tmp_path):
    output, _ = launch_day(launch_setup(tmp_path / "a", anchor, start=date(2026, 9, 1)), as_of="2026-12-08", code=1)
    assert "the published as_of 2026-12-08 is later than the current UTC day 2026-12-07" in output
    mixed = {table: publication_row(table, 10, "run-anchor-ldo-1", "2026-12-06") for table in ANCHOR_REPORTING_DDL}
    mixed[sorted(mixed)[0]]["as_of_days"] = 2
    output, _ = launch_day(launch_setup(tmp_path / "b", anchor, storage="window"), published=mixed, code=1)
    assert "do not carry one run id and one as_of" in output and "LAUNCH_DAY  " not in output


@pytest.mark.parametrize("fault", ["missing", "a link", "other bytes", "another resource", "no numeric version"])
def test_step_2_checks_the_copied_deployment_record_the_anchors_phase_30_reads_after_the_drop(anchor, tmp_path,
                                                                                             fault):
    """The anchor's phase 30 reads the record only outside plan mode
    (deploy/phases/30-secret.sh:67-88), so step 2's plan read passes without
    it and the launch of step 5 would stop on it after the drop of step 4."""
    record = {"another resource": b"sm_resource: other-secret\nsm_version: 7\n",
              "no numeric version": b"sm_resource: pmax-google-ads\nsm_version: latest\n"}.get(fault, RECORD)
    paths = launch_setup(tmp_path, anchor, start=date(2026, 9, 1), record=record,
                         copy=b"sm_resource: pmax-google-ads\nsm_version: 8\n" if fault == "other bytes" else None)
    copy = Path(paths["--clone"]) / "deployments" / config().deployment.project / "deployment.yaml"
    if fault == "missing":
        copy.unlink()
    if fault == "a link":
        copy.unlink()
        copy.symlink_to(Path(paths["--records"]) / "deployment.yaml")
    output, fake = launch_day(paths, code=1)
    assert output.startswith(f"PIN  {copy}") and "LAUNCH_DAY  " not in output
    assert fake.sent == []
    output, _ = launch_day(launch_setup(tmp_path / "good", anchor, start=date(2026, 9, 1)))
    assert "it pins pmax-google-ads version 7" in output
    assert 'SECRET_NAME="${SECRET_NAME:-pmax-google-ads}"' in _lines(anchor / "deploy/phases/30-secret.sh", 15, 15)
    assert inventory.SECRET_NAME == "pmax-google-ads"
    assert 'record.get("sm_resource") != sys.argv[2]' in _lines(anchor / "deploy/phases/30-secret.sh", 79, 83)
    assert 'version.isdigit()' in _lines(anchor / "deploy/phases/30-secret.sh", 79, 83)


# This release's record as its phase 65 writes it, the baseline a launch after
# the anchor's phase 65 is held to, and the anchor that launch deploys.
RELEASE_RECORD = ("deployed_at_utc: 2026-12-01T08:00:00Z\nproject: your-project-id\nregion: europe-west1\n"
                  "config_uri: gs://test-config-bucket/test.yaml\nconfig_generation: '5'\n"
                  f"image: {IMAGE_A}\nsm_resource: pmax-google-ads\nsm_version: 7\n"
                  "oauth_publishing_status: In production\noperator: the-operator\n").encode()
ROLLBACK_ANCHOR = "europe-west1-docker.pkg.dev/your-project-id/pmax-pack/pmax-pack@sha256:" + "d" * 64


def retry_setup(tmp_path: Path, anchor: Path) -> dict:
    """A rollback clone holding the copy of this release's record, and
    rollback-anchor.txt in this release's records folder."""
    paths = launch_setup(tmp_path, anchor, storage="window", record=RELEASE_RECORD)
    (Path(paths["--records"]) / "rollback-anchor.txt").write_text(f"anchor_digest={ROLLBACK_ANCHOR}\n")
    return paths


def anchor_phase_65(anchor: Path, paths: dict, **changes: str) -> Path:
    """The anchor's own record writer (deploy/phases/65-config.sh:54-67), run as
    the anchor's launch from the rollback clone runs it after its phase 50
    deployed the anchor; returns the clone's record."""
    code = _lines(anchor / "deploy/phases/65-config.sh", 54, 67)
    assert code.startswith('  RECORD_DIR="$ROOT/deployments/$PROJECT"')
    assert code.endswith('} >"$RECORD_DIR/deployment.yaml"')
    project = config().deployment.project
    env = {"PATH": "/usr/bin:/bin", "ROOT": paths["--clone"], "PROJECT": project, "REGION": "europe-west1",
           "CONFIG_URI": "gs://test-config-bucket/test.yaml", "CONFIG_GENERATION": "5", "IMAGE_REF": ROLLBACK_ANCHOR,
           "SECRET_NAME": "pmax-google-ads", "SECRET_VERSION": "7", "OAUTH_STATUS": "In production",
           "OPERATOR_IDENTITY": "the-operator", **changes}
    subprocess.run(["/bin/bash", "--noprofile", "--norc", "-c", code], env=env, check=True,
                   stdin=subprocess.DEVNULL)
    record = Path(paths["--clone"]) / "deployments" / project / "deployment.yaml"
    written = Path(paths["--clone"]) / "deployments" / env["PROJECT"] / "deployment.yaml"
    if written != record:
        record.write_bytes(written.read_bytes())
    return record


def test_a_launch_after_the_anchors_phase_65_rewrote_the_copy_is_read_against_this_releases_record(anchor, tmp_path):
    """The anchor's phase 65 replaces the copy with its own record, its image and
    time; a stop in phase 68 to 80 then launches again from the same clone."""
    paths = retry_setup(tmp_path, anchor)
    output, _ = launch_day(paths)
    assert "the bytes of this release's record; it pins pmax-google-ads version 7" in output
    copy = anchor_phase_65(anchor, paths)
    text = copy.read_text()
    assert copy.read_bytes() != RELEASE_RECORD and f"image: {ROLLBACK_ANCHOR}\n" in text
    output, fake = launch_day(paths)
    assert f"PIN  {copy}: the record the anchor's phase 65 wrote at {text.splitlines()[0][17:]} on an earlier " \
           "launch from this clone; it keeps this release's pin, pmax-google-ads version 7" in output
    assert f"names the anchor {ROLLBACK_ANCHOR}" in output
    assert output.rstrip().splitlines()[-1] == "LAUNCH_DAY  2026-12-06" and fake.sent
    # This release's record stays the baseline of every later launch.
    assert (Path(paths["--records"]) / "deployment.yaml").read_bytes() == RELEASE_RECORD
    output, _ = launch_day(paths)
    assert output.rstrip().splitlines()[-1] == "LAUNCH_DAY  2026-12-06"


@pytest.mark.parametrize("change, reason", [
    ({"SECRET_VERSION": "8"}, "sm_version 8, this release's record 7"),
    ({"SECRET_NAME": "other-secret"}, "sm_resource other-secret, this release's record pmax-google-ads"),
    ({"PROJECT": "another-project"}, "project another-project, this release's record your-project-id"),
    ({"REGION": "us-central1"}, "region us-central1, this release's record europe-west1"),
    ({"CONFIG_URI": "gs://test-config-bucket/other.yaml"},
     "config_uri gs://test-config-bucket/other.yaml, this release's record gs://test-config-bucket/test.yaml"),
    ({"IMAGE_REF": IMAGE_B}, f"image {IMAGE_B}, not anchor_digest {ROLLBACK_ANCHOR} of rollback-anchor.txt"),
    ({}, "no anchor_digest in"),
    ({}, "not after this release's record (2026-12-01T08:00:00Z)"),
])
def test_a_launch_after_the_anchors_phase_65_refuses_a_changed_pin_deployment_or_anchor(anchor, tmp_path, change,
                                                                                         reason):
    paths = retry_setup(tmp_path, anchor)
    copy = anchor_phase_65(anchor, paths, **change)
    if reason == "no anchor_digest in":
        (Path(paths["--records"]) / "rollback-anchor.txt").unlink()
    if reason.startswith("not after"):
        lines = copy.read_text().splitlines(keepends=True)
        copy.write_text("deployed_at_utc: 2026-12-01T08:00:00Z\n" + "".join(lines[1:]))
    output, fake = launch_day(paths, code=1)
    first = output.splitlines()[0]
    assert first.startswith(f"PIN  {copy}: the record the anchor's phase 65 writes, without this release's pin "
                            "and deployment or the anchor's image: ")
    assert reason in first and "copy it again" not in first
    assert "LAUNCH_DAY  " not in output and fake.sent == []


def test_a_copy_in_neither_form_is_copied_again(anchor, tmp_path):
    paths = retry_setup(tmp_path, anchor)
    copy = anchor_phase_65(anchor, paths)
    copy.write_text(copy.read_text() + "note: added by hand\n")
    output, fake = launch_day(paths, code=1)
    assert output.startswith(f"PIN  {copy}: not the bytes of {Path(paths['--records']) / 'deployment.yaml'}, nor "
                             "the record the anchor's phase 65 writes; copy it again")
    assert fake.sent == []


@pytest.mark.parametrize("flag", ["--clone", "--credential-file", "--evidence"])
def test_step_2_refuses_a_path_the_other_clone_would_read_elsewhere(anchor, tmp_path, flag):
    paths = launch_setup(tmp_path, anchor, start=date(2026, 9, 1))
    paths[flag] = os.path.relpath(paths[flag])
    output, fake = launch_day(paths, code=1)
    assert f"not absolute: {flag}" in output and fake.sent == []


def test_the_launch_runs_from_the_rollback_clone_and_hands_the_anchor_none_of_this_releases_flags(anchor, tmp_path):
    """The launch block as the operator runs it, in a shell that still holds
    these flags; a stand-in for bash records where
    it runs and what it is given."""
    assignments, words, unset = launch_words()
    assert unset == list(INHERITED)
    for name, (path, first, last) in INHERITED.items():
        assert name in _lines(anchor / path, first, last), name
    clone = tmp_path / "rollback-clone"
    clone.mkdir()
    stand_in = tmp_path / "bin"
    stand_in.mkdir()
    seen = tmp_path / "seen.txt"
    (stand_in / "bash").write_text('#!/bin/sh\n{ echo "CWD=$(pwd -P)"; for arg in "$@"; do echo "ARG=$arg"; done; '
                                   'env | sed "s/^/ENV=/"; } >"$SEEN"\n')
    (stand_in / "bash").chmod(0o755)
    env = {"PATH": f"{stand_in}:/usr/bin:/bin", "SEEN": str(seen), "HOME": str(tmp_path), **VALUES,
           "ROLLBACK_CLONE": str(clone), "CREDENTIAL_FILE": "/operator/credential.yaml", **INHERITED_VALUES}
    result = subprocess.run(["/bin/bash", "--noprofile", "--norc", "-c", launch_block()["code"]], env=env,
                            capture_output=True, text=True, check=False, stdin=subprocess.DEVNULL)
    assert result.returncode == 0, result.stderr
    lines = seen.read_text().splitlines()
    assert lines[0] == f"CWD={clone.resolve()}"
    assert [line[4:] for line in lines if line.startswith("ARG=")] == [
        "deploy/deploy.sh", "--project", VALUES["PROJECT"], "--region", VALUES["REGION"], "--config-uri",
        VALUES["CONFIG_URI"], "--credential-file", "/operator/credential.yaml", "--upgrade"]
    handed = dict(line[4:].partition("=")[::2] for line in lines if line.startswith("ENV="))
    assert not set(INHERITED) & set(handed)
    assert handed["PMAX_RUN_DAY"] == VALUES["LAUNCH_DAY"] and handed["PMAX_IMAGE_REF"] == ANCHOR_IMAGE
    assert handed["PMAX_CONFIRMED_PHASES"] == assignments["PMAX_CONFIRMED_PHASES"]


def test_the_launch_day_is_chosen_in_step_2_and_read_again_before_every_launch():
    route = rollback_section()
    step2 = route.split("2. **Inventory.**", 1)[1].split("3. **Retention.**", 1)[0]
    assert step2.index("rollback_inventory.py launch-day") < step2.index("Then read the anchor's launch in plan mode")
    assert "keep that day as `LAUNCH_DAY`" in " ".join(step2.split())
    step5 = " ".join(route.split("5. **The anchor's ladder, unsigned.**", 1)[1].split("6. **Read what it left.**",
                                                                                       1)[0].split())
    for sentence in ("`LAUNCH_DAY` is the day `launch-day` of step 2 printed",
                     "Before every launch, the first and each one after a stop, on a `window` deployment and on an "
                     "`incremental` one, run `launch-day` of step 2 again and launch with the day it prints",
                     "Launch every time from the same rollback clone, with its records folder as the launches left it",
                     "Leave the Scheduler paused, so that no night runs this release",
                     "add the four columns back"):
        assert sentence in step5, sentence
    assert "choose the day this way" not in step5 and "`PUBLISHED_DATE`" not in step5
    before = " ".join(route.split("### Before you start", 1)[1].split("### Steps", 1)[0].split())
    assert ("Every path these variables hold is absolute: `CONFIG_LOCAL`, `CREDENTIAL_FILE`, `EVIDENCE`, "
            "`RELEASE_ROOT` and `ROLLBACK_CLONE`") in before



def test_the_launch_day_plan_runs_the_local_checks_and_needs_no_google_cloud(anchor, tmp_path, monkeypatch):
    def refuse(*_args, **_kwargs):
        raise AssertionError("plan mode must not build a BigQuery reader")
    monkeypatch.setattr(inventory, "bigquery_reader", refuse)
    paths = launch_setup(tmp_path, anchor)
    argv = ["launch-day", *[word for pair in paths.items() for word in pair], "--plan"]
    out = io.StringIO()
    with redirect_stdout(out):
        assert inventory.main(argv) == 0
    assert "PLAN  read SELECT table_name FROM" in out.getvalue() and "LAUNCH_DAY  " not in out.getvalue()
    (Path(paths["--clone"]) / "deployments" / config().deployment.project / "deployment.yaml").unlink()
    with redirect_stdout(io.StringIO()):
        assert inventory.main(argv) == 1
