"""The cloud fake keeps the flag lists of the installed `bq` for one harness run.

Every call runs the fake in a process of its own, as the live ladder does,
against a stand-in SDK whose `bin/bq` counts its starts. No installed SDK is
needed.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

FAKE = Path(__file__).resolve().parents[2] / "deploy" / "tests" / "fakes" / "cloud_fake.py"

# `bq --help` and `bq help COMMAND` as absl prints them; the real help exits 1.
BQ = """#!/bin/sh
echo "$*" >>"{root}/starts"
sleep {pause}
if [ -e "{root}/silent" ]; then exit 1; fi
if [ "$1" = --help ]; then
  printf '  --[no]headless: no prompts\\n  --project_id: project\\n  --format: output\\n'
else
  printf '  -n,--max_rows: rows\\n  --[no]use_legacy_sql: dialect\\n{extra}'
fi
exit 1
"""
QUERY = ("bq", "--headless=true", "--project_id=p", "--format=json", "query", "--use_legacy_sql=false", "SELECT 1 AS n")


def _sdk(root: Path, pause: str = "0", extra: str = "") -> Path:
    (root / "bin").mkdir(parents=True)
    (root / "data" / "cli").mkdir(parents=True)
    (root / "data" / "cli" / "bq.json").write_text(json.dumps(
        {"flags": {"--headless": {"type": "bool"}}, "commands": {"query": {}, "show": {}}}))
    bq = root / "bin" / "bq"
    bq.write_text(BQ.format(root=root, pause=pause, extra=extra))
    bq.chmod(0o755)
    return root


def _starts(sdk: Path) -> list[str]:
    log = sdk / "starts"
    return log.read_text().splitlines() if log.exists() else []


def _call(tmp_path: Path, sdk: Path, cache: Path | None, *call: str, name: str = "state"
          ) -> subprocess.CompletedProcess[str]:
    state = tmp_path / f"{name}.json"
    state.write_text(json.dumps({"project": "p", "query_rows": [{"n": "1"}]}))
    env = {key: value for key, value in os.environ.items()
           if key != "FAKE_BQ_HELP_CACHE" and not key.startswith("FAKE_CLOUD_")}
    env |= {"CLOUDSDK_ROOT_DIR": str(sdk), "FAKE_CLOUD_STATE": str(state),
            "FAKE_CLOUD_LOG": str(tmp_path / f"{name}-calls.jsonl")}
    if cache is not None:
        cache.mkdir(exist_ok=True)
        env["FAKE_BQ_HELP_CACHE"] = str(cache)
    return subprocess.run([sys.executable, str(FAKE), *call], capture_output=True, text=True, check=False, env=env)


def _kept(cache: Path) -> dict[str, dict[str, bool]]:
    return {path.name: json.loads(path.read_text()) for path in cache.glob("*.json")}


def test_eight_cold_processes_start_bq_once_for_each_flag_list(tmp_path: Path):
    sdk, cache = _sdk(tmp_path / "sdk", pause="0.3"), tmp_path / "cache"
    cache.mkdir()
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda i: _call(tmp_path, sdk, cache, *QUERY, name=f"state-{i}"), range(8)))
    assert [(r.returncode, r.stdout) for r in results] == [(0, '[\n  {\n    "n": "1"\n  }\n]\n')] * 8, results
    assert sorted(_starts(sdk)) == ["--help", "help query"]


def test_a_flag_list_is_kept_with_its_kinds_though_bq_help_exits_1(tmp_path: Path):
    sdk, cache = _sdk(tmp_path / "sdk"), tmp_path / "cache"
    cold = _call(tmp_path, sdk, cache, *QUERY)
    assert cold.returncode == 0, cold.stderr
    assert sorted(_kept(cache).values(), key=len) == [
        {"max_rows": False, "use_legacy_sql": True},
        {"headless": True, "project_id": False, "format": False}]
    # `--max_rows 5` takes the next word as its value and `--nouse_legacy_sql`
    # takes none, from the fresh list and from the kept one.
    spaced = ("bq", "--headless", "--project_id", "p", "--format=json", "query", "--nouse_legacy_sql",
              "--max_rows", "5", "SELECT 1 AS n")
    warm = _call(tmp_path, sdk, cache, *spaced)
    fresh = _call(tmp_path, sdk, tmp_path / "other-cache", *spaced)
    assert (warm.returncode, warm.stdout, warm.stderr) == (fresh.returncode, fresh.stdout, fresh.stderr)
    assert warm.returncode == 0, warm.stderr
    assert sorted(_starts(sdk)) == ["--help", "--help", "help query", "help query"]


def test_a_help_call_that_lists_no_flag_keeps_nothing(tmp_path: Path):
    sdk, cache = _sdk(tmp_path / "sdk"), tmp_path / "cache"
    (sdk / "silent").touch()
    without = _call(tmp_path, sdk, None, *QUERY)
    for starts in (2, 3):
        result = _call(tmp_path, sdk, cache, *QUERY)
        assert result.returncode != 0 and "listed no flags" in result.stderr
        assert (result.returncode, result.stdout, result.stderr) == (
            without.returncode, without.stdout, without.stderr)
        assert _kept(cache) == {}
        assert len(_starts(sdk)) == starts
    (sdk / "silent").unlink()
    assert _call(tmp_path, sdk, cache, *QUERY).returncode == 0


@pytest.mark.parametrize("content", ['{"headless": tr', "", "[]", "{}", '{"headless": 1}', '{"headless": "yes"}'])
def test_a_kept_file_that_is_no_flag_list_is_replaced(tmp_path: Path, content: str):
    sdk, cache = _sdk(tmp_path / "sdk"), tmp_path / "cache"
    assert _call(tmp_path, sdk, cache, *QUERY).returncode == 0
    good = _kept(cache)
    for path in cache.glob("*.json"):
        path.write_text(content)
    result = _call(tmp_path, sdk, cache, *QUERY)
    assert result.returncode == 0, result.stderr
    assert _kept(cache) == good
    assert len(_starts(sdk)) == 4


def test_two_sdk_roots_keep_their_own_lists(tmp_path: Path):
    cache = tmp_path / "cache"
    old, new = _sdk(tmp_path / "old"), _sdk(tmp_path / "new", extra="  --brand_new: added\\n")
    call = (*QUERY[:-1], "--brand_new=1", QUERY[-1])
    assert "unknown flag --brand_new" in _call(tmp_path, old, cache, *call).stderr
    assert _call(tmp_path, new, cache, *call).returncode == 0
    assert "unknown flag --brand_new" in _call(tmp_path, old, cache, *call).stderr
    assert len(_kept(cache)) == 4


def test_the_same_relative_sdk_root_in_two_folders_is_two_roots(tmp_path: Path, monkeypatch):
    cache = tmp_path / "cache"
    for folder, extra in (("old", ""), ("new", "  --brand_new: added\\n")):
        _sdk(tmp_path / folder / "sdk", extra=extra)
    call = (*QUERY[:-1], "--brand_new=1", QUERY[-1])
    monkeypatch.chdir(tmp_path / "new")
    assert _call(tmp_path, Path("sdk"), cache, *call).returncode == 0
    monkeypatch.chdir(tmp_path / "old")
    assert "unknown flag --brand_new" in _call(tmp_path, Path("sdk"), cache, *call).stderr


def test_a_refused_call_gets_the_same_answer_cold_warm_and_without_the_cache(tmp_path: Path):
    sdk, cache = _sdk(tmp_path / "sdk"), tmp_path / "cache"
    call = (*QUERY[:-1], "--use_legacy_sqll=false", QUERY[-1])
    without, cold, warm = (_call(tmp_path, sdk, folder, *call) for folder in (None, cache, cache))
    assert without.returncode == 2 and "unknown flag --use_legacy_sqll" in without.stderr
    for result in (cold, warm):
        assert (result.returncode, result.stdout, result.stderr) == (2, without.stdout, without.stderr)


def test_without_the_variable_every_process_starts_bq(tmp_path: Path):
    sdk = _sdk(tmp_path / "sdk")
    for _ in range(2):
        assert _call(tmp_path, sdk, None, *QUERY).returncode == 0
    assert sorted(_starts(sdk)) == ["--help", "--help", "help query", "help query"]


@pytest.mark.parametrize("end", ["kill -TERM $$", "kill -KILL $$", "exit 2", "exit 143"])
def test_a_help_call_that_did_not_finish_fails_and_keeps_nothing(tmp_path: Path, end: str):
    sdk, cache = _sdk(tmp_path / "sdk"), tmp_path / "cache"
    bq = sdk / "bin" / "bq"
    whole = bq.read_text()
    bq.write_text(f"#!/bin/sh\nprintf '  --[no]headless: no prompts\\n'\n{end}\n")
    for folder in (None, cache):
        result = _call(tmp_path, sdk, folder, *QUERY)
        assert result.returncode != 0 and "did not finish" in result.stderr, result
    assert _kept(cache) == {}
    bq.write_text(whole)
    assert _call(tmp_path, sdk, cache, *QUERY).returncode == 0
