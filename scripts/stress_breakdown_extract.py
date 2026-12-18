#!/usr/bin/env python3
"""Memory stress test of the extract and load stages, breakdown reports first.

Runs the pack's own extract stage and load stage. Two things are fake: the
Ads client, which answers each fetch with the whole answer as lists, the way
gaarf does, and the HTTP transport under the real BigQuery client, so every
landing part and spool goes through the client's real upload path. Nothing
else is replaced: the breakdown workers at their planned number, the real
contracts, spools and part cutting, then families A to D with their own
workers and spools at the size of the window, then the load stage with its
pool. One fetch fails after it built its rows and is retried by fetch_family
(the retry wait is set to none, which changes time and not memory).

The sizes come from the command line, so no figure of a deployment is
written here:

    uv run python scripts/stress_breakdown_extract.py --accounts N \\
        --rows ROWS_OF_THE_LARGEST_ACCOUNT_CHUNK --row-bytes WIDTH [--scale 2]

The figure that can pass is the peak of the container's memory group: run it
in a Linux container with the job's memory limit and an in-memory temporary
directory. Elsewhere it reports the peak resident size plus the peak spool
bytes and says that this figure sees less; such a run is a diagnosis and
never a pass. It prints one JSON object and exits 1 when a container figure
is over the budget.
"""
from __future__ import annotations

import argparse
import itertools
import json
import re
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlparse

BUDGET_BYTES = int(1.5 * 1024 ** 3)
PROJECT, RAW = "stress-project", "pmax_raw"


# --- the fake HTTP transport under the real BigQuery client --------------------


class Transport:
    """Answers the BigQuery REST calls the stages make, keeping no row but the
    coverage rows, so the night's coverage read of a run can be answered."""

    is_mtls = False

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.tables: dict[str, dict[str, Any]] = {}
        self.jobs: dict[str, dict[str, Any]] = {}
        self.uploads: dict[str, dict[str, Any]] = {}
        self.ids = itertools.count()
        self.uploaded_bytes = 0
        self.load_jobs = 0
        self.query_jobs = 0
        self.coverage: list[dict[str, Any]] = []
        self.coverage_reads = 0

    def _response(self, status: int, body: Any = None, headers: dict | None = None) -> Any:
        import requests

        response = requests.Response()
        response.status_code = status
        response._content = b"" if body is None else json.dumps(body).encode()
        response.headers.update({"content-type": "application/json", **(headers or {})})
        response.request = SimpleNamespace(method="", url="")
        return response

    def _job(self, kind: str, rows: int = 0, job_id: str | None = None) -> dict[str, Any]:
        job_id = job_id or f"stress_{next(self.ids)}"
        statistics = ({"load": {"outputRows": str(rows)}} if kind == "load"
                      else {"query": {"totalBytesProcessed": "0"}})
        job = {"jobReference": {"projectId": PROJECT, "jobId": job_id, "location": "EU"},
               "status": {"state": "DONE"}, "statistics": statistics,
               "configuration": {kind: {}}}
        with self.lock:
            self.jobs[job_id] = job
        return job

    @staticmethod
    def _rows(payload: bytes) -> int:
        return payload.count(b"\n")

    def request(self, method: str, url: str, data: Any = None, headers: Any = None,
                timeout: Any = None, **kwargs: Any) -> Any:
        parsed = urlparse(url)
        path, query = parsed.path, parse_qs(parsed.query)
        body = data.read() if hasattr(data, "read") else data
        if isinstance(body, str):
            body = body.encode()
        if "/upload/" in path:
            return self._upload(method, url, query, body or b"", headers or {})
        tables = re.search(r"/datasets/([^/]+)/tables(?:/([^/?]+))?$", path)
        if re.search(r"/datasets/[^/]+$", path) or path.endswith("/datasets"):
            return self._response(200, {"datasetReference": {"projectId": PROJECT,
                                                             "datasetId": RAW}})
        if tables and tables[2] is None:
            if method == "GET":
                return self._response(200, {"tables": []})
            resource = json.loads(body)
            reference = resource["tableReference"]
            with self.lock:
                self.tables[f"{reference['datasetId']}.{reference['tableId']}"] = resource
            return self._response(200, resource)
        if tables:
            key = f"{tables[1]}.{tables[2]}"
            if method == "DELETE":
                self.tables.pop(key, None)
                return self._response(204)
            if key not in self.tables:
                return self._response(404, {"error": {"code": 404, "message": f"Not found: {key}"}})
            return self._response(200, self.tables[key])
        if path.endswith("/jobs") and method == "POST":
            resource = json.loads(body)
            self.query_jobs += 1
            job_id = resource.get("jobReference", {}).get("jobId")
            job = self._job("query", job_id=job_id)
            job["sql"] = resource.get("configuration", {}).get("query", {})
            return self._response(200, {k: v for k, v in job.items() if k != "sql"})
        found = re.search(r"/(?:jobs|queries)/([^/?]+)", path)
        if found:
            job = self.jobs[found[1]]
            if "/queries/" in path:
                return self._response(200, {"jobReference": job["jobReference"],
                                            "jobComplete": True, **self._answer(job.get("sql", {}))})
            job = {k: v for k, v in job.items() if k != "sql"}
            if path.endswith("/cancel"):
                return self._response(200, {"job": job})
            return self._response(200, job)
        raise RuntimeError(f"stress transport: no answer for {method} {url}")

    def _answer(self, query: dict[str, Any]) -> dict[str, Any]:
        """The rows of a query: the night's coverage read gets one row per
        table, account and day the run's coverage landing held; any other
        query has none."""
        sql = query.get("query", "")
        if "breakdown_coverage" not in sql or "this_run" not in sql:
            return {"totalRows": "0", "schema": {"fields": []}, "rows": []}
        params = {p["name"]: p["parameterValue"]["value"] for p in query.get("queryParameters", [])}
        self.coverage_reads += 1
        grouped: dict[tuple[str, str, str], list[str]] = {}
        for row in self.coverage:
            grouped.setdefault((row["table_name"], str(row["account_id"]), row["date"]), []).append(
                row["run_id"])
        fields = [{"name": "table_name", "type": "STRING"}, {"name": "account_id", "type": "INTEGER"},
                  {"name": "date", "type": "DATE"}, {"name": "copies", "type": "INTEGER"},
                  {"name": "this_run", "type": "BOOLEAN"}]
        rows = [{"f": [{"v": table}, {"v": account}, {"v": day}, {"v": str(len(runs))},
                       {"v": "true" if all(r == params.get("run_id") for r in runs) else "false"}]}
                for (table, account, day), runs in grouped.items()]
        return {"totalRows": str(len(rows)), "schema": {"fields": fields}, "rows": rows}

    def _keep_coverage(self, table: str | None, content: bytes) -> None:
        if table and table.startswith("_pmax_landing_breakdown_coverage_"):
            self.coverage += [json.loads(line) for line in content.splitlines() if line.strip()]

    def _upload(self, method: str, url: str, query: dict, body: bytes, headers: Any) -> Any:
        kind = (query.get("uploadType") or [""])[0]
        if kind == "multipart":
            boundary = re.search(rb"boundary=\"?([^\";]+)", headers.get("content-type", "").encode())
            parts = body.split(b"--" + boundary[1]) if boundary else [body]
            content = parts[2].split(b"\r\n\r\n", 1)[1] if len(parts) > 2 else b""
            if len(parts) > 2:
                meta = json.loads(parts[1].split(b"\r\n\r\n", 1)[1])
                self._keep_coverage(_destination(meta), content)
            self.uploaded_bytes += len(content)
            self.load_jobs += 1
            return self._response(200, self._job("load", self._rows(content)))
        if kind == "resumable" and method == "POST":
            upload_id = f"up{next(self.ids)}"
            self.uploads[upload_id] = {"rows": 0, "received": 0,
                                       "table": _destination(json.loads(body or b"{}"))}
            location = f"https://bigquery.googleapis.com/upload/bigquery/v2/projects/{PROJECT}/jobs?uploadType=resumable&upload_id={upload_id}"
            return self._response(200, {}, {"location": location})
        upload = self.uploads[query["upload_id"][0]]
        self._keep_coverage(upload["table"], body)
        upload["rows"] += self._rows(body)
        upload["received"] += len(body)
        self.uploaded_bytes += len(body)
        span = re.match(r"bytes (\d+)-(\d+)/(\d+|\*)", headers.get("content-range", ""))
        if span and span[3] != "*" and int(span[2]) + 1 == int(span[3]):
            self.load_jobs += 1
            return self._response(200, self._job("load", upload["rows"]))
        if span is None and headers.get("content-range", "").endswith("/0"):
            self.load_jobs += 1
            return self._response(200, self._job("load", 0))
        return self._response(308, None, {"range": f"bytes=0-{upload['received'] - 1}"})


def _destination(job: dict[str, Any]) -> str | None:
    """The destination table id of a load job resource."""
    return job.get("configuration", {}).get("load", {}).get("destinationTable", {}).get("tableId")


# --- the fake Ads client ---------------------------------------------------------


class Answer:
    """A fetched report as gaarf holds it: column names and every row as a list."""

    def __init__(self, column_names: list[str], results: list[list[Any]]) -> None:
        self.column_names = column_names
        self.results = results


def _value(field: Any, day: date, n: int, width: int, account: int) -> Any:
    kind = field.field_type
    if field.name == "account_id":
        return account
    if field.mode == "REPEATED":
        return []
    if kind in ("INT64", "INTEGER"):
        return n
    if kind in ("FLOAT", "FLOAT64"):
        return n / 3
    if kind in ("BOOL", "BOOLEAN"):
        return n % 2 == 0
    if kind == "DATE":
        return day.isoformat()
    if kind == "TIMESTAMP":
        return datetime.combine(day, datetime.min.time(), timezone.utc).isoformat()
    return "x" * width


class Fetcher:
    """Builds each answer in full before returning it; one fetch fails once.

    Each worker gets a copy (ads_client.worker_fetcher), so the counts live in
    one shared object.
    """

    def __init__(self, columns: dict[str, list[Any]], rows_per_day: dict[str, int],
                 row_bytes: int, fail_query: str) -> None:
        self.columns = columns
        self.rows_per_day = rows_per_day
        self.row_bytes = row_bytes
        self.fail_query = fail_query
        from pmax_pack.extract import CONTRACTS

        # The unstored columns a contract checks, with their required value.
        self.fixed = {name: dict(contract.unstored) for name, contract in CONTRACTS.items()}
        self.state = SimpleNamespace(failed=False, fetches=0, lock=threading.Lock())

    def fetch(self, query_text: str, customer_ids: Any, args: dict) -> Answer:
        from google.api_core.exceptions import ServiceUnavailable

        name = query_text.rsplit("-- stress:", 1)[1].strip() if "-- stress:" in query_text else ""
        name = name or next(n for n in self.columns if f"FROM {n}" in query_text)
        macros = args.get("macro", {})
        start = date.fromisoformat(macros.get("start_date", macros.get("snapshot_date", "2026-01-01")))
        end = date.fromisoformat(macros.get("end_date", start.isoformat()))
        fields = self.columns[name]
        fixed = self.fixed.get(name, {})
        per_day = self.rows_per_day.get(name, 1)
        text_fields = sum(1 for f in fields if f.field_type == "STRING") or 1
        width = max(1, self.row_bytes // text_fields - 8)
        account = int(str(customer_ids).replace("-", ""))
        results = []
        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            for n in range(per_day):
                results.append([_value(f, day, n, width, account) for f in fields]
                               + list(fixed.values()))
        with self.state.lock:
            self.state.fetches += 1
            fail = name == self.fail_query and not self.state.failed
            self.state.failed = self.state.failed or fail
        if fail:
            del results
            raise ServiceUnavailable("stress: one fetch fails after it built its rows")
        return Answer([f.name for f in fields] + list(fixed), results)


# --- the run -----------------------------------------------------------------------


def run(args: argparse.Namespace) -> dict[str, Any]:
    import tenacity
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery

    from pmax_pack import ads_client, extract, schema
    from pmax_pack.pipeline import bind_extract_stage, bind_load_stage

    ads_client.RETRY_WAIT = tenacity.wait_none()
    names = schema.BREAKDOWN_TABLES
    real_load_query = extract.load_query

    def load_query(name: str) -> str:
        return real_load_query(name) + f"\n-- stress: {name}"

    extract.load_query = load_query
    columns: dict[str, list[Any]] = {}
    for family in extract.POOLED_FAMILIES:
        for query in extract.QUERY_FAMILIES[family]:
            fields = {f.name: f for t in extract.query_tables(query)
                      for f in schema.RAW_TABLES[t].fields if f.name not in extract._META_KEYS}
            columns[query] = list(fields.values())
    for name in names:
        contract = extract.CONTRACTS[name]
        fields = {f.name: f for t in contract.tables for f in schema.RAW_TABLES[t].fields
                  if f.name not in extract._META_KEYS}
        columns[name] = list(fields.values())
    chunk = max(1, args.chunk_days)
    rows_per_day = {name: max(1, args.rows * args.scale // chunk) for name in names}
    rows_per_day.update({q: args.fact_rows_per_day for q in columns if q not in names})
    fetcher = Fetcher(columns, rows_per_day, args.row_bytes, fail_query=names[0])
    transport = Transport()
    client = bigquery.Client(project=PROJECT, credentials=AnonymousCredentials(),
                             _http=transport, location="EU")
    as_of = date(2026, 8, 25)
    accounts = [str(1000000000 + n) for n in range(args.accounts)]
    # A run, so the load stage also reads the night's coverage back.
    ctx = SimpleNamespace(run_id="stress-run", mode="run", as_of=as_of,
                          window_start=as_of - timedelta(days=args.window_days),
                          window_end=as_of, accounts_resolved=accounts)
    staging: dict = {}
    breakdowns: dict = {}
    now = lambda: datetime.now(timezone.utc)  # noqa: E731
    extract_stage = bind_extract_stage(
        fetcher=fetcher, staging=staging, loaded_at_fn=now, bq_client=client,
        project=PROJECT, dataset=RAW, env="ci", now_fn=now, breakdowns=breakdowns)
    load_stage = bind_load_stage(
        bq_client=client, staging=staging, project=PROJECT, dataset=RAW, env="ci",
        storage="incremental", now_fn=now, breakdowns=breakdowns)
    started = time.monotonic()
    extracted = extract_stage.fn(ctx)
    extract_seconds = time.monotonic() - started
    loaded = load_stage.fn(ctx)
    peaks = {"extract": extracted["memory"], "load": loaded["memory"]}
    container = all(p["source"].startswith("memory group") for p in peaks.values())
    worst = max(p["peak_bytes"] for p in peaks.values())
    return {
        "inputs": {"accounts": args.accounts, "rows_of_largest_account_chunk": args.rows,
                   "scale": args.scale, "row_bytes": args.row_bytes,
                   "chunk_days": args.chunk_days, "window_days": args.window_days,
                   "fact_rows_per_day": args.fact_rows_per_day},
        "breakdowns": extracted.get("breakdowns", {}),
        "peaks": peaks, "budget_bytes": BUDGET_BYTES,
        "fetches": fetcher.state.fetches, "retried_fetch": fetcher.state.failed,
        "load_jobs": transport.load_jobs, "query_jobs": transport.query_jobs,
        "coverage_reads": transport.coverage_reads, "coverage_rows": loaded.get("coverage_rows"),
        "uploaded_bytes": transport.uploaded_bytes,
        "extract_seconds": round(extract_seconds, 1),
        "seconds": round(time.monotonic() - started, 1),
        "verdict": ("pass" if worst <= BUDGET_BYTES else "fail") if container
        else "diagnosis only: this figure sees less than the memory group",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--accounts", type=int, default=1)
    parser.add_argument("--rows", type=int, default=1000,
                        help="rows of the largest answer of one account for one chunk")
    parser.add_argument("--scale", type=int, default=1, help="1, or 2 for twice that size")
    parser.add_argument("--row-bytes", type=int, default=500)
    parser.add_argument("--chunk-days", type=int, default=7)
    parser.add_argument("--window-days", type=int, default=90)
    parser.add_argument("--fact-rows-per-day", type=int, default=50,
                        help="rows per account and day of each query of families A to D")
    args = parser.parse_args(argv)
    result = run(args)
    print(json.dumps(result, indent=2))
    return 1 if result["verdict"] == "fail" else 0


if __name__ == "__main__":
    raise SystemExit(main())
