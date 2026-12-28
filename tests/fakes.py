"""Fakes of Google Cloud clients and of the ledger, shared by several test files.

One class per behaviour. Two fakes that look alike but behave differently stay
two named classes here (for example `RecordingBQ`, which runs nothing, and
`SwapRunningBQ`, which runs the loader's swap in DuckDB), because a fake with
switches hides which behaviour a test relies on. A fake that one test builds
for its own scenario stays next to that test.
"""
from __future__ import annotations

import json
import re
import threading
import time
from datetime import date, datetime, timezone
from types import SimpleNamespace
from typing import Any

import duckdb
from google.api_core.exceptions import NotFound, PreconditionFailed

from sql import harness

# --- A blocked call -------------------------------------------------------


def block_on(event: threading.Event, seconds: float = 30.0) -> bool:
    """Block like a call that does not return, in short waits.

    Python runs a signal handler between waits. A SIGTERM that arrives just
    before a wait starts does not wake that wait, so one 30-second wait now and
    then slept through the signal a test had sent (about 1 in 2,000 tries).
    """
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if event.wait(timeout=0.05):
            return True
    return False


# --- Cloud Storage --------------------------------------------------------


class FakeBlob:
    """In-memory Cloud Storage blob with generation-match semantics.

    Method signatures follow google.cloud.storage.blob.Blob positionally
    (no catch-all kwargs) so a production extra-kwarg cannot hide here.
    """

    def __init__(self, store: dict[str, dict[str, Any]], name: str) -> None:
        self._store = store
        self.name = name
        entry = store.get(name)
        self.generation = 0 if entry is None else entry["generation"]

    def upload_from_string(
        self,
        data: str | bytes,
        content_type: str | None = "text/plain",
        client: Any = None,
        predefined_acl: Any = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        retry: Any = None,
    ) -> None:
        text = data.decode("utf-8") if isinstance(data, bytes) else data
        current = self._store.get(self.name)
        current_gen = 0 if current is None else current["generation"]
        if if_generation_match is not None and current_gen != if_generation_match:
            raise PreconditionFailed("condition not met")
        new_gen = 1 if current is None else current_gen + 1
        self._store[self.name] = {
            "data": text,
            "generation": new_gen,
            "content_type": content_type,
        }
        self.generation = new_gen

    def download_as_text(
        self,
        client: Any = None,
        start: Any = None,
        end: Any = None,
        raw_download: bool = False,
        encoding: str | None = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        retry: Any = None,
    ) -> str:
        entry = self._store.get(self.name)
        if entry is None:
            raise NotFound(f"blob {self.name} not found")
        if if_generation_match is not None and entry["generation"] != if_generation_match:
            raise PreconditionFailed("condition not met")
        return entry["data"]

    def reload(
        self, client: Any = None, projection: str | None = None,
        timeout: Any = None, retry: Any = None,
    ) -> None:
        entry = self._store.get(self.name)
        if entry is None:
            # The real Blob.reload raises NotFound for a missing object, so a
            # missing-object bug cannot hide behind a tolerant fake.
            self.generation = 0
            raise NotFound(f"blob {self.name} not found")
        self.generation = entry["generation"]

    def delete(
        self,
        client: Any = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        retry: Any = None,
    ) -> None:
        current = self._store.get(self.name)
        current_gen = 0 if current is None else current["generation"]
        if if_generation_match is not None and current_gen != if_generation_match:
            raise PreconditionFailed("condition not met")
        self._store.pop(self.name, None)
        self.generation = 0


class FakeBucket:
    def __init__(self, store: dict[str, dict[str, Any]], name: str) -> None:
        self._store = store
        self.name = name

    def blob(self, object_name: str) -> FakeBlob:
        return FakeBlob(self._store, object_name)


class FakeStorageClient:
    """Shared-store storage client, so two Lease instances contend."""

    def __init__(self, store: dict[str, dict[str, Any]] | None = None) -> None:
        self.store: dict[str, dict[str, Any]] = store if store is not None else {}

    def bucket(self, name: str) -> FakeBucket:
        return FakeBucket(self.store, name)


# --- Cloud Scheduler and Cloud Run REST reads ------------------------------


class FakeResponse:
    """A requests.Response stand-in: a status code and a JSON body."""

    def __init__(self, status_code: int, body: Any) -> None:
        self.status_code = status_code
        self._body = body

    def json(self) -> Any:
        if isinstance(self._body, Exception):
            raise self._body
        return self._body

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeCloudSession:
    """An AuthorizedSession stand-in for the two reads a live retention apply makes.

    ``scheduler`` answers the Cloud Scheduler job get; ``pages`` answer the
    Cloud Run executions list in order. Page ``n`` is served for the page
    token ``page-n``, the first page when the request names none. Each
    answer is a FakeResponse or an exception to raise. Every GET is recorded
    with its URL and query parameters; nothing reaches the network.
    """

    def __init__(self, scheduler: Any, pages: list[Any]) -> None:
        self.scheduler = scheduler
        self.pages = pages
        self.gets: list[tuple[str, dict[str, Any]]] = []
        # The allow_redirects argument of each GET, in order; None when the
        # caller left it out (requests then follows redirects).
        self.redirects: list[Any] = []
        self.closed = False

    def get(self, url: str, params: Any = None, timeout: Any = None,
            allow_redirects: Any = None) -> Any:
        self.gets.append((url, dict(params or {})))
        self.redirects.append(allow_redirects)
        if "cloudscheduler.googleapis.com" in url:
            answer = self.scheduler
        elif "run.googleapis.com" in url and url.endswith("/executions"):
            cursor = (params or {}).get("pageToken")
            index = 0 if cursor is None else int(cursor.removeprefix("page-"))
            answer = self.pages[index]
        else:
            raise AssertionError("unexpected GET " + url)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def close(self) -> None:
        self.closed = True


def scheduler_answer(state: str = "PAUSED") -> FakeResponse:
    """The Scheduler job resource with ``state``."""
    return FakeResponse(200, {
        "name": "projects/fixture-project/locations/europe-west1/jobs/pmax-pack-daily",
        "state": state,
    })


def executions_page(*completions: str | None, next_page: int | None = None) -> FakeResponse:
    """One executions list page; ``None`` is an execution still running."""
    executions = [
        {"name": f"pmax-pack-daily-{index}",
         **({} if completion is None else {"completionTime": completion})}
        for index, completion in enumerate(completions)
    ]
    body: dict[str, Any] = {"executions": executions} if executions else {}
    if next_page is not None:
        body["nextPageToken"] = f"page-{next_page}"
    return FakeResponse(200, body)


OFFLINE_ACCESS_VALUE = "fixture-access-value-never-shown"


def offline_user_credentials() -> Any:
    """A real google.oauth2 user credential that already holds its access
    value, so its refresh stays offline."""
    from google.oauth2.credentials import Credentials

    class OfflineUserCredentials(Credentials):
        refreshed = False

        def refresh(self, request: Any) -> None:
            type(self).refreshed = True

    return OfflineUserCredentials(OFFLINE_ACCESS_VALUE)


class OperatorFakes:
    """Offline stand-ins for what a live retention apply's operator and idle
    checks touch: the ADC file (``GOOGLE_APPLICATION_CREDENTIALS``),
    ``google.auth.default``, the tokeninfo request through ``requests`` and
    the authorized session the idle reads use. By default every check passes:
    a verified user, a PAUSED Scheduler and one completed execution. A test
    changes ``adc``, ``credentials``, ``tokeninfo`` or ``session`` to make one
    fail; ``tokeninfo`` is the answer's JSON body, a FakeResponse, or an
    exception to raise. ``calls`` names each stand-in that ran, so a test can
    show that a path never reached them. ``requests`` records every tokeninfo
    request (method, URL, query, form body, allow_redirects), so a test can
    show where the access value travelled.
    """

    def __init__(self, monkeypatch: Any, directory: Any) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        self.adc_path = directory / "fixture-adc.json"
        self.adc: dict[str, Any] = {"type": "authorized_user"}
        self.credentials = offline_user_credentials()
        self.tokeninfo: Any = {"email": "operator@example.test", "email_verified": "true"}
        self.session = FakeCloudSession(
            scheduler_answer(), [executions_page("2026-12-06T02:10:00.123456789Z")],
        )
        self.session_credentials: list[Any] = []
        self.calls: list[str] = []
        self.requests: list[dict[str, Any]] = []
        self.write_adc()
        monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(self.adc_path))
        monkeypatch.setattr("google.auth.default", self._default)
        monkeypatch.setattr("requests.get", self._tokeninfo_get)
        monkeypatch.setattr("requests.post", self._tokeninfo_post)
        from pmax_pack import retention

        monkeypatch.setattr(retention, "_authorized_session", self._session, raising=False)

    def _default(self, *args: Any, **kwargs: Any) -> tuple[Any, None]:
        self.calls.append("google.auth.default")
        return self.credentials, None

    def _tokeninfo_get(self, url: str, params: Any = None, **kwargs: Any) -> FakeResponse:
        return self._tokeninfo("GET", url, params=params, **kwargs)

    def _tokeninfo_post(self, url: str, data: Any = None, **kwargs: Any) -> FakeResponse:
        return self._tokeninfo("POST", url, data=data, **kwargs)

    def _tokeninfo(self, method: str, url: str, *, params: Any = None, data: Any = None,
                   timeout: Any = None, allow_redirects: Any = None, **kwargs: Any) -> FakeResponse:
        assert url.startswith("https://oauth2.googleapis.com/tokeninfo"), url
        assert timeout and 0 < timeout <= 30
        self.requests.append({"method": method, "url": url, "params": params, "data": data,
                              "allow_redirects": allow_redirects, "other": kwargs})
        self.calls.append("tokeninfo")
        if isinstance(self.tokeninfo, Exception):
            raise self.tokeninfo
        if isinstance(self.tokeninfo, FakeResponse):
            return self.tokeninfo
        return FakeResponse(200, self.tokeninfo)

    def _session(self, credentials: Any) -> FakeCloudSession:
        self.calls.append("session")
        self.session_credentials.append(credentials)
        return self.session

    def write_adc(self) -> None:
        """Write ``adc`` to the file the checks read (tests call it after a change)."""
        self.adc_path.write_text(json.dumps(self.adc))


# --- BigQuery: recording clients that run no SQL ---------------------------


class FakeQueryJob:
    def __init__(
        self,
        rows: list[Any],
        *,
        hang: bool = False,
        query: str = "",
    ) -> None:
        self._rows = rows
        self._hang = hang
        self.query = query
        self.result_timeouts: list[float | None] = []
        self.total_bytes_processed = 0
        self.job_id = "fake-query"

    def result(self, timeout: float | None = None) -> list[Any]:
        self.result_timeouts.append(timeout)
        if self._hang:
            raise TimeoutError("extract did not complete within the timeout")
        return self._rows


class FakeExtractJob:
    def __init__(self, hang: bool = False) -> None:
        self._hang = hang
        self.result_timeouts: list[float | None] = []

    def result(self, timeout: float | None = None) -> None:
        self.result_timeouts.append(timeout)
        if self._hang:
            raise TimeoutError("extract did not complete within the timeout")
        return None


class FakeBQClient:
    """Records streaming inserts and reader SQL; never talks to GCP.

    insert_rows_json(table, json_rows, ...) and query(query, job_config=)
    match google.cloud.bigquery.Client positionally. job_config is recorded
    so tests can pin maximum_bytes_billed and query parameters. A query
    answers `query_rows`, or the rows of the first marker its text contains.

    The breakdown path is modelled too: a load job reports the rows it read,
    the family E swap moves the coverage landing rows into `breakdown_coverage`,
    and the night's coverage read is answered from them.
    """

    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.insert_errors: list[dict[str, Any]] | None = None
        self.queries: list[str] = []
        self.job_configs: list[Any] = []
        self.query_rows: list[Any] = []
        self.query_rows_by_marker: dict[str, list[Any]] = {}
        self.tables: dict[str, Any] = {}
        self.extracts: list[dict[str, Any]] = []
        self.extract_error: BaseException | None = None
        self.extract_hangs: bool = False
        self.query_jobs: list[FakeQueryJob] = []
        self.calls: list[tuple[str, Any]] = []
        self.coverage_landing: list[dict[str, Any]] = []
        self.breakdown_coverage: list[dict[str, Any]] = []

    def insert_rows_json(
        self,
        table: str,
        json_rows: list[dict[str, Any]],
        row_ids: Any = None,
        skip_invalid_rows: bool | None = None,
        ignore_unknown_values: bool | None = None,
        template_suffix: str | None = None,
        retry: Any = None,
        timeout: Any = None,
    ) -> list[dict[str, Any]]:
        self.calls.append(("insert_rows_json", table))
        self.insert_bounds = getattr(self, "insert_bounds", [])
        self.insert_bounds.append((timeout, retry))
        self.inserts.append((table, [dict(r) for r in json_rows]))
        if self.insert_errors is not None:
            return list(self.insert_errors)
        return []

    def query(
        self,
        query: str,
        job_config: Any = None,
        job_id: str | None = None,
        job_id_prefix: str | None = None,
        location: str | None = None,
        project: str | None = None,
    ) -> FakeQueryJob:
        self.calls.append(("query", query))
        self.queries.append(query)
        self.job_configs.append(job_config)
        is_export = "EXPORT DATA" in query
        if is_export and self.extract_error is not None:
            raise self.extract_error
        rows = list(self.query_rows)
        for marker, marked in self.query_rows_by_marker.items():
            if marker in query:
                rows = list(marked)
                break
        if job_id_prefix and "_swap_family_e_" in job_id_prefix:
            covered = {(row["table_name"], row["date"]) for row in self.coverage_landing}
            self.breakdown_coverage = [
                row for row in self.breakdown_coverage
                if (row["table_name"], row["date"]) not in covered
            ] + self.coverage_landing
            self.coverage_landing = []
        if "LOGICAL_AND(run_id = @run_id)" in query:
            run_id = next(p.value for p in job_config.query_parameters if p.name == "run_id")
            grouped: dict[tuple, list[str]] = {}
            for row in self.breakdown_coverage:
                key = (row["table_name"], row["account_id"], row["date"])
                grouped.setdefault(key, []).append(row["run_id"])
            rows = [{"table_name": t, "account_id": a, "date": d, "copies": len(runs),
                     "this_run": all(run == run_id for run in runs)}
                    for (t, a, d), runs in grouped.items()]
        job = FakeQueryJob(
            rows,
            hang=is_export and self.extract_hangs,
            query=query,
        )
        self.query_jobs.append(job)
        return job

    def get_dataset(self, dataset_ref: Any, retry: Any = None, timeout: Any = None) -> Any:
        """Dataset metadata with the option values a test set in dataset_options.

        Built by the installed client's own ``Dataset.from_api_repr`` from a
        REST resource, where int64 fields travel as strings, so the readers
        see the library's types: milliseconds as int, time travel hours as
        the raw resource value.
        """
        from google.cloud.bigquery import Dataset

        self.calls.append(("get_dataset", str(dataset_ref)))
        if str(dataset_ref) in getattr(self, "dataset_errors", {}):
            raise self.dataset_errors[str(dataset_ref)]
        options = getattr(self, "dataset_options", {}).get(str(dataset_ref), {})
        project, dataset_id = str(dataset_ref).split(".", 1)
        resource: dict[str, Any] = {
            "datasetReference": {"projectId": project, "datasetId": dataset_id},
        }
        for name, field in (
            ("default_partition_expiration_ms", "defaultPartitionExpirationMs"),
            ("default_table_expiration_ms", "defaultTableExpirationMs"),
            ("max_time_travel_hours", "maxTimeTravelHours"),
        ):
            if options.get(name) is not None:
                resource[field] = str(options[name])
        return Dataset.from_api_repr(resource)

    def get_table(
        self,
        table: str,
        retry: Any = None,
        timeout: Any = None,
    ) -> Any:
        key = str(table)
        if key not in self.tables:
            raise NotFound(key)
        return self.tables[key]

    def list_tables(self, dataset: str, **kwargs: Any) -> list[Any]:
        """Expose dataset-local table listings for the load-stage orphan sweep."""
        return [table for key, table in self.tables.items() if key.startswith(f"{dataset}.")]

    def load_table_from_file(
        self, file_obj: Any, destination: str, job_config: Any = None, **kwargs: Any,
    ) -> FakeQueryJob:
        """Consume the upload and model the job's result(timeout=...) surface."""
        rows = _jsonl_rows(file_obj)
        self.calls.append(("load_table_from_file", destination))
        if "breakdown_coverage" in str(destination):
            self.coverage_landing.extend(rows)
        job = FakeQueryJob([])
        job.output_rows = len(rows)
        return job

    def create_table(
        self,
        table: Any,
        exists_ok: bool = False,
        retry: Any = None,
        timeout: Any = None,
    ) -> Any:
        tid = f"{table.project}.{table.dataset_id}.{table.table_id}"
        self.tables[tid] = table
        return table

    def extract_table(
        self,
        source: Any,
        destination_uris: Any,
        job_id: str | None = None,
        job_id_prefix: str | None = None,
        location: str | None = None,
        project: str | None = None,
        job_config: Any = None,
        retry: Any = None,
        timeout: Any = None,
        source_type: str = "Table",
    ) -> FakeExtractJob:
        uris = (
            [destination_uris]
            if isinstance(destination_uris, str)
            else list(destination_uris)
        )
        source_sql = getattr(source, "query", None)
        source_s = source_sql if isinstance(source_sql, str) else str(source)
        self.calls.append(("extract_table", source_s))
        self.extracts.append(
            {
                "source": source_s,
                "destination_uris": uris,
                "job_config": job_config,
                "source_type": source_type,
            }
        )
        if self.extract_error is not None:
            raise self.extract_error
        return FakeExtractJob(hang=self.extract_hangs)


def _jsonl_rows(file_obj: Any) -> list[dict[str, Any]]:
    """The rows of a newline-delimited JSON upload."""
    payload = file_obj.read()
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    return [json.loads(line) for line in payload.splitlines() if line.strip()]


class RecordingBQ:
    """The extractor's load client: records file loads and swap queries and
    runs nothing, so an extract test sees what would be written."""

    def __init__(self):
        self.loads: list[dict] = []
        self.queries: list[dict] = []
        self.datasets: set[str] = set()
        self.tables: dict[str, object] = {}

    def list_tables(self, dataset):
        return []

    def delete_table(self, table_id, not_found_ok=False):
        self.tables.pop(str(table_id), None)

    def query(self, sql, job_config=None, **kwargs):
        self.queries.append({"sql": sql, "job_config": job_config})
        return SimpleNamespace(
            total_bytes_processed=0, job_id="fake-swap",
            result=lambda timeout=None: [],
        )

    def get_dataset(self, dataset_id):
        if dataset_id not in self.datasets:
            raise NotFound(dataset_id)
        return object()

    def create_dataset(self, dataset, exists_ok=False):
        ds_id = getattr(dataset, "dataset_id", None) or str(dataset)
        self.datasets.add(str(dataset) if "." in str(dataset) else ds_id)
        return dataset

    def get_table(self, table_id):
        if table_id not in self.tables:
            raise NotFound(table_id)
        return self.tables[table_id]

    def create_table(self, table, exists_ok=False):
        tid = getattr(table, "full_table_id", None) or str(table)
        self.tables[tid] = table
        return table

    def load_table_from_file(self, file_obj, destination, job_config=None, **kwargs):
        self.loads.append(
            {
                "destination": str(destination),
                "rows": _jsonl_rows(file_obj),
                "job_config": job_config,
            }
        )
        return SimpleNamespace(result=lambda timeout=None: None)


# --- BigQuery: clients that run the product's SQL in DuckDB ----------------


class SwapRunningBQ:
    """The loader's client: keeps tables and their rows, and runs the
    loader's swap script (BEGIN, DELETE, INSERT, DROP, COMMIT) in DuckDB.

    The leading ASSERT guard is evaluated against `server_date` (None leaves
    it out), because DuckDB has no ASSERT statement.
    """

    def __init__(self):
        self.datasets: dict[str, object] = {}
        self.tables: dict[str, object] = {}
        self.loads: list[dict] = []
        self.queries: list[dict] = []
        self.created_tables: list = []
        self.data: dict[str, list] = {}
        self.deleted: list[str] = []
        self.fail_before_commit = False
        self.rollbacks = 0
        self.executed_sql: list[str] = []
        self.get_dataset_calls: list[str] = []
        self.get_table_calls: list[str] = []
        # The server's UTC date for the swap guard; None leaves the ASSERT out.
        self.server_date: date | None = None

    def get_dataset(self, dataset_id, **kwargs):
        self.get_dataset_calls.append(str(dataset_id))
        if str(dataset_id) not in self.datasets:
            raise NotFound(str(dataset_id))
        return self.datasets[str(dataset_id)]

    def create_dataset(self, dataset, exists_ok=False):
        project = getattr(dataset, "project", None)
        ds = getattr(dataset, "dataset_id", None)
        key = f"{project}.{ds}" if project and ds else str(dataset)
        self.datasets[key] = dataset
        self.datasets[str(dataset)] = dataset
        return dataset

    def get_table(self, table_id, **kwargs):
        self.get_table_calls.append(str(table_id))
        if str(table_id) not in self.tables:
            raise NotFound(str(table_id))
        return self.tables[str(table_id)]

    def create_table(self, table, exists_ok=False):
        tid = f"{table.project}.{table.dataset_id}.{table.table_id}"
        self.tables[tid] = table
        self.created_tables.append(table)
        return table

    def load_table_from_file(self, file_obj, destination, job_config=None, **kwargs):
        rows = _jsonl_rows(file_obj)
        write = None
        if job_config is not None:
            write = getattr(job_config, "write_disposition", None)
        self.loads.append(
            {
                "destination": str(destination),
                "rows": rows,
                "write_disposition": write,
                "job_config": job_config,
                "schema": getattr(job_config, "schema", None) if job_config else None,
            }
        )
        self.data[str(destination)] = rows
        return SimpleNamespace(result=lambda timeout=None: [])

    def query(self, sql, job_config, job_id_prefix=None):
        self.queries.append({"sql": sql, "job_config": job_config})
        client = self

        class SwapJob:
            def result(self, timeout=None):
                client._run_swap(sql, job_config)
                return []

        return SwapJob()

    def _run_swap(self, sql, job_config):
        params = harness.job_parameters(job_config)
        target = re.search(r"DELETE FROM `([^`]+)`", sql)[1]
        landing = re.search(r"DROP TABLE IF EXISTS `([^`]+)`", sql)[1]
        guard = re.match(r"ASSERT\s+(.*?)\s+AS\s+'([^']*)';", sql, flags=re.DOTALL)
        if guard and self.server_date is not None:
            expression = guard[1].replace(
                "CURRENT_DATE('UTC')", f"DATE '{self.server_date}'"
            )
            expression = harness.bind(expression, {
                name: harness._Literal(text) for name, text in params.items()
            })
            with duckdb.connect() as connection:
                if not connection.execute(f"SELECT {expression}").fetchone()[0]:
                    raise RuntimeError(guard[2])
        script = re.sub(r"^ASSERT\b.*?;\s*", "", sql, count=1, flags=re.DOTALL)
        statements = harness.duckdb_statements(script, {
            name: harness._Literal(text) for name, text in params.items()
        })
        with duckdb.connect(config={"threads": 1}) as connection:
            for reference in (target, landing):
                local = reference.rsplit(".", 1)[1]
                fields = self.tables[reference].schema
                harness.create_table_from_fields(connection, local, fields)
                rows = self.data.get(reference, [])
                if rows:
                    placeholders = ", ".join("?" for _ in fields)
                    connection.executemany(
                        f'INSERT INTO "{local}" VALUES ({placeholders})',
                        [[row.get(f.name) for f in fields] for row in rows],
                    )
            failure = None
            transaction_active = False
            try:
                for statement in statements:
                    connection.execute(statement)
                    self.executed_sql.append(statement)
                    if statement.startswith("BEGIN"):
                        transaction_active = True
                    elif statement.startswith("COMMIT"):
                        transaction_active = False
                    if self.fail_before_commit and statement.startswith("DELETE"):
                        connection.execute("SELECT error('injected before COMMIT')")
            except duckdb.Error as exc:
                assert transaction_active, "BEGIN TRANSACTION must execute before rollback"
                connection.execute("ROLLBACK")
                self.rollbacks += 1
                failure = exc
            result = connection.execute(f'SELECT * FROM "{target.rsplit(".", 1)[1]}"')
            columns = [column[0] for column in result.description]
            self.data[target] = [
                {name: value.replace(tzinfo=timezone.utc).isoformat() if isinstance(value, datetime)
                 else value.isoformat() if isinstance(value, date) else value
                 for name, value in zip(columns, row) if value is not None}
                for row in result.fetchall()
            ]
            if failure:
                raise RuntimeError(str(failure)) from failure
            assert not connection.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_name = ?",
                [landing.rsplit(".", 1)[1]],
            ).fetchall()
            self.delete_table(landing, not_found_ok=True)

    def list_tables(self, dataset):
        return list(self.tables.values())

    def delete_table(self, table, not_found_ok=False):
        key = str(table)
        self.deleted.append(key)
        self.tables.pop(key, None)
        self.data.pop(key, None)


class TableKeepingBQ:
    """A client that keeps tables and their rows in DuckDB and runs the
    family E swap script there, its ASSERT statements included.

    Each loaded row is inserted as the load job would append it; a load job
    reports `output_rows` (or `report_rows`, when a test sets it). An ASSERT
    is evaluated as `SELECT <condition>` and raises its message when false;
    `CURRENT_DATE('UTC')` is `server_date`. `fail_statement` names the
    1-based statement of a script that raises. A failure inside BEGIN ..
    COMMIT rolls back. `delete_error` makes every drop raise.
    """

    def __init__(self) -> None:
        self.connection = duckdb.connect(":memory:", config={"threads": 1})
        self.datasets: set[str] = set()
        self.tables: dict[str, Any] = {}
        self.loads: list[dict[str, Any]] = []
        self.queries: list[dict[str, Any]] = []
        self.deleted: list[str] = []
        self.server_date: date | None = None
        self.fail_statement: int | None = None
        self.report_rows: int | None = None
        self.delete_error: Exception | None = None
        self.load_hook: Any = None

    @staticmethod
    def _local(reference: str) -> str:
        return str(reference).rsplit(".", 1)[-1]

    def get_dataset(self, dataset_id: Any, **kwargs: Any) -> Any:
        if str(dataset_id) not in self.datasets:
            raise NotFound(str(dataset_id))
        return object()

    def create_dataset(self, dataset: Any, exists_ok: bool = False) -> Any:
        project = getattr(dataset, "project", None)
        name = getattr(dataset, "dataset_id", None)
        self.datasets.add(f"{project}.{name}" if project and name else str(dataset))
        return dataset

    def get_table(self, table_id: Any, **kwargs: Any) -> Any:
        if str(table_id) not in self.tables:
            raise NotFound(str(table_id))
        return self.tables[str(table_id)]

    def create_table(self, table: Any, exists_ok: bool = False) -> Any:
        reference = f"{table.project}.{table.dataset_id}.{table.table_id}"
        if reference not in self.tables:
            self.tables[reference] = table
            harness.create_table_from_fields(self.connection, table.table_id, table.schema)
        return self.tables[reference]

    def rows(self, reference: str) -> list[dict[str, Any]]:
        return harness.rows(self.connection, f'SELECT * FROM "{self._local(reference)}"')

    def load_table_from_file(self, file_obj: Any, destination: Any, job_config: Any = None,
                             **kwargs: Any) -> Any:
        if self.load_hook is not None:
            self.load_hook(str(destination))
        rows = _jsonl_rows(file_obj)
        self.loads.append({"destination": str(destination), "rows": rows,
                           "job_config": job_config, "kwargs": kwargs})
        fields = self.tables[str(destination)].schema
        if rows:
            placeholders = ", ".join("?" for _ in fields)
            self.connection.executemany(
                f'INSERT INTO "{self._local(destination)}" VALUES ({placeholders})',
                [[row.get(field.name) for field in fields] for row in rows],
            )
        reported = len(rows) if self.report_rows is None else self.report_rows
        return SimpleNamespace(result=lambda timeout=None: None, output_rows=reported)

    def query(self, sql: str, job_config: Any = None, job_id_prefix: str | None = None,
              **kwargs: Any) -> Any:
        self.queries.append({"sql": sql, "job_config": job_config, "job_id_prefix": job_id_prefix})
        client = self

        class Job:
            total_bytes_processed = 0
            job_id = f"{job_id_prefix or 'job_'}fake"

            def result(self, timeout: Any = None) -> list[dict[str, Any]]:
                return client._run(sql, job_config)

        return Job()

    def _run(self, sql: str, job_config: Any) -> list[dict[str, Any]]:
        params = {name: harness._Literal(text)
                  for name, text in harness.job_parameters(job_config).items()}
        statements = [part.strip() for part in re.split(r";\s*\n", sql) if part.strip()]
        in_transaction = False
        result: list[dict[str, Any]] = []
        try:
            for number, statement in enumerate(statements, start=1):
                if self.fail_statement == number:
                    raise duckdb.Error(f"injected failure of statement {number}")
                assertion = re.match(r"ASSERT\s+(.*)\s+AS\s+'([^']*)';?$", statement,
                                     flags=re.DOTALL)
                if assertion:
                    condition = assertion[1]
                    if self.server_date is not None:
                        condition = condition.replace(
                            "CURRENT_DATE('UTC')", f"DATE '{self.server_date}'")
                    (passed,) = self.connection.execute(
                        harness.duckdb_sql(f"SELECT {condition}", params)).fetchone()
                    if not passed:
                        raise RuntimeError(assertion[2])
                    continue
                if statement.startswith("BEGIN"):
                    self.connection.execute("BEGIN TRANSACTION")
                    in_transaction = True
                    continue
                if statement.startswith("COMMIT"):
                    self.connection.execute("COMMIT")
                    in_transaction = False
                    continue
                for translated in harness.duckdb_statements(statement, params):
                    cursor = self.connection.execute(translated)
                    result = ([] if cursor.description is None else [
                        dict(zip([item[0] for item in cursor.description], values))
                        for values in cursor.fetchall()])
        except Exception:
            if in_transaction:
                self.connection.execute("ROLLBACK")
            raise
        return result

    def list_tables(self, dataset: str) -> list[Any]:
        return [table for reference, table in self.tables.items()
                if reference.startswith(f"{dataset}.")]

    def delete_table(self, table: Any, not_found_ok: bool = False) -> None:
        if self.delete_error is not None:
            raise self.delete_error
        reference = str(table)
        self.deleted.append(reference)
        if self.tables.pop(reference, None) is not None:
            self.connection.execute(f'DROP TABLE IF EXISTS "{self._local(reference)}"')


class CheckpointBQ(harness.DuckDBQueryClient):
    """The ledger's client over DuckDB: runs the checkpoint and stage SQL,
    including the reset transaction, against local load_checkpoints and
    stages tables; streaming inserts land in the same tables."""

    def __init__(self):
        super().__init__()
        self.connection.execute("""
            CREATE TABLE load_checkpoints (
                account_id BIGINT, chunk VARCHAR, family VARCHAR,
                checkpoint_hash VARCHAR, run_id VARCHAR, completed_at TIMESTAMP
            );
            CREATE TABLE stages (
                run_id VARCHAR, stage VARCHAR, status VARCHAR, account_id BIGINT,
                detail VARCHAR, error VARCHAR, event_ts TIMESTAMP
            );
        """)
        self.queries = []
        self.job_configs = []
        self.metadata_reads = []
        self.streaming_buffer = None
        self.query_error = None

    def get_table(self, table):
        self.metadata_reads.append(table)
        return SimpleNamespace(streaming_buffer=self.streaming_buffer)

    def insert_rows_json(self, table, rows):
        name = table.rsplit(".", 1)[-1]
        for row in rows:
            columns = ", ".join(row)
            placeholders = ", ".join("?" for _ in row)
            self.connection.execute(
                f"INSERT INTO {name} ({columns}) VALUES ({placeholders})", list(row.values()),
            )
        return []

    def query(self, sql, job_config=None, **kwargs):
        self.queries.append(sql)
        self.job_configs.append(job_config)
        if self.query_error is not None:
            raise self.query_error
        try:
            return super().query(sql, job_config)
        except Exception:
            if "BEGIN TRANSACTION" in sql:
                self.connection.execute("ROLLBACK")
            raise


# --- Ads ---------------------------------------------------------------------


class FakeReport:
    """A fetched Ads report: rows as dicts, or the same dicts as a list, and,
    as a gaarf report holds them, column names with one value list per row
    when every row has the same columns in the same order (None otherwise:
    the strict reader of a contracted or split query then refuses it)."""

    def __init__(self, rows: list[dict]):
        self._rows = rows

    @property
    def column_names(self) -> list[str] | None:
        names = list(self._rows[0]) if self._rows else []
        return names if all(list(row) == names for row in self._rows) else None

    @property
    def results(self) -> list[list] | None:
        names = self.column_names
        return None if names is None else [list(row.values()) for row in self._rows]

    def to_list(self, row_type: str = "list", **kwargs):
        if row_type == "dict":
            return [dict(r) for r in self._rows]
        return self._rows


# --- Ledgers -----------------------------------------------------------------


def full_answer_row(name: str, account: str, day: str) -> dict[str, Any]:
    """One answer row of a query with every column it selects: the columns
    of its raw tables but those the extractor writes, the unstored columns
    with their required value, the account and the day; a column any of its
    tables requires gets a stand-in, every other column is None."""
    from pmax_pack import extract
    from pmax_pack.schema import RAW_TABLES

    tables = extract.query_tables(name)
    fields = {f.name: f for table in tables for f in RAW_TABLES[table].fields}
    required = {f.name for table in tables for f in RAW_TABLES[table].fields if f.mode == "REQUIRED"}
    contract = extract.CONTRACTS.get(name)
    if contract is not None:
        snapshot = RAW_TABLES[tables[0]].partition_field == "snapshot_date"
        skip = extract.contract_filled(contract, snapshot=snapshot)
    else:
        skip = {"run_id", "loaded_at", "query_hash", "snapshot_date",
                extract.COLLECTED_MARKERS.get(name)}
    row: dict[str, Any] = {}
    for column, field in fields.items():
        if column in skip:
            continue
        if column == "account_id":
            row[column] = int(account)
        elif field.field_type == "DATE":
            row[column] = day
        elif column in required:
            row[column] = 1 if field.field_type in ("INT64", "INTEGER") else "x"
        else:
            row[column] = None
    for column, required in (contract.unstored if contract is not None else ()):
        row[column] = required
    return row


class ChunkLedger:
    """The extractor's ledger: answers pending chunks from a map and records
    checkpoints, errors and stage events."""

    def __init__(self, pending=None):
        self.done: list[tuple] = []
        self.pending_map = pending or {}
        self.pending_calls: list[str] = []
        self.frozen_calls: list[str] = []
        self.errors: list[str] = []
        self.stage_events: list[tuple] = []

    def pending_chunks(
        self,
        account_id,
        wall_start,
        checkpoint_hash,
        configured_chunks,
        required_families,
    ):
        key = str(account_id)
        self.pending_calls.append(key)
        if key in self.pending_map:
            return list(self.pending_map[key])
        return list(configured_chunks)

    def frozen_chunks(self, account_id, wall_start, configured_chunks):
        self.frozen_calls.append(str(account_id))
        return []

    def checkpoint_done(
        self,
        account_id,
        chunk,
        family,
        checkpoint_hash,
        run_id,
        now=None,
    ):
        self.done.append(
            (str(account_id), chunk, family, checkpoint_hash, run_id)
        )

    def stage_finished(
        self,
        run_id,
        stage,
        status,
        account_id,
        detail,
        error,
        now=None,
    ):
        if error is not None:
            self.errors.append(error)
        self.stage_events.append((stage, status, error))


class RecordingLedger:
    """The runner's ledger: records assertion results, one call or a batch."""

    def __init__(self) -> None:
        self.assertions: list[dict[str, Any]] = []

    def assertion_result(
        self,
        run_id: str,
        assertion: str,
        severity: str,
        passed: bool,
        observed: Any,
        expected: Any,
        detail: str | None,
        now: datetime | None = None,
    ) -> None:
        self.assertions.append(
            {
                "run_id": run_id,
                "assertion": assertion,
                "severity": severity,
                "passed": passed,
                "observed": observed,
                "expected": expected,
                "detail": detail,
                "now": now,
            }
        )

    def assertion_results(
        self,
        run_id: str,
        results: Any,
        now: datetime | None = None,
    ) -> None:
        self.batches = getattr(self, "batches", []) + [len(results)]
        for item in results:
            self.assertion_result(run_id=run_id, now=now, **item)


# --- BigQuery: the runner's clients, keyed by the `-- step: name` marker -----


class RecordingJob:
    def __init__(
        self,
        rows: list[dict[str, Any]],
        bytes_processed: int,
        job_id: str,
    ) -> None:
        self._rows = rows
        self.total_bytes_processed = bytes_processed
        self.job_id = job_id
        self.result_timeouts: list[float | None] = []

    def result(self, timeout: float | None = None) -> list[dict[str, Any]]:
        self.result_timeouts.append(timeout)
        return list(self._rows)


class RecordingClient:
    """Records each manifest query; a `step: hard_check` or `step: soft_check`
    query answers one assertion row that passes unless told otherwise."""

    def __init__(
        self,
        assertion_passes: dict[str, bool] | None = None,
    ) -> None:
        self.assertion_passes = assertion_passes or {}
        self.queries: list[str] = []
        self.job_configs: list[Any] = []
        self.jobs: list[RecordingJob] = []

    def query(
        self, sql: str, job_config: Any = None, job_id_prefix: str | None = None,
    ) -> RecordingJob:
        self.queries.append(sql)
        self.job_configs.append(job_config)
        index = len(self.queries)
        rows: list[dict[str, Any]] = []
        for assertion in ("hard_check", "soft_check"):
            if f"step: {assertion}" in sql:
                passed = self.assertion_passes.get(assertion, True)
                rows = [
                    {
                        "passed": passed,
                        "observed": 0 if not passed else 1,
                        "expected": 1,
                        "detail": f"{assertion} fixture",
                    }
                ]
        job = RecordingJob(rows, index * 100, f"job-{index}")
        self.jobs.append(job)
        return job


class ListingClient(RecordingClient):
    """A client whose dataset listing names the tables that already exist."""

    def __init__(self, existing: dict[str, list[tuple[str, str]]]) -> None:
        super().__init__()
        self.existing = existing
        self.listed: list[str] = []

    def list_tables(self, dataset: str, timeout: Any = None) -> list[Any]:
        self.listed.append(dataset)
        if dataset not in self.existing:
            raise NotFound(dataset)
        return [
            SimpleNamespace(table_id=name, table_type=kind)
            for name, kind in self.existing[dataset]
        ]


class ControlledClient:
    """Runs event-controlled job results using the real runner primitive:
    each job's result() calls `action(step name)`."""

    def __init__(self, action):
        self.action = action
        self.started: list[str] = []
        self.prefixes: list[str | None] = []

    def query(self, sql, job_config=None, job_id_prefix=None):
        name = sql.split("step: ", 1)[1].splitlines()[0]
        self.started.append(name)
        self.prefixes.append(job_id_prefix)
        return SimpleNamespace(
            job_id=f"job-{name}", total_bytes_processed=1,
            result=lambda timeout=None: self.action(name),
        )
