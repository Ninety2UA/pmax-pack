"""Ads client tests: probe, account resolution, retries, credential fingerprint.

Proof-first: red runs recorded in the U2 report. No live Google Ads calls.
"""
from __future__ import annotations

import hashlib
import io
import logging
import traceback
from pathlib import Path
from types import SimpleNamespace

import pytest
import tenacity
from google.api_core.exceptions import (
    DeadlineExceeded,
    ResourceExhausted,
    ServiceUnavailable,
)

from pmax_pack.ads_client import (
    AccountExtractionError,
    AccountResolutionError,
    build_client,
    credential_fingerprint,
    fetch_family,
    probe,
    resolve_accounts,
    resolve_credential_path,
)
from pmax_pack.config import parse_config
from pmax_pack.redact import install_redaction

CANARY_REFRESH = "1/" + "/0canaryCANARY0canaryCANARY0000"
CANARY_DEV = "canaryDevTokenValue0001"
C_VAL2 = "GOC" + "SPX-" + "canaryClientSecret0001"
_REFRESH_KEY = "refresh" + "_token"
_DEVELOPER_KEY = "developer" + "_token"
_CLIENT_SECRET_KEY = "client" + "_secret"

ACCOUNT = "1234567890"
MCC = "3456789012"
OTHER = "2345678901"


def _valid_raw(**overrides):
    raw = {
        "accounts": [ACCOUNT],
        "bulk_expansion": False,
        "deployment": {"project": "example-project", "region": "europe-west1"},
        "buckets": {
            "report_bucket": "report-bucket",
            "config_bucket": "config-bucket",
        },
        "api_version": "v25",
    }
    raw.update(overrides)
    return raw


class FakeReport:
    def __init__(self, rows: list[dict]):
        self._rows = rows
        self.results = [[v for v in r.values()] for r in rows]
        self.column_names = list(rows[0].keys()) if rows else []

    def to_list(self, row_type: str = "list", **kwargs):
        if row_type == "dict":
            return [dict(r) for r in self._rows]
        return self.results


class FakeFetcher:
    def __init__(
        self,
        rows=None,
        expand=None,
        error=None,
        errors_by_account=None,
        fail_times: int = 0,
        fail_exc: BaseException | None = None,
    ):
        self.rows = rows or []
        self.expand = expand
        self.error = error
        self.errors_by_account = errors_by_account or {}
        self.fail_times = fail_times
        self.fail_exc = fail_exc or ResourceExhausted("quota")
        self.calls: list[tuple] = []
        self._fails_left = fail_times

    def expand_mcc(self, customer_ids, customer_ids_query=None):
        self.calls.append(("expand_mcc", customer_ids, customer_ids_query))
        return list(self.expand)

    def fetch(self, query_specification, customer_ids=None, args=None, **kwargs):
        account = customer_ids
        if isinstance(customer_ids, list):
            account = customer_ids[0]
        self.calls.append(("fetch", str(account), query_specification, args))
        if self._fails_left > 0:
            self._fails_left -= 1
            raise self.fail_exc
        if str(account) in self.errors_by_account:
            raise self.errors_by_account[str(account)]
        if self.error is not None:
            raise self.error
        return FakeReport(list(self.rows))


def test_resolve_credential_path_env_first(monkeypatch, tmp_path):
    planted = tmp_path / "ads.yaml"
    planted.write_text("x: 1\n", encoding="utf-8")
    monkeypatch.setenv("GOOGLE_ADS_CONFIGURATION_FILE_PATH", str(planted))
    assert resolve_credential_path(None) == str(planted)


def test_resolve_credential_path_explicit_wins_over_env(monkeypatch, tmp_path):
    env_path = tmp_path / "env.yaml"
    env_path.write_text("x: 1\n", encoding="utf-8")
    explicit = tmp_path / "explicit.yaml"
    explicit.write_text("x: 2\n", encoding="utf-8")
    monkeypatch.setenv("GOOGLE_ADS_CONFIGURATION_FILE_PATH", str(env_path))
    assert resolve_credential_path(str(explicit)) == str(explicit)


def test_resolve_credential_path_defaults_to_mounted_secret(monkeypatch):
    monkeypatch.delenv("GOOGLE_ADS_CONFIGURATION_FILE_PATH", raising=False)
    assert resolve_credential_path(None) == "/secrets/google-ads.yaml"


def test_credential_fingerprint_is_first_12_hex_of_sha256(tmp_path):
    path = tmp_path / "cred.yaml"
    payload = b"not-a-real-credential-file\n"
    path.write_bytes(payload)
    expected = hashlib.sha256(payload).hexdigest()[:12]
    assert credential_fingerprint(str(path)) == expected


def test_credential_fingerprint_missing_file_raises(tmp_path):
    missing = tmp_path / "absent.yaml"
    with pytest.raises(FileNotFoundError):
        credential_fingerprint(str(missing))


def test_allowlist_resolve_without_expansion():
    cfg = parse_config(_valid_raw(accounts=[ACCOUNT, OTHER]))
    fetcher = FakeFetcher(expand=[MCC])
    result = resolve_accounts(cfg, fetcher)
    assert result.configured == [ACCOUNT, OTHER]
    assert result.resolved == [ACCOUNT, OTHER]
    assert not any(c[0] == "expand_mcc" for c in fetcher.calls)


def test_configured_account_absent_from_mcc_raises_naming_account():
    cfg = parse_config(
        _valid_raw(
            accounts=[ACCOUNT, OTHER],
            bulk_expansion=True,
            mcc=MCC,
        )
    )
    fetcher = FakeFetcher(expand=[ACCOUNT])
    with pytest.raises(AccountResolutionError) as exc:
        resolve_accounts(cfg, fetcher)
    msg = str(exc.value)
    assert OTHER in msg
    assert ACCOUNT not in msg or OTHER in msg


def test_bulk_expansion_records_configured_and_resolved():
    cfg = parse_config(
        _valid_raw(
            accounts=[ACCOUNT],
            bulk_expansion=True,
            mcc=MCC,
        )
    )
    fetcher = FakeFetcher(expand=[ACCOUNT, OTHER])
    result = resolve_accounts(cfg, fetcher)
    assert result.configured == [ACCOUNT]
    assert ACCOUNT in result.resolved
    assert OTHER in result.resolved
    assert any(c[0] == "expand_mcc" for c in fetcher.calls)


def test_fetch_quota_error_is_retried_then_succeeds():
    fetcher = FakeFetcher(
        rows=[{"account_id": int(ACCOUNT), "date": "2026-08-20"}],
        fail_times=2,
        fail_exc=ResourceExhausted("RESOURCE_EXHAUSTED"),
    )
    report = fetch_family(
        fetcher,
        "SELECT customer.id FROM customer",
        ACCOUNT,
        {},
        retry_wait=tenacity.wait_none(),
    )
    rows = report.to_list(row_type="dict")
    assert len(rows) == 1
    assert fetcher.calls[0][0] == "fetch"
    assert sum(1 for c in fetcher.calls if c[0] == "fetch") == 3


def test_fetch_unavailable_and_deadline_are_retried():
    for exc in (
        ServiceUnavailable("UNAVAILABLE"),
        DeadlineExceeded("DEADLINE_EXCEEDED"),
    ):
        fetcher = FakeFetcher(
            rows=[{"account_id": 1}],
            fail_times=1,
            fail_exc=exc,
        )
        fetch_family(
            fetcher,
            "SELECT customer.id FROM customer",
            ACCOUNT,
            {},
            retry_wait=tenacity.wait_none(),
        )
        assert sum(1 for c in fetcher.calls if c[0] == "fetch") == 2


def test_fetch_retry_exhaustion_raises_account_extraction_error():
    fetcher = FakeFetcher(
        fail_times=10,
        fail_exc=ResourceExhausted("quota"),
    )
    with pytest.raises(AccountExtractionError) as exc:
        fetch_family(
            fetcher,
            "SELECT customer.id FROM customer",
            ACCOUNT,
            {},
            retry_wait=tenacity.wait_none(),
        )
    assert ACCOUNT in str(exc.value)
    assert exc.value.account == ACCOUNT
    # reraise=True: the original quota error is the cause, never tenacity's RetryError
    assert isinstance(exc.value.__cause__, ResourceExhausted)
    assert "quota" in str(exc.value.__cause__)
    assert sum(1 for c in fetcher.calls if c[0] == "fetch") == 5


def test_fetch_non_retryable_error_is_not_retried():
    fetcher = FakeFetcher(error=ValueError("bad query"))
    with pytest.raises(AccountExtractionError):
        fetch_family(fetcher, "SELECT bogus FROM campaign", ACCOUNT, {})
    assert sum(1 for c in fetcher.calls if c[0] == "fetch") == 1


def test_production_retry_policy_spans_real_quota_window():
    import pmax_pack.ads_client as ads_client

    wait = ads_client.RETRY_WAIT
    assert wait.multiplier == 10
    assert wait.min >= 10
    assert wait.max >= 60


def test_production_retry_policy_accumulates_two_minute_window():
    import pmax_pack.ads_client as ads_client

    waits = [
        ads_client.RETRY_WAIT(SimpleNamespace(attempt_number=attempt))
        for attempt in range(1, ads_client.RETRY_ATTEMPTS)
    ]
    # Each wait is the exponential step plus up to five seconds of jitter.
    for wait, base in zip(waits, [10, 20, 40, 60], strict=True):
        assert base <= wait <= base + 5
    assert sum(waits) >= 120


def test_fetch_without_override_reads_production_wait_at_call_time(monkeypatch):
    import pmax_pack.ads_client as ads_client

    class RecordingWait:
        def __init__(self):
            self.attempts: list[int] = []

        def __call__(self, retry_state):
            self.attempts.append(retry_state.attempt_number)
            return 0

    wait = RecordingWait()
    monkeypatch.setattr(ads_client, "RETRY_WAIT", wait)
    fetcher = FakeFetcher(
        rows=[{"account_id": int(ACCOUNT)}],
        fail_times=2,
        fail_exc=ResourceExhausted("quota"),
    )
    fetch_family(fetcher, "SELECT customer.id FROM customer", ACCOUNT, {})
    assert wait.attempts == [1, 2]


def test_fetch_one_account_per_call():
    fetcher = FakeFetcher(rows=[{"account_id": int(ACCOUNT)}])
    fetch_family(fetcher, "SELECT customer.id FROM customer", ACCOUNT, {"start_date": "2026-08-01"})
    kind, account, query, args = fetcher.calls[0]
    assert kind == "fetch"
    assert account == ACCOUNT
    assert not isinstance(account, list)


def test_canary_build_client_real_library_redacts(
    tmp_path, capsys, caplog, monkeypatch
):
    """Broken YAML with runtime-assembled canaries hits the real google-ads client.

    logging: is a JSON string so google.ads.googleads.config applies dictConfig
    before validate_dict raises (missing use_proto_plus).
    """
    install_redaction()
    logging_json = (
        '{"version": 1, "disable_existing_loggers": false, '
        '"formatters": {"plain": {"format": "%(levelname)s %(name)s %(message)s"}}, '
        '"handlers": {"h": {"class": "logging.StreamHandler", "formatter": "plain"}}, '
        '"root": {"handlers": ["h"], "level": "DEBUG"}}'
    )
    cred = tmp_path / "broken.yaml"
    cred.write_text(
        f"{_REFRESH_KEY}: {CANARY_REFRESH}\n"
        f"{_DEVELOPER_KEY}: {CANARY_DEV}\n"
        f"{_CLIENT_SECRET_KEY}: {C_VAL2}\n"
        f"logging: '{logging_json}'\n",
        encoding="utf-8",
    )
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setLevel(logging.DEBUG)
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        with caplog.at_level(logging.DEBUG):
            try:
                build_client(str(cred), "v25")
                raised = None
            except Exception as exc:
                raised = exc
                logging.getLogger("pmax_pack.ads_client").exception(
                    "client construction failed"
                )
        assert raised is not None
        captured = capsys.readouterr()
        rendered = "".join(
            traceback.format_exception(type(raised), raised, raised.__traceback__)
        )
        blob = (
            captured.out
            + captured.err
            + caplog.text
            + buf.getvalue()
            + rendered
            + str(raised)
        )
        assert CANARY_REFRESH not in blob
        assert CANARY_DEV not in blob
        assert C_VAL2 not in blob
        assert "1//0canary" not in blob
        handler = logging.getHandlerByName("h")
        assert handler is not None
    finally:
        root.removeHandler(handler)


def test_canary_stderr_leak_mutation_is_visible_in_one_capture(capsys):
    import sys

    print(CANARY_REFRESH, file=sys.stderr)
    captured = capsys.readouterr()
    blob = captured.out + captured.err
    assert CANARY_REFRESH in blob


def test_probe_returns_customer_row(monkeypatch):
    row = {
        "account_id": int(ACCOUNT),
        "descriptive_name": "Example",
        "currency_code": "EUR",
        "time_zone": "Europe/Zagreb",
    }

    class ProbeFetcher(FakeFetcher):
        pass

    fetcher = ProbeFetcher(rows=[row])

    def _build(path, api_version):
        return object()

    monkeypatch.setattr("pmax_pack.ads_client.build_client", _build)
    monkeypatch.setattr(
        "pmax_pack.ads_client._report_fetcher", lambda client: fetcher
    )
    got = probe(str(Path("/tmp/x")), ACCOUNT, "v25")
    assert got["account_id"] == int(ACCOUNT)
    assert got["currency_code"] == "EUR"
    assert got["time_zone"] == "Europe/Zagreb"
    assert got["descriptive_name"] == "Example"


def _google_ads_exception(status_name: str):
    """A real GoogleAdsException carrying a gRPC status, as the client raises it."""
    import grpc
    from google.ads.googleads.errors import GoogleAdsException

    status = getattr(grpc.StatusCode, status_name)

    class _RpcError(grpc.RpcError):
        def code(self):
            return status

    error = _RpcError()
    return GoogleAdsException(error, error, None, "request-fixture")


@pytest.mark.parametrize("status_name", ["INTERNAL", "UNKNOWN", "ABORTED"])
def test_fetch_retries_transient_google_ads_server_errors(status_name):
    """One transient server error no longer fails the account."""
    fetcher = FakeFetcher(
        rows=[{"account_id": int(ACCOUNT)}],
        fail_times=1,
        fail_exc=_google_ads_exception(status_name),
    )
    report = fetch_family(
        fetcher, "SELECT customer.id FROM customer", ACCOUNT, {},
        retry_wait=tenacity.wait_none(),
    )
    assert len(report.to_list(row_type="dict")) == 1
    assert sum(1 for c in fetcher.calls if c[0] == "fetch") == 2


def test_fetch_retries_api_core_transient_server_errors():
    from google.api_core.exceptions import Aborted, InternalServerError, Unknown

    for exc in (InternalServerError("INTERNAL"), Unknown("UNKNOWN"), Aborted("ABORTED")):
        fetcher = FakeFetcher(rows=[{"account_id": 1}], fail_times=1, fail_exc=exc)
        fetch_family(
            fetcher, "SELECT customer.id FROM customer", ACCOUNT, {},
            retry_wait=tenacity.wait_none(),
        )
        assert sum(1 for c in fetcher.calls if c[0] == "fetch") == 2


def test_fetch_does_not_retry_a_google_ads_request_error():
    fetcher = FakeFetcher(error=_google_ads_exception("INVALID_ARGUMENT"))
    with pytest.raises(AccountExtractionError):
        fetch_family(
            fetcher, "SELECT customer.id FROM customer", ACCOUNT, {},
            retry_wait=tenacity.wait_none(),
        )
    assert sum(1 for c in fetcher.calls if c[0] == "fetch") == 1


def test_error_in_the_middle_of_a_stream_refetches_the_whole_report():
    """A stream that fails after some rows is fetched again from the start;
    the partial rows of the failed attempt never reach the caller."""
    attempts: list[int] = []

    class StreamFetcher:
        def fetch(self, query_specification, customer_ids=None, args=None, **kwargs):
            attempts.append(1)

            def stream():
                yield {"account_id": 1, "row": 1}
                if len(attempts) == 1:
                    raise _google_ads_exception("INTERNAL")
                yield {"account_id": 1, "row": 2}

            return [dict(row) for row in stream()]

    report = fetch_family(
        StreamFetcher(), "SELECT customer.id FROM customer", ACCOUNT, {},
        retry_wait=tenacity.wait_none(),
    )
    assert report == [{"account_id": 1, "row": 1}, {"account_id": 1, "row": 2}]
    assert len(attempts) == 2


def test_build_client_gives_every_stream_a_deadline(monkeypatch):
    """gaarf calls search_stream with no timeout; the client adds one."""
    import pmax_pack.ads_client as ads_client

    calls = []

    class Service:
        def search_stream(self, **kwargs):
            calls.append(kwargs)
            return iter(())

        def other(self):
            return "delegated"

    class FakeApiClient:
        def __init__(self, path_to_config, version):
            self.ads_service = Service()

    monkeypatch.setattr("gaarf.api_clients.GoogleAdsApiClient", FakeApiClient)
    client = ads_client.build_client("unused.yaml", "v25")
    client.ads_service.search_stream(customer_id="1", query="SELECT customer.id FROM customer")
    client.ads_service.search_stream(customer_id="1", query="q", timeout=5)
    assert calls[0]["timeout"] == ads_client.STREAM_DEADLINE_SECONDS
    assert calls[1]["timeout"] == 5
    assert client.ads_service.other() == "delegated"


def test_batch_parser_is_patched_only_when_the_query_contract_asks():
    """The overlay patch goes on only when the caller passes the query's
    overlay, whatever the query text holds; the fetcher's own parser is back
    afterwards."""
    from pmax_pack import ads_client

    def own_parser(parser, batch):
        yield from ()

    class Fetcher:
        _parse_batch = staticmethod(own_parser)

        def __init__(self):
            self.patched = []

        def fetch(self, query, **kwargs):
            self.patched.append(self._parse_batch is not own_parser)
            return []

    fetcher = Fetcher()
    composite = "SELECT campaign.id, campaign.asset_automation_settings FROM campaign"
    ads_client.fetch_family(fetcher, "SELECT campaign.id FROM campaign", "1", {})
    ads_client.fetch_family(fetcher, composite, "1", {})
    ads_client.fetch_family(fetcher, composite, "1", {}, overlay=ads_client.Overlay())
    ads_client.fetch_family(
        fetcher, "SELECT campaign.id FROM campaign", "1", {},
        overlay=ads_client.Overlay(presence=None),
    )
    assert fetcher.patched == [False, False, True, True]
    assert fetcher._parse_batch is own_parser


def test_every_query_with_a_composite_field_gets_the_overlay():
    """The extractor passes an overlay to each query that selects a composite."""
    from pmax_pack.ads_client import COMPOSITE_SUBFIELDS
    from pmax_pack.extract import QUERY_FAMILIES, load_query, query_overlay

    for names in QUERY_FAMILIES.values():
        for name in names:
            text = load_query(name)
            if any(path in text for path in COMPOSITE_SUBFIELDS):
                assert query_overlay(name) is not None, name


def test_paths_without_google_ads_do_not_import_gaarf():
    """Rebuild, retention and report import extract (and so this module)
    but never call Google Ads; gaarf and google.ads cost about a second of a
    cold start, so they load only where a fetch happens."""
    import subprocess
    import sys

    product = Path(__file__).resolve().parents[2]
    probe_code = (
        "import sys; sys.path.insert(0, 'src'); "
        "import pmax_pack.cli, pmax_pack.extract, pmax_pack.pipeline, "
        "pmax_pack.ledger, pmax_pack.loader, pmax_pack.observe, "
        "pmax_pack.report, pmax_pack.retention, pmax_pack.ads_client; "
        "print(sorted(m for m in sys.modules "
        "if m.split('.')[0] == 'gaarf' or m.startswith('google.ads')))"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe_code],
        cwd=str(product), capture_output=True, text=True, check=True,
    )
    assert result.stdout.strip() == "[]"


def _v25_row(**fields):
    from google.ads.googleads.v25.services.types.google_ads_service import GoogleAdsRow

    return GoogleAdsRow(**fields)


def test_presence_turns_an_unset_metric_into_null_and_keeps_an_explicit_zero():
    """From a real v25 proto: an unset field with presence is None, an
    explicit 0 stays 0, and a plain enum keeps its name, UNSPECIFIED included,
    without a presence read."""
    from pmax_pack.ads_client import Overlay, field_is_unset, overlay_repeated_composites

    row = _v25_row(campaign={"id": 5}, metrics={"impressions": 0})
    fields = ["campaign.id", "metrics.clicks", "metrics.impressions", "campaign.status"]
    names = ["campaign_id", "clicks", "impressions", "status"]
    gaarf_cells = [5, 0, 0, "UNSPECIFIED"]
    out = overlay_repeated_composites(row, fields, names, gaarf_cells, Overlay(presence=None))
    assert out == [5, None, 0, "UNSPECIFIED"]
    assert field_is_unset(row, "metrics.clicks") is True
    assert field_is_unset(row, "metrics.impressions") is False
    assert field_is_unset(row, "campaign.status") is False


def test_a_plain_enum_is_never_asked_for_presence():
    """A plain enum keeps its name, also inside a message the row left unset."""
    from pmax_pack.ads_client import Overlay, field_is_unset, overlay_repeated_composites

    row = _v25_row()
    assert field_is_unset(row, "campaign.status") is False
    assert field_is_unset(row, "campaign.id") is True
    out = overlay_repeated_composites(row, ["campaign.status"], ["status"], ["UNSPECIFIED"],
                                      Overlay(presence=None))
    assert out == ["UNSPECIFIED"]


def test_a_query_without_a_composite_and_with_a_presence_field_goes_through_the_overlay():
    from pmax_pack.ads_client import Overlay, overlay_repeated_composites

    row = _v25_row(segments={"date": "2026-08-01"})
    out = overlay_repeated_composites(
        row, ["segments.date", "metrics.cost_micros"], ["date", "cost_micros"],
        ["2026-08-01", 0], Overlay(presence=frozenset({"cost_micros"})),
    )
    assert out == ["2026-08-01", None]


def test_the_overlay_writes_a_policy_entry_type_under_type_with_its_enum_name():
    """The Python proto names the field ``type_``; the overlay writes it under
    ``type``, as the GAQL path names it."""
    from pmax_pack import ads_client

    path = "asset_group_asset.policy_summary.policy_topic_entries"
    row = _v25_row(asset_group_asset={"policy_summary": {"policy_topic_entries": [
        {"topic": "TRADEMARKS", "type_": "LIMITED"},
    ]}})
    (cell,) = ads_client.overlay_repeated_composites(row, [path], ["entries"], ["Not set"])
    assert cell == [{"topic": "TRADEMARKS", "type": "LIMITED"}]


def test_a_link_without_a_policy_summary_has_empty_statuses_and_no_entries():
    """From a real v25 proto: with a summary the statuses are Google's enum
    names, UNSPECIFIED included; without one they are None, not UNSPECIFIED,
    and the entries an empty list. Fields outside the summary are untouched."""
    from pmax_pack.ads_client import overlay_repeated_composites
    from pmax_pack.extract import query_overlay

    overlay = query_overlay("entities_asset_group_asset")
    fields = ["asset_group_asset.status",
              "asset_group_asset.policy_summary.approval_status",
              "asset_group_asset.policy_summary.review_status",
              "asset_group_asset.policy_summary.policy_topic_entries"]
    names = ["status", "policy_approval_status", "policy_review_status", "policy_topic_entries"]
    gaarf_cells = ["ENABLED", "UNSPECIFIED", "UNSPECIFIED", "Not set"]
    without = _v25_row(asset_group_asset={"status": "ENABLED"})
    assert overlay_repeated_composites(without, fields, names, list(gaarf_cells), overlay) == [
        "ENABLED", None, None, []]
    clean = _v25_row(asset_group_asset={"status": "ENABLED", "policy_summary": {
        "approval_status": "APPROVED", "review_status": "REVIEWED"}})
    assert overlay_repeated_composites(
        clean, fields, names, ["ENABLED", "APPROVED", "REVIEWED", "Not set"], overlay,
    ) == ["ENABLED", "APPROVED", "REVIEWED", []]
    unspecified = _v25_row(asset_group_asset={"policy_summary": {"policy_topic_entries": [
        {"topic": "TRADEMARKS", "type_": "LIMITED"}]}})
    assert overlay_repeated_composites(
        unspecified, fields, names, list(gaarf_cells), overlay,
    ) == ["ENABLED", "UNSPECIFIED", "UNSPECIFIED", [{"topic": "TRADEMARKS", "type": "LIMITED"}]]


def _path_cells(row):
    from pmax_pack.ads_client import overlay_repeated_composites
    from pmax_pack.extract import query_overlay

    fields = ["asset_group_listing_group_filter.id", "asset_group_listing_group_filter.path"]
    return overlay_repeated_composites(row, fields, ["listing_group_filter_id", "path_dimensions"],
                                       [1, "Not set"],
                                       query_overlay("entities_listing_group_filter"))


def test_a_listing_group_path_is_read_from_the_proto_in_google_order():
    """gaarf turns the path into "Not set"; the normalizer reads each dimension
    from a real v25 proto, with its level, and a root has an empty path."""
    row = _v25_row(asset_group_listing_group_filter={"id": 1, "path": {"dimensions": [
        {"product_brand": {"value": "Acme"}},
        {"product_type": {"value": "shoes", "level": "LEVEL1"}},
    ]}})
    _, path = _path_cells(row)
    assert [(d["position"], d["dimension"], d["value"], d["level"], d["is_everything_else"])
            for d in path] == [(1, "PRODUCT_BRAND", "Acme", None, False),
                               (2, "PRODUCT_TYPE", "shoes", "LEVEL1", False)]
    assert _path_cells(_v25_row(asset_group_listing_group_filter={"id": 1}))[1] == []


def test_a_dimension_without_a_value_is_the_everything_else_node():
    """An unset brand, a channel of 0 and a webpage without conditions are the
    everything-else node of their parent; an explicit empty brand is a value."""
    row = _v25_row(asset_group_listing_group_filter={"id": 1, "path": {"dimensions": [
        {"product_brand": {}}, {"product_channel": {}}, {"webpage": {}},
        {"product_brand": {"value": ""}},
    ]}})
    _, path = _path_cells(row)
    assert [(d["dimension"], d["value"], d["is_everything_else"]) for d in path] == [
        ("PRODUCT_BRAND", None, True), ("PRODUCT_CHANNEL", None, True),
        ("WEBPAGE", None, True), ("PRODUCT_BRAND", "", False)]


def test_custom_attributes_webpages_retail_bundles_and_unknown_branches_are_kept(monkeypatch):
    """A custom attribute keeps its index, a webpage's conditions and a retail
    bundle's shared set are encoded as text, a category id is text, and a
    branch the normalizer does not know is UNKNOWN with its field name."""
    from pmax_pack import ads_client

    row = _v25_row(asset_group_listing_group_filter={"id": 1, "path": {"dimensions": [
        {"product_custom_attribute": {"value": "summer", "index": "INDEX2"}},
        {"webpage": {"conditions": [{"custom_label": "sale"}, {"url_contains": "/shoes"}]}},
        {"retail_filter_bundle": {"shared_set": "customers/1/sharedSets/2"}},
        {"product_category": {"category_id": 187, "level": "LEVEL1"}},
        {"product_condition": {"condition": "NEW"}},
    ]}})
    _, path = _path_cells(row)
    assert [(d["dimension"], d["value"], d["level"], d["attribute_index"]) for d in path] == [
        ("PRODUCT_CUSTOM_ATTRIBUTE", "summer", None, "INDEX2"),
        ("WEBPAGE", "custom_label:sale; url_contains:/shoes", None, None),
        ("RETAIL_FILTER_BUNDLE", "customers/1/sharedSets/2", None, None),
        ("PRODUCT_CATEGORY", "187", "LEVEL1", None),
        ("PRODUCT_CONDITION", "NEW", None, None)]
    monkeypatch.delitem(ads_client.LISTING_GROUP_BRANCHES, "product_condition")
    _, path = _path_cells(row)
    assert (path[-1]["dimension"], path[-1]["value"], path[-1]["is_everything_else"]) == (
        "UNKNOWN", "product_condition", None)


def test_every_query_with_a_normalized_path_gets_the_overlay():
    from pmax_pack.ads_client import PATH_NORMALIZERS
    from pmax_pack.extract import QUERY_FAMILIES, load_query, query_overlay

    found = [name for names in QUERY_FAMILIES.values() for name in names
             if any(path in load_query(name) for path in PATH_NORMALIZERS)]
    assert found == ["entities_listing_group_filter"]
    assert all(query_overlay(name) is not None for name in found)


@pytest.mark.parametrize("field", [
    "campaign.asset_automation_settings", "asset_group_listing_group_filter.path",
], ids=["composite", "path"])
def test_a_composite_the_row_cannot_give_stops_the_parse(field):
    """A row that cannot give a composite or a path raises: gaarf's "Not set"
    would otherwise stay in the cell and read as an opt-in."""
    from types import SimpleNamespace

    from pmax_pack.ads_client import overlay_repeated_composites

    with pytest.raises(AttributeError):
        overlay_repeated_composites(SimpleNamespace(), [field], ["cell"], ["Not set"])
