"""Google Ads client construction, account resolution, and retried fetches.

gaarf is the extractor only. Credentials are a path, never in-repo.
Path precedence matches env-first: GOOGLE_ADS_CONFIGURATION_FILE_PATH, else
the Cloud Run mount at /secrets/google-ads.yaml.
"""
from __future__ import annotations

import copy
import hashlib
import logging
import operator
import os
import random
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any

import tenacity
from google.api_core.exceptions import (
    Aborted,
    DeadlineExceeded,
    InternalServerError,
    ResourceExhausted,
    ServiceUnavailable,
    Unknown,
)

# The gaarf and google.ads packages are imported where they are used. They cost
# about a second on a cold start, and rebuild, retention and report import this
# module (through extract) without calling Google Ads.
if TYPE_CHECKING:
    from gaarf.api_clients import GoogleAdsApiClient
    from gaarf.report_fetcher import AdsReportFetcher

from pmax_pack.config import Config
from pmax_pack.redact import redact

log = logging.getLogger(__name__)

DEFAULT_SECRET_PATH = "/secrets/google-ads.yaml"
RETRY_ATTEMPTS = 5
# Deadline for one search_stream, reading included.
STREAM_DEADLINE_SECONDS = 600


class _JitteredExponentialWait(tenacity.wait_exponential):
    """Exponential wait plus a uniform jitter, so pooled workers that fail
    together do not retry in lockstep."""

    def __init__(self, *, jitter: float, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.jitter = jitter

    def __call__(self, retry_state: Any) -> float:
        return super().__call__(retry_state) + random.uniform(0, self.jitter)


RETRY_WAIT = _JitteredExponentialWait(multiplier=10, min=10, max=60, jitter=5)

# Transient gRPC statuses: quota, unavailable and deadline, plus the server-side
# INTERNAL, UNKNOWN and ABORTED that Google Ads documents as safe to retry.
_RETRYABLE_EXCEPTIONS = (
    ResourceExhausted,
    ServiceUnavailable,
    DeadlineExceeded,
    InternalServerError,
    Unknown,
    Aborted,
)
_RETRYABLE_STATUS_NAMES = frozenset({
    "RESOURCE_EXHAUSTED",
    "UNAVAILABLE",
    "DEADLINE_EXCEEDED",
    "INTERNAL",
    "UNKNOWN",
    "ABORTED",
})

PROBE_QUERY = """
SELECT
  customer.id AS account_id,
  customer.descriptive_name AS descriptive_name,
  customer.currency_code AS currency_code,
  customer.time_zone AS time_zone
FROM customer
LIMIT 1
"""

# Repeated composite messages whose gaarf RepeatedCompositeParser / EmptyMessageParser
# path collapses populated protos to "Not set". The overlay reads each listed
# proto attribute and writes it under its output key (the Python proto names a
# field called "type" as "type_").
COMPOSITE_SUBFIELDS: dict[str, tuple[tuple[str, str], ...]] = {
    "campaign.asset_automation_settings": (
        ("asset_automation_type", "asset_automation_type"),
        ("asset_automation_status", "asset_automation_status"),
    ),
    "asset_group.asset_coverage.ad_strength_action_items": (
        ("action_item_type", "action_item_type"),
        ("add_asset_details", "add_asset_details"),
    ),
    # The Python proto names the entry's type ``type_``; it is written as
    # ``type``, the name the GAQL path uses.
    "asset_group_asset.policy_summary.policy_topic_entries": (
        ("topic", "topic"),
        ("type_", "type"),
    ),
}
# Subfields of a composite entry read with field presence: an entry that
# leaves one unset gets None, not the empty text the proto default gives, so
# an absent topic never passes for an explicitly empty one.
COMPOSITE_PRESENCE: dict[str, frozenset[str]] = {
    "asset_group_asset.policy_summary.policy_topic_entries": frozenset({"topic"}),
}


# The nine dimension branches of a v25 listing group path, each with the
# attribute that holds its value and the attributes of its level and custom
# attribute index. A branch whose value Google left unset (an empty value, a
# value enum of 0, a webpage without conditions) is the everything-else node of
# its parent.
LISTING_GROUP_BRANCHES: dict[str, tuple[str | None, str | None, str | None]] = {
    "product_category": ("category_id", "level", None),
    "product_brand": ("value", None, None),
    "product_channel": ("channel", None, None),
    "product_condition": ("condition", None, None),
    "product_custom_attribute": ("value", None, "index"),
    "product_item_id": ("value", None, None),
    "product_type": ("value", "level", None),
    "webpage": (None, None, None),
    "retail_filter_bundle": ("shared_set", None, None),
}


def _raw_pb(message: Any) -> Any:
    return type(message).pb(message) if hasattr(type(message), "pb") else message


def _enum_name(message: Any, attribute: str) -> str:
    number = getattr(message, attribute)
    field = message.DESCRIPTOR.fields_by_name[attribute]
    value = field.enum_type.values_by_number.get(number)
    return value.name if value is not None else str(number)


def _webpage_conditions(webpage: Any) -> str | None:
    parts = []
    for condition in webpage.conditions:
        kind = condition.WhichOneof("condition")
        parts.append(f"{kind}:{getattr(condition, kind)}" if kind else "UNKNOWN")
    return "; ".join(parts) if parts else None


def normalize_listing_group_path(path: Any) -> list[dict[str, Any]]:
    """One record per dimension of a listing group path, in Google's order.

    Each record holds its 1-based position, the branch name in upper case, its
    value as text, its level and custom attribute index as Google's enum names
    where the branch has them, and whether it is the everything-else node. A
    branch this module does not know is ``UNKNOWN`` with its field name as the
    value, never dropped. Google's path leaves out the root, so a root's path
    is empty.
    """
    records = []
    for position, dimension in enumerate(_raw_pb(path).dimensions, start=1):
        branch = dimension.WhichOneof("dimension")
        record: dict[str, Any] = {
            "position": position, "dimension": "UNKNOWN", "value": branch, "level": None,
            "attribute_index": None, "is_everything_else": None,
        }
        if branch in LISTING_GROUP_BRANCHES:
            message = getattr(dimension, branch)
            value_attr, level_attr, index_attr = LISTING_GROUP_BRANCHES[branch]
            record["dimension"] = branch.upper()
            if value_attr is None:
                value = _webpage_conditions(message)
            else:
                field = message.DESCRIPTOR.fields_by_name[value_attr]
                if field.enum_type is not None:
                    value = (_enum_name(message, value_attr)
                             if getattr(message, value_attr) else None)
                elif message.HasField(value_attr):
                    value = str(getattr(message, value_attr))
                else:
                    value = None
            record["value"] = value
            record["is_everything_else"] = value is None
            if level_attr is not None:
                record["level"] = _enum_name(message, level_attr)
            if index_attr is not None:
                record["attribute_index"] = _enum_name(message, index_attr)
        records.append(record)
    return records


# Message fields that gaarf collapses to "Not set" and that a normalizer reads
# from the proto instead.
PATH_NORMALIZERS: dict[str, Any] = {
    "asset_group_listing_group_filter.path": normalize_listing_group_path,
}


@dataclass(frozen=True)
class Overlay:
    """What the overlay reads from the proto for one query's rows.

    ``presence`` names the output columns read with field presence (None: every
    column). Whether a field has presence comes from the v25 descriptor: a
    field with presence that Google left unset, or any field but a plain enum
    inside an unset message with presence, becomes None; a plain enum, and a
    plain scalar of a message Google sent, keep the value gaarf returned.
    Composite fields listed in COMPOSITE_SUBFIELDS are always read from the
    proto.

    ``gates`` names messages whose absence empties every selected field under
    them, a plain enum included: a policy status of a link without a policy
    summary is None, not UNSPECIFIED, and its entries an empty list.
    """

    presence: frozenset[str] | None = frozenset()
    gates: frozenset[str] = frozenset()


def composite_overlay(query_text: str) -> Overlay | None:
    """The overlay a query outside the extraction contracts needs.

    A query that selects a composite field must read it from the proto, or
    gaarf collapses it to "Not set"; any other query keeps gaarf's parse.
    """
    if any(path in query_text for path in COMPOSITE_SUBFIELDS):
        return Overlay()
    return None


def _proto_jsonable(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, Enum):
        return value.name
    if isinstance(value, (str, int, float, bool)):
        return value
    meta = getattr(type(value), "meta", None)
    if meta is not None:
        return {name: _proto_jsonable(getattr(value, name)) for name in meta.fields}
    name = getattr(value, "name", None)
    if isinstance(name, str) and not isinstance(value, type):
        return name
    return value


def _pb_field(message: Any, name: str) -> str:
    """The descriptor name of a GAQL path part (``type`` is ``type_`` there)."""
    fields = message.DESCRIPTOR.fields_by_name
    if name in fields:
        return name
    if name.endswith("_") and name[:-1] in fields:
        return name[:-1]
    return name + "_"


def field_is_unset(row: Any, field_path: str) -> bool:
    """True when the field, or a message on its path, has presence and is unset.

    Reads the raw protobuf of a GoogleAdsRow. The leaf's v25 descriptor
    decides first: a repeated field or a plain enum is never unset, and no
    presence is read for it. A plain scalar (an id without presence) is unset
    only when a message on its path is: its 0 is then the default of a message
    Google did not send, not a value.
    """
    message = _raw_pb(row)
    parts = field_path.split(".")
    path = []
    for part in parts:
        name = _pb_field(message, part)
        descriptor = message.DESCRIPTOR.fields_by_name[name]
        path.append((message, name, descriptor))
        if descriptor.message_type is None or getattr(descriptor, "is_repeated", False):
            break
        message = getattr(message, name)
    leaf = path[-1][2]
    if len(path) < len(parts) or getattr(leaf, "is_repeated", False):
        return False
    if not leaf.has_presence and leaf.enum_type is not None:
        return False
    return any(
        descriptor.has_presence and not owner.HasField(name)
        for owner, name, descriptor in path
    )


def message_is_unset(row: Any, message_path: str) -> bool:
    """True when the message at ``message_path`` is absent from the row."""
    message = _raw_pb(row)
    *owners, last = message_path.split(".")
    for part in owners:
        name = _pb_field(message, part)
        if not message.HasField(name):
            return True
        message = getattr(message, name)
    return not message.HasField(_pb_field(message, last))


def overlay_repeated_composites(
    row: Any,
    fields: list[str],
    column_names: list[str],
    parsed_list: list[Any],
    overlay: Overlay | None = None,
) -> list[Any]:
    """Replace gaarf's collapsed composite cells and read field presence."""
    out = list(parsed_list)
    alias_by_field = dict(zip(fields, column_names))
    for field_path, subfields in COMPOSITE_SUBFIELDS.items():
        alias = alias_by_field.get(field_path)
        if alias is None or alias not in column_names:
            continue
        container = operator.attrgetter(field_path)(row)
        with_presence = COMPOSITE_PRESENCE.get(field_path, frozenset())
        items = []
        for item in container:
            raw = _raw_pb(item)
            items.append({
                key: (None if attr in with_presence and not raw.HasField(attr)
                      else _proto_jsonable(getattr(item, attr)))
                for attr, key in subfields
            })
        out[column_names.index(alias)] = items
    for field_path, normalize in PATH_NORMALIZERS.items():
        alias = alias_by_field.get(field_path)
        if alias is None or alias not in column_names:
            continue
        out[column_names.index(alias)] = normalize(operator.attrgetter(field_path)(row))
    if overlay is not None:
        for gate in sorted(overlay.gates):
            if not message_is_unset(row, gate):
                continue
            for field_path, alias in zip(fields, column_names):
                if field_path.startswith(gate + "."):
                    index = column_names.index(alias)
                    out[index] = [] if field_path in COMPOSITE_SUBFIELDS else None
    if overlay is not None and overlay.presence != frozenset():
        for field_path, alias in zip(fields, column_names):
            if overlay.presence is not None and alias not in overlay.presence:
                continue
            if field_path in PATH_NORMALIZERS:
                continue
            if field_is_unset(row, field_path):
                out[column_names.index(alias)] = None
    return out


def parse_google_ads_row(parser: Any, row: Any, overlay: Overlay | None = None) -> list[Any]:
    """GoogleAdsRowParser.parse_ads_row plus the overlay."""
    parsed = parser.parse_ads_row(row)
    virtual = set(getattr(parser, "virtual_columns", {}) or {})
    columns = [name for name in parser.column_names if name not in virtual]
    return overlay_repeated_composites(
        row, list(parser.fields), columns, parsed, overlay,
    )


class AccountResolutionError(Exception):
    """A configured account is missing from the resolved MCC descendant set."""

    def __init__(self, missing: list[str]):
        self.missing = list(missing)
        named = ", ".join(self.missing)
        super().__init__(
            "configured account(s) absent from the resolved MCC set: " + named
        )


class AccountExtractionError(Exception):
    """Extraction failed for a single named account."""

    def __init__(self, account: str, cause: BaseException | None = None):
        self.account = str(account)
        self.cause = cause
        detail = redact(str(cause)) if cause is not None else ""
        msg = f"extraction failed for account {self.account}"
        if detail:
            msg = f"{msg}: {detail}"
        super().__init__(msg)


@dataclass
class AccountResolution:
    configured: list[str]
    resolved: list[str]


def resolve_credential_path(credential_path: str | None = None) -> str:
    """Explicit path, else GOOGLE_ADS_CONFIGURATION_FILE_PATH, else the mount."""
    if credential_path:
        return credential_path
    env = os.environ.get("GOOGLE_ADS_CONFIGURATION_FILE_PATH")
    if env:
        return env
    return DEFAULT_SECRET_PATH


def credential_fingerprint(path: str) -> str:
    """First 12 hex chars of sha256 over the credential file bytes."""
    data = PathBytes(path)
    return hashlib.sha256(data).hexdigest()[:12]


def PathBytes(path: str) -> bytes:
    with open(path, "rb") as handle:
        return handle.read()


class _StreamDeadline:
    """GoogleAdsService proxy that gives every search_stream a deadline.

    gaarf calls ``search_stream`` with no timeout, and the pinned transport
    default is none, so a stalled stream could hold a run for hours. The gRPC
    deadline covers the whole stream; DEADLINE_EXCEEDED is retried.
    """

    def __init__(self, service: Any, seconds: float) -> None:
        self._service = service
        self._seconds = seconds

    def search_stream(self, *args: Any, **kwargs: Any) -> Any:
        kwargs.setdefault("timeout", self._seconds)
        return self._service.search_stream(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._service, name)


def build_client(credential_path: str | None, api_version: str) -> GoogleAdsApiClient:
    """Construct a gaarf GoogleAdsApiClient pinned to api_version."""
    from gaarf.api_clients import GoogleAdsApiClient

    path = resolve_credential_path(credential_path)
    log.info("building Google Ads client api_version=%s", api_version)
    try:
        client = GoogleAdsApiClient(path_to_config=path, version=api_version)
    except Exception:
        log.exception("client construction failed")
        raise
    client.ads_service = _StreamDeadline(client.ads_service, STREAM_DEADLINE_SECONDS)
    return client


def _report_fetcher(client: Any) -> AdsReportFetcher:
    from gaarf.report_fetcher import AdsReportFetcher

    return AdsReportFetcher(api_client=client)


def worker_fetcher(fetcher: Any) -> Any:
    """Give a pool worker its own parser state and reuse the API transport.

    The report fetcher's parse hook is instance state. A separate instance
    per worker keeps the temporary composite-field patch isolated. Injected
    test adapters are shallow-copied so their recording sinks stay shared.
    """
    from gaarf.report_fetcher import AdsReportFetcher

    if isinstance(fetcher, AdsReportFetcher):
        return AdsReportFetcher(api_client=fetcher.api_client, parallel_threshold=1)
    return copy.copy(fetcher)


def probe(credential_path: str | None, account: str, api_version: str) -> dict[str, Any]:
    """Return the customer row for the CLI probe command."""
    client = build_client(credential_path, api_version)
    fetcher = _report_fetcher(client)
    report = fetch_family(fetcher, PROBE_QUERY, account, {})
    rows = _report_dicts(report)
    if not rows:
        raise AccountExtractionError(account, RuntimeError("probe returned no rows"))
    row = rows[0]
    return {
        "account_id": _as_int(row.get("account_id") or row.get("customer_id") or account),
        "descriptive_name": row.get("descriptive_name"),
        "currency_code": row.get("currency_code"),
        "time_zone": row.get("time_zone"),
    }


def _as_int(value: Any) -> int:
    return int(value)


def _as_customer_id(value: Any) -> str:
    return str(int(value))


def resolve_accounts(config: Config, fetcher: Any) -> AccountResolution:
    """Allowlist by default; MCC expand when bulk_expansion is true."""
    configured = [_as_customer_id(a) for a in config.accounts]
    if not config.bulk_expansion:
        return AccountResolution(configured=configured, resolved=list(configured))
    if not config.mcc:
        raise AccountResolutionError(configured)
    expanded_raw = fetcher.expand_mcc(config.mcc)
    resolved = [_as_customer_id(v) for v in expanded_raw]
    missing = [acct for acct in configured if acct not in set(resolved)]
    if missing:
        raise AccountResolutionError(missing)
    return AccountResolution(configured=configured, resolved=resolved)


def _grpc_code(exc: BaseException) -> Any:
    err = getattr(exc, "error", None)
    if err is None:
        return None
    code = getattr(err, "code", None)
    if callable(code):
        try:
            return code()
        except Exception:
            return None
    return code


def _status_name(code: Any) -> str:
    """Name of a grpc.StatusCode, or of its string form such as StatusCode.X."""
    name = getattr(code, "name", None)
    if isinstance(name, str):
        return name
    return str(code).rsplit(".", 1)[-1] if code is not None else ""


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, _RETRYABLE_EXCEPTIONS):
        return True
    from google.ads.googleads.errors import GoogleAdsException

    if isinstance(exc, GoogleAdsException):
        return _status_name(_grpc_code(exc)) in _RETRYABLE_STATUS_NAMES
    return False


def _report_dicts(report: Any) -> list[dict[str, Any]]:
    if report is None:
        return []
    if isinstance(report, list):
        return [dict(r) for r in report]
    to_list = getattr(report, "to_list", None)
    if callable(to_list):
        return list(to_list(row_type="dict"))
    return []


def fetch_family(
    fetcher: Any,
    query_text: str,
    account: str,
    macros: dict[str, str] | None,
    *,
    retry_wait: Any | None = None,
    overlay: Overlay | None = None,
) -> Any:
    """Fetch one account, retrying only the transient statuses named above.

    ``overlay`` comes from the query's extraction contract (or its composite
    fields): when given, every row goes through it.
    """
    acct = _as_customer_id(account)
    args = {"macro": dict(macros or {})}

    def _once() -> Any:
        return fetcher.fetch(
            query_text,
            customer_ids=acct,
            args=args,
        )

    original_parse_batch = (
        getattr(fetcher, "_parse_batch", None) if overlay is not None else None
    )

    def _parse_batch_preserving(parser: Any, batch: Any):
        for proto_row in batch:
            yield parse_google_ads_row(parser, proto_row, overlay)

    if original_parse_batch is not None:
        fetcher._parse_batch = _parse_batch_preserving
    try:
        try:
            return tenacity.Retrying(
                stop=tenacity.stop_after_attempt(RETRY_ATTEMPTS),
                wait=RETRY_WAIT if retry_wait is None else retry_wait,
                retry=tenacity.retry_if_exception(_is_retryable),
                reraise=True,
            )(_once)
        except AccountExtractionError:
            raise
        except Exception as exc:
            raise AccountExtractionError(acct, exc) from exc
    finally:
        if original_parse_batch is not None:
            fetcher._parse_batch = original_parse_batch
