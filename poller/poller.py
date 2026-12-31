from __future__ import annotations

import gzip
import io
import json
import logging
import math
import os
import signal
import sys
import time
from argparse import ArgumentParser, Namespace
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from http import HTTPStatus
from pathlib import Path
from socket import gethostname
from typing import TYPE_CHECKING, TypedDict, cast
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from google.api_core.exceptions import GoogleAPIError, PreconditionFailed
from google.cloud import storage

from poller_health_counters import DEFAULT_MAX_BYTES, DEFAULT_PREFIX, HealthCounters

if TYPE_CHECKING:
    from collections.abc import Callable

API_URL = "https://dane.um.warszawa.pl/api/action/get_ztm_lokalizacja_pojazdow"
UPSTREAM_PORTAL_URL = "https://dane.um.warszawa.pl/"
LEGACY_API_URL = "https://api.um.warszawa.pl/api/action/busestrams_get/"
LEGACY_API_RESOURCE_ID = "f2e5503e-927d-4ad3-9500-4ab9e55deb59"
DEFAULT_LOCAL_PROXY_ADDR = "127.0.0.1:1055"
TRIANGULATION_FAILURE_THRESHOLD = 3
TRIANGULATION_COOLDOWN_SECONDS = 300.0
FAILURE_BODY_INSPECT_BYTES = 8192
HTTP_SERVER_ERROR_UPPER_BOUND = 600
MAINTENANCE_HTML_MARKERS = (
    "niedostępność serwisu",
    "niedostepnosc serwisu",
    "prace serwisowe",
    "przerwa techniczna",
)
ERROR_SIDES = frozenset({"local", "upstream", "contract", "ambiguous", "unknown"})
ERROR_CATEGORIES = frozenset(
    {
        "proxy_error",
        "egress_error",
        "upstream_unreachable",
        "upstream_maintenance",
        "upstream_http_5xx",
        "upstream_partial",
        "auth_error",
        "endpoint_not_found",
        "blocked_or_rate_limited",
        "unknown",
    }
)
WARSAW_TZ = ZoneInfo("Europe/Warsaw")
LOGGER = logging.getLogger(__name__)
DEFAULT_SPOOL_MAX_BYTES = 100 * 1024 * 1024
DEFAULT_PUBLIC_STATUS_GCS_PATH = "health/poller/public/live.json"
DEFAULT_LIVE_VEHICLES_GCS_PATH = "health/poller/public/vehicles.json.gz"
LIVE_VEHICLE_COLUMNS = ("mode", "line", "brigade", "vehicle", "lat", "lon", "time")
SPOOL_FILE_NAME = "buffers.json"
# Polls accepted since buffers.json was written, one JSON line each.
SPOOL_JOURNAL_NAME = "buffers.journal.jsonl"

SCHEMA = pa.schema(
    [
        pa.field("Lines", pa.string()),
        pa.field("Brigade", pa.string()),
        pa.field("Lat", pa.float64()),
        pa.field("Lon", pa.float64()),
        pa.field("Time", pa.timestamp("us", tz="UTC")),
        pa.field("VehicleNumber", pa.string()),
        pa.field("vehicle_type", pa.int64()),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)


@dataclass(frozen=True)
class VehicleType:
    """Warsaw ZTM API vehicle type identifier."""

    id: int
    name: str


VEHICLE_TYPES = (VehicleType(1, "bus"), VehicleType(2, "tram"))


@dataclass(frozen=True)
class Config:
    """Runtime poller settings from env and CLI."""

    api_token: str
    vehicle_types: tuple[VehicleType, ...]
    gcs_bucket: str
    gcs_prefix: str
    poll_interval_seconds: float
    api_timeout_seconds: float
    api_proxy: str | None
    max_ping_age_seconds: float
    future_ping_tolerance_seconds: float
    partial_flush_interval_seconds: float
    flush_lag_seconds: float
    heartbeat_gcs_path: str
    heartbeat_interval_seconds: float
    require_polish_egress: bool
    egress_check_url: str
    spool_dir: Path
    spool_max_bytes: int
    run_once: bool
    no_upload: bool
    health_gcs_prefix: str = DEFAULT_PREFIX
    health_max_bytes: int = DEFAULT_MAX_BYTES
    public_status_gcs_path: str = DEFAULT_PUBLIC_STATUS_GCS_PATH
    live_vehicles_gcs_path: str = DEFAULT_LIVE_VEHICLES_GCS_PATH
    legacy_api_key: str | None = None
    triangulation_failure_threshold: int = TRIANGULATION_FAILURE_THRESHOLD
    triangulation_cooldown_seconds: float = TRIANGULATION_COOLDOWN_SECONDS


@dataclass(frozen=True)
class _FailureObservation:
    """Sanitized Layer 1 failure signal with no raw URLs, headers, or response bodies."""

    kind: str
    status_code: int | None = None
    is_json: bool = False


@dataclass(frozen=True)
class _TriangulationProbe:
    """Cached outcome of a rate-limited Layer 2 egress and upstream-portal probe."""

    egress: str
    portal: str | None = None


@dataclass
class TriangulationState:
    """Rate-limit state shared across vehicle types for Layer 2 triangulation probes."""

    last_probe_monotonic: float | None = None
    last_probe: _TriangulationProbe | None = None


class _ObservedHTTPError(requests.HTTPError):
    """HTTPError carrying only a sanitized failure observation, never raw URLs or bodies."""

    def __init__(self, message: str, observation: _FailureObservation) -> None:
        super().__init__(message)
        self.failure_observation = observation


class _ObservedJSONDecodeError(json.JSONDecodeError):
    """JSONDecodeError carrying a sanitized failure observation from the HTTP response."""

    def __init__(self, exc: json.JSONDecodeError, observation: _FailureObservation) -> None:
        super().__init__(exc.msg, exc.doc, exc.pos)
        self.failure_observation = observation


@dataclass(frozen=True)
class UploadContext:
    """Upload dependencies for one vehicle type partition."""

    bucket: storage.Bucket
    config: Config
    vehicle_type_name: str


@dataclass(frozen=True)
class PollResult:
    """Outcome of one API poll attempt for heartbeat reporting."""

    vehicle_type_name: str
    attempted_at: datetime
    succeeded: bool
    accepted_rows: int = 0
    dropped_stale: int = 0
    dropped_future: int = 0
    error_type: str | None = None
    parsed_rows: int = 0
    accepted_vehicle_count: int = 0
    accepted_line_count: int = 0
    rows: tuple[GpsRow, ...] = ()
    error_side: str | None = None
    error_category: str | None = None
    failure_observation: _FailureObservation | None = None


@dataclass
class PollState:
    """Latest poll state retained in memory for heartbeat reporting."""

    vehicle_type_name: str
    last_attempt_at: datetime | None = None
    last_success_at: datetime | None = None
    last_accepted_rows: int = 0
    last_dropped_stale_rows: int = 0
    last_dropped_future_rows: int = 0
    consecutive_failures: int = 0
    last_error_type: str | None = None
    last_error_side: str | None = None
    last_error_category: str | None = None
    last_failure_observation: _FailureObservation | None = field(default=None, repr=False)
    last_parsed_rows: int = 0
    last_accepted_vehicle_count: int = 0
    last_accepted_line_count: int = 0
    # Fresh rows of the last successful poll, published as live positions.
    last_rows: tuple[GpsRow, ...] = field(default=(), repr=False)


class GpsRow(TypedDict):
    """Parsed GPS row matching the raw Parquet schema before file-level ingestion fields."""

    Lines: str
    Brigade: str
    Lat: float
    Lon: float
    Time: datetime
    VehicleNumber: str
    vehicle_type: int


@dataclass
class RuntimeState:
    """Mutable state shared across poll loop iterations."""

    session: requests.Session
    bucket: storage.Bucket | None
    config: Config
    buffers: dict[str, dict[datetime, list[GpsRow]]]
    poll_states: dict[str, PollState]
    stop_requested: Callable[[], bool]
    last_partial_flush: float = 0.0
    last_heartbeat: float = 0.0
    health: HealthCounters | None = None
    triangulation: TriangulationState = field(default_factory=TriangulationState)


def main() -> int:
    """Run until signaled unless --once is set."""
    _configure_logging()
    config = _load_config(_parse_args())
    stop_requested = _build_signal_handler()

    vehicle_type_names = ",".join(vehicle_type.name for vehicle_type in config.vehicle_types)
    LOGGER.info(
        "starting GPS poller vehicle_types=%s run_once=%s no_upload=%s",
        vehicle_type_names,
        config.run_once,
        config.no_upload,
    )

    session = requests.Session()
    if config.require_polish_egress:
        _assert_polish_egress(session, config)

    bucket = None if config.no_upload else storage.Client().bucket(config.gcs_bucket)
    buffers = _empty_buffers(config) if config.no_upload else _load_spool(config)
    if not config.no_upload:
        _prepare_spool(config)
    poll_states = {vehicle_type.name: PollState(vehicle_type.name) for vehicle_type in config.vehicle_types}
    runtime = RuntimeState(
        session=session,
        bucket=cast("storage.Bucket | None", bucket),
        config=config,
        buffers=buffers,
        poll_states=poll_states,
        stop_requested=stop_requested,
        last_heartbeat=-config.heartbeat_interval_seconds,
        health=None
        if config.no_upload
        else HealthCounters(config.spool_dir, config.poll_interval_seconds, config.health_max_bytes),
    )

    try:
        if runtime.health is not None:
            # Drain prior closed hours at startup; failures remain pending without blocking polls.
            runtime.health.upload(cast("storage.Bucket", bucket), config.health_gcs_prefix, datetime.now(UTC))
        _run_poll_loop(runtime)
    except Exception:
        if not config.no_upload:
            try:
                _flush_health_shutdown(runtime)
            finally:
                _flush_shutdown(cast("storage.Bucket", bucket), config, buffers)
        raise

    if not config.no_upload:
        try:
            health_succeeded = _flush_health_shutdown(runtime)
        finally:
            gps_succeeded = _flush_shutdown(cast("storage.Bucket", bucket), config, buffers)
        if not health_succeeded or not gps_succeeded:
            return 1
    LOGGER.info("poller stopped")
    return 0


def _configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stdout,
    )


def _parse_args() -> Namespace:
    parser = ArgumentParser(description="Poll Warsaw ZTM GPS data and write hourly Parquet files to GCS.")
    parser.add_argument("--once", action="store_true", help="poll once and exit")
    parser.add_argument("--no-upload", action="store_true", help="do not initialize GCS or upload files")
    return parser.parse_args()


def _load_config(args: Namespace) -> Config:
    api_token = os.environ.get("ZTM_API_TOKEN", os.environ.get("WARSAW_API_TOKEN", "")).strip()
    if not api_token:
        raise RuntimeError("ZTM_API_TOKEN is required")

    poll_interval_seconds = _positive_float_env("POLL_INTERVAL_SECONDS", "10")
    api_timeout_seconds = _positive_float_env("API_TIMEOUT_SECONDS", "5")
    max_ping_age_seconds = _positive_float_env("MAX_PING_AGE_SECONDS", "300")
    future_ping_tolerance_seconds = _positive_float_env("FUTURE_PING_TOLERANCE_SECONDS", "60")
    partial_flush_interval_seconds = _positive_float_env("PARTIAL_FLUSH_INTERVAL_SECONDS", "900")
    flush_lag_seconds = _positive_float_env("FLUSH_LAG_SECONDS", str(max_ping_age_seconds))
    heartbeat_interval_seconds = _positive_float_env("POLLER_HEARTBEAT_INTERVAL_SECONDS", "60")
    api_proxy = os.getenv("ZTM_API_PROXY", "").strip() or None
    legacy_api_key = os.getenv("ZTM_LEGACY_API_KEY", "").strip() or None
    heartbeat_gcs_path = os.getenv("POLLER_HEARTBEAT_GCS_PATH", "health/poller/latest.json").strip("/")
    public_status_gcs_path = os.getenv("POLLER_PUBLIC_STATUS_GCS_PATH", DEFAULT_PUBLIC_STATUS_GCS_PATH).strip("/")
    live_vehicles_gcs_path = os.getenv("POLLER_LIVE_VEHICLES_GCS_PATH", DEFAULT_LIVE_VEHICLES_GCS_PATH).strip("/")
    require_polish_egress = _bool_env("POLLER_REQUIRE_POLISH_EGRESS", default=False)
    egress_check_url = os.getenv("POLLER_EGRESS_CHECK_URL", "https://ipinfo.io/json").strip()
    spool_dir = Path(os.getenv("POLLER_SPOOL_DIR", "/var/lib/ztm-poller-spool")).expanduser()
    spool_max_bytes = _positive_int_env("POLLER_SPOOL_MAX_BYTES", str(DEFAULT_SPOOL_MAX_BYTES))
    health_gcs_prefix = os.getenv("POLLER_HEALTH_GCS_PREFIX", DEFAULT_PREFIX).strip("/")
    if not health_gcs_prefix:
        raise RuntimeError("POLLER_HEALTH_GCS_PREFIX must not be empty")
    health_max_bytes = _positive_int_env("POLLER_HEALTH_MAX_BYTES", str(DEFAULT_MAX_BYTES))
    if require_polish_egress and not api_proxy:
        raise RuntimeError("POLLER_REQUIRE_POLISH_EGRESS requires ZTM_API_PROXY")
    if require_polish_egress:
        egress_check_url = _validate_egress_check_url(egress_check_url)

    return Config(
        api_token=api_token,
        vehicle_types=VEHICLE_TYPES,
        gcs_bucket=os.getenv("GCS_BUCKET", "ztm-analytics-bucket"),
        gcs_prefix=os.getenv("GCS_PREFIX", "raw/gps").strip("/"),
        poll_interval_seconds=poll_interval_seconds,
        api_timeout_seconds=api_timeout_seconds,
        api_proxy=api_proxy,
        max_ping_age_seconds=max_ping_age_seconds,
        future_ping_tolerance_seconds=future_ping_tolerance_seconds,
        partial_flush_interval_seconds=partial_flush_interval_seconds,
        flush_lag_seconds=flush_lag_seconds,
        heartbeat_gcs_path=heartbeat_gcs_path,
        heartbeat_interval_seconds=heartbeat_interval_seconds,
        require_polish_egress=require_polish_egress,
        egress_check_url=egress_check_url,
        spool_dir=spool_dir,
        spool_max_bytes=spool_max_bytes,
        run_once=args.once,
        no_upload=args.no_upload,
        health_gcs_prefix=health_gcs_prefix,
        health_max_bytes=health_max_bytes,
        public_status_gcs_path=public_status_gcs_path,
        live_vehicles_gcs_path=live_vehicles_gcs_path,
        legacy_api_key=legacy_api_key,
    )


def _positive_float_env(name: str, default: str) -> float:
    try:
        value = float(os.getenv(name, default))
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a positive number") from exc

    if not math.isfinite(value) or value <= 0:
        raise RuntimeError(f"{name} must be a positive number")
    return value


def _positive_int_env(name: str, default: str) -> int:
    try:
        value = int(os.getenv(name, default))
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a positive integer") from exc

    if value <= 0:
        raise RuntimeError(f"{name} must be a positive integer")
    return value


def _bool_env(name: str, *, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise RuntimeError(f"{name} must be a boolean")


def _validate_egress_check_url(value: str) -> str:
    parsed = urlsplit(value)
    if parsed.scheme != "https" or not parsed.hostname:
        raise RuntimeError("POLLER_EGRESS_CHECK_URL must be an HTTPS URL with a hostname")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise RuntimeError("POLLER_EGRESS_CHECK_URL must not contain credentials, query, or fragment")
    return value


def _build_signal_handler() -> Callable[[], bool]:
    stopped = False

    def request_stop(_signum: int, _frame: object) -> None:
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    return lambda: stopped


def _poll_vehicle_type(
    session: requests.Session,
    config: Config,
    vehicle_type: VehicleType,
    buffers: dict[datetime, list[GpsRow]],
) -> PollResult:
    attempted_at = datetime.now(UTC)
    try:
        rows = _poll_api(session, config, vehicle_type)
        parsed_rows = len(rows)
        rows, dropped_stale, dropped_future = _filter_fresh_rows(rows, attempted_at, config)
        for row in rows:
            buffers[_hour_key(row["Time"].astimezone(WARSAW_TZ))].append(row)
        LOGGER.info(
            "poll succeeded vehicle_type=%s accepted_rows=%d dropped_stale=%d dropped_future=%d",
            vehicle_type.name,
            len(rows),
            dropped_stale,
            dropped_future,
        )
        return PollResult(
            vehicle_type_name=vehicle_type.name,
            attempted_at=attempted_at,
            succeeded=True,
            accepted_rows=len(rows),
            dropped_stale=dropped_stale,
            dropped_future=dropped_future,
            parsed_rows=parsed_rows,
            accepted_vehicle_count=len({row["VehicleNumber"] for row in rows}),
            accepted_line_count=len({row["Lines"] for row in rows}),
            rows=tuple(rows),
        )
    except json.JSONDecodeError as exc:
        LOGGER.exception("API returned malformed JSON vehicle_type=%s", vehicle_type.name)
        return _failed_poll_result(vehicle_type.name, attempted_at, "malformed_json", exc, config.api_proxy)
    except requests.RequestException as exc:
        LOGGER.exception("API request failed vehicle_type=%s", vehicle_type.name)
        return _failed_poll_result(vehicle_type.name, attempted_at, "request_error", exc, config.api_proxy)
    except (TypeError, ValueError) as exc:
        LOGGER.exception("API returned invalid payload vehicle_type=%s", vehicle_type.name)
        return _failed_poll_result(vehicle_type.name, attempted_at, "invalid_payload", exc, config.api_proxy)


def _poll_vehicle_types(
    session: requests.Session,
    config: Config,
    buffers: dict[str, dict[datetime, list[GpsRow]]],
    poll_states: dict[str, PollState],
    health: HealthCounters | None = None,
) -> int:
    accepted_rows = 0
    for vehicle_type in config.vehicle_types:
        if health is not None:
            health.check_capacity()
        result = _poll_vehicle_type(session, config, vehicle_type, buffers[vehicle_type.name])
        _update_poll_state(poll_states[vehicle_type.name], result)
        if health is not None:
            health.record(result)
        accepted_rows += result.accepted_rows
        if result.accepted_rows and not config.no_upload:
            _append_spool(config, vehicle_type.name, result.rows)
    return accepted_rows


def _run_poll_loop(runtime: RuntimeState) -> None:
    config = runtime.config
    while not runtime.stop_requested():
        loop_started = time.monotonic()
        _poll_vehicle_types(runtime.session, config, runtime.buffers, runtime.poll_states, runtime.health)
        _maybe_triangulate(runtime.session, config, runtime.poll_states, runtime.triangulation)
        if config.no_upload:
            buffered_rows = sum(
                len(rows) for vehicle_buffers in runtime.buffers.values() for rows in vehicle_buffers.values()
            )
            LOGGER.info("upload disabled buffered_rows=%d", buffered_rows)
        else:
            _handle_uploads(runtime, loop_started)

        if config.run_once:
            return
        _sleep_remaining(config.poll_interval_seconds, loop_started, runtime.stop_requested)


def _handle_uploads(runtime: RuntimeState, loop_started: float) -> None:
    config = runtime.config
    bucket = cast("storage.Bucket", runtime.bucket)
    _write_live_vehicles(bucket, config, runtime.poll_states, datetime.now(UTC))
    now = datetime.now(WARSAW_TZ)
    if loop_started - runtime.last_partial_flush >= config.partial_flush_interval_seconds:
        flush_before = now - timedelta(seconds=config.flush_lag_seconds)
        rows_before = _buffered_rows(runtime.buffers)
        flush_succeeded = _flush_vehicle_buffers(bucket, config, runtime.buffers, flush_before=flush_before)
        # A failed flush is retried every poll; rewriting an unchanged spool each time would be wasted writes.
        if _buffered_rows(runtime.buffers) != rows_before:
            _save_spool(config, runtime.buffers)
        if flush_succeeded:
            runtime.last_partial_flush = loop_started
    if loop_started - runtime.last_heartbeat >= config.heartbeat_interval_seconds:
        if runtime.health is not None:
            runtime.health.upload(bucket, config.health_gcs_prefix, datetime.now(UTC))
        _write_heartbeat(
            bucket,
            config,
            runtime.poll_states,
            runtime.health.collection_started_at if runtime.health is not None else None,
        )
        # Retry on heartbeat ticks, not every poll when the heartbeat upload fails.
        runtime.last_heartbeat = loop_started


def _flush_health_shutdown(runtime: RuntimeState) -> bool:
    if runtime.health is None:
        return True
    succeeded = runtime.health.upload(
        cast("storage.Bucket", runtime.bucket),
        runtime.config.health_gcs_prefix,
        datetime.now(UTC),
        include_partial=True,
    )
    runtime.health.save()
    if not succeeded:
        LOGGER.error("poller stopped with pending health uploads; checkpoint retained")
    return succeeded


def _update_poll_state(state: PollState, result: PollResult) -> None:
    state.last_attempt_at = result.attempted_at
    if result.succeeded:
        state.last_success_at = result.attempted_at
        state.last_accepted_rows = result.accepted_rows
        state.last_dropped_stale_rows = result.dropped_stale
        state.last_dropped_future_rows = result.dropped_future
        state.last_parsed_rows = result.parsed_rows
        state.last_accepted_vehicle_count = result.accepted_vehicle_count
        state.last_accepted_line_count = result.accepted_line_count
        state.last_rows = result.rows
        state.consecutive_failures = 0
        state.last_error_type = None
        state.last_error_side = None
        state.last_error_category = None
        state.last_failure_observation = None
        return
    state.consecutive_failures += 1
    state.last_error_type = result.error_type
    state.last_error_side = _sanitize_error_side(result.error_side)
    state.last_error_category = _sanitize_error_category(result.error_category)
    state.last_failure_observation = result.failure_observation


def _api_proxies(config: Config) -> dict[str, str] | None:
    return {"http": config.api_proxy, "https": config.api_proxy} if config.api_proxy else None


def _extract_egress_country(payload: object) -> str | None:
    match payload:
        case {"country": str(country_value)}:
            return country_value.strip().upper()
        case _:
            return None


def _assert_polish_egress(session: requests.Session, config: Config) -> None:
    proxies = _api_proxies(config)
    try:
        response = session.get(config.egress_check_url, timeout=config.api_timeout_seconds, proxies=proxies)
        response.raise_for_status()
        payload: object = response.json()
    except (requests.RequestException, json.JSONDecodeError) as exc:
        raise RuntimeError("failed to verify Polish egress before polling") from exc

    country = _extract_egress_country(payload)
    if country is None:
        raise RuntimeError("egress check returned invalid payload")
    if country != "PL":
        raise RuntimeError(f"poller egress country is {country or 'unknown'}, expected PL")

    LOGGER.info("verified Polish egress hostname=%s country=%s", urlsplit(config.egress_check_url).hostname, country)


def _sanitize_error_side(value: str | None) -> str:
    return value if value in ERROR_SIDES else "unknown"


def _sanitize_error_category(value: str | None) -> str:
    return value if value in ERROR_CATEGORIES else "unknown"


def _failed_poll_result(
    vehicle_type_name: str,
    attempted_at: datetime,
    error_type: str,
    exc: BaseException,
    api_proxy: str | None,
) -> PollResult:
    observation = _observe_exception(exc, error_type, api_proxy)
    side, category = _classify_failure(observation, probe=None)
    return PollResult(
        vehicle_type_name=vehicle_type_name,
        attempted_at=attempted_at,
        succeeded=False,
        error_type=error_type,
        error_side=side,
        error_category=category,
        failure_observation=observation,
    )


def _iter_exception_chain(exc: BaseException) -> list[BaseException]:
    found: list[BaseException] = []
    stack: list[BaseException] = [exc]
    visited: set[int] = set()
    while stack:
        current = stack.pop()
        if id(current) in visited:
            continue
        visited.add(id(current))
        found.append(current)
        stack.extend(
            linked
            for linked in (current.__cause__, current.__context__, getattr(current, "reason", None), *current.args)
            if isinstance(linked, BaseException)
        )
    return found


def _proxy_target_markers(api_proxy: str | None) -> tuple[str, ...]:
    markers = [DEFAULT_LOCAL_PROXY_ADDR]
    if api_proxy:
        parsed = urlsplit(api_proxy)
        if parsed.hostname and parsed.port:
            markers.append(f"{parsed.hostname}:{parsed.port}")
            markers.append(f"'{parsed.hostname}', {parsed.port}")
    return tuple(dict.fromkeys(markers))


def _is_proxy_error(exc: BaseException, api_proxy: str | None) -> bool:
    chain = _iter_exception_chain(exc)
    for err in chain:
        if isinstance(err, requests.exceptions.ProxyError):
            return True
        name = type(err).__name__.lower()
        if ("proxy" in name and "error" in name) or "socks" in name:
            return True
    if not isinstance(exc, requests.ConnectionError):
        return False
    markers = _proxy_target_markers(api_proxy)
    return any(marker in str(err) for err in chain for marker in markers)


def _response_content_type(response: object) -> str:
    headers = getattr(response, "headers", None)
    if headers is None or not hasattr(headers, "get"):
        return ""
    value = headers.get("Content-Type") or headers.get("content-type") or ""
    return str(value).lower()


def _response_text_snippet(response: object) -> str:
    text = getattr(response, "text", None)
    if isinstance(text, str):
        return text[:FAILURE_BODY_INSPECT_BYTES]
    content = getattr(response, "content", None)
    if isinstance(content, (bytes, bytearray)):
        return bytes(content[:FAILURE_BODY_INSPECT_BYTES]).decode("utf-8", errors="replace")
    return ""


def _is_maintenance_html(response: object) -> bool:
    snippet = _response_text_snippet(response).lower()
    if not snippet:
        return False
    content_type = _response_content_type(response)
    looks_html = "html" in content_type or any(tag in snippet for tag in ("<!doctype", "<html", "<title"))
    return looks_html and any(marker in snippet for marker in MAINTENANCE_HTML_MARKERS)


def _is_json_response(response: object) -> bool:
    if "json" in _response_content_type(response):
        return True
    snippet = _response_text_snippet(response).strip()
    if not snippet or snippet[0] not in "{[":
        return False
    try:
        json.loads(snippet)
    except json.JSONDecodeError:
        return False
    return True


def _response_status_code(response: object) -> int | None:
    status_code = getattr(response, "status_code", None)
    return status_code if isinstance(status_code, int) and not isinstance(status_code, bool) else None


def _observe_http_response(response: object) -> _FailureObservation:
    status_code = _response_status_code(response)
    if _is_maintenance_html(response):
        return _FailureObservation(kind="maintenance_html", status_code=status_code)
    if status_code is not None:
        return _FailureObservation(kind="http_error", status_code=status_code, is_json=_is_json_response(response))
    return _FailureObservation(kind="unknown")


def _observe_non_json_response(response: object) -> _FailureObservation | None:
    if _is_maintenance_html(response):
        return _FailureObservation(kind="maintenance_html", status_code=_response_status_code(response))
    return None


def _observe_exception(exc: BaseException, error_type: str, api_proxy: str | None) -> _FailureObservation:
    attached = getattr(exc, "failure_observation", None)
    if isinstance(attached, _FailureObservation):
        return attached
    if _is_proxy_error(exc, api_proxy):
        return _FailureObservation(kind="proxy_error")
    if isinstance(exc, requests.HTTPError):
        response = getattr(exc, "response", None)
        return _observe_http_response(response) if response is not None else _FailureObservation(kind="unknown")
    if isinstance(exc, requests.RequestException):
        return _FailureObservation(kind="network_error")
    kind = error_type if error_type in {"malformed_json", "invalid_payload"} else "unknown"
    return _FailureObservation(kind=kind)


def _is_http_5xx(status_code: int | None) -> bool:
    return status_code is not None and HTTPStatus.INTERNAL_SERVER_ERROR <= status_code < HTTP_SERVER_ERROR_UPPER_BOUND


def _needs_triangulation(observation: _FailureObservation | None) -> bool:
    if observation is None:
        return True
    if observation.kind in {"proxy_error", "maintenance_html"}:
        return False
    return not (observation.kind == "http_error" and _is_http_5xx(observation.status_code))


def _classify_from_probe(probe: _TriangulationProbe) -> tuple[str, str] | None:
    if probe.egress == "proxy_error" or probe.portal == "proxy_error":
        return "local", "proxy_error"
    if probe.egress == "egress_error":
        return "local", "egress_error"
    if probe.portal == "maintenance":
        return "upstream", "upstream_maintenance"
    if probe.portal == "http_5xx":
        return "upstream", "upstream_http_5xx"
    return None


def _classify_http_status(observation: _FailureObservation, probe: _TriangulationProbe | None) -> tuple[str, str]:
    portal = probe.portal if probe is not None else None
    if observation.status_code == HTTPStatus.UNAUTHORIZED:
        return ("upstream", "upstream_unreachable") if portal == "unreachable" else ("local", "auth_error")
    if observation.status_code in {HTTPStatus.FORBIDDEN, HTTPStatus.TOO_MANY_REQUESTS}:
        return (
            ("upstream", "upstream_unreachable")
            if portal == "unreachable"
            else ("ambiguous", "blocked_or_rate_limited")
        )
    if observation.status_code == HTTPStatus.NOT_FOUND:
        if observation.is_json or portal == "ok":
            return "contract", "endpoint_not_found"
        if portal == "unreachable":
            return "upstream", "upstream_unreachable"
    return "unknown", "unknown"


def _classify_direct_observation(observation: _FailureObservation | None) -> tuple[str, str] | None:
    if observation is None:
        return None
    if observation.kind == "proxy_error":
        return "local", "proxy_error"
    if observation.kind == "maintenance_html":
        return "upstream", "upstream_maintenance"
    if observation.kind == "http_error" and _is_http_5xx(observation.status_code):
        return "upstream", "upstream_http_5xx"
    return None


def _classify_failure(
    observation: _FailureObservation | None,
    probe: _TriangulationProbe | None,
) -> tuple[str, str]:
    if (direct := _classify_direct_observation(observation)) is not None:
        return direct
    if probe is not None and (probe_result := _classify_from_probe(probe)) is not None:
        return probe_result
    if observation is not None and observation.kind == "http_error":
        return _classify_http_status(observation, probe)
    portal_unreachable = probe is not None and probe.portal == "unreachable"
    if observation is not None and observation.kind == "network_error":
        return (
            ("upstream", "upstream_unreachable")
            if (probe is not None and (probe.egress == "ok_pl" or portal_unreachable))
            else ("unknown", "unknown")
        )
    return ("upstream", "upstream_unreachable") if portal_unreachable else ("unknown", "unknown")


def _probe_egress(session: requests.Session, config: Config, proxies: dict[str, str] | None) -> str:
    try:
        egress_url = _validate_egress_check_url(config.egress_check_url)
    except RuntimeError:
        return "skipped"
    try:
        response = session.get(egress_url, timeout=config.api_timeout_seconds, proxies=proxies)
        response.raise_for_status()
        payload: object = response.json()
    except requests.RequestException as exc:
        return "proxy_error" if _is_proxy_error(exc, config.api_proxy) else "egress_error"
    except json.JSONDecodeError:
        return "egress_error"
    return "ok_pl" if _extract_egress_country(payload) == "PL" else "egress_error"


def _probe_upstream_portal(session: requests.Session, config: Config, proxies: dict[str, str] | None) -> str:
    try:
        response = session.get(UPSTREAM_PORTAL_URL, timeout=config.api_timeout_seconds, proxies=proxies)
    except requests.RequestException as exc:
        return "proxy_error" if _is_proxy_error(exc, config.api_proxy) else "unreachable"
    if _is_maintenance_html(response):
        return "maintenance"
    status_code = _response_status_code(response)
    if _is_http_5xx(status_code):
        return "http_5xx"
    if status_code is not None and HTTPStatus.OK <= status_code < HTTPStatus.BAD_REQUEST:
        return "ok"
    return "other"


def _run_triangulation_probe(session: requests.Session, config: Config) -> _TriangulationProbe:
    proxies = _api_proxies(config)
    egress = _probe_egress(session, config, proxies)
    if egress in {"proxy_error", "egress_error"}:
        LOGGER.warning("triangulation probe finished egress=%s portal=skipped", egress)
        return _TriangulationProbe(egress=egress)
    portal = _probe_upstream_portal(session, config, proxies)
    LOGGER.warning("triangulation probe finished egress=%s portal=%s", egress, portal)
    return _TriangulationProbe(egress=egress, portal=portal)


def _has_healthy_mode(poll_states: dict[str, PollState], *, exclude: str | None = None) -> bool:
    return any(
        state.vehicle_type_name != exclude and state.last_success_at is not None and state.consecutive_failures == 0
        for state in poll_states.values()
    )


def _maybe_triangulate(
    session: requests.Session,
    config: Config,
    poll_states: dict[str, PollState],
    triangulation: TriangulationState,
) -> None:
    failing = [state for state in poll_states.values() if state.consecutive_failures > 0]
    if not failing:
        triangulation.last_probe = None
        return
    if _has_healthy_mode(poll_states):
        return
    if max(state.consecutive_failures for state in failing) < config.triangulation_failure_threshold:
        return
    if not any(_needs_triangulation(state.last_failure_observation) for state in failing):
        return

    now = time.monotonic()
    cooldown_elapsed = (
        triangulation.last_probe_monotonic is None
        or now - triangulation.last_probe_monotonic >= config.triangulation_cooldown_seconds
    )
    if cooldown_elapsed:
        triangulation.last_probe = _run_triangulation_probe(session, config)
        triangulation.last_probe_monotonic = now

    if triangulation.last_probe is not None:
        for state in failing:
            side, category = _classify_failure(state.last_failure_observation, triangulation.last_probe)
            state.last_error_side = side
            state.last_error_category = category


def _mode_error_attribution(state: PollState, poll_states: dict[str, PollState]) -> tuple[str | None, str | None]:
    if state.consecutive_failures <= 0:
        return None, None
    side = _sanitize_error_side(state.last_error_side)
    category = _sanitize_error_category(state.last_error_category)
    if _has_healthy_mode(poll_states, exclude=state.vehicle_type_name) and category not in {
        "proxy_error",
        "upstream_maintenance",
    }:
        return "upstream", "upstream_partial"
    return side, category


def _redact_legacy_request_error(exc: requests.RequestException, api_proxy: str | None) -> requests.RequestException:
    message = f"legacy API {type(exc).__name__} for url: {LEGACY_API_URL}"
    if _is_proxy_error(exc, api_proxy):
        return requests.exceptions.ProxyError(message)
    if isinstance(exc, requests.Timeout):
        return requests.Timeout(message)
    if isinstance(exc, requests.ConnectionError):
        return requests.ConnectionError(message)
    return requests.RequestException(message)


def _poll_api(session: requests.Session, config: Config, vehicle_type: VehicleType) -> list[GpsRow]:
    proxies = _api_proxies(config)
    try:
        payload = _fetch_primary_payload(session, config, vehicle_type, proxies)
        return _parse_payload(payload, vehicle_type)
    except (requests.RequestException, json.JSONDecodeError, TypeError, ValueError) as primary_exc:
        if not config.legacy_api_key:
            raise
        LOGGER.warning(
            "primary API failed vehicle_type=%s error=%s; falling back to legacy API",
            vehicle_type.name,
            type(primary_exc).__name__,
        )
        payload = _fetch_legacy_payload(session, config, vehicle_type, proxies)
        return _parse_payload(payload, vehicle_type)


def _fetch_primary_payload(
    session: requests.Session,
    config: Config,
    vehicle_type: VehicleType,
    proxies: dict[str, str] | None,
) -> object:
    response = session.post(
        API_URL,
        headers={"Authorization": config.api_token},
        json={"type": vehicle_type.id},
        timeout=config.api_timeout_seconds,
        proxies=proxies,
    )
    response.raise_for_status()
    try:
        return response.json()
    except json.JSONDecodeError as exc:
        observation = _observe_non_json_response(response)
        if observation is not None:
            raise _ObservedJSONDecodeError(exc, observation) from exc
        raise


def _fetch_legacy_payload(
    session: requests.Session,
    config: Config,
    vehicle_type: VehicleType,
    proxies: dict[str, str] | None,
) -> object:
    try:
        response = session.get(
            LEGACY_API_URL,
            params={
                "resource_id": LEGACY_API_RESOURCE_ID,
                "apikey": config.legacy_api_key,
                "type": vehicle_type.id,
            },
            timeout=config.api_timeout_seconds,
            proxies=proxies,
        )
    except requests.RequestException as exc:
        # Omit query parameters so the legacy apikey never reaches exception messages or logs.
        raise _redact_legacy_request_error(exc, config.api_proxy) from None
    if response.status_code >= HTTPStatus.BAD_REQUEST:
        observation = _observe_http_response(response)
        raise _ObservedHTTPError(f"{response.status_code} {response.reason} for url: {LEGACY_API_URL}", observation)
    try:
        return response.json()
    except json.JSONDecodeError as exc:
        observation = _observe_non_json_response(response)
        if observation is not None:
            raise _ObservedJSONDecodeError(exc, observation) from None
        raise


def _parse_payload(payload: object, vehicle_type: VehicleType) -> list[GpsRow]:
    records = _extract_records(payload)
    if not records:
        LOGGER.warning("API returned no records vehicle_type=%s", vehicle_type.name)
        return []

    received_at = datetime.now(UTC)
    parsed_rows = []
    for record in records:
        row = _parse_record(record, vehicle_type.id, received_at)
        if row is not None:
            parsed_rows.append(row)
    return parsed_rows


def _empty_buffers(config: Config) -> dict[str, dict[datetime, list[GpsRow]]]:
    return {vehicle_type.name: defaultdict(list) for vehicle_type in config.vehicle_types}


def _buffered_rows(buffers: dict[str, dict[datetime, list[GpsRow]]]) -> int:
    return sum(len(rows) for vehicle_buffers in buffers.values() for rows in vehicle_buffers.values())


def _spool_path(config: Config) -> Path:
    return config.spool_dir / SPOOL_FILE_NAME


def _journal_path(config: Config) -> Path:
    return config.spool_dir / SPOOL_JOURNAL_NAME


def _spool_bytes(config: Config) -> int:
    return sum(path.stat().st_size for path in (_spool_path(config), _journal_path(config)) if path.exists())


def _prepare_spool(config: Config) -> None:
    config.spool_dir.mkdir(parents=True, exist_ok=True)
    if not os.access(config.spool_dir, os.W_OK):
        raise RuntimeError(f"poller spool directory is not writable path={config.spool_dir}")


def _spool_hour(value: str) -> datetime:
    hour = datetime.fromisoformat(value)
    if hour.utcoffset() is None or any((hour.minute, hour.second, hour.microsecond)):
        raise ValueError("poller spool hour must be an aware whole hour")
    return hour


def _spool_rows(payload: object) -> list[GpsRow]:
    if not isinstance(payload, list):
        raise TypeError("poller spool hour payload must be a list")
    return [_gps_row_from_spool(row_payload) for row_payload in payload]


def _spool_vehicle_payload(payload: dict[str, object]) -> dict[str, object]:
    vehicle_payload = payload.get("vehicle_types")
    if not isinstance(vehicle_payload, dict):
        raise TypeError("poller spool vehicle_types must be an object")
    return cast("dict[str, object]", vehicle_payload)


def _restore_spool_buffers(
    config: Config,
    buffers: dict[str, dict[datetime, list[GpsRow]]],
    vehicle_payload: dict[str, object],
) -> int:
    vehicle_names = {vehicle_type.name for vehicle_type in config.vehicle_types}
    restored_rows = 0
    for vehicle_type_name, hour_payload in vehicle_payload.items():
        if vehicle_type_name not in vehicle_names:
            continue
        if not isinstance(hour_payload, dict):
            raise TypeError("poller spool vehicle payload must be an object")
        for hour_value, rows_payload in cast("dict[str, object]", hour_payload).items():
            hour = _spool_hour(hour_value)
            rows = _spool_rows(rows_payload)
            buffers[vehicle_type_name][hour].extend(rows)
            restored_rows += len(rows)
    return restored_rows


def _load_spool(config: Config) -> dict[str, dict[datetime, list[GpsRow]]]:
    buffers = _empty_buffers(config)
    spool_path, journal_path = _spool_path(config), _journal_path(config)
    if _spool_bytes(config) > config.spool_max_bytes:
        raise RuntimeError(f"poller spool exceeds POLLER_SPOOL_MAX_BYTES path={spool_path}")

    restored_rows = 0
    if spool_path.exists():
        restored_rows += _load_snapshot(config, buffers, spool_path)
    if journal_path.exists():
        restored_rows += _load_journal(config, buffers, journal_path)
        # Start from an empty journal: appending after a torn last line would corrupt the next one.
        _save_spool(config, buffers)
    if restored_rows:
        LOGGER.info("loaded poller spool path=%s rows=%d", spool_path, restored_rows)
    return buffers


def _load_snapshot(config: Config, buffers: dict[str, dict[datetime, list[GpsRow]]], spool_path: Path) -> int:
    try:
        payload = json.loads(spool_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"poller spool is unreadable path={spool_path}") from exc
    if not isinstance(payload, dict) or payload.get("version") != 1:
        raise RuntimeError("poller spool has unsupported format")
    try:
        vehicle_payload = _spool_vehicle_payload(cast("dict[str, object]", payload))
        return _restore_spool_buffers(config, buffers, vehicle_payload)
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("poller spool has invalid contents") from exc


def _load_journal(config: Config, buffers: dict[str, dict[datetime, list[GpsRow]]], journal_path: Path) -> int:
    vehicle_names = {vehicle_type.name for vehicle_type in config.vehicle_types}
    restored_rows = 0
    try:
        *lines, torn_line = journal_path.read_bytes().split(b"\n")
        for line in lines:
            entry = json.loads(line)
            rows = _spool_rows(entry["rows"])
            if entry["vehicle_type"] not in vehicle_names:
                continue
            for row in rows:
                buffers[entry["vehicle_type"]][_hour_key(row["Time"])].append(row)
            restored_rows += len(rows)
    except OSError as exc:
        raise RuntimeError(f"poller spool is unreadable path={journal_path}") from exc
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError(f"poller spool has invalid contents path={journal_path}") from exc
    if torn_line:
        # Every append ends with a newline, so this poll's write was cut short by a crash.
        LOGGER.warning("dropped incomplete last poll from spool path=%s bytes=%d", journal_path, len(torn_line))
    return restored_rows


def _append_spool(config: Config, vehicle_type_name: str, rows: tuple[GpsRow, ...]) -> None:
    """Persist one poll's accepted rows without rewriting what is already spooled."""
    entry = {"vehicle_type": vehicle_type_name, "rows": [_gps_row_to_spool(row) for row in rows]}
    data = json.dumps(entry, separators=(",", ":"), sort_keys=True).encode() + b"\n"
    if _spool_bytes(config) + len(data) > config.spool_max_bytes:
        raise RuntimeError("poller spool exceeds POLLER_SPOOL_MAX_BYTES")

    config.spool_dir.mkdir(parents=True, exist_ok=True)
    journal_path = _journal_path(config)
    with journal_path.open("ab") as stream:
        stream.write(data)
    LOGGER.info("appended poller spool path=%s rows=%d bytes=%d", journal_path, len(rows), len(data))


def _save_spool(config: Config, buffers: dict[str, dict[datetime, list[GpsRow]]]) -> None:
    """Replace the spool with exactly the buffered rows and drop the journal they include."""
    spool_path, journal_path = _spool_path(config), _journal_path(config)
    buffered_rows = _buffered_rows(buffers)
    if buffered_rows == 0:
        if spool_path.exists() or journal_path.exists():
            spool_path.unlink(missing_ok=True)
            journal_path.unlink(missing_ok=True)
            LOGGER.info("removed empty poller spool path=%s", spool_path)
        return

    payload = {
        "version": 1,
        "vehicle_types": {
            vehicle_type_name: {
                hour.isoformat(): [_gps_row_to_spool(row) for row in rows]
                for hour, rows in sorted(vehicle_buffers.items())
                if rows
            }
            for vehicle_type_name, vehicle_buffers in sorted(buffers.items())
        },
    }
    data = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    if len(data) > config.spool_max_bytes:
        raise RuntimeError("poller spool snapshot exceeds POLLER_SPOOL_MAX_BYTES")

    config.spool_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = spool_path.with_suffix(".tmp")
    tmp_path.write_bytes(data)
    tmp_path.replace(spool_path)
    # A crash before this unlink restores the journal rows twice; downstream deduplicates pings, so that is
    # harmless, while the opposite order could lose rows.
    journal_path.unlink(missing_ok=True)
    LOGGER.info("saved poller spool path=%s rows=%d bytes=%d", spool_path, buffered_rows, len(data))


def _flush_shutdown(bucket: storage.Bucket, config: Config, buffers: dict[str, dict[datetime, list[GpsRow]]]) -> bool:
    if not _flush_vehicle_buffers(bucket, config, buffers, flush_all=True):
        _save_spool(config, buffers)
        LOGGER.error("poller stopped with buffered rows after failed shutdown flush")
        return False
    _save_spool(config, buffers)
    return True


def _gps_row_to_spool(row: GpsRow) -> dict[str, object]:
    return {
        "Lines": row["Lines"],
        "Brigade": row["Brigade"],
        "Lat": row["Lat"],
        "Lon": row["Lon"],
        "Time": row["Time"].astimezone(UTC).isoformat(),
        "VehicleNumber": row["VehicleNumber"],
        "vehicle_type": row["vehicle_type"],
    }


def _gps_row_from_spool(payload: object) -> GpsRow:
    if not isinstance(payload, dict):
        raise TypeError("poller spool row must be an object")
    row_payload = cast("dict[str, object]", payload)
    gps_time = datetime.fromisoformat(str(row_payload["Time"]))
    if gps_time.utcoffset() is None:
        raise ValueError("poller spool row Time must include an offset")
    return {
        "Lines": str(row_payload["Lines"]),
        "Brigade": str(row_payload["Brigade"]),
        "Lat": float(cast("str | float", row_payload["Lat"])),
        "Lon": float(cast("str | float", row_payload["Lon"])),
        "Time": gps_time.astimezone(UTC),
        "VehicleNumber": str(row_payload["VehicleNumber"]),
        "vehicle_type": int(cast("str | int", row_payload["vehicle_type"])),
    }


def _filter_fresh_rows(rows: list[GpsRow], now: datetime, config: Config) -> tuple[list[GpsRow], int, int]:
    min_time = now - timedelta(seconds=config.max_ping_age_seconds)
    max_time = now + timedelta(seconds=config.future_ping_tolerance_seconds)
    fresh_rows = []
    dropped_stale = 0
    dropped_future = 0

    for row in rows:
        ping_time = row["Time"]
        if ping_time < min_time:
            dropped_stale += 1
            continue
        if ping_time > max_time:
            dropped_future += 1
            continue
        fresh_rows.append(row)

    return fresh_rows, dropped_stale, dropped_future


def _extract_records(payload: object) -> list[dict[str, object]]:
    records = payload.get("result", payload) if isinstance(payload, dict) else payload
    if not isinstance(records, list):
        raise TypeError("expected API payload result to be a list")
    return [cast("dict[str, object]", record) for record in records if isinstance(record, dict)]


def _parse_record(record: dict[str, object], vehicle_type_id: int, received_at: datetime) -> GpsRow | None:
    try:
        gps_time = _parse_warsaw_time(str(record["Time"]), received_at)
        return {
            "Lines": str(record["Lines"]),
            "Brigade": str(record["Brigade"]),
            "Lat": float(str(record["Lat"])),
            "Lon": float(str(record["Lon"])),
            "Time": gps_time,
            "VehicleNumber": str(record["VehicleNumber"]),
            "vehicle_type": vehicle_type_id,
        }
    except (KeyError, TypeError, ValueError):
        LOGGER.warning("skipping invalid record record_keys=%s", sorted(record))
        return None


def _parse_warsaw_time(value: str, received_at: datetime) -> datetime:
    local_time = datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=WARSAW_TZ)
    naive_time = local_time.replace(tzinfo=None)
    # The API sends naive local time. In the repeated fall-back hour the other reading is an hour off,
    # so the one nearer the poll is right; always taking the first dropped a whole hour as stale.
    readings = {local_time.replace(fold=fold).astimezone(UTC) for fold in (0, 1)}
    utc_time = min(readings, key=lambda reading: abs(reading - received_at))
    if utc_time.astimezone(WARSAW_TZ).replace(tzinfo=None) != naive_time:
        raise ValueError(f"nonexistent Warsaw local time: {value}")
    return utc_time


def _hour_key(value: datetime) -> datetime:
    return value.astimezone(WARSAW_TZ).replace(minute=0, second=0, microsecond=0)


def _flush_vehicle_buffers(
    bucket: storage.Bucket,
    config: Config,
    buffers: dict[str, dict[datetime, list[GpsRow]]],
    *,
    flush_before: datetime | None = None,
    flush_all: bool = False,
) -> bool:
    flush_succeeded = True
    for vehicle_type in config.vehicle_types:
        upload_context = UploadContext(bucket, config, vehicle_type.name)
        flush_succeeded = (
            _flush_buffered_rows(
                upload_context, buffers[vehicle_type.name], flush_before=flush_before, flush_all=flush_all
            )
            and flush_succeeded
        )
    return flush_succeeded


def _flush_buffered_rows(
    upload_context: UploadContext,
    buffers: dict[datetime, list[GpsRow]],
    *,
    flush_before: datetime | None = None,
    flush_all: bool = False,
) -> bool:
    if not flush_all and flush_before is None:
        raise ValueError("flush_before is required unless flush_all is true")
    cutoff = flush_before

    flush_succeeded = True
    hours_to_flush = sorted(buffers)
    for buffer_hour in hours_to_flush:
        rows = buffers[buffer_hour]
        if not rows:
            buffers.pop(buffer_hour)
            continue
        if flush_all:
            rows_to_upload = rows
            remaining_rows: list[GpsRow] = []
        else:
            if cutoff is None:
                raise ValueError("flush_before is required unless flush_all is true")
            rows_to_upload = [row for row in rows if row["Time"].astimezone(WARSAW_TZ) <= cutoff]
            remaining_rows = [row for row in rows if row["Time"].astimezone(WARSAW_TZ) > cutoff]

        if not rows_to_upload:
            continue

        try:
            _upload_hour(upload_context, buffer_hour, rows_to_upload)
        except (GoogleAPIError, OSError, pa.ArrowException):
            LOGGER.exception("failed to upload hourly parquet hour=%s", buffer_hour.isoformat())
            flush_succeeded = False
            continue
        if remaining_rows:
            buffers[buffer_hour] = remaining_rows
        else:
            buffers.pop(buffer_hour)
    return flush_succeeded


def _upload_hour(
    upload_context: UploadContext,
    buffer_hour: datetime,
    rows: list[GpsRow],
) -> None:
    config = upload_context.config
    ingested_at = datetime.now(UTC)
    upload_rows = [row | {"ingested_at": ingested_at} for row in rows]
    table = pa.Table.from_pylist(upload_rows, schema=SCHEMA)

    parquet_buffer = io.BytesIO()
    pq.write_table(table, parquet_buffer, compression="snappy")
    parquet_buffer.seek(0)

    path = (
        f"{config.gcs_prefix}/vehicle_type={upload_context.vehicle_type_name}/"
        f"date={buffer_hour:%Y-%m-%d}/hour={buffer_hour:%H}/"
        f"part-{_rows_digest(rows)}.parquet"
    )
    try:
        upload_context.bucket.blob(path).upload_from_file(
            parquet_buffer,
            content_type="application/octet-stream",
            if_generation_match=0,
        )
    except PreconditionFailed:
        # Deterministic path + create-only upload makes duplicate retry uploads a success.
        LOGGER.info("hourly parquet already exists gcs_path=gs://%s/%s rows=%d", config.gcs_bucket, path, len(rows))
        return
    LOGGER.info("uploaded hourly parquet gcs_path=gs://%s/%s rows=%d", config.gcs_bucket, path, len(rows))


def _write_heartbeat(
    bucket: storage.Bucket,
    config: Config,
    poll_states: dict[str, PollState],
    collection_started_at: str | None = None,
) -> bool:
    now = datetime.now(UTC)
    payload = _heartbeat_payload(config, poll_states, now, collection_started_at)
    data = json.dumps(payload, sort_keys=True).encode()
    try:
        bucket.blob(config.heartbeat_gcs_path).upload_from_string(data, content_type="application/json")
    except (GoogleAPIError, OSError):
        LOGGER.exception(
            "failed to upload poller heartbeat gcs_path=gs://%s/%s", config.gcs_bucket, config.heartbeat_gcs_path
        )
        heartbeat_uploaded = False
    else:
        LOGGER.info(
            "uploaded poller heartbeat gcs_path=gs://%s/%s status=%s",
            config.gcs_bucket,
            config.heartbeat_gcs_path,
            payload["status"],
        )
        heartbeat_uploaded = True
    # The public copy is best-effort and independent: neither upload blocks the other.
    _write_public_status(bucket, config, _public_status_payload(config, poll_states, now))
    return heartbeat_uploaded


def _write_public_status(bucket: storage.Bucket, config: Config, payload: dict[str, object]) -> bool:
    data = json.dumps(payload, sort_keys=True).encode()
    try:
        blob = bucket.blob(config.public_status_gcs_path)
        # No-cache keeps GCS and intermediaries from serving a stale public copy.
        blob.cache_control = "no-cache"
        blob.upload_from_string(data, content_type="application/json")
    except (GoogleAPIError, OSError):
        LOGGER.exception(
            "failed to upload public poller status gcs_path=gs://%s/%s",
            config.gcs_bucket,
            config.public_status_gcs_path,
        )
        return False
    LOGGER.info("uploaded public poller status gcs_path=gs://%s/%s", config.gcs_bucket, config.public_status_gcs_path)
    return True


def _write_live_vehicles(
    bucket: storage.Bucket, config: Config, poll_states: dict[str, PollState], now: datetime
) -> bool:
    data = gzip.compress(
        json.dumps(_live_vehicles_payload(config, poll_states, now), separators=(",", ":")).encode(), mtime=0
    )
    try:
        blob = bucket.blob(config.live_vehicles_gcs_path)
        blob.cache_control = "no-cache"
        # The next poll replaces this object anyway: a short timeout and no retry keep GCS from delaying polls.
        blob.upload_from_string(data, content_type="application/gzip", timeout=config.api_timeout_seconds, retry=None)
    except (GoogleAPIError, OSError, requests.RequestException):
        LOGGER.exception(
            "failed to upload live vehicles gcs_path=gs://%s/%s", config.gcs_bucket, config.live_vehicles_gcs_path
        )
        return False
    return True


def _live_vehicles_payload(
    config: Config, poll_states: dict[str, PollState], updated_at: datetime
) -> dict[str, object]:
    """Latest fresh ping per vehicle; a mode whose polls fail keeps its last rows until they age out."""
    min_time = updated_at - timedelta(seconds=config.max_ping_age_seconds)
    latest: dict[tuple[str, str], GpsRow] = {}
    for name, state in sorted(poll_states.items()):
        for row in state.last_rows:
            key = (name, row["VehicleNumber"])
            if row["Time"] >= min_time and (key not in latest or row["Time"] > latest[key]["Time"]):
                latest[key] = row
    return {
        "version": 1,
        "updated_at": _isoformat_utc(updated_at),
        "columns": list(LIVE_VEHICLE_COLUMNS),
        "vehicles": [
            [name, row["Lines"], row["Brigade"], vehicle, row["Lat"], row["Lon"], int(row["Time"].timestamp())]
            for (name, vehicle), row in sorted(latest.items())
        ],
    }


def _public_status_payload(
    config: Config, poll_states: dict[str, PollState], updated_at: datetime
) -> dict[str, object]:
    """Build the public heartbeat from an explicit allowlist; never copy the private heartbeat wholesale."""
    vehicle_types: dict[str, dict[str, object]] = {}
    for name, state in sorted(poll_states.items()):
        error_side, error_category = _mode_error_attribution(state, poll_states)
        vehicle_types[name] = {
            "last_attempt_at": _isoformat_utc(state.last_attempt_at),
            "last_success_at": _isoformat_utc(state.last_success_at),
            "consecutive_failures": state.consecutive_failures,
            # Counts describe the last successful poll, so they are unknown until one succeeds.
            "fresh_vehicles": state.last_accepted_vehicle_count if state.last_success_at else None,
            "fresh_lines": state.last_accepted_line_count if state.last_success_at else None,
            "error_side": error_side,
            "error_category": error_category,
        }
    return {
        "version": 1,
        "updated_at": _isoformat_utc(updated_at),
        "poll_interval_seconds": config.poll_interval_seconds,
        "heartbeat_interval_seconds": config.heartbeat_interval_seconds,
        "vehicle_types": vehicle_types,
    }


def _heartbeat_payload(
    config: Config,
    poll_states: dict[str, PollState],
    updated_at: datetime,
    collection_started_at: str | None = None,
) -> dict[str, object]:
    vehicle_types: dict[str, dict[str, object]] = {}
    for name, state in sorted(poll_states.items()):
        error_side, error_category = _mode_error_attribution(state, poll_states)
        vehicle_types[name] = {
            "last_attempt_at": _isoformat_utc(state.last_attempt_at),
            "last_success_at": _isoformat_utc(state.last_success_at),
            "last_accepted_rows": state.last_accepted_rows,
            "last_dropped_stale_rows": state.last_dropped_stale_rows,
            "last_dropped_future_rows": state.last_dropped_future_rows,
            "last_parsed_rows": state.last_parsed_rows,
            "last_accepted_vehicle_count": state.last_accepted_vehicle_count,
            "last_accepted_line_count": state.last_accepted_line_count,
            "consecutive_failures": state.consecutive_failures,
            "last_error_type": state.last_error_type,
            "error_side": error_side,
            "error_category": error_category,
        }
    payload: dict[str, object] = {
        "updated_at": _isoformat_utc(updated_at),
        "status": _heartbeat_status(poll_states),
        "poller_hostname": gethostname(),
        "poll_interval_seconds": config.poll_interval_seconds,
        "heartbeat_interval_seconds": config.heartbeat_interval_seconds,
        "gcs_prefix": config.gcs_prefix,
        "vehicle_types": vehicle_types,
    }
    if collection_started_at is not None:
        payload["collection_started_at"] = collection_started_at
    return payload


def _heartbeat_status(poll_states: dict[str, PollState]) -> str:
    states = list(poll_states.values())
    if any(state.last_attempt_at is None for state in states):
        return "starting"
    failed_states = [state for state in states if state.consecutive_failures > 0]
    if not failed_states:
        return "ok"
    if len(failed_states) == len(states):
        return "down"
    return "degraded"


def _isoformat_utc(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _rows_digest(rows: list[GpsRow]) -> str:
    """Stable content hash for idempotent part filenames."""
    digest = sha256()
    for row in sorted(
        rows,
        key=lambda item: (
            item["VehicleNumber"],
            item["Time"],
            item["Lines"],
            item["Brigade"],
            item["Lat"],
            item["Lon"],
            item["vehicle_type"],
        ),
    ):
        digest.update(row["VehicleNumber"].encode())
        digest.update(b"\0")
        digest.update(row["Time"].isoformat().encode())
        digest.update(b"\0")
        digest.update(row["Lines"].encode())
        digest.update(b"\0")
        digest.update(row["Brigade"].encode())
        digest.update(b"\0")
        digest.update(repr(row["Lat"]).encode())
        digest.update(b"\0")
        digest.update(repr(row["Lon"]).encode())
        digest.update(b"\0")
        digest.update(str(row["vehicle_type"]).encode())
        digest.update(b"\n")
    return digest.hexdigest()[:24]


def _sleep_remaining(interval_seconds: float, loop_started: float, stop_requested: Callable[[], bool]) -> None:
    deadline = loop_started + interval_seconds
    while not stop_requested():
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return
        time.sleep(min(0.5, remaining))


if __name__ == "__main__":
    raise SystemExit(main())
