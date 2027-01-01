from __future__ import annotations

import gzip
import io
import json
from argparse import Namespace
from collections import defaultdict
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, cast

import pyarrow.parquet as pq
import pytest
import requests
from google.api_core.exceptions import GoogleAPIError, PreconditionFailed

import poller

if TYPE_CHECKING:
    from google.cloud import storage

EXPECTED_TIMEOUT_SECONDS = 5.0
EXPECTED_BUS_TYPE = 1
EXPECTED_TRAM_TYPE = 2
EXPECTED_DEFAULT_PARTIAL_FLUSH_SECONDS = 900
CUSTOM_PARTIAL_FLUSH_SECONDS = 600
CUSTOM_FLUSH_LAG_SECONDS = 120
CUSTOM_HEARTBEAT_SECONDS = 30
HEARTBEAT_ACCEPTED_ROWS = 10
EXPECTED_RETRY_FLUSH_CALLS = 2
EXPECTED_MAX_SLEEP_SECONDS = 0.5
EGRESS_CHECK_URL = "https://example.test/egress"
CUSTOM_SPOOL_MAX_BYTES = 12345
DOCKERFILE = Path(__file__).resolve().parents[1] / "Dockerfile"
RAW_GPS_CONTRACT = Path(__file__).resolve().parents[2] / "contracts" / "raw_gps_v1.json"
LIVE_VEHICLES_CONTRACT = Path(__file__).resolve().parents[2] / "contracts" / "live_vehicles_v1.json"


@pytest.fixture(autouse=True)
def _poller_spool_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("POLLER_SPOOL_DIR", str(tmp_path / "spool"))


def test_extract_records_keeps_only_dict_records() -> None:
    payload = {"result": [{"Lines": "187"}, "bad", {"Lines": "517"}]}

    records = poller._extract_records(payload)

    assert records == [{"Lines": "187"}, {"Lines": "517"}]


def test_parse_record_converts_warsaw_time_to_utc() -> None:
    record: dict[str, object] = {
        "Lines": "187",
        "Brigade": "01",
        "Lat": 52.2297,
        "Lon": 21.0122,
        "Time": "2026-01-15 12:00:00",
        "VehicleNumber": "1234",
    }

    row = poller._parse_record(record, vehicle_type_id=1, received_at=datetime(2026, 1, 15, 11, 0, 5, tzinfo=UTC))

    assert row == {
        "Lines": "187",
        "Brigade": "01",
        "Lat": 52.2297,
        "Lon": 21.0122,
        "Time": datetime(2026, 1, 15, 11, tzinfo=UTC),
        "VehicleNumber": "1234",
        "vehicle_type": 1,
    }


@pytest.mark.parametrize(
    ("received_at", "expected"),
    [
        (datetime(2026, 10, 25, 0, 30, 5, tzinfo=UTC), datetime(2026, 10, 25, 0, 30, tzinfo=UTC)),
        (datetime(2026, 10, 25, 1, 30, 5, tzinfo=UTC), datetime(2026, 10, 25, 1, 30, tzinfo=UTC)),
    ],
)
def test_parse_warsaw_time_resolves_repeated_fall_hour_nearest_the_poll(
    received_at: datetime, expected: datetime
) -> None:
    assert poller._parse_warsaw_time("2026-10-25 02:30:00", received_at) == expected


def test_parse_record_skips_nonexistent_spring_transition_time() -> None:
    record: dict[str, object] = {
        "Lines": "187",
        "Brigade": "01",
        "Lat": 52.2297,
        "Lon": 21.0122,
        "Time": "2026-03-29 02:30:00",
        "VehicleNumber": "1234",
    }

    assert poller._parse_record(record, vehicle_type_id=1, received_at=datetime(2026, 3, 29, 1, 0, tzinfo=UTC)) is None


def test_parse_record_skips_invalid_records() -> None:
    row = poller._parse_record({"Lines": "187"}, vehicle_type_id=1, received_at=datetime(2026, 1, 15, 11, tzinfo=UTC))

    assert row is None


def test_flush_buffered_rows_uploads_only_rows_older_than_cutoff(monkeypatch: pytest.MonkeyPatch) -> None:
    uploaded_rows: list[poller.GpsRow] = []
    buffer_hour = datetime(2026, 1, 15, 10, tzinfo=poller.WARSAW_TZ)
    older_row = _gps_row(time=datetime(2026, 1, 15, 9, 5, tzinfo=UTC))
    younger_row = _gps_row(time=datetime(2026, 1, 15, 9, 20, tzinfo=UTC))
    buffers = {buffer_hour: [older_row, younger_row]}

    def fake_upload_hour(
        _upload_context: poller.UploadContext,
        _buffer_hour: datetime,
        rows: list[poller.GpsRow],
    ) -> None:
        uploaded_rows.extend(rows)

    monkeypatch.setattr(poller, "_upload_hour", fake_upload_hour)

    flush_succeeded = poller._flush_buffered_rows(
        _upload_context(),
        buffers,
        flush_before=datetime(2026, 1, 15, 10, 15, tzinfo=poller.WARSAW_TZ),
    )

    assert flush_succeeded is True
    assert uploaded_rows == [older_row]
    assert buffers == {buffer_hour: [younger_row]}


def test_flush_buffered_rows_keeps_buffer_after_upload_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    buffer_hour = datetime(2026, 1, 15, 10, tzinfo=poller.WARSAW_TZ)
    buffers = {buffer_hour: [_gps_row()]}

    def fake_upload_hour(
        _upload_context: poller.UploadContext,
        _buffer_hour: datetime,
        _rows: list[poller.GpsRow],
    ) -> None:
        raise GoogleAPIError("transient failure")

    monkeypatch.setattr(poller, "_upload_hour", fake_upload_hour)

    flush_succeeded = poller._flush_buffered_rows(
        _upload_context(),
        buffers,
        flush_before=datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ),
    )

    assert flush_succeeded is False
    assert buffers == {buffer_hour: [_gps_row()]}


def test_flush_buffered_rows_uploads_everything_on_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    uploaded_hours: list[datetime] = []
    current_hour = datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)
    buffers = {current_hour: [_gps_row()]}

    def fake_upload_hour(
        _upload_context: poller.UploadContext,
        buffer_hour: datetime,
        _rows: list[poller.GpsRow],
    ) -> None:
        uploaded_hours.append(buffer_hour)

    monkeypatch.setattr(poller, "_upload_hour", fake_upload_hour)

    flush_succeeded = poller._flush_buffered_rows(_upload_context(), buffers, flush_all=True)

    assert flush_succeeded is True
    assert uploaded_hours == [current_hour]
    assert buffers == {}


def test_upload_hour_writes_append_safe_part_file_with_expected_schema() -> None:
    bucket = FakeBucket()

    poller._upload_hour(
        _upload_context(cast("storage.Bucket", bucket)),
        datetime(2026, 1, 15, 10, tzinfo=poller.WARSAW_TZ),
        [_gps_row()],
    )

    assert bucket.path is not None
    assert bucket.path.startswith("raw/gps/vehicle_type=bus/date=2026-01-15/hour=10/part-")
    assert bucket.path.endswith(".parquet")
    assert bucket.blob_obj.if_generation_match == 0
    assert bucket.blob_obj.content_type == "application/octet-stream"

    table = pq.read_table(io.BytesIO(bucket.blob_obj.data))
    contract = json.loads(RAW_GPS_CONTRACT.read_text(encoding="utf-8"))
    expected_schema = [(field["name"], field["arrow_type"], field["nullable"]) for field in contract["fields"]]
    actual_schema = [(field.name, str(field.type), field.nullable) for field in table.schema]
    assert contract["version"] == "raw-gps-v1"
    assert actual_schema == expected_schema
    assert table.schema == poller.SCHEMA
    assert table.num_rows == 1


def test_upload_hour_treats_existing_deterministic_part_as_success() -> None:
    bucket = FakeBucket(raise_precondition_failed=True)

    poller._upload_hour(
        _upload_context(cast("storage.Bucket", bucket)),
        datetime(2026, 1, 15, 10, tzinfo=poller.WARSAW_TZ),
        [_gps_row()],
    )

    assert bucket.blob_obj.if_generation_match == 0


def test_rows_digest_is_stable_for_same_rows_in_different_order() -> None:
    first_row = _gps_row(time=datetime(2026, 1, 15, 10, 0, tzinfo=UTC))
    second_row = _gps_row(time=datetime(2026, 1, 15, 10, 1, tzinfo=UTC))

    assert poller._rows_digest([first_row, second_row]) == poller._rows_digest([second_row, first_row])


def test_rows_digest_includes_coordinates() -> None:
    first_row = _gps_row()
    second_row = _gps_row()
    second_row["Lat"] = first_row["Lat"] + 0.1

    assert poller._rows_digest([first_row]) != poller._rows_digest([second_row])


def test_load_config_uses_cli_smoke_mode_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.run_once is True
    assert config.no_upload is True
    assert config.vehicle_types == poller.VEHICLE_TYPES
    assert config.partial_flush_interval_seconds == EXPECTED_DEFAULT_PARTIAL_FLUSH_SECONDS
    assert config.flush_lag_seconds == config.max_ping_age_seconds


def test_load_config_uses_partial_flush_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("PARTIAL_FLUSH_INTERVAL_SECONDS", str(CUSTOM_PARTIAL_FLUSH_SECONDS))
    monkeypatch.setenv("FLUSH_LAG_SECONDS", str(CUSTOM_FLUSH_LAG_SECONDS))

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.partial_flush_interval_seconds == CUSTOM_PARTIAL_FLUSH_SECONDS
    assert config.flush_lag_seconds == CUSTOM_FLUSH_LAG_SECONDS


def test_load_config_uses_spool_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("POLLER_SPOOL_DIR", str(tmp_path))
    monkeypatch.setenv("POLLER_SPOOL_MAX_BYTES", str(CUSTOM_SPOOL_MAX_BYTES))

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.spool_dir == tmp_path
    assert config.spool_max_bytes == CUSTOM_SPOOL_MAX_BYTES


def test_load_config_uses_heartbeat_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("POLLER_HEARTBEAT_GCS_PATH", "/private/heartbeat.json")
    monkeypatch.setenv("POLLER_HEARTBEAT_INTERVAL_SECONDS", str(CUSTOM_HEARTBEAT_SECONDS))

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.heartbeat_gcs_path == "private/heartbeat.json"
    assert config.heartbeat_interval_seconds == CUSTOM_HEARTBEAT_SECONDS


def test_load_config_uses_public_status_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.delenv("POLLER_PUBLIC_STATUS_GCS_PATH", raising=False)

    assert poller._load_config(Namespace(once=True, no_upload=True)).public_status_gcs_path == (
        "health/poller/public/live.json"
    )

    monkeypatch.setenv("POLLER_PUBLIC_STATUS_GCS_PATH", "/public/live-test.json")

    assert poller._load_config(Namespace(once=True, no_upload=True)).public_status_gcs_path == "public/live-test.json"


def test_load_config_uses_live_vehicles_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    assert poller._load_config(Namespace(once=True, no_upload=True)).live_vehicles_gcs_path == (
        "health/poller/public/vehicles.json.gz"
    )
    monkeypatch.setenv("POLLER_LIVE_VEHICLES_GCS_PATH", "/public/vehicles-test.json.gz")
    assert poller._load_config(Namespace(once=True, no_upload=True)).live_vehicles_gcs_path == (
        "public/vehicles-test.json.gz"
    )


def test_load_config_uses_api_proxy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("ZTM_API_PROXY", "socks5h://127.0.0.1:1055")

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.api_proxy == "socks5h://127.0.0.1:1055"


def test_load_config_ignores_blank_api_proxy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("ZTM_API_PROXY", "   ")

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.api_proxy is None


def test_load_config_uses_polish_egress_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("ZTM_API_PROXY", "socks5h://127.0.0.1:1055")
    monkeypatch.setenv("POLLER_REQUIRE_POLISH_EGRESS", "true")
    monkeypatch.setenv("POLLER_EGRESS_CHECK_URL", EGRESS_CHECK_URL)

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.require_polish_egress is True
    assert config.egress_check_url == EGRESS_CHECK_URL


def test_load_config_rejects_polish_egress_without_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("POLLER_REQUIRE_POLISH_EGRESS", "true")

    with pytest.raises(RuntimeError, match="ZTM_API_PROXY"):
        poller._load_config(Namespace(once=True, no_upload=True))


def test_load_config_rejects_unsafe_egress_check_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("ZTM_API_PROXY", "socks5h://127.0.0.1:1055")
    monkeypatch.setenv("POLLER_REQUIRE_POLISH_EGRESS", "true")
    monkeypatch.setenv("POLLER_EGRESS_CHECK_URL", "http://user:secret@example.test/egress?token=secret")

    with pytest.raises(RuntimeError, match="HTTPS URL"):
        poller._load_config(Namespace(once=True, no_upload=True))


@pytest.mark.parametrize(
    "egress_check_url",
    [
        "https://user:secret@example.test/egress",
        "https://example.test/egress?token=secret",
        "https://example.test/egress#fragment",
    ],
)
def test_load_config_rejects_secret_bearing_egress_check_url(
    monkeypatch: pytest.MonkeyPatch, egress_check_url: str
) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("ZTM_API_PROXY", "socks5h://127.0.0.1:1055")
    monkeypatch.setenv("POLLER_REQUIRE_POLISH_EGRESS", "true")
    monkeypatch.setenv("POLLER_EGRESS_CHECK_URL", egress_check_url)

    with pytest.raises(RuntimeError, match="credentials, query, or fragment"):
        poller._load_config(Namespace(once=True, no_upload=True))


def test_load_config_ignores_unsafe_egress_check_url_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("POLLER_EGRESS_CHECK_URL", "http://user:secret@example.test/egress?token=secret")

    config = poller._load_config(Namespace(once=True, no_upload=True))

    assert config.require_polish_egress is False


def test_filter_fresh_rows_keeps_current_and_drops_stale_and_future() -> None:
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    stale_row = _gps_row(time=now - timedelta(minutes=6))
    current_row = _gps_row(time=now - timedelta(minutes=1))
    future_row = _gps_row(time=now + timedelta(minutes=2))

    fresh_rows, dropped_stale, dropped_future = poller._filter_fresh_rows(
        [stale_row, current_row, future_row], now, _config()
    )

    assert fresh_rows == [current_row]
    assert dropped_stale == 1
    assert dropped_future == 1


def test_filter_fresh_rows_uses_inclusive_boundaries() -> None:
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    oldest_allowed = _gps_row(time=now - timedelta(minutes=5))
    newest_allowed = _gps_row(time=now + timedelta(minutes=1))

    fresh_rows, dropped_stale, dropped_future = poller._filter_fresh_rows(
        [oldest_allowed, newest_allowed], now, _config()
    )

    assert fresh_rows == [oldest_allowed, newest_allowed]
    assert dropped_stale == 0
    assert dropped_future == 0


def test_poll_api_uses_configured_proxy() -> None:
    proxy = "socks5h://127.0.0.1:1055"
    FakeSession.expected_proxies = {"http": proxy, "https": proxy}

    try:
        rows = poller._poll_api(
            cast("requests.Session", FakeSession()), _config(api_proxy=proxy), poller.VehicleType(1, "bus")
        )
    finally:
        FakeSession.expected_proxies = None

    assert len(rows) == 1


def test_load_config_uses_legacy_api_key_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.delenv("ZTM_LEGACY_API_KEY", raising=False)
    assert poller._load_config(Namespace(once=True, no_upload=True)).legacy_api_key is None

    monkeypatch.setenv("ZTM_LEGACY_API_KEY", "   ")
    assert poller._load_config(Namespace(once=True, no_upload=True)).legacy_api_key is None

    monkeypatch.setenv("ZTM_LEGACY_API_KEY", " legacy-key ")
    assert poller._load_config(Namespace(once=True, no_upload=True)).legacy_api_key == "legacy-key"


def test_poll_api_falls_back_to_legacy_api_when_primary_fails() -> None:
    proxy = "socks5h://127.0.0.1:1055"
    seen_legacy_calls: list[dict[str, object]] = []

    class LegacyFallbackResponse:
        status_code = 200
        reason = "OK"

        def json(self) -> dict[str, list[dict[str, object]]]:
            return FakeResponse().json()

    class FallbackSession:
        def post(self, *_args: object, **_kwargs: object) -> object:
            raise requests.HTTPError("404 Client Error: Not Found")

        def get(
            self,
            url: str,
            *,
            params: dict[str, object],
            timeout: float,
            proxies: dict[str, str] | None,
        ) -> LegacyFallbackResponse:
            seen_legacy_calls.append({"url": url, "params": params, "timeout": timeout, "proxies": proxies})
            return LegacyFallbackResponse()

    rows = poller._poll_api(
        cast("requests.Session", FallbackSession()),
        replace(_config(api_proxy=proxy), legacy_api_key="legacy-key-value"),
        poller.VehicleType(2, "tram"),
    )

    assert len(rows) == 1
    assert rows[0]["vehicle_type"] == EXPECTED_TRAM_TYPE
    assert seen_legacy_calls == [
        {
            "url": poller.LEGACY_API_URL,
            "params": {
                "resource_id": poller.LEGACY_API_RESOURCE_ID,
                "apikey": "legacy-key-value",
                "type": 2,
            },
            "timeout": EXPECTED_TIMEOUT_SECONDS,
            "proxies": {"http": proxy, "https": proxy},
        }
    ]


def test_poll_api_skips_legacy_when_primary_succeeds() -> None:
    class PrimaryOnlySession(FakeSession):
        def get(self, *_args: object, **_kwargs: object) -> FakeEgressResponse:
            raise AssertionError("legacy API should not be called when primary succeeds")

    rows = poller._poll_api(
        cast("requests.Session", PrimaryOnlySession()),
        replace(_config(), legacy_api_key="legacy-key-value"),
        poller.VehicleType(1, "bus"),
    )

    assert len(rows) == 1


def test_poll_api_redacts_legacy_key_on_http_and_transport_errors() -> None:
    legacy_value = "legacy-key-123"

    class HttpErrorResponse:
        status_code = 503
        reason = "Service Unavailable"

    class LegacyHttpErrorSession:
        def post(self, *_args: object, **_kwargs: object) -> object:
            raise requests.HTTPError("404 Client Error: Not Found")

        def get(self, *_args: object, **_kwargs: object) -> HttpErrorResponse:
            return HttpErrorResponse()

    with pytest.raises(requests.HTTPError) as http_exc:
        poller._poll_api(
            cast("requests.Session", LegacyHttpErrorSession()),
            replace(_config(), legacy_api_key=legacy_value),
            poller.VehicleType(1, "bus"),
        )
    assert legacy_value not in str(http_exc.value)
    assert poller.LEGACY_API_URL in str(http_exc.value)

    class LegacyTransportErrorSession:
        def post(self, *_args: object, **_kwargs: object) -> object:
            raise requests.HTTPError("404 Client Error: Not Found")

        def get(self, *_args: object, **_kwargs: object) -> object:
            raise requests.ConnectionError(f"failed for {poller.LEGACY_API_URL}?apikey={legacy_value}")

    with pytest.raises(requests.RequestException) as transport_exc:
        poller._poll_api(
            cast("requests.Session", LegacyTransportErrorSession()),
            replace(_config(), legacy_api_key=legacy_value),
            poller.VehicleType(1, "bus"),
        )
    assert legacy_value not in str(transport_exc.value)
    assert transport_exc.value.__cause__ is None


def test_poll_api_rejects_legacy_error_envelope() -> None:
    class LegacyErrorEnvelopeResponse:
        status_code = 200
        reason = "OK"

        def json(self) -> dict[str, str]:
            return {"result": "false", "error": "Błędny apikey lub jego brak"}

    class LegacyErrorEnvelopeSession:
        def post(self, *_args: object, **_kwargs: object) -> object:
            raise requests.HTTPError("404 Client Error: Not Found")

        def get(self, *_args: object, **_kwargs: object) -> LegacyErrorEnvelopeResponse:
            return LegacyErrorEnvelopeResponse()

    with pytest.raises(TypeError, match="expected API payload result to be a list"):
        poller._poll_api(
            cast("requests.Session", LegacyErrorEnvelopeSession()),
            replace(_config(), legacy_api_key="legacy-key-value"),
            poller.VehicleType(1, "bus"),
        )


def test_assert_polish_egress_uses_configured_proxy() -> None:
    proxy = "socks5h://127.0.0.1:1055"
    session = FakeSession()
    FakeSession.expected_egress_proxies = {"http": proxy, "https": proxy}

    try:
        poller._assert_polish_egress(
            cast("requests.Session", session),
            _config(api_proxy=proxy, require_polish_egress=True, egress_check_url=EGRESS_CHECK_URL),
        )
        assert session.requested_egress_url == EGRESS_CHECK_URL
    finally:
        FakeSession.expected_egress_proxies = None


def test_assert_polish_egress_rejects_non_polish_country() -> None:
    proxy = "socks5h://127.0.0.1:1055"
    session = FakeSession()
    session.egress_country = "DE"
    FakeSession.expected_egress_proxies = {"http": proxy, "https": proxy}

    try:
        with pytest.raises(RuntimeError, match="expected PL"):
            poller._assert_polish_egress(
                cast("requests.Session", session),
                _config(api_proxy=proxy, require_polish_egress=True),
            )
    finally:
        FakeSession.expected_egress_proxies = None


@pytest.mark.parametrize("payload", [{"country": 123}, ["PL"], "PL"])
def test_assert_polish_egress_rejects_malformed_payload(payload: object) -> None:
    class MalformedEgressResponse:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> object:
            return payload

    class MalformedEgressSession:
        def get(self, *_args: object, **_kwargs: object) -> MalformedEgressResponse:
            return MalformedEgressResponse()

    with pytest.raises(RuntimeError, match="invalid payload"):
        poller._assert_polish_egress(
            cast("requests.Session", MalformedEgressSession()),
            _config(api_proxy="socks5h://127.0.0.1:1055", require_polish_egress=True),
        )


def test_load_config_rejects_non_positive_timing_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("POLL_INTERVAL_SECONDS", "0")

    with pytest.raises(RuntimeError, match="POLL_INTERVAL_SECONDS"):
        poller._load_config(Namespace(once=True, no_upload=True))


def test_main_once_no_upload_does_not_initialize_gcs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setattr("sys.argv", ["poller.py", "--once", "--no-upload"])
    FakeSession.seen_vehicle_type_ids = []
    monkeypatch.setattr(poller.requests, "Session", FakeSession)
    monkeypatch.setattr(poller.storage, "Client", _fail_if_called)

    try:
        assert poller.main() == 0
        assert FakeSession.seen_vehicle_type_ids == [1, 2]
    finally:
        FakeSession.seen_vehicle_type_ids = []


def test_main_checks_polish_egress_before_gcs_initialization(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = "socks5h://127.0.0.1:1055"
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("ZTM_API_PROXY", proxy)
    monkeypatch.setenv("POLLER_REQUIRE_POLISH_EGRESS", "true")
    monkeypatch.setattr("sys.argv", ["poller.py", "--once"])
    monkeypatch.setattr(poller.requests, "Session", FakeSession)
    monkeypatch.setattr(poller.storage, "Client", _fail_if_called)
    FakeSession.egress_country = "DE"
    FakeSession.expected_egress_proxies = {"http": proxy, "https": proxy}

    try:
        with pytest.raises(RuntimeError, match="expected PL"):
            poller.main()
    finally:
        FakeSession.egress_country = "PL"
        FakeSession.expected_egress_proxies = None


def test_main_once_no_upload_skips_polish_egress_check_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setattr("sys.argv", ["poller.py", "--once", "--no-upload"])
    FakeSession.seen_vehicle_type_ids = []
    FakeSession.egress_country = "DE"
    monkeypatch.setattr(poller.requests, "Session", FakeSession)
    monkeypatch.setattr(poller.storage, "Client", _fail_if_called)

    try:
        assert poller.main() == 0
        assert FakeSession.seen_vehicle_type_ids == [1, 2]
    finally:
        FakeSession.seen_vehicle_type_ids = []
        FakeSession.egress_country = "PL"


def test_main_once_uploads_bus_and_tram_to_separate_partitions(monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = FakeBucket()
    now = datetime.now(UTC)

    def fake_poll_api(
        _session: object, _config: poller.Config, vehicle_type: poller.VehicleType
    ) -> list[poller.GpsRow]:
        return [_gps_row(time=now, vehicle_type=vehicle_type.id)]

    class FakeClient:
        def bucket(self, name: str) -> FakeBucket:
            assert name == "ztm-analytics-bucket"
            return bucket

    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setattr("sys.argv", ["poller.py", "--once"])
    monkeypatch.setattr(poller, "_poll_api", fake_poll_api)
    monkeypatch.setattr(poller.storage, "Client", FakeClient)

    assert poller.main() == 0

    bus_path = next(path for path in bucket.blobs if "/vehicle_type=bus/" in path)
    tram_path = next(path for path in bucket.blobs if "/vehicle_type=tram/" in path)
    heartbeat_path = "health/poller/latest.json"
    assert pq.read_table(io.BytesIO(bucket.blobs[bus_path].data)).to_pylist()[0]["vehicle_type"] == EXPECTED_BUS_TYPE
    assert pq.read_table(io.BytesIO(bucket.blobs[tram_path].data)).to_pylist()[0]["vehicle_type"] == EXPECTED_TRAM_TYPE
    assert bucket.blobs[heartbeat_path].content_type == "application/json"
    assert bucket.blobs["health/poller/public/live.json"].content_type == "application/json"


def test_main_uploads_seeded_spool_and_removes_it(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = FakeBucket()
    spool_dir = tmp_path / "seeded-spool"
    config = _config(spool_dir=spool_dir)
    buffers = poller._empty_buffers(config)
    buffers["bus"][datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)].append(
        _gps_row(time=datetime(2026, 1, 15, 10, 5, tzinfo=UTC))
    )
    poller._save_spool(config, buffers)

    class FakeClient:
        def bucket(self, name: str) -> FakeBucket:
            assert name == "ztm-analytics-bucket"
            return bucket

    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("POLLER_SPOOL_DIR", str(spool_dir))
    monkeypatch.setattr("sys.argv", ["poller.py", "--once"])
    monkeypatch.setattr(poller, "_poll_api", lambda *_args: [])
    monkeypatch.setattr(poller.storage, "Client", FakeClient)

    assert poller.main() == 0

    bus_path = next(path for path in bucket.blobs if "/vehicle_type=bus/" in path)
    assert pq.read_table(io.BytesIO(bucket.blobs[bus_path].data)).num_rows == 1
    assert not (spool_dir / poller.SPOOL_FILE_NAME).exists()


def test_main_flushes_after_spool_cap_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bucket = FakeBucket()

    def fake_poll_api(
        _session: object, _config: poller.Config, vehicle_type: poller.VehicleType
    ) -> list[poller.GpsRow]:
        return [_gps_row(time=datetime.now(UTC), vehicle_type=vehicle_type.id)]

    class FakeClient:
        def bucket(self, name: str) -> FakeBucket:
            assert name == "ztm-analytics-bucket"
            return bucket

    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setenv("POLLER_SPOOL_DIR", str(tmp_path / "tiny-spool"))
    monkeypatch.setenv("POLLER_SPOOL_MAX_BYTES", "1")
    monkeypatch.setattr("sys.argv", ["poller.py", "--once"])
    monkeypatch.setattr(poller, "_poll_api", fake_poll_api)
    monkeypatch.setattr(poller.storage, "Client", FakeClient)

    with pytest.raises(RuntimeError, match="POLLER_SPOOL_MAX_BYTES"):
        poller.main()

    assert any("/vehicle_type=bus/" in path for path in bucket.blobs)
    assert not any("/vehicle_type=tram/" in path for path in bucket.blobs)


def test_heartbeat_payload_reports_degraded_and_down_states() -> None:
    updated_at = datetime(2026, 1, 15, 12, tzinfo=UTC)
    config = _config()
    states = {
        "bus": poller.PollState("bus"),
        "tram": poller.PollState("tram"),
    }

    poller._update_poll_state(
        states["bus"],
        poller.PollResult("bus", updated_at, succeeded=True, accepted_rows=HEARTBEAT_ACCEPTED_ROWS, dropped_stale=1),
    )
    poller._update_poll_state(
        states["tram"], poller.PollResult("tram", updated_at, succeeded=False, error_type="request_error")
    )

    payload = poller._heartbeat_payload(config, states, updated_at)

    assert payload["status"] == "degraded"
    assert payload["updated_at"] == "2026-01-15T12:00:00Z"
    assert payload["vehicle_types"]["bus"]["last_accepted_rows"] == HEARTBEAT_ACCEPTED_ROWS
    assert payload["vehicle_types"]["bus"]["last_dropped_stale_rows"] == 1
    assert payload["vehicle_types"]["tram"]["consecutive_failures"] == 1
    assert payload["vehicle_types"]["tram"]["last_error_type"] == "request_error"

    poller._update_poll_state(
        states["bus"], poller.PollResult("bus", updated_at, succeeded=False, error_type="request_error")
    )

    assert poller._heartbeat_payload(config, states, updated_at)["status"] == "down"

    poller._update_poll_state(
        states["bus"], poller.PollResult("bus", updated_at + timedelta(seconds=10), succeeded=True)
    )
    poller._update_poll_state(
        states["tram"], poller.PollResult("tram", updated_at + timedelta(seconds=10), succeeded=True)
    )

    recovered_payload = poller._heartbeat_payload(config, states, updated_at + timedelta(seconds=10))
    assert recovered_payload["status"] == "ok"
    assert recovered_payload["vehicle_types"]["bus"]["consecutive_failures"] == 0
    assert recovered_payload["vehicle_types"]["bus"]["last_error_type"] is None


def test_write_heartbeat_uploads_private_and_public_gcs_json() -> None:
    bucket = FakeBucket()
    config = _config()
    states = {"bus": poller.PollState("bus"), "tram": poller.PollState("tram")}
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    for state in states.values():
        poller._update_poll_state(state, poller.PollResult(state.vehicle_type_name, now, succeeded=True))

    assert poller._write_heartbeat(cast("storage.Bucket", bucket), config, states) is True

    private = bucket.blobs["health/poller/latest.json"]
    public = bucket.blobs["health/poller/public/live.json"]
    assert private.content_type == public.content_type == "application/json"
    assert json.loads(private.data)["status"] == "ok"
    assert public.cache_control == "no-cache"
    assert json.loads(public.data)["version"] == 1


def test_public_status_payload_is_an_allowlist_with_utc_z_timestamps() -> None:
    attempted = datetime(2026, 1, 15, 12, 0, 43, tzinfo=timezone(timedelta(hours=1)))
    updated_at = datetime(2026, 1, 15, 11, 1, 5, tzinfo=UTC)
    states = {"tram": poller.PollState("tram"), "bus": poller.PollState("bus")}
    poller._update_poll_state(
        states["bus"],
        poller.PollResult(
            "bus",
            attempted,
            succeeded=True,
            accepted_rows=HEARTBEAT_ACCEPTED_ROWS,
            parsed_rows=HEARTBEAT_ACCEPTED_ROWS + 3,
            dropped_stale=3,
            accepted_vehicle_count=7,
            accepted_line_count=4,
        ),
    )

    payload = poller._public_status_payload(_config(), states, updated_at)

    assert payload == {
        "version": 1,
        "updated_at": "2026-01-15T11:01:05Z",
        "poll_interval_seconds": 10,
        "heartbeat_interval_seconds": 60,
        "vehicle_types": {
            "bus": {
                "last_attempt_at": "2026-01-15T11:00:43Z",
                "last_success_at": "2026-01-15T11:00:43Z",
                "consecutive_failures": 0,
                "fresh_vehicles": 7,
                "fresh_lines": 4,
                "error_side": None,
                "error_category": None,
            },
            "tram": {
                "last_attempt_at": None,
                "last_success_at": None,
                "consecutive_failures": 0,
                "fresh_vehicles": None,
                "fresh_lines": None,
                "error_side": None,
                "error_category": None,
            },
        },
    }


def test_public_status_payload_keeps_last_success_counts_after_failure() -> None:
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    state = poller.PollState("bus")
    poller._update_poll_state(
        state, poller.PollResult("bus", now, succeeded=True, accepted_vehicle_count=7, accepted_line_count=4)
    )
    poller._update_poll_state(
        state, poller.PollResult("bus", now + timedelta(seconds=10), succeeded=False, error_type="request_error")
    )

    bus = poller._public_status_payload(_config(), {"bus": state}, now)["vehicle_types"]["bus"]

    assert bus["consecutive_failures"] == 1
    assert bus["last_attempt_at"] == "2026-01-15T12:00:10Z"
    assert bus["last_success_at"] == "2026-01-15T12:00:00Z"
    assert (bus["fresh_vehicles"], bus["fresh_lines"]) == (7, 4)
    assert "last_error_type" not in bus


def test_write_heartbeat_returns_false_when_upload_fails() -> None:
    class FailingBlob:
        def upload_from_string(self, _data: bytes, content_type: str) -> None:
            assert content_type == "application/json"
            raise GoogleAPIError("transient failure")

    class FailingBucket:
        def blob(self, _path: str) -> FailingBlob:
            return FailingBlob()

    states = {"bus": poller.PollState("bus"), "tram": poller.PollState("tram")}

    assert poller._write_heartbeat(cast("storage.Bucket", FailingBucket()), _config(), states) is False


def test_live_vehicles_payload_keeps_latest_fresh_ping_per_vehicle() -> None:
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    bus = poller.PollState("bus")
    tram = poller.PollState("tram")
    old, recent = now - timedelta(seconds=40), now - timedelta(seconds=10)
    poller._update_poll_state(
        bus,
        poller.PollResult(
            "bus",
            now,
            succeeded=True,
            rows=(
                _gps_row(old),
                {**_gps_row(recent), "Lat": 52.25},
                {**_gps_row(now - timedelta(seconds=301)), "VehicleNumber": "9999"},
            ),
        ),
    )
    poller._update_poll_state(
        tram, poller.PollResult("tram", now, succeeded=True, rows=({**_gps_row(recent, 2), "Lines": "17"},))
    )

    payload = poller._live_vehicles_payload(_config(), {"tram": tram, "bus": bus}, now)

    assert payload == {
        "version": 1,
        "updated_at": "2026-01-15T12:00:00Z",
        "columns": ["mode", "line", "brigade", "vehicle", "lat", "lon", "time"],
        "vehicles": [
            ["bus", "187", "01", "1234", 52.25, 21.0122, int(recent.timestamp())],
            ["tram", "17", "01", "1234", 52.2297, 21.0122, int(recent.timestamp())],
        ],
    }


def test_live_vehicles_payload_matches_shared_contract() -> None:
    contract = json.loads(LIVE_VEHICLES_CONTRACT.read_text())
    payload = poller._live_vehicles_payload(_config(), {}, datetime(2026, 1, 15, 12, tzinfo=UTC))

    assert contract["gcs_object"] == poller.DEFAULT_LIVE_VEHICLES_GCS_PATH
    assert set(payload) == set(contract["fields"])
    assert payload["version"] == contract["version"]
    assert payload["columns"] == list(contract["vehicle_columns"])


def test_live_vehicles_survive_failed_polls_until_they_age_out() -> None:
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    state = poller.PollState("bus")
    poller._update_poll_state(state, poller.PollResult("bus", now, succeeded=True, rows=(_gps_row(now),)))
    poller._update_poll_state(state, poller.PollResult("bus", now, succeeded=False, error_type="request_error"))

    assert len(poller._live_vehicles_payload(_config(), {"bus": state}, now + timedelta(seconds=60))["vehicles"]) == 1
    assert poller._live_vehicles_payload(_config(), {"bus": state}, now + timedelta(seconds=301))["vehicles"] == []


def test_write_live_vehicles_uploads_gzip_json_without_blocking_polls() -> None:
    bucket = FakeBucket()
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    state = poller.PollState("bus")
    poller._update_poll_state(state, poller.PollResult("bus", now, succeeded=True, rows=(_gps_row(now),)))

    assert poller._write_live_vehicles(cast("storage.Bucket", bucket), _config(), {"bus": state}, now) is True

    blob = bucket.blobs["health/poller/public/vehicles.json.gz"]
    assert (blob.content_type, blob.cache_control, blob.timeout, blob.retry) == (
        "application/gzip",
        "no-cache",
        5,
        None,
    )
    assert json.loads(gzip.decompress(blob.data))["vehicles"][0][:4] == ["bus", "187", "01", "1234"]


def test_live_vehicles_upload_failure_is_logged_not_raised() -> None:
    bucket = FakeBucket(fail_upload_paths={"health/poller/public/vehicles.json.gz"})
    states = {"bus": poller.PollState("bus")}

    assert poller._write_live_vehicles(cast("storage.Bucket", bucket), _config(), states, datetime.now(UTC)) is False


def test_handle_uploads_publishes_live_vehicles_every_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = FakeBucket()
    monkeypatch.setattr(poller, "_flush_vehicle_buffers", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(poller, "_save_spool", lambda *_args: None)
    runtime = poller.RuntimeState(
        session=cast("requests.Session", object()),
        bucket=cast("storage.Bucket", bucket),
        config=_config(),
        buffers={},
        poll_states={"bus": poller.PollState("bus")},
        stop_requested=lambda: False,
        last_partial_flush=100.0,
        last_heartbeat=100.0,
    )

    poller._handle_uploads(runtime, 101.0)

    assert set(bucket.blobs) == {"health/poller/public/vehicles.json.gz"}


def test_public_upload_failure_does_not_fail_private_heartbeat() -> None:
    bucket = FakeBucket(fail_upload_paths={"health/poller/public/live.json"})
    states = {"bus": poller.PollState("bus"), "tram": poller.PollState("tram")}

    assert poller._write_heartbeat(cast("storage.Bucket", bucket), _config(), states) is True
    assert json.loads(bucket.blobs["health/poller/latest.json"].data)["status"] == "starting"
    assert bucket.blobs["health/poller/public/live.json"].data == b""


def test_private_upload_failure_still_attempts_public_status() -> None:
    bucket = FakeBucket(fail_upload_paths={"health/poller/latest.json"})
    states = {"bus": poller.PollState("bus"), "tram": poller.PollState("tram")}

    assert poller._write_heartbeat(cast("storage.Bucket", bucket), _config(), states) is False
    assert json.loads(bucket.blobs["health/poller/public/live.json"].data)["version"] == 1


def test_main_returns_failure_when_shutdown_flush_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeClient:
        def bucket(self, name: str) -> FakeBucket:
            assert name == "ztm-analytics-bucket"
            return FakeBucket()

    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setattr("sys.argv", ["poller.py", "--once"])
    monkeypatch.setattr(poller, "_poll_api", lambda *_args: [])
    monkeypatch.setattr(poller.storage, "Client", FakeClient)
    monkeypatch.setattr(poller, "_flush_vehicle_buffers", lambda *_args, **kwargs: not kwargs.get("flush_all"))

    assert poller.main() == 1


def test_main_retries_partial_flush_after_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeClient:
        def bucket(self, name: str) -> FakeBucket:
            assert name == "ztm-analytics-bucket"
            return FakeBucket()

    stop_checks = iter([False, False, True])
    flush_results = iter([False, True])
    flush_calls = []

    def fake_flush_vehicle_buffers(*_args: object, **kwargs: object) -> bool:
        flush_calls.append(kwargs)
        if kwargs.get("flush_all"):
            return True
        return next(flush_results)

    monkeypatch.setenv("ZTM_API_TOKEN", "token")
    monkeypatch.setattr("sys.argv", ["poller.py"])
    monkeypatch.setattr(poller, "_build_signal_handler", lambda: lambda: next(stop_checks))
    monkeypatch.setattr(poller.time, "monotonic", iter([1000.0, 1001.0]).__next__)
    monkeypatch.setattr(poller, "_sleep_remaining", lambda *_args: None)
    monkeypatch.setattr(poller, "_poll_api", lambda *_args: [])
    monkeypatch.setattr(poller.storage, "Client", FakeClient)
    monkeypatch.setattr(poller, "_flush_vehicle_buffers", fake_flush_vehicle_buffers)

    assert poller.main() == 0
    partial_flush_calls = [call for call in flush_calls if not call.get("flush_all")]
    assert len(partial_flush_calls) == EXPECTED_RETRY_FLUSH_CALLS


def test_sleep_remaining_handles_deadline_crossing(monkeypatch: pytest.MonkeyPatch) -> None:
    # The old loop checks at 100.999, then calculates a negative sleep at 101.001.
    clock = iter([100.0, 100.0, 100.999, 101.001])
    sleeps: list[float] = []
    monkeypatch.setattr(poller.time, "monotonic", lambda: next(clock, 101.001))
    monkeypatch.setattr(poller.time, "sleep", sleeps.append)

    poller._sleep_remaining(1.0, 100.0, lambda: False)

    assert sleeps
    assert all(0.0 < duration <= EXPECTED_MAX_SLEEP_SECONDS for duration in sleeps)


@pytest.mark.parametrize("now", [101.0, 102.0])
def test_sleep_remaining_skips_expired_interval(monkeypatch: pytest.MonkeyPatch, now: float) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(poller.time, "monotonic", lambda: now)
    monkeypatch.setattr(poller.time, "sleep", sleeps.append)

    poller._sleep_remaining(1.0, 100.0, lambda: False)

    assert sleeps == []


def test_sleep_remaining_uses_bounded_chunks_until_original_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    now = 100.25
    sleeps: list[float] = []

    def fake_sleep(duration: float) -> None:
        nonlocal now
        sleeps.append(duration)
        now += duration

    monkeypatch.setattr(poller.time, "monotonic", lambda: now)
    monkeypatch.setattr(poller.time, "sleep", fake_sleep)

    poller._sleep_remaining(1.0, 100.0, lambda: False)

    assert sleeps == [EXPECTED_MAX_SLEEP_SECONDS, 0.25]


@pytest.mark.parametrize("chunks_before_stop", [0, 1])
def test_sleep_remaining_honors_stop_request(monkeypatch: pytest.MonkeyPatch, chunks_before_stop: int) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(poller.time, "monotonic", lambda: 100.0)
    monkeypatch.setattr(poller.time, "sleep", sleeps.append)

    poller._sleep_remaining(10.0, 100.0, lambda: len(sleeps) >= chunks_before_stop)

    assert sleeps == [EXPECTED_MAX_SLEEP_SECONDS] * chunks_before_stop


def test_poll_vehicle_type_failure_does_not_block_next_vehicle(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime.now(UTC)
    buffers = {"bus": defaultdict(list), "tram": defaultdict(list)}

    def fake_poll_api(
        _session: object, _config: poller.Config, vehicle_type: poller.VehicleType
    ) -> list[poller.GpsRow]:
        if vehicle_type.name == "bus":
            raise poller.requests.ConnectionError("blocked")
        return [_gps_row(time=now, vehicle_type=vehicle_type.id)]

    monkeypatch.setattr(poller, "_poll_api", fake_poll_api)

    for vehicle_type in poller.VEHICLE_TYPES:
        poller._poll_vehicle_type(
            cast("requests.Session", object()), _config(), vehicle_type, buffers[vehicle_type.name]
        )

    assert buffers["bus"] == {}
    assert sum(len(rows) for rows in buffers["tram"].values()) == 1


def test_poll_vehicle_type_buffers_only_fresh_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime.now(UTC)
    buffers: dict[datetime, list[poller.GpsRow]] = defaultdict(list)
    rows = [
        _gps_row(time=now - timedelta(minutes=6)),
        _gps_row(time=now),
        _gps_row(time=now + timedelta(minutes=2)),
    ]

    monkeypatch.setattr(poller, "_poll_api", lambda *_args: rows)

    poller._poll_vehicle_type(cast("requests.Session", object()), _config(), poller.VehicleType(1, "bus"), buffers)

    assert [row for buffered_rows in buffers.values() for row in buffered_rows] == [rows[1]]


def test_spool_round_trips_buffered_rows(tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path)
    buffer_hour = datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)
    row = _gps_row(time=datetime(2026, 1, 15, 10, 5, tzinfo=UTC))
    buffers = poller._empty_buffers(config)
    buffers["bus"][buffer_hour].append(row)

    poller._save_spool(config, buffers)

    restored = poller._load_spool(config)
    assert restored["bus"] == {buffer_hour: [row]}
    assert restored["tram"] == {}


def test_load_spool_rejects_malformed_json(tmp_path: Path) -> None:
    (tmp_path / poller.SPOOL_FILE_NAME).write_text("{broken", encoding="utf-8")

    with pytest.raises(RuntimeError, match="spool is unreadable"):
        poller._load_spool(_config(spool_dir=tmp_path))


@pytest.mark.parametrize("hour", ["2026-01-15T11:00:00", "2026-01-15T11:30:00+01:00"])
def test_load_spool_rejects_invalid_buffer_hour(tmp_path: Path, hour: str) -> None:
    payload = {"version": 1, "vehicle_types": {"bus": {hour: []}}}
    (tmp_path / poller.SPOOL_FILE_NAME).write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(RuntimeError, match="spool has invalid contents"):
        poller._load_spool(_config(spool_dir=tmp_path))


def test_load_spool_rejects_naive_gps_timestamp(tmp_path: Path) -> None:
    row = poller._gps_row_to_spool(_gps_row())
    row["Time"] = "2026-01-15T10:05:00"
    payload = {"version": 1, "vehicle_types": {"bus": {"2026-01-15T11:00:00+01:00": [row]}}}
    (tmp_path / poller.SPOOL_FILE_NAME).write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(RuntimeError, match="spool has invalid contents"):
        poller._load_spool(_config(spool_dir=tmp_path))


@pytest.mark.parametrize(
    "payload",
    [
        {"version": 1},
        {"version": 1, "vehicle_types": {"bus": []}},
    ],
)
def test_load_spool_rejects_invalid_vehicle_sections(tmp_path: Path, payload: dict[str, object]) -> None:
    (tmp_path / poller.SPOOL_FILE_NAME).write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(RuntimeError, match="spool has invalid contents"):
        poller._load_spool(_config(spool_dir=tmp_path))


def test_restart_restores_legacy_snapshot_and_appended_polls(tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path)
    buffer_hour = datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)
    spooled, bus, tram = (
        _gps_row(time=datetime(2026, 1, 15, 10, minute, tzinfo=UTC), vehicle_type=vehicle_type)
        for minute, vehicle_type in ((5, 1), (6, 1), (7, 2))
    )
    # Exactly what releases before the journal wrote.
    legacy = {"version": 1, "vehicle_types": {"bus": {buffer_hour.isoformat(): [poller._gps_row_to_spool(spooled)]}}}
    (tmp_path / poller.SPOOL_FILE_NAME).write_text(json.dumps(legacy), encoding="utf-8")
    poller._append_spool(config, "bus", (bus,))
    poller._append_spool(config, "tram", (tram,))

    restored = poller._load_spool(config)

    assert restored == {"bus": {buffer_hour: [spooled, bus]}, "tram": {buffer_hour: [tram]}}
    assert poller._load_spool(config) == restored


def test_append_spool_does_not_rewrite_spooled_rows(tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path)
    buffers = poller._empty_buffers(config)
    buffers["bus"][datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)].append(_gps_row())
    poller._save_spool(config, buffers)
    snapshot = (tmp_path / poller.SPOOL_FILE_NAME).stat()

    poller._append_spool(config, "bus", (_gps_row(),))
    one_poll = (tmp_path / poller.SPOOL_JOURNAL_NAME).stat().st_size
    poller._append_spool(config, "bus", (_gps_row(),))

    after = (tmp_path / poller.SPOOL_FILE_NAME).stat()
    assert (after.st_ino, after.st_mtime_ns) == (snapshot.st_ino, snapshot.st_mtime_ns)
    assert (tmp_path / poller.SPOOL_JOURNAL_NAME).stat().st_size == 2 * one_poll


def test_load_spool_drops_only_a_torn_last_append(tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path)
    row = _gps_row(time=datetime(2026, 1, 15, 10, 5, tzinfo=UTC))
    poller._append_spool(config, "bus", (row,))
    with (tmp_path / poller.SPOOL_JOURNAL_NAME).open("ab") as stream:
        stream.write(b'{"rows":[{"Brig')

    assert poller._load_spool(config)["bus"] == {poller._hour_key(row["Time"]): [row]}

    poller._append_spool(config, "bus", (row,))
    assert poller._load_spool(config)["bus"] == {poller._hour_key(row["Time"]): [row, row]}


def test_load_spool_rejects_corrupt_journal_line(tmp_path: Path) -> None:
    (tmp_path / poller.SPOOL_JOURNAL_NAME).write_bytes(b"{broken\n")

    with pytest.raises(RuntimeError, match="spool has invalid contents"):
        poller._load_spool(_config(spool_dir=tmp_path))


def test_spool_cap_counts_snapshot_and_journal(tmp_path: Path) -> None:
    poller._append_spool(_config(spool_dir=tmp_path), "bus", (_gps_row(),))
    size = (tmp_path / poller.SPOOL_JOURNAL_NAME).stat().st_size
    config = _config(spool_dir=tmp_path, spool_max_bytes=2 * size - 1)

    with pytest.raises(RuntimeError, match="POLLER_SPOOL_MAX_BYTES"):
        poller._append_spool(config, "bus", (_gps_row(),))


def test_partial_flush_compacts_the_spool_only_when_rows_were_uploaded(tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path)
    now = datetime.now(UTC)
    old, recent = _gps_row(time=now - timedelta(minutes=10)), _gps_row(time=now)
    buffers = poller._empty_buffers(config)
    for row in (old, recent):
        buffers["bus"][poller._hour_key(row["Time"])].append(row)
    poller._append_spool(config, "bus", (old, recent))
    journal = tmp_path / poller.SPOOL_JOURNAL_NAME

    def flush(bucket: object) -> None:
        runtime = poller.RuntimeState(
            session=cast("requests.Session", object()),
            bucket=cast("storage.Bucket", bucket),
            config=config,
            buffers=buffers,
            poll_states={},
            stop_requested=lambda: False,
            last_partial_flush=-config.partial_flush_interval_seconds,
            last_heartbeat=0.0,
        )
        poller._handle_uploads(runtime, 0.0)

    class OfflineBucket(FakeBucket):
        def blob(self, path: str) -> FakeBlob:
            raise GoogleAPIError(path)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(poller, "_write_live_vehicles", lambda *_args: True)
        flush(OfflineBucket())
        assert journal.exists()
        assert not (tmp_path / poller.SPOOL_FILE_NAME).exists()

        flush(FakeBucket())
    assert not journal.exists()
    assert poller._load_spool(config)["bus"] == {poller._hour_key(now): [recent]}


def test_save_spool_removes_file_when_buffers_empty(tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path)
    buffers = poller._empty_buffers(config)
    buffers["bus"][datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)].append(_gps_row())
    poller._save_spool(config, buffers)
    poller._append_spool(config, "bus", (_gps_row(),))

    buffers["bus"].clear()
    poller._save_spool(config, buffers)

    assert list(tmp_path.iterdir()) == []


def test_save_spool_rejects_snapshots_over_cap(tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path, spool_max_bytes=1)
    buffers = poller._empty_buffers(config)
    buffers["bus"][datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)].append(_gps_row())

    with pytest.raises(RuntimeError, match="POLLER_SPOOL_MAX_BYTES"):
        poller._save_spool(config, buffers)


def test_flush_shutdown_keeps_spool_after_upload_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    config = _config(spool_dir=tmp_path)
    buffers = poller._empty_buffers(config)
    buffer_hour = datetime(2026, 1, 15, 11, tzinfo=poller.WARSAW_TZ)
    row = _gps_row(time=datetime(2026, 1, 15, 10, 5, tzinfo=UTC))
    buffers["bus"][buffer_hour].append(row)

    def fake_upload_hour(
        _upload_context: poller.UploadContext,
        _buffer_hour: datetime,
        _rows: list[poller.GpsRow],
    ) -> None:
        raise GoogleAPIError("transient failure")

    monkeypatch.setattr(poller, "_upload_hour", fake_upload_hour)

    assert poller._flush_shutdown(cast("storage.Bucket", FakeBucket()), config, buffers) is False

    restored = poller._load_spool(config)
    assert restored["bus"] == {buffer_hour: [row]}


def test_dockerfile_defines_local_worker_healthcheck() -> None:
    dockerfile = DOCKERFILE.read_text()

    assert "COPY healthcheck.sh ./" in dockerfile
    assert "chmod +x entrypoint.sh healthcheck.sh" in dockerfile
    assert (
        'HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 CMD ["./healthcheck.sh"]' in dockerfile
    )


class _StubHttpResponse:
    def __init__(
        self,
        status_code: int = 200,
        *,
        text: str = "",
        headers: dict[str, str] | None = None,
        json_payload: object = None,
        reason: str = "Error",
    ) -> None:
        self.status_code = status_code
        self.text = text
        self.content = text.encode("utf-8")
        self.headers = headers or {}
        self._json_payload = json_payload
        self.reason = reason

    def raise_for_status(self) -> None:
        if self.status_code >= 400:  # noqa: PLR2004
            raise requests.HTTPError(f"{self.status_code} {self.reason}", response=cast("requests.Response", self))

    def json(self) -> object:
        if self._json_payload is not None:
            return self._json_payload
        return json.loads(self.text)


class _FakeSocksProxyError(OSError):
    """Mimics PySocks ProxyConnectionError wrapped inside requests.ConnectionError."""


class _ProxyConnectionError(OSError):
    """Mimics PySocks ProxyConnectionError by class name."""


def test_layer1_classifies_proxy_errors_and_does_not_misclassify_socks_read_timeout() -> None:
    proxy = "socks5h://127.0.0.1:1055"
    config = _config(api_proxy=proxy)

    class _RaiseSession:
        def __init__(self, exc: Exception) -> None:
            self.exc = exc

        def post(self, *_args: object, **_kwargs: object) -> object:
            raise self.exc

    for exc in (
        requests.exceptions.ProxyError("Cannot connect to proxy"),
        requests.ConnectionError("Failed to connect to 127.0.0.1:1055: Connection refused"),
        requests.ConnectionError(_ProxyConnectionError("SOCKS5 connection refused")),
        requests.ConnectionError(_FakeSocksProxyError("socks failure")),
    ):
        result = poller._poll_vehicle_type(
            cast("requests.Session", _RaiseSession(exc)),
            config,
            poller.VehicleType(1, "bus"),
            defaultdict(list),
        )
        assert (result.error_side, result.error_category) == ("local", "proxy_error")

    # A read timeout through SOCKSHTTPSConnectionPool to dane.um.warszawa.pl is NOT a proxy refusal.
    timeout_exc = requests.ReadTimeout(
        "SOCKSHTTPSConnectionPool(host='dane.um.warszawa.pl', port=443): Read timed out."
    )
    timeout_result = poller._poll_vehicle_type(
        cast("requests.Session", _RaiseSession(timeout_exc)),
        config,
        poller.VehicleType(1, "bus"),
        defaultdict(list),
    )
    assert (timeout_result.error_side, timeout_result.error_category) == ("unknown", "unknown")


@pytest.mark.parametrize(
    ("response", "expected_error_type", "expected"),
    [
        (
            _StubHttpResponse(503, text="Service Unavailable", reason="Service Unavailable"),
            "request_error",
            ("upstream", "upstream_http_5xx"),
        ),
        (
            _StubHttpResponse(500, text="Internal Server Error", reason="Internal Server Error"),
            "request_error",
            ("upstream", "upstream_http_5xx"),
        ),
        (
            _StubHttpResponse(
                404,
                text="<html><title>Niedostępność serwisu</title><body>Aktualnie prowadzone są prace serwisowe</body></html>",
                headers={"Content-Type": "text/html; charset=utf-8"},
                reason="Not Found",
            ),
            "request_error",
            ("upstream", "upstream_maintenance"),
        ),
        (
            _StubHttpResponse(
                200,
                text="<!doctype html><html><title>Niedostępność serwisu</title><p>prace serwisowe</p></html>",
                headers={"Content-Type": "text/html"},
                reason="OK",
            ),
            "malformed_json",
            ("upstream", "upstream_maintenance"),
        ),
        (
            _StubHttpResponse(
                404,
                text='{"error":"not found"}',
                headers={"Content-Type": "application/json"},
                reason="Not Found",
            ),
            "request_error",
            ("contract", "endpoint_not_found"),
        ),
        (
            _StubHttpResponse(404, text="<html><body>Not Found</body></html>", headers={"Content-Type": "text/html"}),
            "request_error",
            ("unknown", "unknown"),
        ),
        (
            _StubHttpResponse(401, text='{"error":"unauthorized"}', headers={"Content-Type": "application/json"}),
            "request_error",
            ("local", "auth_error"),
        ),
        (
            _StubHttpResponse(403, text="Forbidden"),
            "request_error",
            ("ambiguous", "blocked_or_rate_limited"),
        ),
        (
            _StubHttpResponse(429, text="Too Many Requests"),
            "request_error",
            ("ambiguous", "blocked_or_rate_limited"),
        ),
    ],
)
def test_layer1_classifies_http_and_maintenance_responses(
    response: _StubHttpResponse,
    expected_error_type: str,
    expected: tuple[str, str],
) -> None:
    class _Session:
        def post(self, *_args: object, **_kwargs: object) -> _StubHttpResponse:
            return response

    result = poller._poll_vehicle_type(
        cast("requests.Session", _Session()),
        _config(),
        poller.VehicleType(1, "bus"),
        defaultdict(list),
    )

    assert result.succeeded is False
    assert result.error_type == expected_error_type
    assert (result.error_side, result.error_category) == expected


def test_zero_triangulation_probes_when_healthy_or_legacy_succeeds() -> None:
    get_urls: list[str] = []

    class _HealthyPrimarySession(FakeSession):
        def get(self, url: str, **_kwargs: object) -> FakeEgressResponse:
            get_urls.append(url)
            raise AssertionError("no probes allowed when primary succeeds")

    config = _config()
    states = {vt.name: poller.PollState(vt.name) for vt in config.vehicle_types}
    triangulation = poller.TriangulationState()
    poller._poll_vehicle_types(
        cast("requests.Session", _HealthyPrimarySession()), config, poller._empty_buffers(config), states
    )
    poller._maybe_triangulate(cast("requests.Session", _HealthyPrimarySession()), config, states, triangulation)
    assert get_urls == []
    assert all(s.last_error_side is None and s.last_error_category is None for s in states.values())

    class _LegacySucceedsSession:
        def post(self, *_args: object, **_kwargs: object) -> _StubHttpResponse:
            return _StubHttpResponse(
                404,
                text="<html><title>Niedostępność serwisu</title></html>",
                headers={"Content-Type": "text/html"},
            )

        def get(self, url: str, **_kwargs: object) -> _StubHttpResponse:
            get_urls.append(url)
            assert url == poller.LEGACY_API_URL
            return _StubHttpResponse(200, json_payload=FakeResponse().json())

    legacy_config = replace(_config(), legacy_api_key="legacy-secret")
    legacy_states = {vt.name: poller.PollState(vt.name) for vt in legacy_config.vehicle_types}
    legacy_session = cast("requests.Session", _LegacySucceedsSession())
    poller._poll_vehicle_types(legacy_session, legacy_config, poller._empty_buffers(legacy_config), legacy_states)
    poller._maybe_triangulate(legacy_session, legacy_config, legacy_states, poller.TriangulationState())
    assert get_urls == [poller.LEGACY_API_URL, poller.LEGACY_API_URL]
    assert all(s.consecutive_failures == 0 and s.last_error_side is None for s in legacy_states.values())


@pytest.mark.parametrize(
    ("api_action", "egress_action", "portal_action", "expected", "expect_portal_probe"),
    [
        (
            lambda: (_ for _ in ()).throw(requests.Timeout("timed out")),
            lambda: _StubHttpResponse(200, json_payload={"country": "DE"}),
            lambda: _StubHttpResponse(200, text="<html>portal</html>"),
            ("local", "egress_error"),
            False,
        ),
        (
            lambda: (_ for _ in ()).throw(requests.ConnectionError("dns failure")),
            lambda: (_ for _ in ()).throw(requests.Timeout("egress timed out")),
            lambda: _StubHttpResponse(200, text="<html>portal</html>"),
            ("local", "egress_error"),
            False,
        ),
        (
            lambda: (_ for _ in ()).throw(requests.Timeout("timed out")),
            lambda: (_ for _ in ()).throw(requests.exceptions.ProxyError("proxy refused")),
            lambda: _StubHttpResponse(200, text="<html>portal</html>"),
            ("local", "proxy_error"),
            False,
        ),
        (
            lambda: (_ for _ in ()).throw(requests.Timeout("timed out")),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: (_ for _ in ()).throw(requests.ConnectionError("refused")),
            ("upstream", "upstream_unreachable"),
            True,
        ),
        (
            lambda: _StubHttpResponse(404, text="<html>Not Found</html>", headers={"Content-Type": "text/html"}),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: _StubHttpResponse(
                200,
                text="<html><title>Niedostępność serwisu</title><p>prace serwisowe</p></html>",
                headers={"Content-Type": "text/html"},
            ),
            ("upstream", "upstream_maintenance"),
            True,
        ),
        (
            lambda: _StubHttpResponse(404, text="<html>Not Found</html>", headers={"Content-Type": "text/html"}),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: _StubHttpResponse(502, text="Bad Gateway"),
            ("upstream", "upstream_http_5xx"),
            True,
        ),
        (
            lambda: _StubHttpResponse(404, text="<html>Not Found</html>", headers={"Content-Type": "text/html"}),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: _StubHttpResponse(
                200, text="<html><title>Otwarte Dane</title></html>", headers={"Content-Type": "text/html"}
            ),
            ("contract", "endpoint_not_found"),
            True,
        ),
        (
            lambda: _StubHttpResponse(401, text="Unauthorized"),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: _StubHttpResponse(
                200, text="<html><title>Otwarte Dane</title></html>", headers={"Content-Type": "text/html"}
            ),
            ("local", "auth_error"),
            True,
        ),
        (
            lambda: _StubHttpResponse(401, text="Unauthorized"),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: _StubHttpResponse(
                200, text="<html><title>Niedostępność serwisu</title></html>", headers={"Content-Type": "text/html"}
            ),
            ("upstream", "upstream_maintenance"),
            True,
        ),
        (
            lambda: _StubHttpResponse(403, text="Forbidden"),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: _StubHttpResponse(200, text="<html>portal</html>", headers={"Content-Type": "text/html"}),
            ("ambiguous", "blocked_or_rate_limited"),
            True,
        ),
        (
            lambda: _StubHttpResponse(429, text="Too Many Requests"),
            lambda: _StubHttpResponse(200, json_payload={"country": "PL"}),
            lambda: _StubHttpResponse(200, text="<html>portal</html>", headers={"Content-Type": "text/html"}),
            ("ambiguous", "blocked_or_rate_limited"),
            True,
        ),
        (
            lambda: _StubHttpResponse(403, text="Forbidden"),
            lambda: _StubHttpResponse(200, json_payload={"country": "NL"}),
            lambda: _StubHttpResponse(200, text="<html>portal</html>", headers={"Content-Type": "text/html"}),
            ("local", "egress_error"),
            False,
        ),
    ],
)
def test_layer2_triangulation_runs_at_threshold_and_classifies(
    api_action: object,
    egress_action: object,
    portal_action: object,
    expected: tuple[str, str],
    expect_portal_probe: bool,
) -> None:
    proxy = "socks5h://127.0.0.1:1055"
    config = _config(api_proxy=proxy, egress_check_url=EGRESS_CHECK_URL)
    probe_calls: list[tuple[str, dict[str, str] | None]] = []

    class _Session:
        def post(self, *_args: object, **_kwargs: object) -> object:
            return cast("poller.Callable[[], object]", api_action)()

        def get(self, url: str, *, timeout: float, proxies: dict[str, str] | None) -> object:
            assert timeout == EXPECTED_TIMEOUT_SECONDS
            probe_calls.append((url, proxies))
            if url == EGRESS_CHECK_URL:
                return cast("poller.Callable[[], object]", egress_action)()
            if url == poller.UPSTREAM_PORTAL_URL:
                return cast("poller.Callable[[], object]", portal_action)()
            raise AssertionError(f"unexpected URL: {url}")

    states = {vt.name: poller.PollState(vt.name) for vt in config.vehicle_types}
    triangulation = poller.TriangulationState()
    buffers = poller._empty_buffers(config)

    # First two failures stay below the threshold: zero triangulation probes.
    session = cast("requests.Session", _Session())
    for _ in range(2):
        poller._poll_vehicle_types(session, config, buffers, states)
        poller._maybe_triangulate(session, config, states, triangulation)
    assert probe_calls == []

    # Third failure triggers Layer 2 triangulation once for both modes.
    poller._poll_vehicle_types(session, config, buffers, states)
    poller._maybe_triangulate(session, config, states, triangulation)
    expected_urls = [EGRESS_CHECK_URL, poller.UPSTREAM_PORTAL_URL] if expect_portal_probe else [EGRESS_CHECK_URL]
    assert [url for url, _ in probe_calls] == expected_urls
    assert all(proxies == {"http": proxy, "https": proxy} for _, proxies in probe_calls)
    for state in states.values():
        assert (state.last_error_side, state.last_error_category) == expected


def test_layer2_triangulation_honors_cooldown_and_resets_cached_verdict_on_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [100.0]
    monkeypatch.setattr(poller.time, "monotonic", lambda: clock[0])
    egress_country = ["PL"]
    portal_fails = [True]
    api_succeeds = [False]
    probe_urls: list[str] = []

    class _Session:
        def post(self, *_args: object, **_kwargs: object) -> object:
            if api_succeeds[0]:
                return FakeResponse()
            raise requests.Timeout("timed out")

        def get(self, url: str, **_kwargs: object) -> object:
            probe_urls.append(url)
            if url == EGRESS_CHECK_URL:
                return _StubHttpResponse(200, json_payload={"country": egress_country[0]})
            if portal_fails[0]:
                raise requests.ConnectionError("unreachable")
            return _StubHttpResponse(200, text="<html>ok</html>", headers={"Content-Type": "text/html"})

    config = _config(egress_check_url=EGRESS_CHECK_URL)
    states = {vt.name: poller.PollState(vt.name) for vt in config.vehicle_types}
    triangulation = poller.TriangulationState()
    buffers = poller._empty_buffers(config)

    session = cast("requests.Session", _Session())
    for _ in range(3):
        poller._poll_vehicle_types(session, config, buffers, states)
        poller._maybe_triangulate(session, config, states, triangulation)
    assert len(probe_urls) == 2  # noqa: PLR2004
    assert states["bus"].last_error_category == "upstream_unreachable"

    # Within cooldown: no new probe, cached verdict preserved.
    clock[0] += 60.0
    egress_country[0] = "DE"
    poller._poll_vehicle_types(session, config, buffers, states)
    poller._maybe_triangulate(session, config, states, triangulation)
    assert len(probe_urls) == 2  # noqa: PLR2004
    assert states["bus"].last_error_category == "upstream_unreachable"

    # After cooldown: re-probe runs and updates verdict.
    clock[0] += poller.TRIANGULATION_COOLDOWN_SECONDS
    poller._poll_vehicle_types(session, config, buffers, states)
    poller._maybe_triangulate(session, config, states, triangulation)
    assert len(probe_urls) == 3  # noqa: PLR2004
    assert (states["bus"].last_error_side, states["bus"].last_error_category) == ("local", "egress_error")

    # Full recovery clears error state and cached probe verdict, while keeping cooldown timestamp.
    api_succeeds[0] = True
    poller._poll_vehicle_types(session, config, buffers, states)
    poller._maybe_triangulate(session, config, states, triangulation)
    assert states["bus"].last_error_side is None
    assert states["bus"].last_error_category is None
    assert triangulation.last_probe is None
    assert triangulation.last_probe_monotonic is not None


def test_layer2_skips_probes_when_layer1_is_definitive() -> None:
    class _MaintenanceSession:
        def post(self, *_args: object, **_kwargs: object) -> _StubHttpResponse:
            return _StubHttpResponse(
                404,
                text="<html><title>Niedostępność serwisu</title></html>",
                headers={"Content-Type": "text/html"},
            )

        def get(self, *_args: object, **_kwargs: object) -> object:
            raise AssertionError("Layer 2 probe should not run when Layer 1 is already definitive")

    config = _config()
    states = {vt.name: poller.PollState(vt.name) for vt in config.vehicle_types}
    triangulation = poller.TriangulationState()
    session = cast("requests.Session", _MaintenanceSession())
    for _ in range(4):
        poller._poll_vehicle_types(session, config, poller._empty_buffers(config), states)
        poller._maybe_triangulate(session, config, states, triangulation)
    assert all(
        (s.last_error_side, s.last_error_category) == ("upstream", "upstream_maintenance") for s in states.values()
    )


def test_partial_outage_attributes_upstream_partial_with_zero_probes() -> None:
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)

    class _PartialSession:
        def post(self, _url: str, *, json: dict[str, int], **_kwargs: object) -> object:
            if json["type"] == 1:
                return FakeResponse()
            raise requests.Timeout("tram timed out")

        def get(self, *_args: object, **_kwargs: object) -> object:
            raise AssertionError("no Layer 2 probes while another mode is healthy")

    config = _config()
    states = {vt.name: poller.PollState(vt.name) for vt in config.vehicle_types}
    triangulation = poller.TriangulationState()
    session = cast("requests.Session", _PartialSession())
    for _ in range(4):
        poller._poll_vehicle_types(session, config, poller._empty_buffers(config), states)
        poller._maybe_triangulate(session, config, states, triangulation)

    private = poller._heartbeat_payload(config, states, now)
    public = poller._public_status_payload(config, states, now)
    assert private["status"] == "degraded"
    for payload in (private, public):
        vts = cast("dict[str, dict[str, object]]", payload["vehicle_types"])
        assert (vts["bus"]["error_side"], vts["bus"]["error_category"]) == (None, None)
        assert (vts["tram"]["error_side"], vts["tram"]["error_category"]) == ("upstream", "upstream_partial")

    # Once bus also fails, tram is no longer a partial outage.
    poller._update_poll_state(states["bus"], poller.PollResult("bus", now, succeeded=False, error_type="request_error"))
    both_down = cast(
        "dict[str, dict[str, object]]", poller._public_status_payload(config, states, now)["vehicle_types"]
    )
    assert both_down["tram"]["error_category"] != "upstream_partial"


def test_legacy_fallback_failure_classifies_without_leaking_key() -> None:
    legacy_value = "legacy-key-999"

    class _Legacy503Session:
        def post(self, *_args: object, **_kwargs: object) -> _StubHttpResponse:
            return _StubHttpResponse(404, text="<html>Not Found</html>", headers={"Content-Type": "text/html"})

        def get(self, *_args: object, **_kwargs: object) -> _StubHttpResponse:
            return _StubHttpResponse(503, text="Service Unavailable", reason="Service Unavailable")

    config = replace(_config(), legacy_api_key=legacy_value)
    result = poller._poll_vehicle_type(
        cast("requests.Session", _Legacy503Session()), config, poller.VehicleType(1, "bus"), defaultdict(list)
    )
    assert (result.error_side, result.error_category) == ("upstream", "upstream_http_5xx")

    class _LegacyProxyFailSession:
        def post(self, *_args: object, **_kwargs: object) -> object:
            raise requests.Timeout("primary timed out")

        def get(self, *_args: object, **_kwargs: object) -> object:
            raise requests.ConnectionError(f"127.0.0.1:1055 refused for {poller.LEGACY_API_URL}?apikey={legacy_value}")

    with pytest.raises(requests.exceptions.ProxyError) as exc_info:
        poller._poll_api(cast("requests.Session", _LegacyProxyFailSession()), config, poller.VehicleType(1, "bus"))
    assert legacy_value not in str(exc_info.value)
    assert exc_info.value.__cause__ is None

    proxy_result = poller._poll_vehicle_type(
        cast("requests.Session", _LegacyProxyFailSession()), config, poller.VehicleType(1, "bus"), defaultdict(list)
    )
    assert (proxy_result.error_side, proxy_result.error_category) == ("local", "proxy_error")


def test_public_status_enforces_privacy_allowlist_for_error_fields() -> None:
    now = datetime(2026, 1, 15, 12, tzinfo=UTC)
    state = poller.PollState("bus")
    state.consecutive_failures = 4
    state.last_error_type = "request_error"
    state.last_error_side = "socks5h://127.0.0.1:1055 internal-host"
    state.last_error_category = "ProxyError: https://dane.um.warszawa.pl/?apikey=secret"

    public = poller._public_status_payload(_config(), {"bus": state}, now)
    serialized = json.dumps(public)
    bus = cast("dict[str, dict[str, object]]", public["vehicle_types"])["bus"]

    assert bus["error_side"] == "unknown"
    assert bus["error_category"] == "unknown"
    assert "last_error_type" not in bus
    assert "127.0.0.1" not in serialized
    assert "secret" not in serialized
    assert "dane.um.warszawa.pl" not in serialized


def _config(
    api_proxy: str | None = None,
    *,
    require_polish_egress: bool = False,
    egress_check_url: str = "https://ipinfo.io/json",
    spool_dir: Path | None = None,
    spool_max_bytes: int = poller.DEFAULT_SPOOL_MAX_BYTES,
) -> poller.Config:
    return poller.Config(
        api_token="token",
        vehicle_types=poller.VEHICLE_TYPES,
        gcs_bucket="bucket",
        gcs_prefix="raw/gps",
        poll_interval_seconds=10,
        api_timeout_seconds=5,
        api_proxy=api_proxy,
        max_ping_age_seconds=300,
        future_ping_tolerance_seconds=60,
        partial_flush_interval_seconds=900,
        flush_lag_seconds=300,
        heartbeat_gcs_path="health/poller/latest.json",
        heartbeat_interval_seconds=60,
        require_polish_egress=require_polish_egress,
        egress_check_url=egress_check_url,
        spool_dir=spool_dir or Path("ztm-poller-spool-test"),
        spool_max_bytes=spool_max_bytes,
        run_once=False,
        no_upload=False,
    )


def _upload_context(bucket: storage.Bucket | None = None) -> poller.UploadContext:
    return poller.UploadContext(
        bucket=cast("storage.Bucket", bucket or FakeBucket()),
        config=_config(),
        vehicle_type_name="bus",
    )


def _gps_row(time: datetime | None = None, vehicle_type: int = 1) -> poller.GpsRow:
    return {
        "Lines": "187",
        "Brigade": "01",
        "Lat": 52.2297,
        "Lon": 21.0122,
        "Time": time or datetime(2026, 1, 15, 10, tzinfo=UTC),
        "VehicleNumber": "1234",
        "vehicle_type": vehicle_type,
    }


class FakeBlob:
    def __init__(self, *, raise_precondition_failed: bool = False, fail_upload: bool = False) -> None:
        self.data = b""
        self.content_type = ""
        self.cache_control: str | None = None
        self.fail_upload = fail_upload
        self.if_generation_match: int | None = None
        self.raise_precondition_failed = raise_precondition_failed

    def upload_from_file(self, file_obj: io.BytesIO, content_type: str, if_generation_match: int | None = None) -> None:
        self.if_generation_match = if_generation_match
        if self.raise_precondition_failed:
            raise PreconditionFailed("already exists")
        self.data = file_obj.read()
        self.content_type = content_type

    def upload_from_string(
        self, data: bytes, content_type: str, timeout: float | None = None, retry: object = "default"
    ) -> None:
        self.timeout, self.retry = timeout, retry
        if self.fail_upload:
            raise GoogleAPIError("simulated upload failure")
        self.data = data
        self.content_type = content_type


class FakeBucket:
    def __init__(self, *, raise_precondition_failed: bool = False, fail_upload_paths: set[str] | None = None) -> None:
        self.raise_precondition_failed = raise_precondition_failed
        self.fail_upload_paths = fail_upload_paths or set()
        self.blob_obj = FakeBlob(raise_precondition_failed=raise_precondition_failed)
        self.path: str | None = None
        self.blobs: dict[str, FakeBlob] = {}

    def blob(self, path: str) -> FakeBlob:
        self.path = path
        self.blob_obj = FakeBlob(
            raise_precondition_failed=self.raise_precondition_failed, fail_upload=path in self.fail_upload_paths
        )
        self.blobs[path] = self.blob_obj
        return self.blob_obj


class FakeResponse:
    def __init__(self, country: str = "PL") -> None:
        self.country = country

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, list[dict[str, object]]]:
        return {
            "result": [
                {
                    "Lines": "187",
                    "Brigade": "01",
                    "Lat": 52.2297,
                    "Lon": 21.0122,
                    "Time": "2026-01-15 12:00:00",
                    "VehicleNumber": "1234",
                }
            ]
        }


class FakeEgressResponse:
    def __init__(self, country: str) -> None:
        self.country = country

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, str]:
        return {"country": self.country}


class FakeSession:
    expected_proxies: ClassVar[dict[str, str] | None] = None
    expected_egress_proxies: ClassVar[dict[str, str] | None] = None
    seen_vehicle_type_ids: ClassVar[list[int]] = []
    egress_country: ClassVar[str] = "PL"

    def __init__(self) -> None:
        self.requested_egress_url: str | None = None

    def get(self, url: str, *, timeout: float, proxies: dict[str, str] | None) -> FakeEgressResponse:
        self.requested_egress_url = url
        assert url in {"https://ipinfo.io/json", EGRESS_CHECK_URL}
        assert timeout == EXPECTED_TIMEOUT_SECONDS
        assert proxies == self.expected_egress_proxies
        return FakeEgressResponse(self.egress_country)

    def post(
        self,
        _url: str,
        *,
        headers: dict[str, str],
        json: dict[str, int],
        timeout: float,
        proxies: dict[str, str] | None,
    ) -> FakeResponse:
        assert headers == {"Authorization": "token"}
        assert json["type"] in {1, 2}
        self.seen_vehicle_type_ids.append(json["type"])
        assert timeout == EXPECTED_TIMEOUT_SECONDS
        assert proxies == self.expected_proxies
        return FakeResponse()


def _fail_if_called() -> None:
    raise AssertionError("GCS client should not be initialized")
