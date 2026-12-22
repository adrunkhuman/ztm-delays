from __future__ import annotations

import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from ztm_airflow_common import (
    GCS_BUCKET,
    GPS_MODELS_DATE_ASSET,
    SERVING_EXPORT_DIR,
    SERVING_EXPORT_FILENAME,
    SERVING_EXPORT_GCS_PREFIX,
    SERVING_EXPORT_MAX_BYTES,
)

EXPORT_VERSION = "alpha-1"
EXPORT_SOURCE_MODE = "current_pipeline_provisional"
EXPORT_ID_PATTERN = re.compile(r"^[0-9A-Za-z_.=-]+$")
EXPORT_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
POLLER_HEARTBEAT_GCS_PATH = "health/poller/latest.json"
POLLER_HEARTBEAT_STALE_SECONDS = 180
DUCKDB_MEMORY_LIMIT = "1GB"
DUCKDB_TEMP_DIRECTORY_LIMIT = "2GB"
DUCKDB_THREADS = 2
SEMANTIC_VALIDATION_TIMEOUT_SECONDS = 600
SEMANTIC_VALIDATION_MEMORY_LIMIT_MB = 4096
SEMANTIC_VALIDATION_TEMP_LIMIT_MB = 6144
SEMANTIC_VALIDATION_THREADS = 1
SEMANTIC_VALIDATION_MAX_REPORT_BYTES = 64 * 1024
SEMANTIC_VALIDATION_MAX_WARNINGS = 100
STAGING_RETENTION_DAYS = 3
PARTITIONED_STORE_MIN_FREE_BYTES = 5 * 1024 * 1024 * 1024
SEMANTIC_WARNING_FIELDS = {
    "serving_date_absent": {"code", "service_date"},
    "pipeline_status_mode_absent": {"code", "service_date", "mode"},
    "incomplete_gps_day": {"code", "service_date", "mode", "completeness_ratio"},
    "zero_service_coverage": {"code", "service_date", "mode", "expected_trips"},
}
MART_TABLES = (
    "dim_serving_date",
    "dim_serving_window_date",
    "dim_schedule_version",
    "dim_stop_group_current",
    "dim_stop_post_current",
    "fct_expected_stop_event",
    "mart_entity_daily_summary",
    "mart_entity_window_daily_summary",
    "mart_entity_rankings",
    "mart_entity_timeline_daily",
    "mart_hour_window_summary",
    "mart_line_course_stop_window",
    "mart_line_course_window",
    "mart_line_reliability_daily",
    "mart_line_trip_group_daily",
    "mart_line_window_summary",
    "mart_mode_window_summary",
    "mart_pipeline_status",
    "mart_pipeline_status_recent_summary",
    "mart_stop_group_line_group_window",
    "mart_stop_group_window_summary",
    "mart_stop_line_window_summary",
    "mart_stop_post_line_group_window",
    "mart_stop_post_window_summary",
    "mart_trip_daily",
    "mart_trip_line_daily",
    "mart_trip_mode_daily_summary",
    "mart_worst_delay_event",
)
GLOBAL_EXPORT_TABLES = (
    "dim_schedule_version",
    "dim_serving_date",
    "dim_stop_group_current",
    "dim_stop_post_current",
    "mart_pipeline_status_recent_summary",
)
SHARDED_EXPORT_TABLES = {
    "dim_serving_window_date": "source_end_date",
    "fct_expected_stop_event": "service_date",
    "mart_entity_daily_summary": "service_date",
    "mart_entity_rankings": "source_end_date",
    "mart_entity_timeline_daily": "service_date",
    "mart_entity_window_daily_summary": "source_end_date",
    "mart_hour_window_summary": "source_end_date",
    "mart_line_course_stop_window": "source_end_date",
    "mart_line_course_window": "source_end_date",
    "mart_line_reliability_daily": "service_date",
    "mart_line_trip_group_daily": "service_date",
    "mart_line_window_summary": "source_end_date",
    "mart_mode_window_summary": "source_end_date",
    "mart_pipeline_status": "service_date",
    "mart_stop_group_line_group_window": "source_end_date",
    "mart_stop_group_window_summary": "source_end_date",
    "mart_stop_line_window_summary": "source_end_date",
    "mart_stop_post_line_group_window": "source_end_date",
    "mart_stop_post_window_summary": "source_end_date",
    "mart_trip_daily": "service_date",
    "mart_trip_line_daily": "service_date",
    "mart_trip_mode_daily_summary": "service_date",
    "mart_worst_delay_event": "service_date",
}
if set(GLOBAL_EXPORT_TABLES) | set(SHARDED_EXPORT_TABLES) != set(MART_TABLES):
    raise RuntimeError("Global and sharded serving table groups must partition MART_TABLES")
if set(GLOBAL_EXPORT_TABLES) & set(SHARDED_EXPORT_TABLES):
    raise RuntimeError("Serving tables cannot be both global and sharded")
PARTITIONED_EXPORT_TABLES = {
    "dim_serving_window_date": "source_end_date",
    "fct_expected_stop_event": "service_date",
    "mart_entity_timeline_daily": "service_date",
    "mart_entity_window_daily_summary": "source_end_date",
    "mart_hour_window_summary": "source_end_date",
}
# Tables exported as a column subset, kept in sync with what the frontend reads. Views and tables
# select these columns by name because partitions cached before a subset change keep extra columns.
EXPORT_COLUMNS_BY_TABLE = {
    "fct_expected_stop_event": (
        "gtfs_snapshot_id",
        "service_date",
        "trip_id",
        "vehicle_number",
        "stop_sequence",
        "stop_id",
        "stop_group_id",
        "stop_post_code",
        "stop_name",
        "scheduled_arrival_time",
        "actual_arrival_time",
        "delay_seconds",
        "observation_status",
    ),
}
PARTITION_CACHE_MANIFEST = "_MANIFEST.json"
LOCAL_PARTITION_DIRECTORY = "parquet"
LOCAL_GENERATION_INACTIVE_MARKER = ".inactive"
LOCAL_GENERATION_PENDING_MARKER = ".pending"
DATE_RANGE_SQL_BY_TABLE = {
    "dim_serving_date": "service_date",
    "dim_serving_window_date": "source_end_date",
    "fct_expected_stop_event": "service_date",
    "mart_entity_daily_summary": "service_date",
    "mart_entity_window_daily_summary": "source_end_date",
    "mart_entity_rankings": "source_end_date",
    "mart_entity_timeline_daily": "service_date",
    "mart_hour_window_summary": "source_end_date",
    "mart_line_course_stop_window": "source_end_date",
    "mart_line_course_window": "source_end_date",
    "mart_line_reliability_daily": "service_date",
    "mart_line_trip_group_daily": "service_date",
    "mart_line_window_summary": "source_end_date",
    "mart_mode_window_summary": "source_end_date",
    "mart_pipeline_status": "service_date",
    "mart_stop_group_line_group_window": "source_end_date",
    "mart_stop_group_window_summary": "source_end_date",
    "mart_stop_line_window_summary": "source_end_date",
    "mart_stop_post_line_group_window": "source_end_date",
    "mart_stop_post_window_summary": "source_end_date",
    "mart_trip_daily": "service_date",
    "mart_trip_line_daily": "service_date",
    "mart_trip_mode_daily_summary": "service_date",
    "mart_worst_delay_event": "service_date",
}


@dataclass(frozen=True)
class ExportConfig:
    """Airflow conf/env settings that control where the serving artifact is published."""

    export_id: str
    output_dir: Path
    output_filename: str
    gcs_bucket: str
    gcs_prefix: str
    max_source_bytes: int
    max_duckdb_bytes: int
    cleanup_gcs_staging: bool
    partitioned_store: bool = False
    partitioned_store_min_free_bytes: int = PARTITIONED_STORE_MIN_FREE_BYTES
    partitioned_store_view_root: Path | None = None
    changed_partition_dates: tuple[str, ...] = ()
    validation_timeout_seconds: int = SEMANTIC_VALIDATION_TIMEOUT_SECONDS
    validation_memory_limit_mb: int = SEMANTIC_VALIDATION_MEMORY_LIMIT_MB
    validation_temp_limit_mb: int = SEMANTIC_VALIDATION_TEMP_LIMIT_MB
    validation_threads: int = SEMANTIC_VALIDATION_THREADS
    staging_retention_days: int = STAGING_RETENTION_DAYS


@dataclass(frozen=True)
class TableStats:
    """BigQuery source-table metadata recorded into the serving artifact."""

    table_name: str
    row_count: int
    size_bytes: int
    min_date: str | None = None
    max_date: str | None = None
    date_count: int | None = None


@dataclass(frozen=True)
class ExportResult:
    """Published serving artifact metadata returned to Airflow."""

    export_id: str
    duckdb_path: str
    metadata_path: str
    duckdb_size_bytes: int
    source_size_bytes: int
    source_row_count: int
    exported_table_count: int


@dataclass(frozen=True)
class StagingCleanupResult:
    """Summary of stale temporary GCS objects deleted after publication."""

    deleted_object_count: int
    deleted_bytes: int


@dataclass(frozen=True)
class DuckdbBuildInput:
    """Inputs needed to materialize the DuckDB file and embedded metadata."""

    parquet_paths_by_table: dict[str, list[Path]]
    source_stats: Sequence[TableStats]
    config: ExportConfig
    exported_at: datetime
    temp_directory: Path


@dataclass(frozen=True)
class ExportMetadataInput:
    """Inputs needed to build the serving export metadata sidecar payload."""

    config: ExportConfig
    source_stats: Sequence[TableStats]
    exported_at: datetime
    duckdb_size_bytes: int
    poller_status: dict[str, object] | None = None
    semantic_validation: dict[str, object] | None = None


def export_config(context: dict[str, object], now: datetime | None = None) -> ExportConfig:
    """Resolve and validate serving export settings from Airflow context and environment."""
    conf = getattr(context.get("dag_run"), "conf", None)
    if conf is None:
        conf = {}
    if not isinstance(conf, dict):
        raise TypeError("dag_serving_export config must be a dictionary")

    export_id = _string_config(conf, "export_id", _default_export_id(now or datetime.now(UTC)))
    if not EXPORT_ID_PATTERN.fullmatch(export_id):
        raise ValueError("export_id may contain only letters, numbers, dot, underscore, dash, and equals")

    output_dir = Path(_string_config(conf, "output_dir", os.getenv("SERVING_EXPORT_DIR", SERVING_EXPORT_DIR)))
    output_filename = _string_config(
        conf,
        "output_filename",
        os.getenv("SERVING_EXPORT_FILENAME", SERVING_EXPORT_FILENAME),
    )
    if Path(output_filename).name != output_filename:
        raise ValueError("output_filename must be a bare filename")
    gcs_prefix = _string_config(
        conf,
        "gcs_prefix",
        os.getenv("SERVING_EXPORT_GCS_PREFIX", SERVING_EXPORT_GCS_PREFIX),
    ).strip("/")
    if not gcs_prefix:
        raise ValueError("gcs_prefix must contain a non-slash path component")

    return ExportConfig(
        export_id=export_id,
        output_dir=output_dir,
        output_filename=output_filename,
        gcs_bucket=_string_config(conf, "gcs_bucket", os.getenv("GCS_BUCKET", GCS_BUCKET)),
        gcs_prefix=gcs_prefix,
        max_source_bytes=_int_config(
            conf,
            "max_source_bytes",
            os.getenv("SERVING_EXPORT_MAX_SOURCE_BYTES", str(SERVING_EXPORT_MAX_BYTES)),
        ),
        max_duckdb_bytes=_int_config(
            conf,
            "max_duckdb_bytes",
            os.getenv("SERVING_EXPORT_MAX_DUCKDB_BYTES", str(SERVING_EXPORT_MAX_BYTES)),
        ),
        cleanup_gcs_staging=_bool_config(conf, "cleanup_gcs_staging", True),
        partitioned_store=_bool_config(
            conf,
            "partitioned_store",
            os.getenv("SERVING_EXPORT_PARTITIONED_STORE", "false").lower() == "true",
        ),
        partitioned_store_min_free_bytes=_int_config(
            conf,
            "partitioned_store_min_free_bytes",
            os.getenv("SERVING_EXPORT_PARTITIONED_STORE_MIN_FREE_BYTES", str(PARTITIONED_STORE_MIN_FREE_BYTES)),
        ),
        partitioned_store_view_root=Path(
            _string_config(
                conf,
                "partitioned_store_view_root",
                os.getenv("SERVING_EXPORT_PARTITIONED_STORE_VIEW_ROOT", "/serving"),
            )
        ),
        changed_partition_dates=_changed_partition_dates(context, conf),
        validation_timeout_seconds=_int_config(
            conf,
            "validation_timeout_seconds",
            os.getenv("SERVING_EXPORT_VALIDATION_TIMEOUT_SECONDS", str(SEMANTIC_VALIDATION_TIMEOUT_SECONDS)),
        ),
        validation_memory_limit_mb=_int_config(
            conf,
            "validation_memory_limit_mb",
            os.getenv("SERVING_EXPORT_VALIDATION_MEMORY_LIMIT_MB", str(SEMANTIC_VALIDATION_MEMORY_LIMIT_MB)),
        ),
        validation_temp_limit_mb=_int_config(
            conf,
            "validation_temp_limit_mb",
            os.getenv("SERVING_EXPORT_VALIDATION_TEMP_LIMIT_MB", str(SEMANTIC_VALIDATION_TEMP_LIMIT_MB)),
        ),
        validation_threads=_int_config(
            conf,
            "validation_threads",
            os.getenv("SERVING_EXPORT_VALIDATION_THREADS", str(SEMANTIC_VALIDATION_THREADS)),
        ),
        staging_retention_days=_int_config(
            conf,
            "staging_retention_days",
            os.getenv("SERVING_EXPORT_STAGING_RETENTION_DAYS", str(STAGING_RETENTION_DAYS)),
        ),
    )


def _changed_partition_dates(context: dict[str, object], conf: dict[str, object]) -> tuple[str, ...]:
    configured_dates = _date_list_config(conf, "changed_partition_dates")
    configured_date = _date_config(
        conf,
        "changed_partition_date",
        os.getenv("SERVING_EXPORT_CHANGED_PARTITION_DATE", ""),
    )
    if configured_dates and configured_date is not None:
        raise ValueError("changed_partition_dates and changed_partition_date cannot both be configured")
    if configured_dates:
        return configured_dates
    if configured_date is not None:
        return (configured_date,)
    return _asset_changed_partition_dates(context)


def _asset_changed_partition_dates(context: dict[str, object]) -> tuple[str, ...]:
    triggering_asset_events = context.get("triggering_asset_events")
    if not isinstance(triggering_asset_events, Mapping) or GPS_MODELS_DATE_ASSET not in triggering_asset_events:
        return ()

    asset_events = triggering_asset_events[GPS_MODELS_DATE_ASSET]
    if not isinstance(asset_events, Sequence) or isinstance(asset_events, (str, bytes)) or not asset_events:
        raise RuntimeError("dag_serving_export requires a GPS models asset event with processing_date")

    changed_partition_dates = []
    for asset_event in asset_events:
        extra = getattr(asset_event, "extra", None)
        if not isinstance(extra, dict):
            raise TypeError("dag_serving_export requires GPS models asset events with processing_date")
        event_dates = _date_list_config(extra, "changed_partition_dates")
        if not event_dates:
            processing_date = extra.get("processing_date")
            if not isinstance(processing_date, str) or not EXPORT_DATE_PATTERN.fullmatch(processing_date):
                raise RuntimeError("dag_serving_export requires GPS models asset events with processing_date")
            date.fromisoformat(processing_date)
            event_dates = (processing_date,)
        for partition_date in event_dates:
            if partition_date not in changed_partition_dates:
                changed_partition_dates.append(partition_date)
    return tuple(changed_partition_dates)


def _default_export_id(now: datetime) -> str:
    return now.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")


def _string_config(conf: dict[str, object], key: str, default: str) -> str:
    value = conf.get(key, default)
    if not isinstance(value, str) or not value.strip():
        raise TypeError(f"{key} must be a non-empty string")
    return value.strip()


def _int_config(conf: dict[str, object], key: str, default: str) -> int:
    value = conf.get(key, default)
    if isinstance(value, str):
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{key} must be a positive integer")
    return value


def _bool_config(conf: dict[str, object], key: str, default: bool) -> bool:
    value = conf.get(key, default)
    if not isinstance(value, bool):
        raise TypeError(f"{key} must be a boolean")
    return value


def _date_config(conf: dict[str, object], key: str, default: str) -> str | None:
    value = conf.get(key, default)
    if value in (None, ""):
        return None
    if not isinstance(value, str) or not EXPORT_DATE_PATTERN.fullmatch(value):
        raise ValueError(f"{key} must be an ISO date string")
    date.fromisoformat(value)
    return value


def _date_list_config(conf: dict[str, object], key: str) -> tuple[str, ...]:
    value = conf.get(key)
    if value in (None, []):
        return ()
    if not isinstance(value, list):
        raise TypeError(f"{key} must be a list of ISO date strings")

    dates = []
    for item in value:
        if not isinstance(item, str) or not EXPORT_DATE_PATTERN.fullmatch(item):
            raise ValueError(f"{key} must contain only ISO date strings")
        date.fromisoformat(item)
        if item not in dates:
            dates.append(item)
    return tuple(dates)
