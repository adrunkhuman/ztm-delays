from __future__ import annotations

import json
import os
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from serving_export_config import (
    EXPORT_SOURCE_MODE,
    EXPORT_VERSION,
    MART_TABLES,
    POLLER_HEARTBEAT_GCS_PATH,
    POLLER_HEARTBEAT_STALE_SECONDS,
)
from ztm_airflow_common import BIGQUERY_MARTS_DATASET, GCP_PROJECT

if TYPE_CHECKING:
    from pathlib import Path

    from google.cloud import storage
    from serving_export_config import ExportMetadataInput


def build_export_metadata(metadata_input: ExportMetadataInput) -> dict[str, object]:
    """Assemble the JSON metadata sidecar describing a published serving export."""
    config = metadata_input.config
    source_stats = metadata_input.source_stats
    exported_at = metadata_input.exported_at
    return {
        "export_id": config.export_id,
        "export_version": EXPORT_VERSION,
        "source_mode": EXPORT_SOURCE_MODE,
        "exported_at": exported_at.isoformat(),
        "last_export_at": exported_at.isoformat(),
        "source_project": GCP_PROJECT,
        "source_dataset": BIGQUERY_MARTS_DATASET,
        "duckdb_path": str(config.output_dir / config.output_filename),
        "duckdb_file_size_bytes": metadata_input.duckdb_size_bytes,
        "source_size_bytes": sum(stat.size_bytes for stat in source_stats),
        "source_row_count": sum(stat.row_count for stat in source_stats),
        "exported_table_count": len(MART_TABLES),
        "poller_status": metadata_input.poller_status or _unknown_poller_status("not_collected"),
        "semantic_validation": metadata_input.semantic_validation
        or {
            "status": "unknown",
            "checked_dates": [],
            "warning_count": 0,
            "warnings_truncated": False,
            "warnings": [],
        },
        "tables": [asdict(stat) for stat in source_stats],
    }


def poller_status(storage_client: storage.Client, now: datetime, bucket_name: str) -> dict[str, object]:
    """Read and sanitize the latest poller heartbeat from GCS."""
    return _poller_heartbeat_status(storage_client, now, bucket_name)


def write_metadata_file(path: Path, metadata: dict[str, object]) -> None:
    """Atomically write a JSON metadata or manifest file via a sibling temporary path."""
    temp_path = path.with_suffix(f"{path.suffix}.tmp")
    temp_path.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temp_path.replace(path)


def restore_metadata_file(path: Path, previous_metadata: bytes | None) -> None:
    """Restore previous sidecar bytes or remove the new sidecar after a failed swap."""
    if previous_metadata is None:
        path.unlink(missing_ok=True)
        return
    temp_path = path.with_suffix(f"{path.suffix}.restore.tmp")
    temp_path.write_bytes(previous_metadata)
    temp_path.replace(path)


def _poller_heartbeat_status(storage_client: storage.Client, now: datetime, bucket_name: str) -> dict[str, object]:
    path = os.getenv("POLLER_HEARTBEAT_GCS_PATH", POLLER_HEARTBEAT_GCS_PATH).strip("/")
    try:
        payload = json.loads(storage_client.bucket(bucket_name).blob(path).download_as_bytes().decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        return _unknown_poller_status(type(exc).__name__)

    if not isinstance(payload, dict):
        return _unknown_poller_status("invalid_payload")

    updated_at = _string_or_none(payload.get("updated_at"))
    heartbeat_time = _parse_utc_datetime(updated_at)
    if heartbeat_time is None:
        return _unknown_poller_status("invalid_updated_at")

    status = _safe_status(payload.get("status"))
    if now.astimezone(UTC) - heartbeat_time > timedelta(seconds=POLLER_HEARTBEAT_STALE_SECONDS):
        status = "stale"

    vehicle_types = _poller_vehicle_statuses(payload.get("vehicle_types"))
    return {
        "status": status,
        "updated_at": updated_at,
        "last_success_at": _latest_vehicle_success_at(vehicle_types),
        "stale_after_seconds": POLLER_HEARTBEAT_STALE_SECONDS,
        "vehicle_types": vehicle_types,
    }


def _unknown_poller_status(error_type: str) -> dict[str, object]:
    return {
        "status": "unknown",
        "updated_at": None,
        "last_success_at": None,
        "stale_after_seconds": POLLER_HEARTBEAT_STALE_SECONDS,
        "vehicle_types": {},
        "error_type": error_type,
    }


def _poller_vehicle_statuses(raw_vehicle_types: object) -> dict[str, dict[str, object]]:
    if not isinstance(raw_vehicle_types, dict):
        return {}

    statuses: dict[str, dict[str, object]] = {}
    for mode in ("bus", "tram"):
        raw_status = raw_vehicle_types.get(mode)
        if not isinstance(raw_status, dict):
            continue
        statuses[mode] = {
            "last_success_at": _string_or_none(raw_status.get("last_success_at")),
            "last_accepted_rows": _int_or_zero(raw_status.get("last_accepted_rows")),
            "consecutive_failures": _int_or_zero(raw_status.get("consecutive_failures")),
            "last_error_type": _string_or_none(raw_status.get("last_error_type")),
        }
    return statuses


def _latest_vehicle_success_at(vehicle_types: dict[str, dict[str, object]]) -> str | None:
    success_times = [
        success_at for status in vehicle_types.values() if isinstance(success_at := status.get("last_success_at"), str)
    ]
    return max(success_times) if success_times else None


def _safe_status(value: object) -> str:
    if value in {"ok", "starting", "degraded", "down"}:
        return str(value)
    return "unknown"


def _parse_utc_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _string_or_none(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _int_or_zero(value: object) -> int:
    return value if isinstance(value, int) else 0
