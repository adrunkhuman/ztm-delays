"""Minimal GTFS-RT snapshot schema and row normalization helpers."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import pyarrow as pa

WARSAW_TZ = ZoneInfo("Europe/Warsaw")

SNAPSHOT_SCHEMA = pa.schema(
    [
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("vehicle_number", pa.string()),
        pa.field("line", pa.string()),
        pa.field("brigade", pa.string()),
        pa.field("rt_trip_id", pa.string()),
    ]
)

_TRIP_ID_DATE_PREFIX = re.compile(r"^(\d{4}-\d{2}-\d{2}):")


@dataclass(frozen=True, slots=True)
class SnapshotRow:
    """One minimal GTFS-RT vehicle observation."""

    timestamp: datetime
    vehicle_number: str
    line: str | None
    brigade: str | None
    rt_trip_id: str | None

    def sort_key(self) -> tuple[datetime, str, str, str, str]:
        return (
            self.timestamp.astimezone(UTC),
            self.vehicle_number,
            self.line or "",
            self.brigade or "",
            self.rt_trip_id or "",
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp": self.timestamp.astimezone(UTC),
            "vehicle_number": self.vehicle_number,
            "line": self.line,
            "brigade": self.brigade,
            "rt_trip_id": self.rt_trip_id,
        }


def normalize_str(value: str | None) -> str | None:
    """Trim whitespace and coerce empty strings to None."""
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def normalize_brigade(value: str | None) -> str | None:
    """Normalize brigade strings to match ztm_matcher (strip leading zeros on numeric prefixes)."""
    cleaned = normalize_str(value)
    if cleaned is None:
        return None
    return cleaned.lstrip("0") or "0"


def parse_trip_id_service_date(trip_id: str | None) -> date | None:
    """Extract the YYYY-MM-DD service date prefix from an mkuran.pl Warsaw trip_id."""
    if not trip_id:
        return None
    match = _TRIP_ID_DATE_PREFIX.match(trip_id)
    if match is None:
        return None
    try:
        return date.fromisoformat(match.group(1))
    except ValueError:
        return None


def deduplicate_and_sort(rows: Sequence[SnapshotRow]) -> list[SnapshotRow]:
    """Deduplicate identical observations and sort deterministically for compact Parquet encoding."""
    unique = {
        SnapshotRow(
            timestamp=row.timestamp.astimezone(UTC),
            vehicle_number=row.vehicle_number,
            line=row.line,
            brigade=row.brigade,
            rt_trip_id=row.rt_trip_id,
        )
        for row in rows
    }
    return sorted(unique, key=SnapshotRow.sort_key)


def rows_to_table(rows: Sequence[SnapshotRow]) -> pa.Table:
    """Convert normalized rows into an Arrow table conforming to SNAPSHOT_SCHEMA."""
    ordered = deduplicate_and_sort(rows)
    return pa.Table.from_pylist([row.to_dict() for row in ordered], schema=SNAPSHOT_SCHEMA)


def rows_digest(rows: Sequence[SnapshotRow]) -> str:
    """Return a deterministic 12-hex-char content digest for idempotent part naming."""
    ordered = deduplicate_and_sort(rows)
    hasher = hashlib.sha256()
    for row in ordered:
        payload = (
            f"{row.timestamp.astimezone(UTC).isoformat()}\t"
            f"{row.vehicle_number}\t"
            f"{row.line or ''}\t"
            f"{row.brigade or ''}\t"
            f"{row.rt_trip_id or ''}\n"
        )
        hasher.update(payload.encode("utf-8"))
    return hasher.hexdigest()[:12]
