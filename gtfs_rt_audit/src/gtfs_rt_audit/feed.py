"""Fetch and parse mkuran.pl Warsaw GTFS-RT vehicle position feeds."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import requests
from google.transit import gtfs_realtime_pb2

from gtfs_rt_audit.schema import SnapshotRow, normalize_brigade, normalize_str

DEFAULT_FEED_URL = "https://mkuran.pl/gtfs/warsaw/vehicles.pb"
DEFAULT_USER_AGENT = "ztm-delays-gtfs-rt-audit/0.1"


@dataclass(frozen=True, slots=True)
class FetchResult:
    """Outcome of a single GTFS-RT HTTP fetch."""

    rows: list[SnapshotRow]
    feed_timestamp: datetime | None
    etag: str | None
    not_modified: bool = False


def parse_vehicle_id(vehicle_id: str | None) -> tuple[str | None, str | None]:
    """Parse mkuran.pl vehicle.id values formatted as 'V/{line}/{brigade}'."""
    cleaned = normalize_str(vehicle_id)
    if cleaned is None:
        return None, None
    parts = cleaned.split("/")
    if len(parts) == 3 and parts[0] == "V":
        return normalize_str(parts[1]), normalize_brigade(parts[2])
    return None, None


def parse_trip_id_metadata(trip_id: str | None) -> tuple[str | None, str | None]:
    """Fallback extraction of (line, brigade) from 'YYYY-MM-DD:{line}:{service}:{brigade}:{hhmm}'."""
    cleaned = normalize_str(trip_id)
    if cleaned is None:
        return None, None
    parts = cleaned.split(":")
    if len(parts) == 5:
        return normalize_str(parts[1]), normalize_brigade(parts[3])
    return None, None


def parse_feed_bytes(
    payload: bytes,
    *,
    fallback_timestamp: datetime | None = None,
) -> tuple[datetime | None, list[SnapshotRow]]:
    """Parse a serialized GTFS-RT FeedMessage protobuf into minimal SnapshotRow records.

    Verified against https://mkuran.pl/gtfs/warsaw/vehicles.pb:
    - entity.vehicle.vehicle.label holds the fleet vehicle_number (e.g. '3238').
    - entity.vehicle.vehicle.id (and entity.id) holds 'V/{line}/{brigade}' (route_id is empty).
    - entity.vehicle.trip.trip_id holds the mkuran.pl static GTFS trip_id (or empty if unmatched).
    - entity.vehicle.timestamp holds the GPS ping epoch seconds; falls back to header.timestamp.
    """
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(payload)

    feed_ts: datetime | None = None
    if feed.HasField("header") and feed.header.timestamp:
        feed_ts = datetime.fromtimestamp(int(feed.header.timestamp), tz=UTC)

    default_ts = feed_ts or (fallback_timestamp.astimezone(UTC) if fallback_timestamp is not None else None)
    rows: list[SnapshotRow] = []

    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        vehicle = entity.vehicle

        raw_vehicle_id = vehicle.vehicle.id if vehicle.HasField("vehicle") else entity.id
        raw_label = vehicle.vehicle.label if vehicle.HasField("vehicle") else ""
        vehicle_number = normalize_str(raw_label)
        if vehicle_number is None:
            candidate_id = normalize_str(raw_vehicle_id)
            if candidate_id is not None and candidate_id.isdigit():
                vehicle_number = candidate_id
        if vehicle_number is None:
            continue

        if vehicle.timestamp:
            obs_ts = datetime.fromtimestamp(int(vehicle.timestamp), tz=UTC)
        elif default_ts is not None:
            obs_ts = default_ts
        else:
            continue

        rt_trip_id = normalize_str(vehicle.trip.trip_id) if vehicle.HasField("trip") else None
        route_id = normalize_str(vehicle.trip.route_id) if vehicle.HasField("trip") else None

        id_line, id_brigade = parse_vehicle_id(raw_vehicle_id or entity.id)
        trip_line, trip_brigade = parse_trip_id_metadata(rt_trip_id)

        line = route_id or id_line or trip_line
        brigade = id_brigade or trip_brigade

        rows.append(
            SnapshotRow(
                timestamp=obs_ts,
                vehicle_number=vehicle_number,
                line=line,
                brigade=brigade,
                rt_trip_id=rt_trip_id,
            )
        )

    return feed_ts, rows


def fetch_feed(
    url: str = DEFAULT_FEED_URL,
    *,
    session: requests.Session | None = None,
    timeout_seconds: float = 15.0,
    etag: str | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
) -> FetchResult:
    """Fetch and parse a GTFS-RT protobuf feed with optional ETag conditional GET."""
    headers = {"User-Agent": user_agent}
    if etag:
        headers["If-None-Match"] = etag

    http = session or requests
    response = http.get(url, headers=headers, timeout=timeout_seconds)
    if response.status_code == 304:
        return FetchResult(rows=[], feed_timestamp=None, etag=response.headers.get("ETag") or etag, not_modified=True)
    response.raise_for_status()

    feed_ts, rows = parse_feed_bytes(response.content, fallback_timestamp=datetime.now(UTC))
    return FetchResult(
        rows=rows,
        feed_timestamp=feed_ts,
        etag=response.headers.get("ETag"),
        not_modified=False,
    )
