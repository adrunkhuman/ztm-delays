"""Pinned GTFS ZIP loader and current/prior service-day selection."""

import csv
import hashlib
import io
import json
import math
import re
import zipfile
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from ztm_matcher.alignment import TERMINAL_RADIUS_METERS, _distance_meters, count_terminal_revisits
from ztm_matcher.errors import fail
from ztm_matcher.time import WARSAW, warsaw_scheduled_time

REQUIRED = {
    "trips.txt": {
        "trip_id",
        "route_id",
        "service_id",
        "trip_headsign",
        "direction_id",
        "block_id",
        "block_short_name",
        "shape_id",
    },
    "stop_times.txt": {
        "trip_id",
        "stop_id",
        "stop_sequence",
        "arrival_time",
        "departure_time",
        "pickup_type",
        "drop_off_type",
    },
    "stops.txt": {
        "stop_id",
        "stop_name",
        "stop_code",
        "stop_lat",
        "stop_lon",
        "stop_name_stem",
        "town_name",
    },
    "shapes.txt": {"shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"},
    "routes.txt": {"route_id", "route_short_name", "route_type"},
    "calendar_dates.txt": {"service_id", "date", "exception_type"},
}
MAX_GTFS_UNCOMPRESSED_BYTES = 640 * 1024 * 1024
MAX_GTFS_ROWS = 1_800_000
ENDPOINT_SLICE_TOLERANCE_METERS = 15.0
SNAPSHOT_ID_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z_([0-9a-f]{12})$")


@dataclass(frozen=True, slots=True)
class ShapeRevisitQuery:
    """Endpoint coordinates and technical-leg trim flags for one shape revisit check."""

    origin_lat: float
    origin_lon: float
    destination_lat: float
    destination_lon: float
    trim_origin: bool = False
    trim_destination: bool = False


@dataclass(frozen=True, slots=True)
class StopTime:
    """Normalized fields needed from one selected stop_times.txt row."""

    stop_id: str
    stop_sequence: int
    arrival_time_seconds: int
    departure_time_seconds: int
    pickup_type: int
    drop_off_type: int
    stop_service_class: str


@dataclass(frozen=True, slots=True)
class StopInfo:
    """Compact validated stop metadata, including ranking-zone lineage."""

    stop_name: str
    stop_lat: float
    stop_lon: float
    zone_id: str | None
    effective_zone_id: str | None


@dataclass(frozen=True, slots=True)
class Trip:
    """Normalized fields needed from one selected trips.txt row."""

    trip_id: str
    line: str
    service_id: str
    trip_headsign: str
    direction_id: int
    block_id: str | None
    block_short_name: str | None
    brigade: str
    shape_id: str


@dataclass(frozen=True, slots=True)
class Snapshot:
    """Validated snapshot rows with explicit lineage."""

    snapshot_id: str
    sha256: str
    trips: list[Trip]
    stop_times: dict[str, list[StopTime]]
    stops: dict[str, StopInfo]
    routes: dict[str, dict[str, Any]]
    active: set[tuple[str, date]]


def _string(value: str | None) -> str:
    return (value or "").strip()


def _integer(value: str | None, label: str) -> int:
    try:
        return int(_string(value))
    except ValueError as exc:
        raise fail("invalid_data", f"invalid integer {label}={value!r}", 12) from exc


def _seconds(value: str | None, label: str) -> int:
    parts = _string(value).split(":")
    if len(parts) != 3:
        raise fail("invalid_data", f"invalid GTFS time {label}={value!r}", 12)
    try:
        hours, minutes, seconds = map(int, parts)
    except ValueError as exc:
        raise fail("invalid_data", f"invalid GTFS time {label}={value!r}", 12) from exc
    if hours < 0 or not 0 <= minutes < 60 or not 0 <= seconds < 60:
        raise fail("invalid_data", f"invalid GTFS time {label}={value!r}", 12)
    return hours * 3600 + minutes * 60 + seconds


def _service_date(value: str | None) -> date:
    raw = _string(value)
    try:
        return datetime.strptime(raw, "%Y%m%d").date() if len(raw) == 8 and raw.isdigit() else date.fromisoformat(raw)
    except ValueError as exc:
        raise fail("invalid_data", f"invalid calendar date {raw!r}", 12) from exc


def _read_member(
    archive: zipfile.ZipFile,
    name: str,
    remaining_rows: int,
    predicate: Callable[[dict[str, str]], bool] | None = None,
) -> list[dict[str, str]]:
    try:
        with archive.open(name) as member:
            reader = csv.DictReader(io.TextIOWrapper(member, encoding="utf-8-sig", newline=""))
            missing = REQUIRED[name] - set(reader.fieldnames or [])
            if missing:
                raise fail("schema_drift", f"{name} missing columns: {', '.join(sorted(missing))}", 11)
            rows = []
            for row in reader:
                value = dict(row)
                if predicate is not None and not predicate(value):
                    continue
                if len(rows) >= remaining_rows:
                    raise fail("resource_limit", f"GTFS input exceeds {MAX_GTFS_ROWS:,} rows", 14)
                rows.append(value)
            return rows
    except KeyError as exc:
        raise fail("missing_input", f"GTFS ZIP missing required member: {name}", 10) from exc


def _read_trips(archive: zipfile.ZipFile, active_service_ids: set[str]) -> list[Trip]:
    """Stream active trips into compact records rather than retaining CSV dictionaries."""
    try:
        with archive.open("trips.txt") as member:
            reader = csv.DictReader(io.TextIOWrapper(member, encoding="utf-8-sig", newline=""))
            missing = REQUIRED["trips.txt"] - set(reader.fieldnames or [])
            if missing:
                raise fail("schema_drift", f"trips.txt missing columns: {', '.join(sorted(missing))}", 11)
            trips = []
            input_rows = 0
            for row in reader:
                if input_rows >= MAX_GTFS_ROWS:
                    raise fail("resource_limit", f"GTFS input exceeds {MAX_GTFS_ROWS:,} rows", 14)
                input_rows += 1
                service_id = _string(row["service_id"])
                if service_id not in active_service_ids:
                    continue
                block_id = _string(row["block_id"]) or None
                block_short_name = _string(row["block_short_name"]) or None
                trips.append(
                    Trip(
                        trip_id=_string(row["trip_id"]),
                        line=_string(row["route_id"]),
                        service_id=service_id,
                        trip_headsign=_string(row["trip_headsign"]),
                        direction_id=_integer(row["direction_id"], "direction_id"),
                        block_id=block_id,
                        block_short_name=block_short_name,
                        brigade=(block_short_name or "0").lstrip("0") or "0",
                        shape_id=_string(row["shape_id"]),
                    )
                )
            return trips
    except KeyError as exc:
        raise fail("missing_input", "GTFS ZIP missing required member: trips.txt", 10) from exc


def _read_trip_bounds(archive: zipfile.ZipFile, active_trip_ids: set[str]) -> dict[str, tuple[int, int]]:
    """Validate active stop rows without allocating StopTime objects; retain only extrema."""
    try:
        with archive.open("stop_times.txt") as member:
            reader = csv.DictReader(io.TextIOWrapper(member, encoding="utf-8-sig", newline=""))
            missing = REQUIRED["stop_times.txt"] - set(reader.fieldnames or [])
            if missing:
                raise fail("schema_drift", f"stop_times.txt missing columns: {', '.join(sorted(missing))}", 11)
            bounds: dict[str, tuple[int, int]] = {}
            for row in reader:
                trip_id = _string(row["trip_id"])
                if trip_id not in active_trip_ids:
                    continue
                # Excluded trips must still pass the same field validation as materialized trips.
                _integer(row["pickup_type"] or "0", "pickup_type")
                _integer(row["drop_off_type"] or "0", "drop_off_type")
                _integer(row["stop_sequence"], "stop_sequence")
                arrival = _seconds(row["arrival_time"], "arrival_time")
                departure = _seconds(row["departure_time"], "departure_time")
                start, end = bounds.get(trip_id, (arrival, arrival))
                bounds[trip_id] = (min(start, arrival, departure), max(end, arrival, departure))
            return bounds
    except KeyError as exc:
        raise fail("missing_input", "GTFS ZIP missing required member: stop_times.txt", 10) from exc


def _day_window(processing_date: date) -> tuple[datetime, datetime]:
    return (
        datetime.combine(processing_date, time.min, WARSAW).astimezone(UTC),
        datetime.combine(processing_date + timedelta(days=1), time.min, WARSAW).astimezone(UTC),
    )


def _overlapping_times(
    service_date: date, start: int, end: int, day_start: datetime, day_end: datetime
) -> tuple[datetime, datetime] | None:
    # Convert extrema, not individual stops: preserve select's wall-clock/DST contract exactly.
    scheduled_start = warsaw_scheduled_time(service_date, start)
    scheduled_end = warsaw_scheduled_time(service_date, end)
    assert scheduled_start is not None and scheduled_end is not None
    if scheduled_end >= day_start and scheduled_start < day_end:
        return scheduled_start, scheduled_end
    return None


def _read_stop_times(archive: zipfile.ZipFile, selected_trip_ids: set[str]) -> dict[str, list[StopTime]]:
    """Stream selected stop times into compact, trip-indexed records."""
    try:
        with archive.open("stop_times.txt") as member:
            reader = csv.DictReader(io.TextIOWrapper(member, encoding="utf-8-sig", newline=""))
            missing = REQUIRED["stop_times.txt"] - set(reader.fieldnames or [])
            if missing:
                raise fail("schema_drift", f"stop_times.txt missing columns: {', '.join(sorted(missing))}", 11)
            stop_times: dict[str, list[StopTime]] = defaultdict(list)
            selected_rows = 0
            for row in reader:
                trip_id = _string(row["trip_id"])
                if trip_id not in selected_trip_ids:
                    continue
                if selected_rows >= MAX_GTFS_ROWS:
                    raise fail("resource_limit", f"selected GTFS schedule exceeds {MAX_GTFS_ROWS:,} stop rows", 14)
                pickup_type = _integer(row["pickup_type"] or "0", "pickup_type")
                drop_off_type = _integer(row["drop_off_type"] or "0", "drop_off_type")
                stop_times[trip_id].append(
                    StopTime(
                        stop_id=_string(row["stop_id"]),
                        stop_sequence=_integer(row["stop_sequence"], "stop_sequence"),
                        arrival_time_seconds=_seconds(row["arrival_time"], "arrival_time"),
                        departure_time_seconds=_seconds(row["departure_time"], "departure_time"),
                        pickup_type=pickup_type,
                        drop_off_type=drop_off_type,
                        stop_service_class=(
                            "not_in_passenger_service"
                            if pickup_type == drop_off_type == 1
                            else "request"
                            if pickup_type in {2, 3} or drop_off_type in {2, 3}
                            else "regular"
                        ),
                    )
                )
                selected_rows += 1
            return dict(stop_times)
    except KeyError as exc:
        raise fail("missing_input", "GTFS ZIP missing required member: stop_times.txt", 10) from exc


def load(path: Path, snapshot_id: str, processing_date: date | None = None) -> Snapshot:
    """Load exactly six UTF-8 GTFS tables and verify hash-bearing snapshot IDs."""
    if not path.is_file():
        raise fail("missing_input", f"GTFS ZIP does not exist: {path}", 10)
    digest_builder = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest_builder.update(chunk)
    digest = digest_builder.hexdigest()
    match = SNAPSHOT_ID_PATTERN.fullmatch(snapshot_id)
    if snapshot_id != "synthetic" and match is None:
        raise fail("snapshot_mismatch", "snapshot ID is not in the canonical timestamp_hash format", 13)
    if match and not digest.startswith(match.group(1)):
        raise fail("snapshot_mismatch", "GTFS ZIP hash does not match snapshot ID", 13)
    try:
        with zipfile.ZipFile(path) as archive:
            members = {info.filename: info for info in archive.infolist()}
            total_size = sum(members[name].file_size for name in REQUIRED if name in members)
            if total_size > MAX_GTFS_UNCOMPRESSED_BYTES:
                raise fail("resource_limit", "GTFS ZIP exceeds the uncompressed input limit", 14)
            calendar_rows = _read_member(archive, "calendar_dates.txt", MAX_GTFS_ROWS)
            active: set[tuple[str, date]] = set()
            for row in calendar_rows:
                if _integer(row["exception_type"], "exception_type") == 1:
                    active.add((_string(row["service_id"]), _service_date(row["date"])))
            required_dates = (
                {processing_date - timedelta(days=1), processing_date} if processing_date is not None else None
            )
            active_service_ids = {
                service_id
                for service_id, service_date in active
                if required_dates is None or service_date in required_dates
            }
            trips = _read_trips(archive, active_service_ids)
            selected_trip_ids = {trip.trip_id for trip in trips}
            has_active_stop_times = False
            if processing_date is not None:
                bounds = _read_trip_bounds(archive, selected_trip_ids)
                has_active_stop_times = bool(bounds)
                day_start, day_end = _day_window(processing_date)
                dates = (processing_date - timedelta(days=1), processing_date)
                selected_trip_ids = {
                    trip.trip_id
                    for trip in trips
                    if trip.trip_id in bounds
                    and any(
                        (trip.service_id, service_date) in active
                        and _overlapping_times(service_date, *bounds[trip.trip_id], day_start, day_end) is not None
                        for service_date in dates
                    )
                }
                del bounds
            stop_times = _read_stop_times(archive, selected_trip_ids)
            has_active_stop_times = has_active_stop_times or bool(stop_times)
            stop_rows = _read_member(archive, "stops.txt", MAX_GTFS_ROWS)
            route_rows = _read_member(archive, "routes.txt", MAX_GTFS_ROWS)
            # Shapes are not needed for runtime preparation, but their header remains an input gate.
            _read_member(archive, "shapes.txt", 0, lambda _row: False)
    except zipfile.BadZipFile as exc:
        raise fail("invalid_data", f"corrupt GTFS ZIP: {path}", 12) from exc
    routes = {
        _string(row["route_id"]): {
            "route_short_name": _string(row["route_short_name"]),
            "route_type": _integer(row["route_type"], "route_type"),
        }
        for row in route_rows
    }
    stops: dict[str, StopInfo] = {}
    for row in stop_rows:
        try:
            lat, lon = float(_string(row["stop_lat"])), float(_string(row["stop_lon"]))
        except ValueError as exc:
            raise fail("invalid_data", "invalid stops.txt coordinates", 12) from exc
        if 51.0 <= lat <= 53.5 and 19.5 <= lon <= 22.5:
            zone_id = _string(row.get("zone_id")) or None
            stops[_string(row["stop_id"])] = StopInfo(
                stop_name=_string(row["stop_name"]),
                stop_lat=lat,
                stop_lon=lon,
                zone_id=zone_id,
                effective_zone_id="1" if zone_id == "1+2" else zone_id,
            )
    if not trips or not has_active_stop_times or not active:
        raise fail("invalid_data", "GTFS snapshot has no trips, stop times, or active dates", 12)
    return Snapshot(snapshot_id, digest, trips, stop_times, stops, routes, active)


def select(snapshot: Snapshot, processing_date: date) -> list[dict[str, Any]]:
    """Retain prior/current active trips whose wall-clock schedule overlaps the Warsaw day."""
    dates = (processing_date - timedelta(days=1), processing_date)
    for service_date in dates:
        if not any(active_date == service_date for _, active_date in snapshot.active):
            raise fail("snapshot_mismatch", f"no active GTFS service on required date {service_date}", 13)
    day_start, day_end = _day_window(processing_date)
    selected: list[dict[str, Any]] = []
    for trip in snapshot.trips:
        times = snapshot.stop_times.get(trip.trip_id, [])
        if not times:
            continue
        start = min(min(row.arrival_time_seconds, row.departure_time_seconds) for row in times)
        end = max(max(row.arrival_time_seconds, row.departure_time_seconds) for row in times)
        for service_date in dates:
            if (trip.service_id, service_date) not in snapshot.active:
                continue
            overlapping = _overlapping_times(service_date, start, end, day_start, day_end)
            if overlapping is not None:
                scheduled_start, scheduled_end = overlapping
                route = snapshot.routes.get(trip.line, {})
                selected.append(
                    {
                        "trip_id": trip.trip_id,
                        "line": trip.line,
                        "service_id": trip.service_id,
                        "trip_headsign": trip.trip_headsign,
                        "direction_id": trip.direction_id,
                        "block_id": trip.block_id,
                        "block_short_name": trip.block_short_name,
                        "brigade": trip.brigade,
                        "shape_id": trip.shape_id,
                        "service_date": service_date,
                        "processing_date": processing_date,
                        "gtfs_snapshot_id": snapshot.snapshot_id,
                        "route_short_name": route.get("route_short_name", ""),
                        "mode": {0: "tram", 3: "bus"}.get(route.get("route_type"), "unknown"),
                        "trip_start_seconds": start,
                        "trip_end_seconds": end,
                        "stop_count": len(times),
                        "scheduled_start_time": scheduled_start,
                        "scheduled_end_time": scheduled_end,
                    }
                )
    return sorted(
        selected,
        key=lambda row: (row["service_date"], row["trip_start_seconds"], row["trip_end_seconds"], row["trip_id"]),
    )


def chain_id(snapshot_id: str, service_date: date, source: str, source_id: str) -> str:
    """Create stable duty identity from dbt's grouping keys."""
    value = json.dumps(
        {
            "gtfs_snapshot_id": snapshot_id,
            "service_date": str(service_date),
            "duty_chain_source": source,
            "duty_chain_source_id": source_id,
        },
        separators=(",", ":"),
    )
    return hashlib.md5(value.encode(), usedforsecurity=False).hexdigest()


def _closest_point_on_segment(
    start: tuple[float, float], end: tuple[float, float], target_lat: float, target_lon: float
) -> tuple[float, tuple[float, float]]:
    """Return ``(distance_m, projected_point)`` from ``target`` to finite segment ``start -> end``."""
    lat_rad = math.radians((start[0] + end[0] + target_lat) / 3)
    scale_x = 111_320 * math.cos(lat_rad)
    scale_y = 110_540.0
    start_x, start_y = start[1] * scale_x, start[0] * scale_y
    end_x, end_y = end[1] * scale_x, end[0] * scale_y
    target_x, target_y = target_lon * scale_x, target_lat * scale_y
    dx, dy = end_x - start_x, end_y - start_y
    denominator = dx * dx + dy * dy
    fraction = (
        0.0
        if denominator == 0
        else max(0.0, min(1.0, ((target_x - start_x) * dx + (target_y - start_y) * dy) / denominator))
    )
    projected = (start[0] + fraction * (end[0] - start[0]), start[1] + fraction * (end[1] - start[1]))
    distance = math.hypot(target_x - (start_x + fraction * dx), target_y - (start_y + fraction * dy))
    return distance, projected


def _slice_shape_to_endpoints(
    coords: list[tuple[float, float]], query: ShapeRevisitQuery
) -> list[tuple[float, float]]:
    """Trim technical prefix/suffix legs before counting passenger terminal revisits."""
    if len(coords) < 2 or (not query.trim_origin and not query.trim_destination):
        return coords
    scoped = coords
    if query.trim_origin:
        origin_segments = [
            _closest_point_on_segment(start, end, query.origin_lat, query.origin_lon)
            for start, end in zip(scoped, scoped[1:], strict=False)
        ]
        min_origin = min(distance for distance, _ in origin_segments)
        if min_origin <= TERMINAL_RADIUS_METERS:
            threshold = min_origin + ENDPOINT_SLICE_TOLERANCE_METERS
            start_seg, (_, start_point) = next(
                (index, item) for index, item in enumerate(origin_segments) if item[0] <= threshold
            )
            tail = scoped[start_seg + 1 :]
            candidate = tail if tail and tail[0] == start_point else [start_point, *tail]
            if len(candidate) >= 2:
                scoped = candidate
    if query.trim_destination and len(scoped) >= 2:
        destination_segments = [
            _closest_point_on_segment(start, end, query.destination_lat, query.destination_lon)
            for start, end in zip(scoped, scoped[1:], strict=False)
        ]
        min_destination = min(distance for distance, _ in destination_segments)
        if min_destination <= TERMINAL_RADIUS_METERS:
            threshold = min_destination + ENDPOINT_SLICE_TOLERANCE_METERS
            end_seg, (_, end_point) = max(
                ((index, item) for index, item in enumerate(destination_segments) if item[0] <= threshold),
                key=lambda entry: entry[0],
            )
            head = scoped[: end_seg + 1]
            candidate = head if head and head[-1] == end_point else [*head, end_point]
            if len(candidate) >= 2:
                scoped = candidate
    return scoped


def _evaluate_shape_revisits(
    shape_id: str,
    points: list[tuple[int, float, float]],
    endpoints: set[ShapeRevisitQuery],
    results: dict[tuple[str, ShapeRevisitQuery], tuple[int, int]],
) -> None:
    points.sort(key=lambda item: item[0])
    coords = [(lat, lon) for _, lat, lon in points]
    for query in endpoints:
        key = (shape_id, query)
        if (
            _distance_meters(query.origin_lat, query.origin_lon, query.destination_lat, query.destination_lon)
            <= TERMINAL_RADIUS_METERS
        ):
            results[key] = (0, 0)
        else:
            scoped = _slice_shape_to_endpoints(coords, query)
            results[key] = (
                count_terminal_revisits(scoped, query.origin_lat, query.origin_lon),
                count_terminal_revisits(scoped, query.destination_lat, query.destination_lon),
            )


def shape_terminal_revisits(
    path: Path, queries_by_shape: dict[str, set[ShapeRevisitQuery]]
) -> dict[tuple[str, ShapeRevisitQuery], tuple[int, int]]:
    """Stream shapes.txt to count scheduled origin and destination terminal revisits."""
    if not queries_by_shape:
        return {}
    results: dict[tuple[str, ShapeRevisitQuery], tuple[int, int]] = {}
    flushed: set[str] = set()
    out_of_order: set[str] = set()
    with zipfile.ZipFile(path) as archive:
        with archive.open("shapes.txt") as member:
            reader = csv.reader(io.TextIOWrapper(member, encoding="utf-8-sig", newline=""))
            header = next(reader, None) or []
            columns = {name: index for index, name in enumerate(header)}
            missing = REQUIRED["shapes.txt"] - set(columns)
            if missing:
                raise fail("schema_drift", f"shapes.txt missing columns: {', '.join(sorted(missing))}", 11)
            shape_col = columns["shape_id"]
            seq_col = columns["shape_pt_sequence"]
            lat_col = columns["shape_pt_lat"]
            lon_col = columns["shape_pt_lon"]
            current_shape: str | None = None
            current_points: list[tuple[int, float, float]] = []
            for row in reader:
                shape_id = _string(row[shape_col])
                if shape_id != current_shape:
                    if current_shape is not None and current_shape in queries_by_shape:
                        if current_shape in flushed:
                            out_of_order.add(current_shape)
                        else:
                            _evaluate_shape_revisits(
                                current_shape, current_points, queries_by_shape[current_shape], results
                            )
                            flushed.add(current_shape)
                    current_shape = shape_id
                    current_points = []
                if shape_id not in queries_by_shape:
                    continue
                try:
                    lat, lon = float(_string(row[lat_col])), float(_string(row[lon_col]))
                except ValueError as exc:
                    raise fail("invalid_data", "invalid shapes.txt coordinates", 12) from exc
                current_points.append((_integer(row[seq_col], "shape_pt_sequence"), lat, lon))
            if current_shape is not None and current_shape in queries_by_shape:
                if current_shape in flushed:
                    out_of_order.add(current_shape)
                else:
                    _evaluate_shape_revisits(current_shape, current_points, queries_by_shape[current_shape], results)
        if out_of_order:
            buffered: dict[str, list[tuple[int, float, float]]] = defaultdict(list)
            with archive.open("shapes.txt") as member:
                reader = csv.reader(io.TextIOWrapper(member, encoding="utf-8-sig", newline=""))
                header = next(reader, None) or []
                columns = {name: index for index, name in enumerate(header)}
                shape_col = columns["shape_id"]
                seq_col = columns["shape_pt_sequence"]
                lat_col = columns["shape_pt_lat"]
                lon_col = columns["shape_pt_lon"]
                for row in reader:
                    shape_id = _string(row[shape_col])
                    if shape_id not in out_of_order:
                        continue
                    buffered[shape_id].append(
                        (
                            _integer(row[seq_col], "shape_pt_sequence"),
                            float(_string(row[lat_col])),
                            float(_string(row[lon_col])),
                        )
                    )
            for shape_id, points in buffered.items():
                _evaluate_shape_revisits(shape_id, points, queries_by_shape[shape_id], results)
    return results
