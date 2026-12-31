"""Offline audit comparing nightly matcher trip assignments against archived GTFS-RT snapshots."""

from __future__ import annotations

import bisect
import tempfile
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from gtfs_rt_audit.schema import (
    WARSAW_TZ,
    SnapshotRow,
    deduplicate_and_sort,
    normalize_brigade,
    normalize_str,
    parse_trip_id_service_date,
)
from gtfs_rt_audit.storage import (
    discover_local_parquet_inputs,
    download_gcs_parquet_inputs,
    is_gcs_uri,
)

REQUIRED_RT_COLUMNS = frozenset({"timestamp", "vehicle_number", "line", "brigade", "rt_trip_id"})
PREFERRED_MATCHER_FILES = ("duty_execution.parquet", "reconstruction_trip_facts.parquet")
PREFERRED_DUCKDB_TABLES = ("duty_execution", "reconstruction_trip_facts", "fct_trip")
POST_MIDNIGHT_CUTOFF_HOUR = 5


@dataclass(frozen=True, slots=True)
class MatcherTrip:
    """One matcher-assigned vehicle trip window for audit alignment."""

    trip_id: str
    vehicle_number: str
    line: str | None
    brigade: str | None
    mode: str | None
    window_start: datetime
    window_end: datetime
    service_date: date | None = None
    execution_status: str | None = None


@dataclass(frozen=True, slots=True)
class DisagreementExample:
    """Aggregated concrete disagreement between matcher and GTFS-RT for manual inspection."""

    vehicle_number: str
    line: str | None
    brigade: str | None
    matcher_line: str | None
    matcher_brigade: str | None
    matcher_trip_id: str
    rt_trip_id: str
    observation_count: int
    first_timestamp: datetime
    last_timestamp: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "vehicle_number": self.vehicle_number,
            "line": self.line,
            "brigade": self.brigade,
            "matcher_line": self.matcher_line,
            "matcher_brigade": self.matcher_brigade,
            "matcher_trip_id": self.matcher_trip_id,
            "rt_trip_id": self.rt_trip_id,
            "observation_count": self.observation_count,
            "first_timestamp": self.first_timestamp.astimezone(UTC).isoformat(),
            "last_timestamp": self.last_timestamp.astimezone(UTC).isoformat(),
        }


@dataclass(frozen=True, slots=True)
class BucketCounts:
    """Counts across the four audit comparison buckets."""

    agree: int
    disagree: int
    gtfs_rt_only: int
    matcher_only: int

    @property
    def total(self) -> int:
        return self.agree + self.disagree + self.gtfs_rt_only + self.matcher_only

    @property
    def compared_both_matched(self) -> int:
        return self.agree + self.disagree

    @property
    def agreement_rate(self) -> float | None:
        if self.compared_both_matched == 0:
            return None
        return self.agree / self.compared_both_matched

    def to_dict(self) -> dict[str, Any]:
        return {
            "agree": self.agree,
            "disagree": self.disagree,
            "gtfs_rt_only": self.gtfs_rt_only,
            "matcher_only": self.matcher_only,
            "total": self.total,
            "agreement_rate": round(self.agreement_rate, 6) if self.agreement_rate is not None else None,
        }


@dataclass(frozen=True, slots=True)
class AuditReport:
    """Complete offline audit diff summary for one service date."""

    service_date: date
    tolerance_seconds: int
    gtfs_rt_observations_total: int
    matcher_trips_total: int
    matcher_trips_in_rt_coverage: int
    matcher_trips_outside_rt_coverage: int
    both_unmatched_observations: int
    observations: BucketCounts
    trips: BucketCounts
    top_disagreements: list[DisagreementExample]

    def to_dict(self) -> dict[str, Any]:
        return {
            "service_date": self.service_date.isoformat(),
            "tolerance_seconds": self.tolerance_seconds,
            "gtfs_rt_observations_total": self.gtfs_rt_observations_total,
            "matcher_trips_total": self.matcher_trips_total,
            "matcher_trips_in_rt_coverage": self.matcher_trips_in_rt_coverage,
            "matcher_trips_outside_rt_coverage": self.matcher_trips_outside_rt_coverage,
            "both_unmatched_observations": self.both_unmatched_observations,
            "observations": self.observations.to_dict(),
            "trips": self.trips.to_dict(),
            "top_disagreements": [item.to_dict() for item in self.top_disagreements],
        }

    def format_text(self) -> str:
        lines = [
            f"GTFS-RT Matcher Audit — service_date={self.service_date.isoformat()} "
            f"(tolerance=±{self.tolerance_seconds}s)",
            f"Inputs: gtfs_rt_observations={self.gtfs_rt_observations_total:,}, "
            f"matcher_trips={self.matcher_trips_total:,} "
            f"(in_rt_coverage={self.matcher_trips_in_rt_coverage:,}, "
            f"outside_rt_coverage={self.matcher_trips_outside_rt_coverage:,})",
            "",
            "Observation-level summary:",
            *_format_bucket_lines(self.observations),
            f"  Both unmatched: {self.both_unmatched_observations:,}",
            "",
            "Trip-level summary (scoped to RT coverage):",
            *_format_bucket_lines(self.trips),
        ]
        if self.top_disagreements:
            lines.append("")
            lines.append(f"Top {len(self.top_disagreements)} disagreements (by observation count):")
            for index, example in enumerate(self.top_disagreements, start=1):
                rt_desc = f"{example.line or '?'}/{example.brigade or '?'}"
                matcher_desc = f"{example.matcher_line or '?'}/{example.matcher_brigade or '?'}"
                first_utc = example.first_timestamp.astimezone(UTC).strftime("%H:%M:%S")
                last_utc = example.last_timestamp.astimezone(UTC).strftime("%H:%M:%S")
                lines.append(
                    f"  {index:2d}. vehicle={example.vehicle_number} obs={example.observation_count} "
                    f"rt={rt_desc} matcher={matcher_desc} "
                    f"window={first_utc}..{last_utc}Z "
                    f"matcher_trip_id={example.matcher_trip_id} rt_trip_id={example.rt_trip_id}"
                )
        else:
            lines.append("")
            lines.append("Top disagreements: none")
        return "\n".join(lines)


def _format_bucket_lines(counts: BucketCounts) -> list[str]:
    rate = f"{counts.agreement_rate * 100:.2f}%" if counts.agreement_rate is not None else "n/a"
    return [
        f"  Agree:          {counts.agree:,}",
        f"  Disagree:       {counts.disagree:,}",
        f"  GTFS-RT only:   {counts.gtfs_rt_only:,}",
        f"  Matcher only:   {counts.matcher_only:,}",
        f"  Agreement rate: {rate} (of {counts.compared_both_matched:,} both-matched)",
    ]


def _coerce_utc(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    raise TypeError(f"Unsupported timestamp value: {value!r}")


def _coerce_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return date.fromisoformat(value)
    raise TypeError(f"Unsupported date value: {value!r}")


def infer_warsaw_mode(line: str | None, known_line_modes: dict[str, str] | None = None) -> str | None:
    """Infer 'bus' vs 'tram' from matcher line metadata, falling back to Warsaw ZTM numbering."""
    cleaned = normalize_str(line)
    if cleaned is None:
        return None
    if known_line_modes and cleaned in known_line_modes:
        return known_line_modes[cleaned]
    if cleaned.isdigit():
        number = int(cleaned)
        if 1 <= number <= 99:
            return "tram"
        if number >= 100:
            return "bus"
    upper = cleaned.upper()
    if upper == "T":
        return "tram"
    if upper.startswith(("E-", "L", "N", "Z", "C")):
        return "bus"
    return None


def _resolve_rt_files(
    inputs: Sequence[str],
    target_date: date,
    temp_dir: Path,
    *,
    include_next_day: bool = True,
    gcs_client: Any | None = None,
) -> list[Path]:
    files: list[Path] = []
    for index, raw in enumerate(inputs):
        if is_gcs_uri(raw):
            downloaded = download_gcs_parquet_inputs(
                raw,
                temp_dir / f"rt_{index}",
                target_date=target_date,
                include_next_day=include_next_day,
                client=gcs_client,
            )
            files.extend(downloaded)
        else:
            files.extend(
                discover_local_parquet_inputs(
                    Path(raw),
                    target_date=target_date,
                    include_next_day=include_next_day,
                )
            )
    return sorted(dict.fromkeys(files))


def load_gtfs_rt_observations(
    inputs: Sequence[str],
    target_date: date,
    *,
    include_next_day: bool = True,
    line_filter: str | None = None,
    vehicle_filter: str | None = None,
    gcs_client: Any | None = None,
) -> list[SnapshotRow]:
    """Load and scope archived GTFS-RT Parquet observations to target_date."""
    day_start = datetime.combine(target_date, time.min, WARSAW_TZ).astimezone(UTC)
    spillover_end = datetime.combine(
        target_date + timedelta(days=1),
        time(hour=POST_MIDNIGHT_CUTOFF_HOUR),
        WARSAW_TZ,
    ).astimezone(UTC)

    normalized_line_filter = normalize_str(line_filter)
    normalized_vehicle_filter = normalize_str(vehicle_filter)

    with tempfile.TemporaryDirectory(prefix="gtfs-rt-audit-rt-") as tmp:
        files = _resolve_rt_files(
            inputs,
            target_date,
            Path(tmp),
            include_next_day=include_next_day,
            gcs_client=gcs_client,
        )
        if not files:
            raise FileNotFoundError(f"No GTFS-RT Parquet files found for {target_date.isoformat()} in {list(inputs)}")

        rows: list[SnapshotRow] = []
        for path in files:
            table = pq.read_table(path)
            missing = REQUIRED_RT_COLUMNS - set(table.column_names)
            if missing:
                raise ValueError(f"GTFS-RT Parquet {path} is missing columns: {', '.join(sorted(missing))}")

            for record in table.to_pylist():
                ts = _coerce_utc(record["timestamp"])
                vehicle_number = normalize_str(record["vehicle_number"])
                if ts is None or vehicle_number is None:
                    continue
                if normalized_vehicle_filter and vehicle_number != normalized_vehicle_filter:
                    continue

                line = normalize_str(record["line"])
                if normalized_line_filter and line != normalized_line_filter:
                    continue

                rt_trip_id = normalize_str(record["rt_trip_id"])
                trip_service_date = parse_trip_id_service_date(rt_trip_id)
                if trip_service_date is not None:
                    if trip_service_date != target_date:
                        continue
                else:
                    if not (day_start <= ts < spillover_end):
                        continue

                rows.append(
                    SnapshotRow(
                        timestamp=ts,
                        vehicle_number=vehicle_number,
                        line=line,
                        brigade=normalize_brigade(record["brigade"]),
                        rt_trip_id=rt_trip_id,
                    )
                )

    return deduplicate_and_sort(rows)


def _select_matcher_parquet(files: Sequence[Path], matcher_source: str) -> Path:
    if len(files) == 1:
        return files[0]
    by_name = {path.name: path for path in files}
    if matcher_source == "duty_execution":
        if "duty_execution.parquet" in by_name:
            return by_name["duty_execution.parquet"]
        raise FileNotFoundError("duty_execution.parquet not found in matcher input")
    if matcher_source == "trip_facts":
        if "reconstruction_trip_facts.parquet" in by_name:
            return by_name["reconstruction_trip_facts.parquet"]
        raise FileNotFoundError("reconstruction_trip_facts.parquet not found in matcher input")

    for preferred in PREFERRED_MATCHER_FILES:
        if preferred in by_name:
            return by_name[preferred]
    return files[0]


def _read_matcher_table_from_duckdb(path: Path, table_name: str | None) -> pa.Table:
    con = duckdb.connect(str(path), read_only=True)
    try:
        available = [
            str(row[0])
            for row in con.execute(
                "select table_name from information_schema.tables where table_schema = 'main' order by table_name"
            ).fetchall()
        ]
        selected = table_name
        if selected is None:
            for candidate in PREFERRED_DUCKDB_TABLES:
                if candidate in available:
                    selected = candidate
                    break
            if selected is None and len(available) == 1:
                selected = available[0]
        if selected is None:
            raise ValueError(
                f"Could not auto-detect matcher table in {path}; available tables: {available}. "
                "Specify --matcher-table."
            )
        quoted = selected.replace('"', '""')
        return con.sql(f'select * from "{quoted}"').to_arrow_table()
    finally:
        con.close()


def _extract_window(record: dict[str, Any]) -> tuple[datetime | None, datetime | None]:
    for start_col, end_col in (
        ("ownership_interval_start_time", "ownership_interval_end_time"),
        ("source_ping_start_time", "source_ping_end_time"),
        ("actual_start_time", "actual_end_time"),
        ("scheduled_start_time", "scheduled_end_time"),
    ):
        start = _coerce_utc(record.get(start_col))
        end = _coerce_utc(record.get(end_col))
        if start is not None and end is not None:
            return (start, end) if start <= end else (end, start)
    return None, None


def load_matcher_trips(
    matcher_input: str,
    target_date: date,
    *,
    matcher_source: str = "auto",
    matcher_table: str | None = None,
    line_filter: str | None = None,
    vehicle_filter: str | None = None,
    gcs_client: Any | None = None,
) -> list[MatcherTrip]:
    """Load executed matcher trips from local/GCS Parquet or a local DuckDB database."""
    normalized_line_filter = normalize_str(line_filter)
    normalized_vehicle_filter = normalize_str(vehicle_filter)

    with tempfile.TemporaryDirectory(prefix="gtfs-rt-audit-matcher-") as tmp:
        if is_gcs_uri(matcher_input):
            files = download_gcs_parquet_inputs(
                matcher_input,
                Path(tmp),
                target_date=None,
                include_next_day=False,
                client=gcs_client,
            )
            if not files:
                raise FileNotFoundError(f"No matcher Parquet files found at {matcher_input}")
            table = pq.read_table(_select_matcher_parquet(files, matcher_source))
        else:
            path = Path(matcher_input)
            if not path.exists():
                raise FileNotFoundError(f"Matcher input does not exist: {path}")
            if path.is_file() and path.suffix.lower() in {".duckdb", ".db"}:
                table = _read_matcher_table_from_duckdb(path, matcher_table)
            elif path.is_file():
                table = pq.read_table(path)
            else:
                files = sorted(path.glob("*.parquet"))
                if not files:
                    files = sorted(path.rglob("*.parquet"))
                if not files:
                    raise FileNotFoundError(f"No matcher Parquet files found in {path}")
                table = pq.read_table(_select_matcher_parquet(files, matcher_source))

    columns = set(table.column_names)
    for required in ("trip_id", "vehicle_number"):
        if required not in columns:
            raise ValueError(f"Matcher input is missing required column {required!r} (found: {sorted(columns)})")

    trips: list[MatcherTrip] = []
    seen: set[tuple[str, str, datetime, datetime]] = set()

    for record in table.to_pylist():
        status = normalize_str(record.get("execution_status"))
        if status is not None and status.lower() != "executed":
            continue

        row_service_date = _coerce_date(record.get("service_date"))
        if row_service_date is not None and row_service_date != target_date:
            continue

        trip_id = normalize_str(record.get("trip_id"))
        vehicle_number = normalize_str(record.get("vehicle_number"))
        if trip_id is None or vehicle_number is None:
            continue
        if normalized_vehicle_filter and vehicle_number != normalized_vehicle_filter:
            continue

        line = normalize_str(record.get("line"))
        if normalized_line_filter and line != normalized_line_filter:
            continue

        window_start, window_end = _extract_window(record)
        if window_start is None or window_end is None:
            continue

        dedup_key = (vehicle_number, trip_id, window_start, window_end)
        if dedup_key in seen:
            continue
        seen.add(dedup_key)

        mode = normalize_str(record.get("mode"))
        trips.append(
            MatcherTrip(
                trip_id=trip_id,
                vehicle_number=vehicle_number,
                line=line,
                brigade=normalize_brigade(record.get("brigade")),
                mode=mode.lower() if mode else None,
                window_start=window_start,
                window_end=window_end,
                service_date=row_service_date,
                execution_status=status,
            )
        )

    trips.sort(key=lambda item: (item.vehicle_number, item.window_start, item.window_end, item.trip_id))
    return trips


def _window_distance_seconds(ts: datetime, trip: MatcherTrip) -> float:
    if ts < trip.window_start:
        return (trip.window_start - ts).total_seconds()
    if ts > trip.window_end:
        return (ts - trip.window_end).total_seconds()
    return 0.0


def _pick_aligned_matcher_trip(
    observation: SnapshotRow,
    candidates: Sequence[MatcherTrip],
    tolerance: timedelta,
    rt_mode: str | None,
) -> MatcherTrip | None:
    if not candidates:
        return None

    mode_compatible = [
        trip
        for trip in candidates
        if rt_mode is None or trip.mode not in {"bus", "tram"} or trip.mode == rt_mode
    ]
    if not mode_compatible:
        return None

    ts = observation.timestamp
    strict = [trip for trip in mode_compatible if trip.window_start <= ts <= trip.window_end]
    pool = strict
    if not pool:
        pool = [
            trip
            for trip in mode_compatible
            if (trip.window_start - tolerance) <= ts <= (trip.window_end + tolerance)
        ]
    if not pool:
        return None

    def _rank(trip: MatcherTrip) -> tuple[float, int, int, float, str]:
        distance = _window_distance_seconds(ts, trip)
        trip_id_mismatch = 0 if (observation.rt_trip_id and trip.trip_id == observation.rt_trip_id) else 1
        line_mismatch = 0 if (observation.line and trip.line == observation.line) else 1
        midpoint = trip.window_start + (trip.window_end - trip.window_start) / 2
        midpoint_distance = abs((ts - midpoint).total_seconds())
        return (distance, trip_id_mismatch, line_mismatch, midpoint_distance, trip.trip_id)

    return min(pool, key=_rank)


def audit_observations(
    observations: Sequence[SnapshotRow],
    matcher_trips: Sequence[MatcherTrip],
    target_date: date,
    *,
    tolerance_seconds: int = 120,
    top_n: int = 20,
) -> AuditReport:
    """Align GTFS-RT observations against matcher trip windows and compute all four diff buckets."""
    if tolerance_seconds < 0:
        raise ValueError("tolerance_seconds must be non-negative")
    if top_n < 0:
        raise ValueError("top_n must be non-negative")

    tolerance = timedelta(seconds=tolerance_seconds)
    known_line_modes = {
        trip.line: trip.mode
        for trip in matcher_trips
        if trip.line is not None and trip.mode in {"bus", "tram"}
    }

    trips_by_vehicle: dict[str, list[MatcherTrip]] = defaultdict(list)
    for trip in matcher_trips:
        trips_by_vehicle[trip.vehicle_number].append(trip)

    all_rt_timestamps = sorted({obs.timestamp.astimezone(UTC) for obs in observations})

    obs_agree = 0
    obs_disagree = 0
    obs_gtfs_rt_only = 0
    obs_matcher_only = 0
    obs_both_unmatched = 0

    matcher_trip_tallies: dict[tuple[str, str, datetime], dict[str, int]] = defaultdict(
        lambda: {"agree": 0, "disagree": 0, "matcher_only": 0}
    )
    rt_trip_tallies: dict[tuple[str, str], dict[str, int]] = defaultdict(
        lambda: {"agree": 0, "disagree": 0, "gtfs_rt_only": 0}
    )
    disagreement_groups: dict[tuple[str, str, str], dict[str, Any]] = {}

    for obs in observations:
        rt_mode = infer_warsaw_mode(obs.line, known_line_modes)
        aligned = _pick_aligned_matcher_trip(
            obs,
            trips_by_vehicle.get(obs.vehicle_number, ()),
            tolerance,
            rt_mode,
        )

        if obs.rt_trip_id is not None and aligned is not None:
            mkey = (aligned.vehicle_number, aligned.trip_id, aligned.window_start)
            rkey = (obs.vehicle_number, obs.rt_trip_id)
            if obs.rt_trip_id == aligned.trip_id:
                obs_agree += 1
                matcher_trip_tallies[mkey]["agree"] += 1
                rt_trip_tallies[rkey]["agree"] += 1
            else:
                obs_disagree += 1
                matcher_trip_tallies[mkey]["disagree"] += 1
                rt_trip_tallies[rkey]["disagree"] += 1
                dkey = (obs.vehicle_number, aligned.trip_id, obs.rt_trip_id)
                entry = disagreement_groups.get(dkey)
                if entry is None:
                    disagreement_groups[dkey] = {
                        "vehicle_number": obs.vehicle_number,
                        "line": obs.line,
                        "brigade": obs.brigade,
                        "matcher_line": aligned.line,
                        "matcher_brigade": aligned.brigade,
                        "matcher_trip_id": aligned.trip_id,
                        "rt_trip_id": obs.rt_trip_id,
                        "observation_count": 1,
                        "first_timestamp": obs.timestamp,
                        "last_timestamp": obs.timestamp,
                    }
                else:
                    entry["observation_count"] += 1
                    if obs.timestamp < entry["first_timestamp"]:
                        entry["first_timestamp"] = obs.timestamp
                    if obs.timestamp > entry["last_timestamp"]:
                        entry["last_timestamp"] = obs.timestamp
        elif obs.rt_trip_id is not None and aligned is None:
            obs_gtfs_rt_only += 1
            rt_trip_tallies[(obs.vehicle_number, obs.rt_trip_id)]["gtfs_rt_only"] += 1
        elif obs.rt_trip_id is None and aligned is not None:
            obs_matcher_only += 1
            mkey = (aligned.vehicle_number, aligned.trip_id, aligned.window_start)
            matcher_trip_tallies[mkey]["matcher_only"] += 1
        else:
            obs_both_unmatched += 1

    trip_agree = 0
    trip_disagree = 0
    trip_matcher_only = 0
    in_coverage = 0
    outside_coverage = 0

    for trip in matcher_trips:
        mkey = (trip.vehicle_number, trip.trip_id, trip.window_start)
        tally = matcher_trip_tallies.get(mkey)
        has_aligned_rt = tally is not None and (tally["agree"] + tally["disagree"] + tally["matcher_only"]) > 0

        covered = has_aligned_rt
        if not covered and all_rt_timestamps:
            idx = bisect.bisect_left(all_rt_timestamps, trip.window_start)
            if idx < len(all_rt_timestamps) and all_rt_timestamps[idx] <= trip.window_end:
                covered = True

        if not covered:
            outside_coverage += 1
            continue

        in_coverage += 1
        agree_n = tally["agree"] if tally else 0
        disagree_n = tally["disagree"] if tally else 0
        if agree_n == 0 and disagree_n == 0:
            trip_matcher_only += 1
        elif agree_n >= disagree_n:
            trip_agree += 1
        else:
            trip_disagree += 1

    trip_gtfs_rt_only = sum(
        1
        for tally in rt_trip_tallies.values()
        if tally["gtfs_rt_only"] > 0 and tally["agree"] == 0 and tally["disagree"] == 0
    )

    examples = [
        DisagreementExample(**entry)
        for entry in sorted(
            disagreement_groups.values(),
            key=lambda item: (
                -int(item["observation_count"]),
                item["first_timestamp"],
                str(item["vehicle_number"]),
                str(item["matcher_trip_id"]),
                str(item["rt_trip_id"]),
            ),
        )[:top_n]
    ]

    return AuditReport(
        service_date=target_date,
        tolerance_seconds=tolerance_seconds,
        gtfs_rt_observations_total=len(observations),
        matcher_trips_total=len(matcher_trips),
        matcher_trips_in_rt_coverage=in_coverage,
        matcher_trips_outside_rt_coverage=outside_coverage,
        both_unmatched_observations=obs_both_unmatched,
        observations=BucketCounts(
            agree=obs_agree,
            disagree=obs_disagree,
            gtfs_rt_only=obs_gtfs_rt_only,
            matcher_only=obs_matcher_only,
        ),
        trips=BucketCounts(
            agree=trip_agree,
            disagree=trip_disagree,
            gtfs_rt_only=trip_gtfs_rt_only,
            matcher_only=trip_matcher_only,
        ),
        top_disagreements=examples,
    )


def audit_service_date(
    *,
    service_date: date,
    gtfs_rt_inputs: Sequence[str],
    matcher_input: str,
    matcher_source: str = "auto",
    matcher_table: str | None = None,
    tolerance_seconds: int = 120,
    top_n: int = 20,
    include_next_day: bool = True,
    line_filter: str | None = None,
    vehicle_filter: str | None = None,
    gcs_client: Any | None = None,
) -> AuditReport:
    """Load GTFS-RT snapshots and matcher outputs for a service date and run the diff audit."""
    observations = load_gtfs_rt_observations(
        gtfs_rt_inputs,
        service_date,
        include_next_day=include_next_day,
        line_filter=line_filter,
        vehicle_filter=vehicle_filter,
        gcs_client=gcs_client,
    )
    matcher_trips = load_matcher_trips(
        matcher_input,
        service_date,
        matcher_source=matcher_source,
        matcher_table=matcher_table,
        line_filter=line_filter,
        vehicle_filter=vehicle_filter,
        gcs_client=gcs_client,
    )
    return audit_observations(
        observations,
        matcher_trips,
        service_date,
        tolerance_seconds=tolerance_seconds,
        top_n=top_n,
    )
