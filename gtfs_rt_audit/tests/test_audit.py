"""Offline unit tests for audit alignment, all 4 diff buckets, and multi-format input loading."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from gtfs_rt_audit.audit import (
    MatcherTrip,
    audit_observations,
    audit_service_date,
    infer_warsaw_mode,
    load_matcher_trips,
)
from gtfs_rt_audit.schema import SnapshotRow
from gtfs_rt_audit.storage import serialize_parquet, write_local_partition

SERVICE_DATE = date(2026, 12, 28)


def _utc(hour: int, minute: int, second: int = 0, *, day: int = 28) -> datetime:
    return datetime(2026, 12, day, hour, minute, second, tzinfo=UTC)


def test_all_four_buckets_and_disagreement_ranking() -> None:
    matcher_trips = [
        # 1. Agree: bus 1001 on trip T1
        MatcherTrip("2026-12-28:116:PcS:1:1000", "1001", "116", "1", "bus", _utc(10, 0), _utc(10, 30), SERVICE_DATE),
        # 2. Disagree (larger): bus 1002 matcher=T2a, RT=T2b (3 obs)
        MatcherTrip("2026-12-28:180:PcS:2:1000", "1002", "180", "2", "bus", _utc(10, 0), _utc(10, 30), SERVICE_DATE),
        # 3. Disagree (smaller, same-mode line swap): bus 1006 matcher=line 180, RT=line 116 (1 obs)
        MatcherTrip("2026-12-28:180:PcS:3:1000", "1006", "180", "3", "bus", _utc(10, 0), _utc(10, 30), SERVICE_DATE),
        # 4a. Matcher only (RT emitted vehicle with rt_trip_id=None): bus 1004
        MatcherTrip("2026-12-28:191:PcS:1:1000", "1004", "191", "1", "bus", _utc(10, 0), _utc(10, 30), SERVICE_DATE),
        # 4b. Matcher only (RT omitted vehicle while polling other buses): bus 1005
        MatcherTrip("2026-12-28:191:PcS:2:1000", "1005", "191", "2", "bus", _utc(10, 0), _utc(10, 30), SERVICE_DATE),
        # Outside RT coverage (no RT snapshots at all in 04:00-04:30): must NOT count as matcher_only
        MatcherTrip("2026-12-28:191:PcS:9:0400", "1099", "191", "9", "bus", _utc(4, 0), _utc(4, 30), SERVICE_DATE),
    ]

    observations = [
        # Agree (2 obs)
        SnapshotRow(_utc(10, 5), "1001", "116", "1", "2026-12-28:116:PcS:1:1000"),
        SnapshotRow(_utc(10, 15), "1001", "116", "1", "2026-12-28:116:PcS:1:1000"),
        # Disagree (3 obs for 1002)
        SnapshotRow(_utc(10, 5), "1002", "180", "2", "2026-12-28:180:PcS:2:1030"),
        SnapshotRow(_utc(10, 10), "1002", "180", "2", "2026-12-28:180:PcS:2:1030"),
        SnapshotRow(_utc(10, 20), "1002", "180", "2", "2026-12-28:180:PcS:2:1030"),
        # Disagree (1 obs for 1006, line swap within bus mode)
        SnapshotRow(_utc(10, 12), "1006", "116", "5", "2026-12-28:116:PcS:5:1005"),
        # GTFS-RT only (2 obs for bus 1003, unmatched by matcher)
        SnapshotRow(_utc(10, 5), "1003", "503", "4", "2026-12-28:503:PcS:4:1000"),
        SnapshotRow(_utc(10, 15), "1003", "503", "4", "2026-12-28:503:PcS:4:1000"),
        # Matcher only (2 obs for bus 1004 where RT left rt_trip_id=None)
        SnapshotRow(_utc(10, 5), "1004", "191", "1", None),
        SnapshotRow(_utc(10, 15), "1004", "191", "1", None),
        # Both unmatched (1 obs for bus 1007 with rt_trip_id=None and no matcher trip)
        SnapshotRow(_utc(10, 15), "1007", "500", "1", None),
    ]

    report = audit_observations(observations, matcher_trips, SERVICE_DATE, tolerance_seconds=120, top_n=10)

    assert report.observations.agree == 2
    assert report.observations.disagree == 4
    assert report.observations.gtfs_rt_only == 2
    assert report.observations.matcher_only == 2
    assert report.both_unmatched_observations == 1

    assert report.matcher_trips_total == 6
    assert report.matcher_trips_in_rt_coverage == 5
    assert report.matcher_trips_outside_rt_coverage == 1
    assert report.trips.agree == 1
    assert report.trips.disagree == 2
    assert report.trips.gtfs_rt_only == 1
    assert report.trips.matcher_only == 2  # both 1004 (rt_trip_id=None) and 1005 (omitted by RT)

    assert len(report.top_disagreements) == 2
    top = report.top_disagreements[0]
    assert top.vehicle_number == "1002"
    assert top.observation_count == 3
    assert top.first_timestamp == _utc(10, 5)
    assert top.last_timestamp == _utc(10, 20)
    assert top.matcher_trip_id == "2026-12-28:180:PcS:2:1000"
    assert top.rt_trip_id == "2026-12-28:180:PcS:2:1030"

    second = report.top_disagreements[1]
    assert second.vehicle_number == "1006"
    assert second.line == "116"
    assert second.matcher_line == "180"
    assert second.observation_count == 1


def test_bus_and_tram_fleet_number_collision_is_disambiguated() -> None:
    # Real Warsaw edge case: bus 4238 (line 194) and tram 4238 (line 19) run simultaneously.
    matcher_trips = [
        MatcherTrip("2026-12-28:194:PcS:2:1000", "4238", "194", "2", "bus", _utc(10, 0), _utc(10, 40), SERVICE_DATE),
        MatcherTrip("2026-12-28:19:PcS:1:1000", "4238", "19", "1", "tram", _utc(10, 0), _utc(10, 40), SERVICE_DATE),
        # Bus 4220 is matched, tram 4220 is NOT matched by matcher: tram RT obs must be gtfs_rt_only, not disagree!
        MatcherTrip("2026-12-28:194:PcS:4:1000", "4220", "194", "4", "bus", _utc(10, 0), _utc(10, 40), SERVICE_DATE),
    ]
    observations = [
        SnapshotRow(_utc(10, 15), "4238", "194", "2", "2026-12-28:194:PcS:2:1000"),
        SnapshotRow(_utc(10, 15), "4238", "19", "1", "2026-12-28:19:PcS:1:1000"),
        SnapshotRow(_utc(10, 15), "4220", "194", "4", "2026-12-28:194:PcS:4:1000"),
        SnapshotRow(_utc(10, 15), "4220", "14", "3", "2026-12-28:14:PcS:3:1000"),
    ]

    report = audit_observations(observations, matcher_trips, SERVICE_DATE)
    assert report.observations.agree == 3
    assert report.observations.disagree == 0
    assert report.observations.gtfs_rt_only == 1
    assert report.observations.matcher_only == 0
    assert infer_warsaw_mode("19") == "tram"
    assert infer_warsaw_mode("194") == "bus"
    assert infer_warsaw_mode("L-3") == "bus"


def test_boundary_tolerance_and_exact_handover_tiebreak() -> None:
    matcher_trips = [
        MatcherTrip("2026-12-28:116:PcS:1:1000", "5001", "116", "1", "bus", _utc(10, 0), _utc(10, 30), SERVICE_DATE),
        MatcherTrip("2026-12-28:116:PcS:1:1030", "5001", "116", "1", "bus", _utc(10, 30), _utc(11, 0), SERVICE_DATE),
    ]
    observations = [
        # 60s before window start (within default 120s tolerance) -> matches first trip
        SnapshotRow(_utc(9, 59), "5001", "116", "1", "2026-12-28:116:PcS:1:1000"),
        # Exact handover boundary 10:30 -> prefers matching trip_id instead of false disagree
        SnapshotRow(_utc(10, 30), "5001", "116", "1", "2026-12-28:116:PcS:1:1030"),
        # 5 minutes after window end (outside 120s tolerance) -> gtfs_rt_only
        SnapshotRow(_utc(11, 5), "5001", "116", "1", "2026-12-28:116:PcS:1:1105"),
    ]
    report = audit_observations(observations, matcher_trips, SERVICE_DATE, tolerance_seconds=120)
    assert report.observations.agree == 2
    assert report.observations.disagree == 0
    assert report.observations.gtfs_rt_only == 1


def test_post_midnight_service_date_scoping_and_parquet_duckdb_loaders(tmp_path: Path) -> None:
    archive_dir = tmp_path / "rt_archive"
    # Day D observation + prior-day night bus observation (should be excluded for D)
    write_local_partition(
        archive_dir,
        SERVICE_DATE,
        [
            SnapshotRow(_utc(0, 15), "9001", "N01", "1", "2026-12-27:N01:PcS:1:2345"),  # prior service date
            SnapshotRow(_utc(12, 10), "3238", "1", "6", "2026-12-28:1:PcS:6:1200"),
        ],
    )
    # Day D+1 post-midnight observation belonging to service_date D (should be included)
    write_local_partition(
        archive_dir,
        date(2026, 12, 29),
        [
            SnapshotRow(_utc(0, 20, day=29), "9002", "N01", "2", "2026-12-28:N01:PcS:2:2410"),
            SnapshotRow(_utc(8, 0, day=29), "3238", "1", "6", "2026-12-29:1:PcS:6:0800"),  # next service date
        ],
    )

    # Matcher directory containing both duty_execution.parquet and reconstruction_trip_facts.parquet
    matcher_dir = tmp_path / "matcher_out"
    matcher_dir.mkdir()

    duty_table = pa.table(
        {
            "service_date": pa.array([SERVICE_DATE, SERVICE_DATE, SERVICE_DATE], type=pa.date32()),
            "trip_id": [
                "2026-12-28:1:PcS:6:1200",
                "2026-12-28:N01:PcS:2:2410",
                "2026-12-28:1:PcS:9:1300",
            ],
            "vehicle_number": ["3238", "9002", None],
            "line": ["1", "N01", "1"],
            "brigade": ["6", "2", "9"],
            "mode": ["tram", "bus", "tram"],
            "execution_status": ["executed", "executed", "unmatched"],
            "ownership_interval_start_time": pa.array(
                [_utc(12, 0), _utc(0, 10, day=29), None],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "ownership_interval_end_time": pa.array(
                [_utc(12, 30), _utc(0, 40, day=29), None],
                type=pa.timestamp("us", tz="UTC"),
            ),
        }
    )
    pq.write_table(duty_table, matcher_dir / "duty_execution.parquet")

    trip_facts_table = pa.table(
        {
            "service_date": pa.array([SERVICE_DATE], type=pa.date32()),
            "trip_id": ["2026-12-28:1:PcS:6:1200"],
            "vehicle_number": ["3238"],
            "line": ["1"],
            "brigade": ["6"],
            "mode": ["tram"],
            "actual_start_time": pa.array([_utc(12, 0)], type=pa.timestamp("us", tz="UTC")),
            "actual_end_time": pa.array([_utc(12, 30)], type=pa.timestamp("us", tz="UTC")),
        }
    )
    pq.write_table(trip_facts_table, matcher_dir / "reconstruction_trip_facts.parquet")

    # Auto mode picks duty_execution.parquet -> both day D and post-midnight D night bus agree; D-1 & D+1 excluded.
    report = audit_service_date(
        service_date=SERVICE_DATE,
        gtfs_rt_inputs=[str(archive_dir)],
        matcher_input=str(matcher_dir),
    )
    assert report.gtfs_rt_observations_total == 2
    assert report.matcher_trips_total == 2
    assert report.observations.agree == 2
    assert report.observations.disagree == 0
    assert report.observations.gtfs_rt_only == 0
    assert report.observations.matcher_only == 0

    # Explicit trip_facts source works too.
    facts_trips = load_matcher_trips(str(matcher_dir), SERVICE_DATE, matcher_source="trip_facts")
    assert len(facts_trips) == 1
    assert facts_trips[0].trip_id == "2026-12-28:1:PcS:6:1200"

    # DuckDB input works (auto-detected table name).
    db_path = tmp_path / "matcher.duckdb"
    con = duckdb.connect(str(db_path))
    try:
        con.register("src_facts", trip_facts_table)
        con.execute("create table reconstruction_trip_facts as select * from src_facts")
    finally:
        con.close()

    duckdb_report = audit_service_date(
        service_date=SERVICE_DATE,
        gtfs_rt_inputs=[str(archive_dir)],
        matcher_input=str(db_path),
        line_filter="1",
    )
    assert duckdb_report.observations.agree == 1
    assert duckdb_report.matcher_trips_total == 1


def test_gcs_uri_loading_for_audit() -> None:
    rt_bytes = serialize_parquet([SnapshotRow(_utc(12, 10), "3238", "1", "6", "2026-12-28:1:PcS:6:1200")])
    matcher_table = pa.table(
        {
            "service_date": pa.array([SERVICE_DATE], type=pa.date32()),
            "trip_id": ["2026-12-28:1:PcS:6:1200"],
            "vehicle_number": ["3238"],
            "line": ["1"],
            "brigade": ["6"],
            "mode": ["tram"],
            "actual_start_time": pa.array([_utc(12, 0)], type=pa.timestamp("us", tz="UTC")),
            "actual_end_time": pa.array([_utc(12, 30)], type=pa.timestamp("us", tz="UTC")),
        }
    )
    sink = pa.BufferOutputStream()
    pq.write_table(matcher_table, sink)
    matcher_bytes = sink.getvalue().to_pybytes()

    blobs = {
        "audit/gtfs_rt/dt=2026-12-28/part-20261228T120000Z-abc123.parquet": rt_bytes,
        "matcher/2026-12-28/reconstruction_trip_facts.parquet": matcher_bytes,
    }

    class FakeDownloadBlob:
        def __init__(self, name: str, data: bytes) -> None:
            self.name = name
            self._data = data

        def download_to_filename(self, filename: str) -> None:
            Path(filename).write_bytes(self._data)

    class FakeDownloadBucket:
        def blob(self, name: str) -> FakeDownloadBlob:
            return FakeDownloadBlob(name, blobs[name])

        def list_blobs(self, *, prefix: str) -> list[FakeDownloadBlob]:
            return [FakeDownloadBlob(name, data) for name, data in blobs.items() if name.startswith(prefix)]

    class FakeClient:
        def bucket(self, _name: str) -> FakeDownloadBucket:
            return FakeDownloadBucket()

    report = audit_service_date(
        service_date=SERVICE_DATE,
        gtfs_rt_inputs=["gs://ztm-analytics-bucket/audit/gtfs_rt"],
        matcher_input="gs://ztm-analytics-bucket/matcher/2026-12-28/reconstruction_trip_facts.parquet",
        gcs_client=FakeClient(),
    )
    assert report.observations.agree == 1
    assert report.trips.agree == 1
