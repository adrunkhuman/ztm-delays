from __future__ import annotations

import csv
import io
import zipfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from ztm_matcher.gtfs import ShapeRevisitQuery, Snapshot, StopTime, Trip, load, select, shape_terminal_revisits
from ztm_matcher.semantics import _is_technical_trip, duties, iter_stop_semantics


def _zip(path: Path, block: str = "block-a", *, include_zone_id: bool = True, handoff_stop_lat: str = "52.202") -> None:
    tables = {
        "trips.txt": [
            [
                "trip_id",
                "route_id",
                "service_id",
                "trip_headsign",
                "direction_id",
                "block_id",
                "block_short_name",
                "shape_id",
            ],
            ["one", "r", "svc", "One", "0", block, "0007", "s"],
            ["two", "r", "svc", "Two", "0", block, "0007", "s"],
        ],
        "stop_times.txt": [
            ["trip_id", "stop_id", "stop_sequence", "arrival_time", "departure_time", "pickup_type", "drop_off_type"],
            ["one", "200001", "1", "01:00:00", "01:00:00", "0", "0"],
            ["one", "200002", "2", "01:05:00", "01:05:00", "0", "0"],
            ["two", "200002", "1", "01:05:00", "01:05:00", "0", "0"],
            ["two", "200003", "2", "01:10:00", "01:10:00", "0", "0"],
        ],
        "stops.txt": [
            ["stop_id", "stop_name", "stop_code", "stop_lat", "stop_lon", "zone_id", "stop_name_stem", "town_name"],
            ["200001", "A", "1", "52.20", "21.00", "1", "A", "Warszawa"],
            ["200002", "B", "2", "52.201", "21.001", "1", "B", "Warszawa"],
            ["200003", "C", "3", handoff_stop_lat, "21.002", "1", "C", "Warszawa"],
        ],
        "shapes.txt": [["shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"], ["s", "52.2", "21", "1"]],
        "routes.txt": [["route_id", "route_short_name", "route_type"], ["r", "1", "3"]],
        "calendar_dates.txt": [
            ["service_id", "date", "exception_type"],
            ["svc", "20260114", "1"],
            ["svc", "20260115", "1"],
        ],
    }
    with zipfile.ZipFile(path, "w") as archive:
        for name, rows in tables.items():
            stream = io.StringIO()
            if name == "stops.txt" and not include_zone_id:
                rows = [row[:5] + row[6:] for row in rows]
            csv.writer(stream).writerows(rows)
            archive.writestr(name, stream.getvalue())


def test_exact_block_handoff_is_technical_and_fallback_is_unknown(tmp_path: Path) -> None:
    path = tmp_path / "schedule.zip"
    _zip(path)
    snapshot = load(path, "synthetic")
    duty_rows = duties(select(snapshot, date(2026, 1, 15)), snapshot)
    rows = list(iter_stop_semantics(duty_rows, snapshot))
    assert (
        next(row for row in rows if row["trip_id"] == "two" and row["stop_sequence"] == 1)["stop_execution_class"]
        == "technical_prefix"
    )
    _zip(path, block="")
    snapshot = load(path, "synthetic")
    fallback_rows = list(iter_stop_semantics(duties(select(snapshot, date(2026, 1, 15)), snapshot), snapshot))
    boundary = next(row for row in fallback_rows if row["trip_id"] == "two" and row["stop_sequence"] == 1)
    assert boundary["stop_execution_class"] == "unknown"
    assert not boundary["is_passenger_stop"]


def test_same_group_terminal_handoff_is_not_limited_by_distance(tmp_path: Path) -> None:
    path = tmp_path / "schedule.zip"
    _zip(path, handoff_stop_lat="52.212")
    snapshot = load(path, "synthetic")
    duty_rows = duties(select(snapshot, date(2026, 1, 15)), snapshot)

    boundary = next(
        row for row in iter_stop_semantics(duty_rows, snapshot) if row["trip_id"] == "two" and row["stop_sequence"] == 1
    )
    assert boundary["stop_execution_class"] == "technical_prefix"


def test_stop_times_are_compact_records_indexed_by_trip(tmp_path: Path) -> None:
    path = tmp_path / "schedule.zip"
    _zip(path)
    snapshot = load(path, "synthetic")

    assert set(snapshot.stop_times) == {"one", "two"}
    assert all(isinstance(row, StopTime) for rows in snapshot.stop_times.values() for row in rows)
    assert not hasattr(snapshot.stop_times["one"][0], "__dict__")
    assert snapshot.stop_times["one"][0].stop_id == "200001"


def test_missing_stop_zone_is_retained_as_unknown_for_conservative_classification(tmp_path: Path) -> None:
    path = tmp_path / "schedule.zip"
    _zip(path, include_zone_id=False)

    snapshot = load(path, "synthetic")
    rows = list(iter_stop_semantics(duties(select(snapshot, date(2026, 1, 15)), snapshot), snapshot))

    assert snapshot.stops["200001"].zone_id is None
    assert snapshot.stops["200001"].effective_zone_id is None
    assert all(row["effective_zone_id"] is None for row in rows)


def test_same_trip_ids_remain_distinct_across_service_dates(tmp_path: Path) -> None:
    path = tmp_path / "schedule.zip"
    _zip(path)
    snapshot = load(path, "synthetic")
    duty_rows = duties(select(snapshot, date(2026, 1, 15)), snapshot)
    duty_rows.extend(
        {
            **row,
            "service_date": row["service_date"] - timedelta(days=1),
            "duty_chain_id": f"prior-{row['duty_chain_id']}",
        }
        for row in list(duty_rows)
    )
    rows = list(iter_stop_semantics(duty_rows, snapshot))
    keys = {(row["service_date"], row["trip_id"], row["stop_sequence"]) for row in rows}
    assert len(keys) == len(rows)
    assert {row["service_date"] for row in rows} == {date(2026, 1, 14), date(2026, 1, 15)}


def test_select_uses_gtfs_noon_minus_12h_origin_across_dst() -> None:
    trip = Trip("dst", "r", "svc", "DST", 0, "block", "1", "1", "s")
    stop_times = {
        "dst": [
            StopTime("a", 1, 2 * 3600 + 30 * 60, 2 * 3600 + 30 * 60, 0, 0, "regular"),
            StopTime("b", 2, 25 * 3600, 25 * 3600, 0, 0, "regular"),
        ]
    }
    for processing_date, expected_start, expected_end in (
        (
            date(2026, 3, 29),
            datetime(2026, 3, 29, 0, 30, tzinfo=UTC),
            datetime(2026, 3, 29, 23, 0, tzinfo=UTC),
        ),
        (
            date(2026, 10, 25),
            datetime(2026, 10, 25, 1, 30, tzinfo=UTC),
            datetime(2026, 10, 26, 0, 0, tzinfo=UTC),
        ),
    ):
        snapshot = Snapshot(
            "synthetic",
            "hash",
            [trip],
            stop_times,
            {},
            {"r": {"route_short_name": "1", "route_type": 3}},
            {("svc", processing_date - timedelta(days=1)), ("svc", processing_date)},
        )

        selected = select(snapshot, processing_date)

        current = next(row for row in selected if row["service_date"] == processing_date)
        assert current["scheduled_start_time"] == expected_start
        assert current["scheduled_end_time"] == expected_end


def test_only_trips_without_passenger_eligible_stops_are_technical() -> None:
    assert _is_technical_trip(0)
    assert not _is_technical_trip(1)
    assert not _is_technical_trip(25)


def test_shape_terminal_revisits_handles_contiguous_interleaved_and_circular_shapes(tmp_path: Path) -> None:
    zip_path = tmp_path / "shapes.zip"
    rows = [
        ["shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"],
        # Contiguous origin-loop shape: leaves 21.000, loops out to 21.008, returns to 21.001, ends at 21.020.
        ["loop-o", "52.0", "21.000", "1"],
        ["loop-o", "52.0", "21.008", "2"],
        ["loop-o", "52.0", "21.001", "3"],
        ["loop-o", "52.0", "21.020", "4"],
        # Interleaved destination-loop shape (out of order across another shape).
        ["loop-d", "52.0", "21.000", "1"],
        ["other", "52.0", "21.000", "1"],
        ["loop-d", "52.0", "21.020", "2"],
        ["loop-d", "52.0", "21.028", "3"],
        ["loop-d", "52.0", "21.020", "4"],
    ]
    with zipfile.ZipFile(zip_path, "w") as archive:
        buf = io.StringIO()
        csv.writer(buf).writerows(rows)
        archive.writestr("shapes.txt", buf.getvalue())

    loop_o = ShapeRevisitQuery(52.0, 21.0, 52.0, 21.02)
    circular = ShapeRevisitQuery(52.0, 21.0, 52.0, 21.0)
    loop_d = ShapeRevisitQuery(52.0, 21.0, 52.0, 21.02)
    result = shape_terminal_revisits(
        zip_path,
        {
            "loop-o": {loop_o, circular},
            "loop-d": {loop_d},
        },
    )

    assert result[("loop-o", loop_o)] == (1, 0)
    assert result[("loop-o", circular)] == (0, 0)
    assert result[("loop-d", loop_d)] == (0, 1)


def test_shape_terminal_revisits_trims_technical_prefix_and_suffix_turnarounds(tmp_path: Path) -> None:
    zip_path = tmp_path / "shapes.zip"
    rows = [
        ["shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"],
        # Technical prefix turnaround (line 518/500 pattern): starts 235 m from passenger origin (21.000),
        # loops out to 335 m, passes origin once, and proceeds cleanly to destination (21.020).
        ["tech-pre", "52.0", "20.9966", "1"],
        ["tech-pre", "52.0", "20.9951", "2"],
        ["tech-pre", "52.0", "21.0000", "3"],
        ["tech-pre", "52.0", "21.0100", "4"],
        ["tech-pre", "52.0", "21.0200", "5"],
        # Technical suffix turnaround (line 105/181 pattern): reaches passenger destination (21.020),
        # then swings 330 m around the block to a layover bay 160 m away (21.0223).
        ["tech-suf", "52.0", "21.0000", "1"],
        ["tech-suf", "52.0", "21.0100", "2"],
        ["tech-suf", "52.0", "21.0200", "3"],
        ["tech-suf", "52.0", "21.0248", "4"],
        ["tech-suf", "52.0", "21.0223", "5"],
        # Genuine passenger destination loop followed by a technical suffix turnaround:
        # passes destination on approach, loops out during passenger service, reaches destination,
        # then loops again to the technical bay. Trimming keeps the passenger loop (1) and drops the suffix.
        ["loop-and-suf", "52.0", "21.0000", "1"],
        ["loop-and-suf", "52.0", "21.0198", "2"],
        ["loop-and-suf", "52.0", "21.0260", "3"],
        ["loop-and-suf", "52.0", "21.0200", "4"],
        ["loop-and-suf", "52.0", "21.0255", "5"],
        ["loop-and-suf", "52.0", "21.0223", "6"],
        # Genuine passenger destination loop where the final stop sits mid-segment (~25 m from nearest vertices)
        # while the earlier approach pass lands directly on a vertex (0 m), followed by a technical suffix.
        ["midseg-loop-suf", "52.0", "21.0000", "1"],
        ["midseg-loop-suf", "52.0", "21.0200", "2"],
        ["midseg-loop-suf", "52.0", "21.0260", "3"],
        ["midseg-loop-suf", "52.0", "21.0196", "4"],
        ["midseg-loop-suf", "52.0", "21.0204", "5"],
        ["midseg-loop-suf", "52.0", "21.0255", "6"],
        ["midseg-loop-suf", "52.0", "21.0223", "7"],
        # Technical prefix turnaround followed by a genuine passenger origin loop (mid-segment start).
        ["loop-and-pre", "52.0", "20.9966", "1"],
        ["loop-and-pre", "52.0", "20.9951", "2"],
        ["loop-and-pre", "52.0", "20.9996", "3"],
        ["loop-and-pre", "52.0", "21.0004", "4"],
        ["loop-and-pre", "52.0", "21.0060", "5"],
        ["loop-and-pre", "52.0", "21.0000", "6"],
        ["loop-and-pre", "52.0", "21.0200", "7"],
    ]
    with zipfile.ZipFile(zip_path, "w") as archive:
        buf = io.StringIO()
        csv.writer(buf).writerows(rows)
        archive.writestr("shapes.txt", buf.getvalue())

    untrimmed = ShapeRevisitQuery(52.0, 21.0, 52.0, 21.02)
    trimmed_pre = ShapeRevisitQuery(52.0, 21.0, 52.0, 21.02, trim_origin=True)
    trimmed_suf = ShapeRevisitQuery(52.0, 21.0, 52.0, 21.02, trim_destination=True)
    result = shape_terminal_revisits(
        zip_path,
        {
            "tech-pre": {untrimmed, trimmed_pre},
            "tech-suf": {untrimmed, trimmed_suf},
            "loop-and-suf": {untrimmed, trimmed_suf},
            "midseg-loop-suf": {untrimmed, trimmed_suf},
            "loop-and-pre": {untrimmed, trimmed_pre},
        },
    )

    assert result[("tech-pre", untrimmed)] == (1, 0)
    assert result[("tech-pre", trimmed_pre)] == (0, 0)
    assert result[("tech-suf", untrimmed)] == (0, 1)
    assert result[("tech-suf", trimmed_suf)] == (0, 0)
    assert result[("loop-and-suf", untrimmed)] == (0, 2)
    assert result[("loop-and-suf", trimmed_suf)] == (0, 1)
    assert result[("midseg-loop-suf", untrimmed)] == (0, 2)
    assert result[("midseg-loop-suf", trimmed_suf)] == (0, 1)
    assert result[("loop-and-pre", untrimmed)] == (2, 0)
    assert result[("loop-and-pre", trimmed_pre)] == (1, 0)
