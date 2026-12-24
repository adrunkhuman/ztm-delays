from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ztm_matcher.facts import build_facts, classify_trip
from ztm_matcher.schemas import (
    DUTY_EXECUTION_SCHEMA,
    NORMALIZED_GPS_SCHEMA,
    PASSENGER_STOP_ARRIVAL_SCHEMA,
    STOP_SEMANTICS_SCHEMA,
    TRIP_UNIVERSE_SCHEMA,
)


def _metrics(**changes: object) -> dict[str, Any]:
    values: dict[str, Any] = {
        "passenger_stops_expected": 5,
        "passenger_stops_detected": 5,
        "first_required_stop_sequence": 0,
        "last_required_stop_sequence": 4,
        "first_detected_stop_sequence": 0,
        "last_detected_stop_sequence": 4,
        "max_stop_sequence_gap": 1,
        "max_ping_gap_seconds": 60,
        "max_speed_mps": 10.0,
        "has_non_monotonic_stop_progression": False,
        "start_delay_seconds": 0,
        "end_delay_seconds": 0,
    }
    values.update(changes)
    return values


@pytest.mark.parametrize(
    ("name", "changes", "quality", "service_class", "required_flags"),
    [
        ("complete", {}, "complete", "regular", set()),
        ("partial", {"passenger_stops_detected": 3}, "partial", "regular", {"low_stop_coverage"}),
        (
            "broken_low_coverage",
            {"passenger_stops_detected": 1, "last_detected_stop_sequence": 0},
            "broken",
            "matching_failure",
            {"low_stop_coverage", "likely_wrong_trip_assignment"},
        ),
        (
            "missing_first",
            {"passenger_stops_detected": 3, "first_detected_stop_sequence": 3},
            "partial",
            "truncated",
            {"missing_first_stop"},
        ),
        (
            "missing_last",
            {"passenger_stops_detected": 3, "last_detected_stop_sequence": 1, "end_delay_seconds": -121},
            "partial",
            "truncated",
            {"missing_last_stop"},
        ),
        (
            "zero_based_terminal_tolerance",
            {
                "passenger_stops_expected": 11,
                "passenger_stops_detected": 9,
                "last_required_stop_sequence": 10,
                "first_detected_stop_sequence": 2,
                "last_detected_stop_sequence": 8,
            },
            "complete",
            "regular",
            set(),
        ),
        (
            "large_internal_gap",
            {"passenger_stops_detected": 4, "max_stop_sequence_gap": 5},
            "partial",
            "modified",
            {"large_stop_sequence_gap"},
        ),
        ("large_ping_gap", {"max_ping_gap_seconds": 901}, "partial", "regular", {"large_ping_gap"}),
        (
            "impossible_speed",
            {"max_speed_mps": 50.1, "impossible_speed_event_count": 6, "impossible_speed_segment_count": 6},
            "broken",
            "matching_failure",
            {"impossible_speed_jump"},
        ),
        ("extreme_delay", {"start_delay_seconds": 3601}, "complete", "regular", {"extreme_delay"}),
        (
            "stale_progress",
            {"passenger_stops_detected": 4, "last_detected_stop_sequence": 1, "end_delay_seconds": -120},
            "partial",
            "modified",
            {"stale_stop_progression"},
        ),
        (
            "nonmonotone",
            {"has_non_monotonic_stop_progression": True},
            "broken",
            "matching_failure",
            {"non_monotonic_stop_progression", "likely_wrong_trip_assignment"},
        ),
        (
            "no_expected_stops",
            {
                "passenger_stops_expected": 0,
                "passenger_stops_detected": 0,
                "first_required_stop_sequence": None,
                "last_required_stop_sequence": None,
                "first_detected_stop_sequence": None,
                "last_detected_stop_sequence": None,
                "start_delay_seconds": None,
                "end_delay_seconds": None,
            },
            "partial",
            "truncated",
            {"missing_first_stop", "missing_last_stop"},
        ),
    ],
)
def test_trip_quality_fixtures_cover_canonical_policy(
    name: str, changes: dict[str, object], quality: str, service_class: str, required_flags: set[str]
) -> None:
    result = classify_trip(_metrics(**changes))

    assert result["trip_quality"] == quality, name
    assert result["service_observation_class"] == service_class, name
    assert required_flags <= set(result["quality_flags"]), name


def test_expected_event_states_are_explicit(tmp_path: Path) -> None:
    day = date(2026, 1, 15)
    t0 = datetime(2026, 1, 15, 8, 0, tzinfo=UTC)
    t1 = t0 + timedelta(minutes=10)
    common = {"gtfs_snapshot_id": "snap", "processing_date": day, "service_date": day}

    def execution(trip_id: str, vehicle: str) -> dict[str, Any]:
        return {
            **common,
            "duty_chain_id": f"duty-{trip_id}",
            "duty_chain_source": "block_id",
            "duty_chain_source_id": f"block-{trip_id}",
            "trip_order": 1,
            "trip_id": trip_id,
            "line": "1",
            "brigade": "0001",
            "mode": "bus",
            "scheduled_start_time": t0,
            "scheduled_end_time": t1,
            "are_passenger_boundaries_settled": True,
            "has_terminal_coordinates": True,
            "vehicle_number": vehicle,
            "vehicle_type": 1,
            "execution_status": "executed",
            "confidence": "high",
            "execution_reason": "matched",
            "execution_evidence": [],
            "competing_candidate_count": 1,
            "source_ping_start_time": t0,
            "source_ping_end_time": t1,
            "source_ping_count": 2,
            "ownership_interval_start_time": t0,
            "ownership_interval_end_time": t1,
        }

    def universe(trip_id: str) -> dict[str, Any]:
        return {
            **common,
            "duty_chain_id": f"duty-{trip_id}",
            "trip_id": trip_id,
            "line": "1",
            "mode": "bus",
            "direction_id": 0,
            "origin_stop_id": "100101",
            "destination_stop_id": "100105",
            "ordered_stop_ids": "100101|100105",
            "stop_count": 5,
            "non_zone1_stop_count": 0,
            "is_public_service_segment": True,
            "is_public_passenger_segment": True,
            "terminal_pair_trip_count": 1,
            "terminal_pair_rank": 1,
            "is_short_turn_part_trip": False,
            "is_zone1_only": True,
            "is_zone1_public_ranking_trip": True,
        }

    def semantic(trip_id: str, seq: int, stop_service_class: str, last_seq: int) -> dict[str, Any]:
        scheduled_s = 9 * 3600 + seq * 60
        return {
            **common,
            "trip_id": trip_id,
            "stop_id": f"10010{seq}",
            "stop_group_id": "1001",
            "stop_lat": 52.2,
            "stop_lon": 21.0,
            "zone_id": "1",
            "effective_zone_id": "1",
            "stop_sequence": seq,
            "arrival_time_seconds": scheduled_s,
            "departure_time_seconds": scheduled_s,
            "pickup_type": 3 if stop_service_class == "request" else 0,
            "drop_off_type": 3 if stop_service_class == "request" else 0,
            "stop_service_class": stop_service_class,
            "duty_chain_id": f"duty-{trip_id}",
            "duty_chain_source": "block_id",
            "duty_chain_source_id": f"block-{trip_id}",
            "trip_order": 1,
            "previous_trip_id": None,
            "next_trip_id": None,
            "stop_execution_class": "passenger",
            "classification_confidence": "high",
            "classification_reason": "passenger_stop",
            "classification_evidence": [],
            "is_passenger_stop": True,
            "are_passenger_boundaries_settled": True,
            "first_passenger_stop_sequence": 1,
            "last_passenger_stop_sequence": last_seq,
        }

    def arrival(trip_id: str, vehicle: str, seq: int, stop_service_class: str, confidence: str) -> dict[str, Any]:
        ts = t0 + timedelta(minutes=seq)
        return {
            **common,
            "duty_chain_id": f"duty-{trip_id}",
            "trip_id": trip_id,
            "line": "1",
            "brigade": "0001",
            "mode": "bus",
            "vehicle_number": vehicle,
            "vehicle_type": 1,
            "stop_id": f"10010{seq}",
            "stop_group_id": "1001",
            "stop_sequence": seq,
            "pickup_type": 3 if stop_service_class == "request" else 0,
            "drop_off_type": 3 if stop_service_class == "request" else 0,
            "stop_service_class": stop_service_class,
            "stop_execution_class": "passenger",
            "classification_confidence": "high",
            "classification_reason": "passenger_stop",
            "classification_evidence": [],
            "are_passenger_boundaries_settled": True,
            "is_passenger_stop": True,
            "scheduled_arrival_time": ts,
            "scheduled_departure_time": ts,
            "actual_arrival_time": ts,
            "arrival_delay_seconds": 0,
            "segment_start_time": t0,
            "segment_end_time": ts,
            "segment_duration_seconds": seq * 60,
            "segment_distance_m": 5.0,
            "segment_start_distance_m": 10.0,
            "segment_end_distance_m": 10.0,
            "stop_match_radius_m": 40.0,
            "detection_method": "segment",
            "alignment_confidence": confidence,
            "alignment_evidence": [],
        }

    # regular_trip: 2/3 regular stops detected (first & last observed) -> service_observation_class = "regular".
    # failed_trip: 1/4 regular stops detected (< 0.30) -> service_observation_class = "matching_failure".
    # request_only_trip: all passenger stops are request stops (like night line N01) -> evaluated on request stops.
    # request_only_partial: misses an interior request stop -> complete at 4/5, undetected stop stays skipped_optional.
    semantics = [
        semantic("regular_trip", 1, "regular", 4),
        semantic("regular_trip", 2, "regular", 4),
        semantic("regular_trip", 3, "request", 4),
        semantic("regular_trip", 4, "regular", 4),
        semantic("failed_trip", 1, "regular", 5),
        semantic("failed_trip", 2, "regular", 5),
        semantic("failed_trip", 3, "regular", 5),
        semantic("failed_trip", 4, "request", 5),
        semantic("failed_trip", 5, "regular", 5),
        semantic("request_only_trip", 1, "request", 3),
        semantic("request_only_trip", 2, "request", 3),
        semantic("request_only_trip", 3, "request", 3),
        semantic("request_only_partial", 1, "request", 5),
        semantic("request_only_partial", 2, "request", 5),
        semantic("request_only_partial", 3, "request", 5),
        semantic("request_only_partial", 4, "request", 5),
        semantic("request_only_partial", 5, "request", 5),
    ]
    arrivals = [
        arrival("regular_trip", "v1", 1, "regular", "high"),
        arrival("regular_trip", "v1", 4, "regular", "high"),
        arrival("failed_trip", "v2", 1, "regular", "high"),
        arrival("failed_trip", "v2", 2, "regular", "medium"),
        arrival("request_only_trip", "v3", 1, "request", "high") | {"arrival_delay_seconds": 15},
        arrival("request_only_trip", "v3", 2, "request", "high") | {"arrival_delay_seconds": 25},
        arrival("request_only_trip", "v3", 3, "request", "high") | {"arrival_delay_seconds": 40},
        arrival("request_only_partial", "v4", 1, "request", "high"),
        arrival("request_only_partial", "v4", 2, "request", "high"),
        arrival("request_only_partial", "v4", 4, "request", "high"),
        arrival("request_only_partial", "v4", 5, "request", "high"),
    ]
    gps = [
        {
            "line": "1",
            "brigade": "0001",
            "lat": 52.2,
            "lon": 21.0,
            "gps_time": t0,
            "vehicle_number": vehicle,
            "vehicle_type": 1,
            "ingested_at": t0,
            "gps_date": day,
        }
        for vehicle in ("v1", "v2", "v3", "v4")
    ]

    exec_path = tmp_path / "executions.parquet"
    sem_path = tmp_path / "semantics.parquet"
    arr_path = tmp_path / "arrivals.parquet"
    gps_path = tmp_path / "gps.parquet"
    uni_path = tmp_path / "universe.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                execution("regular_trip", "v1"),
                execution("failed_trip", "v2"),
                execution("request_only_trip", "v3"),
                execution("request_only_partial", "v4"),
            ],
            schema=DUTY_EXECUTION_SCHEMA,
        ),
        exec_path,
    )
    pq.write_table(pa.Table.from_pylist(semantics, schema=STOP_SEMANTICS_SCHEMA), sem_path)
    pq.write_table(pa.Table.from_pylist(arrivals, schema=PASSENGER_STOP_ARRIVAL_SCHEMA), arr_path)
    pq.write_table(pa.Table.from_pylist(gps, schema=NORMALIZED_GPS_SCHEMA), gps_path)
    pq.write_table(
        pa.Table.from_pylist(
            [
                universe("regular_trip"),
                universe("failed_trip"),
                universe("request_only_trip"),
                universe("request_only_partial"),
            ],
            schema=TRIP_UNIVERSE_SCHEMA,
        ),
        uni_path,
    )

    con = duckdb.connect()
    build_facts(
        con,
        executions=exec_path,
        semantics=sem_path,
        arrivals=arr_path,
        normalized_gps=gps_path,
        trip_universe=uni_path,
        output_dir=tmp_path,
    )
    trips = {row["trip_id"]: row for row in pq.read_table(tmp_path / "reconstruction_trip_facts.parquet").to_pylist()}
    assert trips["regular_trip"]["service_observation_class"] == "regular"
    assert trips["failed_trip"]["service_observation_class"] == "matching_failure"
    n01 = trips["request_only_trip"]
    assert n01["trip_quality"] == "complete"
    assert n01["service_observation_class"] == "regular"
    assert n01["quality_flags"] == []
    assert n01["passenger_stops_expected"] == 3
    assert n01["passenger_stops_detected"] == 3
    assert n01["optional_passenger_stops_expected"] == 3
    assert n01["optional_passenger_stops_detected"] == 3
    assert n01["detected_stop_ratio"] == 1.0
    assert (n01["start_delay_seconds"], n01["end_delay_seconds"]) == (15, 40)
    assert n01["scheduled_start_time"] is not None and n01["scheduled_end_time"] is not None
    assert n01["actual_start_time"] is not None and n01["actual_end_time"] is not None
    assert (n01["first_detected_stop_sequence"], n01["last_detected_stop_sequence"]) == (1, 3)

    n01_partial = trips["request_only_partial"]
    assert n01_partial["trip_quality"] == "complete"
    assert n01_partial["passenger_stops_expected"] == 5
    assert n01_partial["passenger_stops_detected"] == 4
    assert n01_partial["detected_stop_ratio"] == 0.8

    events = {
        (row["trip_id"], row["stop_sequence"]): (row["observation_status"], row["uncertainty_evidence"])
        for row in pq.read_table(tmp_path / "reconstruction_expected_stop_events.parquet").to_pylist()
    }
    assert events == {
        ("regular_trip", 1): ("observed", []),
        ("regular_trip", 2): ("missed", []),
        ("regular_trip", 3): ("skipped_optional", []),
        ("regular_trip", 4): ("observed", []),
        ("failed_trip", 1): ("observed", []),
        ("failed_trip", 2): ("uncertain", ["alignment_ambiguous_or_medium"]),
        ("failed_trip", 3): ("uncertain", ["unreliable_trip_assignment"]),
        ("failed_trip", 4): ("uncertain", ["unreliable_trip_assignment"]),
        ("failed_trip", 5): ("uncertain", ["unreliable_trip_assignment"]),
        ("request_only_trip", 1): ("observed", []),
        ("request_only_trip", 2): ("observed", []),
        ("request_only_trip", 3): ("observed", []),
        ("request_only_partial", 1): ("observed", []),
        ("request_only_partial", 2): ("observed", []),
        ("request_only_partial", 3): ("skipped_optional", []),
        ("request_only_partial", 4): ("observed", []),
        ("request_only_partial", 5): ("observed", []),
    }


def test_overnight_quality_fixture_is_independent_of_service_date() -> None:
    result = classify_trip(_metrics(start_delay_seconds=3_599, end_delay_seconds=3_599))

    assert result["trip_quality"] == "complete"
    assert "extreme_delay" not in result["quality_flags"]


def test_speed_outlier_tolerance_keeps_flag_without_failing_assignment() -> None:
    result = classify_trip(
        _metrics(max_speed_mps=80.0, impossible_speed_event_count=1, impossible_speed_segment_count=2)
    )

    assert result["trip_quality"] == "complete"
    assert result["service_observation_class"] == "regular"
    assert result["has_impossible_speed_jump"]
    assert "impossible_speed_jump" in result["quality_flags"]
    assert "bad_assignment_evidence" not in result["service_observation_flags"]


def test_speed_outlier_tolerance_allows_moderate_spikes_with_clean_alignment() -> None:
    result = classify_trip(
        _metrics(max_speed_mps=80.0, impossible_speed_event_count=5, impossible_speed_segment_count=10)
    )

    assert result["trip_quality"] == "complete"
    assert result["service_observation_class"] == "regular"
    assert result["has_impossible_speed_jump"]
    assert "impossible_speed_jump" in result["quality_flags"]
    assert "bad_assignment_evidence" not in result["service_observation_flags"]


def test_speed_outlier_tolerance_fails_pervasive_events_even_with_clean_alignment() -> None:
    result = classify_trip(
        _metrics(max_speed_mps=80.0, impossible_speed_event_count=6, impossible_speed_segment_count=6)
    )

    assert result["trip_quality"] == "broken"
    assert result["service_observation_class"] == "matching_failure"


def test_speed_outlier_tolerance_fails_long_bursts_even_with_clean_alignment() -> None:
    result = classify_trip(
        _metrics(max_speed_mps=80.0, impossible_speed_event_count=1, impossible_speed_segment_count=11)
    )

    assert result["trip_quality"] == "broken"
    assert result["service_observation_class"] == "matching_failure"


def test_speed_outlier_tolerance_stays_strict_without_clean_alignment() -> None:
    repeated = classify_trip(
        _metrics(
            passenger_stops_detected=3,
            max_speed_mps=80.0,
            impossible_speed_event_count=2,
            impossible_speed_segment_count=2,
        )
    )
    burst = classify_trip(
        _metrics(
            passenger_stops_detected=3,
            max_speed_mps=80.0,
            impossible_speed_event_count=1,
            impossible_speed_segment_count=4,
        )
    )

    assert repeated["trip_quality"] == "broken"
    assert repeated["service_observation_class"] == "matching_failure"
    assert burst["trip_quality"] == "broken"
    assert burst["service_observation_class"] == "matching_failure"


def test_speed_flag_is_clear_when_only_short_distance_segments_exceed_speed() -> None:
    result = classify_trip(
        _metrics(max_speed_mps=95.0, impossible_speed_event_count=0, impossible_speed_segment_count=0)
    )

    assert result["trip_quality"] == "complete"
    assert not result["has_impossible_speed_jump"]
    assert "impossible_speed_jump" not in result["quality_flags"]
