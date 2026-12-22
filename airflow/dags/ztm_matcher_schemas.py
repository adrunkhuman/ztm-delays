"""Artifact adapter schemas and BigQuery schema helpers for the matcher pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from google.cloud import bigquery

if TYPE_CHECKING:
    from collections.abc import Sequence

ARTIFACT_SCHEMA_VERSIONS = {
    "reconstruction_trip_facts": "reconstruction-trip-facts-v2",
    "reconstruction_stop_arrivals": "reconstruction-stop-arrivals-v2",
    "reconstruction_expected_stop_events": "reconstruction-expected-stop-events-v2",
    "stop_semantics": "stop-semantics-v3",
    "trip_universe": "trip-universe-v1",
}
STABLE_INPUT_TABLES = {
    "trip": "reconstruction_trip_facts",
    "stop_arrival": "reconstruction_stop_arrivals",
    "expected_stop_event": "reconstruction_expected_stop_events",
    "stop_semantics": "reconstruction_stop_semantics",
}


@dataclass(frozen=True)
class FieldSpec:
    """A stable Parquet-to-BigQuery field mapping."""

    name: str
    bigquery_type: str
    repeated: bool = False


@dataclass(frozen=True)
class ArtifactSpec:
    """One matcher artifact loaded into a run-scoped table."""

    key: str
    filename: str
    table_suffix: str
    fields: tuple[FieldSpec, ...]
    grain: tuple[str, ...]
    source_date_field: str
    partition_field: str = "gps_date"
    quality_field: str | None = "trip_quality"
    status_field: str | None = None
    delay_field: str | None = None


def _fields(*values: tuple[str, str] | tuple[str, str, bool]) -> tuple[FieldSpec, ...]:
    return tuple(FieldSpec(*value) for value in values)


# These schemas are deliberately local adapter schemas, not warehouse fact schemas.
ARTIFACTS = (
    ArtifactSpec(
        "trip",
        "reconstruction_trip_facts.parquet",
        "trip",
        _fields(
            ("gtfs_snapshot_id", "STRING"),
            ("processing_date", "DATE"),
            ("gps_date", "DATE"),
            ("service_date", "DATE"),
            ("trip_id", "STRING"),
            ("vehicle_number", "STRING"),
            ("line", "STRING"),
            ("brigade", "STRING"),
            ("mode", "STRING"),
            ("scheduled_start_time", "TIMESTAMP"),
            ("scheduled_end_time", "TIMESTAMP"),
            ("actual_start_time", "TIMESTAMP"),
            ("actual_end_time", "TIMESTAMP"),
            ("start_delay_seconds", "INTEGER"),
            ("end_delay_seconds", "INTEGER"),
            ("passenger_stops_expected", "INTEGER"),
            ("passenger_stops_detected", "INTEGER"),
            ("detected_stop_ratio", "FLOAT"),
            ("optional_passenger_stops_expected", "INTEGER"),
            ("optional_passenger_stops_detected", "INTEGER"),
            ("first_detected_stop_sequence", "INTEGER"),
            ("last_detected_stop_sequence", "INTEGER"),
            ("max_stop_sequence_gap", "INTEGER"),
            ("max_ping_gap_seconds", "INTEGER"),
            ("max_speed_mps", "FLOAT"),
            ("is_first_stop_observed", "BOOLEAN"),
            ("is_last_stop_observed", "BOOLEAN"),
            ("has_non_monotonic_stop_progression", "BOOLEAN"),
            ("has_impossible_speed_jump", "BOOLEAN"),
            ("has_stale_stop_progression", "BOOLEAN"),
            ("trip_quality", "STRING"),
            ("quality_flags", "STRING", True),
            ("service_observation_class", "STRING"),
            ("service_observation_flags", "STRING", True),
            ("is_zone1_public_ranking_trip", "BOOLEAN"),
        ),
        ("gtfs_snapshot_id", "service_date", "trip_id", "vehicle_number"),
        "gps_date",
        delay_field="end_delay_seconds",
    ),
    ArtifactSpec(
        "stop_arrival",
        "reconstruction_stop_arrivals.parquet",
        "stop_arrival",
        _fields(
            ("gtfs_snapshot_id", "STRING"),
            ("processing_date", "DATE"),
            ("gps_date", "DATE"),
            ("source_gps_date", "DATE"),
            ("service_date", "DATE"),
            ("trip_id", "STRING"),
            ("vehicle_number", "STRING"),
            ("line", "STRING"),
            ("brigade", "STRING"),
            ("mode", "STRING"),
            ("stop_id", "STRING"),
            ("stop_group_id", "STRING"),
            ("stop_sequence", "INTEGER"),
            ("pickup_type", "INTEGER"),
            ("drop_off_type", "INTEGER"),
            ("stop_service_class", "STRING"),
            ("scheduled_arrival_time", "TIMESTAMP"),
            ("scheduled_departure_time", "TIMESTAMP"),
            ("actual_arrival_time", "TIMESTAMP"),
            ("delay_seconds", "INTEGER"),
            ("detection_method", "STRING"),
            ("stop_match_radius_m", "FLOAT"),
            ("stop_distance_m", "FLOAT"),
            ("prev_ping_distance_m", "FLOAT"),
            ("next_ping_distance_m", "FLOAT"),
            ("segment_start_time", "TIMESTAMP"),
            ("segment_end_time", "TIMESTAMP"),
            ("segment_duration_seconds", "INTEGER"),
            ("alignment_confidence", "STRING"),
            ("alignment_evidence", "STRING", True),
            ("trip_quality", "STRING"),
            ("quality_flags", "STRING", True),
            ("service_observation_class", "STRING"),
            ("service_observation_flags", "STRING", True),
            ("is_zone1_public_ranking_trip", "BOOLEAN"),
        ),
        ("gtfs_snapshot_id", "service_date", "trip_id", "vehicle_number", "stop_sequence"),
        "source_gps_date",
        delay_field="delay_seconds",
    ),
    ArtifactSpec(
        "expected_stop_event",
        "reconstruction_expected_stop_events.parquet",
        "expected_stop_event",
        _fields(
            ("gtfs_snapshot_id", "STRING"),
            ("processing_date", "DATE"),
            ("gps_date", "DATE"),
            ("source_gps_date", "DATE"),
            ("service_date", "DATE"),
            ("trip_id", "STRING"),
            ("vehicle_number", "STRING"),
            ("line", "STRING"),
            ("brigade", "STRING"),
            ("mode", "STRING"),
            ("stop_id", "STRING"),
            ("stop_group_id", "STRING"),
            ("stop_sequence", "INTEGER"),
            ("pickup_type", "INTEGER"),
            ("drop_off_type", "INTEGER"),
            ("stop_service_class", "STRING"),
            ("scheduled_arrival_time", "TIMESTAMP"),
            ("scheduled_departure_time", "TIMESTAMP"),
            ("observation_status", "STRING"),
            ("actual_arrival_time", "TIMESTAMP"),
            ("delay_seconds", "INTEGER"),
            ("uncertainty_evidence", "STRING", True),
            ("trip_quality", "STRING"),
            ("quality_flags", "STRING", True),
            ("service_observation_class", "STRING"),
            ("service_observation_flags", "STRING", True),
        ),
        ("gtfs_snapshot_id", "service_date", "trip_id", "vehicle_number", "stop_sequence"),
        "source_gps_date",
        status_field="observation_status",
        delay_field="delay_seconds",
    ),
    ArtifactSpec(
        "stop_semantics",
        "stop_semantics.parquet",
        "stop_semantics",
        _fields(
            ("gtfs_snapshot_id", "STRING"),
            ("service_date", "DATE"),
            ("processing_date", "DATE"),
            ("trip_id", "STRING"),
            ("stop_id", "STRING"),
            ("stop_group_id", "STRING"),
            ("stop_lat", "FLOAT"),
            ("stop_lon", "FLOAT"),
            ("zone_id", "STRING"),
            ("effective_zone_id", "STRING"),
            ("stop_sequence", "INTEGER"),
            ("arrival_time_seconds", "INTEGER"),
            ("departure_time_seconds", "INTEGER"),
            ("pickup_type", "INTEGER"),
            ("drop_off_type", "INTEGER"),
            ("stop_service_class", "STRING"),
            ("duty_chain_id", "STRING"),
            ("duty_chain_source", "STRING"),
            ("duty_chain_source_id", "STRING"),
            ("trip_order", "INTEGER"),
            ("previous_trip_id", "STRING"),
            ("next_trip_id", "STRING"),
            ("stop_execution_class", "STRING"),
            ("classification_confidence", "STRING"),
            ("classification_reason", "STRING"),
            ("classification_evidence", "STRING", True),
            ("is_passenger_stop", "BOOLEAN"),
            ("are_passenger_boundaries_settled", "BOOLEAN"),
            ("first_passenger_stop_sequence", "INTEGER"),
            ("last_passenger_stop_sequence", "INTEGER"),
        ),
        ("gtfs_snapshot_id", "service_date", "trip_id", "stop_sequence"),
        "processing_date",
        partition_field="processing_date",
        quality_field=None,
    ),
)
TRIP_UNIVERSE_FIELDS = _fields(
    ("gtfs_snapshot_id", "STRING"),
    ("processing_date", "DATE"),
    ("service_date", "DATE"),
    ("duty_chain_id", "STRING"),
    ("trip_id", "STRING"),
    ("line", "STRING"),
    ("mode", "STRING"),
    ("direction_id", "INTEGER"),
    ("origin_stop_id", "STRING"),
    ("destination_stop_id", "STRING"),
    ("ordered_stop_ids", "STRING"),
    ("stop_count", "INTEGER"),
    ("non_zone1_stop_count", "INTEGER"),
    ("is_public_service_segment", "BOOLEAN"),
    ("is_public_passenger_segment", "BOOLEAN"),
    ("terminal_pair_trip_count", "INTEGER"),
    ("terminal_pair_rank", "INTEGER"),
    ("is_short_turn_part_trip", "BOOLEAN"),
    ("is_zone1_only", "BOOLEAN"),
    ("is_zone1_public_ranking_trip", "BOOLEAN"),
)


def schema_signature(fields: Sequence[bigquery.SchemaField]) -> tuple[tuple[str, str, str], ...]:
    """Return a canonical (name, type, mode) signature for a BigQuery schema."""
    return tuple((str(field.name), str(field.field_type).upper(), str(field.mode).upper()) for field in fields)


def expected_schema(spec: ArtifactSpec) -> tuple[tuple[str, str, str], ...]:
    """Return the expected canonical BigQuery schema signature for an artifact."""
    return tuple(
        (field.name, field.bigquery_type, "REPEATED" if field.repeated else "NULLABLE") for field in spec.fields
    )


def bigquery_schema(spec: ArtifactSpec) -> list[bigquery.SchemaField]:
    """Build BigQuery SchemaField definitions for an artifact."""
    return [
        bigquery.SchemaField(
            field.name,
            field.bigquery_type,
            mode="REPEATED" if field.repeated else "NULLABLE",
        )
        for field in spec.fields
    ]


def column_list(spec: ArtifactSpec) -> str:
    """Return the backtick-quoted SQL column projection list for an artifact."""
    return ", ".join(f"`{field.name}`" for field in spec.fields)
