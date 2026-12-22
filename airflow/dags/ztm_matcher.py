"""Public facade for bounded matcher execution, validation, and atomic publication."""

from __future__ import annotations

from ztm_matcher_contracts import (
    DEFAULT_INTERMEDIATE_MARKER_RETENTION_DAYS,
    DEFAULT_MAX_CURRENT_SWAP_BYTES,
    DEFAULT_MAX_GPS_BYTES,
    DEFAULT_MAX_GPS_OBJECTS,
    DEFAULT_MAX_MARKER_BYTES,
    DEFAULT_MAX_PUBLICATION_BYTES,
    DEFAULT_MAX_RSS_BYTES,
    DEFAULT_MIN_FREE_DISK_BYTES,
    DEFAULT_PUBLISHED_MARKER_RETENTION_DAYS,
    DEFAULT_STAGING_RETENTION_DAYS,
    HISTORICAL_RUN_ID_PREFIX,
    IMMUTABLE_RUN_IDENTITY_VERSION,
    PUBLICATION_JOB_VERSION,
    RAW_GTFS_SNAPSHOTS_TABLE,
    VEHICLE_TYPES,
    ArtifactValidation,
    GcsObject,
    MatcherConfig,
    MatcherRunRequest,
)
from ztm_matcher_load import run_matcher_load
from ztm_matcher_publish import publish_matcher_artifacts, publish_staged_artifacts
from ztm_matcher_schemas import (
    ARTIFACT_SCHEMA_VERSIONS,
    ARTIFACTS,
    STABLE_INPUT_TABLES,
    TRIP_UNIVERSE_FIELDS,
    ArtifactSpec,
    FieldSpec,
)

__all__ = [
    "ARTIFACTS",
    "ARTIFACT_SCHEMA_VERSIONS",
    "DEFAULT_INTERMEDIATE_MARKER_RETENTION_DAYS",
    "DEFAULT_MAX_CURRENT_SWAP_BYTES",
    "DEFAULT_MAX_GPS_BYTES",
    "DEFAULT_MAX_GPS_OBJECTS",
    "DEFAULT_MAX_MARKER_BYTES",
    "DEFAULT_MAX_PUBLICATION_BYTES",
    "DEFAULT_MAX_RSS_BYTES",
    "DEFAULT_MIN_FREE_DISK_BYTES",
    "DEFAULT_PUBLISHED_MARKER_RETENTION_DAYS",
    "DEFAULT_STAGING_RETENTION_DAYS",
    "HISTORICAL_RUN_ID_PREFIX",
    "IMMUTABLE_RUN_IDENTITY_VERSION",
    "PUBLICATION_JOB_VERSION",
    "RAW_GTFS_SNAPSHOTS_TABLE",
    "STABLE_INPUT_TABLES",
    "TRIP_UNIVERSE_FIELDS",
    "VEHICLE_TYPES",
    "ArtifactSpec",
    "ArtifactValidation",
    "FieldSpec",
    "GcsObject",
    "MatcherConfig",
    "MatcherRunRequest",
    "publish_matcher_artifacts",
    "publish_staged_artifacts",
    "run_matcher_load",
]
