"""Runtime configuration, deterministic identities, and path guards for the matcher pipeline."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import shutil
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

from ztm_airflow_common import (
    BIGQUERY_INT_DATASET,
    BIGQUERY_MARTS_DATASET,
    BIGQUERY_MATCHER_INPUT_DATASET,
    BIGQUERY_RAW_DATASET,
    GCP_PROJECT,
    RAW_GPS_PREFIX,
    RAW_GTFS_PREFIX,
)
from ztm_matcher_schemas import ARTIFACT_SCHEMA_VERSIONS, ArtifactSpec

RAW_GTFS_SNAPSHOTS_TABLE = f"{GCP_PROJECT}.{BIGQUERY_RAW_DATASET}.raw_gtfs_snapshots"
VEHICLE_TYPES = ("bus", "tram")
IDENTIFIER_PATTERN = re.compile(r"[^a-z0-9_]+")
SHA256_PATTERN = re.compile(r"[0-9a-f]{64}\Z")
DATASET_ID_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,1023}\Z")
VALIDATION_MEMORY_LIMIT = "320MB"
VALIDATION_TEMP_LIMIT = "20GB"
VALIDATION_BATCH_SIZE = 8_192
DEFAULT_MAX_GPS_OBJECTS = 5_000
DEFAULT_MAX_GPS_BYTES = 20 * 1024**3
DEFAULT_MIN_FREE_DISK_BYTES = 5 * 1024**3
DEFAULT_MAX_MARKER_BYTES = 20 * 1024**2
DEFAULT_MAX_RSS_BYTES = 3 * 1024**3
DEFAULT_MAX_CURRENT_SWAP_BYTES = 2 * 1024**3
DEFAULT_MAX_PUBLICATION_BYTES = 5 * 1024**3
DEFAULT_STAGING_RETENTION_DAYS = 3
DEFAULT_INTERMEDIATE_MARKER_RETENTION_DAYS = 3
DEFAULT_PUBLISHED_MARKER_RETENTION_DAYS = 30
PUBLICATION_JOB_VERSION = "v2"
IMMUTABLE_RUN_IDENTITY_VERSION = "matcher-run-identity-v1"
HISTORICAL_RUN_ID_PREFIX = "matcher-historical-correction__"


@dataclass(frozen=True)
class MatcherConfig:
    """Runtime configuration for the matcher publication pipeline."""

    enabled: bool
    staging_dataset: str | None
    input_dataset: str
    workspace_root: Path
    command: tuple[str, ...]
    project_dir: Path | None
    timeout_seconds: int
    marker_prefix: str
    keep_workspace: bool = False
    max_gps_objects: int = DEFAULT_MAX_GPS_OBJECTS
    max_gps_bytes: int = DEFAULT_MAX_GPS_BYTES
    min_free_disk_bytes: int = DEFAULT_MIN_FREE_DISK_BYTES
    max_marker_bytes: int = DEFAULT_MAX_MARKER_BYTES
    max_rss_bytes: int = DEFAULT_MAX_RSS_BYTES
    max_current_swap_bytes: int = DEFAULT_MAX_CURRENT_SWAP_BYTES
    max_publication_bytes: int = DEFAULT_MAX_PUBLICATION_BYTES
    staging_retention_days: int = DEFAULT_STAGING_RETENTION_DAYS
    intermediate_marker_retention_days: int = DEFAULT_INTERMEDIATE_MARKER_RETENTION_DAYS
    published_marker_retention_days: int = DEFAULT_PUBLISHED_MARKER_RETENTION_DAYS

    @classmethod
    def from_env(cls) -> MatcherConfig:
        """Read the matcher environment contract."""
        project_dir = os.getenv("MATCHER_PROJECT_DIR", "/opt/airflow/matcher").strip()
        try:
            command = tuple(
                shlex.split(os.getenv("MATCHER_COMMAND", "uv run --locked --project /opt/airflow/matcher ztm-matcher"))
            )
        except ValueError as error:
            raise ValueError("MATCHER_COMMAND has invalid shell-style quoting") from error
        return cls(
            enabled=_env_bool("MATCHER_ENABLED", False),
            staging_dataset=os.getenv("BIGQUERY_MATCHER_STAGING_DATASET", "").strip() or None,
            input_dataset=os.getenv("BIGQUERY_MATCHER_INPUT_DATASET", BIGQUERY_MATCHER_INPUT_DATASET).strip()
            or BIGQUERY_MATCHER_INPUT_DATASET,
            workspace_root=Path(os.getenv("MATCHER_WORKSPACE_ROOT", "/opt/airflow/matcher-work")),
            command=command,
            project_dir=Path(project_dir) if project_dir else None,
            timeout_seconds=_env_positive_int("MATCHER_TIMEOUT_SECONDS", 45 * 60),
            marker_prefix=os.getenv("MATCHER_GCS_PREFIX", "matcher/runs").strip(),
            keep_workspace=_env_bool("MATCHER_KEEP_WORKSPACE", False),
            max_gps_objects=_env_positive_int("MATCHER_MAX_GPS_OBJECTS", DEFAULT_MAX_GPS_OBJECTS),
            max_gps_bytes=_env_positive_int("MATCHER_MAX_GPS_BYTES", DEFAULT_MAX_GPS_BYTES),
            min_free_disk_bytes=_env_positive_int("MATCHER_MIN_FREE_DISK_BYTES", DEFAULT_MIN_FREE_DISK_BYTES),
            max_marker_bytes=_env_positive_int("MATCHER_MAX_MARKER_BYTES", DEFAULT_MAX_MARKER_BYTES),
            max_rss_bytes=_env_positive_int("MATCHER_MAX_RSS_BYTES", DEFAULT_MAX_RSS_BYTES),
            max_current_swap_bytes=_env_nonnegative_int("MATCHER_MAX_SWAP_BYTES", DEFAULT_MAX_CURRENT_SWAP_BYTES),
            max_publication_bytes=_env_positive_int("MATCHER_MAX_PUBLICATION_BYTES", DEFAULT_MAX_PUBLICATION_BYTES),
            staging_retention_days=_env_positive_int("MATCHER_STAGING_RETENTION_DAYS", DEFAULT_STAGING_RETENTION_DAYS),
            intermediate_marker_retention_days=_env_positive_int(
                "MATCHER_INTERMEDIATE_MARKER_RETENTION_DAYS", DEFAULT_INTERMEDIATE_MARKER_RETENTION_DAYS
            ),
            published_marker_retention_days=_env_positive_int(
                "MATCHER_PUBLISHED_MARKER_RETENTION_DAYS", DEFAULT_PUBLISHED_MARKER_RETENTION_DAYS
            ),
        )

    def _validate_datasets(self) -> None:
        if not self.staging_dataset:
            raise ValueError("BIGQUERY_MATCHER_STAGING_DATASET is required when MATCHER_ENABLED=true")
        _validate_dataset_id("BIGQUERY_MATCHER_STAGING_DATASET", self.staging_dataset)
        _validate_dataset_id("BIGQUERY_MATCHER_INPUT_DATASET", self.input_dataset)
        reserved_datasets = {
            BIGQUERY_RAW_DATASET.casefold(),
            BIGQUERY_INT_DATASET.casefold(),
            BIGQUERY_MARTS_DATASET.casefold(),
        }
        if self.staging_dataset.casefold() in reserved_datasets or self.input_dataset.casefold() in reserved_datasets:
            raise ValueError("Matcher staging and input datasets must not use raw, int, or marts datasets")
        if self.staging_dataset.casefold() == self.input_dataset.casefold():
            raise ValueError("BIGQUERY_MATCHER_STAGING_DATASET and BIGQUERY_MATCHER_INPUT_DATASET must differ")

    def _validate_limits(self) -> None:
        for name, value in (
            ("MATCHER_MAX_GPS_OBJECTS", self.max_gps_objects),
            ("MATCHER_MAX_GPS_BYTES", self.max_gps_bytes),
            ("MATCHER_MIN_FREE_DISK_BYTES", self.min_free_disk_bytes),
            ("MATCHER_MAX_MARKER_BYTES", self.max_marker_bytes),
            ("MATCHER_MAX_RSS_BYTES", self.max_rss_bytes),
            ("MATCHER_MAX_PUBLICATION_BYTES", self.max_publication_bytes),
            ("MATCHER_STAGING_RETENTION_DAYS", self.staging_retention_days),
            ("MATCHER_INTERMEDIATE_MARKER_RETENTION_DAYS", self.intermediate_marker_retention_days),
            ("MATCHER_PUBLISHED_MARKER_RETENTION_DAYS", self.published_marker_retention_days),
        ):
            if value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.max_current_swap_bytes < 0:
            raise ValueError("MATCHER_MAX_SWAP_BYTES must be a nonnegative integer")

    def validate(self) -> None:
        """Reject incomplete or overlapping dataset configuration before execution."""
        if not self.command:
            raise ValueError("MATCHER_COMMAND must not be empty")
        if self.project_dir is None:
            raise ValueError("MATCHER_PROJECT_DIR is required")
        command_projects = _command_projects(self.command)
        if len(command_projects) != 1 or Path(command_projects[0]) != self.project_dir:
            raise ValueError("MATCHER_COMMAND --project must match MATCHER_PROJECT_DIR")
        if not self.enabled:
            return
        self._validate_datasets()
        if not self.marker_prefix:
            raise ValueError("MATCHER_GCS_PREFIX must not be empty")
        strict_posix_name(self.marker_prefix)
        if not self.workspace_root.is_absolute():
            raise ValueError("MATCHER_WORKSPACE_ROOT must be absolute")
        self._validate_limits()


@dataclass(frozen=True)
class GcsObject:
    """Immutable object inventory retained in run metadata."""

    name: str
    generation: str | None
    size: int | None
    md5_hash: str | None
    crc32c: str | None


@dataclass(frozen=True)
class ArtifactValidation:
    """Validated local artifact information used for loading and the validated marker."""

    path: Path
    rows: int
    sha256: str
    bytes: int
    service_dates: tuple[str, ...]
    repeated_nonempty: tuple[tuple[str, int], ...] = ()
    modes: tuple[str, ...] = ()


@dataclass(frozen=True)
class MatcherRunRequest:
    """Explicit request parameters for one bounded matcher run."""

    processing_date: str
    snapshot_id: str
    run_id: str
    include_prior_gps: bool
    expected_input_inventory_digest: str | None = None


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    return default if value is None else value.strip().lower() == "true"


def _validate_dataset_id(name: str, value: str) -> None:
    """BigQuery dataset IDs are identifiers, not table expressions or project paths."""
    if not DATASET_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{name} must be a BigQuery dataset ID without project qualification or backticks")


def _command_projects(command: tuple[str, ...]) -> tuple[str, ...]:
    """Return explicitly supplied uv project paths without interpreting a shell command."""
    projects = []
    for index, argument in enumerate(command):
        if argument == "--project" and index + 1 < len(command):
            projects.append(command[index + 1])
        elif argument.startswith("--project="):
            projects.append(argument.removeprefix("--project="))
    return tuple(projects)


def _env_positive_int(name: str, default: int) -> int:
    value = os.getenv(name, str(default)).strip()
    try:
        parsed = int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if parsed < 1:
        raise ValueError(f"{name} must be a positive integer")
    return parsed


def _env_nonnegative_int(name: str, default: int) -> int:
    value = os.getenv(name, str(default)).strip()
    try:
        parsed = int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a nonnegative integer") from exc
    if parsed < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return parsed


def normalized_run_id(value: str) -> str:
    """Return a collision-resistant identifier derived from an Airflow run ID."""
    normalized = IDENTIFIER_PATTERN.sub("_", value.lower()).strip("_") or "run"
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]
    return f"run_{normalized[:59]}_{digest}"


def validated_sha256(value: str) -> str:
    """Validate that a digest is a lowercase 64-character SHA-256 hex string."""
    if not isinstance(value, str) or not SHA256_PATTERN.fullmatch(value):
        raise ValueError("Artifact SHA-256 must be a lowercase 64-character hexadecimal digest")
    return value


def staging_table_id(dataset: str, run_id: str, spec: ArtifactSpec, artifact_sha256: str) -> str:
    """Return the content-addressed staging table ID for one artifact."""
    digest = validated_sha256(artifact_sha256)
    return f"{GCP_PROJECT}.{dataset}.matcher_run_{spec.table_suffix}_{normalized_run_id(run_id)}_{digest}"


def load_job_id(run_id: str, spec: ArtifactSpec, artifact_sha256: str) -> str:
    """Return the deterministic BigQuery load job ID for one artifact."""
    run_digest = hashlib.sha256(normalized_run_id(run_id).encode("utf-8")).hexdigest()[:16]
    artifact_digest = hashlib.sha256(validated_sha256(artifact_sha256).encode("ascii")).hexdigest()[:16]
    return f"matcher_load_{spec.table_suffix}_{run_digest}_{artifact_digest}"


def table_identity(dataset: str, run_id: str, spec: ArtifactSpec, artifact_sha256: str) -> dict[str, str]:
    """Return deterministic, content-addressed table and load-job identities."""
    return {
        "table_id": staging_table_id(dataset, run_id, spec, artifact_sha256),
        "job_id": load_job_id(run_id, spec, artifact_sha256),
    }


def gps_input_dates(processing_date: str, include_prior_gps: bool) -> tuple[str, ...]:
    """Return the explicit Warsaw GPS dates for one reconstruction run."""
    current = date.fromisoformat(processing_date)
    return tuple(
        item.isoformat() for item in ((current - timedelta(days=1), current) if include_prior_gps else (current,))
    )


def gps_prefixes(processing_date: str, include_prior_gps: bool) -> list[str]:
    """Return the GCS object prefixes for all GPS inputs of a reconstruction run."""
    return [
        f"{RAW_GPS_PREFIX}/vehicle_type={mode}/date={input_date}/"
        for input_date in gps_input_dates(processing_date, include_prior_gps)
        for mode in VEHICLE_TYPES
    ]


def strict_posix_name(name: str) -> PurePosixPath:
    """Accept only normalized relative GCS object names."""
    path = PurePosixPath(name)
    if (
        not name
        or path == PurePosixPath(".")
        or "\\" in name
        or path.is_absolute()
        or ".." in path.parts
        or path.as_posix() != name
    ):
        raise ValueError(f"Unsafe GCS object name: {name}")
    return path


def strict_posix_prefix(prefix: str) -> str:
    """Validate and normalize a relative GCS prefix without trailing slash."""
    normalized = prefix.removesuffix("/")
    strict_posix_name(normalized)
    return normalized


def gcs_relative_name(name: str, prefix: str) -> PurePosixPath:
    """Return the relative GCS path beneath an expected prefix."""
    normalized_prefix = strict_posix_prefix(prefix)
    strict_posix_name(name)
    expected_prefix = f"{normalized_prefix}/"
    if not name.startswith(expected_prefix):
        raise ValueError(f"GCS object is outside expected prefix {normalized_prefix}: {name}")
    relative = PurePosixPath(name.removeprefix(expected_prefix))
    if relative == PurePosixPath("."):
        raise ValueError(f"GCS object is not below expected prefix {normalized_prefix}: {name}")
    return relative


def contained_destination(root: Path, relative: PurePosixPath) -> Path:
    """Resolve a download destination and reject workspace escape."""
    destination = root.joinpath(*relative.parts)
    if not destination.resolve().is_relative_to(root.resolve()):
        raise ValueError(f"GCS object destination escapes workspace: {relative}")
    return destination


def gcs_uri_parts(uri: str) -> tuple[str, str]:
    """Parse a pinned GTFS GCS URI and verify its expected prefix."""
    parsed = urlparse(uri)
    if parsed.scheme != "gs" or not parsed.netloc or not parsed.path:
        raise ValueError(f"GTFS snapshot path is not a GCS URI: {uri}")
    name = parsed.path.removeprefix("/")
    gcs_relative_name(name, RAW_GTFS_PREFIX)
    return parsed.netloc, name


def stage_labels(spec: ArtifactSpec, artifact_sha256: str) -> dict[str, str]:
    """Return immutable BigQuery table labels binding a stage to its artifact."""
    return {
        "matcher_schema_version": ARTIFACT_SCHEMA_VERSIONS[Path(spec.filename).stem],
        "matcher_artifact_sha256": validated_sha256(artifact_sha256)[:63],
    }


def sha256_file(path: Path) -> str:
    """Compute the lowercase SHA-256 hex digest of a local file."""
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def json_value(value: object) -> object:
    """Recursively convert values into JSON-serializable primitives."""
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return isoformat()
    if isinstance(value, list):
        return [json_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): json_value(item) for key, item in value.items()}
    return value


def json_bytes(payload: dict[str, object]) -> bytes:
    """Encode a marker payload as canonical compact UTF-8 JSON bytes."""
    return json.dumps(payload, sort_keys=True, default=json_value, separators=(",", ":")).encode("utf-8")


def validate_run_workspace(config: MatcherConfig, workspace: Path) -> None:
    """Do not let per-run cleanup delete the mounted matcher project."""
    if config.project_dir is not None and config.project_dir.resolve().is_relative_to(workspace.resolve()):
        raise ValueError("MATCHER_PROJECT_DIR must not be inside the run workspace or output")


def read_metrics(output: Path) -> dict[str, object]:
    """Read optional matcher metrics.json from an output directory."""
    metrics_path = output / "metrics.json"
    return json.loads(metrics_path.read_text(encoding="utf-8")) if metrics_path.is_file() else {}


def enforce_input_bounds(config: MatcherConfig, objects: list[GcsObject], gtfs_size: int, workspace: Path) -> None:
    """Reject GPS/GTFS inputs that exceed object count, byte, or free-disk bounds."""
    if len(objects) > config.max_gps_objects:
        raise RuntimeError(f"Matcher GPS object count exceeds limit: {len(objects)} > {config.max_gps_objects}")
    gps_bytes = sum(item.size or 0 for item in objects)
    if gps_bytes > config.max_gps_bytes:
        raise RuntimeError(f"Matcher GPS input bytes exceed limit: {gps_bytes} > {config.max_gps_bytes}")
    free_bytes = shutil.disk_usage(workspace).free
    required_bytes = gps_bytes + gtfs_size + config.min_free_disk_bytes
    if free_bytes < required_bytes:
        raise RuntimeError(f"Matcher workspace free disk is below input plus reserve: {free_bytes} < {required_bytes}")


def require_expected_inventory_digest(expected: str | None, actual: str) -> None:
    """Reject execution when the live input inventory differs from an approved digest."""
    if expected is not None and actual != expected:
        raise RuntimeError("Matcher input inventory digest differs from approved historical plan")


def require_historical_inventory_digest(run_id: str, expected: str | None) -> None:
    """Require historical correction runs to supply an explicit SHA-256 inventory digest."""
    if run_id.startswith(HISTORICAL_RUN_ID_PREFIX) and (
        not isinstance(expected, str) or SHA256_PATTERN.fullmatch(expected) is None
    ):
        raise RuntimeError("Historical matcher runs require a valid expected_input_inventory_digest")
