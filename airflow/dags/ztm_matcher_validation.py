"""Local Parquet artifact validation and publication invariant checks."""

from __future__ import annotations

import json
import shutil
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from ztm_matcher_contracts import (
    VALIDATION_BATCH_SIZE,
    VALIDATION_MEMORY_LIMIT,
    VALIDATION_TEMP_LIMIT,
    ArtifactValidation,
    MatcherConfig,
    read_metrics,
    sha256_file,
)
from ztm_matcher_schemas import (
    ARTIFACT_SCHEMA_VERSIONS,
    ARTIFACTS,
    TRIP_UNIVERSE_FIELDS,
    ArtifactSpec,
    FieldSpec,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from types import ModuleType


class _DuckDBCursor(Protocol):
    def fetchone(self) -> tuple[object, ...] | None: ...
    def fetchall(self) -> list[tuple[object, ...]]: ...


class _DuckDBConnection(Protocol):
    def execute(self, query: str, parameters: Sequence[object] = ...) -> _DuckDBCursor: ...
    def close(self) -> None: ...


class _DuckDBModule(Protocol):
    def connect(self) -> _DuckDBConnection: ...


def _expected_arrow_type(field: FieldSpec, pa: ModuleType) -> object:
    base = {
        "STRING": pa.string(),
        "DATE": pa.date32(),
        "TIMESTAMP": pa.timestamp("us", tz="UTC"),
        "INTEGER": pa.int64(),
        "FLOAT": pa.float64(),
        "BOOLEAN": pa.bool_(),
    }[field.bigquery_type]
    return pa.list_(base) if field.repeated else base


def _validation_connection(duckdb: _DuckDBModule, temp_directory: Path) -> _DuckDBConnection:
    temp_directory.mkdir(parents=True, exist_ok=False)
    connection = duckdb.connect()
    temp_directory_sql = temp_directory.as_posix().replace("'", "''")
    connection.execute(f"set memory_limit = '{VALIDATION_MEMORY_LIMIT}'")
    connection.execute(f"set temp_directory = '{temp_directory_sql}'")
    connection.execute(f"set max_temp_directory_size = '{VALIDATION_TEMP_LIMIT}'")
    connection.execute("set threads = 2")
    connection.execute("set preserve_insertion_order = false")
    return connection


def _query_scalar(connection: _DuckDBConnection, query: str, parameters: list[object]) -> object:
    row = connection.execute(query, parameters).fetchone()
    if row is None:
        raise RuntimeError("DuckDB validation query returned no row")
    return row[0]


def _query_count(connection: _DuckDBConnection, query: str, parameters: list[object]) -> int:
    value = _query_scalar(connection, query, parameters)
    if not isinstance(value, int):
        raise TypeError("DuckDB validation count is not an integer")
    return value


def validate_artifact_relationships(artifacts: dict[str, ArtifactValidation]) -> None:
    """Require the published adapters to describe one internally complete trip set."""
    try:
        duckdb: _DuckDBModule = import_module("duckdb")
    except ImportError as exc:
        raise RuntimeError("duckdb is required for matcher artifact validation") from exc

    temp_directory = artifacts["trip"].path.parent / ".validation-relationships"
    connection = _validation_connection(duckdb, temp_directory)
    paths = {key: str(artifacts[key].path) for key in ("trip", "stop_semantics", "expected_stop_event", "stop_arrival")}
    try:
        violations = connection.execute(
            """
            with trips as (
                select gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number
                from read_parquet(?)
            ), semantics as (
                select gtfs_snapshot_id, processing_date, service_date, trip_id,
                    countif(are_passenger_boundaries_settled and is_passenger_stop) as passenger_stop_count
                from read_parquet(?)
                group by all
            ), events as (
                select gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number,
                    count(*) as event_count
                from read_parquet(?)
                group by all
            ), arrivals as (
                select gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number, stop_sequence
                from read_parquet(?)
            ), event_stops as (
                select gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number, stop_sequence
                from read_parquet(?)
            )
            select
                (select count(*) from trips t left join semantics s using (
                    gtfs_snapshot_id, processing_date, service_date, trip_id
                ) where s.trip_id is null) as trips_without_semantics,
                (select count(*) from trips t inner join semantics s using (
                    gtfs_snapshot_id, processing_date, service_date, trip_id
                ) left join events e using (
                    gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number
                ) where s.passenger_stop_count != coalesce(e.event_count, 0)) as trips_with_incomplete_events,
                (select count(*) from events e left join trips t using (
                    gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number
                ) where t.trip_id is null) as events_without_trip,
                (select count(*) from arrivals a left join trips t using (
                    gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number
                ) where t.trip_id is null) as arrivals_without_trip,
                (select count(*) from arrivals a left join event_stops e using (
                    gtfs_snapshot_id, processing_date, service_date, trip_id, vehicle_number, stop_sequence
                ) where e.trip_id is null) as arrivals_without_event
            """,
            [
                paths["trip"],
                paths["stop_semantics"],
                paths["expected_stop_event"],
                paths["stop_arrival"],
                paths["expected_stop_event"],
            ],
        ).fetchone()
    finally:
        connection.close()
        shutil.rmtree(temp_directory, ignore_errors=True)
    if violations is None:
        raise RuntimeError("Matcher relationship validation returned no row")
    names = (
        "trips_without_semantics",
        "trips_with_incomplete_events",
        "events_without_trip",
        "arrivals_without_trip",
        "arrivals_without_event",
    )
    failures = {name: int(count) for name, count in zip(names, violations, strict=True) if count}
    if failures:
        raise RuntimeError(f"Matcher artifacts have inconsistent trip relationships: {failures}")


def inspect_artifact(path: Path, spec: ArtifactSpec, processing_date: str, snapshot_id: str) -> ArtifactValidation:
    """Validate one Parquet artifact's schema, lineage, grain uniqueness, and content digest."""
    try:
        duckdb: _DuckDBModule = import_module("duckdb")
        pa = import_module("pyarrow")
        pq = import_module("pyarrow.parquet")
    except ImportError as exc:
        raise RuntimeError("duckdb and pyarrow are required for matcher artifact validation") from exc

    parquet = pq.ParquetFile(path)
    schema = parquet.schema_arrow
    expected_names = [field.name for field in spec.fields]
    if schema.names != expected_names:
        raise RuntimeError(f"Unexpected schema columns in {path.name}")
    for field, expected in zip(schema, spec.fields, strict=True):
        if field.type != _expected_arrow_type(expected, pa):
            raise RuntimeError(f"Unexpected schema type for {path.name}.{field.name}: {field.type}")

    batch_rows = sum(batch.num_rows for batch in parquet.iter_batches(batch_size=VALIDATION_BATCH_SIZE))
    temp_directory = path.parent / f".validation-{spec.key}"
    connection = _validation_connection(duckdb, temp_directory)
    try:
        rows = _query_count(connection, "select count(*) from read_parquet(?)", [str(path)])
        lineage_fields = tuple(dict.fromkeys(("processing_date", spec.partition_field)))
        lineage_predicate = " or ".join(f"cast({field} as varchar) != ?" for field in lineage_fields)
        bad_lineage = _query_count(
            connection,
            f"""
            select count(*)
            from read_parquet(?)
            where {lineage_predicate}
               or gtfs_snapshot_id != ?
            """,
            [str(path), *(processing_date for _ in lineage_fields), snapshot_id],
        )
        duplicate_grains = _query_count(
            connection,
            f"""
            select count(*)
            from (
                select {", ".join(spec.grain)}
                from read_parquet(?)
                group by {", ".join(spec.grain)}
                having count(*) > 1
            )
            """,
            [str(path)],
        )
        null_grains = _query_count(
            connection,
            f"select count(*) from read_parquet(?) where {' or '.join(f'{field} is null' for field in spec.grain)}",
            [str(path)],
        )
        service_dates = tuple(
            str(row[0])
            for row in connection.execute(
                """
                select cast(service_date as varchar)
                from read_parquet(?)
                group by 1
                order by 1
                limit 3
                """,
                [str(path)],
            ).fetchall()
        )
        repeated_nonempty = tuple(
            (field.name, count)
            for field in spec.fields
            if field.repeated
            and (
                count := _query_count(
                    connection,
                    f"select count(*) from read_parquet(?) where array_length({field.name}) > 0",
                    [str(path)],
                )
            )
        )
        modes = (
            tuple(
                str(row[0])
                for row in connection.execute(
                    "select mode from read_parquet(?) group by 1 order by 1",
                    [str(path)],
                ).fetchall()
            )
            if any(field.name == "mode" for field in spec.fields)
            else ()
        )
    finally:
        connection.close()
        shutil.rmtree(temp_directory, ignore_errors=True)
    if batch_rows != rows:
        raise RuntimeError(f"Parquet batch row count mismatch in {path.name}")
    if bad_lineage:
        fields = " and ".join(lineage_fields)
        raise RuntimeError(f"Lineage mismatch in {path.name}: {fields} must equal the request")
    if duplicate_grains:
        raise RuntimeError(f"Duplicate {spec.key} grain in {path.name}")
    if null_grains:
        raise RuntimeError(f"Null {spec.key} grain in {path.name}")
    return ArtifactValidation(
        path,
        rows,
        sha256_file(path),
        path.stat().st_size,
        tuple(sorted(service_dates)),
        repeated_nonempty,
        modes,
    )


def _read_and_validate_manifest(
    output: Path, processing_date: str, snapshot_id: str, include_prior_gps: bool
) -> tuple[dict[str, object], dict[str, object]]:
    manifest_path = output / "manifest.json"
    if not manifest_path.is_file():
        raise RuntimeError("Matcher did not publish manifest.json")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("processing_date") != processing_date or manifest.get("snapshot_id") != snapshot_id:
        raise RuntimeError("Matcher manifest processing date or snapshot does not match the request")
    config = manifest.get("config")
    if not isinstance(config, dict) or config.get("include_prior_gps") is not include_prior_gps:
        raise RuntimeError("Matcher manifest input-date policy does not match the request")
    schema_versions = manifest.get("schema_versions")
    outputs = manifest.get("outputs")
    if not isinstance(schema_versions, dict) or not isinstance(outputs, dict):
        raise TypeError("Matcher manifest has no schema/output inventory")
    required = {Path(spec.filename).stem for spec in ARTIFACTS} | {"trip_universe"}
    if required - schema_versions.keys() or required - outputs.keys():
        raise RuntimeError("Matcher manifest is missing required reconstruction artifacts or trip universe")
    for key in required:
        if schema_versions[key] != ARTIFACT_SCHEMA_VERSIONS[key]:
            raise RuntimeError(f"Matcher manifest schema version mismatch for {key}")
    return manifest, outputs


def _verify_manifest_artifact(
    spec: ArtifactSpec,
    artifact: ArtifactValidation,
    expected_identity: object,
    metrics: dict[str, object],
) -> None:
    if not isinstance(expected_identity, dict) or expected_identity.get("sha256") != artifact.sha256:
        raise RuntimeError(f"Matcher manifest hash mismatch for {spec.key}")
    if expected_identity.get("bytes") != artifact.bytes:
        raise RuntimeError(f"Matcher manifest byte count mismatch for {spec.key}")
    expected_rows = metrics.get(Path(spec.filename).stem)
    if spec.key != "stop_semantics" and (not isinstance(expected_rows, int) or expected_rows != artifact.rows):
        raise RuntimeError(f"Matcher metrics row count mismatch for {spec.key}")


def _validate_trip_universe(
    output: Path, outputs: dict[str, object], processing_date: str, snapshot_id: str
) -> ArtifactValidation:
    universe = output / "trip_universe.parquet"
    universe_spec = ArtifactSpec(
        "trip_universe",
        universe.name,
        "trip_universe",
        TRIP_UNIVERSE_FIELDS,
        ("gtfs_snapshot_id", "service_date", "duty_chain_id", "trip_id"),
        "processing_date",
        partition_field="processing_date",
        quality_field=None,
    )
    universe_validation = inspect_artifact(universe, universe_spec, processing_date, snapshot_id)
    universe_identity = outputs["trip_universe"]
    if not isinstance(universe_identity, dict) or universe_identity.get("sha256") != universe_validation.sha256:
        raise RuntimeError("Matcher trip universe is missing or differs from manifest")
    if universe_identity.get("bytes") != universe_validation.bytes:
        raise RuntimeError("Matcher trip universe differs from its manifest")
    return universe_validation


def validate_outputs(
    output: Path, processing_date: str, snapshot_id: str, include_prior_gps: bool
) -> tuple[dict[str, ArtifactValidation], dict[str, object]]:
    """Validate manifest, all reconstruction artifacts, relationships, and trip universe."""
    manifest, outputs = _read_and_validate_manifest(output, processing_date, snapshot_id, include_prior_gps)
    metrics = read_metrics(output)
    validated = {}
    for spec in ARTIFACTS:
        manifest_key = Path(spec.filename).stem
        artifact = inspect_artifact(output / spec.filename, spec, processing_date, snapshot_id)
        _verify_manifest_artifact(spec, artifact, outputs[manifest_key], metrics)
        validated[spec.key] = artifact
    validate_artifact_relationships(validated)
    validated["trip_universe"] = _validate_trip_universe(output, outputs, processing_date, snapshot_id)
    return validated, manifest


def _validation_issue(level: str, category: str, message: str, **details: object) -> dict[str, object]:
    return {"level": level, "category": category, "message": message, **details}


def validate_publication_invariants(pending: dict[str, object], config: MatcherConfig) -> dict[str, object]:
    """Reject artifacts that are incomplete, unbounded, or missing required execution evidence."""
    issues: list[dict[str, object]] = []
    artifacts = pending.get("artifacts")
    metrics = pending.get("metrics")
    if not isinstance(artifacts, dict) or not isinstance(metrics, dict):
        raise TypeError("Matcher pending metadata is incomplete")
    for spec in ARTIFACTS:
        artifact = artifacts.get(spec.key)
        rows = artifact.get("rows") if isinstance(artifact, dict) else None
        if not isinstance(rows, int) or rows <= 0:
            issues.append(_validation_issue("fail", "artifact", f"{spec.key} artifact is empty", rows=rows))
        if any(field.name == "mode" for field in spec.fields):
            modes = artifact.get("modes") if isinstance(artifact, dict) else None
            if not isinstance(modes, (list, tuple)) or set(modes) != {"bus", "tram"}:
                issues.append(
                    _validation_issue(
                        "fail", "artifact", f"{spec.key} artifact is missing a transport mode", modes=modes
                    )
                )

    trip_artifact = artifacts.get("trip")
    trip_rows = trip_artifact.get("rows") if isinstance(trip_artifact, dict) else None
    accepted_fact_executions = metrics.get("accepted_fact_executions")
    if not isinstance(accepted_fact_executions, int) or trip_rows != accepted_fact_executions:
        issues.append(
            _validation_issue(
                "fail",
                "artifact",
                "trip facts do not match eligible accepted executions",
                trip_rows=trip_rows,
                accepted_fact_executions=accepted_fact_executions,
            )
        )

    peak_rss = metrics.get("peak_rss_bytes")
    current_swap = metrics.get("current_swap_bytes")
    if not isinstance(peak_rss, int) or peak_rss > config.max_rss_bytes:
        issues.append(
            _validation_issue(
                "fail",
                "resource",
                "peak RSS is missing or exceeds configured bound",
                peak_rss_bytes=peak_rss,
                peak_rss_bytes_max=config.max_rss_bytes,
            )
        )
    if type(current_swap) is not int or current_swap < 0 or current_swap > config.max_current_swap_bytes:
        issues.append(
            _validation_issue(
                "fail",
                "resource",
                "current swap is missing or exceeds configured bound",
                current_swap_bytes=current_swap,
                current_swap_bytes_max=config.max_current_swap_bytes,
            )
        )
    return {
        "status": "fail" if issues else "pass",
        "validation_contract_version": "matcher-invariants-v2",
        "resource_bounds": {
            "peak_rss_bytes": peak_rss,
            "peak_rss_bytes_max": config.max_rss_bytes,
            "current_swap_bytes": current_swap,
            "current_swap_bytes_max": config.max_current_swap_bytes,
        },
        "issues": issues,
    }
