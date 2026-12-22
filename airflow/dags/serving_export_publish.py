from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, cast

import serving_export_extract
import serving_export_local_cache
import serving_export_metadata
from google.cloud import bigquery, storage
from serving_export_config import (
    DUCKDB_MEMORY_LIMIT,
    DUCKDB_TEMP_DIRECTORY_LIMIT,
    DUCKDB_THREADS,
    EXPORT_COLUMNS_BY_TABLE,
    EXPORT_DATE_PATTERN,
    EXPORT_SOURCE_MODE,
    EXPORT_VERSION,
    GLOBAL_EXPORT_TABLES,
    MART_TABLES,
    SEMANTIC_VALIDATION_MAX_REPORT_BYTES,
    SEMANTIC_VALIDATION_MAX_WARNINGS,
    SEMANTIC_WARNING_FIELDS,
    SHARDED_EXPORT_TABLES,
    DuckdbBuildInput,
    ExportMetadataInput,
    ExportResult,
)
from ztm_airflow_common import BIGQUERY_MARTS_DATASET, GCP_PROJECT

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence
    from types import ModuleType
    from typing import Protocol

    from serving_export_config import ExportConfig, TableStats

    class DuckdbResult(Protocol):
        """Minimal DuckDB result protocol used by build-time validation."""

        def fetchone(self) -> tuple[object, ...] | None:
            """Return one query row."""
            ...

    class DuckdbConnection(Protocol):
        """Minimal DuckDB connection protocol used by build-time settings."""

        def execute(self, query: str, parameters: Sequence[object] | None = None) -> DuckdbResult:
            """DuckDB-compatible execute."""
            ...

        def executemany(self, query: str, parameters: Sequence[Sequence[object]]) -> DuckdbResult:
            """DuckDB-compatible repeated parameter execution."""
            ...


def run_serving_export(config: ExportConfig) -> ExportResult:
    """Orchestrate extraction, DuckDB materialization, validation, swap, and best-effort cleanup."""
    if config.partitioned_store:
        serving_export_local_cache.validate_partitioned_store_view_root(config)
    bigquery_client = bigquery.Client(project=GCP_PROJECT)
    storage_client = storage.Client(project=GCP_PROJECT)
    exported_at = datetime.now(UTC)
    poller_status = serving_export_metadata.poller_status(storage_client, exported_at, config.gcs_bucket)
    source_stats = serving_export_extract.source_table_stats(bigquery_client)
    serving_export_extract.validate_source_stats(
        source_stats, None if config.partitioned_store else config.max_source_bytes
    )

    with tempfile.TemporaryDirectory(prefix="ztm-serving-export-") as temp_dir:
        local_export_dir = Path(temp_dir)
        if config.partitioned_store:
            parquet_paths_by_table = serving_export_local_cache.extract_partitioned_store_inputs(
                bigquery_client,
                storage_client,
                config,
                local_export_dir,
            )
        else:
            parquet_paths_by_table = serving_export_extract.extract_and_download_marts(
                bigquery_client,
                storage_client,
                config,
                local_export_dir,
            )
        result = publish_duckdb(
            config,
            parquet_paths_by_table,
            source_stats,
            exported_at,
            poller_status,
        )

    if config.cleanup_gcs_staging:
        serving_export_extract.cleanup_gcs_staging_best_effort(storage_client, config)
    serving_export_extract.cleanup_stale_gcs_staging_best_effort(storage_client, config, exported_at)
    if config.partitioned_store:
        serving_export_local_cache.cleanup_stale_local_generations_best_effort(config, exported_at)

    return result


def publish_duckdb(
    config: ExportConfig,
    parquet_paths_by_table: dict[str, list[Path]],
    source_stats: Sequence[TableStats],
    exported_at: datetime,
    poller_status: dict[str, object] | None = None,
) -> ExportResult:
    """Build, validate, and atomically swap a serving DuckDB artifact and its metadata sidecar."""
    duckdb_mod = duckdb_module()
    config.output_dir.mkdir(parents=True, exist_ok=True)
    final_path = config.output_dir / config.output_filename
    temp_path = config.output_dir / f".{config.output_filename}.{config.export_id}.tmp"
    duckdb_temp_dir = config.output_dir / f".duckdb-tmp-{config.export_id}"
    validation_temp_dir = config.output_dir / f".validation-tmp-{config.export_id}"
    metadata_path = config.output_dir / f"{config.output_filename}.meta.json"
    if temp_path.exists():
        temp_path.unlink()
    _remove_duckdb_sidecar_files(temp_path)
    if duckdb_temp_dir.exists():
        shutil.rmtree(duckdb_temp_dir)
    if validation_temp_dir.exists():
        shutil.rmtree(validation_temp_dir)
    duckdb_temp_dir.mkdir(parents=True)
    validation_temp_dir.mkdir(parents=True)

    try:
        build_input = DuckdbBuildInput(
            parquet_paths_by_table=parquet_paths_by_table,
            source_stats=source_stats,
            config=config,
            exported_at=exported_at,
            temp_directory=duckdb_temp_dir,
        )
        if config.partitioned_store:
            build_partitioned_catalog_file(duckdb_mod, temp_path, build_input)
        else:
            build_duckdb_file(duckdb_mod, temp_path, build_input)
        duckdb_size_bytes = temp_path.stat().st_size
        _enforce_duckdb_size(duckdb_size_bytes, config.max_duckdb_bytes)

        validate_duckdb_export(duckdb_mod, temp_path, source_stats)
        semantic_validation = run_semantic_validation(config, temp_path, validation_temp_dir)
        _record_semantic_validation(duckdb_mod, temp_path, semantic_validation)
        duckdb_size_bytes = temp_path.stat().st_size
        _enforce_duckdb_size(duckdb_size_bytes, config.max_duckdb_bytes)
        _update_duckdb_file_size(duckdb_mod, temp_path, duckdb_size_bytes)
        duckdb_size_bytes = temp_path.stat().st_size
        metadata = serving_export_metadata.build_export_metadata(
            ExportMetadataInput(
                config=config,
                source_stats=source_stats,
                exported_at=exported_at,
                duckdb_size_bytes=duckdb_size_bytes,
                poller_status=poller_status,
                semantic_validation=semantic_validation,
            )
        )
    except Exception:
        temp_path.unlink(missing_ok=True)
        _remove_duckdb_sidecar_files(temp_path)
        shutil.rmtree(duckdb_temp_dir, ignore_errors=True)
        shutil.rmtree(validation_temp_dir, ignore_errors=True)
        raise
    shutil.rmtree(duckdb_temp_dir, ignore_errors=True)
    shutil.rmtree(validation_temp_dir, ignore_errors=True)

    previous_metadata = metadata_path.read_bytes() if metadata_path.exists() else None
    try:
        serving_export_metadata.write_metadata_file(metadata_path, metadata)
        temp_path.replace(final_path)
    except Exception:
        temp_path.unlink(missing_ok=True)
        _remove_duckdb_sidecar_files(temp_path)
        serving_export_metadata.restore_metadata_file(metadata_path, previous_metadata)
        raise
    return ExportResult(
        export_id=config.export_id,
        duckdb_path=str(final_path),
        metadata_path=str(metadata_path),
        duckdb_size_bytes=duckdb_size_bytes,
        source_size_bytes=sum(stat.size_bytes for stat in source_stats),
        source_row_count=sum(stat.row_count for stat in source_stats),
        exported_table_count=len(MART_TABLES),
    )


def _enforce_duckdb_size(duckdb_size_bytes: int, max_duckdb_bytes: int) -> None:
    if duckdb_size_bytes > max_duckdb_bytes:
        raise RuntimeError(f"DuckDB export size {duckdb_size_bytes} exceeds configured limit {max_duckdb_bytes}")


def duckdb_module() -> ModuleType:
    """Import and return the duckdb runtime module."""
    try:
        duckdb = import_module("duckdb")
    except ModuleNotFoundError as exc:
        raise RuntimeError("dag_serving_export requires the duckdb Python package in the Airflow image") from exc
    return duckdb


def build_duckdb_file(
    duckdb_mod: ModuleType,
    path: Path,
    build_input: DuckdbBuildInput,
) -> None:
    """Materialize every serving mart table and embedded metadata into a monolithic DuckDB file."""
    with duckdb_mod.connect(str(path)) as connection:
        configure_duckdb_build_connection(connection, build_input.temp_directory)
        for table_name in MART_TABLES:
            connection.execute(
                f"create table {_identifier(table_name)} as select {_export_select_list(table_name)} from read_parquet({_duckdb_path_list(build_input.parquet_paths_by_table[table_name])})"
            )
        _create_export_metadata_tables(connection, build_input)


def build_partitioned_catalog_file(
    duckdb_mod: ModuleType,
    path: Path,
    build_input: DuckdbBuildInput,
) -> None:
    """Build a small DuckDB catalog over stable, locally cached Parquet shards."""
    with duckdb_mod.connect(str(path)) as connection:
        configure_duckdb_build_connection(connection, build_input.temp_directory)
        for table_name in GLOBAL_EXPORT_TABLES:
            connection.execute(
                f"create table {_identifier(table_name)} as select {_export_select_list(table_name)} from read_parquet({_duckdb_path_list(build_input.parquet_paths_by_table[table_name])})"
            )
        for table_name in SHARDED_EXPORT_TABLES:
            catalog_paths = serving_export_local_cache.partitioned_catalog_paths(
                build_input.config,
                build_input.parquet_paths_by_table[table_name],
            )
            connection.execute(
                f"create view {_identifier(table_name)} as select {_export_select_list(table_name)} from read_parquet({_duckdb_path_list(catalog_paths)}, hive_partitioning = false)"
            )
        _create_export_metadata_tables(connection, build_input)


def _create_export_metadata_tables(connection: DuckdbConnection, build_input: DuckdbBuildInput) -> None:
    connection.execute(
        """
        create table export_table_stats (
            table_name varchar,
            row_count ubigint,
            source_size_bytes ubigint,
            min_date varchar,
            max_date varchar,
            date_count ubigint
        )
        """
    )
    connection.executemany(
        "insert into export_table_stats values (?, ?, ?, ?, ?, ?)",
        [
            (stat.table_name, stat.row_count, stat.size_bytes, stat.min_date, stat.max_date, stat.date_count)
            for stat in build_input.source_stats
        ],
    )
    connection.execute(
        """
        create table export_metadata (
            export_id varchar,
            export_version varchar,
            source_mode varchar,
            exported_at timestamptz,
            source_project varchar,
            source_dataset varchar,
            source_size_bytes ubigint,
            source_row_count ubigint,
            exported_table_count ubigint,
            duckdb_file_size_bytes ubigint
        )
        """
    )
    connection.execute(
        "insert into export_metadata values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            build_input.config.export_id,
            EXPORT_VERSION,
            EXPORT_SOURCE_MODE,
            build_input.exported_at,
            GCP_PROJECT,
            BIGQUERY_MARTS_DATASET,
            sum(stat.size_bytes for stat in build_input.source_stats),
            sum(stat.row_count for stat in build_input.source_stats),
            len(MART_TABLES),
            0,
        ],
    )


def configure_duckdb_build_connection(connection: DuckdbConnection, temp_directory: Path) -> None:
    """Apply worker memory, thread, and spill-directory caps to a DuckDB build connection."""
    temp_directory_sql = temp_directory.as_posix().replace("'", "''")
    # Build runs on a constrained Airflow worker; cap memory/threads and spill under the serving mount.
    connection.execute(f"set temp_directory = '{temp_directory_sql}'")
    connection.execute(f"set max_temp_directory_size = '{DUCKDB_TEMP_DIRECTORY_LIMIT}'")
    connection.execute(f"set memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    connection.execute(f"set threads = {DUCKDB_THREADS}")
    # Do not rely on Parquet import order; serving queries must specify their own ordering.
    connection.execute("set preserve_insertion_order = false")


def _update_duckdb_file_size(duckdb_mod: ModuleType, path: Path, duckdb_size_bytes: int) -> None:
    with duckdb_mod.connect(str(path)) as connection:
        connection.execute("update export_metadata set duckdb_file_size_bytes = ?", [duckdb_size_bytes])


def run_semantic_validation(
    config: ExportConfig,
    path: Path,
    temp_directory: Path,
) -> dict[str, object]:
    """Run the isolated serving semantic validator subprocess and verify its JSON report."""
    validator_path = Path(__file__).with_name("serving_export_validator.py")
    command = [
        sys.executable,
        str(validator_path),
        str(path),
        "--memory-limit-mb",
        str(config.validation_memory_limit_mb),
        "--temp-limit-mb",
        str(config.validation_temp_limit_mb),
        "--threads",
        str(config.validation_threads),
        "--temp-directory",
        str(temp_directory),
    ]
    for partition_date in config.changed_partition_dates:
        command.extend(["--date", partition_date])
    process = subprocess.Popen(  # noqa: S603 - command uses fixed local code and validated scalar arguments.
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        stdout, stderr = process.communicate(timeout=config.validation_timeout_seconds)
    except subprocess.TimeoutExpired as exc:
        _kill_validation_process(process)
        process.communicate()
        raise RuntimeError(
            f"Serving semantic validation timed out after {config.validation_timeout_seconds} seconds"
        ) from exc
    if process.returncode != 0:
        error = stderr.strip()[-1000:] or f"exit code {process.returncode}"
        raise RuntimeError(f"Serving semantic validation failed: {error}")
    if len(stdout.encode("utf-8")) > SEMANTIC_VALIDATION_MAX_REPORT_BYTES:
        raise RuntimeError("Serving semantic validation report exceeds configured bound")
    try:
        report = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Serving semantic validation returned invalid JSON") from exc
    return validate_semantic_report(report)


def _kill_validation_process(process: subprocess.Popen[str]) -> None:
    if os.name == "posix":
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            return
        return
    process.kill()


def validate_semantic_report(report: object) -> dict[str, object]:
    """Validate the structure and warning payloads returned by the semantic validator subprocess."""
    if not isinstance(report, dict) or report.get("status") not in {"pass", "warning"}:
        raise TypeError("Serving semantic validation returned an invalid report")
    report_dict = cast("dict[str, object]", report)
    warnings = report_dict.get("warnings")
    checked_dates = report_dict.get("checked_dates")
    warning_count = report_dict.get("warning_count")
    warnings_truncated = report_dict.get("warnings_truncated")
    if (
        not isinstance(warnings, list)
        or not isinstance(checked_dates, list)
        or not all(isinstance(value, str) and EXPORT_DATE_PATTERN.fullmatch(value) for value in checked_dates)
        or not isinstance(warning_count, int)
        or warning_count < len(warnings)
        or not isinstance(warnings_truncated, bool)
        or warnings_truncated != (warning_count > len(warnings))
        or (not warnings_truncated and warning_count != len(warnings))
        or len(warnings) > SEMANTIC_VALIDATION_MAX_WARNINGS
        or report_dict["status"] != ("warning" if warning_count else "pass")
    ):
        raise TypeError("Serving semantic validation returned an invalid report")
    for warning in warnings:
        if not isinstance(warning, dict):
            raise TypeError("Serving semantic validation returned an invalid report")
        code = warning.get("code")
        if not isinstance(code, str) or set(warning) != SEMANTIC_WARNING_FIELDS.get(code):
            raise TypeError("Serving semantic validation returned an invalid report")
        service_date = warning.get("service_date")
        if not isinstance(service_date, str) or not EXPORT_DATE_PATTERN.fullmatch(service_date):
            raise TypeError("Serving semantic validation returned an invalid report")
    return report_dict


def _record_semantic_validation(
    duckdb_mod: ModuleType,
    path: Path,
    report: dict[str, object],
) -> None:
    with duckdb_mod.connect(str(path)) as connection:
        connection.execute("alter table export_metadata add column semantic_validation_status varchar")
        connection.execute("alter table export_metadata add column semantic_validation_warnings_json varchar")
        connection.execute(
            "update export_metadata set semantic_validation_status = ?, semantic_validation_warnings_json = ?",
            [report["status"], json.dumps(report["warnings"], sort_keys=True)],
        )


def validate_duckdb_export(duckdb_mod: ModuleType, path: Path, source_stats: Sequence[TableStats]) -> None:
    """Verify every exported DuckDB table exists, is populated, and matches BigQuery row counts."""
    with duckdb_mod.connect(str(path), read_only=True) as connection:
        table_rows = connection.execute(
            "select table_name from information_schema.tables where table_schema = 'main'"
        ).fetchall()
        actual_tables = {row[0] for row in table_rows}
        required_tables = set(MART_TABLES) | {"export_metadata", "export_table_stats"}
        missing_tables = sorted(required_tables - actual_tables)
        if missing_tables:
            raise RuntimeError(f"DuckDB export missing tables: {', '.join(missing_tables)}")

        for table_name in [
            "dim_serving_date",
            "dim_stop_group_current",
            "dim_stop_post_current",
            "mart_mode_window_summary",
            "mart_line_window_summary",
            "mart_stop_group_window_summary",
            "mart_stop_post_window_summary",
            "mart_entity_rankings",
            "mart_hour_window_summary",
            "mart_entity_timeline_daily",
            "mart_trip_daily",
            "mart_pipeline_status",
        ]:
            row_count = connection.execute(f"select count(*) from {_identifier(table_name)}").fetchone()[0]
            if row_count == 0:
                raise RuntimeError(f"DuckDB export required table is empty: {table_name}")

        for stat in source_stats:
            row_count = connection.execute(f"select count(*) from {_identifier(stat.table_name)}").fetchone()[0]
            if row_count != stat.row_count:
                raise RuntimeError(
                    f"DuckDB export row count mismatch for {stat.table_name}: expected {stat.row_count}, got {row_count}"
                )


def _remove_duckdb_sidecar_files(path: Path) -> None:
    path.with_name(f"{path.name}.wal").unlink(missing_ok=True)


def _export_select_list(table_name: str) -> str:
    columns = EXPORT_COLUMNS_BY_TABLE.get(table_name)
    return "*" if columns is None else ", ".join(_identifier(column) for column in columns)


def _identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _duckdb_path_list(paths: Iterable[Path]) -> str:
    quoted_paths = ", ".join("'" + path.as_posix().replace("'", "''") + "'" for path in paths)
    return f"[{quoted_paths}]"
