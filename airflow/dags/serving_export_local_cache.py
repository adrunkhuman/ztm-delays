from __future__ import annotations

import json
import logging
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import serving_export_extract
import serving_export_metadata
from serving_export_config import (
    GLOBAL_EXPORT_TABLES,
    LOCAL_GENERATION_INACTIVE_MARKER,
    LOCAL_GENERATION_PENDING_MARKER,
    LOCAL_PARTITION_DIRECTORY,
    PARTITION_CACHE_MANIFEST,
    SHARDED_EXPORT_TABLES,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from google.cloud import bigquery, storage
    from serving_export_config import ExportConfig

LOGGER = logging.getLogger(__name__)


def extract_partitioned_store_inputs(
    bigquery_client: bigquery.Client,
    storage_client: storage.Client,
    config: ExportConfig,
    local_export_dir: Path,
) -> dict[str, list[Path]]:
    """Download global tables and refresh changed local Parquet partition caches."""
    remove_all_incomplete_local_generations(config)
    parquet_paths_by_table = {}
    for table_name in GLOBAL_EXPORT_TABLES:
        serving_export_extract.extract_mart_to_gcs(bigquery_client, config, table_name)
        parquet_paths_by_table[table_name] = serving_export_extract.download_mart_parquet(
            storage_client,
            config,
            table_name,
            local_export_dir,
        )

    for table_name in SHARDED_EXPORT_TABLES:
        serving_export_extract.sync_partition_cache(bigquery_client, storage_client, config, table_name)
        partition_dates = [
            partition_date.isoformat()
            for partition_date in serving_export_extract.table_partition_dates(bigquery_client, table_name)
        ]
        refresh_dates = set(config.changed_partition_dates or partition_dates)
        deactivate_removed_local_partitions(config, table_name, set(partition_dates))
        paths = []
        for partition_date in partition_dates:
            active_paths = active_local_partition_paths(config, table_name, partition_date)
            if partition_date in refresh_dates or not active_paths:
                active_paths = replace_local_partition_cache(
                    storage_client,
                    config,
                    table_name,
                    partition_date,
                )
            paths.extend(active_paths)
        if not paths:
            raise RuntimeError(f"No local Parquet partitions found for {table_name}")
        parquet_paths_by_table[table_name] = paths
    return parquet_paths_by_table


def replace_local_partition_cache(
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
    partition_date: str,
) -> list[Path]:
    """Download a new local Parquet partition generation and atomically update its manifest."""
    date_column = SHARDED_EXPORT_TABLES[table_name]
    cache_prefix = serving_export_extract.partition_cache_prefix(config, table_name, date_column, partition_date)
    bucket = storage_client.bucket(config.gcs_bucket)
    blobs = list(bucket.list_blobs(prefix=f"{cache_prefix}/"))
    blob_names = serving_export_extract.active_partition_blob_names(blobs, cache_prefix)
    if not blob_names:
        raise RuntimeError(f"No active GCS partition cache found for {table_name} {partition_date}")

    config.output_dir.mkdir(parents=True, exist_ok=True)
    remove_incomplete_local_generations(config, table_name, partition_date)
    blobs_by_name = {blob.name: blob for blob in blobs}
    required_bytes = sum(int(blobs_by_name[name].size or 0) for name in blob_names)
    free_bytes = shutil.disk_usage(config.output_dir).free
    if free_bytes - required_bytes < config.partitioned_store_min_free_bytes:
        raise RuntimeError(
            f"Insufficient serving disk headroom for {table_name} {partition_date}: "
            f"free={free_bytes}, download={required_bytes}, required_free={config.partitioned_store_min_free_bytes}"
        )

    partition_dir = local_partition_cache_dir(config, table_name, date_column, partition_date)
    generation_dir = partition_dir / f"generation={config.export_id}"
    if generation_dir.exists():
        raise RuntimeError(f"Local partition generation already exists: {generation_dir}")
    generation_dir.mkdir(parents=True)
    pending_marker = generation_dir / LOCAL_GENERATION_PENDING_MARKER
    pending_marker.touch()

    paths = []
    try:
        for blob_name in blob_names:
            path = generation_dir / Path(blob_name).name
            bucket.blob(blob_name).download_to_filename(str(path))
            paths.append(path)
        serving_export_metadata.write_metadata_file(
            partition_dir / PARTITION_CACHE_MANIFEST,
            {
                "export_id": config.export_id,
                "parquet_files": [path.relative_to(config.output_dir).as_posix() for path in paths],
            },
        )
        pending_marker.unlink()
    except Exception:
        shutil.rmtree(generation_dir, ignore_errors=True)
        raise
    return paths


def active_local_partition_paths(
    config: ExportConfig,
    table_name: str,
    partition_date: str,
) -> list[Path]:
    """Resolve and validate the active local Parquet files listed in a partition manifest."""
    date_column = SHARDED_EXPORT_TABLES[table_name]
    partition_dir = local_partition_cache_dir(config, table_name, date_column, partition_date)
    manifest_path = partition_dir / PARTITION_CACHE_MANIFEST
    if not manifest_path.exists():
        return []

    payload = json.loads(manifest_path.read_bytes())
    relative_paths = payload.get("parquet_files") if isinstance(payload, dict) else None
    if (
        not isinstance(relative_paths, list)
        or not relative_paths
        or not all(isinstance(path, str) for path in relative_paths)
    ):
        raise RuntimeError(f"Invalid local partition cache manifest: {manifest_path}")

    output_dir = config.output_dir.resolve()
    expected_dir = partition_dir.resolve()
    paths = []
    for relative_path in relative_paths:
        path = (config.output_dir / relative_path).resolve()
        if not path.is_relative_to(expected_dir) or not path.is_relative_to(output_dir) or path.suffix != ".parquet":
            raise RuntimeError(f"Unsafe local partition cache path in {manifest_path}: {relative_path}")
        if not path.is_file():
            raise RuntimeError(f"Missing local partition cache file: {path}")
        paths.append(path)
    return sorted(paths)


def remove_incomplete_local_generations(
    config: ExportConfig,
    table_name: str,
    partition_date: str,
) -> int:
    """Remove interrupted generation directories left with a pending marker for one partition."""
    date_column = SHARDED_EXPORT_TABLES[table_name]
    partition_dir = local_partition_cache_dir(config, table_name, date_column, partition_date)
    active_generation_dirs = {path.parent for path in active_local_partition_paths(config, table_name, partition_date)}
    deleted_count = 0
    for generation_dir in partition_dir.glob("generation=*"):
        pending_marker = generation_dir / LOCAL_GENERATION_PENDING_MARKER
        if not pending_marker.exists():
            continue
        if generation_dir.resolve() in active_generation_dirs:
            pending_marker.unlink()
            continue
        shutil.rmtree(generation_dir)
        deleted_count += 1
    return deleted_count


def remove_all_incomplete_local_generations(config: ExportConfig) -> int:
    """Sweep interrupted local generation directories across every sharded mart table."""
    root = config.output_dir / LOCAL_PARTITION_DIRECTORY
    deleted_count = 0
    for table_name, date_column in SHARDED_EXPORT_TABLES.items():
        table_dir = root / table_name
        if not table_dir.exists():
            continue
        for partition_dir in table_dir.glob(f"{date_column}=*"):
            partition_date = partition_dir.name.removeprefix(f"{date_column}=")
            deleted_count += remove_incomplete_local_generations(config, table_name, partition_date)
    return deleted_count


def local_partition_cache_dir(
    config: ExportConfig,
    table_name: str,
    date_column: str,
    partition_date: str,
) -> Path:
    """Return the local directory storing generations and manifest for one mart partition."""
    return config.output_dir / LOCAL_PARTITION_DIRECTORY / table_name / f"{date_column}={partition_date}"


def deactivate_removed_local_partitions(
    config: ExportConfig,
    table_name: str,
    actual_partition_dates: set[str],
) -> None:
    """Unlink local partition manifests whose dates are no longer present in BigQuery."""
    date_column = SHARDED_EXPORT_TABLES[table_name]
    table_dir = config.output_dir / LOCAL_PARTITION_DIRECTORY / table_name
    if not table_dir.exists():
        return
    for partition_dir in table_dir.glob(f"{date_column}=*"):
        partition_date = partition_dir.name.removeprefix(f"{date_column}=")
        if partition_date not in actual_partition_dates:
            (partition_dir / PARTITION_CACHE_MANIFEST).unlink(missing_ok=True)


def cleanup_stale_local_generations(config: ExportConfig, now: datetime) -> int:
    """Mark inactive local generations and delete ones past the retention window."""
    cutoff = now - timedelta(days=config.staging_retention_days)
    deleted_count = 0
    root = config.output_dir / LOCAL_PARTITION_DIRECTORY
    for table_name, date_column in SHARDED_EXPORT_TABLES.items():
        table_dir = root / table_name
        if not table_dir.exists():
            continue
        for partition_dir in table_dir.glob(f"{date_column}=*"):
            manifest_path = partition_dir / PARTITION_CACHE_MANIFEST
            active_generation_dirs = set()
            if manifest_path.is_file():
                partition_date = partition_dir.name.removeprefix(f"{date_column}=")
                active_generation_dirs = {
                    path.parent for path in active_local_partition_paths(config, table_name, partition_date)
                }
            for generation_dir in partition_dir.glob("generation=*"):
                if generation_dir.resolve() in active_generation_dirs:
                    (generation_dir / LOCAL_GENERATION_INACTIVE_MARKER).unlink(missing_ok=True)
                    continue
                inactive_marker = generation_dir / LOCAL_GENERATION_INACTIVE_MARKER
                if not inactive_marker.exists():
                    inactive_marker.touch()
                    continue
                inactive_at = datetime.fromtimestamp(inactive_marker.stat().st_mtime, UTC)
                if inactive_at >= cutoff:
                    continue
                shutil.rmtree(generation_dir)
                deleted_count += 1
    return deleted_count


def cleanup_stale_local_generations_best_effort(config: ExportConfig, now: datetime) -> None:
    """Best-effort wrapper around stale local generation cleanup."""
    try:
        deleted_count = cleanup_stale_local_generations(config, now)
    except (OSError, RuntimeError, ValueError):
        LOGGER.warning("Failed to clean stale local serving generations", exc_info=True)
        return
    if deleted_count:
        LOGGER.info("Deleted %s stale local serving generations", deleted_count)


def validate_partitioned_store_view_root(config: ExportConfig) -> None:
    """Verify the partitioned catalog view root points to the same mount as output_dir."""
    view_root = config.partitioned_store_view_root or config.output_dir
    config.output_dir.mkdir(parents=True, exist_ok=True)
    if not view_root.is_absolute() or not view_root.is_dir() or not config.output_dir.samefile(view_root):
        raise RuntimeError(
            f"Partitioned serving view root {view_root} must resolve to the same directory as {config.output_dir}"
        )


def partitioned_catalog_paths(config: ExportConfig, paths: Sequence[Path]) -> list[Path]:
    """Rebase local Parquet shard paths onto the canonical partitioned store view root."""
    output_dir = config.output_dir.resolve()
    view_root = config.partitioned_store_view_root or output_dir
    catalog_paths = []
    for path in paths:
        resolved_path = path.resolve()
        if not resolved_path.is_relative_to(output_dir):
            raise RuntimeError(f"Partitioned serving path is outside the output directory: {path}")
        catalog_paths.append(view_root / resolved_path.relative_to(output_dir))
    return catalog_paths
