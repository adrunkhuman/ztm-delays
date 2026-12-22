from __future__ import annotations

import json
import logging
import re
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery
from serving_export_config import (
    DATE_RANGE_SQL_BY_TABLE,
    EXPORT_COLUMNS_BY_TABLE,
    EXPORT_DATE_PATTERN,
    MART_TABLES,
    PARTITION_CACHE_MANIFEST,
    PARTITIONED_EXPORT_TABLES,
    SHARDED_EXPORT_TABLES,
    StagingCleanupResult,
    TableStats,
)
from ztm_airflow_common import BIGQUERY_LOCATION, BIGQUERY_MARTS_DATASET, GCP_PROJECT

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from google.cloud import storage
    from serving_export_config import ExportConfig

LOGGER = logging.getLogger(__name__)


def source_table_stats(client: bigquery.Client) -> list[TableStats]:
    """Collect BigQuery row counts, sizes, and partition date ranges for exported marts."""
    stats_by_table = {}
    partitioned_table_names = set()
    for table_name in MART_TABLES:
        table_ref = f"{GCP_PROJECT}.{BIGQUERY_MARTS_DATASET}.{table_name}"
        try:
            table = client.get_table(table_ref)
        except NotFound:
            continue
        if (
            getattr(table, "time_partitioning", None) is not None
            or getattr(table, "range_partitioning", None) is not None
        ):
            partitioned_table_names.add(table_name)
        stats_by_table[table_name] = TableStats(
            table_name=table_name,
            row_count=int(table.num_rows or 0),
            size_bytes=int(table.num_bytes or 0),
        )

    dated_stats = {stat.table_name: stat for stat in _source_date_ranges(client, partitioned_table_names)}
    return [
        TableStats(
            table_name=table_name,
            row_count=stats_by_table[table_name].row_count,
            size_bytes=stats_by_table[table_name].size_bytes,
            min_date=dated_stats.get(table_name, stats_by_table[table_name]).min_date,
            max_date=dated_stats.get(table_name, stats_by_table[table_name]).max_date,
            date_count=dated_stats.get(table_name, stats_by_table[table_name]).date_count,
        )
        for table_name in MART_TABLES
        if table_name in stats_by_table
    ]


def _source_date_ranges(client: bigquery.Client, partitioned_table_names: set[str]) -> list[TableStats]:
    stats = []
    for table_name in DATE_RANGE_SQL_BY_TABLE:
        if table_name not in MART_TABLES or table_name not in partitioned_table_names:
            continue
        partition_dates = table_partition_dates(client, table_name)
        if not partition_dates:
            continue
        stats.append(
            TableStats(
                table_name=table_name,
                row_count=0,
                size_bytes=0,
                min_date=partition_dates[0].isoformat(),
                max_date=partition_dates[-1].isoformat(),
                date_count=len(partition_dates),
            )
        )
    return stats


def table_partition_dates(client: bigquery.Client, table_name: str) -> list[date]:
    """Return sorted ISO dates for daily BigQuery partitions on a mart table."""
    table_ref = f"{GCP_PROJECT}.{BIGQUERY_MARTS_DATASET}.{table_name}"
    partitions = []
    for partition_id in client.list_partitions(table_ref):
        if not isinstance(partition_id, str) or not re.fullmatch(r"\d{8}", partition_id):
            continue
        partitions.append(date.fromisoformat(f"{partition_id[:4]}-{partition_id[4:6]}-{partition_id[6:]}"))
    return sorted(partitions)


def validate_source_stats(stats: Sequence[TableStats], max_source_bytes: int | None) -> None:
    """Verify every required mart table exists, is non-empty, and respects the size guardrail."""
    found_tables = {stat.table_name for stat in stats}
    missing_tables = sorted(set(MART_TABLES) - found_tables)
    if missing_tables:
        raise RuntimeError(f"Missing mart tables for serving export: {', '.join(missing_tables)}")

    empty_required_tables = sorted(
        stat.table_name
        for stat in stats
        if stat.table_name
        in {
            "dim_serving_date",
            "fct_expected_stop_event",
            "mart_mode_window_summary",
            "mart_line_window_summary",
            "mart_stop_group_window_summary",
            "mart_stop_post_window_summary",
            "mart_entity_rankings",
            "mart_trip_daily",
            "mart_pipeline_status",
        }
        and stat.row_count == 0
    )
    if empty_required_tables:
        raise RuntimeError(f"Required serving tables are empty: {', '.join(empty_required_tables)}")

    source_size_bytes = sum(stat.size_bytes for stat in stats)
    if max_source_bytes is not None and source_size_bytes > max_source_bytes:
        raise RuntimeError(
            f"Serving export source size {source_size_bytes} exceeds configured limit {max_source_bytes}"
        )


def extract_and_download_marts(
    bigquery_client: bigquery.Client,
    storage_client: storage.Client,
    config: ExportConfig,
    local_export_dir: Path,
) -> dict[str, list[Path]]:
    """Extract all mart tables to GCS and download their Parquet files locally."""
    parquet_paths_by_table = {}
    for table_name in MART_TABLES:
        if table_name in PARTITIONED_EXPORT_TABLES and config.changed_partition_dates:
            sync_partition_cache(bigquery_client, storage_client, config, table_name)
            parquet_paths_by_table[table_name] = download_partitioned_mart_parquet(
                storage_client, config, table_name, local_export_dir
            )
            continue

        extract_mart_to_gcs(bigquery_client, config, table_name)
        parquet_paths_by_table[table_name] = download_mart_parquet(storage_client, config, table_name, local_export_dir)
    return parquet_paths_by_table


def extract_mart_to_gcs(client: bigquery.Client, config: ExportConfig, table_name: str) -> None:
    """Export an entire mart table from BigQuery to GCS staging as ZSTD Parquet."""
    destination_uri = _table_extract_uri(config, table_name)
    job_id = _bigquery_job_id("serving_export", config.export_id, table_name)
    try:
        job = start_parquet_export(client, table_name, destination_uri, job_id)
    except Conflict:
        raise RuntimeError(
            f"Serving export job already exists for export_id={config.export_id} table={table_name}"
        ) from None
    job.result()


def start_parquet_export(
    client: bigquery.Client,
    table_name: str,
    destination_uri: str,
    job_id: str,
    partition_date: str | None = None,
) -> bigquery.ExtractJob | bigquery.QueryJob:
    """Start a ZSTD Parquet export; extract jobs are free, column subsets need a query."""
    source_table = f"{GCP_PROJECT}.{BIGQUERY_MARTS_DATASET}.{table_name}"
    columns = EXPORT_COLUMNS_BY_TABLE.get(table_name)
    if columns is None:
        if partition_date is not None:
            source_table = f"{source_table}${partition_date.replace('-', '')}"
        job_config = bigquery.ExtractJobConfig(
            destination_format=bigquery.DestinationFormat.PARQUET,
            compression=bigquery.Compression.ZSTD,
        )
        return client.extract_table(
            source_table, destination_uri, job_config=job_config, job_id=job_id, location=BIGQUERY_LOCATION
        )
    partition_filter = ""
    if partition_date is not None:
        if not EXPORT_DATE_PATTERN.fullmatch(partition_date):
            raise ValueError(f"Invalid partition date: {partition_date}")
        partition_filter = f"where {SHARDED_EXPORT_TABLES[table_name]} = date '{partition_date}'"
    query = f"""
        export data options (uri = '{destination_uri}', format = 'PARQUET', compression = 'ZSTD', overwrite = true)
        as select {", ".join(columns)}
        from `{source_table}`
        {partition_filter}
    """  # noqa: S608 - columns, table, and partition_date come from fixed allowlists and regex validation
    return client.query(query, job_id=job_id, location=BIGQUERY_LOCATION)


def sync_partition_cache(
    bigquery_client: bigquery.Client,
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
) -> None:
    """Synchronize the GCS partition cache for a sharded mart table."""
    partition_dates = tuple(
        partition_date.isoformat() for partition_date in table_partition_dates(bigquery_client, table_name)
    )
    actual_partition_dates = set(partition_dates)
    date_column = SHARDED_EXPORT_TABLES[table_name]
    changed_partition_dates = config.changed_partition_dates
    if config.partitioned_store and not changed_partition_dates:
        changed_partition_dates = partition_dates
    changed_partition_date_set = set(changed_partition_dates)
    cached_dates = cached_partition_dates(storage_client, config, table_name, date_column)
    for partition_date in cached_dates - actual_partition_dates:
        _delete_partition_cache(storage_client, config, table_name, date_column, partition_date)

    for partition_date in changed_partition_dates:
        if partition_date in actual_partition_dates:
            _extract_mart_partition_to_cache(bigquery_client, storage_client, config, table_name, partition_date)

    for partition_date in partition_dates:
        if partition_date in cached_dates or partition_date in changed_partition_date_set:
            continue
        _extract_mart_partition_to_cache(
            bigquery_client,
            storage_client,
            config,
            table_name,
            partition_date,
        )


def _delete_partition_cache(
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
    date_column: str,
    partition_date: str,
) -> None:
    bucket = storage_client.bucket(config.gcs_bucket)
    cache_prefix = partition_cache_prefix(config, table_name, date_column, partition_date)
    for blob in list(bucket.list_blobs(prefix=f"{cache_prefix}/")):
        bucket.blob(blob.name).delete()


def _extract_mart_partition_to_cache(
    bigquery_client: bigquery.Client,
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
    partition_date: str,
) -> None:
    date_column = SHARDED_EXPORT_TABLES[table_name]
    destination_uri = _partition_staging_extract_uri(config, table_name, date_column, partition_date)
    job_id = _bigquery_job_id("serving_export_partition", config.export_id, table_name, partition_date)
    try:
        job = start_parquet_export(bigquery_client, table_name, destination_uri, job_id, partition_date)
    except Conflict:
        raise RuntimeError(
            f"Serving export partition job already exists for export_id={config.export_id} table={table_name}"
        ) from None
    job.result()
    _replace_partition_cache(storage_client, config, table_name, date_column, partition_date)


def cached_partition_dates(
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
    date_column: str,
) -> set[str]:
    """Return ISO dates currently backed by an active GCS partition cache."""
    bucket = storage_client.bucket(config.gcs_bucket)
    table_prefix = _partition_table_cache_prefix(config, table_name)
    blobs_by_date: dict[str, list[storage.Blob]] = {}
    partition_prefix = f"{date_column}="
    for blob in bucket.list_blobs(prefix=table_prefix):
        relative_name = blob.name.removeprefix(table_prefix)
        partition_dir = relative_name.split("/", maxsplit=1)[0]
        if not partition_dir.startswith(partition_prefix):
            continue
        partition_date = partition_dir.removeprefix(partition_prefix)
        blobs_by_date.setdefault(partition_date, []).append(blob)
    return {
        partition_date
        for partition_date, blobs in blobs_by_date.items()
        if active_partition_blob_names(blobs, partition_cache_prefix(config, table_name, date_column, partition_date))
    }


def _replace_partition_cache(
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
    date_column: str,
    partition_date: str,
) -> None:
    bucket = storage_client.bucket(config.gcs_bucket)
    cache_prefix = partition_cache_prefix(config, table_name, date_column, partition_date)
    staging_prefix = _partition_staging_prefix(config, table_name, date_column, partition_date)
    staging_blobs = [blob for blob in bucket.list_blobs(prefix=f"{staging_prefix}/") if blob.name.endswith(".parquet")]
    if not staging_blobs:
        raise RuntimeError(f"Partitioned export produced no parquet files for {table_name} {partition_date}")

    old_blobs = list(bucket.list_blobs(prefix=f"{cache_prefix}/"))
    generation_prefix = f"{cache_prefix}/generation={config.export_id}"
    new_blob_names = []
    for blob in staging_blobs:
        destination_name = f"{generation_prefix}/{Path(blob.name).name}"
        bucket.copy_blob(blob, bucket, destination_name)
        new_blob_names.append(destination_name)

    manifest_name = f"{cache_prefix}/{PARTITION_CACHE_MANIFEST}"
    bucket.blob(manifest_name).upload_from_string(
        json.dumps({"parquet_blobs": new_blob_names}, sort_keys=True),
        content_type="application/json",
    )
    for blob in old_blobs:
        if blob.name != manifest_name and blob.name not in new_blob_names:
            bucket.blob(blob.name).delete()


def active_partition_blob_names(blobs: Sequence[storage.Blob], cache_prefix: str) -> list[str]:
    """Return sorted active Parquet blob names for a cached partition directory."""
    manifest_name = f"{cache_prefix}/{PARTITION_CACHE_MANIFEST}"
    manifest = next((blob for blob in blobs if blob.name == manifest_name), None)
    available_names = {blob.name for blob in blobs}
    if manifest is not None:
        payload = json.loads(manifest.download_as_bytes())
        blob_names = payload.get("parquet_blobs") if isinstance(payload, dict) else None
        if not isinstance(blob_names, list) or not blob_names or not all(isinstance(name, str) for name in blob_names):
            raise RuntimeError(f"Invalid partition cache manifest: {manifest_name}")
        if not set(blob_names) <= available_names:
            raise RuntimeError(f"Incomplete partition cache generation: {manifest_name}")
        return sorted(blob_names)

    legacy_prefix = f"{cache_prefix}/"
    return sorted(
        blob.name
        for blob in blobs
        if blob.name.startswith(legacy_prefix)
        and "/" not in blob.name.removeprefix(legacy_prefix)
        and blob.name.endswith(".parquet")
    )


def partition_cache_prefix(config: ExportConfig, table_name: str, date_column: str, partition_date: str) -> str:
    """Return the GCS prefix for a single cached mart partition."""
    return f"{config.gcs_prefix}/partition_cache/{table_name}/{date_column}={partition_date}"


def _table_extract_uri(config: ExportConfig, table_name: str) -> str:
    return f"gs://{config.gcs_bucket}/{_table_staging_prefix(config, table_name)}/part-*.parquet"


def _partition_staging_extract_uri(
    config: ExportConfig,
    table_name: str,
    date_column: str,
    partition_date: str,
) -> str:
    return f"gs://{config.gcs_bucket}/{_partition_staging_prefix(config, table_name, date_column, partition_date)}/part-*.parquet"


def _table_staging_prefix(config: ExportConfig, table_name: str) -> str:
    return f"{config.gcs_prefix}/export_id={config.export_id}/{table_name}"


def _partition_staging_prefix(config: ExportConfig, table_name: str, date_column: str, partition_date: str) -> str:
    return f"{config.gcs_prefix}/partition_staging/export_id={config.export_id}/{table_name}/{date_column}={partition_date}"


def _partition_table_cache_prefix(config: ExportConfig, table_name: str) -> str:
    return f"{config.gcs_prefix}/partition_cache/{table_name}/"


def download_mart_parquet(
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
    local_export_dir: Path,
) -> list[Path]:
    """Download staged Parquet shards for a full-table extract into a local directory."""
    bucket = storage_client.bucket(config.gcs_bucket)
    table_dir = local_export_dir / table_name
    table_dir.mkdir(parents=True, exist_ok=True)
    blob_names = []
    for blob in bucket.list_blobs(prefix=f"{_table_staging_prefix(config, table_name)}/"):
        if not blob.name.endswith(".parquet"):
            continue
        blob_names.append(blob.name)

    paths = []
    for blob_name in sorted(blob_names):
        path = table_dir / Path(blob_name).name
        # Avoid stale listed generations; download the current object by name.
        bucket.blob(blob_name).download_to_filename(str(path))
        paths.append(path)

    if not paths:
        raise RuntimeError(f"BigQuery extract produced no parquet files for {table_name}")
    return paths


def download_partitioned_mart_parquet(
    storage_client: storage.Client,
    config: ExportConfig,
    table_name: str,
    local_export_dir: Path,
) -> list[Path]:
    """Download all active cached partition Parquet shards for a table into a local directory."""
    bucket = storage_client.bucket(config.gcs_bucket)
    table_dir = local_export_dir / table_name
    table_dir.mkdir(parents=True, exist_ok=True)
    table_prefix = _partition_table_cache_prefix(config, table_name)
    blobs_by_partition: dict[str, list[storage.Blob]] = {}
    for blob in bucket.list_blobs(prefix=table_prefix):
        relative_name = blob.name.removeprefix(table_prefix)
        partition_dir = relative_name.split("/", maxsplit=1)[0]
        if "=" not in partition_dir:
            continue
        blobs_by_partition.setdefault(partition_dir, []).append(blob)

    paths = []
    for partition_dir, blobs in sorted(blobs_by_partition.items()):
        cache_prefix = f"{table_prefix}{partition_dir}"
        for blob_name in active_partition_blob_names(blobs, cache_prefix):
            local_partition_dir = table_dir / partition_dir
            local_partition_dir.mkdir(parents=True, exist_ok=True)
            path = local_partition_dir / Path(blob_name).name
            bucket.blob(blob_name).download_to_filename(str(path))
            paths.append(path)

    if not paths:
        raise RuntimeError(f"No cached partition parquet files found for {table_name}")
    return paths


def cleanup_gcs_staging(storage_client: storage.Client, config: ExportConfig) -> None:
    """Delete current-run temporary GCS staging objects using listed generation guards."""
    bucket = storage_client.bucket(config.gcs_bucket)
    prefixes = [
        f"{config.gcs_prefix}/export_id={config.export_id}/",
        f"{config.gcs_prefix}/partition_staging/export_id={config.export_id}/",
    ]
    for prefix in prefixes:
        for blob in bucket.list_blobs(prefix=prefix):
            bucket.blob(blob.name).delete(if_generation_match=blob.generation)


def cleanup_gcs_staging_best_effort(storage_client: storage.Client, config: ExportConfig) -> None:
    """Best-effort wrapper around current-run GCS staging cleanup."""
    try:
        cleanup_gcs_staging(storage_client, config)
    except Exception:
        LOGGER.exception("Failed to clean current serving export GCS staging")


def cleanup_stale_gcs_staging(
    storage_client: storage.Client,
    config: ExportConfig,
    now: datetime,
) -> StagingCleanupResult:
    """Delete expired temporary GCS staging exports older than the configured retention window."""
    bucket = storage_client.bucket(config.gcs_bucket)
    cutoff = now - timedelta(days=config.staging_retention_days)
    temporary_roots = (
        f"{config.gcs_prefix}/export_id=",
        f"{config.gcs_prefix}/partition_staging/export_id=",
    )
    blobs_by_export: dict[str, list[storage.Blob]] = {}
    for root in temporary_roots:
        for blob in bucket.list_blobs(prefix=root):
            relative_name = blob.name.removeprefix(root)
            export_id, separator, _remainder = relative_name.partition("/")
            if not separator or not export_id:
                continue
            blobs_by_export.setdefault(export_id, []).append(blob)

    deleted_object_count = 0
    deleted_bytes = 0
    for export_id, blobs in blobs_by_export.items():
        if export_id == config.export_id or any(
            blob.updated is None or blob.generation is None or blob.updated >= cutoff for blob in blobs
        ):
            continue
        for blob in blobs:
            deleted_bytes += int(blob.size or 0)
            bucket.blob(blob.name).delete(if_generation_match=blob.generation)
            deleted_object_count += 1
    return StagingCleanupResult(
        deleted_object_count=deleted_object_count,
        deleted_bytes=deleted_bytes,
    )


def cleanup_stale_gcs_staging_best_effort(
    storage_client: storage.Client,
    config: ExportConfig,
    now: datetime,
) -> None:
    """Best-effort wrapper around expired GCS staging cleanup."""
    try:
        result = cleanup_stale_gcs_staging(storage_client, config, now)
    except Exception:
        LOGGER.exception("Failed to clean stale serving export GCS staging")
        return
    LOGGER.info(
        "Cleaned stale serving export GCS staging: deleted_objects=%d deleted_bytes=%d retention_days=%d",
        result.deleted_object_count,
        result.deleted_bytes,
        config.staging_retention_days,
    )


def _bigquery_job_id(*parts: str) -> str:
    raw_job_id = "_".join(parts)
    return re.sub(r"[^A-Za-z0-9_]", "_", raw_job_id).strip("_")[:1024]
