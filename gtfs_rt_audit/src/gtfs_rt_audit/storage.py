"""Parquet serialization, local archive writes, and GCS upload/download helpers."""

from __future__ import annotations

import io
import logging
import os
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, date, timedelta
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage

from gtfs_rt_audit.schema import (
    WARSAW_TZ,
    SnapshotRow,
    deduplicate_and_sort,
    rows_digest,
    rows_to_table,
)

LOGGER = logging.getLogger(__name__)


def is_gcs_uri(value: str) -> bool:
    return value.startswith("gs://")


def parse_gcs_uri(uri: str) -> tuple[str, str]:
    """Split 'gs://bucket/prefix' into (bucket, prefix_without_leading_slash)."""
    if not is_gcs_uri(uri):
        raise ValueError(f"Expected gs:// URI, got: {uri!r}")
    without_scheme = uri.removeprefix("gs://")
    bucket, _, prefix = without_scheme.partition("/")
    if not bucket:
        raise ValueError(f"GCS URI is missing a bucket name: {uri!r}")
    return bucket, prefix.strip("/")


def serialize_parquet(rows: Sequence[SnapshotRow]) -> bytes:
    """Serialize normalized snapshot rows to zstd-compressed Parquet bytes."""
    table = rows_to_table(rows)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    return buffer.getvalue()


def partition_rows_by_warsaw_date(rows: Sequence[SnapshotRow]) -> dict[date, list[SnapshotRow]]:
    """Group snapshot rows by their Europe/Warsaw calendar date."""
    grouped: dict[date, list[SnapshotRow]] = defaultdict(list)
    for row in rows:
        local_date = row.timestamp.astimezone(WARSAW_TZ).date()
        grouped[local_date].append(row)
    return {dt: deduplicate_and_sort(items) for dt, items in sorted(grouped.items())}


def part_filename(rows: Sequence[SnapshotRow]) -> str:
    """Build a chronological, content-addressed Parquet part filename."""
    ordered = deduplicate_and_sort(rows)
    if not ordered:
        raise ValueError("Cannot build a part filename for an empty batch")
    first_ts = ordered[0].timestamp.astimezone(UTC)
    digest = rows_digest(ordered)
    return f"part-{first_ts:%Y%m%dT%H%M%SZ}-{digest}.parquet"


def partition_relative_path(partition_date: date, rows: Sequence[SnapshotRow]) -> str:
    return f"dt={partition_date:%Y-%m-%d}/{part_filename(rows)}"


def write_local_partition(local_dir: Path, partition_date: date, rows: Sequence[SnapshotRow]) -> Path:
    """Atomically write one date-partitioned Parquet file under local_dir."""
    ordered = deduplicate_and_sort(rows)
    destination = local_dir / partition_relative_path(partition_date, ordered)
    destination.parent.mkdir(parents=True, exist_ok=True)
    payload = serialize_parquet(ordered)
    temp_path = destination.with_suffix(f".tmp-{os.getpid()}.parquet")
    try:
        temp_path.write_bytes(payload)
        os.replace(temp_path, destination)
    except Exception:
        temp_path.unlink(missing_ok=True)
        raise
    return destination


def upload_gcs_partition(
    bucket: Any,
    gcs_prefix: str,
    partition_date: date,
    rows: Sequence[SnapshotRow],
) -> str:
    """Upload one date-partitioned Parquet batch to GCS with create-only idempotency."""
    ordered = deduplicate_and_sort(rows)
    prefix = gcs_prefix.strip("/")
    relative = partition_relative_path(partition_date, ordered)
    blob_path = f"{prefix}/{relative}" if prefix else relative
    payload = serialize_parquet(ordered)
    blob = bucket.blob(blob_path)
    try:
        blob.upload_from_file(
            io.BytesIO(payload),
            content_type="application/octet-stream",
            if_generation_match=0,
        )
    except PreconditionFailed:
        LOGGER.info("gtfs-rt parquet already exists gcs_path=gs://%s/%s rows=%d", bucket.name, blob_path, len(ordered))
    else:
        LOGGER.info("uploaded gtfs-rt parquet gcs_path=gs://%s/%s rows=%d", bucket.name, blob_path, len(ordered))
    return f"gs://{bucket.name}/{blob_path}"


def discover_local_parquet_inputs(
    path: Path,
    *,
    target_date: date | None = None,
    include_next_day: bool = True,
) -> list[Path]:
    """Discover local Parquet files from a single file, date-partitioned root, or flat directory."""
    if not path.exists():
        raise FileNotFoundError(f"Path does not exist: {path}")
    if path.is_file():
        return [path]

    if target_date is not None:
        date_dir = path / f"dt={target_date:%Y-%m-%d}"
        if date_dir.is_dir():
            files = sorted(date_dir.glob("*.parquet"))
            if include_next_day:
                next_dir = path / f"dt={target_date + timedelta(days=1):%Y-%m-%d}"
                if next_dir.is_dir():
                    files.extend(sorted(next_dir.glob("*.parquet")))
            return files

    direct = sorted(path.glob("*.parquet"))
    if direct:
        return direct
    return sorted(path.rglob("*.parquet"))


def download_gcs_parquet_inputs(
    uri: str,
    target_dir: Path,
    *,
    target_date: date | None = None,
    include_next_day: bool = True,
    client: Any | None = None,
) -> list[Path]:
    """Download Parquet blob(s) from a gs:// file or prefix URI into target_dir."""
    bucket_name, prefix = parse_gcs_uri(uri)
    gcs_client = client if client is not None else storage.Client()
    bucket = gcs_client.bucket(bucket_name)

    if prefix.endswith(".parquet"):
        blob = bucket.blob(prefix)
        destination = target_dir / Path(prefix).name
        destination.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(str(destination))
        return [destination]

    search_prefixes: list[str] = []
    if target_date is not None and f"dt={target_date:%Y-%m-%d}" not in prefix.split("/"):
        base = f"{prefix}/" if prefix else ""
        search_prefixes.append(f"{base}dt={target_date:%Y-%m-%d}/")
        if include_next_day:
            search_prefixes.append(f"{base}dt={target_date + timedelta(days=1):%Y-%m-%d}/")

    blobs: list[Any] = []
    for candidate_prefix in search_prefixes:
        found = [b for b in bucket.list_blobs(prefix=candidate_prefix) if str(b.name).endswith(".parquet")]
        blobs.extend(found)

    if not blobs:
        fallback_prefix = f"{prefix}/" if prefix else ""
        blobs = [b for b in bucket.list_blobs(prefix=fallback_prefix) if str(b.name).endswith(".parquet")]

    downloaded: list[Path] = []
    for blob in sorted(blobs, key=lambda item: str(item.name)):
        name = str(blob.name)
        relative = name.removeprefix(f"{prefix}/") if prefix and name.startswith(f"{prefix}/") else name
        destination = target_dir / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(str(destination))
        downloaded.append(destination)
    return downloaded
