"""BigQuery query execution, contract verification, partition checks, and retention helpers."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, cast

from google.api_core.exceptions import Conflict
from google.cloud import bigquery
from ztm_airflow_common import BIGQUERY_LOCATION, GCP_PROJECT
from ztm_matcher_contracts import RAW_GTFS_SNAPSHOTS_TABLE, ArtifactValidation, MatcherConfig
from ztm_matcher_schemas import (
    ARTIFACT_SCHEMA_VERSIONS,
    ARTIFACTS,
    STABLE_INPUT_TABLES,
    ArtifactSpec,
    bigquery_schema,
    column_list,
    expected_schema,
    schema_signature,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class QueryJobRequest:
    """Bounded BigQuery query job request with deterministic retry identity."""

    query: str
    job_id: str
    max_bytes: int
    parameters: tuple[bigquery.ScalarQueryParameter, ...] = ()
    destination: str | None = None


@dataclass(frozen=True)
class PublicationTableCheck:
    """Parameters for validating one staged or stable publication partition."""

    table_id: str
    processing_date: str
    spec: ArtifactSpec
    job_id: str
    max_bytes: int
    expected_rows: int = 0


@dataclass(frozen=True)
class PartitionComparison:
    """Parameters for verifying multiset content equality between staged and stable partitions."""

    stable_table: str
    staged_table: str
    processing_date: str
    spec: ArtifactSpec
    max_bytes: int


def snapshot_gcs_path(client: bigquery.Client, snapshot_id: str) -> str:
    """Resolve the pinned GCS URI for one GTFS snapshot ID."""
    query = f"""
        select gcs_path
        from `{RAW_GTFS_SNAPSHOTS_TABLE}`
        where snapshot_id = @snapshot_id
        limit 2
    """
    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("snapshot_id", "STRING", snapshot_id)]
    )
    rows = list(client.query(query, job_config=config).result())
    if len(rows) != 1 or not getattr(rows[0], "gcs_path", None):
        raise RuntimeError(f"No exact GCS path found for GTFS snapshot {snapshot_id}")
    return str(rows[0].gcs_path)


def verify_loaded_repeated_fields(client: bigquery.Client, table_id: str, artifact: ArtifactValidation) -> None:
    """Reject a load that silently discards non-empty Parquet LIST values."""
    if not artifact.repeated_nonempty:
        return
    expressions = ", ".join(f"countif(array_length({name}) > 0) as {name}" for name, _ in artifact.repeated_nonempty)
    rows = list(client.query(f"select {expressions} from `{table_id}`", location=BIGQUERY_LOCATION).result())
    if len(rows) != 1:
        raise RuntimeError(f"Matcher repeated-field validation returned no row: {table_id}")
    loaded = rows[0]
    mismatches = {
        name: {"parquet": expected, "bigquery": int(loaded[name])}
        for name, expected in artifact.repeated_nonempty
        if int(loaded[name]) != expected
    }
    if mismatches:
        raise RuntimeError(f"Matcher load lost repeated-field evidence in {table_id}: {mismatches}")


def maintain_staging_table_retention(client: bigquery.Client, config: MatcherConfig, now: datetime) -> tuple[int, int]:
    """Delete expired run-scoped staging tables and backfill missing expirations."""
    deleted_count = 0
    expiration_count = 0
    targets = (
        (config.staging_dataset or "", "matcher_run_"),
        (config.input_dataset, "matcher_run_stage_"),
    )
    cutoff = now - timedelta(days=config.staging_retention_days)
    for dataset, table_prefix in targets:
        dataset_id = f"{GCP_PROJECT}.{dataset}"
        for item in client.list_tables(dataset_id):
            table_name = str(getattr(item, "table_id", ""))
            if not table_name.startswith(table_prefix):
                continue
            table_id = f"{dataset_id}.{table_name}"
            table = client.get_table(table_id)
            created = getattr(table, "created", None)
            if not isinstance(created, datetime):
                continue
            if created < cutoff:
                client.delete_table(table_id, not_found_ok=True)
                deleted_count += 1
                continue
            desired_expiration = created + timedelta(days=config.staging_retention_days)
            expires = getattr(table, "expires", None)
            if isinstance(expires, datetime) and expires <= desired_expiration:
                continue
            table.expires = desired_expiration
            client.update_table(table, ["expires"])
            expiration_count += 1
    return deleted_count, expiration_count


def maintain_staging_table_retention_best_effort(client: bigquery.Client, config: MatcherConfig, now: datetime) -> None:
    """Enforce staging table retention without failing the caller on transient errors."""
    try:
        deleted_count, expiration_count = maintain_staging_table_retention(client, config, now)
    except Exception:
        LOGGER.exception("Failed to maintain matcher staging table retention")
        return
    LOGGER.info(
        "Maintained matcher staging table retention: deleted_tables=%d expiration_updates=%d",
        deleted_count,
        expiration_count,
    )


def _query_parameters_match(actual: object, expected: Sequence[object]) -> bool:
    """Compare public query parameter fields without depending on client internals."""
    if actual is None or not isinstance(actual, (list, tuple)):
        return True
    actual_values = list(actual)
    if len(actual_values) != len(expected):
        return False
    return all(
        getattr(item, "name", None) == getattr(want, "name", None)
        and getattr(item, "type_", getattr(item, "type", None)) == getattr(want, "type_", getattr(want, "type", None))
        and getattr(item, "value", None) == getattr(want, "value", None)
        for item, want in zip(actual_values, expected, strict=True)
    )


def verify_query_job_identity(job: object, request: QueryJobRequest) -> None:
    """Reject recovery unless the server-visible job is this exact bounded query."""
    job_id = request.job_id
    if getattr(job, "job_id", job_id) != job_id or getattr(job, "error_result", None) is not None:
        raise RuntimeError(f"Matcher publication query did not complete successfully: {job_id}")
    if getattr(job, "state", "DONE") != "DONE":
        raise RuntimeError(f"Matcher publication query is not complete: {job_id}")
    if (actual_query := getattr(job, "query", None)) is not None and actual_query != request.query:
        raise RuntimeError(f"Matcher publication query text does not match reused job: {job_id}")
    actual_destination = getattr(job, "destination", None)
    if request.destination is not None and actual_destination is not None and str(actual_destination) != request.destination:
        raise RuntimeError(f"Matcher publication query destination does not match reused job: {job_id}")
    if (location := getattr(job, "location", None)) is not None and location != BIGQUERY_LOCATION:
        raise RuntimeError(f"Matcher publication query location does not match reused job: {job_id}")
    if (
        actual_max_bytes := getattr(job, "maximum_bytes_billed", None)
    ) is not None and actual_max_bytes != request.max_bytes:
        raise RuntimeError(f"Matcher publication query byte cap does not match reused job: {job_id}")
    configuration = getattr(job, "configuration", None)
    if configuration is not None and getattr(configuration, "maximum_bytes_billed", request.max_bytes) != request.max_bytes:
        raise RuntimeError(f"Matcher publication query byte cap does not match reused job: {job_id}")
    if configuration is not None and not _query_parameters_match(
        getattr(configuration, "query_parameters", None), request.parameters
    ):
        raise RuntimeError(f"Matcher publication query parameters do not match reused job: {job_id}")


def query_job(client: bigquery.Client, request: QueryJobRequest) -> bigquery.QueryJob:
    """Run a bounded query and only reuse an API-visible identical job on conflict."""
    config = bigquery.QueryJobConfig(
        query_parameters=list(request.parameters),
        maximum_bytes_billed=request.max_bytes,
    )
    try:
        job = client.query(
            request.query,
            job_config=config,
            job_id=request.job_id,
            location=BIGQUERY_LOCATION,
            job_retry=None,
        )
    except Conflict:
        job = client.get_job(request.job_id, project=GCP_PROJECT, location=BIGQUERY_LOCATION)
    job.result()
    verify_query_job_identity(job, request)
    return job


def publication_table_counts(client: bigquery.Client, check: PublicationTableCheck) -> dict[str, int]:
    """Count total, partition-aligned, and mismatched rows in a staged or source table."""
    job = query_job(
        client,
        QueryJobRequest(
            query=f"""
        select
            count(*) as total_rows,
            countif({check.spec.partition_field} = @processing_date) as partition_rows,
            countif({check.spec.partition_field} is null or {check.spec.partition_field} != @processing_date) as wrong_partition_rows,
            countif(processing_date is null or processing_date != @processing_date) as wrong_processing_date_rows
        from `{check.table_id}`
        """,
            job_id=check.job_id,
            max_bytes=check.max_bytes,
            parameters=(bigquery.ScalarQueryParameter("processing_date", "DATE", date.fromisoformat(check.processing_date)),),
        ),
    )
    rows = list(job.result())
    if len(rows) != 1:
        raise RuntimeError("Matcher publication validation did not return one count row")
    row = rows[0]
    values = {
        key: row.get(key) if isinstance(row, dict) else getattr(row, key, None)
        for key in ("total_rows", "partition_rows", "wrong_partition_rows", "wrong_processing_date_rows")
    }
    if not all(isinstance(value, int) for value in values.values()):
        raise TypeError("Matcher publication validation returned invalid row counts")
    return cast("dict[str, int]", values)


def stable_partition_counts(client: bigquery.Client, check: PublicationTableCheck) -> dict[str, int]:
    """Validate only the stable partition being replaced, never retained history."""
    job = query_job(
        client,
        QueryJobRequest(
            query=f"""
        select
            count(*) as total_rows,
            countif(processing_date is null or processing_date != @processing_date) as wrong_processing_date_rows
        from `{check.table_id}`
        where {check.spec.partition_field} = @processing_date
        """,
            job_id=check.job_id,
            max_bytes=check.max_bytes,
            parameters=(bigquery.ScalarQueryParameter("processing_date", "DATE", date.fromisoformat(check.processing_date)),),
        ),
    )
    rows = list(job.result())
    if len(rows) != 1:
        raise RuntimeError("Matcher publication stable validation did not return one count row")
    row = rows[0]
    values = {
        key: row.get(key) if isinstance(row, dict) else getattr(row, key, None)
        for key in ("total_rows", "wrong_processing_date_rows")
    }
    if not all(isinstance(value, int) for value in values.values()):
        raise TypeError("Matcher publication stable validation returned invalid row counts")
    return cast("dict[str, int]", values)


def require_exact_processing_partition(client: bigquery.Client, check: PublicationTableCheck) -> int:
    """Artifacts and stages must contain only the one requested processing partition."""
    counts = publication_table_counts(client, check)
    if counts["total_rows"] != check.expected_rows or counts["partition_rows"] != check.expected_rows:
        raise RuntimeError(
            f"Matcher publication {check.table_id} row count does not equal its processing "
            f"{check.spec.partition_field} partition"
        )
    if counts["wrong_partition_rows"] or counts["wrong_processing_date_rows"]:
        raise RuntimeError(
            f"Matcher publication {check.table_id} has rows outside processing_date={check.processing_date}"
        )
    return counts["total_rows"]


def require_stable_processing_partition(client: bigquery.Client, check: PublicationTableCheck) -> int:
    """Verify row count and lineage for the replaced partition in a stable table."""
    counts = stable_partition_counts(client, check)
    if counts["total_rows"] != check.expected_rows or counts["wrong_processing_date_rows"]:
        raise RuntimeError(
            f"Matcher publication {check.table_id} stable {check.spec.partition_field} partition "
            "failed lineage validation"
        )
    return counts["total_rows"]


def stable_partition_difference_counts(client: bigquery.Client, comparison: PartitionComparison) -> dict[str, int]:
    """Compare multisets via canonical JSON so repeated fields remain part of row equality."""
    columns = column_list(comparison.spec)
    query = f"""
        with staged as (
            select row_json, count(*) as row_count
            from (
                select to_json_string(struct({columns})) as row_json
                from `{comparison.staged_table}`
                where {comparison.spec.partition_field} = @processing_date
            )
            group by row_json
        ), stable as (
            select row_json, count(*) as row_count
            from (
                select to_json_string(struct({columns})) as row_json
                from `{comparison.stable_table}`
                where {comparison.spec.partition_field} = @processing_date
            )
            group by row_json
        )
        select
            coalesce((
                select sum(row_count)
                from (select row_json, row_count from staged except distinct select row_json, row_count from stable)
            ), 0) as staged_only_rows,
            coalesce((
                select sum(row_count)
                from (select row_json, row_count from stable except distinct select row_json, row_count from staged)
            ), 0) as stable_only_rows
    """
    # Do not assign a reusable job ID or use query cache: this must observe current stable contents.
    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("processing_date", "DATE", date.fromisoformat(comparison.processing_date))
        ],
        maximum_bytes_billed=comparison.max_bytes,
        use_query_cache=False,
    )
    job = client.query(query, job_config=config, location=BIGQUERY_LOCATION, job_retry=None)
    rows = list(job.result())
    if len(rows) != 1:
        raise RuntimeError("Matcher publication content validation did not return one row")
    row = rows[0]
    values = {
        key: row.get(key) if isinstance(row, dict) else getattr(row, key, None)
        for key in ("staged_only_rows", "stable_only_rows")
    }
    if not all(isinstance(value, int) for value in values.values()):
        raise TypeError("Matcher publication content validation returned invalid row differences")
    return cast("dict[str, int]", values)


def require_stable_partition_equals_stage(client: bigquery.Client, comparison: PartitionComparison) -> None:
    """Require the replaced stable partition to be multiset-identical to its stage."""
    differences = stable_partition_difference_counts(client, comparison)
    if differences["staged_only_rows"] or differences["stable_only_rows"]:
        raise RuntimeError(
            f"Matcher publication stable {comparison.spec.partition_field} partition is not content-identical "
            f"to staged {comparison.spec.key}: {differences}"
        )


def verify_table_contract(
    client: bigquery.Client, table_id: str, spec: ArtifactSpec, labels: dict[str, str] | None = None
) -> None:
    """Verify exact BigQuery schema, partition field, and optional stage labels."""
    table = client.get_table(table_id)
    if schema_signature(list(getattr(table, "schema", []))) != expected_schema(spec):
        raise RuntimeError(f"Matcher publication table schema does not exactly match {spec.key}: {table_id}")
    partitioning = getattr(table, "time_partitioning", None)
    if getattr(partitioning, "field", None) != spec.partition_field:
        raise RuntimeError(f"Matcher publication table must be partitioned by {spec.partition_field}: {table_id}")
    if labels is not None:
        actual_labels = getattr(table, "labels", None) or {}
        if {key: actual_labels.get(key) for key in labels} != labels:
            raise RuntimeError(
                f"Matcher publication stage table labels do not match immutable artifact identity: {table_id}"
            )


def ensure_stable_input_tables(client: bigquery.Client, dataset: str) -> None:
    """Idempotently create the derived matcher-input dataset and stable tables."""
    dataset_id = f"{GCP_PROJECT}.{dataset}"
    dataset_resource = bigquery.Dataset(dataset_id)
    dataset_resource.location = BIGQUERY_LOCATION
    client.create_dataset(dataset_resource, exists_ok=True)
    existing_dataset = client.get_dataset(dataset_id)
    location = getattr(existing_dataset, "location", BIGQUERY_LOCATION)
    if location != BIGQUERY_LOCATION:
        raise RuntimeError(f"Matcher input dataset must use {BIGQUERY_LOCATION}: {dataset_id}")

    for spec in ARTIFACTS:
        table_id = f"{dataset_id}.{STABLE_INPUT_TABLES[spec.key]}"
        table = bigquery.Table(table_id, schema=bigquery_schema(spec))
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field=spec.partition_field,
            require_partition_filter=True,
        )
        table.labels = {
            "managed_by": "python_matcher",
            "matcher_schema_version": ARTIFACT_SCHEMA_VERSIONS[Path(spec.filename).stem],
        }
        client.create_table(table, exists_ok=True)
        verify_table_contract(client, table_id, spec)
