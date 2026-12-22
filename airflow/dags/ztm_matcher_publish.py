"""Atomic four-table staging, transaction publication, and marker finalization."""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import cast

import ztm_matcher_bigquery
import ztm_matcher_markers
import ztm_matcher_validation
from google.cloud import bigquery, storage
from ztm_airflow_common import GCP_PROJECT, GCS_BUCKET
from ztm_matcher_bigquery import PartitionComparison, PublicationTableCheck, QueryJobRequest
from ztm_matcher_contracts import (
    DEFAULT_STAGING_RETENTION_DAYS,
    PUBLICATION_JOB_VERSION,
    MatcherConfig,
    normalized_run_id,
    stage_labels,
    validated_sha256,
)
from ztm_matcher_schemas import ARTIFACTS, STABLE_INPUT_TABLES, ArtifactSpec, column_list

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class StageArtifactRequest:
    """Parameters for staging one artifact partition prior to atomic publication."""

    source_table: str
    staged_table: str
    processing_date: str
    run_id: str
    spec: ArtifactSpec
    artifact_sha256: str
    max_bytes: int
    retention_days: int = DEFAULT_STAGING_RETENTION_DAYS


def publication_table_id(
    dataset: str, processing_date: str, run_id: str, spec: ArtifactSpec, artifact_sha256: str
) -> str:
    """Return the run-scoped publication staging table ID for one artifact."""
    digest = validated_sha256(artifact_sha256)
    return (
        f"{GCP_PROJECT}.{dataset}.matcher_run_stage_{spec.table_suffix}_"
        f"{processing_date.replace('-', '')}_{normalized_run_id(run_id)}_{digest[:16]}"
    )


def publication_job_id(
    action: str, processing_date: str, run_id: str, spec: ArtifactSpec, artifact_sha256: str
) -> str:
    """Return a retry-safe job ID that cannot collide across normalized run IDs."""
    digest = validated_sha256(artifact_sha256)[:24]
    run_digest = hashlib.sha256(normalized_run_id(run_id).encode("utf-8")).hexdigest()[:16]
    return (
        f"matcher_publish_{PUBLICATION_JOB_VERSION}_{action}_{spec.table_suffix}_"
        f"{processing_date.replace('-', '')}_{run_digest}_{digest}"
    )


def publication_transaction_job_id(processing_date: str, run_id: str, artifacts: dict[str, dict[str, object]]) -> str:
    """Return a retry-safe job ID for the four-table replacement transaction."""
    digests = ":".join(validated_sha256(str(artifacts[key]["sha256"])) for key in sorted(STABLE_INPUT_TABLES))
    content_digest = hashlib.sha256(digests.encode("ascii")).hexdigest()[:24]
    run_digest = hashlib.sha256(normalized_run_id(run_id).encode("utf-8")).hexdigest()[:16]
    return (
        f"matcher_publish_{PUBLICATION_JOB_VERSION}_replace_all_"
        f"{processing_date.replace('-', '')}_{run_digest}_{content_digest}"
    )


def publication_transaction_query(published: dict[str, dict[str, object]]) -> str:
    """Replace all stable partitions together; callers must preflight every stage first."""
    statements = ["begin transaction;"]
    for spec in ARTIFACTS:
        stable_table = str(published[spec.key]["stable_table"])
        staged_table = str(published[spec.key]["staged_table"])
        columns = column_list(spec)
        statements.extend(
            [
                f"delete from `{stable_table}` where {spec.partition_field} = @processing_date;",
                (
                    f"insert into `{stable_table}` ({columns}) select {columns} from `{staged_table}` "
                    f"where {spec.partition_field} = @processing_date;"
                ),
            ]
        )
    statements.append("commit transaction;")
    return "\n".join(statements)


def stage_artifact(client: bigquery.Client, request: StageArtifactRequest) -> None:
    """Create a stage only through its deterministic query job, then validate it."""
    columns = column_list(request.spec)
    labels = stage_labels(request.spec, request.artifact_sha256)
    label_sql = ", ".join(f'("{key}", "{value}")' for key, value in labels.items())
    ztm_matcher_bigquery.query_job(
        client,
        QueryJobRequest(
            query=f"""
        create table `{request.staged_table}`
        partition by {request.spec.partition_field}
        options (
          expiration_timestamp=timestamp_add(current_timestamp(), interval {request.retention_days} day),
          labels=[{label_sql}]
        ) as
        select {columns}
        from `{request.source_table}`
        where {request.spec.partition_field} = @processing_date
        """,
            job_id=publication_job_id(
                "stage", request.processing_date, request.run_id, request.spec, request.artifact_sha256
            ),
            max_bytes=request.max_bytes,
            parameters=(
                bigquery.ScalarQueryParameter("processing_date", "DATE", date.fromisoformat(request.processing_date)),
            ),
            destination=request.staged_table,
        ),
    )
    ztm_matcher_bigquery.verify_table_contract(client, request.staged_table, request.spec, labels)


def delete_publication_stages_best_effort(client: bigquery.Client, published: dict[str, dict[str, object]]) -> None:
    """Delete run-scoped publication stage tables without failing publication."""
    deleted_count = 0
    failed_count = 0
    for spec in ARTIFACTS:
        table_id = str(published[spec.key]["staged_table"])
        try:
            client.delete_table(table_id, not_found_ok=True)
        except Exception:
            failed_count += 1
            LOGGER.exception("Failed to delete matcher publication staging table: %s", table_id)
            continue
        deleted_count += 1
    LOGGER.info(
        "Deleted matcher publication staging tables: deleted_tables=%d failed_tables=%d",
        deleted_count,
        failed_count,
    )


def _stage_all_artifacts(
    bq_client: bigquery.Client,
    config: MatcherConfig,
    processing_date: str,
    run_id: str,
    inputs: tuple[dict[str, object], dict[str, dict[str, str]]],
) -> dict[str, dict[str, object]]:
    artifacts, run_tables = inputs
    published: dict[str, dict[str, object]] = {}
    for spec in ARTIFACTS:
        artifact = artifacts.get(spec.key)
        if (
            not isinstance(artifact, dict)
            or not isinstance(artifact.get("sha256"), str)
            or not isinstance(artifact.get("rows"), int)
        ):
            raise TypeError(f"Matcher publication marker has invalid {spec.key} artifact metadata")
        sha256, expected_rows = str(artifact.get("sha256")), int(cast("int", artifact.get("rows")))
        source_table = run_tables[spec.key]["table_id"]
        staged_table = publication_table_id(config.input_dataset, processing_date, run_id, spec, sha256)
        stable_table = f"{GCP_PROJECT}.{config.input_dataset}.{STABLE_INPUT_TABLES[spec.key]}"
        source_rows = ztm_matcher_bigquery.require_exact_processing_partition(
            bq_client,
            PublicationTableCheck(
                table_id=source_table,
                processing_date=processing_date,
                spec=spec,
                job_id=publication_job_id("source_validate", processing_date, run_id, spec, sha256),
                max_bytes=config.max_publication_bytes,
                expected_rows=expected_rows,
            ),
        )
        stage_artifact(
            bq_client,
            StageArtifactRequest(
                source_table=source_table,
                staged_table=staged_table,
                processing_date=processing_date,
                run_id=run_id,
                spec=spec,
                artifact_sha256=sha256,
                max_bytes=config.max_publication_bytes,
                retention_days=config.staging_retention_days,
            ),
        )
        staged_rows = ztm_matcher_bigquery.require_exact_processing_partition(
            bq_client,
            PublicationTableCheck(
                table_id=staged_table,
                processing_date=processing_date,
                spec=spec,
                job_id=publication_job_id("stage_validate", processing_date, run_id, spec, sha256),
                max_bytes=config.max_publication_bytes,
                expected_rows=expected_rows,
            ),
        )
        published[spec.key] = {
            "source_table": source_table,
            "staged_table": staged_table,
            "stable_table": stable_table,
            "rows": staged_rows,
            "source_rows": source_rows,
            "sha256": sha256,
            "job_ids": {
                action: publication_job_id(action, processing_date, run_id, spec, sha256)
                for action in ("source_validate", "stage", "stage_validate")
            },
        }
    return published


def _validate_committed_publication(
    bq_client: bigquery.Client,
    config: MatcherConfig,
    processing_date: str,
    run_id: str,
    published: dict[str, dict[str, object]],
) -> None:
    for spec in ARTIFACTS:
        sha256 = str(published[spec.key]["sha256"])
        stable_table = str(published[spec.key]["stable_table"])
        staged_table = str(published[spec.key]["staged_table"])
        stable_rows = ztm_matcher_bigquery.require_stable_processing_partition(
            bq_client,
            PublicationTableCheck(
                table_id=stable_table,
                processing_date=processing_date,
                spec=spec,
                job_id=publication_job_id("postvalidate", processing_date, run_id, spec, sha256),
                max_bytes=config.max_publication_bytes,
                expected_rows=cast("int", published[spec.key]["rows"]),
            ),
        )
        ztm_matcher_bigquery.require_stable_partition_equals_stage(
            bq_client,
            PartitionComparison(
                stable_table=stable_table,
                staged_table=staged_table,
                processing_date=processing_date,
                spec=spec,
                max_bytes=config.max_publication_bytes,
            ),
        )
        published[spec.key]["rows"] = stable_rows
        published[spec.key]["job_ids"] = cast("dict[str, str]", published[spec.key]["job_ids"]) | {
            "precount": publication_job_id("precount", processing_date, run_id, spec, sha256),
            "postvalidate": publication_job_id("postvalidate", processing_date, run_id, spec, sha256),
        }


def _published_marker_payload(
    processing_date: str,
    run_id: str,
    transaction_job_id: str,
    published: dict[str, dict[str, object]],
    pre_counts: dict[str, dict[str, int]],
) -> dict[str, object]:
    return {
        "processing_date": processing_date,
        "run_id": run_id,
        "stable_inputs": published,
        "transaction_job_id": transaction_job_id,
        "pre_publication_partition_counts": pre_counts,
        "rollback_boundary": (
            "The four-table transaction is committed before post-validation. If post-validation fails, "
            "the marker is absent but the transaction is not rolled back; restore the externally "
            "captured pre-publication partition copies."
        ),
        "publication_identity": {
            "identity_contract_version": "matcher-publication-identity-v1",
            "processing_date": processing_date,
            "run_id": run_id,
            "transaction_job_id": transaction_job_id,
            "stable_inputs": {
                spec.key: {
                    name: published[spec.key][name] for name in ("stable_table", "staged_table", "sha256", "rows")
                }
                for spec in ARTIFACTS
            },
        },
    }


def publish_staged_artifacts(processing_date: str, run_id: str) -> dict[str, object]:
    """Atomically publish prevalidated run tables into stable input partitions."""
    config = MatcherConfig.from_env()
    config.validate()
    if not config.enabled:
        raise RuntimeError("Matcher publication requires MATCHER_ENABLED=true")
    date.fromisoformat(processing_date)

    storage_client = storage.Client(project=GCP_PROJECT)
    marker = ztm_matcher_markers.read_validated_marker(storage_client, config, processing_date, run_id)
    if marker is None:
        raise RuntimeError("Matcher publication requires a validated marker")
    if marker.get("processing_date") != processing_date or marker.get("run_id") != run_id:
        raise RuntimeError("Matcher publication marker does not match this processing date and run")
    ztm_matcher_markers.validated_marker_identity(marker)
    run_tables = ztm_matcher_markers.pending_tables(config, run_id, marker)
    artifacts = marker.get("artifacts")
    if not isinstance(artifacts, dict):
        raise TypeError("Matcher publication marker has no artifact inventory")

    # Complete every source/stage check before inspecting or changing stable inputs.
    # A stage failure therefore cannot delete either retained stable partition.
    bq_client = bigquery.Client(project=GCP_PROJECT)
    ztm_matcher_bigquery.maintain_staging_table_retention_best_effort(bq_client, config, datetime.now(UTC))
    ztm_matcher_bigquery.ensure_stable_input_tables(bq_client, config.input_dataset)
    published = _stage_all_artifacts(bq_client, config, processing_date, run_id, (artifacts, run_tables))

    for spec in ARTIFACTS:
        ztm_matcher_bigquery.verify_table_contract(bq_client, str(published[spec.key]["stable_table"]), spec)

    pre_counts = {
        spec.key: ztm_matcher_bigquery.stable_partition_counts(
            bq_client,
            PublicationTableCheck(
                table_id=str(published[spec.key]["stable_table"]),
                processing_date=processing_date,
                spec=spec,
                job_id=publication_job_id(
                    "precount", processing_date, run_id, spec, str(published[spec.key]["sha256"])
                ),
                max_bytes=config.max_publication_bytes,
            ),
        )
        for spec in ARTIFACTS
    }
    transaction_job_id = publication_transaction_job_id(processing_date, run_id, published)
    ztm_matcher_bigquery.query_job(
        bq_client,
        QueryJobRequest(
            query=publication_transaction_query(published),
            job_id=transaction_job_id,
            max_bytes=config.max_publication_bytes,
            parameters=(bigquery.ScalarQueryParameter("processing_date", "DATE", date.fromisoformat(processing_date)),),
        ),
    )
    try:
        _validate_committed_publication(bq_client, config, processing_date, run_id, published)
    except Exception:
        LOGGER.exception(
            "Matcher publication transaction committed but post-commit validation failed; marker remains absent. "
            "Restore the externally captured pre-publication partition copies if rollback is required; "
            "this function records counts only: %s",
            pre_counts,
        )
        raise
    marker_uri = ztm_matcher_markers.write_published_marker(
        storage_client,
        config,
        processing_date,
        run_id,
        _published_marker_payload(processing_date, run_id, transaction_job_id, published, pre_counts),
    )
    delete_publication_stages_best_effort(bq_client, published)
    ztm_matcher_markers.cleanup_stale_run_markers_best_effort(
        storage_client, config, processing_date, run_id, datetime.now(UTC)
    )
    return {"enabled": True, "status": "published", "marker_uri": marker_uri, "stable_inputs": published}


def publish_matcher_artifacts(
    processing_date: str, run_id: str, pending_context: dict[str, object]
) -> dict[str, object]:
    """Validate a loaded run and atomically publish its four stable partitions."""
    if pending_context.get("status") != "loaded_pending":
        raise RuntimeError("Matcher publication requires a successful load")
    if pending_context.get("processing_date") != processing_date or pending_context.get("run_id") != run_id:
        raise RuntimeError("Matcher pending context does not match this DAG run")
    config = MatcherConfig.from_env()
    config.validate()
    storage_client = storage.Client(project=GCP_PROJECT)
    pending = ztm_matcher_markers.read_pending(storage_client, config, processing_date, run_id)
    if pending.get("processing_date") != processing_date or pending.get("run_id") != run_id:
        raise RuntimeError("Matcher pending metadata does not match this DAG run")
    ztm_matcher_markers.pending_tables(config, run_id, pending)
    validation = ztm_matcher_validation.validate_publication_invariants(pending, config)
    if validation["status"] != "pass":
        raise RuntimeError(f"Matcher publication invariants failed: {validation['issues']}")
    existing_marker = ztm_matcher_markers.read_validated_marker(storage_client, config, processing_date, run_id)
    if existing_marker is not None:
        if ztm_matcher_markers.validated_marker_identity(existing_marker) != (
            ztm_matcher_markers.immutable_matcher_run_identity(pending)
        ):
            raise RuntimeError("Matcher validated marker already exists with different immutable run content")
        existing_validation = existing_marker.get("validation")
        if not isinstance(existing_validation, dict) or existing_validation.get("status") != "pass":
            raise RuntimeError("Matcher validated marker does not record a passing validation")
        marker_uri = f"gs://{GCS_BUCKET}/{ztm_matcher_markers.validated_marker_name(config, processing_date, run_id)}"
    else:
        marker = pending | {
            "immutable_run_identity": ztm_matcher_markers.immutable_matcher_run_identity(pending),
            "validation_contract_version": "matcher-invariants-v2",
            "validation": validation,
            "diagnostics": ztm_matcher_markers.marker_diagnostics(cast("dict[str, object]", pending["metrics"])),
        }
        marker_uri = ztm_matcher_markers.write_validated_marker(storage_client, config, processing_date, run_id, marker)
    published = publish_staged_artifacts(processing_date, run_id)
    if published.get("enabled") is not True or published.get("status") != "published":
        raise RuntimeError("Matcher publication is incomplete")
    return published | {"validated_marker_uri": marker_uri, "validation": validation}
