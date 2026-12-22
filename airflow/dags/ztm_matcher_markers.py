"""GCS run markers, immutable run/publication identities, and stale marker cleanup."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from google.api_core.exceptions import NotFound, PreconditionFailed
from ztm_airflow_common import GCS_BUCKET
from ztm_matcher_contracts import (
    IMMUTABLE_RUN_IDENTITY_VERSION,
    MatcherConfig,
    gps_input_dates,
    json_bytes,
    load_job_id,
    normalized_run_id,
    staging_table_id,
    validated_sha256,
)
from ztm_matcher_schemas import ARTIFACT_SCHEMA_VERSIONS, ARTIFACTS

if TYPE_CHECKING:
    from google.cloud import storage

LOGGER = logging.getLogger(__name__)


def validated_marker_name(config: MatcherConfig, processing_date: str, run_id: str) -> str:
    """Return the GCS object name for a run's validated marker."""
    return f"{config.marker_prefix}/processing_date={processing_date}/run_id={normalized_run_id(run_id)}/validated.json"


def pending_marker_name(config: MatcherConfig, processing_date: str, run_id: str) -> str:
    """Return the GCS object name for a run's pending metadata."""
    return f"{config.marker_prefix}/processing_date={processing_date}/run_id={normalized_run_id(run_id)}/pending.json"


def published_marker_name(config: MatcherConfig, processing_date: str, run_id: str) -> str:
    """Return the GCS object name for a run's published marker."""
    return f"{config.marker_prefix}/processing_date={processing_date}/run_id={normalized_run_id(run_id)}/published.json"


def cleanup_stale_run_markers(
    client: storage.Client,
    config: MatcherConfig,
    processing_date: str,
    run_id: str,
    now: datetime,
) -> tuple[int, int]:
    """Delete expired pending, validated, and published markers outside the active run."""
    bucket = client.bucket(GCS_BUCKET)
    current_run_prefix = f"{config.marker_prefix}/processing_date={processing_date}/run_id={normalized_run_id(run_id)}/"
    cutoffs = {
        "pending.json": now - timedelta(days=config.intermediate_marker_retention_days),
        "validated.json": now - timedelta(days=config.intermediate_marker_retention_days),
        "published.json": now - timedelta(days=config.published_marker_retention_days),
    }
    deleted_count = 0
    deleted_bytes = 0
    for blob in bucket.list_blobs(prefix=f"{config.marker_prefix}/processing_date="):
        marker_name = PurePosixPath(blob.name).name
        cutoff = cutoffs.get(marker_name)
        if (
            cutoff is None
            or blob.name.startswith(current_run_prefix)
            or blob.updated is None
            or blob.generation is None
            or blob.updated >= cutoff
        ):
            continue
        deleted_bytes += int(blob.size or 0)
        bucket.blob(blob.name).delete(if_generation_match=blob.generation)
        deleted_count += 1
    return deleted_count, deleted_bytes


def cleanup_stale_run_markers_best_effort(
    client: storage.Client,
    config: MatcherConfig,
    processing_date: str,
    run_id: str,
    now: datetime,
) -> None:
    """Clean expired run markers without failing the caller on transient storage errors."""
    try:
        deleted_count, deleted_bytes = cleanup_stale_run_markers(client, config, processing_date, run_id, now)
    except Exception:
        LOGGER.exception("Failed to clean stale matcher run markers")
        return
    LOGGER.info(
        "Cleaned stale matcher run markers: deleted_objects=%d deleted_bytes=%d",
        deleted_count,
        deleted_bytes,
    )


def read_bounded_blob(blob: storage.Blob, config: MatcherConfig, label: str, *, missing_ok: bool = False) -> bytes | None:
    """Read small JSON metadata only after checking its current object metadata."""
    try:
        if not blob.exists():
            if missing_ok:
                return None
            raise RuntimeError(f"Matcher {label} does not exist")
        blob.reload()
    except NotFound:
        if missing_ok:
            return None
        raise RuntimeError(f"Matcher {label} does not exist") from None
    size = getattr(blob, "size", None)
    if not isinstance(size, int) or size < 0:
        raise RuntimeError(f"Matcher {label} has no valid byte size")
    if size > config.max_marker_bytes:
        raise RuntimeError(f"Matcher {label} exceeds configured size: {size} > {config.max_marker_bytes}")
    payload = blob.download_as_bytes()
    if len(payload) > config.max_marker_bytes:
        raise RuntimeError(
            f"Matcher {label} exceeds configured size after metadata check: {len(payload)} > {config.max_marker_bytes}"
        )
    return payload


def write_pending(
    client: storage.Client, config: MatcherConfig, processing_date: str, run_id: str, pending: dict[str, object]
) -> str:
    """Write bounded pending run metadata to GCS."""
    name = pending_marker_name(config, processing_date, run_id)
    payload = json_bytes(pending)
    if len(payload) > config.max_marker_bytes:
        raise RuntimeError(
            f"Matcher pending metadata exceeds configured size: {len(payload)} > {config.max_marker_bytes}"
        )
    client.bucket(GCS_BUCKET).blob(name).upload_from_string(payload, content_type="application/json")
    return f"gs://{GCS_BUCKET}/{name}"


def read_pending(client: storage.Client, config: MatcherConfig, processing_date: str, run_id: str) -> dict[str, object]:
    """Read and decode a run's pending metadata JSON object."""
    blob = client.bucket(GCS_BUCKET).blob(pending_marker_name(config, processing_date, run_id))
    payload = read_bounded_blob(blob, config, "pending metadata")
    if payload is None:
        raise RuntimeError("Matcher pending metadata does not exist")
    pending = json.loads(payload)
    if not isinstance(pending, dict):
        raise TypeError("Matcher pending metadata is not an object")
    return pending


def read_validated_marker(
    client: storage.Client, config: MatcherConfig, processing_date: str, run_id: str
) -> dict[str, object] | None:
    """Read a run's validated marker if present."""
    blob = client.bucket(GCS_BUCKET).blob(validated_marker_name(config, processing_date, run_id))
    payload = read_bounded_blob(blob, config, "validated marker", missing_ok=True)
    if payload is None:
        return None
    marker = json.loads(payload)
    if not isinstance(marker, dict):
        raise TypeError("Matcher validated marker is not an object")
    return marker


def write_validated_marker(
    client: storage.Client, config: MatcherConfig, processing_date: str, run_id: str, marker: dict[str, object]
) -> str:
    """Create a validated marker once, accepting retries only for identical immutable content."""
    name = validated_marker_name(config, processing_date, run_id)
    blob = client.bucket(GCS_BUCKET).blob(name)
    identity = validated_marker_identity(marker)
    payload = json_bytes(marker)
    if len(payload) > config.max_marker_bytes:
        raise RuntimeError(
            f"Matcher validated marker exceeds configured size: {len(payload)} > {config.max_marker_bytes}"
        )
    try:
        blob.upload_from_string(payload, content_type="application/json", if_generation_match=0)
    except PreconditionFailed as exc:
        existing = read_bounded_blob(blob, config, "existing validated marker", missing_ok=True)
        if existing is None:
            raise RuntimeError(
                f"Matcher validated marker already exists with different immutable run content: gs://{GCS_BUCKET}/{name}"
            ) from exc
        try:
            existing_marker = json.loads(existing)
        except (TypeError, ValueError, UnicodeDecodeError) as error:
            raise RuntimeError(
                f"Matcher validated marker already exists with different immutable run content: gs://{GCS_BUCKET}/{name}"
            ) from error
        if not isinstance(existing_marker, dict) or validated_marker_identity(existing_marker) != identity:
            raise RuntimeError(
                f"Matcher validated marker already exists with different immutable run content: gs://{GCS_BUCKET}/{name}"
            ) from exc
    return f"gs://{GCS_BUCKET}/{name}"


def write_published_marker(
    client: storage.Client, config: MatcherConfig, processing_date: str, run_id: str, marker: dict[str, object]
) -> str:
    """Create a published marker once, accepting retries only for identical stable content."""
    name = published_marker_name(config, processing_date, run_id)
    blob = client.bucket(GCS_BUCKET).blob(name)
    identity = published_marker_identity(marker)
    payload = json_bytes(marker)
    if len(payload) > config.max_marker_bytes:
        raise RuntimeError(
            f"Matcher publication marker exceeds configured size: {len(payload)} > {config.max_marker_bytes}"
        )
    try:
        blob.upload_from_string(payload, content_type="application/json", if_generation_match=0)
    except PreconditionFailed as exc:
        existing = read_bounded_blob(blob, config, "existing publication marker", missing_ok=True)
        if existing is None:
            raise RuntimeError(
                f"Matcher publication marker already exists with different content: gs://{GCS_BUCKET}/{name}"
            ) from exc
        try:
            existing_marker = json.loads(existing)
        except (TypeError, ValueError, UnicodeDecodeError) as error:
            raise RuntimeError(
                f"Matcher publication marker already exists with different content: gs://{GCS_BUCKET}/{name}"
            ) from error
        if not isinstance(existing_marker, dict) or published_marker_identity(existing_marker) != identity:
            raise RuntimeError(
                f"Matcher publication marker already exists with different content: gs://{GCS_BUCKET}/{name}"
            ) from exc
    return f"gs://{GCS_BUCKET}/{name}"


def marker_diagnostics(metrics: dict[str, object]) -> dict[str, object]:
    """Extract non-identity diagnostic counters retained in the validated marker."""
    return {
        name: metrics.get(name)
        for name in ("duty_execution_status_counts", "stop_alignment_missing_stops", "stop_alignment_ambiguous_trips")
    }


def _immutable_gcs_inventory(value: object, label: str) -> list[dict[str, object]]:
    if not isinstance(value, list):
        raise TypeError(f"Matcher immutable identity has no {label} inventory")
    inventory = []
    for item in value:
        if not isinstance(item, dict):
            raise TypeError(f"Matcher immutable identity has invalid {label} inventory")
        name, generation, size = item.get("name"), item.get("generation"), item.get("size")
        md5_hash, crc32c = item.get("md5_hash"), item.get("crc32c")
        if (
            not isinstance(name, str)
            or not isinstance(generation, str)
            or not isinstance(size, int)
            or not isinstance(md5_hash, str | type(None))
            or not isinstance(crc32c, str | type(None))
            or not (md5_hash or crc32c)
        ):
            raise TypeError(f"Matcher immutable identity has invalid {label} object metadata")
        inventory.append(
            {
                "name": name,
                "generation": generation,
                "size": size,
                "md5_hash": md5_hash,
                "crc32c": crc32c,
            }
        )
    return sorted(inventory, key=lambda item: str(item["name"]))


def _immutable_artifact_identity(artifacts: object, tables: object) -> dict[str, dict[str, object]]:
    if not isinstance(artifacts, dict) or not isinstance(tables, dict):
        raise TypeError("Matcher immutable identity has no artifact/table inventory")
    artifact_identity: dict[str, dict[str, object]] = {}
    artifact_schema_versions = {spec.key: ARTIFACT_SCHEMA_VERSIONS[Path(spec.filename).stem] for spec in ARTIFACTS} | {
        "trip_universe": ARTIFACT_SCHEMA_VERSIONS["trip_universe"]
    }
    specs = {spec.key: spec for spec in ARTIFACTS}
    for key, schema_version in sorted(artifact_schema_versions.items()):
        artifact = artifacts.get(key)
        if not isinstance(artifact, dict):
            raise TypeError(f"Matcher immutable identity is missing {key} artifact metadata")
        sha256, rows = artifact.get("sha256"), artifact.get("rows")
        if not isinstance(sha256, str) or not isinstance(rows, int) or artifact.get("schema_version") != schema_version:
            raise TypeError(f"Matcher immutable identity has invalid {key} artifact metadata")
        identity: dict[str, object] = {
            "sha256": validated_sha256(sha256),
            "rows": rows,
            "schema_version": schema_version,
        }
        if specs.get(key) is not None:
            table = tables.get(key)
            if not isinstance(table, dict) or not all(
                isinstance(table.get(name), str) for name in ("table_id", "job_id")
            ):
                raise TypeError(f"Matcher immutable identity has invalid {key} table identity")
            identity["table"] = {"table_id": table["table_id"], "job_id": table["job_id"]}
            if not str(table["table_id"]).endswith(validated_sha256(sha256)):
                raise RuntimeError(f"Matcher immutable identity table is not bound to {key} artifact content")
        artifact_identity[key] = identity
    return artifact_identity


def immutable_matcher_run_identity(pending: dict[str, object]) -> dict[str, object]:
    """Return the durable content identity, deliberately excluding runtime diagnostics."""
    processing_date, run_id, snapshot_id, snapshot_gcs_path = (
        pending.get("processing_date"),
        pending.get("run_id"),
        pending.get("snapshot_id"),
        pending.get("snapshot_gcs_path"),
    )
    include_prior_gps, gps_input_dates_value = pending.get("include_prior_gps"), pending.get("gps_input_dates")
    if not all(isinstance(value, str) and value for value in (processing_date, run_id, snapshot_id, snapshot_gcs_path)):
        raise TypeError("Matcher immutable identity is missing run, processing, or snapshot identifiers")
    if not isinstance(include_prior_gps, bool) or not isinstance(gps_input_dates_value, (list, tuple)):
        raise TypeError("Matcher immutable identity has invalid GPS input-date policy")
    expected_gps_dates = list(gps_input_dates(str(processing_date), include_prior_gps))
    if list(gps_input_dates_value) != expected_gps_dates:
        raise RuntimeError("Matcher immutable identity GPS input-date policy does not match processing date")

    artifact_identity = _immutable_artifact_identity(pending.get("artifacts"), pending.get("tables"))
    gtfs_inventory = pending.get("gtfs_inventory")
    if not isinstance(gtfs_inventory, dict):
        raise TypeError("Matcher immutable identity has no GTFS inventory")
    return {
        "identity_contract_version": IMMUTABLE_RUN_IDENTITY_VERSION,
        "run_id": run_id,
        "processing_date": processing_date,
        "snapshot_id": snapshot_id,
        "snapshot_gcs_path": snapshot_gcs_path,
        "gps_input_policy": {"include_prior_gps": include_prior_gps, "gps_input_dates": expected_gps_dates},
        "gps_inventory": _immutable_gcs_inventory(pending.get("gps_inventory"), "GPS"),
        "gtfs_inventory": _immutable_gcs_inventory([gtfs_inventory], "GTFS")[0],
        "artifacts": artifact_identity,
    }


def validated_marker_identity(marker: dict[str, object]) -> dict[str, object]:
    """Verify a validated marker's embedded immutable identity against its fields."""
    identity = immutable_matcher_run_identity(marker)
    if marker.get("immutable_run_identity") != identity:
        raise RuntimeError("Matcher validated marker immutable run identity does not match its content")
    return identity


def reject_conflicting_marker(
    client: storage.Client, config: MatcherConfig, processing_date: str, run_id: str, pending: dict[str, object]
) -> None:
    """Fail before loading when an immutable marker belongs to different content."""
    marker = read_validated_marker(client, config, processing_date, run_id)
    if marker is None:
        return
    if validated_marker_identity(marker) != immutable_matcher_run_identity(pending):
        name = validated_marker_name(config, processing_date, run_id)
        raise RuntimeError(
            f"Matcher validated marker already exists with different immutable run content: gs://{GCS_BUCKET}/{name}"
        )


def reject_legacy_validated_marker(
    client: storage.Client, config: MatcherConfig, processing_date: str, run_id: str
) -> None:
    """Reject pre-two-date validated markers lacking explicit input-date policy."""
    marker = read_validated_marker(client, config, processing_date, run_id)
    if marker is None:
        return
    include_prior_gps = marker.get("include_prior_gps")
    gps_input_dates_value = marker.get("gps_input_dates")
    if (
        not isinstance(marker.get("immutable_run_identity"), dict)
        or not isinstance(include_prior_gps, bool)
        or not isinstance(gps_input_dates_value, list)
        or gps_input_dates_value != list(gps_input_dates(processing_date, include_prior_gps))
    ):
        raise RuntimeError(
            "Legacy single-date matcher validated marker cannot identify two-date inputs; "
            "trigger controlled recovery with a new Airflow run ID"
        )


def pending_tables(config: MatcherConfig, run_id: str, pending: dict[str, object]) -> dict[str, dict[str, str]]:
    """Verify that pending table and job IDs match content-addressed artifact hashes."""
    artifacts = pending.get("artifacts")
    tables = pending.get("tables")
    if not isinstance(artifacts, dict) or not isinstance(tables, dict):
        raise TypeError("Matcher pending metadata has no artifact/table inventory")
    validated = {}
    for spec in ARTIFACTS:
        artifact = artifacts.get(spec.key)
        table = tables.get(spec.key)
        if not isinstance(artifact, dict) or not isinstance(table, dict):
            raise TypeError(f"Matcher pending metadata is missing {spec.key}")
        sha256 = artifact.get("sha256")
        if not isinstance(sha256, str):
            raise TypeError(f"Matcher pending metadata has no hash for {spec.key}")
        expected_table = staging_table_id(config.staging_dataset or "", run_id, spec, sha256)
        expected_job = load_job_id(run_id, spec, sha256)
        if table.get("table_id") != expected_table or table.get("job_id") != expected_job:
            raise RuntimeError(f"Matcher pending table/job identity mismatch for {spec.key}")
        validated[spec.key] = {"table_id": expected_table, "job_id": expected_job}
    return validated


def published_marker_identity_payload(marker: dict[str, object]) -> dict[str, object]:
    """Compute the canonical publication identity payload from stable input records."""
    stable_inputs = marker.get("stable_inputs")
    if not isinstance(stable_inputs, dict):
        raise TypeError("Matcher publication marker has no stable input identity")
    tables: dict[str, dict[str, object]] = {}
    for spec in ARTIFACTS:
        item = stable_inputs.get(spec.key)
        if not isinstance(item, dict):
            raise TypeError(f"Matcher publication marker has no {spec.key} stable identity")
        required = {name: item.get(name) for name in ("stable_table", "staged_table", "sha256", "rows")}
        if not isinstance(required["stable_table"], str) or not isinstance(required["staged_table"], str):
            raise TypeError(f"Matcher publication marker has invalid {spec.key} table identity")
        if not isinstance(required["rows"], int):
            raise TypeError(f"Matcher publication marker has invalid {spec.key} row identity")
        tables[spec.key] = required
    identity = {
        "identity_contract_version": "matcher-publication-identity-v1",
        "processing_date": marker.get("processing_date"),
        "run_id": marker.get("run_id"),
        "transaction_job_id": marker.get("transaction_job_id"),
        "stable_inputs": tables,
    }
    if not all(
        isinstance(identity[name], str) and identity[name]
        for name in ("processing_date", "run_id", "transaction_job_id")
    ):
        raise TypeError("Matcher publication marker has invalid publication identity")
    return identity


def published_marker_identity(marker: dict[str, object]) -> dict[str, object]:
    """Verify a published marker's embedded publication identity against its stable inputs."""
    identity = published_marker_identity_payload(marker)
    if marker.get("publication_identity") != identity:
        raise RuntimeError("Matcher publication marker identity does not match its stable content")
    return identity
