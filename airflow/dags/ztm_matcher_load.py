"""Input download, matcher subprocess execution, and staging BigQuery load."""

from __future__ import annotations

import shutil
import subprocess
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

import ztm_matcher_bigquery
import ztm_matcher_markers
import ztm_matcher_validation
from google.api_core.exceptions import Conflict
from google.cloud import bigquery, storage
from ztm_airflow_common import (
    BIGQUERY_LOCATION,
    GCP_PROJECT,
    GCS_BUCKET,
    RAW_GPS_PREFIX,
    matcher_input_inventory_digest,
)
from ztm_matcher_contracts import (
    ArtifactValidation,
    GcsObject,
    MatcherConfig,
    MatcherRunRequest,
    contained_destination,
    enforce_input_bounds,
    gcs_relative_name,
    gcs_uri_parts,
    gps_input_dates,
    gps_prefixes,
    normalized_run_id,
    read_metrics,
    require_expected_inventory_digest,
    require_historical_inventory_digest,
    table_identity,
    validate_run_workspace,
)
from ztm_matcher_schemas import (
    ARTIFACT_SCHEMA_VERSIONS,
    ARTIFACTS,
    ArtifactSpec,
    bigquery_schema,
    expected_schema,
    schema_signature,
)


def list_gps_objects(bucket: storage.Bucket, processing_date: str, include_prior_gps: bool) -> list[GcsObject]:
    """List verified bus/tram GPS Parquet parts for the requested input dates."""
    objects: dict[str, GcsObject] = {}
    for prefix in gps_prefixes(processing_date, include_prior_gps):
        for blob in bucket.list_blobs(prefix=prefix):
            name = str(blob.name)
            if not (name.endswith(".parquet") and "/part-" in name):
                continue
            gcs_relative_name(name, prefix)
            item = GcsObject(
                name,
                str(getattr(blob, "generation", "")) or None,
                int(blob.size) if getattr(blob, "size", None) is not None else None,
                getattr(blob, "md5_hash", None),
                getattr(blob, "crc32c", None),
            )
            if name in objects and objects[name] != item:
                raise RuntimeError(f"Matcher GPS inventory has conflicting object metadata: {name}")
            objects[name] = item
    if not objects:
        raise RuntimeError(
            f"No bus/tram GPS part objects found for {gps_input_dates(processing_date, include_prior_gps)}"
        )
    if any(
        item.generation is None or item.size is None or not (item.md5_hash or item.crc32c) for item in objects.values()
    ):
        raise RuntimeError("Matcher GPS inventory requires object generation, size, and hash metadata")
    return sorted(objects.values(), key=lambda item: item.name)


def download_inputs(
    client: storage.Client,
    config: MatcherConfig,
    request: MatcherRunRequest,
    snapshot_uri: str,
    workspace: Path,
) -> tuple[list[dict[str, object]], dict[str, object], Path, Path]:
    """Verify GPS/GTFS inventory bounds and digest, then download pinned generations locally."""
    gps_root = workspace / "gps"
    gps_bucket = client.bucket(GCS_BUCKET)
    objects = list_gps_objects(gps_bucket, request.processing_date, request.include_prior_gps)
    gtfs_bucket_name, gtfs_name = gcs_uri_parts(snapshot_uri)
    gtfs_bucket = client.bucket(gtfs_bucket_name)
    gtfs_blob = gtfs_bucket.get_blob(gtfs_name)
    if gtfs_blob is None:
        raise RuntimeError(f"Pinned GTFS ZIP no longer exists: {snapshot_uri}")
    gtfs_inventory = asdict(
        GcsObject(
            gtfs_name,
            str(getattr(gtfs_blob, "generation", "")) or None,
            int(gtfs_blob.size) if getattr(gtfs_blob, "size", None) is not None else None,
            getattr(gtfs_blob, "md5_hash", None),
            getattr(gtfs_blob, "crc32c", None),
        )
    )
    if (
        gtfs_inventory["generation"] is None
        or gtfs_inventory["size"] is None
        or not (gtfs_inventory["md5_hash"] or gtfs_inventory["crc32c"])
    ):
        raise RuntimeError("Pinned GTFS ZIP inventory requires object generation, size, and hash metadata")
    actual_inventory_digest = matcher_input_inventory_digest(
        processing_date=request.processing_date,
        snapshot_id=request.snapshot_id,
        snapshot_gcs_path=snapshot_uri,
        include_prior_gps=request.include_prior_gps,
        input_dates=gps_input_dates(request.processing_date, request.include_prior_gps),
        gtfs_object=gtfs_inventory,
        gps_objects=[asdict(item) for item in objects],
    )
    require_expected_inventory_digest(request.expected_input_inventory_digest, actual_inventory_digest)
    enforce_input_bounds(config, objects, int(gtfs_inventory["size"]), workspace)
    inventory = []
    for item in objects:
        destination = contained_destination(gps_root, gcs_relative_name(item.name, RAW_GPS_PREFIX))
        destination.parent.mkdir(parents=True, exist_ok=True)
        gps_bucket.blob(item.name, generation=item.generation).download_to_filename(destination)
        inventory.append(asdict(item))

    gtfs_path = workspace / "gtfs" / "snapshot.zip"
    gtfs_path.parent.mkdir(parents=True, exist_ok=True)
    gtfs_bucket.blob(gtfs_name, generation=gtfs_inventory["generation"]).download_to_filename(gtfs_path)
    return inventory, gtfs_inventory, gps_root, gtfs_path


def matcher_argv(
    config: MatcherConfig,
    request: MatcherRunRequest,
    gps_root: Path,
    gtfs_zip: Path,
    output: Path,
) -> list[str]:
    """Build the bounded CLI command vector for `ztm-matcher prepare`."""
    return [
        *config.command,
        "prepare",
        "--processing-date",
        request.processing_date,
        "--include-prior-gps" if request.include_prior_gps else "--no-include-prior-gps",
        "--snapshot-id",
        request.snapshot_id,
        "--gps-root",
        str(gps_root),
        "--gtfs-zip",
        str(gtfs_zip),
        "--output-dir",
        str(output),
        "--threads",
        "2",
        "--alignment-workers",
        "1",
        "--memory-limit",
        "384MB",
        "--temp-limit",
        "20GB",
    ]


def invoke_matcher(argv: list[str], config: MatcherConfig) -> None:
    """Execute the configured matcher CLI without invoking a shell."""
    if config.project_dir is not None and not config.project_dir.is_dir():
        raise RuntimeError(f"MATCHER_PROJECT_DIR is not mounted: {config.project_dir}")
    subprocess.run(  # noqa: S603
        argv,
        cwd=config.project_dir,
        check=True,
        timeout=config.timeout_seconds,
        shell=False,
    )


def _load_config(spec: ArtifactSpec) -> bigquery.LoadJobConfig:
    parquet_options = bigquery.ParquetOptions()
    parquet_options.enable_list_inference = True
    return bigquery.LoadJobConfig(
        schema=bigquery_schema(spec),
        source_format=bigquery.SourceFormat.PARQUET,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        parquet_options=parquet_options,
    )


def _set_table_expiration(client: bigquery.Client, table_id: str, retention_days: int) -> None:
    table = client.get_table(table_id)
    table.expires = datetime.now(UTC) + timedelta(days=retention_days)
    client.update_table(table, ["expires"])


def _table_reference_id(table: object) -> str:
    if isinstance(table, str):
        return table
    project = getattr(table, "project", None)
    dataset = getattr(table, "dataset_id", None)
    table_name = getattr(table, "table_id", None)
    if all(isinstance(value, str) and value for value in (project, dataset, table_name)):
        return f"{project}.{dataset}.{table_name}"
    return str(table)


def verify_load_job(job: bigquery.LoadJob, job_id: str, table_id: str, spec: ArtifactSpec) -> None:
    """Accept a retried load only when its immutable job/table identity matches."""
    job.result()
    if getattr(job, "job_id", None) != job_id:
        raise RuntimeError(f"Matcher load job ID does not match artifact-bound ID: {job_id}")
    if getattr(job, "state", None) != "DONE" or getattr(job, "error_result", None) is not None:
        raise RuntimeError(f"Matcher load job did not complete successfully: {job_id}")
    if _table_reference_id(getattr(job, "destination", None)) != table_id:
        raise RuntimeError(f"Matcher load job destination does not match expected table: {job_id}")
    if (source_format := getattr(job, "source_format", None)) is not None and str(source_format).upper() != "PARQUET":
        raise RuntimeError(f"Matcher load job source format does not match expected artifact: {job_id}")
    if (write_disposition := getattr(job, "write_disposition", None)) is not None and str(
        write_disposition
    ).upper() != "WRITE_TRUNCATE":
        raise RuntimeError(f"Matcher load job write disposition does not match expected artifact: {job_id}")
    if (schema := getattr(job, "schema", None)) is not None and schema_signature(list(schema)) != expected_schema(spec):
        raise RuntimeError(f"Matcher load job schema does not match expected artifact: {job_id}")


def load_artifact(
    client: bigquery.Client,
    config: MatcherConfig,
    run_id: str,
    spec: ArtifactSpec,
    artifact: ArtifactValidation,
) -> dict[str, str]:
    """Load one validated Parquet artifact into a content-addressed BigQuery staging table."""
    table = table_identity(config.staging_dataset or "", run_id, spec, artifact.sha256)
    table_id = table["table_id"]
    job_id = table["job_id"]
    with artifact.path.open("rb") as source:
        try:
            job = client.load_table_from_file(
                source, table_id, job_config=_load_config(spec), job_id=job_id, location=BIGQUERY_LOCATION
            )
        except Conflict:
            job = client.get_job(job_id, project=GCP_PROJECT, location=BIGQUERY_LOCATION)
    verify_load_job(job, job_id, table_id, spec)
    _set_table_expiration(client, table_id, config.staging_retention_days)
    ztm_matcher_bigquery.verify_loaded_repeated_fields(client, table_id, artifact)
    return table


def _build_pending_payload(
    request: MatcherRunRequest,
    config: MatcherConfig,
    inputs: tuple[str, str, list[dict[str, object]], dict[str, object]],
    validated: tuple[dict[str, ArtifactValidation], dict[str, object], Path],
) -> dict[str, object]:
    snapshot_uri, actual_inventory_digest, gps_inventory, gtfs_inventory = inputs
    artifacts, manifest, output = validated
    pending: dict[str, object] = {
        "run_id": request.run_id,
        "processing_date": request.processing_date,
        "snapshot_id": request.snapshot_id,
        "snapshot_gcs_path": snapshot_uri,
        "include_prior_gps": request.include_prior_gps,
        "gps_input_dates": gps_input_dates(request.processing_date, request.include_prior_gps),
        "input_inventory_digest": actual_inventory_digest,
        "gps_inventory": gps_inventory,
        "gtfs_inventory": gtfs_inventory,
        "artifacts": {
            key: {
                "rows": item.rows,
                "bytes": item.bytes,
                "sha256": item.sha256,
                "schema_version": (
                    ARTIFACT_SCHEMA_VERSIONS["trip_universe"]
                    if key == "trip_universe"
                    else ARTIFACT_SCHEMA_VERSIONS[
                        Path(next(spec.filename for spec in ARTIFACTS if spec.key == key)).stem
                    ]
                ),
                "service_dates": item.service_dates,
                "modes": item.modes,
            }
            for key, item in artifacts.items()
        },
        "tables": {
            spec.key: table_identity(config.staging_dataset or "", request.run_id, spec, artifacts[spec.key].sha256)
            for spec in ARTIFACTS
        },
        "metrics": manifest.get("metrics", read_metrics(output)),
    }
    pending["immutable_run_identity"] = ztm_matcher_markers.immutable_matcher_run_identity(pending)
    return pending


def run_matcher_load(  # noqa: PLR0913 - public Airflow DAG task boundary
    processing_date: str,
    snapshot_id: str,
    run_id: str,
    *,
    include_prior_gps: bool,
    expected_input_inventory_digest: str | None = None,
    try_number: int = 1,
) -> dict[str, object]:
    """Run, validate, and load matcher artifacts before publication."""
    config = MatcherConfig.from_env()
    config.validate()
    require_historical_inventory_digest(run_id, expected_input_inventory_digest)
    if not config.enabled:
        return {"enabled": False, "reason": "MATCHER_ENABLED is false"}

    request = MatcherRunRequest(
        processing_date=processing_date,
        snapshot_id=snapshot_id,
        run_id=run_id,
        include_prior_gps=include_prior_gps,
        expected_input_inventory_digest=expected_input_inventory_digest,
    )
    run_workspace = config.workspace_root / normalized_run_id(run_id)
    workspace = run_workspace / f"attempt-{try_number}"
    output = workspace / "output"
    validate_run_workspace(config, workspace)
    try:
        # Cleanup is local only; loaded tables and run metadata retain durable retry evidence.
        shutil.rmtree(run_workspace, ignore_errors=True)
        workspace.mkdir(parents=True, exist_ok=False)
        bq_client = bigquery.Client(project=GCP_PROJECT)
        storage_client = storage.Client(project=GCP_PROJECT)
        ztm_matcher_bigquery.maintain_staging_table_retention_best_effort(bq_client, config, datetime.now(UTC))
        ztm_matcher_markers.cleanup_stale_run_markers_best_effort(
            storage_client, config, processing_date, run_id, datetime.now(UTC)
        )
        ztm_matcher_markers.reject_legacy_validated_marker(storage_client, config, processing_date, run_id)
        snapshot_uri = ztm_matcher_bigquery.snapshot_gcs_path(bq_client, snapshot_id)
        gps_inventory, gtfs_inventory, gps_root, gtfs_zip = download_inputs(
            storage_client,
            config,
            request,
            snapshot_uri,
            workspace,
        )
        actual_inventory_digest = matcher_input_inventory_digest(
            processing_date=processing_date,
            snapshot_id=snapshot_id,
            snapshot_gcs_path=snapshot_uri,
            include_prior_gps=include_prior_gps,
            input_dates=gps_input_dates(processing_date, include_prior_gps),
            gtfs_object=gtfs_inventory,
            gps_objects=gps_inventory,
        )
        # Defend against a future downloader refactor that bypasses its pre-download check.
        require_expected_inventory_digest(expected_input_inventory_digest, actual_inventory_digest)
        invoke_matcher(matcher_argv(config, request, gps_root, gtfs_zip, output), config)
        artifacts, manifest = ztm_matcher_validation.validate_outputs(
            output, processing_date, snapshot_id, include_prior_gps
        )
        pending = _build_pending_payload(
            request,
            config,
            (snapshot_uri, actual_inventory_digest, gps_inventory, gtfs_inventory),
            (artifacts, manifest, output),
        )
        ztm_matcher_markers.reject_conflicting_marker(storage_client, config, processing_date, run_id, pending)
        for spec in ARTIFACTS:
            load_artifact(bq_client, config, run_id, spec, artifacts[spec.key])
        pending_uri = ztm_matcher_markers.write_pending(storage_client, config, processing_date, run_id, pending)
    except Exception:
        if not config.keep_workspace:
            shutil.rmtree(run_workspace, ignore_errors=True)
        raise
    if not config.keep_workspace:
        shutil.rmtree(run_workspace, ignore_errors=True)
    return {
        "enabled": True,
        "status": "loaded_pending",
        "processing_date": processing_date,
        "run_id": run_id,
        "pending_uri": pending_uri,
    }
