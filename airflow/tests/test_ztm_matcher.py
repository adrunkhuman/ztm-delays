from __future__ import annotations

import importlib
import json
import types
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from .stubs import Conflict, PreconditionFailed, load_dags_module

MATCHER_MODULES = (
    "ztm_matcher",
    "ztm_matcher_schemas",
    "ztm_matcher_contracts",
    "ztm_matcher_validation",
    "ztm_matcher_markers",
    "ztm_matcher_bigquery",
    "ztm_matcher_load",
    "ztm_matcher_publish",
)


@dataclass(frozen=True)
class _MatcherModules:
    facade: types.ModuleType
    schemas: types.ModuleType
    contracts: types.ModuleType
    validation: types.ModuleType
    markers: types.ModuleType
    bq: types.ModuleType
    load: types.ModuleType
    publish: types.ModuleType


def test_facade_reexports_public_matcher_surface() -> None:
    m = _load_matcher()

    assert m.facade.MatcherConfig is m.contracts.MatcherConfig
    assert m.facade.run_matcher_load is m.load.run_matcher_load
    assert m.facade.publish_staged_artifacts is m.publish.publish_staged_artifacts
    assert m.facade.publish_matcher_artifacts is m.publish.publish_matcher_artifacts
    assert m.facade.ARTIFACTS is m.schemas.ARTIFACTS
    assert m.facade.STABLE_INPUT_TABLES is m.schemas.STABLE_INPUT_TABLES


def test_config_uses_only_matcher_environment_contract(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("MATCHER_ENABLED", "true")
    monkeypatch.setenv("BIGQUERY_MATCHER_STAGING_DATASET", "matcher_stage")
    monkeypatch.setenv("BIGQUERY_MATCHER_INPUT_DATASET", "matcher_input")
    monkeypatch.setenv("MATCHER_WORKSPACE_ROOT", str(tmp_path))
    m = _load_matcher()

    config = m.facade.MatcherConfig.from_env()

    config.validate()
    assert config.marker_prefix == "matcher/runs"
    assert config.max_publication_bytes == m.contracts.DEFAULT_MAX_PUBLICATION_BYTES
    assert config.max_rss_bytes == m.contracts.DEFAULT_MAX_RSS_BYTES
    assert config.max_rss_bytes == 3 * 1024**3
    assert config.max_current_swap_bytes == m.contracts.DEFAULT_MAX_CURRENT_SWAP_BYTES
    assert config.max_current_swap_bytes == 2 * 1024**3
    assert config.staging_retention_days == 3
    assert config.intermediate_marker_retention_days == 3
    assert config.published_marker_retention_days == 30


def test_image_matcher_command_passes_runtime_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    dockerfile = Path(__file__).resolve().parents[1] / "Dockerfile"
    command = dockerfile.read_text().split('MATCHER_COMMAND="', 1)[1].split('"', 1)[0]
    monkeypatch.setenv("MATCHER_COMMAND", command)
    monkeypatch.setenv("MATCHER_PROJECT_DIR", "/opt/airflow/matcher")
    monkeypatch.setenv("MATCHER_ENABLED", "true")
    monkeypatch.setenv("BIGQUERY_MATCHER_STAGING_DATASET", "image_smoke_stage")
    monkeypatch.setenv("BIGQUERY_MATCHER_INPUT_DATASET", "image_smoke_input")
    m = _load_matcher()

    config = m.facade.MatcherConfig.from_env()

    config.validate()
    assert "--no-sync" in config.command


def test_config_accepts_strict_zero_current_swap_limit(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("MATCHER_ENABLED", "true")
    monkeypatch.setenv("BIGQUERY_MATCHER_STAGING_DATASET", "matcher_stage")
    monkeypatch.setenv("BIGQUERY_MATCHER_INPUT_DATASET", "matcher_input")
    monkeypatch.setenv("MATCHER_WORKSPACE_ROOT", str(tmp_path))
    monkeypatch.setenv("MATCHER_MAX_SWAP_BYTES", "0")
    m = _load_matcher()

    config = m.facade.MatcherConfig.from_env()

    config.validate()
    assert config.max_current_swap_bytes == 0


@pytest.mark.parametrize("dataset", ["", "project.dataset", "bad-dataset"])
def test_enabled_config_rejects_invalid_staging_dataset(monkeypatch: pytest.MonkeyPatch, dataset: str) -> None:
    monkeypatch.setenv("MATCHER_ENABLED", "true")
    monkeypatch.setenv("BIGQUERY_MATCHER_STAGING_DATASET", dataset)
    m = _load_matcher()

    with pytest.raises(ValueError, match=r"DATASET|dataset ID"):
        m.facade.MatcherConfig.from_env().validate()


def test_config_requires_separate_staging_and_input_datasets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MATCHER_ENABLED", "true")
    monkeypatch.setenv("BIGQUERY_MATCHER_STAGING_DATASET", "matcher")
    monkeypatch.setenv("BIGQUERY_MATCHER_INPUT_DATASET", "matcher")
    m = _load_matcher()

    with pytest.raises(ValueError, match="must differ"):
        m.facade.MatcherConfig.from_env().validate()


def test_run_and_load_identities_are_deterministic_and_content_bound() -> None:
    m = _load_matcher()
    spec = m.schemas.ARTIFACTS[0]

    first = m.contracts.table_identity("matcher_stage", "manual/run", spec, "a" * 64)
    assert first == m.contracts.table_identity("matcher_stage", "manual/run", spec, "a" * 64)
    assert first["table_id"].startswith(f"{m.contracts.GCP_PROJECT}.matcher_stage.matcher_run_")
    assert first["job_id"].startswith("matcher_load_")
    assert first != m.contracts.table_identity("matcher_stage", "manual/run", spec, "b" * 64)
    assert m.contracts.normalized_run_id("manual/run") != m.contracts.normalized_run_id("manual_run")


def test_input_bounds_reject_excess_objects(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, max_gps_objects=1)
    objects = [m.contracts.GcsObject("one", "1", 1, "hash", None), m.contracts.GcsObject("two", "2", 1, "hash", None)]

    with pytest.raises(RuntimeError, match="object count"):
        m.contracts.enforce_input_bounds(config, objects, 1, tmp_path)


def test_artifact_schema_and_stage_labels_are_exact() -> None:
    m = _load_matcher()
    spec = m.schemas.ARTIFACTS[0]
    labels = m.contracts.stage_labels(spec, "a" * 64)
    fields = [
        types.SimpleNamespace(name=name, field_type=field_type, mode=mode)
        for name, field_type, mode in m.schemas.expected_schema(spec)
    ]
    table = types.SimpleNamespace(
        schema=fields, labels=labels, time_partitioning=types.SimpleNamespace(field=spec.partition_field)
    )

    m.bq.verify_table_contract(
        types.SimpleNamespace(get_table=lambda _table: table), "project.input.stage", spec, labels
    )
    table.labels = {}
    with pytest.raises(RuntimeError, match="labels"):
        m.bq.verify_table_contract(
            types.SimpleNamespace(get_table=lambda _table: table), "project.input.stage", spec, labels
        )


def test_artifact_inspection_enforces_lineage_grain_and_hash(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    m = _load_matcher()
    spec = m.schemas.ArtifactSpec(
        "test",
        "artifact.parquet",
        "test",
        (
            m.schemas.FieldSpec("processing_date", "DATE"),
            m.schemas.FieldSpec("gps_date", "DATE"),
            m.schemas.FieldSpec("service_date", "DATE"),
            m.schemas.FieldSpec("gtfs_snapshot_id", "STRING"),
            m.schemas.FieldSpec("trip_id", "STRING"),
        ),
        ("gtfs_snapshot_id", "service_date", "trip_id"),
        "gps_date",
    )
    artifact = tmp_path / spec.filename
    pq.write_table(
        pa.table(
            {
                "processing_date": [date(2026, 7, 9), date(2026, 7, 9)],
                "gps_date": [date(2026, 7, 9), date(2026, 7, 9)],
                "service_date": [date(2026, 7, 8), date(2026, 7, 9)],
                "gtfs_snapshot_id": ["snapshot", "snapshot"],
                "trip_id": ["prior", "current"],
            }
        ),
        artifact,
    )

    validated = m.validation.inspect_artifact(artifact, spec, "2026-07-09", "snapshot")

    assert validated.rows == 2
    assert validated.sha256 == m.contracts.sha256_file(artifact)
    assert validated.service_dates == ("2026-07-08", "2026-07-09")


def test_artifact_relationships_require_complete_trip_semantics_and_events(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    m = _load_matcher()
    identity = {
        "gtfs_snapshot_id": ["snapshot"],
        "processing_date": [date(2026, 7, 9)],
        "service_date": [date(2026, 7, 9)],
        "trip_id": ["trip"],
    }
    trip = pa.table(identity | {"vehicle_number": ["100"]})
    semantics = pa.table(identity | {"are_passenger_boundaries_settled": [True], "is_passenger_stop": [True]})
    event = pa.table(identity | {"vehicle_number": ["100"], "stop_sequence": [1]})
    arrival = pa.table(identity | {"vehicle_number": ["100"], "stop_sequence": [1]})
    tables = {"trip": trip, "stop_semantics": semantics, "expected_stop_event": event, "stop_arrival": arrival}
    artifacts = {}
    for name, table in tables.items():
        path = tmp_path / f"{name}.parquet"
        pq.write_table(table, path)
        artifacts[name] = types.SimpleNamespace(path=path)

    m.validation.validate_artifact_relationships(artifacts)
    pq.write_table(event.slice(0, 0), artifacts["expected_stop_event"].path)

    with pytest.raises(RuntimeError, match="trips_with_incomplete_events"):
        m.validation.validate_artifact_relationships(artifacts)


def test_publication_invariants_reject_missing_mode_and_resource_evidence(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    pending = _pending(m)

    assert m.validation.validate_publication_invariants(pending, config)["status"] == "pass"
    pending["artifacts"]["trip"]["modes"] = ["bus"]
    pending["metrics"]["peak_rss_bytes"] = config.max_rss_bytes + 1
    pending["metrics"]["current_swap_bytes"] = config.max_current_swap_bytes + 1
    result = m.validation.validate_publication_invariants(pending, config)
    assert result["status"] == "fail"
    assert len(result["issues"]) >= 3


def test_publication_invariants_bound_current_swap_inclusively(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, max_current_swap_bytes=10)
    pending = _pending(m)
    pending["metrics"]["current_swap_bytes"] = 10

    assert m.validation.validate_publication_invariants(pending, config)["status"] == "pass"

    del pending["metrics"]["current_swap_bytes"]
    result = m.validation.validate_publication_invariants(pending, config)
    assert result["status"] == "fail"
    assert any(issue["category"] == "resource" for issue in result["issues"])

    for invalid in (-1, False):
        pending["metrics"]["current_swap_bytes"] = invalid
        assert m.validation.validate_publication_invariants(pending, config)["status"] == "fail"


def test_existing_validated_marker_does_not_bypass_current_resource_bounds(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, max_current_swap_bytes=0)
    pending = _pending(m)
    pending["metrics"]["current_swap_bytes"] = 1
    marker = pending | {
        "immutable_run_identity": m.markers.immutable_matcher_run_identity(pending),
        "validation": {"status": "pass"},
    }
    monkeypatch.setattr(m.contracts.MatcherConfig, "from_env", lambda: config)
    monkeypatch.setattr(m.publish.storage, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.markers, "read_pending", lambda *_args: pending)
    monkeypatch.setattr(m.markers, "pending_tables", lambda *_args: {})
    monkeypatch.setattr(m.markers, "read_validated_marker", lambda *_args: marker)

    with pytest.raises(RuntimeError, match="publication invariants failed"):
        m.facade.publish_matcher_artifacts("2026-07-09", "run", {"status": "loaded_pending", **pending})


def test_marker_writes_are_create_only_and_idempotent(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    marker = _pending(m)
    marker["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(marker)
    bucket = _MarkerBucket(None)

    uri = m.markers.write_validated_marker(_Storage(bucket), config, "2026-07-09", "run", marker)

    assert uri.endswith("validated.json")
    assert bucket.item.if_generation_match == 0
    same = _MarkerBucket(bucket.item.payload)
    assert m.markers.write_validated_marker(_Storage(same), config, "2026-07-09", "run", marker) == uri
    conflicting = _pending(m)
    conflicting["snapshot_id"] = "other-snapshot"
    conflicting["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(conflicting)
    with pytest.raises(RuntimeError, match="different immutable"):
        m.markers.write_validated_marker(
            _Storage(_MarkerBucket(m.contracts.json_bytes(conflicting))), config, "2026-07-09", "run", marker
        )


def test_validated_marker_reuses_identity_but_rejects_changed_artifact_or_input(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    marker = _pending(m)
    marker["metrics"] = {"wall_seconds": 5, "cpu_seconds": 4, "peak_rss_bytes": 10}
    marker["diagnostics"] = {"stop_alignment_missing_stops": 2}
    marker["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(marker)
    bucket = _MarkerBucket(m.contracts.json_bytes(marker))

    rerun = _pending(m)
    rerun["metrics"] = {"wall_seconds": 50, "cpu_seconds": 40, "peak_rss_bytes": 20}
    rerun["diagnostics"] = {"stop_alignment_missing_stops": 99}
    rerun["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(rerun)
    m.markers.write_validated_marker(_Storage(bucket), config, "2026-07-09", "run", rerun)
    assert json.loads(bucket.item.download_as_bytes())["diagnostics"] == marker["diagnostics"]

    changed_artifact = _pending(m)
    changed_artifact["artifacts"]["trip"]["rows"] = 2
    changed_artifact["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(changed_artifact)
    with pytest.raises(RuntimeError, match="different immutable"):
        m.markers.write_validated_marker(_Storage(bucket), config, "2026-07-09", "run", changed_artifact)

    changed_input = _pending(m)
    changed_input["gps_inventory"][0]["generation"] = "2"
    changed_input["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(changed_input)
    with pytest.raises(RuntimeError, match="different immutable"):
        m.markers.write_validated_marker(_Storage(bucket), config, "2026-07-09", "run", changed_input)


def test_marker_reads_are_bounded(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, max_marker_bytes=1)
    bucket = _MarkerBucket(b"{}")

    with pytest.raises(RuntimeError, match="exceeds"):
        m.markers.read_pending(_Storage(bucket), config, "2026-07-09", "run")
    assert bucket.item.download_called is False


def test_publication_transaction_replaces_all_four_partitions_with_explicit_columns() -> None:
    m = _load_matcher()
    published = {
        spec.key: {
            "stable_table": f"project.input.{m.schemas.STABLE_INPUT_TABLES[spec.key]}",
            "staged_table": f"project.input.stage_{spec.key}",
        }
        for spec in m.schemas.ARTIFACTS
    }

    query = m.publish.publication_transaction_query(published)

    assert query.count("delete from") == 4
    assert query.count("insert into") == 4
    assert query.count("@processing_date") == 8
    assert "select *" not in query


def test_partition_validation_rejects_rows_outside_requested_partition(monkeypatch: pytest.MonkeyPatch) -> None:
    m = _load_matcher()
    monkeypatch.setattr(
        m.bq,
        "publication_table_counts",
        lambda *_args: {
            "total_rows": 3,
            "partition_rows": 2,
            "wrong_partition_rows": 1,
            "wrong_processing_date_rows": 1,
        },
    )
    check = m.bq.PublicationTableCheck(
        table_id="project.stage.trip",
        processing_date="2026-07-09",
        spec=m.schemas.ARTIFACTS[0],
        job_id="job",
        max_bytes=1,
        expected_rows=3,
    )

    with pytest.raises(RuntimeError, match="row count does not equal"):
        m.bq.require_exact_processing_partition(object(), check)


def test_post_validation_rejects_wrong_processing_lineage(monkeypatch: pytest.MonkeyPatch) -> None:
    m = _load_matcher()
    monkeypatch.setattr(
        m.bq,
        "stable_partition_counts",
        lambda *_args: {"total_rows": 1, "wrong_processing_date_rows": 1},
    )
    check = m.bq.PublicationTableCheck(
        table_id="project.input.trip",
        processing_date="2026-07-09",
        spec=m.schemas.ARTIFACTS[0],
        job_id="job",
        max_bytes=1,
        expected_rows=1,
    )

    with pytest.raises(RuntimeError, match="lineage"):
        m.bq.require_stable_processing_partition(object(), check)


def test_stable_partition_content_comparison_uses_fresh_bounded_query(monkeypatch: pytest.MonkeyPatch) -> None:
    m = _load_matcher()
    calls: list[dict[str, object]] = []
    monkeypatch.setattr(m.bq.bigquery, "QueryJobConfig", lambda **kwargs: kwargs)

    class Client:
        def query(self, query: str, **kwargs: Any) -> Any:
            calls.append({"query": query, **kwargs})
            return types.SimpleNamespace(result=lambda: [{"staged_only_rows": 0, "stable_only_rows": 0}])

    comparison = m.bq.PartitionComparison(
        stable_table="project.input.stable",
        staged_table="project.input.stage",
        processing_date="2026-07-09",
        spec=m.schemas.ARTIFACTS[0],
        max_bytes=100,
    )
    m.bq.require_stable_partition_equals_stage(Client(), comparison)

    assert "to_json_string(struct(" in calls[0]["query"]
    assert "except distinct" in calls[0]["query"]
    assert "job_id" not in calls[0]
    assert calls[0]["job_config"]["use_query_cache"] is False


def test_stable_partition_content_comparison_rejects_one_sided_difference(monkeypatch: pytest.MonkeyPatch) -> None:
    m = _load_matcher()
    monkeypatch.setattr(m.bq.bigquery, "QueryJobConfig", lambda **kwargs: kwargs)
    client = types.SimpleNamespace(
        query=lambda *_args, **_kwargs: types.SimpleNamespace(
            result=lambda: [{"staged_only_rows": 0, "stable_only_rows": 1}]
        )
    )
    comparison = m.bq.PartitionComparison(
        stable_table="project.input.stable",
        staged_table="project.input.stage",
        processing_date="2026-07-09",
        spec=m.schemas.ARTIFACTS[0],
        max_bytes=100,
    )

    with pytest.raises(RuntimeError, match="not content-identical"):
        m.bq.require_stable_partition_equals_stage(client, comparison)


def test_stable_bootstrap_is_idempotent_and_partitioned() -> None:
    m = _load_matcher()

    class Client:
        def __init__(self) -> None:
            self.dataset: Any = None
            self.tables: dict[str, Any] = {}

        def create_dataset(self, dataset: Any, *, exists_ok: bool) -> None:
            assert exists_ok
            self.dataset = dataset

        def get_dataset(self, _dataset_id: str) -> Any:
            return self.dataset

        def create_table(self, table: Any, *, exists_ok: bool) -> None:
            assert exists_ok
            self.tables.setdefault(table.table_id, table)

        def get_table(self, table_id: str) -> Any:
            return self.tables[table_id]

    client = Client()
    m.bq.ensure_stable_input_tables(client, "matcher_input")
    m.bq.ensure_stable_input_tables(client, "matcher_input")
    assert len(client.tables) == 4
    assert all(table.time_partitioning.require_partition_filter for table in client.tables.values())


def test_stage_failure_prevents_transaction(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    marker = _pending(m)
    marker["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(marker)
    calls: list[str] = []
    monkeypatch.setattr(m.contracts.MatcherConfig, "from_env", lambda: config)
    monkeypatch.setattr(m.publish.storage, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.publish.bigquery, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.markers, "read_validated_marker", lambda *_args: marker)
    monkeypatch.setattr(m.bq, "maintain_staging_table_retention_best_effort", lambda *_args: None)
    monkeypatch.setattr(m.bq, "ensure_stable_input_tables", lambda *_args: None)
    monkeypatch.setattr(
        m.markers,
        "pending_tables",
        lambda *_args: {key: {"table_id": value["table_id"]} for key, value in marker["tables"].items()},
    )
    monkeypatch.setattr(m.bq, "require_exact_processing_partition", lambda *_args: 1)
    monkeypatch.setattr(m.publish, "stage_artifact", lambda *_args: (_ for _ in ()).throw(RuntimeError("stage failed")))
    monkeypatch.setattr(m.bq, "query_job", lambda *_args: calls.append("transaction"))

    with pytest.raises(RuntimeError, match="stage failed"):
        m.facade.publish_staged_artifacts("2026-07-09", "run")
    assert calls == []


def test_matcher_command_is_parsed_and_builds_prepare_argv(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("MATCHER_COMMAND", "uv run --locked --project /opt/airflow/matcher ztm-matcher")
    m = _load_matcher()
    config = m.facade.MatcherConfig.from_env()
    request = m.contracts.MatcherRunRequest("2026-07-09", "snapshot", "run", include_prior_gps=True)

    assert config.command == ("uv", "run", "--locked", "--project", "/opt/airflow/matcher", "ztm-matcher")
    assert m.load.matcher_argv(config, request, tmp_path / "gps", tmp_path / "gtfs.zip", tmp_path / "out")[-8:] == [
        "--threads",
        "2",
        "--alignment-workers",
        "1",
        "--memory-limit",
        "384MB",
        "--temp-limit",
        "20GB",
    ]


@pytest.mark.parametrize(
    ("command", "error"),
    [("", "must not be empty"), ("uv run --locked --project /other ztm-matcher", "must match")],
)
def test_matcher_command_rejects_invalid_project(monkeypatch: pytest.MonkeyPatch, command: str, error: str) -> None:
    monkeypatch.setenv("MATCHER_COMMAND", command)
    m = _load_matcher()

    with pytest.raises(ValueError, match=error):
        m.facade.MatcherConfig.from_env().validate()


def test_matcher_command_rejects_malformed_quoting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MATCHER_COMMAND", "uv run --project '/opt/airflow/matcher ztm-matcher")
    m = _load_matcher()

    with pytest.raises(ValueError, match="invalid shell-style quoting"):
        m.facade.MatcherConfig.from_env()


def test_invoke_rejects_missing_project_directory(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, project_dir=tmp_path / "missing")

    with pytest.raises(RuntimeError, match="not mounted"):
        m.load.invoke_matcher(["matcher"], config)


def test_invoke_uses_configured_command_and_timeout(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, project_dir=tmp_path)
    calls: list[dict[str, object]] = []
    monkeypatch.setattr(m.load.subprocess, "run", lambda _argv, **kwargs: calls.append(kwargs))

    m.load.invoke_matcher(["matcher", "prepare"], config)

    assert calls == [{"cwd": tmp_path, "check": True, "timeout": 1, "shell": False}]


def test_gcs_paths_and_destinations_reject_traversal(tmp_path: Path) -> None:
    m = _load_matcher()
    for name in ("/absolute/part.parquet", "raw\\gps\\part.parquet", "raw/gps/../part.parquet"):
        with pytest.raises(ValueError, match="Unsafe"):
            m.contracts.strict_posix_name(name)
    relative = m.contracts.gcs_relative_name(
        "raw/gps/vehicle_type=bus/date=2026-07-09/hour=01/part-a.parquet", "raw/gps"
    )
    assert m.contracts.contained_destination(tmp_path, relative).is_relative_to(tmp_path)
    with pytest.raises(ValueError, match="outside expected"):
        m.contracts.gcs_relative_name("raw/other/part-a.parquet", "raw/gps")


def test_gps_inventory_requires_verified_object_metadata() -> None:
    m = _load_matcher()

    class Blob:
        name = "raw/gps/vehicle_type=bus/date=2026-07-09/hour=01/part-a.parquet"
        generation = "1"
        size = 4
        md5_hash = None
        crc32c = None

    class Bucket:
        def list_blobs(self, *, prefix: str) -> list[Blob]:
            assert prefix
            return [Blob()] if "vehicle_type=bus/date=2026-07-09" in prefix else []

    with pytest.raises(RuntimeError, match="hash metadata"):
        m.load.list_gps_objects(Bucket(), "2026-07-09", True)


def test_pending_table_identity_rejects_different_artifact(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    pending = _pending(m)
    pending["tables"]["trip"] = m.contracts.table_identity("matcher_stage", "run", m.schemas.ARTIFACTS[0], "b" * 64)

    with pytest.raises(RuntimeError, match="identity mismatch"):
        m.markers.pending_tables(config, "run", pending)


def test_validated_marker_and_pending_metadata_are_bounded(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, max_marker_bytes=1)
    bucket = _MarkerBucket(b"{}")

    with pytest.raises(RuntimeError, match="exceeds"):
        m.markers.read_validated_marker(_Storage(bucket), config, "2026-07-09", "run")
    assert bucket.item.download_called is False
    with pytest.raises(RuntimeError, match="exceeds"):
        m.markers.write_pending(_Storage(_MarkerBucket(None)), config, "2026-07-09", "run", {"x": "y"})


def test_published_marker_is_create_only_and_idempotent(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    marker = _published_marker(m)
    bucket = _MarkerBucket(None)

    uri = m.markers.write_published_marker(_Storage(bucket), config, "2026-07-09", "run", marker)

    assert uri.endswith("published.json")
    assert bucket.item.if_generation_match == 0
    assert (
        m.markers.write_published_marker(
            _Storage(_MarkerBucket(bucket.item.payload)), config, "2026-07-09", "run", marker
        )
        == uri
    )


def test_published_marker_retry_preserves_create_once_payload(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    marker = _published_marker(m) | {"pre_publication_partition_counts": {"trip": {"total_rows": 3}}}
    bucket = _MarkerBucket(None)
    m.markers.write_published_marker(_Storage(bucket), config, "2026-07-09", "run", marker)

    retry = _published_marker(m) | {"pre_publication_partition_counts": {"trip": {"total_rows": 99}}}
    m.markers.write_published_marker(_Storage(_MarkerBucket(bucket.item.payload)), config, "2026-07-09", "run", retry)
    changed = _published_marker(m)
    changed["stable_inputs"]["trip"]["rows"] = 2
    changed["publication_identity"] = m.markers.published_marker_identity_payload(changed)
    with pytest.raises(RuntimeError, match="different content"):
        m.markers.write_published_marker(
            _Storage(_MarkerBucket(bucket.item.payload)), config, "2026-07-09", "run", changed
        )


def test_manifest_requires_complete_artifacts_and_binds_hashes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    artifact = m.contracts.ArtifactValidation(tmp_path / "artifact.parquet", 2, "a" * 64, 7, ("2026-07-08", "2026-07-09"))
    manifest = {
        "processing_date": "2026-07-09",
        "snapshot_id": "snapshot",
        "config": {"include_prior_gps": True},
        "schema_versions": {
            **{
                Path(spec.filename).stem: m.schemas.ARTIFACT_SCHEMA_VERSIONS[Path(spec.filename).stem]
                for spec in m.schemas.ARTIFACTS
            },
            "trip_universe": m.schemas.ARTIFACT_SCHEMA_VERSIONS["trip_universe"],
        },
        "outputs": {
            **{
                Path(spec.filename).stem: {"sha256": artifact.sha256, "bytes": artifact.bytes}
                for spec in m.schemas.ARTIFACTS
            },
            "trip_universe": {"sha256": artifact.sha256, "bytes": artifact.bytes},
        },
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(m.validation, "inspect_artifact", lambda *_args: artifact)
    monkeypatch.setattr(m.validation, "validate_artifact_relationships", lambda *_args: None)
    monkeypatch.setattr(
        m.validation,
        "read_metrics",
        lambda *_args: {Path(spec.filename).stem: artifact.rows for spec in m.schemas.ARTIFACTS},
    )

    validated, _ = m.validation.validate_outputs(tmp_path, "2026-07-09", "snapshot", True)

    assert set(validated) == {spec.key for spec in m.schemas.ARTIFACTS} | {"trip_universe"}
    del manifest["outputs"]["stop_semantics"]
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(RuntimeError, match="missing required"):
        m.validation.validate_outputs(tmp_path, "2026-07-09", "snapshot", True)


def test_loaded_repeated_fields_must_match_artifact_evidence(tmp_path: Path) -> None:
    m = _load_matcher()
    artifact = m.contracts.ArtifactValidation(
        tmp_path / "trip.parquet", 2, "a" * 64, 7, ("2026-07-09",), (("quality_flags", 2),)
    )

    class Client:
        def __init__(self, count: int) -> None:
            self.count = count

        def query(self, _query: str, **_kwargs: Any) -> Any:
            return types.SimpleNamespace(result=lambda: [{"quality_flags": self.count}])

    m.bq.verify_loaded_repeated_fields(Client(2), "project.stage.trip", artifact)
    with pytest.raises(RuntimeError, match="lost repeated-field"):
        m.bq.verify_loaded_repeated_fields(Client(0), "project.stage.trip", artifact)


def test_load_job_retry_validates_content_bound_identity(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()

    def load_job_config(**kwargs: Any) -> types.SimpleNamespace:
        return types.SimpleNamespace(**kwargs)

    monkeypatch.setattr(m.load.bigquery, "SchemaField", lambda *args, **kwargs: (args, kwargs), raising=False)
    monkeypatch.setattr(m.load.bigquery, "LoadJobConfig", load_job_config, raising=False)
    monkeypatch.setattr(
        m.load.bigquery, "ParquetOptions", type("ParquetOptions", (), {"enable_list_inference": False}), raising=False
    )
    m.load.bigquery.WriteDisposition = types.SimpleNamespace(WRITE_TRUNCATE="WRITE_TRUNCATE")
    config = _config(m, tmp_path)
    artifact = m.contracts.ArtifactValidation(tmp_path / "trip.parquet", 1, "a" * 64, 7, ("2026-07-09",))
    artifact.path.write_bytes(b"parquet")
    spec = m.schemas.ARTIFACTS[0]
    identity = m.contracts.table_identity("matcher_stage", "run", spec, artifact.sha256)
    client = _LoadClient(_LoadJob(identity["job_id"], identity["table_id"]), conflict=True)

    assert m.load.load_artifact(client, config, "run", spec, artifact) == identity
    assert client.job.result_called is True
    assert client.updated_fields == ["expires"]
    assert datetime.now(UTC) + timedelta(days=2) < client.table.expires < datetime.now(UTC) + timedelta(days=4)
    with pytest.raises(RuntimeError, match="destination"):
        m.load.load_artifact(
            _LoadClient(_LoadJob(identity["job_id"], "project.stage.other"), conflict=True),
            config,
            "run",
            spec,
            artifact,
        )


def test_query_retry_rejects_different_query_or_destination() -> None:
    m = _load_matcher()
    job = types.SimpleNamespace(
        job_id="job", query="select 1", state="DONE", error_result=None, destination="project.input.other"
    )

    with pytest.raises(RuntimeError, match="destination"):
        m.bq.verify_query_job_identity(
            job, m.bq.QueryJobRequest("select 1", "job", 1, (), "project.input.expected")
        )
    with pytest.raises(RuntimeError, match="text"):
        m.bq.verify_query_job_identity(job, m.bq.QueryJobRequest("select 2", "job", 1))


def test_stage_retry_rejects_tampered_stage_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    m = _load_matcher()
    spec = m.schemas.ARTIFACTS[0]
    labels = m.contracts.stage_labels(spec, "a" * 64)
    fields = [
        types.SimpleNamespace(name=name, field_type=field_type, mode=mode)
        for name, field_type, mode in m.schemas.expected_schema(spec)
    ]

    def query_job_config(**kwargs: Any) -> types.SimpleNamespace:
        return types.SimpleNamespace(**kwargs)

    monkeypatch.setattr(m.bq.bigquery, "QueryJobConfig", query_job_config)

    class Client:
        def query(self, query: str, **_kwargs: Any) -> Any:
            self.query_text = query
            raise Conflict("retry")

        def get_job(self, job_id: str, **_kwargs: Any) -> Any:
            return types.SimpleNamespace(
                job_id=job_id,
                query=self.query_text,
                state="DONE",
                error_result=None,
                destination="project.input.stage",
                result=list,
            )

        def get_table(self, _table_id: str) -> Any:
            return types.SimpleNamespace(
                schema=fields,
                labels=labels | {"matcher_artifact_sha256": "b" * 64},
                time_partitioning=types.SimpleNamespace(field="gps_date"),
            )

    client = Client()
    request = m.publish.StageArtifactRequest(
        source_table="project.stage.run",
        staged_table="project.input.stage",
        processing_date="2026-07-09",
        run_id="run",
        spec=spec,
        artifact_sha256="a" * 64,
        max_bytes=100,
        retention_days=3,
    )
    with pytest.raises(RuntimeError, match="labels"):
        m.publish.stage_artifact(client, request)
    assert "expiration_timestamp=timestamp_add(current_timestamp(), interval 3 day)" in client.query_text


def test_run_load_writes_pending_after_all_artifacts(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    artifact = m.contracts.ArtifactValidation(tmp_path / "artifact.parquet", 1, "a" * 64, 7, ("2026-07-08", "2026-07-09"))
    events: list[str] = []
    _stub_run_load(monkeypatch, m, config, artifact, events)

    context = m.facade.run_matcher_load("2026-07-09", "snapshot", "run", include_prior_gps=True)

    assert context["status"] == "loaded_pending"
    assert events == ["matcher", "load", "load", "load", "load", "pending"]


def test_stale_marker_cleanup_uses_type_specific_retention_and_excludes_current_run(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    now = datetime(2026, 7, 15, tzinfo=UTC)

    class Blob:
        def __init__(
            self,
            name: str,
            updated: datetime | None,
            *,
            generation: int | None = 1,
            size: int = 10,
        ) -> None:
            self.name = name
            self.updated = updated
            self.generation = generation
            self.size = size

    blobs = [
        Blob("matcher/runs/processing_date=2026-07-01/run_id=old/pending.json", now - timedelta(days=4)),
        Blob("matcher/runs/processing_date=2026-07-01/run_id=old/validated.json", now - timedelta(days=4)),
        Blob("matcher/runs/processing_date=2026-07-01/run_id=old/published.json", now - timedelta(days=14)),
        Blob("matcher/runs/processing_date=2026-06-01/run_id=expired/published.json", now - timedelta(days=31)),
        Blob(
            f"matcher/runs/processing_date=2026-07-09/run_id={m.contracts.normalized_run_id('run')}/pending.json",
            now - timedelta(days=4),
        ),
        Blob("matcher/runs/processing_date=2026-07-14/run_id=recent/pending.json", now - timedelta(days=1)),
        Blob("matcher/runs/processing_date=2026-07-01/run_id=unknown/pending.json", None),
        Blob("matcher/runs/processing_date=2026-07-01/run_id=unknown/other.json", now - timedelta(days=31)),
    ]
    deleted: list[tuple[str, int | None]] = []

    class Bucket:
        def list_blobs(self, *, prefix: str) -> list[Blob]:
            return [blob for blob in blobs if blob.name.startswith(prefix)]

        def blob(self, name: str) -> Any:
            return types.SimpleNamespace(
                delete=lambda *, if_generation_match: deleted.append((name, if_generation_match))
            )

    deleted_count, deleted_bytes = m.markers.cleanup_stale_run_markers(
        _Storage(Bucket()), config, "2026-07-09", "run", now
    )

    assert deleted_count == 3
    assert deleted_bytes == 30
    assert deleted == [
        ("matcher/runs/processing_date=2026-07-01/run_id=old/pending.json", 1),
        ("matcher/runs/processing_date=2026-07-01/run_id=old/validated.json", 1),
        ("matcher/runs/processing_date=2026-06-01/run_id=expired/published.json", 1),
    ]


def test_staging_retention_maintains_only_exact_transient_table_prefixes(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    now = datetime(2026, 7, 15, tzinfo=UTC)
    tables = {
        "ztm-data.matcher_stage.matcher_run_trip_old": types.SimpleNamespace(
            created=now - timedelta(days=4), expires=None
        ),
        "ztm-data.matcher_stage.matcher_run_trip_recent": types.SimpleNamespace(
            created=now - timedelta(days=1), expires=None
        ),
        "ztm-data.matcher_stage.unrelated": types.SimpleNamespace(created=now - timedelta(days=30), expires=None),
        "ztm-data.matcher_input.matcher_run_stage_trip_old": types.SimpleNamespace(
            created=now - timedelta(days=4), expires=None
        ),
        "ztm-data.matcher_input.reconstruction_trip_facts": types.SimpleNamespace(
            created=now - timedelta(days=30), expires=None
        ),
    }
    deleted: list[str] = []
    updated: list[str] = []

    class Client:
        def list_tables(self, dataset_id: str) -> list[Any]:
            prefix = f"{dataset_id}."
            return [
                types.SimpleNamespace(table_id=name.removeprefix(prefix)) for name in tables if name.startswith(prefix)
            ]

        def get_table(self, table_id: str) -> Any:
            return tables[table_id]

        def delete_table(self, table_id: str, *, not_found_ok: bool) -> None:
            assert not_found_ok
            deleted.append(table_id)

        def update_table(self, table: Any, fields: list[str]) -> Any:
            assert fields == ["expires"]
            updated.append(next(name for name, candidate in tables.items() if candidate is table))
            return table

    result = m.bq.maintain_staging_table_retention(Client(), config, now)

    assert result == (2, 1)
    assert deleted == [
        "ztm-data.matcher_stage.matcher_run_trip_old",
        "ztm-data.matcher_input.matcher_run_stage_trip_old",
    ]
    assert updated == ["ztm-data.matcher_stage.matcher_run_trip_recent"]
    assert tables[updated[0]].expires == datetime(2026, 7, 17, tzinfo=UTC)


def test_run_load_does_not_write_pending_after_artifact_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    artifact = m.contracts.ArtifactValidation(tmp_path / "artifact.parquet", 1, "a" * 64, 7, ("2026-07-08", "2026-07-09"))
    events: list[str] = []
    _stub_run_load(monkeypatch, m, config, artifact, events)
    monkeypatch.setattr(
        m.validation, "validate_outputs", lambda *_args: (_ for _ in ()).throw(RuntimeError("artifact failure"))
    )

    with pytest.raises(RuntimeError, match="artifact failure"):
        m.facade.run_matcher_load("2026-07-09", "snapshot", "run", include_prior_gps=True)
    assert events == ["matcher"]


def test_run_load_rejects_conflicting_validated_marker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    artifact = m.contracts.ArtifactValidation(tmp_path / "artifact.parquet", 1, "a" * 64, 7, ("2026-07-08", "2026-07-09"))
    events: list[str] = []
    _stub_run_load(monkeypatch, m, config, artifact, events)
    conflicting = _pending(m)
    conflicting["snapshot_id"] = "other-snapshot"
    conflicting["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(conflicting)
    monkeypatch.setattr(m.markers, "read_validated_marker", lambda *_args: conflicting)

    with pytest.raises(RuntimeError, match="different immutable"):
        m.facade.run_matcher_load("2026-07-09", "snapshot", "run", include_prior_gps=True)
    assert events == ["matcher"]


@pytest.mark.parametrize("mutation", ["addition", "replacement"])
def test_approved_inventory_mismatch_blocks_before_matcher_invocation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mutation: str
) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    artifact = m.contracts.ArtifactValidation(tmp_path / "artifact.parquet", 1, "a" * 64, 7, ("2026-07-08", "2026-07-09"))
    events: list[str] = []
    _stub_run_load(monkeypatch, m, config, artifact, events)
    planned = _pending(m)
    actual = _pending(m)
    if mutation == "addition":
        actual["gps_inventory"].append({**actual["gps_inventory"][0], "name": "raw/gps/extra.parquet"})
    else:
        actual["gps_inventory"][0]["generation"] = "2"
    monkeypatch.setattr(
        m.load,
        "download_inputs",
        lambda *_args: (actual["gps_inventory"], actual["gtfs_inventory"], Path("gps"), Path("gtfs.zip")),
    )
    expected = m.load.matcher_input_inventory_digest(
        processing_date="2026-07-09",
        snapshot_id="snapshot",
        snapshot_gcs_path="gs://bucket/raw/gtfs/snapshot.zip",
        include_prior_gps=True,
        input_dates=["2026-07-08", "2026-07-09"],
        gtfs_object=planned["gtfs_inventory"],
        gps_objects=planned["gps_inventory"],
    )

    with pytest.raises(RuntimeError, match="differs from approved"):
        m.facade.run_matcher_load(
            "2026-07-09", "snapshot", "run", include_prior_gps=True, expected_input_inventory_digest=expected
        )
    assert events == []


def test_legacy_validated_marker_requires_new_run_id(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    artifact = m.contracts.ArtifactValidation(tmp_path / "artifact.parquet", 1, "a" * 64, 7, ("2026-07-08", "2026-07-09"))
    events: list[str] = []
    _stub_run_load(monkeypatch, m, config, artifact, events)
    monkeypatch.setattr(
        m.markers, "read_validated_marker", lambda *_args: {"run_id": "run", "processing_date": "2026-07-09"}
    )

    with pytest.raises(RuntimeError, match="new Airflow run ID"):
        m.facade.run_matcher_load("2026-07-09", "snapshot", "run", include_prior_gps=True)
    assert events == []


def test_historical_run_without_digest_cannot_execute(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    monkeypatch.setattr(m.contracts.MatcherConfig, "from_env", lambda: config)
    monkeypatch.setattr(
        m.load.bigquery, "Client", lambda **_kwargs: (_ for _ in ()).throw(AssertionError("must not run"))
    )

    with pytest.raises(RuntimeError, match="require a valid expected_input_inventory_digest"):
        m.facade.run_matcher_load(
            "2026-07-09", "snapshot", "matcher-historical-correction__v4-plan__2026-07-09", include_prior_gps=True
        )


def test_download_rejects_digest_mismatch_before_any_file_transfer(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    downloads: list[Path] = []

    class Blob:
        generation = "1"
        size = 1
        md5_hash = "hash"
        crc32c = None

        def __init__(self, name: str) -> None:
            self.name = name

        def download_to_filename(self, destination: Path) -> None:
            downloads.append(destination)

    class GpsBucket:
        def list_blobs(self, *, prefix: str) -> list[Blob]:
            return [Blob(f"{prefix}hour=01/part-a.parquet")]

        def blob(self, name: str, *, generation: str) -> Blob:
            return Blob(name)

    class GtfsBucket:
        def get_blob(self, name: str) -> Blob:
            return Blob(name)

        def blob(self, name: str, *, generation: str) -> Blob:
            return Blob(name)

    class StorageClient:
        def bucket(self, name: str) -> Any:
            return GpsBucket() if name == m.load.GCS_BUCKET else GtfsBucket()

    request = m.contracts.MatcherRunRequest(
        processing_date="2026-07-09",
        snapshot_id="snapshot",
        run_id="run",
        include_prior_gps=True,
        expected_input_inventory_digest="0" * 64,
    )
    with pytest.raises(RuntimeError, match="differs from approved"):
        m.load.download_inputs(StorageClient(), config, request, "gs://gtfs/raw/gtfs/snapshot.zip", tmp_path)
    assert downloads == []


def test_download_checks_inventory_bounds_before_writing_files(tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path, max_gps_objects=1)
    downloads: list[Path] = []

    class Blob:
        generation = "1"
        size = 1
        md5_hash = "hash"
        crc32c = None

        def __init__(self, name: str) -> None:
            self.name = name

        def download_to_filename(self, destination: Path) -> None:
            downloads.append(destination)

    class GpsBucket:
        def list_blobs(self, *, prefix: str) -> list[Blob]:
            return [Blob(f"{prefix}hour=01/part-a.parquet"), Blob(f"{prefix}hour=02/part-b.parquet")]

    class GtfsBucket:
        def get_blob(self, _name: str) -> Blob:
            return Blob("raw/gtfs/snapshot.zip")

    class StorageClient:
        def bucket(self, name: str) -> Any:
            return GpsBucket() if name == m.load.GCS_BUCKET else GtfsBucket()

    request = m.contracts.MatcherRunRequest("2026-07-09", "snapshot", "run", include_prior_gps=True)
    with pytest.raises(RuntimeError, match="object count"):
        m.load.download_inputs(StorageClient(), config, request, "gs://gtfs/raw/gtfs/snapshot.zip", tmp_path)
    assert downloads == []


def test_run_workspace_cannot_contain_project_directory(tmp_path: Path) -> None:
    m = _load_matcher()
    workspace = tmp_path / "run"
    config = _config(m, tmp_path, project_dir=workspace / "matcher")

    with pytest.raises(ValueError, match="must not be inside"):
        m.contracts.validate_run_workspace(config, workspace)


def test_run_load_cleans_workspace_after_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    artifact = m.contracts.ArtifactValidation(tmp_path / "artifact.parquet", 1, "a" * 64, 7, ("2026-07-08", "2026-07-09"))
    _stub_run_load(monkeypatch, m, config, artifact, [])
    monkeypatch.setattr(m.load, "invoke_matcher", lambda *_args: (_ for _ in ()).throw(RuntimeError("invoke failed")))

    with pytest.raises(RuntimeError, match="invoke failed"):
        m.facade.run_matcher_load("2026-07-09", "snapshot", "run", include_prior_gps=True)
    assert not (tmp_path / m.contracts.normalized_run_id("run")).exists()


def test_publication_writes_published_marker_after_post_validation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    marker = _pending(m)
    marker["validation"] = {"status": "pass"}
    marker["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(marker)
    queries: list[str] = []
    written: list[dict[str, object]] = []
    post_publish_events: list[str] = []
    monkeypatch.setattr(m.contracts.MatcherConfig, "from_env", lambda: config)
    monkeypatch.setattr(m.publish.storage, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.publish.bigquery, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.markers, "read_validated_marker", lambda *_args: marker)
    monkeypatch.setattr(m.bq, "maintain_staging_table_retention_best_effort", lambda *_args: None)
    monkeypatch.setattr(m.bq, "ensure_stable_input_tables", lambda *_args: None)
    monkeypatch.setattr(
        m.markers,
        "pending_tables",
        lambda *_args: {key: {"table_id": value["table_id"]} for key, value in marker["tables"].items()},
    )
    monkeypatch.setattr(m.bq, "require_exact_processing_partition", lambda *_args: 1)
    monkeypatch.setattr(m.publish, "stage_artifact", lambda *_args: None)
    monkeypatch.setattr(m.bq, "verify_table_contract", lambda *_args: None)
    monkeypatch.setattr(
        m.bq, "stable_partition_counts", lambda *_args: {"total_rows": 1, "wrong_processing_date_rows": 0}
    )
    monkeypatch.setattr(m.bq, "require_stable_processing_partition", lambda *_args: 1)
    monkeypatch.setattr(m.bq, "require_stable_partition_equals_stage", lambda *_args: None)
    monkeypatch.setattr(m.bq, "query_job", lambda _client, request: queries.append(request.query))
    monkeypatch.setattr(
        m.markers,
        "write_published_marker",
        lambda _client, _config, _date, _run, payload: (
            written.append(payload) or post_publish_events.append("marker") or "gs://published"
        ),
    )
    monkeypatch.setattr(
        m.publish,
        "delete_publication_stages_best_effort",
        lambda *_args: post_publish_events.append("delete_stages"),
    )
    monkeypatch.setattr(
        m.markers,
        "cleanup_stale_run_markers_best_effort",
        lambda *_args: post_publish_events.append("cleanup_markers"),
    )

    result = m.facade.publish_staged_artifacts("2026-07-09", "run")

    assert result["status"] == "published"
    assert len(queries) == 1
    assert written[0]["transaction_job_id"].startswith("matcher_publish_v2_replace_all")
    assert post_publish_events == ["marker", "delete_stages", "cleanup_markers"]


def test_publication_stage_cleanup_deletes_only_run_scoped_stage_tables(tmp_path: Path) -> None:
    m = _load_matcher()
    published = {
        spec.key: {
            "staged_table": f"project.matcher_input.matcher_run_stage_{spec.key}",
            "stable_table": f"project.matcher_input.{m.schemas.STABLE_INPUT_TABLES[spec.key]}",
        }
        for spec in m.schemas.ARTIFACTS
    }
    deleted: list[tuple[str, bool]] = []
    client = types.SimpleNamespace(
        delete_table=lambda table_id, *, not_found_ok: deleted.append((table_id, not_found_ok))
    )

    m.publish.delete_publication_stages_best_effort(client, published)

    assert deleted == [(f"project.matcher_input.matcher_run_stage_{spec.key}", True) for spec in m.schemas.ARTIFACTS]
    assert not any(
        table_id.endswith(m.schemas.STABLE_INPUT_TABLES[spec.key])
        for table_id, _ in deleted
        for spec in m.schemas.ARTIFACTS
    )


def test_publication_stage_cleanup_continues_after_one_delete_failure(tmp_path: Path) -> None:
    m = _load_matcher()
    published = {
        spec.key: {"staged_table": f"project.matcher_input.matcher_run_stage_{spec.key}"}
        for spec in m.schemas.ARTIFACTS
    }
    attempted: list[str] = []

    def delete_table(table_id: str, *, not_found_ok: bool) -> None:
        assert not_found_ok
        attempted.append(table_id)
        if len(attempted) == 2:
            raise RuntimeError("delete unavailable")

    m.publish.delete_publication_stages_best_effort(
        types.SimpleNamespace(delete_table=delete_table),
        published,
    )

    assert attempted == [f"project.matcher_input.matcher_run_stage_{spec.key}" for spec in m.schemas.ARTIFACTS]


def test_reused_transaction_cannot_certify_newer_partition_replacement(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    m = _load_matcher()
    config = _config(m, tmp_path)
    marker = _pending(m)
    marker["validation"] = {"status": "pass"}
    marker["immutable_run_identity"] = m.markers.immutable_matcher_run_identity(marker)
    writes: list[dict[str, object]] = []
    transaction_jobs: list[str] = []
    monkeypatch.setattr(m.contracts.MatcherConfig, "from_env", lambda: config)
    monkeypatch.setattr(m.publish.storage, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.publish.bigquery, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.markers, "read_validated_marker", lambda *_args: marker)
    monkeypatch.setattr(m.bq, "maintain_staging_table_retention_best_effort", lambda *_args: None)
    monkeypatch.setattr(m.bq, "ensure_stable_input_tables", lambda *_args: None)
    monkeypatch.setattr(
        m.markers,
        "pending_tables",
        lambda *_args: {key: {"table_id": value["table_id"]} for key, value in marker["tables"].items()},
    )
    monkeypatch.setattr(m.bq, "require_exact_processing_partition", lambda *_args: 1)
    monkeypatch.setattr(m.publish, "stage_artifact", lambda *_args: None)
    monkeypatch.setattr(m.bq, "verify_table_contract", lambda *_args: None)
    monkeypatch.setattr(
        m.bq, "stable_partition_counts", lambda *_args: {"total_rows": 1, "wrong_processing_date_rows": 0}
    )
    monkeypatch.setattr(m.bq, "require_stable_processing_partition", lambda *_args: 1)
    monkeypatch.setattr(
        m.bq,
        "query_job",
        lambda _client, request: transaction_jobs.append(request.job_id) or types.SimpleNamespace(reused=True),
    )
    monkeypatch.setattr(
        m.bq,
        "require_stable_partition_equals_stage",
        lambda *_args: (_ for _ in ()).throw(RuntimeError("newer partition replacement")),
    )
    monkeypatch.setattr(
        m.markers,
        "write_published_marker",
        lambda *_args: writes.append({}) or "gs://published",
    )

    with pytest.raises(RuntimeError, match="newer partition replacement"):
        m.facade.publish_staged_artifacts("2026-07-09", "run")
    assert transaction_jobs[0].startswith("matcher_publish_v2_replace_all")
    assert writes == []


def test_inspection_rejects_artifact_outside_requested_lineage(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    m = _load_matcher()
    spec = m.schemas.ArtifactSpec(
        "test",
        "lineage.parquet",
        "test",
        (
            m.schemas.FieldSpec("processing_date", "DATE"),
            m.schemas.FieldSpec("gps_date", "DATE"),
            m.schemas.FieldSpec("service_date", "DATE"),
            m.schemas.FieldSpec("gtfs_snapshot_id", "STRING"),
            m.schemas.FieldSpec("trip_id", "STRING"),
        ),
        ("gtfs_snapshot_id", "service_date", "trip_id"),
        "gps_date",
    )
    path = tmp_path / spec.filename
    pq.write_table(
        pa.table(
            {
                "processing_date": [date(2026, 7, 9)],
                "gps_date": [date(2026, 7, 8)],
                "service_date": [date(2026, 7, 9)],
                "gtfs_snapshot_id": ["snapshot"],
                "trip_id": ["trip"],
            }
        ),
        path,
    )

    with pytest.raises(RuntimeError, match="Lineage mismatch"):
        m.validation.inspect_artifact(path, spec, "2026-07-09", "snapshot")


def test_inspection_rejects_duplicate_grain(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    m = _load_matcher()
    spec = m.schemas.ArtifactSpec(
        "test",
        "duplicate.parquet",
        "test",
        (
            m.schemas.FieldSpec("processing_date", "DATE"),
            m.schemas.FieldSpec("gps_date", "DATE"),
            m.schemas.FieldSpec("service_date", "DATE"),
            m.schemas.FieldSpec("gtfs_snapshot_id", "STRING"),
            m.schemas.FieldSpec("trip_id", "STRING"),
        ),
        ("gtfs_snapshot_id", "service_date", "trip_id"),
        "gps_date",
    )
    path = tmp_path / spec.filename
    pq.write_table(
        pa.table(
            {
                "processing_date": [date(2026, 7, 9), date(2026, 7, 9)],
                "gps_date": [date(2026, 7, 9), date(2026, 7, 9)],
                "service_date": [date(2026, 7, 9), date(2026, 7, 9)],
                "gtfs_snapshot_id": ["snapshot", "snapshot"],
                "trip_id": ["trip", "trip"],
            }
        ),
        path,
    )

    with pytest.raises(RuntimeError, match="Duplicate"):
        m.validation.inspect_artifact(path, spec, "2026-07-09", "snapshot")


class _MarkerBlob:
    def __init__(self, existing: bytes | None) -> None:
        self.existing = existing
        self.payload = b""
        self.if_generation_match: int | None = None
        self.download_called = False

    @property
    def size(self) -> int:
        return len(self.existing if self.existing is not None else self.payload)

    def exists(self) -> bool:
        return self.existing is not None or bool(self.payload)

    def reload(self) -> None:
        return None

    def upload_from_string(self, payload: bytes, **kwargs: Any) -> None:
        self.if_generation_match = kwargs.get("if_generation_match")
        if self.existing is not None:
            raise PreconditionFailed("exists")
        self.payload = payload

    def download_as_bytes(self) -> bytes:
        self.download_called = True
        return self.existing if self.existing is not None else self.payload


class _MarkerBucket:
    def __init__(self, existing: bytes | None) -> None:
        self.item = _MarkerBlob(existing)

    def blob(self, _name: str) -> _MarkerBlob:
        return self.item


class _Storage:
    def __init__(self, bucket: _MarkerBucket) -> None:
        self.bucket_instance = bucket

    def bucket(self, _name: str) -> _MarkerBucket:
        return self.bucket_instance


class _LoadJob:
    def __init__(self, job_id: str, destination: str) -> None:
        self.job_id = job_id
        self.destination = destination
        self.state = "DONE"
        self.error_result = None
        self.result_called = False

    def result(self) -> None:
        self.result_called = True


class _LoadClient:
    def __init__(self, job: _LoadJob, *, conflict: bool) -> None:
        self.job = job
        self.conflict = conflict
        self.table = types.SimpleNamespace(expires=None)
        self.updated_fields: list[str] = []

    def load_table_from_file(self, _source: Any, _table: str, **_kwargs: Any) -> _LoadJob:
        if self.conflict:
            raise Conflict("already exists")
        return self.job

    def get_job(self, _job_id: str, **_kwargs: Any) -> _LoadJob:
        return self.job

    def get_table(self, _table_id: str) -> Any:
        return self.table

    def update_table(self, table: Any, fields: list[str]) -> Any:
        self.updated_fields.extend(fields)
        return table


def _stub_run_load(
    monkeypatch: pytest.MonkeyPatch,
    m: _MatcherModules,
    config: Any,
    artifact: Any,
    events: list[str],
) -> None:
    monkeypatch.setattr(m.contracts.MatcherConfig, "from_env", lambda: config)
    monkeypatch.setattr(m.bq, "snapshot_gcs_path", lambda *_args: "gs://bucket/raw/gtfs/snapshot.zip")
    pending = _pending(m)
    monkeypatch.setattr(
        m.load,
        "download_inputs",
        lambda *_args: (pending["gps_inventory"], pending["gtfs_inventory"], Path("gps"), Path("gtfs.zip")),
    )
    monkeypatch.setattr(m.load, "invoke_matcher", lambda *_args: events.append("matcher"))
    monkeypatch.setattr(
        m.validation,
        "validate_outputs",
        lambda *_args: (
            {spec.key: artifact for spec in m.schemas.ARTIFACTS} | {"trip_universe": artifact},
            {"metrics": {}},
        ),
    )
    monkeypatch.setattr(
        m.load,
        "load_artifact",
        lambda _client, cfg, run_id, spec, loaded: (
            events.append("load") or m.contracts.table_identity(cfg.staging_dataset or "", run_id, spec, loaded.sha256)
        ),
    )
    monkeypatch.setattr(m.markers, "write_pending", lambda *_args: events.append("pending") or "gs://pending")
    monkeypatch.setattr(m.markers, "read_validated_marker", lambda *_args: None)
    monkeypatch.setattr(m.load.bigquery, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.load.storage, "Client", lambda **_kwargs: object())
    monkeypatch.setattr(m.markers, "cleanup_stale_run_markers_best_effort", lambda *_args: None)
    monkeypatch.setattr(m.bq, "maintain_staging_table_retention_best_effort", lambda *_args: None)


def _config(m: _MatcherModules, workspace: Path, **overrides: Any) -> Any:
    values = {
        "enabled": True,
        "staging_dataset": "matcher_stage",
        "input_dataset": "matcher_input",
        "workspace_root": workspace,
        "command": ("uv", "run", "--project", "/opt/airflow/matcher", "ztm-matcher"),
        "project_dir": Path("/opt/airflow/matcher"),
        "timeout_seconds": 1,
        "marker_prefix": "matcher/runs",
    } | overrides
    return m.contracts.MatcherConfig(**values)


def _pending(m: _MatcherModules) -> dict[str, Any]:
    artifact_schema_versions = {
        spec.key: m.schemas.ARTIFACT_SCHEMA_VERSIONS[Path(spec.filename).stem] for spec in m.schemas.ARTIFACTS
    } | {"trip_universe": m.schemas.ARTIFACT_SCHEMA_VERSIONS["trip_universe"]}
    artifacts = {
        key: {
            "rows": 1,
            "sha256": "a" * 64,
            "schema_version": schema_version,
            "modes": (
                ["bus", "tram"]
                if (spec := next((item for item in m.schemas.ARTIFACTS if item.key == key), None))
                and any(field.name == "mode" for field in spec.fields)
                else []
            ),
        }
        for key, schema_version in artifact_schema_versions.items()
    }
    return {
        "processing_date": "2026-07-09",
        "run_id": "run",
        "snapshot_id": "snapshot",
        "snapshot_gcs_path": "gs://bucket/raw/gtfs/snapshot.zip",
        "include_prior_gps": True,
        "gps_input_dates": ["2026-07-08", "2026-07-09"],
        "gps_inventory": [
            {
                "name": "raw/gps/vehicle_type=bus/date=2026-07-09/hour=01/part-a.parquet",
                "generation": "1",
                "size": 1,
                "md5_hash": "hash",
                "crc32c": None,
            }
        ],
        "gtfs_inventory": {
            "name": "raw/gtfs/snapshot.zip",
            "generation": "1",
            "size": 1,
            "md5_hash": "hash",
            "crc32c": None,
        },
        "artifacts": artifacts,
        "tables": {
            spec.key: m.contracts.table_identity("matcher_stage", "run", spec, "a" * 64) for spec in m.schemas.ARTIFACTS
        },
        "metrics": {
            "peak_rss_bytes": 1,
            "current_swap_bytes": 0,
            "swapping_observed": False,
            "accepted_fact_executions": 1,
        },
    }


def _published_marker(m: _MatcherModules) -> dict[str, Any]:
    marker: dict[str, Any] = {
        "processing_date": "2026-07-09",
        "run_id": "run",
        "transaction_job_id": "transaction",
        "stable_inputs": {
            spec.key: {
                "stable_table": f"project.matcher_input.{m.schemas.STABLE_INPUT_TABLES[spec.key]}",
                "staged_table": f"project.matcher_input.stage_{spec.key}",
                "sha256": "a" * 64,
                "rows": 1,
            }
            for spec in m.schemas.ARTIFACTS
        },
    }
    marker["publication_identity"] = m.markers.published_marker_identity_payload(marker)
    return marker


def _load_matcher() -> _MatcherModules:
    facade = load_dags_module("ztm_matcher", clear_modules=MATCHER_MODULES)
    return _MatcherModules(
        facade=facade,
        schemas=importlib.import_module("ztm_matcher_schemas"),
        contracts=importlib.import_module("ztm_matcher_contracts"),
        validation=importlib.import_module("ztm_matcher_validation"),
        markers=importlib.import_module("ztm_matcher_markers"),
        bq=importlib.import_module("ztm_matcher_bigquery"),
        load=importlib.import_module("ztm_matcher_load"),
        publish=importlib.import_module("ztm_matcher_publish"),
    )
