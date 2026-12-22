from __future__ import annotations

from dataclasses import asdict
from datetime import UTC, datetime

from airflow.sdk import DAG, PartitionedAssetTimetable, get_current_context, task
from serving_export_config import MART_TABLES, ExportConfig, TableStats, export_config
from serving_export_publish import publish_duckdb as _publish_duckdb
from serving_export_publish import run_serving_export
from ztm_airflow_common import GPS_MODELS_DATE_ASSET, airflow_failure_alert

__all__ = [
    "GPS_MODELS_DATE_ASSET",
    "MART_TABLES",
    "ExportConfig",
    "TableStats",
    "_publish_duckdb",
    "airflow_failure_alert",
    "dag",
    "export_serving_duckdb",
    "export_serving_duckdb_task",
]

with DAG(
    dag_id="dag_serving_export",
    dag_display_name="Serving DuckDB export",
    description="Export mart tables to an atomically swapped DuckDB serving file after GPS warehouse completion.",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=PartitionedAssetTimetable(assets=GPS_MODELS_DATE_ASSET),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=airflow_failure_alert,
    tags=["ztm", "serving"],
) as dag:

    @task(retries=0, on_failure_callback=airflow_failure_alert)
    def export_serving_duckdb() -> dict[str, object]:
        """Publish the validated serving artifact."""
        result = run_serving_export(export_config(get_current_context()))
        return asdict(result)

    export_serving_duckdb_task = export_serving_duckdb()


if __name__ == "__main__":
    dag.test()
