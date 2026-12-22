from __future__ import annotations

import importlib
import importlib.util
import sys
import types
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

DAGS_DIR = Path(__file__).parents[1] / "dags"


class Conflict(Exception):
    pass


class NotFound(Exception):
    pass


class PreconditionFailed(Exception):
    pass


class FakeDAG:
    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs

    def __enter__(self) -> FakeDAG:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


class FakeTaskGroup:
    def __init__(self, group_id: str | None, **kwargs: Any) -> None:
        self.kwargs = {"group_id": group_id} | kwargs

    def __enter__(self) -> FakeTaskGroup:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


class FakeDagRun:
    start_date = None

    def __init__(self, conf: dict[str, object] | None = None) -> None:
        self.conf = {} if conf is None else conf


@dataclass(frozen=True)
class FakeAssetEvent:
    extra: dict[str, object]


class FakePokeReturnValue:
    def __init__(self, *, is_done: bool, xcom_value: object = None) -> None:
        self.is_done = is_done
        self.xcom_value = xcom_value


class FakeOperator:
    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.downstream: list[FakeOperator] = []

    def __rshift__(self, other: FakeOperator) -> FakeOperator:
        self.downstream.append(other)
        return other

    def __rrshift__(self, upstream: list[object]) -> FakeOperator:
        for task in upstream:
            if hasattr(task, "downstream"):
                task.downstream.append(self)
        return self


class FakeTaskDecorator:
    def __call__(self, function: Any | None = None, **kwargs: Any) -> Any:
        if function is None:
            return lambda decorated: FakeTask(decorated, kwargs)
        return FakeTask(function, kwargs)

    def sensor(self, **kwargs: Any) -> Any:
        return lambda decorated: FakeTask(decorated, kwargs)


class FakeTask:
    def __init__(self, function: Any, kwargs: dict[str, Any] | None = None) -> None:
        self.function = function
        self.kwargs = kwargs or {}
        self.downstream: list[object] = []

    def __call__(self, *_args: object, **_kwargs: object) -> FakeTask:
        return self

    def __rshift__(self, downstream: object) -> object:
        self.downstream.append(downstream)
        return downstream

    def __rrshift__(self, upstream: list[object]) -> FakeTask:
        for task in upstream:
            if hasattr(task, "downstream"):
                task.downstream.append(self)
        return self


class FakeAsset:
    def __init__(self, uri: str, *, name: str | None = None) -> None:
        self.uri = uri
        self.name = name

    def __eq__(self, other: object) -> bool:
        return isinstance(other, FakeAsset) and self.uri == other.uri

    def __hash__(self) -> int:
        return hash(self.uri)


class FakeCronPartitionTimetable:
    def __init__(
        self,
        cron: str,
        *,
        timezone: str,
        run_offset: int = 0,
        key_format: str = "%Y-%m-%dT%H:%M:%S",
    ) -> None:
        self.cron = cron
        self.timezone = timezone
        self.run_offset = run_offset
        self.key_format = key_format


class FakeStartOfDayMapper:
    pass


class FakePartitionedAssetTimetable:
    def __init__(
        self,
        *,
        assets: FakeAsset,
        default_partition_mapper: FakeStartOfDayMapper | None = None,
    ) -> None:
        self.assets = assets
        self.default_partition_mapper = default_partition_mapper


class FakeMetadata:
    def __init__(self, asset: FakeAsset, extra: dict[str, Any]) -> None:
        self.asset = asset
        self.extra = extra


class FakeTimePartitioning:
    def __init__(self, *, type_: str, field: str, require_partition_filter: bool = False) -> None:
        self.type_ = type_
        self.field = field
        self.require_partition_filter = require_partition_filter


class FakeDataset:
    def __init__(self, dataset_id: str) -> None:
        self.dataset_id = dataset_id
        self.location: str | None = None


class FakeSchemaField:
    def __init__(self, name: str, field_type: str, mode: str = "NULLABLE") -> None:
        self.name = name
        self.field_type = field_type
        self.mode = mode


class FakeTable:
    def __init__(self, table_id: str, schema: list[FakeSchemaField]) -> None:
        self.table_id = table_id
        self.schema = schema
        self.time_partitioning: FakeTimePartitioning | None = None
        self.labels: dict[str, str] = {}


class FakeLoadJobConfig:
    def __init__(  # noqa: PLR0913
        self,
        *,
        schema: list[FakeSchemaField],
        source_format: str,
        create_disposition: str,
        write_disposition: str,
        time_partitioning: FakeTimePartitioning,
        clustering_fields: list[str],
    ) -> None:
        self.schema = schema
        self.source_format = source_format
        self.create_disposition = create_disposition
        self.write_disposition = write_disposition
        self.time_partitioning = time_partitioning
        self.clustering_fields = clustering_fields


class FakeExtractJobConfig:
    def __init__(self, *, destination_format: str, compression: str | None = None) -> None:
        self.destination_format = destination_format
        self.compression = compression


@dataclass(frozen=True)
class FakeScalarQueryParameter:
    name: str
    type_: str
    value: str


class FakeQueryJobConfig:
    def __init__(self, *, query_parameters: list[FakeScalarQueryParameter]) -> None:
        self.query_parameters = query_parameters


def install_airflow_stubs() -> None:
    airflow_module = types.ModuleType("airflow")
    airflow_exceptions_module = types.ModuleType("airflow.exceptions")
    airflow_sdk_module = types.ModuleType("airflow.sdk")
    bash_module = types.ModuleType("airflow.providers.standard.operators.bash")

    airflow_exceptions_module.AirflowException = type("AirflowException", (Exception,), {})
    airflow_sdk_module.DAG = FakeDAG
    airflow_sdk_module.Asset = FakeAsset
    airflow_sdk_module.CronPartitionTimetable = FakeCronPartitionTimetable
    airflow_sdk_module.Metadata = FakeMetadata
    airflow_sdk_module.PokeReturnValue = FakePokeReturnValue
    airflow_sdk_module.PartitionedAssetTimetable = FakePartitionedAssetTimetable
    airflow_sdk_module.StartOfDayMapper = FakeStartOfDayMapper
    airflow_sdk_module.TaskGroup = FakeTaskGroup
    airflow_sdk_module.TriggerRule = types.SimpleNamespace(ALL_DONE="all_done", ONE_FAILED="one_failed")
    airflow_sdk_module.get_current_context = lambda: {"dag_run": FakeDagRun()}
    airflow_sdk_module.task = FakeTaskDecorator()
    bash_module.BashOperator = FakeOperator

    sys.modules["airflow"] = airflow_module
    sys.modules["airflow.exceptions"] = airflow_exceptions_module
    sys.modules["airflow.sdk"] = airflow_sdk_module
    sys.modules["airflow.providers"] = types.ModuleType("airflow.providers")
    sys.modules["airflow.providers.standard"] = types.ModuleType("airflow.providers.standard")
    sys.modules["airflow.providers.standard.operators"] = types.ModuleType("airflow.providers.standard.operators")
    sys.modules["airflow.providers.standard.operators.bash"] = bash_module


def install_google_stubs(
    *,
    bigquery_client_factory: Callable[[str], Any] | None = None,
    storage_client_factory: Callable[[str], Any] | None = None,
) -> None:
    google_module = types.ModuleType("google")
    google_api_core_module = types.ModuleType("google.api_core")
    google_api_core_exceptions_module = types.ModuleType("google.api_core.exceptions")
    google_cloud_module = types.ModuleType("google.cloud")
    bigquery_module = types.ModuleType("google.cloud.bigquery")
    storage_module = types.ModuleType("google.cloud.storage")

    google_api_core_exceptions_module.Conflict = Conflict
    google_api_core_exceptions_module.NotFound = NotFound
    google_api_core_exceptions_module.PreconditionFailed = PreconditionFailed
    bigquery_module.Client = bigquery_client_factory or (lambda _project: None)
    bigquery_module.SourceFormat = types.SimpleNamespace(PARQUET="PARQUET")
    bigquery_module.DestinationFormat = types.SimpleNamespace(PARQUET="PARQUET")
    bigquery_module.Compression = types.SimpleNamespace(ZSTD="ZSTD")
    bigquery_module.CreateDisposition = types.SimpleNamespace(CREATE_IF_NEEDED="CREATE_IF_NEEDED")
    bigquery_module.WriteDisposition = types.SimpleNamespace(WRITE_APPEND="WRITE_APPEND")
    bigquery_module.TimePartitioningType = types.SimpleNamespace(DAY="DAY")
    bigquery_module.TimePartitioning = FakeTimePartitioning
    bigquery_module.Dataset = FakeDataset
    bigquery_module.Table = FakeTable
    bigquery_module.SchemaField = FakeSchemaField
    bigquery_module.LoadJobConfig = FakeLoadJobConfig
    bigquery_module.ExtractJobConfig = FakeExtractJobConfig
    bigquery_module.QueryJobConfig = FakeQueryJobConfig
    bigquery_module.ScalarQueryParameter = FakeScalarQueryParameter
    storage_module.Client = storage_client_factory or (lambda _project: None)
    google_cloud_module.bigquery = bigquery_module
    google_cloud_module.storage = storage_module

    sys.modules["google"] = google_module
    sys.modules["google.api_core"] = google_api_core_module
    sys.modules["google.api_core.exceptions"] = google_api_core_exceptions_module
    sys.modules["google.cloud"] = google_cloud_module
    sys.modules["google.cloud.bigquery"] = bigquery_module
    sys.modules["google.cloud.storage"] = storage_module


def load_dags_module(
    module_name: str,
    *,
    clear_modules: Sequence[str] = (),
    bigquery_client_factory: Callable[[str], Any] | None = None,
    storage_client_factory: Callable[[str], Any] | None = None,
) -> types.ModuleType:
    install_airflow_stubs()
    install_google_stubs(
        bigquery_client_factory=bigquery_client_factory,
        storage_client_factory=storage_client_factory,
    )
    for name in ("ztm_airflow_common", *clear_modules, module_name):
        sys.modules.pop(name, None)
    if str(DAGS_DIR) not in sys.path:
        sys.path.insert(0, str(DAGS_DIR))
    return importlib.import_module(module_name)
