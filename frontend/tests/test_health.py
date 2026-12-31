from __future__ import annotations

from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from typing import TYPE_CHECKING

import duckdb
import pytest

from ztm_frontend import live_status, queries
from ztm_frontend.app import create_app

if TYPE_CHECKING:
    from pathlib import Path


def _write_export_metadata_db(db_path: Path, exported_at: datetime | str | None, *, column_type: str = "timestamp") -> None:
    with duckdb.connect(str(db_path)) as connection:
        connection.execute(
            f"""
            create table export_metadata (
                export_id varchar,
                export_version varchar,
                source_mode varchar,
                exported_at {column_type},
                source_row_count ubigint,
                duckdb_file_size_bytes ubigint
            )
            """
        )
        connection.execute(
            "insert into export_metadata values ('export-1', 'alpha-1', 'current_pipeline_provisional', ?, 1, 100)",
            [exported_at],
        )


def test_health_returns_200_when_export_is_fresh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "ztm.duckdb"
    exported_at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=2)
    _write_export_metadata_db(db_path, exported_at.replace(tzinfo=None))
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(db_path))

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.OK
    assert response.headers["Cache-Control"] == "no-store"
    assert response.mimetype == "application/json"
    assert response.get_json() == {
        "status": "ok",
        "exported_at": exported_at.isoformat().replace("+00:00", "Z"),
    }


def test_health_accepts_timestamptz_column(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "ztm.duckdb"
    exported_at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
    _write_export_metadata_db(db_path, exported_at, column_type="timestamptz")
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(db_path))

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.OK
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {
        "status": "ok",
        "exported_at": exported_at.isoformat().replace("+00:00", "Z"),
    }


def test_health_returns_503_when_export_is_stale(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "ztm.duckdb"
    stale_at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=49)
    _write_export_metadata_db(db_path, stale_at.replace(tzinfo=None))
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(db_path))

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.SERVICE_UNAVAILABLE
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {"status": "unhealthy", "reason": "stale_export"}


def test_health_respects_custom_max_stale_hours(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "ztm.duckdb"
    exported_at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=6)
    _write_export_metadata_db(db_path, exported_at.replace(tzinfo=None))
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(db_path))

    monkeypatch.setenv("ZTM_HEALTH_MAX_STALE_HOURS", "4")
    stale_response = create_app().test_client().get("/health")
    assert stale_response.status_code == HTTPStatus.SERVICE_UNAVAILABLE
    assert stale_response.headers["Cache-Control"] == "no-store"
    assert stale_response.get_json() == {"status": "unhealthy", "reason": "stale_export"}

    monkeypatch.setenv("ZTM_HEALTH_MAX_STALE_HOURS", "12")
    fresh_response = create_app().test_client().get("/health")
    assert fresh_response.status_code == HTTPStatus.OK
    assert fresh_response.headers["Cache-Control"] == "no-store"
    assert fresh_response.get_json() == {
        "status": "ok",
        "exported_at": exported_at.isoformat().replace("+00:00", "Z"),
    }


@pytest.mark.parametrize("raw_hours", ["0", "-1", "abc", "nan", "inf"])
def test_health_rejects_invalid_max_stale_hours(monkeypatch: pytest.MonkeyPatch, raw_hours: str) -> None:
    monkeypatch.setenv("ZTM_HEALTH_MAX_STALE_HOURS", raw_hours)

    with pytest.raises(ValueError, match="ZTM_HEALTH_MAX_STALE_HOURS"):
        create_app()


def test_health_returns_503_when_db_is_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    missing_path = tmp_path / "missing.duckdb"
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(missing_path))

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.SERVICE_UNAVAILABLE
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {"status": "unhealthy", "reason": "database_unavailable"}
    assert str(missing_path) not in response.get_data(as_text=True)


def test_health_returns_503_when_db_is_unreadable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    corrupt_path = tmp_path / "corrupt.duckdb"
    corrupt_path.write_text("not a duckdb file", encoding="utf-8")
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(corrupt_path))

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.SERVICE_UNAVAILABLE
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {"status": "unhealthy", "reason": "database_unavailable"}
    assert str(corrupt_path) not in response.get_data(as_text=True)


def test_health_returns_503_when_metadata_row_is_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "empty.duckdb"
    with duckdb.connect(str(db_path)) as connection:
        connection.execute(
            """
            create table export_metadata (
                export_id varchar,
                export_version varchar,
                source_mode varchar,
                exported_at timestamp,
                source_row_count ubigint,
                duckdb_file_size_bytes ubigint
            )
            """
        )
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(db_path))

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.SERVICE_UNAVAILABLE
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {"status": "unhealthy", "reason": "missing_export_metadata"}


def test_health_returns_503_when_exported_at_is_unparseable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(queries, "get_export_metadata", lambda _path: {"exported_at": "not-a-timestamp"})

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.SERVICE_UNAVAILABLE
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {"status": "unhealthy", "reason": "invalid_export_metadata"}


def test_health_ignores_live_poller_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "ztm.duckdb"
    exported_at = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=1)
    _write_export_metadata_db(db_path, exported_at.replace(tzinfo=None))
    monkeypatch.setenv("ZTM_DUCKDB_PATH", str(db_path))

    def fail_if_called() -> object:
        raise AssertionError("live_status must not be queried by /health")

    monkeypatch.setattr(live_status, "live_view", fail_if_called)

    response = create_app().test_client().get("/health")

    assert response.status_code == HTTPStatus.OK
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {
        "status": "ok",
        "exported_at": exported_at.isoformat().replace("+00:00", "Z"),
    }
