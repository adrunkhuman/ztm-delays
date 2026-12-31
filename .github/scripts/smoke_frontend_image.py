"""Create a tiny serving fixture and check the image's default HTTP server."""

import json
import shutil
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import duckdb

DB_PATH = Path("/app/serving/ztm.duckdb")


def create_fixture() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    exported_at = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    with duckdb.connect(str(DB_PATH)) as connection:
        connection.execute(
            """
            create table export_metadata as select
                'image-smoke' as export_id,
                'alpha-1' as export_version,
                'current_pipeline_provisional' as source_mode,
                ?::timestamp as exported_at,
                1::ubigint as source_row_count,
                100::ubigint as duckdb_file_size_bytes
            """,
            [exported_at],
        )
        connection.execute(
            """
            create table mart_pipeline_status as select
                date '2026-07-13' as service_date,
                'bus' as mode,
                1.0 as service_coverage_ratio,
                1.0 as completeness_ratio,
                10 as trips_complete,
                2 as trips_partial,
                1 as trips_broken;

            create table mart_pipeline_status_recent_summary as select
                'bus' as mode,
                1 as day_count,
                date '2026-07-13' as first_date,
                date '2026-07-13' as last_date,
                1.0 as completeness_ratio,
                1.0 as service_coverage_ratio,
                10 as trips_complete,
                1 as trips_broken,
                600 as expected_service_minutes,
                580 as observed_service_minutes,
                1.0 as health_ratio,
                'good' as health_label;
            """
        )
    DB_PATH.chmod(0o644)


def check_routing() -> None:
    from ztm_routing import NativeState, PreparedNet, PreparedQuery

    network = PreparedNet(
        2,
        [100, 200],
        [100, 200],
        [100, 200],
        [-1, -1],
        [0],
        [0],
        [0.0, 100.0],
        [[0, 1]],
        [[1]],
        [[0.0, 100.0]],
        [[(0, 0, [100], [0])], []],
        [[], []],
        [],
    )
    window = NativeState(PreparedQuery(network, [0.0, 0.0], 0), [0], [], [], [(1, -1)], False, 10800)
    assert window.run(100) == [
        [(100, 0, -1, -1, -1, -1, -1, 0), (200, 1, 0, 0, 1, -1, -1, 0)],
    ]
    assert window.stats()["live_labels_after_return"] == 0
    assert all(shutil.which(tool) is None for tool in ("cargo", "rustc", "cc", "gcc", "g++"))
    assert not Path("/app/routing").exists()
    assert not Path("/app/frontend").exists()


def check_server() -> None:
    check_routing()
    deadline = time.monotonic() + 15
    while True:
        try:
            with urlopen("http://127.0.0.1:5000/health", timeout=1) as response:  # noqa: S310
                health = json.loads(response.read())
                assert response.status == 200
                assert response.headers.get("Cache-Control") == "no-store"
                assert health["status"] == "ok"
                exported_at = datetime.fromisoformat(health["exported_at"])
            expected_timestamp = exported_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC").encode("ascii")
            with urlopen("http://127.0.0.1:5000/status", timeout=1) as response:  # noqa: S310
                body = response.read()
                assert response.status == 200
                assert b"service-minute coverage" in body
                assert expected_timestamp in body
            with urlopen("http://127.0.0.1:5000/static/site.css", timeout=1) as response:  # noqa: S310
                assert response.status == 200
                assert response.read()
            return
        except URLError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.25)


if __name__ == "__main__":
    {"create": create_fixture, "check": check_server}[sys.argv[1]]()
