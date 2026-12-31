"""CLI integration tests for gtfs-rt-sampler and gtfs-rt-audit."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from gtfs_rt_audit.cli import main_audit, main_sampler
from gtfs_rt_audit.feed import FetchResult
from gtfs_rt_audit.schema import SnapshotRow
from gtfs_rt_audit.storage import write_local_partition


def test_sampler_cli_run_once_local_only(tmp_path: Path) -> None:
    row = SnapshotRow(
        timestamp=datetime(2026, 12, 28, 10, 5, 0, tzinfo=UTC),
        vehicle_number="3238",
        line="1",
        brigade="6",
        rt_trip_id="2026-12-28:1:PcS:6:1000",
    )
    fake_result = FetchResult(rows=[row], feed_timestamp=row.timestamp, etag='"etag-1"')
    with patch("gtfs_rt_audit.sampler.fetch_feed", return_value=fake_result):
        exit_code = main_sampler(["--run-once", "--no-upload", "--local-dir", str(tmp_path)])
    assert exit_code == 0
    written = list(tmp_path.glob("dt=2026-12-28/*.parquet"))
    assert len(written) == 1
    table = pq.read_table(written[0])
    assert table.num_rows == 1


def test_sampler_cli_rejects_no_upload_without_local_dir(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main_sampler(["--run-once", "--no-upload"])
    assert exit_code == 1
    assert "At least one output sink" in capsys.readouterr().err


def test_audit_cli_text_and_json_output(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    service_date = date(2026, 12, 28)
    rt_dir = tmp_path / "rt"
    write_local_partition(
        rt_dir,
        service_date,
        [
            SnapshotRow(datetime(2026, 12, 28, 10, 10, 0, tzinfo=UTC), "3238", "1", "6", "2026-12-28:1:PcS:6:1000"),
            SnapshotRow(datetime(2026, 12, 28, 10, 15, 0, tzinfo=UTC), "5908", "116", "2", "2026-12-28:116:PcS:2:1020"),
        ],
    )

    matcher_file = tmp_path / "reconstruction_trip_facts.parquet"
    pq.write_table(
        pa.table(
            {
                "service_date": pa.array([service_date, service_date], type=pa.date32()),
                "trip_id": ["2026-12-28:1:PcS:6:1000", "2026-12-28:116:PcS:2:1000"],
                "vehicle_number": ["3238", "5908"],
                "line": ["1", "116"],
                "brigade": ["6", "2"],
                "mode": ["tram", "bus"],
                "actual_start_time": pa.array(
                    [datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC), datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC)],
                    type=pa.timestamp("us", tz="UTC"),
                ),
                "actual_end_time": pa.array(
                    [datetime(2026, 12, 28, 10, 30, 0, tzinfo=UTC), datetime(2026, 12, 28, 10, 30, 0, tzinfo=UTC)],
                    type=pa.timestamp("us", tz="UTC"),
                ),
            }
        ),
        matcher_file,
    )

    exit_code = main_audit(
        [
            "--date",
            "2026-12-28",
            "--gtfs-rt-input",
            str(rt_dir),
            "--matcher-input",
            str(matcher_file),
            "--format",
            "text",
        ]
    )
    assert exit_code == 0
    stdout = capsys.readouterr().out
    assert "Agree:          1" in stdout
    assert "Disagree:       1" in stdout
    assert "vehicle=5908" in stdout
    assert "2026-12-28:116:PcS:2:1000" in stdout
    assert "2026-12-28:116:PcS:2:1020" in stdout

    json_out = tmp_path / "report.json"
    exit_code = main_audit(
        [
            "--date",
            "2026-12-28",
            "--gtfs-rt-input",
            str(rt_dir),
            "--matcher-input",
            str(matcher_file),
            "--format",
            "json",
            "--output",
            str(json_out),
        ]
    )
    assert exit_code == 0
    payload = json.loads(json_out.read_text(encoding="utf-8"))
    assert payload["service_date"] == "2026-12-28"
    assert payload["observations"]["agree"] == 1
    assert payload["observations"]["disagree"] == 1
    assert len(payload["top_disagreements"]) == 1
    assert payload["top_disagreements"][0]["vehicle_number"] == "5908"
