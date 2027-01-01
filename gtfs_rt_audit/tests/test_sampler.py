"""Offline unit tests for sampler batching, flushing, retries, and graceful shutdown."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
import requests
from google.api_core.exceptions import PreconditionFailed, ServiceUnavailable

from gtfs_rt_audit.feed import FetchResult
from gtfs_rt_audit.sampler import SamplerConfig, SnapshotSampler
from gtfs_rt_audit.schema import SNAPSHOT_SCHEMA, SnapshotRow


class FakeClock:
    def __init__(self, initial: float = 0.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeBlob:
    def __init__(self, bucket: FakeBucket, name: str) -> None:
        self.bucket = bucket
        self.name = name

    def upload_from_file(self, file_obj: Any, *, content_type: str, if_generation_match: int) -> None:
        assert content_type == "application/octet-stream"
        assert if_generation_match == 0
        if self.bucket.fail_next_uploads > 0:
            self.bucket.fail_next_uploads -= 1
            raise ServiceUnavailable("transient gcs failure")
        if self.name in self.bucket.objects:
            raise PreconditionFailed("already exists")
        self.bucket.objects[self.name] = file_obj.read()


class FakeBucket:
    def __init__(self, name: str = "test-bucket") -> None:
        self.name = name
        self.objects: dict[str, bytes] = {}
        self.fail_next_uploads = 0

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self, name)


def _row(ts: datetime, vehicle: str, line: str, brigade: str, trip_id: str | None) -> SnapshotRow:
    return SnapshotRow(
        timestamp=ts,
        vehicle_number=vehicle,
        line=line,
        brigade=brigade,
        rt_trip_id=trip_id,
    )


def test_sampler_batches_and_flushes_by_warsaw_date_partition(tmp_path: Path) -> None:
    clock = FakeClock(1000.0)
    bucket = FakeBucket("ztm-test-bucket")

    # 2026-12-28 22:55 UTC is 23:55 Europe/Warsaw (dt=2026-12-28).
    # 2026-12-28 23:05 UTC is 00:05 Europe/Warsaw (dt=2026-12-29).
    r1 = _row(datetime(2026, 12, 28, 22, 55, 0, tzinfo=UTC), "3238", "1", "6", "2026-12-28:1:PcS:6:2250")
    r2 = _row(datetime(2026, 12, 28, 23, 5, 0, tzinfo=UTC), "5908", "N01", "1", "2026-12-28:N01:PcS:1:2350")

    fetches = iter(
        [
            FetchResult(rows=[r1], feed_timestamp=r1.timestamp, etag='"e1"'),
            FetchResult(rows=[r1, r2], feed_timestamp=r2.timestamp, etag='"e2"'),  # r1 duplicated across polls
        ]
    )

    sampler = SnapshotSampler(
        SamplerConfig(
            poll_interval_seconds=60.0,
            flush_interval_seconds=3600.0,
            gcs_bucket="ztm-test-bucket",
            gcs_prefix="audit/gtfs_rt",
            local_dir=tmp_path,
            upload_enabled=True,
        ),
        fetcher=lambda *_a, **_kw: next(fetches),
        gcs_bucket_client=bucket,
        clock=clock,
    )

    assert sampler.poll_once() == 1
    assert not sampler.should_flush()

    clock.advance(1800.0)
    assert sampler.poll_once() == 2
    assert sampler.buffered_rows == 3
    assert not sampler.should_flush()

    clock.advance(1800.0)
    assert sampler.should_flush()

    outcome = sampler.flush()
    assert outcome.failed_partitions == 0
    assert outcome.flushed_rows == 2  # r1 deduplicated
    assert sampler.buffered_rows == 0
    assert len(outcome.written_local_paths) == 2
    assert len(outcome.uploaded_gcs_uris) == 2

    # Check both Warsaw date partitions exist locally and in GCS.
    assert sorted(p.parent.name for p in outcome.written_local_paths) == ["dt=2026-12-28", "dt=2026-12-29"]
    assert all(key.startswith("audit/gtfs_rt/dt=") and key.endswith(".parquet") for key in bucket.objects)

    # Verify Parquet schema matches exact 5-column SNAPSHOT_SCHEMA.
    for path in outcome.written_local_paths:
        table = pq.read_table(path)
        assert table.schema == SNAPSHOT_SCHEMA
        assert table.num_rows == 1


def test_sampler_retains_rows_on_gcs_failure_and_handles_idempotent_retry(tmp_path: Path) -> None:
    clock = FakeClock(0.0)
    bucket = FakeBucket("ztm-test-bucket")
    bucket.fail_next_uploads = 1
    row = _row(datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC), "2215", "141", "1", "2026-12-28:141:PcS:1:1000")

    sampler = SnapshotSampler(
        SamplerConfig(
            gcs_bucket="ztm-test-bucket",
            gcs_prefix="audit/gtfs_rt",
            local_dir=tmp_path,
            upload_enabled=True,
        ),
        fetcher=lambda *_a, **_kw: FetchResult(rows=[row], feed_timestamp=row.timestamp, etag=None),
        gcs_bucket_client=bucket,
        clock=clock,
    )

    sampler.poll_once()
    first_flush = sampler.flush()
    assert first_flush.failed_partitions == 1
    assert sampler.buffered_rows == 1  # retained for retry

    second_flush = sampler.flush()
    assert second_flush.failed_partitions == 0
    assert second_flush.flushed_rows == 1
    assert sampler.buffered_rows == 0
    assert len(bucket.objects) == 1

    # Re-flushing the exact same row produces the exact same content-addressed blob and succeeds via PreconditionFailed.
    sampler.poll_once()
    third_flush = sampler.flush()
    assert third_flush.failed_partitions == 0
    assert len(bucket.objects) == 1


def test_sampler_flushes_on_stop_event_and_survives_fetch_errors(tmp_path: Path) -> None:
    stop_event = threading.Event()
    row = _row(datetime(2026, 12, 28, 10, 0, 0, tzinfo=UTC), "2227", "191", "1", "2026-12-28:191:PcS:1:1000")
    calls = 0

    def flaky_fetcher(*_args: Any, **_kwargs: Any) -> FetchResult:
        nonlocal calls
        calls += 1
        if calls == 1:
            return FetchResult(rows=[row], feed_timestamp=row.timestamp, etag=None)
        stop_event.set()
        raise requests.ConnectionError("upstream timeout")

    sampler = SnapshotSampler(
        SamplerConfig(
            poll_interval_seconds=0.01,
            flush_interval_seconds=3600.0,  # would not flush on timer during short run
            local_dir=tmp_path,
            upload_enabled=False,
        ),
        fetcher=flaky_fetcher,
        stop_event=stop_event,
    )

    final_outcome = sampler.run_forever(install_signals=False)
    assert calls == 2
    assert final_outcome.flushed_rows == 1
    assert len(final_outcome.written_local_paths) == 1
    assert sampler.buffered_rows == 0


def test_sampler_early_flush_on_max_buffer_rows(tmp_path: Path) -> None:
    rows = [
        _row(datetime(2026, 12, 28, 10, i, 0, tzinfo=UTC), f"{1000 + i}", "116", "1", f"2026-12-28:116:PcS:1:100{i}")
        for i in range(3)
    ]
    sampler = SnapshotSampler(
        SamplerConfig(
            flush_interval_seconds=3600.0,
            max_buffer_rows=3,
            local_dir=tmp_path,
            upload_enabled=False,
        ),
        fetcher=lambda *_a, **_kw: FetchResult(rows=rows, feed_timestamp=rows[0].timestamp, etag=None),
    )
    sampler.poll_once()
    assert sampler.should_flush()


def test_sampler_config_requires_at_least_one_sink() -> None:
    with pytest.raises(ValueError, match="At least one output sink"):
        SamplerConfig(upload_enabled=False, local_dir=None).validate()
