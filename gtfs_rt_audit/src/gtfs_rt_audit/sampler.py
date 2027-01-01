"""Periodic GTFS-RT snapshot sampler with batched Parquet flushes and graceful shutdown."""

from __future__ import annotations

import logging
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import requests
from google.api_core.exceptions import GoogleAPIError
from google.cloud import storage
from google.protobuf.message import DecodeError

from gtfs_rt_audit.feed import DEFAULT_FEED_URL, FetchResult, fetch_feed
from gtfs_rt_audit.schema import SnapshotRow
from gtfs_rt_audit.storage import partition_rows_by_warsaw_date, upload_gcs_partition, write_local_partition

LOGGER = logging.getLogger(__name__)

Fetcher = Callable[..., FetchResult]


@dataclass(frozen=True, slots=True)
class SamplerConfig:
    """Configuration for the standalone GTFS-RT audit sampler."""

    feed_url: str = DEFAULT_FEED_URL
    poll_interval_seconds: float = 60.0
    flush_interval_seconds: float = 3600.0
    gcs_bucket: str | None = "ztm-analytics-bucket"
    gcs_prefix: str = "audit/gtfs_rt"
    local_dir: Path | None = None
    upload_enabled: bool = True
    request_timeout_seconds: float = 15.0
    max_buffer_rows: int = 500_000

    def validate(self) -> None:
        if self.poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be positive")
        if self.flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        if self.request_timeout_seconds <= 0:
            raise ValueError("request_timeout_seconds must be positive")
        if self.max_buffer_rows <= 0:
            raise ValueError("max_buffer_rows must be positive")
        has_gcs = self.upload_enabled and bool(self.gcs_bucket)
        has_local = self.local_dir is not None
        if not has_gcs and not has_local:
            raise ValueError("At least one output sink must be configured (GCS upload or --local-dir)")


@dataclass(slots=True)
class FlushOutcome:
    """Summary of one buffered Parquet flush."""

    written_local_paths: list[Path] = field(default_factory=list)
    uploaded_gcs_uris: list[str] = field(default_factory=list)
    flushed_rows: int = 0
    failed_partitions: int = 0


class SnapshotSampler:
    """Polls mkuran.pl GTFS-RT feed, buffers minimal rows, and flushes batched Parquet files."""

    def __init__(
        self,
        config: SamplerConfig,
        *,
        fetcher: Fetcher | None = None,
        gcs_bucket_client: Any | None = None,
        clock: Callable[[], float] = time.monotonic,
        stop_event: threading.Event | None = None,
        session: requests.Session | None = None,
    ) -> None:
        config.validate()
        self.config = config
        self._fetcher = fetcher if fetcher is not None else fetch_feed
        self._gcs_bucket_client = gcs_bucket_client
        self._clock = clock
        self.stop_event = stop_event if stop_event is not None else threading.Event()
        self._session = session
        self._buffer: list[SnapshotRow] = []
        self._etag: str | None = None
        self._last_flush_at: float = self._clock()

    @property
    def buffered_rows(self) -> int:
        return len(self._buffer)

    def request_stop(self) -> None:
        """Signal the polling loop to finish its current step, flush, and exit."""
        self.stop_event.set()

    def _get_gcs_bucket(self) -> Any:
        if self._gcs_bucket_client is None:
            if not self.config.gcs_bucket:
                raise ValueError("gcs_bucket is required when upload_enabled is True")
            self._gcs_bucket_client = storage.Client().bucket(self.config.gcs_bucket)
        return self._gcs_bucket_client

    def poll_once(self, *, raise_on_error: bool = False) -> int:
        """Fetch one GTFS-RT feed snapshot and append its rows to the in-memory buffer."""
        try:
            result = self._fetcher(
                self.config.feed_url,
                session=self._session,
                timeout_seconds=self.config.request_timeout_seconds,
                etag=self._etag,
            )
        except (requests.RequestException, DecodeError, ValueError, OSError):
            if raise_on_error:
                raise
            LOGGER.exception("failed to fetch GTFS-RT feed url=%s", self.config.feed_url)
            return 0

        if result.etag:
            self._etag = result.etag
        if result.not_modified:
            LOGGER.debug("GTFS-RT feed unchanged (304 Not Modified)")
            return 0

        self._buffer.extend(result.rows)
        LOGGER.info(
            "sampled GTFS-RT feed rows=%d buffered_total=%d feed_timestamp=%s",
            len(result.rows),
            len(self._buffer),
            result.feed_timestamp.isoformat() if result.feed_timestamp else "unknown",
        )
        return len(result.rows)

    def should_flush(self) -> bool:
        """Return True when buffered rows have reached either the flush interval or size bound."""
        if not self._buffer:
            return False
        if len(self._buffer) >= self.config.max_buffer_rows:
            return True
        return (self._clock() - self._last_flush_at) >= self.config.flush_interval_seconds

    def flush(self) -> FlushOutcome:
        """Flush buffered observations as date-partitioned zstd Parquet files."""
        outcome = FlushOutcome()
        if not self._buffer:
            self._last_flush_at = self._clock()
            return outcome

        partitions = partition_rows_by_warsaw_date(self._buffer)
        remaining: list[SnapshotRow] = []

        for partition_date, rows in partitions.items():
            partition_ok = True
            if self.config.local_dir is not None:
                try:
                    written = write_local_partition(self.config.local_dir, partition_date, rows)
                    outcome.written_local_paths.append(written)
                    LOGGER.info("wrote local gtfs-rt parquet path=%s rows=%d", written, len(rows))
                except OSError:
                    LOGGER.exception("failed to write local gtfs-rt parquet date=%s", partition_date.isoformat())
                    partition_ok = False

            if self.config.upload_enabled and self.config.gcs_bucket:
                try:
                    bucket = self._get_gcs_bucket()
                    uri = upload_gcs_partition(bucket, self.config.gcs_prefix, partition_date, rows)
                    outcome.uploaded_gcs_uris.append(uri)
                except (GoogleAPIError, OSError):
                    LOGGER.exception("failed to upload gtfs-rt parquet date=%s", partition_date.isoformat())
                    partition_ok = False

            if partition_ok:
                outcome.flushed_rows += len(rows)
            else:
                outcome.failed_partitions += 1
                remaining.extend(rows)

        self._buffer = remaining
        self._last_flush_at = self._clock()
        return outcome

    def run_once(self) -> FlushOutcome:
        """Fetch one snapshot, flush immediately, and return the flush outcome."""
        self.poll_once(raise_on_error=True)
        return self.flush()

    def run_forever(self, *, install_signals: bool = True) -> FlushOutcome:
        """Run the polling loop until stop_event is set or SIGTERM/SIGINT arrives, then flush."""
        previous_handlers: dict[int, Any] = {}
        if install_signals and threading.current_thread() is threading.main_thread():
            def _handle_signal(signum: int, _frame: Any) -> None:
                LOGGER.info("received signal=%s, stopping sampler and flushing buffer", signum)
                self.request_stop()

            for sig in (signal.SIGTERM, signal.SIGINT):
                previous_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _handle_signal)

        try:
            while not self.stop_event.is_set():
                started_at = self._clock()
                self.poll_once(raise_on_error=False)
                if self.should_flush():
                    self.flush()
                elapsed = self._clock() - started_at
                sleep_seconds = max(0.0, self.config.poll_interval_seconds - elapsed)
                if self.stop_event.wait(timeout=sleep_seconds):
                    break
        finally:
            final_flush = self.flush()
            for sig, handler in previous_handlers.items():
                signal.signal(sig, handler)
        return final_flush
