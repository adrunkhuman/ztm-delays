"""Command-line entry points for gtfs-rt-sampler and gtfs-rt-audit."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path

from gtfs_rt_audit.audit import audit_service_date
from gtfs_rt_audit.feed import DEFAULT_FEED_URL
from gtfs_rt_audit.sampler import SamplerConfig, SnapshotSampler


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if not raw:
        return default
    return float(raw)


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    return int(raw)


def build_sampler_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gtfs-rt-sampler",
        description="Periodically archive minimal Warsaw GTFS-RT vehicle snapshots as batched Parquet files.",
    )
    parser.add_argument(
        "--feed-url",
        default=os.getenv("GTFS_RT_FEED_URL", DEFAULT_FEED_URL),
        help=f"GTFS-RT protobuf feed URL (default: {DEFAULT_FEED_URL}).",
    )
    parser.add_argument(
        "--poll-interval-seconds",
        type=float,
        default=_env_float("GTFS_RT_POLL_INTERVAL_SECONDS", 60.0),
        help="Seconds between GTFS-RT fetches (default: 60).",
    )
    parser.add_argument(
        "--flush-interval-seconds",
        type=float,
        default=_env_float("GTFS_RT_FLUSH_INTERVAL_SECONDS", 3600.0),
        help="Seconds between batched Parquet flushes (default: 3600 / hourly).",
    )
    parser.add_argument(
        "--gcs-bucket",
        default=os.getenv("GTFS_RT_GCS_BUCKET") or os.getenv("GCS_BUCKET", "ztm-analytics-bucket"),
        help="GCS bucket for disposable audit snapshots (default: ztm-analytics-bucket).",
    )
    parser.add_argument(
        "--gcs-prefix",
        default=os.getenv("GTFS_RT_GCS_PREFIX", "audit/gtfs_rt"),
        help="GCS object prefix (default: audit/gtfs_rt).",
    )
    parser.add_argument(
        "--local-dir",
        type=Path,
        default=Path(os.environ["GTFS_RT_LOCAL_DIR"]) if os.getenv("GTFS_RT_LOCAL_DIR") else None,
        help="Optional local directory root for dt=YYYY-MM-DD/*.parquet batches.",
    )
    parser.add_argument(
        "--no-upload",
        action="store_true",
        help="Disable GCS uploads (write only to --local-dir).",
    )
    parser.add_argument(
        "--run-once",
        action="store_true",
        help="Fetch a single GTFS-RT snapshot, flush immediately, and exit.",
    )
    parser.add_argument(
        "--request-timeout-seconds",
        type=float,
        default=_env_float("GTFS_RT_REQUEST_TIMEOUT_SECONDS", 15.0),
        help="HTTP timeout per GTFS-RT fetch in seconds (default: 15).",
    )
    parser.add_argument(
        "--max-buffer-rows",
        type=int,
        default=_env_int("GTFS_RT_MAX_BUFFER_ROWS", 500_000),
        help="Flush early if buffered rows reach this safety cap (default: 500000).",
    )
    parser.add_argument(
        "--log-level",
        default=os.getenv("LOG_LEVEL", "INFO"),
        help="Logging level (default: INFO).",
    )
    return parser


def main_sampler(argv: Sequence[str] | None = None) -> int:
    parser = build_sampler_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    config = SamplerConfig(
        feed_url=args.feed_url,
        poll_interval_seconds=args.poll_interval_seconds,
        flush_interval_seconds=args.flush_interval_seconds,
        gcs_bucket=None if args.no_upload else args.gcs_bucket,
        gcs_prefix=args.gcs_prefix,
        local_dir=args.local_dir,
        upload_enabled=not args.no_upload,
        request_timeout_seconds=args.request_timeout_seconds,
        max_buffer_rows=args.max_buffer_rows,
    )
    try:
        sampler = SnapshotSampler(config)
        if args.run_once:
            outcome = sampler.run_once()
            if outcome.failed_partitions > 0:
                return 1
            return 0
        outcome = sampler.run_forever(install_signals=True)
        return 1 if outcome.failed_partitions > 0 else 0
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


def build_audit_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gtfs-rt-audit",
        description="Compare nightly matcher trip assignments against archived GTFS-RT snapshots.",
    )
    parser.add_argument(
        "--date",
        required=True,
        type=date.fromisoformat,
        help="Target Warsaw service date in YYYY-MM-DD format.",
    )
    parser.add_argument(
        "--gtfs-rt-input",
        action="append",
        required=True,
        help="Archived GTFS-RT Parquet file, directory, or gs://bucket/prefix URI (repeatable).",
    )
    parser.add_argument(
        "--matcher-input",
        required=True,
        help="Matcher output Parquet file, output directory, DuckDB database, or gs:// URI.",
    )
    parser.add_argument(
        "--matcher-source",
        choices=("auto", "duty_execution", "trip_facts"),
        default="auto",
        help="Preferred matcher Parquet artifact when --matcher-input is a directory (default: auto).",
    )
    parser.add_argument(
        "--matcher-table",
        default=None,
        help="Table name when --matcher-input is a DuckDB database (auto-detected if omitted).",
    )
    parser.add_argument(
        "--tolerance-seconds",
        type=int,
        default=120,
        help="Boundary tolerance in seconds when aligning RT timestamps to matcher trip windows (default: 120).",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=20,
        help="Maximum number of top concrete disagreements to include (default: 20).",
    )
    parser.add_argument(
        "--no-include-next-day",
        action="store_true",
        help="Do not inspect dt=<date+1> partitions for post-midnight service-day spillover.",
    )
    parser.add_argument(
        "--line",
        default=None,
        help="Optional line filter (e.g. 116, 17, N01).",
    )
    parser.add_argument(
        "--vehicle-number",
        default=None,
        help="Optional vehicle number filter (e.g. 5908).",
    )
    parser.add_argument(
        "--format",
        choices=("text", "json"),
        default="text",
        help="Output format: plain text summary or JSON (default: text).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional file path to write the report (defaults to stdout).",
    )
    return parser


def main_audit(argv: Sequence[str] | None = None) -> int:
    parser = build_audit_parser()
    args = parser.parse_args(argv)
    try:
        report = audit_service_date(
            service_date=args.date,
            gtfs_rt_inputs=args.gtfs_rt_input,
            matcher_input=args.matcher_input,
            matcher_source=args.matcher_source,
            matcher_table=args.matcher_table,
            tolerance_seconds=args.tolerance_seconds,
            top_n=args.top_n,
            include_next_day=not args.no_include_next_day,
            line_filter=args.line,
            vehicle_filter=args.vehicle_number,
        )
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    rendered = json.dumps(report.to_dict(), indent=2) if args.format == "json" else report.format_text()
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)
    return 0
