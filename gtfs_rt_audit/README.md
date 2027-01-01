# GTFS-RT Audit Archive

Standalone sampler and offline audit CLI for cross-checking nightly `ztm_matcher` trip assignments against `mkuran.pl`'s Warsaw GTFS-RT feed (`https://mkuran.pl/gtfs/warsaw/vehicles.pb`).

This package is intentionally decoupled from `poller/poller.py`, `contracts/raw_gps_v1.json`, and BigQuery raw GPS tables. GTFS-RT is treated as an independent second opinion, not ground truth: `mkuran.pl` runs an online heuristic over the city GPS API while the nightly matcher has full-day hindsight.

## Verified `mkuran.pl` Feed Format

Verified live against `https://mkuran.pl/gtfs/warsaw/vehicles.pb`:

- `FeedHeader.timestamp`: feed generation UTC epoch seconds (also serves `ETag` for conditional `If-None-Match` polling).
- `VehiclePosition.vehicle.label`: fleet `vehicle_number` (e.g. `3238`, `5908`).
- `VehiclePosition.vehicle.id` (and `FeedEntity.id`): `V/{line}/{brigade}` (e.g. `V/1/6`, `V/L-3/1`, `V/136/017`). `trip.route_id` is currently empty on this feed.
- `VehiclePosition.trip.trip_id`: exact static GTFS `trip_id` namespace from `https://mkuran.pl/gtfs/warsaw.zip` (e.g. `2026-12-28:1:PcS:6:1211`).
- `VehiclePosition.timestamp`: GPS observation UTC epoch seconds.

Each archived Parquet row stores only five fields (`zstd`-compressed):

| Column | Arrow Type | Source |
| --- | --- | --- |
| `timestamp` | `timestamp[us, tz=UTC]` | `vehicle.timestamp` (fallback `header.timestamp`) |
| `vehicle_number` | `string` | `vehicle.vehicle.label` |
| `line` | `string` | `trip.route_id`, fallback `V/{line}/{brigade}` or `trip_id` |
| `brigade` | `string` | normalized (leading zeros stripped) from `V/{line}/{brigade}` or `trip_id` |
| `rt_trip_id` | `string` | `vehicle.trip.trip_id` verbatim (nullable when unmatched) |

## Sampler (`gtfs-rt-sampler`)

Fetches `vehicles.pb` every 60 seconds by default, buffers rows in memory, and writes batched hourly Parquet files to a disposable GCS prefix (`audit/gtfs_rt/dt=YYYY-MM-DD/part-<first_ts>-<digest>.parquet`) using `if_generation_match=0` for idempotent retries (~24 Class A writes/day, <$0.01/month). Flushes buffered rows cleanly on `SIGTERM`/`SIGINT`.

Run one local snapshot without GCS upload:

```sh
uv run --locked --project gtfs_rt_audit gtfs-rt-sampler \
  --run-once --no-upload --local-dir /tmp/gtfs-rt-archive
```

Run continuously with hourly GCS flushes:

```sh
uv run --locked --project gtfs_rt_audit gtfs-rt-sampler \
  --gcs-bucket ztm-analytics-bucket \
  --gcs-prefix audit/gtfs_rt \
  --poll-interval-seconds 60 \
  --flush-interval-seconds 3600
```

Configuration can also be set via environment variables: `GTFS_RT_FEED_URL`, `GTFS_RT_POLL_INTERVAL_SECONDS`, `GTFS_RT_FLUSH_INTERVAL_SECONDS`, `GTFS_RT_GCS_BUCKET` (fallback `GCS_BUCKET`), `GTFS_RT_GCS_PREFIX`, `GTFS_RT_LOCAL_DIR`, `GTFS_RT_REQUEST_TIMEOUT_SECONDS`, and `GTFS_RT_MAX_BUFFER_ROWS`.

## Offline Audit (`gtfs-rt-audit`)

Compares archived GTFS-RT Parquet snapshots (local path or `gs://` URI) against matcher outputs (`duty_execution.parquet`, `reconstruction_trip_facts.parquet`, a matcher output directory, a local `.duckdb` database, or a `gs://` URI) for a target Warsaw service date.

```sh
uv run --locked --project gtfs_rt_audit gtfs-rt-audit \
  --date 2026-12-28 \
  --gtfs-rt-input gs://ztm-analytics-bucket/audit/gtfs_rt \
  --matcher-input work/reconstruction \
  --top-n 20 \
  --format text
```

Use `--format json` for machine-readable output, `--line` or `--vehicle-number` to narrow inspection, and `--matcher-table` when pointing at a custom DuckDB table.

### Alignment Notes

- **Bus/tram fleet-number overlap:** Warsaw bus and tram fleet numbers overlap (e.g. both a bus and a tram can report `vehicle_number=4238`). Alignment disambiguates by mode (`bus` vs `tram`, inferred from matcher line metadata with Warsaw line-numbering fallback) so bus/tram collisions do not produce false disagreements while genuine same-mode line swaps are still caught.
- **Post-midnight service days:** Night trips on service date `D` can run past 00:00 into `dt=D+1`. When given a root archive directory/prefix, the audit inspects `dt=D` and `dt=D+1` and scopes `rt_trip_id` prefixes to `D`.
- **Buckets:** Reports both observation-level and RT-coverage-scoped trip-level counts for **Agree**, **Disagree**, **GTFS-RT only**, and **Matcher only**, plus top disagreement cases grouped by `(vehicle_number, matcher_trip_id, rt_trip_id)`.

## Development

From `gtfs_rt_audit/`:

```sh
uv sync --locked
uv run ruff check .
uv run ty check
uv run pytest
```
