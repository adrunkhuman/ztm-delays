# Operations

Airflow runs a repository-built image on a VPS, using Coolify for manual deployment and external PostgreSQL for metadata. Poller and frontend deploy separately. CI checks code and images; it does not deploy or rebuild data.

## Runtime setup

| Area | Required configuration |
| --- | --- |
| Cloud access | `GOOGLE_APPLICATION_CREDENTIALS` points to a mounted key with access to the configured GCS bucket and BigQuery datasets. |
| Warehouse | Set `GCP_PROJECT`, `GCS_BUCKET`, `BIGQUERY_LOCATION`, and `BIGQUERY_*_DATASET` values consistently in Airflow and dbt. Defaults refer to the existing deployment. |
| Matcher | Set `MATCHER_ENABLED=true` and an isolated `BIGQUERY_MATCHER_STAGING_DATASET`; keep `MATCHER_WORKSPACE_ROOT` writable with room for downloads and spill. |
| Schedule ledger | Create the one-slot `schedule_ledger_writer` pool and bootstrap the ledger before enabling schedule writers. |
| Metadata | Persist PostgreSQL and preserve `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` and `AIRFLOW__CORE__FERNET_KEY`. |
| Logs and login | Persist `/opt/airflow/logs` and `/opt/airflow/auth`; set `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/opt/airflow/auth/passwords.json`. |
| Serving | Airflow needs write access to shared storage; frontend needs read access to the complete export. |

Airflow runs as UID `50000`, group `0`; mounted directories must grant the required access. Keep credentials in runtime configuration, never in images. Preserve the image's isolated matcher environment and command; do not mount over `/opt/airflow/dags`, `/opt/airflow/dbt`, `/opt/airflow/matcher`, `/opt/airflow/matcher-venv`, or their parent.

The [poller](../poller/README.md#container) has its own Tailscale identity and durable spool requirements.

## Poller health feed

Health monitoring is an independent Airflow DAG; it does not depend on nightly reconstruction. Roll it out in order:

1. Deploy the collector and let it create its hourly summaries and `latest.json` heartbeat. It writes locally checkpointed, bounded state (at most 8 MiB per attempt); local `fsync` assumes an SSD/local filesystem, not a network filesystem. A failed upload remains pending for retry. If a collector cap is reached, collection stops loudly without discarding pending statistics.
2. Trigger `poller_health_seed` once. It writes per-minute fleet seeds under `health/poller/baseline-seed/` for the 28 days before collection began. The seeds come from `raw_gps_pings` (about 6 GB scanned), so baselines exist from the first monitored hour instead of after three weeks.
3. Enable `poller_health` at 25 minutes past each UTC hour. A minute is bad when fewer than half the polls succeed, or when the fresh fleet (vehicles with a ping in the last 5 minutes) falls below half of the usual count. The usual count is the median for the same weekday and minute over the last 4 weeks, with outage weeks left out. Minutes where fewer than 20 vehicles usually run are never judged on fleet, so quiet nights do not alert. Fifteen consecutive bad minutes open an incident; every minute needs at least 80% of the expected poll count. Summaries and reports are stored under `health/poller/hourly/` and `health/poller/reports/`. Allow the DAG service account to create the `raw_poller_hourly_health` BigQuery table in the configured raw dataset, as well as its existing GCS read/write access.
4. After the first successful monitor run creates that raw table, install the views once: run `dbt run --select mart_poller_hourly_health mart_poller_daily_health`, then `dbt test --select tag:feed_health`. Do not run a full rebuild. These views read the raw table directly and need no nightly selection or full serving export.
5. Give the frontend read access to `health/poller/public/` (see [Status page access](#status-page-access)). The collector writes `public/live.json` with every heartbeat and `public/vehicles.json.gz`, the planner's live positions, after every poll. The monitor writes `public/feed-history.json` after every evaluation: 24 hours of per-minute fleet and baseline, the baseline for the next 3 hours, and 14 days of incidents. The status page reads both live; it does not depend on the serving export.

`mart_poller_hourly_health` provides one mode/hour row with Warsaw-local date and hour. `mart_poller_daily_health` summarizes evaluated hours, monitored minutes, degraded intervals/hours, telemetry gaps, warming-up hours, and nullable row counters. An hour with no baseline at all is `warming_up`. A quiet hour with a baseline below the 20-vehicle floor is `healthy`. Counters stay null when all source values are null. Historical dates before collection are not monitored, and the first collection hour may be partial. Same-weekday baselines need at least three samples per minute; without seeds, allow about 21 days to warm up. Lookback is capped at 28 days. The share of stale rows is reported but never alerts: the API keeps serving last positions of parked vehicles, so it mostly measures how much of the fleet is idle. Reports written before this rule change (version 1, with `stale_heavy` intervals) are still read. An incident still open under the old rules is closed with a `recovered` event at the first new evaluation, and `stale_heavy` intervals are left out of the public history. Acknowledging a pending alert in a version 1 report saves it as version 2 without its hourly baseline.

Set `POLLER_HEALTH_WEBHOOK_URL` to an HTTPS endpoint for degradation/recovery events. Once collection is confirmed, sustained missing or insufficient telemetry emits separate `monitoring_gap`/`monitoring_restored` transitions using the same duration control; these do not claim zero GPS feed or feed recovery. Alert delivery and warehouse/history publication run independently after the report is saved, so a BigQuery failure does not suppress saved alerts. Delivery is at-least-once: receivers must deduplicate stable `event_id` values because an ambiguous failure can redeliver. Each hourly alert task retries pending events from the preceding 48 hours. Older pending events remain in their originating report for manual replay with `deliver_alerts(bucket, hour, webhook_url)` before archive expiry. With no webhook, events are acknowledged to the log once; enabling a webhook later does not send them retrospectively. Skipped monitor hours preserve known open incidents but reset minute continuity, so a monitoring gap cannot manufacture recovery.

New raw health tables use 90-day BigQuery partition expiry; existing tables require that expiry to be configured separately. Apply GCS lifecycle rules only to the hourly-summary prefix (at least 28 days) and reports prefix (at least 90 days). Seeds under `baseline-seed/` are useless after 28 days and may expire then. Do not expire `latest.json` or anything under `public/`, or apply expiration to the wider `health/poller/` prefix. The old `feed-status.json` is no longer written or read and can be deleted.

Detection controls are `POLLER_HEALTH_DURATION_MINUTES` (15), `POLLER_HEALTH_COVERAGE_FRACTION` (0.8), `POLLER_HEALTH_THRESHOLD` (0.5), `POLLER_HEALTH_LOOKBACK_DAYS` (28), and `POLLER_HEALTH_MINIMUM_FLEET` (20). Use the same `POLLER_HEALTH_GCS_PREFIX` and `POLLER_HEARTBEAT_GCS_PATH` in collector and monitor when overriding defaults. Fleet baselines are empirical, not timetable-derived; holidays or large schedule changes may need investigation rather than being treated as proof of an upstream outage. Seeding is manual and one-off; rerunning `poller_health_seed` overwrites seeds idempotently.

### Status page access

The frontend uses its own service account, `ztm-frontend-status`, with `roles/storage.objectViewer` on the bucket under an IAM condition: object names must start with `health/poller/public/`. It cannot list the bucket, read private heartbeats or reports, or write. Mount its JSON key into the frontend container at runtime, for example as a Coolify file mount at `/run/secrets/gcp-key.json`. Set `GOOGLE_APPLICATION_CREDENTIALS` to that path and `ZTM_STATUS_GCS_BUCKET` to the bucket name. Never bake the key into an image or use a build-time variable. To rotate, create a new key, update the mount, redeploy, then delete the old key with `gcloud iam service-accounts keys delete`.

If an open fleet incident remains `recovery_unconfirmed` after its usable historical baseline expires, inspect recent fleet counts first. To start a new baseline epoch, trigger `poller_health` for a new, not-yet-evaluated chronological hour with `{"rebaseline_modes": ["bus"]}` (or both modes). This records a distinct administrative `rebaseline` event, not `recovered`, and preserves earlier evidence. It requires an active `low_fleet` or `no_accepted` incident; backfills and unrelated already-evaluated hours are rejected. Fresh fully monitored hours can then establish a new baseline. No facts or historical reports are rewritten.

## Deploy

1. Select a revision whose applicable CI checks passed. In Coolify, use repository-root build context, `/airflow/Dockerfile`, and manual deployment; disable automatic/webhook deployment.
2. Back up PostgreSQL and retain the previous image/settings. Pause scheduling and let running tasks finish before replacing the standalone container.
3. Deploy, then check the revision, mounts, external metadata connection, DAG imports, UI login, and serving permissions. Resume scheduling only after those checks pass.

Deploying code does not correct historical partitions. Reprocess affected dates separately. Image rollback reuses persistent data; an Airflow metadata schema upgrade may also require a compatible database backup.

## Recover a date

Fix the underlying failure before rerunning. Raw load job IDs are deterministic; matcher inputs are immutable; dbt replaces bounded partitions. This makes retries repeatable, not globally transactional: a later fact or mart failure can follow successful matcher publication.

For missing raw GPS loads, rerun `dag_gps_raw_load` for the affected `processing_date`. Then trigger `dag_daily_gps` with explicit configuration:

```json
{"processing_date": "YYYY-MM-DD"}
```

Use the persisted snapshot mapping. Do not substitute the latest GTFS snapshot or manually publish facts before matcher validation. Known archive boundaries require explicit prior-date exclusion; the [historical planner](../airflow/dags/matcher_historical_correction.py) applies the repository's eligibility rules.

Manual `dag_gtfs_load` requires all three fields:

```json
{
  "snapshot_id": "YYYY-MM-DDTHH:MM:SSZ_<12 hex>",
  "gcs_path": "gs://BUCKET/raw/gtfs/SNAPSHOT_ID.zip",
  "processing_date": "YYYY-MM-DD"
}
```

Use the same real snapshot ID in both fields. Recovery involving schedule or lineage changes must refresh audit-tagged evidence models and run their tests, as `dag_weekly_audit` does. Default nightly tests exclude those broader checks.

## Historical corrections

Estimate the affected work and review its date/snapshot scope first. In the Airflow container, with the range, latest published date, and a new plan ID set:

```sh
python /opt/airflow/dags/matcher_historical_correction.py plan \
  --plan-id "$PLAN_ID" --start-date "$START_DATE" --end-date "$END_DATE" \
  --refresh-through-date "$LATEST_PUBLISHED_DATE" --report-json /tmp/correction.json
```

Planning reads BigQuery/GCS and records snapshot pins, input-inventory digests, exclusions, and affected serving dates. It does not mutate warehouse data, but its queries can incur charges. Review the report before executing:

```sh
python /opt/airflow/dags/matcher_historical_correction.py execute \
  --plan-json /tmp/correction.json
```

Execution mutates the warehouse. Dates run sequentially; the controller skips successful runs on resume and stops on a failed existing run. Diagnose and clear only the failed child run, then resume the same plan. Preserve the plan outside disposable container storage if recovery must survive replacement.

After all corrections succeed, one historical serving refresh rebuilds the affected marts and triggers one export. It first waits until no `dag_daily_gps` or `dag_gtfs_load` run is active, and those DAGs hold their warehouse writes while the refresh is rebuilding or exporting, because both sides rewrite the same schedule tables and serving partitions. A nightly run can therefore publish hours late during a refresh; if the refresh holds the tables for more than 12 hours, the nightly run fails and must be rerun. Until the refresh export finishes, nightly exports fail their row-count check: corrected fact partitions are not among the nightly's changed dates.

The plan's per-query cap (`MATCHER_HISTORICAL_MAX_QUERY_BYTES`, default 20 GiB) applies to every dbt query; window models read a long lookback and need more than the per-day models. If only the refresh fails, retry it without recomputing successful fact dates, raising the cap if that was the failure:

```sh
python /opt/airflow/dags/matcher_historical_correction.py execute \
  --plan-json /tmp/correction.json --retry-failed-refresh --refresh-max-query-bytes 32212254720
```

The retry deletes the failed refresh run, triggers it again under the same run ID, and exports under a new export ID. Per-query byte caps do not bound the total cost of a range.

For a fresh warehouse, recover from immutable GCS GPS parts and GTFS ZIPs into new target datasets. Rebuild the snapshot inventory and raw loads, GTFS staging/dimensions, then the processing-date mapping. [Bootstrap the schedule ledger](../dbt/README.md#schedule-ledger) in bounded batches and validate its completeness before publishing versions. Reconstruct dates and validate facts/marts before exposing the export. Never use ledger `--full-refresh` or publish a partial bootstrap.

## Serving publication

`dag_serving_export` builds and validates a candidate before replacing `ztm.duckdb`. Manual retries need a **new `export_id`**: deterministic BigQuery extract job IDs cannot be reused safely after an attempt.

After a manual mart rebuild, supply every changed serving date:

```json
{
  "export_id": "recovery-UNIQUE_ID",
  "changed_partition_dates": ["YYYY-MM-DD"]
}
```

Omitting the date list requests a full refresh and can be expensive. Structural or semantic validation failures keep the previous catalog active. Incomplete but internally consistent source days produce warnings recorded in the metadata sidecar.

The partitioned store is enabled with `SERVING_EXPORT_PARTITIONED_STORE=true`; the source default is `false`. It retains date partitions under `parquet/` and publishes a small DuckDB catalog over them. The first run downloads all retained partitions.

Parquet is exported with ZSTD compression. Tables in `EXPORT_COLUMNS_BY_TABLE` (`fct_expected_stop_event`) are exported as the columns the frontend reads, through an `EXPORT DATA` query that scans one partition's selected columns; add a column there before the frontend reads it. Partitions cached before a format change keep their old encoding until they are re-exported.

Mount the same host directory at `/opt/airflow/serving` and `/serving` in Airflow, and at `/serving` read-only in frontend. Set:

```text
SERVING_EXPORT_DIR=/opt/airflow/serving
SERVING_EXPORT_PARTITIONED_STORE_VIEW_ROOT=/serving
ZTM_DUCKDB_PATH=/serving/ztm.duckdb
```

`ZTM_DUCKDB_PATH` belongs to the frontend; the other settings belong to Airflow. Absolute Parquet paths are stored in the catalog, so both containers must resolve `/serving` to the same files. Back up or restore the catalog, sidecar, and referenced Parquet generations together.

The catalog is the publication point. Sidecar and database replacement are separate; consumers check matching export IDs. Old Parquet generations remain available for readers holding the previous catalog.

Monitor the whole serving filesystem, not just the DuckDB file. Downloads enforce a free-space reserve. To return to a materialized export, disable partitioned mode and publish a fresh export within its size limits; keep Parquet until replacement succeeds.

## Route maps

`dag_monthly_route_map` runs at 12:00 Warsaw time on the 2nd and builds the previous month. `check_month_final` first requires `fct_expected_stop_event` for every expected service date of that month. Dates before the archive start, and known excluded dates, are not expected. It also requires `mart_pipeline_status` for the 1st of the next month, which the nightly run writes only after republishing the month's last day. While anything is missing, the check retries hourly for 12 hours and then fails, listing what is missing.

To backfill or rebuild a month, trigger the DAG with:

```json
{"month": "2026-07"}
```

A rebuild never exposes a partial month. It swaps directories with two renames, so the month is briefly absent between them, and the frontend returns 404 for that instant. Open map pages then ask for a reload rather than show stale corridors. Historical corrections do not update published maps; rebuild the affected months.

| Item | Value |
| --- | --- |
| Output | `$SERVING_EXPORT_DIR/maps/YYYY-MM/`, read by the frontend as `maps/` beside `ZTM_DUCKDB_PATH` |
| BigQuery | Two queries of about 4 GB each, capped at 10 GB billed |
| Runtime | About 3 minutes; peak memory about 3.5 GB |
| Failure checks | Coverage dates, traversal reconciliation, and at least 95% of daytime traversals mapped |

The task's `report.json` records exclusions and coverage per period. Mini-map street backgrounds are fixed assets. Regenerate them with `airflow/scripts/build_route_map_backgrounds.py` only if the frames or styling change.

## Trip planner

`dag_planner_train` runs on Sundays at 13:00 Warsaw time: `train_model`, then `build_footpaths`. They run one after the other to limit peak memory, and `build_footpaths` runs even when training fails (`all_done`). `calibrate_live` runs beside them, in BigQuery only; `training_complete` fails if any of the three does. `dag_planner_score` runs daily at 06:30, after the 04:00 warehouse run has published yesterday. Its recent conditions end on the latest published day, so a late warehouse run makes them a day older but never leaves a gap. The planner tab appears once `planner/planner.duckdb` exists.

On first deployment, trigger `dag_planner_train`, confirm promotion in its log, then trigger `dag_planner_score`. Scoring fails until a model is promoted. The footpath build holds the regional OSM graph in memory, outside DuckDB's limit; check its peak on the first run.

| Item | Value |
| --- | --- |
| Output | `$SERVING_EXPORT_DIR/planner/planner.duckdb`, read by the frontend from `planner/` beside `ZTM_DUCKDB_PATH` |
| Models | `gs://$GCS_BUCKET/planner/models/<version>/`; `planner/models/current.json` names the promoted version |
| Footpaths | `gs://$GCS_BUCKET/planner/footpaths/footpaths.parquet`, rebuilt weekly and turned into walking times by scoring |
| Live calibration | `gs://$GCS_BUCKET/planner/live/calibration.json`, rebuilt weekly by `calibrate_live` (about 5 GB billed) and copied into the artifact by scoring; without it the planner ignores live positions |
| Workspace | `PLANNER_WORKSPACE_ROOT` (default `/opt/airflow/planner-work`), on disk rather than tmpfs, with about 5 GB free. Training clears its folder after every run; scoring keeps only the current bundle. |
| Command | `PLANNER_COMMAND` (image default `/opt/airflow/planner-venv/bin/ztm-planner`). Global flags go before the subcommand, e.g. `ztm-planner --memory-limit 1000MB`. `PLANNER_TIMEOUT_SECONDS` defaults to 4 hours. Progress and errors stream into the task log. |
| BigQuery | Training about 16 GB billed per week; scoring about 0.5 GB per night. Each query is capped at 20 GB. |
| Memory | Training peaks near 3 GB, scoring below 2 GB. Both use CPU cores minus two at lowered priority. |

`build_footpaths` downloads the latest GTFS ZIP and [Geofabrik's Mazowieckie PBF](https://download.geofabrik.de/europe/poland/mazowieckie-latest.osm.pbf); allow outbound HTTPS to Geofabrik. The URL is fixed in `planner_pipeline.py`. A failed build keeps the previous GCS file in use and may leave files in `$PLANNER_WORKSPACE_ROOT/footpaths/`. With no file at all, scoring logs a warning and estimates every walk; an error downloading an existing file fails scoring instead. To refresh only walks, rerun `build_footpaths`, then `publish_planner`.

A failed promotion gate fails `train_model`, logs the held-out errors and keeps the previous model; `training_complete` then fails too, even if footpaths succeed. To roll back, point `current.json` at an earlier version (`{"version": "..."}`) and rerun `dag_planner_score`. A failed scoring run leaves the previous artifact, which still covers the next six days.

The frontend caches up to four service-day networks per process by artifact `build_id`. Each network caches 128 raw searches and coalesces identical requests across up to 16 in-flight keys. Artifact replacement and live-feed updates create separate networks, preventing stale route reuse. Cards are rebuilt from the current request's artifact snapshot.

Warmup pins today and the next two covered dates; a fourth slot rotates between other dates loaded on demand. Startup, publication and Warsaw date rollover refresh the pins. Builds run sequentially from one read-only snapshot, including native metadata and today's live view when available. Later feed updates still need the normal live refresh.

A frontend thread checks file metadata every 30 s. Idle checks do not query DuckDB or fetch live data. Failures are logged and retried on the next check; on-demand searches remain available. The fourth slot uses another day's network memory only when filled. No Airflow change, endpoint, shared token or additional warehouse query is needed.

The frontend image builds the required [Rust routing extension](../routing/README.md) with Rust 1.98.0 in its builder stage; compilation or import failures stop the build/startup. The runtime contains installed wheels, including frontend assets, but no compiler or Python routing fallback. Rebuild the image when `routing/` sources change.

Keep the **same Coolify frontend application** and one frontend container. Use repository-root build context (`/`) and `/frontend/Dockerfile`, not `frontend/` as the build context. Ports, mounts and environment remain unchanged; routing and warmup run in-process.

Use the image's default command. If Coolify overrides it, set:

```sh
waitress-serve --host=0.0.0.0 --port=5000 --threads=4 --call ztm_frontend.app:create_serving_app
```

The Rust search detaches the GIL and uses owned native memory, so independent requests can run routing in parallel across the existing four Waitress threads. Networks are immutable; permission caches are synchronized across a search's windows, and each mutable window rejects simultaneous use. Before adding threads or processes, measure concurrent search peaks, duplicated network-cache memory, and cold/live-refresh peaks.

In-process concurrency caps (`ZTM_MAX_CONCURRENT_HEAVY=3`, `ZTM_MAX_CONCURRENT_PER_IP=2`, `ZTM_CONCURRENCY_RETRY_AFTER=5`) keep one Waitress thread free for `/health`, static assets, and immediate `429`/`503` rejections. Proxy headers are ignored by default so direct callers cannot spoof client IPs: set `ZTM_TRUST_CF_HEADER=true` when the frontend is reachable only through Cloudflare, or `ZTM_TRUSTED_PROXY_HOPS` (`1` behind Traefik, `2` behind Cloudflare + Traefik) to extract the client IP from `X-Forwarded-For`. See [Concurrency caps](../frontend/README.md#concurrency-caps).

## Local address lookup

Set `ZTM_GEOCODING_DB` to a schema-version-1 SQLite file under the container's serving mount, for example `/serving/geocoding/addresses.sqlite`. Address lookup is local-only.

Mount the **directory**, read-only for the frontend. A single-file bind mount can retain an old inode after atomic replacement. UID `10001` needs file read access and directory traversal access. The frontend does not create or modify the database.

Build the database locally with the [manual CLI](../planner/README.md#optional-offline-geocoding). Refresh when needed, independently of nightly scoring.

1. Stage the file, for example `scp /path/to/addresses.sqlite deploy@host:addresses.sqlite.upload`. Compare local and remote `sha256sum` values.
2. Set `SERVING_HOST_DIR` to the host directory backing the container's serving mount. Keep a rollback copy, then publish by same-directory rename:

   ```sh
   # Run on the VPS only when deploying; replace the example host path.
   SERVING_HOST_DIR=/actual/host/serving
   sudo -n install -d -m 0755 "$SERVING_HOST_DIR/geocoding"
   sudo -n install -m 0644 "$HOME/addresses.sqlite.upload" "$SERVING_HOST_DIR/geocoding/.addresses.sqlite.new"
   sudo -n mv "$SERVING_HOST_DIR/geocoding/.addresses.sqlite.new" "$SERVING_HOST_DIR/geocoding/addresses.sqlite"
   ```

   Never copy or rebuild directly over the active file.
3. On first deployment, set `ZTM_GEOCODING_DB` and redeploy. Check address suggestions, map-point labels, stop searches and coordinate-endpoint journeys. Later atomic replacements need no restart: active readers finish on the old file.

The reader requires schema version `1` and complete metadata. Invalid data leaves stop search and coordinate selection available. To disable address lookup, unset `ZTM_GEOCODING_DB` and restart. Retain OpenStreetMap attribution and meet ODbL requirements when distributing the database.

## Monitoring and retention

Set `AIRFLOW_FAILURE_WEBHOOK_URL` for failure callbacks. Inspect task logs, matcher metrics, export validation reports, disk capacity, and poller heartbeat freshness. Exported poller status is a snapshot, not live monitoring. Enable `LOG_BIGQUERY_DBT_JOB_COSTS` for nightly query-cost summaries; attribution is best-effort, not billing enforcement.

### Frontend `/health` and off-VPS uptime check

`GET /health` is a lightweight, read-only serving check that opens `ZTM_DUCKDB_PATH`, reads `export_metadata.exported_at`, and verifies the archive export is within the configured freshness threshold. Every response sets `Cache-Control: no-store`. It is archive-only: a missing or stale live poller heartbeat never degrades `/health` (live feed health stays on `/status` and `poller_health`).

| Status | Body | Meaning |
| --- | --- | --- |
| `200` | `{"status":"ok","exported_at":"YYYY-MM-DDTHH:MM:SSZ"}` | Serving DuckDB opened cleanly and `exported_at` is within threshold. |
| `503` | `{"status":"unhealthy","reason":"database_unavailable"}` | Serving DuckDB could not be opened or `export_metadata` could not be read. |
| `503` | `{"status":"unhealthy","reason":"missing_export_metadata"}` | `export_metadata` has no row or an empty `exported_at`. |
| `503` | `{"status":"unhealthy","reason":"invalid_export_metadata"}` | `exported_at` could not be parsed as an ISO-8601 timestamp. |
| `503` | `{"status":"unhealthy","reason":"stale_export"}` | `exported_at` is older than `ZTM_HEALTH_MAX_STALE_HOURS`. |

Set `ZTM_HEALTH_MAX_STALE_HOURS` (default `48`, positive finite number) on the frontend container to tune the freshness window. The 48-hour default absorbs late nightly runs or historical serving refreshes without false downtime alerts.

Airflow and poller webhooks run on the VPS or inside pipeline jobs, so a full VPS, reverse proxy, or Waitress outage will not trigger them. Deploy the off-VPS Cloudflare Worker template in [ops/uptime-worker/](../ops/uptime-worker/README.md) with a 5-minute Cron Trigger pointed at the public `/health` URL and `WEBHOOK_URL` set as a Worker secret to alert on timeouts, transport failures, or non-200 responses.

Transient matcher tables and intermediate markers default to three-day retention; published markers last 30 days. Stable matcher-input partitions are not transient. Once diagnostics expire, recovery starts from raw inputs and the pinned snapshot.

Successful exports clean temporary GCS objects and inactive local generations after the retention interval, three days by default. Never apply a short lifecycle rule to the entire serving staging prefix: `partition_cache` retains active historical data. Remove failed local build files only after confirming no export is running; do not remove the active catalog or referenced generations.
