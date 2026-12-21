# Planner

Travel-time models and the nightly artifact for planning journeys in the coming week. Bus and tram trips carry predicted ride times, usual and late delays, and when to be at each stop. Metro and SKM use their timetable; footpaths connect nearby stop posts for journeys with changes.

`ztm-planner train` turns a rolling window of observed segments into a model bundle. `ztm-planner score` turns the current timetable and that bundle into `planner.duckdb` ([contract](../contracts/planner_artifact_v1.json)). `ztm-planner footpaths` builds walking distances from an OSM extract and GTFS stops. These commands read and write local files only. The [Airflow DAGs](../airflow/dags/dag_planner.py) handle BigQuery, GCS, weather and OSM downloads, and publication for these pipeline jobs. The optional `ztm-planner geocoding` command below is separate: it runs only when invoked manually.

## Model

A segment is the ride between two consecutive scheduled stops of one trip. Any A→B ride on a trip is a sum of segments, so one model covers every stop pair. Lines share a segment's statistics; the stop posts give direction.

| Part | What it does |
| --- | --- |
| Lookup | Mean segment time by mode × day type × hour × scheduled length, then residual adjustments per stop-group pair, segment, segment × day type × hour, segment × day of week × hour, segment × day type × half-hour, and segment × line × day type × hour band, each shrunk toward its parent by 20 pseudo-observations. A new stop post inherits its stop group's behaviour. |
| LightGBM | Learns the lookup's residual from lookup levels (out of fold by week), schedule, distance, time, calendar, line, position, request stops, the last 7 days' shift against the long-run mean, and hourly/3-hour precipitation. Precipitation is monotone: rain never makes a ride faster. |
| Ride ranges | 10th and 90th percentiles of actual/predicted A→B rides per mode × hour × predicted length, from the held-out week; the time band (night, weekday peak, other) where an hour has fewer than 150 pairs. |
| Stop tables | Computed in BigQuery: median and 90th-percentile delay per line × direction × stop × day type × hour, falling back to coarser slots. The "be at the stop" margin is the quantile that kept at most 1% of vehicles more than 30 s early on the held-out week, chosen per mode × time band, and is never later than the timetable. |

Day types are weekday, Saturday, and Sunday or holiday, with holidays as in `dim_date`. Hours count from service-date midnight, so night trips have hours above 23.

Missing features, including unseen lines and unavailable numerical or weather values, reach LightGBM as `NaN`, not zero.

## Training and scoring

Training holds out the window's last 7 days. On them it early-stops LightGBM, calibrates ride ranges and measures errors, then refits everything on the full window. The DAG promotes a bundle only if, on that week, the model beats the lookup and the lookup beats the timetable on held-out A→B rides.

Scoring expands the latest GTFS snapshot for 7 days, plus yesterday's service date from the previous snapshot for night trips after midnight. It predicts bus and tram segments one service date at a time; recent conditions are the 7 days up to the last published day. Metro runs are expanded at the headways in `frequencies.txt`; metro and SKM ride times and boarding deadlines follow the timetable, with a fixed 60 s late-arrival margin for SKM and none for metro. Each trip keeps its duty (GTFS `block_id`), its brigade as the GPS feed reports it and its shape; stops keep their coordinates and distance along the shape, for live positions. Shape ids are only unique within a snapshot: yesterday's trips use an identical shape of today's snapshot or a `p:`-prefixed copy. The artifact is written atomically, readable by other users.

GTFS pickup-only stops (`drop_off_type = 1`) stay in every mode's timetable and artifact: passengers may board or ride through, but must not alight there. The non-null `planner_stop` column `can_alight` is false at these stops and true otherwise. Boarding is controlled separately by `leave_by_offset_s`; stops with both pickup and drop-off forbidden are skipped. Types 2 and 3 remain supported under the current coordination/request-stop policy.

On 10 weeks to 2 Oct 2026, the held-out mean absolute segment error was 27.3 s for the timetable, 18.2 s for the lookup and 17.6 s for LightGBM. A→B rides were off by 84 s on average.

## Journeys and walks

These rules define the times the frontend's [journey router](../frontend/README.md#planner) works with.

Each trip has one expected time per stop, `expected_sod`, whichever stop the passenger boards at. Every boardable stop implies a trip start: its timetable time plus usual delay (at least `board_by`), less the predicted cumulative ride to it. A stop's expected time is the mean start implied by the boardable stops up to it, plus its cumulative ride, and never earlier than the stop before. Averaging smooths noisy single stop tables yet follows delay that builds up along the route. On 4 Oct 2026 (held out), it was off by 76 s at bus stops and 55 s at tram stops, against 82 s and 57 s for the stop's own usual delay. Anchoring at each boarding stop instead gave a trip different times depending on where it was boarded.

The conservative arrival does depend on the boarding stop: on the same day it missed 2–3% of arrivals at every ride length, with less margin than a fixed bound per vehicle and stop. Let `duration` be the non-negative difference between predicted cumulative ride times at alighting and boarding, and `board_by` the boarding timetable time plus its non-positive boarding margin.

| Timing | Calculation |
| --- | --- |
| Expected departure | The boarding stop's expected time, clamped to at least `board_by`. |
| Expected arrival | The alighting stop's expected time, clamped to at least expected departure. |
| Conservative arrival | Boarding timetable time + late delay, clamped to at least `board_by` and expected departure, plus a monotone calibrated upper ride-duration envelope; rounded up to a whole second and at least expected arrival. |

The envelope uses calibrated upper ride ratios floored at 1, with 1.1 for missing cells or duration gaps. It retains earlier upper bounds across downward ratio boundaries, so riding farther never improves the conservative bound. Metro and SKM keep timetable ride durations, without a learned envelope; SKM retains its fixed 60 s late margin.

Every change requires `conservative arrival + walk <= next board_by`. A change at the same post has zero walk. Walks may precede or follow rides, but cannot chain without an intervening ride. Per-ride bounds do **not** imply 90% end-to-end reliability.

Weekly footpaths use walkable OSM paths from Geofabrik's Mazowieckie extract, with distances up to 700 m. Nightly scoring puts distances and walking times in `planner_footpath`. If either post is not covered, it estimates distance as straight line × 1.3; if both are covered but no OSM path is in range, it does not invent a connection. Without the weekly file, all walks are estimated. Walking time uses 1.2 m/s, at least 30 s, plus 60 s when either end is a metro or rail platform. Underground interchanges that OSM routes over the street get a fixed time and no distance instead: the Świętokrzyska M1–M2 change takes 3 min (`INTERCHANGES` in `settings.py`). See [operations](../docs/operations.md#trip-planner) for publication and failure handling.

## Live calibration

The frontend adjusts trips running now to live vehicle positions ([live.py](../frontend/ztm_frontend/live.py)). How far it may move times comes from a weekly calibration on the last published week, computed in BigQuery by the training DAG ([queries](../airflow/dags/planner_queries.py)) and copied into the artifact by scoring:

| Table | Rows | Meaning |
| --- | --- | --- |
| `planner_live_persistence` | mode x minutes ahead (5, 10, 20, 30, 45, 60, 90) x band of current delay beyond usual (from `excess_s`: any, -2, 2, 5, 10 min) | `alpha`: the share of that delay still there that far down the route; `low_s` / `mid_s` / `high_s`: 1st / 50th / 90th percentile of the error left over, in that band (pooled over bands where it has fewer than 1,000 pairs). |
| `planner_live_turnaround` | mode | 1st / 50th / 90th percentile of seconds from reaching a terminus to the next departure when the planned break is used up. |

Usual delays are the stop tables' medians, fitted on the weeks before, as in the artifact. A very late vehicle is less predictable: 30 min ahead, a bus's 1st percentile was -257 s when on its usual time and -423 s when more than 10 min late. The 1st percentile keeps live boarding times as safe as the stop tables' (`STOP_MISS_TARGET`); the 90th matches the late delay. On 29 Sep–5 Oct 2026 a bus kept 101–105% of its excess delay up to 90 min ahead, a tram 81–97%; once its break was used up, a bus left a median 188 s after reaching the terminus. Without a calibration the tables are empty and the frontend makes no live adjustments.

## Optional offline geocoding

`ztm-planner geocoding` builds an address/road SQLite artifact from a local OSM extract ([contract](../contracts/geocoding_artifact_v1.json)). Download the extract separately, for example from [Geofabrik](https://download.geofabrik.de/europe/poland/mazowieckie.html). Builds and refreshes are manual, not Airflow or image-build steps. From `planner/`:

```sh
uv run ztm-planner --workdir /path/to/workdir geocoding \
  --osm-pbf /path/to/mazowieckie.osm.pbf \
  --output /path/to/artifacts/addresses.sqlite
```

The command prints record counts, output size and elapsed time as JSON. It also accepts OSM XML. `--bbox WEST SOUTH EAST NORTH` defaults to `20.3 51.8 21.8 52.7` in WGS84 longitude/latitude; values must be finite and ordered, without antimeridian wrapping. `--workdir` is required but unused; temporary files live beside `--output`. `--nice` applies, but DuckDB memory limits do not constrain pyosmium's node-location cache. The extract must include referenced nodes; allow RAM for that cache and disk for both database versions.

| Content | Behavior and limitations |
| --- | --- |
| Addresses | Addressed nodes and closed building ways. Original street, number and city tags are retained; missing tags stay blank. Building centroids are planar approximations and may fall outside concave footprints. |
| Roads | Named highway polylines intersecting the bbox, including segments crossing it from outside. Full `[[lon,lat],...]` geometry is retained. Length-weighted midpoints may lie outside the bbox. |
| Invalid geometry | Missing nodes invalidate the whole way. Invalid coordinates and open/degenerate building rings are skipped and counted; full polygon topology is not checked. |
| Indexes | FTS5 `unicode61`, prefixes 2/3/4, and RTree. Search folds case and accents, including `ł`; display tags are unchanged. |
| Not supported | Relations/multipolygons, inferred cities, interpolation or node/building deduplication. |

Metadata includes schema version `1`, completion status, bbox, source path, counts, attribution and UTC build time—not the extract's snapshot date. The frontend requires this version and complete metadata.

The builder validates SQLite/FTS/RTree integrity and rejects empty artifacts before publishing. It fsyncs a unique sibling temporary file, sets mode `0644`, then atomically replaces `--output`. Failure before replacement leaves the old file untouched. The output directory must be writable during builds and traversable by the frontend UID. Existing readers finish on the old file; [deployment](../docs/operations.md#local-address-lookup) is a separate step.

OpenStreetMap data uses [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Display **© OpenStreetMap contributors** with the [copyright link](https://www.openstreetmap.org/copyright). Database redistribution must meet ODbL attribution and share-alike requirements.

## Resources

DuckDB works in an on-disk database capped at 1.5 GB and spills to `--workdir`, which must be on disk: on tmpfs the spill counts as memory. LightGBM trains on a sample of about 3.5M segments and predicts one day at a time. Measured on 43M segments with 4 threads, training peaked at 2.9 GB (maximum RSS) and completed in 139 s inside the Airflow image under a 4 GB limit. Scoring 7 days peaked at 1.8 GB and took 71 s on 2 threads. Threads default to CPU cores minus two, and the process lowers its priority (`--nice`).

## Checks

```sh
uv sync --locked
uv run ruff check .
uv run ty check
uv run pytest
```

Tests build a small synthetic network with a known peak slowdown, train on it, score a week, and check the artifact against the contract. They also cover metro frequencies, timetable-only rail, OSM walking distances and estimated walks. `uv run pytest tests/test_geocoding.py` checks offline geocoding with tiny OSM XML fixtures, including schema/search/geometry, bbox filtering, CLI dispatch and failure-safe replacement.
