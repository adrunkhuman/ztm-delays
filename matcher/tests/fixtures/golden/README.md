# Real-GPS Golden Regression Fixtures

Compact, real recorded Warsaw GPS Parquet slices (`raw-gps-v1`) and stripped GTFS ZIP subsets extracted from `gs://ztm-analytics-bucket` (source snapshot `2026-12-21T01:00:00Z_340b5d0cd1fa`, processing date `2026-12-22`). All tests run offline with `ReconstructionRun` and no cloud credentials.

## Curated Fixtures

| Fixture | Service Date | Line / Brigade / Mode | Target Edge Cases |
| --- | --- | --- | --- |
| `mid_shift_swap_bus_114` | `2026-12-22` | `114` / `7` / `bus` | Mid-shift vehicle swap within a continuous shift (`#274`), 10 s bus GPS jitter (`#256`) |
| `split_shift_tram_11` | `2026-12-22` | `11` / `12` / `tram` | Split-shift tram duty across `>= 2 h` garage break (`#270`), dense 10 s tram GPS (`#256`) |
| `circular_loop_bus_208` | `2026-12-22` | `208` / `5` / `bus` | Overlapping-terminal circular loop with `technical_prefix` (`#268`), split-shift (`#270`) |
| `loop_revisit_bus_502` | `2026-12-22` | `502` / `9` / `bus` | Scheduled origin terminal loop revisit at Metro Politechnika (`#259`), technical legs (`#267`) |
| `all_request_night_bus_n01` | `2026-12-21` | `N01` / `1` / `bus` | Cross-midnight all-request night trip (`#273`), technical-leg trim (`#267`), speed-spike tolerance (`#255`) |
| `tram_gps_gaps_tram_33` | `2026-12-22` | `33` / `13` / `tram` | Real tram duty with multi-minute GPS gaps (`#256`), mixed `complete`/`partial`/`uncertain` outcomes |

## Regenerating Goldens

After an intentional matcher change, regenerate every `expected.json` and review the unified diff before committing:

```bash
cd matcher && UPDATE_MATCHER_GOLDENS=1 uv run pytest tests/test_golden_real_gps.py
git diff matcher/tests/fixtures/golden/
```
