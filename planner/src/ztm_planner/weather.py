"""Hourly Warsaw weather from an Open-Meteo JSON response (archive or forecast) and derived features."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import duckdb

# Append new features at the end so legacy bundles without meta["features"] stay prefix-compatible.
WEATHER_FEATURES = ("precip", "precip_3h", "snow_24h", "temp", "wind", "freeze_risk", "hours_since_rain", "snow_depth")
HOURLY_FIELDS = ("precipitation", "snowfall", "snow_depth", "temperature_2m", "wind_speed_10m")


def load(con: duckdb.DuckDBPyConnection, response_json: Path, target: str = "weather") -> None:
    """Create ``target(wx_ts, <WEATHER_FEATURES>)``; times are Warsaw wall-clock, as requested from the API."""
    hourly = json.loads(response_json.read_text(encoding="utf-8"))["hourly"]
    missing = [f for f in ("time", *HOURLY_FIELDS) if f not in hourly]
    if missing:
        raise ValueError(f"weather response lacks hourly fields: {missing}")
    rows = list(zip(hourly["time"], *(hourly[f] for f in HOURLY_FIELDS), strict=True))
    con.execute(
        "create or replace temp table weather_raw "
        "(t varchar, precip double, snow double, snow_depth double, temp double, wind double)"
    )
    con.executemany("insert into weather_raw values (?, ?, ?, ?, ?, ?)", rows)
    con.execute(
        f"""
        create or replace table {target} as
        with w as (
            select strptime(t, '%Y-%m-%dT%H:%M') as wx_ts, precip, snow, snow_depth, temp, wind,
                row_number() over (order by t) as i
            from weather_raw
        ),
        rolled as (
            select *,
                case when precip is not null
                     then sum(precip) over (order by wx_ts rows between 2 preceding and current row) end as precip_3h,
                case when precip is not null
                     then sum(precip) over (order by wx_ts rows between 11 preceding and current row) end as precip_12h,
                case when snow is not null
                     then sum(snow) over (order by wx_ts rows between 23 preceding and current row) end as snow_24h,
                max(case when precip >= 0.1 then i end) over (order by wx_ts rows unbounded preceding) as last_rain
            from w
        )
        select wx_ts, precip, precip_3h, snow_24h, temp, wind,
            ((precip_12h > 0 or snow_depth > 0) and temp <= 1)::int::double as freeze_risk,
            case when precip is not null then least(coalesce(i - last_rain, 168), 168)::double end as hours_since_rain,
            snow_depth
        from rolled
        """
    )
