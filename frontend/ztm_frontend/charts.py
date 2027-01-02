from __future__ import annotations

from datetime import date, timedelta
from typing import Any

ON_TIME_EARLY_SECONDS = -60
ON_TIME_LATE_SECONDS = 180
SERVICE_DAY_START_HOUR = 3
LEGACY_SERVICE_DAY_START_HOUR = 4
SERVICE_DAY_HOURS = tuple(range(SERVICE_DAY_START_HOUR, 30))
OVERNIGHT_SERVICE_HOURS = frozenset(range(24, 30))
HISTOGRAM_BUCKET_COUNT = 12
HISTOGRAM_MAX_HEIGHT = 38
HISTOGRAM_MINI_MAX_HEIGHT = 20
EARLY_BUCKET_COUNT = 2
LATE_BUCKET_START = 8
HISTOGRAM_BUCKET_LABELS = (
    "early_over_5m",
    "early_2_to_5m",
    "early_1_to_2m",
    "on_time_early_30_60s",
    "on_time_early_0_30s",
    "on_time_late_0_30s",
    "on_time_late_30_60s",
    "on_time_late_1_to_3m",
    "late_3_to_5m",
    "late_5_to_10m",
    "late_10_to_20m",
    "late_over_20m",
)
TRIP_TRACE_BASELINE = 16
TRIP_TRACE_LATE_SCALE_SECONDS = 18
TRIP_TRACE_EARLY_SCALE_SECONDS = 24
TRIP_TRACE_LATE_MAX_PX = 20
TRIP_TRACE_EARLY_MAX_PX = 7
TIMELINE_MIN_GAP_PERCENT = 0.55
MAX_TREND_LABELS = 6
MAX_RELIABILITY_OUTCOMES = 160


def attach_shape(row: dict[str, Any]) -> None:
    """Attach the derived delay distribution shape to a summary row in place."""
    row["shape"] = delay_shape(
        row.get("median_delay_seconds"),
        row.get("on_time_rate"),
        row.get("delay_histogram"),
        row.get("p90_delay_seconds"),
    )


def delay_shape(
    median_delay_seconds: float | None,
    _on_time_rate: float | None,
    delay_histogram: list[dict[str, Any]] | None = None,
    p90_delay_seconds: float | None = None,
) -> dict[str, Any]:
    """Build histogram bucket heights and median/p90 marker positions."""
    median = round(median_delay_seconds or 0)
    p90 = round(p90_delay_seconds if p90_delay_seconds is not None else median)
    return {
        "buckets": _histogram_buckets(delay_histogram or []),
        "median_x": _delay_axis_x(median),
        "p90_x": _delay_axis_x(p90),
    }


def hour_bars_from_rows(rows: list[dict[str, Any]], *, pending_overnight: bool = False) -> list[dict[str, Any]]:
    """Shape per-hour median delay rows into service-day ordered bars (03:00 through 05:59 next day)."""
    delays_by_service_hour: dict[int, Any] = {}
    for row in rows:
        if not row.get("has_min_sample"):
            continue
        service_hour = _row_service_hour(row)
        if service_hour is not None:
            delays_by_service_hour[service_hour] = row.get("median_delay_seconds")
    bars = []
    for service_hour in SERVICE_DAY_HOURS:
        hour = service_hour % 24
        overnight = service_hour in OVERNIGHT_SERVICE_HOURS
        delay = delays_by_service_hour.get(service_hour)
        if delay is None:
            bars.append(
                {
                    "hour": hour,
                    "service_hour": service_hour,
                    "overnight": overnight,
                    "delay": None,
                    "height": 0,
                    "tone": "empty",
                    "pending": pending_overnight and overnight,
                }
            )
            continue
        rounded = round(delay)
        bars.append(
            {
                "hour": hour,
                "service_hour": service_hour,
                "overnight": overnight,
                "delay": rounded,
                "height": _bar_height(rounded),
                "tone": _delay_tone(rounded),
                "pending": False,
            }
        )
    return bars


def _row_service_hour(row: dict[str, Any]) -> int | None:
    """Resolve service-day hour (3..29) across current (03-based) and unbackfilled legacy (04-based) partitions."""
    local_hour = row.get("local_hour")
    if local_hour is None:
        return None
    hour = int(local_hour)
    index = row.get("service_hour_index")
    if index is not None:
        idx = int(index)
        if (idx + SERVICE_DAY_START_HOUR) % 24 == hour:
            return idx + SERVICE_DAY_START_HOUR
        if (idx + LEGACY_SERVICE_DAY_START_HOUR) % 24 == hour:
            return idx + LEGACY_SERVICE_DAY_START_HOUR
    return hour if hour >= SERVICE_DAY_START_HOUR else hour + 24


def week_bars_from_rows(rows: list[dict[str, Any]], selected_date: str) -> list[dict[str, Any]]:
    """Shape daily median rows into the Monday-Sunday bar strip around ``selected_date``."""
    selected_day = date.fromisoformat(selected_date)
    week_start = selected_day - timedelta(days=selected_day.weekday())
    delays_by_date = {str(row["service_date"]): row.get("median_delay_seconds") for row in rows}
    bars = []
    for day_offset in range(7):
        service_day = week_start + timedelta(days=day_offset)
        service_date = service_day.isoformat()
        delay = delays_by_date.get(service_date)
        height = 0 if delay is None else max(4, min(38, round(abs(float(delay)) * 0.35)))
        bars.append(
            {
                "service_date": service_date,
                "label": service_day.strftime("%a")[:1],
                "delay": delay,
                "height": height,
                "selected": service_date == selected_date,
            }
        )
    return bars


def trend_bars(rows: list[dict[str, Any]], label_format: str) -> list[dict[str, Any]]:
    """Shape daily window rows into scaled trend bars with sparse axis labels."""
    bars = []
    scale = max((abs(float(row["delay"])) for row in rows if row.get("delay") is not None), default=1) or 1
    for index, row in enumerate(rows):
        bucket_date = row["bucket_date"]
        delay = row.get("delay")
        bars.append(
            {
                "service_date": str(bucket_date),
                "label": bucket_date.strftime(label_format)
                if index in {0, len(rows) - 1}
                or (index % max(3, len(rows) // MAX_TREND_LABELS) == 0 and index < len(rows) - 3)
                else "",
                "delay": delay,
                "height": 0 if delay is None else max(1, round(abs(float(delay)) / scale * 45)),
                "tone": "missing" if delay is None else ("early" if delay < 0 else "late" if delay > 0 else "zero"),
                "daily": True,
                "scale": scale,
                "selected": index == len(rows) - 1,
            }
        )
    return bars


def comparison_label(window_type: str) -> str:
    """Return the caption for the comparison bar widget."""
    return {
        "day": "This week · mean",
        "weekdays": "median by day",
        "weekend": "median by day",
        "month": "median by day",
    }[window_type]


def timeline_from_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Shape and de-overlap timeline delay points across the service day."""
    points = []
    for row in rows:
        if row.get("delay_seconds") is None:
            continue
        delay = round(float(row["delay_seconds"]))
        points.append(
            {
                "x": _clamp(float(row.get("x") or 0), 0, 100),
                "delay": delay,
                "height": max(2, min(30, round(abs(delay) / 8))),
                "tone": _delay_tone(delay),
            }
        )
    return _spread_timeline_points(points)


def period_reliability(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate daily line reliability strips by direction and headsign."""
    grouped: dict[tuple[Any, Any], dict[str, Any]] = {}
    for row in rows:
        key = (row.get("direction_id"), row.get("trip_headsign"))
        aggregate = grouped.setdefault(
            key,
            {
                "trip_headsign": row.get("trip_headsign"),
                "clean_count": 0,
                "partial_count": 0,
                "broken_count": 0,
                "outcomes": [],
            },
        )
        for outcome in ("clean", "partial", "broken"):
            aggregate[f"{outcome}_count"] += row.get(f"{outcome}_count") or 0
        if len(aggregate["outcomes"]) < MAX_RELIABILITY_OUTCOMES:
            aggregate["outcomes"].extend(
                (row.get("outcomes") or [])[: MAX_RELIABILITY_OUTCOMES - len(aggregate["outcomes"])]
            )
    aggregates = sorted(
        grouped.values(),
        key=lambda row: -(row["clean_count"] + row["partial_count"] + row["broken_count"]),
    )
    return _reliability_strip_from_rows(aggregates)


def on_time_segments(
    on_time_rate: float,
    early_count: int | None = None,
    on_time_count: int | None = None,
    late_count: int | None = None,
) -> dict[str, float]:
    """Compute early/on-time/late bar proportions from counts or fallback rate."""
    if early_count is not None and on_time_count is not None and late_count is not None:
        total = early_count + on_time_count + late_count
        if total > 0:
            return {"early": early_count / total, "on_time": on_time_count / total, "late": late_count / total}
    return {"early": 0, "on_time": on_time_rate, "late": 0}


def trip_trace(delays: list[int]) -> list[dict[str, Any]]:
    """Convert a sequence of stop delays into sparkline dot and stem coordinates."""
    points = []
    for delay in delays:
        tone = _delay_tone(delay)
        offset = (
            min(TRIP_TRACE_LATE_MAX_PX, round(delay / TRIP_TRACE_LATE_SCALE_SECONDS))
            if delay >= 0
            else -min(TRIP_TRACE_EARLY_MAX_PX, round(abs(delay) / TRIP_TRACE_EARLY_SCALE_SECONDS))
        )
        points.append(
            {
                "delay": delay,
                "tone": tone,
                "dot_top": TRIP_TRACE_BASELINE - offset - 2,
                "stem_top": TRIP_TRACE_BASELINE - offset if offset >= 0 else TRIP_TRACE_BASELINE,
                "stem_height": abs(offset),
                "has_stem": offset != 0,
            }
        )
    return points


def _histogram_buckets(delay_histogram: list[dict[str, Any]]) -> list[dict[str, Any]]:
    counts_by_label = {str(bucket.get("bucket_label") or ""): int(bucket.get("n") or 0) for bucket in delay_histogram}
    visual_counts = [counts_by_label.get(label, 0) for label in HISTOGRAM_BUCKET_LABELS]
    max_count = max(visual_counts, default=0)
    if max_count <= 0:
        return [{"height": 3, "mini_height": 2, "tone": _bucket_tone(index)} for index in range(HISTOGRAM_BUCKET_COUNT)]
    buckets = []
    for index, count in enumerate(visual_counts):
        height = max(3, round(count / max_count * HISTOGRAM_MAX_HEIGHT)) if count else 3
        buckets.append(
            {
                "height": height,
                "mini_height": max(2, round(height / HISTOGRAM_MAX_HEIGHT * HISTOGRAM_MINI_MAX_HEIGHT)),
                "tone": _bucket_tone(index),
            }
        )
    return buckets


def _delay_axis_x(delay_seconds: float) -> float:
    return _clamp((delay_seconds + 60) / 360 * 100, 2, 98)


def _spread_timeline_points(points: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if len(points) <= 1:
        return points
    gap = min(TIMELINE_MIN_GAP_PERCENT, 100 / max(1, len(points) - 1))
    packed = [{**point} for point in points]
    for index in range(1, len(packed)):
        packed[index]["x"] = max(float(packed[index]["x"]), float(packed[index - 1]["x"]) + gap)
    overflow = float(packed[-1]["x"]) - 100
    if overflow > 0:
        for point in packed:
            point["x"] = float(point["x"]) - overflow
    for index in range(len(packed) - 2, -1, -1):
        packed[index]["x"] = min(float(packed[index]["x"]), float(packed[index + 1]["x"]) - gap)
    underflow = -float(packed[0]["x"])
    if underflow > 0:
        for point in packed:
            point["x"] = float(point["x"]) + underflow
    for point in packed:
        point["x"] = _clamp(float(point["x"]), 0, 100)
    return packed


def _reliability_strip_from_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {
            "direction": row.get("trip_headsign"),
            "counts": {
                "clean": row.get("clean_count") or 0,
                "partial": row.get("partial_count") or 0,
                "broken": row.get("broken_count") or 0,
            },
            "outcomes": row.get("outcomes") or [],
        }
        for row in rows
    ]


def _bar_height(delay: float) -> int:
    return max(3, min(46, round(abs(delay) * 0.25)))


def _bucket_tone(index: int) -> str:
    if index < EARLY_BUCKET_COUNT:
        return "early"
    if index >= LATE_BUCKET_START:
        return "late"
    return "ontime"


def _delay_tone(delay: float) -> str:
    if delay <= ON_TIME_EARLY_SECONDS:
        return "early"
    if delay >= ON_TIME_LATE_SECONDS:
        return "late"
    return "ontime"


def _clamp(value: float, lower: float, upper: float) -> float:
    return max(lower, min(upper, value))
