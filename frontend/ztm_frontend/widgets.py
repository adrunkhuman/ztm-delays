from __future__ import annotations

from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

from ztm_frontend.archive_sql import active_schedule_version_filter, schedule_day_filter
from ztm_frontend.charts import (
    attach_shape,
    comparison_label,
    delay_shape,
    hour_bars_from_rows,
    on_time_segments,
    period_reliability,
    timeline_from_rows,
    trend_bars,
    week_bars_from_rows,
)
from ztm_frontend.db import fetch_all
from ztm_frontend.windows import WindowScope, active_schedule_version_params, window_scope_params

if TYPE_CHECKING:
    from pathlib import Path


def overview_widgets(scope: WindowScope, mode_stats: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Assemble overview charts and segment strips for bus and tram."""
    widgets = {}
    for mode in ("bus", "tram"):
        row = mode_stats.get(mode, {})
        mode_scope = scope.with_mode(mode)
        widgets[mode] = {
            "shape": delay_shape(
                row.get("median_delay_seconds"),
                row.get("on_time_rate"),
                row.get("delay_histogram"),
                row.get("p90_delay_seconds"),
            ),
            "hours": hour_bars(mode_scope, "mode", mode),
            "comparison": comparison_bars(mode_scope, "mode", mode),
            "comparison_label": comparison_label(scope.window_type),
            "segments": on_time_segments(
                row.get("on_time_rate") or 0,
                row.get("early_count"),
                row.get("on_time_count"),
                row.get("late_count"),
            ),
        }
    return widgets


def line_widgets(
    scope: WindowScope,
    selected_line: str | None,
    summary: dict[str, Any] | None,
    courses: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble line-detail charts, worst events, and reliability strips."""
    if summary is None or selected_line is None:
        return {}
    for course in courses:
        for stop in course.get("stops", []):
            stop["direction"] = course["trip_headsign"]
    mode_scope = scope.with_mode(summary.get("mode"))
    return {
        "shape": delay_shape(
            summary.get("median_delay_seconds"),
            summary.get("on_time_rate"),
            summary.get("delay_histogram"),
            summary.get("p90_delay_seconds"),
        ),
        "hours": hour_bars(mode_scope, "line", selected_line),
        "comparison": comparison_bars(mode_scope, "line", selected_line),
        "comparison_label": comparison_label(scope.window_type),
        "daily": period_daily_bars(mode_scope, "line", selected_line),
        "timeline": timeline(mode_scope, "line", selected_line) if scope.window_type == "day" else [],
        "segments": on_time_segments(
            summary.get("on_time_rate") or 0,
            summary.get("early_count"),
            summary.get("on_time_count"),
            summary.get("late_count"),
        ),
        "worst": _line_worst_events(scope, selected_line, summary),
        "reliability": period_reliability(_line_reliability_rows(scope, selected_line, summary)),
    }


def stop_widgets(
    scope: WindowScope,
    stop_posts: list[dict[str, Any]],
    summary: dict[str, Any] | None,
    line_stats: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble stop-detail charts, worst events, and post/line sparklines."""
    if summary is None:
        return {"posts": [], "worst": [], "line_rows": []}
    mode_scope = scope.with_mode(scope.mode or "bus")
    posts = []
    for post in stop_posts:
        attach_shape(post)
        post["hours"] = hour_bars(mode_scope, "stop_post", post["stop_id"])
        posts.append(post)
    line_rows = []
    for row in line_stats:
        attach_shape(row)
        row["post_label"] = summary.get("display_name") or summary.get("stop_post_code") or ""
        line_rows.append(row)
    selected_stop_id = summary.get("stop_id")
    entity_type = "stop_post" if selected_stop_id is not None else "stop_group"
    entity_id = selected_stop_id or summary.get("stop_group_id")
    return {
        "posts": posts,
        "shape": delay_shape(
            summary.get("median_delay_seconds"),
            summary.get("on_time_rate"),
            summary.get("delay_histogram"),
            summary.get("p90_delay_seconds"),
        ),
        "hours": hour_bars(mode_scope, entity_type, entity_id),
        "comparison": comparison_bars(mode_scope, entity_type, entity_id),
        "comparison_label": comparison_label(mode_scope.window_type),
        "daily": period_daily_bars(mode_scope, entity_type, entity_id),
        "timeline": timeline(mode_scope, entity_type, entity_id) if mode_scope.window_type == "day" else [],
        "segments": on_time_segments(
            summary.get("on_time_rate") or 0,
            summary.get("early_count"),
            summary.get("on_time_count"),
            summary.get("late_count"),
        ),
        "worst": _stop_worst_events(mode_scope, entity_type, entity_id, summary),
        "line_rows": line_rows,
    }


def hour_bars(scope: WindowScope, entity_type: str, entity_id: str | None) -> list[dict[str, Any]]:
    """Fetch and shape per-hour median delay bars for an entity."""
    rows = fetch_all(
        scope.db_path,
        """
        select local_hour, service_hour_index, median_delay_seconds, has_min_sample
        from mart_hour_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and entity_type = ?
          and entity_id = ?
          and (? is null or mode = ?)
        order by service_hour_index
        """,
        [*scope.window_params, entity_type, entity_id, scope.mode, scope.mode],
    )
    return hour_bars_from_rows(rows, pending_overnight=scope.window_type == "day" and scope.is_latest_date)


def week_bars(
    db_path: Path, entity_type: str, entity_id: str | None, mode: str | None, selected_date: str | None
) -> list[dict[str, Any]]:
    """Fetch and shape calendar-week daily median bars around ``selected_date``."""
    if selected_date is None:
        return []
    selected_day = date.fromisoformat(selected_date)
    week_start = selected_day - timedelta(days=selected_day.weekday())
    week_end = week_start + timedelta(days=6)
    rows = fetch_all(
        db_path,
        """
        select cast(service_date as varchar) as service_date, median_delay_seconds
        from mart_entity_daily_summary
        where entity_type = ?
          and entity_id = ?
          and (? is null or mode = ?)
          and service_date between cast(? as date) and cast(? as date)
        order by service_date
        """,
        [entity_type, entity_id, mode, mode, week_start, week_end],
    )
    return week_bars_from_rows(rows, selected_date)


def comparison_bars(scope: WindowScope, entity_type: str, entity_id: str | None) -> list[dict[str, Any]]:
    """Fetch recent comparison bars (calendar week for day, last 12 window days otherwise)."""
    if scope.window_type == "day":
        return week_bars(scope.db_path, entity_type, entity_id, scope.mode, scope.selected_date)
    if scope.selected_date is None:
        return []
    rows = fetch_all(
        scope.db_path,
        """
        select service_date as bucket_date, median_delay_seconds as delay
        from mart_entity_window_daily_summary
        where entity_type = ?
          and entity_id = ?
          and (? is null or mode = ?)
          and window_type = ? and window_key = ? and source_end_date = cast(? as date)
        order by service_date desc
        limit 12
        """,
        [entity_type, entity_id, scope.mode, scope.mode, *scope.window_params],
    )
    rows.reverse()
    return trend_bars(rows, "%d %b")


def period_daily_bars(scope: WindowScope, entity_type: str, entity_id: str | None) -> list[dict[str, Any]]:
    """Fetch all daily trend bars within a grouped window."""
    if scope.window_type == "day":
        return []
    rows = fetch_all(
        scope.db_path,
        """
        select service_date as bucket_date, median_delay_seconds as delay
        from mart_entity_window_daily_summary
        where entity_type = ?
          and entity_id = ?
          and (? is null or mode = ?)
          and window_type = ? and window_key = ? and source_end_date = cast(? as date)
        order by service_date
        """,
        [entity_type, entity_id, scope.mode, scope.mode, *scope.window_params],
    )
    return trend_bars(rows, "%d %b")


def timeline(scope: WindowScope, entity_type: str, entity_id: str | None) -> list[dict[str, Any]]:
    """Fetch and shape intraday timeline delay points for an entity."""
    rows = fetch_all(
        scope.db_path,
        """
        select x_percent as x, delay_seconds
        from mart_entity_timeline_daily
        where service_date = ?
          and entity_type = ?
          and entity_id = ?
          and (? is null or mode = ?)
        order by point_rank
        """,
        [scope.selected_date, entity_type, entity_id, scope.mode, scope.mode],
    )
    return timeline_from_rows(rows)


def _line_worst_events(scope: WindowScope, line: str, summary: dict[str, Any]) -> list[dict[str, Any]]:
    scope_params = window_scope_params(summary, scope.selected_date)
    query = f"""
        select
            case when ? = 'day' then time_label else strftime(service_date, '%d %b') || ' · ' || time_label end as time,
            service_date, trip_id, vehicle_number,
            trip_headsign as direction,
            stop_name,
            stop_group_id,
            delay_seconds
        from mart_worst_delay_event
        where service_date between cast(? as date) and cast(? as date)
          {schedule_day_filter(scope.window_type)}
          {active_schedule_version_filter(scope.window_type, "mart_worst_delay_event.schedule_version_id")}
          and mode = ?
          and scope_type = 'line'
          and scope_id = ?
        order by delay_seconds desc, service_date desc, scheduled_arrival_time
        limit 6
        """  # noqa: S608 - filter fragments come from fixed allowlists
    return fetch_all(
        scope.db_path,
        query,
        [
            scope.window_type,
            *scope_params,
            *active_schedule_version_params(scope.window_type, scope.selected_date),
            summary.get("mode"),
            line,
        ],
    )


def _line_reliability_rows(scope: WindowScope, line: str, summary: dict[str, Any]) -> list[dict[str, Any]]:
    scope_params = window_scope_params(summary, scope.selected_date)
    query = f"""
        select service_date, direction_id, trip_headsign, clean_count, partial_count, broken_count, outcomes
        from mart_line_reliability_daily
        where service_date between cast(? as date) and cast(? as date)
          {schedule_day_filter(scope.window_type)}
          {active_schedule_version_filter(scope.window_type, "mart_line_reliability_daily.schedule_version_id")}
          and mode = ?
          and line = ?
        order by service_date, display_rank
        """  # noqa: S608 - filter fragments come from fixed allowlists
    rows = fetch_all(
        scope.db_path,
        query,
        [
            *scope_params,
            *active_schedule_version_params(scope.window_type, scope.selected_date),
            summary.get("mode"),
            line,
        ],
    )
    for row in rows:
        row["outcomes"] = [{**trip, "service_date": row["service_date"]} for trip in row.get("outcomes") or []]
    return rows


def _stop_worst_events(
    scope: WindowScope, entity_type: str, entity_id: str | None, summary: dict[str, Any]
) -> list[dict[str, Any]]:
    scope_params = window_scope_params(summary, scope.selected_date)
    query = f"""
        select
            case when ? = 'day' then time_label else strftime(service_date, '%d %b') || ' · ' || time_label end as time,
            line,
            mode,
            trip_headsign as headsign,
            service_date, trip_id, vehicle_number,
            delay_seconds
        from mart_worst_delay_event
        where service_date between cast(? as date) and cast(? as date)
          {schedule_day_filter(scope.window_type)}
          and mode = ?
          and scope_type = ?
          and scope_id = ?
        order by delay_seconds desc, service_date desc, scheduled_arrival_time
        limit 8
        """  # noqa: S608 - filter fragments come from fixed allowlists
    return fetch_all(
        scope.db_path,
        query,
        [scope.window_type, *scope_params, scope.mode, entity_type, entity_id],
    )
