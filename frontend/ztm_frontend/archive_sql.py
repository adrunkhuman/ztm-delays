from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ztm_frontend.charts import attach_shape, trip_trace
from ztm_frontend.db import fetch_all, fetch_one
from ztm_frontend.route_patterns import by_mode, stop_line_group_posts, stop_post_label
from ztm_frontend.windows import (
    LANDING_PAGE_SIZE,
    STOP_PICKER_PAGE_SIZE,
    WindowScope,
    active_schedule_version_params,
    page_result,
    trip_display_date,
    window_scope_params,
)

if TYPE_CHECKING:
    from pathlib import Path

_LINE_TRIP_ORDER_BY = {
    "departure": "service_date desc, scheduled_start_time, trip_id, vehicle_number",
    "delay": "end_delay_seconds desc, service_date desc, scheduled_start_time",
    "erratic": "erratic_score desc, service_date desc, scheduled_start_time",
}


def schedule_day_filter(window_type: str) -> str:
    """Return the SQL schedule-day-type filter fragment for grouped windows."""
    if window_type == "weekdays":
        return "and schedule_day_type in ('monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'weekday')"
    if window_type == "weekend":
        return "and schedule_day_type in ('saturday', 'sunday_holiday')"
    return ""


def active_schedule_version_filter(window_type: str, schedule_version_column: str) -> str:
    """Return the SQL active-schedule-version filter fragment for rolling windows."""
    if window_type not in {"weekdays", "weekend"}:
        return ""
    return f"""and exists (
        select 1
        from dim_schedule_version as active_version
        where active_version.schedule_version_id = {schedule_version_column}
          and cast(? as date) between active_version.valid_from_date
              and coalesce(active_version.valid_to_date, date '9999-12-31')
    )"""  # noqa: S608 - column name comes from internal callers


def export_metadata_row(db_path: Path) -> dict[str, Any]:
    """Fetch the serving export metadata row."""
    return (
        fetch_one(
            db_path,
            """
            select export_id, export_version, source_mode, exported_at, source_row_count, duckdb_file_size_bytes
            from export_metadata
            limit 1
            """,
        )
        or {}
    )


def mode_stats(scope: WindowScope) -> list[dict[str, Any]]:
    """Fetch mode-level summary rows for ``scope``."""
    return fetch_all(
        scope.db_path,
        """
        select *
        from mart_mode_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
        order by mode
        """,
        scope.window_params,
    )


def ranked_entities(
    scope: WindowScope,
    entity_type: str,
    metric: str,
    *,
    limit: int | None = None,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """Fetch ranked entity summary rows for ``entity_type`` and ``metric``."""
    summary_table = {
        "line": "mart_line_window_summary",
        "stop_group": "mart_stop_group_window_summary",
        "stop_post": "mart_stop_post_window_summary",
    }[entity_type]
    entity_column = {"line": "line", "stop_group": "stop_group_id", "stop_post": "stop_id"}[entity_type]
    limit_sql = "" if limit is None else "and rankings.rank > ? and rankings.rank <= ?"
    params: list[Any] = [
        entity_type,
        metric,
        *scope.window_params,
        *scope.window_params,
        scope.mode,
        scope.mode,
    ]
    if limit is not None:
        params.extend((offset, offset + limit))
    query = f"""
        select summaries.*, rankings.rank, rankings.n_entities, rankings.value as ranking_value
        from mart_entity_rankings as rankings
        inner join {summary_table} as summaries
            on rankings.entity_id = summaries.{entity_column}
            and rankings.mode = summaries.mode
            and rankings.window_type = summaries.window_type
            and rankings.window_key = summaries.window_key
            and summaries.universe_type = 'zone1_public'
        where rankings.entity_type = ?
          and rankings.metric = ?
          and rankings.window_type = ?
          and rankings.window_key = ?
          and rankings.source_end_date = cast(? as date)
          and summaries.window_type = ?
          and summaries.window_key = ?
          and summaries.source_end_date = cast(? as date)
          and (? is null or rankings.mode = ?)
        {limit_sql}
        order by rankings.mode, rankings.rank
        """  # noqa: S608 - identifiers come from fixed allowlists
    return fetch_all(scope.db_path, query, params)


def line_list(scope: WindowScope) -> list[dict[str, Any]]:
    """Fetch observed lines for the line picker."""
    return fetch_all(
        scope.db_path,
        """
        select line, mode, route_short_name, trip_count, arrival_count
        from mart_line_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and universe_type = 'all_observed'
        order by mode, try_cast(line as integer), line
        """,
        [*scope.window_params, scope.mode],
    )


def line_landing_summary(scope: WindowScope) -> dict[str, Any]:
    """Fetch mode headline counts for the line landing page."""
    return (
        fetch_one(
            scope.db_path,
            """
            select line_count, arrival_count, median_delay_seconds, on_time_rate
            from mart_mode_window_summary
            where window_type = ? and window_key = ? and source_end_date = cast(? as date) and mode = ?
            limit 1
            """,
            [*scope.window_params, scope.mode],
        )
        or {}
    )


def line_landing_rows(
    scope: WindowScope, selected_rank: str, page: int
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch one paginated slice of ranked lines with attached delay shapes."""
    metric = {"worst": "median_delay_seconds", "best": "on_time_rate", "erratic": "delay_spread_seconds"}[selected_rank]
    rows = ranked_entities(scope, "line", metric, limit=LANDING_PAGE_SIZE + 1, offset=(page - 1) * LANDING_PAGE_SIZE)
    rows, pagination = page_result(rows, page)
    for row in rows:
        attach_shape(row)
    return rows, pagination


def line_summary(scope: WindowScope, line: str) -> dict[str, Any] | None:
    """Fetch the window summary row for one line."""
    return fetch_one(
        scope.db_path,
        """
        select *
        from mart_line_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and line = ? and universe_type = 'all_observed'
        limit 1
        """,
        [*scope.window_params, scope.mode, line],
    )


def line_courses(scope: WindowScope, line: str) -> list[dict[str, Any]]:
    """Fetch route courses for one line."""
    return fetch_all(
        scope.db_path,
        """
        select direction_id, trip_headsign, route_pattern_id, pattern_status,
            origin_stop_name, destination_stop_name, stop_call_count, trip_count
        from mart_line_course_window
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and line = ?
        order by course_rank
        """,
        [*scope.window_params, scope.mode, line],
    )


def line_course_stops(scope: WindowScope, line: str) -> list[dict[str, Any]]:
    """Fetch ordered stop statistics across route courses for one line."""
    return fetch_all(
        scope.db_path,
        """
        select *
        from mart_line_course_stop_window
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and line = ?
        order by direction_id, trip_headsign, route_pattern_id, call_position
        """,
        [*scope.window_params, scope.mode, line],
    )


def stop_picker_rows(
    db_path: Path, mode: str, search: str, picker_page: int
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch a paginated stop-group picker list filtered by mode and search substring."""
    search_pattern = f"%{search.strip().lower()}%"
    rows = fetch_all(
        db_path,
        """
        select stop_group_id, stop_group_name, modes_served
        from dim_stop_group_current
        where list_contains(str_split(modes_served, ', '), ?)
          and (? = '%%' or lower(stop_group_name) like ?)
        order by stop_group_name, stop_group_id
        limit ? offset ?
        """,
        [mode, search_pattern, search_pattern, STOP_PICKER_PAGE_SIZE + 1, (picker_page - 1) * STOP_PICKER_PAGE_SIZE],
    )
    return page_result(rows, picker_page, STOP_PICKER_PAGE_SIZE)


def stop_landing_summary(scope: WindowScope) -> dict[str, Any]:
    """Fetch mode headline counts for the stop landing page."""
    return (
        fetch_one(
            scope.db_path,
            """
            select stop_group_count, arrival_count, median_delay_seconds, on_time_rate
            from mart_mode_window_summary
            where window_type = ? and window_key = ? and source_end_date = cast(? as date) and mode = ?
            limit 1
            """,
            [*scope.window_params, scope.mode],
        )
        or {}
    )


def stop_landing_rows(
    scope: WindowScope, selected_rank: str, page: int
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch one paginated slice of ranked stop groups with attached delay shapes."""
    metric = {"worst": "median_delay_seconds", "best": "on_time_rate", "busiest": "arrival_count"}[selected_rank]
    rows = ranked_entities(
        scope, "stop_group", metric, limit=LANDING_PAGE_SIZE + 1, offset=(page - 1) * LANDING_PAGE_SIZE
    )
    rows, pagination = page_result(rows, page)
    for row in rows:
        attach_shape(row)
    return rows, pagination


def stop_group_summary(scope: WindowScope, stop_group_id: str) -> dict[str, Any] | None:
    """Fetch the window summary row for a stop group."""
    return fetch_one(
        scope.db_path,
        """
        select *
        from mart_stop_group_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and stop_group_id = ? and universe_type = 'all_observed'
        limit 1
        """,
        [*scope.window_params, scope.mode, stop_group_id],
    )


def stop_posts(scope: WindowScope, stop_group_id: str) -> list[dict[str, Any]]:
    """Fetch all stop-post summary rows for a stop group."""
    return fetch_all(
        scope.db_path,
        """
        select *
        from mart_stop_post_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and stop_group_id = ? and universe_type = 'all_observed'
        order by stop_id
        """,
        [*scope.window_params, scope.mode, stop_group_id],
    )


def stop_post_summary(scope: WindowScope, stop_id: str) -> dict[str, Any] | None:
    """Fetch the window summary row for one stop post."""
    return fetch_one(
        scope.db_path,
        """
        select *
        from mart_stop_post_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and stop_id = ? and universe_type = 'all_observed'
        limit 1
        """,
        [*scope.window_params, scope.mode, stop_id],
    )


def stop_line_rows(
    scope: WindowScope, stop_id: str, page: int
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch paginated per-line summary rows for a stop post."""
    rows = fetch_all(
        scope.db_path,
        """
        select *
        from mart_stop_line_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and entity_type = 'stop_post' and entity_id = ?
        order by display_rank
        limit ? offset ?
        """,
        [*scope.window_params, scope.mode, stop_id, LANDING_PAGE_SIZE + 1, (page - 1) * LANDING_PAGE_SIZE],
    )
    return page_result(rows, page)


def line_groups_by_post(scope: WindowScope, stop_group_id: str) -> dict[str, list[dict[str, Any]]]:
    """Fetch destination line groups keyed by stop post id."""
    rows = fetch_all(
        scope.db_path,
        """
        select stop_id, trip_headsign, lines
        from mart_stop_post_line_group_window
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and stop_group_id = ?
        order by stop_id, display_rank
        """,
        [*scope.window_params, scope.mode, stop_group_id],
    )
    result: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        result.setdefault(row["stop_id"], []).append(
            {"trip_headsign": row["trip_headsign"], "lines": row.get("lines") or []}
        )
    return result


def stop_group_line_groups(scope: WindowScope, stop_group_id: str) -> list[dict[str, Any]]:
    """Fetch line-grouped destination posts for a stop group."""
    rows = fetch_all(
        scope.db_path,
        """
        select line, mode, route_short_name, trip_headsign, posts
        from mart_stop_group_line_group_window
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and stop_group_id = ?
        order by line_display_rank, destination_display_rank
        """,
        [*scope.window_params, scope.mode, stop_group_id],
    )
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        line_group = grouped.setdefault(
            (row["line"], row["mode"]),
            {"line": row["line"], "mode": row["mode"], "route_short_name": row["route_short_name"], "destinations": []},
        )
        line_group["destinations"].append(
            {
                "trip_headsign": row["trip_headsign"],
                "posts": stop_line_group_posts(stop_group_id, row.get("posts") or []),
            }
        )
    return list(grouped.values())


def _complete_trip_where(window_type: str) -> str:
    return (
        "service_date between cast(? as date) and cast(? as date)\n"
        f"  {schedule_day_filter(window_type)}\n"
        f"  {active_schedule_version_filter(window_type, 'mart_trip_daily.schedule_version_id')}\n"
        "  and mode = ? and trip_quality = 'complete'"
    )


def _complete_trip_params(scope: WindowScope, summary: dict[str, Any]) -> list[Any]:
    return [
        *window_scope_params(summary, scope.selected_date),
        *active_schedule_version_params(scope.window_type, scope.selected_date),
        scope.mode,
    ]


def schedule_line_list(scope: WindowScope, summary: dict[str, Any]) -> list[dict[str, Any]]:
    """Fetch lines with complete trips within the schedule window."""
    query = f"""
        select line, mode, any_value(route_short_name) as route_short_name, count(*) as trip_count
        from mart_trip_daily
        where {_complete_trip_where(scope.window_type)}
        group by line, mode
        order by try_cast(line as integer), line
        """  # noqa: S608 - filter fragments come from fixed allowlists
    return fetch_all(scope.db_path, query, _complete_trip_params(scope, summary))


def line_scope_summary(scope: WindowScope, line: str) -> dict[str, Any] | None:
    """Fetch source date bounds for one line in the schedule view."""
    return fetch_one(
        scope.db_path,
        """
        select source_start_date, source_end_date, source_day_count
        from mart_line_window_summary
        where window_type = ? and window_key = ? and source_end_date = cast(? as date)
          and mode = ? and line = ? and universe_type = 'all_observed'
        limit 1
        """,
        [*scope.window_params, scope.mode, line],
    )


def trip_landing_summary(scope: WindowScope, summary: dict[str, Any]) -> dict[str, Any]:
    """Fetch aggregate trip metrics for the trip landing page."""
    query = f"""
            select
                count(*) as trip_count,
                avg(case when end_delay_seconds > -60 and end_delay_seconds < 180 then 1.0 else 0.0 end) as on_time_rate,
                median(end_delay_seconds) as median_delay_seconds
            from mart_trip_daily
            where {_complete_trip_where(scope.window_type)}
            """  # noqa: S608 - filter fragments come from fixed allowlists
    return fetch_one(scope.db_path, query, _complete_trip_params(scope, summary)) or {}


def trip_landing_rows(
    scope: WindowScope,
    selected_rank: str,
    page: int,
    summary: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch paginated complete trips for the schedule landing table."""
    order_by = {
        "worst": "abs(end_delay_seconds) desc, end_delay_seconds desc, service_date desc",
        "best": "abs(end_delay_seconds), service_date desc, scheduled_start_time",
        "erratic": "erratic_score desc, end_delay_seconds desc, service_date desc",
    }[selected_rank]
    query = f"""
        select *
        from mart_trip_daily
        where {_complete_trip_where(scope.window_type)}
        order by {order_by}
        limit ? offset ?
        """  # noqa: S608 - filter and order fragments come from fixed allowlists
    rows = fetch_all(
        scope.db_path,
        query,
        [*_complete_trip_params(scope, summary or {}), LANDING_PAGE_SIZE + 1, (page - 1) * LANDING_PAGE_SIZE],
    )
    rows, pagination = page_result(rows, page)
    for row in rows:
        row["trace"] = trip_trace(row.get("delay_profile") or [])
        row["display_date"] = trip_display_date(row, scope.window_type)
    return rows, pagination


def selected_line_trip_rows(
    scope: WindowScope,
    line: str,
    selected_sort: str,
    page: int,
    summary: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch paginated complete trips for a single line."""
    order_by = _LINE_TRIP_ORDER_BY[selected_sort]
    query = f"""
        select *
        from mart_trip_daily
        where {_complete_trip_where(scope.window_type)} and line = ?
        order by {order_by}
        limit ? offset ?
        """  # noqa: S608 - filter and order fragments come from fixed allowlists
    rows = fetch_all(
        scope.db_path,
        query,
        [*_complete_trip_params(scope, summary or {}), line, LANDING_PAGE_SIZE + 1, (page - 1) * LANDING_PAGE_SIZE],
    )
    rows, pagination = page_result(rows, page)
    for row in rows:
        row["display_date"] = trip_display_date(row, scope.window_type)
    return rows, pagination


def trip_groups(
    scope: WindowScope,
    line: str | None,
    trips: list[dict[str, Any]],
    summary: dict[str, Any],
) -> list[dict[str, Any]]:
    """Group visible trips under direction and headsign counts for a line."""
    if line is None:
        return []
    query = f"""
        select direction_id, trip_headsign, count(*) as trip_count
        from mart_trip_daily
        where {_complete_trip_where(scope.window_type)} and line = ?
        group by direction_id, trip_headsign
        order by trip_count desc, direction_id, trip_headsign
        """  # noqa: S608 - filter fragments come from fixed allowlists
    groups = fetch_all(scope.db_path, query, [*_complete_trip_params(scope, summary), line])
    trips_by_key: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for trip in trips:
        trips_by_key.setdefault((trip["direction_id"], trip["trip_headsign"]), []).append(trip)
    for group in groups:
        group["trips"] = trips_by_key.get((group["direction_id"], group["trip_headsign"]), [])
    return [group for group in groups if group["trips"]]


def trip_detail_row(
    db_path: Path, selected_date: str | None, trip_id: str, selected_vehicle: str | None
) -> dict[str, Any] | None:
    """Fetch one trip summary row by date, trip id, and optional vehicle number."""
    return fetch_one(
        db_path,
        """
        select *
        from mart_trip_daily
        where service_date = ?
          and trip_id = ?
          and (? is null or vehicle_number = ?)
        order by trip_quality = 'complete' desc, actual_end_time desc, vehicle_number
        limit 1
        """,
        [selected_date, trip_id, selected_vehicle, selected_vehicle],
    )


def trip_stops(
    db_path: Path,
    selected_date: str | None,
    gtfs_snapshot_id: str | None,
    trip_id: str,
    vehicle_number: str,
) -> list[dict[str, Any]]:
    """Fetch ordered passenger stop events for a specific trip execution."""
    rows = fetch_all(
        db_path,
        """
        select stop_sequence, stop_id, stop_group_id, stop_post_code, stop_name,
            scheduled_arrival_time, actual_arrival_time, delay_seconds, observation_status
        from fct_expected_stop_event
        where service_date = ?
          and (? is null or gtfs_snapshot_id = ?)
          and trip_id = ?
          and vehicle_number = ?
          and observation_status != 'not_in_passenger_service'
        order by stop_sequence
        """,
        [selected_date, gtfs_snapshot_id, gtfs_snapshot_id, trip_id, vehicle_number],
    )
    for row in rows:
        row["post_label"] = row.get("stop_post_code") or stop_post_label(row["stop_id"], row["stop_group_id"])
    return rows


def pipeline_status_rows(db_path: Path) -> list[dict[str, Any]]:
    """Fetch the latest 8 pipeline status days per mode."""
    return fetch_all(
        db_path,
        """
        select *
        from mart_pipeline_status
        qualify row_number() over (partition by mode order by service_date desc) <= 8
        order by service_date desc, mode
        """,
    )


def status_summary_by_mode(db_path: Path) -> dict[str, dict[str, Any]]:
    """Fetch recent pipeline summary rows indexed by mode."""
    rows = fetch_all(db_path, "select * from mart_pipeline_status_recent_summary order by mode")
    return by_mode(rows)
