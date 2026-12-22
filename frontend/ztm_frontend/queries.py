from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ztm_frontend import archive_sql, widgets
from ztm_frontend.charts import attach_shape, trip_trace
from ztm_frontend.route_patterns import (
    by_mode,
    by_mode_list,
    course_rows,
    group_stop_posts,
    line_rail_groups,
    lines_by_post,
    resolve_stop_post_id,
    route_columns,
    status_days,
    stop_post_label,
    stop_post_mode_groups,
)
from ztm_frontend.windows import (
    LANDING_PAGE_SIZE,
    MAX_PAGE,
    STOP_PICKER_PAGE_SIZE,
    date_options,
    grouped_windows_available,
    normalize_window,
    resolve_scope,
    selected_date,
    selected_line_rank,
    selected_page,
    selected_stop_rank,
    selected_trip_rank,
    window_context,
    window_date_nav,
)

__all__ = [
    "LANDING_PAGE_SIZE",
    "MAX_PAGE",
    "STOP_PICKER_PAGE_SIZE",
    "get_export_metadata",
    "get_lines",
    "get_overview",
    "get_schedule",
    "get_status",
    "get_stops",
    "get_trip_detail",
    "grouped_windows_available",
    "normalize_window",
]


def get_export_metadata(db_path: Path) -> dict[str, Any]:
    """Read serving export metadata and sanitized sidecar status."""
    metadata = archive_sql.export_metadata_row(db_path)
    sidecar_metadata = _export_metadata_sidecar(db_path)
    if sidecar_metadata and sidecar_metadata.get("export_id") == metadata.get("export_id"):
        metadata["last_export_at"] = sidecar_metadata.get("last_export_at") or sidecar_metadata.get("exported_at")
    return metadata


def get_overview(db_path: Path, selected_date_arg: str | None, selected_window: str | None = None) -> dict[str, Any]:
    """Build the network overview page data."""
    options, scope = resolve_scope(db_path, selected_date_arg, selected_window)
    mode_stats = archive_sql.mode_stats(scope)
    worst_lines = archive_sql.ranked_entities(scope, "line", "median_delay_seconds", limit=8)
    worst_stops = archive_sql.ranked_entities(scope, "stop_post", "median_delay_seconds", limit=8)
    for row in worst_lines:
        attach_shape(row)
    for row in worst_stops:
        row["post_label"] = row.get("stop_post_code") or stop_post_label(row["stop_id"], row["stop_group_id"])
        row["display_name"] = f"{row['stop_group_name']} [{row['stop_post_code']}]"
        attach_shape(row)
    mode_stats_by_mode = by_mode(mode_stats)
    return {
        "date_options": options,
        "selected_date": scope.selected_date,
        "selected_window": scope.window_type,
        "date_nav": window_date_nav(options, scope.selected_date, scope.window_type),
        "window_context": window_context(scope, next(iter(mode_stats), None)),
        "mode_stats": mode_stats_by_mode,
        "overview_widgets": widgets.overview_widgets(scope, mode_stats_by_mode),
        "worst_lines": by_mode_list(worst_lines),
        "worst_stops": by_mode_list(worst_stops),
    }


def get_lines(  # noqa: PLR0913 - public route-param signature used by app.py
    db_path: Path,
    selected_line: str | None,
    selected_mode: str | None,
    selected_date_arg: str | None,
    selected_rank: str | None,
    selected_page_arg: str | None = None,
    selected_window: str | None = None,
) -> dict[str, Any]:
    """Build the line landing or selected-line page data."""
    mode = selected_mode or "bus"
    rank = selected_line_rank(selected_rank)
    page = selected_page(selected_page_arg)
    options, scope = resolve_scope(db_path, selected_date_arg, selected_window, mode=mode)
    line_list = archive_sql.line_list(scope)
    summary = None
    courses: list[dict[str, Any]] = []
    line_landing_summary = None
    line_landing_rows: list[dict[str, Any]] = []
    pagination = None
    if selected_line is None:
        line_landing_summary = archive_sql.line_landing_summary(scope)
        line_landing_rows, pagination = archive_sql.line_landing_rows(scope, rank, page)
    else:
        summary = archive_sql.line_summary(scope, selected_line)
        courses = archive_sql.line_courses(scope, selected_line)
        stops = archive_sql.line_course_stops(scope, selected_line)
        stops_by_course = course_rows(stops)
        for course in courses:
            course["stops"] = (
                stops_by_course.get((course["direction_id"], course["trip_headsign"], course["route_pattern_id"]), [])
                if course["pattern_status"] == "classified"
                else []
            )
    return {
        "date_options": options,
        "selected_date": scope.selected_date,
        "selected_window": scope.window_type,
        "date_nav": window_date_nav(options, scope.selected_date, scope.window_type),
        "window_context": window_context(
            scope,
            summary or line_landing_summary,
            prefer_summary=summary is not None,
        ),
        "line_list": line_list,
        "line_groups": line_rail_groups(line_list),
        "selected_line": selected_line,
        "selected_mode": mode,
        "selected_rank": rank,
        "summary": summary,
        "courses": courses,
        "route_columns": route_columns(courses),
        "line_widgets": widgets.line_widgets(scope, selected_line, summary, courses),
        "line_landing_summary": line_landing_summary,
        "line_landing_rows": line_landing_rows,
        "pagination": pagination,
    }


def get_stops(  # noqa: PLR0913 - public route-param signature used by app.py
    db_path: Path,
    selected_stop_group_id: str | None,
    selected_mode: str | None,
    search: str,
    selected_stop_id: str | None,
    selected_date_arg: str | None,
    selected_view: str | None = None,
    selected_rank: str | None = None,
    selected_page_arg: str | None = None,
    selected_picker_page: str | None = None,
    selected_window: str | None = None,
) -> dict[str, Any]:
    """Build the stop landing, group, or selected-post page data."""
    mode = selected_mode or "bus"
    view = selected_view if selected_view in {"post", "line"} else "post"
    requested_stop_id = selected_stop_id
    rank = selected_stop_rank(selected_rank)
    page = selected_page(selected_page_arg)
    picker_page = selected_page(selected_picker_page)
    options, scope = resolve_scope(db_path, selected_date_arg, selected_window, mode=mode)
    stop_list, picker_pagination = archive_sql.stop_picker_rows(db_path, mode, search, picker_page)
    summary = None
    stop_landing_summary = None
    stop_landing_rows: list[dict[str, Any]] = []
    pagination = None
    stop_posts: list[dict[str, Any]] = []
    stop_post_groups: list[dict[str, Any]] = []
    selected_post = None
    line_stats: list[dict[str, Any]] = []
    stop_line_groups: list[dict[str, Any]] = []
    if selected_stop_group_id is None:
        stop_landing_summary = archive_sql.stop_landing_summary(scope)
        stop_landing_rows, pagination = archive_sql.stop_landing_rows(scope, rank, page)
    else:
        summary = archive_sql.stop_group_summary(scope, selected_stop_group_id)
        stop_posts = archive_sql.stop_posts(scope, selected_stop_group_id)
        post_line_groups = archive_sql.line_groups_by_post(scope, selected_stop_group_id)
        post_lines = lines_by_post(post_line_groups)
        for post in stop_posts:
            post["display_name"] = post.get("stop_post_code") or post["stop_id"]
            post["modes_served"] = post["mode"]
            post["mode_groups"] = stop_post_mode_groups(post["mode"])
            post["lines"] = post_lines.get(post["stop_id"], [])
            post["line_groups"] = post_line_groups.get(post["stop_id"], [])
        stop_post_groups = group_stop_posts(stop_posts)
        selected_stop_id = resolve_stop_post_id(stop_posts, selected_stop_id)
        if selected_stop_id is None and len(stop_posts) == 1:
            selected_stop_id = stop_posts[0]["stop_id"]
        if selected_stop_id is not None:
            selected_post = archive_sql.stop_post_summary(scope, selected_stop_id)
            if selected_post is not None:
                selected_post["display_name"] = selected_post.get("stop_post_code") or selected_post["stop_id"]
            line_stats, pagination = archive_sql.stop_line_rows(scope, selected_stop_id, page)
        stop_line_groups = archive_sql.stop_group_line_groups(scope, selected_stop_group_id)
    return {
        "date_options": options,
        "selected_date": scope.selected_date,
        "selected_window": scope.window_type,
        "date_nav": window_date_nav(options, scope.selected_date, scope.window_type),
        "window_context": window_context(scope, selected_post or summary or stop_landing_summary),
        "stop_list": stop_list,
        "picker_pagination": picker_pagination,
        "selected_stop_group_id": selected_stop_group_id,
        "selected_mode": mode,
        "selected_view": view,
        "selected_rank": rank,
        "search": search,
        "selected_stop_id": selected_stop_id,
        "requested_stop_id": requested_stop_id,
        "summary": summary,
        "stop_posts": stop_posts,
        "stop_post_groups": stop_post_groups,
        "selected_post": selected_post,
        "line_stats": line_stats,
        "stop_line_groups": stop_line_groups,
        "stop_widgets": widgets.stop_widgets(scope, stop_posts, selected_post or summary, line_stats),
        "stop_landing_summary": stop_landing_summary,
        "stop_landing_rows": stop_landing_rows,
        "pagination": pagination,
    }


def get_schedule(  # noqa: PLR0913 - public route-param signature used by app.py
    db_path: Path,
    selected_mode: str | None,
    selected_line: str | None,
    selected_date_arg: str | None,
    selected_trip_id: str | None,
    selected_vehicle: str | None,
    selected_sort: str | None = None,
    selected_rank: str | None = None,
    selected_page_arg: str | None = None,
    selected_window: str | None = None,
) -> dict[str, Any]:
    """Build the trip landing or selected-line trip page data."""
    mode = selected_mode or "bus"
    sort = selected_sort if selected_sort in {"departure", "delay", "erratic"} else "departure"
    rank = selected_trip_rank(selected_rank)
    page = selected_page(selected_page_arg)
    options, scope = resolve_scope(db_path, selected_date_arg, selected_window, mode=mode)
    mode_summary = next((row for row in archive_sql.mode_stats(scope) if row["mode"] == mode), {})
    line_list = archive_sql.schedule_line_list(scope, mode_summary)
    line_scope_summary = (
        archive_sql.line_scope_summary(scope, selected_line) if selected_line is not None else None
    )
    trips: list[dict[str, Any]] = []
    trip_landing_summary = None
    trip_landing_rows: list[dict[str, Any]] = []
    pagination = None
    selected_trip = None
    trip_stops: list[dict[str, Any]] = []
    if selected_line is None:
        trip_landing_summary = archive_sql.trip_landing_summary(scope, mode_summary)
        trip_landing_rows, pagination = archive_sql.trip_landing_rows(scope, rank, page, mode_summary)
    else:
        order_by = {
            "departure": "service_date desc, scheduled_start_time, trip_id, vehicle_number",
            "delay": "end_delay_seconds desc, service_date desc, scheduled_start_time",
            "erratic": "erratic_score desc, service_date desc, scheduled_start_time",
        }[sort]
        trips, pagination = archive_sql.selected_line_trip_rows(scope, selected_line, order_by, page, mode_summary)
        for trip in trips:
            trip["trace"] = trip_trace(trip.get("delay_profile") or [])
        if trips and not _trip_selected(trips, selected_trip_id, selected_vehicle):
            selected_trip_id = trips[0]["trip_id"]
            selected_vehicle = trips[0]["vehicle_number"]
        selected_trip = _find_trip(trips, selected_trip_id, selected_vehicle)
        if selected_trip is not None:
            trip_stops = archive_sql.trip_stops(
                db_path,
                str(selected_trip["service_date"]),
                selected_trip.get("gtfs_snapshot_id"),
                selected_trip["trip_id"],
                selected_trip["vehicle_number"],
            )
    return {
        "date_options": options,
        "selected_date": scope.selected_date,
        "selected_window": scope.window_type,
        "date_nav": window_date_nav(options, scope.selected_date, scope.window_type),
        "window_context": window_context(
            scope,
            line_scope_summary or mode_summary,
            prefer_summary=line_scope_summary is not None,
        ),
        "selected_mode": mode,
        "selected_line": selected_line,
        "selected_trip_id": selected_trip_id,
        "selected_vehicle": selected_vehicle,
        "selected_sort": sort,
        "selected_rank": rank,
        "line_list": line_list,
        "line_groups": line_rail_groups(line_list),
        "trips": trips,
        "trip_groups": archive_sql.trip_groups(scope, selected_line, trips, mode_summary),
        "trip_landing_summary": trip_landing_summary,
        "trip_landing_rows": trip_landing_rows,
        "pagination": pagination,
        "selected_trip": selected_trip,
        "trip_stops": trip_stops,
    }


def get_trip_detail(  # noqa: PLR0913 - public route-param signature used by app.py
    db_path: Path,
    trip_id: str,
    selected_date_arg: str | None,
    selected_vehicle: str | None,
    return_window: str | None = None,
    return_date: str | None = None,
) -> dict[str, Any]:
    """Build an individual trip detail page."""
    options = date_options(db_path)
    resolved_date = selected_date(options, selected_date_arg)
    trip = archive_sql.trip_detail_row(db_path, resolved_date, trip_id, selected_vehicle)
    trip_stops = []
    if trip is not None:
        trip["trace"] = trip_trace(trip.get("delay_profile") or [])
        trip_stops = archive_sql.trip_stops(
            db_path,
            resolved_date,
            trip.get("gtfs_snapshot_id"),
            trip["trip_id"],
            trip["vehicle_number"],
        )
    return {
        "selected_date": resolved_date,
        "return_window": normalize_window(return_window),
        "return_date": return_date or resolved_date,
        "trip": trip,
        "trip_stops": trip_stops,
    }


def get_status(db_path: Path) -> dict[str, Any]:
    """Build the pipeline/export status page data."""
    pipeline_status = archive_sql.pipeline_status_rows(db_path)
    pipeline_by_mode = by_mode_list(pipeline_status)
    summary = archive_sql.status_summary_by_mode(db_path)
    for mode, row in summary.items():
        summary_days = [
            day
            for day in pipeline_by_mode.get(mode, [])
            if row["first_date"] <= day["service_date"] <= row["last_date"]
        ]
        # The summary artifact omits partial counts. Never mix its window with other days.
        row["trips_partial"] = (
            sum(day["trips_partial"] for day in summary_days)
            if len(summary_days) == row["day_count"]
            and all(day.get("trips_partial") is not None for day in summary_days)
            else None
        )
    return {
        "metadata": get_export_metadata(db_path),
        "pipeline_status": pipeline_by_mode,
        "latest_status": {mode: rows[0] for mode, rows in pipeline_by_mode.items() if rows},
        "status_summary": summary,
        "status_days": status_days(pipeline_status),
    }


def _trip_selected(trips: list[dict[str, Any]], trip_id: str | None, vehicle_number: str | None) -> bool:
    return _find_trip(trips, trip_id, vehicle_number) is not None


def _find_trip(trips: list[dict[str, Any]], trip_id: str | None, vehicle_number: str | None) -> dict[str, Any] | None:
    for trip in trips:
        if trip["trip_id"] == trip_id and trip["vehicle_number"] == vehicle_number:
            return trip
    return None


def _export_metadata_sidecar(db_path: Path) -> dict[str, Any]:
    metadata_path = Path(f"{db_path}.meta.json")
    if not metadata_path.exists():
        return {}
    try:
        payload = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}
