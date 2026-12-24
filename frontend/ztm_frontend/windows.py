from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

from ztm_frontend.db import fetch_all, fetch_one

if TYPE_CHECKING:
    from pathlib import Path

WINDOW_TYPES = ("day", "weekdays", "weekend", "month")
LANDING_PAGE_SIZE = 20
STOP_PICKER_PAGE_SIZE = 12
MAX_PAGE = (2**63 - 1) // LANDING_PAGE_SIZE


@dataclass(frozen=True)
class WindowScope:
    """Resolved archive window and optional mode for DuckDB queries."""

    db_path: Path
    window_type: str = "day"
    window_key: str | None = None
    selected_date: str | None = None
    mode: str | None = None
    is_latest_date: bool = False

    @property
    def resolved_window_key(self) -> str | None:
        """Return the explicit window key, deriving it from ``selected_date`` when omitted."""
        return self.window_key if self.window_key is not None else window_key(self.selected_date, self.window_type)

    @property
    def window_params(self) -> list[Any]:
        """Return bound parameters matching ``window_filter()``."""
        return [self.window_type, self.resolved_window_key, self.selected_date]

    def with_mode(self, mode: str | None) -> WindowScope:
        """Return a copy scoped to ``mode``."""
        return replace(self, mode=mode)


def make_scope(
    db_path: Path,
    selected_date: str | None,
    window_type: str = "day",
    mode: str | None = None,
    *,
    is_latest_date: bool = False,
) -> WindowScope:
    """Construct a ``WindowScope`` with its derived ``window_key``."""
    return WindowScope(
        db_path=db_path,
        window_type=window_type,
        window_key=window_key(selected_date, window_type),
        selected_date=selected_date,
        mode=mode,
        is_latest_date=is_latest_date,
    )


def resolve_scope(
    db_path: Path,
    selected_date_arg: str | None,
    selected_window_arg: str | None,
    mode: str | None = None,
) -> tuple[list[str], WindowScope]:
    """Resolve available dates and an active ``WindowScope`` from request parameters."""
    options = date_options(db_path)
    resolved_date = selected_date(options, selected_date_arg)
    resolved_window = available_window(db_path, selected_window_arg)
    is_latest_date = bool(options and resolved_date == options[0])
    return options, make_scope(db_path, resolved_date, resolved_window, mode=mode, is_latest_date=is_latest_date)


def date_options(db_path: Path) -> list[str]:
    """Return available serving dates in reverse chronological order."""
    rows = fetch_all(
        db_path, "select service_date_key as service_date from dim_serving_date order by service_date desc"
    )
    return [row["service_date"] for row in rows]


def normalize_window(value: str | None) -> str:
    """Return a supported aggregate window, defaulting invalid input to day."""
    return value if value in WINDOW_TYPES else "day"


def available_window(db_path: Path, value: str | None) -> str:
    """Return the normalized window when supported by the artifact, otherwise day."""
    window_type = normalize_window(value)
    if window_type == "day":
        return window_type
    return window_type if grouped_windows_available(db_path) else "day"


def grouped_windows_available(db_path: Path) -> bool:
    """Return whether the artifact contains the complete grouped-window contract."""
    capability = fetch_one(
        db_path,
        """
        select 1 as found
        from information_schema.tables
        where table_name in ('dim_serving_window_date', 'dim_schedule_version', 'mart_entity_window_daily_summary')
        having count(distinct table_name) = 3
        """,
    )
    return capability is not None


def window_context(
    scope: WindowScope,
    summary: dict[str, Any] | None,
    *,
    prefer_summary: bool = False,
) -> dict[str, Any]:
    """Build the human-readable date range label and bounds for a window scope."""
    summary = summary or {}
    membership = None
    has_membership = fetch_one(
        scope.db_path,
        "select 1 as found from information_schema.tables where table_name = 'dim_serving_window_date' limit 1",
    )
    if has_membership and scope.selected_date:
        membership = fetch_one(
            scope.db_path,
            """
            select min(service_date) as source_start_date,
                   max(service_date) as source_observed_end_date,
                   count(*) as source_day_count
            from dim_serving_window_date
            where window_type = ?
              and window_key = ?
              and source_end_date = cast(? as date)
            """,
            scope.window_params,
        )
    source_start = (
        (summary.get("source_start_date") if prefer_summary else (membership or {}).get("source_start_date"))
        or summary.get("source_start_date")
        or scope.selected_date
    )
    source_end = (
        (membership or {}).get("source_observed_end_date")
        or summary.get("source_end_date")
        or scope.selected_date
    )
    source_day_count = (
        (summary.get("source_day_count") if prefer_summary else (membership or {}).get("source_day_count"))
        or summary.get("source_day_count")
        or (1 if scope.selected_date and scope.window_type == "day" else 0)
    )
    start_day = as_date(source_start)
    end_day = as_date(source_end)
    if end_day is None:
        return {"label": "n/a", "source_day_count": 0}
    if scope.window_type == "day":
        label = end_day.strftime("%d %b %Y")
    elif scope.window_type == "month":
        label = end_day.strftime("%b %Y")
    else:
        date_range = f"{start_day:%d %b}–{end_day:%d %b}" if start_day else f"through {end_day:%d %b}"  # noqa: RUF001
        label = f"{date_range} · {source_day_count}d"
    return {
        "label": label,
        "source_start_date": source_start,
        "source_end_date": source_end,
        "source_day_count": source_day_count,
    }


def window_date_nav(options: list[str], selected: str | None, window_type: str) -> dict[str, str | None]:
    """Compute previous/next anchor dates for the selected window."""
    if window_type == "day" or selected is None:
        return _date_nav(options, selected)
    selected_day = date.fromisoformat(selected)
    available_days = sorted(date.fromisoformat(value) for value in options)
    if window_type in {"weekdays", "weekend"}:
        previous_target = selected_day - timedelta(days=7)
        next_target = selected_day + timedelta(days=7)
        previous = max((day for day in available_days if day <= previous_target), default=None)
        next_day = min((day for day in available_days if day >= next_target), default=None)
        return {
            "previous": previous.isoformat() if previous else None,
            "next": next_day.isoformat() if next_day else None,
        }
    months = sorted({value[:7] for value in options})
    selected_month = selected[:7]
    if selected_month not in months:
        return {"previous": None, "next": None}
    month_index = months.index(selected_month)

    def latest_in_month(month: str) -> str | None:
        return max((value for value in options if value.startswith(month)), default=None)

    return {
        "previous": latest_in_month(months[month_index - 1]) if month_index > 0 else None,
        "next": latest_in_month(months[month_index + 1]) if month_index + 1 < len(months) else None,
    }


def as_date(value: date | str | None) -> date | None:
    """Coerce an ISO date string or ``date`` instance to ``date``."""
    if isinstance(value, date):
        return value
    if value is None:
        return None
    return date.fromisoformat(str(value))


def window_key(selected: str | None, window_type: str) -> str | None:
    """Derive the warehouse window key for a date and window type."""
    if selected is None:
        return None
    return selected[:7] if window_type == "month" else selected


def selected_date(options: list[str], value: str | None) -> str | None:
    """Pick the requested date when present in ``options``, falling back to the latest date."""
    if value in options:
        return value
    if options:
        return options[0]
    return None


def _date_nav(options: list[str], selected: str | None) -> dict[str, str | None]:
    if selected not in options:
        return {"previous": None, "next": None}
    selected_index = options.index(selected)
    return {
        "previous": options[selected_index + 1] if selected_index + 1 < len(options) else None,
        "next": options[selected_index - 1] if selected_index > 0 else None,
    }


def window_scope_params(summary: dict[str, Any], selected: str | None) -> list[Any]:
    """Return ``[source_start_date, source_end_date]`` bounds for detail queries."""
    source_start_date = summary.get("source_start_date") or selected
    source_end_date = summary.get("source_end_date") or selected
    return [source_start_date, source_end_date]


def active_schedule_version_params(window_type: str, selected: str | None) -> list[Any]:
    """Return bound parameters matching ``active_schedule_version_filter()``."""
    return [selected] if window_type in {"weekdays", "weekend"} else []


def trip_display_date(row: dict[str, Any], window_type: str) -> str:
    """Format a compact service-date prefix for trips in grouped windows."""
    if window_type == "day":
        return ""
    service_date = as_date(row.get("service_date"))
    return service_date.strftime("%d %b · ") if service_date else ""


def selected_line_rank(value: str | None) -> str:
    """Validate the line landing ranking metric."""
    return value if value in {"worst", "best", "erratic"} else "worst"


def selected_trip_rank(value: str | None) -> str:
    """Validate the trip landing ranking metric."""
    return value if value in {"worst", "best", "erratic"} else "worst"


def selected_stop_rank(value: str | None) -> str:
    """Validate the stop landing ranking metric."""
    return value if value in {"worst", "busiest", "best"} else "worst"


def selected_page(value: str | None) -> int:
    """Parse a positive page index clamped to ``MAX_PAGE``."""
    try:
        return min(MAX_PAGE, max(1, int(value or 1)))
    except ValueError:
        return 1


def page_result(
    rows: list[dict[str, Any]], page: int, page_size: int = LANDING_PAGE_SIZE
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Slice an over-fetched row list to one page and build pagination metadata."""
    return rows[:page_size], {
        "page": page,
        "first_item": (page - 1) * page_size + 1,
        "has_previous": page > 1,
        "has_next": len(rows) > page_size,
    }
