from __future__ import annotations

from collections import Counter
from difflib import SequenceMatcher
from typing import Any

from ztm_frontend.charts import attach_shape

VARIANT_LABEL_ITEMS = 2
NUMERIC_STOP_POST_SUFFIX_LENGTH = 2


def course_rows(rows: list[dict[str, Any]]) -> dict[tuple[int, str, str], list[dict[str, Any]]]:
    """Group course stop rows by course key, attaching delay shapes and repeat-post flags."""
    result: dict[tuple[int, str, str], list[dict[str, Any]]] = {}
    for row in rows:
        if row["arrival_count"] > 0 and row["delay_histogram"] is not None:
            attach_shape(row)
        else:
            row["shape"] = None
        result.setdefault((row["direction_id"], row["trip_headsign"], row["route_pattern_id"]), []).append(row)
    for stops in result.values():
        group_counts = Counter(stop["stop_group_id"] for stop in stops)
        for stop in stops:
            stop["show_post_codes"] = group_counts[stop["stop_group_id"]] > 1
    return result


def route_columns(courses: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Group courses by endpoints into one column per direction, busiest direction and group first."""
    groups: dict[tuple[Any, ...], dict[str, Any]] = {}
    for course in courses:
        classified = course["pattern_status"] == "classified"
        origin, destination = course["origin_stop_name"], course["destination_stop_name"]
        headsign = None if classified else course["trip_headsign"]
        key = (course["direction_id"], classified, origin, destination, headsign)
        # Titled by what the bus displays; the busiest course comes first, so its headsign names the group.
        title = f"→ {course['trip_headsign']}" if classified else f"Route unavailable · {headsign}"
        group = groups.setdefault(
            key,
            {
                "title": title,
                "title_note": None,
                "origin": origin,
                "destination": destination,
                "trip_count": 0,
                "courses": [],
            },
        )
        group["courses"].append(course)
        group["trip_count"] += course["trip_count"]
    columns: dict[int, list[dict[str, Any]]] = {}
    for (direction_id, *_), group in groups.items():
        group["families"] = _route_families(group["courses"])
        columns.setdefault(direction_id, []).append(group)
    for column in columns.values():
        _disambiguate_titles(column)
    return list(columns.values())


def line_rail_groups(rows: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Partition and sort line picker entries into regular, replacement, and night groups."""
    regular: list[dict[str, Any]] = []
    replacement: list[dict[str, Any]] = []
    night: list[dict[str, Any]] = []
    for row in rows:
        line = str(row["line"]).upper()
        if line.startswith("Z"):
            replacement.append(row)
        elif line.startswith("N"):
            night.append(row)
        else:
            regular.append(row)

    for group in (regular, replacement, night):
        group.sort(key=_line_rail_sort_key)
    return [group for group in (regular, replacement, night) if group]


def lines_by_post(line_groups_by_post: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    """Deduplicate lines per stop post while preserving their first headsign."""
    result: dict[str, list[dict[str, Any]]] = {}
    for stop_id, groups in line_groups_by_post.items():
        lines: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        for group in groups:
            for line in group["lines"]:
                key = (line["line"], line["mode"])
                if key in seen:
                    continue
                seen.add(key)
                lines.append({**line, "trip_headsign": group["trip_headsign"]})
        result[stop_id] = lines
    return result


def stop_line_group_posts(stop_group_id: str, posts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Attach display post labels to stop-line-group post entries."""
    return [
        {
            **post,
            "display_name": post.get("stop_post_code") or stop_post_label(post["stop_id"], stop_group_id),
        }
        for post in posts
    ]


def stop_post_label(stop_id: str, stop_group_id: str) -> str:
    """Derive a short post code from ``stop_id`` relative to ``stop_group_id``."""
    suffix = stop_id.removeprefix(stop_group_id)
    if suffix.isdecimal() and len(suffix) == NUMERIC_STOP_POST_SUFFIX_LENGTH:
        return suffix
    if ":" in suffix:
        return suffix.rsplit(":", maxsplit=1)[-1]
    return suffix or stop_id


def stop_post_mode_groups(modes_served: str) -> list[str]:
    """Split a comma-separated mode list into ordered display mode buckets."""
    modes = {mode.strip() for mode in modes_served.split(",") if mode.strip()}
    groups = [mode for mode in ("bus", "tram") if mode in modes]
    return groups or ["other"]


def group_stop_posts(stop_posts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group stop post rows under bus, tram, and other section buckets."""
    groups: list[dict[str, Any]] = [
        {"mode": "bus", "title": "Bus", "posts": []},
        {"mode": "tram", "title": "Tram", "posts": []},
        {"mode": "other", "title": "Other", "posts": []},
    ]
    grouped_by_mode = {group["mode"]: group for group in groups}
    for post in stop_posts:
        for mode in post["mode_groups"]:
            grouped_by_mode[mode]["posts"].append(post)
    return [group for group in groups if group["posts"]]


def resolve_stop_post_id(stop_posts: list[dict[str, Any]], selected_stop_id: str | None) -> str | None:
    """Match a requested stop id or display code against the available posts."""
    if selected_stop_id is None:
        return None
    for post in stop_posts:
        if selected_stop_id in {post["stop_id"], post["display_name"]}:
            return post["stop_id"]
    return None


def by_mode(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Index rows by their ``mode`` column."""
    return {row["mode"]: row for row in rows}


def by_mode_list(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Group rows into lists keyed by their ``mode`` column."""
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(row["mode"], []).append(row)
    return grouped


def status_days(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Pivot per-mode status rows into one record per service date."""
    days: dict[Any, dict[str, Any]] = {}
    for row in rows:
        day = days.setdefault(row["service_date"], {"service_date": row["service_date"]})
        day[row["mode"]] = row
    return list(days.values())


def _disambiguate_titles(groups: list[dict[str, Any]]) -> None:
    # Short-turns often share a headsign with the full route; the busiest keeps the bare headsign.
    used: set[tuple[str, str | None]] = set()
    for group in sorted(groups, key=lambda group: -group["trip_count"]):
        headsign, origin = group["title"], group["origin"]
        options = [(headsign, None), (headsign, f"from {origin}"), (f"{origin} → {group['destination']}", None)]
        group["title"], group["title_note"] = next((option for option in options if option not in used), options[-1])
        used.add((group["title"], group["title_note"]))


def _route_families(courses: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # A family is one stop order once back-to-back calls at a stop group are merged: patterns that differ only
    # in how often they call at one stop (Wiatraczna [51] then [09] vs. once) are one route to a rider.
    # Its busiest pattern is shown with exact stats; the rest stay separate patterns listed as deviations.
    families: dict[Any, dict[str, Any]] = {}
    for course in courses:
        runs = _call_runs(course["stops"])
        key = tuple(run[0]["stop_group_id"] for run in runs) if runs else course["route_pattern_id"]
        family = families.get(key)
        if family is None:
            families[key] = {"main": course, "runs": runs, "deviations": [], "trip_count": course["trip_count"]}
            continue
        family["trip_count"] += course["trip_count"]
        family["deviations"].append(course)
        course["deviation_label"] = " · ".join(
            f"{'One call' if len(run) == 1 else f'{len(run)} calls'} at {run[0]['stop_name']}"
            f" [{', '.join(sorted({post for call in run for post in call['stop_post_codes']}))}]"
            for main_run, run in zip(family["runs"], runs, strict=True)
            if len(run) != len(main_run)
        )
    ordered = sorted(families.values(), key=lambda family: -family["trip_count"])
    _label_families(ordered)
    return ordered


def _call_runs(stops: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    runs: list[list[dict[str, Any]]] = []
    for stop in stops:
        if runs and runs[-1][-1]["stop_group_id"] == stop["stop_group_id"]:
            runs[-1].append(stop)
        else:
            runs.append([stop])
    return runs


def _label_families(families: list[dict[str, Any]]) -> None:
    # Families share endpoints, so each is named by how its stop order differs from the busiest one,
    # using only as many differences as it takes to tell the families apart.
    for family in families:
        family["label"] = None
    main, *others = families
    if not others or not main["runs"]:
        return
    changes = [_run_changes(main["runs"], family["runs"]) for family in others]
    branch = next((change[0] for change in changes if change and change[0][0] == "replace"), None)
    phrases = [[f"via {branch[1][0][0]['stop_name']}" if branch else "main route"]]
    phrases += [
        _change_phrases(change) or [f"{family['main']['stop_call_count']} stops"]
        for family, change in zip(others, changes, strict=True)
    ]
    for family, own in zip(families, phrases, strict=True):
        count = 1
        while count < len(own) and any(other[:count] == own[:count] for other in phrases if other is not own):
            count += 1
        label = " · ".join(own[:count])
        family["label"] = label[:1].upper() + label[1:]


def _run_changes(
    base: list[list[dict[str, Any]]], other: list[list[dict[str, Any]]]
) -> list[tuple[str, list[list[dict[str, Any]]], list[list[dict[str, Any]]]]]:
    """Return (opcode, base runs, other runs) where the interior stop orders differ; terminals are shared."""
    base, other = base[1:-1], other[1:-1]
    matcher = SequenceMatcher(
        None, [run[0]["stop_group_id"] for run in base], [run[0]["stop_group_id"] for run in other], autojunk=False
    )
    return [(tag, base[i1:i2], other[j1:j2]) for tag, i1, i2, j1, j2 in matcher.get_opcodes() if tag != "equal"]


def _change_phrases(changes: list[tuple[str, list[list[dict[str, Any]]], list[list[dict[str, Any]]]]]) -> list[str]:
    phrases = []
    for tag, removed, added in changes:
        if tag == "replace":
            phrases.append(f"via {added[0][0]['stop_name']}")
        elif tag == "insert":
            phrases.append(f"also calls at {_run_names(added)}")
        else:
            phrases.append(f"skips {_run_names(removed)}")
    return phrases


def _run_names(runs: list[list[dict[str, Any]]]) -> str:
    names = ", ".join(run[0]["stop_name"] for run in runs[:VARIANT_LABEL_ITEMS])
    hidden = len(runs) - VARIANT_LABEL_ITEMS
    return f"{names} +{hidden}" if hidden > 0 else names


def _line_rail_sort_key(row: dict[str, Any]) -> tuple[int, int, str]:
    line = str(row["line"]).upper()
    if line.isdigit():
        return 0, int(line), line
    number = "".join(character for character in line if character.isdigit())
    return 1, int(number or 0), line
