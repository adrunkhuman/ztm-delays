"""Deterministic, bounded terminal traversal and duty allocation."""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable
from typing import Any

TERMINAL_RADIUS_METERS = 250
TERMINAL_REVISIT_INNER_RADIUS_METERS = 230
TERMINAL_EPISODE_GAP_SECONDS = 180
MAX_REVISIT_DWELL_SECONDS = 300
MAX_PATH_STATES = 64
DELAY_DIVERSE_STATES = 32
DELAY_BUCKET_SECONDS = 300
PATH_TIMING_TIE_SECONDS = 30
REANCHOR_DELAY_INCREASE_SECONDS = 15 * 60
REANCHOR_TERMINAL_ABSENCE_SECONDS = 15 * 60
MAX_EARLY_DEPARTURE_SECONDS = 15 * 60
MAX_LATE_DEPARTURE_SECONDS = 60 * 60
REPLACEMENT_MAX_EARLY_DEPARTURE_SECONDS = 30 * 60
REPLACEMENT_MAX_LATE_DEPARTURE_SECONDS = 90 * 60
MAX_TRAVERSAL_DURATION_OVERRUN_SECONDS = 45 * 60
REPLACEMENT_MAX_TRAVERSAL_DURATION_OVERRUN_SECONDS = 90 * 60
SHIFT_SPLIT_GAP_SECONDS = 2 * 60 * 60
# Twice the widest plausible departure delay plus duration overrun, so trimming never removes a candidate.
EVIDENCE_WINDOW_MARGIN_SECONDS = 6 * 60 * 60


def _distance_meters(lat: float, lon: float, stop_lat: float, stop_lon: float) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (lat, lon, stop_lat, stop_lon))
    a = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 12_742_000 * math.asin(math.sqrt(a))


def _revisits_at_radius(
    points: list[tuple[float, float]], terminal_lat: float, terminal_lon: float, radius_m: float
) -> int:
    in_zone = False
    visits = 0
    for lat, lon in points:
        distance = _distance_meters(lat, lon, terminal_lat, terminal_lon)
        if not in_zone:
            if distance <= radius_m:
                in_zone = True
                visits += 1
        elif distance > radius_m:
            in_zone = False
    return max(0, visits - 1)


def count_terminal_revisits(points: Iterable[tuple[float, float]], terminal_lat: float, terminal_lon: float) -> int:
    """Return how many extra times an ordered path re-enters a terminal's radius."""
    ordered = list(points)
    if len(ordered) < 3:
        return 0
    return max(
        _revisits_at_radius(ordered, terminal_lat, terminal_lon, TERMINAL_RADIUS_METERS),
        _revisits_at_radius(ordered, terminal_lat, terminal_lon, TERMINAL_REVISIT_INNER_RADIUS_METERS),
    )


def extract_evidence(course: dict[str, Any], pings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Extract terminal episodes and complete or short traversals for one vehicle/course."""
    selected = [
        ping
        for ping in pings
        if ping["line"] == course["line"]
        and ping["brigade"] == course["brigade"]
        and ping["vehicle_type"] == (1 if course["mode"] == "bus" else 2 if course["mode"] == "tram" else -1)
    ]
    common = {
        name: course[name]
        for name in ("service_date", "processing_date", "gtfs_snapshot_id", "duty_chain_id", "trip_id")
    }
    if not selected:
        return []
    source_start, source_end = selected[0]["gps_time"], selected[-1]["gps_time"]
    observation = {
        **common,
        "vehicle_number": selected[0]["vehicle_number"],
        "vehicle_type": selected[0]["vehicle_type"],
        "candidate_kind": "observation",
        "traversal_id": None,
        "origin_event_time": None,
        "departure_event_time": None,
        "destination_event_time": None,
        "source_ping_start_time": source_start,
        "source_ping_end_time": source_end,
        "source_ping_count": len(selected),
        "revisit_count": 0,
    }
    if course["origin_lat"] is None or course["destination_lat"] is None:
        return [observation]

    states: list[tuple[str, dict[str, Any]]] = []
    for ping in selected:
        origin = (
            _distance_meters(ping["lat"], ping["lon"], course["origin_lat"], course["origin_lon"])
            <= TERMINAL_RADIUS_METERS
        )
        destination = (
            _distance_meters(ping["lat"], ping["lon"], course["destination_lat"], course["destination_lon"])
            <= TERMINAL_RADIUS_METERS
        )
        state = (
            "origin_destination"
            if origin and destination
            else "origin"
            if origin
            else "destination"
            if destination
            else "outside"
        )
        states.append((state, ping))
    episodes: list[dict[str, Any]] = []
    for state, ping in states:
        if (
            not episodes
            or episodes[-1]["state"] != state
            or (ping["gps_time"] - episodes[-1]["end"]).total_seconds() > TERMINAL_EPISODE_GAP_SECONDS
        ):
            episodes.append({"state": state, "start": ping["gps_time"], "end": ping["gps_time"]})
        else:
            episodes[-1]["end"] = ping["gps_time"]

    origin_revisits = max(0, int(course.get("origin_revisits") or 0))
    destination_revisits = max(0, int(course.get("destination_revisits") or 0))
    result = [observation]
    for origin_index, origin_episode in enumerate(episodes):
        if origin_episode["state"] not in {"origin", "origin_destination"}:
            continue
        if origin_index + 1 >= len(episodes):
            continue
        if episodes[origin_index + 1]["state"] == "outside":
            departure_index = origin_index + 1
        elif (
            origin_episode["state"] == "origin_destination"
            and episodes[origin_index + 1]["state"] == "destination"
            and origin_index + 2 < len(episodes)
            and episodes[origin_index + 2]["state"] == "outside"
            and (episodes[origin_index + 1]["start"] - origin_episode["end"]).total_seconds()
            <= TERMINAL_EPISODE_GAP_SECONDS
            and (episodes[origin_index + 2]["start"] - episodes[origin_index + 1]["end"]).total_seconds()
            <= TERMINAL_EPISODE_GAP_SECONDS
            and (episodes[origin_index + 1]["end"] - episodes[origin_index + 1]["start"]).total_seconds()
            <= MAX_REVISIT_DWELL_SECONDS
        ):
            # Depart at the first ping outside origin's radius so stop alignment retains a <=250 m predecessor.
            departure_index = origin_index + 1
        else:
            continue
        origin_start = origin_episode["start"]
        if (
            origin_episode["state"] == "origin"
            and origin_index > 0
            and episodes[origin_index - 1]["state"] == "origin_destination"
            and (origin_episode["start"] - episodes[origin_index - 1]["end"]).total_seconds()
            <= TERMINAL_EPISODE_GAP_SECONDS
        ):
            # Keep the preceding shared-terminal stay so stop alignment sees close crossings at origin.
            origin_start = episodes[origin_index - 1]["start"]
        departure = episodes[departure_index]
        seen_origin_revisits = 0
        destinations: list[tuple[int, dict[str, Any]]] = []
        for episode_index in range(departure_index + 1, len(episodes)):
            episode = episodes[episode_index]
            previous = episodes[episode_index - 1]
            gap_from_previous = (episode["start"] - previous["end"]).total_seconds()
            if not destinations:
                if episode["state"] in {"destination", "origin_destination"}:
                    destinations.append((seen_origin_revisits, episode))
                    if (
                        destination_revisits == 0
                        or episode["state"] == "origin_destination"
                        or (episode["end"] - episode["start"]).total_seconds() > MAX_REVISIT_DWELL_SECONDS
                    ):
                        break
                elif episode["state"] == "origin":
                    # On overlapping-terminal loops (e.g. line 208 where passenger origin sits ~100 m east of
                    # destination), returning vehicles briefly enter origin before entering origin_destination.
                    if (
                        previous["state"] == "outside"
                        and episode_index + 1 < len(episodes)
                        and episodes[episode_index + 1]["state"] == "origin_destination"
                        and gap_from_previous <= TERMINAL_EPISODE_GAP_SECONDS
                        and (episodes[episode_index + 1]["start"] - episode["end"]).total_seconds()
                        <= TERMINAL_EPISODE_GAP_SECONDS
                        and (episode["end"] - episode["start"]).total_seconds() <= MAX_REVISIT_DWELL_SECONDS
                    ):
                        continue
                    # Bridge a scheduled origin loop only across a brief pass flanked by contiguous outside motion.
                    if (
                        seen_origin_revisits < origin_revisits
                        and previous["state"] == "outside"
                        and episode_index + 1 < len(episodes)
                        and episodes[episode_index + 1]["state"] == "outside"
                        and gap_from_previous <= TERMINAL_EPISODE_GAP_SECONDS
                        and (episodes[episode_index + 1]["start"] - episode["end"]).total_seconds()
                        <= TERMINAL_EPISODE_GAP_SECONDS
                        and (episode["end"] - episode["start"]).total_seconds() <= MAX_REVISIT_DWELL_SECONDS
                    ):
                        seen_origin_revisits += 1
                    else:
                        break
            else:
                if episode["state"] in {"origin", "origin_destination"}:
                    break
                if episode["state"] == "destination":
                    if previous["state"] != "outside" or gap_from_previous > TERMINAL_EPISODE_GAP_SECONDS:
                        break
                    destinations.append((seen_origin_revisits + len(destinations), episode))
                    if (
                        len(destinations) - 1 >= destination_revisits
                        or (episode["end"] - episode["start"]).total_seconds() > MAX_REVISIT_DWELL_SECONDS
                    ):
                        break
                elif gap_from_previous > TERMINAL_EPISODE_GAP_SECONDS:
                    break
        if not destinations:
            end = departure["start"]
            bounded = [ping for ping in selected if origin_start <= ping["gps_time"] <= end]
            result.append(
                {
                    **observation,
                    "candidate_kind": "partial",
                    "traversal_id": "|".join(
                        (
                            str(observation["vehicle_type"]),
                            str(observation["vehicle_number"]),
                            origin_start.isoformat(),
                            end.isoformat(),
                        )
                    ),
                    "origin_event_time": origin_start,
                    "departure_event_time": departure["start"],
                    "destination_event_time": None,
                    "source_ping_start_time": bounded[0]["gps_time"],
                    "source_ping_end_time": bounded[-1]["gps_time"],
                    "source_ping_count": len(bounded),
                    "revisit_count": 0,
                }
            )
            continue
        for revisit_count, destination in destinations:
            end = destination["start"]
            bounded = [ping for ping in selected if origin_start <= ping["gps_time"] <= end]
            result.append(
                {
                    **observation,
                    "candidate_kind": "candidate",
                    "traversal_id": "|".join(
                        (
                            str(observation["vehicle_type"]),
                            str(observation["vehicle_number"]),
                            origin_start.isoformat(),
                            end.isoformat(),
                        )
                    ),
                    "origin_event_time": origin_start,
                    "departure_event_time": departure["start"],
                    "destination_event_time": destination["start"],
                    "source_ping_start_time": bounded[0]["gps_time"],
                    "source_ping_end_time": bounded[-1]["gps_time"],
                    "source_ping_count": len(bounded),
                    "revisit_count": revisit_count,
                }
            )
    return result


def is_dispatched_line(line: object) -> bool:
    """Return whether a line runs on dispatcher judgement rather than its per-brigade timetable.

    Z lines replace disrupted service; C lines serve cemeteries around All Saints' Day.
    """
    return str(line).upper().startswith(("Z", "C"))


def _plausible_schedule_offset(course: dict[str, Any], candidate: dict[str, Any]) -> bool:
    delay = (candidate["departure_event_time"] - course["scheduled_start_time"]).total_seconds()
    replacement = is_dispatched_line(course["line"])
    max_early = REPLACEMENT_MAX_EARLY_DEPARTURE_SECONDS if replacement else MAX_EARLY_DEPARTURE_SECONDS
    max_late = REPLACEMENT_MAX_LATE_DEPARTURE_SECONDS if replacement else MAX_LATE_DEPARTURE_SECONDS
    scheduled_duration = (course["scheduled_end_time"] - course["scheduled_start_time"]).total_seconds()
    actual_duration = (candidate["destination_event_time"] - candidate["departure_event_time"]).total_seconds()
    max_overrun = (
        REPLACEMENT_MAX_TRAVERSAL_DURATION_OVERRUN_SECONDS if replacement else MAX_TRAVERSAL_DURATION_OVERRUN_SECONDS
    )
    return -max_early <= delay <= max_late and actual_duration <= scheduled_duration + max_overrun


def _requires_later_course_reanchor(
    previous_course: dict[str, Any], previous: dict[str, Any], course: dict[str, Any], candidate: dict[str, Any]
) -> bool:
    """Detect service resuming under a later course after an unexplained terminal-cycle absence."""
    previous_delay = (previous["departure_event_time"] - previous_course["scheduled_start_time"]).total_seconds()
    delay = (candidate["departure_event_time"] - course["scheduled_start_time"]).total_seconds()
    terminal_absence = (candidate["origin_event_time"] - previous["destination_event_time"]).total_seconds()
    return (
        delay - previous_delay > REANCHOR_DELAY_INCREASE_SECONDS
        and terminal_absence > REANCHOR_TERMINAL_ABSENCE_SECONDS
    )


def _path_signature(path: dict[str, Any], ordered: list[dict[str, Any]]) -> tuple[tuple[str, str], ...]:
    return tuple(
        (course["trip_id"], str(path["selected"][course["trip_id"]]["traversal_id"]))
        for course in ordered
        if course["trip_id"] in path["selected"]
    )


def _better_path(left: dict[str, Any], right: dict[str, Any], ordered: list[dict[str, Any]]) -> bool:
    return (
        -left["executed"],
        left["swaps"],
        -left["revisits_matched"],
        left["timing_cost"],
        _path_signature(left, ordered),
    ) < (
        -right["executed"],
        right["swaps"],
        -right["revisits_matched"],
        right["timing_cost"],
        _path_signature(right, ordered),
    )


def _vehicle_assignment(path: dict[str, Any], ordered: list[dict[str, Any]]) -> tuple[tuple[str, str], ...]:
    return tuple(
        (course["trip_id"], str(path["selected"][course["trip_id"]]["vehicle_number"]))
        for course in ordered
        if course["trip_id"] in path["selected"]
    )


def _candidate_paths(ordered: list[dict[str, Any]], by_trip: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    states: dict[tuple[tuple[tuple[str, str], ...], str | None, float | None], dict[str, Any]] = {
        ((), None, None): {
            "selected": {},
            "used_traversal_ids": frozenset(),
            "current_vehicle": None,
            "used_vehicles": frozenset(),
            "vehicle_segments": (),
            "previous_departure": None,
            "previous_destination": None,
            "delay": None,
            "executed": 0,
            "swaps": 0,
            "revisits_matched": 0,
            "timing_cost": 0.0,
        }
    }
    for course in ordered:
        next_states = dict(states)
        candidates = sorted(
            (
                item
                for item in by_trip[course["trip_id"]]
                if item["candidate_kind"] == "candidate" and _plausible_schedule_offset(course, item)
            ),
            key=lambda item: (item["vehicle_number"], item["origin_event_time"], str(item["traversal_id"])),
        )
        for state in states.values():
            for candidate in candidates:
                vehicle = str(candidate["vehicle_number"])
                traversal_id = str(candidate["traversal_id"])
                current_vehicle = state["current_vehicle"]
                switching = current_vehicle is not None and vehicle != current_vehicle
                if switching:
                    # Monotonic vehicle segments only: once a shift swaps away from a vehicle,
                    # do not bounce back to it later in the same shift.
                    if vehicle in state["used_vehicles"]:
                        continue
                    if (
                        state["previous_departure"] is not None
                        and candidate["departure_event_time"] <= state["previous_departure"]
                    ):
                        continue
                elif traversal_id in state["used_traversal_ids"] or (
                    state["previous_destination"] is not None
                    and candidate["departure_event_time"] <= state["previous_destination"]
                ):
                    continue
                delay = (candidate["departure_event_time"] - course["scheduled_start_time"]).total_seconds()
                if (
                    not switching
                    and state["delay"] is not None
                    and state["previous_destination"] is not None
                    and delay - state["delay"] > REANCHOR_DELAY_INCREASE_SECONDS
                    and (candidate["origin_event_time"] - state["previous_destination"]).total_seconds()
                    > REANCHOR_TERMINAL_ABSENCE_SECONDS
                ):
                    continue
                step_cost = abs(delay) if switching or state["delay"] is None else abs(delay - state["delay"])
                vehicle_segments = (
                    (*state["vehicle_segments"], (course["trip_id"], vehicle))
                    if current_vehicle is None or switching
                    else state["vehicle_segments"]
                )
                path = {
                    "selected": {**state["selected"], course["trip_id"]: candidate},
                    "used_traversal_ids": state["used_traversal_ids"] | {traversal_id},
                    "current_vehicle": vehicle,
                    "used_vehicles": state["used_vehicles"] | {vehicle},
                    "vehicle_segments": vehicle_segments,
                    "previous_departure": candidate["departure_event_time"],
                    "previous_destination": candidate["destination_event_time"],
                    "delay": delay,
                    "executed": state["executed"] + 1,
                    "swaps": state["swaps"] + (1 if switching else 0),
                    "revisits_matched": state["revisits_matched"] + int(candidate.get("revisit_count") or 0),
                    "timing_cost": state["timing_cost"] + step_cost,
                }
                key = (vehicle_segments, traversal_id, delay)
                if key not in next_states or _better_path(path, next_states[key], ordered):
                    next_states[key] = path
        # A skipped course deliberately retains timing, destination, and traversal state.
        ranked_states = sorted(
            next_states.items(),
            key=lambda item: (
                -item[1]["executed"],
                item[1]["swaps"],
                -item[1]["revisits_matched"],
                item[1]["timing_cost"],
                _path_signature(item[1], ordered),
                str(item[0]),
            ),
        )
        by_bucket: dict[
            tuple[str | None, int, int | None],
            tuple[tuple[tuple[tuple[str, str], ...], str | None, float | None], dict[str, Any]],
        ] = {}
        for item in ranked_states:
            delay = item[1]["delay"]
            bucket = None if delay is None else round(delay / DELAY_BUCKET_SECONDS)
            by_bucket.setdefault((item[1]["current_vehicle"], item[1]["swaps"], bucket), item)
        diverse = sorted(
            by_bucket.items(),
            key=lambda item: (
                item[0][1],
                math.inf if item[0][2] is None else abs(item[0][2]),
                -item[1][1]["executed"],
                -item[1][1]["revisits_matched"],
                item[1][1]["timing_cost"],
                _path_signature(item[1][1], ordered),
            ),
        )[:DELAY_DIVERSE_STATES]
        retained = [item for _, item in diverse]
        retained_keys = {item[0] for item in retained}
        retained.extend(item for item in ranked_states if item[0] not in retained_keys)
        states = dict(retained[:MAX_PATH_STATES])

    # Deduplicate by per-course vehicle ownership so intra-vehicle traversal ties never emit vehicle_change_signal.
    best_by_assignment: dict[tuple[tuple[str, str], ...], dict[str, Any]] = {}
    for path in states.values():
        if not path["executed"]:
            continue
        assignment = _vehicle_assignment(path, ordered)
        if assignment not in best_by_assignment or _better_path(path, best_by_assignment[assignment], ordered):
            best_by_assignment[assignment] = path

    paths = list(best_by_assignment.values())
    paths.sort(
        key=lambda path: (
            -path["executed"],
            path["swaps"],
            -path["revisits_matched"],
            path["timing_cost"],
            _vehicle_assignment(path, ordered),
            _path_signature(path, ordered),
        )
    )
    return paths


def _fill_winning_path_gaps(
    ordered: list[dict[str, Any]],
    by_trip: dict[str, list[dict[str, Any]]],
    winning_path: dict[str, Any] | None,
) -> dict[str, dict[str, Any]]:
    selected = dict(winning_path["selected"]) if winning_path else {}
    if winning_path is None:
        return selected

    course_by_trip = {course["trip_id"]: course for course in ordered}
    used = {str(candidate["traversal_id"]) for candidate in selected.values()}
    for index, course in enumerate(ordered):
        if course["trip_id"] in selected:
            continue
        preceding = next(
            (selected[row["trip_id"]] for row in reversed(ordered[:index]) if row["trip_id"] in selected),
            None,
        )
        preceding_course = next(
            (row for row in reversed(ordered[:index]) if row["trip_id"] in selected),
            None,
        )
        following = next(
            (selected[row["trip_id"]] for row in ordered[index + 1 :] if row["trip_id"] in selected),
            None,
        )
        # Only fill gaps inside a single vehicle's segment, never across a mid-shift handoff boundary.
        if preceding is not None and following is not None:
            if preceding["vehicle_number"] != following["vehicle_number"]:
                continue
            owner_vehicle = preceding["vehicle_number"]
        elif preceding is not None:
            owner_vehicle = preceding["vehicle_number"]
        elif following is not None:
            owner_vehicle = following["vehicle_number"]
        else:
            continue
        candidates = [
            item
            for item in by_trip[course["trip_id"]]
            if item["candidate_kind"] == "candidate"
            and item["vehicle_number"] == owner_vehicle
            and _plausible_schedule_offset(course, item)
            and str(item["traversal_id"]) not in used
            and (preceding is None or item["departure_event_time"] > preceding["destination_event_time"])
            and (
                preceding is None
                or preceding_course is None
                or not _requires_later_course_reanchor(preceding_course, preceding, course, item)
            )
            and (following is None or item["destination_event_time"] < following["departure_event_time"])
        ]
        if not candidates:
            continue
        neighboring_delays = [
            (candidate["departure_event_time"] - neighbor["scheduled_start_time"]).total_seconds()
            for candidate in (preceding, following)
            if candidate is not None
            for neighbor in (course_by_trip[candidate["trip_id"]],)
        ]
        expected_delay = sum(neighboring_delays) / len(neighboring_delays) if neighboring_delays else 0.0
        chosen = min(
            candidates,
            key=lambda item: (
                -int(item.get("revisit_count") or 0),
                abs((item["departure_event_time"] - course["scheduled_start_time"]).total_seconds() - expected_delay),
                item["origin_event_time"],
                item["destination_event_time"],
                str(item["traversal_id"]),
            ),
        )
        selected[course["trip_id"]] = chosen
        used.add(str(chosen["traversal_id"]))
    return selected


def _ambiguous_trip_ids(ordered: list[dict[str, Any]], paths: list[dict[str, Any]]) -> set[str]:
    ambiguous_trip_ids: set[str] = set()
    if not paths:
        return ambiguous_trip_ids
    winning_path = paths[0]
    for path in paths[1:]:
        if path["executed"] != winning_path["executed"]:
            break
        if path["swaps"] != winning_path["swaps"]:
            break
        if path["revisits_matched"] != winning_path["revisits_matched"]:
            break
        if path["timing_cost"] - winning_path["timing_cost"] > PATH_TIMING_TIE_SECONDS:
            break
        for course in ordered:
            winner = winning_path["selected"].get(course["trip_id"])
            contender = path["selected"].get(course["trip_id"])
            winner_vehicle = winner["vehicle_number"] if winner else None
            contender_vehicle = contender["vehicle_number"] if contender else None
            if winner_vehicle != contender_vehicle:
                ambiguous_trip_ids.add(course["trip_id"])
    return ambiguous_trip_ids


def _split_duty_shifts(ordered: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Partition an ordered duty into shifts separated by multi-hour off-service gaps."""
    if not ordered:
        return []
    shifts: list[list[dict[str, Any]]] = [[ordered[0]]]
    for course in ordered[1:]:
        previous = shifts[-1][-1]
        previous_end = previous.get("scheduled_end_time")
        current_start = course.get("scheduled_start_time")
        if (
            previous_end is not None
            and current_start is not None
            and (current_start - previous_end).total_seconds() >= SHIFT_SPLIT_GAP_SECONDS
        ):
            shifts.append([course])
        else:
            shifts[-1].append(course)
    return shifts


def _settle_shift(ordered: list[dict[str, Any]], by_trip: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Allocate one contiguous duty shift by comparing coherent, vehicle-specific paths."""
    paths = _candidate_paths(ordered, by_trip)
    winning_path = paths[0] if paths else None
    selected = _fill_winning_path_gaps(ordered, by_trip, winning_path)
    ambiguous_trip_ids = _ambiguous_trip_ids(ordered, paths)

    outcomes = []
    for index, course in enumerate(ordered):
        items = by_trip[course["trip_id"]]
        raw_candidates = [item for item in items if item["candidate_kind"] == "candidate"]
        candidates = [item for item in raw_candidates if _plausible_schedule_offset(course, item)]
        observations = [item for item in items if item["candidate_kind"] == "observation"]
        partials = [item for item in items if item["candidate_kind"] == "partial"]
        chosen = selected.get(course["trip_id"])
        evidence_flags: list[str] = []
        source = chosen or (
            candidates[0] if candidates else partials[0] if partials else observations[0] if observations else None
        )
        before_course = next((row for row in reversed(ordered[:index]) if row["trip_id"] in selected), None)
        after_course = next((row for row in ordered[index + 1 :] if row["trip_id"] in selected), None)
        reanchored_gap = bool(
            before_course
            and after_course
            and (before := selected[before_course["trip_id"]])["vehicle_number"]
            == (after := selected[after_course["trip_id"]])["vehicle_number"]
            and any(
                candidate["vehicle_number"] == after["vehicle_number"]
                and candidate["traversal_id"] == after["traversal_id"]
                and _requires_later_course_reanchor(before_course, before, gap_course, candidate)
                for gap_course in ordered[ordered.index(before_course) + 1 : ordered.index(after_course)]
                for candidate in by_trip[gap_course["trip_id"]]
                if candidate["candidate_kind"] == "candidate"
            )
        )
        if course["trip_id"] in ambiguous_trip_ids:
            status, confidence, reason = "vehicle_change_signal", "low", "multiple_vehicles_terminal_progression"
            evidence_flags.append("multiple_vehicles")
        elif chosen:
            status, confidence, reason = "executed", "high", "terminal_progression"
            evidence_flags.append("origin_departure_destination_progression")
            if not course["are_passenger_boundaries_settled"]:
                evidence_flags.append("passenger_boundaries_unknown")
        elif not course["are_passenger_boundaries_settled"]:
            status, confidence, reason = "uncertain", "low", "passenger_boundaries_unknown"
            evidence_flags.append("passenger_boundaries_unknown")
        elif index + 1 < len(ordered) and any(
            partial["vehicle_number"]
            == (following := selected.get(ordered[index + 1]["trip_id"], {})).get("vehicle_number")
            and partial["departure_event_time"] < following["origin_event_time"]
            and (
                index == 0
                or (preceding := selected.get(ordered[index - 1]["trip_id"])) is None
                or partial["origin_event_time"] > preceding["destination_event_time"]
            )
            for partial in partials
        ):
            status, confidence, reason = "short_turned", "medium", "next_course_origin_before_destination"
            evidence_flags.append("next_course_origin_before_destination")
        elif reanchored_gap:
            status, confidence, reason = "missed", "medium", "later_course_reanchored"
            evidence_flags.append("resumed_traversal_owned_by_later_course")
        elif (
            index > 0
            and index + 1 < len(ordered)
            and (before := selected.get(ordered[index - 1]["trip_id"])) is not None
            and (after := selected.get(ordered[index + 1]["trip_id"])) is not None
            and before["vehicle_number"] == after["vehicle_number"]
        ):
            status, confidence, reason = "skipped", "medium", "adjacent_courses_terminal_progression"
            evidence_flags.append("adjacent_course_executions")
        elif raw_candidates and not candidates:
            status, confidence, reason = "uncertain", "low", "implausible_schedule_alignment"
            evidence_flags.append("terminal_progression_outside_schedule_confidence")
        elif observations:
            status, confidence, reason = "uncertain", "low", "terminal_progression_incomplete"
            evidence_flags.append("line_observation_without_terminal_progression")
        else:
            status, confidence, reason = "missed", "medium", "no_line_observation"
        if course["duty_chain_source"] == "line_brigade":
            confidence = "low"
            evidence_flags.append("line_brigade_fallback")
        outcomes.append(
            {
                **{
                    name: course[name]
                    for name in (
                        "service_date",
                        "processing_date",
                        "gtfs_snapshot_id",
                        "duty_chain_id",
                        "duty_chain_source",
                        "duty_chain_source_id",
                        "trip_order",
                        "trip_id",
                        "line",
                        "brigade",
                        "mode",
                        "scheduled_start_time",
                        "scheduled_end_time",
                        "are_passenger_boundaries_settled",
                    )
                },
                "has_terminal_coordinates": course["origin_lat"] is not None and course["destination_lat"] is not None,
                "vehicle_number": chosen["vehicle_number"] if status == "executed" and chosen else None,
                "vehicle_type": chosen["vehicle_type"] if status == "executed" and chosen else None,
                "execution_status": status,
                "confidence": confidence,
                "execution_reason": reason,
                "execution_evidence": sorted(evidence_flags),
                "competing_candidate_count": len(raw_candidates),
                "source_ping_start_time": source["source_ping_start_time"] if source else None,
                "source_ping_end_time": source["source_ping_end_time"] if source else None,
                "source_ping_count": source["source_ping_count"] if source else 0,
                "ownership_interval_start_time": chosen["departure_event_time"]
                if status == "executed" and chosen
                else None,
                "ownership_interval_end_time": chosen["destination_event_time"]
                if status == "executed" and chosen
                else None,
            }
        )
    return outcomes


def settle_duty(courses: list[dict[str, Any]], evidence: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Allocate a duty across its contiguous shifts by comparing coherent, vehicle-specific paths."""
    by_trip: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in evidence:
        by_trip[item["trip_id"]].append(item)
    ordered = sorted(courses, key=lambda row: (row["trip_order"], row["trip_id"]))
    outcomes: list[dict[str, Any]] = []
    for shift in _split_duty_shifts(ordered):
        outcomes.extend(_settle_shift(shift, by_trip))
    return outcomes


def resolve_competing_ownership(outcomes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Downgrade physical intervals claimed by more than one scheduled course."""
    by_vehicle: dict[tuple[str, int], list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for index, outcome in enumerate(outcomes):
        if outcome["execution_status"] != "executed":
            continue
        by_vehicle[(outcome["vehicle_number"], outcome["vehicle_type"])].append((index, outcome))
    conflicts: set[int] = set()
    for intervals in by_vehicle.values():
        intervals.sort(
            key=lambda item: (
                item[1]["ownership_interval_start_time"],
                item[1]["ownership_interval_end_time"],
                item[1]["service_date"],
                item[1]["duty_chain_id"],
                item[1]["trip_order"],
                item[1]["trip_id"],
            )
        )
        active: list[tuple[int, dict[str, Any]]] = []
        for current in intervals:
            start = current[1]["ownership_interval_start_time"]
            active = [item for item in active if item[1]["ownership_interval_end_time"] >= start]
            if active:
                conflicts.add(current[0])
                conflicts.update(item[0] for item in active)
            active.append(current)
    for index in conflicts:
        outcome = outcomes[index]
        outcomes[index] = {
            **outcome,
            "vehicle_number": None,
            "vehicle_type": None,
            "execution_status": "uncertain",
            "confidence": "low",
            "execution_reason": "competing_duty_ownership",
            "execution_evidence": sorted({*outcome["execution_evidence"], "competing_duty_ownership"}),
            "ownership_interval_start_time": None,
            "ownership_interval_end_time": None,
        }
    return outcomes
