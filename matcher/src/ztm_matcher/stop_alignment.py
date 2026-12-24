"""Bounded global alignment of scheduled stop occurrences to GPS segments."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

import numpy as np

from ztm_matcher.policy import IMPOSSIBLE_SPEED_MPS
from ztm_matcher.time import warsaw_scheduled_time

REGULAR_RADIUS_METERS = 75.0
EXPANDED_RADIUS_METERS = 250.0
MAX_SEGMENT_GAP_SECONDS = 180
MAX_ALIGNMENT_STATES = 64
MAX_CANDIDATES_PER_STOP = 64
SEGMENT_CANDIDATE_CHUNK_SIZE = 4096
PRE_OWNERSHIP_SEGMENT_SECONDS = 120
TERMINAL_DWELL_SECONDS = 10 * 60
TERMINAL_CLOSE_METERS = 50.0
AMBIGUITY_COST = 0.25
AMBIGUITY_TIME_TOLERANCE_SECONDS = 60
MAX_CONSECUTIVE_DELAY_CHANGE_SECONDS = 15 * 60


@dataclass(frozen=True)
class CrossingCandidate:
    """One direct segment-to-occurrence observation, before global selection."""

    stop_index: int
    segment_index: int
    actual_time: datetime
    scheduled_time: datetime
    distance_m: float
    start_distance_m: float
    end_distance_m: float
    radius_m: float
    segment_start: dict[str, Any]
    segment_end: dict[str, Any]


@dataclass(frozen=True)
class AlignmentResult:
    """Selected direct operational crossings and their passenger-only subset."""

    operational_crossings: list[dict[str, Any]]
    passenger_arrivals: list[dict[str, Any]]
    missing_stop_count: int
    ambiguous: bool


@dataclass(frozen=True)
class _AlignmentState:
    """One bounded DP history; ``candidate`` is this stop's selection."""

    selected_count: int
    cost: float
    last_segment: int | None
    parent: _AlignmentState | None
    candidate: CrossingCandidate | None
    signature_rank: int


def _segment_distance_m(start: dict[str, Any], end: dict[str, Any], stop: dict[str, Any]) -> float:
    """Return point-to-finite-segment distance using a local metric projection."""
    latitude = math.radians((float(start["lat"]) + float(end["lat"]) + float(stop["stop_lat"])) / 3)
    scale_x = 111_320 * math.cos(latitude)
    scale_y = 110_540.0
    start_x, start_y = float(start["lon"]) * scale_x, float(start["lat"]) * scale_y
    end_x, end_y = float(end["lon"]) * scale_x, float(end["lat"]) * scale_y
    stop_x, stop_y = float(stop["stop_lon"]) * scale_x, float(stop["stop_lat"]) * scale_y
    dx, dy = end_x - start_x, end_y - start_y
    denominator = dx * dx + dy * dy
    fraction = (
        0.0
        if denominator == 0
        else max(0.0, min(1.0, ((stop_x - start_x) * dx + (stop_y - start_y) * dy) / denominator))
    )
    return math.hypot(stop_x - (start_x + fraction * dx), stop_y - (start_y + fraction * dy))


def _scheduled_time(service_date: date, seconds: int | None) -> datetime | None:
    return warsaw_scheduled_time(service_date, seconds)


def _radius(stop: dict[str, Any]) -> float:
    first, last, sequence = (
        stop.get("first_passenger_stop_sequence"),
        stop.get("last_passenger_stop_sequence"),
        stop["stop_sequence"],
    )
    if (
        stop.get("stop_service_class") == "request"
        or sequence == first
        or sequence == last
        or stop.get("stop_execution_class") in {"technical_prefix", "technical_suffix", "unknown"}
    ):
        return EXPANDED_RADIUS_METERS
    return REGULAR_RADIUS_METERS


def _candidate_cost(candidate: CrossingCandidate) -> float:
    residual = abs((candidate.actual_time - candidate.scheduled_time).total_seconds())
    expanded_penalty = 0.25 if candidate.radius_m == EXPANDED_RADIUS_METERS else 0.0
    return 1.0 + candidate.distance_m / candidate.radius_m + residual / 900.0 + expanded_penalty


def _missing_cost(stop: dict[str, Any]) -> float:
    # Every operational occurrence is lineage; absence is allowed but never silently preferred.
    return 3.0


def _segment_speed_mps(start: dict[str, Any], end: dict[str, Any]) -> float:
    duration = (end["gps_time"] - start["gps_time"]).total_seconds()
    latitude_delta = math.radians(float(end["lat"]) - float(start["lat"]))
    longitude_delta = math.radians(float(end["lon"]) - float(start["lon"]))
    start_latitude = math.radians(float(start["lat"]))
    end_latitude = math.radians(float(end["lat"]))
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(start_latitude) * math.cos(end_latitude) * math.sin(longitude_delta / 2) ** 2
    )
    return 12_742_000 * math.asin(math.sqrt(haversine)) / duration


def _segments(pings: list[dict[str, Any]]) -> list[tuple[int, dict[str, Any], dict[str, Any]]]:
    return [
        (index, start, end)
        for index, (start, end) in enumerate(zip(pings, pings[1:], strict=False))
        if 1 <= (end["gps_time"] - start["gps_time"]).total_seconds() <= MAX_SEGMENT_GAP_SECONDS
        and _segment_speed_mps(start, end) <= IMPOSSIBLE_SPEED_MPS
    ]


def _close_dwell_crossings(
    stop_index: int, stop: dict[str, Any], scheduled: datetime, pings: list[dict[str, Any]]
) -> list[CrossingCandidate]:
    segments = _segments(pings)
    if not segments:
        return []
    distances, start_distances, end_distances, arrival_seconds = _candidate_matrices([stop], segments)
    return [
        CrossingCandidate(
            stop_index,
            segment_index,
            start["gps_time"] + timedelta(seconds=int(arrival_seconds[0, column])),
            scheduled,
            float(distances[0, column]),
            float(start_distances[0, column]),
            float(end_distances[0, column]),
            TERMINAL_CLOSE_METERS,
            start,
            end,
        )
        for column, (segment_index, start, end) in enumerate(segments)
        if distances[0, column] <= TERMINAL_CLOSE_METERS
    ]


def terminal_dwell_crossings(
    execution: dict[str, Any], stops: list[dict[str, Any]], pings: list[dict[str, Any]]
) -> dict[int, CrossingCandidate]:
    """Time the terminal passenger stops from close pings in the dwell just outside ownership.

    Ownership starts at the first ping outside the 250 m origin radius and ends at the first ping inside the
    destination radius, so ownership-bounded crossings sit up to 250 m from the terminals. The departure is the last
    close crossing before leaving the origin; the arrival is the first one on reaching the destination.
    """
    passenger_indexes = [index for index, stop in enumerate(stops) if stop.get("is_passenger_stop")]
    if not passenger_indexes:
        return {}
    source_start = execution["source_ping_start_time"] or execution["ownership_interval_start_time"]
    lower = max(execution["ownership_interval_start_time"], source_start)
    upper = min(
        execution["ownership_interval_end_time"],
        execution["source_ping_end_time"] or execution["ownership_interval_end_time"],
    )
    after_lower = next((ping for ping in pings if ping["gps_time"] >= lower), None)
    before_upper = next((ping for ping in reversed(pings) if ping["gps_time"] <= upper), None)
    origin_pings = [
        ping
        for ping in pings
        if source_start <= ping["gps_time"] < lower
        and (lower - ping["gps_time"]).total_seconds() <= TERMINAL_DWELL_SECONDS
    ] + ([after_lower] if after_lower else [])
    last = passenger_indexes[-1]
    destination_pings = ([before_upper] if before_upper else []) + _destination_dwell(pings, stops[last], upper)
    windows = ((passenger_indexes[0], origin_pings, max), (last, destination_pings, min))
    result: dict[int, CrossingCandidate] = {}
    for index, window, choose in windows:
        stop = stops[index]
        scheduled = _scheduled_time(execution["service_date"], stop.get("arrival_time_seconds"))
        if stop.get("stop_lat") is None or stop.get("stop_lon") is None or scheduled is None:
            continue
        close = [
            candidate
            for candidate in _close_dwell_crossings(index, stop, scheduled, window)
            if (
                candidate.segment_start["gps_time"] < lower
                if choose is max
                else candidate.segment_end["gps_time"] > upper
            )
        ]
        if close:
            result[index] = choose(close, key=lambda item: (item.actual_time, item.segment_index))
    return result


def _destination_dwell(pings: list[dict[str, Any]], stop: dict[str, Any], upper: datetime) -> list[dict[str, Any]]:
    """Return the contiguous pings after ``upper`` that stay inside the destination terminal radius."""
    dwell: list[dict[str, Any]] = []
    previous_time = upper
    for ping in pings:
        time = ping["gps_time"]
        if time <= upper:
            continue
        if (
            (time - upper).total_seconds() > TERMINAL_DWELL_SECONDS
            or (time - previous_time).total_seconds() > MAX_SEGMENT_GAP_SECONDS
            or _segment_distance_m(ping, ping, stop) > EXPANDED_RADIUS_METERS
        ):
            break
        dwell.append(ping)
        previous_time = time
    return dwell


def _candidate_matrices(
    stops: list[dict[str, Any]], segments: list[tuple[int, dict[str, Any], dict[str, Any]]]
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Calculate bounded stop-by-segment crossing metrics for one execution."""
    stop_latitudes = np.asarray([float(stop["stop_lat"]) for stop in stops])[:, np.newaxis]
    stop_longitudes = np.asarray([float(stop["stop_lon"]) for stop in stops])[:, np.newaxis]
    start_latitudes = np.asarray([float(start["lat"]) for _, start, _ in segments])[np.newaxis, :]
    start_longitudes = np.asarray([float(start["lon"]) for _, start, _ in segments])[np.newaxis, :]
    end_latitudes = np.asarray([float(end["lat"]) for _, _, end in segments])[np.newaxis, :]
    end_longitudes = np.asarray([float(end["lon"]) for _, _, end in segments])[np.newaxis, :]

    latitude = np.radians((start_latitudes + end_latitudes + stop_latitudes) / 3)
    scale_x = 111_320 * np.cos(latitude)
    scale_y = 110_540.0
    start_x, start_y = start_longitudes * scale_x, start_latitudes * scale_y
    end_x, end_y = end_longitudes * scale_x, end_latitudes * scale_y
    stop_x, stop_y = stop_longitudes * scale_x, stop_latitudes * scale_y
    dx, dy = end_x - start_x, end_y - start_y
    denominator = dx * dx + dy * dy
    fraction = np.divide(
        (stop_x - start_x) * dx + (stop_y - start_y) * dy,
        denominator,
        out=np.zeros_like(denominator),
        where=denominator != 0,
    )
    np.clip(fraction, 0.0, 1.0, out=fraction)
    distances = np.hypot(stop_x - (start_x + fraction * dx), stop_y - (start_y + fraction * dy))

    start_latitudes_radians, start_longitudes_radians = np.radians(start_latitudes), np.radians(start_longitudes)
    end_latitudes_radians, end_longitudes_radians = np.radians(end_latitudes), np.radians(end_longitudes)
    stop_latitudes_radians, stop_longitudes_radians = np.radians(stop_latitudes), np.radians(stop_longitudes)

    def haversine_distances(latitudes: np.ndarray, longitudes: np.ndarray) -> np.ndarray:
        latitude_delta = stop_latitudes_radians - latitudes
        longitude_delta = stop_longitudes_radians - longitudes
        a = (
            np.sin(latitude_delta / 2) ** 2
            + np.cos(latitudes) * np.cos(stop_latitudes_radians) * np.sin(longitude_delta / 2) ** 2
        )
        return 12_742_000 * np.arcsin(np.sqrt(a))

    start_distances = haversine_distances(start_latitudes_radians, start_longitudes_radians)
    end_distances = haversine_distances(end_latitudes_radians, end_longitudes_radians)
    endpoint_distances = start_distances + end_distances
    proportions = np.divide(
        start_distances,
        endpoint_distances,
        out=np.full_like(start_distances, 0.5),
        where=endpoint_distances != 0,
    )
    segment_seconds = np.asarray([(end["gps_time"] - start["gps_time"]).total_seconds() for _, start, end in segments])[
        np.newaxis, :
    ]
    arrival_seconds = np.floor(segment_seconds * proportions + 0.5).astype(np.int64)
    return distances, start_distances, end_distances, arrival_seconds


def crossing_candidates(
    execution: dict[str, Any], stops: list[dict[str, Any]], pings: list[dict[str, Any]]
) -> list[list[CrossingCandidate]]:
    """Generate direct candidates inside the settled ownership and source bounds."""
    source_start = execution["source_ping_start_time"] or execution["ownership_interval_start_time"]
    lower = max(execution["ownership_interval_start_time"], source_start)
    upper = min(
        execution["ownership_interval_end_time"],
        execution["source_ping_end_time"] or execution["ownership_interval_end_time"],
    )
    bounded = [ping for ping in pings if lower <= ping["gps_time"] <= upper]
    predecessor = next(
        (
            ping
            for ping in reversed(pings)
            if source_start <= ping["gps_time"] < lower
            and (lower - ping["gps_time"]).total_seconds() <= PRE_OWNERSHIP_SEGMENT_SECONDS
        ),
        None,
    )
    if predecessor and bounded:
        bounded.insert(0, predecessor)
    result: list[list[CrossingCandidate]] = [[] for _ in stops]
    first_passenger_stop_index = next(
        (index for index, stop in enumerate(stops) if stop.get("is_passenger_stop")),
        0,
    )
    eligible_stops: list[tuple[int, dict[str, Any], datetime, float]] = []
    for stop_index, stop in enumerate(stops):
        if stop.get("stop_lat") is None or stop.get("stop_lon") is None:
            continue
        scheduled = _scheduled_time(execution["service_date"], stop.get("arrival_time_seconds"))
        if scheduled is None:
            continue
        radius = _radius(stop)
        eligible_stops.append((stop_index, stop, scheduled, radius))
    if not eligible_stops:
        return result
    segments = _segments(bounded)
    if not segments:
        return result

    radii = np.asarray([radius for _, _, _, radius in eligible_stops])[:, np.newaxis]
    eligible_stop_rows = [stop for _, stop, _, _ in eligible_stops]
    for chunk_start in range(0, len(segments), SEGMENT_CANDIDATE_CHUNK_SIZE):
        chunk = segments[chunk_start : chunk_start + SEGMENT_CANDIDATE_CHUNK_SIZE]
        distances, start_distances, end_distances, arrival_seconds = _candidate_matrices(eligible_stop_rows, chunk)
        within_radius = distances <= radii
        for matrix_stop_index, (stop_index, _, scheduled, radius) in enumerate(eligible_stops):
            for matrix_segment_index in np.flatnonzero(within_radius[matrix_stop_index]):
                segment_index, start, end = chunk[int(matrix_segment_index)]
                if start["gps_time"] < lower and stop_index != first_passenger_stop_index:
                    continue
                distance = float(distances[matrix_stop_index, matrix_segment_index])
                start_distance = float(start_distances[matrix_stop_index, matrix_segment_index])
                end_distance = float(end_distances[matrix_stop_index, matrix_segment_index])
                seconds = int(arrival_seconds[matrix_stop_index, matrix_segment_index])
                result[stop_index].append(
                    CrossingCandidate(
                        stop_index,
                        segment_index,
                        start["gps_time"] + timedelta(seconds=seconds),
                        scheduled,
                        distance,
                        start_distance,
                        end_distance,
                        radius,
                        start,
                        end,
                    )
                )
                if len(result[stop_index]) >= MAX_CANDIDATES_PER_STOP * 2:
                    result[stop_index] = sorted(
                        result[stop_index],
                        key=lambda item: (item.actual_time, item.distance_m, item.segment_index),
                    )[:MAX_CANDIDATES_PER_STOP]

    for stop_index, _, _, _ in eligible_stops:
        # Bound dense terminal dwell evidence before the global beam consumes it.
        result[stop_index].sort(
            key=lambda item: (item.actual_time, item.distance_m, item.segment_index, item.segment_end["gps_time"])
        )
        if len(result[stop_index]) > MAX_CANDIDATES_PER_STOP:
            result[stop_index] = sorted(
                result[stop_index],
                key=lambda item: (item.actual_time, item.distance_m, item.segment_index),
            )[:MAX_CANDIDATES_PER_STOP]
    return result


def _signature_token(candidate: CrossingCandidate | None) -> tuple[int, int]:
    if candidate is None:
        return (-1, -1)
    return (candidate.segment_index, int(candidate.actual_time.timestamp()))


def _state_key(state: _AlignmentState) -> tuple[int, float, int]:
    return (-state.selected_count, state.cost, state.signature_rank)


def _transition_key(state: _AlignmentState) -> tuple[int, float, int, tuple[int, int]]:
    """Order a pending extension without materializing its complete signature."""
    parent = state.parent
    assert parent is not None
    return (-state.selected_count, state.cost, parent.signature_rank, _signature_token(state.candidate))


def _parent_signature_key(state: _AlignmentState) -> tuple[int, tuple[int, int]]:
    parent = state.parent
    assert parent is not None
    return (parent.signature_rank, _signature_token(state.candidate))


def _rank_signatures(states: list[_AlignmentState]) -> list[_AlignmentState]:
    """Give retained backpointer paths compact ranks in lexical signature order."""
    ranked: list[_AlignmentState | None] = [None] * len(states)
    previous_key: tuple[int, tuple[int, int]] | None = None
    rank = -1
    for index in sorted(range(len(states)), key=lambda item: _parent_signature_key(states[item])):
        state = states[index]
        key = _parent_signature_key(state)
        if key != previous_key:
            rank += 1
            previous_key = key
        ranked[index] = _AlignmentState(
            state.selected_count,
            state.cost,
            state.last_segment,
            state.parent,
            state.candidate,
            rank,
        )
    return [state for state in ranked if state is not None]


def _prune_states(states: list[_AlignmentState]) -> list[_AlignmentState]:
    """Retain deterministic history frontiers while keeping the beam bounded."""
    best_by_segment: dict[int | None, _AlignmentState] = {}
    for state in sorted(states, key=_transition_key):
        best_by_segment.setdefault(state.last_segment, state)

    retained: list[_AlignmentState] = []
    no_segment = best_by_segment.pop(None, None)
    if no_segment is not None:
        retained.append(no_segment)
    if best_by_segment and len(retained) < MAX_ALIGNMENT_STATES:
        # The earliest physical frontier can be the only predecessor for a later crossing.
        retained.append(best_by_segment.pop(min(best_by_segment)))
    for state in sorted(best_by_segment.values(), key=_transition_key):
        if len(retained) >= MAX_ALIGNMENT_STATES:
            break
        retained.append(state)
    return _rank_signatures(retained)


def _selected(state: _AlignmentState) -> tuple[CrossingCandidate | None, ...]:
    selected: list[CrossingCandidate | None] = []
    while state.parent is not None:
        selected.append(state.candidate)
        state = state.parent
    return tuple(reversed(selected))


def _delay_coherent_selection(
    selected: tuple[CrossingCandidate | None, ...],
) -> tuple[CrossingCandidate | None, ...]:
    regimes: list[list[int]] = []
    previous_delay: float | None = None
    for index, candidate in enumerate(selected):
        if candidate is None:
            continue
        delay = (candidate.actual_time - candidate.scheduled_time).total_seconds()
        if previous_delay is None or abs(delay - previous_delay) > MAX_CONSECUTIVE_DELAY_CHANGE_SECONDS:
            regimes.append([])
        regimes[-1].append(index)
        previous_delay = delay
    if len(regimes) <= 1:
        return selected
    retained = min(
        regimes,
        key=lambda regime: (
            -len(regime),
            sum(
                abs((selected[index].actual_time - selected[index].scheduled_time).total_seconds())
                for index in regime
                if selected[index] is not None
            ),
            regime,
        ),
    )
    retained_indexes = set(retained)
    return tuple(candidate if index in retained_indexes else None for index, candidate in enumerate(selected))


def _stop_visit_ids(candidates: list[list[CrossingCandidate]]) -> list[dict[int, int]]:
    """Group contiguous in-radius segments for each stop into one physical visit.

    Dense 10 s GPS produces multiple consecutive segments during a single stop pass
    or terminus dwell; choosing among them is within-pass timing jitter, not an
    ambiguous second visit.
    """
    visit_maps: list[dict[int, int]] = []
    for alternatives in candidates:
        ordered = sorted(alternatives, key=lambda item: item.segment_index)
        visits: dict[int, int] = {}
        visit = 0
        previous: CrossingCandidate | None = None
        for candidate in ordered:
            if previous is not None and (
                candidate.segment_index > previous.segment_index + 1
                or previous.end_distance_m > previous.radius_m
                or candidate.start_distance_m > candidate.radius_m
            ):
                visit += 1
            visits[candidate.segment_index] = visit
            previous = candidate
        visit_maps.append(visits)
    return visit_maps


def _selections_materially_differ(
    first: tuple[CrossingCandidate | None, ...],
    second: tuple[CrossingCandidate | None, ...],
    visit_ids: list[dict[int, int]],
    *,
    resolved_indexes: frozenset[int] = frozenset(),
) -> bool:
    """Return True only when two paths disagree on stop coverage or distinct stop visits."""
    for index, (left, right, visits) in enumerate(zip(first, second, visit_ids, strict=True)):
        if (left is None) != (right is None):
            return True
        if left is None or right is None or index in resolved_indexes:
            continue
        if (
            visits.get(left.segment_index) != visits.get(right.segment_index)
            and abs((left.actual_time - right.actual_time).total_seconds()) > AMBIGUITY_TIME_TOLERANCE_SECONDS
        ):
            return True
    return False


def _align_states(
    stops: list[dict[str, Any]], candidates: list[list[CrossingCandidate]]
) -> tuple[tuple[CrossingCandidate | None, ...], list[_AlignmentState]]:
    states = [_AlignmentState(0, 0.0, None, None, None, 0)]
    for stop, alternatives in zip(stops, candidates, strict=True):
        next_states = [
            _AlignmentState(
                state.selected_count,
                state.cost + _missing_cost(stop),
                state.last_segment,
                state,
                None,
                0,
            )
            for state in states
        ]

        # Segments are chronological, so every candidate at segment N can only follow the
        # best retained state whose last direct segment is less than N.
        no_segment_state = next((state for state in states if state.last_segment is None), None)
        segment_states = sorted(
            (state for state in states if state.last_segment is not None), key=lambda item: item.last_segment
        )
        alternatives_by_segment: dict[int, list[CrossingCandidate]] = {}
        for candidate in alternatives:
            alternatives_by_segment.setdefault(candidate.segment_index, []).append(candidate)
        predecessor = no_segment_state
        state_index = 0
        for segment_index in sorted(alternatives_by_segment):
            while state_index < len(segment_states):
                contender = segment_states[state_index]
                last_segment = contender.last_segment
                assert last_segment is not None
                if last_segment >= segment_index:
                    break
                if predecessor is None or _state_key(contender) < _state_key(predecessor):
                    predecessor = contender
                state_index += 1
            if predecessor is None:
                continue
            predecessor_state = predecessor
            candidate = min(
                alternatives_by_segment[segment_index],
                key=lambda item: (
                    -(predecessor_state.selected_count + 1),
                    predecessor_state.cost + _candidate_cost(item),
                    predecessor_state.signature_rank,
                    _signature_token(item),
                ),
            )
            next_states.append(
                _AlignmentState(
                    predecessor_state.selected_count + 1,
                    predecessor_state.cost + _candidate_cost(candidate),
                    candidate.segment_index,
                    predecessor_state,
                    candidate,
                    0,
                )
            )
        # A direct, monotone crossing is stronger evidence than schedule adherence. Cost only
        # breaks ties between paths that explain the same number of scheduled occurrences.
        states = _prune_states(next_states)
    states.sort(key=_state_key)
    return _delay_coherent_selection(_selected(states[0])), states


def _is_ambiguous(
    selected: tuple[CrossingCandidate | None, ...],
    states: list[_AlignmentState],
    candidates: list[list[CrossingCandidate]],
    *,
    resolved_indexes: frozenset[int] = frozenset(),
) -> bool:
    best = states[0]
    visit_ids = _stop_visit_ids(candidates)
    return any(
        state.selected_count == best.selected_count
        and state.cost - best.cost <= AMBIGUITY_COST
        and _selections_materially_differ(
            selected, _delay_coherent_selection(_selected(state)), visit_ids, resolved_indexes=resolved_indexes
        )
        for state in states[1:]
    )


def _align(
    stops: list[dict[str, Any]], candidates: list[list[CrossingCandidate]]
) -> tuple[tuple[CrossingCandidate | None, ...], bool]:
    selected, states = _align_states(stops, candidates)
    return selected, _is_ambiguous(selected, states, candidates)


def _is_dwell_delay_coherent(
    index: int,
    candidate: CrossingCandidate,
    selected: tuple[CrossingCandidate | None, ...],
    stops: list[dict[str, Any]],
) -> bool:
    """Reject dwell re-timing that injects a delay jump exceeding consecutive-stop coherence."""
    dwell_delay = (candidate.actual_time - candidate.scheduled_time).total_seconds()
    previous = next(
        (
            selected[position]
            for position in range(index - 1, -1, -1)
            if selected[position] is not None and stops[position].get("is_passenger_stop")
        ),
        None,
    )
    following = next(
        (
            selected[position]
            for position in range(index + 1, len(selected))
            if selected[position] is not None and stops[position].get("is_passenger_stop")
        ),
        None,
    )
    for neighbor in (previous, following):
        if neighbor is None:
            continue
        neighbor_delay = (neighbor.actual_time - neighbor.scheduled_time).total_seconds()
        if abs(dwell_delay - neighbor_delay) > MAX_CONSECUTIVE_DELAY_CHANGE_SECONDS:
            return False
    return True


def align_stop_crossings(
    execution: dict[str, Any], semantics: list[dict[str, Any]], pings: list[dict[str, Any]]
) -> AlignmentResult:
    """Select one monotone, no-reuse path for a confident executed course."""
    if (
        execution.get("execution_status") != "executed"
        or execution.get("confidence") != "high"
        or not execution.get("ownership_interval_start_time")
        or not execution.get("ownership_interval_end_time")
    ):
        return AlignmentResult([], [], 0, False)
    stops = sorted(semantics, key=lambda item: int(item["stop_sequence"]))
    candidates = crossing_candidates(execution, stops, pings)
    selected, states = _align_states(stops, candidates)
    # Re-time terminals after the global path so dwell evidence cannot change other stops or path ambiguity.
    # Only passenger order is enforced: technical stops past a terminal are often passed before reaching it.
    dwell = {
        index: candidate
        for index, candidate in terminal_dwell_crossings(execution, stops, pings).items()
        if selected[index] is not None
        and all(
            other.actual_time <= candidate.actual_time
            if position < index
            else candidate.actual_time <= other.actual_time
            for position, other in enumerate(selected)
            if other is not None and position != index and stops[position].get("is_passenger_stop")
        )
        and _is_dwell_delay_coherent(index, candidate, selected, stops)
    }
    # Runner-up paths that differ only at a terminal pinned by dwell or at a non-passenger technical
    # prefix/suffix produce the exact same passenger arrivals and should not mark the trip ambiguous.
    resolved = frozenset(dwell) | frozenset(
        index
        for index, stop in enumerate(stops)
        if stop.get("stop_execution_class") in {"technical_prefix", "technical_suffix"}
    )
    ambiguous = _is_ambiguous(selected, states, candidates, resolved_indexes=resolved)
    selected = tuple(dwell.get(index, candidate) for index, candidate in enumerate(selected))
    operational: list[dict[str, Any]] = []
    passenger: list[dict[str, Any]] = []
    for index, (stop, candidate) in enumerate(zip(stops, selected, strict=True)):
        if candidate is None:
            continue
        evidence = ["direct_segment_crossing", "global_monotone_path"]
        if index in dwell:
            evidence.append("terminal_dwell_crossing")
        if ambiguous:
            evidence.append("alignment_ambiguous")
        confidence = "medium" if ambiguous else "high"
        scheduled_departure = _scheduled_time(execution["service_date"], stop.get("departure_time_seconds"))
        row = {
            **{
                name: execution[name]
                for name in (
                    "gtfs_snapshot_id",
                    "service_date",
                    "processing_date",
                    "duty_chain_id",
                    "trip_id",
                    "line",
                    "brigade",
                    "mode",
                    "vehicle_number",
                    "vehicle_type",
                )
            },
            **{
                name: stop.get(name)
                for name in (
                    "stop_id",
                    "stop_group_id",
                    "stop_sequence",
                    "pickup_type",
                    "drop_off_type",
                    "stop_service_class",
                    "stop_execution_class",
                    "classification_confidence",
                    "classification_reason",
                    "classification_evidence",
                    "are_passenger_boundaries_settled",
                    "is_passenger_stop",
                )
            },
            "scheduled_arrival_time": candidate.scheduled_time,
            "scheduled_departure_time": scheduled_departure,
            "actual_arrival_time": candidate.actual_time,
            "arrival_delay_seconds": int((candidate.actual_time - candidate.scheduled_time).total_seconds()),
            "segment_start_time": candidate.segment_start["gps_time"],
            "segment_end_time": candidate.segment_end["gps_time"],
            "segment_duration_seconds": int(
                (candidate.segment_end["gps_time"] - candidate.segment_start["gps_time"]).total_seconds()
            ),
            "segment_distance_m": float(candidate.distance_m),
            "segment_start_distance_m": float(candidate.start_distance_m),
            "segment_end_distance_m": float(candidate.end_distance_m),
            "stop_match_radius_m": candidate.radius_m,
            "detection_method": f"segment_within_{int(candidate.radius_m)}m",
            "alignment_confidence": confidence,
            "alignment_evidence": evidence,
        }
        operational.append(row)
        if (
            stop.get("stop_execution_class") == "passenger"
            and stop.get("is_passenger_stop")
            and stop.get("are_passenger_boundaries_settled")
        ):
            passenger.append(row)
    return AlignmentResult(operational, passenger, len(stops) - len(operational), ambiguous)
