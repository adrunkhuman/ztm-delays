from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from ztm_matcher.alignment import (
    count_terminal_revisits,
    extract_evidence,
    resolve_competing_ownership,
    settle_duty,
)
from ztm_matcher.stop_alignment import align_stop_crossings

BASE = datetime(2026, 1, 15, 9, tzinfo=UTC)


def _course(
    trip_id: str,
    order: int = 1,
    *,
    line: str = "10",
    settled: bool = True,
    service_date: date = date(2026, 1, 15),
) -> dict[str, Any]:
    return {
        "service_date": service_date,
        "processing_date": date(2026, 1, 15),
        "gtfs_snapshot_id": "synthetic",
        "duty_chain_id": "duty",
        "duty_chain_source": "block_id",
        "duty_chain_source_id": "block",
        "trip_id": trip_id,
        "trip_order": order,
        "line": line,
        "brigade": "1",
        "mode": "bus",
        "scheduled_start_time": BASE + timedelta(minutes=(order - 1) * 20),
        "scheduled_end_time": BASE + timedelta(minutes=(order - 1) * 20 + 15),
        "are_passenger_boundaries_settled": settled,
        "origin_lat": 52.0,
        "origin_lon": 21.0,
        "destination_lat": 52.0,
        "destination_lon": 21.02,
    }


def _ping(minutes: int, lon: float, *, vehicle: str = "100", line: str = "10") -> dict[str, Any]:
    return {
        "line": line,
        "brigade": "1",
        "lat": 52.0,
        "lon": 21.0 + lon,
        "gps_time": BASE + timedelta(minutes=minutes),
        "vehicle_number": vehicle,
        "vehicle_type": 1,
    }


def _evidence(course: dict[str, Any], pings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return extract_evidence(course, pings)


def test_terminal_dwell_loop_and_repeated_delayed_traversals_are_distinct() -> None:
    course = _course("repeat")
    pings = [
        _ping(30, 0.0),
        _ping(31, 0.0),
        _ping(32, 0.01),
        _ping(33, 0.02),
        _ping(34, 0.02),
        _ping(40, 0.0),
        _ping(41, 0.01),
        _ping(42, 0.02),
    ]
    candidates = [item for item in _evidence(course, pings) if item["candidate_kind"] == "candidate"]

    assert [(item["origin_event_time"], item["destination_event_time"]) for item in candidates] == [
        (BASE + timedelta(minutes=30), BASE + timedelta(minutes=33)),
        (BASE + timedelta(minutes=40), BASE + timedelta(minutes=42)),
    ]
    first, second = _course("first"), _course("second", 2)
    both = _evidence(first, pings) + _evidence(second, pings)
    outcomes = settle_duty([first, second], both)
    assert [(row["execution_status"], row["ownership_interval_start_time"]) for row in outcomes] == [
        ("executed", BASE + timedelta(minutes=32)),
        ("executed", BASE + timedelta(minutes=41)),
    ]
    assert settle_duty([first, second], list(reversed(both))) == outcomes
    gap_candidates = [
        item
        for item in _evidence(course, [_ping(0, 0.0), _ping(4, 0.0), _ping(5, 0.01), _ping(6, 0.02)])
        if item["candidate_kind"] == "candidate"
    ]
    assert gap_candidates[0]["origin_event_time"] == BASE + timedelta(minutes=4)


def test_loop_terminal_requires_departure_and_return() -> None:
    course = {**_course("loop"), "destination_lon": 21.0}
    evidence = _evidence(course, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.0)])

    assert len([item for item in evidence if item["candidate_kind"] == "candidate"]) == 1
    assert settle_duty([course], evidence)[0]["execution_status"] == "executed"


def test_return_to_origin_ends_partial_before_later_complete_traversal() -> None:
    course = _course("return")
    evidence = _evidence(
        course,
        [
            _ping(0, 0.0),
            _ping(1, 0.01),
            _ping(2, 0.0),
            _ping(10, 0.01),
            _ping(11, 0.02),
        ],
    )
    partials = [item for item in evidence if item["candidate_kind"] == "partial"]
    candidates = [item for item in evidence if item["candidate_kind"] == "candidate"]
    assert len(partials) == 1
    assert candidates[0]["origin_event_time"] == BASE + timedelta(minutes=2)
    assert candidates[0]["destination_event_time"] == BASE + timedelta(minutes=11)


def test_missing_first_middle_and_partial_gps_have_conservative_outcomes() -> None:
    first, middle, last = _course("first"), _course("middle", 2), _course("last", 3)
    pings = [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02), _ping(40, 0.0), _ping(41, 0.01), _ping(42, 0.02)]
    outcomes = settle_duty([first, middle, last], _evidence(first, pings) + _evidence(last, pings))
    assert [row["execution_status"] for row in outcomes] == ["executed", "skipped", "executed"]

    missing_first, observed_second = _course("missing-first"), _course("observed-second", 2)
    missing_first_outcomes = settle_duty(
        [missing_first, observed_second],
        _evidence(observed_second, [_ping(20, 0.0), _ping(21, 0.01), _ping(22, 0.02)]),
    )
    assert [row["execution_status"] for row in missing_first_outcomes] == ["missed", "executed"]

    partial = settle_duty([_course("partial")], _evidence(_course("partial"), [_ping(0, 0.01)]))
    assert partial[0]["execution_status"] == "uncertain"
    assert partial[0]["source_ping_count"] == 1


def test_line_change_same_line_handoff_short_turn_unknown_and_overnight() -> None:
    changed_a, changed_b = _course("a"), _course("b", 2, line="20")
    pings = [
        _ping(0, 0.0),
        _ping(1, 0.01),
        _ping(2, 0.02),
        _ping(20, 0.0, line="20"),
        _ping(21, 0.01, line="20"),
        _ping(22, 0.02, line="20"),
    ]
    assert [
        row["execution_status"]
        for row in settle_duty([changed_a, changed_b], _evidence(changed_a, pings) + _evidence(changed_b, pings))
    ] == ["executed", "executed"]

    short, following = _course("short"), _course("following", 2, line="20")
    short_pings = [
        _ping(0, 0.0),
        _ping(1, 0.01),
        _ping(20, 0.0, line="20"),
        _ping(21, 0.01, line="20"),
        _ping(22, 0.02, line="20"),
    ]
    assert [
        row["execution_status"]
        for row in settle_duty([short, following], _evidence(short, short_pings) + _evidence(following, short_pings))
    ] == ["short_turned", "executed"]

    unknown = _course("unknown", settled=False)
    unknown_outcome = settle_duty([unknown], _evidence(unknown, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)]))[0]
    assert unknown_outcome["execution_status"] == "executed"
    assert unknown_outcome["confidence"] == "high"
    assert unknown_outcome["execution_reason"] == "terminal_progression"
    assert unknown_outcome["vehicle_number"] == "100"
    assert unknown_outcome["ownership_interval_start_time"] == BASE + timedelta(minutes=1)
    assert "passenger_boundaries_unknown" in unknown_outcome["execution_evidence"]

    weak_unknown = settle_duty([unknown], _evidence(unknown, [_ping(0, 0.01)]))[0]
    assert (weak_unknown["execution_status"], weak_unknown["confidence"]) == ("uncertain", "low")
    no_traversal_unknown = settle_duty([unknown], [])[0]
    assert (no_traversal_unknown["execution_status"], no_traversal_unknown["confidence"]) == ("uncertain", "low")

    fallback = {**_course("fallback"), "duty_chain_source": "line_brigade"}
    fallback_outcome = settle_duty([fallback], _evidence(fallback, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)]))[0]
    assert fallback_outcome["confidence"] == "low"
    assert "line_brigade_fallback" in fallback_outcome["execution_evidence"]

    overnight = _course("overnight", service_date=date(2026, 1, 14))
    assert (
        settle_duty([overnight], _evidence(overnight, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)]))[0][
            "execution_status"
        ]
        == "executed"
    )


def test_exact_path_ties_emit_signal_without_ownership() -> None:
    course = _course("ambiguous")
    evidence = _evidence(course, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)]) + _evidence(
        course, [_ping(0, 0.0, vehicle="200"), _ping(1, 0.01, vehicle="200"), _ping(2, 0.02, vehicle="200")]
    )
    outcome = settle_duty([course], evidence)[0]

    assert outcome["execution_status"] == "vehicle_change_signal"
    assert outcome["competing_candidate_count"] == 2
    assert outcome["ownership_interval_start_time"] is None
    assert settle_duty([course], list(reversed(evidence)))[0] == outcome


def test_coherent_vehicle_path_beats_a_competing_single_course_candidate() -> None:
    first, second, third = _course("first"), _course("second", 2), _course("third", 3)
    coherent_pings = [
        _ping(0, 0.0),
        _ping(1, 0.01),
        _ping(2, 0.02),
        _ping(20, 0.0),
        _ping(21, 0.01),
        _ping(22, 0.02),
        _ping(40, 0.0),
        _ping(41, 0.01),
        _ping(42, 0.02),
    ]
    competing_pings = [_ping(20, 0.0, vehicle="200"), _ping(21, 0.01, vehicle="200"), _ping(22, 0.02, vehicle="200")]
    evidence = [
        item
        for course in (first, second, third)
        for item in _evidence(course, coherent_pings) + _evidence(course, competing_pings)
    ]

    outcomes = settle_duty([first, second, third], evidence)

    assert [row["execution_status"] for row in outcomes] == ["executed", "executed", "executed"]
    assert [row["vehicle_number"] for row in outcomes] == ["100", "100", "100"]
    assert outcomes[1]["competing_candidate_count"] == 4


def test_long_consistent_delay_and_skipped_middle_retain_later_traversal() -> None:
    first, missing, last = _course("first"), _course("missing", 2), _course("last", 3)
    delayed_pings = [
        _ping(50, 0.0),
        _ping(51, 0.01),
        _ping(52, 0.02),
        _ping(90, 0.0),
        _ping(91, 0.01),
        _ping(92, 0.02),
    ]
    outcomes = settle_duty([first, missing, last], _evidence(first, delayed_pings) + _evidence(last, delayed_pings))

    assert [row["execution_status"] for row in outcomes] == ["executed", "skipped", "executed"]
    assert outcomes[0]["ownership_interval_start_time"] == BASE + timedelta(minutes=51)
    assert outcomes[2]["ownership_interval_start_time"] == BASE + timedelta(minutes=91)


def test_competing_duties_cannot_own_the_same_physical_interval() -> None:
    course = _course("one")
    pings = [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)]
    first = settle_duty([course], _evidence(course, pings))[0]
    second = {**first, "trip_id": "two", "duty_chain_id": "other-duty"}
    resolved = resolve_competing_ownership([first, second])
    assert [row["execution_status"] for row in resolved] == ["uncertain", "uncertain"]
    assert all(row["ownership_interval_start_time"] is None for row in resolved)
    assert all("competing_duty_ownership" in row["execution_evidence"] for row in resolved)


def test_delay_state_uses_departure_not_terminal_arrival() -> None:
    course = _course("dwell")
    template = next(
        item
        for item in _evidence(course, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)])
        if item["candidate_kind"] == "candidate"
    )
    long_dwell = {
        **template,
        "traversal_id": "long-dwell",
        "origin_event_time": BASE - timedelta(minutes=30),
        "departure_event_time": BASE + timedelta(minutes=10),
        "destination_event_time": BASE + timedelta(minutes=20),
    }
    later_departure = {
        **template,
        "traversal_id": "later-departure",
        "origin_event_time": BASE,
        "departure_event_time": BASE + timedelta(minutes=20),
        "destination_event_time": BASE + timedelta(minutes=30),
    }
    outcome = settle_duty([course], [long_dwell, later_departure])[0]
    assert outcome["ownership_interval_start_time"] == BASE + timedelta(minutes=10)


def test_implausible_schedule_offsets_cannot_own_an_ordinary_course() -> None:
    course = _course("ordinary")
    template = next(
        item
        for item in _evidence(course, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)])
        if item["candidate_kind"] == "candidate"
    )
    too_early = {
        **template,
        "traversal_id": "too-early",
        "departure_event_time": BASE - timedelta(minutes=16),
        "destination_event_time": BASE,
    }
    too_late = {
        **template,
        "traversal_id": "too-late",
        "departure_event_time": BASE + timedelta(hours=1, minutes=1),
        "destination_event_time": BASE + timedelta(hours=1, minutes=20),
    }

    outcome = settle_duty([course], [too_early, too_late])[0]

    assert outcome["execution_status"] == "uncertain"
    assert outcome["execution_reason"] == "implausible_schedule_alignment"


@pytest.mark.parametrize("line", ["Z26", "C13"])
def test_dispatched_course_has_a_wider_but_bounded_schedule_window(line: str) -> None:
    course = _course("replacement", line=line)
    evidence = _evidence(course, [_ping(80, 0.0, line=line), _ping(81, 0.01, line=line), _ping(82, 0.02, line=line)])

    outcome = settle_duty([course], evidence)[0]

    assert outcome["execution_status"] == "executed"


def test_terminal_candidate_cannot_bridge_multiple_course_cycles() -> None:
    course = _course("bridged")
    template = next(
        item
        for item in _evidence(course, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)])
        if item["candidate_kind"] == "candidate"
    )
    bridged = {
        **template,
        "traversal_id": "bridged-cycles",
        "departure_event_time": BASE,
        "destination_event_time": course["scheduled_end_time"] + timedelta(minutes=46),
    }

    outcome = settle_duty([course], [bridged])[0]

    assert outcome["execution_status"] == "uncertain"
    assert outcome["execution_reason"] == "implausible_schedule_alignment"


def test_terminal_absence_reanchors_to_a_later_scheduled_course() -> None:
    first = _course("first")
    shifted = _course("shifted", 2)
    missing = _course("missing", 3)
    resumed = _course("resumed", 4)
    template = next(
        item
        for item in _evidence(first, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)])
        if item["candidate_kind"] == "candidate"
    )
    first_candidate = {
        **template,
        "trip_id": first["trip_id"],
        "traversal_id": "first",
        "departure_event_time": BASE,
        "destination_event_time": BASE + timedelta(minutes=10),
    }
    resumed_candidate = {
        **template,
        "traversal_id": "resumed",
        "origin_event_time": BASE + timedelta(minutes=58),
        "departure_event_time": BASE + timedelta(minutes=60),
        "destination_event_time": BASE + timedelta(minutes=70),
    }
    evidence = [
        first_candidate,
        {**resumed_candidate, "trip_id": shifted["trip_id"]},
        {**resumed_candidate, "trip_id": resumed["trip_id"]},
    ]

    outcomes = settle_duty([first, shifted, missing, resumed], evidence)

    assert [outcome["execution_status"] for outcome in outcomes] == ["executed", "missed", "missed", "executed"]
    assert [outcome["execution_reason"] for outcome in outcomes[1:3]] == [
        "later_course_reanchored",
        "later_course_reanchored",
    ]
    assert all("resumed_traversal_owned_by_later_course" in outcome["execution_evidence"] for outcome in outcomes[1:3])


def test_continuous_terminal_progression_can_accumulate_large_delay() -> None:
    first, delayed = _course("first"), _course("delayed", 2)
    template = next(
        item
        for item in _evidence(first, [_ping(0, 0.0), _ping(1, 0.01), _ping(2, 0.02)])
        if item["candidate_kind"] == "candidate"
    )
    evidence = [
        {
            **template,
            "trip_id": first["trip_id"],
            "traversal_id": "first",
            "departure_event_time": BASE,
            "destination_event_time": BASE + timedelta(minutes=50),
        },
        {
            **template,
            "trip_id": delayed["trip_id"],
            "traversal_id": "delayed",
            "origin_event_time": BASE + timedelta(minutes=50),
            "departure_event_time": BASE + timedelta(minutes=55),
            "destination_event_time": BASE + timedelta(minutes=65),
        },
    ]

    outcomes = settle_duty([first, delayed], evidence)

    assert [outcome["execution_status"] for outcome in outcomes] == ["executed", "executed"]


def test_count_terminal_revisits_detects_full_and_near_boundary_loops() -> None:
    straight = [(52.0, 21.0), (52.0, 21.005), (52.0, 21.01), (52.0, 21.02)]
    assert count_terminal_revisits(straight, 52.0, 21.0) == 0

    # Leaves 250 m (~0.005 deg lon ≈ 340 m at 52°N) and re-enters once.
    origin_loop = [(52.0, 21.0), (52.0, 21.006), (52.0, 21.001), (52.0, 21.02)]
    assert count_terminal_revisits(origin_loop, 52.0, 21.0) == 1

    # Two revisits before heading to destination.
    double_loop = [
        (52.0, 21.0),
        (52.0, 21.008),
        (52.0, 21.001),
        (52.0, 21.008),
        (52.0, 21.001),
        (52.0, 21.02),
    ]
    assert count_terminal_revisits(double_loop, 52.0, 21.0) == 2

    # Near-boundary dip to ~240 m (0.0035 deg lon ≈ 240 m at 52°N) caught by the inner radius.
    near_boundary = [(52.0, 21.0), (52.0, 21.0035), (52.0, 21.0)]
    assert count_terminal_revisits(near_boundary, 52.0, 21.0) == 1


def test_scheduled_origin_loop_starts_at_first_departure_even_after_delayed_prior_trip() -> None:
    prior = _course("prior", 1)
    looped = {**_course("looped", 2), "origin_revisits": 1}
    # Prior trip departs 4 min late (t=4..10). Looped trip leaves on time at t=20, loops via 0.01,
    # passes origin again at t=23..24 (dur 60 s <= 300 s), then continues to destination at t=35.
    pings = [
        _ping(3, 0.0),
        _ping(4, 0.01),
        _ping(10, 0.02),
        _ping(18, 0.0),
        _ping(19, 0.0),
        _ping(20, 0.01),
        _ping(22, 0.01),
        _ping(23, 0.0),
        _ping(24, 0.0),
        _ping(25, 0.01),
        _ping(35, 0.02),
    ]
    outcomes = settle_duty([prior, looped], _evidence(prior, pings) + _evidence(looped, pings))

    assert [row["execution_status"] for row in outcomes] == ["executed", "executed"]
    # Even though t=25 (+5 min) is closer to prior's +4 min delay than t=20 (0 min), the revisit-matched
    # candidate starting at the real first departure wins.
    assert outcomes[1]["ownership_interval_start_time"] == BASE + timedelta(minutes=20)
    assert outcomes[1]["ownership_interval_end_time"] == BASE + timedelta(minutes=35)


def test_scheduled_origin_loop_does_not_bridge_across_a_layover() -> None:
    course = {**_course("looped"), "origin_revisits": 1}
    # Pre-trip positioning loop at t=0..2 followed by an 8-minute layover at origin (t=2..10, > 300 s)
    # must not be bridged; departure starts at t=11 after the layover.
    pings = [
        _ping(0, 0.0),
        _ping(1, 0.01),
        _ping(2, 0.0),
        _ping(4, 0.0),
        _ping(6, 0.0),
        _ping(8, 0.0),
        _ping(10, 0.0),
        _ping(11, 0.01),
        _ping(15, 0.02),
    ]
    outcome = settle_duty([course], _evidence(course, pings))[0]

    assert outcome["execution_status"] == "executed"
    assert outcome["ownership_interval_start_time"] == BASE + timedelta(minutes=11)


def test_scheduled_destination_loop_ends_at_final_arrival_and_not_next_trip_loop() -> None:
    outbound = {**_course("out", 1), "destination_revisits": 1}
    inbound = {
        **_course("in", 2),
        "origin_lat": 52.0,
        "origin_lon": 21.02,
        "destination_lat": 52.0,
        "destination_lon": 21.0,
        "origin_revisits": 1,
    }
    # Outbound passes destination early at t=10 (brief pass), loops outside at t=11..13,
    # arrives at t=14 and dwells until t=20. Inbound leaves at t=21, passes 21.02 again at t=23,
    # then reaches 21.0 at t=35.
    pings = [
        _ping(0, 0.0),
        _ping(1, 0.01),
        _ping(10, 0.02),
        _ping(11, 0.01),
        _ping(13, 0.01),
        _ping(14, 0.02),
        _ping(16, 0.02),
        _ping(18, 0.02),
        _ping(20, 0.02),
        _ping(21, 0.01),
        _ping(23, 0.02),
        _ping(24, 0.01),
        _ping(35, 0.0),
    ]
    outcomes = settle_duty([outbound, inbound], _evidence(outbound, pings) + _evidence(inbound, pings))

    assert [row["execution_status"] for row in outcomes] == ["executed", "executed"]
    assert outcomes[0]["ownership_interval_end_time"] == BASE + timedelta(minutes=14)
    assert outcomes[1]["ownership_interval_start_time"] == BASE + timedelta(minutes=21)


def test_destination_loop_falls_back_to_first_arrival_when_second_blocks_next_trip() -> None:
    outbound = {**_course("out", 1), "destination_revisits": 1}
    inbound = {
        **_course("in", 2),
        "scheduled_start_time": BASE + timedelta(minutes=18),
        "scheduled_end_time": BASE + timedelta(minutes=33),
        "origin_lat": 52.0,
        "origin_lon": 21.02,
        "destination_lat": 52.0,
        "destination_lon": 21.0,
        "origin_revisits": 1,
    }
    # Outbound skipped its destination loop and had a short 2-min layover (t=15..17 <= 300 s);
    # inbound departed on time at t=18 and passed 21.02 on its origin loop at t=20.
    # Ending outbound at t=20 would block inbound's real t=18 departure, so outbound falls back to t=15.
    pings = [
        _ping(0, 0.0),
        _ping(1, 0.01),
        _ping(15, 0.02),
        _ping(17, 0.02),
        _ping(18, 0.01),
        _ping(20, 0.02),
        _ping(21, 0.01),
        _ping(35, 0.0),
    ]
    outcomes = settle_duty([outbound, inbound], _evidence(outbound, pings) + _evidence(inbound, pings))

    assert [row["execution_status"] for row in outcomes] == ["executed", "executed"]
    assert outcomes[0]["ownership_interval_end_time"] == BASE + timedelta(minutes=15)
    assert outcomes[1]["ownership_interval_start_time"] == BASE + timedelta(minutes=18)


def test_overlapping_terminal_loop_handles_origin_side_approach_and_departure() -> None:
    # Line 208 geometry: destination at 21.0000, passenger origin 110 m east at 21.0016 (<= 250 m).
    # At 21.0040 (~275 m from dest, ~165 m from origin), state is "origin" immediately before "outside"
    # on departure and immediately before "origin_destination" on return.
    first = {
        **_course("loop-1", 1, line="208"),
        "origin_lon": 21.0016,
        "destination_lon": 21.0000,
    }
    second = {
        **_course("loop-2", 2, line="208"),
        "origin_lon": 21.0016,
        "destination_lon": 21.0000,
    }
    pings = [
        # Trip 1: sit at destination/origin_destination (t=-1..0), depart east via origin (t=1) -> outside (t=2..13),
        # return from east via origin (t=14) -> origin_destination (t=15..19).
        _ping(-1, 0.0000, line="208"),
        _ping(0, 0.0016, line="208"),
        _ping(1, 0.0040, line="208"),
        _ping(2, 0.0100, line="208"),
        _ping(13, 0.0100, line="208"),
        _ping(14, 0.0040, line="208"),
        _ping(15, 0.0000, line="208"),
        _ping(17, 0.0000, line="208"),
        _ping(19, 0.0016, line="208"),
        # Trip 2: depart east via origin (t=20) -> outside (t=21..33),
        # return via origin (t=34) -> origin_destination (t=35).
        _ping(20, 0.0040, line="208"),
        _ping(21, 0.0100, line="208"),
        _ping(33, 0.0100, line="208"),
        _ping(34, 0.0040, line="208"),
        _ping(35, 0.0000, line="208"),
    ]
    evidence = _evidence(first, pings) + _evidence(second, pings)
    candidates = [item for item in _evidence(first, pings) if item["candidate_kind"] == "candidate"]
    assert len(candidates) == 2
    # Preceding shared-terminal stay is retained in source_ping_start_time so stop alignment sees origin at t=0.
    assert candidates[0]["origin_event_time"] == BASE - timedelta(minutes=1)
    assert candidates[0]["departure_event_time"] == BASE + timedelta(minutes=2)
    assert candidates[0]["destination_event_time"] == BASE + timedelta(minutes=15)
    assert candidates[1]["origin_event_time"] == BASE + timedelta(minutes=15)

    outcomes = settle_duty([first, second], evidence)
    assert [row["execution_status"] for row in outcomes] == ["executed", "executed"]
    assert outcomes[0]["ownership_interval_end_time"] == BASE + timedelta(minutes=15)
    assert outcomes[1]["ownership_interval_start_time"] == BASE + timedelta(minutes=21)
    assert outcomes[1]["ownership_interval_end_time"] == BASE + timedelta(minutes=35)


def test_overlapping_terminal_loop_handles_destination_side_departure() -> None:
    # Origin at 21.0016, destination at 21.0000; vehicle leaves west via destination-only slice (-0.0025).
    course = {**_course("west-loop", 1, line="208"), "origin_lon": 21.0016, "destination_lon": 21.0000}
    pings = [
        _ping(-1, 0.0016, line="208"),
        _ping(0, 0.0016, line="208"),
        _ping(1, -0.0025, line="208"),
        _ping(2, -0.0100, line="208"),
        _ping(13, -0.0100, line="208"),
        _ping(14, 0.0040, line="208"),
        _ping(15, 0.0000, line="208"),
        _ping(16, 0.0000, line="208"),
    ]
    outcome = settle_duty([course], _evidence(course, pings))[0]

    assert outcome["execution_status"] == "executed"
    assert outcome["ownership_interval_start_time"] == BASE + timedelta(minutes=1)
    assert outcome["ownership_interval_end_time"] == BASE + timedelta(minutes=15)

    # Verify stop_alignment retains Stop 1 (origin) when ownership starts at the destination-only ping.
    semantics = [
        {
            "stop_id": f"s{seq}",
            "stop_group_id": f"g{seq}",
            "stop_sequence": seq,
            "stop_lat": 52.0,
            "stop_lon": lon,
            "arrival_time_seconds": (10 * 3600) + offset * 60,
            "departure_time_seconds": (10 * 3600) + offset * 60,
            "pickup_type": 0,
            "drop_off_type": 0,
            "stop_service_class": "regular",
            "stop_execution_class": "passenger",
            "classification_confidence": "high",
            "classification_reason": "gtfs_passenger_stop",
            "classification_evidence": [],
            "is_passenger_stop": True,
            "are_passenger_boundaries_settled": True,
            "first_passenger_stop_sequence": 1,
            "last_passenger_stop_sequence": 3,
        }
        for seq, lon, offset in ((1, 21.0016, 0), (2, 20.9900, 2), (3, 21.0000, 15))
    ]
    aligned = align_stop_crossings(outcome, semantics, pings)
    assert [row["stop_sequence"] for row in aligned.passenger_arrivals] == [1, 2, 3]


def test_overlapping_terminal_loop_still_aborts_on_origin_dwell_without_destination() -> None:
    course = {**_course("short-loop", 1, line="208"), "origin_lon": 21.0016, "destination_lon": 21.0000}
    # Contiguous outside -> origin return (gap 60 s <= 180 s), then dwells 7 min (> MAX_REVISIT_DWELL_SECONDS)
    # in the origin-only slice before entering origin_destination.
    pings = [
        _ping(0, 0.0000, line="208"),
        _ping(1, 0.0040, line="208"),
        _ping(2, 0.0100, line="208"),
        _ping(7, 0.0100, line="208"),
        _ping(8, 0.0040, line="208"),
        _ping(10, 0.0040, line="208"),
        _ping(12, 0.0040, line="208"),
        _ping(15, 0.0040, line="208"),
        _ping(16, 0.0000, line="208"),
    ]
    candidates = [item for item in _evidence(course, pings) if item["candidate_kind"] == "candidate"]
    assert candidates == []


def _shifted_course(trip_id: str, order: int, start_minutes: int, *, line: str = "E-1") -> dict[str, Any]:
    return {
        **_course(trip_id, order, line=line),
        "scheduled_start_time": BASE + timedelta(minutes=start_minutes),
        "scheduled_end_time": BASE + timedelta(minutes=start_minutes + 15),
    }


def test_split_shift_duty_matches_distinct_am_and_pm_vehicles_including_equal_length_shifts() -> None:
    am1 = _shifted_course("am-1", 1, 0)
    am2 = _shifted_course("am-2", 2, 20)
    # 4 h 25 min garage break between AM end (t=35) and PM start (t=300).
    pm1 = _shifted_course("pm-1", 3, 300)
    pm2 = _shifted_course("pm-2", 4, 320)
    am_pings = [
        _ping(0, 0.0, vehicle="8451", line="E-1"),
        _ping(1, 0.01, vehicle="8451", line="E-1"),
        _ping(2, 0.02, vehicle="8451", line="E-1"),
        _ping(20, 0.0, vehicle="8451", line="E-1"),
        _ping(21, 0.01, vehicle="8451", line="E-1"),
        _ping(22, 0.02, vehicle="8451", line="E-1"),
    ]
    pm_pings = [
        _ping(300, 0.0, vehicle="3400", line="E-1"),
        _ping(301, 0.01, vehicle="3400", line="E-1"),
        _ping(302, 0.02, vehicle="3400", line="E-1"),
        _ping(320, 0.0, vehicle="3400", line="E-1"),
        _ping(321, 0.01, vehicle="3400", line="E-1"),
        _ping(322, 0.02, vehicle="3400", line="E-1"),
    ]
    courses = [am1, am2, pm1, pm2]
    evidence = [
        item for course in courses for item in _evidence(course, am_pings) + _evidence(course, pm_pings)
    ]

    outcomes = settle_duty(courses, evidence)

    assert [(row["trip_id"], row["execution_status"], row["vehicle_number"]) for row in outcomes] == [
        ("am-1", "executed", "8451"),
        ("am-2", "executed", "8451"),
        ("pm-1", "executed", "3400"),
        ("pm-2", "executed", "3400"),
    ]


def test_split_shift_preserves_same_shift_tie_without_blocking_other_shift() -> None:
    am = _shifted_course("am-1", 1, 0)
    pm = _shifted_course("pm-1", 2, 240)
    am_a = [
        _ping(0, 0.0, vehicle="100", line="E-1"),
        _ping(1, 0.01, vehicle="100", line="E-1"),
        _ping(2, 0.02, vehicle="100", line="E-1"),
    ]
    am_b = [
        _ping(0, 0.0, vehicle="200", line="E-1"),
        _ping(1, 0.01, vehicle="200", line="E-1"),
        _ping(2, 0.02, vehicle="200", line="E-1"),
    ]
    pm_c = [
        _ping(240, 0.0, vehicle="300", line="E-1"),
        _ping(241, 0.01, vehicle="300", line="E-1"),
        _ping(242, 0.02, vehicle="300", line="E-1"),
    ]
    courses = [am, pm]
    evidence = [
        item
        for course in courses
        for item in _evidence(course, am_a) + _evidence(course, am_b) + _evidence(course, pm_c)
    ]

    outcomes = settle_duty(courses, evidence)

    assert [(row["trip_id"], row["execution_status"], row["vehicle_number"]) for row in outcomes] == [
        ("am-1", "vehicle_change_signal", None),
        ("pm-1", "executed", "300"),
    ]


def test_sub_two_hour_layover_remains_one_shift_and_garage_break_does_not_mark_skipped() -> None:
    # 90-min gap (t=15..105) stays a single shift: vehicle 100 running 2 courses beats a stray vehicle 200.
    c1 = _shifted_course("c1", 1, 0)
    c2 = _shifted_course("c2", 2, 105)
    c3 = _shifted_course("c3", 3, 125)
    # 3 h garage break before pm (t=140..320); even when the same vehicle 100 returns for PM,
    # unexecuted c3 at the end of AM must not be classified as "skipped" across the garage break.
    pm = _shifted_course("pm", 4, 320)
    v100 = [
        _ping(0, 0.0, vehicle="100", line="E-1"),
        _ping(1, 0.01, vehicle="100", line="E-1"),
        _ping(2, 0.02, vehicle="100", line="E-1"),
        _ping(105, 0.0, vehicle="100", line="E-1"),
        _ping(106, 0.01, vehicle="100", line="E-1"),
        _ping(107, 0.02, vehicle="100", line="E-1"),
        _ping(320, 0.0, vehicle="100", line="E-1"),
        _ping(321, 0.01, vehicle="100", line="E-1"),
        _ping(322, 0.02, vehicle="100", line="E-1"),
    ]
    v200 = [
        _ping(105, 0.0, vehicle="200", line="E-1"),
        _ping(106, 0.01, vehicle="200", line="E-1"),
        _ping(107, 0.02, vehicle="200", line="E-1"),
    ]
    courses = [c1, c2, c3, pm]
    evidence = [item for course in courses for item in _evidence(course, v100) + _evidence(course, v200)]

    outcomes = settle_duty(courses, evidence)

    assert [(row["trip_id"], row["execution_status"], row["vehicle_number"]) for row in outcomes] == [
        ("c1", "executed", "100"),
        ("c2", "executed", "100"),
        ("c3", "uncertain", None),
        ("pm", "executed", "100"),
    ]


def test_mid_shift_vehicle_swap_recovers_both_halves_including_overlapping_relief_handoff() -> None:
    # Vehicle 100 runs c1 and delayed c2 (finishing at t=43); relief vehicle 200 departs on time for c3 at t=40.
    c1, c2, c3, c4 = (
        _shifted_course("c1", 1, 0),
        _shifted_course("c2", 2, 20),
        _shifted_course("c3", 3, 40),
        _shifted_course("c4", 4, 60),
    )
    v100 = [
        _ping(0, 0.0, vehicle="100", line="E-1"),
        _ping(1, 0.01, vehicle="100", line="E-1"),
        _ping(15, 0.02, vehicle="100", line="E-1"),
        _ping(25, 0.0, vehicle="100", line="E-1"),
        _ping(26, 0.01, vehicle="100", line="E-1"),
        _ping(43, 0.02, vehicle="100", line="E-1"),
    ]
    v200 = [
        _ping(39, 0.0, vehicle="200", line="E-1"),
        _ping(40, 0.01, vehicle="200", line="E-1"),
        _ping(55, 0.02, vehicle="200", line="E-1"),
        _ping(60, 0.0, vehicle="200", line="E-1"),
        _ping(61, 0.01, vehicle="200", line="E-1"),
        _ping(75, 0.02, vehicle="200", line="E-1"),
    ]
    courses = [c1, c2, c3, c4]
    evidence = [item for course in courses for item in _evidence(course, v100) + _evidence(course, v200)]

    outcomes = settle_duty(courses, evidence)

    assert [(row["trip_id"], row["execution_status"], row["vehicle_number"]) for row in outcomes] == [
        ("c1", "executed", "100"),
        ("c2", "executed", "100"),
        ("c3", "executed", "200"),
        ("c4", "executed", "200"),
    ]


def test_mid_shift_swap_rejects_vehicle_ping_pong_across_skipped_course() -> None:
    # Vehicle 100 runs c1 and c3 (skipping c2); stray vehicle 200 on c2 must not trigger 100 -> 200 -> 100.
    c1, c2, c3 = _shifted_course("c1", 1, 0), _shifted_course("c2", 2, 20), _shifted_course("c3", 3, 40)
    v100 = [
        _ping(0, 0.0, vehicle="100", line="E-1"),
        _ping(1, 0.01, vehicle="100", line="E-1"),
        _ping(2, 0.02, vehicle="100", line="E-1"),
        _ping(40, 0.0, vehicle="100", line="E-1"),
        _ping(41, 0.01, vehicle="100", line="E-1"),
        _ping(42, 0.02, vehicle="100", line="E-1"),
    ]
    v200 = [
        _ping(20, 0.0, vehicle="200", line="E-1"),
        _ping(21, 0.01, vehicle="200", line="E-1"),
        _ping(22, 0.02, vehicle="200", line="E-1"),
    ]
    courses = [c1, c2, c3]
    evidence = [item for course in courses for item in _evidence(course, v100) + _evidence(course, v200)]

    outcomes = settle_duty(courses, evidence)

    assert [(row["trip_id"], row["execution_status"], row["vehicle_number"]) for row in outcomes] == [
        ("c1", "executed", "100"),
        ("c2", "missed", None),
        ("c3", "executed", "100"),
    ]


def test_single_vehicle_path_beats_equal_count_swapped_path_even_with_worse_timing() -> None:
    c1, c2 = _shifted_course("c1", 1, 0), _shifted_course("c2", 2, 20)
    # Vehicle 100 runs both courses 5 min late; vehicle 200 runs only c2 exactly on time.
    v100 = [
        _ping(4, 0.0, vehicle="100", line="E-1"),
        _ping(5, 0.01, vehicle="100", line="E-1"),
        _ping(15, 0.02, vehicle="100", line="E-1"),
        _ping(24, 0.0, vehicle="100", line="E-1"),
        _ping(25, 0.01, vehicle="100", line="E-1"),
        _ping(35, 0.02, vehicle="100", line="E-1"),
    ]
    v200 = [
        _ping(19, 0.0, vehicle="200", line="E-1"),
        _ping(20, 0.01, vehicle="200", line="E-1"),
        _ping(30, 0.02, vehicle="200", line="E-1"),
    ]
    courses = [c1, c2]
    evidence = [item for course in courses for item in _evidence(course, v100) + _evidence(course, v200)]

    outcomes = settle_duty(courses, evidence)

    assert [(row["trip_id"], row["execution_status"], row["vehicle_number"]) for row in outcomes] == [
        ("c1", "executed", "100"),
        ("c2", "executed", "100"),
    ]


def test_mid_shift_swap_marks_only_ambiguous_handoff_course_as_vehicle_change_signal() -> None:
    # Vehicle 100 covers c1+c2 on time; vehicle 200 covers c2+c3 on time -> c2 is tied, c1 and c3 are settled.
    c1, c2, c3 = _shifted_course("c1", 1, 0), _shifted_course("c2", 2, 20), _shifted_course("c3", 3, 40)
    v100 = [
        _ping(-1, 0.0, vehicle="100", line="E-1"),
        _ping(0, 0.01, vehicle="100", line="E-1"),
        _ping(10, 0.02, vehicle="100", line="E-1"),
        _ping(19, 0.0, vehicle="100", line="E-1"),
        _ping(20, 0.01, vehicle="100", line="E-1"),
        _ping(30, 0.02, vehicle="100", line="E-1"),
    ]
    v200 = [
        _ping(19, 0.0, vehicle="200", line="E-1"),
        _ping(20, 0.01, vehicle="200", line="E-1"),
        _ping(30, 0.02, vehicle="200", line="E-1"),
        _ping(39, 0.0, vehicle="200", line="E-1"),
        _ping(40, 0.01, vehicle="200", line="E-1"),
        _ping(50, 0.02, vehicle="200", line="E-1"),
    ]
    courses = [c1, c2, c3]
    evidence = [item for course in courses for item in _evidence(course, v100) + _evidence(course, v200)]

    outcomes = settle_duty(courses, evidence)

    assert [(row["trip_id"], row["execution_status"], row["vehicle_number"]) for row in outcomes] == [
        ("c1", "executed", "100"),
        ("c2", "vehicle_change_signal", None),
        ("c3", "executed", "200"),
    ]


def test_same_vehicle_close_traversals_do_not_emit_vehicle_change_signal() -> None:
    course = _shifted_course("c1", 1, 0)
    pings = [_ping(0, 0.0, line="E-1"), _ping(1, 0.01, line="E-1"), _ping(2, 0.02, line="E-1")]
    template = next(item for item in _evidence(course, pings) if item["candidate_kind"] == "candidate")
    first = {
        **template,
        "traversal_id": "same-veh-a",
        "departure_event_time": BASE + timedelta(seconds=10),
        "destination_event_time": BASE + timedelta(minutes=10),
    }
    second = {
        **template,
        "traversal_id": "same-veh-b",
        "departure_event_time": BASE + timedelta(seconds=20),
        "destination_event_time": BASE + timedelta(minutes=10, seconds=10),
    }

    outcome = settle_duty([course], [first, second])[0]

    assert outcome["execution_status"] == "executed"
    assert outcome["vehicle_number"] == "100"
