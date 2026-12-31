"""Offline golden regression tests against recorded Warsaw GPS and stripped GTFS fixtures.

Each fixture under ``tests/fixtures/golden/<case>/`` contains:
- ``case.json``: processing date, pinned stripped GTFS snapshot ID, and source metadata
- ``gtfs.zip``: stripped real Warsaw GTFS subset for one duty
- ``gps/``: recorded raw Warsaw GPS Parquet rows (``raw-gps-v1``)
- ``expected.json``: deterministic golden matcher outputs (summary counts, duty
  executions, trip facts, and per-stop arrival times/statuses)

To regenerate golden files after an intentional matcher change:

    cd matcher && UPDATE_MATCHER_GOLDENS=1 uv run pytest tests/test_golden_real_gps.py
    git diff matcher/tests/fixtures/golden/
"""

from __future__ import annotations

import difflib
import json
import os
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from ztm_matcher import ReconstructionRun, RunConfig

GOLDEN_ROOT = Path(__file__).parent / "fixtures" / "golden"
UPDATE_ENV_VAR = "UPDATE_MATCHER_GOLDENS"
SUMMARY_METRIC_KEYS = (
    "input_rows",
    "normalized_rows",
    "schedule_rows",
    "duty_execution_status_counts",
    "accepted_fact_executions",
    "operational_stop_crossings",
    "passenger_stop_arrivals",
    "stop_alignment_missing_stops",
    "stop_alignment_ambiguous_trips",
    "reconstruction_trip_facts",
    "reconstruction_stop_arrivals",
    "reconstruction_expected_stop_events",
)


def _discover_cases() -> list[Path]:
    return sorted(path.parent for path in GOLDEN_ROOT.glob("*/case.json"))


def _iso_utc(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _iso_date(value: date | None) -> str | None:
    return None if value is None else value.isoformat()


def _run_golden_case(case_dir: Path, tmp_path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    case = json.loads((case_dir / "case.json").read_text(encoding="utf-8"))
    output_dir = tmp_path / case["name"]
    config = RunConfig(
        processing_date=date.fromisoformat(case["processing_date"]),
        snapshot_id=case["snapshot_id"],
        gps_root=case_dir / "gps",
        gtfs_zip=case_dir / "gtfs.zip",
        output_dir=output_dir,
        metrics_json=output_dir / "metrics.json",
        memory_limit="256MB",
        temp_limit="64MB",
        allow_missing_hours=True,
        include_prior_gps=bool(case["include_prior_gps"]),
    )
    with ReconstructionRun(config) as run:
        result = run.prepare()

    metrics = result["metrics"]
    executions = pq.read_table(output_dir / "duty_execution.parquet").to_pylist()
    executions.sort(key=lambda row: (row["service_date"], row["duty_chain_id"], row["trip_order"], row["trip_id"]))

    trip_facts = pq.read_table(output_dir / "reconstruction_trip_facts.parquet").to_pylist()
    trip_facts.sort(key=lambda row: (row["service_date"], row["trip_id"], row["vehicle_number"]))

    expected_events = pq.read_table(output_dir / "reconstruction_expected_stop_events.parquet").to_pylist()
    expected_events.sort(
        key=lambda row: (row["service_date"], row["trip_id"], row["vehicle_number"], row["stop_sequence"])
    )

    stop_events: dict[str, list[dict[str, Any]]] = {}
    for row in expected_events:
        entry: dict[str, Any] = {
            "stop_sequence": row["stop_sequence"],
            "stop_id": row["stop_id"],
            "stop_service_class": row["stop_service_class"],
            "observation_status": row["observation_status"],
            "source_gps_date": _iso_date(row["source_gps_date"]),
            "actual_arrival_time": _iso_utc(row["actual_arrival_time"]),
            "delay_seconds": row["delay_seconds"],
        }
        if row["uncertainty_evidence"]:
            entry["uncertainty_evidence"] = list(row["uncertainty_evidence"])
        stop_events.setdefault(row["trip_id"], []).append(entry)

    snapshot: dict[str, Any] = {
        "summary": {key: metrics[key] for key in SUMMARY_METRIC_KEYS},
        "duty_execution": [
            {
                "trip_order": row["trip_order"],
                "service_date": _iso_date(row["service_date"]),
                "trip_id": row["trip_id"],
                "line": row["line"],
                "brigade": row["brigade"],
                "mode": row["mode"],
                "execution_status": row["execution_status"],
                "confidence": row["confidence"],
                "execution_reason": row["execution_reason"],
                "execution_evidence": list(row["execution_evidence"]),
                "vehicle_number": row["vehicle_number"],
                "ownership_interval_start_time": _iso_utc(row["ownership_interval_start_time"]),
                "ownership_interval_end_time": _iso_utc(row["ownership_interval_end_time"]),
            }
            for row in executions
        ],
        "trip_facts": [
            {
                "service_date": _iso_date(row["service_date"]),
                "trip_id": row["trip_id"],
                "vehicle_number": row["vehicle_number"],
                "trip_quality": row["trip_quality"],
                "quality_flags": list(row["quality_flags"]),
                "service_observation_class": row["service_observation_class"],
                "service_observation_flags": list(row["service_observation_flags"]),
                "passenger_stops_detected": row["passenger_stops_detected"],
                "passenger_stops_expected": row["passenger_stops_expected"],
                "optional_passenger_stops_detected": row["optional_passenger_stops_detected"],
                "optional_passenger_stops_expected": row["optional_passenger_stops_expected"],
                "start_delay_seconds": row["start_delay_seconds"],
                "end_delay_seconds": row["end_delay_seconds"],
                "actual_start_time": _iso_utc(row["actual_start_time"]),
                "actual_end_time": _iso_utc(row["actual_end_time"]),
                "is_first_stop_observed": row["is_first_stop_observed"],
                "is_last_stop_observed": row["is_last_stop_observed"],
                "max_stop_sequence_gap": row["max_stop_sequence_gap"],
                "max_ping_gap_seconds": row["max_ping_gap_seconds"],
            }
            for row in trip_facts
        ],
        "stop_events": stop_events,
    }
    return case, snapshot


def _format_golden_json(snapshot: dict[str, Any]) -> str:
    """Serialize golden JSON with one compact line per stop event for scannable diffs."""
    lines = ["{"]
    for key in ("summary", "duty_execution", "trip_facts"):
        rendered = json.dumps(snapshot[key], indent=2, ensure_ascii=False)
        indented = "\n".join(f"  {line}" if index else line for index, line in enumerate(rendered.splitlines()))
        lines.append(f'  "{key}": {indented},')

    lines.append('  "stop_events": {')
    stop_items = list(snapshot["stop_events"].items())
    for trip_index, (trip_id, events) in enumerate(stop_items):
        trip_comma = "," if trip_index + 1 < len(stop_items) else ""
        lines.append(f"    {json.dumps(trip_id, ensure_ascii=False)}: [")
        for event_index, event in enumerate(events):
            event_comma = "," if event_index + 1 < len(events) else ""
            lines.append(f"      {json.dumps(event, ensure_ascii=False)}{event_comma}")
        lines.append(f"    ]{trip_comma}")
    lines.append("  }")
    lines.append("}")
    return "\n".join(lines) + "\n"


def _unified_diff(expected_text: str, actual_text: str, case_name: str, *, max_lines: int = 120) -> str:
    diff = list(
        difflib.unified_diff(
            expected_text.splitlines(),
            actual_text.splitlines(),
            fromfile=f"expected/{case_name}/expected.json",
            tofile=f"actual/{case_name}/expected.json",
            lineterm="",
            n=2,
        )
    )
    if len(diff) > max_lines:
        omitted = len(diff) - max_lines
        diff = [*diff[:max_lines], f"... ({omitted} more diff lines truncated)"]
    return "\n".join(diff)


GOLDEN_CASES = _discover_cases()


@pytest.fixture(scope="module")
def golden_runs(tmp_path_factory: pytest.TempPathFactory) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
    """Run ReconstructionRun once per fixture for both golden diff and invariant assertions."""
    root = tmp_path_factory.mktemp("golden-real-gps")
    return {case_dir.name: _run_golden_case(case_dir, root) for case_dir in GOLDEN_CASES}


def test_golden_fixtures_are_discovered() -> None:
    assert [path.name for path in GOLDEN_CASES] == [
        "all_request_night_bus_n01",
        "circular_loop_bus_208",
        "loop_revisit_bus_502",
        "mid_shift_swap_bus_114",
        "split_shift_tram_11",
        "tram_gps_gaps_tram_33",
    ]


@pytest.mark.parametrize("case_dir", GOLDEN_CASES, ids=lambda path: path.name)
def test_golden_real_gps_regression(
    case_dir: Path,
    golden_runs: dict[str, tuple[dict[str, Any], dict[str, Any]]],
) -> None:
    case, actual = golden_runs[case_dir.name]
    actual_text = _format_golden_json(actual)
    assert json.loads(actual_text) == actual

    expected_path = case_dir / "expected.json"
    if os.environ.get(UPDATE_ENV_VAR) == "1":
        expected_path.write_text(actual_text, encoding="utf-8")
        return

    assert expected_path.is_file(), (
        f"Missing golden file {expected_path}. "
        f"Run `UPDATE_MATCHER_GOLDENS=1 uv run pytest tests/test_golden_real_gps.py` to generate it."
    )
    expected_text = expected_path.read_text(encoding="utf-8")
    if actual_text != expected_text:
        diff = _unified_diff(expected_text, actual_text, case["name"])
        pytest.fail(
            f"Golden output diverged for {case['name']} ({case['description']}).\n"
            f"If intentional, regenerate with `{UPDATE_ENV_VAR}=1 uv run pytest tests/test_golden_real_gps.py`.\n\n"
            f"{diff}"
        )


def test_golden_real_gps_scenario_invariants(
    golden_runs: dict[str, tuple[dict[str, Any], dict[str, Any]]],
) -> None:
    """Guard the core real-GPS edge-case invariants directly alongside full golden diffs."""
    snapshots = {name: snap for name, (_, snap) in golden_runs.items()}

    # Every real-GPS duty keeps 0 false stop-alignment ambiguities under 10 s jitter (#256).
    for name, snap in snapshots.items():
        assert snap["summary"]["stop_alignment_ambiguous_trips"] == 0, name

    # Mid-shift vehicle swap within a single continuous shift (#274): 5438 (1..8) -> 6226 (9..13).
    swap = snapshots["mid_shift_swap_bus_114"]
    assert swap["summary"]["duty_execution_status_counts"] == {"executed": 13}
    assert [row["vehicle_number"] for row in swap["duty_execution"]] == ["5438"] * 8 + ["6226"] * 5

    # Split-shift tram duty across >= 2 h break (#270): AM 4269 (1..2), PM 4271 (3..6), 100% stops detected.
    split = snapshots["split_shift_tram_11"]
    assert split["summary"]["duty_execution_status_counts"] == {"executed": 6}
    assert [row["vehicle_number"] for row in split["duty_execution"]] == ["4269"] * 2 + ["4271"] * 4
    assert all(row["trip_quality"] == "complete" for row in split["trip_facts"])

    # Overlapping-terminal circular loop (#268): 19/19 executed loops complete, 3 skipped, 0 broken.
    circular = snapshots["circular_loop_bus_208"]
    assert circular["summary"]["duty_execution_status_counts"] == {"executed": 19, "skipped": 3}
    assert all(row["trip_quality"] == "complete" for row in circular["trip_facts"])

    # Scheduled origin terminal loop revisit at Metro Politechnika (#259, #267).
    revisit = snapshots["loop_revisit_bus_502"]
    assert revisit["summary"]["duty_execution_status_counts"] == {"executed": 4}
    assert all(row["trip_quality"] == "complete" for row in revisit["trip_facts"])
    # Origin-loop trips 1 & 3 retain true first departure (<= 30 s delay, not clipped ~3 min late).
    assert revisit["trip_facts"][0]["start_delay_seconds"] <= 30
    assert revisit["trip_facts"][2]["start_delay_seconds"] <= 30

    # Cross-midnight all-request night duty (#273, #267, #255): trip 2413 evaluates all 69 request stops.
    night = snapshots["all_request_night_bus_n01"]
    assert night["summary"]["duty_execution_status_counts"] == {"executed": 4}
    assert all(row["trip_quality"] == "complete" for row in night["trip_facts"])
    all_request_trip = next(row for row in night["trip_facts"] if row["trip_id"] == "2026-12-21:N01:PcS:1:2413")
    assert all_request_trip["passenger_stops_expected"] == 69
    assert all_request_trip["passenger_stops_detected"] == 69
    assert all_request_trip["optional_passenger_stops_expected"] == 69
    assert all_request_trip["optional_passenger_stops_detected"] == 69
    night_gps_dates = {
        event["source_gps_date"]
        for events in night["stop_events"].values()
        for event in events
        if event["source_gps_date"] is not None
    }
    assert night_gps_dates == {"2026-12-21", "2026-12-22"}

    # Real tram duty with multi-minute GPS gaps (#256): mixed complete, partial, and uncertain outcomes.
    tram_gaps = snapshots["tram_gps_gaps_tram_33"]
    assert tram_gaps["summary"]["duty_execution_status_counts"] == {"executed": 5, "uncertain": 1}
    assert {row["trip_quality"] for row in tram_gaps["trip_facts"]} == {"complete", "partial"}
    assert max(row["max_ping_gap_seconds"] for row in tram_gaps["trip_facts"]) >= 300
