# ruff: noqa: PLR2004 - literal seconds and counts are behavioral expectations
"""Arrive-by searches: a strict late-case deadline, latest departure first."""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from html import unescape
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import duckdb
import pytest

from tests.test_planner import DAY, _client, _write_artifact
from ztm_frontend import planner

if TYPE_CHECKING:
    from datetime import date
    from pathlib import Path

ENDPOINTS = {"from": "1001", "to": "2002"}


def _write_day(path: Path) -> None:
    """The planner fixture without its night bus, which would hold any morning deadline hours early."""
    _write_artifact(path)
    with duckdb.connect(str(path)) as connection:
        connection.execute("delete from planner_stop where trip_key = 7")
        connection.execute("delete from planner_trip where trip_key = 7")


def _add_metro(path: Path, trips: list[tuple[int, date, int, int]]) -> None:
    """Łomianki to Marymont trips without any delay spread: (trip key, service date, departure, arrival)."""
    with duckdb.connect(str(path)) as connection:
        for key, day, depart, arrive in trips:
            connection.execute(
                "insert into planner_trip values (?, ?, 'metro', 'M9', 'Marymont', null, null, null)", [key, day]
            )
            for sequence, (stop, group, at, margin) in enumerate(
                [("100103", "1001", depart, 0), ("200201", "2002", arrive, None)]
            ):
                connection.execute(
                    "insert into planner_stop values (?, ?, ?, ?, 'Stop', ?, 0, 0, ?, ?, ?, true, null)",
                    [key, sequence, stop, group, at, margin, float(at - depart), at],
                )


def _page(path: Path, now: datetime | None = None, **args: str) -> dict[str, Any]:
    today = now.date() if now else DAY
    return planner.get_page(path, {"mode": "arrive", "date": str(DAY), **ENDPOINTS, **args}, today, 0, now)


def _leaves(page: dict[str, Any]) -> list[str]:
    return [planner.clock(card["leave_by"]) for card in page["results"]]


def test_deadline_is_held_by_the_late_case_arrival(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_day(path)
    # The 07:30 bus usually arrives at 07:56 but may take until 08:03.
    assert _leaves(_page(path, time="08:03")) == ["07:29"]
    missed = _page(path, time="08:02")
    assert missed["missed"]
    assert _leaves(missed) == ["07:29"]  # offered as the earliest arrival, not as holding the deadline
    # Latest departure first.
    page = _page(path, time="09:00")
    assert _leaves(page) == ["08:30", "07:29"]
    assert not page["missed"]
    assert page["earlier_before"] is None  # nothing left to page to


def test_today_never_offers_a_departure_in_the_past(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_artifact(path)
    now = datetime(DAY.year, DAY.month, DAY.day, 7, 40, tzinfo=ZoneInfo("Europe/Warsaw"))
    assert _leaves(_page(path, now, time="09:00")) == ["08:30"]
    late = _page(path, now, time="08:10")
    assert late["missed"]
    assert _leaves(late) == ["08:30"]
    # The deadline has passed.
    assert _leaves(_page(path, now, time="07:00")) == ["08:30"]


def test_earlier_pages_keep_the_deadline_and_skip_nothing(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_artifact(path)
    departs = [12 * 3600 + 600 * i for i in range(13)]
    trips = [(500 + i, DAY, d, d + 900) for i, d in enumerate(departs)]
    # Two leave in 13:10, where the first page ends; both usually arrive in the same minute.
    departs.append(13 * 3600 + 630)
    trips.append((600, DAY, departs[-1], departs[-1] + 880))
    _add_metro(path, trips)
    page, seen, pages = _page(path, time="15:00"), [], 0
    while True:
        assert page["time"] == "15:00"
        seen += [card["depart"] for card in page["results"]]
        pages += 1
        if page["earlier_before"] is None or pages == 10:
            break
        page = _page(path, time="15:00", before=page["earlier_before"])
    assert pages < 10
    assert set(departs) <= set(seen)
    minutes = [depart // 60 for depart in seen]
    assert minutes == sorted(minutes, reverse=True)


def test_deadline_after_midnight_uses_the_evening_before(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_artifact(path)
    next_day = DAY + timedelta(days=1)
    evening = 23 * 3600
    # The 23:50 trip ends before midnight, so only DAY's network has it.
    _add_metro(path, [(600, DAY, evening + 2400, evening + 3000), (601, next_day, 600, 1200)])
    page = _page(path, date=str(next_day), time="00:15")
    assert _leaves(page)[0] == "23:40"
    assert (page["day"], page["trip_day"]) == (next_day, DAY)
    assert _leaves(_page(path, date=str(next_day), time="00:20"))[:2] == ["00:10", "23:40"]
    # Paging back over midnight, and the clock as it is now on that evening.
    assert _leaves(_page(path, date=str(next_day), time="00:20", before="00:10"))[0] == "23:40"
    assert _leaves(_page(path, date=str(next_day), time="00:20", before="23:40"))[:1] != ["23:40"]
    now = datetime(DAY.year, DAY.month, DAY.day, 23, 45, tzinfo=ZoneInfo("Europe/Warsaw"))
    assert _leaves(_page(path, now, date=str(next_day), time="00:20")) == ["00:10"]


def test_page_links_and_form_keep_the_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _client(tmp_path, monkeypatch)
    _add_metro(
        tmp_path / "planner" / "planner.duckdb",
        [(500 + i, DAY, 43_200 + 600 * i, 44_100 + 600 * i) for i in range(12)],
    )
    url = "/planner?date=2026-09-23&mode=arrive&time=15:00&from=1001&to=2002"
    html = client.get(url).get_data(as_text=True)
    assert '<option value="arrive" selected>Arrive by</option>' in html
    assert "mode=arrive" in next(link for link in re.findall(r'href="([^"]+)"', html) if "lang=pl" in link)
    (earlier,) = re.findall(r'<a class="pl-more" href="([^"]+)">Earlier routes', html)
    assert "Later routes" not in html  # nothing later holds the deadline
    query = parse_qs(urlsplit(unescape(earlier)).query)
    assert (query["mode"], query["time"], query["before"]) == (["arrive"], ["15:00"], ["13:00"])
    second = client.get(unescape(earlier)).get_data(as_text=True)
    (later,) = re.findall(r'<a class="pl-more" href="([^"]+)">Later routes', second)
    assert "before" not in parse_qs(urlsplit(unescape(later)).query)


def test_missed_deadline_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _client(tmp_path, monkeypatch)
    artifact = tmp_path / "planner" / "planner.duckdb"
    artifact.unlink()
    _write_day(artifact)
    url = "/planner/results?date=2026-09-23&mode=arrive&from={origin}&to=2002&time={time}"
    html = client.get(url.format(origin="1001", time="08:02")).get_data(as_text=True)
    assert "safely make it by 08:02. Earliest arrival:" in html
    assert html.count('class="pl-card') == 1
    # No connection at all, before the deadline or after it.
    assert "arriving by 08:02" in client.get(url.format(origin="4004", time="08:02")).get_data(as_text=True)


@pytest.mark.parametrize("mode", ["", "&mode=depart", "&mode=nonsense"])
def test_other_modes_search_by_departure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    client = _client(tmp_path, monkeypatch)
    plain = client.get("/planner/results?date=2026-09-23&time=07:00&from=1001&to=2002").get_data(as_text=True)
    assert (
        client.get(f"/planner/results?date=2026-09-23&time=07:00&from=1001&to=2002{mode}").get_data(as_text=True)
        == plain
    )
    assert "mode=" not in plain
