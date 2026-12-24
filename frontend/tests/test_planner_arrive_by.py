# ruff: noqa: PLR2004 - literal seconds and counts are behavioral expectations
"""Arrive-by searches with a strict late-case deadline, and browsing the whole list in both modes."""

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


def _follow(path: Path, page: dict[str, Any], way: str, now: datetime | None = None) -> dict[str, Any]:
    return _page(path, now, **page["mode_args"] or {"mode": "depart"}, **page["links"][way])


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
    page = _page(path, time="09:00")
    assert _leaves(page) == ["07:29", "08:30"]  # by departure, like every list
    assert not page["missed"]
    assert "earlier" not in page["links"]  # nothing left to page to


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


@pytest.mark.parametrize("mode", ["arrive", "depart"])
def test_the_whole_list_can_be_browsed_both_ways(tmp_path: Path, mode: str) -> None:
    path = tmp_path / "planner.duckdb"
    _write_day(path)
    departs = [12 * 3600 + 600 * i for i in range(30)]  # 12:00-16:50, a page every hour
    trips = [(500 + i, DAY, d, d + 900) for i, d in enumerate(departs)]
    # Two leave in 13:10, both usually arriving in the same minute.
    departs.append(13 * 3600 + 630)
    trips.append((600, DAY, departs[-1], departs[-1] + 880))
    _add_metro(path, trips)
    opened = _page(path, mode=mode, time="14:12")
    seen: set[int] = set()
    for way in ("earlier", "later"):
        page, previous = opened, None
        for _ in range(12):
            leaves = [card["depart"] for card in page["results"]]
            assert [d // 60 for d in leaves] == sorted(d // 60 for d in leaves)
            if previous and leaves:
                # The next page adjoins this one, repeating at most the minute they share.
                before, after = (leaves, previous) if way == "earlier" else (previous, leaves)
                assert before[-1] // 60 <= after[0] // 60
            seen.update(leaves)
            # What the form says stays true of every card.
            limit = planner.parse_clock(page["time"], 0)
            for card in page["results"]:
                assert card["arrive_by"] <= limit if mode == "arrive" else card["leave_by"] >= limit
            previous = leaves
            if way not in page["links"]:
                break
            page = _follow(path, page, way)
        else:
            pytest.fail("browsing never ended")
    assert set(departs) <= seen


def test_later_leaves_the_deadline_only_after_its_last_journey(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_day(path)
    _add_metro(path, [(500 + i, DAY, 43_200 + 600 * i, 44_100 + 600 * i) for i in range(30)])
    page = _page(path, time="15:00")
    assert _leaves(page) == ["13:50", "14:00", "14:10", "14:20", "14:30", "14:40"]
    assert page["beyond"]
    back = _follow(path, page, "earlier")
    assert _leaves(back)[-1] == "13:40"
    assert (back["time"], back["beyond"]) == ("15:00", False)
    again = _follow(path, back, "later")
    assert _leaves(again) == _leaves(page)
    assert (again["time"], again["beyond"]) == ("15:00", True)
    past = _follow(path, again, "later")
    assert _leaves(past) == ["14:50", "15:00", "15:10", "15:20", "15:30", "15:40"]
    assert past["time"] == "15:55"  # the form follows, so the cards still hold the time it shows


def test_deadline_after_midnight_uses_the_evening_before(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_artifact(path)
    next_day = DAY + timedelta(days=1)
    evening = 23 * 3600
    # The 23:40 trip ends before midnight, so only DAY's network has it.
    _add_metro(path, [(600, DAY, evening + 2400, evening + 3000), (601, next_day, 600, 1200)])
    page = _page(path, date=str(next_day), time="00:15")
    assert _leaves(page)[-1] == "23:40"
    assert (page["day"], page["trip_day"]) == (next_day, DAY)
    page = _page(path, date=str(next_day), time="00:20")
    assert _leaves(page)[-2:] == ["23:40", "00:10"]
    assert _leaves(_page(path, date=str(next_day), time="00:20", before=f"{next_day}T00:10"))[-1] == "23:40"
    assert "23:40" not in _leaves(_page(path, date=str(next_day), time="00:20", before=f"{DAY}T23:40"))
    # Searched that evening, nothing earlier than now.
    now = datetime(DAY.year, DAY.month, DAY.day, 23, 45, tzinfo=ZoneInfo("Europe/Warsaw"))
    page = _page(path, now, date=str(next_day), time="00:20")
    assert _leaves(page) == ["00:10"]
    # A departure search goes back over midnight too, and the form's date with it.
    back = _follow(path, _page(path, mode="depart", date=str(next_day), time="00:05"), "earlier")
    assert _leaves(back)[-1] == "23:40"
    assert back["day"] == DAY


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
    # Earlier above the cards, later below them.
    links = re.findall(r'<a class="pl-more" href="([^"]+)">([^<]+)', html)
    assert [text for _, text in links] == ["Earlier routes", "Later routes, arriving after 15:00"]
    first, *_, last = (html.index(mark) for mark in ("Earlier routes", 'id="pl-card-', "Later routes"))
    assert first < html.index('id="pl-card-') < last
    query = parse_qs(urlsplit(unescape(links[0][0])).query)
    assert (query["mode"], query["time"], query["before"]) == (["arrive"], ["15:00"], ["2026-09-23T13:00"])
    assert client.get(unescape(links[0][0])).get_data(as_text=True).count('class="pl-card') == 6
    # Damaged page boundaries fall back to the search itself.
    assert client.get(url + "&before=nonsense").get_data(as_text=True).count('class="pl-card') == 6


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


def test_stops_carry_their_place_on_the_map(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _client(tmp_path, monkeypatch)
    html = client.get("/planner?date=2026-09-23&time=07:00&from=1001&to=4004").get_data(as_text=True)
    # The middle of the stop's posts; the stop itself stays the endpoint, not these coordinates.
    assert 'data-at-lat="52.3305" data-at-lon="20.9205"' in html
    assert 'data-at-lat="52.23" data-at-lon="21.01"' in html
    assert re.search(r'name="from_lat" value="" disabled', html)
    assert 'data-stop-id="4004" data-at-lat="52.23"' in client.get("/planner/suggest/to?q_to=centrum").get_data(
        as_text=True
    )


@pytest.mark.parametrize("mode", ["", "&mode=depart", "&mode=nonsense"])
def test_other_modes_search_by_departure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    client = _client(tmp_path, monkeypatch)
    plain = client.get("/planner/results?date=2026-09-23&time=07:00&from=1001&to=2002").get_data(as_text=True)
    assert (
        client.get(f"/planner/results?date=2026-09-23&time=07:00&from=1001&to=2002{mode}").get_data(as_text=True)
        == plain
    )
    assert "mode=" not in plain
