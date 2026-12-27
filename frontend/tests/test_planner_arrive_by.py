# ruff: noqa: PLR2004 - literal seconds and counts are behavioral expectations
"""Lists around the best card, arrive-by searches with a strict late-case deadline, and growing either end."""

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
from ztm_frontend import planner, planner_text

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


def _best(page: dict[str, Any]) -> str:
    (card,) = [card for card in page["results"] if card["best"]]
    return planner.clock(card["leave_by"])


def _crossing(page: dict[str, Any]) -> str | None:
    """The first card past the time asked for."""
    return next((planner.clock(card["leave_by"]) for card in page["results"] if card.get("crossing")), None)


def _leaves(page: dict[str, Any]) -> list[str]:
    return [planner.clock(card["leave_by"]) for card in page["results"]]


def _write_departures(path: Path) -> None:
    """A trip every 10 minutes, 12:00-16:50, each taking 15."""
    _write_day(path)
    _add_metro(path, [(500 + i, DAY, 43_200 + 600 * i, 44_100 + 600 * i) for i in range(30)])


def test_best_card_is_in_the_middle(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_departures(path)
    page = _page(path, mode="depart", time="14:05")
    assert _leaves(page) == ["13:40", "13:50", "14:00", "14:10", "14:20", "14:30", "14:40"]
    assert (_best(page), _crossing(page)) == ("14:10", "14:10")  # the first to arrive
    page = _page(path, time="15:00")
    assert _leaves(page) == ["14:10", "14:20", "14:30", "14:40", "14:50", "15:00", "15:10"]
    assert (_best(page), _crossing(page)) == ("14:40", "14:50")  # the last to leave that holds the deadline
    # At the ends of the day's service the list fills up from the other side.
    page = _page(path, mode="depart", time="16:35")
    assert (len(page["results"]), _best(page)) == (7, "16:40")
    assert set(page["grow"]) == {"earlier"}


def test_deadline_is_held_by_the_late_case_arrival(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_day(path)
    # The 07:30 bus usually arrives at 07:56 but may take until 08:03.
    page = _page(path, time="08:03")
    assert (_leaves(page), _best(page), _crossing(page)) == (["07:29", "08:30"], "07:29", "08:30")
    missed = _page(path, time="08:02")
    assert missed["missed"]
    assert _best(missed) == "07:29"  # offered as the earliest arrival, not as holding the deadline
    page = _page(path, time="09:00")
    assert (_leaves(page), _best(page), _crossing(page)) == (["07:29", "08:30"], "08:30", None)
    assert not page["missed"]
    assert page["grow"] == {}


def test_today_shows_departures_in_the_past_only_when_asked(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_departures(path)
    now = datetime(DAY.year, DAY.month, DAY.day, 14, 5, tzinfo=ZoneInfo("Europe/Warsaw"))
    page = _page(path, now, time="14:40")
    assert (_leaves(page)[0], _best(page)) == ("14:10", "14:20")
    # The rest have left: they come only when asked for, and move neither the best card nor the line.
    grown = _page(path, now, time="14:40", **_args(page["grow"]["earlier"]))
    assert _leaves(grown) == ["13:20", "13:30", "13:40", "13:50", "14:00", *_leaves(page)]
    assert (_best(grown), _crossing(grown)) == (_best(page), _crossing(page))
    late = _page(path, now, time="14:20")
    assert late["missed"]
    assert (_best(late), _crossing(late)) == ("14:10", None)
    # The 14:00 trip held the deadline, but has left.
    late = _page(path, now, time="14:20", **_args(late["grow"]["earlier"]))
    assert (_leaves(late)[4], _best(late), _crossing(late), late["missed"]) == ("14:00", "14:10", "14:10", True)
    page = _page(path, now, mode="depart", time="14:05")
    assert (_leaves(page)[0], _best(page)) == ("14:10", "14:10")
    page = _page(path, now, mode="depart", time="14:05", **_args(page["grow"]["earlier"]))
    assert (_leaves(page)[:6], _best(page)) == (["13:20", "13:30", "13:40", "13:50", "14:00", "14:10"], "14:10")
    # A later time today reaches back, but not to what has left.
    page = _page(path, now, mode="depart", time="14:25")
    assert _leaves(page)[0] == "14:10"
    grown = _page(path, now, mode="depart", time="14:25", **_args(page["grow"]["earlier"]))
    assert _leaves(grown) == ["13:20", "13:30", "13:40", "13:50", "14:00", *_leaves(page)]
    assert (_best(grown), _crossing(grown)) == (_best(page), _crossing(page)) == ("14:30", "14:30")
    # After the last trip there is nothing until the reader asks what they missed.
    end = now.replace(hour=22)
    page = _page(path, end, mode="depart", time="22:00")
    assert (page["results"], page["missed"], set(page["grow"])) == ([], True, {"earlier"})
    page = _page(path, end, mode="depart", time="22:00", earlier="1")
    assert _leaves(page)[-1] == "16:50"


def _args(grow: dict[str, int]) -> dict[str, str]:
    return {side: str(count) for side, count in grow.items()}


@pytest.mark.parametrize("mode", ["arrive", "depart"])
def test_growing_adds_cards_around_those_shown(tmp_path: Path, mode: str) -> None:
    path = tmp_path / "planner.duckdb"
    _write_departures(path)
    # Two leave in 13:10, both usually arriving in the same minute.
    _add_metro(path, [(600, DAY, 13 * 3600 + 630, 13 * 3600 + 630 + 880)])
    page = opened = _page(path, mode=mode, time="14:12")
    for way in ("earlier", "later"):
        while way in page["grow"]:
            before = page
            page = _page(path, mode=mode, time="14:12", **_args(page["grow"][way]))
            kept, now = _leaves(before), _leaves(page)
            assert len(now) > len(kept)
            assert (now[-len(kept) :] if way == "earlier" else now[: len(kept)]) == kept
            assert _best(page) == _best(opened)
            assert _crossing(page) == _crossing(opened)
    departs = [card["depart"] for card in page["results"]]
    assert [d // 60 for d in departs] == sorted(d // 60 for d in departs)
    assert {*(43_200 + 600 * i for i in range(30)), 13 * 3600 + 630} <= set(departs)


def test_deadline_after_midnight_uses_the_evening_before(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_artifact(path)
    next_day = DAY + timedelta(days=1)
    evening = 23 * 3600
    # The 23:40 trip ends before midnight, so only DAY's network has it.
    _add_metro(path, [(600, DAY, evening + 2400, evening + 3000), (601, next_day, 600, 1200)])
    page = _page(path, date=str(next_day), time="00:15")
    assert (_best(page), _crossing(page)) == ("23:40", "00:10")
    # Each card names the service day its times and trips count from; the form keeps the day asked for.
    assert page["day"] == next_day
    assert [card["day"] for card in page["results"] if card["best"]] == [DAY]
    assert _best(_page(path, date=str(next_day), time="00:20")) == "00:10"
    # Searched that evening, nothing earlier than now.
    now = datetime(DAY.year, DAY.month, DAY.day, 23, 45, tzinfo=ZoneInfo("Europe/Warsaw"))
    page = _page(path, now, date=str(next_day), time="00:20")
    assert _leaves(page)[0] == "00:10"
    page = _page(path, now, date=str(next_day), time="00:20", **_args(page["grow"]["earlier"]))
    assert _leaves(page)[-2:] == ["23:40", "00:10"]
    # A departure search reaches back over midnight too.
    page = _page(path, mode="depart", date=str(next_day), time="00:05")
    assert _leaves(page)[:2] == ["23:40", "00:10"]
    assert (_best(page), _crossing(page), page["day"]) == ("00:10", "00:10", next_day)


def test_list_links_and_form_keep_the_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _client(tmp_path, monkeypatch)
    artifact = tmp_path / "planner" / "planner.duckdb"
    artifact.unlink()
    _write_departures(artifact)
    url = "/planner?date=2026-09-23&mode=arrive&time=15:00&from=1001&to=2002"
    html = client.get(url).get_data(as_text=True)
    assert '<option value="arrive" selected>Arrive by</option>' in html
    assert "mode=arrive" in next(link for link in re.findall(r'href="([^"]+)"', html) if "lang=pl" in link)
    assert html.count('class="pl-card') == 7
    assert html.count('class="pl-card best"') == 1
    # Earlier above the cards, later below them, and a line where the deadline is no longer safe.
    order = [html.index(mark) for mark in ('id="pl-earlier"', 'id="pl-card-', 'id="pl-crossing"', 'id="pl-later"')]
    assert order == sorted(order)
    assert "May arrive after 15:00" in html
    link = re.search(r'id="pl-earlier" href="([^"]+)" hx-get="([^"]+)"', html)
    assert link is not None
    for target, path in zip(link.groups(), ("/planner", "/planner/results"), strict=True):
        parsed = urlsplit(unescape(target))
        query = parse_qs(parsed.query)
        assert parsed.path == path
        assert (query["mode"], query["time"], query["earlier"]) == (["arrive"], ["15:00"], ["1"])
        body = client.get(unescape(target)).get_data(as_text=True)
        assert body.count('class="pl-card') == 12
        assert "earlier=1" in next(href for href in re.findall(r'href="([^"]+)"', body) if "lang=pl" in href)
    # Damaged or absurd counts do not break the page.
    assert client.get(url + "&earlier=nonsense&later=-3").get_data(as_text=True).count('class="pl-card') == 7
    assert client.get(url + "&later=999999999").status_code == 200


def test_missed_deadline_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _client(tmp_path, monkeypatch)
    artifact = tmp_path / "planner" / "planner.duckdb"
    artifact.unlink()
    _write_day(artifact)
    url = "/planner/results?date=2026-09-23&mode=arrive&from={origin}&to=2002&time={time}"
    html = client.get(url.format(origin="1001", time="08:02")).get_data(as_text=True)
    assert "safely make it by 08:02. These arrive soonest:" in html
    assert "pl-crossing" not in html  # every card misses it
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


def test_earlier_past_departures_still_hold_arrive_by_deadline(tmp_path: Path) -> None:
    path = tmp_path / "planner.duckdb"
    _write_day(path)
    # 13:55 is a slow direct ride that arrives at 14:45 (misses 14:40); 13:50 arrives at 14:05; 14:10 arrives at 14:25.
    _add_metro(
        path,
        [
            (700, DAY, 13 * 3600 + 3000, 14 * 3600 + 300),
            (701, DAY, 13 * 3600 + 3300, 14 * 3600 + 2700),
            (702, DAY, 14 * 3600 + 600, 14 * 3600 + 1500),
        ],
    )
    now = datetime(DAY.year, DAY.month, DAY.day, 14, 5, tzinfo=ZoneInfo("Europe/Warsaw"))
    grown = _page(path, now, time="14:40", earlier="1")
    assert _leaves(grown) == ["07:29", "08:30", "13:50", "14:10"]


def test_one_minute_spread_shows_in_both_summary_and_timeline_when_arriving(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _client(tmp_path, monkeypatch)
    artifact = tmp_path / "planner" / "planner.duckdb"
    # A short bus ride with a 60 s late spread (08:30 -> 08:32 expected, 08:33 late; under depart's 120 s threshold).
    with duckdb.connect(str(artifact)) as connection:
        connection.execute(
            "insert into planner_trip values (801, ?, 'bus', '199', 'Marymont', null, null, null)", [DAY]
        )
        connection.execute(
            "insert into planner_stop values (801, 0, '100103', '1001', 'Łomianki', 30600, 0, 0, 0, 0.0, 30600, true, null)"
        )
        connection.execute(
            "insert into planner_stop values (801, 1, '200201', '2002', 'Metro Marymont', 30720, 0, 60, null, 120.0, 30720, true, null)"
        )
    html = client.get("/planner/results?date=2026-09-23&mode=arrive&time=08:35&from=1001&to=2002").get_data(
        as_text=True
    )
    card = next(part for part in html.split('id="pl-card-') if part.startswith("801-"))
    assert 'if late <span class="mono">08:33</span>' in card
    assert 'if late <b class="mono">08:33</b>' in card


def test_empty_results_link_navigates_full_page_and_empty_without_grow_drops_box(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _client(tmp_path, monkeypatch)
    # Unreachable pair: no pl-box around the empty message.
    empty = client.get("/planner/results?date=2026-09-23&mode=arrive&time=08:02&from=4004&to=2002").get_data(
        as_text=True
    )
    assert "pl-empty" in empty
    assert "pl-box" not in empty
    # Empty results with "earlier" available omit hx-get so desktop upgrades to the split map layout.
    with client.application.test_request_context("/planner"):
        rendered = client.application.jinja_env.get_template("_planner_results.html").render(
            lang="en",
            t=planner_text.TEXT["en"],
            origin={"name": "Łomianki", "stop_group_id": "1001"},
            destination={"name": "Metro Marymont", "stop_group_id": "2002"},
            results=[],
            day=DAY,
            time="22:00",
            arriving=False,
            mode_args={},
            endpoint_args={"from": "1001", "to": "2002"},
            grown={},
            grow={"earlier": {"earlier": 1}},
            missed=True,
            searched=True,
        )
    assert 'id="pl-earlier"' in rendered
    assert "hx-get=" not in rendered
    # Initial walk overview no longer repeats "be there by"; the timeline still keeps "be here by".
    walk_html = client.get(
        "/planner/results?date=2026-09-23&time=07:00&from_lat=52.332&from_lon=20.921&to=2002"
    ).get_data(as_text=True)
    assert "be there by" not in walk_html
    assert "be here by" in walk_html
