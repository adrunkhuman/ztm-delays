from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from html.parser import HTMLParser
from http import HTTPStatus
from typing import TYPE_CHECKING, Any

import pytest

from ztm_frontend import planner, queries
from ztm_frontend.app import create_app

if TYPE_CHECKING:
    from pathlib import Path

    from flask.testing import FlaskClient

SITEMAP_NS = {"sm": "http://www.sitemaps.org/schemas/sitemap/0.9"}


class _HeadParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._in_title = False
        self.title_parts: list[str] = []
        self.meta_name: dict[str, str] = {}
        self.meta_property: dict[str, str] = {}
        self.canonical: str | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = {key: value or "" for key, value in attrs}
        if tag == "title":
            self._in_title = True
        elif tag == "meta":
            if "name" in attr_map:
                self.meta_name[attr_map["name"]] = attr_map.get("content", "")
            if "property" in attr_map:
                self.meta_property[attr_map["property"]] = attr_map.get("content", "")
        elif tag == "link" and attr_map.get("rel") == "canonical":
            self.canonical = attr_map.get("href")

    def handle_endtag(self, tag: str) -> None:
        if tag == "title":
            self._in_title = False

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title_parts.append(data)

    @property
    def title(self) -> str:
        return "".join(self.title_parts)


def _parse_head(html: str) -> dict[str, str | None]:
    parser = _HeadParser()
    parser.feed(html)
    return {
        "title": parser.title,
        "description": parser.meta_name.get("description"),
        "canonical": parser.canonical,
        "og:type": parser.meta_property.get("og:type"),
        "og:title": parser.meta_property.get("og:title"),
        "og:description": parser.meta_property.get("og:description"),
        "og:url": parser.meta_property.get("og:url"),
    }


def _empty_widget() -> dict[str, Any]:
    return {
        "shape": {"buckets": [], "median_x": 0, "p90_x": 0},
        "segments": {"early": 0.1, "on_time": 0.8, "late": 0.1},
        "hours": [],
        "comparison": [],
        "daily": [],
        "comparison_label": "Last 7 days",
        "timeline": [],
        "worst": [],
        "reliability": [],
        "posts": [],
        "line_rows": [],
    }


def _write_map_month(maps_dir: Path, month: str) -> None:
    totals = {"corridors": 1, "traversals": 1}
    meta = {
        "anchor": f"{month}-30",
        "totals": {period: {"bus": totals, "tram": totals} for period in ("weekday", "weekend")},
        "tram_bounds": [[20.9, 52.1], [21.1, 52.3]],
    }
    (maps_dir / month).mkdir(parents=True)
    (maps_dir / month / "segments.json").write_text(json.dumps({"meta": meta, "segments": {}}))
    (maps_dir / month / "routes.geojson").write_text("{}")


def _stub_queries(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FlaskClient:
    pager = {"page": 1, "first_item": 1, "has_previous": False, "has_next": False}
    widget = _empty_widget()

    monkeypatch.setattr(queries, "get_export_metadata", lambda _path: {})
    monkeypatch.setattr(queries, "grouped_windows_available", lambda _path: True)
    monkeypatch.setattr(
        queries,
        "get_overview",
        lambda _path, date_arg, window: {
            "selected_date": date_arg or "2026-07-13",
            "selected_window": queries.normalize_window(window),
            "date_nav": {"previous": None, "next": None},
            "window_context": {"label": "13 Jul 2026"},
            "mode_stats": {},
            "overview_widgets": {"bus": widget, "tram": widget},
            "worst_lines": {},
            "worst_stops": {},
        },
    )

    def fake_get_lines(
        _path: Path,
        line: str | None,
        mode: str | None,
        date_arg: str | None,
        *_rest: object,
    ) -> dict[str, Any]:
        selected_mode = mode or "bus"
        summary = (
            {"route_short_name": line, "mode": selected_mode, "on_time_rate": 0.8, "arrival_count": 50}
            if line and line != "999"
            else None
        )
        return {
            "selected_line": line,
            "selected_mode": selected_mode,
            "selected_rank": "worst",
            "selected_date": date_arg or "2026-07-13",
            "selected_window": "day",
            "date_nav": {"previous": None, "next": None},
            "window_context": {"label": "13 Jul 2026"},
            "line_groups": [],
            "summary": summary,
            "courses": [],
            "route_columns": [],
            "line_widgets": widget,
            "line_landing_summary": {},
            "line_landing_rows": [],
            "pagination": pager,
        }

    def fake_get_stops(
        _path: Path,
        stop_group_id: str | None,
        mode: str | None,
        search: str,
        post: str | None,
        date_arg: str | None,
        *_rest: object,
    ) -> dict[str, Any]:
        selected_mode = mode or "bus"
        group_names = {"7013": "Centrum", "7014": 'Rondo "Radosława" & Co'}
        summary = (
            {"stop_group_id": stop_group_id, "stop_group_name": group_names[stop_group_id]}
            if stop_group_id in group_names
            else None
        )
        selected_post = (
            {
                "stop_id": f"{stop_group_id}{post}",
                "display_name": post,
                "on_time_rate": 0.8,
                "arrival_count": 40,
            }
            if summary and post
            else None
        )
        return {
            "selected_stop_group_id": stop_group_id,
            "selected_mode": selected_mode,
            "selected_view": "post",
            "selected_rank": "worst",
            "selected_date": date_arg or "2026-07-13",
            "selected_window": "day",
            "search": search,
            "date_nav": {"previous": None, "next": None},
            "window_context": {"label": "13 Jul 2026"},
            "stop_list": [],
            "picker_pagination": pager,
            "selected_stop_id": selected_post["stop_id"] if selected_post else None,
            "requested_stop_id": post,
            "summary": summary,
            "selected_post": selected_post,
            "stop_line_groups": [],
            "stop_widgets": widget,
            "stop_landing_summary": {},
            "stop_landing_rows": [],
            "pagination": pager,
        }

    def fake_get_schedule(
        _path: Path,
        mode: str | None,
        line: str | None,
        date_arg: str | None,
        *_rest: object,
    ) -> dict[str, Any]:
        trip_groups = (
            [{"trip_headsign": "Lotnisko Chopina", "trip_count": 1, "trips": []}]
            if line and line != "999"
            else []
        )
        return {
            "selected_mode": mode or "bus",
            "selected_line": line,
            "selected_date": date_arg or "2026-07-13",
            "selected_window": "day",
            "selected_sort": "departure",
            "selected_rank": "worst",
            "date_nav": {"previous": None, "next": None},
            "window_context": {"label": "13 Jul 2026"},
            "line_groups": [],
            "trip_groups": trip_groups,
            "trip_landing_summary": {},
            "trip_landing_rows": [],
            "pagination": pager,
        }

    def fake_get_trip_detail(
        _path: Path,
        trip_id: str,
        date_arg: str | None,
        vehicle: str | None,
        return_window: str | None,
        return_date: str | None,
    ) -> dict[str, Any]:
        selected_date = date_arg or "2026-07-13"
        trip = (
            {
                "trip_id": trip_id,
                "route_short_name": "175",
                "line": "175",
                "mode": "bus",
                "vehicle_number": vehicle or "1234",
                "brigade": "1",
                "origin_stop_name": "Lotnisko Chopina",
                "destination_stop_name": "Pl. Piłsudskiego",
                "trace": [],
                "scheduled_start_time": datetime(2026, 7, 13, 6, 0, tzinfo=UTC),
                "scheduled_end_time": datetime(2026, 7, 13, 6, 42, tzinfo=UTC),
                "start_delay_seconds": 0,
                "end_delay_seconds": 120,
            }
            if trip_id != "missing"
            else None
        )
        return {
            "selected_date": selected_date,
            "return_window": queries.normalize_window(return_window),
            "return_date": return_date or selected_date,
            "trip": trip,
            "trip_stops": [],
        }

    def fake_planner_page(_path: Path, args: dict[str, str], *_rest: object) -> dict[str, Any]:
        origin = {"kind": "stop", "stop_group_id": args["from"], "name": "Centrum"} if args.get("from") else None
        destination = (
            {"kind": "stop", "stop_group_id": args["to"], "name": "Lotnisko Chopina"} if args.get("to") else None
        )
        return {
            "origin": origin,
            "destination": destination,
            "results": [],
            "dates": [],
            "day": None,
            "today": None,
            "time": "08:00",
            "arriving": False,
            "message": None,
            "earlier_href": None,
            "later_href": None,
            "has_live": False,
        }

    monkeypatch.setattr(queries, "get_lines", fake_get_lines)
    monkeypatch.setattr(queries, "get_stops", fake_get_stops)
    monkeypatch.setattr(queries, "get_schedule", fake_get_schedule)
    monkeypatch.setattr(queries, "get_trip_detail", fake_get_trip_detail)
    monkeypatch.setattr(
        queries,
        "get_status",
        lambda _path: {"metadata": {}, "pipeline_status": {}, "latest_status": {}, "status_summary": {}, "status_days": []},
    )
    monkeypatch.setattr(planner, "get_page", fake_planner_page)

    maps_dir = tmp_path / "maps"
    _write_map_month(maps_dir, "2026-09")
    planner_path = tmp_path / "planner.duckdb"
    planner_path.write_bytes(b"")

    monkeypatch.setenv("ZTM_MAPS_DIR", str(maps_dir))
    monkeypatch.setenv("ZTM_PLANNER_PATH", str(planner_path))
    monkeypatch.setenv("ZTM_PUBLIC_BASE_URL", "https://ztm.example.com///")
    return create_app().test_client()


@pytest.fixture
def metadata_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FlaskClient:
    return _stub_queries(monkeypatch, tmp_path)


@pytest.mark.parametrize(
    ("path", "expected_title", "expected_description", "expected_canonical"),
    [
        (
            "/?date=2026-07-13&window=month",
            "ZTM delays",
            "Warsaw ZTM bus and tram delays measured from GPS.",
            "https://ztm.example.com/",
        ),
        (
            "/lines/?mode=tram&rank=erratic&page=2&date=2026-07-13&window=month",
            "Lines · ZTM delays",
            "Warsaw bus and tram delays by line.",
            "https://ztm.example.com/lines/",
        ),
        (
            "/lines/175?mode=bus&date=2026-07-13&window=month",
            "Line 175 · ZTM delays",
            "Warsaw bus 175 delays.",
            "https://ztm.example.com/lines/175",
        ),
        (
            "/lines/17?mode=tram&date=2026-07-13&window=weekdays",
            "Line 17 · ZTM delays",
            "Warsaw tram 17 delays.",
            "https://ztm.example.com/lines/17?mode=tram",
        ),
        (
            "/lines/999?date=2026-07-13",
            "Line 999 · ZTM delays",
            "Warsaw line 999 delays.",
            "https://ztm.example.com/lines/999",
        ),
        (
            "/lines/999?mode=tram&date=2026-07-13",
            "Line 999 · ZTM delays",
            "Warsaw tram 999 delays.",
            "https://ztm.example.com/lines/999?mode=tram",
        ),
        (
            "/stops/?q=cent&page=2&picker_page=3&date=2026-07-13&window=month",
            "Stops · ZTM delays",
            "Warsaw bus and tram delays by stop.",
            "https://ztm.example.com/stops/",
        ),
        (
            "/stops/7013?date=2026-07-13&view=line&window=month",
            "Centrum · ZTM delays",
            "Arrival delays at Centrum in Warsaw.",
            "https://ztm.example.com/stops/7013",
        ),
        (
            "/stops/7013/01?date=2026-07-13&picker_page=2",
            "Centrum 01 · ZTM delays",
            "Arrival delays at Centrum 01 in Warsaw.",
            "https://ztm.example.com/stops/7013/01",
        ),
        (
            "/stops/7013?post=01&date=2026-07-13",
            "Centrum 01 · ZTM delays",
            "Arrival delays at Centrum 01 in Warsaw.",
            "https://ztm.example.com/stops/7013/01",
        ),
        (
            "/stops/7013/02?mode=tram&date=2026-07-13",
            "Centrum 02 · ZTM delays",
            "Arrival delays at Centrum 02 in Warsaw.",
            "https://ztm.example.com/stops/7013/02?mode=tram",
        ),
        (
            "/stops/9999?date=2026-07-13",
            "Stop 9999 · ZTM delays",
            "Arrival delays at Warsaw stop 9999.",
            "https://ztm.example.com/stops/9999",
        ),
        (
            "/trips/?rank=erratic&page=2&date=2026-07-13&window=month",
            "Trips · ZTM delays",
            "Observed Warsaw bus and tram trips.",
            "https://ztm.example.com/trips/",
        ),
        (
            "/schedule/?date=2026-07-13",
            "Trips · ZTM delays",
            "Observed Warsaw bus and tram trips.",
            "https://ztm.example.com/trips/",
        ),
        (
            "/trips/?line=175&sort=delay&page=2&date=2026-07-13",
            "Line 175 trips · ZTM delays",
            "Observed trips for Warsaw bus 175.",
            "https://ztm.example.com/trips/?line=175",
        ),
        (
            "/trips/?line=17&mode=tram&date=2026-07-13",
            "Line 17 trips · ZTM delays",
            "Observed trips for Warsaw tram 17.",
            "https://ztm.example.com/trips/?line=17&mode=tram",
        ),
        (
            "/trips/?line=999&date=2026-07-13",
            "Line 999 trips · ZTM delays",
            "Observed trips for Warsaw line 999.",
            "https://ztm.example.com/trips/?line=999",
        ),
        (
            "/trips/trip-1?date=2026-07-13&vehicle=1234&window=month&return_date=2026-07-31",
            "Line 175 · Lotnisko Chopina → Pl. Piłsudskiego · ZTM delays",
            "Warsaw bus 175, 2026-07-13 (08:00 → 08:42).",
            "https://ztm.example.com/trips/trip-1?date=2026-07-13&vehicle=1234",
        ),
        (
            "/trips/missing?date=2026-07-13&window=month&return_date=2026-07-31",
            "Trip · ZTM delays",
            "Warsaw ZTM trip delays.",
            "https://ztm.example.com/trips/missing",
        ),
        (
            "/map?month=2026-09&mode=tram&period=we",
            "Map · ZTM delays",
            "Net bus and tram delay change between consecutive stops in Warsaw.",
            "https://ztm.example.com/map",
        ),
        (
            "/planner?lang=pl",
            "Planer · ZTM delays",
            "Planer ZTM Warszawa z pozycjami na żywo i prognozą opóźnień.",
            "https://ztm.example.com/planner",
        ),
        (
            "/planner?lang=en",
            "Planner · ZTM delays",
            "Warsaw transit planner with live positions and expected delays.",
            "https://ztm.example.com/planner",
        ),
        (
            "/planner?lang=pl&from=7013&to=5038&time=08:00",
            "Centrum → Lotnisko Chopina · ZTM delays",
            "Połączenia ZTM: Centrum → Lotnisko Chopina.",
            "https://ztm.example.com/planner",
        ),
        (
            "/planner?lang=en&from=7013&to=5038&time=08:00",
            "Centrum → Lotnisko Chopina · ZTM delays",
            "Warsaw transit: Centrum → Lotnisko Chopina.",
            "https://ztm.example.com/planner",
        ),
        (
            "/status?date=2026-07-13",
            "Status · ZTM delays",
            "Warsaw GPS feed status and transit archive coverage.",
            "https://ztm.example.com/status",
        ),
    ],
)
def test_public_pages_render_meta_og_and_canonical_tags(
    metadata_client: FlaskClient,
    path: str,
    expected_title: str,
    expected_description: str,
    expected_canonical: str,
) -> None:
    response = metadata_client.get(path)

    assert response.status_code == HTTPStatus.OK
    head = _parse_head(response.get_data(as_text=True))
    assert head == {
        "title": expected_title,
        "description": expected_description,
        "canonical": expected_canonical,
        "og:type": "website",
        "og:title": expected_title,
        "og:description": expected_description,
        "og:url": expected_canonical,
    }


def test_meta_tags_escape_special_characters_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _stub_queries(monkeypatch, tmp_path)

    response = client.get("/stops/7014")

    assert response.status_code == HTTPStatus.OK
    html = response.get_data(as_text=True)
    assert "&amp;amp;" not in html
    head = _parse_head(html)
    assert head["title"] == 'Rondo "Radosława" & Co · ZTM delays'
    assert head["og:title"] == 'Rondo "Radosława" & Co · ZTM delays'
    assert head["description"] == 'Arrival delays at Rondo "Radosława" & Co in Warsaw.'
    assert head["og:description"] == 'Arrival delays at Rondo "Radosława" & Co in Warsaw.'


def test_public_urls_fall_back_to_request_root_when_base_url_unset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stub_queries(monkeypatch, tmp_path)
    monkeypatch.delenv("ZTM_PUBLIC_BASE_URL", raising=False)
    client = create_app().test_client()

    page = client.get("/status", base_url="https://transit.local:8443")
    head = _parse_head(page.get_data(as_text=True))
    assert head["canonical"] == "https://transit.local:8443/status"
    assert head["og:url"] == "https://transit.local:8443/status"

    robots = client.get("/robots.txt", base_url="https://transit.local:8443")
    assert "Sitemap: https://transit.local:8443/sitemap.xml\n" in robots.get_data(as_text=True)

    sitemap = client.get("/sitemap.xml", base_url="https://transit.local:8443")
    root = ET.fromstring(sitemap.get_data(as_text=True))  # noqa: S314 - app's own sitemap response
    locs = [node.text for node in root.findall("sm:url/sm:loc", SITEMAP_NS)]
    assert locs[0] == "https://transit.local:8443/"


def test_robots_txt_blocks_unbounded_queries_and_internal_endpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _stub_queries(monkeypatch, tmp_path)

    response = client.get("/robots.txt")

    assert response.status_code == HTTPStatus.OK
    assert response.mimetype == "text/plain"
    body = response.get_data(as_text=True)
    assert body.startswith("User-agent: *\nAllow: /\n")
    for expected in (
        "Disallow: /map/segments",
        "Disallow: /planner/results",
        "Disallow: /planner/suggest",
        "Disallow: /planner/reverse",
        "Disallow: /planner/trip/",
        "Disallow: /planner?",
        "Disallow: /status/live",
        "Disallow: /*?*date=",
        "Disallow: /*?*window=",
        "Disallow: /*?*page=",
        "Disallow: /*?*picker_page=",
        "Disallow: /*?*sort=",
        "Disallow: /*?*rank=",
        "Disallow: /*?*q=",
        "Disallow: /*?*view=",
        "Disallow: /*?*post=",
        "Disallow: /*?*trip=",
        "Disallow: /*?*vehicle=",
        "Disallow: /*?*return_date=",
        "Disallow: /*?*month=",
        "Disallow: /*?*period=",
        "Sitemap: https://ztm.example.com/sitemap.xml",
    ):
        assert expected in body
    assert "Disallow: /*?*mode=" not in body


def test_sitemap_xml_lists_stable_routes_and_gates_optional_features(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ZTM_PUBLIC_BASE_URL", "https://ztm.example.com/")
    monkeypatch.setenv("ZTM_MAPS_DIR", str(tmp_path / "missing-maps"))
    monkeypatch.setenv("ZTM_PLANNER_PATH", str(tmp_path / "missing-planner.duckdb"))
    client = create_app().test_client()

    minimal = client.get("/sitemap.xml")
    assert minimal.status_code == HTTPStatus.OK
    assert minimal.mimetype == "application/xml"
    minimal_root = ET.fromstring(minimal.get_data(as_text=True))  # noqa: S314 - app's own sitemap response
    assert [node.text for node in minimal_root.findall("sm:url/sm:loc", SITEMAP_NS)] == [
        "https://ztm.example.com/",
        "https://ztm.example.com/lines/",
        "https://ztm.example.com/stops/",
        "https://ztm.example.com/trips/",
        "https://ztm.example.com/status",
    ]

    maps_dir = tmp_path / "maps"
    _write_map_month(maps_dir, "2026-09")
    planner_path = tmp_path / "planner.duckdb"
    planner_path.write_bytes(b"")
    monkeypatch.setenv("ZTM_MAPS_DIR", str(maps_dir))
    monkeypatch.setenv("ZTM_PLANNER_PATH", str(planner_path))

    full = create_app().test_client().get("/sitemap.xml")
    assert full.status_code == HTTPStatus.OK
    full_root = ET.fromstring(full.get_data(as_text=True))  # noqa: S314 - app's own sitemap response
    assert [node.text for node in full_root.findall("sm:url/sm:loc", SITEMAP_NS)] == [
        "https://ztm.example.com/",
        "https://ztm.example.com/lines/",
        "https://ztm.example.com/stops/",
        "https://ztm.example.com/trips/",
        "https://ztm.example.com/map",
        "https://ztm.example.com/planner",
        "https://ztm.example.com/status",
    ]
