"""Results-only rendering must retain the full planner's cards and URL state."""

from __future__ import annotations

import re
from html import unescape
from http import HTTPStatus
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.test_planner import _assert_lazy_stops, _client

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize(
    "endpoints",
    [
        "from=1001&to=2002",
        "from=1001&to=4004",
        "from_lat=52.331&from_lon=20.921&q_from=Start&to_lat=52.27&to_lon=20.97&q_to=End",
        "from=1001&to=1001",
    ],
)
@pytest.mark.parametrize("lang", ["en", "pl"])
def test_results_fragment_matches_full_page(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, endpoints: str, lang: str
) -> None:
    client = _client(tmp_path, monkeypatch)
    query = f"date=2026-09-23&time=07:00&{endpoints}&lang={lang}"
    full = client.get(f"/planner?{query}")
    response = client.get(f"/planner/results?{query}")
    assert full.status_code == response.status_code == HTTPStatus.OK
    full_html = full.get_data(as_text=True)
    fragment = response.get_data(as_text=True).strip()
    section = re.search(r'<section id="pl-results".*?</section>', full_html, re.DOTALL)
    frag_section = re.search(r'<section id="pl-results".*?</section>', fragment, re.DOTALL)
    assert section is not None
    assert frag_section is not None
    assert frag_section.group() == section.group()
    assert 'id="pl-lang" class="pl-lang">' in full_html
    assert "hx-swap-oob" not in full_html
    assert 'id="pl-lang" class="pl-lang" hx-swap-oob="true">' in fragment
    assert "<html" not in fragment
    assert "<form" not in fragment
    assert "<script" not in fragment
    assert "pl-note" not in fragment
    assert 'hx-trigger="every' not in fragment  # historical results do not poll
    assert set(full.vary) == set(response.vary) == {"Accept-Language", "Cookie"}


def test_fragment_retains_pagination_and_lazy_stop_links(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _client(tmp_path, monkeypatch)
    fragment = client.get("/planner/results?date=2026-09-23&time=07:00&from=1001&to=2002").get_data(as_text=True)
    _assert_lazy_stops(client, fragment, [(1, "Łomianki", "Metro Marymont"), (-5, "Łomianki", "Metro Marymont")])
    link = re.search(r'<a class="pl-more" id="pl-earlier" href="([^"]+)"', fragment)
    assert link is not None
    parsed = urlsplit(unescape(link[1]))
    assert parsed.path == "/planner"  # without scripts, the full page with the longer list
    assert parse_qs(parsed.query) == {
        "date": ["2026-09-23"],
        "time": ["07:00"],
        "earlier": ["1"],
        "from": ["1001"],
        "to": ["2002"],
        "q_from": ["Łomianki"],
        "q_to": ["Metro Marymont"],
    }


@pytest.mark.parametrize("path", ["/planner", "/planner/results"])
def test_page_and_fragment_share_language_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    client = _client(tmp_path, monkeypatch)
    url = f"{path}?date=2026-09-23&time=07:00&from=1001&to=4004"
    polish = client.get(url, headers={"Accept-Language": "pl-PL,pl;q=0.9,en;q=0.8"})
    assert "Na przystanku" in polish.get_data(as_text=True)
    assert "Set-Cookie" not in polish.headers
    switched = client.get(url + "&lang=pl", headers={"Accept-Language": "en"})
    if path == "/planner":
        assert "planner_lang=pl" in switched.headers["Set-Cookie"]
        assert "SameSite=Lax" in switched.headers["Set-Cookie"]
        assert "Max-Age=31536000" in switched.headers["Set-Cookie"]
    else:
        assert "Set-Cookie" not in switched.headers
        client.set_cookie("planner_lang", "pl")
    assert "Na przystanku" in client.get(url, headers={"Accept-Language": "en"}).get_data(as_text=True)
    assert "At the stop" in client.get(url + "&lang=en", headers={"Accept-Language": "pl"}).get_data(as_text=True)
    assert set(switched.vary) == {"Accept-Language", "Cookie"}


def test_results_refresh_does_not_overwrite_another_tabs_language_choice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _client(tmp_path, monkeypatch)
    query = "date=2026-09-23&time=07:00&from=1001&to=4004"
    # A fragment pins the original tab's language, even after another tab updates the cookie.
    assert "At the stop" in client.get(f"/planner?{query}", headers={"Accept-Language": "en"}).get_data(as_text=True)
    client.get(f"/planner?{query}&lang=pl")
    refreshed = client.get(f"/planner/results?{query}&lang=en")
    assert "At the stop" in refreshed.get_data(as_text=True)
    assert "Set-Cookie" not in refreshed.headers
    assert "Na przystanku" in client.get(f"/planner?{query}", headers={"Accept-Language": "en"}).get_data(as_text=True)


def test_fragment_requires_published_artifact(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert _client(tmp_path, monkeypatch, published=False).get("/planner/results").status_code == HTTPStatus.NOT_FOUND


def test_autocomplete_inputs_use_individual_htmx_targets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    page = _client(tmp_path, monkeypatch).get("/planner").get_data(as_text=True)
    assert "data-suggest-url" not in page
    for field in ("from", "to"):
        input_tag = re.search(rf'<input class="pl-input" name="q_{field}"[^>]+>', page)
        assert input_tag is not None
        assert f'hx-get="/planner/suggest/{field}"' in input_tag.group()
        assert 'hx-trigger="input delay:450ms"' in input_tag.group()
        assert f'hx-target="#pl-suggest-{field}"' in input_tag.group()
        assert 'hx-sync="this:replace"' in input_tag.group()
        assert "data-lookup-error=" in input_tag.group()
