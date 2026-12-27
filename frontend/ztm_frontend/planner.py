"""Journey cards over the published planner artifact.

The artifact (``planner/planner.duckdb`` beside the serving export) is rebuilt nightly by the pipeline for the
coming days and is read-only here. Its tables:

- ``planner_metadata``: ``build_id``, ``built_at``, ``model_version``, ``first_date``, ``last_date``.
- ``planner_stop_group``: one search entry per stop group (all posts of a stop): ``stop_group_id``, ``name``,
  ``search_key`` (lowercase, accents removed, ``ł`` -> ``l``), ``lines`` (list), ``visits``.
- ``planner_trip``: ``trip_key``, ``service_date``, ``mode``, ``line``, ``headsign``, ``duty_id`` (GTFS block),
  ``brigade`` (as in the GPS feed), ``shape_id``; the last three are null where the feed has none.
- ``planner_stop``: per scheduled stop of a trip: ``trip_key``, ``stop_sequence``, ``stop_id``, ``stop_group_id``,
  ``stop_name``, ``scheduled_sod`` (seconds after service-date midnight, may exceed 24 h), ``usual_delay_s`` (median
  delay there), ``late_delay_s`` (90th percentile), ``leave_by_offset_s`` (<= 0: be at the stop this long before
  the timetable; null where boarding is prohibited), ``ride_from_start_s`` (predicted ride from the trip's first
  stop), ``expected_sod`` (the trip's expected time there, whichever stop it is boarded at), ``can_alight`` (false
  at pickup-only stops), ``shape_dist_m`` (metres along the trip's shape).
- ``planner_range``: calibrated ride-time spread, complete for every ``is_tram`` x ``weekday`` x ``hour`` x ride
  bucket ``(min_ride_s, max_ride_s]``: ``low_ratio``/``high_ratio`` are the 10th/90th percentile of actual/predicted.
- ``planner_footpath``: directed walks between posts, with ``distance_m`` and ``walk_s``.
- ``planner_stop_post``: ``stop_id``, ``lat``, ``lon``.
- ``planner_shape``: ``shape_id`` and its polyline as parallel lists ``lat``, ``lon``, ``dist_m``.
"""

from __future__ import annotations

import math
import unicodedata
from bisect import bisect_right
from datetime import date, datetime, time, timedelta
from itertools import groupby
from typing import TYPE_CHECKING, Any, NamedTuple

from ztm_frontend import journey, live, live_times, route_cache
from ztm_frontend.db import fetch_all, fetch_one

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

AROUND = 3  # cards shown on each side of the best one
RESULTS = 2 * AROUND + 1
MORE = 5  # cards each "earlier" or "later" adds
MAX_MORE = 12  # times a side can grow
EARLIER_SHOWN = timedelta(hours=2)  # the first view goes no further back from the best card
SEARCHED_BACK = timedelta(seconds=journey.PROFILE_SPAN_S)  # plan_back() looks no further
EXTRA_CANDIDATES = 2  # unbeaten journeys beyond the shown: a later one can still beat a card on usual times
SUGGESTIONS = 8
MIN_QUERY_LENGTH = 2
DAY_SECONDS = 86_400
TIMETABLE_FLAG_SECONDS = 120  # expected times at least this far from the timetable get a marker
SUMMARY_CHANGE_WALK_MINUTES = 5  # a walk between rides needs more than this to show in the card summary
SHORT_CHANGE_WALK_M = 100  # a shorter walk between rides is told on the boarding stop, not as its own row
RISKY_SPREAD_SECONDS = 10 * 60  # a usual winner needs at least this late spread before rescuing safer alternatives
MIN_LATE_SAVING_SECONDS = 8 * 60  # minimum arrive_by gain to keep a journey beaten on usual times
TRANSFER_PENALTY_SECONDS = 3 * 60  # each extra change costs this much usual time in the reliability tradeoff
MAX_EXTRA_WALK_SECONDS = 8 * 60  # cap extra walking when rescuing a safer alternative


def search_key(text: str) -> str:
    """Lowercase, accent-free form used for stop search; ``ł`` has no Unicode decomposition, so map it explicitly."""
    decomposed = unicodedata.normalize("NFKD", text.lower().replace("ł", "l"))
    return " ".join("".join(c for c in decomposed if not unicodedata.combining(c)).split())


def available_dates(path: Path) -> list[date]:
    """Service dates the artifact covers, oldest first."""
    meta = fetch_one(path, "select first_date, last_date from planner_metadata limit 1")
    if not meta:
        return []
    first, last = meta["first_date"], meta["last_date"]
    return [first + timedelta(days=offset) for offset in range((last - first).days + 1)]


def suggest(path: Path, query: str) -> list[dict[str, Any]]:
    """Stop groups matching typed text: exact name, then name prefix, then word prefix, then busier stops."""
    key = search_key(query)
    if len(key) < MIN_QUERY_LENGTH:
        return []
    return fetch_all(
        path,
        """
        select stop_group_id, name, lines
        from planner_stop_group
        where contains(search_key, ?)
        order by search_key = ? desc, starts_with(search_key, ?) desc, contains(search_key, ' ' || ?) desc, visits desc, name
        limit ?
        """,
        [key, key, key, key, SUGGESTIONS],
    )


def resolve_stop_group(path: Path, stop_group_id: str | None, typed: str | None) -> dict[str, Any] | None:
    """The chosen group, or the best match for typed text that no longer names the chosen group."""
    chosen = None
    if stop_group_id:
        chosen = fetch_one(
            path, "select stop_group_id, name, lines from planner_stop_group where stop_group_id = ?", [stop_group_id]
        )
    if typed and (chosen is None or search_key(typed) != search_key(chosen["name"])):
        matches = suggest(path, typed)
        chosen = matches[0] if matches else None
    return chosen


def stop_locations(path: Path, stop_group_ids: list[str]) -> dict[str, dict[str, float]]:
    """The middle of each group's posts, to show on the map; routing still uses every post."""
    if not stop_group_ids or not _has_table(path, "planner_stop_post"):
        return {}
    rows = fetch_all(
        path,
        """
        select g.id, avg(p.lat) as lat, avg(p.lon) as lon
        from (select unnest(?::varchar[]) as id) g join planner_stop_post p on starts_with(p.stop_id, g.id)
        where p.lat is not null and p.lon is not null
        group by g.id
        """,
        [stop_group_ids],
    )
    return {row["id"]: {"lat": round(row["lat"], 6), "lon": round(row["lon"], 6)} for row in rows}


def connections(
    path: Path, origin: str | journey.Point, destination: str | journey.Point, day: date, after_sod: int
) -> list[dict[str, Any]]:
    """Journey cards around the best one leaving at or after a time, by departure."""
    return search(path, origin, destination, day, after_sod).cards


class Listing(NamedTuple):
    """Cards by departure, and whether the list goes on past either end."""

    cards: list[dict[str, Any]]
    earlier: bool = False
    later: bool = False
    missed: bool = False  # nothing leaves after the time, or arrives by it


class _Option(NamedTuple):
    """A journey with its times as moments: a list can span the networks of two service days."""

    found: journey.Journey
    day: date
    current: live_times.LiveView | None
    metrics: _CardMetrics

    @property
    def leave(self) -> datetime:
        return _moment(self.day, self.metrics.leave_by)

    @property
    def late(self) -> datetime:
        return _moment(self.day, self.metrics.arrive_by)

    @property
    def cost(self) -> timedelta:
        return timedelta(seconds=TRANSFER_PENALTY_SECONDS * self.metrics.changes)


def search(  # noqa: PLR0913
    path: Path,
    origin: str | journey.Point,
    destination: str | journey.Point,
    day: date,
    sod: int,
    now: datetime | None = None,
    *,
    arriving: bool = False,
    dates: Sequence[date] = (),
    earlier: int = 0,
    later: int = 0,
) -> Listing:
    """Journey cards around the best one for a time to leave after, or (arriving) to arrive by.

    The best is the first to arrive, or the last to leave of those that hold the deadline even if the vehicles run
    late; an extra change has to win TRANSFER_PENALTY_SECONDS. earlier and later say how many times the reader grew
    either end: the cards already shown stay. dates are the published days, for lists reaching over midnight.

    With now, today's trips follow the live positions when there are any (live_times.latest), and journeys that left
    before now are listed only for a departure time that has passed, or once the reader asks for earlier ones.

    The router keeps journeys that win on the late-case arrival; a journey is also dropped when another leaves
    no earlier and is expected to arrive no later, with no more changes or enough time won for them, unless every
    usual winner beating it has a wide late spread and the dropped journey offers a substantially earlier
    conservative arrival worth its usual-time, transfer and walking cost.
    """
    at = _moment(day, sod)
    started = now.replace(second=0, microsecond=0, tzinfo=None) if now is not None else None
    if started is not None and day < started.date():
        started = None  # a past day is only looked up
    before_count, after_count = (RESULTS + AROUND + EXTRA_CANDIDATES + MORE * grown for grown in (earlier, later))
    browse = _Browse(path, origin, destination, dates or (day,), now)
    if arriving:
        before = browse.back(before_count, by=at, not_before=started)
        if before:
            best = max(before[-RESULTS:], key=lambda o: (o.leave - o.cost, -o.metrics.arrive))
            # Later journeys miss the deadline: they are listed for comparison, after the last one that holds it.
            after = browse.forward(max(o.leave for o in before) + timedelta(minutes=1), after_count)
        else:
            # Leaving any earlier and still arriving late would be a longer journey than the router offers.
            start = at - timedelta(seconds=journey.MAX_JOURNEY_S)
            after = browse.forward(max(start, started) if started else start, after_count)
            best = min(after[:RESULTS], key=lambda o: (o.late, -o.metrics.leave_by), default=None)
            after = after[after.index(best) :] if best else []
        missed = not before
    else:
        after = browse.forward(at, after_count)
        missed = not after
        best = min(
            after[:RESULTS], key=lambda o: (o.metrics.arrive + o.cost.seconds, -o.metrics.leave_by), default=None
        )
        before = browse.back(before_count, before=at, not_before=started) if started is None or started < at else []
    # Once nothing that can still be caught is left to list, the earlier ones are those already gone.
    gone: list[_Option] = []
    unsearched = False
    if started is not None and len(before) < before_count and at - started <= SEARCHED_BACK:
        if earlier:
            gone = browse.back(
                before_count,
                by=at if arriving and before else None,
                before=started if arriving else min(at, started),
            )
        else:
            unsearched = True
    options = gone + before + after
    if not options:
        return Listing([], unsearched, missed=missed)
    middle = options.index(best) if best else len(options) - 1
    start, end = _window(options, middle, len(gone) if best else 0, earlier, later)
    cards = browse.cards(options[start:end])
    for card, option in zip(cards, options[start:end], strict=True):
        card["best"] = option is best
    crossing = len(gone) + len(before)  # where the list crosses the requested time
    if arriving and not before:
        crossing = max((i for i, o in enumerate(gone, 1) if o.late <= at), default=0)
    if start < crossing < end:
        cards[crossing - start]["crossing"] = True
    return Listing(cards, start > 0 or unsearched, end < len(options), missed)


def _window(options: list[_Option], middle: int, first: int, earlier: int, later: int) -> tuple[int, int]:
    """The shown part: AROUND each side of the middle, a short side filled from the other, then what was added.

    The view before adding starts at first or later.
    """
    start = max(first, min(middle - AROUND, len(options) - RESULTS))
    end = max(middle + AROUND + 1, start + RESULTS)
    while options[start].leave < options[middle].leave - EARLIER_SHOWN:
        start += 1
    return max(0, start - MORE * earlier), min(len(options), end + MORE * later)


def _moment(day: date, seconds: int) -> datetime:
    return datetime.combine(day, time()) + timedelta(seconds=seconds)


def _seconds(at: datetime, day: date) -> int:
    return round((at - datetime.combine(day, time())).total_seconds())


class _Browse:
    """One request's searches between two places, over the published days."""

    def __init__(
        self,
        path: Path,
        origin: str | journey.Point,
        destination: str | journey.Point,
        dates: Sequence[date],
        now: datetime | None,
    ) -> None:
        self.path, self.origin, self.destination = path, origin, destination
        self.dates, self.now = dates, now

    def _network(self, day: date) -> tuple[journey.Network, live_times.LiveView | None]:
        net = journey.network(self.path, day)
        current = live_times.latest(self.path, net, day, self.now) if self.now is not None else None
        return (current.net if current is not None else net), current

    def forward(self, at: datetime, count: int) -> list[_Option]:
        """Up to count journeys leaving at or after a time."""
        day = min(max(at.date(), self.dates[0]), self.dates[-1])
        net, current = self._network(day)
        start, useful = _seconds(at, day), _unbeaten
        found = route_cache.get(
            net,
            (self.origin, self.destination, start, count, useful),
            lambda: journey.plan(net, self.origin, self.destination, start, count, useful=useful),
        )
        return [_Option(j, day, current, _card_metrics(j)) for j in found]

    def back(
        self,
        count: int,
        *,
        by: datetime | None = None,
        before: datetime | None = None,
        not_before: datetime | None = None,
    ) -> list[_Option]:
        """At least count journeys, if they exist, leaving before a time or arriving by one."""
        at = before or by
        if at is None:
            raise ValueError("a time to search back from is required")
        day = at.date()
        previous = day - timedelta(days=1)
        if _seconds(at, day) < journey.PROFILE_SPAN_S and previous in self.dates:
            day = previous  # its network has the evening before, not just the trips running past midnight
        net, current = self._network(day)
        # Without the previous day, midnight is as far as the network is complete.
        floor = max(0, _seconds(not_before, day)) if not_before is not None else 0
        by_s = _seconds(by, day) if by is not None else None
        before_s = _seconds(before, day) if before is not None else None
        useful = _unbeaten
        key = ("back", self.origin, self.destination, by_s, before_s, floor, count, useful)
        found = route_cache.get(
            net,
            key,
            lambda: journey.plan_back(
                net,
                self.origin,
                self.destination,
                count,
                useful,
                by=by_s,
                before=before_s,
                not_before=floor,
            ),
        )
        return [_Option(j, day, current, _card_metrics(j)) for j in found]

    def cards(self, options: list[_Option]) -> list[dict[str, Any]]:
        """Card models; each card names the service day its times and trips count from."""
        cards = []
        for day, group in groupby(options, key=lambda o: o.day):
            same = list(group)
            found = [o.found for o in same]
            made = _cards(self.path, found, self.origin, self.destination, day, same[0].current)
            cards += [{**card, "day": day} for card in made]
        return cards


def _cards(  # noqa: PLR0913
    path: Path,
    shown: list[journey.Journey],
    origin: str | journey.Point,
    destination: str | journey.Point,
    day: date,
    current: live_times.LiveView | None,
) -> list[dict[str, Any]]:
    endpoints = {
        stop: endpoint
        for stop, endpoint in ((journey.ORIGIN_POINT, origin), (journey.DESTINATION_POINT, destination))
        if isinstance(endpoint, journey.Point)
    }
    points = {stop: endpoint.name or f"{endpoint.lat:g}, {endpoint.lon:g}" for stop, endpoint in endpoints.items()}
    details = _CardDetails(path, shown, day, {stop: [p.lon, p.lat] for stop, p in endpoints.items()})
    return [_connection(path, result, day, current, points=points, details=details) for result in shown]


class _CardMetrics(NamedTuple):
    leave_by: int
    changes: int
    arrive: int
    arrive_by: int
    walk_s: int
    last_trip: int | None


def _unbeaten(found: list[journey.Journey]) -> list[journey.Journey]:
    """Journeys shown to passengers, ordered by leave-by minute then usual arrival.

    The router's front holds every late-case winner, often a change that saves a minute only in the late case.
    Drop journeys beaten on leave-by minute, changes and usual arrival minute (_beats), unless every usual winner that
    beats them has a wide late spread and the candidate delivers a large late-case saving worth its extra
    usual duration, changes and walking without an equally safe usual card leaving no earlier.
    """
    metrics = [_card_metrics(result) for result in found]
    usual_keys = [(m.leave_by, m.changes, m.arrive) for m in metrics]
    usual_indices = [i for i, key in enumerate(usual_keys) if not any(_beats(other, key) for other in usual_keys)]
    usual = [metrics[i] for i in usual_indices]

    rescued_indices = [i for i in range(len(found)) if _should_rescue(metrics[i], usual_keys[i], usual)]
    # Drop rescued alternatives beaten by another rescued alternative without a large further late-case gain.
    kept_rescued = [
        i
        for i in rescued_indices
        if not any(
            _beats(usual_keys[j], usual_keys[i])
            and metrics[j].arrive_by - metrics[i].arrive_by < MIN_LATE_SAVING_SECONDS
            for j in rescued_indices
        )
    ]

    kept_indices = usual_indices + kept_rescued
    kept_indices.sort(key=lambda i: (metrics[i].leave_by, metrics[i].arrive, metrics[i].changes, metrics[i].arrive_by))
    return [found[i] for i in kept_indices]


def _should_rescue(candidate: _CardMetrics, key: tuple[int, int, int], usual: list[_CardMetrics]) -> bool:
    """Whether a journey beaten on usual criteria should still be shown as a safer alternative."""
    beaters = [other for other in usual if _beats((other.leave_by, other.changes, other.arrive), key)]
    if not beaters:
        return False
    if any(
        other.leave_by >= candidate.leave_by and other.arrive_by - candidate.arrive_by < MIN_LATE_SAVING_SECONDS
        for other in usual
    ):
        return False
    return all(_worth_rescuing(beater, candidate) for beater in beaters)


def _worth_rescuing(beater: _CardMetrics, candidate: _CardMetrics) -> bool:
    """Whether candidate's conservative-arrival gain justifies keeping it beside a risky usual winner."""
    # Boarding the same final vehicle at an earlier post can lower its conservative bound without changing the ride.
    if beater.last_trip is not None and beater.last_trip == candidate.last_trip:
        return False
    if beater.arrive_by - beater.arrive < RISKY_SPREAD_SECONDS:
        return False
    if candidate.walk_s - beater.walk_s > MAX_EXTRA_WALK_SECONDS:
        return False
    late_saving = beater.arrive_by - candidate.arrive_by
    extra_duration = (beater.leave_by - candidate.leave_by) + (candidate.arrive - beater.arrive)
    cost = extra_duration + TRANSFER_PENALTY_SECONDS * (candidate.changes - beater.changes)
    return late_saving >= MIN_LATE_SAVING_SECONDS and late_saving > cost


def _card_metrics(result: journey.Journey) -> _CardMetrics:
    expected = float(result.depart)
    walk_s = 0
    last_trip: int | None = None
    for leg in result.legs:
        if isinstance(leg, journey.Walk):
            expected += leg.walk_s
            walk_s += leg.walk_s
        else:
            expected = float(leg.arrive or 0)
            last_trip = leg.trip_key
    return _CardMetrics(
        leave_by=_floor_minute(result.depart),
        changes=result.vehicles - 1,
        arrive=_round_minute(expected),
        arrive_by=_ceil_minute(result.arrive_late),
        walk_s=walk_s,
        last_trip=last_trip,
    )


def _beats(key: tuple[int, int, int], other: tuple[int, int, int]) -> bool:
    """Leaves no earlier and usually arrives no later; equal keys beat neither.

    Each extra change has to win TRANSFER_PENALTY_SECONDS between the two ends, and never beats a direct ride.
    """
    if key == other or key[0] < other[0] or key[2] > other[2]:
        return False
    extra = key[1] - other[1]
    won = (key[0] - other[0]) + (other[2] - key[2])
    return extra <= 0 or (other[1] > 0 and won >= TRANSFER_PENALTY_SECONDS * extra)


class _CardDetails:
    """One request's artifact rows: batch rides, shapes and posts, reuse raw walk lookups."""

    def __init__(
        self, path: Path, results: list[journey.Journey], day: date, places: dict[str, list[float]] | None = None
    ) -> None:
        self.path = path
        self.walks: dict[tuple[str, str], dict[str, Any] | None] = {}
        # [lon, lat] by stop id; map points searched from stand in for posts.
        self.coords: dict[str, list[float] | None] = dict(places or {})
        self.shapes: dict[str, live.Shape | None] | None = None
        keys = list(
            dict.fromkeys(
                (leg.trip_key, leg.board_sequence, leg.alight_sequence)
                for result in results
                for leg in result.legs
                if isinstance(leg, journey.Ride)
            )
        )
        self.rides: dict[tuple[int, int, int], dict[str, Any]] = {}
        if not keys:
            return
        values = ",".join("(?, ?, ?)" for _ in keys)
        rows = fetch_all(
            path,
            f"""
            with requested(trip_key, board_sequence, alight_sequence) as (values {values})
            select t.trip_key, t.mode, t.line, t.headsign,
                b.stop_sequence as board_sequence, a.stop_sequence as alight_sequence,
                b.stop_id as board_stop_id, a.stop_id as alight_stop_id,
                b.stop_name as board_name, a.stop_name as alight_name,
                t.shape_id, b.shape_dist_m as board_dist_m, a.shape_dist_m as alight_dist_m,
                b.scheduled_sod + ? * (t.service_date - ?::date) as board_scheduled,
                a.scheduled_sod + ? * (t.service_date - ?::date) as alight_scheduled,
                a.stop_sequence - b.stop_sequence as stop_count
            from requested r join planner_trip t using (trip_key)
            join planner_stop b on b.trip_key = r.trip_key and b.stop_sequence = r.board_sequence
            join planner_stop a on a.trip_key = r.trip_key and a.stop_sequence = r.alight_sequence
            """,  # noqa: S608 - only placeholder groups are interpolated; all values are bound
            [*(value for key in keys for value in key), DAY_SECONDS, day, DAY_SECONDS, day],
        )
        self.rides = {(row["trip_key"], row["board_sequence"], row["alight_sequence"]): row for row in rows}

    def ride(self, leg: journey.Ride) -> dict[str, Any]:
        """A leg's static labels and timetable times, retaining the missing-leg error."""
        row = self.rides.get((leg.trip_key, leg.board_sequence, leg.alight_sequence))
        if row is None or leg.depart is None or leg.arrive is None or leg.arrive_late is None:
            raise ValueError("journey leg missing from the planner artifact")
        return row

    def walk(self, leg: journey.Walk, points: dict[str, str]) -> dict[str, Any]:
        """Reuse artifact rows, never per-leg distance or point-label overrides."""
        key = (leg.from_stop, leg.to_stop)
        if key not in self.walks:
            self.walks[key] = fetch_one(
                self.path,
                """
                select (select any_value(stop_name) from planner_stop where stop_id = ?) as from_name,
                    (select any_value(stop_name) from planner_stop where stop_id = ?) as to_name,
                    (select min(distance_m) from planner_footpath where from_stop_id = ? and to_stop_id = ?) as distance_m
                """,
                [leg.from_stop, leg.to_stop, leg.from_stop, leg.to_stop],
            )
        raw = self.walks[key]
        row = dict(raw) if raw is not None else None
        if row is not None:
            row["from_name"] = points.get(leg.from_stop, row["from_name"])
            row["to_name"] = points.get(leg.to_stop, row["to_name"])
            if leg.distance_m is not None:
                row["distance_m"] = leg.distance_m
        if row is None or row["from_name"] is None or row["to_name"] is None:
            raise ValueError("journey walk missing from the planner artifact")
        return row

    def coord(self, stop_id: str) -> list[float] | None:
        """[lon, lat] of a post or searched point; the first lookup loads every post this request's rides touch."""
        if stop_id not in self.coords:
            wanted = {stop_id}
            for row in self.rides.values():
                wanted.update((row["board_stop_id"], row["alight_stop_id"]))
            wanted -= self.coords.keys()
            self.coords.update(dict.fromkeys(wanted))
            if _has_table(self.path, "planner_stop_post"):
                rows = fetch_all(
                    self.path,
                    "select stop_id, lon, lat from planner_stop_post where stop_id in (select unnest(?::varchar[]))",
                    [sorted(wanted)],
                )
                self.coords.update({row["stop_id"]: [float(row["lon"]), float(row["lat"])] for row in rows})
        return self.coords[stop_id]

    def ride_path(self, row: dict[str, Any]) -> list[list[float]] | None:
        """The ride along its shape, or a straight line between the posts where the shape cannot be cut."""
        if self.shapes is None:
            self.shapes = _load_shapes(self.path, {r["shape_id"] for r in self.rides.values() if r["shape_id"]})
        shape = self.shapes.get(row["shape_id"] or "")
        start, end = row["board_dist_m"], row["alight_dist_m"]
        if shape is not None and start is not None and end is not None and 0 <= start < end:
            return shape.path(start, end)
        ends = self.coord(row["board_stop_id"]), self.coord(row["alight_stop_id"])
        return [ends[0], ends[1]] if ends[0] and ends[1] else None


def _has_table(path: Path, table: str) -> bool:
    return fetch_one(path, "select 1 from information_schema.tables where table_name = ?", [table]) is not None


def _load_shapes(path: Path, shape_ids: set[str]) -> dict[str, live.Shape | None]:
    if not shape_ids or not _has_table(path, "planner_shape"):
        return {}
    rows = fetch_all(
        path,
        "select shape_id, lat, lon, dist_m from planner_shape where shape_id in (select unnest(?::varchar[]))",
        [sorted(shape_ids)],
    )
    return {
        row["shape_id"]: live.Shape(row["lat"], row["lon"], row["dist_m"])
        for row in rows
        if len(row["lat"]) >= 2 and len(row["lat"]) == len(row["lon"]) == len(row["dist_m"])  # noqa: PLR2004
    }


def post_label(stop_id: str) -> str:
    """Which post of a stop: ZTM bus and tram posts are the stop group plus a two-digit number."""
    if "M:" in stop_id:
        return "metro"
    if len(stop_id) == 4:  # noqa: PLR2004 - SKM stations are bare four-digit groups
        return "train"
    return stop_id[4:]


def _stop_node(stop_id: str, name: str) -> dict[str, Any]:
    post = "" if stop_id in {journey.ORIGIN_POINT, journey.DESTINATION_POINT} else post_label(stop_id)
    return {"kind": "stop", "stop_id": stop_id, "name": name, "post": post}


def _connection(  # noqa: PLR0913
    path: Path,
    result: journey.Journey,
    day: date,
    current: live_times.LiveView | None = None,
    *,
    points: dict[str, str] | None = None,
    details: _CardDetails | None = None,
) -> dict[str, Any]:
    """Card model: summary chips and an itinerary of stop nodes joined by ride or walk segments.

    Stop times shown are expected times; a boarding node also shows when to be there (the never-early margin).
    A change at the same post is one node with both an arrival and a departure.
    """
    if details is None:
        details = _CardDetails(path, [result], day)
    nodes: list[dict[str, Any]] = []  # nodes[i] and nodes[i + 1] are joined by segments[i]
    segments: list[dict[str, Any]] = []
    chips: list[dict[str, Any]] = []
    legs: list[dict[str, Any] | None] = []  # the map's legs; None where coordinates are missing
    approach: dict[str, Any] | None = None
    expected: float = result.depart
    for leg in result.legs:
        if isinstance(leg, journey.Walk):
            walk = details.walk(leg, points or {})
            if not nodes:
                nodes.append({**_stop_node(leg.from_stop, walk["from_name"]), "depart": _floor_minute(result.depart)})
            minutes = max(1, math.ceil(leg.walk_s / 60))
            segments.append({"kind": "walk", "minutes": minutes, "distance_m": walk["distance_m"]})
            chips.append({"kind": "walk", "minutes": minutes})
            ends = details.coord(leg.from_stop), details.coord(leg.to_stop)
            # Footpaths have no geometry in the artifact; the map draws them straight.
            legs.append({"kind": "walk", "path": [ends[0], ends[1]]} if ends[0] and ends[1] else None)
            expected += leg.walk_s
            nodes.append({**_stop_node(leg.to_stop, walk["to_name"]), "arrive": _round_minute(expected)})
            continue
        ride = details.ride(leg)
        depart, arrive = float(leg.depart or 0), float(leg.arrive or 0)
        if not nodes or nodes[-1]["stop_id"] != ride["board_stop_id"]:
            nodes.append(_stop_node(ride["board_stop_id"], ride["board_name"]))
        board = nodes[-1]
        board.update(
            depart=_round_minute(depart),
            depart_differs=differs_from_timetable(depart, ride["board_scheduled"]),
            board_scheduled=ride["board_scheduled"],
            be_by=_floor_minute(leg.board_by),
        )
        if any(seg["kind"] == "ride" for seg in segments):
            # A change; the router already guarantees it holds when the previous vehicle runs late.
            board["wait_minutes"] = max(0, round((depart - expected) / 60))
        segments.append({
            "kind": "ride",
            "trip_key": ride["trip_key"],
            "mode": ride["mode"],
            "line": ride["line"],
            "headsign": ride["headsign"],
            "board_sequence": ride["board_sequence"],
            "alight_sequence": ride["alight_sequence"],
            "stop_count": ride["stop_count"],
            "minutes": max(1, round((arrive - depart) / 60)),
            "live": _live_ride(current, leg) if current is not None else None,
        })  # fmt: skip
        chips.append(
            {"kind": "ride", "mode": ride["mode"], "line": ride["line"], "live": segments[-1]["live"] is not None}
        )
        ride_path = details.ride_path(ride)
        legs.append(
            {"kind": "ride", "mode": ride["mode"], "line": ride["line"], "path": ride_path} if ride_path else None
        )
        live_ride = segments[-1]["live"]
        if approach is None and live_ride is not None and live_ride["approach"] is not None:
            approach = {**live_ride["approach"], "mode": ride["mode"], "line": ride["line"]}
        expected = arrive
        nodes.append({
            **_stop_node(ride["alight_stop_id"], ride["alight_name"]),
            "arrive": _round_minute(arrive),
            "arrive_differs": differs_from_timetable(arrive, ride["alight_scheduled"]),
            "alight_scheduled": ride["alight_scheduled"],
        })  # fmt: skip
    for i, seg in enumerate(segments):
        # nodes[i] is where the walk starts and nodes[i + 1] where it ends; only changes between rides fold.
        short = seg["kind"] == "walk" and seg["distance_m"] is not None and seg["distance_m"] < SHORT_CHANGE_WALK_M
        if short and 0 < i < len(segments) - 1:
            seg["short"] = True
            nodes[i + 1]["walk_m"] = seg["distance_m"]
    first_board = next(n for n in nodes if "be_by" in n)
    first_ride = next(seg for seg in segments if seg["kind"] == "ride")
    return {
        "depart": result.depart,  # seconds, for pagination; the card shows leave_by
        "leave_by": _floor_minute(result.depart),
        "initial_walk": isinstance(result.legs[0], journey.Walk),
        "from_name": first_board["name"],
        "from_post": first_board["post"],
        # The summary's detail line: when to be at the first stop, and (while live) where its vehicle is now.
        "first_ride": {"be_by": first_board["be_by"], "live": first_ride["live"]},
        "arrive": _round_minute(expected),
        "arrive_by": _ceil_minute(result.arrive_late),
        "duration_minutes": max(1, math.ceil((expected - result.depart) / 60)),
        "changes": result.vehicles - 1,
        # Walks to the first ride and from the last are implied by the search's own ends.
        "chips": [
            chip
            for i, chip in enumerate(chips)
            if chip["kind"] == "ride" or (0 < i < len(chips) - 1 and chip["minutes"] > SUMMARY_CHANGE_WALK_MINUTES)
        ],
        "timeline": [item for pair in zip(nodes, [*segments, None], strict=True) for item in pair if item],
        "live": any(chip.get("live") for chip in chips),
        # Every ride, not just the first: two connections can share a first ride, and the key is the card's id.
        "key": "_".join(
            f"{seg['trip_key']}-{seg['board_sequence']}-{seg['alight_sequence']}"
            for seg in segments
            if seg["kind"] == "ride"
        ),
        # One map of the whole connection, with the first live vehicle still on its way to the boarding stop.
        "map": {"legs": legs, "approach": approach} if legs and all(legs) else None,
    }


def _live_ride(current: live_times.LiveView, leg: journey.Ride) -> dict[str, Any] | None:
    """Where the ride's vehicle is now: on this trip, waiting at its first stop, or still on its previous trip.

    status picks the wording, late the minutes beyond the timetable there; approach joins the vehicle to the
    boarding stop along the shapes, and is None once the vehicle is at the stop or past it.
    """
    matcher = current.matcher
    net = matcher.net
    row, length = net.trip_index[leg.trip_key]
    trip = bisect_right(net.trip_rows, row) - 1
    board = row + list(net.seqs[row : row + length]).index(leg.board_sequence)
    fix, before = current.fixes.get(trip), None
    if fix is None:
        before = matcher.previous_trip.get(trip)
        fix = current.fixes.get(before) if before is not None else None
        if fix is None or before is None:
            return None
    line: list[list[float]] = []
    shapes = matcher.shapes
    if before is not None:
        shape = shapes.get(net.trip_meta[before][4] or "")
        if shape is not None:
            line += shape.path(fix.dist_m, net.shape_dist[matcher.rows(before).stop - 1])
    shape = shapes.get(net.trip_meta[trip][4] or "")
    if shape is not None:
        start = fix.dist_m if before is None else net.shape_dist[row]
        line += shape.path(start, net.shape_dist[board])
    late = round(fix.delay_s / 60)
    status = "previous" if before is not None else "waiting" if fix.waiting else "running"
    at_stop = before is None and fix.dist_m >= net.shape_dist[board] - live_times.PASSED_M
    approach = None if at_stop or not line else {"vehicle": [round(fix.lon, 6), round(fix.lat, 6)], "path": line}
    return {"status": status, "late": late, "approach": approach}


def trip_stops(  # noqa: PLR0913
    path: Path, trip_key: int, board_sequence: int, alight_sequence: int, day: date, now: datetime | None = None
) -> list[dict[str, Any]]:
    """Stops from boarding to alighting with the trip's expected times, as the router uses them (live with now)."""
    rows = fetch_all(
        path,
        """
        select s.stop_sequence, s.stop_name, s.stop_id,
            s.scheduled_sod + ? * (t.service_date - ?::date) as scheduled,
            s.expected_sod + ? * (t.service_date - ?::date) as expected_sod, s.leave_by_offset_s
        from planner_stop s join planner_trip t using (trip_key)
        where s.trip_key = ? and s.stop_sequence between ? and ?
        order by s.stop_sequence
        """,
        [DAY_SECONDS, day, DAY_SECONDS, day, trip_key, board_sequence, alight_sequence],
    )
    if not rows:
        return []
    board = rows[0]
    depart = board["expected_sod"]
    if board["leave_by_offset_s"] is not None:
        depart = max(depart, board["scheduled"] + board["leave_by_offset_s"])
    current = live_times.latest(path, journey.network(path, day), day, now) if now is not None else None
    if current is not None and trip_key in current.net.trip_index:
        net = current.net
        start, length = net.trip_index[trip_key]
        by_sequence = {net.seqs[row]: row for row in range(start, start + length)}
        for row in rows:
            if row["stop_sequence"] in by_sequence:
                row["expected_sod"] = net.expected[by_sequence[row["stop_sequence"]]]
        if board["stop_sequence"] in by_sequence:
            depart = net.depart[by_sequence[board["stop_sequence"]]]
    stops = []
    for row in rows:
        expected = max(row["expected_sod"], depart)
        stops.append(
            {**row, "expected": _round_minute(expected), "differs": differs_from_timetable(expected, row["scheduled"])}
        )
    return stops


def differs_from_timetable(expected: float, scheduled: float) -> bool:
    """Whether an expected time is far enough from the timetable to point out."""
    return abs(expected - scheduled) >= TIMETABLE_FLAG_SECONDS


def clock(sod: float | None) -> str:
    """HH:MM for seconds after midnight; times past midnight wrap."""
    if sod is None:
        return ""
    minutes = round(sod) // 60
    return f"{minutes // 60 % 24:02d}:{minutes % 60:02d}"


def parse_clock(text: str | None, default: int) -> int:
    """Seconds after midnight for ``HH:MM``; ``default`` for anything else."""
    try:
        hours, minutes = (int(part) for part in (text or "").split(":")[:2])
    except ValueError:
        return default
    if not (0 <= hours < 24 and 0 <= minutes < 60):  # noqa: PLR2004
        return default
    return hours * 3600 + minutes * 60


def _round_minute(seconds: float) -> int:
    return round(seconds / 60) * 60


def _floor_minute(seconds: float) -> int:
    return math.floor(seconds / 60) * 60


def _ceil_minute(seconds: float) -> int:
    return math.ceil(seconds / 60) * 60


def get_page(
    path: Path, args: dict[str, str], today: date, now_sod: int, now: datetime | None = None
) -> dict[str, Any]:
    """Template context for stop or point endpoints and their journeys (live with now).

    endpoint_args contains canonical endpoint URL parameters for pagination, swap and language links.
    Invalid or partial coordinates take precedence over stop IDs and cannot fall back to a stop search.
    """
    published = available_dates(path)
    # Past days are useless to plan; a build that is all past (a stale artifact) still offers its days.
    dates = [d for d in published if d >= today] or published
    requested = parse_date(args.get("date"))
    # Default to today; outside the published window fall back to its first day.
    day = requested if requested in dates else today if today in dates else (dates[0] if dates else today)
    after = parse_clock(args.get("time"), now_sod)
    origin = resolve_endpoint(path, args, "from")
    destination = resolve_endpoint(path, args, "to")
    endpoint_args = {}
    for field, endpoint in (("from", origin), ("to", destination)):
        if endpoint:
            if endpoint.get("kind") == "point":
                endpoint_args[f"{field}_lat"] = str(endpoint["lat"])
                endpoint_args[f"{field}_lon"] = str(endpoint["lon"])
            else:
                endpoint_args[field] = endpoint["stop_group_id"]
            endpoint_args[f"q_{field}"] = endpoint["name"]
    arriving = args.get("mode") == "arrive"
    grown = {side: min(max(_count(args.get(side)), 0), MAX_MORE) for side in ("earlier", "later")}
    listing = Listing([])
    if origin and destination:
        start, end = _router_endpoint(origin), _router_endpoint(destination)
        if start != end:
            listing = search(path, start, end, day, after, now, arriving=arriving, dates=dates, **grown)
    return {
        "dates": dates,
        "today": today,
        "day": day,
        "time": clock(after),
        "origin": origin,
        "destination": destination,
        "endpoint_args": endpoint_args,
        "results": listing.cards,
        "arriving": arriving,
        "mode_args": {"mode": "arrive"} if arriving else {},
        # The list as shown, and with one more step at either end.
        "grown": {side: count for side, count in grown.items() if count},
        "grow": {
            side: {**{s: n for s, n in grown.items() if n}, side: grown[side] + 1}
            for side, more in (("earlier", listing.earlier), ("later", listing.later))
            if more and grown[side] < MAX_MORE
        },
        "missed": listing.missed,
        "searched": any(args.get(key) for key in ("from", "q_from", "to", "q_to"))
        or any(key in args for key in ("from_lat", "from_lon", "to_lat", "to_lon")),
    }


def _count(text: str | None) -> int:
    try:
        return int(text or 0)
    except ValueError:
        return 0


def resolve_endpoint(path: Path, args: dict[str, str], field: str) -> dict[str, Any] | None:
    """Resolve URL coordinates or a stop group; supplied coordinate keys always take precedence."""
    if f"{field}_lat" in args or f"{field}_lon" in args:
        try:
            point = journey.Point(float(args[f"{field}_lat"]), float(args[f"{field}_lon"]))
        except (KeyError, ValueError, OverflowError):
            return None
        name = (args.get(f"q_{field}") or "").strip() or f"{point.lat:g}, {point.lon:g}"
        return {"kind": "point", "name": name, "stop_group_id": None, "lat": point.lat, "lon": point.lon}
    stop = resolve_stop_group(path, args.get(field), args.get(f"q_{field}"))
    return {**stop, "at": stop_locations(path, [stop["stop_group_id"]]).get(stop["stop_group_id"])} if stop else None


def _router_endpoint(endpoint: dict[str, Any]) -> str | journey.Point:
    if endpoint.get("kind") == "point":
        return journey.Point(endpoint["lat"], endpoint["lon"], endpoint["name"])
    return endpoint["stop_group_id"]


def parse_date(text: str | None) -> date | None:
    """ISO date, or None for missing or malformed input."""
    try:
        return date.fromisoformat(text) if text else None
    except ValueError:
        return None
