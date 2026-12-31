"""Offline unit tests for GTFS-RT protobuf parsing and conditional HTTP fetching."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

from google.transit import gtfs_realtime_pb2

from gtfs_rt_audit.feed import fetch_feed, parse_feed_bytes, parse_trip_id_metadata, parse_vehicle_id


def _build_feed_bytes(
    *,
    header_ts: int,
    vehicles: list[dict[str, object]],
    include_alert: bool = False,
) -> bytes:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.incrementality = gtfs_realtime_pb2.FeedHeader.FULL_DATASET
    feed.header.timestamp = header_ts

    for idx, item in enumerate(vehicles):
        entity = feed.entity.add()
        entity.id = str(item.get("entity_id", f"entity-{idx}"))
        vp = entity.vehicle
        if "trip_id" in item and item["trip_id"] is not None:
            vp.trip.trip_id = str(item["trip_id"])
        if "route_id" in item and item["route_id"] is not None:
            vp.trip.route_id = str(item["route_id"])
        if "vehicle_id" in item and item["vehicle_id"] is not None:
            vp.vehicle.id = str(item["vehicle_id"])
        if "label" in item and item["label"] is not None:
            vp.vehicle.label = str(item["label"])
        ts_value = item.get("timestamp")
        if isinstance(ts_value, int):
            vp.timestamp = ts_value

    if include_alert:
        alert_entity = feed.entity.add()
        alert_entity.id = "alert-1"
        alert_entity.alert.header_text.translation.add().text = "Detour"

    return feed.SerializeToString()


def test_parse_mkuran_verified_protobuf_structure() -> None:
    header_ts = int(datetime(2026, 12, 28, 11, 7, 8, tzinfo=UTC).timestamp())
    ping_ts = int(datetime(2026, 12, 28, 11, 7, 0, tzinfo=UTC).timestamp())

    payload = _build_feed_bytes(
        header_ts=header_ts,
        include_alert=True,
        vehicles=[
            {
                "entity_id": "V/1/6",
                "vehicle_id": "V/1/6",
                "label": "3238",
                "trip_id": "2026-12-28:1:PcS:6:1211",
                "timestamp": ping_ts,
            },
            {
                "entity_id": "V/136/017",
                "vehicle_id": "V/136/017",
                "label": "5908",
                "trip_id": "2026-12-28:136:PcS:017:1307",
                "timestamp": ping_ts,
            },
            {
                "entity_id": "V/L-3/M2",
                "vehicle_id": "V/L-3/M2",
                "label": "70015",
                "trip_id": "2026-12-28:L-3:PcS:M2:1208",
                "timestamp": 0,  # falls back to feed header timestamp
            },
            {
                "entity_id": "V/194/2",
                "vehicle_id": "V/194/2",
                "label": "4238",
                "trip_id": "",  # unmatched in GTFS-RT: must be kept with rt_trip_id=None
                "timestamp": ping_ts,
            },
            {
                "entity_id": "V/500/1",
                "vehicle_id": "V/500/1",
                "label": "",  # missing vehicle label: skipped
                "trip_id": "2026-12-28:500:PcS:1:1200",
                "timestamp": ping_ts,
            },
        ],
    )

    feed_ts, rows = parse_feed_bytes(payload)
    assert feed_ts == datetime(2026, 12, 28, 11, 7, 8, tzinfo=UTC)
    assert len(rows) == 4

    by_vehicle = {row.vehicle_number: row for row in rows}
    assert by_vehicle["3238"].line == "1"
    assert by_vehicle["3238"].brigade == "6"
    assert by_vehicle["3238"].rt_trip_id == "2026-12-28:1:PcS:6:1211"
    assert by_vehicle["3238"].timestamp == datetime(2026, 12, 28, 11, 7, 0, tzinfo=UTC)

    # Leading zero in brigade is normalized to match ztm_matcher, while rt_trip_id stays verbatim.
    assert by_vehicle["5908"].line == "136"
    assert by_vehicle["5908"].brigade == "17"
    assert by_vehicle["5908"].rt_trip_id == "2026-12-28:136:PcS:017:1307"

    # Alphanumeric brigade preserved; zero vehicle timestamp falls back to header timestamp.
    assert by_vehicle["70015"].line == "L-3"
    assert by_vehicle["70015"].brigade == "M2"
    assert by_vehicle["70015"].timestamp == feed_ts

    # Unmatched RT observation preserved with rt_trip_id=None.
    assert by_vehicle["4238"].line == "194"
    assert by_vehicle["4238"].brigade == "2"
    assert by_vehicle["4238"].rt_trip_id is None


def test_parse_fallback_route_id_and_trip_id_metadata() -> None:
    ts = int(datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC).timestamp())
    payload = _build_feed_bytes(
        header_ts=ts,
        vehicles=[
            {
                "entity_id": "raw-1",
                "vehicle_id": "2215",
                "label": "",  # falls back to numeric vehicle_id
                "route_id": "141",
                "trip_id": "2026-12-28:141:PcS:04:1200",
                "timestamp": ts,
            },
        ],
    )
    _, rows = parse_feed_bytes(payload)
    assert len(rows) == 1
    assert rows[0].vehicle_number == "2215"
    assert rows[0].line == "141"
    assert rows[0].brigade == "4"

    assert parse_vehicle_id("V/102/09") == ("102", "9")
    assert parse_vehicle_id("unexpected") == (None, None)
    assert parse_trip_id_metadata("2026-12-28:102:PcS:09:1426") == ("102", "9")
    assert parse_trip_id_metadata("short") == (None, None)


def test_fetch_feed_conditional_etag_and_304() -> None:
    ts = int(datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC).timestamp())
    payload = _build_feed_bytes(
        header_ts=ts,
        vehicles=[
            {
                "entity_id": "V/1/6",
                "vehicle_id": "V/1/6",
                "label": "3238",
                "trip_id": "2026-12-28:1:PcS:6:1211",
                "timestamp": ts,
            }
        ],
    )

    session = MagicMock()
    resp_200 = MagicMock(status_code=200, content=payload, headers={"ETag": '"etag-1"'})
    resp_304 = MagicMock(status_code=304, content=b"", headers={"ETag": '"etag-1"'})
    session.get.side_effect = [resp_200, resp_304]

    first = fetch_feed("https://example.test/vehicles.pb", session=session)
    assert not first.not_modified
    assert first.etag == '"etag-1"'
    assert len(first.rows) == 1

    second = fetch_feed("https://example.test/vehicles.pb", session=session, etag=first.etag)
    assert second.not_modified
    assert second.rows == []
    assert second.etag == '"etag-1"'
    assert session.get.call_args_list[1].kwargs["headers"]["If-None-Match"] == '"etag-1"'
