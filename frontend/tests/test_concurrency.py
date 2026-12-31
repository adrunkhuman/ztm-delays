from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from http import HTTPStatus
from typing import TYPE_CHECKING

import pytest
from flask import abort

from ztm_frontend import concurrency, queries
from ztm_frontend.app import create_app

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from flask import Flask


def _stub_overview_app(
    monkeypatch: pytest.MonkeyPatch,
    *,
    maps_dir: Path | None = None,
) -> tuple[Flask, concurrency.ConcurrencyLimiter]:
    """Create a Flask app whose `/` route is backed by a stub instead of DuckDB."""
    if maps_dir is not None:
        monkeypatch.setenv("ZTM_MAPS_DIR", str(maps_dir))
    exported_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    monkeypatch.setattr(queries, "get_export_metadata", lambda _path: {"exported_at": exported_at})
    monkeypatch.setattr(queries, "grouped_windows_available", lambda _path: True)
    app = create_app()
    limiter = app.extensions["concurrency_limiter"]
    assert isinstance(limiter, concurrency.ConcurrencyLimiter)
    return app, limiter


def _write_map_file(maps_dir: Path, month: str) -> None:
    month_dir = maps_dir / month
    month_dir.mkdir(parents=True)
    (month_dir / "segments.json").write_text(json.dumps({"meta": {}, "segments": {}}))
    (month_dir / "routes.geojson").write_text("{}")


def _blocking_overview(
    entered: threading.Barrier,
    release: threading.Event,
    calls: list[int],
    call_lock: threading.Lock,
) -> Callable[..., dict[str, object]]:
    def _fake_overview(*_args: object) -> dict[str, object]:
        with call_lock:
            calls.append(1)
        entered.wait(timeout=5)
        assert release.wait(timeout=5)
        return {}

    return _fake_overview


def test_per_ip_cap_returns_429_immediately_and_releases_on_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, limiter = _stub_overview_app(monkeypatch)
    entered = threading.Barrier(3)
    release = threading.Event()
    calls: list[int] = []
    call_lock = threading.Lock()
    monkeypatch.setattr(queries, "get_overview", _blocking_overview(entered, release, calls, call_lock))
    monkeypatch.setattr("ztm_frontend.app.render_template", lambda _tpl, **_ctx: "ok")

    def _hit(ip: str) -> int:
        return app.test_client().get("/", environ_base={"REMOTE_ADDR": ip}).status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            in_flight = [pool.submit(_hit, "198.51.100.10") for _ in range(2)]
            entered.wait(timeout=5)

            assert limiter.active_total == concurrency.DEFAULT_MAX_PER_IP
            assert limiter.active_by_ip() == {"198.51.100.10": concurrency.DEFAULT_MAX_PER_IP}

            rejected = app.test_client().get("/", environ_base={"REMOTE_ADDR": "198.51.100.10"})
            assert rejected.status_code == HTTPStatus.TOO_MANY_REQUESTS
            assert rejected.headers["Retry-After"] == "5"
            assert rejected.headers["Cache-Control"] == "no-store"
            assert len(calls) == concurrency.DEFAULT_MAX_PER_IP
        finally:
            release.set()

        assert [future.result(timeout=5) for future in in_flight] == [HTTPStatus.OK, HTTPStatus.OK]

    assert limiter.active_total == 0
    assert limiter.active_by_ip() == {}

    # Subsequent request succeeds once slots are released.
    monkeypatch.setattr(queries, "get_overview", lambda *_args: {})
    recovered = app.test_client().get("/", environ_base={"REMOTE_ADDR": "198.51.100.10"})
    assert recovered.status_code == HTTPStatus.OK
    assert limiter.active_total == 0


def test_global_cap_across_distinct_ips_returns_503_and_prioritizes_per_ip_429(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, limiter = _stub_overview_app(monkeypatch)
    entered = threading.Barrier(4)
    release = threading.Event()
    calls: list[int] = []
    call_lock = threading.Lock()
    monkeypatch.setattr(queries, "get_overview", _blocking_overview(entered, release, calls, call_lock))
    monkeypatch.setattr("ztm_frontend.app.render_template", lambda _tpl, **_ctx: "ok")

    def _hit(ip: str) -> int:
        return app.test_client().get("/", environ_base={"REMOTE_ADDR": ip}).status_code

    # Hold 2 slots for IP A and 1 slot for IP B -> global cap (3) is saturated.
    holder_ips = ("198.51.100.1", "198.51.100.1", "198.51.100.2")
    with ThreadPoolExecutor(max_workers=3) as pool:
        try:
            in_flight = [pool.submit(_hit, ip) for ip in holder_ips]
            entered.wait(timeout=5)

            assert limiter.active_total == concurrency.DEFAULT_MAX_GLOBAL

            # A fresh IP hits the global cap -> 503.
            global_rejected = app.test_client().get("/", environ_base={"REMOTE_ADDR": "198.51.100.99"})
            assert global_rejected.status_code == HTTPStatus.SERVICE_UNAVAILABLE
            assert global_rejected.headers["Retry-After"] == "5"
            assert global_rejected.headers["Cache-Control"] == "no-store"

            # IP B (under per-IP cap) also hits global cap -> 503.
            second_b = app.test_client().get("/", environ_base={"REMOTE_ADDR": "198.51.100.2"})
            assert second_b.status_code == HTTPStatus.SERVICE_UNAVAILABLE

            # IP A (already at per-IP cap) gets 429 rather than 503.
            third_a = app.test_client().get("/", environ_base={"REMOTE_ADDR": "198.51.100.1"})
            assert third_a.status_code == HTTPStatus.TOO_MANY_REQUESTS
            assert third_a.headers["Retry-After"] == "5"
            assert len(calls) == concurrency.DEFAULT_MAX_GLOBAL
        finally:
            release.set()

        assert [future.result(timeout=5) for future in in_flight] == [HTTPStatus.OK] * 3

    assert limiter.active_total == 0
    assert limiter.active_by_ip() == {}


def test_slots_release_on_abort_and_unhandled_exceptions(monkeypatch: pytest.MonkeyPatch) -> None:
    app, limiter = _stub_overview_app(monkeypatch)

    @app.get("/test-abort")
    def _abort_view() -> str:
        assert limiter.active_total == 1
        abort(HTTPStatus.NOT_FOUND)

    @app.get("/test-boom")
    def _boom_view() -> str:
        assert limiter.active_total == 1
        raise RuntimeError("boom")

    @app.get("/test-ok")
    def _ok_view() -> str:
        return "ok"

    client = app.test_client()
    assert client.get("/test-abort", environ_base={"REMOTE_ADDR": "198.51.100.5"}).status_code == HTTPStatus.NOT_FOUND
    assert limiter.active_total == 0
    assert limiter.active_by_ip() == {}

    # Production mode: Flask converts exception to 500 and releases slot.
    app.testing = False
    assert (
        client.get("/test-boom", environ_base={"REMOTE_ADDR": "198.51.100.5"}).status_code
        == HTTPStatus.INTERNAL_SERVER_ERROR
    )
    assert limiter.active_total == 0
    assert limiter.active_by_ip() == {}

    # Testing mode: exception propagates out of wsgi_app, teardown still releases slot.
    app.testing = True
    with pytest.raises(RuntimeError, match="boom"):
        client.get("/test-boom", environ_base={"REMOTE_ADDR": "198.51.100.5"})
    assert limiter.active_total == 0
    assert limiter.active_by_ip() == {}

    assert client.get("/test-ok", environ_base={"REMOTE_ADDR": "198.51.100.5"}).status_code == HTTPStatus.OK
    assert limiter.active_total == 0


def test_lease_release_is_idempotent() -> None:
    limiter = concurrency.ConcurrencyLimiter(concurrency.ConcurrencyConfig(max_global=2, max_per_ip=1))
    lease, rejection = limiter.try_acquire("198.51.100.1")
    assert lease is not None
    assert rejection is None
    assert limiter.active_total == 1

    lease.release()
    lease.release()
    assert limiter.active_total == 0
    assert limiter.active_by_ip() == {}


def test_exempt_routes_bypass_saturated_global_cap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_map_file(tmp_path, "2026-09")
    app, limiter = _stub_overview_app(monkeypatch, maps_dir=tmp_path)

    # Register crawler endpoints if not yet mounted by an upstack branch so exemption is verified end to end.
    existing_rules = {rule.rule for rule in app.url_map.iter_rules()}
    if "/robots.txt" not in existing_rules:

        @app.get("/robots.txt")
        def _robots() -> str:
            return "User-agent: *\n"

    if "/sitemap.xml" not in existing_rules:

        @app.get("/sitemap.xml")
        def _sitemap() -> str:
            return "<urlset/>"

    entered = threading.Barrier(4)
    release = threading.Event()
    calls: list[int] = []
    call_lock = threading.Lock()
    monkeypatch.setattr(queries, "get_overview", _blocking_overview(entered, release, calls, call_lock))
    monkeypatch.setattr("ztm_frontend.app.render_template", lambda _tpl, **_ctx: "ok")

    def _hit_heavy(ip: str) -> int:
        return app.test_client().get("/", environ_base={"REMOTE_ADDR": ip}).status_code

    with ThreadPoolExecutor(max_workers=3) as pool:
        try:
            in_flight = [pool.submit(_hit_heavy, f"198.51.100.{idx}") for idx in (1, 2, 3)]
            entered.wait(timeout=5)
            assert limiter.active_total == concurrency.DEFAULT_MAX_GLOBAL

            # All exempt endpoints succeed immediately even from an IP already holding a slot.
            client = app.test_client()
            for path in (
                "/health",
                "/static/site.css",
                "/robots.txt",
                "/sitemap.xml",
                "/map/2026-09/routes.geojson",
            ):
                resp = client.get(path, environ_base={"REMOTE_ADDR": "198.51.100.1"})
                assert resp.status_code == HTTPStatus.OK, f"{path} was unexpectedly throttled: {resp.status_code}"

            # Unmatched paths return 404 directly rather than 503.
            missing = client.get("/no-such-page", environ_base={"REMOTE_ADDR": "198.51.100.99"})
            assert missing.status_code == HTTPStatus.NOT_FOUND

            # Guarded dynamic routes are rejected while global cap is saturated.
            for guarded_path in (
                "/lines/",
                "/lines/116",
                "/stops/",
                "/stops/1001",
                "/trips/",
                "/schedule/",
                "/trips/trip-1",
                "/map",
                "/map/segments",
                "/planner",
                "/planner/results",
                "/planner/suggest/from",
                "/planner/reverse",
                "/planner/trip/1",
                "/status",
            ):
                resp = client.get(guarded_path, environ_base={"REMOTE_ADDR": "198.51.100.99"})
                assert resp.status_code == HTTPStatus.SERVICE_UNAVAILABLE, (
                    f"{guarded_path} should be guarded, got {resp.status_code}"
                )
        finally:
            release.set()

        assert [future.result(timeout=5) for future in in_flight] == [HTTPStatus.OK] * 3

    assert limiter.active_total == 0


def test_spoofed_proxy_headers_ignored_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(concurrency.TRUST_CF_HEADER_ENV, raising=False)
    monkeypatch.delenv(concurrency.TRUSTED_PROXY_HOPS_ENV, raising=False)
    app, limiter = _stub_overview_app(monkeypatch)
    entered = threading.Barrier(3)
    release = threading.Event()
    calls: list[int] = []
    call_lock = threading.Lock()
    monkeypatch.setattr(queries, "get_overview", _blocking_overview(entered, release, calls, call_lock))
    monkeypatch.setattr("ztm_frontend.app.render_template", lambda _tpl, **_ctx: "ok")

    def _hit(spoofed_ip: str) -> int:
        return (
            app.test_client()
            .get(
                "/",
                headers={"CF-Connecting-IP": spoofed_ip, "X-Forwarded-For": spoofed_ip},
                environ_base={"REMOTE_ADDR": "198.51.100.77"},
            )
            .status_code
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            in_flight = [pool.submit(_hit, f"203.0.113.{idx}") for idx in (1, 2)]
            entered.wait(timeout=5)

            assert limiter.active_by_ip() == {"198.51.100.77": 2}

            # Rotating spoofed headers does not bypass the per-IP cap.
            rejected = app.test_client().get(
                "/",
                headers={"CF-Connecting-IP": "203.0.113.3", "X-Forwarded-For": "203.0.113.3"},
                environ_base={"REMOTE_ADDR": "198.51.100.77"},
            )
            assert rejected.status_code == HTTPStatus.TOO_MANY_REQUESTS
        finally:
            release.set()

        assert [future.result(timeout=5) for future in in_flight] == [HTTPStatus.OK, HTTPStatus.OK]


def test_trusted_cf_header_distinguishes_clients_behind_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(concurrency.TRUST_CF_HEADER_ENV, "true")
    monkeypatch.delenv(concurrency.TRUSTED_PROXY_HOPS_ENV, raising=False)
    app, limiter = _stub_overview_app(monkeypatch)
    entered = threading.Barrier(3)
    release = threading.Event()
    calls: list[int] = []
    call_lock = threading.Lock()
    monkeypatch.setattr(queries, "get_overview", _blocking_overview(entered, release, calls, call_lock))
    monkeypatch.setattr("ztm_frontend.app.render_template", lambda _tpl, **_ctx: "ok")

    def _hit(cf_ip: str) -> int:
        return (
            app.test_client()
            .get("/", headers={"CF-Connecting-IP": cf_ip}, environ_base={"REMOTE_ADDR": "172.18.0.2"})
            .status_code
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            in_flight = [pool.submit(_hit, "203.0.113.10") for _ in range(2)]
            entered.wait(timeout=5)

            assert limiter.active_by_ip() == {"203.0.113.10": 2}

            # Same CF client IP hits 429.
            same_client = app.test_client().get(
                "/",
                headers={"CF-Connecting-IP": "203.0.113.10"},
                environ_base={"REMOTE_ADDR": "172.18.0.2"},
            )
            assert same_client.status_code == HTTPStatus.TOO_MANY_REQUESTS

            # Different CF client IP behind the same proxy IP is allowed (3rd global slot).
            monkeypatch.setattr(queries, "get_overview", lambda *_args: {})
            other_client = app.test_client().get(
                "/",
                headers={"CF-Connecting-IP": "203.0.113.20"},
                environ_base={"REMOTE_ADDR": "172.18.0.2"},
            )
            assert other_client.status_code == HTTPStatus.OK
        finally:
            release.set()

        assert [future.result(timeout=5) for future in in_flight] == [HTTPStatus.OK, HTTPStatus.OK]


@pytest.mark.parametrize(
    ("config", "headers", "remote_addr", "expected"),
    [
        # Untrusted by default: headers ignored.
        (
            concurrency.ConcurrencyConfig(),
            {"CF-Connecting-IP": "203.0.113.1", "X-Forwarded-For": "203.0.113.2"},
            "10.0.0.5",
            "10.0.0.5",
        ),
        # CF-Connecting-IP trusted, canonicalizes IPv6 and IPv4-mapped IPv6.
        (
            concurrency.ConcurrencyConfig(trust_cf_header=True),
            {"CF-Connecting-IP": "2001:0db8:0000:0000:0000:0000:0000:0001"},
            "172.18.0.2",
            "2001:db8::1",
        ),
        (
            concurrency.ConcurrencyConfig(trust_cf_header=True),
            {"CF-Connecting-IP": "::ffff:203.0.113.42"},
            "172.18.0.2",
            "203.0.113.42",
        ),
        # Malformed CF-Connecting-IP falls back safely.
        (
            concurrency.ConcurrencyConfig(trust_cf_header=True),
            {"CF-Connecting-IP": "not-an-ip"},
            "172.18.0.2",
            "172.18.0.2",
        ),
        # 1 trusted proxy hop (Traefik): takes rightmost XFF entry, ignores spoofed left entry.
        (
            concurrency.ConcurrencyConfig(trusted_proxy_hops=1),
            {"X-Forwarded-For": "1.2.3.4, 203.0.113.10"},
            "172.18.0.2",
            "203.0.113.10",
        ),
        # 2 trusted proxy hops (Cloudflare -> Traefik): takes 2nd from right, ignores spoofed left entry.
        (
            concurrency.ConcurrencyConfig(trusted_proxy_hops=2),
            {"X-Forwarded-For": "1.2.3.4, 203.0.113.10, 172.68.1.1"},
            "172.18.0.2",
            "203.0.113.10",
        ),
        # Shorter XFF chain than trusted hop count falls back to remote_addr (prevents spoofing).
        (
            concurrency.ConcurrencyConfig(trusted_proxy_hops=2),
            {"X-Forwarded-For": "1.2.3.4"},
            "172.18.0.2",
            "172.18.0.2",
        ),
        # Missing CF header falls back to trusted XFF when both are enabled.
        (
            concurrency.ConcurrencyConfig(trust_cf_header=True, trusted_proxy_hops=1),
            {"X-Forwarded-For": "203.0.113.55"},
            "172.18.0.2",
            "203.0.113.55",
        ),
    ],
)
def test_resolve_client_ip(
    config: concurrency.ConcurrencyConfig,
    headers: dict[str, str],
    remote_addr: str,
    expected: str,
) -> None:
    app = create_app()
    with app.test_request_context("/", headers=headers, environ_base={"REMOTE_ADDR": remote_addr}):
        from flask import request as flask_request  # noqa: PLC0415

        assert concurrency.resolve_client_ip(flask_request, config) == expected


def test_env_configuration_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(concurrency.MAX_GLOBAL_ENV, "5")
    monkeypatch.setenv(concurrency.MAX_PER_IP_ENV, "3")
    monkeypatch.setenv(concurrency.RETRY_AFTER_ENV, "12")
    monkeypatch.setenv(concurrency.TRUSTED_PROXY_HOPS_ENV, "2")
    monkeypatch.setenv(concurrency.TRUST_CF_HEADER_ENV, "yes")

    cfg = concurrency.ConcurrencyConfig.from_env()
    assert cfg == concurrency.ConcurrencyConfig(
        max_global=5,
        max_per_ip=3,
        retry_after_seconds=12,
        trusted_proxy_hops=2,
        trust_cf_header=True,
    )

    # Blank values fall back to defaults.
    for env_name in (
        concurrency.MAX_GLOBAL_ENV,
        concurrency.MAX_PER_IP_ENV,
        concurrency.RETRY_AFTER_ENV,
        concurrency.TRUSTED_PROXY_HOPS_ENV,
        concurrency.TRUST_CF_HEADER_ENV,
    ):
        monkeypatch.setenv(env_name, "   ")
    assert concurrency.ConcurrencyConfig.from_env() == concurrency.ConcurrencyConfig()

    monkeypatch.setenv(concurrency.MAX_GLOBAL_ENV, "0")
    with pytest.raises(ValueError, match=concurrency.MAX_GLOBAL_ENV):
        concurrency.ConcurrencyConfig.from_env()

    monkeypatch.setenv(concurrency.MAX_GLOBAL_ENV, "3")
    monkeypatch.setenv(concurrency.TRUST_CF_HEADER_ENV, "maybe")
    with pytest.raises(ValueError, match=concurrency.TRUST_CF_HEADER_ENV):
        concurrency.ConcurrencyConfig.from_env()
