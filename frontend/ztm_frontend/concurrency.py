"""Stateless in-process concurrency caps for expensive frontend routes."""

from __future__ import annotations

import ipaddress
import os
import threading
from dataclasses import dataclass
from enum import Enum
from http import HTTPStatus
from typing import TYPE_CHECKING, Final, Self

from flask import Flask, Request, Response, current_app, g, request

if TYPE_CHECKING:
    from collections.abc import Callable

MAX_GLOBAL_ENV: Final = "ZTM_MAX_CONCURRENT_HEAVY"
MAX_PER_IP_ENV: Final = "ZTM_MAX_CONCURRENT_PER_IP"
RETRY_AFTER_ENV: Final = "ZTM_CONCURRENCY_RETRY_AFTER"
TRUSTED_PROXY_HOPS_ENV: Final = "ZTM_TRUSTED_PROXY_HOPS"
TRUST_CF_HEADER_ENV: Final = "ZTM_TRUST_CF_HEADER"

# Waitress runs 4 threads; capping heavy routes at 3 keeps one thread free for /health and rejections.
DEFAULT_MAX_GLOBAL: Final = 3
DEFAULT_MAX_PER_IP: Final = 2
DEFAULT_RETRY_AFTER_SECONDS: Final = 5
DEFAULT_TRUSTED_PROXY_HOPS: Final = 0

EXEMPT_PATHS: Final = frozenset({"/health", "/robots.txt", "/sitemap.xml"})
EXEMPT_PATH_PREFIXES: Final = ("/static/",)
EXEMPT_ENDPOINTS: Final = frozenset({"static", "map_file"})
FALLBACK_CLIENT_IP: Final = "unknown"

_TRUTHY: Final = frozenset({"1", "true", "yes", "on"})
_FALSY: Final = frozenset({"0", "false", "no", "off"})


class RejectionReason(Enum):
    """Reason an incoming request was rejected without running its view."""

    PER_IP_LIMIT = "per_ip"
    GLOBAL_LIMIT = "global"


@dataclass(frozen=True, slots=True)
class ConcurrencyConfig:
    """In-process concurrency cap and client-IP resolution settings."""

    max_global: int = DEFAULT_MAX_GLOBAL
    max_per_ip: int = DEFAULT_MAX_PER_IP
    retry_after_seconds: int = DEFAULT_RETRY_AFTER_SECONDS
    trusted_proxy_hops: int = DEFAULT_TRUSTED_PROXY_HOPS
    trust_cf_header: bool = False

    def __post_init__(self) -> None:
        """Validate positive concurrency bounds and non-negative proxy hop count."""
        if self.max_global < 1:
            raise ValueError(f"max_global must be >= 1, got {self.max_global}")
        if self.max_per_ip < 1:
            raise ValueError(f"max_per_ip must be >= 1, got {self.max_per_ip}")
        if self.retry_after_seconds < 1:
            raise ValueError(f"retry_after_seconds must be >= 1, got {self.retry_after_seconds}")
        if self.trusted_proxy_hops < 0:
            raise ValueError(f"trusted_proxy_hops must be >= 0, got {self.trusted_proxy_hops}")

    @classmethod
    def from_env(cls) -> ConcurrencyConfig:
        """Load concurrency and proxy-trust configuration from environment variables."""
        return cls(
            max_global=_parse_int_env(MAX_GLOBAL_ENV, DEFAULT_MAX_GLOBAL, minimum=1),
            max_per_ip=_parse_int_env(MAX_PER_IP_ENV, DEFAULT_MAX_PER_IP, minimum=1),
            retry_after_seconds=_parse_int_env(RETRY_AFTER_ENV, DEFAULT_RETRY_AFTER_SECONDS, minimum=1),
            trusted_proxy_hops=_parse_int_env(TRUSTED_PROXY_HOPS_ENV, DEFAULT_TRUSTED_PROXY_HOPS, minimum=0),
            trust_cf_header=_parse_bool_env(TRUST_CF_HEADER_ENV, default=False),
        )


class ConcurrencyLease:
    """Idempotent handle that releases one acquired concurrency slot."""

    __slots__ = ("_release_fn", "client_ip")

    def __init__(self, client_ip: str, release_fn: Callable[[ConcurrencyLease], None]) -> None:
        """Bind a lease to ``client_ip`` and its owning limiter release callback."""
        self.client_ip = client_ip
        self._release_fn = release_fn

    def release(self) -> None:
        """Release the held slot at most once."""
        self._release_fn(self)

    def __enter__(self) -> Self:
        """Support ``with`` usage so slots always release in a ``finally`` block."""
        return self

    def __exit__(self, *_exc: object) -> None:
        """Release the slot when exiting a ``with`` block."""
        self.release()


class ConcurrencyLimiter:
    """Thread-safe in-process cap on concurrent heavy requests, globally and per IP."""

    def __init__(self, config: ConcurrencyConfig) -> None:
        """Initialize an empty limiter with the given ``config``."""
        self.config = config
        self._lock = threading.Lock()
        self._active_total = 0
        self._active_by_ip: dict[str, int] = {}
        self._active_leases: set[ConcurrencyLease] = set()

    @property
    def active_total(self) -> int:
        """Number of heavy requests currently holding a slot."""
        with self._lock:
            return self._active_total

    def active_by_ip(self) -> dict[str, int]:
        """Snapshot of currently active heavy request counts keyed by client IP."""
        with self._lock:
            return dict(self._active_by_ip)

    def try_acquire(self, client_ip: str) -> tuple[ConcurrencyLease | None, RejectionReason | None]:
        """Acquire a slot immediately, or return the rejection reason without waiting."""
        with self._lock:
            ip_active = self._active_by_ip.get(client_ip, 0)
            if ip_active >= self.config.max_per_ip:
                return None, RejectionReason.PER_IP_LIMIT
            if self._active_total >= self.config.max_global:
                return None, RejectionReason.GLOBAL_LIMIT
            lease = ConcurrencyLease(client_ip, self.release)
            self._active_total += 1
            self._active_by_ip[client_ip] = ip_active + 1
            self._active_leases.add(lease)
            return lease, None

    def release(self, lease: ConcurrencyLease) -> None:
        """Release a held lease; repeated releases are ignored."""
        with self._lock:
            if lease not in self._active_leases:
                return
            self._active_leases.remove(lease)
            self._active_total -= 1
            remaining = self._active_by_ip.get(lease.client_ip, 0) - 1
            if remaining > 0:
                self._active_by_ip[lease.client_ip] = remaining
            else:
                self._active_by_ip.pop(lease.client_ip, None)


def is_exempt_request(path: str, endpoint: str | None) -> bool:
    """Return True when a request should bypass heavy-route concurrency caps."""
    if endpoint is None or endpoint in EXEMPT_ENDPOINTS:
        return True
    return path in EXEMPT_PATHS or path.startswith(EXEMPT_PATH_PREFIXES)


def resolve_client_ip(req: Request, config: ConcurrencyConfig) -> str:
    """Resolve client IP from trusted proxy headers when enabled, else ``remote_addr``."""
    if config.trust_cf_header:
        cf_ip = _normalize_ip(req.headers.get("CF-Connecting-IP"))
        if cf_ip is not None:
            return cf_ip

    if config.trusted_proxy_hops > 0:
        xff_entries = [
            entry
            for header in req.headers.getlist("X-Forwarded-For")
            for part in header.split(",")
            if (entry := part.strip())
        ]
        if len(xff_entries) >= config.trusted_proxy_hops:
            proxied_ip = _normalize_ip(xff_entries[-config.trusted_proxy_hops])
            if proxied_ip is not None:
                return proxied_ip

    remote = _normalize_ip(req.remote_addr)
    if remote is not None:
        return remote
    return req.remote_addr or FALLBACK_CLIENT_IP


def install_concurrency_limiter(
    app: Flask,
    limiter: ConcurrencyLimiter | None = None,
) -> ConcurrencyLimiter:
    """Attach concurrency-limiting request hooks to ``app`` and return the limiter."""
    active_limiter = limiter or ConcurrencyLimiter(ConcurrencyConfig.from_env())
    app.extensions["concurrency_limiter"] = active_limiter

    @app.before_request
    def _acquire_concurrency_slot() -> Response | None:
        if is_exempt_request(request.path, request.endpoint):
            return None
        client_ip = resolve_client_ip(request, active_limiter.config)
        lease, rejection = active_limiter.try_acquire(client_ip)
        if rejection is not None:
            current_app.logger.warning(
                "Concurrency cap (%s) rejected %s on %s",
                rejection.value,
                client_ip,
                request.path,
            )
            return _rejection_response(rejection, active_limiter.config.retry_after_seconds)
        g.concurrency_lease = lease
        return None

    @app.after_request
    def _release_concurrency_slot_after(response: Response) -> Response:
        _release_request_lease()
        return response

    @app.teardown_request
    def _release_concurrency_slot_teardown(_exc: BaseException | None) -> None:
        # Guaranteed by Flask's wsgi_app finally block even if the view raises an unhandled error.
        _release_request_lease()

    return active_limiter


def _release_request_lease() -> None:
    lease = g.pop("concurrency_lease", None)
    if isinstance(lease, ConcurrencyLease):
        lease.release()


def _rejection_response(reason: RejectionReason, retry_after_seconds: int) -> Response:
    if reason is RejectionReason.PER_IP_LIMIT:
        status = HTTPStatus.TOO_MANY_REQUESTS
        body = "Too many concurrent requests from your address. Please retry shortly.\n"
    else:
        status = HTTPStatus.SERVICE_UNAVAILABLE
        body = "Server is temporarily busy. Please retry shortly.\n"
    response = Response(body, status=status, mimetype="text/plain")
    response.headers["Retry-After"] = str(retry_after_seconds)
    response.headers["Cache-Control"] = "no-store"
    return response


def _normalize_ip(raw: str | None) -> str | None:
    if not raw:
        return None
    try:
        parsed = ipaddress.ip_address(raw.strip())
    except ValueError:
        return None
    if isinstance(parsed, ipaddress.IPv6Address) and parsed.ipv4_mapped is not None:
        return str(parsed.ipv4_mapped)
    return str(parsed)


def _parse_int_env(name: str, default: int, *, minimum: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer >= {minimum}, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}, got {raw!r}")
    return value


def _parse_bool_env(name: str, *, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    normalized = raw.strip().lower()
    if normalized in _TRUTHY:
        return True
    if normalized in _FALSY:
        return False
    raise ValueError(f"{name} must be a boolean (true/false/1/0), got {raw!r}")
