from __future__ import annotations

import asyncio
import logging
import os
import re
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware


logger = logging.getLogger("dopplerplane")
request_id_var: ContextVar[str] = ContextVar("dopplerplane_request_id", default="-")


class LoggingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        request_id = request.headers.get("X-Request-ID", "").strip()
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", request_id):
            request_id = str(uuid.uuid4())
        token = request_id_var.set(request_id)
        started = time.perf_counter()

        try:
            response = await call_next(request)
        except Exception:
            duration_ms = (time.perf_counter() - started) * 1000
            logger.exception(
                "request failed",
                extra={
                    "request_id": request_id,
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": 500,
                    "duration_ms": round(duration_ms, 2),
                },
            )
            raise
        finally:
            request_id_var.reset(token)

        duration_ms = (time.perf_counter() - started) * 1000
        response.headers["X-Request-ID"] = request_id
        log_method = logger.warning if response.status_code >= 500 else (
            logger.info if response.status_code < 400 else logger.debug
        )
        log_method(
            "request completed",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": round(duration_ms, 2),
            },
        )
        return response


def configure_logging() -> None:
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    if not isinstance(level, int):
        level = logging.INFO
    logger.setLevel(level)
    logger.propagate = True


def log_context(**fields: Any) -> dict[str, Any]:
    return {
        "request_id": request_id_var.get(),
        **fields,
    }


@dataclass(frozen=True)
class Settings:
    upstream_base_url: str = "https://api.airplanes.live"
    cache_ttl_seconds: float = 120.0
    min_request_interval_seconds: float = 1.0
    upstream_timeout_seconds: float = 8.0
    max_radius_nm: float = 250.0


@dataclass
class CacheEntry:
    expires_at: float
    payload: Any


def create_app(settings: Settings | None = None, transport: httpx.AsyncBaseTransport | None = None) -> FastAPI:
    settings = settings or Settings()
    configure_logging()
    app = FastAPI(title="DopplerPlane self-hosted relay", version="1.0.0")
    app.add_middleware(LoggingMiddleware)
    cache: dict[tuple[float, float, float], CacheEntry] = {}
    last_request_at: dict[tuple[float, float, float], float] = {}
    locks: dict[tuple[float, float, float], asyncio.Lock] = {}

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, error: HTTPException) -> JSONResponse:
        logger.warning(
            "request rejected",
            extra=log_context(
                method=request.method,
                path=request.url.path,
                status_code=error.status_code,
                detail=error.detail,
            ),
        )
        return JSONResponse(status_code=error.status_code, content={"detail": error.detail})

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request,
        error: RequestValidationError,
    ) -> JSONResponse:
        logger.warning(
            "request validation failed",
            extra=log_context(
                method=request.method,
                path=request.url.path,
                status_code=422,
                errors=error.errors(),
            ),
        )
        return JSONResponse(status_code=422, content={"detail": error.errors()})

    def get_lock(key: tuple[float, float, float]) -> asyncio.Lock:
        lock = locks.get(key)
        if lock is None:
            lock = locks[key] = asyncio.Lock()
        return lock

    async def fetch_point(lat: float, lon: float, radius: float) -> Any:
        key = (lat, lon, radius)
        now = time.monotonic()
        cached = cache.get(key)
        if cached and cached.expires_at > now:
            logger.debug(
                "cache hit",
                extra=log_context(
                    cache="hit",
                    lat=lat,
                    lon=lon,
                    radius=radius,
                    ttl_seconds=round(cached.expires_at - now, 3),
                ),
            )
            return cached.payload

        async with get_lock(key):
            now = time.monotonic()
            cached = cache.get(key)
            if cached and cached.expires_at > now:
                logger.debug(
                    "cache hit after coalescing",
                    extra=log_context(
                        cache="hit",
                        lat=lat,
                        lon=lon,
                        radius=radius,
                        ttl_seconds=round(cached.expires_at - now, 3),
                    ),
                )
                return cached.payload

            previous = last_request_at.get(key)
            if previous is not None:
                wait_for = settings.min_request_interval_seconds - (now - previous)
                if wait_for > 0:
                    logger.debug(
                        "rate limit wait",
                        extra=log_context(
                            lat=lat,
                            lon=lon,
                            radius=radius,
                            wait_ms=round(wait_for * 1000, 2),
                        ),
                    )
                    await asyncio.sleep(wait_for)

            url = f"{settings.upstream_base_url.rstrip('/')}/v2/point/{lat:g}/{lon:g}/{radius:g}"
            started = time.perf_counter()
            logger.info(
                "upstream request started",
                extra=log_context(
                    lat=lat,
                    lon=lon,
                    radius=radius,
                    upstream_url=url,
                ),
            )
            try:
                async with httpx.AsyncClient(
                    timeout=settings.upstream_timeout_seconds,
                    transport=transport,
                ) as client:
                    response = await client.get(url)
                    response.raise_for_status()
                    payload = response.json()
            except httpx.HTTPStatusError as error:
                duration_ms = (time.perf_counter() - started) * 1000
                logger.warning(
                    "upstream returned error status",
                    extra=log_context(
                        lat=lat,
                        lon=lon,
                        radius=radius,
                        upstream_status=error.response.status_code,
                        duration_ms=round(duration_ms, 2),
                    ),
                )
                raise HTTPException(
                    status_code=502,
                    detail=f"ADS-B upstream returned HTTP {error.response.status_code}",
                ) from error
            except (httpx.HTTPError, ValueError) as error:
                duration_ms = (time.perf_counter() - started) * 1000
                logger.warning(
                    "upstream request failed",
                    exc_info=error,
                    extra=log_context(
                        lat=lat,
                        lon=lon,
                        radius=radius,
                        duration_ms=round(duration_ms, 2),
                        error_type=type(error).__name__,
                    ),
                )
                raise HTTPException(status_code=502, detail="ADS-B upstream unavailable") from error

            last_request_at[key] = time.monotonic()
            cache[key] = CacheEntry(
                expires_at=time.monotonic() + settings.cache_ttl_seconds,
                payload=payload,
            )
            duration_ms = (time.perf_counter() - started) * 1000
            logger.info(
                "upstream request completed",
                extra=log_context(
                    lat=lat,
                    lon=lon,
                    radius=radius,
                    upstream_status=response.status_code,
                    duration_ms=round(duration_ms, 2),
                    cache="miss",
                ),
            )
            return payload

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/v2/point/{lat}/{lon}/{radius}")
    async def point(lat: float, lon: float, radius: float, request: Request) -> JSONResponse:
        if not -90 <= lat <= 90:
            raise HTTPException(status_code=422, detail="lat must be between -90 and 90")
        if not -180 <= lon <= 180:
            raise HTTPException(status_code=422, detail="lon must be between -180 and 180")
        if not 0 < radius <= settings.max_radius_nm:
            raise HTTPException(
                status_code=422,
                detail=f"radius must be greater than 0 and at most {settings.max_radius_nm:g} nm",
            )

        payload = await fetch_point(lat, lon, radius)
        return JSONResponse(content=payload, headers={"X-Cache-TTL": str(settings.cache_ttl_seconds)})

    return app


def settings_from_environment() -> Settings:
    return Settings(
        upstream_base_url=os.getenv("ADSB_UPSTREAM_BASE_URL", Settings.upstream_base_url),
        cache_ttl_seconds=float(os.getenv("CACHE_TTL_SECONDS", "120")),
        min_request_interval_seconds=float(os.getenv("MIN_REQUEST_INTERVAL_SECONDS", "1")),
        upstream_timeout_seconds=float(os.getenv("UPSTREAM_TIMEOUT_SECONDS", "8")),
        max_radius_nm=float(os.getenv("MAX_RADIUS_NM", "250")),
    )


app = create_app(settings_from_environment())