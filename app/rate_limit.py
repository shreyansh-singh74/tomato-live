import hashlib
import logging
import time
from collections.abc import Awaitable, Callable

from fastapi import Request, Response, status
from starlette.middleware.base import BaseHTTPMiddleware

from app.config import get_settings
from app.errors import error_response
from app.redis_client import get_redis

logger = logging.getLogger(__name__)

# Atomic sliding-window counter approximation in Lua (O(1) memory, 1 round-trip).
# KEYS[1] = current window key, KEYS[2] = previous window key
# ARGV[1] = limit, ARGV[2] = window_seconds, ARGV[3] = elapsed_ratio (0..1)
_SLIDING_WINDOW_LUA = """
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local previous = tonumber(redis.call('GET', KEYS[2]) or '0')
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local elapsed_ratio = tonumber(ARGV[3])

local estimate = previous * (1.0 - elapsed_ratio) + current
if estimate + 1 > limit then
    local retry = math.max(1, math.ceil(window * (1.0 - elapsed_ratio)))
    return {0, 0, retry}
end

local new_count = redis.call('INCR', KEYS[1])
if new_count == 1 then
    redis.call('EXPIRE', KEYS[1], window * 2)
end

local remaining = math.max(0, math.floor(limit - (previous * (1.0 - elapsed_ratio) + new_count)))
return {1, remaining, 0}
"""

_EXEMPT_PATHS = {"/", "/health", "/docs", "/redoc", "/openapi.json", "/api/payments/webhook"}


def _classify_limit(path: str) -> tuple[str, int]:
    settings = get_settings()
    if path.startswith("/api/riders/") and path.endswith("/location"):
        return "loc", settings.rate_limit_location_per_min
    if path.startswith("/api/eval/"):
        return "eval", settings.rate_limit_eval_per_min
    if path.startswith("/api/support/"):
        return "support", settings.rate_limit_support_per_min
    return "default", settings.rate_limit_default_per_min


def _client_bucket_id(request: Request) -> str:
    # Prefer a short digest of Authorization token so multiple users behind one NAT
    # (like an eval runner or office Wi-Fi) get independent rate-limit buckets.
    auth = request.headers.get("authorization")
    if auth and auth.lower().startswith("bearer "):
        token = auth[7:].strip()
        if token:
            digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).hexdigest()
            return f"tok:{digest}"
    forwarded = request.headers.get("x-forwarded-for")
    ip = (
        forwarded.split(",")[0].strip()
        if forwarded
        else (request.client.host if request.client else "unknown")
    )
    return f"ip:{ip}"


class RedisRateLimitMiddleware(BaseHTTPMiddleware):
    """Single-RTT Redis sliding-window rate limiter."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        settings = get_settings()
        path = request.url.path
        if (
            not settings.rate_limit_enabled
            or path in _EXEMPT_PATHS
            or path.endswith("/track")  # Long-lived SSE stream
        ):
            return await call_next(request)

        scope, limit = _classify_limit(path)
        window = 60
        now = time.time()
        window_idx = int(now // window)
        elapsed_ratio = (now % window) / window
        bucket = _client_bucket_id(request)

        cur_key = f"rl:{scope}:{bucket}:{window_idx}"
        prev_key = f"rl:{scope}:{bucket}:{window_idx - 1}"

        try:
            client = get_redis()
            allowed, remaining, retry_after = await client.eval(
                _SLIDING_WINDOW_LUA,
                2,
                cur_key,
                prev_key,
                limit,
                window,
                f"{elapsed_ratio:.4f}",
            )
            allowed_int = int(allowed)
            remaining_int = int(remaining)
            retry_int = int(retry_after)
        except Exception:
            # Fail open if Redis is briefly unavailable.
            logger.debug("Rate limiter skipped due to Redis error")
            return await call_next(request)

        headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(remaining_int),
            "X-RateLimit-Window": str(window),
        }
        if allowed_int == 0:
            headers["Retry-After"] = str(max(1, retry_int))
            return error_response(
                code="RATE_LIMITED",
                message=f"Rate limit exceeded ({limit} requests per minute). Please retry shortly.",
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                headers=headers,
            )

        response = await call_next(request)
        for key, value in headers.items():
            response.headers[key] = value
        return response
