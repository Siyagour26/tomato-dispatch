"""Fixed-window rate limiter in Redis, applied as a global dependency. Fails open if Redis is down."""
import logging
import time

import jwt
from fastapi import Request

from . import infra
from .config import settings
from .errors import AppError

log = logging.getLogger("tomato.ratelimit")
EXEMPT_PREFIXES = ("/docs", "/openapi.json", "/redoc", "/health", "/api/payments/webhook", "/api/eval")


async def rate_limit(request: Request) -> None:
    path = request.url.path
    if path == "/" or path.startswith(EXEMPT_PREFIXES) or infra.redis is None:
        return
    principal, limit = None, settings.rate_limit_anon_per_min
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        try:
            p = jwt.decode(auth[7:], settings.jwt_secret, algorithms=["HS256"])
            principal, limit = f"u:{p.get('sub')}", settings.rate_limit_per_min
        except jwt.InvalidTokenError:
            pass
    if principal is None:
        fwd = request.headers.get("x-forwarded-for", "")
        principal = "ip:" + (fwd.split(",")[0].strip() or (request.client.host if request.client else "?"))
    window = int(time.time() // 60)
    key = f"rl:{principal}:{window}"
    try:
        pipe = infra.redis.pipeline(transaction=False)
        pipe.incr(key)
        pipe.expire(key, 70)
        count = (await pipe.execute())[0]
    except Exception:
        log.warning("rate limiter unavailable; failing open")
        return
    if count > limit:
        retry = 60 - int(time.time() % 60)
        raise AppError(429, "RATE_LIMITED", "Too many requests", {"limit_per_minute": limit},
                       headers={"Retry-After": str(retry)})
