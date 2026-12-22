"""Shared connections: asyncpg pool and Redis client. Access as infra.pool / infra.redis."""
import asyncio
import json
import logging
from pathlib import Path

import asyncpg
from redis.asyncio import Redis

from .config import settings

log = logging.getLogger("tomato.infra")
pool: asyncpg.Pool | None = None
redis: Redis | None = None


async def _init_conn(conn: asyncpg.Connection) -> None:
    for t in ("jsonb", "json"):
        await conn.set_type_codec(t, encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def init() -> None:
    global pool, redis
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    last = None
    for _ in range(40):
        try:
            pool = await asyncpg.create_pool(
                settings.database_url, min_size=2, max_size=settings.db_pool_max, init=_init_conn
            )
            break
        except Exception as e:  # database still starting
            last = e
            await asyncio.sleep(1)
    else:
        raise RuntimeError(f"database unavailable: {last}")
    schema = (Path(__file__).parent / "schema.sql").read_text()
    async with pool.acquire() as c:
        async with c.transaction():
            await c.execute("SELECT pg_advisory_xact_lock(727272)")  # api + worker may boot together
            await c.execute(schema)
    await redis.ping()
    log.info("infra ready")


async def close() -> None:
    global pool, redis
    if pool:
        await pool.close()
    if redis:
        close = getattr(redis, "aclose", None) or redis.close
        await close()
    pool = redis = None
