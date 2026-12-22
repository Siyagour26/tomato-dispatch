"""Rider location ingestion and presence. Hot path is Redis only; Postgres is touched on online/offline edges."""
import logging
import time

from .. import infra, realtime
from ..config import settings
from ..domain import eta as etalib

log = logging.getLogger("tomato.locations")
GEO_KEY = "riders:geo"
SEEN_KEY = "riders:seen"

_SWEEP_LUA = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1000)
if #ids > 0 then
  redis.call('ZREM', KEYS[1], unpack(ids))
  redis.call('ZREM', KEYS[2], unpack(ids))
end
return ids
"""


async def ingest(rider_id: str, lat: float, lng: float, speed: float | None = None) -> dict:
    r = infra.redis
    now = time.time()
    loc_key = f"rider:{rider_id}:loc"
    p_lat, p_lng, p_ts, p_speed = await r.hmget(loc_key, "lat", "lng", "ts", "speed")
    prev_speed = float(p_speed) if p_speed else None
    if p_lat and p_ts:
        dist = etalib.haversine_m(float(p_lat), float(p_lng), lat, lng)
        spd = etalib.next_speed(prev_speed, dist, now - float(p_ts), speed)
    else:
        spd = etalib.clamp_speed(speed) if speed else (prev_speed or etalib.DEFAULT_SPEED)

    pipe = r.pipeline(transaction=False)
    pipe.geoadd(GEO_KEY, (lng, lat, rider_id))
    pipe.zadd(SEEN_KEY, {rider_id: now})
    pipe.hset(loc_key, mapping={"lat": lat, "lng": lng, "ts": now, "speed": spd})
    pipe.expire(loc_key, 600)
    res = await pipe.execute()
    if res[1] == 1:  # rider was offline/unknown -> record the edge once, not every ping
        await infra.pool.execute("UPDATE riders SET status='ONLINE', last_seen=now() WHERE id=$1", rider_id)

    # Fan-out to customers tracking orders this rider carries (Redis only).
    for oid in await r.smembers(f"rider:{rider_id}:orders"):
        meta = await r.hgetall(f"track:{oid}")
        if not meta:
            await r.srem(f"rider:{rider_id}:orders", oid)
            continue
        eta_s = etalib.estimate(
            meta["status"], (lat, lng), spd,
            (float(meta["plat"]), float(meta["plng"])), (float(meta["dlat"]), float(meta["dlng"])), 0.0,
        )
        await realtime.publish(oid, "rider_location", {"order_id": oid, "rider_id": rider_id,
                                                        "lat": lat, "lng": lng, "speed_mps": round(spd, 2), "ts": now})
        await realtime.publish(oid, "eta", {"order_id": oid, "eta_seconds": eta_s})
    return {"lat": lat, "lng": lng, "speed_mps": round(spd, 2)}


async def nearby(lat: float, lng: float, radius_km: float, count: int = 50):
    """[(rider_id, distance_km)] nearest first."""
    res = await infra.redis.geosearch(GEO_KEY, longitude=lng, latitude=lat, radius=radius_km,
                                      unit="km", sort="ASC", count=count, withdist=True)
    return [(m, float(d)) for m, d in res]


async def fresh_scores(rider_ids: list[str]) -> dict[str, float]:
    pipe = infra.redis.pipeline(transaction=False)
    for rid in rider_ids:
        pipe.zscore(SEEN_KEY, rid)
    scores = await pipe.execute()
    cutoff = time.time() - settings.rider_offline_after_s
    return {rid: s for rid, s in zip(rider_ids, scores) if s and s > cutoff}


async def is_online(rider_id: str) -> bool:
    return bool(await fresh_scores([rider_id]))


async def sweep_offline() -> list[str]:
    """Atomically drop riders silent for > 60 s from GEO + presence, then clean up in Postgres."""
    cutoff = time.time() - settings.rider_offline_after_s
    ids = await infra.redis.eval(_SWEEP_LUA, 2, SEEN_KEY, GEO_KEY, cutoff)
    if not ids:
        return []
    from . import dispatch  # local import: avoid cycle
    async with infra.pool.acquire() as c:
        await c.execute("UPDATE riders SET status='OFFLINE' WHERE id = ANY($1::text[])", ids)
        rows = await c.fetch(
            "UPDATE offers SET status='EXPIRED', responded_at=now() "
            "WHERE rider_id = ANY($1::text[]) AND status='PENDING' RETURNING order_id", ids)
    for row in rows:
        await dispatch.enqueue(row["order_id"])
    log.info("riders marked offline: %d", len(ids))
    return ids
