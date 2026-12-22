"""Dispatch: matching, offers, accept/expiry. Correctness lives in Postgres, not in worker discipline.

Double-assignment protection, three layers:
  1. SELECT ... FOR UPDATE on the rider row serialises every capacity decision for that rider.
  2. Partial unique index offers_one_live_per_order: at most one PENDING/ACCEPTED offer per order.
  3. Accept re-checks inside the lock and assigns with `rider_id IS NULL AND status='READY'`.
"""
import logging
import uuid

import asyncpg

from .. import infra, realtime
from ..config import settings
from ..domain import eta as etalib
from ..errors import AppError
from . import locations
from . import orders as orders_svc

log = logging.getLogger("tomato.dispatch")
STREAM = "dispatch:orders"
GROUP = "dispatchers"


async def enqueue(order_id: str) -> None:
    await infra.redis.xadd(STREAM, {"order_id": order_id}, maxlen=200000, approximate=True)


# ---------------------------------------------------------------- matching
async def _rank(cands, order):
    """Filter to online, non-full riders and sort by distance, preferring batch-compatible riders."""
    ids = [rid for rid, _ in cands]
    fresh = await locations.fresh_scores(ids)
    ids = [i for i in ids if i in fresh]
    if not ids:
        return []
    async with infra.pool.acquire() as c:
        loads = await c.fetch(
            """SELECT r.id, r.capacity,
                 (SELECT count(*) FROM orders o WHERE o.rider_id=r.id AND o.status IN ('READY','PICKED_UP')) AS active,
                 (SELECT count(*) FROM offers f WHERE f.rider_id=r.id AND f.status='PENDING') AS pending
               FROM riders r WHERE r.id = ANY($1::text[])""", ids)
        active = await c.fetch(
            """SELECT rider_id, pickup_lat, pickup_lng, drop_lat, drop_lng FROM orders
               WHERE rider_id = ANY($1::text[]) AND status IN ('READY','PICKED_UP')""", ids)
    free = {r["id"] for r in loads if r["active"] + r["pending"] < r["capacity"]}
    batchable = set()
    for a in active:  # bonus: prefer a rider already carrying a nearby order from a nearby restaurant
        if (etalib.haversine_m(a["pickup_lat"], a["pickup_lng"], order["pickup_lat"], order["pickup_lng"]) <= settings.batch_pickup_m
                and etalib.haversine_m(a["drop_lat"], a["drop_lng"], order["drop_lat"], order["drop_lng"]) <= settings.batch_drop_m):
            batchable.add(a["rider_id"])
    scored = [(d * 1000 * (0.5 if rid in batchable else 1.0), rid) for rid, d in cands if rid in free]
    scored.sort()
    return [rid for _, rid in scored]


async def try_offer(order_id: str, rider_id: str) -> str:
    """Returns 'offered' | 'full' | 'order_gone' | 'race'."""
    try:
        async with infra.pool.acquire() as c:
            async with c.transaction():
                rider = await c.fetchrow("SELECT capacity FROM riders WHERE id=$1 FOR UPDATE", rider_id)
                if not rider:
                    return "full"
                load = await c.fetchval(
                    """SELECT (SELECT count(*) FROM orders WHERE rider_id=$1 AND status IN ('READY','PICKED_UP'))
                            + (SELECT count(*) FROM offers WHERE rider_id=$1 AND status='PENDING')""", rider_id)
                if load >= rider["capacity"]:
                    return "full"
                if not await c.fetchval("SELECT 1 FROM orders WHERE id=$1 AND status='READY' AND rider_id IS NULL", order_id):
                    return "order_gone"
                offer_id = str(uuid.uuid4())
                await c.execute(
                    "INSERT INTO offers (id, order_id, rider_id, expires_at) VALUES ($1,$2,$3, now() + make_interval(secs => $4))",
                    offer_id, order_id, rider_id, float(settings.offer_ttl_s))
                await orders_svc.add_event(c, order_id, "OFFERED", {"rider_id": rider_id, "offer_id": offer_id})
        return "offered"
    except asyncpg.UniqueViolationError:
        return "race"  # another dispatcher already holds a live offer for this order


async def dispatch_order(order_id: str) -> str:
    """Idempotent: safe to run many times, concurrently, for the same order."""
    async with infra.pool.acquire() as c:
        o = await c.fetchrow(
            "SELECT id,status,rider_id,pickup_lat,pickup_lng,drop_lat,drop_lng,dispatch_attempts FROM orders WHERE id=$1",
            order_id)
        if not o or o["status"] != "READY" or o["rider_id"] is not None:
            return "skip"
        if await c.fetchval("SELECT 1 FROM offers WHERE order_id=$1 AND status IN ('PENDING','ACCEPTED')", order_id):
            return "skip"
        recent = {r["rider_id"] for r in await c.fetch(
            "SELECT rider_id FROM offers WHERE order_id=$1 AND created_at > now() - make_interval(secs => $2)",
            order_id, float(settings.reoffer_cooldown_s))}
    attempts = o["dispatch_attempts"]
    radius = settings.radius_steps_km[min(attempts, len(settings.radius_steps_km) - 1)]
    cands = [(rid, d) for rid, d in await locations.nearby(o["pickup_lat"], o["pickup_lng"], radius, 60) if rid not in recent]
    for rid in await _rank(cands, o):
        res = await try_offer(order_id, rid)
        if res == "offered":
            return "offered"
        if res in ("order_gone", "race"):
            return "skip"
    backoff = float(min(2 * (attempts + 1), 15))
    async with infra.pool.acquire() as c:
        await c.execute(
            """UPDATE orders SET dispatch_attempts = dispatch_attempts + 1,
                      next_dispatch_at = now() + make_interval(secs => $2)
               WHERE id=$1 AND status='READY' AND rider_id IS NULL""", order_id, backoff)
        if attempts + 1 == settings.escalate_after:
            await orders_svc.add_event(c, order_id, "DISPATCH_ESCALATED", {"attempts": attempts + 1, "radius_km": radius})
            log.warning("order %s escalated to ops after %d dispatch attempts", order_id, attempts + 1)
    return "no_rider"


# ---------------------------------------------------------------- accept / decline
async def accept_offer(rider_id: str, offer_id: str) -> dict:
    async with infra.pool.acquire() as c:
        pre = await c.fetchrow("SELECT order_id, rider_id FROM offers WHERE id=$1", offer_id)
        if not pre or pre["rider_id"] != rider_id:
            raise AppError(404, "OFFER_NOT_FOUND", "Offer not found for this rider")
        outcome = None
        async with c.transaction():
            # Lock order: rider -> order -> offer (everything else locks a prefix of this order).
            rider = await c.fetchrow("SELECT capacity FROM riders WHERE id=$1 FOR UPDATE", rider_id)
            order = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", pre["order_id"])
            offer = await c.fetchrow("SELECT *, (expires_at > now()) AS live FROM offers WHERE id=$1 FOR UPDATE", offer_id)
            if offer["status"] == "ACCEPTED":
                outcome = ("ok", True)  # retry of a successful accept -> idempotent
            elif offer["status"] != "PENDING":
                code = "OFFER_EXPIRED" if offer["status"] == "EXPIRED" else "OFFER_NOT_PENDING"
                outcome = ("err", code, f"Offer is {offer['status']}")
            elif not offer["live"]:
                # Late accept: expiry wins. Mark it here so state is correct even if the sweeper has not run.
                await c.execute("UPDATE offers SET status='EXPIRED', responded_at=now() WHERE id=$1", offer_id)
                outcome = ("late", "OFFER_EXPIRED", "Offer expired before it was accepted")
            elif order["status"] != "READY" or order["rider_id"] is not None:
                await c.execute("UPDATE offers SET status='CANCELLED', responded_at=now() WHERE id=$1", offer_id)
                outcome = ("err", "ORDER_NOT_AVAILABLE", "Order is no longer available")
            else:
                active = await c.fetchval(
                    "SELECT count(*) FROM orders WHERE rider_id=$1 AND status IN ('READY','PICKED_UP')", rider_id)
                if active >= rider["capacity"]:
                    await c.execute("UPDATE offers SET status='CANCELLED', responded_at=now() WHERE id=$1", offer_id)
                    outcome = ("requeue", "CAPACITY_EXCEEDED", "Rider is at capacity")
                else:
                    upd = await c.fetchrow(
                        """UPDATE orders SET rider_id=$1, assigned_at=now(), updated_at=now()
                           WHERE id=$2 AND rider_id IS NULL AND status='READY' RETURNING *""", rider_id, order["id"])
                    if not upd:  # unreachable while holding the order lock; kept as a hard guard
                        outcome = ("err", "ORDER_NOT_AVAILABLE", "Order is no longer available")
                    else:
                        await c.execute("UPDATE offers SET status='ACCEPTED', responded_at=now() WHERE id=$1", offer_id)
                        await orders_svc.add_event(c, order["id"], "ASSIGNED", {"rider_id": rider_id, "offer_id": offer_id})
                        outcome = ("ok", False, upd)

    kind = outcome[0]
    if kind == "ok":
        if outcome[1]:
            return {"offer_id": offer_id, "order_id": pre["order_id"], "status": "ACCEPTED", "already_accepted": True}
        row = outcome[2]
        await infra.redis.sadd(f"rider:{rider_id}:orders", row["id"])
        await orders_svc.set_track_meta(row)
        eta_s = await orders_svc.live_eta(row)
        await realtime.publish(row["id"], "rider_assigned", {"order_id": row["id"], "rider_id": rider_id, "eta_seconds": eta_s})
        await realtime.publish(row["id"], "eta", {"order_id": row["id"], "eta_seconds": eta_s})
        return {"offer_id": offer_id, "order_id": row["id"], "status": "ACCEPTED"}
    if kind in ("late", "requeue"):
        await enqueue(pre["order_id"])  # offer to the next rider immediately
    raise AppError(409, outcome[1], outcome[2])


async def decline_offer(rider_id: str, offer_id: str) -> dict:
    async with infra.pool.acquire() as c:
        row = await c.fetchrow(
            """UPDATE offers SET status='DECLINED', responded_at=now()
               WHERE id=$1 AND rider_id=$2 AND status='PENDING' RETURNING order_id""", offer_id, rider_id)
        if not row:
            exists = await c.fetchval("SELECT 1 FROM offers WHERE id=$1 AND rider_id=$2", offer_id, rider_id)
            if not exists:
                raise AppError(404, "OFFER_NOT_FOUND", "Offer not found for this rider")
            raise AppError(409, "OFFER_NOT_PENDING", "Offer is no longer pending")
    await enqueue(row["order_id"])
    return {"offer_id": offer_id, "order_id": row["order_id"], "status": "DECLINED"}


# ---------------------------------------------------------------- periodic jobs (worker)
async def expire_offers() -> int:
    async with infra.pool.acquire() as c:
        rows = await c.fetch(
            "UPDATE offers SET status='EXPIRED', responded_at=now() WHERE status='PENDING' AND expires_at <= now() RETURNING order_id")
    for r in rows:
        await enqueue(r["order_id"])
    return len(rows)


async def reconcile() -> int:
    """Safety net: re-enqueue READY, unassigned orders with no live offer (lost messages, crashed worker)."""
    async with infra.pool.acquire() as c:
        rows = await c.fetch(
            """UPDATE orders SET next_dispatch_at = now() + interval '3 seconds'
               WHERE id IN (
                 SELECT o.id FROM orders o
                 WHERE o.status='READY' AND o.rider_id IS NULL AND o.next_dispatch_at <= now()
                   AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.status='PENDING')
                 ORDER BY o.next_dispatch_at LIMIT 200 FOR UPDATE SKIP LOCKED)
               RETURNING id""")
    for r in rows:
        await enqueue(r["id"])
    return len(rows)
