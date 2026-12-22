"""Order helpers: serialization, authorization, live ETA, event log."""
from datetime import datetime, timezone

from .. import infra
from ..domain import eta as etalib
from ..errors import AppError
from ..security import User


def _f(x):
    return float(x) if x is not None else None


def _iso(dt):
    return dt.isoformat() if dt else None


def serialize(row, rider_location=None, eta_seconds=None) -> dict:
    return {
        "id": row["id"],
        "status": row["status"],
        "total": _f(row["total"]),
        "payment_status": row["payment_status"],
        "customer_id": row["customer_id"],
        "restaurant_id": row["restaurant_id"],
        "rider_id": row["rider_id"],
        "items": row["items"],
        "pickup": {"lat": row["pickup_lat"], "lng": row["pickup_lng"]},
        "delivery": {"lat": row["drop_lat"], "lng": row["drop_lng"]},
        "cancel_reason": row["cancel_reason"],
        "created_at": _iso(row["created_at"]),
        "promised_at": _iso(row["promised_at"]),
        "paid_at": _iso(row["paid_at"]),
        "accepted_at": _iso(row["accepted_at"]),
        "ready_at": _iso(row["ready_at"]),
        "assigned_at": _iso(row["assigned_at"]),
        "picked_up_at": _iso(row["picked_up_at"]),
        "delivered_at": _iso(row["delivered_at"]),
        "cancelled_at": _iso(row["cancelled_at"]),
        "rider_location": rider_location,
        "eta_seconds": eta_seconds,
    }


def authorize(row, user: User) -> None:
    ok = (
        user.role == "admin"
        or (user.role == "customer" and row["customer_id"] == user.id)
        or (user.role == "restaurant" and row["restaurant_id"] == user.id)
        or (user.role == "rider" and row["rider_id"] == user.id)
    )
    if not ok:
        raise AppError(403, "FORBIDDEN", "You are not a participant of this order")


async def rider_state(rider_id: str):
    h = await infra.redis.hgetall(f"rider:{rider_id}:loc")
    if not h:
        return None
    return {"lat": float(h["lat"]), "lng": float(h["lng"]), "ts": float(h["ts"]),
            "speed": float(h["speed"]) if h.get("speed") else None}


def prep_remaining_s(row, now: datetime | None = None) -> float:
    now = now or datetime.now(timezone.utc)
    prep = (row["prep_minutes"] or 10) * 60
    if row["status"] == "PLACED":
        return prep
    if row["status"] == "ACCEPTED" and row["accepted_at"]:
        return max(0.0, prep - (now - row["accepted_at"]).total_seconds())
    return 0.0


async def live_eta(row, rs=None):
    if rs is None and row["rider_id"]:
        rs = await rider_state(row["rider_id"])
    rider = (rs["lat"], rs["lng"]) if rs else None
    return etalib.estimate(
        row["status"], rider, rs["speed"] if rs else None,
        (row["pickup_lat"], row["pickup_lng"]), (row["drop_lat"], row["drop_lng"]),
        prep_remaining_s(row),
    )


async def full(row) -> dict:
    rs = await rider_state(row["rider_id"]) if row["rider_id"] else None
    loc = {"lat": rs["lat"], "lng": rs["lng"]} if rs else None
    return serialize(row, loc, await live_eta(row, rs))


async def add_event(conn, order_id: str, type_: str, data: dict | None = None) -> None:
    await conn.execute("INSERT INTO order_events (order_id, type, data) VALUES ($1,$2,$3)",
                       order_id, type_, data or {})


async def set_track_meta(row) -> None:
    """Cache what the location fan-out needs so pings never touch Postgres."""
    await infra.redis.hset(f"track:{row['id']}", mapping={
        "rider_id": row["rider_id"] or "", "status": row["status"],
        "plat": row["pickup_lat"], "plng": row["pickup_lng"],
        "dlat": row["drop_lat"], "dlng": row["drop_lng"],
    })
    await infra.redis.expire(f"track:{row['id']}", 86400)


async def clear_track(order_id: str, rider_id: str | None) -> None:
    pipe = infra.redis.pipeline(transaction=False)
    pipe.delete(f"track:{order_id}")
    if rider_id:
        pipe.srem(f"rider:{rider_id}:orders", order_id)
    await pipe.execute()
