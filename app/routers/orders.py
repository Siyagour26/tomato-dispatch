import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Literal

from fastapi import APIRouter, Depends, Header, Response
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from .. import infra, realtime
from ..config import settings
from ..domain import states
from ..errors import AppError
from ..security import User, current_user, require_roles
from ..services import dispatch
from ..services import orders as svc

router = APIRouter(prefix="/api", tags=["orders"])


class LatLng(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    lat: float = Field(validation_alias=AliasChoices("lat", "latitude"), ge=-90, le=90)
    lng: float = Field(validation_alias=AliasChoices("lng", "lon", "longitude"), ge=-180, le=180)


class ItemIn(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")
    name: str | None = Field(None, max_length=200)
    item_id: str | None = None
    quantity: int = Field(1, ge=1, le=50, validation_alias=AliasChoices("quantity", "qty"))
    price: float | None = Field(None, ge=0, validation_alias=AliasChoices("price", "unit_price"))


class OrderIn(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")
    restaurant_id: str
    items: list[ItemIn] = Field(default_factory=list, max_length=100)
    total: float | None = Field(None, gt=0, description="Used only when items carry no prices")
    delivery: LatLng | None = Field(None, validation_alias=AliasChoices("delivery", "delivery_location", "dropoff", "drop"))
    delivery_lat: float | None = Field(None, ge=-90, le=90)
    delivery_lng: float | None = Field(None, ge=-180, le=180)


class StatusIn(BaseModel):
    status: Literal["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
    reason: str | None = Field(None, max_length=300)


def _validation(field, msg):
    return AppError(422, "VALIDATION_ERROR", msg, {"errors": [{"field": field, "message": msg}]})


@router.post("/orders", status_code=201, summary="Place an order (send Idempotency-Key to make retries safe)")
async def create_order(body: OrderIn, response: Response,
                       idempotency_key: str | None = Header(None, max_length=200),
                       user: User = Depends(require_roles("customer"))):
    h = hashlib.sha256(json.dumps(body.model_dump(mode="json"), sort_keys=True, default=str).encode()).hexdigest()
    async with infra.pool.acquire() as c:
        async with c.transaction():
            if idempotency_key:
                # Concurrent duplicates block on this unique row until the first transaction commits.
                fresh = await c.fetchval(
                    "INSERT INTO idempotency_keys (user_id,key,request_hash) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING 1",
                    user.id, idempotency_key, h)
                if not fresh:
                    prev = await c.fetchrow("SELECT request_hash,response,status_code FROM idempotency_keys WHERE user_id=$1 AND key=$2",
                                            user.id, idempotency_key)
                    if prev["request_hash"] != h:
                        raise AppError(422, "IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was used with a different request body")
                    response.status_code = prev["status_code"] or 201
                    response.headers["Idempotent-Replayed"] = "true"
                    return prev["response"]

            rest = await c.fetchrow("SELECT id, lat, lng, prep_minutes FROM restaurants WHERE id=$1", body.restaurant_id)
            if not rest:
                raise AppError(404, "RESTAURANT_NOT_FOUND", "Restaurant does not exist")
            priced = [i for i in body.items if i.price is not None]
            if priced and len(priced) == len(body.items):
                total = round(sum(i.price * i.quantity for i in priced), 2)
            elif body.total:
                total = round(body.total, 2)
            else:
                raise _validation("total", "Provide items with prices, or a total")
            if body.delivery:
                dlat, dlng = body.delivery.lat, body.delivery.lng
            elif body.delivery_lat is not None and body.delivery_lng is not None:
                dlat, dlng = body.delivery_lat, body.delivery_lng
            else:
                cust = await c.fetchrow("SELECT lat, lng FROM customers WHERE id=$1", user.id)
                if not cust or cust["lat"] is None:
                    raise _validation("delivery", "Provide a delivery location")
                dlat, dlng = cust["lat"], cust["lng"]

            oid = str(uuid.uuid4())
            now = datetime.now(timezone.utc)
            row = await c.fetchrow(
                """INSERT INTO orders (id,customer_id,restaurant_id,total,items,pickup_lat,pickup_lng,drop_lat,drop_lng,
                                       prep_minutes,created_at,promised_at)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING *""",
                oid, user.id, rest["id"], total, [i.model_dump(mode="json") for i in body.items],
                rest["lat"], rest["lng"], dlat, dlng, rest["prep_minutes"], now,
                now + timedelta(minutes=settings.promised_minutes))
            await svc.add_event(c, oid, "CREATED", {"total": total})
            out = svc.serialize(row)
            if idempotency_key:
                await c.execute("UPDATE idempotency_keys SET response=$3, status_code=201 WHERE user_id=$1 AND key=$2",
                                user.id, idempotency_key, out)
    return out


@router.get("/orders", summary="List my orders (admin: all recent)")
async def list_orders(user: User = Depends(current_user)):
    col = {"customer": "customer_id", "restaurant": "restaurant_id", "rider": "rider_id"}.get(user.role)
    if col:
        rows = await infra.pool.fetch(f"SELECT * FROM orders WHERE {col}=$1 ORDER BY created_at DESC LIMIT 100", user.id)
    else:
        rows = await infra.pool.fetch("SELECT * FROM orders ORDER BY created_at DESC LIMIT 100")
    return {"orders": [svc.serialize(r) for r in rows]}


@router.get("/orders/{order_id}", summary="Order with live rider location and ETA")
async def get_order(order_id: str, user: User = Depends(current_user)):
    row = await infra.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    if not row:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    svc.authorize(row, user)
    return await svc.full(row)


_TS_COL = {"ACCEPTED": "accepted_at", "READY": "ready_at", "PICKED_UP": "picked_up_at",
           "DELIVERED": "delivered_at", "CANCELLED": "cancelled_at"}


@router.post("/orders/{order_id}/status", summary="Move an order through its state machine")
async def update_status(order_id: str, body: StatusIn, user: User = Depends(current_user)):
    new = body.status
    async with infra.pool.acquire() as c:
        async with c.transaction():
            cur = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)  # serialises transitions
            if not cur:
                raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
            svc.authorize(cur, user)
            if new == "ACCEPTED" and cur["status"] == "ACCEPTED" and user.role in ("restaurant", "admin"):
                return await svc.full(cur)  # already accepted via payment: idempotent no-op
            problem = states.check(cur["status"], new, user.role)
            if problem:
                kind, msg = problem
                if kind == "illegal":
                    raise AppError(409, "ILLEGAL_TRANSITION", msg, {"from": cur["status"], "to": new})
                raise AppError(403, "FORBIDDEN_TRANSITION", msg)
            if new == "ACCEPTED" and cur["payment_status"] != "PAID":
                raise AppError(409, "PAYMENT_REQUIRED", "Order can only be accepted after payment succeeds")
            if new == "PICKED_UP" and not cur["rider_id"]:
                raise AppError(409, "NO_RIDER_ASSIGNED", "No rider has accepted this order yet")

            col = _TS_COL[new]
            row = await c.fetchrow(
                f"""UPDATE orders SET status=$2, {col}=now(), updated_at=now(),
                           cancel_reason = COALESCE($4, cancel_reason),
                           next_dispatch_at = CASE WHEN $2='READY' THEN now() + interval '3 seconds' ELSE next_dispatch_at END
                    WHERE id=$1 AND status=$3 RETURNING *""", order_id, new, cur["status"], body.reason)
            if not row:
                raise AppError(409, "ILLEGAL_TRANSITION", "Order changed concurrently; retry")
            if new == "CANCELLED":
                await c.execute("UPDATE offers SET status='CANCELLED', responded_at=now() WHERE order_id=$1 AND status IN ('PENDING','ACCEPTED')", order_id)
            await svc.add_event(c, order_id, f"STATUS_{new}", {"by": user.id, "role": user.role, "reason": body.reason})

    # Side effects after commit. If any is lost, the reconciler / next ping heals it.
    if new == "READY":
        await dispatch.enqueue(order_id)
    elif new == "PICKED_UP":
        await svc.set_track_meta(row)
    elif new in ("DELIVERED", "CANCELLED"):
        await svc.clear_track(order_id, row["rider_id"])
    eta_s = await svc.live_eta(row)
    await realtime.publish(order_id, "status", {"order_id": order_id, "status": new, "eta_seconds": eta_s})
    if new == "PICKED_UP":
        await realtime.publish(order_id, "eta", {"order_id": order_id, "eta_seconds": eta_s})
    return await svc.full(row)
