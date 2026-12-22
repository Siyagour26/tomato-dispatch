"""Payment webhook processing: verify -> dedupe by event id -> apply, all idempotent."""
import json
import logging
from decimal import Decimal, InvalidOperation

from .. import infra, realtime
from ..config import settings
from ..domain import signing
from ..errors import AppError
from . import orders as orders_svc

log = logging.getLogger("tomato.payments")


async def process_webhook(raw: bytes, signature: str | None) -> dict:
    try:
        signing.verify(settings.webhook_secret, raw, signature, settings.webhook_tolerance_s)
    except signing.SignatureError as e:
        log.warning("webhook rejected: %s", e.code)
        raise AppError(400, e.code, e.message)
    try:
        evt = json.loads(raw)
        evt_id, typ, data = str(evt["id"]), str(evt["type"]), evt["data"]
        order_id = str(data["order_id"]) if typ.startswith("payment.") else None
        amount = Decimal(str(data["amount"])) if typ == "payment.succeeded" else None
    except (ValueError, KeyError, TypeError, InvalidOperation):
        raise AppError(400, "WEBHOOK_PAYLOAD_INVALID", "Body must be {id, type, data:{order_id, amount}}")

    if typ not in ("payment.succeeded", "payment.failed"):
        return {"received": True, "status": "ignored", "type": typ}

    result = None
    async with infra.pool.acquire() as c:
        async with c.transaction():
            fresh = await c.fetchval(
                "INSERT INTO payment_events (id, order_id, amount, type) VALUES ($1,$2,$3,$4) "
                "ON CONFLICT (id) DO NOTHING RETURNING 1", evt_id, order_id, amount or Decimal(0), typ)
            if not fresh:
                return {"received": True, "status": "duplicate", "duplicate": True}
            order = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
            if not order:
                raise AppError(404, "ORDER_NOT_FOUND", "No such order")  # rolls back the dedupe row
            if typ == "payment.failed":
                await c.execute("UPDATE orders SET payment_status='FAILED' WHERE id=$1 AND payment_status='PENDING'", order_id)
                await orders_svc.add_event(c, order_id, "PAYMENT_FAILED", {"event_id": evt_id})
                return {"received": True, "status": "processed", "payment_status": "FAILED"}
            if amount != Decimal(order["total"]):
                raise AppError(422, "AMOUNT_MISMATCH", "Amount does not match order total",
                               {"expected": float(order["total"]), "got": float(amount)})
            if order["payment_status"] == "PAID":
                result = {"received": True, "status": "already_paid", "duplicate": True}
            elif order["status"] == "CANCELLED":
                await c.execute("UPDATE orders SET payment_status='PAID_AFTER_CANCEL', paid_at=now() WHERE id=$1", order_id)
                await orders_svc.add_event(c, order_id, "PAYMENT_AFTER_CANCEL", {"event_id": evt_id})
                result = {"received": True, "status": "processed", "note": "order cancelled; refund needed"}
            else:
                # Payment succeeded -> order is accepted (this is the only way PLACED becomes ACCEPTED).
                await c.execute(
                    """UPDATE orders SET payment_status='PAID', paid_at=now(),
                              status = CASE WHEN status='PLACED' THEN 'ACCEPTED' ELSE status END,
                              accepted_at = CASE WHEN status='PLACED' THEN now() ELSE accepted_at END,
                              updated_at=now() WHERE id=$1""", order_id)
                await orders_svc.add_event(c, order_id, "PAYMENT_SUCCEEDED", {"event_id": evt_id, "amount": float(amount)})
                await orders_svc.add_event(c, order_id, "STATUS_ACCEPTED", {"by": "payment"})
                result = {"received": True, "status": "processed", "payment_status": "PAID", "order_status": "ACCEPTED"}
    if result and result.get("status") == "processed" and result.get("order_status") == "ACCEPTED":
        await realtime.publish(order_id, "status", {"order_id": order_id, "status": "ACCEPTED", "payment_status": "PAID"})
    return result
