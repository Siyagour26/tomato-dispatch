import asyncio
import json
import logging
import uuid

from fastapi import APIRouter, Depends, Header, Request
from pydantic import BaseModel

from .. import infra
from ..config import settings
from ..domain import signing
from ..errors import AppError
from ..security import User, require_roles
from ..services import orders as osvc
from ..services import payments

router = APIRouter(prefix="/api/payments", tags=["payments"])
log = logging.getLogger("tomato.payments")


@router.post("/webhook", summary="Signed payment webhook (X-Signature: t=<unix>,v1=<hmac>)")
async def webhook(request: Request, x_signature: str | None = Header(None)):
    raw = await request.body()  # signature is over the exact raw bytes
    return await payments.process_webhook(raw, x_signature)


class MockPayIn(BaseModel):
    order_id: str


@router.post("/mock/pay", status_code=202, summary="Mock provider: pays the order by sending a signed webhook to ourselves")
async def mock_pay(body: MockPayIn, user: User = Depends(require_roles("customer", "admin"))):
    row = await infra.pool.fetchrow("SELECT * FROM orders WHERE id=$1", body.order_id)
    if not row:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    osvc.authorize(row, user)

    async def _send():
        await asyncio.sleep(settings.mock_payment_delay_s)
        raw = json.dumps({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                          "data": {"order_id": row["id"], "amount": float(row["total"])}}).encode()
        try:
            await payments.process_webhook(raw, signing.sign(settings.webhook_secret, raw))
        except Exception:
            log.exception("mock payment failed")

    asyncio.create_task(_send())
    return {"order_id": row["id"], "status": "payment_scheduled"}
