import asyncio
import json

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from .. import infra, realtime
from ..errors import AppError
from ..security import User, current_user_sse
from ..services import orders as svc

router = APIRouter(prefix="/api", tags=["tracking"])


@router.get("/orders/{order_id}/track", summary="Server-Sent Events: status, rider_location, eta, rider_assigned")
async def track(order_id: str, request: Request, user: User = Depends(current_user_sse)):
    """Auth: `Authorization: Bearer <jwt>` or `?token=<jwt>` (EventSource cannot set headers).
    Resume with the `Last-Event-ID` header; missed events (last 100) are replayed."""
    row = await infra.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    if not row:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    svc.authorize(row, user)
    last_id = request.headers.get("last-event-id") or request.query_params.get("last_event_id")

    async def stream():
        r = infra.redis
        pubsub = r.pubsub()
        await pubsub.subscribe(realtime.channel(order_id))  # subscribe BEFORE snapshot: no gap
        try:
            yield "retry: 3000\n\n"
            if last_id and last_id.isdigit():
                for raw in await r.lrange(f"order:{order_id}:log", 0, -1):
                    m = json.loads(raw)
                    if m["id"] > int(last_id):
                        yield realtime.sse(m)
            else:
                fresh = await infra.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
                seq = int(await r.get(f"order:{order_id}:seq") or 0)
                yield realtime.sse({"id": seq, "event": "snapshot", "data": await svc.full(fresh)})
            idle = 0
            while not await request.is_disconnected():
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("type") == "message":
                    m = json.loads(msg["data"])
                    yield realtime.sse(m)
                    idle = 0
                    if m["event"] == "status" and m["data"].get("status") in ("DELIVERED", "CANCELLED"):
                        break
                else:
                    idle += 1
                    if idle >= 15:
                        yield ": heartbeat\n\n"
                        idle = 0
        except asyncio.CancelledError:
            raise
        finally:
            try:
                await pubsub.unsubscribe()
                closer = getattr(pubsub, "aclose", None) or pubsub.close
                await closer()
            except Exception:
                pass

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"})
