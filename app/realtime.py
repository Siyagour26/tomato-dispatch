"""Per-order event bus on Redis: sequence number + replay log + pub/sub fan-out."""
import json

from . import infra


def channel(order_id: str) -> str:
    return f"order:{order_id}:chan"


async def publish(order_id: str, event: str, data: dict) -> int:
    r = infra.redis
    seq = await r.incr(f"order:{order_id}:seq")
    msg = json.dumps({"id": seq, "event": event, "data": data})
    pipe = r.pipeline(transaction=False)
    pipe.rpush(f"order:{order_id}:log", msg)
    pipe.ltrim(f"order:{order_id}:log", -100, -1)
    pipe.expire(f"order:{order_id}:log", 86400)
    pipe.expire(f"order:{order_id}:seq", 86400)
    pipe.publish(channel(order_id), msg)
    await pipe.execute()
    return seq


def sse(m: dict) -> str:
    return f"id: {m['id']}\nevent: {m['event']}\ndata: {json.dumps(m['data'])}\n\n"
