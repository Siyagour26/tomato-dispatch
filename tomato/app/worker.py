"""Dispatch worker. Run standalone (`python -m app.worker`) or embedded (EMBED_WORKER=1).

Loops: queue consumer (Redis Streams consumer group), offer-expiry sweeper, offline-rider sweeper, reconciler.
All handlers are idempotent, so running several workers is safe.
"""
import asyncio
import logging
import os
import signal
import socket

from redis.exceptions import ResponseError

from . import infra
from .config import settings
from .services import dispatch, locations

log = logging.getLogger("tomato.worker")


async def _ensure_group():
    try:
        await infra.redis.xgroup_create(dispatch.STREAM, dispatch.GROUP, id="0", mkstream=True)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


async def consume(stop: asyncio.Event):
    consumer = f"{socket.gethostname()}-{os.getpid()}"
    sem = asyncio.Semaphore(settings.worker_concurrency)

    async def handle(mid, fields):
        async with sem:
            try:
                res = await dispatch.dispatch_order(fields["order_id"])
                log.debug("dispatch %s -> %s", fields["order_id"], res)
            except Exception:
                log.exception("dispatch failed for %s (reconciler will retry)", fields.get("order_id"))
            finally:
                await infra.redis.xack(dispatch.STREAM, dispatch.GROUP, mid)
                await infra.redis.xdel(dispatch.STREAM, mid)

    while not stop.is_set():
        try:
            resp = await infra.redis.xreadgroup(dispatch.GROUP, consumer, {dispatch.STREAM: ">"}, count=50, block=1000)
            if resp:
                await asyncio.gather(*(handle(mid, f) for mid, f in resp[0][1]))
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("consumer error")
            await asyncio.sleep(1)


async def tick(stop: asyncio.Event, interval: float, fn, name: str):
    while not stop.is_set():
        try:
            await fn()
        except Exception:
            log.exception("%s failed", name)
        try:
            await asyncio.wait_for(stop.wait(), interval)
        except asyncio.TimeoutError:
            pass


async def run(stop: asyncio.Event):
    await _ensure_group()
    log.info("worker started")
    await asyncio.gather(
        consume(stop),
        tick(stop, 1.0, dispatch.expire_offers, "expire_offers"),
        tick(stop, 5.0, locations.sweep_offline, "sweep_offline"),
        tick(stop, 2.0, dispatch.reconcile, "reconcile"),
    )


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    await infra.init()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await run(stop)
    finally:
        await infra.close()


if __name__ == "__main__":
    asyncio.run(main())
