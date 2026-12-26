# import asyncio
# import logging
# from contextlib import asynccontextmanager
#
# from fastapi import Depends, FastAPI
# from fastapi.responses import RedirectResponse
#
# from . import errors, infra
# from .config import settings
# from .ratelimit import rate_limit
# from .routers import admin, auth, orders, payments, riders, support, tracking
#
# logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
#
# DESCRIPTION = """
# Tomato dispatch backend. **Auth:** register or login at `/api/auth/*`, then click *Authorize* and paste the JWT.
#
# Realtime: `GET /api/orders/{id}/track` is Server-Sent Events (events: `snapshot`, `status`, `rider_assigned`,
# `rider_location`, `eta`). Errors always look like `{"error": {"code", "message", "details"}}`.
# """
#
#
#
# @asynccontextmanager
# async def lifespan(app: FastAPI):
#     await infra.init()
#     stop, task = asyncio.Event(), None
#     if settings.embed_worker:
#         from . import worker
#         task = asyncio.create_task(worker.run(stop))
#     yield
#     stop.set()
#     if task:
#         await asyncio.wait([task], timeout=5)
#     await infra.close()
#
#
# app = FastAPI(title="Tomato Dispatch API", version="1.0.0", description=DESCRIPTION,
#               lifespan=lifespan, dependencies=[Depends(rate_limit)])
# errors.install(app)
# for r in (auth.router, orders.router, riders.router, payments.router, tracking.router, support.router, admin.router):
#     app.include_router(r)
# if settings.eval_mode:
#     from .routers import evalhooks
#     app.include_router(evalhooks.router)
#
#
# @app.get("/health", tags=["meta"])
# async def health():
#     await infra.pool.fetchval("SELECT 1")
#     await infra.redis.ping()
#     return {"status": "ok", "eval_mode": settings.eval_mode, "embedded_worker": settings.embed_worker}
#
#
# @app.get("/", include_in_schema=False)
# async def root():
#     return RedirectResponse("/docs")
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from pathlib import Path

from fastapi.responses import FileResponse, RedirectResponse

from . import errors, infra
from .config import settings
from .ratelimit import rate_limit
from .routers import admin, auth, orders, payments, riders, support, tracking

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

DESCRIPTION = """
Tomato dispatch backend. **Auth:** register or login at `/api/auth/*`, then click *Authorize* and paste the JWT.

Realtime: `GET /api/orders/{id}/track` is Server-Sent Events (events: `snapshot`, `status`, `rider_assigned`,
`rider_location`, `eta`). Errors always look like `{"error": {"code", "message", "details"}}`.
"""



@asynccontextmanager
async def lifespan(app: FastAPI):
    await infra.init()
    stop, task = asyncio.Event(), None
    if settings.embed_worker:
        from . import worker
        task = asyncio.create_task(worker.run(stop))
    yield
    stop.set()
    if task:
        await asyncio.wait([task], timeout=5)
    await infra.close()


app = FastAPI(title="Tomato Dispatch API", version="1.0.0", description=DESCRIPTION,
              lifespan=lifespan, dependencies=[Depends(rate_limit)])
errors.install(app)
for r in (auth.router, orders.router, riders.router, payments.router, tracking.router, support.router, admin.router):
    app.include_router(r)
if settings.eval_mode:
    from .routers import evalhooks
    app.include_router(evalhooks.router)


@app.get("/health", tags=["meta"])
async def health():
    await infra.pool.fetchval("SELECT 1")
    await infra.redis.ping()
    return {"status": "ok", "eval_mode": settings.eval_mode, "embedded_worker": settings.embed_worker}


@app.get("/demo", include_in_schema=False)
async def demo():
    return FileResponse(Path(__file__).parent / "static" / "demo.html")


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/docs")

