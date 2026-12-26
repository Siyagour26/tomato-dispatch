"""Test hooks. Mounted only when EVAL_MODE=1."""
import math
import random
import time
import uuid

from fastapi import APIRouter
from pydantic import BaseModel, Field

from .. import infra
from ..security import make_token
from ..services import locations

router = APIRouter(prefix="/api/eval", tags=["eval"])


class Near(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class ActorsIn(BaseModel):
    riders: int = Field(0, ge=0, le=2000)
    restaurants: int = Field(0, ge=0, le=500)
    customers: int = Field(0, ge=0, le=5000)
    near: Near
    rider_capacity: int = Field(2, ge=1, le=10)


def _jitter(lat, lng, radius_km):
    d = radius_km * math.sqrt(random.random())
    a = random.random() * 2 * math.pi
    return lat + (d * math.cos(a)) / 111.0, lng + (d * math.sin(a)) / (111.0 * max(0.2, math.cos(math.radians(lat))))


@router.post("/actors", summary="Create riders, restaurants and customers with tokens (riders are seeded online)")
async def actors(body: ActorsIn):
    n, tag = body.near, uuid.uuid4().hex[:8]
    users, rest_rows, cust_rows, rider_rows, out = [], [], [], [], {"riders": [], "restaurants": [], "customers": []}
    for i in range(body.riders):
        uid = str(uuid.uuid4()); lat, lng = _jitter(n.lat, n.lng, 1.5)
        users.append((uid, f"rider-{tag}-{i}@eval.local", "!", "rider", f"Rider {i}"))
        rider_rows.append((uid, body.rider_capacity))
        out["riders"].append({"id": uid, "token": make_token(uid, "rider"), "capacity": body.rider_capacity, "lat": lat, "lng": lng})
    for i in range(body.restaurants):
        uid = str(uuid.uuid4()); lat, lng = _jitter(n.lat, n.lng, 1.0)
        users.append((uid, f"rest-{tag}-{i}@eval.local", "!", "restaurant", f"Restaurant {i}"))
        rest_rows.append((uid, f"Restaurant {i}", lat, lng))
        out["restaurants"].append({"id": uid, "token": make_token(uid, "restaurant"), "lat": lat, "lng": lng})
    for i in range(body.customers):
        uid = str(uuid.uuid4()); lat, lng = _jitter(n.lat, n.lng, 2.0)
        users.append((uid, f"cust-{tag}-{i}@eval.local", "!", "customer", f"Customer {i}"))
        cust_rows.append((uid, lat, lng))
        out["customers"].append({"id": uid, "token": make_token(uid, "customer"), "lat": lat, "lng": lng})
    async with infra.pool.acquire() as c:
        async with c.transaction():
            await c.executemany("INSERT INTO users (id,email,password_hash,role,name) VALUES ($1,$2,$3,$4,$5)", users)
            await c.executemany("INSERT INTO riders (id,capacity,status,last_seen) VALUES ($1,$2,'ONLINE',now())", rider_rows)
            await c.executemany("INSERT INTO restaurants (id,name,lat,lng) VALUES ($1,$2,$3,$4)", rest_rows)
            await c.executemany("INSERT INTO customers (id,lat,lng) VALUES ($1,$2,$3)", cust_rows)
    if out["riders"]:  # seed positions + presence so they are dispatchable immediately
        now = time.time()
        pipe = infra.redis.pipeline(transaction=False)
        for r in out["riders"]:
            pipe.geoadd(locations.GEO_KEY, (r["lng"], r["lat"], r["id"]))
            pipe.zadd(locations.SEEN_KEY, {r["id"]: now})
            pipe.hset(f"rider:{r['id']}:loc", mapping={"lat": r["lat"], "lng": r["lng"], "ts": now, "speed": 5.5})
            pipe.expire(f"rider:{r['id']}:loc", 600)
        await pipe.execute()
    return out
