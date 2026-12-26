#!/usr/bin/env python3
"""Load simulator: 100 moving riders (ping every 5 s) and 300 orders over 2 minutes.

    BASE_URL=http://localhost:8000 python scripts/simulate.py --riders 100 --orders 300 --duration 120

Riders accept EVERY offer they see (even when full) so the server's capacity and double-assignment guards are
exercised. The script fails (exit 1) if any order is accepted by two riders, any rider exceeds capacity at the
same time, or the server's own /api/admin/invariants report is non-zero.
"""
import argparse
import asyncio
import json
import os
import random
import statistics
import sys
import time
import uuid

import httpx

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from app.domain import signing  # noqa: E402

BASE = os.environ.get("BASE_URL", "http://localhost:8000")
SECRET = os.environ.get("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
NEAR = {"lat": 22.7196, "lng": 75.8577}

stats = {"created": 0, "delivered": 0, "accepts_ok": 0, "accepts_rejected": 0, "errors": 0}
accepted_by = {}        # order_id -> set(rider_id) that got HTTP 200 (fresh accept)
ready_at, assigned_at = {}, {}
violations = []


def H(t):
    return {"Authorization": f"Bearer {t}"}


async def rider_agent(cli, rider, capacity, stop_at, speed_scale):
    lat, lng = rider["lat"], rider["lng"]
    holding = {}   # order_id -> accepted_at   (len == current load)
    picked = {}    # order_id -> HTTP status of the PICKED_UP call
    last_ping = 0.0
    while time.time() < stop_at:
        now = time.time()
        if now - last_ping >= 5:                      # pings every 5 s, drifting around
            lat += random.uniform(-0.0004, 0.0004); lng += random.uniform(-0.0004, 0.0004)
            try:
                await cli.post(f"/api/riders/{rider['id']}/location", headers=H(rider["token"]), json={"lat": lat, "lng": lng})
            except Exception:
                stats["errors"] += 1
            last_ping = now
        try:
            offers = (await cli.get(f"/api/riders/{rider['id']}/offers", headers=H(rider["token"]))).json().get("offers", [])
            for o in offers:
                r = await cli.post(f"/api/riders/{rider['id']}/offers/{o['offer_id']}/accept", headers=H(rider["token"]))
                if r.status_code == 200:
                    stats["accepts_ok"] += 1
                    accepted_by.setdefault(o["order_id"], set()).add(rider["id"])
                    assigned_at.setdefault(o["order_id"], time.time())
                    holding[o["order_id"]] = time.time()
                    if len(holding) > capacity:
                        violations.append(f"rider {rider['id']} holds {len(holding)} > capacity {capacity}")
                else:
                    stats["accepts_rejected"] += 1
            for oid, t in list(holding.items()):      # drive pickup then delivery (time compressed)
                age = (time.time() - t) * speed_scale
                if age > 15 and oid not in picked:
                    rr = await cli.post(f"/api/orders/{oid}/status", headers=H(rider["token"]), json={"status": "PICKED_UP"})
                    picked[oid] = rr.status_code
                if age > 40 and picked.get(oid) == 200:
                    rr = await cli.post(f"/api/orders/{oid}/status", headers=H(rider["token"]), json={"status": "DELIVERED"})
                    if rr.status_code == 200:
                        stats["delivered"] += 1
                        holding.pop(oid, None)
                        picked.pop(oid, None)
        except Exception:
            stats["errors"] += 1
        await asyncio.sleep(1.0)


async def place(cli, cust, rest, idx):
    try:
        r = await cli.post("/api/orders", headers={**H(cust["token"]), "Idempotency-Key": str(uuid.uuid4())},
                           json={"restaurant_id": rest["id"], "items": [{"name": "Meal", "quantity": 1, "price": 100 + idx % 7}]})
        o = r.json()
        stats["created"] += 1
        raw = json.dumps({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                          "data": {"order_id": o["id"], "amount": o["total"]}}).encode()
        await cli.post("/api/payments/webhook", content=raw, headers={"X-Signature": signing.sign(SECRET, raw)})
        await asyncio.sleep(random.uniform(2, 6))     # kitchen
        await cli.post(f"/api/orders/{o['id']}/status", headers=H(rest["token"]), json={"status": "READY"})
        ready_at[o["id"]] = time.time()
    except Exception:
        stats["errors"] += 1


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--riders", type=int, default=100)
    ap.add_argument("--orders", type=int, default=300)
    ap.add_argument("--duration", type=int, default=120)
    ap.add_argument("--drain", type=int, default=150)
    ap.add_argument("--capacity", type=int, default=2)
    ap.add_argument("--speed-scale", type=float, default=1.0)
    args = ap.parse_args()
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=BASE, timeout=30, limits=limits) as cli:
        a = (await cli.post("/api/eval/actors", json={"riders": args.riders, "restaurants": 15, "customers": 60,
                                                      "near": NEAR, "rider_capacity": args.capacity})).json()
        print(f"actors ready: {len(a['riders'])} riders")
        stop_at = time.time() + args.duration + args.drain
        agents = [asyncio.create_task(rider_agent(cli, r, args.capacity, stop_at, args.speed_scale)) for r in a["riders"]]
        t0 = time.time()
        tasks = []
        for i in range(args.orders):
            tasks.append(asyncio.create_task(place(cli, random.choice(a["customers"]), random.choice(a["restaurants"]), i)))
            await asyncio.sleep(args.duration / args.orders)
        await asyncio.gather(*tasks)
        print(f"all {args.orders} orders placed in {time.time() - t0:.0f}s; draining...")
        while time.time() < stop_at and stats["delivered"] < stats["created"]:
            await asyncio.sleep(2)
        for t in agents:
            t.cancel()
        double = {o: r for o, r in accepted_by.items() if len(r) > 1}
        lat = [assigned_at[o] - ready_at[o] for o in assigned_at if o in ready_at]
        print(json.dumps(stats, indent=2))
        if lat:
            lat.sort()
            print(f"ready->assigned: p50={statistics.median(lat):.1f}s p95={lat[int(len(lat) * .95) - 1]:.1f}s max={lat[-1]:.1f}s")
        print(f"double assignments: {len(double)}   capacity violations: {len(violations)}")
        # server-side verification (needs an admin; optional)
        key = os.environ.get("ADMIN_BOOTSTRAP_KEY")
        if key:
            reg = await cli.post("/api/auth/register", headers={"X-Admin-Bootstrap": key},
                                 json={"email": f"sim-{uuid.uuid4().hex[:6]}@sim.local", "password": "simulator-pass", "role": "admin"})
            if reg.status_code == 201:
                inv = (await cli.get("/api/admin/invariants", headers=H(reg.json()["token"]))).json()
                print("server invariants:", inv)
                if any(inv.values()):
                    violations.append(f"server invariants non-zero: {inv}")
        ok = not double and not violations
        print("PASS" if ok else "FAIL", violations[:5])
        sys.exit(0 if ok else 1)


if __name__ == "__main__":
    asyncio.run(main())
