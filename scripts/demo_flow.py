#!/usr/bin/env python3
"""Walks through EVERY API in a sensible order with dummy data and prints what happened.

    docker compose exec -e ADMIN_BOOTSTRAP_KEY=dev-admin-key api python scripts/demo_flow.py

Each step prints the HTTP status and a short body. Lines marked EXPECT show what a healthy system returns.
"""
import asyncio
import json
import os
import sys
import time
import uuid

import httpx

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from app.domain import signing  # noqa: E402

BASE = os.environ.get("BASE_URL", "http://localhost:8000")
SECRET = os.environ.get("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
ADMIN_KEY = os.environ.get("ADMIN_BOOTSTRAP_KEY", "dev-admin-key")
INDORE = {"lat": 22.7196, "lng": 75.8577}
n = 0


def H(token):
    return {"Authorization": f"Bearer {token}"}


def step(title, expect=""):
    global n
    n += 1
    print(f"\n=== {n}. {title}" + (f"\n    EXPECT: {expect}" if expect else ""))


def show(r, keys=None):
    try:
        body = r.json()
    except Exception:
        body = r.text
    if keys and isinstance(body, dict) and "error" not in body:
        body = {k: body.get(k) for k in keys}
    print(f"    HTTP {r.status_code}  {json.dumps(body, default=str)[:320]}")
    return body


async def find_offer(cli, riders, order_id, timeout=20, skip=()):
    end = time.time() + timeout
    while time.time() < end:
        for r in riders:
            if r["id"] in skip:
                continue
            offers = (await cli.get(f"/api/riders/{r['id']}/offers", headers=H(r["token"]))).json()["offers"]
            for o in offers:
                if o["order_id"] == order_id:
                    return r, o
        await asyncio.sleep(0.5)
    return None, None


async def sse_listen(token, order_id, events, ready):
    async with httpx.AsyncClient(base_url=BASE, timeout=None) as c:
        async with c.stream("GET", f"/api/orders/{order_id}/track", headers=H(token)) as r:
            ready.set()
            async for line in r.aiter_lines():
                if line.startswith("event:"):
                    events.append(line.split(":", 1)[1].strip())


def signed_webhook(order_id, amount, event_id=None, t=None, secret=SECRET):
    raw = json.dumps({"id": event_id or f"evt_{uuid.uuid4().hex[:12]}", "type": "payment.succeeded",
                      "data": {"order_id": order_id, "amount": amount}}).encode()
    return raw, {"X-Signature": signing.sign(secret, raw, t), "Content-Type": "application/json"}


async def main():
    async with httpx.AsyncClient(base_url=BASE, timeout=30) as cli:
        step("Health check", "200 {status: ok}")
        show(await cli.get("/health"))

        # ------------------------------------------------------------ auth
        tag = uuid.uuid4().hex[:6]
        step("Register a customer (with a saved home location)", "201 with id, role=customer, token")
        r = await cli.post("/api/auth/register", json={
            "email": f"asha.{tag}@example.com", "password": "Passw0rd!23", "role": "customer",
            "name": "Asha Verma", "lat": 22.7300, "lng": 75.8700})
        cust = show(r, ["id", "role"]); cust = r.json()

        step("Login with the same credentials", "200 with a token")
        r = await cli.post("/api/auth/login", json={"email": f"asha.{tag}@example.com", "password": "Passw0rd!23"})
        show(r, ["id", "role"]); cust["token"] = r.json()["token"]

        step("Login with a wrong password", "401 INVALID_CREDENTIALS")
        show(await cli.post("/api/auth/login", json={"email": f"asha.{tag}@example.com", "password": "wrong-pass"}))

        step("Register an admin (needs the bootstrap header)", "201 role=admin")
        r = await cli.post("/api/auth/register", headers={"X-Admin-Bootstrap": ADMIN_KEY}, json={
            "email": f"ops.{tag}@example.com", "password": "Passw0rd!23", "role": "admin", "name": "Ops Admin"})
        show(r, ["id", "role"])
        admin = r.json() if r.status_code == 201 else None

        step("Register an admin WITHOUT the header", "403 FORBIDDEN")
        show(await cli.post("/api/auth/register", json={
            "email": f"x.{tag}@example.com", "password": "Passw0rd!23", "role": "admin"}))

        # ------------------------------------------------------------ actors
        step("Create 3 riders + 1 restaurant + 1 other customer near Indore (test hook)", "200 with ids and tokens")
        r = await cli.post("/api/eval/actors", json={"riders": 3, "restaurants": 1, "customers": 1,
                                                     "near": INDORE, "rider_capacity": 2})
        a = r.json()
        print(f"    HTTP {r.status_code}  riders={len(a['riders'])} restaurants={len(a['restaurants'])} customers={len(a['customers'])}")
        rest, riders, other = a["restaurants"][0], a["riders"], a["customers"][0]

        step("Every rider sends a location ping", "200 {ok: true, online: true} x3")
        for rd in riders:
            r = await cli.post(f"/api/riders/{rd['id']}/location", headers=H(rd["token"]),
                               json={"lat": rd["lat"], "lng": rd["lng"]})
            show(r, ["ok", "online"])

        step("Rider state", "200 status=ONLINE, capacity=2, active_orders=0")
        show(await cli.get(f"/api/riders/{riders[0]['id']}", headers=H(riders[0]["token"])))

        # ------------------------------------------------------------ orders
        step("Invalid order body", "422 VALIDATION_ERROR")
        show(await cli.post("/api/orders", headers=H(cust["token"]), json={"items": "pizza"}))

        step("Rider tries to place an order", "403 FORBIDDEN")
        show(await cli.post("/api/orders", headers=H(riders[0]["token"]), json={"restaurant_id": rest["id"]}))

        body_a = {"restaurant_id": rest["id"], "items": [
            {"name": "Paneer Butter Masala", "quantity": 2, "price": 180},
            {"name": "Butter Naan", "quantity": 1, "price": 40}]}
        key = f"demo-{uuid.uuid4().hex[:8]}"
        step("Place order A (total should be 400.0)", "201 status=PLACED payment_status=PENDING")
        r = await cli.post("/api/orders", headers={**H(cust["token"]), "Idempotency-Key": key}, json=body_a)
        order = show(r, ["id", "status", "total", "payment_status"]); oid = r.json()["id"]; total = r.json()["total"]

        step("Repeat the SAME request with the SAME Idempotency-Key", "201, same order id, header Idempotent-Replayed: true")
        r = await cli.post("/api/orders", headers={**H(cust["token"]), "Idempotency-Key": key}, json=body_a)
        show(r, ["id"]); print("    replayed header:", r.headers.get("Idempotent-Replayed"), "| same id:", r.json()["id"] == oid)

        step("Same key, DIFFERENT body", "422 IDEMPOTENCY_KEY_REUSED")
        show(await cli.post("/api/orders", headers={**H(cust["token"]), "Idempotency-Key": key},
                            json={"restaurant_id": rest["id"], "items": [{"name": "Tea", "price": 10}]}))

        step("Get order A", "200 status=PLACED")
        show(await cli.get(f"/api/orders/{oid}", headers=H(cust["token"])), ["id", "status", "total", "eta_seconds"])

        step("List my orders", "200 with 1 order")
        r = await cli.get("/api/orders", headers=H(cust["token"])); print(f"    HTTP {r.status_code}  orders={len(r.json()['orders'])}")

        step("Another customer reads order A", "403 FORBIDDEN")
        show(await cli.get(f"/api/orders/{oid}", headers=H(other["token"])))

        # ------------------------------------------------------------ state machine
        step("Restaurant jumps PLACED -> READY", "409 ILLEGAL_TRANSITION")
        show(await cli.post(f"/api/orders/{oid}/status", headers=H(rest["token"]), json={"status": "READY"}))

        step("Restaurant accepts before payment", "409 PAYMENT_REQUIRED")
        show(await cli.post(f"/api/orders/{oid}/status", headers=H(rest["token"]), json={"status": "ACCEPTED"}))

        # ------------------------------------------------------------ payments
        step("Forged webhook (wrong secret)", "400 SIGNATURE_INVALID")
        raw, hdr = signed_webhook(oid, total, secret="not-the-real-secret")
        show(await cli.post("/api/payments/webhook", content=raw, headers=hdr))

        step("Webhook with no signature header", "400 SIGNATURE_MISSING")
        show(await cli.post("/api/payments/webhook", content=raw))

        step("Replay attack: valid signature but timestamp 1 hour old", "400 SIGNATURE_STALE")
        raw, hdr = signed_webhook(oid, total, t=int(time.time()) - 3600)
        show(await cli.post("/api/payments/webhook", content=raw, headers=hdr))

        step("Correctly signed webhook with the WRONG amount (1.0)", "422 AMOUNT_MISMATCH, order stays PLACED")
        raw, hdr = signed_webhook(oid, 1.0)
        show(await cli.post("/api/payments/webhook", content=raw, headers=hdr))

        step("Correctly signed webhook with the right amount", "200 status=processed, order_status=ACCEPTED")
        eid = f"evt_{uuid.uuid4().hex[:12]}"
        raw, hdr = signed_webhook(oid, total, event_id=eid)
        show(await cli.post("/api/payments/webhook", content=raw, headers=hdr))

        step("Send that exact event again", "200 duplicate=true, nothing processed twice")
        raw, hdr = signed_webhook(oid, total, event_id=eid)
        show(await cli.post("/api/payments/webhook", content=raw, headers=hdr))

        step("Order A is now ACCEPTED automatically", "status=ACCEPTED payment_status=PAID")
        show(await cli.get(f"/api/orders/{oid}", headers=H(cust["token"])), ["id", "status", "payment_status"])

        step("Customer asks support: where is my order?", "answer mentions ACCEPTED; mode=rules (or llm if a key is set)")
        r = await cli.post("/api/support/ask", headers=H(cust["token"]),
                           json={"question": "Where is my order?", "order_id": oid})
        show(r, ["status", "answer", "mode", "tools_used"])

        # ------------------------------------------------------------ order B: cancellation + mock provider
        step("Place order B with an explicit delivery location", "201 PLACED")
        r = await cli.post("/api/orders", headers=H(cust["token"]), json={
            "restaurant_id": rest["id"], "items": [{"name": "Masala Dosa", "quantity": 1, "price": 120}],
            "delivery": {"lat": 22.7400, "lng": 75.8800}})
        show(r, ["id", "status", "total"]); oid_b = r.json()["id"]

        step("Customer cancels order B", "200 status=CANCELLED")
        show(await cli.post(f"/api/orders/{oid_b}/status", headers=H(cust["token"]),
                            json={"status": "CANCELLED", "reason": "changed my mind"}), ["id", "status", "cancel_reason"])

        step("Restaurant tries to revive the cancelled order", "409 ILLEGAL_TRANSITION")
        show(await cli.post(f"/api/orders/{oid_b}/status", headers=H(rest["token"]), json={"status": "READY"}))

        step("Order C paid through the MOCK provider endpoint", "202 payment_scheduled, then ACCEPTED after ~1 s")
        r = await cli.post("/api/orders", headers=H(cust["token"]), json={
            "restaurant_id": rest["id"], "items": [{"name": "Lassi", "quantity": 2, "price": 60}]})
        oid_c = r.json()["id"]
        show(await cli.post("/api/payments/mock/pay", headers=H(cust["token"]), json={"order_id": oid_c}))
        await asyncio.sleep(2.5)
        show(await cli.get(f"/api/orders/{oid_c}", headers=H(cust["token"])), ["id", "status", "payment_status"])

        # ------------------------------------------------------------ dispatch
        step("Open the live tracking stream for order A (SSE)", "stream opens; first event is 'snapshot'")
        events, ready = [], asyncio.Event()
        listener = asyncio.create_task(sse_listen(cust["token"], oid, events, ready))
        await asyncio.wait_for(ready.wait(), 10)
        print("    stream connected")

        step("Restaurant marks order A READY (this triggers dispatch)", "200 status=READY")
        show(await cli.post(f"/api/orders/{oid}/status", headers=H(rest["token"]), json={"status": "READY"}), ["id", "status"])

        step("Wait for the nearest rider's offer", "an offer appears within a few seconds")
        first, offer = await find_offer(cli, riders, oid)
        if not offer:
            print("    NO OFFER FOUND: check `docker compose logs worker`")
            listener.cancel(); return
        print(f"    rider {first['id'][:8]} got offer {offer['offer_id'][:8]}, expires {offer['expires_at']}")

        step("A rider who does NOT hold the offer tries to accept it", "404 OFFER_NOT_FOUND")
        wrong = next(r for r in riders if r["id"] != first["id"])
        show(await cli.post(f"/api/riders/{wrong['id']}/offers/{offer['offer_id']}/accept", headers=H(wrong["token"])))

        step("Offer holder DECLINES", "200 status=DECLINED; order moves to the next rider")
        show(await cli.post(f"/api/riders/{first['id']}/offers/{offer['offer_id']}/decline", headers=H(first["token"])))

        step("Next rider receives the offer", "a different rider gets an offer")
        second, offer2 = await find_offer(cli, riders, oid, skip=(first["id"],))
        if not offer2:
            print("    NO SECOND OFFER: check `docker compose logs worker`")
            listener.cancel(); return
        print(f"    rider {second['id'][:8]} got offer {offer2['offer_id'][:8]}")

        step("Second rider ACCEPTS", "200 status=ACCEPTED")
        show(await cli.post(f"/api/riders/{second['id']}/offers/{offer2['offer_id']}/accept", headers=H(second["token"])))

        step("Accept again (a retry)", "200 already_accepted=true, no second assignment")
        show(await cli.post(f"/api/riders/{second['id']}/offers/{offer2['offer_id']}/accept", headers=H(second["token"])))

        step("Order A now has a rider and an ETA", "rider_id set, eta_seconds a number")
        show(await cli.get(f"/api/orders/{oid}", headers=H(cust["token"])), ["status", "rider_id", "eta_seconds", "rider_location"])

        step("Rider drives toward the customer: 4 pings, one per second", "200 each; ETA events appear in the stream")
        for i in range(4):
            lat = second["lat"] + (22.7300 - second["lat"]) * (i + 1) / 4
            lng = second["lng"] + (75.8700 - second["lng"]) * (i + 1) / 4
            r = await cli.post(f"/api/riders/{second['id']}/location", headers=H(second["token"]), json={"lat": lat, "lng": lng})
            eta = (await cli.get(f"/api/orders/{oid}", headers=H(cust["token"]))).json()["eta_seconds"]
            print(f"    ping {i + 1}: HTTP {r.status_code}, ETA now {eta}s")
            await asyncio.sleep(1)

        # ------------------------------------------------------------ pickup, delivery
        step("Customer tries to mark PICKED_UP", "403 FORBIDDEN_TRANSITION")
        show(await cli.post(f"/api/orders/{oid}/status", headers=H(cust["token"]), json={"status": "PICKED_UP"}))

        step("Rider marks PICKED_UP", "200 status=PICKED_UP")
        show(await cli.post(f"/api/orders/{oid}/status", headers=H(second["token"]), json={"status": "PICKED_UP"}), ["status"])

        step("Rider marks DELIVERED", "200 status=DELIVERED, eta_seconds=0")
        show(await cli.post(f"/api/orders/{oid}/status", headers=H(second["token"]), json={"status": "DELIVERED"}), ["status", "eta_seconds"])

        await asyncio.sleep(1)
        listener.cancel()
        step("Events the customer's live stream received", "snapshot, status, rider_assigned, rider_location, eta ...")
        print("    ", events)

        step("Rider state after delivery", "active_orders=0 (capacity freed)")
        show(await cli.get(f"/api/riders/{second['id']}", headers=H(second["token"])), ["status", "active_orders"])

        # ------------------------------------------------------------ support
        step("Support: why is it late?", "rules-based answer from real timestamps; reason is computed")
        r = await cli.post("/api/support/ask", headers=H(cust["token"]), json={"question": "Why is my order late?", "order_id": oid})
        show(r, ["status", "answer", "delay"])

        step("Support: an order that does not exist", "found=false, status=null (never invents one)")
        r = await cli.post("/api/support/ask", headers=H(cust["token"]),
                           json={"question": "where is my order?", "order_id": str(uuid.uuid4())})
        show(r, ["found", "status", "answer"])

        step("Support: someone else's order", "found=false")
        r = await cli.post("/api/support/ask", headers=H(other["token"]), json={"question": "where is my order?", "order_id": oid})
        show(r, ["found", "status"])

        step("Support with no order id (picks my latest order)", "answer about the most recent order")
        r = await cli.post("/api/support/ask", headers=H(cust["token"]), json={"question": "where is my order?"})
        show(r, ["order_id", "status", "answer"])

        # ------------------------------------------------------------ admin
        if admin:
            step("Admin: delay report for ops", "200 with late_orders and by_reason counts")
            show(await cli.get("/api/admin/delays", headers=H(admin["token"])), ["late_orders", "by_reason"])
            step("Admin: safety invariants", "all four counters are 0")
            show(await cli.get("/api/admin/invariants", headers=H(admin["token"])))
            step("Customer tries the admin endpoint", "403 FORBIDDEN")
            show(await cli.get("/api/admin/invariants", headers=H(cust["token"])))

        step("Rate limiting is on", "429 only if you exceed ~300 anonymous or ~1500 authenticated requests per minute")
        print("    (not triggered in this demo)")

    print("\nDemo finished.")


if __name__ == "__main__":
    asyncio.run(main())