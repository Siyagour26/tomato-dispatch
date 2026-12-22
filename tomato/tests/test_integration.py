"""Integration tests against a RUNNING stack (docker compose up -d --build; EVAL_MODE=1).

    BASE_URL=http://localhost:8000 pytest tests/test_integration.py -v
"""
import asyncio
import json
import os
import random
import time
import uuid

import httpx
import pytest

from app.domain import signing

BASE = os.environ.get("BASE_URL", "http://localhost:8000")
SECRET = os.environ.get("WEBHOOK_SECRET", "whsec_aiopen_r2_test")


def far_point():
    """Each test gets its own random location, so riders left over from earlier tests (online for 60 s)
    are never the nearest candidates for this test's orders."""
    return {"lat": round(random.uniform(-40, 60), 4), "lng": round(random.uniform(-120, 120), 4)}


def _up():
    try:
        return httpx.get(BASE + "/health", timeout=2).status_code == 200
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _up(), reason=f"no server at {BASE}")


def H(token):
    return {"Authorization": f"Bearer {token}"}


def run(coro):
    return asyncio.run(coro)


async def actors(cli, riders=1, restaurants=1, customers=1, cap=2, near=None):
    r = await cli.post("/api/eval/actors", json={"riders": riders, "restaurants": restaurants, "customers": customers,
                                                 "near": near or far_point(), "rider_capacity": cap})
    assert r.status_code == 200, r.text
    return r.json()


async def pay(cli, order):
    raw = json.dumps({"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                      "data": {"order_id": order["id"], "amount": order["total"]}}).encode()
    return await cli.post("/api/payments/webhook", content=raw,
                          headers={"X-Signature": signing.sign(SECRET, raw), "Content-Type": "application/json"})


async def new_order(cli, cust, rest, price=250.0, key=None):
    h = H(cust["token"])
    if key:
        h["Idempotency-Key"] = key
    return await cli.post("/api/orders", headers=h, json={"restaurant_id": rest["id"], "items": [{"name": "Thali", "quantity": 1, "price": price}]})


async def ready_order(cli, cust, rest):
    o = (await new_order(cli, cust, rest)).json()
    assert (await pay(cli, o)).status_code == 200
    r = await cli.post(f"/api/orders/{o['id']}/status", headers=H(rest["token"]), json={"status": "READY"})
    assert r.status_code == 200, r.text
    return o["id"]


async def wait_offer(cli, rider, order_id=None, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
        offers = (await cli.get(f"/api/riders/{rider['id']}/offers", headers=H(rider["token"]))).json()["offers"]
        for o in offers:
            if order_id is None or o["order_id"] == order_id:
                return o
        await asyncio.sleep(0.3)
    return None


async def accept(cli, rider, offer_id):
    return await cli.post(f"/api/riders/{rider['id']}/offers/{offer_id}/accept", headers=H(rider["token"]))


def client():
    return httpx.AsyncClient(base_url=BASE, timeout=30)


# ---------------------------------------------------------------- idempotency / state machine
def test_idempotent_create_under_concurrency():
    async def go():
        async with client() as cli:
            a = await actors(cli)
            key = f"k-{uuid.uuid4()}"
            rs = await asyncio.gather(*[new_order(cli, a["customers"][0], a["restaurants"][0], key=key) for _ in range(15)])
            assert {r.status_code for r in rs} == {201}
            assert len({r.json()["id"] for r in rs}) == 1
            diff = await cli.post("/api/orders", headers={**H(a["customers"][0]["token"]), "Idempotency-Key": key},
                                  json={"restaurant_id": a["restaurants"][0]["id"], "items": [{"name": "X", "price": 1}]})
            assert diff.status_code == 422 and diff.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"
    run(go())


def test_illegal_transitions_and_roles():
    async def go():
        async with client() as cli:
            a = await actors(cli)
            cust, rest = a["customers"][0], a["restaurants"][0]
            o = (await new_order(cli, cust, rest)).json()
            st = lambda tok, s: cli.post(f"/api/orders/{o['id']}/status", headers=H(tok), json={"status": s})
            assert (await st(rest["token"], "READY")).status_code == 409           # PLACED -> READY
            assert (await st(rest["token"], "DELIVERED")).status_code == 409
            assert (await st(rest["token"], "ACCEPTED")).json()["error"]["code"] == "PAYMENT_REQUIRED"
            assert (await pay(cli, o)).status_code == 200
            assert (await cli.get(f"/api/orders/{o['id']}", headers=H(cust["token"]))).json()["status"] == "ACCEPTED"
            assert (await st(cust["token"], "READY")).status_code == 403          # wrong role
            assert (await st(rest["token"], "READY")).status_code == 200
            assert (await st(cust["token"], "CANCELLED")).status_code == 403      # customer cannot cancel a READY order
            assert (await st(rest["token"], "CANCELLED")).status_code == 200
            assert (await st(rest["token"], "READY")).status_code == 409          # terminal
    run(go())


def test_error_format_and_auth():
    async def go():
        async with client() as cli:
            r = await cli.post("/api/orders", json={})
            assert r.status_code == 401 and set(r.json()["error"]) == {"code", "message", "details"}
            a = await actors(cli)
            r = await cli.post("/api/orders", headers=H(a["customers"][0]["token"]), json={"items": "nope"})
            assert r.status_code == 422 and r.json()["error"]["code"] == "VALIDATION_ERROR"
            r = await cli.post("/api/orders", headers=H(a["riders"][0]["token"]), json={})
            assert r.status_code == 403
            r = await cli.get("/api/orders/does-not-exist", headers=H(a["customers"][0]["token"]))
            assert r.status_code == 404
    run(go())


# ---------------------------------------------------------------- payments
def test_webhook_forged_stale_duplicate_and_amount():
    async def go():
        async with client() as cli:
            a = await actors(cli)
            o = (await new_order(cli, a["customers"][0], a["restaurants"][0])).json()
            body = lambda eid, amount: json.dumps({"id": eid, "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": amount}}).encode()
            send = lambda raw, sig: cli.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig, "Content-Type": "application/json"})

            raw = body("evt_forged", o["total"])
            assert (await send(raw, signing.sign("not-the-secret", raw))).status_code == 400
            assert (await cli.post("/api/payments/webhook", content=raw)).status_code == 400            # no header
            raw_old = body("evt_old", o["total"])
            assert (await send(raw_old, signing.sign(SECRET, raw_old, t=int(time.time()) - 4000))).status_code == 400
            raw_bad = body("evt_amt", 1.0)
            assert (await send(raw_bad, signing.sign(SECRET, raw_bad))).status_code == 422
            assert (await cli.get(f"/api/orders/{o['id']}", headers=H(a["customers"][0]["token"]))).json()["status"] == "PLACED"

            raw_ok = body("evt_ok", o["total"])
            first = await send(raw_ok, signing.sign(SECRET, raw_ok))
            again = await asyncio.gather(*[send(raw_ok, signing.sign(SECRET, raw_ok)) for _ in range(5)])
            assert first.json()["status"] == "processed"
            assert all(r.status_code == 200 and r.json().get("duplicate") for r in again)
            assert (await cli.get(f"/api/orders/{o['id']}", headers=H(a["customers"][0]["token"]))).json()["status"] == "ACCEPTED"
    run(go())


# ---------------------------------------------------------------- dispatch races (G1)
def test_offer_goes_to_nearest_rider_only():
    async def go():
        async with client() as cli:
            a = await actors(cli, riders=8)
            oid = await ready_order(cli, a["customers"][0], a["restaurants"][0])
            await asyncio.sleep(2.5)
            holders = []
            for r in a["riders"]:
                offers = (await cli.get(f"/api/riders/{r['id']}/offers", headers=H(r["token"]))).json()["offers"]
                holders += [r["id"] for o in offers if o["order_id"] == oid]
            assert len(holders) == 1, "exactly one live offer per order"
    run(go())


def test_concurrent_accepts_one_assignment():
    async def go():
        async with client() as cli:
            a = await actors(cli, riders=3)
            oid = await ready_order(cli, a["customers"][0], a["restaurants"][0])
            await asyncio.sleep(2)
            holder = offer = None
            for r in a["riders"]:
                offer = await wait_offer(cli, r, oid, timeout=0.5)
                if offer:
                    holder = r
                    break
            assert offer, "no offer created"
            others = [r for r in a["riders"] if r is not holder]
            results = await asyncio.gather(*([accept(cli, holder, offer["offer_id"]) for _ in range(30)]
                                             + [accept(cli, o, offer["offer_id"]) for o in others for _ in range(10)]))
            mine = [r.status_code for r in results[:30]]
            theirs = [r.status_code for r in results[30:]]
            assert all(c == 200 for c in mine)             # retries by the owner are idempotent
            assert all(c == 404 for c in theirs)           # nobody else can take it
            order = (await cli.get(f"/api/orders/{oid}", headers=H(a["customers"][0]["token"]))).json()
            assert order["rider_id"] == holder["id"]
    run(go())


def test_rider_never_exceeds_capacity():
    async def go():
        async with client() as cli:
            a = await actors(cli, riders=1, customers=6, cap=2)
            rest, rider = a["restaurants"][0], a["riders"][0]
            oids = await asyncio.gather(*[ready_order(cli, c, rest) for c in a["customers"]])
            await asyncio.sleep(3)
            offers = (await cli.get(f"/api/riders/{rider['id']}/offers", headers=H(rider["token"]))).json()["offers"]
            assert len(offers) <= 2, "pending offers count against capacity"
            res = await asyncio.gather(*[accept(cli, rider, o["offer_id"]) for o in offers for _ in range(5)])
            assert {r.status_code for r in res} <= {200}
            owned = 0
            for oid, cust in zip(oids, a["customers"]):
                o = (await cli.get(f"/api/orders/{oid}", headers=H(cust["token"]))).json()
                owned += o["rider_id"] == rider["id"]
            assert owned <= 2
            info = (await cli.get(f"/api/riders/{rider['id']}", headers=H(rider["token"]))).json()
            assert info["active_orders"] <= 2
    run(go())


def test_declined_offer_moves_to_next_rider():
    async def go():
        async with client() as cli:
            a = await actors(cli, riders=4)
            oid = await ready_order(cli, a["customers"][0], a["restaurants"][0])
            first = None
            for _ in range(20):
                for r in a["riders"]:
                    o = await wait_offer(cli, r, oid, timeout=0.2)
                    if o:
                        first = (r, o)
                        break
                if first:
                    break
            assert first
            r1, o1 = first
            d = await cli.post(f"/api/riders/{r1['id']}/offers/{o1['offer_id']}/decline", headers=H(r1["token"]))
            assert d.status_code == 200
            await asyncio.sleep(2)
            second = None
            for r in a["riders"]:
                o = await wait_offer(cli, r, oid, timeout=0.2)
                if o:
                    second = r
            assert second and second["id"] != r1["id"]
    run(go())


@pytest.mark.skipif(not os.environ.get("RUN_SLOW"), reason="set RUN_SLOW=1 (waits ~32 s)")
def test_late_accept_is_rejected_and_order_reoffered():
    async def go():
        async with client() as cli:
            a = await actors(cli, riders=2)
            oid = await ready_order(cli, a["customers"][0], a["restaurants"][0])
            first = None
            for r in a["riders"]:
                o = await wait_offer(cli, r, oid, timeout=3)
                if o:
                    first = (r, o)
                    break
            assert first
            await asyncio.sleep(32)
            r1, o1 = first
            late = await accept(cli, r1, o1["offer_id"])
            assert late.status_code == 409 and late.json()["error"]["code"] == "OFFER_EXPIRED"
            order = (await cli.get(f"/api/orders/{oid}", headers=H(a["customers"][0]["token"]))).json()
            assert order["rider_id"] is None or order["rider_id"] != r1["id"]
    run(go())


# ---------------------------------------------------------------- tracking + support
def test_sse_stream_delivers_location_and_eta():
    async def go():
        async with client() as cli:
            a = await actors(cli, riders=1)
            cust, rest, rider = a["customers"][0], a["restaurants"][0], a["riders"][0]
            oid = await ready_order(cli, cust, rest)
            offer = await wait_offer(cli, rider, oid)
            assert (await accept(cli, rider, offer["offer_id"])).status_code == 200
            seen = set()

            async def listen():
                async with cli.stream("GET", f"/api/orders/{oid}/track", headers=H(cust["token"])) as resp:
                    assert resp.status_code == 200
                    async for line in resp.aiter_lines():
                        if line.startswith("event:"):
                            seen.add(line.split(":", 1)[1].strip())
                        if {"snapshot", "rider_location", "eta"} <= seen:
                            return

            task = asyncio.create_task(listen())
            await asyncio.sleep(1)
            for i in range(5):
                await cli.post(f"/api/riders/{rider['id']}/location", headers=H(rider["token"]),
                               json={"lat": rider["lat"] + 0.001 * i, "lng": rider["lng"]})
                await asyncio.sleep(0.3)
            await asyncio.wait_for(task, 10)
            assert {"snapshot", "rider_location", "eta"} <= seen
    run(go())


def test_support_is_grounded():
    async def go():
        async with client() as cli:
            a = await actors(cli)
            cust, rest = a["customers"][0], a["restaurants"][0]
            o = (await new_order(cli, cust, rest)).json()
            r = await cli.post("/api/support/ask", headers=H(cust["token"]), json={"question": "where is my order?", "order_id": o["id"]})
            assert r.status_code == 200 and r.json()["status"] == "PLACED" and "PLACED" in r.json()["answer"]
            ghost = await cli.post("/api/support/ask", headers=H(cust["token"]),
                                   json={"question": "where is my order?", "order_id": str(uuid.uuid4())})
            assert ghost.json()["found"] is False and ghost.json()["status"] is None
            other = await actors(cli)
            stolen = await cli.post("/api/support/ask", headers=H(other["customers"][0]["token"]),
                                    json={"question": "where is my order?", "order_id": o["id"]})
            assert stolen.json()["found"] is False   # cannot read someone else's order
    run(go())


def test_offline_detection_endpoint_shape():
    async def go():
        async with client() as cli:
            a = await actors(cli, riders=1)
            r = a["riders"][0]
            info = (await cli.get(f"/api/riders/{r['id']}", headers=H(r["token"]))).json()
            assert info["status"] == "ONLINE"
            p = await cli.post(f"/api/riders/{r['id']}/location", headers=H(r["token"]), json={"lat": 100, "lng": 0})
            assert p.status_code == 422
    run(go())