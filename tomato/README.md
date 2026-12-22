# Tomato dispatch backend

Python 3.12 · FastAPI · PostgreSQL (asyncpg) · Redis (GEO, Streams, pub/sub). One image, two processes
(`api` and `worker`), or one process with `EMBED_WORKER=1`. Interactive docs at **`/docs`**.

## Run it

```bash
docker compose up --build            # api on :8000, worker, postgres, redis
open http://localhost:8000/docs

pip install -r requirements.txt
pytest tests/test_unit.py            # pure logic, no services needed
pytest tests/test_integration.py -v  # races, idempotency, webhooks, SSE (needs the stack above)
RUN_SLOW=1 pytest tests/test_integration.py -k late_accept   # 32 s late-accept test

# load simulation: 100 moving riders, 300 orders over 2 minutes, then invariant checks
ADMIN_BOOTSTRAP_KEY=dev-admin-key python scripts/simulate.py --riders 100 --orders 300 --duration 120
```

Without Docker: start Postgres + Redis, copy `.env.example`, then `uvicorn app.main:app` and `python -m app.worker`.

## Architecture

```
 customer/restaurant/rider ──HTTP──▶ FastAPI (api) ──▶ Postgres  (orders, offers, events, idempotency, payments)
                                        │   │
                                        │   └─ XADD dispatch:orders ─▶ Redis Stream ─▶ worker (consumer group)
 rider ping every 5 s ──▶ GEOADD + ZADD (Redis only)                      │  matcher, offers, expiry sweeper,
                                        │                                  │  offline sweeper, reconciler
 customer ◀── SSE ◀── Redis pub/sub ◀───┴──────────────────────────────────┘
```

| Module | Responsibility |
|---|---|
| `app/routers/*` | HTTP contract, validation, auth |
| `app/domain/*` | pure logic: state machine, ETA, delay classifier, webhook signing (unit tested) |
| `app/services/dispatch.py` | matcher, offer creation, accept/decline, expiry, reconciler |
| `app/services/locations.py` | ping ingest, presence, GEO search, offline sweep |
| `app/services/payments.py` | webhook verify, dedupe, apply |
| `app/services/support.py` | AI support tools, LLM loop, rules fallback |
| `app/worker.py` | queue consumer and periodic jobs |

Dispatch never runs inside an HTTP request: `READY` commits to Postgres, then `XADD`s a message; the worker does the rest.

## API summary

All errors: `{"error": {"code", "message", "details"}}`. Roles: `customer`, `restaurant`, `rider`, `admin` (JWT, `Authorization: Bearer`).

| Endpoint | Notes |
|---|---|
| `POST /api/auth/register`, `/login` | Admin registration needs header `X-Admin-Bootstrap: $ADMIN_BOOTSTRAP_KEY` |
| `POST /api/orders` | customer; optional `Idempotency-Key`; body `{restaurant_id, items:[{name, quantity, price}], delivery:{lat,lng}}` (delivery defaults to the customer's saved location; `total` accepted if items carry no prices) |
| `GET /api/orders/{id}` | participants and admin; includes `rider_location`, `eta_seconds` |
| `POST /api/orders/{id}/status` | `{"status": "READY"}` etc. |
| `POST /api/riders/{id}/location` | `{lat, lng, speed?}` |
| `GET /api/riders/{id}/offers` | `{"offers": [{offer_id, order_id, expires_at, ...}]}` |
| `POST /api/riders/{id}/offers/{offerId}/accept` (`/decline`) | |
| `GET /api/orders/{id}/track` | SSE, see below |
| `POST /api/payments/webhook` | signed, see below |
| `POST /api/payments/mock/pay` | mock provider: sends a signed webhook to ourselves |
| `POST /api/support/ask` | `{question, order_id?}` |
| `GET /api/admin/delays`, `/api/admin/invariants` | ops delay classification; safety counters (must be 0) |
| `POST /api/eval/actors` | only when `EVAL_MODE=1` |

### Order state machine

`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus `CANCELLED`.
Restaurant/admin move ACCEPTED→READY, rider (assigned)/admin move READY→PICKED_UP→DELIVERED.
Cancel: customer from PLACED/ACCEPTED, restaurant from PLACED/ACCEPTED/READY, admin until DELIVERED.
Illegal moves → `409 ILLEGAL_TRANSITION`; wrong role → `403 FORBIDDEN_TRANSITION`. Each transition locks the order row (`FOR UPDATE`)
and updates conditionally on the expected status.

**Payment decision:** the order moves PLACED→ACCEPTED *automatically when `payment.succeeded` is processed*.
A restaurant trying to accept an unpaid order gets `409 PAYMENT_REQUIRED`; accepting an already-paid (auto-accepted) order is a no-op `200`.

### Idempotent creation

`INSERT INTO idempotency_keys ... ON CONFLICT DO NOTHING` in the same transaction as the order insert. A concurrent duplicate blocks on the
unique row until the first commit, then replays the stored response (`Idempotent-Replayed: true`). Same key + different body → `422 IDEMPOTENCY_KEY_REUSED`.

### Payment webhook

`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, secret `WEBHOOK_SECRET` (set to `whsec_aiopen_r2_test`).
Constant-time compare over the raw bytes. Forged/missing/malformed → `400`. Timestamp older than 5 min (replay) → `400 SIGNATURE_STALE`.
Same event `id` again → `200 {"duplicate": true}` with no side effects (unique `payment_events.id`). Amount must equal the order total (`422` otherwise).

### Realtime tracking (SSE)

`GET /api/orders/{id}/track` with `Authorization: Bearer <jwt>` or `?token=<jwt>`. Resume with `Last-Event-ID` (last 100 events replayed).

```
id: 7
event: rider_location
data: {"order_id":"…","rider_id":"…","lat":22.7201,"lng":75.8590,"speed_mps":5.4,"ts":1766300000.1}

id: 8
event: eta
data: {"order_id":"…","eta_seconds":412}
```
Events: `snapshot` (on connect), `status`, `rider_assigned`, `rider_location`, `eta`. A `: heartbeat` comment goes out every 15 s.
ETA = (rider→restaurant, or remaining prep if longer) + handover + restaurant→customer; after pickup rider→customer. Distances are haversine ×1.3,
speed is an EMA of recent pings clamped to 15–60 km/h (default 20).

## Walkthrough answers

**How is double assignment prevented?** Three independent layers, all in Postgres, so a buggy or duplicated worker cannot break them:
1. `SELECT … FROM riders WHERE id=$1 FOR UPDATE` serialises every capacity decision for a rider (offer creation and accept). Load = active orders + pending offers must be `< capacity`.
2. Partial unique index `offers(order_id) WHERE status IN ('PENDING','ACCEPTED')`: the database refuses a second live offer for an order.
3. Accept re-checks inside the lock and assigns with `UPDATE orders SET rider_id=… WHERE rider_id IS NULL AND status='READY'`.
Lock order is always rider → order → offer, so these paths cannot deadlock. Dispatch itself is idempotent, and `GET /api/admin/invariants` verifies the guarantees live.

**What if a rider accepts after the timeout?** Offers carry `expires_at` (30 s). Accept runs under the offer-row lock and compares against the database clock.
If the offer is no longer live it is marked `EXPIRED` in that same transaction, the order is re-queued immediately, and the rider gets `409 OFFER_EXPIRED`.
The expiry sweeper does `UPDATE … WHERE status='PENDING' AND expires_at<=now()`; whichever of accept and sweeper reaches the row first wins and the other becomes a no-op.

**How do location writes scale?** A ping is one pipelined Redis round trip (`GEOADD` + `ZADD seen` + `HSET`) and never touches Postgres; the only
DB write is on the offline→online edge. 100 riders is ~20 writes/s, 5k riders ~1k/s, still trivial for Redis. Offline detection is one atomic Lua sweep every 5 s over `riders:seen`.
Past a single node: shard the GEO key per city/geohash cell and batch history to Postgres asynchronously.

## Other design notes

- **Worker failure:** the Redis message is only a trigger. Postgres is the source of truth, and a reconciler re-enqueues READY unassigned orders every 2 s, so lost messages or crashes self-heal.
- **Radius & retries:** 5 → 8 → 12 → 20 km as attempts grow, with backoff; escalation event after 10 attempts. A rider who was offered an order is skipped for 90 s.
- **Offline riders** (silent 60 s) leave GEO, are never offered orders, and their pending offers expire and move on.
- **AI support:** `ANTHROPIC_API_KEY` enables a Claude tool-calling loop (`get_order`, `get_order_timeline`, `get_delay_analysis`, `list_my_orders`), scoped to the caller's orders. The system prompt forbids answering without tool data, output without any tool call is discarded, and the real status is appended if the model omits it. Without a key (or on error) a deterministic answer is built from the same tools. Unknown or foreign order ids give `found: false`, never a guessed status.
  The delay label (`PAYMENT_DELAY`, `RESTAURANT_PREP_SLOW`, `NO_RIDER_AVAILABLE`, `OFFER_REJECTIONS`, `RIDER_FAR_OR_SLOW`, `UNKNOWN`) is computed from timestamps (`app/domain/delay.py`); the LLM never chooses it.
- **Bonus implemented:** rate limiting (Redis fixed window, 1500/min per user, 300/min per anonymous IP, `429` + `Retry-After`); 2-order batching (riders already carrying an order whose pickup is within 700 m and drop within 2.5 km are preferred, capacity still enforced). Surge-aware assignment is *not* implemented.
- **Schema:** applied idempotently at startup (`app/schema.sql`) under an advisory lock; there is no Alembic setup.

## Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL`, `REDIS_URL` | local | |
| `JWT_SECRET` | dev value | **change in production** |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | |
| `EVAL_MODE` | off | enables `/api/eval/actors` |
| `EMBED_WORKER` | off | run the worker inside the API process (single deployable) |
| `ADMIN_BOOTSTRAP_KEY` | empty | enables admin registration |
| `ANTHROPIC_API_KEY`, `SUPPORT_MODEL` | empty, `claude-sonnet-5-5` | AI support |
| `OFFER_TTL_SECONDS` | 30 | |

## Deploying

Any host that runs the Docker image with Postgres + Redis works; set `EMBED_WORKER=1` for one process. `render.yaml` is a starting blueprint.
