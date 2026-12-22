"""AI support. Answers come only from tool results (real order data); statuses are never invented.

Mode 'llm': Claude tool-calling loop over read-only, caller-scoped tools.
Mode 'rules': deterministic answer built from the very same tool functions (used when no API key / LLM error).
"""
import json
import logging
import re
from datetime import datetime, timezone

import httpx

from .. import infra
from ..config import settings
from ..domain import delay as delaylib
from ..security import User
from . import orders as orders_svc

log = logging.getLogger("tomato.support")
UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

SYSTEM = """You are Tomato's customer support assistant for a food delivery service.
Rules:
- Answer ONLY from tool results. Always call get_order first. For lateness questions also call get_delay_analysis.
- Never guess or invent a status, time, rider or reason. If a tool says the order is not found, say you cannot find it.
- State the exact current status code from the tool (e.g. PICKED_UP) in your answer, then explain it in plain words.
- Mention the ETA only if eta_seconds is not null, rounded to whole minutes.
- Be brief (2-4 sentences) and friendly. Do not mention tools or JSON."""

TOOLS = [
    {"name": "get_order", "description": "Current status, payment status, ETA and rider info of one order.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_order_timeline", "description": "Chronological events of an order.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_delay_analysis", "description": "Computed reason why an order is late (rule-based, authoritative).",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "list_my_orders", "description": "The caller's most recent orders (id, status).",
     "input_schema": {"type": "object", "properties": {}}},
]


# ---------------------------------------------------------------- tools (all scoped to the caller)
async def _load(user: User, order_id: str):
    row = await infra.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    if not row:
        return None
    try:
        orders_svc.authorize(row, user)
    except Exception:
        return None  # not found and not permitted look the same
    return row


async def tool_get_order(user: User, order_id: str) -> dict:
    row = await _load(user, order_id)
    if not row:
        return {"found": False, "message": "No order with that id is visible to this user"}
    d = await orders_svc.full(row)
    return {"found": True, "order_id": d["id"], "status": d["status"], "payment_status": d["payment_status"],
            "total": d["total"], "rider_assigned": d["rider_id"] is not None, "eta_seconds": d["eta_seconds"],
            "rider_location": d["rider_location"], "created_at": d["created_at"], "promised_at": d["promised_at"],
            "delivered_at": d["delivered_at"], "cancel_reason": d["cancel_reason"]}


async def tool_get_order_timeline(user: User, order_id: str) -> dict:
    if not await _load(user, order_id):
        return {"found": False}
    rows = await infra.pool.fetch("SELECT type, data, created_at FROM order_events WHERE order_id=$1 ORDER BY id", order_id)
    return {"found": True, "events": [{"type": r["type"], "at": r["created_at"].isoformat()} for r in rows]}


async def tool_get_delay_analysis(user: User, order_id: str) -> dict:
    row = await _load(user, order_id)
    if not row:
        return {"found": False}
    return {"found": True, **await analyse_row(row)}


async def tool_list_my_orders(user: User) -> dict:
    if user.role == "customer":
        rows = await infra.pool.fetch("SELECT id,status,created_at FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 5", user.id)
    elif user.role == "admin":
        rows = await infra.pool.fetch("SELECT id,status,created_at FROM orders ORDER BY created_at DESC LIMIT 5")
    else:
        rows = []
    return {"orders": [{"order_id": r["id"], "status": r["status"], "created_at": r["created_at"].isoformat()} for r in rows]}


async def analyse_row(row) -> dict:
    st = await infra.pool.fetch("SELECT status, count(*) n FROM offers WHERE order_id=$1 GROUP BY status", row["id"])
    counts = {r["status"].lower(): r["n"] for r in st}
    return delaylib.classify(dict(row), datetime.now(timezone.utc),
                             {"expired": counts.get("expired", 0), "declined": counts.get("declined", 0)})


async def run_tool(user: User, name: str, args: dict) -> dict:
    if name == "list_my_orders":
        return await tool_list_my_orders(user)
    fn = {"get_order": tool_get_order, "get_order_timeline": tool_get_order_timeline,
          "get_delay_analysis": tool_get_delay_analysis}.get(name)
    if not fn:
        return {"error": f"unknown tool {name}"}
    return await fn(user, str(args.get("order_id", "")))


# ---------------------------------------------------------------- deterministic answers
STATUS_TEXT = {
    "PLACED": "has been placed and is waiting for payment confirmation",
    "ACCEPTED": "was accepted by the restaurant and is being prepared",
    "READY": "is ready at the restaurant and waiting for the rider to collect it",
    "PICKED_UP": "has been picked up and is on its way to you",
    "DELIVERED": "has been delivered",
    "CANCELLED": "was cancelled",
}


def _mins(s):
    return max(1, round(s / 60))


def _rules_answer(question: str, order: dict, delay: dict | None) -> str:
    st = order["status"]
    base = f"Your order is {st}: it {STATUS_TEXT[st]}."
    if st == "READY" and not order["rider_assigned"]:
        base = f"Your order is {st}: the food is ready and we are looking for a rider."
    if order["eta_seconds"] and st not in ("DELIVERED", "CANCELLED"):
        base += f" Estimated arrival is in about {_mins(order['eta_seconds'])} min."
    if wants_delay(question) and delay:
        if delay["late"]:
            base += f" It is running about {round(delay['minutes_late'])} min late. Reason: {delay['explanation']}"
        elif st not in ("DELIVERED", "CANCELLED"):
            base += " It is currently within the promised time."
    return base


def wants_delay(q: str) -> bool:
    return bool(re.search(r"\b(late|delay|delayed|slow|why|long|taking|stuck)\b", q.lower()))


# ---------------------------------------------------------------- orchestration
async def _resolve_order_id(user: User, question: str, order_id: str | None) -> str | None:
    if order_id:
        return order_id
    m = UUID_RE.search(question)
    if m:
        return m.group(0)
    orders = (await tool_list_my_orders(user))["orders"]
    return orders[0]["order_id"] if orders else None


async def _llm(user: User, question: str, order_id: str | None, tools_used: list) -> str:
    hint = f"\n(Order id in context: {order_id})" if order_id else "\n(The customer did not name an order; use list_my_orders if needed.)"
    messages = [{"role": "user", "content": question + hint}]
    headers = {"x-api-key": settings.anthropic_api_key, "anthropic-version": "2023-06-01", "content-type": "application/json"}
    async with httpx.AsyncClient(timeout=25) as cli:
        for _ in range(6):
            resp = await cli.post("https://api.anthropic.com/v1/messages", headers=headers, json={
                "model": settings.support_model, "max_tokens": 500, "system": SYSTEM,
                "tools": TOOLS, "messages": messages})
            resp.raise_for_status()
            data = resp.json()
            if data.get("stop_reason") == "tool_use":
                messages.append({"role": "assistant", "content": data["content"]})
                results = []
                for b in data["content"]:
                    if b["type"] == "tool_use":
                        out = await run_tool(user, b["name"], b.get("input") or {})
                        tools_used.append(b["name"])
                        results.append({"type": "tool_result", "tool_use_id": b["id"], "content": json.dumps(out, default=str)})
                messages.append({"role": "user", "content": results})
                continue
            return "".join(b.get("text", "") for b in data["content"] if b["type"] == "text").strip()
    raise RuntimeError("tool loop did not finish")


async def ask(user: User, question: str, order_id: str | None) -> dict:
    oid = await _resolve_order_id(user, question, order_id)
    order = await tool_get_order(user, oid) if oid else {"found": False}
    result = {"order_id": order.get("order_id"), "status": order.get("status"),
              "eta_seconds": order.get("eta_seconds"), "found": bool(order.get("found")),
              "delay": None, "tools_used": [], "mode": "rules"}
    if not order["found"]:
        result["answer"] = ("I couldn't find that order on your account. Please check the order id, "
                            "or tell me which order you mean.") if oid else \
                           "I couldn't find any orders on your account yet."
        return result

    row = await _load(user, oid)
    delay = await analyse_row(row)
    result["delay"] = {k: delay[k] for k in ("late", "minutes_late", "reason", "explanation")}
    result["tools_used"] = ["get_order"] + (["get_delay_analysis"] if wants_delay(question) else [])

    if settings.anthropic_api_key:
        used: list = []
        try:
            text = await _llm(user, question, oid, used)
            if text and used:  # refuse ungrounded LLM output
                if order["status"] not in text:
                    text += f" (Current status: {order['status']}.)"
                result.update(answer=text, tools_used=used, mode="llm")
                return result
        except Exception:
            log.exception("LLM support failed; falling back to rules")
    result["answer"] = _rules_answer(question, order, delay)
    return result
