from datetime import datetime, timezone

from fastapi import APIRouter, Depends

from .. import infra
from ..security import User, require_roles
from ..services import support

router = APIRouter(prefix="/api/admin", tags=["admin"])


@router.get("/delays", summary="Ops view: classify why recent orders are late")
async def delays(limit: int = 300, _: User = Depends(require_roles("admin"))):
    rows = await infra.pool.fetch(
        """SELECT * FROM orders WHERE status NOT IN ('CANCELLED') AND promised_at IS NOT NULL
           AND (delivered_at IS NULL OR delivered_at > promised_at) AND promised_at < now()
           ORDER BY created_at DESC LIMIT $1""", min(max(limit, 1), 1000))
    counts, items = {}, []
    for r in rows:
        d = await support.analyse_row(r)
        if not d["late"]:
            continue
        counts[d["reason"]] = counts.get(d["reason"], 0) + 1
        items.append({"order_id": r["id"], "status": r["status"], "minutes_late": d["minutes_late"],
                      "reason": d["reason"], "evidence": d["evidence"]})
    return {"as_of": datetime.now(timezone.utc).isoformat(), "late_orders": len(items), "by_reason": counts, "orders": items[:100]}


@router.get("/invariants", summary="Safety check: must always report zeros")
async def invariants(_: User = Depends(require_roles("admin"))):
    c = infra.pool
    return {
        "orders_with_multiple_accepted_offers": await c.fetchval(
            "SELECT count(*) FROM (SELECT order_id FROM offers WHERE status='ACCEPTED' GROUP BY order_id HAVING count(*) > 1) x"),
        "riders_over_capacity": await c.fetchval(
            """SELECT count(*) FROM (SELECT r.id FROM riders r JOIN orders o ON o.rider_id=r.id AND o.status IN ('READY','PICKED_UP')
               GROUP BY r.id, r.capacity HAVING count(*) > r.capacity) x"""),
        "orders_with_rider_but_not_dispatched": await c.fetchval(
            "SELECT count(*) FROM orders WHERE rider_id IS NOT NULL AND status IN ('PLACED','ACCEPTED')"),
        "orders_with_multiple_live_offers": await c.fetchval(
            "SELECT count(*) FROM (SELECT order_id FROM offers WHERE status IN ('PENDING','ACCEPTED') GROUP BY order_id HAVING count(*) > 1) x"),
    }
