from fastapi import APIRouter, Depends
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from .. import infra
from ..errors import AppError
from ..security import User, current_user, require_roles
from ..services import dispatch, locations

router = APIRouter(prefix="/api/riders", tags=["riders"])


class LocationIn(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")
    lat: float = Field(validation_alias=AliasChoices("lat", "latitude"), ge=-90, le=90)
    lng: float = Field(validation_alias=AliasChoices("lng", "lon", "longitude"), ge=-180, le=180)
    speed: float | None = Field(None, ge=0, le=80, description="m/s, optional; otherwise derived from pings")


def _self_or_admin(rider_id: str, user: User) -> None:
    if user.role == "admin":
        return
    if user.role != "rider" or user.id != rider_id:
        raise AppError(403, "FORBIDDEN", "Riders can only act on their own account")


@router.post("/{rider_id}/location", summary="Location ping (every ~5 s)")
async def post_location(rider_id: str, body: LocationIn, user: User = Depends(current_user)):
    _self_or_admin(rider_id, user)
    if not await infra.pool.fetchval("SELECT 1 FROM riders WHERE id=$1", rider_id):
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found")
    res = await locations.ingest(rider_id, body.lat, body.lng, body.speed)
    return {"ok": True, "online": True, **res}


@router.get("/{rider_id}", summary="Rider state (presence is computed from the last ping)")
async def get_rider(rider_id: str, user: User = Depends(current_user)):
    _self_or_admin(rider_id, user)
    row = await infra.pool.fetchrow("SELECT id, capacity FROM riders WHERE id=$1", rider_id)
    if not row:
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found")
    from ..services import orders as osvc
    rs = await osvc.rider_state(rider_id)
    online = await locations.is_online(rider_id)
    active = await infra.pool.fetchval("SELECT count(*) FROM orders WHERE rider_id=$1 AND status IN ('READY','PICKED_UP')", rider_id)
    return {"id": row["id"], "capacity": row["capacity"], "status": "ONLINE" if online else "OFFLINE",
            "active_orders": active, "location": {"lat": rs["lat"], "lng": rs["lng"]} if rs else None}


@router.get("/{rider_id}/offers", summary="Pending, unexpired offers for this rider")
async def list_offers(rider_id: str, user: User = Depends(current_user)):
    _self_or_admin(rider_id, user)
    rows = await infra.pool.fetch(
        """SELECT f.id, f.order_id, f.expires_at, o.pickup_lat, o.pickup_lng, o.drop_lat, o.drop_lng
           FROM offers f JOIN orders o ON o.id=f.order_id
           WHERE f.rider_id=$1 AND f.status='PENDING' AND f.expires_at > now() ORDER BY f.created_at""", rider_id)
    return {"offers": [{"offer_id": r["id"], "order_id": r["order_id"], "expires_at": r["expires_at"].isoformat(),
                        "pickup": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]},
                        "delivery": {"lat": r["drop_lat"], "lng": r["drop_lng"]}} for r in rows]}


@router.post("/{rider_id}/offers/{offer_id}/accept", summary="Accept an offer (409 OFFER_EXPIRED if late)")
async def accept(rider_id: str, offer_id: str, user: User = Depends(require_roles("rider", "admin"))):
    _self_or_admin(rider_id, user)
    return await dispatch.accept_offer(rider_id, offer_id)


@router.post("/{rider_id}/offers/{offer_id}/decline", summary="Decline an offer; it moves to the next rider")
async def decline(rider_id: str, offer_id: str, user: User = Depends(require_roles("rider", "admin"))):
    _self_or_admin(rider_id, user)
    return await dispatch.decline_offer(rider_id, offer_id)
