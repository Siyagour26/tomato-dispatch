"""ETA and speed estimation. Pure logic."""
import math

DETOUR = 1.3                      # straight line -> road distance
DEFAULT_SPEED = 20 / 3.6          # m/s
MIN_SPEED = 15 / 3.6
MAX_SPEED = 60 / 3.6
PICKUP_BUFFER_S = 120             # parking, handover
DROP_BUFFER_S = 60
UNASSIGNED_WAIT_S = 600           # guess for "rider reaches restaurant" before assignment


def haversine_m(lat1, lng1, lat2, lng2) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def clamp_speed(v: float) -> float:
    return max(MIN_SPEED, min(MAX_SPEED, v))


def next_speed(prev, dist_m, dt_s, reported=None, alpha=0.3) -> float:
    """Exponential moving average of the rider's speed (m/s) from consecutive pings."""
    inst = None
    if reported and reported > 0:
        inst = reported
    elif 1 <= dt_s <= 60 and dist_m >= 15:
        inst = dist_m / dt_s
    if inst is None:
        return prev if prev else DEFAULT_SPEED
    inst = clamp_speed(inst)
    return inst if prev is None else alpha * inst + (1 - alpha) * prev


def travel_s(dist_m: float, speed) -> float:
    return dist_m * DETOUR / clamp_speed(speed or DEFAULT_SPEED)


def estimate(status, rider, speed, pickup, drop, prep_remaining_s=0.0):
    """Seconds until delivery, or None when meaningless.

    rider/pickup/drop are (lat, lng) tuples or None.
    """
    if status == "DELIVERED":
        return 0
    if status == "CANCELLED":
        return None
    speed = speed or DEFAULT_SPEED
    if status == "PICKED_UP":
        if not rider:
            return None
        return int(round(travel_s(haversine_m(*rider, *drop), speed) + DROP_BUFFER_S))
    leg_last = travel_s(haversine_m(*pickup, *drop), speed) + DROP_BUFFER_S
    if rider:
        to_pickup = travel_s(haversine_m(*rider, *pickup), speed)
        first = max(to_pickup, prep_remaining_s)  # rider waits for food, or food waits for rider
    else:
        first = max(prep_remaining_s, 0) + UNASSIGNED_WAIT_S
    return int(round(first + PICKUP_BUFFER_S + leg_last))
