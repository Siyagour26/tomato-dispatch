"""Pure-logic tests: no database, no Redis, no network."""
import time
from datetime import datetime, timedelta, timezone

import pytest

from app.domain import delay, eta, signing, states

SECRET = "whsec_aiopen_r2_test"


# ---- state machine
def test_happy_path_is_legal():
    assert states.check("PLACED", "ACCEPTED", "restaurant") is None
    assert states.check("ACCEPTED", "READY", "restaurant") is None
    assert states.check("READY", "PICKED_UP", "rider") is None
    assert states.check("PICKED_UP", "DELIVERED", "rider") is None


@pytest.mark.parametrize("cur,new", [("PLACED", "READY"), ("PLACED", "DELIVERED"), ("ACCEPTED", "PICKED_UP"),
                                     ("READY", "DELIVERED"), ("DELIVERED", "CANCELLED"), ("CANCELLED", "ACCEPTED"),
                                     ("PICKED_UP", "READY")])
def test_illegal_transitions(cur, new):
    kind, _ = states.check(cur, new, "admin")
    assert kind == "illegal"


def test_roles_gate_transitions():
    assert states.check("READY", "PICKED_UP", "customer")[0] == "forbidden"
    assert states.check("ACCEPTED", "READY", "rider")[0] == "forbidden"


def test_cancellation_rules():
    assert states.check("PLACED", "CANCELLED", "customer") is None
    assert states.check("ACCEPTED", "CANCELLED", "customer") is None
    assert states.check("READY", "CANCELLED", "customer")[0] == "forbidden"
    assert states.check("READY", "CANCELLED", "restaurant") is None
    assert states.check("PICKED_UP", "CANCELLED", "restaurant")[0] == "forbidden"
    assert states.check("PICKED_UP", "CANCELLED", "admin") is None


# ---- webhook signatures
def test_signature_roundtrip():
    raw = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"o","amount":10}}'
    assert signing.verify(SECRET, raw, signing.sign(SECRET, raw)) > 0


def test_forged_signature_rejected():
    raw = b'{"a":1}'
    with pytest.raises(signing.SignatureError) as e:
        signing.verify(SECRET, raw, signing.sign("wrong-secret", raw))
    assert e.value.code == "SIGNATURE_INVALID"


def test_tampered_body_rejected():
    hdr = signing.sign(SECRET, b'{"amount":1}')
    with pytest.raises(signing.SignatureError):
        signing.verify(SECRET, b'{"amount":999}', hdr)


def test_stale_timestamp_rejected_as_replay():
    raw = b"{}"
    old = int(time.time()) - 3600
    with pytest.raises(signing.SignatureError) as e:
        signing.verify(SECRET, raw, signing.sign(SECRET, raw, t=old), tolerance_s=300)
    assert e.value.code == "SIGNATURE_STALE"


@pytest.mark.parametrize("hdr", [None, "", "garbage", "t=abc,v1=00", "t=1"])
def test_malformed_header_rejected(hdr):
    with pytest.raises(signing.SignatureError):
        signing.verify(SECRET, b"{}", hdr)


# ---- ETA
def test_haversine_one_degree_lat():
    assert abs(eta.haversine_m(0, 0, 1, 0) - 111195) < 300


def test_eta_after_pickup_is_reasonable():
    # ~1.1 km away at default 20 km/h with 1.3 detour -> ~4.3 min + 1 min buffer
    s = eta.estimate("PICKED_UP", (22.70, 75.85), None, (22.71, 75.85), (22.71, 75.85))
    assert 240 < s < 420


def test_eta_shrinks_as_rider_approaches():
    far = eta.estimate("PICKED_UP", (22.70, 75.85), 5.5, (0, 0), (22.75, 75.85))
    near = eta.estimate("PICKED_UP", (22.74, 75.85), 5.5, (0, 0), (22.75, 75.85))
    assert near < far


def test_eta_before_pickup_includes_both_legs():
    before = eta.estimate("READY", (22.70, 75.85), 5.5, (22.71, 75.85), (22.72, 75.85))
    after = eta.estimate("PICKED_UP", (22.71, 75.85), 5.5, (22.71, 75.85), (22.72, 75.85))
    assert before > after


def test_eta_waits_for_food_if_rider_is_early():
    quick = eta.estimate("ACCEPTED", (22.7101, 75.85), 5.5, (22.71, 75.85), (22.72, 75.85), prep_remaining_s=0)
    slow = eta.estimate("ACCEPTED", (22.7101, 75.85), 5.5, (22.71, 75.85), (22.72, 75.85), prep_remaining_s=600)
    assert slow - quick > 400


def test_eta_terminal_states():
    assert eta.estimate("DELIVERED", None, None, (0, 0), (0, 0)) == 0
    assert eta.estimate("CANCELLED", None, None, (0, 0), (0, 0)) is None


def test_speed_is_clamped_and_smoothed():
    assert eta.next_speed(None, 1000, 5) == eta.clamp_speed(200)      # absurd 200 m/s clamps to max
    assert eta.next_speed(None, 0, 5) == eta.DEFAULT_SPEED            # stationary: keep default
    s = eta.next_speed(5.0, 10 * 5, 5)                                # 10 m/s sample, EMA with 5 m/s
    assert 5.0 < s < 10.0


# ---- delay classifier
def _order(**kw):
    t0 = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
    base = dict(status="PICKED_UP", prep_minutes=10, created_at=t0, promised_at=t0 + timedelta(minutes=45),
                paid_at=t0 + timedelta(seconds=30), accepted_at=t0 + timedelta(seconds=30))
    base.update(kw)
    return base, t0


def test_on_time_order():
    o, t0 = _order(status="ACCEPTED")
    r = delay.classify(o, t0 + timedelta(minutes=5))
    assert not r["late"] and r["reason"] == "ON_TIME"


def test_slow_restaurant():
    o, t0 = _order(status="READY", ready_at=t0_plus(40))
    r = delay.classify(o, t0 + timedelta(minutes=50))
    assert r["late"] and r["reason"] == "RESTAURANT_PREP_SLOW"


def t0_plus(m):
    return datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc) + timedelta(minutes=m)


def test_no_rider_available():
    o, t0 = _order(status="READY", ready_at=t0_plus(12))
    r = delay.classify(o, t0 + timedelta(minutes=50), {"expired": 0, "declined": 0})
    assert r["late"] and r["reason"] == "NO_RIDER_AVAILABLE"


def test_offer_rejections():
    o, t0 = _order(status="READY", ready_at=t0_plus(12))
    r = delay.classify(o, t0 + timedelta(minutes=50), {"expired": 3, "declined": 1})
    assert r["reason"] == "OFFER_REJECTIONS"


def test_slow_rider_in_transit():
    o, t0 = _order(status="PICKED_UP", ready_at=t0_plus(11), assigned_at=t0_plus(12), picked_up_at=t0_plus(14))
    r = delay.classify(o, t0 + timedelta(minutes=60))
    assert r["late"] and r["reason"] == "RIDER_FAR_OR_SLOW"


def test_payment_delay():
    o, t0 = _order(status="PLACED", paid_at=None, accepted_at=None)
    r = delay.classify(o, t0 + timedelta(minutes=50))
    assert r["late"] and r["reason"] == "PAYMENT_DELAY"


def test_cancelled_is_never_late():
    o, t0 = _order(status="CANCELLED")
    assert not delay.classify(o, t0 + timedelta(hours=3))["late"]
