"""Webhook signature scheme: X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>."""
import hashlib
import hmac
import time


class SignatureError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code, self.message = code, message


def sign(secret: str, raw: bytes, t: int | None = None) -> str:
    t = int(time.time()) if t is None else t
    mac = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return f"t={t},v1={mac}"


def verify(secret: str, raw: bytes, header: str | None, tolerance_s: int = 300, now: float | None = None) -> int:
    """Returns the signed timestamp or raises SignatureError."""
    if not header:
        raise SignatureError("SIGNATURE_MISSING", "X-Signature header is required")
    t_val, sigs = None, []
    for part in header.split(","):
        k, _, v = part.strip().partition("=")
        if k == "t":
            t_val = v
        elif k == "v1":
            sigs.append(v)
    if t_val is None or not sigs:
        raise SignatureError("SIGNATURE_MALFORMED", "X-Signature must look like t=<unix>,v1=<hex>")
    try:
        t = int(t_val)
    except ValueError:
        raise SignatureError("SIGNATURE_MALFORMED", "Timestamp is not an integer")
    expected = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    if not any(hmac.compare_digest(expected, s) for s in sigs):
        raise SignatureError("SIGNATURE_INVALID", "Signature does not match")
    now = time.time() if now is None else now
    if abs(now - t) > tolerance_s:
        raise SignatureError("SIGNATURE_STALE", "Timestamp outside tolerance; possible replay")
    return t
