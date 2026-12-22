"""JWT auth, roles and password hashing (stdlib scrypt)."""
import hashlib
import hmac
import os
import time
from dataclasses import dataclass

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from .config import settings
from .errors import AppError

ROLES = ("customer", "restaurant", "rider", "admin")
_bearer = HTTPBearer(auto_error=False, description="JWT from /api/auth/login or /api/eval/actors")


@dataclass
class User:
    id: str
    role: str


def hash_password(pw: str) -> str:
    salt = os.urandom(16)
    dk = hashlib.scrypt(pw.encode(), salt=salt, n=2 ** 14, r=8, p=1)
    return f"scrypt${salt.hex()}${dk.hex()}"


def verify_password(pw: str, stored: str) -> bool:
    try:
        _, salt, dk = stored.split("$")
        got = hashlib.scrypt(pw.encode(), salt=bytes.fromhex(salt), n=2 ** 14, r=8, p=1)
        return hmac.compare_digest(got.hex(), dk)
    except Exception:
        return False  # e.g. eval actors have no password


def make_token(user_id: str, role: str) -> str:
    now = int(time.time())
    return jwt.encode({"sub": user_id, "role": role, "iat": now, "exp": now + settings.jwt_ttl_s},
                      settings.jwt_secret, algorithm="HS256")


def decode_token(token: str) -> User:
    try:
        p = jwt.decode(token, settings.jwt_secret, algorithms=["HS256"])
        if p.get("role") not in ROLES or not p.get("sub"):
            raise jwt.InvalidTokenError("bad claims")
        return User(id=p["sub"], role=p["role"])
    except jwt.ExpiredSignatureError:
        raise AppError(401, "TOKEN_EXPIRED", "Token has expired")
    except jwt.InvalidTokenError:
        raise AppError(401, "TOKEN_INVALID", "Token is invalid")


async def current_user(creds: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> User:
    if not creds:
        raise AppError(401, "UNAUTHENTICATED", "Missing bearer token", headers={"WWW-Authenticate": "Bearer"})
    return decode_token(creds.credentials)


async def current_user_sse(request: Request, creds: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> User:
    """Browsers' EventSource cannot set headers, so SSE also accepts ?token=."""
    token = creds.credentials if creds else request.query_params.get("token")
    if not token:
        raise AppError(401, "UNAUTHENTICATED", "Missing bearer token or ?token=")
    return decode_token(token)


def require_roles(*roles: str):
    async def dep(user: User = Depends(current_user)) -> User:
        if user.role not in roles:
            raise AppError(403, "FORBIDDEN", f"Requires role: {', '.join(roles)}")
        return user
    return dep
