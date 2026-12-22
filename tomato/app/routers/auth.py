import re
import uuid

import asyncpg
from fastapi import APIRouter, Header
from pydantic import BaseModel, Field

from .. import infra
from ..config import settings
from ..errors import AppError
from ..security import hash_password, make_token, verify_password

router = APIRouter(prefix="/api/auth", tags=["auth"])
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class RegisterIn(BaseModel):
    email: str = Field(max_length=200)
    password: str = Field(min_length=8, max_length=200)
    role: str = Field(pattern="^(customer|restaurant|rider|admin)$")
    name: str = Field("", max_length=100)
    lat: float | None = Field(None, ge=-90, le=90)
    lng: float | None = Field(None, ge=-180, le=180)
    capacity: int = Field(2, ge=1, le=10)


class LoginIn(BaseModel):
    email: str
    password: str


@router.post("/register", status_code=201, summary="Create an account and get a JWT")
async def register(body: RegisterIn, x_admin_bootstrap: str | None = Header(None)):
    if not EMAIL_RE.match(body.email):
        raise AppError(422, "VALIDATION_ERROR", "Invalid email", {"errors": [{"field": "email", "message": "invalid"}]})
    if body.role == "admin" and not (settings.admin_bootstrap_key and x_admin_bootstrap == settings.admin_bootstrap_key):
        raise AppError(403, "FORBIDDEN", "Admin accounts need a valid X-Admin-Bootstrap header")
    if body.role == "restaurant" and (body.lat is None or body.lng is None):
        raise AppError(422, "VALIDATION_ERROR", "Restaurants need lat and lng")
    uid = str(uuid.uuid4())
    try:
        async with infra.pool.acquire() as c:
            async with c.transaction():
                await c.execute("INSERT INTO users (id,email,password_hash,role,name) VALUES ($1,$2,$3,$4,$5)",
                                uid, body.email.lower(), hash_password(body.password), body.role, body.name)
                if body.role == "restaurant":
                    await c.execute("INSERT INTO restaurants (id,name,lat,lng) VALUES ($1,$2,$3,$4)", uid, body.name, body.lat, body.lng)
                elif body.role == "customer":
                    await c.execute("INSERT INTO customers (id,lat,lng) VALUES ($1,$2,$3)", uid, body.lat, body.lng)
                elif body.role == "rider":
                    await c.execute("INSERT INTO riders (id,capacity) VALUES ($1,$2)", uid, body.capacity)
    except asyncpg.UniqueViolationError:
        raise AppError(409, "EMAIL_TAKEN", "Email already registered")
    return {"id": uid, "role": body.role, "token": make_token(uid, body.role)}


@router.post("/login", summary="Exchange credentials for a JWT")
async def login(body: LoginIn):
    row = await infra.pool.fetchrow("SELECT id, role, password_hash FROM users WHERE email=$1", body.email.lower())
    if not row or not verify_password(body.password, row["password_hash"]):
        raise AppError(401, "INVALID_CREDENTIALS", "Wrong email or password")
    return {"id": row["id"], "role": row["role"], "token": make_token(row["id"], row["role"])}
