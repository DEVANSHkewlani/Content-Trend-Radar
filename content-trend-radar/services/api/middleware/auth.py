"""
Auth middleware. Supports:
  Authorization: Bearer <jwt>   — web dashboard
  X-API-Key: <key>              — programmatic access
"""
import hashlib
import hmac
import os
import time
import base64
import json
from typing import Optional

from fastapi import Request, HTTPException

from shared.logger import get_logger

log = get_logger("api.auth")
JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-prod-min32chars!!!!")

class AuthUser:
    def __init__(self, user_id: str, email: str, name: str):
        self.user_id = user_id
        self.email   = email
        self.name    = name


def _sign(msg: bytes) -> bytes:
    return hmac.new(JWT_SECRET.encode(), msg, hashlib.sha256).digest()


def create_jwt(user_id: str, email: str, name: str, exp_hours: int = 168) -> str:
    header  = base64.urlsafe_b64encode(json.dumps({"alg":"HS256","typ":"JWT"}).encode()).rstrip(b"=").decode()
    payload = base64.urlsafe_b64encode(json.dumps({
        "sub": user_id, "email": email, "name": name,
        "exp": int(time.time()) + exp_hours * 3600,
    }).encode()).rstrip(b"=").decode()
    sig = base64.urlsafe_b64encode(_sign(f"{header}.{payload}".encode())).rstrip(b"=").decode()
    return f"{header}.{payload}.{sig}"


def decode_jwt(token: str) -> Optional[dict]:
    try:
        h, p, s = token.split(".")
        expected = base64.urlsafe_b64encode(_sign(f"{h}.{p}".encode())).rstrip(b"=").decode()
        if not hmac.compare_digest(expected, s):
            return None
        payload = json.loads(base64.urlsafe_b64decode(p + "=="))
        if payload.get("exp", 0) < time.time():
            return None
        return payload
    except Exception:
        return None


async def get_current_user(request: Request) -> Optional[AuthUser]:
    path = request.url.path
    
    # Only enforce authentication on API endpoints under /api/v1/
    if not path.startswith("/api/v1/"):
        return None
        
    # Whitelist login and register endpoints
    if path in {"/api/v1/auth/login", "/api/v1/auth/register"}:
        return None

    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        payload = decode_jwt(auth[7:])
        if not payload:
            raise HTTPException(status_code=401, detail="Invalid or expired token")
        return AuthUser(payload["sub"], payload.get("email",""), payload.get("name",""))

    api_key = request.headers.get("X-API-Key", "")
    if api_key:
        from database import AsyncSessionLocal
        from sqlalchemy import text
        async with AsyncSessionLocal() as session:
            row = (await session.execute(text(
                "SELECT id::text,email,name FROM users WHERE api_key=:k"
            ), {"k": api_key})).fetchone()
            if not row:
                raise HTTPException(status_code=401, detail="Invalid API key")
            await session.execute(text("UPDATE users SET last_active=NOW() WHERE api_key=:k"), {"k": api_key})
            await session.commit()
            return AuthUser(row[0], row[1], row[2])

    raise HTTPException(status_code=401, detail="Authentication required")
