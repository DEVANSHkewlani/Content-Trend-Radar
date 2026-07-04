"""Register, login, get current user, handle OTP and forgot password."""
import uuid
import bcrypt
import random
import os
from datetime import datetime
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, EmailStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_session
from middleware.auth import create_jwt, AuthUser, get_current_user
from cache import get_redis

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])


class RegisterReq(BaseModel):
    email: EmailStr
    password: str
    name: str = ""


class LoginReq(BaseModel):
    email: EmailStr
    password: str


@router.post("/register")
async def register(req: RegisterReq, session: AsyncSession = Depends(get_session)):
    exists = (await session.execute(
        text("SELECT id FROM users WHERE email=:e"), {"e": req.email}
    )).fetchone()
    if exists:
        raise HTTPException(409, "Email already registered")

    pw_hash = bcrypt.hashpw(req.password.encode(), bcrypt.gensalt()).decode()
    api_key = f"key_{uuid.uuid4().hex}"
    
    row = (await session.execute(text("""
        INSERT INTO users (email, password_hash, name, api_key, tier)
        VALUES (:e, :pw, :name, :key, 'pro')
        RETURNING id::text
    """), {"e": req.email, "pw": pw_hash, "name": req.name, "key": api_key})).fetchone()
    await session.commit()

    user_id = row[0]
    return {
        "user_id": user_id, 
        "email": req.email, 
        "name": req.name,
        "token": create_jwt(user_id, req.email, req.name),
        "api_key": api_key,
    }


@router.post("/login")
async def login(req: LoginReq, session: AsyncSession = Depends(get_session)):
    row = (await session.execute(text(
        "SELECT id::text, password_hash, name, api_key FROM users WHERE email=:e"
    ), {"e": req.email})).fetchone()
    if not row or not bcrypt.checkpw(req.password.encode(), row[1].encode()):
        raise HTTPException(401, "Invalid credentials")
        
    await session.execute(text("UPDATE users SET last_active=NOW() WHERE id=CAST(:uid AS uuid)"), {"uid": row[0]})
    await session.commit()
    
    return {
        "user_id": row[0],
        "email": req.email,
        "name": row[2],
        "api_key": row[3],
        "token": create_jwt(row[0], req.email, row[2]),
    }


@router.get("/me")
async def get_me(user: AuthUser = Depends(get_current_user), session: AsyncSession = Depends(get_session)):
    if not user:
        raise HTTPException(401, "Not authenticated")
        
    # Query API Key and extra stats for profile page
    row = (await session.execute(text(
        "SELECT api_key, created_at FROM users WHERE id = CAST(:uid AS uuid)"
    ), {"uid": user.user_id})).fetchone()
    
    api_key = row[0] if row else ""
    created_at = row[1].isoformat() if row and row[1] else None
    
    return {
        "user_id": user.user_id,
        "email": user.email,
        "name": user.name,
        "api_key": api_key,
        "created_at": created_at
    }


class ForgotPasswordReq(BaseModel):
    email: EmailStr


class ResetPasswordReq(BaseModel):
    email: EmailStr
    otp: str
    new_password: str


class OTPLoginRequestReq(BaseModel):
    email: EmailStr


class OTPLoginVerifyReq(BaseModel):
    email: EmailStr
    otp: str


@router.post("/forgot-password/request")
async def forgot_password_request(req: ForgotPasswordReq, session: AsyncSession = Depends(get_session)):
    exists = (await session.execute(
        text("SELECT id FROM users WHERE email=:e"), {"e": req.email}
    )).fetchone()
    if not exists:
        raise HTTPException(404, "User not found")
        
    otp = str(random.randint(100000, 999999))
    redis_client = get_redis()
    redis_client.setex(f"pwd_otp:{req.email}", 600, otp)
    
    log_msg = f"[OTP MAILER] Reset password OTP for {req.email} is {otp}\n"
    print(log_msg.strip())
    
    os.makedirs("/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch", exist_ok=True)
    with open("/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch/otp_delivery.log", "a") as f:
        f.write(f"{datetime.now().isoformat()} - {log_msg}")
        
    return {"message": "OTP sent successfully"}


@router.post("/forgot-password/reset")
async def forgot_password_reset(req: ResetPasswordReq, session: AsyncSession = Depends(get_session)):
    redis_client = get_redis()
    saved_otp = redis_client.get(f"pwd_otp:{req.email}")
    if not saved_otp or saved_otp != req.otp:
        raise HTTPException(400, "Invalid or expired OTP")
        
    pw_hash = bcrypt.hashpw(req.new_password.encode(), bcrypt.gensalt()).decode()
    await session.execute(text(
        "UPDATE users SET password_hash = :pw WHERE email = :e"
    ), {"pw": pw_hash, "e": req.email})
    await session.commit()
    
    redis_client.delete(f"pwd_otp:{req.email}")
    return {"message": "Password reset successfully"}


@router.post("/login-otp/request")
async def login_otp_request(req: OTPLoginRequestReq, session: AsyncSession = Depends(get_session)):
    exists = (await session.execute(
        text("SELECT id FROM users WHERE email=:e"), {"e": req.email}
    )).fetchone()
    
    if not exists:
        api_key = f"key_{uuid.uuid4().hex}"
        await session.execute(text("""
            INSERT INTO users (email, password_hash, name, api_key, tier)
            VALUES (:e, '', :name, :key, 'pro')
        """), {"e": req.email, "name": req.email.split('@')[0], "key": api_key})
        await session.commit()
        
    otp = str(random.randint(100000, 999999))
    redis_client = get_redis()
    redis_client.setex(f"login_otp:{req.email}", 600, otp)
    
    log_msg = f"[OTP MAILER] Login OTP for {req.email} is {otp}\n"
    print(log_msg.strip())
    
    os.makedirs("/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch", exist_ok=True)
    with open("/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch/otp_delivery.log", "a") as f:
        f.write(f"{datetime.now().isoformat()} - {log_msg}")
        
    return {"message": "OTP sent successfully"}


@router.post("/login-otp/verify")
async def login_otp_verify(req: OTPLoginVerifyReq, session: AsyncSession = Depends(get_session)):
    redis_client = get_redis()
    saved_otp = redis_client.get(f"login_otp:{req.email}")
    if not saved_otp or saved_otp != req.otp:
        raise HTTPException(400, "Invalid or expired OTP")
        
    row = (await session.execute(text(
        "SELECT id::text, name, api_key FROM users WHERE email=:e"
    ), {"e": req.email})).fetchone()
    if not row:
        raise HTTPException(404, "User not found")
        
    await session.execute(text("UPDATE users SET last_active=NOW() WHERE id=CAST(:uid AS uuid)"), {"uid": row[0]})
    await session.commit()
    
    redis_client.delete(f"login_otp:{req.email}")
    
    return {
        "user_id": row[0],
        "email": req.email,
        "name": row[1],
        "api_key": row[2],
        "token": create_jwt(row[0], req.email, row[1]),
    }
