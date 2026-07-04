"""
Content Trend Radar API Gateway.
"""
import os
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
from dotenv import load_dotenv

# Load local environment first
load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), ".env"))

from routers.auth import router as auth_router
from routers.trends import router as trends_router
from routers.health import router as health_router
from routers.opportunities import router as opportunities_router
from routers.predictions import router as predictions_router
from routers.briefs import router as briefs_router
from routers.export import router as export_router
from routers.forecasts import router as forecasts_router
from routers.regional import router as regional_router

from middleware.auth import get_current_user

limiter = Limiter(key_func=get_remote_address)
app = FastAPI(
    title="Content Trend Radar API",
    description="Gateway to retrieve cross-platform scored content and audio trends.",
    version="1.0.0"
)

app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# CORS middleware for local frontend dashboard access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Allow all origins for development dashboard testing
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Authentication HTTP Middleware interceptor
@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    path = request.url.path
    # Only protect API endpoints under /api/v1/ (excluding auth actions)
    if path.startswith("/api/v1/") and path not in {
        "/api/v1/auth/login", 
        "/api/v1/auth/register",
        "/api/v1/auth/forgot-password/request",
        "/api/v1/auth/forgot-password/reset",
        "/api/v1/auth/login-otp/request",
        "/api/v1/auth/login-otp/verify"
    }:
        try:
            user = await get_current_user(request)
            if user:
                request.state.user = user
        except Exception as e:
            return JSONResponse(
                status_code=getattr(e, "status_code", 401),
                content={"detail": getattr(e, "detail", str(e))},
            )
    return await call_next(request)

# Register routes
app.include_router(auth_router)
app.include_router(trends_router)
app.include_router(health_router)
app.include_router(opportunities_router)
app.include_router(predictions_router)
app.include_router(briefs_router)
app.include_router(export_router)
app.include_router(forecasts_router)
app.include_router(regional_router)


@app.get("/")
async def root():
    return RedirectResponse(url="/landing.html")

# Serve the static dashboard files on the root mount
app.mount("/", StaticFiles(directory=os.path.join(os.path.dirname(__file__), "../../dashboard"), html=True), name="dashboard")
