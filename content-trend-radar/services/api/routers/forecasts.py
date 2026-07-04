"""Forecast predictions router."""
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_session
from middleware.auth import AuthUser, get_current_user

router = APIRouter(prefix="/api/v1", tags=["forecasts"])

@router.get("/predictions")
async def list_predictions(
    limit: int = Query(20, le=100),
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    """List recent trend forecasts with high confidence scores."""
    if not user:
        raise HTTPException(401, "Authentication required")

    rows = await session.execute(text("""
        SELECT tf.cluster_id, tc.label, tf.forecast_date, tf.predicted_score,
               tf.lower_bound, tf.upper_bound, tf.confidence, tf.model_version
        FROM trend_forecasts tf
        JOIN trend_clusters tc ON tc.id = tf.cluster_id
        WHERE tf.forecast_date >= CURRENT_DATE
        ORDER BY tf.forecast_date ASC, tf.confidence DESC
        LIMIT :limit
    """), {"limit": limit})

    results = []
    for r in rows.fetchall():
        results.append({
            "cluster_id": r[0],
            "label": r[1],
            "forecast_date": r[2].isoformat(),
            "predicted_score": float(r[3]),
            "lower_bound": float(r[4]),
            "upper_bound": float(r[5]),
            "confidence": float(r[6]),
            "model_version": r[7]
        })
    return {"predictions": results}


@router.get("/trends/{trend_id}/forecast")
async def get_trend_forecast(
    trend_id: int,
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    """Retrieve 7-day forecast timeline for a specific trend cluster."""
    if not user:
        raise HTTPException(401, "Authentication required")

    rows = await session.execute(text("""
        SELECT forecast_date, predicted_score, lower_bound, upper_bound, confidence
        FROM trend_forecasts
        WHERE cluster_id = :cid AND forecast_date >= CURRENT_DATE
        ORDER BY forecast_date ASC
    """), {"cid": trend_id})

    results = []
    for r in rows.fetchall():
        results.append({
            "forecast_date": r[0].isoformat(),
            "predicted_score": float(r[1]),
            "lower_bound": float(r[2]),
            "upper_bound": float(r[3]),
            "confidence": float(r[4])
        })
    return {"cluster_id": trend_id, "forecast": results}
