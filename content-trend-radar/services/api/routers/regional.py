"""Regional Intelligence router."""
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_session
from middleware.auth import AuthUser, get_current_user

router = APIRouter(prefix="/api/v1/regional", tags=["regional"])

@router.get("/leaderboard")
async def get_regional_leaderboard(
    region: str = Query("US"),
    limit: int = Query(15, le=50),
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    """Get top trends in a given region."""
    if not user:
        raise HTTPException(401, "Authentication required")

    rows = await session.execute(text("""
        SELECT rts.cluster_id, tc.label, rts.trend_score, rts.first_mover_score, rts.item_count
        FROM regional_trend_scores rts
        JOIN trend_clusters tc ON tc.id = rts.cluster_id
        WHERE rts.region = :region
          AND rts.scored_at = (SELECT MAX(scored_at) FROM regional_trend_scores WHERE region = :region)
        ORDER BY rts.trend_score DESC
        LIMIT :limit
    """), {"region": region, "limit": limit})

    results = []
    for r in rows.fetchall():
        results.append({
            "cluster_id": r[0],
            "label": r[1],
            "trend_score": float(r[2]),
            "first_mover_score": float(r[3]),
            "item_count": r[4]
        })
    return {"region": region, "trends": results}


@router.get("/heatmap")
async def get_regional_heatmap(
    cluster_id: int,
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    """Get regional score distribution for a specific trend cluster."""
    if not user:
        raise HTTPException(401, "Authentication required")

    rows = await session.execute(text("""
        SELECT region, trend_score, first_mover_score, item_count
        FROM regional_trend_scores
        WHERE cluster_id = :cid
          AND scored_at = (SELECT MAX(scored_at) FROM regional_trend_scores WHERE cluster_id = :cid)
    """), {"cid": cluster_id})

    results = []
    for r in rows.fetchall():
        results.append({
            "region": r[0],
            "trend_score": float(r[1]),
            "first_mover_score": float(r[2]),
            "item_count": r[3]
        })
    return {"cluster_id": cluster_id, "distribution": results}


@router.get("/first-movers")
async def get_regional_first_movers(
    limit: int = Query(15, le=50),
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    """Retrieve trends that have exceptionally high first-mover scores in certain regions."""
    if not user:
        raise HTTPException(401, "Authentication required")

    rows = await session.execute(text("""
        SELECT rts.region, rts.cluster_id, tc.label, rts.first_mover_score, rts.trend_score
        FROM regional_trend_scores rts
        JOIN trend_clusters tc ON tc.id = rts.cluster_id
        WHERE rts.first_mover_score > 75.0
          AND rts.scored_at = (SELECT MAX(scored_at) FROM regional_trend_scores WHERE cluster_id = rts.cluster_id AND region = rts.region)
        ORDER BY rts.first_mover_score DESC
        LIMIT :limit
    """), {"limit": limit})

    results = []
    for r in rows.fetchall():
        results.append({
            "region": r[0],
            "cluster_id": r[1],
            "label": r[2],
            "first_mover_score": float(r[3]),
            "trend_score": float(r[4])
        })
    return {"first_movers": results}
