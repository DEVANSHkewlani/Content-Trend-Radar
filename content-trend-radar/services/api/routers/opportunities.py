from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from database import get_session
from cache import cache_get, cache_set

router = APIRouter(prefix="/api/v1", tags=["opportunities"])

@router.get("/opportunities")
async def get_opportunities_list(
    limit: int = Query(20, le=50, ge=1),
    session: AsyncSession = Depends(get_session),
):
    """
    Returns detected gap analysis opportunities from the database, complete with
    AI creative formats, hooks, niche, and action blueprints.
    """
    cache_key = f"db_opportunities:list:{limit}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    query = text("""
        SELECT id, cluster_id, opportunity_type, title, description,
               competition_level, urgency_hours, target_region, score,
               recommended_format, target_hook, action_blueprint, niche, created_at
        FROM opportunities
        ORDER BY created_at DESC
        LIMIT :limit
    """)

    rows = await session.execute(query, {"limit": limit})
    opportunities = []
    for r in rows.fetchall():
        opportunities.append({
            "id": str(r[0]),
            "cluster_id": r[1],
            "opportunity_type": r[2],
            "title": r[3],
            "description": r[4],
            "competition_level": r[5],
            "urgency_hours": r[6],
            "target_region": r[7] or "",
            "score": round(float(r[8] or 0), 1),
            "recommended_format": r[9] or "",
            "target_hook": r[10] or "",
            "action_blueprint": r[11] or "",
            "niche": r[12] or "General",
            "created_at": r[13].isoformat() if r[13] else None
        })

    result = {"opportunities": opportunities, "total": len(opportunities)}
    cache_set(cache_key, result, ttl=60) # Short cache for development testing
    return result
