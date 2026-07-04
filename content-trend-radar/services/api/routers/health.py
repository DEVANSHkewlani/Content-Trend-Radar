from __future__ import annotations
"""
Health and pipeline status endpoints.
"""
from datetime import datetime, timezone
from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from cache import cache_get, cache_set
from database import get_session

router = APIRouter(prefix="/api/v1", tags=["health"])


@router.get("/health")
async def get_health(session: AsyncSession = Depends(get_session)):
    """
    Pipeline health — status of all data sources.
    """
    cache_key = "health:status"
    cached = cache_get(cache_key)
    if cached:
        return cached

    now = datetime.now(timezone.utc)

    rows = await session.execute(text("""
        SELECT source, status, last_run_at, items_fetched, error_msg, updated_at
        FROM pipeline_health
        ORDER BY source
    """))

    sources = []
    any_error = False
    any_warn  = False

    for row in rows.fetchall():
        src, st, last_run, fetched, err_msg, updated = row
        minutes_ago = None
        if last_run:
            minutes_ago = int((now - last_run.replace(tzinfo=timezone.utc)).total_seconds() / 60)

        if st == "error":
            any_error = True
        elif st == "warn":
            any_warn = True

        sources.append({
            "source":                  src,
            "status":                  st,
            "last_run_at":             last_run.isoformat() if last_run else None,
            "items_fetched":           fetched,
            "minutes_since_last_run":  minutes_ago,
            "error_msg":               err_msg or None,
        })

    # Total content items
    ci_count = await session.execute(text("SELECT COUNT(*) FROM content_items"))
    total_items = ci_count.scalar() or 0

    # Latest trend score time
    latest_score = await session.execute(text("SELECT MAX(scored_at) FROM trend_scores"))
    last_scored = latest_score.scalar()

    overall = "down" if any_error else ("degraded" if any_warn else "ok")

    result = {
        "status":               overall,
        "sources":              sources,
        "content_items_total":  total_items,
        "last_scored_at":       last_scored.isoformat() if last_scored else None,
        "checked_at":           now.isoformat(),
    }
    cache_set(cache_key, result, ttl=60)   # 1-min cache for health
    return result


@router.get("/sources")
async def get_sources(session: AsyncSession = Depends(get_session)):
    """
    Per-source item count breakdown.
    """
    cache_key = "sources:counts"
    cached = cache_get(cache_key)
    if cached:
        return cached

    rows = await session.execute(text("""
        SELECT source, COUNT(*) AS count_24h,
               COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 hour') AS count_1h
        FROM content_items
        WHERE created_at >= NOW() - INTERVAL '24 hours'
        GROUP BY source
    """))

    sources_list = [
        {"source": r[0], "count_24h": r[1], "count_1h": r[2]}
        for r in rows.fetchall()
    ]

    result = {"sources": sources_list}
    cache_set(cache_key, result, ttl=300)
    return result
