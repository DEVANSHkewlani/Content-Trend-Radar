from __future__ import annotations
"""
Trends endpoints.
"""
from datetime import datetime, timedelta, timezone
from fastapi import APIRouter, Depends, Query, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from cache import cache_get, cache_set
from database import get_session

router = APIRouter(prefix="/api/v1", tags=["trends"])


@router.get("/trends/leaderboard")
async def get_leaderboard(
    category: str | None = Query(None, description="Filter by category: tech|finance|creative|dance|audio|lifestyle|study"),
    platform: str | None = Query(None, description="Filter by source: reddit|hackernews|youtube_rss|instagram|tiktok"),
    status: str | None = Query(None, description="Filter by status: emerging|growing|exploding|declining|mature"),
    limit: int = Query(50, le=100, ge=1),
    session: AsyncSession = Depends(get_session),
):
    """
    Returns top trending topics sorted by trend_score DESC.
    Includes category and platform filters.
    """
    # Get the latest scored_at timestamp first
    latest_row = await session.execute(text("SELECT MAX(scored_at) FROM trend_scores"))
    latest_ts = latest_row.scalar()
    if not latest_ts:
        return {"trends": [], "total": 0, "scored_at": None}

    cache_key = f"leaderboard:{category}:{platform}:{status}:{limit}"
    cached = cache_get(cache_key)
    if cached:
        cached_ts_str = cached.get("scored_at")
        if cached_ts_str:
            try:
                cached_ts = datetime.fromisoformat(cached_ts_str)
                # Safely compare timezone aware vs naive
                if (cached_ts.tzinfo is not None and latest_ts.tzinfo is not None and cached_ts >= latest_ts) or \
                   (cached_ts.tzinfo is None and latest_ts.tzinfo is None and cached_ts >= latest_ts) or \
                   (cached_ts.tzinfo is not None and latest_ts.tzinfo is None and cached_ts.replace(tzinfo=None) >= latest_ts) or \
                   (cached_ts.tzinfo is None and latest_ts.tzinfo is not None and cached_ts >= latest_ts.replace(tzinfo=None)):
                    return cached
            except Exception:
                pass

    # Build dynamic filters to only select records matching the latest snapshot exactly
    filters = ["ts.scored_at = :latest_ts", "ts.cluster_id IS NOT NULL", "ts.cluster_id > 0"]
    params = {"latest_ts": latest_ts, "limit": limit}

    if status:
        filters.append("ts.status = :status")
        params["status"] = status

    # If category or platform filter is provided, we filter the query
    if category:
        # Check if the keyword group mapped to the cluster has items in this category
        filters.append("""
            EXISTS (
                SELECT 1 FROM content_items ci
                WHERE ci.category = :category
                  AND ci.created_at >= NOW() - INTERVAL '48 hours'
                  AND ts.label = ANY(ci.keywords)
            )
        """)
        params["category"] = category

    where_clause = " AND ".join(filters)

    query = text(f"""
        SELECT
            ts.cluster_id   AS id,
            ts.label,
            ts.trend_score,
            ts.status,
            ts.velocity,
            ts.momentum,
            ts.source_diversity,
            ts.item_count,
            ts.sources,
            ts.scored_at
        FROM trend_scores ts
        LEFT JOIN trend_clusters tc ON ts.cluster_id = tc.id
        WHERE {where_clause}
        ORDER BY 
            CASE WHEN tc.category IN ('dance', 'creative', 'lifestyle', 'Creator Economy') THEN 1 ELSE 2 END ASC,
            ts.trend_score DESC
        LIMIT :limit
    """)

    rows = await session.execute(query, params)
    trends = []
    for row in rows.fetchall():
        trend = {
            "id":               row[0],
            "label":            row[1],
            "trend_score":      round(float(row[2] or 0), 1),
            "status":           row[3],
            "velocity":         round(float(row[4] or 0), 2),
            "momentum":         round(float(row[5] or 0), 2),
            "source_diversity": round(float(row[6] or 0), 2),
            "item_count":       row[7],
            "sources":          row[8] or [],
            "scored_at":        row[9].isoformat() if row[9] else None,
        }

        # Apply platform/source filter post-query or pre-query
        if platform and platform not in (trend["sources"] or []):
            continue

        trends.append(trend)

    result = {
        "trends":    trends,
        "total":     len(trends),
        "scored_at": latest_ts.isoformat() if latest_ts else None,
    }
    cache_set(cache_key, result, ttl=300)   # 5-minute cache
    return result


@router.get("/trends/opportunities")
async def get_opportunities(
    limit: int = Query(10, le=50),
    session: AsyncSession = Depends(get_session),
):
    """
    Early Mover, Peak, Fading opportunities breakdown.
    """
    # Get the latest scored_at timestamp first
    latest_row = await session.execute(text("SELECT MAX(scored_at) FROM trend_scores"))
    latest_ts = latest_row.scalar()
    if not latest_ts:
        return {"early_movers": [], "peak_now": [], "fading": []}

    cache_key = f"opportunities:{limit}"
    cached = cache_get(cache_key)
    if cached:
        cached_ts_str = cached.get("scored_at")
        if cached_ts_str:
            try:
                cached_ts = datetime.fromisoformat(cached_ts_str)
                # Safely compare timezone aware vs naive
                if (cached_ts.tzinfo is not None and latest_ts.tzinfo is not None and cached_ts >= latest_ts) or \
                   (cached_ts.tzinfo is None and latest_ts.tzinfo is None and cached_ts >= latest_ts) or \
                   (cached_ts.tzinfo is not None and latest_ts.tzinfo is None and cached_ts.replace(tzinfo=None) >= latest_ts) or \
                   (cached_ts.tzinfo is None and latest_ts.tzinfo is not None and cached_ts >= latest_ts.replace(tzinfo=None)):
                    return cached
            except Exception:
                pass

    # Fetch early movers (rising and high velocity, low items count)
    em_rows = await session.execute(text("""
        SELECT cluster_id, label, trend_score, status, velocity, sources
        FROM trend_scores
        WHERE scored_at = :latest_ts AND status = 'emerging'
        ORDER BY velocity DESC, trend_score DESC
        LIMIT :limit
    """), {"latest_ts": latest_ts, "limit": limit})

    # Fetch peak now (exploding status)
    pn_rows = await session.execute(text("""
        SELECT cluster_id, label, trend_score, status, velocity, sources
        FROM trend_scores
        WHERE scored_at = :latest_ts AND status IN ('growing', 'exploding')
        ORDER BY trend_score DESC
        LIMIT :limit
    """), {"latest_ts": latest_ts, "limit": limit})

    # Fetch fading (declining or mature status and negative momentum)
    fd_rows = await session.execute(text("""
        SELECT cluster_id, label, trend_score, status, velocity, sources
        FROM trend_scores
        WHERE scored_at = :latest_ts AND (status = 'declining' OR momentum < 0)
        ORDER BY momentum ASC
        LIMIT :limit
    """), {"latest_ts": latest_ts, "limit": limit})

    def format_row(r):
        return {
            "id": r[0],
            "label": r[1],
            "trend_score": round(float(r[2] or 0), 1),
            "status": r[3],
            "velocity": round(float(r[4] or 0), 2),
            "sources": r[5] or []
        }

    result = {
        "early_movers": [format_row(r) for r in em_rows.fetchall()],
        "peak_now":     [format_row(r) for r in pn_rows.fetchall()],
        "fading":       [format_row(r) for r in fd_rows.fetchall()],
        "scored_at":    latest_ts.isoformat() if latest_ts else None,
    }
    cache_set(cache_key, result, ttl=300)
    return result


@router.get("/audio/trending")
async def get_audio_trending(
    platform: str | None = Query(None, description="Filter: tiktok|instagram|spotify"),
    limit: int = Query(20, le=50),
    session: AsyncSession = Depends(get_session),
):
    """
    Returns trending audio files from the audio_trends table, ranked by velocity/score.
    """
    cache_key = f"audio_trending:{platform}:{limit}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    filters = []
    params = {"limit": limit}
    if platform:
        filters.append("platform = :platform")
        params["platform"] = platform

    where_clause = " WHERE " + " AND ".join(filters) if filters else ""

    query = text(f"""
        SELECT platform, audio_id, audio_name, artist, use_count, use_count_prev, trend_score, updated_at, sample_urls
        FROM audio_trends
        {where_clause}
        ORDER BY trend_score DESC, use_count DESC
        LIMIT :limit
    """)

    rows = await session.execute(query, params)
    audio_list = []
    for r in rows.fetchall():
        platform_val, audio_id_val, audio_name_val, artist_val, use_count_val, use_count_prev_val, trend_score_val, updated_at_val, sample_urls_val = r
        delta = use_count_val - use_count_prev_val
        
        # Look up associated trend cluster
        assoc_row = await session.execute(text("""
            SELECT tc.id, tc.label
            FROM content_items ci
            JOIN trend_clusters tc ON ci.cluster_id = tc.id
            WHERE ci.cluster_id IS NOT NULL AND tc.id > 0
              AND (
                ci.title ILIKE :audio_ref 
                OR ci.body_text ILIKE :audio_ref
                OR :audio_name = ANY(ci.keywords)
                OR :artist = ANY(ci.keywords)
                OR ci.url = ANY(:sample_urls)
              )
            GROUP BY tc.id, tc.label
            ORDER BY COUNT(*) DESC
            LIMIT 1
        """), {
            "audio_ref": f"%{audio_name_val}%",
            "audio_name": audio_name_val,
            "artist": artist_val,
            "sample_urls": sample_urls_val or []
        })
        assoc = assoc_row.fetchone()
        associated_trend = None
        if assoc:
            associated_trend = {
                "id": assoc[0],
                "label": assoc[1]
            }

        audio_list.append({
            "platform": platform_val,
            "audio_id": audio_id_val,
            "audio_name": audio_name_val,
            "artist": artist_val or "",
            "use_count": use_count_val,
            "use_count_prev": use_count_prev_val,
            "daily_delta": delta if delta >= 0 else 0,
            "trend_score": round(float(trend_score_val or 0), 1),
            "updated_at": updated_at_val.isoformat() if updated_at_val else None,
            "sample_urls": sample_urls_val or [],
            "associated_trend": associated_trend
        })

    result = {"audio": audio_list, "total": len(audio_list)}
    cache_set(cache_key, result, ttl=300)
    return result


@router.get("/categories")
async def get_categories():
    """
    Returns a static list of the supported categories.
    """
    return {
        "categories": [
            {"id": "all", "label": "All Topics"},
            {"id": "tech", "label": "Technology & AI"},
            {"id": "finance", "label": "Finance & Cryptocurrencies"},
            {"id": "creative", "label": "Design & Creatives"},
            {"id": "dance", "label": "Dance & Performance"},
            {"id": "audio", "label": "Audio & Sounds"},
            {"id": "lifestyle", "label": "Lifestyle & Aesthetics"},
            {"id": "study", "label": "Research & Education"}
        ]
    }


@router.get("/trends/{trend_id}")
async def get_trend_detail(
    trend_id: int,
    session: AsyncSession = Depends(get_session),
):
    """
    Returns detail for a single trend.
    """
    cache_key = f"trend:{trend_id}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    # Latest score for this trend
    score_row = await session.execute(text("""
        SELECT cluster_id, label, trend_score, status, velocity,
               momentum, source_diversity, item_count, sources, scored_at
        FROM trend_scores
        WHERE cluster_id = :id
        ORDER BY scored_at DESC
        LIMIT 1
    """), {"id": trend_id})
    score = score_row.fetchone()

    if not score:
        raise HTTPException(status_code=404, detail="Trend not found")

    label = score[1]

    # Top content items for this keyword
    items_rows = await session.execute(text("""
        SELECT title, url, source, engagement_normalized, published_at, author, category, links
        FROM content_items, UNNEST(keywords) AS kw
        WHERE kw = :label
          AND created_at >= NOW() - INTERVAL '48 hours'
        ORDER BY engagement_normalized DESC
        LIMIT 10
    """), {"label": label})

    top_items = [
        {
            "title":                 row[0],
            "url":                   row[1],
            "source":                row[2],
            "engagement_normalized": row[3],
            "published_at":          row[4].isoformat() if row[4] else None,
            "author":                row[5],
            "category":              row[6],
            "links":                 row[7] or [],
        }
        for row in items_rows.fetchall()
    ]

    # Score history (last 48 hours)
    history_rows = await session.execute(text("""
        SELECT scored_at, trend_score, velocity, status
        FROM trend_scores
        WHERE cluster_id = :id
          AND scored_at >= NOW() - INTERVAL '48 hours'
        ORDER BY scored_at ASC
    """), {"id": trend_id})

    history = [
        {
            "scored_at":   row[0].isoformat(),
            "trend_score": round(float(row[1] or 0), 1),
            "velocity":    round(float(row[2] or 0), 2),
            "status":      row[3],
        }
        for row in history_rows.fetchall()
    ]

    result = {
        "id":               score[0],
        "label":            label,
        "trend_score":      round(float(score[2] or 0), 1),
        "status":           score[3],
        "velocity":         round(float(score[4] or 0), 2),
        "momentum":         round(float(score[5] or 0), 2),
        "source_diversity": round(float(score[6] or 0), 2),
        "item_count":       score[7],
        "sources":          score[8] or [],
        "scored_at":        score[9].isoformat() if score[9] else None,
        "top_items":        top_items,
        "score_history":    history,
    }
    cache_set(cache_key, result, ttl=300)
    return result
