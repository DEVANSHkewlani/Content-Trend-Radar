"""AI Trend Briefs endpoints."""
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Optional

from database import get_session
from middleware.auth import AuthUser, get_current_user
from brief_generator import generate_brief_content

router = APIRouter(prefix="/api/v1/briefs", tags=["briefs"])


class BriefGenerateReq(BaseModel):
    brief_type: str  # 'trend_brief' | 'opportunity_brief' | 'audio_brief'
    cluster_id: Optional[int] = None
    opportunity_id: Optional[str] = None
    audio_name: Optional[str] = None


@router.post("/generate")
async def generate_brief(
    req: BriefGenerateReq,
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    if not user:
        raise HTTPException(401, "Authentication required")

    # 1. Cache Check: Check if this user generated the same brief type for this target in last 12 hours
    dup_query = None
    dup_params = {"uid": user.user_id, "type": req.brief_type}
    
    if req.brief_type == "trend_brief" and req.cluster_id is not None:
        dup_query = "SELECT id::text, content, created_at FROM trend_briefs WHERE user_id=:uid AND brief_type=:type AND cluster_id=:cid AND created_at > NOW() - INTERVAL '12 hours' LIMIT 1"
        dup_params["cid"] = req.cluster_id
    elif req.brief_type == "opportunity_brief" and req.opportunity_id is not None:
        dup_query = "SELECT id::text, content, created_at FROM trend_briefs WHERE user_id=CAST(:uid AS uuid) AND brief_type=:type AND opportunity_id=CAST(:oid AS uuid) AND created_at > NOW() - INTERVAL '12 hours' LIMIT 1"
        dup_params["oid"] = req.opportunity_id
    elif req.brief_type == "audio_brief" and req.audio_name is not None:
        # For audios, query by matching the audio name in context (using JSON/text like or setting audit name log if we add a column, but since schema has no audio column we can log opportunity/cluster or match content metadata)
        dup_query = "SELECT id::text, content, created_at FROM trend_briefs WHERE user_id=:uid AND brief_type=:type AND content LIKE :aud_match AND created_at > NOW() - INTERVAL '12 hours' LIMIT 1"
        dup_params["aud_match"] = f"%{req.audio_name}%"

    if dup_query:
        cached = (await session.execute(text(dup_query), dup_params)).fetchone()
        if cached:
            return {
                "brief_id": cached[0],
                "brief_type": req.brief_type,
                "content": cached[1],
                "created_at": cached[2].isoformat(),
                "cached": True
            }

    # 2. Gather Context from DB
    context = {}
    if req.brief_type == "trend_brief":
        if req.cluster_id is None:
            raise HTTPException(400, "cluster_id required for trend_brief")
            
        # Get trend cluster details
        cluster_row = (await session.execute(text("""
            SELECT id, label, first_seen_at
            FROM trend_clusters
            WHERE id = :cid
        """), {"cid": req.cluster_id})).fetchone()
        if not cluster_row:
            raise HTTPException(404, "Trend cluster not found")
            
        # Get latest score
        score_row = (await session.execute(text("""
            SELECT trend_score, sources
            FROM trend_scores
            WHERE cluster_id = :cid
            ORDER BY scored_at DESC LIMIT 1
        """), {"cid": req.cluster_id})).fetchone()
        
        # Get keywords/groups
        kg_rows = (await session.execute(text("""
            SELECT keyword FROM keyword_groups WHERE cluster_id = :cid LIMIT 10
        """), {"cid": req.cluster_id})).fetchall()
        keywords = [k[0] for k in kg_rows]

        # Get sample content items
        ci_rows = (await session.execute(text("""
            SELECT title, platform, url, author, text_content
            FROM content_items
            WHERE cluster_id = :cid AND text_content != ''
            LIMIT 3
        """), {"cid": req.cluster_id})).fetchall()
        
        content_samples = []
        for ci in ci_rows:
            content_samples.append(
                f"- [{ci[1].upper()}] Title: {ci[0]} | Author: {ci[3]} | URL: {ci[2]}\n  Excerpt: {ci[4][:150]}"
            )
            
        context = {
            "label": cluster_row[1],
            "score": float(score_row[0]) if score_row else 50.0,
            "sources": score_row[1] if score_row and score_row[1] else ["instagram"],
            "first_seen": cluster_row[2].isoformat() if cluster_row[2] else "recently",
            "keywords": keywords,
            "content_items": "\n".join(content_samples) if content_samples else "No content samples found."
        }

    elif req.brief_type == "opportunity_brief":
        if req.opportunity_id is None:
            raise HTTPException(400, "opportunity_id required for opportunity_brief")
            
        opp_row = (await session.execute(text("""
            SELECT o.id, o.cluster_id, o.opportunity_type, o.title, o.description,
                   o.competition_level, o.urgency_hours, o.score, tc.label, ts.trend_score
            FROM opportunities o
            LEFT JOIN trend_clusters tc ON tc.id = o.cluster_id
            LEFT JOIN LATERAL (
                SELECT trend_score FROM trend_scores
                WHERE cluster_id = o.cluster_id
                ORDER BY scored_at DESC LIMIT 1
            ) ts ON TRUE
            WHERE o.id = CAST(:oid AS uuid)
        """), {"oid": req.opportunity_id})).fetchone()
        
        if not opp_row:
            raise HTTPException(404, "Opportunity not found")
            
        context = {
            "title": opp_row[3],
            "opportunity_type": opp_row[2],
            "urgency_hours": opp_row[6],
            "competition_level": opp_row[5],
            "score": float(opp_row[7] or 0.0),
            "description": opp_row[4],
            "trend_label": opp_row[8] or "Unknown Trend",
            "trend_score": float(opp_row[9] or 50.0)
        }

    elif req.brief_type == "audio_brief":
        if not req.audio_name:
            raise HTTPException(400, "audio_name required for audio_brief")
            
        audio_row = (await session.execute(text("""
            SELECT audio_name, platform, use_count, growth_rate, sample_urls
            FROM audio_trends
            WHERE audio_name = :name
            ORDER BY last_seen_at DESC LIMIT 1
        """), {"name": req.audio_name})).fetchone()
        
        if not audio_row:
            # Fallback mock context if not in DB yet
            context = {
                "audio_name": req.audio_name,
                "platform": "Instagram",
                "use_count": 12400,
                "growth_rate": 2.4,
                "sample_urls": ["https://instagram.com/reels/sample1"]
            }
        else:
            context = {
                "audio_name": audio_row[0],
                "platform": audio_row[1],
                "use_count": audio_row[2],
                "growth_rate": float(audio_row[3] or 1.0),
                "sample_urls": audio_row[4] or []
            }

    # 3. Generate Brief Content
    content = await generate_brief_content(req.brief_type, context)

    # 4. Insert into DB
    res_row = (await session.execute(text("""
        INSERT INTO trend_briefs (user_id, cluster_id, opportunity_id, brief_type, content)
        VALUES (CAST(:uid AS uuid), :cid, CAST(:oid AS uuid), :type, :content)
        RETURNING id::text, created_at
    """), {
        "uid": user.user_id,
        "cid": req.cluster_id,
        "oid": req.opportunity_id,
        "type": req.brief_type,
        "content": content
    })).fetchone()
    
    # 5. Log usage metric
    await session.execute(text("""
        INSERT INTO usage_events (user_id, event_type, endpoint)
        VALUES (CAST(:uid AS uuid), 'brief_generated', :endpoint)
    """), {"uid": user.user_id, "endpoint": f"/briefs/generate?type={req.brief_type}"})
    
    await session.commit()

    return {
        "brief_id": res_row[0],
        "brief_type": req.brief_type,
        "content": content,
        "created_at": res_row[1].isoformat(),
        "cached": False
    }


@router.get("/history")
async def get_brief_history(
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    if not user:
        raise HTTPException(401, "Authentication required")

    rows = await session.execute(text("""
        SELECT b.id::text, b.brief_type, b.content, b.created_at,
               tc.label AS trend_label, o.title AS opp_title
        FROM trend_briefs b
        LEFT JOIN trend_clusters tc ON tc.id = b.cluster_id
        LEFT JOIN opportunities o ON o.id = b.opportunity_id
        WHERE b.user_id = CAST(:uid AS uuid)
        ORDER BY b.created_at DESC
        LIMIT 50
    """), {"uid": user.user_id})

    briefs = []
    for r in rows.fetchall():
        target_name = "N/A"
        if r[1] == "trend_brief":
            target_name = r[4] or "Trend Cluster"
        elif r[1] == "opportunity_brief":
            target_name = r[5] or "Opportunity"
        elif r[1] == "audio_brief":
            # Extract audio name from first line of markdown brief
            first_line = r[2].split("\n")[0]
            target_name = first_line.replace("# 🎵 Trending Audio Exploitation Brief: ", "").replace("#", "").strip()

        briefs.append({
            "id": r[0],
            "brief_type": r[1],
            "target_name": target_name,
            "created_at": r[3].isoformat(),
            "content": r[2]
        })
    return {"history": briefs}
