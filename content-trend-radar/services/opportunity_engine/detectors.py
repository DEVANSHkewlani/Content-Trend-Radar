"""
Three detectors — each returns a list of opportunity dicts.
  1. regional_gap        — trending in region A, absent in region B
  2. velocity_spike      — trend moving at 5× average rate
  3. cross_platform_early — on YouTube RSS, not yet on IG/TikTok
"""
from datetime import datetime, timedelta, timezone
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

REGION_PAIRS = [("US","IN"),("US","GB"),("GB","IN"),("US","AU"),("US","DE"),("US","BR")]


def clean_label(label: str) -> str:
    if not label:
        return "General Topic"
    words = [w.strip() for w in label.split() if w.strip()]
    if not words:
        return label.capitalize()
    
    cleaned_words = []
    for w in words:
        if w.lower() in ["ai", "llm", "cpu", "gpu", "ui", "ux", "ml", "api", "css", "html", "js", "db", "aws", "seo", "in", "us", "gb", "uk"]:
            cleaned_words.append(w.upper())
        else:
            cleaned_words.append(w.capitalize())
            
    return " ".join(cleaned_words)


async def detect_regional_gaps(session: AsyncSession) -> list[dict]:
    opportunities = []
    window_start = datetime.now(timezone.utc) - timedelta(hours=48)
    for src_r, tgt_r in REGION_PAIRS:
        rows = await session.execute(text("""
            SELECT
                tc.id, tc.label, tc.category, ts.trend_score, ts.velocity,
                COUNT(ci.id) FILTER (WHERE ci.region = :src) AS src_count,
                COUNT(ci.id) FILTER (WHERE ci.region = :tgt) AS tgt_count
            FROM trend_clusters tc
            JOIN trend_scores ts ON ts.cluster_id = tc.id
                AND ts.scored_at = (SELECT MAX(s2.scored_at) FROM trend_scores s2 WHERE s2.cluster_id=tc.id)
            JOIN content_items ci ON ci.cluster_id = tc.id AND ci.created_at >= :ws
            WHERE tc.is_active=TRUE AND ts.trend_score > 40
            GROUP BY tc.id,tc.label,tc.category,ts.trend_score,ts.velocity
            HAVING COUNT(ci.id) FILTER (WHERE ci.region=:src) >= 5
               AND COUNT(ci.id) FILTER (WHERE ci.region=:tgt) <= 2
        """), {"src": src_r, "tgt": tgt_r, "ws": window_start})
        for row in rows.fetchall():
            cid, label, cat, score, vel, src_cnt, tgt_cnt = row
            urgency = 6 if vel > 3 else (12 if vel > 1.5 else 24)
            cleaned = clean_label(label)
            opportunities.append({
                "cluster_id": cid, "opportunity_type": "regional_gap",
                "title": f"'{cleaned}' is trending in {src_r} but hasn't reached {tgt_r} yet",
                "description": (
                    f"Topic '{cleaned}' has {src_cnt} active signals in {src_r} (score {score:.0f}) "
                    f"but only {tgt_cnt} in {tgt_r}. This represents a first-mover content window in {tgt_r} "
                    f"under the {cat.capitalize()} category."
                ),
                "competition_level": "low" if tgt_cnt == 0 else "medium",
                "urgency_hours": urgency, "target_region": tgt_r,
                "score": round(float(score), 2),
            })
    return opportunities


async def detect_velocity_spikes(session: AsyncSession) -> list[dict]:
    rows = await session.execute(text("""
        SELECT ts.cluster_id, tc.label, tc.category,
               ts.trend_score, ts.velocity, ts.momentum, ts.sources
        FROM trend_scores ts
        JOIN trend_clusters tc ON tc.id = ts.cluster_id
        WHERE ts.scored_at >= NOW() - INTERVAL '30 minutes'
          AND ts.velocity > 5 AND ts.status IN ('exploding','growing')
          AND tc.is_active = TRUE
        ORDER BY ts.velocity DESC LIMIT 20
    """))
    return [
        {
            "cluster_id": r[0], "opportunity_type": "velocity_spike",
            "title": f"Interest in '{clean_label(r[1])}' is growing {r[4]:.1f}x faster than usual",
            "description": (
                f"'{clean_label(r[1])}' is accelerating rapidly at {r[4]:.1f}x normal velocity. "
                f"With momentum at {r[5]:+.2f}, it is highly active across: {', '.join(r[6] or [])}."
            ),
            "competition_level": "high", "urgency_hours": 3,
            "target_region": "", "score": round(float(r[3]), 2),
        }
        for r in rows.fetchall()
    ]


async def detect_cross_platform_early(session: AsyncSession) -> list[dict]:
    rows = await session.execute(text("""
        SELECT tc.id, tc.label, tc.category, ts.trend_score, ts.velocity, ts.sources
        FROM trend_clusters tc
        JOIN trend_scores ts ON ts.cluster_id=tc.id
            AND ts.scored_at >= NOW() - INTERVAL '30 minutes'
        WHERE tc.is_active=TRUE
          AND 'youtube_rss' = ANY(ts.sources)
          AND NOT ('instagram' = ANY(ts.sources))
          AND NOT ('tiktok'    = ANY(ts.sources))
          AND ts.trend_score > 30
        ORDER BY ts.trend_score DESC LIMIT 15
    """))
    return [
        {
            "cluster_id": r[0], "opportunity_type": "cross_platform_early",
            "title": f"'{clean_label(r[1])}' is trending on YouTube but not yet on Instagram or TikTok",
            "description": (
                f"'{clean_label(r[1])}' is popular on YouTube (trend score {r[3]:.0f}) but hasn't appeared "
                f"on Instagram or TikTok yet. Historical cross-platform lag is 24–72 hours, creating a first-mover advantage."
            ),
            "competition_level": "low", "urgency_hours": 24,
            "target_region": "", "score": round(float(r[3]), 2),
        }
        for r in rows.fetchall()
    ]
