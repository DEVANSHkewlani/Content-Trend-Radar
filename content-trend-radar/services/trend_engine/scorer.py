"""
Trend Engine — Phase 2 (Cluster-Aware Scorer)

Primary: groups items by HDBSCAN cluster_id from trend_clusters.
Fallback: for items not yet embedded/clustered, uses Phase 1 keyword grouping.
         These get negative cluster_ids so they never collide with real clusters.

Also listens for the Redis 'cluster_updated' key to trigger immediate rescoring
after a new HDBSCAN cycle completes.
"""
import asyncio
import math
import os
import signal
from datetime import datetime, timedelta, timezone

import redis as redis_sync
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

# Load local environment first
load_dotenv()

from shared.logger import get_logger

log = get_logger("trend_engine.scorer")

engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

SCORE_INTERVAL_MINUTES = int(os.getenv("SCORE_INTERVAL_MINUTES", "15"))
WINDOW_HOURS = 48


def compute_trend_score(
    n_1h: int, n_24h_avg: float, n_1h_prev: int,
    engagement: float, n_sources: int,
) -> tuple[float, float, float, str]:
    avg_hourly = max(n_24h_avg / 24, 0.001)
    velocity   = n_1h / avg_hourly
    momentum   = velocity - (n_1h_prev / avg_hourly)
    eng_score  = math.log10(engagement + 1)
    diversity  = min(n_sources / 5, 1.0)
    raw = (velocity * 0.35 + momentum * 0.20 + eng_score * 0.25 + diversity * 0.20) \
          * (diversity * 0.5 + 0.5)
    score = round(min(raw * 100, 100.0), 2)
    status = ("exploding" if score > 80 else "growing" if score > 50 else
              "emerging"  if score > 20 else "declining" if momentum < -0.5 else "mature")
    return score, velocity, momentum, status


async def score_clusters(session: AsyncSession, now=None) -> int:
    if now is None:
        now = datetime.now(timezone.utc)
    hour_ago      = now - timedelta(hours=1)
    two_hours_ago = now - timedelta(hours=2)
    day_ago       = now - timedelta(hours=24)
    window_start  = now - timedelta(hours=WINDOW_HOURS)

    rows = await session.execute(text("""
        SELECT
            ci.cluster_id,
            tc.label,
            tc.category,
            COUNT(*)                                                           AS total,
            COUNT(*) FILTER (WHERE ci.created_at >= :hour_ago)               AS n_1h,
            COUNT(*) FILTER (WHERE ci.created_at >= :two_hours_ago
                               AND ci.created_at <  :hour_ago)               AS n_1h_prev,
            COUNT(*) FILTER (WHERE ci.created_at >= :day_ago)                AS n_24h,
            SUM(ci.engagement_normalized)                                     AS total_eng,
            COUNT(DISTINCT ci.source)                                         AS n_sources,
            ARRAY_AGG(DISTINCT ci.source)                                     AS sources
        FROM content_items ci
        JOIN trend_clusters tc ON tc.id = ci.cluster_id
        WHERE ci.created_at >= :window_start
          AND ci.cluster_id IS NOT NULL
          AND tc.is_active = TRUE
        GROUP BY ci.cluster_id, tc.label, tc.category
        HAVING COUNT(*) >= 1
        ORDER BY COUNT(*) DESC
        LIMIT 300
    """), {
        "window_start": window_start, "hour_ago": hour_ago,
        "two_hours_ago": two_hours_ago, "day_ago": day_ago,
    })

    scored = 0
    for row in rows.fetchall():
        cluster_id, label, _, total, n_1h, n_1h_prev, n_24h, eng, n_src, sources = row
        score, velocity, momentum, status = compute_trend_score(
            n_1h or 0, n_24h or 0, n_1h_prev or 0, float(eng or 0), n_src or 1
        )
        await session.execute(text("""
            INSERT INTO trend_scores
                (cluster_id, scored_at, item_count, engagement, velocity,
                 momentum, source_diversity, trend_score, status, label, sources)
            VALUES
                (:cid, :ts, :cnt, :eng, :vel, :mom, :div, :score, :status, :label, :sources)
            ON CONFLICT (cluster_id, scored_at) DO UPDATE SET
                trend_score=EXCLUDED.trend_score, status=EXCLUDED.status,
                item_count=EXCLUDED.item_count, velocity=EXCLUDED.velocity,
                momentum=EXCLUDED.momentum, source_diversity=EXCLUDED.source_diversity
        """), {
            "cid": cluster_id, "ts": now, "cnt": total, "eng": int(eng or 0),
            "vel": round(velocity, 4), "mom": round(momentum, 4),
            "div": round(n_src / 5, 4), "score": score, "status": status,
            "label": label or "unknown", "sources": sources or [],
        })
        scored += 1
    await session.commit()
    return scored


FALLBACK_STOPWORDS = {
    'the', 'a', 'an', 'and', 'or', 'but', 'in', 'on', 'at', 'to', 'for', 'with', 'by', 'about',
    'against', 'between', 'into', 'through', 'during', 'before', 'after', 'above', 'below', 'of',
    'from', 'up', 'down', 'is', 'are', 'was', 'were', 'be', 'been', 'being', 'have', 'has', 'had',
    'having', 'do', 'does', 'did', 'doing', 'would', 'should', 'could', 'ought', 'i', 'you', 'he',
    'she', 'it', 'we', 'they', 'this', 'that', 'these', 'those', 'am', 'or', 'as', 'if', 'while',
    'until', 'than', 'of', 'at', 'by', 'for', 'with', 'about', 'against', 'between', 'into',
    'through', 'during', 'before', 'after', 'above', 'below', 'to', 'from', 'up', 'down', 'in',
    'out', 'on', 'off', 'over', 'under', 'again', 'further', 'then', 'once', 'here', 'there',
    'when', 'where', 'why', 'how', 'all', 'any', 'both', 'each', 'few', 'more', 'most', 'other',
    'some', 'such', 'no', 'nor', 'not', 'only', 'own', 'same', 'so', 'than', 'too', 'very', 'can',
    'will', 'just', 'should', 'now', 'your', 'what', 'new', 'video', 'built', 'data', 'link',
    'using', 'like', 'make', 'made', 'get', 'one', 'two', 'see', 'look', 'show', 'showcasing',
    'trending', 'viral', 'shorts', 'reels', 'tiktok', 'post', 'share', 'follow', 'comment',
    'subscribe', 'bio', 'photos', 'photo', 'pics', 'image', 'images', 'music', 'sound', 'song',
    'track', 'open', 'source', 'code', 'agents', 'agent', 'claude', 'our', 'them', 'their',
    'theyre', 'im', 'ive', 'id', 'youre', 'cant', 'wont', 'dont', 'doesnt', 'isnt', 'arent',
    'wasnt', 'werent', 'hasnt', 'havent', 'hadnt', 'wouldnt', 'shouldnt', 'couldnt', 'who',
    'whose', 'which', 'whom', 'this', 'these', 'those', 'that', 'with', 'without', 'within',
    'about', 'above', 'across', 'after', 'afterwards', 'again', 'against', 'all', 'almost',
    'alone', 'along', 'already', 'also', 'although', 'always', 'am', 'among', 'amongst',
    'amoungst', 'amount', 'an', 'and', 'another', 'any', 'anyhow', 'anyone', 'anything',
    'anyway', 'anywhere', 'are', 'around', 'as', 'at', 'back', 'be', 'became', 'because',
    'become', 'becomes', 'becoming', 'been', 'before', 'beforehand', 'behind', 'being',
    'below', 'beside', 'besides', 'between', 'beyond', 'bill', 'both', 'bottom', 'but',
    'by', 'call', 'can', 'cannot', 'cant', 'co', 'con', 'could', 'couldnt', 'cry', 'de',
    'describe', 'detail', 'do', 'done', 'down', 'due', 'during', 'each', 'eg', 'eight',
    'either', 'else', 'elsewhere', 'empty', 'enough', 'etc', 'even', 'ever',
    'every', 'everyone', 'everything', 'everywhere', 'except', 'few', 'fifteen', 'fifty',
    'fill', 'find', 'fire', 'first', 'five', 'for', 'former', 'formerly', 'forty', 'found',
    'four', 'from', 'front', 'full', 'further', 'get', 'give', 'go', 'had', 'has', 'hasnt',
    'have', 'he', 'hence', 'her', 'here', 'hereafter', 'hereby', 'herein', 'hereupon',
    'hers', 'herself', 'him', 'himself', 'his', 'how', 'however', 'hundred', 'i', 'ie',
    'if', 'in', 'inc', 'indeed', 'interest', 'into', 'is', 'it', 'its', 'itself', 'keep',
    'last', 'latter', 'latterly', 'least', 'less', 'ltd', 'made', 'many', 'may', 'me',
    'meanwhile', 'might', 'mill', 'mine', 'more', 'moreover', 'most', 'mostly', 'move',
    'much', 'must', 'my', 'myself', 'name', 'namely', 'neither', 'never', 'nevertheless',
    'next', 'nine', 'no', 'nobody', 'none', 'noone', 'nor', 'not', 'nothing', 'now',
    'nowhere', 'of', 'off', 'often', 'on', 'once', 'one', 'only', 'onto', 'or', 'other',
    'others', 'otherwise', 'our', 'ours', 'ourselves', 'out', 'over', 'own', 'part',
    'per', 'perhaps', 'please', 'put', 'rather', 're', 'same', 'see', 'seem', 'seemed',
    'seeming', 'seems', 'serious', 'several', 'she', 'should', 'show', 'side', 'since',
    'sincere', 'six', 'sixty', 'so', 'some', 'somehow', 'someone', 'something', 'sometime',
    'sometimes', 'somewhere', 'still', 'such', 'system', 'take', 'ten', 'than', 'that',
    'the', 'their', 'them', 'themselves', 'then', 'thence', 'there', 'thereafter',
    'thereby', 'therein', 'thereupon', 'these', 'they', 'thick', 'thin', 'third', 'this',
    'those', 'though', 'three', 'through', 'throughout', 'thru', 'thus', 'to', 'together',
    'too', 'top', 'toward', 'towards', 'twenty', 'two', 'un', 'under', 'until', 'up',
    'upon', 'us', 'very', 'via', 'was', 'we', 'well', 'were', 'what', 'whatever', 'when',
    'whence', 'whenever', 'where', 'whereafter', 'whereas', 'whereby', 'wherein',
    'whereupon', 'wherever', 'whether', 'which', 'while', 'whither', 'who', 'whoever',
    'whole', 'whom', 'whose', 'why', 'will', 'with', 'within', 'without', 'would',
    'yet', 'you', 'your', 'yours', 'yourself', 'yourselves'
}


async def score_unclusterd_fallback(session: AsyncSession, now=None) -> int:
    """Phase 1 keyword grouping for items not yet assigned a cluster."""
    if now is None:
        now = datetime.now(timezone.utc)
    hour_ago      = now - timedelta(hours=1)
    two_hours_ago = now - timedelta(hours=2)
    day_ago       = now - timedelta(hours=24)
    window_start  = now - timedelta(hours=WINDOW_HOURS)

    rows = await session.execute(text("""
        SELECT kw,
            COUNT(*)                                                           AS total,
            COUNT(*) FILTER (WHERE created_at >= :hour_ago)                  AS n_1h,
            COUNT(*) FILTER (WHERE created_at >= :two_hours_ago
                               AND created_at <  :hour_ago)                  AS n_1h_prev,
            COUNT(*) FILTER (WHERE created_at >= :day_ago)                   AS n_24h,
            SUM(engagement_normalized)                                        AS eng,
            COUNT(DISTINCT source)                                            AS n_src,
            ARRAY_AGG(DISTINCT source)                                       AS sources
        FROM content_items, UNNEST(keywords) AS kw
        WHERE cluster_id IS NULL AND created_at >= :window_start
        GROUP BY kw
        HAVING COUNT(*) >= 3
        ORDER BY COUNT(*) DESC
        LIMIT 100
    """), {
        "window_start": window_start, "hour_ago": hour_ago,
        "two_hours_ago": two_hours_ago, "day_ago": day_ago,
    })

    scored = 0
    for row in rows.fetchall():
        kw, total, n_1h, n_1h_prev, n_24h, eng, n_src, sources = row
        if not kw or kw.lower().strip() in FALLBACK_STOPWORDS or len(kw.strip()) < 3:
            continue
        fake_cid = -(abs(hash(kw)) % 999999)  # stable negative ID
        score, velocity, momentum, status = compute_trend_score(
            n_1h or 0, n_24h or 0, n_1h_prev or 0, float(eng or 0), n_src or 1
        )
        await session.execute(text("""
            INSERT INTO trend_scores
                (cluster_id, scored_at, item_count, engagement, velocity,
                 momentum, source_diversity, trend_score, status, label, sources)
            VALUES
                (:cid, :ts, :cnt, :eng, :vel, :mom, :div, :score, :status, :label, :sources)
            ON CONFLICT (cluster_id, scored_at) DO NOTHING
        """), {
            "cid": fake_cid, "ts": now, "cnt": total,
            "eng": int(eng or 0), "vel": round(velocity, 4), "mom": round(momentum, 4),
            "div": round(n_src / 5, 4), "score": score, "status": status,
            "label": kw, "sources": sources or [],
        })
        scored += 1
    await session.commit()
    return scored


def check_cluster_signal() -> bool:
    try:
        r = redis_sync.from_url(os.environ["REDIS_URL"], decode_responses=True)
        return r.getdel("cluster_updated") is not None
    except Exception:
        return False


async def run_scoring_cycle():
    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as session:
        c = await score_clusters(session, now)
        u = await score_unclusterd_fallback(session, now)
    log.info(f"Scored: {c} cluster trends + {u} keyword fallback trends")


async def main():
    log.info(f"Trend engine starting — scoring every {SCORE_INTERVAL_MINUTES} min")
    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(run_scoring_cycle, IntervalTrigger(minutes=SCORE_INTERVAL_MINUTES))
    scheduler.start()
    await run_scoring_cycle()

    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    while not stop.is_set():
        await asyncio.sleep(60)
        if check_cluster_signal():
            log.info("Cluster signal received — rescoring immediately")
            await run_scoring_cycle()

    scheduler.shutdown()
    await engine.dispose()
    log.info("Trend engine shutdown")


if __name__ == "__main__":
    asyncio.run(main())
