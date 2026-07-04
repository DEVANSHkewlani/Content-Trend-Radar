"""
Main entrypoint for the Collector service.
APScheduler runs each spider on its configured interval.
Redis and DB connections are created once and passed to spiders.

Spider schedule:
  hackernews    — every 30 min
  reddit        — every 10 min
  rss           — every 30 min
  youtube_rss   — every 60 min
  google_trends — every 120 min
  github        — every 360 min (6 hr)
  product_hunt  — every 240 min (4 hr)
  arxiv         — every 360 min (6 hr)
  wikipedia     — every 1440 min (daily)
"""
import asyncio
import os
import signal
import sys
from datetime import datetime, timezone

from dotenv import load_dotenv
load_dotenv()

import redis as redis_sync
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger

# Import all spiders
from spiders.hackernews_spider import run_hackernews_spider
from spiders.reddit_spider import run_reddit_spider
from spiders.rss_spider import run_rss_spider
from spiders.youtube_rss_spider import run_youtube_rss_spider
from spiders.google_trends_spider import run_google_trends_spider
from spiders.github_spider import run_github_spider
from spiders.product_hunt_spider import run_product_hunt_spider
from spiders.arxiv_spider import run_arxiv_spider
from spiders.wikipedia_spider import run_wikipedia_spider
from spiders.instagram_spider import run_instagram_spider
from spiders.tiktok_spider import run_tiktok_spider
from spiders.audio_tracker import run_audio_tracker
from spiders.youtube_shorts_spider import run_youtube_shorts_spider
from spiders.pinterest_spider import run_pinterest_spider
from spiders.stackoverflow_spider import run_stackoverflow_spider
from spiders.nitter_spider import run_nitter_spider


log = get_logger("collector.scheduler")

# ── Database ─────────────────────────────────────────────────────────────────
engine = create_async_engine(
    os.environ["DATABASE_URL"],
    pool_size=5,
    max_overflow=2,
    pool_pre_ping=True,
)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

# ── Redis ─────────────────────────────────────────────────────────────────────
redis_client = redis_sync.from_url(
    os.environ["REDIS_URL"],
    decode_responses=True,
    socket_connect_timeout=5,
    socket_timeout=5,
    retry_on_timeout=True,
)

# ── Ensure Redis Stream + consumer group exist ───────────────────────────────
def init_redis_stream():
    try:
        redis_client.xgroup_create("raw_events", "processors", id="0", mkstream=True)
        log.info("Redis Stream 'raw_events' and consumer group created")
    except redis_sync.exceptions.ResponseError as e:
        if "BUSYGROUP" in str(e):
            log.info("Redis Stream consumer group already exists")
        else:
            raise


async def update_health(source: str, items: int, status: str = "ok", error: str = ""):
    """Update pipeline_health table after each spider run."""
    async with AsyncSessionLocal() as session:
        await session.execute(
            text("""
                UPDATE pipeline_health
                SET last_run_at   = NOW(),
                    items_fetched = :items,
                    status        = :status,
                    error_msg     = :error,
                    updated_at    = NOW()
                WHERE source = :source
            """),
            {"source": source, "items": items, "status": status, "error": error}
        )
        await session.commit()


async def run_spider(name: str, fn, *args):
    """
    Wrapper that runs a spider function and updates pipeline health.
    Catches all exceptions so one spider failure never crashes the scheduler.
    """
    log.info(f"Spider starting: {name}")
    start = datetime.now(timezone.utc)
    try:
        count = await fn(*args)
        elapsed = (datetime.now(timezone.utc) - start).total_seconds()
        log.info(f"Spider done: {name} — {count} items in {elapsed:.1f}s")
        await update_health(name, count, "ok")
    except Exception as e:
        elapsed = (datetime.now(timezone.utc) - start).total_seconds()
        log.error(f"Spider failed: {name} — {e} (after {elapsed:.1f}s)")
        await update_health(name, 0, "error", str(e)[:500])


async def main():
    init_redis_stream()

    scheduler = AsyncIOScheduler(timezone="UTC")

    # Each job is wrapped in run_spider() for health tracking + error isolation
    scheduler.add_job(run_spider, IntervalTrigger(minutes=30),  args=["hackernews", run_hackernews_spider, redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=10),  args=["reddit",      run_reddit_spider,     redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=30),  args=["rss",         run_rss_spider,        redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=60),  args=["youtube_rss", run_youtube_rss_spider,redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=120), args=["google_trends",run_google_trends_spider, redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=360), args=["github",       run_github_spider,     redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=240), args=["product_hunt", run_product_hunt_spider, redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=360), args=["arxiv",        run_arxiv_spider,      redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=1440),args=["wikipedia",    run_wikipedia_spider,  redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=60),  args=["instagram",     run_instagram_spider,  redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=90),  args=["tiktok",        run_tiktok_spider,     redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=360), args=["audio_tracker", run_audio_tracker,     redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=60),  args=["youtube_shorts", run_youtube_shorts_spider, redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=1440), args=["pinterest",     run_pinterest_spider,     redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=120),  args=["stackoverflow", run_stackoverflow_spider, redis_client])
    scheduler.add_job(run_spider, IntervalTrigger(minutes=30),   args=["nitter",        run_nitter_spider,        redis_client])

    scheduler.start()
    log.info("Collector scheduler started — all spiders scheduled")

    # Run all spiders once immediately on startup
    log.info("Running all spiders once on startup...")
    tasks = [
        run_spider("hackernews",    run_hackernews_spider,    redis_client),
        run_spider("reddit",        run_reddit_spider,        redis_client),
        run_spider("rss",           run_rss_spider,           redis_client),
        run_spider("youtube_rss",   run_youtube_rss_spider,   redis_client),
        run_spider("google_trends", run_google_trends_spider, redis_client),
        run_spider("github",        run_github_spider,        redis_client),
        run_spider("product_hunt",  run_product_hunt_spider,  redis_client),
        run_spider("arxiv",         run_arxiv_spider,         redis_client),
        run_spider("wikipedia",     run_wikipedia_spider,     redis_client),
        run_spider("youtube_shorts",run_youtube_shorts_spider, redis_client),
        run_spider("instagram",     run_instagram_spider,      redis_client),
        run_spider("tiktok",        run_tiktok_spider,         redis_client),
        run_spider("audio_tracker", run_audio_tracker,         redis_client),
        run_spider("pinterest",     run_pinterest_spider,     redis_client),
        run_spider("stackoverflow", run_stackoverflow_spider, redis_client),
        run_spider("nitter",        run_nitter_spider,        redis_client),
    ]
    await asyncio.gather(*tasks, return_exceptions=True)
    log.info("Initial spider run complete")

    # Keep running until SIGTERM/SIGINT
    loop = asyncio.get_event_loop()
    stop_event = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)
    await stop_event.wait()

    scheduler.shutdown()
    await engine.dispose()
    log.info("Collector shutdown complete")


if __name__ == "__main__":
    asyncio.run(main())
