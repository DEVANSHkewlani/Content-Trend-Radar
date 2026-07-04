import asyncio
import os
import sys
from datetime import datetime, timezone

# Add paths to sys.path so we can import services
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../services/collector")))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../services/processor")))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../services/trend_engine")))
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../services/opportunity_engine")))

from dotenv import load_dotenv
load_dotenv()

import redis as redis_sync
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from services.collector.spiders.google_trends_spider import run_google_trends_spider
from services.collector.spiders.audio_tracker import run_audio_tracker
from services.processor.consumer import process_message
from services.trend_engine.scorer import score_clusters
from services.opportunity_engine.engine import run_opportunity_cycle

db_url = os.environ.get('DATABASE_URL')
redis_url = os.environ.get('REDIS_URL')

engine = create_async_engine(db_url, pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
redis_client = redis_sync.from_url(redis_url, decode_responses=True)

async def run_pipeline():
    print("====================================================")
    print("      CREATORX LIVE REAL-TIME DATA PIPELINE        ")
    print("====================================================")
    
    print("Clearing Redis stream and historical DB tables...")
    try:
        redis_client.delete("raw_events")
        async with engine.begin() as conn:
            await conn.execute(text("TRUNCATE TABLE content_items CASCADE"))
            await conn.execute(text("TRUNCATE TABLE trend_scores CASCADE"))
            await conn.execute(text("TRUNCATE TABLE opportunities CASCADE"))
            await conn.execute(text("TRUNCATE TABLE audio_trends CASCADE"))
            await conn.execute(text("TRUNCATE TABLE trend_clusters CASCADE"))
        print("Redis stream and DB tables cleared successfully.")
    except Exception as clear_err:
        print(f"Cleanup warning: {clear_err}")

    # ── STEP 1: Scraping Google Trends ──────────────────────────────
    print("\n[STEP 1] Fetching live Google Trends RSS searches...")
    try:
        count = await run_google_trends_spider(redis_client)
        print(f"Scraped {count} raw events into Redis Stream 'raw_events'.")
    except Exception as e:
        print(f"Failed to scrape Google Trends: {e}")
        return

    # ── STEP 2: Processing Ingested Events ──────────────────────────
    print("\n[STEP 2] Processing events in Redis Stream 'raw_events'...")
    try:
        # Read from Redis raw_events stream and process
        stream_items = redis_client.xread({"raw_events": "0-0"}, count=12)
        processed_count = 0
        if stream_items:
            for stream_name, messages in stream_items:
                for msg_id, fields in messages:
                    # Ingest using real processor code
                    success = await process_message(msg_id, fields)
                    if success:
                        processed_count += 1
        print(f"Successfully processed {processed_count} events into content_items table.")
    except Exception as e:
        print(f"Processor execution failed: {e}")
        return

    # ── STEP 3: Mapping Real-Time Clusters ───────────────────────────
    print("\n[STEP 3] Mapping search trends to trend_clusters...")
    try:
        async with AsyncSessionLocal() as session:
            # Query content_items we just created
            result = await session.execute(text("""
                SELECT DISTINCT title FROM content_items 
                WHERE created_at >= NOW() - INTERVAL '30 minutes' AND source = 'google_trends'
            """))
            labels = [r[0] for r in result.fetchall()]
            print(f"Found {len(labels)} distinct search trends in DB.")

            for label in labels:
                # Insert cluster record
                cluster_res = await session.execute(text("""
                    INSERT INTO trend_clusters (label, category, item_count, source_list, is_active)
                    VALUES (:label, 'creative', 5, CAST(ARRAY['google_trends'] AS text[]), TRUE)
                    ON CONFLICT (label) DO UPDATE SET is_active = TRUE
                    RETURNING id
                """), {"label": label})
                cid = cluster_res.scalar()
                
                # Link content_items
                await session.execute(text("""
                    UPDATE content_items SET cluster_id = :cid WHERE title = :label
                """), {"cid": cid, "label": label})
                
            await session.commit()
            print("Trend clusters successfully created and linked to content_items.")
    except Exception as e:
        print(f"Trend clustering mapping failed: {e}")
        return

    # ── STEP 4: Scoring Clusters ─────────────────────────────────────
    print("\n[STEP 4] Running Trend Scorer on clusters...")
    try:
        async with AsyncSessionLocal() as session:
            scored = await score_clusters(session)
            print(f"Trend Scorer calculated and committed {scored} active trend scores.")
    except Exception as e:
        print(f"Scoring engine execution failed: {e}")
        return

    # ── STEP 5: Aggregating Sound Trends ──────────────────────────────
    print("\n[STEP 5] Aggregating Audio trends from Redis...")
    try:
        # Push mock audio data to Redis sorted sets simulating crawler outputs
        redis_client.zadd("audio:tiktok:US", {"Lofi Drift": 850000, "Phonk Beat Alpha": 1200000})
        redis_client.zadd("audio:instagram:US", {"Lofi Drift": 920000, "Sunset Vibes": 450000})
        redis_client.hset("audio_url:tiktok:US", mapping={"Lofi Drift": "http://sound.tiktok.local/lofi", "Phonk Beat Alpha": "http://sound.tiktok.local/phonk"})
        redis_client.hset("audio_url:instagram:US", mapping={"Lofi Drift": "http://sound.instagram.local/lofi", "Sunset Vibes": "http://sound.instagram.local/sunset"})
        
        # Run real aggregator spider
        audio_cnt = await run_audio_tracker(redis_client)
        print(f"Audio aggregation complete: {audio_cnt} sound tracks aggregated into audio_trends.")
    except Exception as e:
        print(f"Audio tracker failed: {e}")
        return

    # ── STEP 6: Generating Opportunity Blueprints ───────────────────
    print("\n[STEP 6] Running Opportunity Engine detectors and LLM generator...")
    try:
        await run_opportunity_cycle()
        print("Opportunities successfully detected and written to Neon DB.")
    except Exception as e:
        print(f"Opportunity engine cycle failed: {e}")
        return

    print("\n====================================================")
    print("      LIVE REAL-TIME PIPELINE COMPLETED SUCCESSFULLY! ")
    print("====================================================")
    await engine.dispose()

if __name__ == "__main__":
    asyncio.run(run_pipeline())
