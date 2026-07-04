"""
Full Pipeline Runner — Restoration + Fresh Scraping + Processing + Clustering + Scoring

Steps:
  1. Restore content_items from existing raw_events (2,284 historical records)
  2. Generate SBERT embeddings for all content items
  3. Run HDBSCAN clusterer
  4. Run trend scorer
  5. Run opportunity detector
  6. Fresh scrape: all spiders via Redis stream
  7. Process new Redis stream events → content_items
  8. Re-embed, re-cluster, re-score fresh data
"""
import asyncio
import json
import math
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../services/collector"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../services/processor"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../services/clusterer"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../services/trend_engine"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../services/opportunity_engine"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../services/embedder"))

from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(__file__), "../.env"))

import redis as redis_sync
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

DB_URL = os.environ["DATABASE_URL"]
REDIS_URL = os.environ["REDIS_URL"]

engine = create_async_engine(DB_URL, pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def get_redis():
    return redis_sync.from_url(REDIS_URL, decode_responses=True,
                                socket_connect_timeout=5, socket_timeout=10)


def banner(text):
    print(f"\n{'='*60}")
    print(f"  {text}")
    print(f"{'='*60}")


# ─────────────────────────────────────────────────────────────────────
# STEP 1: Restore content_items from raw_events
# ─────────────────────────────────────────────────────────────────────
async def restore_from_raw_events():
    banner("STEP 1: Restoring content_items from raw_events")

    from cleaner import clean_html, build_text_for_embedding, extract_links_from_html
    from db import write_content_item, write_raw_event
    from extractor import detect_language_simple, extract_hashtags_from_text
    from normalizer import normalize_engagement
    from categorizer import auto_categorize, detect_audio
    from db import upsert_audio_trend
    from shared.models.event import RawEvent
    import re

    STOP_WORDS = {"the", "a", "an", "and", "or", "but", "in", "on", "at", "to", "for", "with", "by", "about", "against", "between", "into", "through", "during", "before", "after", "above", "below", "of", "to", "from", "up", "down", "is", "are", "was", "were", "be", "been", "being", "have", "has", "had", "having", "do", "does", "did", "doing", "would", "should", "could", "ought", "i", "you", "he", "she", "it", "we", "they", "this", "that", "these", "those", "am", "or", "as", "if", "while", "until", "than", "of", "at", "by", "for", "with", "about", "against", "between", "into", "through", "during", "before", "after", "above", "below", "to", "from", "up", "down", "in", "out", "on", "off", "over", "under", "again", "further", "then", "once", "this", "that", "these", "those", "here", "there", "when", "where", "why", "how", "all", "any", "both", "each", "few", "more", "most", "other", "some", "such", "no", "nor", "not", "only", "own", "same", "so", "than", "too", "very", "can", "will", "just", "should", "now"}

    def fast_extract_keywords(text: str, top_n: int = 8) -> list[str]:
        # Fast non-nlp keyword extraction
        words = re.findall(r'\b[a-zA-Z]{3,20}\b', text.lower())
        freq = {}
        for w in words:
            if w not in STOP_WORDS:
                freq[w] = freq.get(w, 0) + 1
        sorted_words = sorted(freq.items(), key=lambda x: x[1], reverse=True)
        return [w for w, _ in sorted_words[:top_n]]

    async with AsyncSessionLocal() as session:
        rows = await session.execute(text("""
            SELECT r.id::text, r.source, r.source_id, r.raw_json, r.fetched_at
            FROM raw_events r
            LEFT JOIN content_items c ON r.source = c.source AND r.source_id = c.source_id
            WHERE c.id IS NULL
            ORDER BY r.fetched_at ASC
        """))
        records = rows.fetchall()

    print(f"Found {len(records)} raw_events to process...", flush=True)
    processed = 0
    skipped = 0

    # Reuse one single connection session sequentially, committing in batches of 100
    async with AsyncSessionLocal() as db_session:
        content_items_batch = []
        audio_trends_batch = []
        for i, (raw_id, source, source_id, raw_json_data, fetched_at) in enumerate(records):
            if isinstance(raw_json_data, str):
                raw_json_data = json.loads(raw_json_data)

            # Build title and body from raw_json based on source
            title = ""
            body = ""
            if source == "github":
                title = raw_json_data.get("full_name") or ""
                body = raw_json_data.get("description") or ""
            elif source == "instagram":
                caption = raw_json_data.get("caption") or ""
                title = caption[:100]
                body = caption
            elif source == "tiktok":
                desc = raw_json_data.get("desc") or raw_json_data.get("description") or ""
                title = desc[:100]
                body = desc
            else:
                title = raw_json_data.get("title") or ""
                body = (
                    raw_json_data.get("body") or
                    raw_json_data.get("summary") or
                    raw_json_data.get("description") or
                    raw_json_data.get("text") or ""
                )

            title = title.strip()
            body = body.strip()
            url = (raw_json_data.get("url") or raw_json_data.get("link") or "").strip()
            author = (raw_json_data.get("by") or raw_json_data.get("author") or raw_json_data.get("creator") or "").strip()
            region = (raw_json_data.get("region") or raw_json_data.get("geo") or "").strip()
            content_type = raw_json_data.get("content_type", "article")
            engagement_raw = {
                k: v for k, v in raw_json_data.items()
                if k in ("score", "descendants", "stars", "gained", "votes", "views",
                         "traffic", "traffic_str", "use_count", "play_count", "like_count",
                         "share_count", "audio_name", "audio_id", "sound_name", "sound_id",
                         "usage_count", "authors", "video_count")
            }
            hashtags_raw = raw_json_data.get("hashtags", [])

            if not title:
                skipped += 1
                continue

            try:
                event = RawEvent(
                    source=source,
                    source_id=source_id,
                    title=title,
                    url=url,
                    body=body,
                    author=author,
                    region=region,
                    content_type=content_type,
                    engagement=engagement_raw,
                    hashtags=hashtags_raw if isinstance(hashtags_raw, list) else [],
                    published_at=fetched_at,
                    raw_json=raw_json_data,
                )
            except Exception:
                skipped += 1
                continue

            title_clean = event.title
            body_clean = clean_html(event.body)
            links = extract_links_from_html(event.body or "")
            text_for_nlp = build_text_for_embedding(title_clean, body_clean)
            language = detect_language_simple(text_for_nlp) or "en"
            all_keywords = fast_extract_keywords(text_for_nlp, top_n=10)
            body_hashtags = extract_hashtags_from_text(event.body or "")
            all_hashtags = list(set((event.hashtags or []) + body_hashtags))[:10]
            eng_normalized = normalize_engagement(event.source, event.engagement or {})
            category = auto_categorize(all_keywords, title_clean)
            audio_data = detect_audio(event.source, event.engagement or {})

            content_items_batch.append({
                "raw_event_id":          raw_id,
                "source":                event.source,
                "source_id":             event.source_id,
                "content_type":          event.content_type,
                "url":                   event.url[:2000] if event.url else "",
                "title":                 event.title[:500],
                "body_text":             event.body[:2000] if event.body else "",
                "author":                event.author[:200] if event.author else "",
                "language":              language,
                "region":                event.region or "",
                "engagement_raw":        json.dumps(event.engagement),
                "engagement_normalized": eng_normalized,
                "keywords":              all_keywords,
                "hashtags":              all_hashtags,
                "category":              category,
                "links":                 links,
                "published_at":          event.published_at,
            })

            if audio_data:
                audio_trends_batch.append({
                    "platform":   audio_data["platform"],
                    "audio_id":   audio_data["audio_id"],
                    "audio_name": audio_data["audio_name"],
                    "artist":     audio_data["artist"],
                    "use_count":  audio_data["use_count"],
                })

            if len(content_items_batch) >= 100:
                try:
                    await db_session.execute(
                        text("""
                            INSERT INTO content_items (
                                raw_event_id, source, source_id, content_type,
                                url, title, body_text, author,
                                language, region,
                                engagement_raw, engagement_normalized,
                                keywords, hashtags, category, links,
                                published_at, created_at
                            )
                            VALUES (
                                :raw_event_id, :source, :source_id, :content_type,
                                :url, :title, :body_text, :author,
                                :language, :region,
                                CAST(:engagement_raw AS jsonb), :engagement_normalized,
                                :keywords, :hashtags, :category, :links,
                                :published_at, NOW()
                            )
                            ON CONFLICT (source, source_id) DO UPDATE SET
                                engagement_raw        = EXCLUDED.engagement_raw,
                                engagement_normalized = EXCLUDED.engagement_normalized,
                                raw_event_id          = EXCLUDED.raw_event_id
                        """),
                        content_items_batch
                    )
                    processed += len(content_items_batch)
                    content_items_batch = []

                    if audio_trends_batch:
                        await db_session.execute(
                            text("""
                                INSERT INTO audio_trends (
                                    platform, audio_id, audio_name, artist, use_count, use_count_prev, updated_at
                                )
                                VALUES (
                                    :platform, :audio_id, :audio_name, :artist, :use_count, 0, NOW()
                                )
                                ON CONFLICT (platform, audio_id) DO UPDATE SET
                                    use_count_prev = audio_trends.use_count,
                                    use_count = :use_count,
                                    updated_at = NOW()
                            """),
                            audio_trends_batch
                        )
                        audio_trends_batch = []

                    await db_session.commit()
                    print(f"  Progress: {i+1}/{len(records)} processed...", flush=True)
                except Exception as batch_err:
                    print(f"  Batch insert error, falling back: {batch_err}")
                    await db_session.rollback()
                    # Fallback sequentially on batch error to not skip clean items
                    for item in content_items_batch:
                        try:
                            await db_session.execute(
                                text("""
                                    INSERT INTO content_items (
                                        raw_event_id, source, source_id, content_type,
                                        url, title, body_text, author,
                                        language, region,
                                        engagement_raw, engagement_normalized,
                                        keywords, hashtags, category, links,
                                        published_at, created_at
                                    )
                                    VALUES (
                                        :raw_event_id, :source, :source_id, :content_type,
                                        :url, :title, :body_text, :author,
                                        :language, :region,
                                        CAST(:engagement_raw AS jsonb), :engagement_normalized,
                                        :keywords, :hashtags, :category, :links,
                                        :published_at, NOW()
                                    )
                                    ON CONFLICT (source, source_id) DO UPDATE SET
                                        engagement_raw        = EXCLUDED.engagement_raw,
                                        engagement_normalized = EXCLUDED.engagement_normalized,
                                        raw_event_id          = EXCLUDED.raw_event_id
                                """),
                                item
                            )
                            processed += 1
                        except Exception:
                            skipped += 1
                    content_items_batch = []
                    audio_trends_batch = []
                    await db_session.commit()

        # Flush any remaining items in batches
        if content_items_batch:
            try:
                await db_session.execute(
                    text("""
                        INSERT INTO content_items (
                            raw_event_id, source, source_id, content_type,
                            url, title, body_text, author,
                            language, region,
                            engagement_raw, engagement_normalized,
                            keywords, hashtags, category, links,
                            published_at, created_at
                        )
                        VALUES (
                            :raw_event_id, :source, :source_id, :content_type,
                            :url, :title, :body_text, :author,
                            :language, :region,
                            CAST(:engagement_raw AS jsonb), :engagement_normalized,
                            :keywords, :hashtags, :category, :links,
                            :published_at, NOW()
                        )
                        ON CONFLICT (source, source_id) DO UPDATE SET
                            engagement_raw        = EXCLUDED.engagement_raw,
                            engagement_normalized = EXCLUDED.engagement_normalized,
                            raw_event_id          = EXCLUDED.raw_event_id
                    """),
                    content_items_batch
                )
                processed += len(content_items_batch)
            except Exception:
                pass

        if audio_trends_batch:
            try:
                await db_session.execute(
                    text("""
                        INSERT INTO audio_trends (
                            platform, audio_id, audio_name, artist, use_count, use_count_prev, updated_at
                        )
                        VALUES (
                            :platform, :audio_id, :audio_name, :artist, :use_count, 0, NOW()
                        )
                        ON CONFLICT (platform, audio_id) DO UPDATE SET
                            use_count_prev = audio_trends.use_count,
                            use_count = :use_count,
                            updated_at = NOW()
                    """),
                    audio_trends_batch
                )
            except Exception:
                pass

        await db_session.commit()

    print(f"\n✅ Restored {processed} content_items from {len(records)} raw_events ({skipped} skipped/dupes)", flush=True)
    return processed


# ─────────────────────────────────────────────────────────────────────
# STEP 2: Mark all items for embedding
# ─────────────────────────────────────────────────────────────────────
async def mark_for_embedding():
    banner("STEP 2: Marking content_items for embedding")
    async with AsyncSessionLocal() as session:
        result = await session.execute(text("""
            UPDATE content_items
            SET needs_embedding = TRUE
            WHERE embedding IS NULL
            RETURNING id
        """))
        count = len(result.fetchall())
        await session.commit()
    print(f"✅ Marked {count} items for embedding")
    return count


# ─────────────────────────────────────────────────────────────────────
# STEP 3: Generate SBERT embeddings
# ─────────────────────────────────────────────────────────────────────
async def generate_embeddings():
    banner("STEP 3: Generating SBERT embeddings")
    from sentence_transformers import SentenceTransformer

    print("Loading SBERT model all-MiniLM-L6-v2...")
    model = SentenceTransformer("all-MiniLM-L6-v2")
    print("Model loaded!")

    BATCH_SIZE = 64
    total_embedded = 0

    while True:
        async with AsyncSessionLocal() as session:
            rows = await session.execute(text("""
                SELECT id::text, title, body_text
                FROM content_items
                WHERE needs_embedding = TRUE AND embedding IS NULL
                ORDER BY created_at DESC
                LIMIT :batch
            """), {"batch": BATCH_SIZE})
            items = rows.fetchall()

        if not items:
            break

        ids = [r[0] for r in items]
        texts = [f"{r[1] or ''}. {r[1] or ''}. {(r[2] or '')[:400]}".strip() for r in items]

        vectors = model.encode(texts, batch_size=32, show_progress_bar=False, normalize_embeddings=True)

        batch_params = []
        for item_id, vec in zip(ids, vectors):
            vec_str = "[" + ",".join(f"{v:.6f}" for v in vec.tolist()) + "]"
            batch_params.append({"vec": vec_str, "id": item_id})

        async with AsyncSessionLocal() as session:
            await session.execute(text("""
                UPDATE content_items
                SET embedding = CAST(:vec AS vector),
                    embedding_model = 'all-MiniLM-L6-v2',
                    needs_embedding = FALSE
                WHERE id = CAST(:id AS uuid)
            """), batch_params)
            await session.commit()

        total_embedded += len(items)
        print(f"  Embedded {total_embedded} items so far...")

    print(f"✅ Generated embeddings for {total_embedded} items")
    return total_embedded


# ─────────────────────────────────────────────────────────────────────
# STEP 4: HDBSCAN Clustering
# ─────────────────────────────────────────────────────────────────────
async def run_clustering():
    banner("STEP 4: Running HDBSCAN Clustering")
    from clusterer import run_clustering_cycle
    await run_clustering_cycle()
    print("✅ Clustering complete")


# ─────────────────────────────────────────────────────────────────────
# STEP 5: Trend Scoring
# ─────────────────────────────────────────────────────────────────────
async def run_scoring():
    banner("STEP 5: Scoring Trends")
    from scorer import score_clusters, score_unclusterd_fallback
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as session:
        c = await score_clusters(session, now)
        u = await score_unclusterd_fallback(session, now)
    print(f"✅ Scored {c} cluster trends + {u} keyword fallback trends")
    return c + u


# ─────────────────────────────────────────────────────────────────────
# STEP 6: Opportunity Detection
# ─────────────────────────────────────────────────────────────────────
async def run_opportunities():
    banner("STEP 6: Detecting Opportunities")
    from engine import run_opportunity_cycle
    await run_opportunity_cycle()
    print("✅ Opportunities detected")


# ─────────────────────────────────────────────────────────────────────
# STEP 7: Fresh Scraping
# ─────────────────────────────────────────────────────────────────────
async def run_fresh_scraping(r_client):
    banner("STEP 7: Fresh Scraping All Spiders")

    from spiders.google_trends_spider import run_google_trends_spider
    from spiders.hackernews_spider import run_hackernews_spider
    from spiders.reddit_spider import run_reddit_spider
    from spiders.rss_spider import run_rss_spider
    from spiders.youtube_rss_spider import run_youtube_rss_spider
    from spiders.github_spider import run_github_spider
    from spiders.product_hunt_spider import run_product_hunt_spider
    from spiders.arxiv_spider import run_arxiv_spider
    from spiders.wikipedia_spider import run_wikipedia_spider
    from spiders.youtube_shorts_spider import run_youtube_shorts_spider
    from spiders.instagram_spider import run_instagram_spider
    from spiders.tiktok_spider import run_tiktok_spider
    from spiders.audio_tracker import run_audio_tracker

    spiders = [
        ("google_trends", run_google_trends_spider),
        ("instagram",     run_instagram_spider),
        ("tiktok",        run_tiktok_spider),
        ("youtube_shorts", run_youtube_shorts_spider),
        ("audio_tracker", run_audio_tracker),
    ]

    total_new = 0
    for name, fn in spiders:
        print(f"\n  🕷  Running {name}...")
        t0 = time.time()
        try:
            count = await fn(r_client)
            elapsed = time.time() - t0
            print(f"     ✅ {name}: {count} items in {elapsed:.1f}s")
            total_new += count
        except Exception as e:
            print(f"     ❌ {name} failed: {e}")

    print(f"\n✅ Fresh scraping done — {total_new} new events pushed to Redis stream")
    return total_new


# ─────────────────────────────────────────────────────────────────────
# STEP 8: Process Redis stream → content_items
# ─────────────────────────────────────────────────────────────────────
async def process_redis_stream(r_client):
    banner("STEP 8: Processing Redis Stream → content_items")
    from consumer import process_message

    # Ensure consumer group exists
    try:
        r_client.xgroup_create("raw_events", "processors", id="0", mkstream=True)
    except redis_sync.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    processed = 0
    batch_size = 50

    while True:
        messages = r_client.xreadgroup(
            groupname="processors",
            consumername="restore_worker",
            streams={"raw_events": ">"},
            count=batch_size,
            block=2000,
        )
        if not messages:
            break

        for _stream, msgs in messages:
            for msg_id, fields in msgs:
                success = await process_message(msg_id, fields)
                if success:
                    r_client.xack("raw_events", "processors", msg_id)
                    processed += 1

        if processed % 200 == 0 and processed > 0:
            print(f"  Processed {processed} events from stream...")

    print(f"✅ Processed {processed} new events from Redis stream into content_items")
    return processed


# ─────────────────────────────────────────────────────────────────────
# STEP 9: Print final DB stats
# ─────────────────────────────────────────────────────────────────────
async def print_final_stats():
    banner("FINAL DATABASE STATS")
    async with AsyncSessionLocal() as session:
        for tbl in ["raw_events", "content_items", "trend_clusters", "trend_scores", "opportunities", "audio_trends"]:
            try:
                res = await session.execute(text(f"SELECT COUNT(*) FROM {tbl}"))
                print(f"  {tbl:<20}: {res.scalar()} records")
            except Exception as e:
                print(f"  {tbl:<20}: ERROR — {e}")

        print("\n  Top 10 Trend Scores:")
        res = await session.execute(text("""
            SELECT label, trend_score, status, sources
            FROM trend_scores
            ORDER BY trend_score DESC
            LIMIT 10
        """))
        for row in res.fetchall():
            sources_str = ", ".join(row[3] or []) if row[3] else "—"
            print(f"    [{row[2]:10}] {row[1]:5.1f}  {row[0][:45]}  ({sources_str})")


# ─────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────
async def main():
    print("\n" + "="*60)
    print("  CREATORX — FULL END-TO-END PIPELINE RESTORE + REFRESH")
    print("="*60)

    # Verify Redis
    try:
        r_client = get_redis()
        r_client.ping()
        print("\n✅ Redis connected")
    except Exception as e:
        print(f"\n❌ Redis connection failed: {e}")
        return

    # Phase 1: Historical restoration
    await restore_from_raw_events()
    await mark_for_embedding()
    await generate_embeddings()
    await run_clustering()
    await run_scoring()
    await run_opportunities()

    # Phase 2: Fresh scraping
    await run_fresh_scraping(r_client)
    await process_redis_stream(r_client)

    # Phase 3: Re-embed + recluster + rescore fresh data
    banner("STEP 9: Re-embedding & Re-scoring fresh data")
    await mark_for_embedding()
    await generate_embeddings()
    await run_clustering()
    await run_scoring()
    await run_opportunities()

    # Final stats
    await print_final_stats()

    await engine.dispose()
    print("\n🎉 PIPELINE COMPLETE — your frontend is ready!\n")


if __name__ == "__main__":
    asyncio.run(main())
