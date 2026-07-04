"""
Database operations for the processor service.
Writes processed events to content_items and audio_trends.
Uses async SQLAlchemy.
"""
from __future__ import annotations
import os
import json

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("processor.db")

engine = create_async_engine(
    os.environ["DATABASE_URL"],
    pool_size=5,
    max_overflow=2,
    pool_pre_ping=True,
)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def write_content_item(
    session: AsyncSession,
    event: RawEvent,
    engagement_normalized: int,
    keywords: list[str],
    language: str,
    category: str,
    links: list[str],
    raw_event_id: str | None = None,
) -> str | None:
    """
    Insert or ignore a content item.
    Uses ON CONFLICT DO NOTHING — idempotent, safe to call twice.
    Returns the UUID of the inserted row, or None if it already existed.
    """
    try:
        result = await session.execute(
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
                RETURNING id::text
            """),
            {
                "raw_event_id":          raw_event_id,
                "source":                event.source,
                "source_id":             event.source_id,
                "content_type":          event.content_type,
                "url":                   event.url[:2000] if event.url else "",
                "title":                 event.title[:500],
                "body_text":             event.body[:2000] if event.body else "",
                "author":                event.author[:200] if event.author else "",
                "language":              language,
                "region":                event.region or "",
                "engagement_raw":        str(json.dumps(event.engagement)),
                "engagement_normalized": engagement_normalized,
                "keywords":              keywords,
                "hashtags":              event.hashtags or [],
                "category":              category,
                "links":                 links,
                "published_at":          event.published_at,
            }
        )
        row = result.fetchone()
        await session.commit()
        return row[0] if row else None   # None = already existed (ON CONFLICT)
    except Exception as e:
        await session.rollback()
        log.error(f"DB write failed for {event.source}/{event.source_id}: {e}")
        return None


async def write_raw_event(session: AsyncSession, event: RawEvent, r2_path: str = "") -> str | None:
    """
    Archive raw event to raw_events table.
    Returns UUID string or None on conflict/error.
    """
    try:
        result = await session.execute(
            text("""
                INSERT INTO raw_events (source, source_id, content_hash, raw_json, r2_path)
                VALUES (:source, :source_id, :content_hash, CAST(:raw_json AS jsonb), :r2_path)
                ON CONFLICT (content_hash) DO NOTHING
                RETURNING id::text
            """),
            {
                "source":       event.source,
                "source_id":    event.source_id,
                "content_hash": event.content_hash,
                "raw_json":     json.dumps(event.raw_json, default=str),
                "r2_path":      r2_path,
            }
        )
        row = result.fetchone()
        await session.commit()
        return row[0] if row else None
    except Exception as e:
        await session.rollback()
        log.error(f"raw_events write failed: {e}")
        return None


async def upsert_audio_trend(
    session: AsyncSession,
    platform: str,
    audio_id: str,
    audio_name: str,
    artist: str,
    use_count: int,
) -> bool:
    """
    Insert or update audio trends in Neon.
    On update: use_count_prev is updated to the previous value of use_count.
    """
    try:
        # PostgreSQL UPSERT with EXCLUDED handling matching unique constraint UNIQUE(audio_name, platform, region)
        await session.execute(
            text("""
                INSERT INTO audio_trends (
                    platform, audio_name, artist, use_count, use_count_prev, region, last_seen_at
                )
                VALUES (
                    :platform, :audio_name, :artist, :use_count, 0, 'US', NOW()
                )
                ON CONFLICT (audio_name, platform, region) DO UPDATE SET
                    use_count_prev = audio_trends.use_count,
                    use_count = :use_count,
                    last_seen_at = NOW()
            """),
            {
                "platform":   platform,
                "audio_name": audio_name,
                "artist":     artist,
                "use_count":  use_count,
            }
        )
        await session.commit()
        return True
    except Exception as e:
        await session.rollback()
        log.error(f"Audio trends upsert failed for {platform}/{audio_name}: {e}")
        return False
