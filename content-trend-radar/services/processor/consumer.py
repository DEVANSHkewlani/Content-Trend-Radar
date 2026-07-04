"""
Processor Service — Redis Stream consumer.

Reads from 'raw_events' stream (consumer group: 'processors').
Each message: clean → normalize → extract keywords → write to content_items.
XACK only after successful DB write — messages are retried on crash.
"""
import asyncio
import json
import os
import signal
import sys

import redis as redis_sync
import sentry_sdk
from dotenv import load_dotenv

# Load local environment first
load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), ".env"))

from cleaner import clean_html, build_text_for_embedding, extract_links_from_html
from db import AsyncSessionLocal, write_content_item, write_raw_event, upsert_audio_trend
from extractor import extract_keywords, extract_entities, detect_language_simple, extract_hashtags_from_text
from normalizer import normalize_engagement
from categorizer import auto_categorize, detect_audio
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("processor.consumer")

STREAM_NAME     = "raw_events"
CONSUMER_GROUP  = "processors"
CONSUMER_NAME   = os.getenv("CONSUMER_NAME", "processor_1")
BATCH_SIZE      = 10        # messages per XREADGROUP call
BLOCK_MS        = 5000      # block 5s waiting for new messages
PENDING_CHECK_INTERVAL = 60 # check pending (unacked) messages every 60s

# Init Sentry if DSN is set
if dsn := os.getenv("SENTRY_DSN"):
    sentry_sdk.init(dsn=dsn, traces_sample_rate=0.1)

redis_client = redis_sync.from_url(
    os.environ["REDIS_URL"],
    decode_responses=True,
    socket_connect_timeout=5,
    socket_timeout=10,
    retry_on_timeout=True,
)


async def process_message(message_id: str, fields: dict) -> bool:
    """
    Process a single Redis Stream message.
    Returns True on success (caller will XACK), False on failure (will retry).
    """
    try:
        event = RawEvent.from_stream_dict(fields)
    except Exception as e:
        # Malformed message — ack it anyway so it doesn't block the stream
        log.error(f"Cannot deserialize message {message_id}: {e}")
        return True

    # 1. Clean title & body HTML and extract outbound links
    title_clean = event.title
    body_clean = clean_html(event.body)
    links = extract_links_from_html(event.body or "")

    # Build text for NLP
    text_for_nlp = build_text_for_embedding(title_clean, body_clean)

    # 2. Language detection (simple heuristic)
    language = detect_language_simple(text_for_nlp) or event.language or "en"

    # 3. Keyword extraction using KeyBERT
    keywords = extract_keywords(text_for_nlp, top_n=8)

    # 4. Entity extraction using spaCy — merge entities into keywords
    entities = extract_entities(text_for_nlp)
    entity_words = []
    for ent_list in entities.values():
        entity_words.extend(ent_list[:3])  # top 3 per entity type
    all_keywords = list(dict.fromkeys(keywords + entity_words))[:12]  # dedup, cap at 12

    # 5. Hashtag extraction from body
    body_hashtags = extract_hashtags_from_text(event.body or "")
    all_hashtags = list(set((event.hashtags or []) + body_hashtags))[:10]

    # 6. Engagement normalization (0–1000 score)
    eng_normalized = normalize_engagement(event.source, event.engagement or {})

    # 7. Category auto-tagging
    category = auto_categorize(all_keywords, title_clean)

    # 8. Check for audio payloads
    audio_data = detect_audio(event.source, event.engagement or {})

    async with AsyncSessionLocal() as session:
        # Write to raw_events first
        r2_path = fields.get("r2_path", "")
        raw_id = await write_raw_event(session, event, r2_path)

        # Write to content_items (with category and links columns)
        item_id = await write_content_item(
            session=session,
            event=event,
            engagement_normalized=eng_normalized,
            keywords=all_keywords,
            language=language,
            category=category,
            links=links,
            raw_event_id=raw_id,
        )

        # Write/upsert to audio_trends table if audio details detected
        if audio_data:
            await upsert_audio_trend(
                session=session,
                platform=audio_data["platform"],
                audio_id=audio_data["audio_id"],
                audio_name=audio_data["audio_name"],
                artist=audio_data["artist"],
                use_count=audio_data["use_count"],
            )

    if item_id:
        log.info(
            f"Processed: {event.source}/{event.source_id[:40]} "
            f"category={category} links={len(links)} kw={all_keywords[:3]} eng={eng_normalized}",
        )
    # item_id is None if duplicate — that's fine, still XACK

    return True


async def process_pending_messages():
    """
    Check for messages that were claimed but never acknowledged.
    Re-claims messages pending > 60s.
    """
    try:
        pending = redis_client.xpending_range(
            STREAM_NAME, CONSUMER_GROUP,
            min="-", max="+", count=50,
        )
        reclaimed = 0
        for p in pending:
            if p["time_since_delivered"] > 60000:   # 60s
                msgs = redis_client.xclaim(
                    STREAM_NAME, CONSUMER_GROUP, CONSUMER_NAME,
                    min_idle_time=60000,
                    message_ids=[p["message_id"]],
                )
                for msg_id, fields in msgs:
                    success = await process_message(msg_id, fields)
                    if success:
                        redis_client.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
                        reclaimed += 1
        if reclaimed:
            log.info(f"Reclaimed and processed {reclaimed} pending messages")
    except Exception as e:
        log.error(f"Pending message check failed: {e}")


async def main():
    log.info(f"Processor consumer starting: {CONSUMER_NAME}")

    # Ensure consumer group exists
    try:
        redis_client.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
    except redis_sync.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    pending_check_counter = 0
    stop = asyncio.Event()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    log.info(f"Listening on stream '{STREAM_NAME}', group '{CONSUMER_GROUP}'")

    while not stop.is_set():
        # Check pending messages periodically
        pending_check_counter += 1
        if pending_check_counter >= PENDING_CHECK_INTERVAL:
            await process_pending_messages()
            pending_check_counter = 0

        # Read new messages
        try:
            messages = redis_client.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},   # ">" = only new, undelivered messages
                count=BATCH_SIZE,
                block=BLOCK_MS,
            )
        except redis_sync.exceptions.ConnectionError as e:
            log.error(f"Redis connection lost: {e} — retrying in 5s")
            await asyncio.sleep(5)
            continue
        except Exception as e:
            log.error(f"XREADGROUP error: {e}")
            await asyncio.sleep(2)
            continue

        if not messages:
            continue  # timeout — loop and check stop event

        for stream_name, stream_messages in messages:
            for message_id, fields in stream_messages:
                success = await process_message(message_id, fields)
                if success:
                    redis_client.xack(STREAM_NAME, CONSUMER_GROUP, message_id)

    log.info("Processor shutting down gracefully")


if __name__ == "__main__":
    asyncio.run(main())
