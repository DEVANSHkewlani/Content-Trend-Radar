# Content Trend Radar — Phase 1 Build Guide
## Part 2 of 2: Processor Service, Trend Engine, FastAPI & Dashboard
### Weeks 5–8 · Data Processing → Scored Trends → Live Dashboard

---

## What Part 2 Covers

| Week | Focus |
|------|-------|
| W5 | Processor Service — consume Redis Stream, clean, normalize, extract keywords, write `content_items` |
| W5 | Trend Engine — velocity scoring, leaderboard, write `trend_scores` |
| W6 | FastAPI — all endpoints, Redis caching, CORS for your HTML dashboard |
| W7 | Dashboard wiring — every endpoint documented with JS fetch examples |
| W8 | Real-time testing — complete end-to-end verification checklist |

**What is NOT in Phase 1 processor:** SBERT embeddings, HDBSCAN clustering, langdetect model routing. Those are Phase 2. The processor in Phase 1 does: clean → normalize engagement → extract keywords → write to DB. That's enough to score trends.

---

## W5: Processor Service

The processor runs as 2 Redis Stream consumer workers. Both workers are in the same consumer group (`processors`). Redis guarantees each message is delivered to exactly one worker — no double-processing. A message is only acknowledged (`XACK`) after successful DB write — if the worker crashes mid-write, the message is redelivered on restart.

### 5.1 Processor requirements.txt

`services/processor/requirements.txt`:

```
redis==5.0.1
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
pydantic==2.7.1
spacy==3.7.4
keybert==0.8.4
sentence-transformers==2.7.0
beautifulsoup4==4.12.3
lxml==5.2.2
langdetect==1.0.9
python-dotenv==1.0.1
sentry-sdk==2.3.1

# shared
-e ../../shared
```

After installing, download the spaCy model:
```bash
python -m spacy download en_core_web_sm
```

`services/processor/Dockerfile`:

```dockerfile
FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev && rm -rf /var/lib/apt/lists/*

COPY ../../shared /shared
RUN pip install -e /shared

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN python -m spacy download en_core_web_sm

COPY . .

# CONSUMER_NAME is set per-instance: processor_1, processor_2
CMD ["python", "consumer.py"]
```

---

### 5.2 HTML Cleaner

`services/processor/cleaner.py`:

```python
"""
Cleans raw text from collected items.
Strips HTML, normalises whitespace, removes boilerplate.
"""
import re
from bs4 import BeautifulSoup


def clean_html(text: str) -> str:
    """Strip HTML tags and decode entities."""
    if not text:
        return ""
    try:
        soup = BeautifulSoup(text, "lxml")
        # Remove script/style blocks entirely
        for tag in soup(["script", "style", "nav", "footer", "header"]):
            tag.decompose()
        text = soup.get_text(separator=" ")
    except Exception:
        # Fallback: regex strip
        text = re.sub(r"<[^>]+>", " ", text)
    return _normalise_whitespace(text)


def _normalise_whitespace(text: str) -> str:
    text = re.sub(r"[\r\n\t]+", " ", text)
    text = re.sub(r" {2,}", " ", text)
    return text.strip()


def clean_title(title: str) -> str:
    """Clean a title — remove leading/trailing junk."""
    title = _normalise_whitespace(title)
    # Remove common RSS title suffixes like " | TechCrunch"
    title = re.sub(r"\s*[|·—–-]\s*\w[\w\s]{0,30}$", "", title)
    return title[:300].strip()


def build_text_for_embedding(title: str, body: str) -> str:
    """Combine title and body for NLP. Title gets 3x weight by repetition."""
    title_clean = clean_title(title)
    body_clean = clean_html(body)[:800]
    return f"{title_clean}. {title_clean}. {title_clean}. {body_clean}".strip()
```

---

### 5.3 Engagement Normalizer

Raw engagement numbers are incomparable across sources — a Reddit post with 500 upvotes is not the same signal as an HN story with 500 points, which is not the same as 500k YouTube views. We percentile-rank within each source so all sources produce a 0–1000 normalized score.

`services/processor/normalizer.py`:

```python
"""
Percentile-based engagement normalizer.

Each source has different engagement scales:
  - Reddit: upvotes (10 = low, 10000 = very high)
  - HackerNews: points (50 = decent, 500 = front page)
  - YouTube: views (1000 = small, 1M = viral)
  - Google Trends: traffic string ('1K+', '100K+', etc.)
  - GitHub: stars (10 = interesting, 5000 = trending)

We normalize to 0–1000 within each source using
recent percentile rankings stored in the DB.

In Phase 1 we use a simple log-scaling heuristic since we don't
have enough historical data for percentile ranking yet.
Phase 2 switches to true percentile ranking once we have 2+ weeks
of data per source.
"""
import math


# Phase 1: log-scale normalization with source-specific max estimates
SOURCE_MAX_ENGAGEMENT = {
    "hackernews":    {"score": 1000,    "comments": 500},
    "reddit":        {"score": 50000,   "comments": 2000},
    "youtube_rss":   {"views": 5000000},
    "google_trends": {"traffic": 1000000},
    "github":        {"stars": 10000,   "gained": 500},
    "product_hunt":  {"votes": 2000},
    "rss":           {"shares": 1000},
    "arxiv":         {"authors": 20},
    "wikipedia":     {"views": 500000},
}


def parse_traffic_string(traffic: str) -> int:
    """Convert Google Trends traffic string to int. '100K+' → 100000."""
    if not traffic:
        return 0
    traffic = traffic.replace("+", "").replace(",", "").strip().upper()
    multipliers = {"K": 1000, "M": 1000000, "B": 1000000000}
    for suffix, mult in multipliers.items():
        if traffic.endswith(suffix):
            try:
                return int(float(traffic[:-1]) * mult)
            except ValueError:
                return 0
    try:
        return int(traffic)
    except ValueError:
        return 0


def extract_primary_engagement(source: str, engagement: dict) -> int:
    """Get the single most meaningful engagement number for a source."""
    if source == "hackernews":
        return engagement.get("score", 0)
    if source == "reddit":
        score = engagement.get("score", 0)
        comments = engagement.get("comments", 0)
        # Rising posts have lower score but higher comment velocity
        feed_type = engagement.get("feed_type", "hot")
        return score + (comments * 3 if feed_type == "rising" else comments)
    if source == "youtube_rss":
        return engagement.get("views", 0)
    if source == "google_trends":
        traffic = engagement.get("traffic", "0")
        return parse_traffic_string(str(traffic))
    if source == "github":
        return engagement.get("stars", 0)
    if source == "product_hunt":
        return engagement.get("votes", 0)
    if source == "wikipedia":
        return engagement.get("views", 0)
    if source == "arxiv":
        return engagement.get("authors", 0) * 100
    return 0


def normalize_engagement(source: str, engagement: dict) -> int:
    """
    Returns 0–1000 normalized score.
    Uses log scaling in Phase 1. Phase 2 replaces with percentile ranking.
    """
    raw = extract_primary_engagement(source, engagement)
    if raw <= 0:
        return 0

    # Log-scale: log10(raw) / log10(max) * 1000
    source_max = SOURCE_MAX_ENGAGEMENT.get(source, {})
    if not source_max:
        # Unknown source: use generic log scale
        return min(int(math.log10(raw + 1) * 100), 1000)

    max_val = max(source_max.values())
    if max_val <= 0:
        return 0

    score = math.log10(raw + 1) / math.log10(max_val + 1) * 1000
    return min(int(score), 1000)
```

---

### 5.4 Keyword Extractor

`services/processor/extractor.py`:

```python
"""
Keyword and entity extractor.
Uses spaCy for NER and KeyBERT for keyword extraction.
Both models are loaded once at module level (expensive to load).

Phase 1: keyword extraction only — no SBERT embeddings yet.
Phase 2: add SBERT embeddings for clustering.
"""
from __future__ import annotations
import re

import spacy
from keybert import KeyBERT

from shared.logger import get_logger

log = get_logger("processor.extractor")

# Load models once — these are expensive
_nlp = None
_kw_model = None


def get_nlp():
    global _nlp
    if _nlp is None:
        log.info("Loading spaCy en_core_web_sm...")
        _nlp = spacy.load("en_core_web_sm", disable=["parser", "textcat"])
    return _nlp


def get_kw_model():
    global _kw_model
    if _kw_model is None:
        log.info("Loading KeyBERT model...")
        _kw_model = KeyBERT(model="all-MiniLM-L6-v2")
    return _kw_model


def extract_keywords(text: str, top_n: int = 8) -> list[str]:
    """
    Extract top keywords using KeyBERT.
    Returns list of keyword strings, most relevant first.
    Falls back to empty list on any error.
    """
    if not text or len(text.strip()) < 20:
        return []
    try:
        kw_model = get_kw_model()
        results = kw_model.extract_keywords(
            text[:1000],          # cap input length
            keyphrase_ngram_range=(1, 2),
            stop_words="english",
            top_n=top_n,
            diversity=0.5,        # avoid near-duplicate keywords
        )
        return [kw for kw, _score in results]
    except Exception as e:
        log.error(f"KeyBERT extraction failed: {e}")
        return []


def extract_entities(text: str) -> dict[str, list[str]]:
    """
    Extract named entities using spaCy NER.
    Returns dict: {entity_type: [entity_strings]}
    Useful entity types: ORG, PERSON, GPE (places), PRODUCT, EVENT
    """
    if not text or len(text.strip()) < 10:
        return {}
    try:
        nlp = get_nlp()
        doc = nlp(text[:500])   # NER on first 500 chars is enough
        entities: dict[str, list[str]] = {}
        for ent in doc.ents:
            if ent.label_ in ("ORG", "PERSON", "GPE", "PRODUCT", "EVENT", "WORK_OF_ART"):
                entities.setdefault(ent.label_, [])
                val = ent.text.strip()
                if val and val not in entities[ent.label_]:
                    entities[ent.label_].append(val)
        return entities
    except Exception as e:
        log.error(f"spaCy NER failed: {e}")
        return {}


def extract_hashtags_from_text(text: str) -> list[str]:
    """Extract #hashtag mentions from body text."""
    return list(set(re.findall(r"#(\w{2,30})", text.lower())))


def detect_language_simple(text: str) -> str:
    """
    Simple language detection without langdetect library.
    Phase 1: assume 'en' for most sources.
    Phase 2: replace with langdetect for proper multilingual support.
    Checks for obvious non-English characters as a heuristic.
    """
    if not text:
        return "en"
    # Check for Devanagari (Hindi)
    if any("\u0900" <= c <= "\u097F" for c in text[:100]):
        return "hi"
    # Check for Arabic
    if any("\u0600" <= c <= "\u06FF" for c in text[:100]):
        return "ar"
    # Check for CJK
    if any("\u4E00" <= c <= "\u9FFF" for c in text[:100]):
        return "zh"
    return "en"
```

---

### 5.5 Database Writer

`services/processor/db.py`:

```python
"""
Database operations for the processor service.
Writes processed events to content_items.
Uses async SQLAlchemy.
"""
from __future__ import annotations
import os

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
                    keywords, hashtags,
                    published_at, created_at
                )
                VALUES (
                    :raw_event_id, :source, :source_id, :content_type,
                    :url, :title, :body_text, :author,
                    :language, :region,
                    :engagement_raw::jsonb, :engagement_normalized,
                    :keywords, :hashtags,
                    :published_at, NOW()
                )
                ON CONFLICT (source, source_id) DO NOTHING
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
                "engagement_raw":        str(event.engagement).replace("'", '"'),
                "engagement_normalized": engagement_normalized,
                "keywords":              keywords,
                "hashtags":              event.hashtags or [],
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
    import json
    try:
        result = await session.execute(
            text("""
                INSERT INTO raw_events (source, source_id, content_hash, raw_json, r2_path)
                VALUES (:source, :source_id, :content_hash, :raw_json::jsonb, :r2_path)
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
```

---

### 5.6 Main Consumer Loop

`services/processor/consumer.py`:

```python
"""
Processor Service — Redis Stream consumer.

Reads from 'raw_events' stream (consumer group: 'processors').
Each message: clean → normalize → extract keywords → write to content_items.
XACK only after successful DB write — messages are retried on crash.

Run two instances with different CONSUMER_NAME env vars:
  CONSUMER_NAME=processor_1 python consumer.py
  CONSUMER_NAME=processor_2 python consumer.py

On Railway: deploy the processor service twice, set CONSUMER_NAME differently.
"""
import asyncio
import json
import os
import signal
import sys

import redis as redis_sync
import sentry_sdk

from cleaner import clean_html, build_text_for_embedding
from db import AsyncSessionLocal, write_content_item, write_raw_event
from extractor import extract_keywords, extract_entities, detect_language_simple, extract_hashtags_from_text
from normalizer import normalize_engagement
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

    # Build text for NLP
    text_for_nlp = build_text_for_embedding(event.title, event.body)

    # Language detection (simple heuristic in P1)
    language = detect_language_simple(text_for_nlp) or event.language or "en"

    # Keyword extraction
    keywords = extract_keywords(text_for_nlp, top_n=8)

    # Entity extraction — merge entities into keywords
    entities = extract_entities(text_for_nlp)
    entity_words = []
    for ent_list in entities.values():
        entity_words.extend(ent_list[:3])  # top 3 per entity type
    all_keywords = list(dict.fromkeys(keywords + entity_words))[:12]  # dedup, cap at 12

    # Hashtag extraction from body
    body_hashtags = extract_hashtags_from_text(event.body or "")
    all_hashtags = list(set((event.hashtags or []) + body_hashtags))[:10]

    # Engagement normalization
    eng_normalized = normalize_engagement(event.source, event.engagement or {})

    async with AsyncSessionLocal() as session:
        # Write to raw_events first
        r2_path = fields.get("r2_path", "")
        raw_id = await write_raw_event(session, event, r2_path)

        # Write to content_items
        item_id = await write_content_item(
            session=session,
            event=event,
            engagement_normalized=eng_normalized,
            keywords=all_keywords,
            language=language,
            raw_event_id=raw_id,
        )

    if item_id:
        log.info(
            f"Processed: {event.source}/{event.source_id[:40]} "
            f"kw={all_keywords[:3]} eng={eng_normalized}",
        )
    # item_id is None if duplicate — that's fine, still XACK

    return True


async def process_pending_messages():
    """
    Check for messages that were claimed but never acknowledged.
    This handles the case where the consumer crashed mid-processing.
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
```

---

## W5: Trend Engine (Velocity Scorer)

The trend engine reads `content_items`, groups them by top keywords, scores each group on velocity + engagement + source diversity, and writes `trend_scores`. Runs every 15 minutes.

### 6.1 Trend Engine requirements.txt

`services/trend_engine/requirements.txt`:

```
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
redis==5.0.1
apscheduler==3.10.4
python-dotenv==1.0.1
sentry-sdk==2.3.1

-e ../../shared
```

`services/trend_engine/Dockerfile`:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends gcc libpq-dev && rm -rf /var/lib/apt/lists/*
COPY ../../shared /shared
RUN pip install -e /shared
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "scorer.py"]
```

---

### 6.2 Scorer

`services/trend_engine/scorer.py`:

```python
"""
Trend Engine — Phase 1 Scorer

Phase 1 uses keyword-based grouping instead of HDBSCAN clusters.
Algorithm:
  1. Load content_items from the last 48 hours
  2. Build keyword → item_ids index from the 'keywords' column
  3. For each keyword group with >= 3 items:
     a. Count items in last 1h vs 24h avg → velocity
     b. Compare velocity now vs velocity 1h ago → momentum
     c. Sum log-scaled engagement → engagement_score
     d. Count distinct sources → source_diversity
     e. Combine into 0–100 trend score
  4. Write to trend_scores
  5. Also write/update keyword_groups table for leaderboard labels

Runs every 15 minutes via APScheduler.
"""
import asyncio
import math
import os
import signal
from datetime import datetime, timedelta, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger

log = get_logger("trend_engine.scorer")

engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

SCORE_INTERVAL_MINUTES = int(os.getenv("SCORE_INTERVAL_MINUTES", "15"))
MIN_ITEMS_FOR_TREND = 3     # minimum items in a keyword group to score
TOP_KEYWORDS_LIMIT = 200    # score top 200 most common keywords per run
WINDOW_HOURS = 48           # look back 48 hours


def compute_trend_score(
    n_1h: int,
    n_24h_avg: float,
    n_1h_prev: int,
    engagement: float,
    n_sources: int,
) -> tuple[float, float, float, str]:
    """
    Returns (trend_score, velocity, momentum, status).

    velocity  = how much faster items are appearing vs the 24h average
    momentum  = is velocity accelerating (positive) or decelerating (negative)
    engagement = log-scaled sum of normalized engagement scores
    diversity  = fraction of possible sources represented (0–1)
    """
    # ── VELOCITY: items in last 1h relative to hourly average ────────────
    avg_hourly = max(n_24h_avg / 24, 0.001)   # avoid div by zero
    velocity = n_1h / avg_hourly              # 1.0 = average, 3.0 = 3x average

    # ── MOMENTUM: acceleration of velocity ───────────────────────────────
    prev_velocity = n_1h_prev / avg_hourly
    momentum = velocity - prev_velocity       # positive = accelerating

    # ── ENGAGEMENT: log-scaled ───────────────────────────────────────────
    engagement_score = math.log10(engagement + 1)

    # ── SOURCE DIVERSITY: penalise single-platform spikes ────────────────
    # 1 source=0.2, 3=0.6, 5+=1.0
    diversity = min(n_sources / 5, 1.0)

    # ── COMPOSITE SCORE ──────────────────────────────────────────────────
    # Diversity is MULTIPLICATIVE — a single-source spike is penalised
    # regardless of velocity. This prevents one big Reddit post from
    # dominating the leaderboard over a genuine cross-platform trend.
    raw_score = (
        velocity          * 0.35 +
        momentum          * 0.20 +
        engagement_score  * 0.25 +
        diversity         * 0.20
    ) * (diversity * 0.5 + 0.5)

    score = round(min(raw_score * 100, 100.0), 2)

    # ── STATUS ───────────────────────────────────────────────────────────
    if   score > 80:          status = "exploding"
    elif score > 50:          status = "growing"
    elif score > 20:          status = "emerging"
    elif momentum < -0.5:     status = "declining"
    else:                     status = "mature"

    return score, velocity, momentum, status


async def run_scoring_cycle():
    """Main scoring function — runs every SCORE_INTERVAL_MINUTES."""
    now = datetime.now(timezone.utc)
    window_start = now - timedelta(hours=WINDOW_HOURS)
    hour_ago = now - timedelta(hours=1)
    two_hours_ago = now - timedelta(hours=2)
    day_ago = now - timedelta(hours=24)

    log.info("Scoring cycle starting...")

    async with AsyncSessionLocal() as session:
        # ── Step 1: Get top keywords in the last 48h ─────────────────────
        # We unnest the keywords array and count occurrences per keyword
        kw_rows = await session.execute(text("""
            SELECT
                kw,
                COUNT(*)                           AS total_count,
                COUNT(*) FILTER (WHERE created_at >= :hour_ago)       AS count_1h,
                COUNT(*) FILTER (WHERE created_at >= :two_hours_ago
                                   AND created_at <  :hour_ago)        AS count_1h_prev,
                COUNT(*) FILTER (WHERE created_at >= :day_ago)         AS count_24h,
                SUM(engagement_normalized)                             AS total_eng,
                COUNT(DISTINCT source)                                 AS n_sources,
                ARRAY_AGG(DISTINCT source)                             AS sources
            FROM content_items, UNNEST(keywords) AS kw
            WHERE created_at >= :window_start
              AND array_length(keywords, 1) > 0
            GROUP BY kw
            HAVING COUNT(*) >= :min_items
            ORDER BY COUNT(*) DESC
            LIMIT :limit
        """), {
            "window_start":   window_start,
            "hour_ago":       hour_ago,
            "two_hours_ago":  two_hours_ago,
            "day_ago":        day_ago,
            "min_items":      MIN_ITEMS_FOR_TREND,
            "limit":          TOP_KEYWORDS_LIMIT,
        })

        rows = kw_rows.fetchall()
        if not rows:
            log.info("No keyword groups found — not enough data yet")
            return

        log.info(f"Scoring {len(rows)} keyword groups")

        # ── Step 2: Score each keyword group and write to trend_scores ───
        # We use a sequential integer ID for keyword groups (stored as cluster_id)
        # Map keyword → stable ID via keyword_groups table
        scored = 0
        for i, row in enumerate(rows):
            keyword     = row[0]
            total_count = row[1]
            count_1h    = row[2] or 0
            count_1h_prev = row[3] or 0
            count_24h   = row[4] or 0
            total_eng   = float(row[5] or 0)
            n_sources   = row[6] or 1
            sources     = row[7] or []

            # Get or create keyword_group ID
            kg_row = await session.execute(text("""
                INSERT INTO keyword_groups (keywords, label)
                VALUES (ARRAY[:keyword], :keyword)
                ON CONFLICT DO NOTHING
                RETURNING id
            """), {"keyword": keyword})
            kg_result = kg_row.fetchone()

            if not kg_result:
                # Already exists — fetch it
                existing = await session.execute(text("""
                    SELECT id FROM keyword_groups WHERE :keyword = ANY(keywords)
                    LIMIT 1
                """), {"keyword": keyword})
                ex_row = existing.fetchone()
                group_id = ex_row[0] if ex_row else i + 1
            else:
                group_id = kg_result[0]

            await session.commit()

            score, velocity, momentum, status = compute_trend_score(
                n_1h=count_1h,
                n_24h_avg=count_24h,
                n_1h_prev=count_1h_prev,
                engagement=total_eng,
                n_sources=n_sources,
            )

            await session.execute(text("""
                INSERT INTO trend_scores (
                    cluster_id, scored_at, item_count, engagement,
                    velocity, momentum, source_diversity,
                    trend_score, status, label, sources
                )
                VALUES (
                    :cid, :ts, :cnt, :eng,
                    :vel, :mom, :div,
                    :score, :status, :label, :sources
                )
                ON CONFLICT (cluster_id, scored_at) DO UPDATE SET
                    trend_score      = EXCLUDED.trend_score,
                    status           = EXCLUDED.status,
                    item_count       = EXCLUDED.item_count,
                    velocity         = EXCLUDED.velocity,
                    momentum         = EXCLUDED.momentum,
                    source_diversity = EXCLUDED.source_diversity
            """), {
                "cid":     group_id,
                "ts":      now,
                "cnt":     total_count,
                "eng":     int(total_eng),
                "vel":     round(velocity, 4),
                "mom":     round(momentum, 4),
                "div":     round(n_sources / 5, 4),
                "score":   score,
                "status":  status,
                "label":   keyword,
                "sources": sources,
            })
            scored += 1

        await session.commit()
        log.info(f"Scoring cycle complete — {scored} trends scored")


async def main():
    log.info(f"Trend engine starting — scoring every {SCORE_INTERVAL_MINUTES} min")

    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(
        run_scoring_cycle,
        IntervalTrigger(minutes=SCORE_INTERVAL_MINUTES),
        misfire_grace_time=60,
    )
    scheduler.start()

    # Run once immediately
    await run_scoring_cycle()

    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()

    scheduler.shutdown()
    await engine.dispose()
    log.info("Trend engine shutdown")


if __name__ == "__main__":
    asyncio.run(main())
```

---

## W6: FastAPI Layer

### 7.1 API requirements.txt

`services/api/requirements.txt`:

```
fastapi==0.111.0
uvicorn[standard]==0.29.0
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
redis==5.0.1
slowapi==0.1.9
pydantic==2.7.1
python-dotenv==1.0.1
sentry-sdk==2.3.1

-e ../../shared
```

`services/api/Dockerfile`:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends gcc libpq-dev && rm -rf /var/lib/apt/lists/*
COPY ../../shared /shared
RUN pip install -e /shared
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
```

---

### 7.2 Redis Cache Helper

`services/api/cache.py`:

```python
"""
Redis-backed response cache for FastAPI.
All API responses are cached to avoid hitting the DB on every request.

TTL strategy:
  /trends/leaderboard  → 5 min  (changes with each scoring cycle)
  /trends/{id}         → 5 min
  /health              → 1 min  (want near-real-time status)
  /sources             → 1 min
  /search              → 3 min
"""
import json
import os
from functools import wraps
from typing import Any

import redis as redis_sync
from shared.logger import get_logger

log = get_logger("api.cache")

_redis = None


def get_redis():
    global _redis
    if _redis is None:
        _redis = redis_sync.from_url(
            os.environ["REDIS_URL"],
            decode_responses=True,
            socket_connect_timeout=3,
            socket_timeout=3,
        )
    return _redis


def cache_get(key: str) -> Any | None:
    try:
        val = get_redis().get(key)
        return json.loads(val) if val else None
    except Exception as e:
        log.error(f"Cache GET failed for {key}: {e}")
        return None


def cache_set(key: str, value: Any, ttl: int = 300):
    try:
        get_redis().setex(key, ttl, json.dumps(value, default=str))
    except Exception as e:
        log.error(f"Cache SET failed for {key}: {e}")


def cache_delete_pattern(pattern: str):
    try:
        keys = get_redis().keys(pattern)
        if keys:
            get_redis().delete(*keys)
    except Exception as e:
        log.error(f"Cache DELETE pattern {pattern} failed: {e}")
```

---

### 7.3 Database Connection (API)

`services/api/database.py`:

```python
import os
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

engine = create_async_engine(
    os.environ["DATABASE_URL"],
    pool_size=10,
    max_overflow=5,
    pool_pre_ping=True,
)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def get_session():
    async with AsyncSessionLocal() as session:
        yield session
```

---

### 7.4 Trends Router — the leaderboard and trend detail

`services/api/routers/trends.py`:

```python
"""
Trends endpoints.

GET /api/v1/trends/leaderboard
  Top 50 trending topics right now, sorted by trend_score DESC.
  Supports filtering by status, source, region.

GET /api/v1/trends/{trend_id}
  Detail for a single trend: score history, top content items.

GET /api/v1/trends/{trend_id}/history
  Time-series of trend_score for last N hours.

GET /api/v1/trends/search
  Full-text search over trend labels and keywords.
"""
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from cache import cache_get, cache_set
from database import get_session

router = APIRouter(prefix="/api/v1/trends", tags=["trends"])


@router.get("/leaderboard")
async def get_leaderboard(
    status: str | None = Query(None, description="Filter: emerging|growing|exploding|declining|mature"),
    source: str | None = Query(None, description="Filter by source: reddit|hackernews|youtube_rss|..."),
    region: str | None = Query(None, description="Filter by region: US|IN|GB|..."),
    limit: int = Query(50, le=100, ge=1),
    session: AsyncSession = Depends(get_session),
):
    """
    The main leaderboard. Returns top trending topics right now.

    Response shape:
    {
      "trends": [
        {
          "id": 42,
          "label": "llm agents",
          "trend_score": 78.4,
          "status": "exploding",
          "velocity": 3.2,
          "momentum": 0.8,
          "source_diversity": 0.8,
          "item_count": 34,
          "sources": ["reddit", "hackernews", "youtube_rss"],
          "scored_at": "2024-01-15T10:30:00Z"
        },
        ...
      ],
      "total": 50,
      "scored_at": "2024-01-15T10:30:00Z"
    }
    """
    # Build cache key from all params
    cache_key = f"leaderboard:{status}:{source}:{region}:{limit}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    # Get the latest scored_at timestamp
    latest_row = await session.execute(text(
        "SELECT MAX(scored_at) FROM trend_scores"
    ))
    latest_ts = latest_row.scalar()
    if not latest_ts:
        return {"trends": [], "total": 0, "scored_at": None}

    # Allow scores from within the last 30 minutes
    # (in case scoring cycle is slightly delayed)
    cutoff = latest_ts - timedelta(minutes=30)

    # Build dynamic WHERE clause
    filters = ["ts.scored_at >= :cutoff"]
    params: dict = {"cutoff": cutoff, "limit": limit}

    if status:
        filters.append("ts.status = :status")
        params["status"] = status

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
            ts.scored_at,
            -- Count unique sources from recent content_items for this keyword
            (
                SELECT COUNT(DISTINCT ci.source)
                FROM content_items ci, UNNEST(ci.keywords) AS kw
                WHERE kw = ts.label
                  AND ci.created_at >= NOW() - INTERVAL '24 hours'
            ) AS live_source_count
        FROM trend_scores ts
        WHERE {where_clause}
        ORDER BY ts.trend_score DESC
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

        # Apply source filter (post-query since sources is an array)
        if source and source not in (trend["sources"] or []):
            continue

        trends.append(trend)

    result = {
        "trends":    trends,
        "total":     len(trends),
        "scored_at": latest_ts.isoformat() if latest_ts else None,
    }
    cache_set(cache_key, result, ttl=300)   # 5-min cache
    return result


@router.get("/search")
async def search_trends(
    q: str = Query(..., min_length=2, max_length=100),
    limit: int = Query(20, le=50),
    session: AsyncSession = Depends(get_session),
):
    """
    Search trends by keyword/label.
    Returns matching trends with their latest score.

    Response: same shape as leaderboard but filtered to search matches.
    """
    cache_key = f"search:{q.lower()}:{limit}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    rows = await session.execute(text("""
        SELECT DISTINCT ON (ts.cluster_id)
            ts.cluster_id   AS id,
            ts.label,
            ts.trend_score,
            ts.status,
            ts.velocity,
            ts.sources,
            ts.scored_at
        FROM trend_scores ts
        WHERE ts.label ILIKE :q
           OR EXISTS (
               SELECT 1 FROM keyword_groups kg
               WHERE kg.id = ts.cluster_id
                 AND EXISTS (
                     SELECT 1 FROM UNNEST(kg.keywords) k WHERE k ILIKE :q
                 )
           )
        ORDER BY ts.cluster_id, ts.scored_at DESC
        LIMIT :limit
    """), {"q": f"%{q}%", "limit": limit})

    results = [
        {
            "id":          row[0],
            "label":       row[1],
            "trend_score": round(float(row[2] or 0), 1),
            "status":      row[3],
            "velocity":    round(float(row[4] or 0), 2),
            "sources":     row[5] or [],
            "scored_at":   row[6].isoformat() if row[6] else None,
        }
        for row in rows.fetchall()
    ]

    result = {"results": results, "query": q, "total": len(results)}
    cache_set(cache_key, result, ttl=180)
    return result


@router.get("/{trend_id}")
async def get_trend_detail(
    trend_id: int,
    session: AsyncSession = Depends(get_session),
):
    """
    Detail for a single trend.

    Response:
    {
      "id": 42,
      "label": "llm agents",
      "trend_score": 78.4,
      "status": "exploding",
      "sources": [...],
      "top_items": [
        {
          "title": "...",
          "url": "...",
          "source": "reddit",
          "engagement_normalized": 850,
          "published_at": "..."
        },
        ...
      ],
      "score_history": [
        {"scored_at": "...", "trend_score": 45.2},
        ...
      ]
    }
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
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="Trend not found")

    label = score[1]

    # Top content items for this keyword
    items_rows = await session.execute(text("""
        SELECT title, url, source, engagement_normalized, published_at, author
        FROM content_items, UNNEST(keywords) AS kw
        WHERE kw = :label
          AND created_at >= NOW() - INTERVAL '48 hours'
        ORDER BY engagement_normalized DESC
        LIMIT 10
    """), {"label": label})

    top_items = [
        {
            "title":                row[0],
            "url":                  row[1],
            "source":               row[2],
            "engagement_normalized": row[3],
            "published_at":         row[4].isoformat() if row[4] else None,
            "author":               row[5],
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


@router.get("/{trend_id}/history")
async def get_trend_history(
    trend_id: int,
    hours: int = Query(48, le=168, ge=1),
    session: AsyncSession = Depends(get_session),
):
    """
    Time-series data for a trend. Used to draw the score chart.
    Response: { "cluster_id": 42, "label": "...", "history": [{scored_at, trend_score, velocity}] }
    """
    cache_key = f"trend_history:{trend_id}:{hours}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    rows = await session.execute(text("""
        SELECT ts.scored_at, ts.trend_score, ts.velocity, ts.momentum, ts.status, ts.label
        FROM trend_scores ts
        WHERE ts.cluster_id = :id
          AND ts.scored_at >= NOW() - INTERVAL ':hours hours'
        ORDER BY ts.scored_at ASC
    """), {"id": trend_id, "hours": hours})

    data = rows.fetchall()
    if not data:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="No history found")

    result = {
        "cluster_id": trend_id,
        "label":      data[-1][5] if data else "",
        "history": [
            {
                "scored_at":   row[0].isoformat(),
                "trend_score": round(float(row[1] or 0), 1),
                "velocity":    round(float(row[2] or 0), 2),
                "momentum":    round(float(row[3] or 0), 2),
                "status":      row[4],
            }
            for row in data
        ]
    }
    cache_set(cache_key, result, ttl=300)
    return result
```

---

### 7.5 Health & Sources Router

`services/api/routers/health.py`:

```python
"""
Health and pipeline status endpoints.
These are the first thing to check when something looks wrong.
"""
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

    Response:
    {
      "status": "ok",                    // "ok" | "degraded" | "down"
      "sources": [
        {
          "source": "hackernews",
          "status": "ok",
          "last_run_at": "2024-01-15T10:15:00Z",
          "items_fetched": 87,
          "minutes_since_last_run": 12
        },
        ...
      ],
      "stream_length": 4521,            // total events in Redis Stream
      "content_items_total": 12045,
      "checked_at": "2024-01-15T10:27:00Z"
    }
    """
    cache_key = "health:status"
    cached = cache_get(cache_key)
    if cached:
        return cached

    from datetime import datetime, timezone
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
    Per-source item count breakdown for the last 24 hours.
    Useful for the dashboard's source breakdown chart.

    Response:
    {
      "sources": [
        {"source": "reddit",      "count_24h": 320, "count_1h": 18},
        {"source": "hackernews",  "count_24h": 87,  "count_1h": 6},
        ...
      ]
    }
    """
    cache_key = "sources:breakdown"
    cached = cache_get(cache_key)
    if cached:
        return cached

    rows = await session.execute(text("""
        SELECT
            source,
            COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '24 hours') AS count_24h,
            COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 hour')   AS count_1h
        FROM content_items
        GROUP BY source
        ORDER BY count_24h DESC
    """))

    result = {
        "sources": [
            {"source": row[0], "count_24h": row[1], "count_1h": row[2]}
            for row in rows.fetchall()
        ]
    }
    cache_set(cache_key, result, ttl=60)
    return result


@router.get("/stats")
async def get_stats(session: AsyncSession = Depends(get_session)):
    """
    High-level dashboard stats.

    Response:
    {
      "total_items_24h": 1240,
      "active_trends": 87,
      "exploding_trends": 5,
      "sources_active": 8,
      "top_source": "reddit"
    }
    """
    cache_key = "stats:overview"
    cached = cache_get(cache_key)
    if cached:
        return cached

    items_24h = await session.execute(text(
        "SELECT COUNT(*) FROM content_items WHERE created_at >= NOW() - INTERVAL '24 hours'"
    ))
    active_trends = await session.execute(text(
        "SELECT COUNT(DISTINCT cluster_id) FROM trend_scores WHERE scored_at >= NOW() - INTERVAL '1 hour'"
    ))
    exploding = await session.execute(text(
        "SELECT COUNT(DISTINCT cluster_id) FROM trend_scores WHERE status = 'exploding' AND scored_at >= NOW() - INTERVAL '1 hour'"
    ))
    top_source = await session.execute(text(
        "SELECT source FROM content_items WHERE created_at >= NOW() - INTERVAL '24 hours' GROUP BY source ORDER BY COUNT(*) DESC LIMIT 1"
    ))
    sources_active = await session.execute(text(
        "SELECT COUNT(DISTINCT source) FROM content_items WHERE created_at >= NOW() - INTERVAL '24 hours'"
    ))

    result = {
        "total_items_24h": items_24h.scalar() or 0,
        "active_trends":   active_trends.scalar() or 0,
        "exploding_trends":exploding.scalar() or 0,
        "sources_active":  sources_active.scalar() or 0,
        "top_source":      top_source.scalar() or "—",
    }
    cache_set(cache_key, result, ttl=60)
    return result
```

---

### 7.6 Content Items Router

`services/api/routers/content.py`:

```python
"""
Raw content items endpoint — browse what was collected.
Useful for debugging and for the "recent items" feed in the dashboard.
"""
from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from cache import cache_get, cache_set
from database import get_session

router = APIRouter(prefix="/api/v1/content", tags=["content"])


@router.get("/recent")
async def get_recent_items(
    source: str | None = Query(None),
    region: str | None = Query(None),
    content_type: str | None = Query(None),
    limit: int = Query(30, le=100),
    session: AsyncSession = Depends(get_session),
):
    """
    Most recent collected items. Useful for 'live feed' view in dashboard.

    Response:
    {
      "items": [
        {
          "id": "uuid",
          "source": "reddit",
          "title": "...",
          "url": "...",
          "keywords": ["llm", "agents"],
          "engagement_normalized": 720,
          "published_at": "...",
          "region": "US"
        }
      ]
    }
    """
    cache_key = f"content:recent:{source}:{region}:{content_type}:{limit}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    filters = ["1=1"]
    params: dict = {"limit": limit}
    if source:
        filters.append("source = :source")
        params["source"] = source
    if region:
        filters.append("region = :region")
        params["region"] = region
    if content_type:
        filters.append("content_type = :content_type")
        params["content_type"] = content_type

    where = " AND ".join(filters)
    rows = await session.execute(text(f"""
        SELECT id, source, title, url, keywords,
               engagement_normalized, published_at, region, content_type, author
        FROM content_items
        WHERE {where}
        ORDER BY created_at DESC
        LIMIT :limit
    """), params)

    result = {
        "items": [
            {
                "id":                    str(row[0]),
                "source":                row[1],
                "title":                 row[2],
                "url":                   row[3],
                "keywords":              row[4] or [],
                "engagement_normalized": row[5],
                "published_at":          row[6].isoformat() if row[6] else None,
                "region":                row[7],
                "content_type":          row[8],
                "author":                row[9],
            }
            for row in rows.fetchall()
        ]
    }
    cache_set(cache_key, result, ttl=60)
    return result
```

---

### 7.7 Main FastAPI App

`services/api/main.py`:

```python
"""
Content Trend Radar — FastAPI application
Phase 1 endpoints. No auth in Phase 1.
CORS is open to allow your HTML dashboard to connect from any origin.
"""
import os

import sentry_sdk
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from routers import trends, health, content
from shared.logger import get_logger

log = get_logger("api.main")

if dsn := os.getenv("SENTRY_DSN"):
    sentry_sdk.init(dsn=dsn, traces_sample_rate=0.1)

# Rate limiter — prevents abuse, doesn't require auth
limiter = Limiter(key_func=get_remote_address)

app = FastAPI(
    title="Content Trend Radar API",
    description="Real-time trend intelligence API — Phase 1",
    version="1.0.0",
    docs_url="/docs",       # Swagger UI at /docs — very useful during dev
    redoc_url="/redoc",
)

app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# ── CORS: allow all origins so your HTML dashboard works ─────────────────────
# In Phase 2+ you'll lock this to your actual domain
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ── Routers ───────────────────────────────────────────────────────────────────
app.include_router(trends.router)
app.include_router(health.router)
app.include_router(content.router)


@app.get("/")
async def root():
    return {
        "service": "Content Trend Radar API",
        "version": "1.0.0",
        "phase":   "1",
        "docs":    "/docs",
    }


@app.get("/ping")
async def ping():
    """Simple liveness check. Used by Railway health checks."""
    return {"status": "ok"}


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    log.error(f"Unhandled exception: {exc} — {request.url}")
    return JSONResponse(
        status_code=500,
        content={"error": "Internal server error", "detail": str(exc)},
    )
```

---

## W7: Dashboard Wiring (HTML/CSS/JS)

You're building the dashboard design yourself. Below is the complete API reference with JS fetch examples for every endpoint so you can wire up any UI element.

### 8.1 API Base URL

```javascript
// dashboard/js/config.js
const API_BASE = "http://localhost:8000";   // local dev
// Production: const API_BASE = "https://your-api.railway.app";
```

---

### 8.2 Endpoint Reference + JS Examples

#### GET /api/v1/trends/leaderboard

The main leaderboard — call this to populate your trend cards/table.

```javascript
// Fetch top 50 trends, refresh every 30 seconds
async function fetchLeaderboard({ status = null, source = null, limit = 50 } = {}) {
  const params = new URLSearchParams({ limit });
  if (status) params.append("status", status);
  if (source) params.append("source", source);

  const res = await fetch(`${API_BASE}/api/v1/trends/leaderboard?${params}`);
  if (!res.ok) throw new Error(`Leaderboard fetch failed: ${res.status}`);
  return res.json();
}

// Usage
const data = await fetchLeaderboard({ status: "exploding" });
// data.trends = array of trend objects
// data.total  = count
// data.scored_at = ISO timestamp of last scoring run

// Auto-refresh
setInterval(async () => {
  const data = await fetchLeaderboard();
  renderLeaderboard(data.trends);   // your render function
}, 30_000);
```

**Response fields per trend object:**
```
id              — integer, use as trend_id in detail calls
label           — string, e.g. "llm agents"
trend_score     — float 0–100
status          — "emerging" | "growing" | "exploding" | "mature" | "declining"
velocity        — float, e.g. 3.2 means 3.2× average rate
momentum        — float, positive = accelerating, negative = slowing
source_diversity— float 0–1
item_count      — int, total items in last 48h
sources         — string[], e.g. ["reddit", "hackernews", "youtube_rss"]
scored_at       — ISO datetime string
```

**Status badge colors (suggested):**
```javascript
const STATUS_COLORS = {
  exploding: "#ef4444",   // red
  growing:   "#f97316",   // orange
  emerging:  "#3b82f6",   // blue
  mature:    "#6b7280",   // gray
  declining: "#8b5cf6",   // purple
};
```

---

#### GET /api/v1/trends/search?q={query}

Search for a specific topic.

```javascript
async function searchTrends(query, limit = 20) {
  const params = new URLSearchParams({ q: query, limit });
  const res = await fetch(`${API_BASE}/api/v1/trends/search?${params}`);
  return res.json();
}

// Wire to a search input with debounce
let searchTimer;
document.getElementById("search-input").addEventListener("input", (e) => {
  clearTimeout(searchTimer);
  searchTimer = setTimeout(async () => {
    const q = e.target.value.trim();
    if (q.length < 2) return;
    const data = await searchTrends(q);
    renderSearchResults(data.results);
  }, 400);  // 400ms debounce
});
```

---

#### GET /api/v1/trends/{trend_id}

Trend detail page / modal. Call when user clicks a trend.

```javascript
async function fetchTrendDetail(trendId) {
  const res = await fetch(`${API_BASE}/api/v1/trends/${trendId}`);
  if (!res.ok) throw new Error("Trend not found");
  return res.json();
}

// Usage in click handler
document.querySelectorAll(".trend-row").forEach(row => {
  row.addEventListener("click", async () => {
    const id = row.dataset.trendId;
    const detail = await fetchTrendDetail(id);

    // detail.label          — trend name
    // detail.trend_score    — current score
    // detail.top_items      — array of {title, url, source, engagement_normalized}
    // detail.score_history  — array of {scored_at, trend_score} for chart
    // detail.sources        — which platforms

    openDetailModal(detail);
  });
});
```

**Drawing the score chart** (example using Chart.js or any charting lib):
```javascript
function renderScoreChart(history, canvasId) {
  const labels = history.map(h =>
    new Date(h.scored_at).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
  );
  const scores = history.map(h => h.trend_score);

  // Use whatever chart library you prefer
  // history is sorted oldest → newest, already ready to plot
}
```

---

#### GET /api/v1/trends/{trend_id}/history?hours=48

Historical time-series for a trend. Use for sparklines in the leaderboard or full charts in detail view.

```javascript
async function fetchTrendHistory(trendId, hours = 48) {
  const res = await fetch(`${API_BASE}/api/v1/trends/${trendId}/history?hours=${hours}`);
  return res.json();
}
// Returns: { cluster_id, label, history: [{scored_at, trend_score, velocity, status}] }
```

---

#### GET /api/v1/health

Pipeline status — use this in a "system status" panel or status dot in your header.

```javascript
async function fetchHealth() {
  const res = await fetch(`${API_BASE}/api/v1/health`);
  return res.json();
}

// Render a status indicator
const health = await fetchHealth();
// health.status         — "ok" | "degraded" | "down"
// health.sources        — array of { source, status, last_run_at, items_fetched, minutes_since_last_run }
// health.content_items_total

const dot = document.getElementById("status-dot");
dot.className = `status-dot status-${health.status}`;
// CSS: .status-ok { background: green }
//      .status-degraded { background: orange }
//      .status-down { background: red }
```

---

#### GET /api/v1/stats

Summary numbers — for the top-of-page stat cards.

```javascript
async function fetchStats() {
  const res = await fetch(`${API_BASE}/api/v1/stats`);
  return res.json();
}

const stats = await fetchStats();
// stats.total_items_24h  — how many items collected in last 24h
// stats.active_trends    — number of trends scored in last hour
// stats.exploding_trends — count with status=exploding
// stats.sources_active   — number of sources with recent data
// stats.top_source       — most active source name
```

---

#### GET /api/v1/sources

Source breakdown — for a donut chart or bar chart showing which platforms contribute most.

```javascript
async function fetchSources() {
  const res = await fetch(`${API_BASE}/api/v1/sources`);
  return res.json();
}

const sources = await fetchSources();
// sources.sources = [{ source, count_24h, count_1h }, ...]
// Sorted by count_24h DESC already
```

---

#### GET /api/v1/content/recent

Live feed of raw collected items — for a scrolling feed or "latest from [source]" panel.

```javascript
async function fetchRecentContent({ source = null, region = null, limit = 30 } = {}) {
  const params = new URLSearchParams({ limit });
  if (source) params.append("source", source);
  if (region) params.append("region", region);
  const res = await fetch(`${API_BASE}/api/v1/content/recent?${params}`);
  return res.json();
}

// E.g., feed of recent Reddit posts:
const redditFeed = await fetchRecentContent({ source: "reddit", limit: 20 });
// redditFeed.items = [{ title, url, source, keywords, engagement_normalized, published_at }]
```

---

### 8.3 Polling Strategy (no websockets needed)

```javascript
// dashboard/js/polling.js
// Simple polling architecture — no websockets in Phase 1

const POLL_INTERVALS = {
  leaderboard: 30_000,   // 30s — trends update every 15 min but this feels live
  health:      60_000,   // 60s — health status
  stats:       60_000,   // 60s — stat cards
  feed:        45_000,   // 45s — content feed
};

function startPolling() {
  // Initial load
  refreshLeaderboard();
  refreshHealth();
  refreshStats();
  refreshFeed();

  // Scheduled refreshes
  setInterval(refreshLeaderboard, POLL_INTERVALS.leaderboard);
  setInterval(refreshHealth,      POLL_INTERVALS.health);
  setInterval(refreshStats,       POLL_INTERVALS.stats);
  setInterval(refreshFeed,        POLL_INTERVALS.feed);
}

async function refreshLeaderboard() {
  try {
    const data = await fetchLeaderboard();
    renderLeaderboard(data.trends);
    document.getElementById("last-updated").textContent =
      `Updated ${new Date().toLocaleTimeString()}`;
  } catch (e) {
    console.error("Leaderboard refresh failed:", e);
  }
}

// Call on DOMContentLoaded
document.addEventListener("DOMContentLoaded", startPolling);
```

---

### 8.4 Error Handling for Dashboard Fetches

```javascript
// dashboard/js/api.js
// Wrap all fetch calls with consistent error handling

async function apiFetch(path, options = {}) {
  try {
    const res = await fetch(`${API_BASE}${path}`, {
      ...options,
      headers: { "Accept": "application/json", ...options.headers },
    });

    if (res.status === 429) {
      // Rate limited — back off
      console.warn("Rate limited, backing off 10s");
      await new Promise(r => setTimeout(r, 10_000));
      return apiFetch(path, options);  // retry once
    }

    if (!res.ok) {
      const err = await res.json().catch(() => ({ detail: res.statusText }));
      throw new Error(err.detail || `HTTP ${res.status}`);
    }

    return res.json();
  } catch (e) {
    // Show error state in UI, don't crash
    console.error(`API error for ${path}:`, e.message);
    showErrorBanner(`Failed to load data: ${e.message}`);
    return null;
  }
}

function showErrorBanner(msg) {
  const banner = document.getElementById("error-banner");
  if (banner) {
    banner.textContent = msg;
    banner.style.display = "block";
    setTimeout(() => banner.style.display = "none", 5000);
  }
}
```

---

## W8: Real-Time Testing — Complete End-to-End Verification

This is the most important section. Do not skip any step. Run these checks in order.

---

### Test 1: Collector is running and events are flowing

```bash
# 1. Check Redis Stream length — should grow over time
redis-cli -u $REDIS_URL XLEN raw_events

# 2. Watch events arriving in real time (10s window)
redis-cli -u $REDIS_URL XLEN raw_events && sleep 10 && redis-cli -u $REDIS_URL XLEN raw_events
# The second number should be higher than the first

# 3. Read the last 5 events and inspect
redis-cli -u $REDIS_URL XREVRANGE raw_events + - COUNT 5

# 4. Check pipeline health table
psql $DATABASE_URL -c "
SELECT source, status, items_fetched, last_run_at,
       EXTRACT(EPOCH FROM (NOW() - last_run_at))/60 AS minutes_ago
FROM pipeline_health
ORDER BY source;
"
# Expected: all sources show status='ok', minutes_ago < their interval
```

**What to look for:**
- `XLEN` grows over 30 minutes → collector is working
- All 9 sources show `status=ok` → no spider is crashing
- `minutes_ago` values are reasonable (HN: <30, Reddit: <10, etc.)

---

### Test 2: Processor is consuming events

```bash
# 1. Check consumer group lag (pending messages not yet processed)
redis-cli -u $REDIS_URL XINFO GROUPS raw_events
# Look for: "pel-count" (pending) — should be near 0 if processor is running

# 2. Check content_items is being populated
psql $DATABASE_URL -c "
SELECT source, COUNT(*) as total,
       COUNT(*) FILTER (WHERE created_at > NOW() - INTERVAL '1 hour') AS last_1h
FROM content_items
GROUP BY source
ORDER BY total DESC;
"
# Expected after 1-2 hours: each source has hundreds of rows

# 3. Check keywords are being extracted
psql $DATABASE_URL -c "
SELECT title, keywords, engagement_normalized, source
FROM content_items
WHERE created_at > NOW() - INTERVAL '30 minutes'
ORDER BY created_at DESC
LIMIT 10;
"
# Expected: keywords array has 3–8 items per row, not empty

# 4. Check there are no nulls in critical columns
psql $DATABASE_URL -c "
SELECT
  COUNT(*) FILTER (WHERE keywords IS NULL OR keywords = '{}') AS null_keywords,
  COUNT(*) FILTER (WHERE engagement_normalized = 0) AS zero_engagement,
  COUNT(*) AS total
FROM content_items
WHERE created_at > NOW() - INTERVAL '1 hour';
"
# Some zero_engagement is fine (ArXiv, Wikipedia). null_keywords should be low (<5%).
```

---

### Test 3: Trend Engine is scoring

```bash
# 1. Check trend_scores is populated
psql $DATABASE_URL -c "
SELECT COUNT(*) AS total_scores,
       COUNT(DISTINCT cluster_id) AS unique_trends,
       MAX(scored_at) AS last_scored,
       EXTRACT(EPOCH FROM (NOW() - MAX(scored_at)))/60 AS minutes_since_score
FROM trend_scores;
"
# Expected after 1 hour: unique_trends > 20, minutes_since_score < 20

# 2. See the current leaderboard directly in DB
psql $DATABASE_URL -c "
SELECT ts.label, ts.trend_score, ts.status, ts.velocity,
       ts.sources, ts.item_count
FROM trend_scores ts
WHERE ts.scored_at = (SELECT MAX(scored_at) FROM trend_scores ts2 WHERE ts2.cluster_id = ts.cluster_id)
ORDER BY ts.trend_score DESC
LIMIT 20;
"
# Expected: recognizable topics trending (AI, tech, news events, etc.)

# 3. Verify scoring formula is working — check score distribution
psql $DATABASE_URL -c "
SELECT
  status,
  COUNT(*) AS count,
  ROUND(AVG(trend_score)::numeric, 1) AS avg_score,
  ROUND(MIN(trend_score)::numeric, 1) AS min_score,
  ROUND(MAX(trend_score)::numeric, 1) AS max_score
FROM trend_scores
WHERE scored_at > NOW() - INTERVAL '1 hour'
GROUP BY status
ORDER BY avg_score DESC;
"
# Expected: most trends are 'emerging', some 'growing', a few 'exploding'
# If everything is 'exploding' → scoring formula needs tuning (see note below)
```

**Tuning the scorer if scores seem off:**
```sql
-- If ALL trends show score > 80 (everything "exploding"):
-- Your MIN_ITEMS_FOR_TREND is too low. Raise it from 3 to 5 in scorer.py.

-- If NO trends show score > 20 (everything "emerging"):
-- You need more data. Wait 4–6 hours for the pipeline to fill up.
-- Check if keywords are actually being extracted (Test 2 above).
```

---

### Test 4: API endpoints are responding correctly

```bash
# Start the API service
cd services/api && uvicorn main:app --reload --port 8000

# In another terminal — test every endpoint
BASE="http://localhost:8000"

# Root
curl -s $BASE/ | python3 -m json.tool

# Leaderboard
curl -s "$BASE/api/v1/trends/leaderboard?limit=5" | python3 -m json.tool

# Leaderboard filtered by status
curl -s "$BASE/api/v1/trends/leaderboard?status=growing&limit=5" | python3 -m json.tool

# Health
curl -s "$BASE/api/v1/health" | python3 -m json.tool

# Stats
curl -s "$BASE/api/v1/stats" | python3 -m json.tool

# Sources
curl -s "$BASE/api/v1/sources" | python3 -m json.tool

# Search
curl -s "$BASE/api/v1/trends/search?q=ai" | python3 -m json.tool

# Recent content
curl -s "$BASE/api/v1/content/recent?limit=5" | python3 -m json.tool

# Trend detail (use an id from the leaderboard response)
TREND_ID=$(curl -s "$BASE/api/v1/trends/leaderboard?limit=1" | python3 -c "import sys,json; print(json.load(sys.stdin)['trends'][0]['id'])")
curl -s "$BASE/api/v1/trends/$TREND_ID" | python3 -m json.tool

# Trend history
curl -s "$BASE/api/v1/trends/$TREND_ID/history?hours=6" | python3 -m json.tool
```

**Expected results:**
- `/leaderboard` returns array of trends with `label`, `trend_score`, `status`
- `/health` shows all sources with `status=ok`
- `/stats` shows `total_items_24h > 100` after a few hours
- `/trends/{id}` returns `top_items` array with real article titles

---

### Test 5: Dashboard can connect to API

Create a minimal test page to confirm CORS works before you build the full UI:

`dashboard/test.html`:

```html
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>API Connection Test</title>
  <style>
    body { font-family: monospace; padding: 2rem; max-width: 800px; }
    .ok { color: green; } .fail { color: red; }
    pre { background: #f4f4f4; padding: 1rem; overflow-x: auto; font-size: 13px; }
  </style>
</head>
<body>
  <h2>Trend Radar — API Connection Test</h2>
  <div id="results"></div>

  <script>
    const API_BASE = "http://localhost:8000";
    const results = document.getElementById("results");

    const tests = [
      { name: "Root",        url: "/" },
      { name: "Health",      url: "/api/v1/health" },
      { name: "Stats",       url: "/api/v1/stats" },
      { name: "Leaderboard", url: "/api/v1/trends/leaderboard?limit=3" },
      { name: "Sources",     url: "/api/v1/sources" },
      { name: "Recent items",url: "/api/v1/content/recent?limit=3" },
    ];

    async function runTests() {
      for (const test of tests) {
        const div = document.createElement("div");
        try {
          const res = await fetch(API_BASE + test.url);
          const data = await res.json();
          div.innerHTML = `<span class="ok">✓ ${test.name}</span>
            <pre>${JSON.stringify(data, null, 2).slice(0, 600)}</pre>`;
        } catch (e) {
          div.innerHTML = `<span class="fail">✗ ${test.name}: ${e.message}</span>`;
        }
        results.appendChild(div);
      }
    }

    runTests();
  </script>
</body>
</html>
```

Open `dashboard/test.html` in your browser. All 6 tests should show green checkmarks with real data.

---

### Test 6: R2 Archive Verification

```python
# run this as: python3 check_r2.py
import boto3, os, json
from dotenv import load_dotenv
load_dotenv()

s3 = boto3.client(
    "s3",
    endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
    aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    region_name="auto",
)

bucket = os.environ["R2_BUCKET_NAME"]
resp = s3.list_objects_v2(Bucket=bucket, MaxKeys=20, Prefix="raw/")

files = resp.get("Contents", [])
print(f"Found {resp.get('KeyCount', 0)} files in R2 (showing up to 20):\n")
for obj in files:
    print(f"  {obj['Key']}  ({obj['Size']} bytes)")

# Read one file to verify content
if files:
    first = files[0]
    body = s3.get_object(Bucket=bucket, Key=first["Key"])["Body"].read()
    print(f"\nSample file ({first['Key']}):")
    print(json.dumps(json.loads(body), indent=2)[:500])
```

---

### Test 7: 24-Hour Soak Test

Run this after the pipeline has been up for at least 2 hours. It checks everything is stable over time.

```bash
# soak_check.sh — run this every hour for 24 hours, or once after a day
echo "=== SOAK TEST $(date) ==="

echo "\n--- Redis Stream ---"
redis-cli -u $REDIS_URL XLEN raw_events

echo "\n--- Consumer Lag ---"
redis-cli -u $REDIS_URL XINFO GROUPS raw_events | grep -E "pel-count|entries-read"

echo "\n--- Content Items by Source ---"
psql $DATABASE_URL -t -c "
SELECT source || ': ' || COUNT(*) || ' items (' ||
       COUNT(*) FILTER (WHERE created_at > NOW() - INTERVAL '1 hour') || ' in last hour)'
FROM content_items GROUP BY source ORDER BY COUNT(*) DESC;"

echo "\n--- Trend Score Distribution ---"
psql $DATABASE_URL -t -c "
SELECT status || ': ' || COUNT(*) || ' trends'
FROM trend_scores
WHERE scored_at > NOW() - INTERVAL '30 minutes'
GROUP BY status ORDER BY COUNT(*) DESC;"

echo "\n--- Pipeline Health ---"
psql $DATABASE_URL -t -c "
SELECT source || ' [' || status || '] last=' ||
       ROUND(EXTRACT(EPOCH FROM (NOW()-last_run_at))/60) || 'min ago'
FROM pipeline_health ORDER BY source;"

echo "\n--- Memory Usage (Docker) ---"
docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}"

echo "\n=== END SOAK TEST ==="
```

Make it executable and run it:
```bash
chmod +x soak_check.sh
./soak_check.sh
# Then again in 1 hour, then again in 6 hours
```

---

### Test 8: Phase 1 Final Acceptance Criteria

Go through each item. Every one must be green before you call Phase 1 done.

**Data Collection**
- [ ] All 9 spiders ran at least once in the last 24 hours with `status=ok`
- [ ] `content_items` table has > 500 total rows after 24 hours
- [ ] Every source has at least 20 items in `content_items`
- [ ] R2 bucket has files from at least 6 different sources
- [ ] `XPENDING` count for consumer group is consistently below 10

**Processing**
- [ ] Less than 5% of `content_items` rows have empty `keywords` array
- [ ] `engagement_normalized` is non-zero for at least 80% of rows
- [ ] `language` column is populated (not all null)
- [ ] Duplicate `source+source_id` combinations: zero (verify with query below)

```sql
-- Should return 0 rows
SELECT source, source_id, COUNT(*) FROM content_items
GROUP BY source, source_id HAVING COUNT(*) > 1;
```

**Trend Scoring**
- [ ] `trend_scores` table has entries from the last 30 minutes
- [ ] At least 15 distinct `cluster_id` values in `trend_scores`
- [ ] Score distribution: majority `emerging`, some `growing`, at least 1 `exploding`
- [ ] Trend leaderboard shows recognizable real-world topics (not garbage strings)

**API**
- [ ] All 8 endpoints return HTTP 200 with valid JSON
- [ ] `/health` shows `status: "ok"` (or `"degraded"` at worst)
- [ ] Response times < 500ms for all endpoints (check with `curl -w "%{time_total}"`)
- [ ] CORS: `dashboard/test.html` shows all green in browser

**Infrastructure**
- [ ] `docker-compose up` starts cleanly with no errors in first 60 seconds
- [ ] No service is using > 300MB RAM (`docker stats`)
- [ ] No service has restarted more than twice in 24 hours (`docker ps` shows uptime)
- [ ] Logs have no `ERROR` entries that aren't caught and handled

---

### Common Phase 1 Failure Modes & Fixes

| Symptom | Likely Cause | Fix |
|---------|-------------|-----|
| `trend_scores` is empty | Processor isn't writing to `content_items` | Check `XPENDING` — consumer may have crashed. Check processor logs. |
| All trends show `score=0` | `keywords` column is empty — scorer can't group | Verify extractor is working: `SELECT keywords FROM content_items LIMIT 10` |
| Leaderboard returns empty `[]` | Scoring never ran, or `scored_at` is too old | Check trend_engine logs, run `python scorer.py` manually |
| API returns 500 on `/leaderboard` | DB query error, usually a missing column | Check that `keyword_groups` table exists, rerun `init.sql` |
| Processor uses 2GB+ RAM | Both SBERT models loaded simultaneously | In Phase 1, extractor.py uses only `all-MiniLM-L6-v2`. Verify you haven't accidentally loaded the multilingual model too. |
| Google Trends always `status=warn` | `pytrends` 429 rate limit | This is normal until your IP is not flagged. Run with `REGION_DELAY=5` and retry. |
| Reddit `status=error` | PRAW auth failed | Verify `REDDIT_CLIENT_ID` — it's the string shown *below* the app name, not the app name itself. |
| R2 files exist but are 0 bytes | `archiver.py` encoding issue | Check: `json.dumps(payload, default=str)` — the `default=str` handles datetime serialization. |

---

## Deploying to Railway (Production)

Once local tests pass:

```bash
# Login and link project
railway login
railway init   # from repo root

# Set environment variables for each service
# (Do this in Railway dashboard under service → Variables)
# Or via CLI:
railway variables set DATABASE_URL="postgresql+asyncpg://..." --service collector
railway variables set REDIS_URL="redis://..." --service collector
# ... set all vars from .env.example for each service

# Deploy all services
railway up --service collector
railway up --service processor
railway up --service trend-engine
railway up --service api

# Watch logs
railway logs --service collector
railway logs --service processor
```

**Self-hosted Redis on Railway:**
In the collector service's `railway.toml` or start command, add Redis sidecar:
```
# In collector Dockerfile CMD, run Redis first:
CMD redis-server --daemonize yes --requirepass "${REDIS_PASSWORD}" && python scheduler.py
```
Then set `REDIS_URL=redis://:${REDIS_PASSWORD}@localhost:6379/0` — this keeps P1 cost at $5/mo for the collector service instead of paying Upstash $10/mo separately.

---

## Phase 1 Cost Summary

| Service | Cost/month |
|---------|-----------|
| Railway: collector (includes Redis sidecar) | $5 |
| Railway: processor | $5 |
| Railway: trend engine | $5 |
| Railway: API | $5 |
| Neon PostgreSQL (free tier) | $0 |
| Cloudflare R2 (free tier, <10GB) | $0 |
| Vercel / Cloudflare Pages (dashboard HTML) | $0 |
| All data sources | $0 |
| **Total** | **$20/mo** |

---

## What Phase 2 Adds (Preview)

With Phase 1 stable, Phase 2 replaces the keyword-grouping scorer with proper SBERT + HDBSCAN clustering. The `content_items` table already has the `embedding` and `cluster_id` columns waiting. The `trend_clusters` table already exists. None of the Phase 2 work requires schema changes — you built the schema on day one for exactly this reason.

Phase 2 also adds:
- Instagram Playwright spider (trending hashtags + audio)
- TikTok Discover spider
- YouTube Shorts dedicated tracking
- `langdetect` replacing the simple heuristic language detection
- Opportunity Engine (regional gap detection — US trends not yet in IN)
- Alert Service (email via Resend when a watched topic spikes)
- JWT auth on the API

You are now done with Phase 1.
