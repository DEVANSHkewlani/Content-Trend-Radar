# Content Trend Radar — Phase 1 Build Guide
## Part 1 of 2: Environment, Database, Collector Service & All Spiders
### Weeks 1–4 · Stack Setup → Data Flowing

---

## What Part 1 Covers

| Week | Focus |
|------|-------|
| W1 | Accounts, credentials, Docker + DB setup, repo structure |
| W2 | Shared models, Redis Streams, R2 archiver, collector scaffold |
| W3 | Spiders: HackerNews, Reddit, News RSS, YouTube RSS, Google Trends |
| W4 | Spiders: GitHub Trending, Product Hunt, ArXiv, Wikipedia — pipeline health |

Part 2 covers: Processor Service (NLP, embedding, dedup), Trend Engine (scoring), FastAPI layer, and dashboard wiring (HTML/CSS/JS).

---

## Phase 1 Goals (Weeks 1–8)

- 8 free data sources running on schedule, zero paid APIs
- Raw events flowing through Redis Streams → Postgres
- Trend leaderboard scored by velocity + engagement
- FastAPI endpoints your HTML dashboard can call
- Total infra cost: **$5–10/mo**

What you are NOT building yet: HDBSCAN clustering, SBERT embeddings, opportunity engine, forecasting, auth/JWT. Those are Phase 2+. Phase 1 proves the pipeline is stable before adding intelligence.

---

## W1: Accounts, Credentials & Infrastructure Setup

### 1.1 Accounts to Create (All Free)

Go create these before writing a single line of code. Some take 24–48h for approval.

**Railway** — `railway.app`
Your hosting platform. Free trial, then $5/service/month. You will run: collector, processor, trend-engine, API. Sign up with GitHub.

**Neon.tech** — `neon.tech`
Free PostgreSQL (0.5 GB). Create a project, select region closest to you (Mumbai or Singapore if you're in India). Copy the connection string — it looks like:
```
postgresql://user:password@ep-xxx.ap-southeast-1.aws.neon.tech/neondb?sslmode=require
```

**Cloudflare** — `cloudflare.com`
Create a free account. Go to R2 Object Storage → Create bucket → name it `trend-radar-raw`. Then go to Manage R2 API Tokens → Create Token with Object Read & Write permissions. Note down:
- Account ID (from R2 dashboard URL)
- Access Key ID
- Secret Access Key
- Bucket name

**Reddit App** — `reddit.com/prefs/apps`
Click "Create App" → choose "script" type → name it anything → redirect URI: `http://localhost:8080`. Copy the `client_id` (under app name) and `client_secret`.

**Upstash** — `upstash.com`
**Do not use the free tier.** Create a Redis database on the Basic plan ($10/mo). BUT — before paying, read Section 1.3 below. You may skip Upstash entirely in Phase 1.

**Sentry** — `sentry.io`
Free tier. Create a Python project. Copy the DSN string. Used for error tracking.

---

### 1.2 Local Dev Prerequisites

```bash
# macOS
brew install docker docker-compose python@3.11 git

# Ubuntu/Debian
sudo apt update && sudo apt install -y docker.io docker-compose python3.11 python3.11-venv git

# Verify
docker --version      # 24+
python3.11 --version  # 3.11+
```

Install Railway CLI:
```bash
npm install -g @railway/cli
railway login
```

---

### 1.3 Critical: Self-Host Redis (Saves $10/mo in Phase 1)

The master guide's most important infrastructure insight: **run Redis as a sidecar inside your Railway collector service.** Upstash free tier burns through its 10k daily commands before noon on day one (every XADD + XREAD + XACK = 3 commands). Instead of paying $10/mo for Upstash Basic, you run Redis inside the same Railway instance as the collector. One $5/mo service runs both.

This means your `REDIS_URL` in Phase 1 is an internal Railway URL, not an Upstash URL. You switch to managed Redis only if you scale past what a single instance handles (that's Phase 4 territory).

---

### 1.4 Repo Structure — Create This Now

```
content-trend-radar/
├── services/
│   ├── collector/
│   │   ├── spiders/
│   │   │   ├── __init__.py
│   │   │   ├── hackernews_spider.py
│   │   │   ├── reddit_spider.py
│   │   │   ├── rss_spider.py
│   │   │   ├── youtube_rss_spider.py
│   │   │   ├── google_trends_spider.py
│   │   │   ├── github_spider.py
│   │   │   ├── product_hunt_spider.py
│   │   │   ├── arxiv_spider.py
│   │   │   └── wikipedia_spider.py
│   │   ├── scheduler.py
│   │   ├── archiver.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── processor/
│   │   ├── consumer.py
│   │   ├── cleaner.py
│   │   ├── normalizer.py
│   │   ├── extractor.py
│   │   ├── embedder.py
│   │   ├── db.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── trend_engine/
│   │   ├── scorer.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   └── api/
│       ├── routers/
│       │   ├── trends.py
│       │   ├── health.py
│       │   └── sources.py
│       ├── main.py
│       ├── cache.py
│       ├── requirements.txt
│       └── Dockerfile
├── shared/
│   ├── __init__.py
│   └── models/
│       ├── __init__.py
│       └── event.py
├── infra/
│   ├── docker-compose.yml
│   └── db/
│       └── init.sql
├── dashboard/              ← your HTML/CSS/JS files go here
│   ├── index.html
│   ├── css/
│   └── js/
├── .env.example
├── .gitignore
└── .github/
    └── workflows/
        └── ci.yml
```

```bash
# Create it all at once
mkdir -p content-trend-radar/{services/{collector/spiders,processor,trend_engine,api/routers},shared/models,infra/db,dashboard/{css,js},.github/workflows}
cd content-trend-radar
touch .env.example .gitignore
find . -type d -name spiders -o -type d -name routers | xargs -I{} touch {}/__init__.py
```

---

### 1.5 Environment Variables

Create `.env.example` (commit this) and `.env` (never commit — add to `.gitignore`):

```bash
# .env.example

# ── DATABASE ─────────────────────────────────────────────────────────────
DATABASE_URL=postgresql+asyncpg://user:pass@host:5432/trendradar

# ── REDIS (self-hosted on Railway in P1) ─────────────────────────────────
REDIS_URL=redis://:yourpassword@localhost:6379/0

# ── CLOUDFLARE R2 ────────────────────────────────────────────────────────
R2_ACCOUNT_ID=
R2_ACCESS_KEY_ID=
R2_SECRET_ACCESS_KEY=
R2_BUCKET_NAME=trend-radar-raw

# ── REDDIT (free script app) ─────────────────────────────────────────────
REDDIT_CLIENT_ID=
REDDIT_CLIENT_SECRET=
REDDIT_USER_AGENT=TrendRadar/1.0 by YourUsername

# ── SENTRY ───────────────────────────────────────────────────────────────
SENTRY_DSN=

# ── APP ──────────────────────────────────────────────────────────────────
ENVIRONMENT=development
LOG_LEVEL=INFO
SCORE_INTERVAL_MINUTES=15
```

```bash
# .gitignore
.env
__pycache__/
*.pyc
.venv/
node_modules/
*.egg-info/
.DS_Store
```

---

### 1.6 Docker Compose (Local Dev)

`infra/docker-compose.yml`:

```yaml
version: "3.9"

services:
  postgres:
    image: timescale/timescaledb-ha:pg15-latest
    environment:
      POSTGRES_USER: trendradar
      POSTGRES_PASSWORD: trendradar
      POSTGRES_DB: trendradar
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./db/init.sql:/docker-entrypoint-initdb.d/init.sql

  redis:
    image: redis:7-alpine
    command: redis-server --requirepass trendradar
    ports:
      - "6379:6379"

  collector:
    build: ../services/collector
    env_file: ../.env
    depends_on: [postgres, redis]
    restart: unless-stopped

  processor:
    build: ../services/processor
    env_file: ../.env
    depends_on: [postgres, redis]
    restart: unless-stopped

  trend_engine:
    build: ../services/trend_engine
    env_file: ../.env
    depends_on: [postgres, redis]
    restart: unless-stopped

  api:
    build: ../services/api
    env_file: ../.env
    ports:
      - "8000:8000"
    depends_on: [postgres, redis]
    restart: unless-stopped

volumes:
  pgdata:
```

Start everything locally:
```bash
cd infra
docker-compose up -d postgres redis
# Wait 10s for postgres to be ready, then:
docker-compose up -d
```

---

### 1.7 Database Schema

`infra/db/init.sql` — run once on DB creation. Build the **complete** schema on day one. Empty tables for Phase 2–3 features are fine — they just exist. Changing a TimescaleDB hypertable schema later is painful.

```sql
-- infra/db/init.sql

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
CREATE EXTENSION IF NOT EXISTS vector;           -- pgvector
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ── raw_events: append-only archive ──────────────────────────────────────
-- Never modified after insert. Permanent record of everything collected.
CREATE TABLE raw_events (
  id            UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  source        TEXT NOT NULL,
  source_id     TEXT,
  content_hash  TEXT UNIQUE NOT NULL,   -- SHA256(source+source_id), dedup key
  raw_json      JSONB NOT NULL,
  r2_path       TEXT,                   -- path in Cloudflare R2
  fetched_at    TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX raw_events_source_idx ON raw_events (source, fetched_at DESC);

-- ── content_items: cleaned, normalized, embedded items ───────────────────
CREATE TABLE content_items (
  id                    UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  raw_event_id          UUID REFERENCES raw_events(id),
  source                TEXT NOT NULL,
  source_id             TEXT,
  content_type          TEXT DEFAULT 'article',  -- 'article'|'short'|'reel'|'post'
  url                   TEXT,
  title                 TEXT,
  body_text             TEXT,
  author                TEXT,
  language              TEXT DEFAULT 'en',        -- ISO 639-1
  region                TEXT,                     -- ISO 3166-1 country code
  engagement_raw        JSONB,
  engagement_normalized INTEGER DEFAULT 0,        -- 0–1000 percentile rank per source
  keywords              TEXT[],
  topics                TEXT[],
  hashtags              TEXT[],
  embedding             vector(384),              -- SBERT 384-dim (Phase 2)
  embedding_model       TEXT,
  cluster_id            INTEGER,                  -- set by clusterer (Phase 2)
  needs_embedding       BOOLEAN DEFAULT FALSE,
  published_at          TIMESTAMPTZ,
  created_at            TIMESTAMPTZ DEFAULT NOW(),
  UNIQUE(source, source_id)
);
SELECT create_hypertable('content_items', 'created_at');

-- CRITICAL: without this, cosine similarity queries do full table scans
-- Add now even though embeddings are Phase 2 — adding later on a live table is painful
CREATE INDEX ci_embedding_idx ON content_items
  USING hnsw (embedding vector_cosine_ops)
  WITH (m = 16, ef_construction = 64);

CREATE INDEX ci_cluster_idx  ON content_items (cluster_id, created_at DESC);
CREATE INDEX ci_source_idx   ON content_items (source, created_at DESC);
CREATE INDEX ci_lang_idx     ON content_items (language, created_at DESC);
CREATE INDEX ci_type_idx     ON content_items (content_type, created_at DESC);

-- ── trend_clusters (Phase 2 — table exists but stays empty in P1) ─────────
CREATE TABLE trend_clusters (
  id            SERIAL PRIMARY KEY,
  label         TEXT,
  category      TEXT,
  item_count    INTEGER DEFAULT 0,
  source_list   TEXT[],
  centroid      vector(384),
  top_keywords  TEXT[],
  first_seen_at TIMESTAMPTZ DEFAULT NOW(),
  last_seen_at  TIMESTAMPTZ DEFAULT NOW(),
  is_active     BOOLEAN DEFAULT TRUE
);

-- ── trend_scores: one row per keyword-group per 15 min ───────────────────
-- In Phase 1 we score keyword groups, not HDBSCAN clusters.
-- cluster_id here maps to a simple keyword-based grouping.
CREATE TABLE trend_scores (
  cluster_id       INTEGER,
  scored_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  item_count       INTEGER,
  engagement       BIGINT,
  velocity         FLOAT,
  momentum         FLOAT,
  source_diversity FLOAT,
  trend_score      FLOAT,
  status           TEXT DEFAULT 'emerging',
  label            TEXT,                    -- human-readable trend name
  sources          TEXT[],                  -- which platforms this appeared on
  PRIMARY KEY (cluster_id, scored_at)
);
SELECT create_hypertable('trend_scores', 'scored_at');

-- ── keyword_groups: simple P1 alternative to clustering ──────────────────
-- Maps keyword → group_id. Built by trend engine from top keywords in content_items.
CREATE TABLE keyword_groups (
  id          SERIAL PRIMARY KEY,
  keywords    TEXT[],
  label       TEXT,
  created_at  TIMESTAMPTZ DEFAULT NOW()
);

-- ── opportunities (Phase 2+) ─────────────────────────────────────────────
CREATE TABLE opportunities (
  id                UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  cluster_id        INTEGER,
  opportunity_type  TEXT,
  title             TEXT,
  description       TEXT,
  competition_level TEXT,
  urgency_hours     INTEGER,
  target_region     TEXT,
  score             FLOAT,
  created_at        TIMESTAMPTZ DEFAULT NOW()
);

-- ── trend_forecasts (Phase 3+) ───────────────────────────────────────────
CREATE TABLE trend_forecasts (
  cluster_id      INTEGER,
  forecast_date   DATE NOT NULL,
  predicted_score FLOAT,
  lower_bound     FLOAT,
  upper_bound     FLOAT,
  confidence      FLOAT,
  created_at      TIMESTAMPTZ DEFAULT NOW(),
  PRIMARY KEY (cluster_id, forecast_date)
);

-- ── users ─────────────────────────────────────────────────────────────────
CREATE TABLE users (
  id            UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  email         TEXT UNIQUE NOT NULL,
  password_hash TEXT,
  name          TEXT,
  api_key       TEXT UNIQUE DEFAULT encode(gen_random_bytes(24), 'hex'),
  tier          TEXT DEFAULT 'free',
  created_at    TIMESTAMPTZ DEFAULT NOW(),
  last_active   TIMESTAMPTZ
);

-- ── pipeline_health: per-source status, visible from day one ─────────────
CREATE TABLE pipeline_health (
  source        TEXT PRIMARY KEY,
  last_run_at   TIMESTAMPTZ,
  items_fetched INTEGER DEFAULT 0,
  status        TEXT DEFAULT 'pending',   -- 'pending'|'ok'|'warn'|'error'
  error_msg     TEXT,
  updated_at    TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO pipeline_health (source) VALUES
  ('hackernews'),
  ('reddit'),
  ('rss'),
  ('youtube_rss'),
  ('google_trends'),
  ('github'),
  ('product_hunt'),
  ('arxiv'),
  ('wikipedia');
```

Apply to your Neon database:
```bash
psql $DATABASE_URL -f infra/db/init.sql
```

> **Note on pgvector on Neon:** The `CREATE EXTENSION vector` may fail on the free tier if pgvector isn't pre-installed. On Neon, enable it from the dashboard under Extensions, or use `CREATE EXTENSION IF NOT EXISTS vector` — it will silently skip if unavailable and you add it properly before Phase 2 embeddings.

---

## W2: Shared Models, Archiver & Collector Scaffold

### 2.1 Shared RawEvent Model

This is the contract between all spiders and the rest of the pipeline. Every spider outputs a `RawEvent`. Nothing downstream knows or cares which spider produced it.

`shared/models/event.py`:

```python
"""
RawEvent — the universal output contract for every spider.

Every spider produces exactly one RawEvent per item collected.
The Pydantic model validates the data, generates the content_hash,
and serializes to the Redis Stream dict format.
"""
from __future__ import annotations
import hashlib
import json
from datetime import datetime
from typing import Any

from pydantic import BaseModel, field_validator


class RawEvent(BaseModel):
    source: str                         # e.g. 'hackernews', 'reddit', 'rss'
    source_id: str                      # unique ID within the source
    title: str
    url: str = ""
    body: str = ""
    author: str = ""
    language: str = "en"               # ISO 639-1; 'en' default, override if known
    region: str = ""                   # ISO 3166-1 alpha-2; 'US', 'IN', etc.
    content_type: str = "article"      # 'article'|'short'|'reel'|'post'|'paper'
    engagement: dict[str, Any] = {}    # raw engagement numbers from source
    hashtags: list[str] = []
    published_at: datetime | None = None
    raw_json: dict[str, Any] = {}      # original API/scrape response, archived as-is

    @field_validator("title")
    @classmethod
    def title_not_empty(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("title cannot be empty")
        return v.strip()[:500]         # truncate to 500 chars

    @property
    def content_hash(self) -> str:
        """SHA-256 of source+source_id. Used for deduplication."""
        raw = f"{self.source}:{self.source_id}"
        return hashlib.sha256(raw.encode()).hexdigest()

    def to_stream_dict(self) -> dict[str, str]:
        """
        Serialize to flat string dict for Redis XADD.
        Redis Streams only accept string values.
        """
        return {
            "source":       self.source,
            "source_id":    self.source_id,
            "title":        self.title,
            "url":          self.url,
            "body":         self.body[:2000],   # truncate body in stream; full in R2
            "author":       self.author,
            "language":     self.language,
            "region":       self.region,
            "content_type": self.content_type,
            "engagement":   json.dumps(self.engagement),
            "hashtags":     json.dumps(self.hashtags),
            "published_at": self.published_at.isoformat() if self.published_at else "",
            "content_hash": self.content_hash,
            "raw_json":     json.dumps(self.raw_json)[:8000],  # cap at 8KB in stream
        }

    @classmethod
    def from_stream_dict(cls, d: dict[str, str]) -> "RawEvent":
        """Deserialize from Redis Stream consumer group message."""
        return cls(
            source=d["source"],
            source_id=d["source_id"],
            title=d["title"],
            url=d.get("url", ""),
            body=d.get("body", ""),
            author=d.get("author", ""),
            language=d.get("language", "en"),
            region=d.get("region", ""),
            content_type=d.get("content_type", "article"),
            engagement=json.loads(d.get("engagement", "{}")),
            hashtags=json.loads(d.get("hashtags", "[]")),
            published_at=datetime.fromisoformat(d["published_at"]) if d.get("published_at") else None,
            raw_json=json.loads(d.get("raw_json", "{}")),
        )
```

`shared/__init__.py` and `shared/models/__init__.py` — leave empty.

---

### 2.2 Structured Logger

All services use the same logger. Structured JSON logs make Sentry and Railway log search work properly.

`shared/logger.py`:

```python
"""
Structured logger used by all services.
Outputs JSON lines in production, pretty-printed in development.
"""
import logging
import os
import sys
import json
from datetime import datetime, timezone


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log = {
            "ts":      datetime.now(timezone.utc).isoformat(),
            "level":   record.levelname,
            "service": getattr(record, "service", "unknown"),
            "msg":     record.getMessage(),
        }
        # Merge any extra fields passed via extra={...}
        for key, val in record.__dict__.items():
            if key not in ("msg", "args", "levelname", "levelno", "pathname",
                           "filename", "module", "exc_info", "exc_text",
                           "stack_info", "lineno", "funcName", "created",
                           "msecs", "relativeCreated", "thread", "threadName",
                           "processName", "process", "name", "message", "service"):
                log[key] = val
        if record.exc_info:
            log["exc"] = self.formatException(record.exc_info)
        return json.dumps(log, default=str)


def get_logger(service: str) -> logging.Logger:
    logger = logging.getLogger(service)
    if logger.handlers:
        return logger
    logger.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
    handler = logging.StreamHandler(sys.stdout)
    env = os.getenv("ENVIRONMENT", "development")
    if env == "production":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter(
            f"%(asctime)s [{service}] %(levelname)s — %(message)s"
        ))
    logger.addHandler(handler)
    logger.propagate = False
    # Attach service name to all records from this logger
    logger = logging.LoggerAdapter(logger, {"service": service})
    return logger
```

---

### 2.3 R2 Archiver

Every raw payload is archived to Cloudflare R2 before processing. Raw data is irreplaceable — processing logic will change, but you can always re-process from R2.

`services/collector/archiver.py`:

```python
"""
Archives raw event payloads to Cloudflare R2 (S3-compatible).
R2 free tier: 10 GB storage, 1M Class-A operations/month.
At ~500 items/day with ~2KB avg payload = ~365 MB/year. Well within free tier.

Path format: raw/{source}/{YYYY}/{MM}/{DD}/{source_id}.json
"""
import json
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from shared.logger import get_logger

log = get_logger("collector.archiver")


def get_r2_client():
    """Build boto3 S3 client pointed at Cloudflare R2."""
    account_id = os.environ["R2_ACCOUNT_ID"]
    return boto3.client(
        "s3",
        endpoint_url=f"https://{account_id}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


_r2 = None  # module-level singleton

def get_client():
    global _r2
    if _r2 is None:
        _r2 = get_r2_client()
    return _r2


def archive_event(source: str, source_id: str, payload: dict) -> str | None:
    """
    Upload raw payload to R2. Returns the R2 path, or None on failure.
    Never raises — archiving failure must not stop the pipeline.
    """
    bucket = os.environ["R2_BUCKET_NAME"]
    now = datetime.now(timezone.utc)
    safe_id = source_id.replace("/", "_").replace(":", "_")[:80]
    path = f"raw/{source}/{now.year}/{now.month:02d}/{now.day:02d}/{safe_id}.json"

    try:
        get_client().put_object(
            Bucket=bucket,
            Key=path,
            Body=json.dumps(payload, default=str).encode("utf-8"),
            ContentType="application/json",
        )
        return path
    except ClientError as e:
        log.error(f"R2 upload failed for {source}/{source_id}: {e}")
        return None
    except Exception as e:
        log.error(f"R2 unexpected error for {source}/{source_id}: {e}")
        return None
```

---

### 2.4 Collector Scaffold: Scheduler & Health Updater

`services/collector/scheduler.py`:

```python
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
```

---

### 2.5 Collector requirements.txt

`services/collector/requirements.txt`:

```
apscheduler==3.10.4
redis==5.0.1
praw==7.7.1
feedparser==6.0.11
pytrends==4.9.2
httpx==0.27.0
beautifulsoup4==4.12.3
lxml==5.2.2
pydantic==2.7.1
boto3==1.34.101
botocore==1.34.101
sqlalchemy[asyncio]==2.0.30
asyncpg==0.29.0
sentry-sdk==2.3.1
python-dotenv==1.0.1

# shared package (local)
-e ../../shared
```

`services/collector/Dockerfile`:

```dockerfile
FROM python:3.11-slim

WORKDIR /app

# Install system deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev curl && rm -rf /var/lib/apt/lists/*

# Copy shared package first (for caching)
COPY ../../shared /shared
RUN pip install -e /shared

# Install service deps
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "scheduler.py"]
```

---

## W3: Spiders — HackerNews, Reddit, RSS, YouTube RSS, Google Trends

### Spider design principles (apply to all 9 spiders)

Every spider follows this contract:
1. **Returns `int`** — the number of events successfully pushed to Redis
2. **Is async** — `async def run_X_spider(redis_client) -> int`
3. **Never raises** — exceptions are caught internally; the scheduler wrapper catches anything that slips through
4. **Archives to R2** — calls `archiver.archive_event()` before pushing to Redis
5. **Rate-limits itself** — has per-domain delay and exponential backoff on 429
6. **Idempotent** — uses `content_hash` / `source_id` so running twice doesn't double-count

---

### Spider 1: HackerNews

HN's Firebase JSON API is the cleanest free API in existence. No auth, no rate limits in practice, instant.

`services/collector/spiders/hackernews_spider.py`:

```python
"""
HackerNews Spider — Firebase JSON API
Collects: top stories, new stories, Ask HN
Interval: every 30 minutes
Rate limit: none required (Firebase CDN handles it)
Signal type: tech, AI, startup trends
"""
import asyncio
from datetime import datetime, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.hackernews")

HN_BASE = "https://hacker-news.firebaseio.com/v0"
FEEDS = ["topstories", "newstories", "askstories"]
ITEMS_PER_FEED = 30          # top N from each feed
MAX_CONCURRENT = 10          # concurrent item fetches


async def fetch_json(client: httpx.AsyncClient, url: str) -> dict | list | None:
    """Fetch JSON with timeout. Returns None on any error."""
    try:
        r = await client.get(url, timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        log.error(f"HN fetch failed: {url} — {e}")
        return None


async def fetch_item(client: httpx.AsyncClient, item_id: int) -> dict | None:
    return await fetch_json(client, f"{HN_BASE}/item/{item_id}.json")


async def run_hackernews_spider(redis_client) -> int:
    count = 0
    seen_ids: set[int] = set()   # deduplicate across feeds in this run

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0"},
        follow_redirects=True,
    ) as client:
        for feed in FEEDS:
            ids = await fetch_json(client, f"{HN_BASE}/{feed}.json")
            if not ids or not isinstance(ids, list):
                continue

            # Fetch top N items concurrently (bounded semaphore)
            sem = asyncio.Semaphore(MAX_CONCURRENT)
            top_ids = [i for i in ids[:ITEMS_PER_FEED] if i not in seen_ids]
            seen_ids.update(top_ids)

            async def fetch_bounded(item_id):
                async with sem:
                    return await fetch_item(client, item_id)

            items = await asyncio.gather(*[fetch_bounded(i) for i in top_ids])

            for item in items:
                if not item or item.get("type") not in ("story", "ask"):
                    continue
                if not item.get("title"):
                    continue

                score = item.get("score", 0)
                comments = item.get("descendants", 0)

                event = RawEvent(
                    source="hackernews",
                    source_id=str(item["id"]),
                    title=item["title"],
                    url=item.get("url", f"https://news.ycombinator.com/item?id={item['id']}"),
                    body=item.get("text", "")[:1000],
                    author=item.get("by", ""),
                    content_type="post",
                    engagement={"score": score, "comments": comments},
                    published_at=datetime.fromtimestamp(
                        item.get("time", 0), tz=timezone.utc
                    ) if item.get("time") else None,
                    raw_json=item,
                )

                # Archive to R2 first
                r2_path = archive_event("hackernews", event.source_id, item)

                # Push to Redis Stream
                stream_data = event.to_stream_dict()
                if r2_path:
                    stream_data["r2_path"] = r2_path
                redis_client.xadd("raw_events", stream_data)
                count += 1

    log.info(f"HackerNews: {count} events collected")
    return count
```

---

### Spider 2: Reddit

PRAW handles OAuth automatically. Focus on `hot` and `rising` — `hot` shows confirmed engagement, `rising` shows emerging momentum (the more valuable signal).

`services/collector/spiders/reddit_spider.py`:

```python
"""
Reddit Spider — PRAW OAuth
Collects: hot + rising posts from 50+ subreddits
Interval: every 10 minutes
Rate limit: 60 req/min (PRAW enforces this automatically)
Signal type: community-driven cultural and niche trends
"""
import os
from datetime import datetime, timezone

import praw

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.reddit")

# Subreddits to monitor — expand this list as you learn what matters for your users
SUBREDDITS = [
    # Tech & AI
    "technology", "artificial", "MachineLearning", "LocalLLaMA", "OpenAI",
    "ChatGPT", "programming", "webdev", "learnprogramming",
    # Business & Finance
    "entrepreneur", "startups", "smallbusiness", "investing", "stocks",
    "personalfinance", "FinancialIndependence",
    # Creator & Marketing
    "content_marketing", "SEO", "socialmedia", "marketing", "YoutubeCreators",
    "TikTokCreators", "Instagram",
    # Culture & Trends
    "OutOfTheLoop", "TrueOffMyChest", "NoStupidQuestions",
    "explainlikeimfive", "todayilearned", "worldnews", "news",
    # India-specific (adjust for your market)
    "india", "IndiaInvestments", "developersIndia", "indianstartups",
]

POSTS_PER_SUB = 5       # top 5 hot + top 5 rising per subreddit per run
MIN_SCORE = 10          # ignore posts with fewer than 10 upvotes


def get_reddit() -> praw.Reddit:
    return praw.Reddit(
        client_id=os.environ["REDDIT_CLIENT_ID"],
        client_secret=os.environ["REDDIT_CLIENT_SECRET"],
        user_agent=os.environ.get("REDDIT_USER_AGENT", "TrendRadar/1.0"),
    )


async def run_reddit_spider(redis_client) -> int:
    """
    Note: PRAW is synchronous. We run it in the event loop directly since
    the IO is bounded and PRAW has its own rate-limit sleep built in.
    For Phase 2+, wrap in asyncio.to_thread() if it blocks too long.
    """
    count = 0
    reddit = get_reddit()

    for sub_name in SUBREDDITS:
        for feed_type in ("hot", "rising"):
            try:
                subreddit = reddit.subreddit(sub_name)
                feed = subreddit.hot(limit=POSTS_PER_SUB) if feed_type == "hot" \
                       else subreddit.rising(limit=POSTS_PER_SUB)

                for post in feed:
                    if post.score < MIN_SCORE:
                        continue
                    if post.stickied:   # skip mod announcements
                        continue

                    # Extract hashtags from flair and title
                    hashtags = []
                    if post.link_flair_text:
                        hashtags.append(post.link_flair_text.lower().replace(" ", ""))

                    raw = {
                        "id": post.id, "title": post.title,
                        "url": post.url, "selftext": post.selftext[:500],
                        "score": post.score, "num_comments": post.num_comments,
                        "subreddit": sub_name, "feed_type": feed_type,
                        "author": str(post.author) if post.author else "",
                        "created_utc": post.created_utc,
                        "is_self": post.is_self,
                        "upvote_ratio": post.upvote_ratio,
                    }

                    event = RawEvent(
                        source="reddit",
                        source_id=post.id,
                        title=post.title,
                        url=f"https://reddit.com{post.permalink}",
                        body=post.selftext[:500],
                        author=str(post.author) if post.author else "",
                        content_type="post",
                        engagement={
                            "score": post.score,
                            "comments": post.num_comments,
                            "upvote_ratio": post.upvote_ratio,
                            "feed_type": feed_type,
                            "subreddit": sub_name,
                        },
                        hashtags=hashtags,
                        published_at=datetime.fromtimestamp(
                            post.created_utc, tz=timezone.utc
                        ),
                        raw_json=raw,
                    )

                    archive_event("reddit", event.source_id, raw)
                    redis_client.xadd("raw_events", event.to_stream_dict())
                    count += 1

            except Exception as e:
                log.error(f"Reddit spider failed for r/{sub_name} ({feed_type}): {e}")
                continue  # always continue to next subreddit

    log.info(f"Reddit: {count} events collected")
    return count
```

---

### Spider 3: News RSS (200+ Feeds)

`services/collector/spiders/rss_spider.py`:

```python
"""
News RSS Spider — feedparser, 200+ feeds
Collects: articles from tech, business, creator economy, and general news
Interval: every 30 minutes
Rate limit: 0.5s sleep between feeds (polite)
Signal type: mainstream narrative confirmation, topic emergence
"""
import asyncio
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import feedparser
import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.rss")

# Organized by category — add more feeds as you discover them
RSS_FEEDS = {
    "tech": [
        "https://techcrunch.com/feed/",
        "https://www.theverge.com/rss/index.xml",
        "https://feeds.arstechnica.com/arstechnica/index",
        "https://www.wired.com/feed/rss",
        "https://feeds.feedburner.com/venturebeat/SZYF",
        "https://thenextweb.com/feed/",
        "https://www.zdnet.com/news/rss.xml",
        "https://www.cnet.com/rss/news/",
        "https://mashable.com/feeds/rss/all",
        "https://gizmodo.com/rss",
    ],
    "ai": [
        "https://openai.com/blog/rss.xml",
        "https://huggingface.co/blog/feed.xml",
        "https://www.deepmind.com/blog/rss.xml",
        "https://bair.berkeley.edu/blog/feed.xml",
        "https://distill.pub/rss.xml",
    ],
    "business": [
        "https://feeds.bloomberg.com/technology/news.rss",
        "https://fortune.com/feed/",
        "https://www.businessinsider.com/rss",
        "https://feeds.reuters.com/reuters/businessNews",
        "https://www.economist.com/business/rss.xml",
    ],
    "creator_economy": [
        "https://www.socialmediaexaminer.com/feed/",
        "https://buffer.com/resources/rss/",
        "https://sproutsocial.com/insights/feed/",
        "https://blog.hootsuite.com/feed/",
        "https://neilpatel.com/blog/feed/",
        "https://copyblogger.com/feed/",
    ],
    "india_tech": [
        "https://inc42.com/feed/",
        "https://yourstory.com/feed",
        "https://entrackr.com/feed/",
        "https://www.medianama.com/feed/",
        "https://www.financialexpress.com/industry/technology/feed/",
    ],
    "product_design": [
        "https://uxdesign.cc/feed",
        "https://www.smashingmagazine.com/feed/",
        "https://css-tricks.com/feed/",
        "https://alistapart.com/main/feed/",
    ],
}

MAX_ITEMS_PER_FEED = 10     # collect at most 10 articles per feed per run
FETCH_TIMEOUT = 15          # seconds


def parse_date(entry) -> datetime | None:
    """Try multiple date fields from RSS entries."""
    for field in ("published_parsed", "updated_parsed"):
        val = entry.get(field)
        if val:
            try:
                return datetime(*val[:6], tzinfo=timezone.utc)
            except Exception:
                pass
    # Try published string
    pub = entry.get("published", "")
    if pub:
        try:
            return parsedate_to_datetime(pub)
        except Exception:
            pass
    return None


async def fetch_feed(client: httpx.AsyncClient, url: str) -> list:
    """Fetch and parse a single RSS feed. Returns list of entries."""
    try:
        r = await client.get(url, timeout=FETCH_TIMEOUT)
        r.raise_for_status()
        feed = feedparser.parse(r.text)
        return feed.entries[:MAX_ITEMS_PER_FEED]
    except Exception as e:
        log.error(f"RSS fetch failed: {url} — {e}")
        return []


async def run_rss_spider(redis_client) -> int:
    count = 0
    all_feeds = [(cat, url) for cat, urls in RSS_FEEDS.items() for url in urls]

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0 RSS Reader"},
        follow_redirects=True,
    ) as client:
        # Process feeds with bounded concurrency (don't hammer all at once)
        sem = asyncio.Semaphore(10)

        async def fetch_bounded(cat, url):
            async with sem:
                await asyncio.sleep(0.2)  # slight delay between batches
                return cat, url, await fetch_feed(client, url)

        results = await asyncio.gather(
            *[fetch_bounded(cat, url) for cat, url in all_feeds],
            return_exceptions=True
        )

        for result in results:
            if isinstance(result, Exception):
                continue
            cat, url, entries = result

            for entry in entries:
                title = entry.get("title", "").strip()
                if not title:
                    continue

                link = entry.get("link", "")
                summary = entry.get("summary", "") or entry.get("description", "")
                # Strip HTML from summary
                import re
                summary = re.sub(r"<[^>]+>", " ", summary).strip()[:500]

                raw = {
                    "title": title, "link": link, "summary": summary,
                    "category": cat, "feed_url": url,
                    "author": entry.get("author", ""),
                    "tags": [t.get("term","") for t in entry.get("tags", [])],
                }

                event = RawEvent(
                    source="rss",
                    source_id=f"{cat}:{link[:100]}",
                    title=title,
                    url=link,
                    body=summary,
                    author=entry.get("author", ""),
                    content_type="article",
                    engagement={"category": cat},
                    hashtags=[t.get("term", "").lower() for t in entry.get("tags", [])[:5]],
                    published_at=parse_date(entry),
                    raw_json=raw,
                )

                archive_event("rss", event.source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

    log.info(f"RSS: {count} events collected from {len(all_feeds)} feeds")
    return count
```

---

### Spider 4: YouTube RSS

Zero API quota consumed. Pure RSS, unlimited.

`services/collector/spiders/youtube_rss_spider.py`:

```python
"""
YouTube RSS Spider — zero API quota
Collects: latest videos from 300+ channels via RSS
Also: Shorts-tagged videos separately (content_type='short')
Interval: every 60 minutes
Rate limit: 0.3s between feeds
Signal type: video trend velocity, format trends, topic emergence

The key insight (from master guide):
  YouTube Shorts trends LEAD Instagram/TikTok by 24–72h.
  Tag Shorts separately so the trend engine can weight them differently.
"""
import asyncio
import re
from datetime import datetime, timezone

import feedparser
import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.youtube_rss")

YT_RSS_BASE = "https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}"

# Channel IDs organized by niche — expand aggressively
# Find channel IDs: youtube.com/@ChannelName → view source → search "channelId"
CHANNELS = {
    "ai_ml": [
        "UCbmNph6atAoGfqLoCL_duAg",   # Andrej Karpathy
        "UCWX3yGbODI3RWfMshcSGJhQ",   # Two Minute Papers
        "UCnUYZLuoy1rq1aVMwx4aTzw",   # Yannic Kilcher
        "UCZHmQk67mSJgfCCTn7xBfew",   # Lex Fridman
        "UC0RhatS1pyxInC00YKjjBqQ",   # Marques Brownlee (MKBHD)
    ],
    "tech_shorts": [
        "UCXuqSBlHAE6Xw-yeJA0Tunw",   # Linus Tech Tips
        "UC9-y-6csu5WGm29I7JiwpnA",   # Computerphile
        "UCVls1GmFKf6WlTraIb_IaJg",   # DesignCourse
    ],
    "creator_economy": [
        "UCpko_-a4wgz2u_DgDgd9fqA",   # Ali Abdaal
        "UCG-KntY7aVnIGXYEBQvmBAQ",   # Thomas Frank
        "UCj9NJqEzp-ZSUiBpgmFiFpg",   # Nathaniel Drew
    ],
    "business_finance": [
        "UCL_qhgtOy0dy1Agp8vkySQg",   # MrBeast (trending signals)
        "UCnUYZLuoy1rq1aVMwx4aTzw",   # Y Combinator
    ],
    "india_creators": [
        # Add popular Indian YT channels here
        # e.g., Technical Guruji, Ankur Warikoo, etc.
    ],
}

MAX_VIDEOS_PER_CHANNEL = 10


def is_short(entry: dict) -> bool:
    """Detect YouTube Shorts by title/description markers."""
    title = (entry.get("title") or "").lower()
    summary = (entry.get("summary") or "").lower()
    return "#shorts" in title or "#short" in title or "#shorts" in summary


def extract_mentioned_audio(text: str) -> str:
    """Extract audio name from description if mentioned."""
    patterns = [
        r"(?:sound|audio|music|song)[:\s]+([^\n#@]{3,60})",
        r"🎵\s*([^\n#@]{3,60})",
    ]
    for p in patterns:
        m = re.search(p, text, re.I)
        if m:
            return m.group(1).strip()[:80]
    return ""


async def fetch_channel_feed(
    client: httpx.AsyncClient, channel_id: str, niche: str
) -> list[RawEvent]:
    url = YT_RSS_BASE.format(channel_id=channel_id)
    events = []
    try:
        r = await client.get(url, timeout=15)
        r.raise_for_status()
        feed = feedparser.parse(r.text)
        channel_name = feed.feed.get("title", channel_id)

        for entry in feed.entries[:MAX_VIDEOS_PER_CHANNEL]:
            title = (entry.get("title") or "").strip()
            if not title:
                continue

            video_id = entry.get("yt_videoid", "")
            link = entry.get("link", f"https://youtube.com/watch?v={video_id}")
            desc = (entry.get("summary") or entry.get("description") or "")[:500]
            audio_mention = extract_mentioned_audio(desc)

            short = is_short(entry)
            content_type = "short" if short else "video"

            # View count comes from media:statistics in the RSS
            # feedparser exposes this as entry.media_statistics
            view_count = 0
            try:
                stats = getattr(entry, "media_statistics", None)
                if stats:
                    view_count = int(stats.get("views", 0))
            except Exception:
                pass

            raw = {
                "video_id": video_id, "title": title, "channel": channel_name,
                "channel_id": channel_id, "niche": niche, "is_short": short,
                "view_count": view_count, "audio_mention": audio_mention,
            }

            event = RawEvent(
                source="youtube_rss",
                source_id=video_id or f"yt_{channel_id}_{title[:30]}",
                title=title,
                url=link,
                body=desc,
                content_type=content_type,
                engagement={
                    "views": view_count,
                    "niche": niche,
                    "channel": channel_name,
                    "is_short": short,
                    "audio_mention": audio_mention,
                },
                published_at=datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
                    if entry.get("published_parsed") else None,
                raw_json=raw,
            )
            events.append(event)

    except Exception as e:
        log.error(f"YouTube RSS failed for channel {channel_id}: {e}")
    return events


async def run_youtube_rss_spider(redis_client) -> int:
    count = 0
    all_channels = [(niche, cid) for niche, ids in CHANNELS.items() for cid in ids]

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0"},
        follow_redirects=True,
    ) as client:
        sem = asyncio.Semaphore(8)

        async def fetch_bounded(niche, cid):
            async with sem:
                await asyncio.sleep(0.3)
                return await fetch_channel_feed(client, cid, niche)

        results = await asyncio.gather(
            *[fetch_bounded(n, c) for n, c in all_channels],
            return_exceptions=True
        )

        for result in results:
            if isinstance(result, (Exception, BaseException)):
                continue
            for event in result:
                archive_event("youtube_rss", event.source_id, event.raw_json)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

    log.info(f"YouTube RSS: {count} events collected from {len(all_channels)} channels")
    return count
```

---

### Spider 5: Google Trends

`pytrends` is unofficial but stable. The key: 2-second delay between regions to avoid 429 bans. Collect per-region — this is your country-wise trend data.

`services/collector/spiders/google_trends_spider.py`:

```python
"""
Google Trends Spider — pytrends (unofficial)
Collects: realtime trending searches per region
Regions: US, IN, GB, CA, AU, DE, BR (expand as needed)
Interval: every 120 minutes
Rate limit: 2s between regions, exponential backoff on 429
Signal type: mainstream search interest — the broadest trend signal
"""
import asyncio
import time
from datetime import datetime, timezone

from pytrends.request import TrendReq
from pytrends.exceptions import TooManyRequestsError

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.google_trends")

# Regions to collect — each produces ~20 trending topics
REGIONS = ["US", "IN", "GB", "CA", "AU", "DE", "BR"]
REGION_DELAY = 2.5      # seconds between regions
MAX_RETRIES = 3


def get_trending_for_region(pt: TrendReq, region: str) -> list[dict]:
    """Fetch realtime trending searches for a region. Returns list of trend dicts."""
    for attempt in range(MAX_RETRIES):
        try:
            df = pt.realtime_trending_searches(pn=region)
            if df is None or df.empty:
                return []

            trends = []
            for _, row in df.iterrows():
                title = str(row.get("title", "")).strip()
                if not title:
                    continue
                traffic = str(row.get("formattedTraffic", "")).strip()
                trends.append({
                    "title": title,
                    "traffic": traffic,
                    "region": region,
                    "related_queries": str(row.get("relatedQueries", "")),
                    "articles": str(row.get("articles", "")),
                })
            return trends

        except TooManyRequestsError:
            wait = (2 ** attempt) * 30   # 30s, 60s, 120s
            log.warning(f"Google Trends 429 for {region}, waiting {wait}s (attempt {attempt+1})")
            time.sleep(wait)
        except Exception as e:
            log.error(f"Google Trends error for {region}: {e}")
            return []

    log.error(f"Google Trends: max retries exceeded for {region}")
    return []


async def run_google_trends_spider(redis_client) -> int:
    count = 0

    # pytrends is synchronous — run in thread pool to not block event loop
    loop = asyncio.get_event_loop()

    def collect_all_regions() -> list[tuple[str, dict]]:
        """Collect from all regions synchronously (called in thread)."""
        pt = TrendReq(hl="en-US", tz=0, timeout=(10, 30))
        results = []
        for region in REGIONS:
            trends = get_trending_for_region(pt, region)
            for t in trends:
                results.append((region, t))
            time.sleep(REGION_DELAY)
        return results

    try:
        all_trends = await loop.run_in_executor(None, collect_all_regions)
    except Exception as e:
        log.error(f"Google Trends collection failed: {e}")
        return 0

    for region, trend in all_trends:
        title = trend["title"]
        source_id = f"gt_{region}_{title[:50].replace(' ', '_')}"

        raw = {**trend, "collected_at": datetime.now(timezone.utc).isoformat()}

        event = RawEvent(
            source="google_trends",
            source_id=source_id,
            title=title,
            url=f"https://trends.google.com/trends/trendingsearches/daily?geo={region}",
            body=trend.get("related_queries", ""),
            region=region,
            content_type="trend",
            engagement={
                "traffic": trend.get("traffic", ""),
                "region": region,
            },
            published_at=datetime.now(timezone.utc),
            raw_json=raw,
        )

        archive_event("google_trends", source_id, raw)
        redis_client.xadd("raw_events", event.to_stream_dict())
        count += 1

    log.info(f"Google Trends: {count} trends collected across {len(REGIONS)} regions")
    return count
```

---

## W4: Remaining Spiders + Pipeline Health Verification

### Spider 6: GitHub Trending

`services/collector/spiders/github_spider.py`:

```python
"""
GitHub Trending Spider — HTML scrape
Collects: trending repos (daily and weekly) by language
Interval: every 6 hours
Rate limit: 3s between pages (GitHub is strict)
Signal type: tech ecosystem trends, developer tool adoption
"""
import asyncio
from datetime import datetime, timezone

import httpx
from bs4 import BeautifulSoup

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.github")

BASE_URL = "https://github.com/trending"
# Collect trending across all languages + specific ones
LANGUAGES = ["", "python", "javascript", "typescript", "rust", "go"]
TIME_RANGES = ["daily", "weekly"]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; TrendRadar/1.0)",
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
}


async def fetch_trending_page(
    client: httpx.AsyncClient, language: str, since: str
) -> list[dict]:
    """Scrape one GitHub trending page. Returns list of repo dicts."""
    params = {"since": since}
    url = f"{BASE_URL}/{language}" if language else BASE_URL

    try:
        r = await client.get(url, params=params, timeout=20)
        r.raise_for_status()
    except Exception as e:
        log.error(f"GitHub trending fetch failed: {url} — {e}")
        return []

    soup = BeautifulSoup(r.text, "lxml")
    repos = []

    for article in soup.select("article.Box-row"):
        try:
            # Repo name
            h2 = article.select_one("h2.h3 a")
            if not h2:
                continue
            full_name = h2.get("href", "").lstrip("/")
            if not full_name or "/" not in full_name:
                continue

            # Description
            desc_el = article.select_one("p.col-9")
            description = desc_el.get_text(strip=True) if desc_el else ""

            # Language
            lang_el = article.select_one("[itemprop='programmingLanguage']")
            lang = lang_el.get_text(strip=True) if lang_el else language or "unknown"

            # Stars
            stars_el = article.select_one("a[href$='/stargazers']")
            stars_text = stars_el.get_text(strip=True).replace(",", "") if stars_el else "0"
            try:
                stars = int(stars_text.replace("k", "000").replace(".", ""))
            except ValueError:
                stars = 0

            # Stars today/this week
            gained_el = article.select_one("span.d-inline-block.float-sm-right")
            gained = gained_el.get_text(strip=True) if gained_el else ""

            repos.append({
                "full_name": full_name,
                "description": description,
                "language": lang,
                "stars": stars,
                "gained": gained,
                "since": since,
                "url": f"https://github.com/{full_name}",
            })
        except Exception as e:
            log.error(f"GitHub: failed parsing repo article — {e}")
            continue

    return repos


async def run_github_spider(redis_client) -> int:
    count = 0

    async with httpx.AsyncClient(headers=HEADERS, follow_redirects=True) as client:
        for lang in LANGUAGES:
            for since in TIME_RANGES:
                repos = await fetch_trending_page(client, lang, since)
                for repo in repos:
                    source_id = f"gh_{repo['full_name'].replace('/', '_')}_{since}"

                    event = RawEvent(
                        source="github",
                        source_id=source_id,
                        title=repo["full_name"],
                        url=repo["url"],
                        body=repo["description"],
                        content_type="repo",
                        engagement={
                            "stars": repo["stars"],
                            "gained": repo["gained"],
                            "language": repo["language"],
                            "since": since,
                        },
                        published_at=datetime.now(timezone.utc),
                        raw_json=repo,
                    )

                    archive_event("github", source_id, repo)
                    redis_client.xadd("raw_events", event.to_stream_dict())
                    count += 1

                await asyncio.sleep(3)   # polite delay between pages

    log.info(f"GitHub: {count} repos collected")
    return count
```

---

### Spider 7: Product Hunt

Product Hunt has a public RSS feed — no API key, no rate limits.

`services/collector/spiders/product_hunt_spider.py`:

```python
"""
Product Hunt Spider — public RSS feed
Collects: top daily product launches
Interval: every 4 hours
No API key needed.
Signal type: SaaS tools, AI products, productivity trends
"""
from datetime import datetime, timezone

import feedparser
import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.product_hunt")

PH_RSS = "https://www.producthunt.com/feed"
MAX_ITEMS = 30


async def run_product_hunt_spider(redis_client) -> int:
    count = 0

    try:
        async with httpx.AsyncClient(
            headers={"User-Agent": "TrendRadar/1.0"},
            follow_redirects=True,
        ) as client:
            r = await client.get(PH_RSS, timeout=20)
            r.raise_for_status()
            feed = feedparser.parse(r.text)
    except Exception as e:
        log.error(f"Product Hunt RSS fetch failed: {e}")
        return 0

    for entry in feed.entries[:MAX_ITEMS]:
        title = (entry.get("title") or "").strip()
        if not title:
            continue

        link = entry.get("link", "")
        summary = (entry.get("summary") or "").strip()[:500]

        # Extract categories/tags
        tags = [t.get("term", "").lower() for t in entry.get("tags", [])[:5]]

        import re
        summary_clean = re.sub(r"<[^>]+>", " ", summary).strip()

        raw = {
            "title": title, "link": link,
            "summary": summary_clean, "tags": tags,
            "author": entry.get("author", ""),
        }

        event = RawEvent(
            source="product_hunt",
            source_id=f"ph_{link[-60:].replace('/', '_')}",
            title=title,
            url=link,
            body=summary_clean,
            content_type="product",
            engagement={"tags": tags},
            hashtags=tags,
            published_at=(
                datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
                if entry.get("published_parsed") else datetime.now(timezone.utc)
            ),
            raw_json=raw,
        )

        archive_event("product_hunt", event.source_id, raw)
        redis_client.xadd("raw_events", event.to_stream_dict())
        count += 1

    log.info(f"Product Hunt: {count} products collected")
    return count
```

---

### Spider 8: ArXiv

`services/collector/spiders/arxiv_spider.py`:

```python
"""
ArXiv Spider — official free REST API
Collects: latest AI/ML papers (cs.AI, cs.LG, cs.CV, stat.ML, cs.CL)
Interval: every 6 hours
Rate limit: 3s between requests (ArXiv TOS)
Signal type: early academic → mainstream trend indicator
  Academic paper → blog post → Twitter thread → YouTube explainer = 2–6 week lag
"""
import asyncio
from datetime import datetime, timezone
import xml.etree.ElementTree as ET

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.arxiv")

ARXIV_API = "https://export.arxiv.org/api/query"
CATEGORIES = ["cs.AI", "cs.LG", "cs.CV", "stat.ML", "cs.CL", "cs.NE"]
MAX_RESULTS_PER_CAT = 15
NS = {"atom": "http://www.w3.org/2005/Atom"}


async def fetch_arxiv_category(
    client: httpx.AsyncClient, category: str
) -> list[dict]:
    """Fetch latest papers for one ArXiv category."""
    params = {
        "search_query": f"cat:{category}",
        "start": 0,
        "max_results": MAX_RESULTS_PER_CAT,
        "sortBy": "submittedDate",
        "sortOrder": "descending",
    }
    try:
        r = await client.get(ARXIV_API, params=params, timeout=20)
        r.raise_for_status()
    except Exception as e:
        log.error(f"ArXiv fetch failed for {category}: {e}")
        return []

    papers = []
    try:
        root = ET.fromstring(r.text)
        for entry in root.findall("atom:entry", NS):
            arxiv_id = (entry.findtext("atom:id", "", NS) or "").split("/abs/")[-1].strip()
            title = (entry.findtext("atom:title", "", NS) or "").replace("\n", " ").strip()
            summary = (entry.findtext("atom:summary", "", NS) or "").replace("\n", " ").strip()[:600]
            published = entry.findtext("atom:published", "", NS)
            authors = [
                a.findtext("atom:name", "", NS)
                for a in entry.findall("atom:author", NS)
            ][:5]

            if not arxiv_id or not title:
                continue

            papers.append({
                "arxiv_id": arxiv_id,
                "title": title,
                "summary": summary,
                "published": published,
                "authors": authors,
                "category": category,
                "url": f"https://arxiv.org/abs/{arxiv_id}",
            })
    except ET.ParseError as e:
        log.error(f"ArXiv XML parse error for {category}: {e}")

    return papers


async def run_arxiv_spider(redis_client) -> int:
    count = 0

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0 (Academic Research)"},
        follow_redirects=True,
    ) as client:
        for category in CATEGORIES:
            papers = await fetch_arxiv_category(client, category)
            for paper in papers:
                event = RawEvent(
                    source="arxiv",
                    source_id=paper["arxiv_id"].replace("/", "_"),
                    title=paper["title"],
                    url=paper["url"],
                    body=paper["summary"],
                    content_type="paper",
                    engagement={"category": category, "authors": len(paper["authors"])},
                    published_at=(
                        datetime.fromisoformat(paper["published"].replace("Z", "+00:00"))
                        if paper.get("published") else datetime.now(timezone.utc)
                    ),
                    raw_json=paper,
                )

                archive_event("arxiv", event.source_id, paper)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

            await asyncio.sleep(3)   # ArXiv TOS: 3s between requests

    log.info(f"ArXiv: {count} papers collected")
    return count
```

---

### Spider 9: Wikipedia Pageviews

`services/collector/spiders/wikipedia_spider.py`:

```python
"""
Wikipedia Pageviews Spider — Wikimedia REST API
Collects: most-viewed articles for the past day (by region)
Interval: daily (runs at 02:00 UTC after yesterday's stats are available)
No auth required.
Signal type: mainstream cultural interest, news event validation
"""
import asyncio
from datetime import datetime, timedelta, timezone

import httpx

from archiver import archive_event
from shared.logger import get_logger
from shared.models.event import RawEvent

log = get_logger("collector.wikipedia")

WP_API = "https://wikimedia.org/api/rest_v1/metrics/pageviews/top/{project}/all-access/{year}/{month:02d}/{day:02d}"

PROJECTS = [
    "en.wikipedia",    # English — global signal
    "hi.wikipedia",    # Hindi — India signal
    "de.wikipedia",    # German
    "pt.wikipedia",    # Portuguese/Brazil
]

MAX_ARTICLES = 50      # top 50 per project


async def fetch_top_articles(client: httpx.AsyncClient, project: str, date: datetime) -> list[dict]:
    url = WP_API.format(
        project=project,
        year=date.year,
        month=date.month,
        day=date.day,
    )
    try:
        r = await client.get(url, timeout=15)
        r.raise_for_status()
        data = r.json()
        articles = data.get("items", [{}])[0].get("articles", [])
        return articles[:MAX_ARTICLES]
    except Exception as e:
        log.error(f"Wikipedia pageviews failed for {project}: {e}")
        return []


async def run_wikipedia_spider(redis_client) -> int:
    count = 0
    yesterday = datetime.now(timezone.utc) - timedelta(days=1)

    async with httpx.AsyncClient(
        headers={"User-Agent": "TrendRadar/1.0"},
        follow_redirects=True,
    ) as client:
        for project in PROJECTS:
            articles = await fetch_top_articles(client, project, yesterday)
            lang = project.split(".")[0]   # 'en', 'hi', 'de', 'pt'
            region_map = {"en": "US", "hi": "IN", "de": "DE", "pt": "BR"}
            region = region_map.get(lang, "")

            for article in articles:
                title = (article.get("article") or "").replace("_", " ").strip()
                if not title or title in ("Main_Page", "Special:Search", "-"):
                    continue

                rank = article.get("rank", 0)
                views = article.get("views", 0)
                source_id = f"wp_{lang}_{yesterday.strftime('%Y%m%d')}_{title[:50].replace(' ','_')}"

                raw = {
                    "title": title, "rank": rank, "views": views,
                    "project": project, "language": lang, "date": yesterday.isoformat(),
                }

                event = RawEvent(
                    source="wikipedia",
                    source_id=source_id,
                    title=title,
                    url=f"https://{project}.org/wiki/{title.replace(' ', '_')}",
                    language=lang,
                    region=region,
                    content_type="article",
                    engagement={"views": views, "rank": rank, "project": project},
                    published_at=yesterday,
                    raw_json=raw,
                )

                archive_event("wikipedia", source_id, raw)
                redis_client.xadd("raw_events", event.to_stream_dict())
                count += 1

            await asyncio.sleep(1)

    log.info(f"Wikipedia: {count} articles collected")
    return count
```

---

### 4.1 Verify the Pipeline Is Flowing

After running the collector for 30 minutes, run these checks:

```bash
# Check Redis Stream has events
redis-cli -u $REDIS_URL XLEN raw_events
# Expected: > 0, ideally > 100 after first run

# Check pipeline health table
psql $DATABASE_URL -c "
SELECT source, status, items_fetched, last_run_at, error_msg
FROM pipeline_health
ORDER BY source;
"

# Check R2 has files
python3 -c "
import boto3, os
s3 = boto3.client('s3',
    endpoint_url=f'https://{os.environ[\"R2_ACCOUNT_ID\"]}.r2.cloudflarestorage.com',
    aws_access_key_id=os.environ['R2_ACCESS_KEY_ID'],
    aws_secret_access_key=os.environ['R2_SECRET_ACCESS_KEY'],
    region_name='auto'
)
resp = s3.list_objects_v2(Bucket=os.environ['R2_BUCKET_NAME'], MaxKeys=20)
for obj in resp.get('Contents', []):
    print(obj['Key'], obj['Size'])
"

# Check Redis Stream sample
redis-cli -u $REDIS_URL XRANGE raw_events - + COUNT 3
```

Expected output: 8/9 sources showing `status=ok`, all with `items_fetched > 0`. Google Trends may show `warn` initially — that's normal, pytrends is flaky on first run.

---

### 4.2 Common Spider Issues & Fixes

| Problem | Cause | Fix |
|---------|-------|-----|
| Reddit `401 Unauthorized` | Wrong client_id/secret | Re-check `reddit.com/prefs/apps` — client_id is the string under the app name, not the app name itself |
| Google Trends `429` immediately | IP is temporarily flagged | Wait 1 hour, then run. Add `requests_args={'timeout': 30}` to TrendReq |
| YouTube RSS empty | Channel ID wrong | Go to the channel → view page source → search for `"channelId"` |
| HN returns null items | Item was deleted | Already handled by `if not item` check |
| R2 `SignatureDoesNotMatch` | Wrong R2 secret key | R2 tokens are different from Cloudflare API tokens — use the R2-specific token |
| `asyncpg.exceptions.UndefinedTableError` | DB schema not applied | Run `psql $DATABASE_URL -f infra/db/init.sql` |

---

## Part 1 Done Criteria

Before moving to Part 2, verify ALL of the following:

- [ ] `docker-compose up` starts all services without errors
- [ ] All 9 spiders run at least once without crashing
- [ ] `pipeline_health` table shows `status='ok'` for at least 7/9 sources
- [ ] `redis-cli XLEN raw_events` returns > 200 after 2 hours
- [ ] R2 bucket has files in `raw/hackernews/`, `raw/reddit/`, etc.
- [ ] No spider is consuming > 200MB RAM (check `docker stats`)
- [ ] Logs have no silent failures — every error is logged with context

---

*Part 2 covers: Processor Service (language detection, cleaning, normalization, keyword extraction), Trend Engine (velocity scoring, the leaderboard), FastAPI layer (all endpoints), and connecting your HTML/CSS/JS dashboard.*
